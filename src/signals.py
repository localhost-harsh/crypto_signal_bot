"""Signal Generation Engine Module.

Deterministic, testable, and strictly signal-only recommendation engine
consuming market data and analysis snapshots to generate immutable trading signals.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from types import MappingProxyType
from typing import Any, Sequence

from src.analysis import (
    REGIME_BEARISH,
    REGIME_BULLISH,
    REGIME_NEUTRAL,
    SUPPORTED_REGIMES,
    MarketAnalysisSnapshot,
    MarketAnalyzer,
)
from src.candlestick import Candle
from src.formatting import format_atr, format_macd, format_price, format_rsi
from src.freshness import assert_candle_freshness
from src.indicators import MACDValue
from src.market_data import ValidationError


# ==============================================================================
# Domain Types & Constants
# ==============================================================================

SIGNAL_BUY = "BUY"
SIGNAL_SELL = "SELL"
SIGNAL_HOLD = "HOLD"
SUPPORTED_SIGNALS = (SIGNAL_BUY, SIGNAL_SELL, SIGNAL_HOLD)


@dataclass(frozen=True)
class TradingSignal:
    """Immutable trading signal recommendation container."""

    symbol: str
    timeframe: str
    timestamp: int                  # Close timestamp of evaluated candle (epoch ms)
    signal: str                     # BUY, SELL, or HOLD
    rationale: str                  # Human-readable deterministic explanation
    indicators: MappingProxyType[str, float | int | str | bool | None]

    def __post_init__(self) -> None:
        """Enforce immutability and validate indicator scalar values."""
        if not isinstance(self.signal, str) or self.signal not in SUPPORTED_SIGNALS:
            raise ValidationError(
                f"Invalid signal {self.signal!r}; expected one of {SUPPORTED_SIGNALS}."
            )
        if not isinstance(self.symbol, str) or not self.symbol:
            raise ValidationError(f"Signal symbol must be non-empty str, got {self.symbol!r}.")
        if not isinstance(self.timeframe, str) or not self.timeframe:
            raise ValidationError(f"Signal timeframe must be non-empty str, got {self.timeframe!r}.")
        if isinstance(self.timestamp, bool) or not isinstance(self.timestamp, int) or self.timestamp <= 0:
            raise ValidationError(f"Signal timestamp must be positive int, got {self.timestamp!r}.")
        if not isinstance(self.rationale, str) or not self.rationale:
            raise ValidationError(f"Signal rationale must be non-empty str, got {self.rationale!r}.")

        # Deep validation: only immutable scalars allowed in indicators mapping
        for k, v in self.indicators.items():
            if not isinstance(k, str):
                raise ValidationError(f"Indicator key must be str, got {type(k).__name__}.")
            if v is not None and not isinstance(v, (float, int, str, bool)):
                raise ValidationError(
                    f"Indicator value for {k!r} must be scalar (float, int, str, bool, None), "
                    f"got {type(v).__name__} ({v!r})."
                )
            if isinstance(v, float) and not math.isfinite(v):
                raise ValidationError(f"Indicator value for {k!r} must be finite float, got {v}.")

        object.__setattr__(self, "indicators", MappingProxyType(dict(self.indicators)))


# ==============================================================================
# Signal Engine
# ==============================================================================

class SignalEngine:
    """Deterministic signal generation engine consuming market data and analysis."""

    def __init__(
        self,
        *,
        analyzer: MarketAnalyzer | None = None,
        rsi_overbought: float = 70.0,
        rsi_oversold: float = 30.0,
        max_data_age_seconds: float | None = None,
        timeframe_aware_freshness: bool = True,
    ) -> None:
        """Initialize signal engine with validated parameters.

        Args:
            analyzer: Optional MarketAnalyzer instance. Defaults to MarketAnalyzer().
            rsi_overbought: Overbought RSI upper threshold (default: 70.0).
            rsi_oversold: Oversold RSI lower threshold (default: 30.0).
            max_data_age_seconds: Optional max candle age in seconds. Defaults to None
                (evaluating timeframe-aware maximum age based on candle timeframe).
            timeframe_aware_freshness: If True, scales allowable candle age by timeframe interval. Defaults to True.

        Raises:
            ValidationError: On non-numeric, boolean, non-finite, or invalid RSI/age parameters.
        """
        # Validate RSI parameters
        if isinstance(rsi_overbought, bool) or not isinstance(rsi_overbought, (int, float)):
            raise ValidationError(
                f"rsi_overbought must be numeric float, got {type(rsi_overbought).__name__} ({rsi_overbought!r})."
            )
        if isinstance(rsi_oversold, bool) or not isinstance(rsi_oversold, (int, float)):
            raise ValidationError(
                f"rsi_oversold must be numeric float, got {type(rsi_oversold).__name__} ({rsi_oversold!r})."
            )

        f_ob = float(rsi_overbought)
        f_os = float(rsi_oversold)

        if not math.isfinite(f_ob):
            raise ValidationError(f"rsi_overbought must be finite, got {f_ob}.")
        if not math.isfinite(f_os):
            raise ValidationError(f"rsi_oversold must be finite, got {f_os}.")

        if f_os >= f_ob:
            raise ValidationError(
                f"rsi_oversold ({f_os}) must be strictly less than rsi_overbought ({f_ob})."
            )
        if not (0.0 < f_os < 50.0):
            raise ValidationError(
                f"rsi_oversold must satisfy 0.0 < rsi_oversold < 50.0, got {f_os}."
            )
        if not (50.0 < f_ob < 100.0):
            raise ValidationError(
                f"rsi_overbought must satisfy 50.0 < rsi_overbought < 100.0, got {f_ob}."
            )

        self.rsi_overbought = f_ob
        self.rsi_oversold = f_os
        self.timeframe_aware_freshness = bool(timeframe_aware_freshness)

        # Validate max_data_age_seconds if specified
        if max_data_age_seconds is not None:
            if (
                isinstance(max_data_age_seconds, bool)
                or not isinstance(max_data_age_seconds, (int, float))
                or not math.isfinite(max_data_age_seconds)
                or max_data_age_seconds <= 0
            ):
                raise ValidationError(
                    f"max_data_age_seconds must be positive finite float, got {max_data_age_seconds!r}."
                )
            self.max_data_age_seconds = float(max_data_age_seconds)
        else:
            self.max_data_age_seconds = None

        # Analyzer configuration derivation
        if analyzer is not None:
            if not isinstance(analyzer, MarketAnalyzer):
                raise ValidationError(
                    f"Expected MarketAnalyzer instance for analyzer, got {type(analyzer).__name__}."
                )
            self.analyzer = analyzer
        else:
            self.analyzer = MarketAnalyzer()

        # Derive indicator periods consistently from analyzer
        self.fast_sma_period = self.analyzer.fast_sma_period
        self.slow_sma_period = self.analyzer.slow_sma_period
        self.rsi_period = self.analyzer.rsi_period
        self.macd_fast = self.analyzer.macd_fast
        self.macd_slow = self.analyzer.macd_slow
        self.macd_signal = self.analyzer.macd_signal
        self.atr_period = self.analyzer.atr_period

    @property
    def min_required_history(self) -> int:
        """Derive minimum candles required for all indicators to warm up."""
        return max(
            self.slow_sma_period,
            self.rsi_period + 1,
            self.macd_slow + self.macd_signal - 1,
            self.atr_period,
        )

    def generate_signal(
        self,
        candles: Sequence[Candle],
        *,
        reference_time_ms: int | None = None,
    ) -> TradingSignal:
        """Analyze a candlestick series and generate a trading signal for the latest bar.

        Args:
            candles: Chronological sequence of validated Candle instances.
            reference_time_ms: Optional explicit reference timestamp in epoch ms.

        Returns:
            Immutable TradingSignal recommendation.

        Raises:
            ValidationError: On empty or invalid candle series, or unclosed candle.
            StaleDataError: If the latest candle is stale relative to reference_time_ms.
        """
        if not candles:
            raise ValidationError("Candle sequence cannot be empty for signal generation.")

        for i, c in enumerate(candles):
            if not isinstance(c, Candle):
                raise ValidationError(
                    f"Item at index {i} must be a Candle instance, got {type(c).__name__}."
                )

        latest_candle = candles[-1]
        snapshot = self.analyzer.analyze(candles)
        return self.evaluate_snapshot(snapshot, latest_candle, reference_time_ms=reference_time_ms)

    def generate_signals_series(
        self,
        candles: Sequence[Candle],
        *,
        snapshots: Sequence[MarketAnalysisSnapshot] | None = None,
    ) -> tuple[TradingSignal, ...]:
        """Analyze a candlestick series and generate trading signals for every bar in O(N) time.

        Args:
            candles: Chronological sequence of validated Candle instances.
            snapshots: Optional precomputed sequence of MarketAnalysisSnapshot instances
                matching candles. If None, snapshots will be computed via self.analyzer.analyze_series.

        Returns:
            Tuple of immutable TradingSignal instances matching len(candles).

        Raises:
            ValidationError: On empty or invalid candle series, or length mismatch.
        """
        if not candles:
            raise ValidationError("Candle sequence cannot be empty for signal generation.")

        for i, c in enumerate(candles):
            if not isinstance(c, Candle):
                raise ValidationError(
                    f"Item at index {i} must be a Candle instance, got {type(c).__name__}."
                )

        if snapshots is None:
            computed_snapshots = self.analyzer.analyze_series(candles)
        else:
            if len(snapshots) != len(candles):
                raise ValidationError(
                    f"Snapshots length ({len(snapshots)}) must match candles length ({len(candles)})."
                )
            computed_snapshots = snapshots

        signals: list[TradingSignal] = []
        for c, snap in zip(candles, computed_snapshots, strict=True):
            signals.append(
                self.evaluate_snapshot(snap, c, reference_time_ms=c.close_time)
            )

        return tuple(signals)

    def evaluate_snapshot(
        self,
        snapshot: MarketAnalysisSnapshot,
        latest_candle: Candle,
        *,
        reference_time_ms: int | None = None,
    ) -> TradingSignal:
        """Evaluate a precomputed market analysis snapshot and candle to generate a signal.

        Args:
            snapshot: Immutable MarketAnalysisSnapshot instance.
            latest_candle: Latest evaluated Candle instance.
            reference_time_ms: Optional explicit reference timestamp in epoch ms.

        Returns:
            Immutable TradingSignal recommendation.

        Raises:
            ValidationError: On unclosed candle, snapshot/candle mismatch, or structurally invalid indicator data.
            StaleDataError: If data is stale relative to reference_time_ms.
        """
        # 1. Closed-candle & Type checks
        if not isinstance(latest_candle, Candle):
            raise ValidationError(
                f"Expected Candle instance for latest_candle, got {type(latest_candle).__name__}."
            )
        if not latest_candle.is_closed:
            raise ValidationError("Cannot evaluate signal on unclosed candle.")

        if not isinstance(snapshot, MarketAnalysisSnapshot):
            raise ValidationError(
                f"Expected MarketAnalysisSnapshot instance for snapshot, got {type(snapshot).__name__}."
            )

        # 2. Consistency validation between snapshot and latest_candle
        if snapshot.symbol != latest_candle.symbol:
            raise ValidationError(
                f"Snapshot symbol {snapshot.symbol!r} does not match candle symbol {latest_candle.symbol!r}."
            )
        if snapshot.timeframe != latest_candle.timeframe:
            raise ValidationError(
                f"Snapshot timeframe {snapshot.timeframe!r} does not match candle timeframe {latest_candle.timeframe!r}."
            )
        if snapshot.timestamp != latest_candle.close_time:
            raise ValidationError(
                f"Snapshot timestamp {snapshot.timestamp} does not match candle close_time {latest_candle.close_time}."
            )
        # Validate latest_close format and finiteness before consistency comparison
        latest_close = snapshot.latest_close
        if isinstance(latest_close, bool) or not isinstance(latest_close, (int, float)) or not math.isfinite(latest_close):
            raise ValidationError(f"Invalid snapshot latest_close: {latest_close!r}.")
        if latest_close <= 0.0:
            raise ValidationError(f"Snapshot latest_close must be strictly positive, got {latest_close}.")

        if not math.isclose(latest_close, latest_candle.close_price, rel_tol=1e-9, abs_tol=1e-12):
            raise ValidationError(
                f"Snapshot latest_close {latest_close} does not match candle close_price {latest_candle.close_price}."
            )

        # 3. Freshness validation (never bypassed)
        assert_candle_freshness(
            latest_candle,
            max_age_seconds=self.max_data_age_seconds,
            reference_time_ms=reference_time_ms,
            timeframe_aware=self.timeframe_aware_freshness,
        )

        # 4. Structural validation vs Completeness
        if snapshot.trend_regime not in SUPPORTED_REGIMES:
            raise ValidationError(f"Invalid snapshot trend_regime: {snapshot.trend_regime!r}.")

        # Fast and Slow SMAs
        fast_sma_raw = snapshot.sma.get(self.fast_sma_period)
        slow_sma_raw = snapshot.sma.get(self.slow_sma_period)
        for sma_period, sma_val in ((self.fast_sma_period, fast_sma_raw), (self.slow_sma_period, slow_sma_raw)):
            if sma_val is not None:
                if isinstance(sma_val, bool) or not isinstance(sma_val, (int, float)) or not math.isfinite(sma_val):
                    raise ValidationError(f"Invalid snapshot SMA value for period {sma_period}: {sma_val!r}.")
                if sma_val <= 0.0:
                    raise ValidationError(f"Snapshot SMA for period {sma_period} must be positive, got {sma_val}.")

        # RSI
        rsi_raw = snapshot.rsi
        if rsi_raw is not None:
            if isinstance(rsi_raw, bool) or not isinstance(rsi_raw, (int, float)) or not math.isfinite(rsi_raw):
                raise ValidationError(f"Invalid snapshot RSI value: {rsi_raw!r}.")
            if not (0.0 <= rsi_raw <= 100.0):
                raise ValidationError(f"Snapshot RSI must be within [0.0, 100.0], got {rsi_raw}.")

        # ATR
        atr_raw = snapshot.atr
        if atr_raw is not None:
            if isinstance(atr_raw, bool) or not isinstance(atr_raw, (int, float)) or not math.isfinite(atr_raw):
                raise ValidationError(f"Invalid snapshot ATR value: {atr_raw!r}.")
            if atr_raw < 0.0:
                raise ValidationError(f"Snapshot ATR must be non-negative, got {atr_raw}.")

        # MACD
        macd_obj = snapshot.macd
        if macd_obj is not None:
            if not isinstance(macd_obj, MACDValue):
                raise ValidationError(f"Expected MACDValue instance, got {type(macd_obj).__name__}.")
            for f_name, f_val in (("macd", macd_obj.macd), ("signal", macd_obj.signal), ("histogram", macd_obj.histogram)):
                if f_val is not None:
                    if isinstance(f_val, bool) or not isinstance(f_val, (int, float)) or not math.isfinite(f_val):
                        raise ValidationError(f"Invalid snapshot MACD {f_name} value: {f_val!r}.")

        # Construct indicator metadata dictionary
        indicators_map: dict[str, float | int | str | bool | None] = {
            "latest_close": float(latest_close),
            f"sma_{self.fast_sma_period}": float(fast_sma_raw) if fast_sma_raw is not None else None,
            f"sma_{self.slow_sma_period}": float(slow_sma_raw) if slow_sma_raw is not None else None,
            "rsi": float(rsi_raw) if rsi_raw is not None else None,
            "macd": float(macd_obj.macd) if macd_obj and macd_obj.macd is not None else None,
            "macd_signal": float(macd_obj.signal) if macd_obj and macd_obj.signal is not None else None,
            "macd_histogram": float(macd_obj.histogram) if macd_obj and macd_obj.histogram is not None else None,
            "atr": float(atr_raw) if atr_raw is not None else None,
            "trend_regime": snapshot.trend_regime,
        }

        # Check for incomplete indicator data (valid warm-up in progress)
        if (
            fast_sma_raw is None
            or slow_sma_raw is None
            or rsi_raw is None
            or macd_obj is None
            or macd_obj.macd is None
            or macd_obj.signal is None
            or macd_obj.histogram is None
            or atr_raw is None
        ):
            return TradingSignal(
                symbol=snapshot.symbol,
                timeframe=snapshot.timeframe,
                timestamp=snapshot.timestamp,
                signal=SIGNAL_HOLD,
                rationale="Incomplete indicator data in snapshot (insufficient warm-up history); signal defaults to HOLD.",
                indicators=MappingProxyType(indicators_map),
            )

        # At this stage, all required indicators are validated finite floats
        fast_sma = float(fast_sma_raw)
        slow_sma = float(slow_sma_raw)
        rsi = float(rsi_raw)
        macd_val = float(macd_obj.macd)
        signal_val = float(macd_obj.signal)
        hist_val = float(macd_obj.histogram)
        atr = float(atr_raw)

        # 5. Deterministic Decision Precedence Order

        # Precedence Step 1: ATR Volatility Precedence (Zero / Near-Zero Volatility)
        if atr <= 1e-12 or math.isclose(atr, 0.0, abs_tol=1e-12):
            return TradingSignal(
                symbol=snapshot.symbol,
                timeframe=snapshot.timeframe,
                timestamp=snapshot.timestamp,
                signal=SIGNAL_HOLD,
                rationale=f"Zero market volatility detected (ATR is {format_atr(atr)} <= 1e-12); signal defaults to HOLD.",
                indicators=MappingProxyType(indicators_map),
            )

        # Precedence Step 2: MACD Precision Tolerance Precedence (Flat Momentum)
        if math.isclose(macd_val, signal_val, rel_tol=1e-9, abs_tol=1e-15):
            return TradingSignal(
                symbol=snapshot.symbol,
                timeframe=snapshot.timeframe,
                timestamp=snapshot.timestamp,
                signal=SIGNAL_HOLD,
                rationale="MACD line and signal line are effectively equal within floating-point tolerance; no directional momentum.",
                indicators=MappingProxyType(indicators_map),
            )

        # Precedence Step 3: Neutral Trend Regime
        if snapshot.trend_regime == REGIME_NEUTRAL:
            return TradingSignal(
                symbol=snapshot.symbol,
                timeframe=snapshot.timeframe,
                timestamp=snapshot.timestamp,
                signal=SIGNAL_HOLD,
                rationale=f"Market regime is NEUTRAL ({snapshot.summary}); holding position.",
                indicators=MappingProxyType(indicators_map),
            )

        # Precedence Step 4: Directional Strategy Rules

        # Case A: BULLISH Regime Evaluation
        if snapshot.trend_regime == REGIME_BULLISH:
            is_buy = (
                latest_close > slow_sma
                and fast_sma > slow_sma
                and macd_val > signal_val
                and 50.0 < rsi <= self.rsi_overbought
            )
            if is_buy:
                return TradingSignal(
                    symbol=snapshot.symbol,
                    timeframe=snapshot.timeframe,
                    timestamp=snapshot.timestamp,
                    signal=SIGNAL_BUY,
                    rationale=(
                        f"Bullish signal generated: regime BULLISH, price ({format_price(latest_close)}) > SMA{self.slow_sma_period} ({format_price(slow_sma)}), "
                        f"SMA{self.fast_sma_period} ({format_price(fast_sma)}) > SMA{self.slow_sma_period}, "
                        f"MACD histogram ({format_macd(hist_val)}) > 0, "
                        f"RSI ({format_rsi(rsi)}) in buy zone (50.0, {self.rsi_overbought:.1f}]."
                    ),
                    indicators=MappingProxyType(indicators_map),
                )
            if rsi > self.rsi_overbought:
                return TradingSignal(
                    symbol=snapshot.symbol,
                    timeframe=snapshot.timeframe,
                    timestamp=snapshot.timestamp,
                    signal=SIGNAL_HOLD,
                    rationale=f"Bullish trend detected, but RSI ({format_rsi(rsi)}) is in overbought territory (>{self.rsi_overbought:.1f}); holding entry.",
                    indicators=MappingProxyType(indicators_map),
                )
            if math.isclose(rsi, 50.0, abs_tol=1e-12):
                return TradingSignal(
                    symbol=snapshot.symbol,
                    timeframe=snapshot.timeframe,
                    timestamp=snapshot.timestamp,
                    signal=SIGNAL_HOLD,
                    rationale=f"RSI ({format_rsi(rsi)}) is at the neutral midpoint (50.0); no directional momentum.",
                    indicators=MappingProxyType(indicators_map),
                )
            return TradingSignal(
                symbol=snapshot.symbol,
                timeframe=snapshot.timeframe,
                timestamp=snapshot.timestamp,
                signal=SIGNAL_HOLD,
                rationale="Bullish regime detected, but confirmation criteria not met (price/SMA alignment, MACD momentum, or RSI buy zone); holding position.",
                indicators=MappingProxyType(indicators_map),
            )

        # Case B: BEARISH Regime Evaluation
        if snapshot.trend_regime == REGIME_BEARISH:
            is_sell = (
                latest_close < slow_sma
                and fast_sma < slow_sma
                and macd_val < signal_val
                and self.rsi_oversold <= rsi < 50.0
            )
            if is_sell:
                return TradingSignal(
                    symbol=snapshot.symbol,
                    timeframe=snapshot.timeframe,
                    timestamp=snapshot.timestamp,
                    signal=SIGNAL_SELL,
                    rationale=(
                        f"Bearish signal generated: regime BEARISH, price ({format_price(latest_close)}) < SMA{self.slow_sma_period} ({format_price(slow_sma)}), "
                        f"SMA{self.fast_sma_period} ({format_price(fast_sma)}) < SMA{self.slow_sma_period}, "
                        f"MACD histogram ({format_macd(hist_val)}) < 0, "
                        f"RSI ({format_rsi(rsi)}) in sell zone [{self.rsi_oversold:.1f}, 50.0)."
                    ),
                    indicators=MappingProxyType(indicators_map),
                )
            if rsi < self.rsi_oversold:
                return TradingSignal(
                    symbol=snapshot.symbol,
                    timeframe=snapshot.timeframe,
                    timestamp=snapshot.timestamp,
                    signal=SIGNAL_HOLD,
                    rationale=f"Bearish trend detected, but RSI ({format_rsi(rsi)}) is in oversold territory (<{self.rsi_oversold:.1f}); holding exit.",
                    indicators=MappingProxyType(indicators_map),
                )
            if math.isclose(rsi, 50.0, abs_tol=1e-12):
                return TradingSignal(
                    symbol=snapshot.symbol,
                    timeframe=snapshot.timeframe,
                    timestamp=snapshot.timestamp,
                    signal=SIGNAL_HOLD,
                    rationale=f"RSI ({format_rsi(rsi)}) is at the neutral midpoint (50.0); no directional momentum.",
                    indicators=MappingProxyType(indicators_map),
                )
            return TradingSignal(
                symbol=snapshot.symbol,
                timeframe=snapshot.timeframe,
                timestamp=snapshot.timestamp,
                signal=SIGNAL_HOLD,
                rationale="Bearish regime detected, but confirmation criteria not met (price/SMA alignment, MACD momentum, or RSI sell zone); holding position.",
                indicators=MappingProxyType(indicators_map),
            )

        # Fallback for unrecognized regime
        return TradingSignal(
            symbol=snapshot.symbol,
            timeframe=snapshot.timeframe,
            timestamp=snapshot.timestamp,
            signal=SIGNAL_HOLD,
            rationale=f"Unrecognized regime {snapshot.trend_regime!r}; holding position.",
            indicators=MappingProxyType(indicators_map),
        )
