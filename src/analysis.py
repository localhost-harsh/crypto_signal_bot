"""Market Analysis Engine Module.

Coordinates indicator calculations across historical candlestick data
to produce immutable, read-only market analysis snapshots and deterministic
trend regime classifications without lookahead bias.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from types import MappingProxyType
from typing import Any, Mapping, Sequence

from src.candlestick import Candle
from src.indicators import (
    MACDValue,
    calculate_atr,
    calculate_ema,
    calculate_macd,
    calculate_rsi,
    calculate_sma,
    validate_candle_series,
    validate_indicator_period,
    validate_macd_periods,
)
from src.market_data import ValidationError


# ==============================================================================
# Domain Types & Constants
# ==============================================================================

REGIME_BULLISH = "BULLISH"
REGIME_BEARISH = "BEARISH"
REGIME_NEUTRAL = "NEUTRAL"
SUPPORTED_REGIMES = (REGIME_BULLISH, REGIME_BEARISH, REGIME_NEUTRAL)


@dataclass(frozen=True)
class MarketAnalysisSnapshot:
    """Immutable market analysis summary container."""

    symbol: str
    timeframe: str
    timestamp: int  # close_time of the latest analyzed candle (epoch ms)
    latest_close: float
    sma: MappingProxyType[int, float | None]
    ema: MappingProxyType[int, float | None]
    rsi: float | None
    macd: MACDValue | None
    atr: float | None
    trend_regime: str
    summary: str

    def __post_init__(self) -> None:
        """Enforce immutability and defensive copies on nested mappings."""
        object.__setattr__(self, "sma", MappingProxyType(dict(self.sma)))
        object.__setattr__(self, "ema", MappingProxyType(dict(self.ema)))


# ==============================================================================
# Market Analyzer
# ==============================================================================

class MarketAnalyzer:
    """Deterministic market analysis engine calculating indicators and trend regimes."""

    def __init__(
        self,
        *,
        sma_periods: Sequence[int] = (20, 50),
        ema_periods: Sequence[int] = (12, 26),
        rsi_period: int = 14,
        macd_fast: int = 12,
        macd_slow: int = 26,
        macd_signal: int = 9,
        atr_period: int = 14,
    ) -> None:
        """Initialize analyzer with validated indicator parameters."""
        if not sma_periods:
            raise ValidationError("sma_periods must not be empty.")
        if not ema_periods:
            raise ValidationError("ema_periods must not be empty.")

        validated_sma = tuple(validate_indicator_period(p, "sma_period") for p in sma_periods)
        unique_sma = sorted(set(validated_sma))
        if len(unique_sma) < 2:
            raise ValidationError(
                f"sma_periods must contain at least two distinct periods for trend analysis, got {sma_periods}."
            )

        self.sma_periods = validated_sma
        self.fast_sma_period = unique_sma[0]   # Shortest configured period
        self.slow_sma_period = unique_sma[-1]  # Longest configured period

        self.ema_periods = tuple(validate_indicator_period(p, "ema_period") for p in ema_periods)
        self.rsi_period = validate_indicator_period(rsi_period, "rsi_period")
        self.macd_fast, self.macd_slow, self.macd_signal = validate_macd_periods(
            macd_fast, macd_slow, macd_signal
        )
        self.atr_period = validate_indicator_period(atr_period, "atr_period")

    def analyze(self, candles: Sequence[Candle]) -> MarketAnalysisSnapshot:
        """Compute technical indicators and classify market trend regime for candle series.

        Args:
            candles: Chronological sequence of validated Candle instances.

        Returns:
            Immutable MarketAnalysisSnapshot with calculated indicators and trend regime.

        Raises:
            ValidationError: If candles is empty, contains non-Candle items, or fails validation.
        """
        if not candles:
            raise ValidationError("Candle sequence cannot be empty for market analysis.")

        validate_candle_series(candles)

        latest_candle = candles[-1]
        symbol = latest_candle.symbol
        timeframe = latest_candle.timeframe
        timestamp = latest_candle.close_time
        latest_close = latest_candle.close_price

        # Calculate SMAs
        sma_values: dict[int, float | None] = {}
        for p in self.sma_periods:
            series = calculate_sma(candles, period=p)
            sma_values[p] = series[-1]

        # Calculate EMAs
        ema_values: dict[int, float | None] = {}
        for p in self.ema_periods:
            series = calculate_ema(candles, period=p)
            ema_values[p] = series[-1]

        # Calculate RSI
        rsi_series = calculate_rsi(candles, period=self.rsi_period)
        latest_rsi = rsi_series[-1]

        # Calculate MACD
        macd_series = calculate_macd(
            candles,
            fast_period=self.macd_fast,
            slow_period=self.macd_slow,
            signal_period=self.macd_signal,
        )
        latest_macd = macd_series[-1] if macd_series else None

        # Calculate ATR
        atr_series = calculate_atr(candles, period=self.atr_period)
        latest_atr = atr_series[-1]

        # Determine Trend Regime
        trend_regime, summary = self._classify_regime(
            latest_close=latest_close,
            sma_values=sma_values,
            ema_values=ema_values,
            latest_rsi=latest_rsi,
            latest_macd=latest_macd,
            latest_atr=latest_atr,
        )

        return MarketAnalysisSnapshot(
            symbol=symbol,
            timeframe=timeframe,
            timestamp=timestamp,
            latest_close=latest_close,
            sma=MappingProxyType(sma_values),
            ema=MappingProxyType(ema_values),
            rsi=latest_rsi,
            macd=latest_macd,
            atr=latest_atr,
            trend_regime=trend_regime,
            summary=summary,
        )

    def analyze_series(self, candles: Sequence[Candle]) -> tuple[MarketAnalysisSnapshot, ...]:
        """Compute technical indicators and classify market trend regimes across an entire candle series.

        Computes indicators in O(N) time over the full sequence, producing a snapshot for each bar k
        that is mathematically identical to calling analyze(candles[: k + 1]).

        Args:
            candles: Chronological sequence of validated Candle instances.

        Returns:
            Tuple of immutable MarketAnalysisSnapshot instances matching len(candles).

        Raises:
            ValidationError: If candles is empty, contains non-Candle items, or fails validation.
        """
        if not candles:
            raise ValidationError("Candle sequence cannot be empty for market analysis.")

        validate_candle_series(candles)

        total_len = len(candles)

        # Calculate all indicator series once over the full candle sequence
        sma_series: dict[int, list[float | None]] = {
            p: calculate_sma(candles, period=p) for p in self.sma_periods
        }
        ema_series: dict[int, list[float | None]] = {
            p: calculate_ema(candles, period=p) for p in self.ema_periods
        }
        rsi_series: list[float | None] = calculate_rsi(candles, period=self.rsi_period)
        macd_series: list[MACDValue] = calculate_macd(
            candles,
            fast_period=self.macd_fast,
            slow_period=self.macd_slow,
            signal_period=self.macd_signal,
        )
        atr_series: list[float | None] = calculate_atr(candles, period=self.atr_period)

        snapshots: list[MarketAnalysisSnapshot] = []
        for k in range(total_len):
            c = candles[k]
            latest_close = c.close_price

            k_sma = {p: sma_series[p][k] for p in self.sma_periods}
            k_ema = {p: ema_series[p][k] for p in self.ema_periods}
            k_rsi = rsi_series[k]
            k_macd = macd_series[k] if macd_series else None
            k_atr = atr_series[k]

            trend_regime, summary = self._classify_regime(
                latest_close=latest_close,
                sma_values=k_sma,
                ema_values=k_ema,
                latest_rsi=k_rsi,
                latest_macd=k_macd,
                latest_atr=k_atr,
            )

            snapshots.append(
                MarketAnalysisSnapshot(
                    symbol=c.symbol,
                    timeframe=c.timeframe,
                    timestamp=c.close_time,
                    latest_close=latest_close,
                    sma=MappingProxyType(k_sma),
                    ema=MappingProxyType(k_ema),
                    rsi=k_rsi,
                    macd=k_macd,
                    atr=k_atr,
                    trend_regime=trend_regime,
                    summary=summary,
                )
            )

        return tuple(snapshots)

    def _classify_regime(
        self,
        latest_close: float,
        sma_values: Mapping[int, float | None],
        ema_values: Mapping[int, float | None],
        latest_rsi: float | None,
        latest_macd: MACDValue | None,
        latest_atr: float | None,
    ) -> tuple[str, str]:
        """Classify trend regime deterministically using latest indicator values.

        Rules:
        1. If any required indicator is None (insufficient history): NEUTRAL.
        2. If ATR == 0.0 (zero market volatility): NEUTRAL.
        3. BULLISH if:
           - latest_close > slow_SMA
           - fast_SMA > slow_SMA
           - MACD line > MACD signal (histogram > 0 with float precision tolerance)
           - RSI > 50.0
        4. BEARISH if:
           - latest_close < slow_SMA
           - fast_SMA < slow_SMA
           - MACD line < MACD signal (histogram < 0 with float precision tolerance)
           - RSI < 50.0
        5. Otherwise: NEUTRAL.
        """
        # Dynamically resolve fast and slow SMA from configured periods
        fast_sma = sma_values.get(self.fast_sma_period)
        slow_sma = sma_values.get(self.slow_sma_period)
        macd_val = latest_macd.macd if latest_macd else None
        signal_val = latest_macd.signal if latest_macd else None
        hist_val = latest_macd.histogram if latest_macd else None

        # Rule 1: Insufficient history -> NEUTRAL
        if (
            fast_sma is None
            or slow_sma is None
            or latest_rsi is None
            or macd_val is None
            or signal_val is None
            or hist_val is None
            or latest_atr is None
        ):
            return (
                REGIME_NEUTRAL,
                "Insufficient candle history to calculate all required indicators; regime classified as NEUTRAL.",
            )

        # Rule 2: Zero volatility check (ATR == 0.0) -> NEUTRAL
        if latest_atr == 0.0 or math.isclose(latest_atr, 0.0, abs_tol=1e-12):
            return (
                REGIME_NEUTRAL,
                "Zero market volatility detected (ATR is 0.0); regime classified as NEUTRAL.",
            )

        # Scale-invariant floating point equality check for MACD vs Signal (BUG-20261011-05).
        # Ensures that sub-epsilon rounding noise (~1e-15) does not falsely create directional bias
        # across different asset price magnitudes when MACD and Signal are mathematically identical.
        is_hist_near_zero = math.isclose(macd_val, signal_val, rel_tol=1e-9, abs_tol=1e-15)
        is_macd_bullish = (macd_val > signal_val) and not is_hist_near_zero
        is_macd_bearish = (macd_val < signal_val) and not is_hist_near_zero

        # Rule 3: Bullish regime
        if (
            latest_close > slow_sma
            and fast_sma > slow_sma
            and is_macd_bullish
            and latest_rsi > 50.0
        ):
            return (
                REGIME_BULLISH,
                f"Bullish regime: price ({latest_close:.2f}) > SMA{self.slow_sma_period} ({slow_sma:.2f}), "
                f"SMA{self.fast_sma_period} ({fast_sma:.2f}) > SMA{self.slow_sma_period}, "
                f"MACD histogram ({hist_val:.4f}) > 0, RSI ({latest_rsi:.1f}) > 50.",
            )

        # Rule 4: Bearish regime
        if (
            latest_close < slow_sma
            and fast_sma < slow_sma
            and is_macd_bearish
            and latest_rsi < 50.0
        ):
            return (
                REGIME_BEARISH,
                f"Bearish regime: price ({latest_close:.2f}) < SMA{self.slow_sma_period} ({slow_sma:.2f}), "
                f"SMA{self.fast_sma_period} ({fast_sma:.2f}) < SMA{self.slow_sma_period}, "
                f"MACD histogram ({hist_val:.4f}) < 0, RSI ({latest_rsi:.1f}) < 50.",
            )

        # Rule 5: Conflicting / mixed conditions -> NEUTRAL
        return (
            REGIME_NEUTRAL,
            "Neutral regime: mixed indicator conditions without clear directional consensus.",
        )
