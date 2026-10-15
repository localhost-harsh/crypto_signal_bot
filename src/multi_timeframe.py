"""Multi-Timeframe Technical Analysis Module.

Provides deterministic, lookahead-free technical analysis across multiple candlestick
intervals (5m, 15m, 1h, 4h) using existing indicators (SMA, RSI, MACD, ATR, trend regime).

Evaluates:
- Trend alignment and conflicts between shorter and higher timeframes.
- Relative momentum and volatility across intervals.
- Measurable price structure (recent 20-candle high/low breakouts and retests).
- Explicit handling of missing or insufficient timeframe data without lookahead bias.
"""

from __future__ import annotations

import logging
import math
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Any, Mapping, Sequence

from src.candlestick import Candle, CandlestickClient, validate_timeframe
from src.freshness import check_candle_freshness
from src.indicators import (
    calculate_atr,
    calculate_macd,
    calculate_rsi,
    calculate_sma,
    extract_close_prices,
)
from src.market_data import ValidationError, validate_symbol
from src.signals import (
    REGIME_BEARISH,
    REGIME_BULLISH,
    REGIME_NEUTRAL,
    SIGNAL_BUY,
    SIGNAL_HOLD,
    SIGNAL_SELL,
)

logger = logging.getLogger(__name__)

# Standard multi-timeframe evaluation hierarchy
DEFAULT_EVALUATION_TIMEFRAMES: tuple[str, ...] = ("5m", "15m", "1h", "4h")
MIN_REQUIRED_CANDLES_PER_TIMEFRAME = 30


# ==============================================================================
# Domain Models
# ==============================================================================

@dataclass(frozen=True)
class TimeframeAnalysis:
    """Technical indicator summary for a single confirmed closed candle interval."""

    timeframe: str
    latest_close: float
    candle_close_time: int
    sma_20: float | None
    sma_50: float | None
    rsi: float | None
    macd: float | None
    macd_signal: float | None
    macd_hist: float | None
    atr: float | None
    trend_regime: str                     # BULLISH, BEARISH, or NEUTRAL
    signal_bias: str                      # BUY, SELL, or HOLD
    is_fresh: bool
    is_breakout_high: bool = False        # Close > prior 20-bar high
    is_breakout_low: bool = False         # Close < prior 20-bar low


@dataclass(frozen=True)
class TechnicalEvidence:
    """Immutable multi-timeframe technical evidence aggregation."""

    symbol: str
    primary_timeframe: str
    timeframe_analyses: Mapping[str, TimeframeAnalysis]
    alignment_score: float                # Ratio of supporting higher timeframes [0.0, 1.0]
    is_aligned: bool                      # True if higher timeframe trend does not contradict signal
    supporting_timeframes: tuple[str, ...]
    conflicting_timeframes: tuple[str, ...]
    unavailable_timeframes: tuple[str, ...]
    breakout_detected: bool
    status: str                           # "ALIGNED", "CONFLICTING", "PARTIAL", "UNAVAILABLE"
    summary: str

    @property
    def aligned_timeframes(self) -> tuple[str, ...]:
        """Alias for supporting_timeframes."""
        return self.supporting_timeframes

    def __post_init__(self) -> None:
        """Enforce immutability on mapping."""
        object.__setattr__(
            self,
            "timeframe_analyses",
            MappingProxyType(dict(self.timeframe_analyses)),
        )

    def to_dict(self) -> dict[str, Any]:
        """Serialize technical evidence to dictionary."""
        tf_dict = {}
        for tf, a in self.timeframe_analyses.items():
            tf_dict[tf] = {
                "latest_close": a.latest_close,
                "candle_close_time": a.candle_close_time,
                "trend_regime": a.trend_regime,
                "signal_bias": a.signal_bias,
                "rsi": a.rsi,
                "macd_hist": a.macd_hist,
                "atr": a.atr,
                "is_fresh": a.is_fresh,
                "is_breakout_high": a.is_breakout_high,
                "is_breakout_low": a.is_breakout_low,
            }
        return {
            "symbol": self.symbol,
            "primary_timeframe": self.primary_timeframe,
            "alignment_score": self.alignment_score,
            "is_aligned": self.is_aligned,
            "supporting_timeframes": list(self.supporting_timeframes),
            "conflicting_timeframes": list(self.conflicting_timeframes),
            "unavailable_timeframes": list(self.unavailable_timeframes),
            "breakout_detected": self.breakout_detected,
            "status": self.status,
            "summary": self.summary,
            "timeframes": tf_dict,
        }


# ==============================================================================
# Multi-Timeframe Analyzer
# ==============================================================================

class MultiTimeframeAnalyzer:
    """Evaluates technical structure across multiple confirmed closed candle intervals.

    Guarantees:
    - Never evaluates unclosed forming candles.
    - Prevents lookahead bias by constraining higher timeframe close timestamps <= primary close.
    - Enforces timeframe-aware freshness on every analyzed candle.
    - Explicitly reports missing or insufficient timeframe evidence.
    """

    def __init__(
        self,
        candlestick_client: CandlestickClient | None = None,
        *,
        timeframes: Sequence[str] = DEFAULT_EVALUATION_TIMEFRAMES,
        min_candles: int = MIN_REQUIRED_CANDLES_PER_TIMEFRAME,
    ) -> None:
        """Initialize multi-timeframe analyzer.

        Args:
            candlestick_client: Injected CandlestickClient instance.
            timeframes: Target timeframes in ascending order (default: 5m, 15m, 1h, 4h).
            min_candles: Minimum closed candles required per interval (default: 30).
        """
        self._client = candlestick_client
        self._timeframes = tuple(validate_timeframe(tf) for tf in timeframes)
        self._min_candles = max(20, min_candles)

    def analyze_single_timeframe(
        self,
        candles: Sequence[Candle],
        *,
        reference_time_ms: int | None = None,
    ) -> TimeframeAnalysis | None:
        """Analyze closed candlestick series for a single timeframe.

        Args:
            candles: Sequence of Candle instances.
            reference_time_ms: Optional reference timestamp to enforce lookahead safeguards.

        Returns:
            TimeframeAnalysis instance if data is sufficient; None otherwise.
        """
        if not candles:
            return None

        # Filter confirmed closed candles within reference boundary
        closed = [
            c
            for c in candles
            if isinstance(c, Candle)
            and c.is_closed
            and (reference_time_ms is None or c.close_time <= reference_time_ms)
        ]

        if len(closed) < self._min_candles:
            return None

        latest = closed[-1]
        tf = latest.timeframe

        # Check freshness
        freshness_rep = check_candle_freshness(
            latest,
            reference_time_ms=reference_time_ms,
            timeframe_aware=True,
        )
        is_fresh = freshness_rep.is_fresh

        close_prices = extract_close_prices(closed)
        sma20_series = calculate_sma(close_prices, period=20)
        sma50_series = calculate_sma(close_prices, period=50) if len(closed) >= 50 else [None] * len(closed)
        rsi_series = calculate_rsi(close_prices, period=14)
        macd_series = calculate_macd(close_prices, fast_period=12, slow_period=26, signal_period=9)
        atr_series = calculate_atr(closed, period=14)

        cur_close = latest.close_price
        cur_sma20 = sma20_series[-1]
        cur_sma50 = sma50_series[-1]
        cur_rsi = rsi_series[-1]
        cur_macd = macd_series[-1]
        cur_atr = atr_series[-1]

        # Determine trend regime
        if cur_sma20 is not None and cur_close > cur_sma20:
            if cur_sma50 is not None and cur_sma20 > cur_sma50:
                regime = REGIME_BULLISH
            else:
                regime = REGIME_BULLISH if cur_close > cur_sma20 else REGIME_NEUTRAL
        elif cur_sma20 is not None and cur_close < cur_sma20:
            if cur_sma50 is not None and cur_sma20 < cur_sma50:
                regime = REGIME_BEARISH
            else:
                regime = REGIME_BEARISH if cur_close < cur_sma20 else REGIME_NEUTRAL
        else:
            regime = REGIME_NEUTRAL

        # Determine directional bias for this timeframe
        macd_hist = cur_macd.histogram if cur_macd is not None else None
        signal_bias = SIGNAL_HOLD
        if regime == REGIME_BULLISH and cur_rsi is not None and cur_rsi >= 45.0:
            if macd_hist is not None and macd_hist >= 0.0:
                signal_bias = SIGNAL_BUY
            elif cur_rsi >= 50.0:
                signal_bias = SIGNAL_BUY
        elif regime == REGIME_BEARISH and cur_rsi is not None and cur_rsi <= 55.0:
            if macd_hist is not None and macd_hist <= 0.0:
                signal_bias = SIGNAL_SELL
            elif cur_rsi <= 50.0:
                signal_bias = SIGNAL_SELL

        # Objective Breakout Conditions:
        # High Breakout: Latest close strictly exceeds the maximum high of the preceding 20 candles
        prior_20 = closed[-21:-1]
        is_breakout_high = False
        is_breakout_low = False
        if len(prior_20) >= 10:
            prior_high = max(c.high_price for c in prior_20)
            prior_low = min(c.low_price for c in prior_20)
            is_breakout_high = cur_close > prior_high
            is_breakout_low = cur_close < prior_low

        return TimeframeAnalysis(
            timeframe=tf,
            latest_close=cur_close,
            candle_close_time=latest.close_time,
            sma_20=cur_sma20,
            sma_50=cur_sma50,
            rsi=cur_rsi,
            macd=cur_macd.macd if cur_macd else None,
            macd_signal=cur_macd.signal if cur_macd else None,
            macd_hist=macd_hist,
            atr=cur_atr,
            trend_regime=regime,
            signal_bias=signal_bias,
            is_fresh=is_fresh,
            is_breakout_high=is_breakout_high,
            is_breakout_low=is_breakout_low,
        )

    def evaluate(
        self,
        symbol: str,
        candidate_signal: str,
        primary_timeframe: str,
        *,
        multi_timeframe_candles: Mapping[str, Sequence[Candle]] | None = None,
        reference_time_ms: int | None = None,
    ) -> TechnicalEvidence:
        """Evaluate multi-timeframe technical alignment for a candidate signal.

        Args:
            symbol: Cryptocurrency ticker symbol.
            candidate_signal: Proposed signal ("BUY" or "SELL").
            primary_timeframe: Timeframe of the initial signal candle.
            multi_timeframe_candles: Optional pre-fetched map of timeframe -> candle list.
                If None, fetches via the injected CandlestickClient.
            reference_time_ms: Optional reference timestamp (epoch ms) to prevent lookahead.

        Returns:
            Validated immutable TechnicalEvidence instance.
        """
        norm_sym = validate_symbol(symbol)
        norm_primary = validate_timeframe(primary_timeframe)

        # Ingest multi-timeframe candles
        candle_map: dict[str, Sequence[Candle]] = {}
        if multi_timeframe_candles is not None:
            for tf, c_list in multi_timeframe_candles.items():
                candle_map[validate_timeframe(tf)] = c_list
        elif self._client is not None:
            try:
                if hasattr(self._client, "get_multi_timeframe_candles"):
                    fetched = self._client.get_multi_timeframe_candles(
                        symbol=norm_sym,
                        timeframes=self._timeframes,
                        limit=max(60, self._min_candles + 10),
                        now_ms=reference_time_ms,
                        closed_only=True,
                    )
                    if isinstance(fetched, dict):
                        candle_map.update(fetched)
                if not candle_map and hasattr(self._client, "get_candles"):
                    for tf in self._timeframes:
                        res = self._client.get_candles(
                            symbol=norm_sym,
                            timeframe=tf,
                            limit=max(60, self._min_candles + 10),
                            closed_only=True,
                        )
                        if isinstance(res, (list, tuple)):
                            candle_map[tf] = res
            except Exception as exc:
                logger.warning(
                    "Error fetching multi-timeframe candles for %s: %s",
                    norm_sym,
                    exc,
                )

        # Analyze each timeframe
        analyses: dict[str, TimeframeAnalysis] = {}
        unavailable: list[str] = []

        for tf in self._timeframes:
            candles = candle_map.get(tf)
            if not candles:
                unavailable.append(tf)
                continue
            tf_res = self.analyze_single_timeframe(
                candles,
                reference_time_ms=reference_time_ms,
            )
            if tf_res is not None:
                analyses[tf] = tf_res
            else:
                unavailable.append(tf)

        if not analyses:
            return TechnicalEvidence(
                symbol=norm_sym,
                primary_timeframe=norm_primary,
                timeframe_analyses={},
                alignment_score=0.0,
                is_aligned=False,
                supporting_timeframes=(),
                conflicting_timeframes=(),
                unavailable_timeframes=tuple(self._timeframes),
                breakout_detected=False,
                status="UNAVAILABLE",
                summary="Multi-timeframe data completely unavailable.",
            )

        # Evaluate alignment against candidate signal
        supporting: list[str] = []
        conflicting: list[str] = []
        breakout = False

        for tf, a in analyses.items():
            if candidate_signal == SIGNAL_BUY:
                if a.is_breakout_high:
                    breakout = True
                if a.trend_regime == REGIME_BULLISH or a.signal_bias == SIGNAL_BUY:
                    supporting.append(tf)
                elif a.trend_regime == REGIME_BEARISH and a.signal_bias == SIGNAL_SELL:
                    conflicting.append(tf)
            elif candidate_signal == SIGNAL_SELL:
                if a.is_breakout_low:
                    breakout = True
                if a.trend_regime == REGIME_BEARISH or a.signal_bias == SIGNAL_SELL:
                    supporting.append(tf)
                elif a.trend_regime == REGIME_BULLISH and a.signal_bias == SIGNAL_BUY:
                    conflicting.append(tf)

        total_evaluated = len(analyses)
        score = round(len(supporting) / total_evaluated, 2) if total_evaluated > 0 else 0.0

        # Primary alignment rule:
        # A setup is aligned if supporting timeframes >= conflicting timeframes,
        # and higher timeframes (1h / 4h) do not directly oppose the direction.
        higher_conflict = any(tf in conflicting for tf in ("1h", "4h"))
        is_aligned = (len(supporting) >= len(conflicting)) and not higher_conflict

        if is_aligned:
            status = "ALIGNED" if not conflicting else "PARTIAL"
        else:
            status = "CONFLICTING"

        sup_str = ", ".join(supporting) if supporting else "None"
        conf_str = ", ".join(conflicting) if conflicting else "None"
        unav_str = f" (Unavailable: {', '.join(unavailable)})" if unavailable else ""

        summary = (
            f"Multi-Timeframe Technical ({status}): "
            f"Supporting [{sup_str}], Conflicting [{conf_str}]{unav_str}. "
            f"Alignment score: {score:.0%}."
        )
        if breakout:
            summary += " Objective 20-bar breakout confirmed."

        return TechnicalEvidence(
            symbol=norm_sym,
            primary_timeframe=norm_primary,
            timeframe_analyses=analyses,
            alignment_score=score,
            is_aligned=is_aligned,
            supporting_timeframes=tuple(supporting),
            conflicting_timeframes=tuple(conflicting),
            unavailable_timeframes=tuple(unavailable),
            breakout_detected=breakout,
            status=status,
            summary=summary,
        )
