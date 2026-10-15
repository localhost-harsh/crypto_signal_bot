"""Broader Crypto-Market Context Analysis Module.

Analyzes BTCUSDT trend, momentum, and broader market conditions to evaluate
whether macro crypto environment supports or conflicts with a candidate signal.

Critical Safeguards:
- Circular dependency prevention: Analyzing BTCUSDT directly marks market context as
  a self-reference and does not recursively require BTC context to approve itself.
- Lookahead protection: Enforces timestamp ceiling matching candidate candle close.
- Missing context handling: Records unavailable state explicitly without inventing sentiment.
"""

from __future__ import annotations

import logging
import math
from dataclasses import dataclass
from typing import Any, Sequence

from src.candlestick import Candle, CandlestickClient, validate_timeframe
from src.freshness import check_candle_freshness
from src.indicators import calculate_macd, calculate_rsi, calculate_sma, extract_close_prices
from src.market_data import ValidationError, validate_symbol
from src.signals import (
    REGIME_BEARISH,
    REGIME_BULLISH,
    REGIME_NEUTRAL,
    SIGNAL_BUY,
    SIGNAL_SELL,
)

logger = logging.getLogger(__name__)

BENCHMARK_BTC_SYMBOL = "BTCUSDT"
MIN_BTC_CANDLES = 30


# ==============================================================================
# Domain Models
# ==============================================================================

@dataclass(frozen=True)
class MarketContextEvidence:
    """Immutable broader crypto-market context evidence container."""

    candidate_symbol: str
    btc_symbol: str
    btc_regime: str                     # BULLISH, BEARISH, NEUTRAL, or UNKNOWN
    btc_rsi: float | None
    btc_macd_hist: float | None
    btc_close: float | None
    supports_signal: bool               # True if BTC movement is favorable or neutral
    is_conflicting: bool                # True if BTC movement directly opposes candidate
    is_self_reference: bool             # True when candidate IS BTCUSDT
    relative_strength_vs_btc: float | None  # 20-candle return diff (candidate % - BTC %)
    status: str                         # "SUPPORTIVE", "NEUTRAL", "CONFLICTING", "SELF_REFERENCE", "UNAVAILABLE"
    summary: str

    def to_dict(self) -> dict[str, Any]:
        """Serialize market context evidence to dictionary."""
        return {
            "candidate_symbol": self.candidate_symbol,
            "btc_symbol": self.btc_symbol,
            "btc_regime": self.btc_regime,
            "btc_rsi": self.btc_rsi,
            "btc_macd_hist": self.btc_macd_hist,
            "btc_close": self.btc_close,
            "supports_signal": self.supports_signal,
            "is_conflicting": self.is_conflicting,
            "is_self_reference": self.is_self_reference,
            "relative_strength_vs_btc": self.relative_strength_vs_btc,
            "status": self.status,
            "summary": self.summary,
        }


# ==============================================================================
# Market Context Analyzer
# ==============================================================================

class MarketContextAnalyzer:
    """Evaluates macro crypto market health and alignment via BTC benchmark."""

    def __init__(
        self,
        candlestick_client: CandlestickClient | None = None,
        *,
        btc_symbol: str = BENCHMARK_BTC_SYMBOL,
    ) -> None:
        """Initialize market context analyzer.

        Args:
            candlestick_client: Injected CandlestickClient for retrieving BTC data.
            btc_symbol: Market benchmark symbol (default: 'BTCUSDT').
        """
        self._client = candlestick_client
        self._btc_symbol = validate_symbol(btc_symbol)

    def evaluate_context(
        self,
        candidate_symbol: str,
        candidate_direction: str,
        timeframe: str,
        *,
        candidate_candles: Sequence[Candle] | None = None,
        btc_candles: Sequence[Candle] | None = None,
        reference_time_ms: int | None = None,
    ) -> MarketContextEvidence:
        """Evaluate market context alignment for a candidate coin and direction.

        Args:
            candidate_symbol: Symbol of candidate trading pair.
            candidate_direction: Proposed direction ("BUY" or "SELL").
            timeframe: Candle interval (e.g. "5m", "15m", "1h").
            candidate_candles: Optional candidate candle history (for relative strength).
            btc_candles: Optional pre-fetched BTC candle series.
            reference_time_ms: Reference timestamp to prevent lookahead bias.

        Returns:
            Validated immutable MarketContextEvidence instance.
        """
        norm_sym = validate_symbol(candidate_symbol)
        norm_tf = validate_timeframe(timeframe)

        # 1. Circular Dependency Guardrail: BTC self-reference
        if norm_sym == self._btc_symbol or norm_sym.startswith("BTC"):
            return MarketContextEvidence(
                candidate_symbol=norm_sym,
                btc_symbol=self._btc_symbol,
                btc_regime="SELF_BENCHMARK",
                btc_rsi=None,
                btc_macd_hist=None,
                btc_close=None,
                supports_signal=True,
                is_conflicting=False,
                is_self_reference=True,
                relative_strength_vs_btc=0.0,
                status="SELF_REFERENCE",
                summary="Market context is self-referential for benchmark asset (BTCUSDT).",
            )

        # 2. Ingest BTC candlestick data
        active_btc_candles: Sequence[Candle] = ()
        if btc_candles is not None:
            active_btc_candles = btc_candles
        elif self._client is not None:
            try:
                fetched = self._client.get_candles(
                    symbol=self._btc_symbol,
                    timeframe=norm_tf,
                    limit=max(50, MIN_BTC_CANDLES + 10),
                    now_ms=reference_time_ms,
                    closed_only=True,
                )
                if isinstance(fetched, (list, tuple)):
                    active_btc_candles = fetched
            except Exception as exc:
                logger.warning(
                    "Error fetching BTC market context candles for %s: %s",
                    self._btc_symbol,
                    exc,
                )

        # Filter confirmed closed candles within reference boundary
        closed_btc = [
            c
            for c in active_btc_candles
            if isinstance(c, Candle)
            and c.is_closed
            and (reference_time_ms is None or c.close_time <= reference_time_ms)
        ]

        if len(closed_btc) < MIN_BTC_CANDLES:
            return MarketContextEvidence(
                candidate_symbol=norm_sym,
                btc_symbol=self._btc_symbol,
                btc_regime="UNKNOWN",
                btc_rsi=None,
                btc_macd_hist=None,
                btc_close=None,
                supports_signal=False,
                is_conflicting=False,
                is_self_reference=False,
                relative_strength_vs_btc=None,
                status="UNAVAILABLE",
                summary="BTC market context unavailable (insufficient closed candles).",
            )

        latest_btc = closed_btc[-1]

        # Check freshness of BTC candle
        freshness_rep = check_candle_freshness(
            latest_btc,
            reference_time_ms=reference_time_ms,
            timeframe_aware=True,
        )
        if not freshness_rep.is_fresh:
            return MarketContextEvidence(
                candidate_symbol=norm_sym,
                btc_symbol=self._btc_symbol,
                btc_regime="STALE",
                btc_rsi=None,
                btc_macd_hist=None,
                btc_close=latest_btc.close_price,
                supports_signal=False,
                is_conflicting=False,
                is_self_reference=False,
                relative_strength_vs_btc=None,
                status="UNAVAILABLE",
                summary="BTC benchmark data is stale; macro context unavailable.",
            )

        # Compute BTC indicators
        close_prices = extract_close_prices(closed_btc)
        sma20 = calculate_sma(close_prices, period=20)[-1]
        sma50 = calculate_sma(close_prices, period=50)[-1] if len(closed_btc) >= 50 else None
        rsi = calculate_rsi(close_prices, period=14)[-1]
        macd_val = calculate_macd(close_prices, fast_period=12, slow_period=26, signal_period=9)[-1]
        macd_hist = macd_val.histogram if macd_val is not None else None

        btc_close = latest_btc.close_price

        # Determine BTC regime
        if sma20 is not None and btc_close > sma20:
            if sma50 is not None and sma20 > sma50:
                btc_regime = REGIME_BULLISH
            else:
                btc_regime = REGIME_BULLISH if (rsi is not None and rsi >= 50.0) else REGIME_NEUTRAL
        elif sma20 is not None and btc_close < sma20:
            if sma50 is not None and sma20 < sma50:
                btc_regime = REGIME_BEARISH
            else:
                btc_regime = REGIME_BEARISH if (rsi is not None and rsi <= 50.0) else REGIME_NEUTRAL
        else:
            btc_regime = REGIME_NEUTRAL

        # Compute Relative Strength vs BTC over 20-candle window
        rel_strength: float | None = None
        if candidate_candles and len(candidate_candles) >= 20 and len(closed_btc) >= 20:
            try:
                c_start = candidate_candles[-20].close_price
                c_end = candidate_candles[-1].close_price
                b_start = closed_btc[-20].close_price
                b_end = closed_btc[-1].close_price
                if c_start > 0 and b_start > 0:
                    cand_pct = (c_end - c_start) / c_start * 100.0
                    btc_pct = (b_end - b_start) / b_start * 100.0
                    rel_strength = round(cand_pct - btc_pct, 2)
            except Exception:
                rel_strength = None

        # Determine alignment with candidate direction
        supports = False
        conflicts = False

        if candidate_direction == SIGNAL_BUY:
            if btc_regime == REGIME_BULLISH:
                supports = True
            elif btc_regime == REGIME_NEUTRAL:
                supports = True if (macd_hist is None or macd_hist >= 0.0) else False
            elif btc_regime == REGIME_BEARISH:
                conflicts = True
        elif candidate_direction == SIGNAL_SELL:
            if btc_regime == REGIME_BEARISH:
                supports = True
            elif btc_regime == REGIME_NEUTRAL:
                supports = True if (macd_hist is None or macd_hist <= 0.0) else False
            elif btc_regime == REGIME_BULLISH:
                conflicts = True

        if conflicts:
            status = "CONFLICTING"
        elif supports:
            status = "SUPPORTIVE"
        else:
            status = "NEUTRAL"

        rs_str = f", 20-bar RS vs BTC: {rel_strength:+.2f}%" if rel_strength is not None else ""
        rsi_str = f", RSI: {rsi:.1f}" if rsi is not None else ""

        summary = (
            f"Market Context ({status}): BTC regime is {btc_regime} "
            f"(${btc_close:,.2f}{rsi_str}{rs_str})."
        )

        return MarketContextEvidence(
            candidate_symbol=norm_sym,
            btc_symbol=self._btc_symbol,
            btc_regime=btc_regime,
            btc_rsi=rsi,
            btc_macd_hist=macd_hist,
            btc_close=btc_close,
            supports_signal=supports,
            is_conflicting=conflicts,
            is_self_reference=False,
            relative_strength_vs_btc=rel_strength,
            status=status,
            summary=summary,
        )
