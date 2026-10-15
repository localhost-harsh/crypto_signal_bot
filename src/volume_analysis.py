"""Volume and Market Activity Analysis Module.

Provides deterministic, lookahead-free volume analysis on confirmed closed candlestick data.
Evaluates:
- Current volume relative to a rolling 20-period historical baseline (RVOL).
- Volume expansion and confirmation during directional price moves.
- Volume divergence/deficiency (price moving on drying volume).
- Climax volume spikes requiring additional caution.
- Liquidity context from public 24-hour exchange quote volume.
"""

from __future__ import annotations

import logging
import math
from dataclasses import dataclass
from typing import Any, Sequence

from src.candlestick import Candle
from src.indicators import calculate_sma
from src.market_data import ValidationError, validate_symbol
from src.market_discovery import MarketMetadata
from src.signals import SIGNAL_BUY, SIGNAL_SELL

logger = logging.getLogger(__name__)

DEFAULT_VOLUME_BASELINE_PERIOD = 20
EXPANSION_THRESHOLD = 1.20
BREAKOUT_THRESHOLD = 1.00
DEFICIENCY_THRESHOLD = 0.60
CLIMAX_THRESHOLD = 3.50


# ==============================================================================
# Domain Models
# ==============================================================================

@dataclass(frozen=True)
class VolumeEvidence:
    """Immutable volume and market activity evidence container."""

    symbol: str
    timeframe: str
    current_volume: float
    baseline_volume: float
    relative_volume: float               # RVOL = current_volume / baseline_volume
    is_volume_expansion: bool            # RVOL >= 1.20
    is_breakout_supported: bool          # RVOL >= 1.00
    is_volume_deficient: bool            # RVOL < 0.60 (warning: lack of participant interest)
    is_climax_volume: bool               # RVOL >= 3.50 (caution: exhaustion or news spike)
    volume_trend: str                    # INCREASING, DECREASING, or STABLE
    liquidity_24h_quote: float | None    # 24h quote volume from public metadata
    status: str                          # "CONFIRMED", "DEFICIENT", "CLIMAX", "UNAVAILABLE"
    summary: str

    def to_dict(self) -> dict[str, Any]:
        """Serialize volume evidence to dictionary."""
        return {
            "symbol": self.symbol,
            "timeframe": self.timeframe,
            "current_volume": self.current_volume,
            "baseline_volume": self.baseline_volume,
            "relative_volume": self.relative_volume,
            "is_volume_expansion": self.is_volume_expansion,
            "is_breakout_supported": self.is_breakout_supported,
            "is_volume_deficient": self.is_volume_deficient,
            "is_climax_volume": self.is_climax_volume,
            "volume_trend": self.volume_trend,
            "liquidity_24h_quote": self.liquidity_24h_quote,
            "status": self.status,
            "summary": self.summary,
        }


# ==============================================================================
# Volume Analyzer
# ==============================================================================

class VolumeAnalyzer:
    """Analyzes volume dynamics and liquidity on historical closed candlestick data."""

    def __init__(
        self,
        *,
        baseline_period: int = DEFAULT_VOLUME_BASELINE_PERIOD,
        expansion_threshold: float = EXPANSION_THRESHOLD,
        deficiency_threshold: float = DEFICIENCY_THRESHOLD,
        climax_threshold: float = CLIMAX_THRESHOLD,
    ) -> None:
        """Initialize volume analyzer.

        Args:
            baseline_period: Rolling window size for volume baseline SMA (default: 20).
            expansion_threshold: Minimum RVOL for volume expansion (default: 1.20).
            deficiency_threshold: Maximum RVOL for volume deficiency (default: 0.60).
            climax_threshold: Minimum RVOL for abnormal climax spike (default: 3.50).
        """
        if baseline_period < 5:
            raise ValidationError(f"baseline_period must be >= 5, got {baseline_period}.")
        self._baseline_period = baseline_period
        self._expansion_threshold = expansion_threshold
        self._deficiency_threshold = deficiency_threshold
        self._climax_threshold = climax_threshold

    def analyze_volume(
        self,
        candles: Sequence[Candle],
        candidate_direction: str,
        *,
        market_metadata: MarketMetadata | None = None,
        reference_time_ms: int | None = None,
    ) -> VolumeEvidence:
        """Evaluate volume dynamics and confirmation for a candidate signal.

        Args:
            candles: Chronological sequence of Candle instances.
            candidate_direction: Signal direction ("BUY" or "SELL").
            market_metadata: Optional public exchange metadata (providing 24h volume).
            reference_time_ms: Optional reference timestamp (epoch ms) to prevent lookahead.

        Returns:
            Validated immutable VolumeEvidence instance.
        """
        # 1. Closed candle validation
        closed = [
            c
            for c in candles
            if isinstance(c, Candle)
            and c.is_closed
            and (reference_time_ms is None or c.close_time <= reference_time_ms)
        ]

        if not closed or len(closed) < self._baseline_period:
            sym = closed[0].symbol if closed else "UNKNOWN"
            tf = closed[0].timeframe if closed else "UNKNOWN"
            return VolumeEvidence(
                symbol=sym,
                timeframe=tf,
                current_volume=0.0,
                baseline_volume=0.0,
                relative_volume=0.0,
                is_volume_expansion=False,
                is_breakout_supported=False,
                is_volume_deficient=True,
                is_climax_volume=False,
                volume_trend="UNKNOWN",
                liquidity_24h_quote=market_metadata.quote_volume_24h if market_metadata else None,
                status="UNAVAILABLE",
                summary="Insufficient closed candle history for rolling volume baseline.",
            )

        latest_candle = closed[-1]
        sym = latest_candle.symbol
        tf = latest_candle.timeframe

        # Extract volume values and validate
        volumes: list[float] = []
        for c in closed:
            v = float(c.volume)
            if not math.isfinite(v) or v < 0.0:
                raise ValidationError(f"Invalid candle volume encountered: {v!r}.")
            volumes.append(v)

        cur_vol = volumes[-1]

        # Check for completely flat or zero volume series
        if all(v <= 0.0 for v in volumes[-self._baseline_period:]):
            return VolumeEvidence(
                symbol=sym,
                timeframe=tf,
                current_volume=0.0,
                baseline_volume=0.0,
                relative_volume=0.0,
                is_volume_expansion=False,
                is_breakout_supported=False,
                is_volume_deficient=True,
                is_climax_volume=False,
                volume_trend="ZERO",
                liquidity_24h_quote=market_metadata.quote_volume_24h if market_metadata else None,
                status="DEFICIENT",
                summary="Zero market volume recorded across baseline window.",
            )

        # Baseline volume: 20-period SMA excluding the current bar to prevent self-contamination
        baseline_slice = volumes[-self._baseline_period - 1 : -1] if len(volumes) > self._baseline_period else volumes[-self._baseline_period :]
        baseline_vol = sum(baseline_slice) / len(baseline_slice) if baseline_slice else cur_vol

        if baseline_vol <= 0.0:
            rvol = 1.0 if cur_vol > 0.0 else 0.0
        else:
            rvol = round(cur_vol / baseline_vol, 2)

        # Volume Trend: compare short 5-period SMA with baseline
        short_slice = volumes[-5:]
        short_sma = sum(short_slice) / len(short_slice) if short_slice else cur_vol
        if short_sma > baseline_vol * 1.15:
            vol_trend = "INCREASING"
        elif short_sma < baseline_vol * 0.85:
            vol_trend = "DECREASING"
        else:
            vol_trend = "STABLE"

        is_expansion = rvol >= self._expansion_threshold
        is_breakout_supp = rvol >= BREAKOUT_THRESHOLD
        is_deficient = rvol < self._deficiency_threshold
        is_climax = rvol >= self._climax_threshold

        # Status determination
        if is_climax:
            status = "CLIMAX"
            status_desc = f"Climax volume spike ({rvol:.2f}x baseline) — potential exhaustion"
        elif is_expansion:
            status = "CONFIRMED"
            status_desc = f"Strong volume expansion ({rvol:.2f}x baseline)"
        elif is_breakout_supp:
            status = "CONFIRMED"
            status_desc = f"Healthy volume confirmation ({rvol:.2f}x baseline)"
        elif is_deficient:
            status = "DEFICIENT"
            status_desc = f"Deficient volume ({rvol:.2f}x baseline) — lack of participant momentum"
        else:
            status = "NEUTRAL"
            status_desc = f"Normal volume activity ({rvol:.2f}x baseline)"

        liq_24h = market_metadata.quote_volume_24h if market_metadata else None
        liq_note = f", 24h quote volume: ${liq_24h:,.0f}" if liq_24h is not None else ""

        summary = (
            f"Volume Analysis ({status}): {status_desc}, "
            f"trend is {vol_trend}{liq_note}."
        )

        return VolumeEvidence(
            symbol=sym,
            timeframe=tf,
            current_volume=round(cur_vol, 4),
            baseline_volume=round(baseline_vol, 4),
            relative_volume=rvol,
            is_volume_expansion=is_expansion,
            is_breakout_supported=is_breakout_supp,
            is_volume_deficient=is_deficient,
            is_climax_volume=is_climax,
            volume_trend=vol_trend,
            liquidity_24h_quote=liq_24h,
            status=status,
            summary=summary,
        )
