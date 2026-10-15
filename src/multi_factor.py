"""Multi-Factor Crypto Intelligence Engine and Decision Policy.

Aggregates technical indicator evidence, volume analysis, broader market context (BTC),
and verified coin-specific news to approve or reject candidate BUY and SELL signals.

Decision Outcomes:
- BUY: Baseline BUY approved with multi-factor confluence.
- SELL: Baseline SELL approved with multi-factor confluence.
- NO_TRADE: Candidate rejected due to conflicting evidence, deficient volume, or macro headwinds.

Rules & Safeguards:
- Missing evidence is never treated as positive confirmation.
- Baseline strategy (SignalEngine) remains foundational; multi-factor engine is a strict approval layer.
- Evidence score is explicitly labeled as an empirical evidence metric, NOT an arbitrary probability of success.
- Transparent rejection reasons explain why a setup was rejected.
"""

from __future__ import annotations

import logging
import math
import time
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Any, Mapping, Sequence

from src.candlestick import Candle, CandlestickClient, validate_timeframe
from src.market_data import ValidationError, validate_symbol
from src.market_context import MarketContextAnalyzer, MarketContextEvidence
from src.market_discovery import MarketMetadata
from src.multi_timeframe import MultiTimeframeAnalyzer, TechnicalEvidence
from src.news_sentiment import NewsEvidence, NewsSentimentAnalyzer
from src.signals import SIGNAL_BUY, SIGNAL_HOLD, SIGNAL_SELL, TradingSignal
from src.volume_analysis import VolumeAnalyzer, VolumeEvidence

logger = logging.getLogger(__name__)

DECISION_BUY = "BUY"
DECISION_SELL = "SELL"
DECISION_NO_TRADE = "NO_TRADE"


# ==============================================================================
# Configuration & Policy
# ==============================================================================

@dataclass(frozen=True)
class MultiFactorPolicy:
    """Configurable decision policy governing multi-factor signal approval.

    Attributes:
        require_mtf_alignment: If True, higher timeframes must not directly contradict signal direction.
        require_volume_confirmation: If True, rejects signals with severely deficient or zero volume.
        require_market_context_alignment: If True, rejects signals where BTC is strongly opposing.
        reject_on_conflicting_news: If True, verified breaking opposing news rejects the setup.
        allow_missing_news: If True, news being unavailable does not block a technically aligned setup.
        min_evidence_score: Minimum required composite evidence score [0..100] for approval (default: 60.0).
        reject_on_climax_volume: If True, abnormal climax volume spikes reject the signal (default: False).
    """

    require_mtf_alignment: bool = True
    require_volume_confirmation: bool = True
    require_market_context_alignment: bool = True
    reject_on_conflicting_news: bool = True
    allow_missing_news: bool = True
    min_evidence_score: float = 60.0
    reject_on_climax_volume: bool = False

    def __post_init__(self) -> None:
        """Validate policy configuration bounds strictly."""
        if (
            isinstance(self.min_evidence_score, bool)
            or not isinstance(self.min_evidence_score, (int, float))
            or not math.isfinite(self.min_evidence_score)
            or not (0.0 <= self.min_evidence_score <= 100.0)
        ):
            raise ValidationError(
                f"min_evidence_score must be a float between 0.0 and 100.0, got {self.min_evidence_score!r}."
            )
        object.__setattr__(self, "min_evidence_score", float(self.min_evidence_score))


# ==============================================================================
# Domain Models
# ==============================================================================

@dataclass(frozen=True)
class MultiFactorAnalysisResult:
    """Immutable multi-factor evaluation result recording all evidence and final decision."""

    symbol: str
    timeframe: str
    baseline_signal: str
    final_decision: str                   # "BUY", "SELL", or "NO_TRADE"
    is_approved: bool                     # True if baseline signal is approved
    evidence_score: float                 # Evidence confluence metric [0.0, 100.0]
    approval_reason: str
    rejection_reasons: tuple[str, ...]
    conflicting_factors: tuple[str, ...]
    technical_evidence: TechnicalEvidence
    volume_evidence: VolumeEvidence
    market_context_evidence: MarketContextEvidence
    news_evidence: NewsEvidence
    timestamp_ms: int
    provenance: Mapping[str, Any]

    def __post_init__(self) -> None:
        """Enforce immutability on provenance mapping."""
        object.__setattr__(self, "provenance", MappingProxyType(dict(self.provenance)))

    def to_dict(self) -> dict[str, Any]:
        """Serialize complete analysis result to dictionary."""
        return {
            "symbol": self.symbol,
            "timeframe": self.timeframe,
            "baseline_signal": self.baseline_signal,
            "final_decision": self.final_decision,
            "is_approved": self.is_approved,
            "evidence_score": self.evidence_score,
            "approval_reason": self.approval_reason,
            "rejection_reasons": list(self.rejection_reasons),
            "conflicting_factors": list(self.conflicting_factors),
            "technical_evidence": self.technical_evidence.to_dict(),
            "volume_evidence": self.volume_evidence.to_dict(),
            "market_context_evidence": self.market_context_evidence.to_dict(),
            "news_evidence": self.news_evidence.to_dict(),
            "timestamp_ms": self.timestamp_ms,
            "provenance": dict(self.provenance),
        }


# ==============================================================================
# Multi-Factor Intelligence Engine
# ==============================================================================

class MultiFactorEngine:
    """Evaluates multi-factor evidence confluence for candidate cryptocurrency signals."""

    def __init__(
        self,
        *,
        policy: MultiFactorPolicy | None = None,
        candlestick_client: CandlestickClient | None = None,
        mtf_analyzer: MultiTimeframeAnalyzer | None = None,
        volume_analyzer: VolumeAnalyzer | None = None,
        context_analyzer: MarketContextAnalyzer | None = None,
        news_analyzer: NewsSentimentAnalyzer | None = None,
    ) -> None:
        """Initialize engine with injected analyzers or defaults.

        Args:
            policy: Optional MultiFactorPolicy configuration.
            candlestick_client: Optional CandlestickClient for data retrieval.
            mtf_analyzer: Injected MultiTimeframeAnalyzer instance.
            volume_analyzer: Injected VolumeAnalyzer instance.
            context_analyzer: Injected MarketContextAnalyzer instance.
            news_analyzer: Injected NewsSentimentAnalyzer instance.
        """
        self._policy = policy or MultiFactorPolicy()
        self._client = candlestick_client
        self._mtf_analyzer = mtf_analyzer or MultiTimeframeAnalyzer(candlestick_client)
        self._volume_analyzer = volume_analyzer or VolumeAnalyzer()
        self._context_analyzer = context_analyzer or MarketContextAnalyzer(candlestick_client)
        self._news_analyzer = news_analyzer or NewsSentimentAnalyzer()

    @property
    def policy(self) -> MultiFactorPolicy:
        """Active decision policy."""
        return self._policy

    def evaluate(
        self,
        symbol: str,
        baseline_signal: TradingSignal | str,
        timeframe: str,
        closed_candles: Sequence[Candle],
        *,
        market_metadata: MarketMetadata | None = None,
        multi_timeframe_candles: Mapping[str, Sequence[Candle]] | None = None,
        btc_candles: Sequence[Candle] | None = None,
        reference_time_ms: int | None = None,
    ) -> MultiFactorAnalysisResult:
        """Evaluate multi-factor evidence confluence and make approval decision.

        Args:
            symbol: Ticker symbol (e.g. 'BTCUSDT').
            baseline_signal: TradingSignal instance or signal string ('BUY', 'SELL', 'HOLD').
            timeframe: Candle interval (e.g. '5m').
            closed_candles: Primary timeframe closed candle series.
            market_metadata: Optional public exchange metadata.
            multi_timeframe_candles: Optional pre-fetched multi-timeframe candles.
            btc_candles: Optional pre-fetched BTC benchmark candles.
            reference_time_ms: Optional explicit reference timestamp.

        Returns:
            Validated immutable MultiFactorAnalysisResult instance.
        """
        norm_sym = validate_symbol(symbol)
        norm_tf = validate_timeframe(timeframe)
        sig_str = baseline_signal.signal if isinstance(baseline_signal, TradingSignal) else str(baseline_signal)

        eval_time_ms = reference_time_ms if reference_time_ms is not None else int(time.time() * 1000)

        # 1. HOLD signals never produce trade setups
        if sig_str not in (SIGNAL_BUY, SIGNAL_SELL):
            # Generate baseline evidences for observability
            v_ev = self._volume_analyzer.analyze_volume(
                closed_candles,
                SIGNAL_HOLD,
                market_metadata=market_metadata,
                reference_time_ms=reference_time_ms,
            )
            t_ev = self._mtf_analyzer.evaluate(
                norm_sym,
                SIGNAL_HOLD,
                norm_tf,
                multi_timeframe_candles=multi_timeframe_candles,
                reference_time_ms=reference_time_ms,
            )
            c_ev = self._context_analyzer.evaluate_context(
                norm_sym,
                SIGNAL_HOLD,
                norm_tf,
                candidate_candles=closed_candles,
                btc_candles=btc_candles,
                reference_time_ms=reference_time_ms,
            )
            n_ev = self._news_analyzer.evaluate_news(
                norm_sym,
                SIGNAL_HOLD,
            )
            return MultiFactorAnalysisResult(
                symbol=norm_sym,
                timeframe=norm_tf,
                baseline_signal=sig_str,
                final_decision=DECISION_NO_TRADE,
                is_approved=False,
                evidence_score=0.0,
                approval_reason="",
                rejection_reasons=("Baseline signal is HOLD; no trade action recommended.",),
                conflicting_factors=(),
                technical_evidence=t_ev,
                volume_evidence=v_ev,
                market_context_evidence=c_ev,
                news_evidence=n_ev,
                timestamp_ms=eval_time_ms,
                provenance={"eval_time_ms": eval_time_ms, "engine": "MultiFactorEngine"},
            )

        # 2. Evaluate all 4 evidence factors
        # Factor A: Multi-Timeframe Technical Alignment
        t_evidence = self._mtf_analyzer.evaluate(
            norm_sym,
            sig_str,
            norm_tf,
            multi_timeframe_candles=multi_timeframe_candles,
            reference_time_ms=reference_time_ms,
        )

        # Factor B: Volume Dynamics and Activity
        v_evidence = self._volume_analyzer.analyze_volume(
            closed_candles,
            sig_str,
            market_metadata=market_metadata,
            reference_time_ms=reference_time_ms,
        )

        # Factor C: Broader Market Context (BTC)
        c_evidence = self._context_analyzer.evaluate_context(
            norm_sym,
            sig_str,
            norm_tf,
            candidate_candles=closed_candles,
            btc_candles=btc_candles,
            reference_time_ms=reference_time_ms,
        )

        # Factor D: Verified Coin-Specific News
        base_asset = market_metadata.base_asset if market_metadata else norm_sym.replace("USDT", "")
        n_evidence = self._news_analyzer.evaluate_news(
            norm_sym,
            sig_str,
            base_asset=base_asset,
            reference_time_ms=reference_time_ms,
        )

        # 3. Compute Composite Evidence Score [0.0 - 100.0]
        # (Transparent evidence metric, NOT an arbitrary probability of success)
        score = 0.0

        # Base technical setup validity: 25 pts
        score += 25.0

        # Multi-timeframe alignment contribution: up to 25 pts
        score += round(t_evidence.alignment_score * 25.0, 1)

        # Volume confirmation contribution: up to 25 pts
        if v_evidence.is_volume_expansion:
            score += 25.0
        elif v_evidence.is_breakout_supported:
            score += 20.0
        elif v_evidence.status == "NEUTRAL":
            score += 15.0
        elif v_evidence.is_volume_deficient:
            score += 0.0

        # Market context contribution: up to 15 pts
        if c_evidence.is_self_reference or c_evidence.supports_signal:
            score += 15.0
        elif c_evidence.status == "NEUTRAL":
            score += 10.0
        elif c_evidence.status == "UNAVAILABLE":
            score += 5.0
        elif c_evidence.is_conflicting:
            score += 0.0

        # News sentiment contribution: up to 10 pts
        if n_evidence.supports_signal:
            score += 10.0
        elif n_evidence.overall_sentiment in ("NEUTRAL", "UNAVAILABLE"):
            score += 5.0
        elif n_evidence.conflicts_with_signal:
            score += 0.0

        score = round(min(100.0, max(0.0, score)), 1)

        # 4. Apply Decision Policy & Identify Rejection Reasons
        rejections: list[str] = []
        conflicts: list[str] = []

        # Check MTF Technical Alignment
        if self._policy.require_mtf_alignment:
            if not t_evidence.is_aligned:
                rejections.append(
                    f"Higher timeframe technical trend conflicts with {sig_str} "
                    f"(Conflicting: {', '.join(t_evidence.conflicting_timeframes)})."
                )
                conflicts.append("multi_timeframe")

        # Check Volume Confirmation
        if self._policy.require_volume_confirmation:
            if v_evidence.is_volume_deficient:
                rejections.append(
                    f"Volume is deficient ({v_evidence.relative_volume:.2f}x baseline); "
                    "lacks participant conviction."
                )
                conflicts.append("volume_deficient")
            if self._policy.reject_on_climax_volume and v_evidence.is_climax_volume:
                rejections.append(
                    f"Climax volume spike ({v_evidence.relative_volume:.2f}x baseline) "
                    "suggests potential exhaustion risk."
                )
                conflicts.append("volume_climax")

        # Check Market Context Alignment
        if self._policy.require_market_context_alignment:
            if c_evidence.is_conflicting and not c_evidence.is_self_reference:
                rejections.append(
                    f"Macro crypto context conflicts with {sig_str} "
                    f"(BTC regime is {c_evidence.btc_regime})."
                )
                conflicts.append("btc_context")

        # Check News Sentiment Alignment
        if self._policy.reject_on_conflicting_news:
            if n_evidence.conflicts_with_signal:
                rejections.append(
                    f"Verified recent news directly conflicts with {sig_str} "
                    f"(Headline sentiment is {n_evidence.overall_sentiment})."
                )
                conflicts.append("news_sentiment")

        # Check Composite Evidence Score Threshold
        if score < self._policy.min_evidence_score:
            rejections.append(
                f"Composite evidence score ({score:.1f}/100) is below required "
                f"policy threshold ({self._policy.min_evidence_score:.1f}/100)."
            )

        # 5. Final Approval Decision
        is_approved = len(rejections) == 0
        if is_approved:
            final_decision = sig_str
            approval_reason = (
                f"Approved {sig_str} with {score:.1f}/100 evidence score. "
                f"MTF: {t_evidence.status}, Volume: {v_evidence.status}, "
                f"Market: {c_evidence.status}, News: {n_evidence.overall_sentiment}."
            )
        else:
            final_decision = DECISION_NO_TRADE
            approval_reason = ""

        return MultiFactorAnalysisResult(
            symbol=norm_sym,
            timeframe=norm_tf,
            baseline_signal=sig_str,
            final_decision=final_decision,
            is_approved=is_approved,
            evidence_score=score,
            approval_reason=approval_reason,
            rejection_reasons=tuple(rejections),
            conflicting_factors=tuple(conflicts),
            technical_evidence=t_evidence,
            volume_evidence=v_evidence,
            market_context_evidence=c_evidence,
            news_evidence=n_evidence,
            timestamp_ms=eval_time_ms,
            provenance={
                "eval_time_ms": eval_time_ms,
                "engine": "MultiFactorEngine",
                "policy": {
                    "min_evidence_score": self._policy.min_evidence_score,
                    "require_mtf_alignment": self._policy.require_mtf_alignment,
                    "require_volume_confirmation": self._policy.require_volume_confirmation,
                    "require_market_context_alignment": self._policy.require_market_context_alignment,
                    "reject_on_conflicting_news": self._policy.reject_on_conflicting_news,
                },
            },
        )
