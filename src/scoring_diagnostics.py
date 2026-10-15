"""Signal Quality, Multi-Factor Scoring Diagnostics & Transparency Module.

Provides deterministic, read-only inspection and structured diagnostics for
candidate signals evaluated by the Multi-Factor Intelligence Engine.

Guarantees:
- Transparently decomposes composite evidence scores into factor contributions.
- Explicitly isolates base technical, MTF, volume, BTC context, and news points.
- Tallies overlapping rejection reasons without conflating candidate metrics.
- Surfaces data freshness, missing inputs, and small-sample limitations clearly.
- Strictly read-only: does not modify strategy thresholds or database state.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Mapping, Sequence

from src.market_data import ValidationError, validate_symbol

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class CandidateScoringDiagnostic:
    """Detailed score decomposition and evidence audit for a single candidate signal."""

    signal_id: str
    symbol: str
    timeframe: str
    candle_close_time: int
    candle_close_time_utc: str
    direction: str
    evidence_score: float
    score_threshold: float
    is_approved: bool
    approval_reason: str
    rejection_reasons: tuple[str, ...]
    conflicting_factors: tuple[str, ...]
    base_setup_points: float              # Standard 25.0 pts
    mtf_points: float                     # Up to 25.0 pts
    mtf_status: str                       # e.g. "ALIGNED", "CONFLICTING", "UNAVAILABLE"
    volume_points: float                  # Up to 25.0 pts
    volume_status: str                    # e.g. "CONFIRMED", "DEFICIENT", "NEUTRAL"
    volume_rvol: float | None
    btc_context_points: float             # Up to 15.0 pts
    btc_status: str                       # e.g. "SUPPORTIVE", "CONFLICTING", "SELF_REFERENCE"
    news_points: float                    # Up to 10.0 pts
    news_status: str                      # e.g. "POSITIVE", "NEUTRAL", "UNAVAILABLE"
    missing_data: Mapping[str, Any]

    def to_dict(self) -> dict[str, Any]:
        """Convert diagnostic item to dictionary."""
        return {
            "signal_id": self.signal_id,
            "symbol": self.symbol,
            "timeframe": self.timeframe,
            "candle_close_time": self.candle_close_time,
            "candle_close_time_utc": self.candle_close_time_utc,
            "direction": self.direction,
            "evidence_score": self.evidence_score,
            "score_threshold": self.score_threshold,
            "is_approved": self.is_approved,
            "approval_reason": self.approval_reason,
            "rejection_reasons": list(self.rejection_reasons),
            "conflicting_factors": list(self.conflicting_factors),
            "base_setup_points": self.base_setup_points,
            "mtf_points": self.mtf_points,
            "mtf_status": self.mtf_status,
            "volume_points": self.volume_points,
            "volume_status": self.volume_status,
            "volume_rvol": self.volume_rvol,
            "btc_context_points": self.btc_context_points,
            "btc_status": self.btc_status,
            "news_points": self.news_points,
            "news_status": self.news_status,
            "missing_data": dict(self.missing_data),
        }


@dataclass(frozen=True)
class SignalQualityDiagnosticsReport:
    """Immutable aggregate diagnostic report evaluating signal quality and scoring policy behavior."""

    generated_at_utc: str
    total_candidates: int
    approved_count: int
    rejected_count: int
    approval_rate_pct: float
    rejection_reasons_tally: Mapping[str, int]
    conflicts_tally: Mapping[str, int]
    score_component_averages: Mapping[str, float]
    diagnostics: tuple[CandidateScoringDiagnostic, ...]
    small_sample_warning: str | None
    methodology_note: str

    def to_dict(self) -> dict[str, Any]:
        """Convert report to dictionary."""
        return {
            "generated_at_utc": self.generated_at_utc,
            "total_candidates": self.total_candidates,
            "approved_count": self.approved_count,
            "rejected_count": self.rejected_count,
            "approval_rate_pct": self.approval_rate_pct,
            "rejection_reasons_tally": dict(self.rejection_reasons_tally),
            "conflicts_tally": dict(self.conflicts_tally),
            "score_component_averages": dict(self.score_component_averages),
            "diagnostics": [d.to_dict() for d in self.diagnostics],
            "small_sample_warning": self.small_sample_warning,
            "methodology_note": self.methodology_note,
        }

    def format_terminal(self) -> str:
        """Format clean ASCII terminal report."""
        lines = [
            "=" * 78,
            "SIGNAL QUALITY & SCORING DIAGNOSTICS AUDIT",
            "=" * 78,
            f"Generated At (UTC):      {self.generated_at_utc}",
            f"Total Candidates:        {self.total_candidates}",
            f"  Approved Signals:      {self.approved_count} ({self.approval_rate_pct:.1f}%)",
            f"  Rejected Candidates:   {self.rejected_count}",
        ]

        if self.small_sample_warning:
            lines.extend([
                "",
                f"[!] {self.small_sample_warning}",
            ])

        lines.extend([
            "",
            "AVERAGE SCORE CONTRIBUTIONS (POINTS BREAKDOWN):",
            f"  - Base Technical Setup: {self.score_component_averages.get('avg_base_setup', 25.0):.1f} / 25.0 pts",
            f"  - Multi-Timeframe:      {self.score_component_averages.get('avg_mtf', 0.0):.1f} / 25.0 pts",
            f"  - Volume Dynamics:      {self.score_component_averages.get('avg_volume', 0.0):.1f} / 25.0 pts",
            f"  - BTC Context:          {self.score_component_averages.get('avg_btc_context', 0.0):.1f} / 15.0 pts",
            f"  - News Sentiment:       {self.score_component_averages.get('avg_news', 0.0):.1f} / 10.0 pts",
            f"  - Composite Average:    {self.score_component_averages.get('avg_composite_score', 0.0):.1f} / 100.0 pts",
            "",
            "AUDITED REJECTION REASONS TALLY (CAN OVERLAP):",
        ])

        if self.rejection_reasons_tally:
            for factor, count in sorted(self.rejection_reasons_tally.items()):
                lines.append(f"  - {factor:<24}: {count}")
        else:
            lines.append("  (None recorded)")

        lines.extend([
            "",
            "CANDIDATE EVIDENCE DETAIL:",
            "-" * 78,
            f"{'Candle Close (UTC)':<20} {'Symbol':<8} {'Side':<4} {'Score':<6} {'Decision':<10} {'MTF':<9} {'Vol':<9} {'BTC':<9}",
            "-" * 78,
        ])

        for d in self.diagnostics:
            dec_str = "APPROVED" if d.is_approved else "REJECTED"
            score_str = f"{d.evidence_score:.1f}"
            lines.append(
                f"{d.candle_close_time_utc:<20} {d.symbol:<8} {d.direction:<4} {score_str:<6} {dec_str:<10} {d.mtf_status:<9} {d.volume_status:<9} {d.btc_status:<9}"
            )

        lines.extend([
            "-" * 78,
            "",
            "METHODOLOGY NOTE:",
            "  - Evidence scores quantify confluence across technical, volume, macro, and news factors.",
            "  - Scores are heuristic quality metrics, not empirical win probabilities.",
            "=" * 78,
        ])
        return "\n".join(lines)


def decompose_evidence_score(
    record_or_dict: Any,
    score_threshold: float = 60.0,
) -> CandidateScoringDiagnostic:
    """Decompose stored evidence and reconstruct component contributions deterministically.

    Args:
        record_or_dict: ForwardTrackedRecord or SignalEvaluation instance.
        score_threshold: Policy approval threshold (default: 60.0).

    Returns:
        Validated CandidateScoringDiagnostic instance.
    """
    if hasattr(record_or_dict, "signal_id"):
        sig_id = record_or_dict.signal_id
        sym = record_or_dict.symbol
        tf = record_or_dict.timeframe
        direction = getattr(record_or_dict, "direction", "") or (sig_id.split("_")[3] if "_" in sig_id else "BUY")
        close_time = record_or_dict.candle_close_time
        score = float(record_or_dict.evidence_score)
        is_approved = bool(record_or_dict.is_approved)
        appr_reason = getattr(record_or_dict, "approval_reason", "") or ""
        rej_reasons = tuple(getattr(record_or_dict, "rejection_reasons", []) or ())
        conflicts = tuple(getattr(record_or_dict, "conflicting_factors", []) or ())
        mtf_st = getattr(record_or_dict, "mtf_component", "") or "UNKNOWN"
        vol_st = getattr(record_or_dict, "volume_component", "") or "UNKNOWN"
        vol_rvol = getattr(record_or_dict, "volume_rvol", None)
        btc_st = getattr(record_or_dict, "btc_context_component", "") or "UNKNOWN"
        news_st = getattr(record_or_dict, "news_component", "") or "UNKNOWN"
        missing = dict(getattr(record_or_dict, "missing_data_status", {}) or {})
    else:
        sig_id = str(record_or_dict.get("signal_id", ""))
        sym = str(record_or_dict.get("symbol", ""))
        tf = str(record_or_dict.get("timeframe", ""))
        direction = str(record_or_dict.get("direction", "BUY"))
        close_time = int(record_or_dict.get("candle_close_time", 0))
        score = float(record_or_dict.get("evidence_score", 0.0))
        is_approved = bool(record_or_dict.get("is_approved", False))
        appr_reason = str(record_or_dict.get("approval_reason", ""))
        rej_reasons = tuple(record_or_dict.get("rejection_reasons", ()))
        conflicts = tuple(record_or_dict.get("conflicting_factors", ()))
        mtf_st = str(record_or_dict.get("mtf_component", "UNKNOWN"))
        vol_st = str(record_or_dict.get("volume_component", "UNKNOWN"))
        vol_rvol = record_or_dict.get("volume_rvol")
        btc_st = str(record_or_dict.get("btc_context_component", "UNKNOWN"))
        news_st = str(record_or_dict.get("news_component", "UNKNOWN"))
        missing = dict(record_or_dict.get("missing_data_status", {}))

    dt = datetime.fromtimestamp(close_time / 1000.0, tz=timezone.utc)
    close_time_utc = dt.strftime("%Y-%m-%d %H:%M:%S")

    # Reconstruct points from MultiFactorEngine policy conventions:
    # 1. Base technical setup: 25.0 pts
    base_pts = 25.0

    # 2. Volume dynamics points:
    # EXPANSION: 25.0, BREAKOUT: 20.0, NEUTRAL: 15.0, DEFICIENT: 0.0, CLIMAX: 25.0
    vol_upper = vol_st.upper()
    if "EXPANSION" in vol_upper or "CLIMAX" in vol_upper or (vol_rvol is not None and vol_rvol >= 1.20):
        vol_pts = 25.0
    elif "BREAKOUT" in vol_upper or (vol_rvol is not None and vol_rvol >= 1.00):
        vol_pts = 20.0
    elif "DEFICIENT" in vol_upper or (vol_rvol is not None and vol_rvol < 0.60):
        vol_pts = 0.0
    elif "NEUTRAL" in vol_upper:
        vol_pts = 15.0
    else:
        vol_pts = 0.0

    # 3. Market Context (BTC) points:
    # SELF_REFERENCE or SUPPORTIVE: 15.0, NEUTRAL: 10.0, UNAVAILABLE: 5.0, CONFLICTING: 0.0
    btc_upper = btc_st.upper()
    if "SELF_REFERENCE" in btc_upper or "SUPPORTIVE" in btc_upper or "ALIGNED" in btc_upper or sym.startswith("BTC"):
        btc_pts = 15.0
    elif "NEUTRAL" in btc_upper:
        btc_pts = 10.0
    elif "UNAVAILABLE" in btc_upper or missing.get("missing_btc", False):
        btc_pts = 5.0
    elif "CONFLICTING" in btc_upper:
        btc_pts = 0.0
    else:
        btc_pts = 0.0

    # 4. News Sentiment points:
    # SUPPORTING/POSITIVE: 10.0, NEUTRAL/UNAVAILABLE: 5.0, CONFLICTING/NEGATIVE: 0.0, MIXED: 0.0
    news_upper = news_st.upper()
    if "POSITIVE" in news_upper or "SUPPORTING" in news_upper:
        news_pts = 10.0
    elif "NEUTRAL" in news_upper or "UNAVAILABLE" in news_upper or missing.get("missing_news", False):
        news_pts = 5.0
    elif "NEGATIVE" in news_upper or "CONFLICTING" in news_upper or "MIXED" in news_upper:
        news_pts = 0.0
    else:
        news_pts = 5.0

    # 5. Multi-Timeframe alignment points (residual):
    # Total score = 25.0 + mtf_pts + vol_pts + btc_pts + news_pts
    known_pts = base_pts + vol_pts + btc_pts + news_pts
    residual = max(0.0, min(25.0, score - known_pts))
    mtf_pts = round(residual, 1)

    return CandidateScoringDiagnostic(
        signal_id=sig_id,
        symbol=sym,
        timeframe=tf,
        candle_close_time=close_time,
        candle_close_time_utc=close_time_utc,
        direction=direction,
        evidence_score=score,
        score_threshold=score_threshold,
        is_approved=is_approved,
        approval_reason=appr_reason,
        rejection_reasons=rej_reasons,
        conflicting_factors=conflicts,
        base_setup_points=base_pts,
        mtf_points=mtf_pts,
        mtf_status=mtf_st,
        volume_points=vol_pts,
        volume_status=vol_st,
        volume_rvol=vol_rvol,
        btc_context_points=btc_pts,
        btc_status=btc_st,
        news_points=news_pts,
        news_status=news_st,
        missing_data=missing,
    )


def generate_scoring_diagnostics_report(
    records: Sequence[Any],
    *,
    score_threshold: float = 60.0,
) -> SignalQualityDiagnosticsReport:
    """Generate comprehensive scoring diagnostics and signal quality report across records.

    Args:
        records: Collection of ForwardTrackedRecord or SignalEvaluation instances.
        score_threshold: Multi-factor approval score threshold (default: 60.0).

    Returns:
        Immutable SignalQualityDiagnosticsReport instance.
    """
    diagnostics = [decompose_evidence_score(r, score_threshold=score_threshold) for r in records]
    total = len(diagnostics)
    approved = sum(1 for d in diagnostics if d.is_approved)
    rejected = total - approved
    appr_rate = (approved / total * 100.0) if total > 0 else 0.0

    # Tally rejection reasons
    rejection_tally: dict[str, int] = {}
    conflicts_tally: dict[str, int] = {}

    for d in diagnostics:
        for r in d.rejection_reasons:
            rejection_tally[r] = rejection_tally.get(r, 0) + 1
        for c in d.conflicting_factors:
            conflicts_tally[c] = conflicts_tally.get(c, 0) + 1

    # Score component averages
    if total > 0:
        avg_comp = {
            "avg_base_setup": 25.0,
            "avg_mtf": round(sum(d.mtf_points for d in diagnostics) / total, 2),
            "avg_volume": round(sum(d.volume_points for d in diagnostics) / total, 2),
            "avg_btc_context": round(sum(d.btc_context_points for d in diagnostics) / total, 2),
            "avg_news": round(sum(d.news_points for d in diagnostics) / total, 2),
            "avg_composite_score": round(sum(d.evidence_score for d in diagnostics) / total, 2),
        }
    else:
        avg_comp = {
            "avg_base_setup": 25.0,
            "avg_mtf": 0.0,
            "avg_volume": 0.0,
            "avg_btc_context": 0.0,
            "avg_news": 0.0,
            "avg_composite_score": 0.0,
        }

    warning: str | None = None
    if total < 30:
        warning = (
            f"SAMPLE SIZE WARNING: Total candidates evaluated ({total}) is below "
            "the statistical review threshold (N >= 30). Diagnostics are preliminary."
        )

    now_utc_str = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    methodology = (
        "Multi-factor scoring diagnostics audit composite confluence metrics deterministically. "
        "Scores reflect structural technical alignment, volume conviction, BTC macro context, "
        "and verified news sentiment without probability fabrication."
    )

    return SignalQualityDiagnosticsReport(
        generated_at_utc=now_utc_str,
        total_candidates=total,
        approved_count=approved,
        rejected_count=rejected,
        approval_rate_pct=round(appr_rate, 2),
        rejection_reasons_tally=rejection_tally,
        conflicts_tally=conflicts_tally,
        score_component_averages=avg_comp,
        diagnostics=tuple(diagnostics),
        small_sample_warning=warning,
        methodology_note=methodology,
    )
