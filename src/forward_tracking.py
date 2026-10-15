"""Forward Paper-Tracking, Outcome Audit, and Strategy Stability Module.

Provides persistent, auditable forward tracking of baseline trading signals,
Milestone 22D Multi-Factor approval decisions, and progressive trade outcomes as future
market data arrives. Enforces idempotent writes, stable identifiers, atomic file persistence,
side-by-side Baseline vs Filtered paper portfolios, and comprehensive component breakdowns.
"""

from __future__ import annotations

import json
import logging
import math
import os
import tempfile
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from types import MappingProxyType
from typing import Any, Mapping, Sequence

from src.candlestick import Candle, TIMEFRAME_TO_MS, validate_timeframe
from src.market_data import ValidationError, validate_symbol
from src.multi_factor import MultiFactorAnalysisResult
from src.signals import SIGNAL_BUY, SIGNAL_HOLD, SIGNAL_SELL, TradingSignal
from src.trade_plan import TradePlan

logger = logging.getLogger(__name__)

BACKEND_JSON = "json"
BACKEND_SQLITE = "sqlite"
SUPPORTED_BACKENDS = (BACKEND_JSON, BACKEND_SQLITE)

TRACKING_STATUS_PENDING = "PENDING_FILL"
TRACKING_STATUS_ACTIVE = "ACTIVE"
TRACKING_STATUS_RESOLVED = "RESOLVED"
TRACKING_STATUS_REJECTED = "REJECTED"
TRACKING_STATUS_EXPIRED = "EXPIRED"

TRACKING_OUTCOME_SL = "SL_HIT"
TRACKING_OUTCOME_TP1 = "TP1_HIT"
TRACKING_OUTCOME_TP2 = "TP2_HIT"
TRACKING_OUTCOME_TP3 = "TP3_HIT"
TRACKING_OUTCOME_AMBIGUOUS = "AMBIGUOUS_SAME_CANDLE_SL"
TRACKING_OUTCOME_EXPIRED = "EXPIRED_MAX_BARS"
TRACKING_OUTCOME_DELISTED = "EXPIRED_DELISTED"
TRACKING_OUTCOME_REJECTED = "REJECTED_BY_POLICY"
TRACKING_OUTCOME_UNRESOLVED = "UNRESOLVED"


# ==============================================================================
# Domain Record
# ==============================================================================

@dataclass
class ForwardTrackedRecord:
    """Auditable state record for an individual signal candidate and its forward lifecycle."""

    signal_id: str
    symbol: str
    timeframe: str
    direction: str                                       # BUY or SELL
    candle_close_time: int                               # Epoch ms of closed decision candle
    baseline_signal: str
    baseline_rationale: str
    is_approved: bool
    evidence_score: float
    approval_reason: str
    rejection_reasons: list[str]
    conflicting_factors: list[str]
    technical_summary: str
    volume_summary: str
    market_context_summary: str
    news_summary: str
    entry_reference: float | None
    stop_loss: float | None
    take_profit_1: float | None
    take_profit_2: float | None
    take_profit_3: float | None
    risk_distance: float | None
    status: str                                          # PENDING_FILL, ACTIVE, RESOLVED, REJECTED, EXPIRED
    fill_price: float | None = None
    fill_time_ms: int | None = None
    exit_price: float | None = None
    exit_time_ms: int | None = None
    outcome: str = ""
    gross_pnl: float | None = None
    fees_paid: float | None = None
    slippage_cost: float | None = None
    net_pnl: float | None = None
    r_multiple: float | None = None
    mfe_pct: float | None = None
    mae_pct: float | None = None
    bars_observed: int = 0
    created_at_utc: str = ""
    updated_at_utc: str = ""

    # Milestone 22F Factor Decomposition & Missing Data
    final_decision: str = ""                             # "APPROVED" or "REJECTED"
    mtf_component: str = ""                              # "ALIGNED", "NEUTRAL", "CONFLICTING", "UNAVAILABLE"
    volume_component: str = ""                           # "VOLUME_EXPANSION", "BREAKOUT_SUPPORTED", "NEUTRAL", "DEFICIENT", "CLIMAX"
    volume_rvol: float | None = None
    btc_context_component: str = ""                      # "ALIGNED", "NEUTRAL", "CONFLICTING", "SELF_REFERENCE", "UNAVAILABLE"
    news_component: str = ""                             # "SUPPORTING", "NEUTRAL", "CONFLICTING", "UNAVAILABLE"
    missing_data_status: dict[str, bool] = field(default_factory=dict)
    execution_assumptions: dict[str, Any] = field(default_factory=dict)

    # Milestone 22F Baseline Portfolio Tracking (Counterfactual for rejected, real for approved)
    baseline_status: str = ""
    baseline_outcome: str = ""
    baseline_fill_price: float | None = None
    baseline_fill_time_ms: int | None = None
    baseline_exit_price: float | None = None
    baseline_exit_time_ms: int | None = None
    baseline_gross_pnl: float | None = None
    baseline_fees_paid: float | None = None
    baseline_slippage_cost: float | None = None
    baseline_net_pnl: float | None = None
    baseline_r_multiple: float | None = None
    baseline_mfe_pct: float | None = None
    baseline_mae_pct: float | None = None
    baseline_bars_observed: int = 0
    last_observed_candle_close_ms: int | None = None
    baseline_last_observed_candle_close_ms: int | None = None

    def __post_init__(self) -> None:
        """Set ISO timestamps and synchronize baseline lifecycle states if empty."""
        now_iso = datetime.now(timezone.utc).isoformat()
        if not self.created_at_utc:
            self.created_at_utc = now_iso
        if not self.updated_at_utc:
            self.updated_at_utc = now_iso

        if not self.final_decision:
            self.final_decision = "APPROVED" if self.is_approved else "REJECTED"

        # Synchronize baseline fields if uninitialized
        if not self.baseline_status:
            if self.is_approved:
                self.baseline_status = self.status
                self.baseline_outcome = self.outcome
                self.baseline_fill_price = self.fill_price
                self.baseline_fill_time_ms = self.fill_time_ms
                self.baseline_exit_price = self.exit_price
                self.baseline_exit_time_ms = self.exit_time_ms
                self.baseline_gross_pnl = self.gross_pnl
                self.baseline_fees_paid = self.fees_paid
                self.baseline_slippage_cost = self.slippage_cost
                self.baseline_net_pnl = self.net_pnl
                self.baseline_r_multiple = self.r_multiple
                self.baseline_mfe_pct = self.mfe_pct
                self.baseline_mae_pct = self.mae_pct
                self.baseline_bars_observed = self.bars_observed
                if self.baseline_last_observed_candle_close_ms is None:
                    self.baseline_last_observed_candle_close_ms = self.last_observed_candle_close_ms
            else:
                if self.entry_reference is not None and self.stop_loss is not None:
                    self.baseline_status = TRACKING_STATUS_PENDING
                    self.baseline_outcome = ""
                else:
                    self.baseline_status = TRACKING_STATUS_REJECTED
                    self.baseline_outcome = TRACKING_OUTCOME_REJECTED

        # Derive last_observed_candle_close_ms if absent from historical data
        if self.last_observed_candle_close_ms is None:
            ea_val = self.execution_assumptions.get("last_observed_candle_close_ms")
            if ea_val is not None:
                try:
                    self.last_observed_candle_close_ms = int(ea_val)
                except (ValueError, TypeError):
                    pass
            elif self.status == TRACKING_STATUS_ACTIVE and self.bars_observed > 0 and self.fill_time_ms is not None:
                tf_ms = TIMEFRAME_TO_MS.get(self.timeframe, 3_600_000)
                self.last_observed_candle_close_ms = self.fill_time_ms + (self.bars_observed * tf_ms) - 1
            elif self.status in (TRACKING_STATUS_RESOLVED, TRACKING_STATUS_EXPIRED) and self.exit_time_ms is not None:
                self.last_observed_candle_close_ms = self.exit_time_ms

        if self.baseline_last_observed_candle_close_ms is None:
            b_ea_val = self.execution_assumptions.get("baseline_last_observed_candle_close_ms")
            if b_ea_val is not None:
                try:
                    self.baseline_last_observed_candle_close_ms = int(b_ea_val)
                except (ValueError, TypeError):
                    pass
            elif self.baseline_status == TRACKING_STATUS_ACTIVE and self.baseline_bars_observed > 0 and self.baseline_fill_time_ms is not None:
                tf_ms = TIMEFRAME_TO_MS.get(self.timeframe, 3_600_000)
                self.baseline_last_observed_candle_close_ms = self.baseline_fill_time_ms + (self.baseline_bars_observed * tf_ms) - 1
            elif self.baseline_status in (TRACKING_STATUS_RESOLVED, TRACKING_STATUS_EXPIRED) and self.baseline_exit_time_ms is not None:
                self.baseline_last_observed_candle_close_ms = self.baseline_exit_time_ms
            elif self.is_approved:
                self.baseline_last_observed_candle_close_ms = self.last_observed_candle_close_ms

        # Sync into execution_assumptions dictionary for schema-free persistent storage
        if self.last_observed_candle_close_ms is not None:
            self.execution_assumptions["last_observed_candle_close_ms"] = self.last_observed_candle_close_ms
        if self.baseline_last_observed_candle_close_ms is not None:
            self.execution_assumptions["baseline_last_observed_candle_close_ms"] = self.baseline_last_observed_candle_close_ms

    def to_dict(self) -> dict[str, Any]:
        """Convert record to JSON-compatible dictionary."""
        return {
            "signal_id": self.signal_id,
            "symbol": self.symbol,
            "timeframe": self.timeframe,
            "direction": self.direction,
            "candle_close_time": self.candle_close_time,
            "baseline_signal": self.baseline_signal,
            "baseline_rationale": self.baseline_rationale,
            "is_approved": self.is_approved,
            "evidence_score": self.evidence_score,
            "approval_reason": self.approval_reason,
            "rejection_reasons": list(self.rejection_reasons),
            "conflicting_factors": list(self.conflicting_factors),
            "technical_summary": self.technical_summary,
            "volume_summary": self.volume_summary,
            "market_context_summary": self.market_context_summary,
            "news_summary": self.news_summary,
            "entry_reference": self.entry_reference,
            "stop_loss": self.stop_loss,
            "take_profit_1": self.take_profit_1,
            "take_profit_2": self.take_profit_2,
            "take_profit_3": self.take_profit_3,
            "risk_distance": self.risk_distance,
            "status": self.status,
            "fill_price": self.fill_price,
            "fill_time_ms": self.fill_time_ms,
            "exit_price": self.exit_price,
            "exit_time_ms": self.exit_time_ms,
            "outcome": self.outcome,
            "gross_pnl": self.gross_pnl,
            "fees_paid": self.fees_paid,
            "slippage_cost": self.slippage_cost,
            "net_pnl": self.net_pnl,
            "r_multiple": self.r_multiple,
            "mfe_pct": self.mfe_pct,
            "mae_pct": self.mae_pct,
            "bars_observed": self.bars_observed,
            "created_at_utc": self.created_at_utc,
            "updated_at_utc": self.updated_at_utc,
            "final_decision": self.final_decision,
            "mtf_component": self.mtf_component,
            "volume_component": self.volume_component,
            "volume_rvol": self.volume_rvol,
            "btc_context_component": self.btc_context_component,
            "news_component": self.news_component,
            "missing_data_status": dict(self.missing_data_status),
            "execution_assumptions": dict(self.execution_assumptions),
            "baseline_status": self.baseline_status,
            "baseline_outcome": self.baseline_outcome,
            "baseline_fill_price": self.baseline_fill_price,
            "baseline_fill_time_ms": self.baseline_fill_time_ms,
            "baseline_exit_price": self.baseline_exit_price,
            "baseline_exit_time_ms": self.baseline_exit_time_ms,
            "baseline_gross_pnl": self.baseline_gross_pnl,
            "baseline_fees_paid": self.baseline_fees_paid,
            "baseline_slippage_cost": self.baseline_slippage_cost,
            "baseline_net_pnl": self.baseline_net_pnl,
            "baseline_r_multiple": self.baseline_r_multiple,
            "baseline_mfe_pct": self.baseline_mfe_pct,
            "baseline_mae_pct": self.baseline_mae_pct,
            "baseline_bars_observed": self.baseline_bars_observed,
            "last_observed_candle_close_ms": self.last_observed_candle_close_ms,
            "baseline_last_observed_candle_close_ms": self.baseline_last_observed_candle_close_ms,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> ForwardTrackedRecord:
        """Reconstruct record from dictionary with schema validation and backwards-compatibility."""
        return cls(
            signal_id=str(data["signal_id"]),
            symbol=str(data["symbol"]),
            timeframe=str(data["timeframe"]),
            direction=str(data["direction"]),
            candle_close_time=int(data["candle_close_time"]),
            baseline_signal=str(data["baseline_signal"]),
            baseline_rationale=str(data.get("baseline_rationale", "")),
            is_approved=bool(data["is_approved"]),
            evidence_score=float(data["evidence_score"]),
            approval_reason=str(data.get("approval_reason", "")),
            rejection_reasons=list(data.get("rejection_reasons", [])),
            conflicting_factors=list(data.get("conflicting_factors", [])),
            technical_summary=str(data.get("technical_summary", "")),
            volume_summary=str(data.get("volume_summary", "")),
            market_context_summary=str(data.get("market_context_summary", "")),
            news_summary=str(data.get("news_summary", "")),
            entry_reference=float(data["entry_reference"]) if data.get("entry_reference") is not None else None,
            stop_loss=float(data["stop_loss"]) if data.get("stop_loss") is not None else None,
            take_profit_1=float(data["take_profit_1"]) if data.get("take_profit_1") is not None else None,
            take_profit_2=float(data["take_profit_2"]) if data.get("take_profit_2") is not None else None,
            take_profit_3=float(data["take_profit_3"]) if data.get("take_profit_3") is not None else None,
            risk_distance=float(data["risk_distance"]) if data.get("risk_distance") is not None else None,
            status=str(data.get("status", TRACKING_STATUS_PENDING)),
            fill_price=float(data["fill_price"]) if data.get("fill_price") is not None else None,
            fill_time_ms=int(data["fill_time_ms"]) if data.get("fill_time_ms") is not None else None,
            exit_price=float(data["exit_price"]) if data.get("exit_price") is not None else None,
            exit_time_ms=int(data["exit_time_ms"]) if data.get("exit_time_ms") is not None else None,
            outcome=str(data.get("outcome", "")),
            gross_pnl=float(data["gross_pnl"]) if data.get("gross_pnl") is not None else None,
            fees_paid=float(data["fees_paid"]) if data.get("fees_paid") is not None else None,
            slippage_cost=float(data["slippage_cost"]) if data.get("slippage_cost") is not None else None,
            net_pnl=float(data["net_pnl"]) if data.get("net_pnl") is not None else None,
            r_multiple=float(data["r_multiple"]) if data.get("r_multiple") is not None else None,
            mfe_pct=float(data["mfe_pct"]) if data.get("mfe_pct") is not None else None,
            mae_pct=float(data["mae_pct"]) if data.get("mae_pct") is not None else None,
            bars_observed=int(data.get("bars_observed", 0)),
            created_at_utc=str(data.get("created_at_utc", "")),
            updated_at_utc=str(data.get("updated_at_utc", "")),
            final_decision=str(data.get("final_decision", "")),
            mtf_component=str(data.get("mtf_component", "")),
            volume_component=str(data.get("volume_component", "")),
            volume_rvol=float(data["volume_rvol"]) if data.get("volume_rvol") is not None else None,
            btc_context_component=str(data.get("btc_context_component", "")),
            news_component=str(data.get("news_component", "")),
            missing_data_status=dict(data.get("missing_data_status", {})),
            execution_assumptions=dict(data.get("execution_assumptions", {})),
            baseline_status=str(data.get("baseline_status", "")),
            baseline_outcome=str(data.get("baseline_outcome", "")),
            baseline_fill_price=float(data["baseline_fill_price"]) if data.get("baseline_fill_price") is not None else None,
            baseline_fill_time_ms=int(data["baseline_fill_time_ms"]) if data.get("baseline_fill_time_ms") is not None else None,
            baseline_exit_price=float(data["baseline_exit_price"]) if data.get("baseline_exit_price") is not None else None,
            baseline_exit_time_ms=int(data["baseline_exit_time_ms"]) if data.get("baseline_exit_time_ms") is not None else None,
            baseline_gross_pnl=float(data["baseline_gross_pnl"]) if data.get("baseline_gross_pnl") is not None else None,
            baseline_fees_paid=float(data["baseline_fees_paid"]) if data.get("baseline_fees_paid") is not None else None,
            baseline_slippage_cost=float(data["baseline_slippage_cost"]) if data.get("baseline_slippage_cost") is not None else None,
            baseline_net_pnl=float(data["baseline_net_pnl"]) if data.get("baseline_net_pnl") is not None else None,
            baseline_r_multiple=float(data["baseline_r_multiple"]) if data.get("baseline_r_multiple") is not None else None,
            baseline_mfe_pct=float(data["baseline_mfe_pct"]) if data.get("baseline_mfe_pct") is not None else None,
            baseline_mae_pct=float(data["baseline_mae_pct"]) if data.get("baseline_mae_pct") is not None else None,
            baseline_bars_observed=int(data.get("baseline_bars_observed", 0)),
            last_observed_candle_close_ms=(
                int(data["last_observed_candle_close_ms"])
                if data.get("last_observed_candle_close_ms") is not None
                else (
                    int(data.get("execution_assumptions", {}).get("last_observed_candle_close_ms"))
                    if data.get("execution_assumptions", {}).get("last_observed_candle_close_ms") is not None
                    else None
                )
            ),
            baseline_last_observed_candle_close_ms=(
                int(data["baseline_last_observed_candle_close_ms"])
                if data.get("baseline_last_observed_candle_close_ms") is not None
                else (
                    int(data.get("execution_assumptions", {}).get("baseline_last_observed_candle_close_ms"))
                    if data.get("execution_assumptions", {}).get("baseline_last_observed_candle_close_ms") is not None
                    else None
                )
            ),
        )


# ==============================================================================
# Forward Tracking Summary Data Structure
# ==============================================================================

@dataclass(frozen=True)
class ForwardTrackingSummary:
    """Immutable aggregate summary of forward paper tracking records and stability metrics."""

    total_records: int
    approved_count: int
    rejected_count: int
    pending_fill_count: int
    active_count: int
    resolved_count: int
    expired_count: int
    rejection_reasons_tally: Mapping[str, int]
    completed_trades: int
    winning_trades: int
    losing_trades: int
    win_rate_pct: float | None
    profit_factor: float | None
    net_pnl: float
    avg_r_multiple: float | None
    score_band_distribution: Mapping[str, int]
    score_band_win_rates: Mapping[str, float | None]

    # Milestone 22F Additions
    baseline_portfolio: Mapping[str, Any] = field(default_factory=dict)
    filtered_portfolio: Mapping[str, Any] = field(default_factory=dict)
    rejected_audit: Mapping[str, Any] = field(default_factory=dict)
    breakdown_by_symbol_tf: Mapping[str, Any] = field(default_factory=dict)
    breakdown_by_volume: Mapping[str, Any] = field(default_factory=dict)
    breakdown_by_market_context: Mapping[str, Any] = field(default_factory=dict)
    breakdown_by_news: Mapping[str, Any] = field(default_factory=dict)
    breakdown_by_score_band: Mapping[str, Any] = field(default_factory=dict)
    chronological_windows: Sequence[Mapping[str, Any]] = field(default_factory=tuple)

    # Milestone 4.16 Hardening & Reproducibility Metadata
    simulation_settings: Mapping[str, Any] = field(default_factory=dict)
    record_assumptions_summary: Mapping[str, Any] = field(default_factory=dict)
    small_sample_warnings: Mapping[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        """Convert summary to dictionary."""
        return {
            "total_records": self.total_records,
            "approved_count": self.approved_count,
            "rejected_count": self.rejected_count,
            "pending_fill_count": self.pending_fill_count,
            "active_count": self.active_count,
            "resolved_count": self.resolved_count,
            "expired_count": self.expired_count,
            "rejection_reasons_tally": dict(self.rejection_reasons_tally),
            "completed_trades": self.completed_trades,
            "winning_trades": self.winning_trades,
            "losing_trades": self.losing_trades,
            "win_rate_pct": self.win_rate_pct,
            "profit_factor": self.profit_factor,
            "net_pnl": self.net_pnl,
            "avg_r_multiple": self.avg_r_multiple,
            "score_band_distribution": dict(self.score_band_distribution),
            "score_band_win_rates": dict(self.score_band_win_rates),
            "baseline_portfolio": dict(self.baseline_portfolio),
            "filtered_portfolio": dict(self.filtered_portfolio),
            "rejected_audit": dict(self.rejected_audit),
            "breakdown_by_symbol_tf": dict(self.breakdown_by_symbol_tf),
            "breakdown_by_volume": dict(self.breakdown_by_volume),
            "breakdown_by_market_context": dict(self.breakdown_by_market_context),
            "breakdown_by_news": dict(self.breakdown_by_news),
            "breakdown_by_score_band": dict(self.breakdown_by_score_band),
            "chronological_windows": list(self.chronological_windows),
            "simulation_settings": dict(self.simulation_settings),
            "record_assumptions_summary": dict(self.record_assumptions_summary),
            "small_sample_warnings": dict(self.small_sample_warnings),
        }


# ==============================================================================
# Helper Portfolio Metric Calculator
# ==============================================================================

def _calculate_cohort_metrics(
    records: Sequence[ForwardTrackedRecord],
    *,
    is_filtered: bool,
    initial_capital: float = 10_000.0,
) -> dict[str, Any]:
    """Calculate comprehensive, audited portfolio performance metrics for a cohort of records."""
    opp_count = len(records)
    approved_count = sum(1 for r in records if r.is_approved)
    rejected_count = sum(1 for r in records if not r.is_approved)

    if is_filtered:
        cohort = [r for r in records if r.is_approved]
        completed = [
            r for r in cohort
            if r.status in (TRACKING_STATUS_RESOLVED, TRACKING_STATUS_EXPIRED)
            and r.net_pnl is not None
        ]
        completed.sort(key=lambda r: (r.candle_close_time, r.signal_id))
        pending_c = sum(1 for r in cohort if r.status == TRACKING_STATUS_PENDING)
        active_c = sum(1 for r in cohort if r.status == TRACKING_STATUS_ACTIVE)
        expired_c = sum(1 for r in cohort if r.status == TRACKING_STATUS_EXPIRED)
        pnls = [r.net_pnl for r in completed if r.net_pnl is not None]
        r_mults = [r.r_multiple for r in completed if r.r_multiple is not None]
        fees = [r.fees_paid for r in completed if r.fees_paid is not None]
        slips = [r.slippage_cost for r in completed if r.slippage_cost is not None]
        bars = [r.bars_observed for r in completed]
    else:
        cohort = [r for r in records if r.baseline_status]
        completed = [
            r for r in cohort
            if r.baseline_status in (TRACKING_STATUS_RESOLVED, TRACKING_STATUS_EXPIRED)
            and r.baseline_net_pnl is not None
        ]
        completed.sort(key=lambda r: (r.candle_close_time, r.signal_id))
        pending_c = sum(1 for r in cohort if r.baseline_status == TRACKING_STATUS_PENDING)
        active_c = sum(1 for r in cohort if r.baseline_status == TRACKING_STATUS_ACTIVE)
        expired_c = sum(1 for r in cohort if r.baseline_status == TRACKING_STATUS_EXPIRED)
        pnls = [r.baseline_net_pnl for r in completed if r.baseline_net_pnl is not None]
        r_mults = [r.baseline_r_multiple for r in completed if r.baseline_r_multiple is not None]
        fees = [r.baseline_fees_paid for r in completed if r.baseline_fees_paid is not None]
        slips = [r.baseline_slippage_cost for r in completed if r.baseline_slippage_cost is not None]
        bars = [r.baseline_bars_observed for r in completed]

    comp_c = len(completed)
    winning = [p for p in pnls if p > 0.0]
    losing = [p for p in pnls if p < 0.0]
    breakeven = [p for p in pnls if p == 0.0]

    # Milestone 4.16 Small-Sample Classification
    if comp_c < 10:
        sample_status = "INSUFFICIENT SAMPLE"
    elif comp_c < 30:
        sample_status = "INCONCLUSIVE"
    else:
        sample_status = "SUFFICIENT"

    wr = round(len(winning) / comp_c * 100.0, 2) if comp_c > 0 else None
    gross_w = sum(winning)
    gross_l = abs(sum(losing))
    pf = round(gross_w / gross_l, 2) if gross_l > 0.0 else (None if gross_w == 0.0 else None)
    net_p = round(sum(pnls), 2)
    ret_pct = round(net_p / initial_capital * 100.0, 2)

    # Expectancy
    avg_w = (gross_w / len(winning)) if winning else 0.0
    avg_l = (-gross_l / len(losing)) if losing else 0.0
    if comp_c > 0:
        p_w = len(winning) / comp_c
        p_l = len(losing) / comp_c
        exp = round((p_w * avg_w) + (p_l * avg_l), 2)
    else:
        exp = None

    avg_r = round(sum(r_mults) / len(r_mults), 2) if r_mults else None
    tot_fees = round(sum(fees), 2)
    tot_slips = round(sum(slips), 2)

    # Maximum Drawdown capped at 100.0%
    cum = initial_capital
    peak = initial_capital
    max_dd = 0.0
    for p in pnls:
        cum += p
        if cum > peak:
            peak = cum
        if peak > 0.0:
            dd = ((peak - max(0.0, cum)) / peak) * 100.0
            if dd > max_dd:
                max_dd = dd

    return {
        "portfolio_type": "FILTERED" if is_filtered else "BASELINE",
        "sample_status": sample_status,
        "is_inconclusive": comp_c < 30,
        "is_insufficient": comp_c < 10,
        "total_opportunities": opp_count,
        "approved_count": approved_count,
        "rejected_count": rejected_count,
        "executed_trades": len(cohort),
        "completed_trades": comp_c,
        "pending_trades": pending_c,
        "active_trades": active_c,
        "unresolved_trades": pending_c + active_c,
        "expired_trades": expired_c,
        "winning_trades": len(winning),
        "losing_trades": len(losing),
        "breakeven_trades": len(breakeven),
        "win_rate_pct": wr,
        "profit_factor": pf,
        "net_pnl": net_p,
        "return_pct": ret_pct,
        "expectancy_per_trade": exp,
        "avg_r_multiple": avg_r,
        "max_drawdown_pct": round(max_dd, 2),
        "total_fees": tot_fees,
        "total_slippage": tot_slips,
        "total_bars_observed": sum(bars),
    }


# ==============================================================================
# Forward Tracking Persistence Backends
# ==============================================================================

class TrackingBackend(ABC):
    """Abstract interface defining operations for forward-tracking persistence backends."""

    @property
    @abstractmethod
    def backend_type(self) -> str:
        """Name of the active persistence backend ('json' or 'sqlite')."""
        ...

    @abstractmethod
    def get_record(self, signal_id: str) -> ForwardTrackedRecord | None:
        """Retrieve record by signal_id."""
        ...

    @abstractmethod
    def list_records(self) -> list[ForwardTrackedRecord]:
        """List all tracking records."""
        ...

    @abstractmethod
    def list_open_records(self) -> list[ForwardTrackedRecord]:
        """List records with open trades (PENDING_FILL or ACTIVE in either portfolio)."""
        ...

    @abstractmethod
    def save_new_record(self, record: ForwardTrackedRecord) -> ForwardTrackedRecord:
        """Persist a new signal evaluation candidate."""
        ...

    @abstractmethod
    def save_updated_records(self, records: Sequence[ForwardTrackedRecord]) -> int:
        """Persist updated records atomically."""
        ...

    @abstractmethod
    def close(self) -> None:
        """Release locks or connection pools."""
        ...


class JsonTrackingBackend(TrackingBackend):
    """File-backed JSON persistence backend with advisory locking and atomic rewrite."""

    def __init__(
        self,
        state_file_path: str | Path | None,
        *,
        acquire_lock: bool = False,
        simulation_settings: Mapping[str, Any] | None = None,
    ) -> None:
        self._state_file_path = Path(state_file_path).resolve() if state_file_path else None
        self._acquire_lock = acquire_lock
        self._simulation_settings = dict(simulation_settings or {})
        self._lock: Any | None = None
        if self._acquire_lock and self._state_file_path is not None:
            from src.paper_portfolio import StateFileLock
            self._lock = StateFileLock(self._state_file_path)
            self._lock.acquire()

        self._records: dict[str, ForwardTrackedRecord] = {}
        self.load_state()

    @property
    def backend_type(self) -> str:
        return BACKEND_JSON

    @property
    def state_file_path(self) -> Path | None:
        return self._state_file_path

    @property
    def records_map(self) -> dict[str, ForwardTrackedRecord]:
        return self._records

    def get_record(self, signal_id: str) -> ForwardTrackedRecord | None:
        return self._records.get(signal_id)

    def list_records(self) -> list[ForwardTrackedRecord]:
        return list(self._records.values())

    def list_open_records(self) -> list[ForwardTrackedRecord]:
        return [
            rec for rec in self._records.values()
            if rec.status in (TRACKING_STATUS_PENDING, TRACKING_STATUS_ACTIVE)
            or rec.baseline_status in (TRACKING_STATUS_PENDING, TRACKING_STATUS_ACTIVE)
        ]

    def save_new_record(self, record: ForwardTrackedRecord) -> ForwardTrackedRecord:
        self._records[record.signal_id] = record
        self.save_state()
        return record

    def save_updated_records(self, records: Sequence[ForwardTrackedRecord]) -> int:
        for r in records:
            self._records[r.signal_id] = r
        if records:
            self.save_state()
        return len(records)

    def close(self) -> None:
        if self._lock is not None and getattr(self._lock, "is_locked", False):
            try:
                self._lock.release()
            except Exception as exc:
                logger.warning("Error releasing forward tracking state lock: %s", exc)
            self._lock = None

    def save_state(self) -> None:
        if self._state_file_path is None:
            return

        payload = {
            "version": "1.1",
            "updated_at_utc": datetime.now(timezone.utc).isoformat(),
            "simulation_settings": self._simulation_settings,
            "records": {k: v.to_dict() for k, v in self._records.items()},
        }

        target_path = self._state_file_path
        target_path.parent.mkdir(parents=True, exist_ok=True)

        temp_fd, temp_path = tempfile.mkstemp(
            dir=str(target_path.parent),
            prefix="forward_tracking_",
            suffix=".tmp",
        )
        try:
            with os.fdopen(temp_fd, "w", encoding="utf-8") as f:
                json.dump(payload, f, indent=2)
            os.replace(temp_path, target_path)
        except Exception as exc:
            if os.path.exists(temp_path):
                try:
                    os.remove(temp_path)
                except OSError:
                    pass
            logger.error("Failed to save forward tracking state to %s: %s", target_path, exc)
            raise

    def load_state(self) -> None:
        if self._state_file_path is None or not self._state_file_path.exists():
            return

        try:
            with open(self._state_file_path, "r", encoding="utf-8") as f:
                data = json.load(f)
            raw_records = data.get("records", {})
            self._records.clear()
            for k, v in raw_records.items():
                try:
                    self._records[k] = ForwardTrackedRecord.from_dict(v)
                except Exception as parse_err:
                    logger.warning("Skipping corrupted tracking record %s: %s", k, parse_err)
        except Exception as exc:
            logger.warning("Could not load forward tracking state from %s: %s", self._state_file_path, exc)


class SqliteTrackingBackend(TrackingBackend):
    """Database-backed persistence backend using ForwardTrackingRepository."""

    def __init__(
        self,
        db_path_or_url: str | Path | None = None,
        *,
        repository: Any | None = None,
        simulation_settings: Mapping[str, Any] | None = None,
    ) -> None:
        from src.repository import (
            DuplicateEntityError,
            EntityNotFoundError,
            ForwardTrackingRepository,
            IntegrityViolationError,
            RepositoryError,
        )

        if repository is not None:
            self._repo: ForwardTrackingRepository = repository
            self._owns_repo = False
        else:
            try:
                self._repo = ForwardTrackingRepository(db_path_or_url)
                self._owns_repo = True
            except Exception as init_err:
                logger.error("Failed to initialize SQLite forward tracking repository: %s", init_err)
                raise

        if simulation_settings:
            try:
                self._repo.update_simulation_settings(simulation_settings)
            except Exception as settings_err:
                logger.debug("Could not record simulation settings to SQLite: %s", settings_err)

    @property
    def backend_type(self) -> str:
        return BACKEND_SQLITE

    @property
    def repository(self) -> Any:
        return self._repo

    def get_record(self, signal_id: str) -> ForwardTrackedRecord | None:
        return self._repo.get_record(signal_id)

    def list_records(self) -> list[ForwardTrackedRecord]:
        return self._repo.list_records()

    def list_open_records(self) -> list[ForwardTrackedRecord]:
        return self._repo.list_open_records()

    def save_new_record(self, record: ForwardTrackedRecord) -> ForwardTrackedRecord:
        from src.repository import DuplicateEntityError
        try:
            return self._repo.create_record(record)
        except DuplicateEntityError:
            existing = self._repo.get_record(record.signal_id)
            if existing is not None:
                return existing
            raise

    def save_updated_records(self, records: Sequence[ForwardTrackedRecord]) -> int:
        if not records:
            return 0
        with self._repo.transaction() as session:
            for rec in records:
                self._repo.update_record(rec, session=session)
        return len(records)

    def save_state(self) -> None:
        """Synchronize settings or no-op since SQLite writes are committed per transaction."""
        pass

    def load_state(self) -> None:
        """Explicitly refresh state or no-op since queries read directly from SQLite."""
        pass

    def close(self) -> None:
        if self._owns_repo:
            self._repo.close()


# ==============================================================================
# Forward Tracking Manager
# ==============================================================================

class ForwardTrackingManager:
    """Persistent, auditable forward tracking and stability validation manager.

    Maintains append-only audit records of signal evaluations and progresses trade outcomes
    strictly as subsequent market candles arrive. Tracks Baseline vs Filtered portfolios
    side-by-side using identical execution assumptions (fees, slippage, conservative touches).
    Supports explicitly selected JSON file or SQLite database persistence backends.
    """

    def __init__(
        self,
        state_file_path: str | Path | None = None,
        *,
        backend: str = BACKEND_JSON,
        db_path_or_url: str | Path | None = None,
        repository: Any | None = None,
        fee_rate: float = 0.001,
        slippage_rate: float = 0.0005,
        trade_notional_usd: float = 1_000.0,
        initial_capital: float = 10_000.0,
        max_expiry_bars: int = 48,
        conservative_same_candle: bool = True,
        acquire_lock: bool = False,
    ) -> None:
        """Initialize manager with backend, file/db path, and simulation settings."""
        norm_backend = str(backend).strip().lower()
        if norm_backend not in SUPPORTED_BACKENDS:
            raise ValidationError(
                f"Invalid tracking backend '{backend}'. Supported backends: {SUPPORTED_BACKENDS}."
            )
        self._backend_type = norm_backend
        self._fee_rate = float(fee_rate)
        self._slippage_rate = float(slippage_rate)
        self._trade_notional_usd = float(trade_notional_usd)
        self._initial_capital = float(initial_capital)
        self._max_expiry_bars = int(max_expiry_bars)
        self._conservative_same_candle = bool(conservative_same_candle)
        self._state_file_path = Path(state_file_path).resolve() if state_file_path else None

        sim_settings = {
            "fee_rate": self._fee_rate,
            "slippage_rate": self._slippage_rate,
            "trade_notional_usd": self._trade_notional_usd,
            "initial_capital": self._initial_capital,
            "max_expiry_bars": self._max_expiry_bars,
            "conservative_same_candle": self._conservative_same_candle,
        }

        if norm_backend == BACKEND_SQLITE:
            target_db = db_path_or_url or state_file_path
            if target_db is None and repository is None:
                raise ValidationError("SQLite backend requires db_path_or_url or repository.")
            if target_db is not None and db_path_or_url is None and Path(str(target_db)).suffix.lower() == ".json":
                raise ValidationError(
                    f"Inconsistent configuration: backend is 'sqlite' but file path '{target_db}' has '.json' extension. "
                    "Specify a SQLite database file (.db) or SQLite connection URL."
                )
            if db_path_or_url is not None and state_file_path is not None:
                if Path(str(db_path_or_url)).resolve() != Path(str(state_file_path)).resolve() and Path(str(state_file_path)).suffix.lower() == ".json":
                    raise ValidationError(
                        f"Inconsistent configuration: simultaneous JSON state file '{state_file_path}' "
                        f"and SQLite database '{db_path_or_url}' specified."
                    )
            try:
                self._backend: TrackingBackend = SqliteTrackingBackend(
                    db_path_or_url=target_db,
                    repository=repository,
                    simulation_settings=sim_settings,
                )
            except ValidationError:
                raise
            except Exception as exc:
                logger.error("Failed to initialize SQLite forward tracking backend: %s", exc)
                raise ValidationError(f"Failed to initialize SQLite tracking backend: {exc}") from exc
            self._records = {}
            self.load_state()
        else:
            if db_path_or_url is not None and state_file_path is None:
                raise ValidationError(
                    "Inconsistent configuration: backend is 'json' but db_path_or_url was specified."
                )
            self._backend = JsonTrackingBackend(
                state_file_path=self._state_file_path,
                acquire_lock=acquire_lock,
                simulation_settings=sim_settings,
            )
            self._records = self._backend.records_map

    @property
    def backend_type(self) -> str:
        """Active persistence backend name ('json' or 'sqlite')."""
        return self._backend_type

    @property
    def backend(self) -> TrackingBackend:
        """Active persistence backend instance."""
        return self._backend

    @property
    def _lock(self) -> Any:
        """Underlying file or process lock for single-instance protection."""
        return getattr(self._backend, "_lock", None)

    def close(self) -> None:
        """Release state file lock or database connection resources."""
        if hasattr(self, "_backend") and self._backend is not None:
            self._backend.close()

    def __enter__(self) -> ForwardTrackingManager:
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self.close()

    def __del__(self) -> None:
        try:
            self.close()
        except Exception:
            pass

    @property
    def records(self) -> Mapping[str, ForwardTrackedRecord]:
        """All forward tracked records keyed by signal_id."""
        if self._backend_type == BACKEND_JSON:
            return MappingProxyType(self._records)
        all_recs = self._backend.list_records()
        return MappingProxyType({r.signal_id: r for r in all_recs})

    def get_record(self, signal_id: str) -> ForwardTrackedRecord | None:
        """Retrieve an individual forward tracked record by signal_id."""
        return self._backend.get_record(signal_id)

    def list_open_records(self) -> list[ForwardTrackedRecord]:
        """Retrieve all open forward tracking records (PENDING_FILL or ACTIVE in either portfolio)."""
        return self._backend.list_open_records()

    def record_decision(
        self,
        symbol: str,
        timeframe: str,
        candle_close_time: int,
        baseline_signal: TradingSignal | str,
        multi_factor_result: MultiFactorAnalysisResult | None = None,
        trade_plan: TradePlan | Any | None = None,
        *,
        baseline_rationale: str = "",
        execution_assumptions: Mapping[str, Any] | None = None,
        missing_data_status: Mapping[str, bool] | None = None,
    ) -> ForwardTrackedRecord:
        """Record an evaluated signal opportunity and its multi-factor decision.

        Idempotent: If signal_id already exists, returns existing record without duplicating.
        Persists both approved and rejected candidates to prevent survivorship bias.
        """
        norm_sym = validate_symbol(symbol)
        norm_tf = validate_timeframe(timeframe)
        sig_str = baseline_signal.signal if isinstance(baseline_signal, TradingSignal) else str(baseline_signal)
        rat = baseline_signal.rationale if isinstance(baseline_signal, TradingSignal) else baseline_rationale

        signal_id = f"{norm_sym}_{norm_tf}_{candle_close_time}_{sig_str}"

        # Idempotency guardrail: do not overwrite active/resolved record
        existing = self.get_record(signal_id)
        if existing is not None:
            return existing

        if multi_factor_result is not None:
            is_approved = multi_factor_result.is_approved
            ev_score = multi_factor_result.evidence_score
            appr_reason = multi_factor_result.approval_reason
            rej_reasons = list(multi_factor_result.rejection_reasons)
            conflicts = list(multi_factor_result.conflicting_factors)
            final_dec = "APPROVED" if is_approved else "REJECTED"

            t_sum = (
                multi_factor_result.technical_evidence.summary
                if hasattr(multi_factor_result, "technical_evidence") and multi_factor_result.technical_evidence is not None
                else ""
            )
            v_sum = (
                multi_factor_result.volume_evidence.summary
                if hasattr(multi_factor_result, "volume_evidence") and multi_factor_result.volume_evidence is not None
                else ""
            )
            c_sum = (
                multi_factor_result.market_context_evidence.summary
                if hasattr(multi_factor_result, "market_context_evidence") and multi_factor_result.market_context_evidence is not None
                else ""
            )
            n_sum = (
                multi_factor_result.news_evidence.summary
                if hasattr(multi_factor_result, "news_evidence") and multi_factor_result.news_evidence is not None
                else ""
            )

            mtf_status = "UNAVAILABLE"
            if hasattr(multi_factor_result, "technical_evidence") and multi_factor_result.technical_evidence is not None:
                mtf_status = getattr(multi_factor_result.technical_evidence, "status", "UNAVAILABLE")

            vol_status = "NEUTRAL"
            vol_rvol = None
            if hasattr(multi_factor_result, "volume_evidence") and multi_factor_result.volume_evidence is not None:
                ve = multi_factor_result.volume_evidence
                vol_rvol = getattr(ve, "relative_volume", None)
                if getattr(ve, "is_volume_expansion", False):
                    vol_status = "VOLUME_EXPANSION"
                elif getattr(ve, "is_breakout_supported", False):
                    vol_status = "BREAKOUT_SUPPORTED"
                elif getattr(ve, "is_climax_volume", False):
                    vol_status = "CLIMAX"
                elif getattr(ve, "is_volume_deficient", False):
                    vol_status = "DEFICIENT"
                else:
                    vol_status = getattr(ve, "status", "NEUTRAL")

            btc_status = "UNAVAILABLE"
            if hasattr(multi_factor_result, "market_context_evidence") and multi_factor_result.market_context_evidence is not None:
                btc_status = getattr(multi_factor_result.market_context_evidence, "status", "UNAVAILABLE")

            news_status = "UNAVAILABLE"
            if hasattr(multi_factor_result, "news_evidence") and multi_factor_result.news_evidence is not None:
                ne = multi_factor_result.news_evidence
                prov_st = getattr(ne, "provider_status", "")
                if prov_st in ("EMPTY", "UNAVAILABLE", "ERROR") or not getattr(ne, "articles", None):
                    news_status = "UNAVAILABLE"
                else:
                    news_status = getattr(ne, "overall_sentiment", "NEUTRAL")

            vol_missing = bool(
                hasattr(multi_factor_result, "volume_evidence")
                and getattr(multi_factor_result.volume_evidence, "status", "") == "UNAVAILABLE"
            )
        else:
            is_approved = False
            ev_score = 0.0
            appr_reason = "Multi-factor evaluation bypassed or unconfigured"
            rej_reasons = ["MULTI_FACTOR_UNCONFIGURED"]
            conflicts = []
            final_dec = "UNFILTERED_BASELINE"
            t_sum = ""
            v_sum = ""
            c_sum = ""
            n_sum = ""
            mtf_status = "UNAVAILABLE"
            vol_status = "NEUTRAL"
            vol_rvol = None
            btc_status = "UNAVAILABLE"
            news_status = "UNAVAILABLE"
            vol_missing = True

        init_status = TRACKING_STATUS_PENDING if is_approved else TRACKING_STATUS_REJECTED
        init_outcome = "" if is_approved else TRACKING_OUTCOME_REJECTED

        # Extract trade levels
        entry_ref: float | None = None
        sl: float | None = None
        tp1: float | None = None
        tp2: float | None = None
        tp3: float | None = None
        risk_dist: float | None = None

        if trade_plan is not None:
            entry_ref = getattr(trade_plan, "entry_price", getattr(trade_plan, "entry_reference", None))
            sl = getattr(trade_plan, "stop_loss", None)
            tp1 = getattr(trade_plan, "take_profit_1", None)
            tp2 = getattr(trade_plan, "take_profit_2", None)
            tp3 = getattr(trade_plan, "take_profit_3", None)
            risk_dist = getattr(trade_plan, "risk_distance", None)

        if risk_dist is None and entry_ref is not None and sl is not None:
            risk_dist = round(abs(entry_ref - sl), 8)

        # Baseline lifecycle initialization:
        # If candidate has valid entry and SL, it will be tracked in Baseline portfolio
        has_plan = (entry_ref is not None and sl is not None)
        b_status = TRACKING_STATUS_PENDING if (is_approved or has_plan) else TRACKING_STATUS_REJECTED
        b_outcome = "" if (is_approved or has_plan) else TRACKING_OUTCOME_REJECTED

        if missing_data_status is None:
            resolved_missing = {
                "missing_mtf": bool(mtf_status == "UNAVAILABLE"),
                "missing_volume": vol_missing,
                "missing_btc_context": bool(btc_status == "UNAVAILABLE"),
                "missing_news": bool(news_status == "UNAVAILABLE"),
            }
        else:
            resolved_missing = dict(missing_data_status)

        if execution_assumptions is None:
            resolved_assumptions = {
                "fee_rate": self._fee_rate,
                "slippage_rate": self._slippage_rate,
                "trade_notional_usd": self._trade_notional_usd,
                "initial_capital": self._initial_capital,
                "max_expiry_bars": self._max_expiry_bars,
                "conservative_same_candle": self._conservative_same_candle,
                "fill_model": "NEXT_BAR_OPEN",
            }
        else:
            resolved_assumptions = dict(execution_assumptions)

        rec = ForwardTrackedRecord(
            signal_id=signal_id,
            symbol=norm_sym,
            timeframe=norm_tf,
            direction=sig_str,
            candle_close_time=candle_close_time,
            baseline_signal=sig_str,
            baseline_rationale=rat,
            is_approved=is_approved,
            evidence_score=ev_score,
            approval_reason=appr_reason,
            rejection_reasons=rej_reasons,
            conflicting_factors=conflicts,
            technical_summary=t_sum,
            volume_summary=v_sum,
            market_context_summary=c_sum,
            news_summary=n_sum,
            entry_reference=entry_ref,
            stop_loss=sl,
            take_profit_1=tp1,
            take_profit_2=tp2,
            take_profit_3=tp3,
            risk_distance=risk_dist,
            status=init_status,
            outcome=init_outcome,
            final_decision=final_dec,
            mtf_component=mtf_status,
            volume_component=vol_status,
            volume_rvol=vol_rvol,
            btc_context_component=btc_status,
            news_component=news_status,
            missing_data_status=resolved_missing,
            execution_assumptions=resolved_assumptions,
            baseline_status=b_status,
            baseline_outcome=b_outcome,
        )

        saved = self._backend.save_new_record(rec)
        self._records[signal_id] = saved
        return saved

    def update_outcomes(self, candles: Sequence[Candle]) -> int:
        """Update outcomes of open setups strictly from subsequent fully closed candles.

        Simulates identical execution mechanics for both Baseline and Filtered portfolios.

        Returns:
            Number of records whose status or metrics were updated.
        """
        if not candles:
            return 0

        open_candidates = self._backend.list_open_records()
        if not open_candidates:
            return 0

        updated_records: list[ForwardTrackedRecord] = []

        for rec in open_candidates:
            needs_update = (
                rec.status in (TRACKING_STATUS_PENDING, TRACKING_STATUS_ACTIVE)
                or rec.baseline_status in (TRACKING_STATUS_PENDING, TRACKING_STATUS_ACTIVE)
            )
            if not needs_update:
                continue

            # Filter relevant candles for this setup (strictly after decision candle close)
            matching = [
                c for c in candles
                if c.symbol == rec.symbol
                and c.timeframe == rec.timeframe
                and c.is_closed
                and c.open_time >= rec.candle_close_time
            ]
            if not matching:
                continue

            matching.sort(key=lambda c: (c.open_time, c.close_time))

            rec_modified = False

            # Step 1: Fill pending order at next bar open
            if rec.baseline_status == TRACKING_STATUS_PENDING or (rec.is_approved and rec.status == TRACKING_STATUS_PENDING):
                fill_bar = matching[0]
                if rec.direction == SIGNAL_BUY:
                    fill_p = round(fill_bar.open_price * (1.0 + self._slippage_rate), 8)
                else:  # SIGNAL_SELL
                    fill_p = round(fill_bar.open_price * (1.0 - self._slippage_rate), 8)

                fill_time = fill_bar.open_time

                rec.baseline_fill_price = fill_p
                rec.baseline_fill_time_ms = fill_time
                rec.baseline_status = TRACKING_STATUS_ACTIVE
                rec.baseline_bars_observed = 0
                rec.baseline_mfe_pct = 0.0
                rec.baseline_mae_pct = 0.0

                if rec.is_approved:
                    rec.fill_price = fill_p
                    rec.fill_time_ms = fill_time
                    rec.status = TRACKING_STATUS_ACTIVE
                    rec.bars_observed = 0
                    rec.mfe_pct = 0.0
                    rec.mae_pct = 0.0

                rec.updated_at_utc = datetime.now(timezone.utc).isoformat()
                rec_modified = True

            # Step 2: Track active position across subsequent bars
            if rec.baseline_status == TRACKING_STATUS_ACTIVE and rec.baseline_fill_price is not None:
                fill_price = rec.baseline_fill_price
                sl = rec.stop_loss
                tp1 = rec.take_profit_1
                tp2 = rec.take_profit_2
                tp3 = rec.take_profit_3

                quantity = self._trade_notional_usd / fill_price
                entry_fee = self._trade_notional_usd * self._fee_rate
                entry_slip = quantity * fill_price * self._slippage_rate

                rec_max_expiry = int(rec.execution_assumptions.get("max_expiry_bars", self._max_expiry_bars))

                for bar in matching:
                    if bar.open_time < (rec.baseline_fill_time_ms or 0):
                        continue

                    # IDEMPOTENCY GUARD: Record can observe a candle only when its close timestamp
                    # is strictly newer than the last candle observed by that record.
                    if (
                        rec.baseline_last_observed_candle_close_ms is not None
                        and bar.close_time <= rec.baseline_last_observed_candle_close_ms
                    ):
                        continue

                    rec.baseline_bars_observed += 1
                    rec.baseline_last_observed_candle_close_ms = bar.close_time
                    if rec.is_approved:
                        rec.bars_observed = rec.baseline_bars_observed
                        rec.last_observed_candle_close_ms = bar.close_time

                    # Synchronize into execution_assumptions for durable persistence
                    rec.execution_assumptions["baseline_last_observed_candle_close_ms"] = rec.baseline_last_observed_candle_close_ms
                    if rec.is_approved:
                        rec.execution_assumptions["last_observed_candle_close_ms"] = rec.last_observed_candle_close_ms

                    rec_modified = True
                    rec.updated_at_utc = datetime.now(timezone.utc).isoformat()

                    # MFE / MAE tracking
                    if rec.direction == SIGNAL_BUY:
                        fav = (bar.high_price - fill_price) / fill_price * 100.0
                        adv = (fill_price - bar.low_price) / fill_price * 100.0
                    else:
                        fav = (fill_price - bar.low_price) / fill_price * 100.0
                        adv = (bar.high_price - fill_price) / fill_price * 100.0

                    rec.baseline_mfe_pct = max(rec.baseline_mfe_pct or 0.0, fav)
                    rec.baseline_mae_pct = max(rec.baseline_mae_pct or 0.0, adv)
                    if rec.is_approved:
                        rec.mfe_pct = rec.baseline_mfe_pct
                        rec.mae_pct = rec.baseline_mae_pct

                    # Check hit conditions
                    if rec.direction == SIGNAL_BUY:
                        sl_hit = sl is not None and bar.low_price <= sl
                        tp1_hit = tp1 is not None and bar.high_price >= tp1
                        tp2_hit = tp2 is not None and bar.high_price >= tp2
                        tp3_hit = tp3 is not None and bar.high_price >= tp3
                    else:
                        sl_hit = sl is not None and bar.high_price >= sl
                        tp1_hit = tp1 is not None and bar.low_price <= tp1
                        tp2_hit = tp2 is not None and bar.low_price <= tp2
                        tp3_hit = tp3 is not None and bar.low_price <= tp3

                    resolved_now = False
                    b_outcome = ""
                    raw_exit = None

                    # Conservative same-candle touch rule
                    if sl_hit and (tp1_hit or tp2_hit or tp3_hit):
                        if self._conservative_same_candle:
                            resolved_now = True
                            b_outcome = TRACKING_OUTCOME_AMBIGUOUS
                            raw_exit = sl or fill_price
                    elif sl_hit:
                        resolved_now = True
                        b_outcome = TRACKING_OUTCOME_SL
                        raw_exit = sl or fill_price
                    elif tp1_hit:
                        resolved_now = True
                        if tp3_hit and tp3 is not None:
                            b_outcome = TRACKING_OUTCOME_TP3
                            raw_exit = tp3
                        elif tp2_hit and tp2 is not None:
                            b_outcome = TRACKING_OUTCOME_TP2
                            raw_exit = tp2
                        else:
                            b_outcome = TRACKING_OUTCOME_TP1
                            raw_exit = tp1
                    elif rec.baseline_bars_observed >= rec_max_expiry:
                        resolved_now = True
                        b_outcome = TRACKING_OUTCOME_EXPIRED
                        raw_exit = bar.close_price

                    if resolved_now and raw_exit is not None:
                        slip_dir = (1.0 - self._slippage_rate) if rec.direction == SIGNAL_BUY else (1.0 + self._slippage_rate)
                        exit_price = round(raw_exit * slip_dir, 8)
                        exit_time = bar.close_time

                        rec.baseline_status = TRACKING_STATUS_EXPIRED if b_outcome == TRACKING_OUTCOME_EXPIRED else TRACKING_STATUS_RESOLVED
                        rec.baseline_outcome = b_outcome
                        rec.baseline_exit_price = exit_price
                        rec.baseline_exit_time_ms = exit_time

                        if rec.direction == SIGNAL_BUY:
                            rec.baseline_gross_pnl = round(quantity * (exit_price - fill_price), 2)
                        else:
                            rec.baseline_gross_pnl = round(quantity * (fill_price - exit_price), 2)

                        exit_fee = quantity * exit_price * self._fee_rate
                        exit_slip = quantity * exit_price * self._slippage_rate
                        rec.baseline_fees_paid = round(entry_fee + exit_fee, 2)
                        rec.baseline_slippage_cost = round(entry_slip + exit_slip, 2)
                        rec.baseline_net_pnl = round((rec.baseline_gross_pnl or 0.0) - (rec.baseline_fees_paid or 0.0), 2)

                        if rec.risk_distance and rec.risk_distance > 0.0:
                            risk_usd = quantity * rec.risk_distance
                            rec.baseline_r_multiple = round((rec.baseline_net_pnl or 0.0) / risk_usd, 2) if risk_usd > 0.0 else None

                        # Mirror to primary fields if approved
                        if rec.is_approved:
                            rec.status = rec.baseline_status
                            rec.outcome = rec.baseline_outcome
                            rec.exit_price = rec.baseline_exit_price
                            rec.exit_time_ms = rec.baseline_exit_time_ms
                            rec.gross_pnl = rec.baseline_gross_pnl
                            rec.fees_paid = rec.baseline_fees_paid
                            rec.slippage_cost = rec.baseline_slippage_cost
                            rec.net_pnl = rec.baseline_net_pnl
                            rec.r_multiple = rec.baseline_r_multiple
                            rec.last_observed_candle_close_ms = rec.baseline_last_observed_candle_close_ms
                            rec.execution_assumptions["last_observed_candle_close_ms"] = rec.last_observed_candle_close_ms

                        rec.updated_at_utc = datetime.now(timezone.utc).isoformat()
                        rec_modified = True
                        break

            if rec_modified:
                updated_records.append(rec)
                self._records[rec.signal_id] = rec

        if updated_records:
            self._backend.save_updated_records(updated_records)

        return len(updated_records)

    def expire_delisted_symbol(self, symbol: str, reason: str = "Symbol delisted or unavailable") -> int:
        """Safely terminate all open records for a permanently delisted symbol.

        Preserves original entry price, entry fee, execution assumptions, and audit trail.
        Does not fabricate an exit price or realized trade gains when no executable price exists.
        Active positions incur the entry fee as net loss. Pending orders expire without fills or fees.

        Returns:
            Number of records transitioned to EXPIRED.
        """
        open_candidates = self._backend.list_open_records()
        target_recs = [r for r in open_candidates if r.symbol == symbol]
        if not target_recs:
            return 0

        now_iso = datetime.now(timezone.utc).isoformat()
        updated: list[ForwardTrackedRecord] = []

        for rec in target_recs:
            modified = False
            # Terminate baseline if open
            if rec.baseline_status in (TRACKING_STATUS_PENDING, TRACKING_STATUS_ACTIVE):
                rec.baseline_status = TRACKING_STATUS_EXPIRED
                rec.baseline_outcome = TRACKING_OUTCOME_DELISTED
                if rec.baseline_fill_price is not None:
                    b_entry_fee = (
                        rec.baseline_fees_paid
                        if rec.baseline_fees_paid is not None and rec.baseline_fees_paid > 0.0
                        else round(self._trade_notional_usd * self._fee_rate, 2)
                    )
                    rec.baseline_exit_price = None
                    rec.baseline_gross_pnl = None
                    rec.baseline_fees_paid = b_entry_fee
                    rec.baseline_net_pnl = round(-b_entry_fee, 2)
                else:
                    rec.baseline_fees_paid = 0.0
                    rec.baseline_net_pnl = 0.0
                modified = True

            # Terminate filtered if open
            if rec.status in (TRACKING_STATUS_PENDING, TRACKING_STATUS_ACTIVE):
                rec.status = TRACKING_STATUS_EXPIRED
                rec.outcome = TRACKING_OUTCOME_DELISTED
                if rec.fill_price is not None:
                    f_entry_fee = (
                        rec.fees_paid
                        if rec.fees_paid is not None and rec.fees_paid > 0.0
                        else round(self._trade_notional_usd * self._fee_rate, 2)
                    )
                    rec.exit_price = None
                    rec.gross_pnl = None
                    rec.fees_paid = f_entry_fee
                    rec.net_pnl = round(-f_entry_fee, 2)
                else:
                    rec.fees_paid = 0.0
                    rec.net_pnl = 0.0
                modified = True

            if modified:
                rec.execution_assumptions["delisted_reason"] = reason
                rec.updated_at_utc = now_iso
                updated.append(rec)
                self._records[rec.signal_id] = rec

        if updated:
            self._backend.save_updated_records(updated)

        return len(updated)

    def get_summary(self) -> ForwardTrackingSummary:
        """Compute aggregate summary, Baseline vs Filtered comparisons, and factor stability breakdowns."""
        all_recs = self._backend.list_records()
        total_count = len(all_recs)

        approved = [r for r in all_recs if r.is_approved]
        rejected = [r for r in all_recs if not r.is_approved]

        pending_fill = sum(1 for r in approved if r.status == TRACKING_STATUS_PENDING)
        active = sum(1 for r in approved if r.status == TRACKING_STATUS_ACTIVE)
        resolved = sum(1 for r in approved if r.status == TRACKING_STATUS_RESOLVED)
        expired = sum(1 for r in approved if r.status == TRACKING_STATUS_EXPIRED)

        rejection_tally: dict[str, int] = {}
        for r in rejected:
            for reason in r.conflicting_factors:
                rejection_tally[reason] = rejection_tally.get(reason, 0) + 1

        completed = [
            r for r in approved
            if r.status in (TRACKING_STATUS_RESOLVED, TRACKING_STATUS_EXPIRED)
            and r.net_pnl is not None
        ]
        completed.sort(key=lambda r: (r.candle_close_time, r.signal_id))
        comp_count = len(completed)

        winning = [r for r in completed if (r.net_pnl or 0.0) > 0.0]
        losing = [r for r in completed if (r.net_pnl or 0.0) < 0.0]

        win_rate = (len(winning) / comp_count * 100.0) if comp_count > 0 else None

        gross_win = sum(r.net_pnl or 0.0 for r in winning)
        gross_loss = abs(sum(r.net_pnl or 0.0 for r in losing))
        profit_factor = (gross_win / gross_loss) if gross_loss > 0.0 else (None if gross_win == 0.0 else None)

        net_pnl = sum(r.net_pnl or 0.0 for r in completed)
        r_mults = [r.r_multiple for r in completed if r.r_multiple is not None]
        avg_r = (sum(r_mults) / len(r_mults)) if r_mults else None

        # Score band distribution and win rates
        bands = [
            ("<60", 0.0, 59.9),
            ("60-69", 60.0, 69.9),
            ("70-79", 70.0, 79.9),
            ("80-89", 80.0, 89.9),
            ("90-100", 90.0, 100.0),
        ]
        band_dist: dict[str, int] = {}
        band_wr: dict[str, float | None] = {}
        breakdown_by_score: dict[str, Any] = {}

        for b_name, b_min, b_max in bands:
            cohort = [r for r in all_recs if b_min <= r.evidence_score <= b_max]
            band_dist[b_name] = len(cohort)
            comp_cohort = [
                r for r in cohort
                if r.status in (TRACKING_STATUS_RESOLVED, TRACKING_STATUS_EXPIRED)
                and r.net_pnl is not None
            ]
            if comp_cohort:
                w_c = sum(1 for r in comp_cohort if (r.net_pnl or 0.0) > 0.0)
                band_wr[b_name] = round(w_c / len(comp_cohort) * 100.0, 1)
            else:
                band_wr[b_name] = None

            breakdown_by_score[b_name] = {
                "score_range": f"{b_min}-{b_max}",
                "candidate_count": len(cohort),
                "baseline": _calculate_cohort_metrics(cohort, is_filtered=False, initial_capital=self._initial_capital),
                "filtered": _calculate_cohort_metrics(cohort, is_filtered=True, initial_capital=self._initial_capital),
            }

        # Milestone 22F Side-by-side Portfolios
        baseline_metrics = _calculate_cohort_metrics(all_recs, is_filtered=False, initial_capital=self._initial_capital)
        filtered_metrics = _calculate_cohort_metrics(all_recs, is_filtered=True, initial_capital=self._initial_capital)
        rejected_metrics = _calculate_cohort_metrics(rejected, is_filtered=False, initial_capital=self._initial_capital)

        # Milestone 22F Breakdown by Symbol & Timeframe
        by_symbol_tf: dict[str, Any] = {}
        unique_sym_tfs = sorted({(r.symbol, r.timeframe) for r in all_recs})
        for sym, tf in unique_sym_tfs:
            key = f"{sym}_{tf}"
            cohort = [r for r in all_recs if r.symbol == sym and r.timeframe == tf]
            by_symbol_tf[key] = {
                "symbol": sym,
                "timeframe": tf,
                "candidate_count": len(cohort),
                "baseline": _calculate_cohort_metrics(cohort, is_filtered=False, initial_capital=self._initial_capital),
                "filtered": _calculate_cohort_metrics(cohort, is_filtered=True, initial_capital=self._initial_capital),
            }

        # Milestone 22F Breakdown by Volume Condition
        vol_conditions = ["VOLUME_EXPANSION", "BREAKOUT_SUPPORTED", "NEUTRAL", "DEFICIENT", "CLIMAX"]
        by_vol: dict[str, Any] = {}
        for cond in vol_conditions:
            cohort = [r for r in all_recs if r.volume_component == cond]
            by_vol[cond] = {
                "sample_count": len(cohort),
                "approved_count": sum(1 for r in cohort if r.is_approved),
                "baseline": _calculate_cohort_metrics(cohort, is_filtered=False, initial_capital=self._initial_capital),
                "filtered": _calculate_cohort_metrics(cohort, is_filtered=True, initial_capital=self._initial_capital),
            }

        # Milestone 22F Breakdown by Market Context (BTC)
        btc_conditions = ["ALIGNED", "NEUTRAL", "CONFLICTING", "SELF_REFERENCE", "UNAVAILABLE"]
        by_btc: dict[str, Any] = {}
        for ctx in btc_conditions:
            cohort = [r for r in all_recs if r.btc_context_component == ctx]
            by_btc[ctx] = {
                "sample_count": len(cohort),
                "approved_count": sum(1 for r in cohort if r.is_approved),
                "baseline": _calculate_cohort_metrics(cohort, is_filtered=False, initial_capital=self._initial_capital),
                "filtered": _calculate_cohort_metrics(cohort, is_filtered=True, initial_capital=self._initial_capital),
            }

        # Milestone 22F Breakdown by News Availability
        news_conditions = ["SUPPORTING", "NEUTRAL", "CONFLICTING", "UNAVAILABLE"]
        by_news: dict[str, Any] = {}
        for news_st in news_conditions:
            cohort = [r for r in all_recs if r.news_component == news_st or (news_st == "UNAVAILABLE" and r.missing_data_status.get("missing_news", False))]
            by_news[news_st] = {
                "sample_count": len(cohort),
                "approved_count": sum(1 for r in cohort if r.is_approved),
                "baseline": _calculate_cohort_metrics(cohort, is_filtered=False, initial_capital=self._initial_capital),
                "filtered": _calculate_cohort_metrics(cohort, is_filtered=True, initial_capital=self._initial_capital),
            }

        # Milestone 22F Chronological Windows (e.g. 7-day windows or chronological cohorts)
        chron_windows: list[dict[str, Any]] = []
        if all_recs:
            sorted_recs = sorted(all_recs, key=lambda r: (r.candle_close_time, r.signal_id))
            min_t = sorted_recs[0].candle_close_time
            max_t = sorted_recs[-1].candle_close_time
            span_ms = max_t - min_t

            # If span >= 7 days, bin weekly; otherwise create 3 chronological cohorts or 1 window
            week_ms = 7 * 86_400 * 1000
            if span_ms >= week_ms:
                cur_start = min_t
                idx = 1
                while cur_start <= max_t:
                    cur_end = cur_start + week_ms
                    cohort = [r for r in sorted_recs if cur_start <= r.candle_close_time < cur_end]
                    if cohort:
                        chron_windows.append({
                            "window_index": idx,
                            "start_time_ms": cur_start,
                            "end_time_ms": cur_end,
                            "candidate_count": len(cohort),
                            "baseline": _calculate_cohort_metrics(cohort, is_filtered=False, initial_capital=self._initial_capital),
                            "filtered": _calculate_cohort_metrics(cohort, is_filtered=True, initial_capital=self._initial_capital),
                        })
                    cur_start = cur_end
                    idx += 1
            else:
                # Divide into up to 3 equal chronological cohorts
                num_cohorts = min(3, len(sorted_recs)) if len(sorted_recs) >= 3 else 1
                chunk_sz = math.ceil(len(sorted_recs) / num_cohorts)
                for i in range(num_cohorts):
                    chunk = sorted_recs[i * chunk_sz: (i + 1) * chunk_sz]
                    if chunk:
                        chron_windows.append({
                            "window_index": i + 1,
                            "start_time_ms": chunk[0].candle_close_time,
                            "end_time_ms": chunk[-1].candle_close_time,
                            "candidate_count": len(chunk),
                            "baseline": _calculate_cohort_metrics(chunk, is_filtered=False, initial_capital=self._initial_capital),
                            "filtered": _calculate_cohort_metrics(chunk, is_filtered=True, initial_capital=self._initial_capital),
                        })

        # Milestone 4.16 Effective Simulation Settings
        sim_settings: dict[str, Any] = {
            "initial_capital": self._initial_capital,
            "trade_notional_usd": self._trade_notional_usd,
            "fee_rate": self._fee_rate,
            "slippage_rate": self._slippage_rate,
            "max_expiry_bars": self._max_expiry_bars,
            "conservative_same_candle": self._conservative_same_candle,
            "fill_model": "NEXT_BAR_OPEN",
        }
        if self._backend_type == BACKEND_SQLITE and hasattr(self._backend, "_repo"):
            try:
                db_settings_entity = self._backend._repo.get_simulation_settings()
                if db_settings_entity is not None:
                    sim_settings["database_settings"] = {
                        "initial_capital": db_settings_entity.initial_capital,
                        "trade_notional_usd": db_settings_entity.trade_notional_usd,
                        "fee_rate": db_settings_entity.fee_rate,
                        "slippage_rate": db_settings_entity.slippage_rate,
                        "max_expiry_bars": db_settings_entity.max_expiry_bars,
                        "conservative_same_candle": bool(db_settings_entity.conservative_same_candle),
                        "updated_at_utc": db_settings_entity.updated_at_utc,
                    }
            except Exception as db_err:
                logger.debug("Could not inspect database simulation settings: %s", db_err)

        # Milestone 4.16 Per-Record Assumptions Audit
        distinct_expiries = sorted({
            r.execution_assumptions.get("max_expiry_bars")
            for r in all_recs
            if r.execution_assumptions and "max_expiry_bars" in r.execution_assumptions
        })
        distinct_fee_rates = sorted({
            r.execution_assumptions.get("fee_rate")
            for r in all_recs
            if r.execution_assumptions and "fee_rate" in r.execution_assumptions
        })
        distinct_slippage_rates = sorted({
            r.execution_assumptions.get("slippage_rate")
            for r in all_recs
            if r.execution_assumptions and "slippage_rate" in r.execution_assumptions
        })
        distinct_notionals = sorted({
            r.execution_assumptions.get("trade_notional_usd")
            for r in all_recs
            if r.execution_assumptions and "trade_notional_usd" in r.execution_assumptions
        })

        has_settings_mismatch = (
            len(distinct_expiries) > 1
            or (bool(distinct_expiries) and distinct_expiries != [self._max_expiry_bars])
            or len(distinct_fee_rates) > 1
            or len(distinct_slippage_rates) > 1
        )

        record_assumptions_summary: dict[str, Any] = {
            "total_records_analyzed": len(all_recs),
            "distinct_max_expiry_bars": distinct_expiries,
            "distinct_fee_rates": distinct_fee_rates,
            "distinct_slippage_rates": distinct_slippage_rates,
            "distinct_trade_notional_usd": distinct_notionals,
            "has_settings_mismatch": has_settings_mismatch,
            "active_settings_max_expiry_bars": self._max_expiry_bars,
        }

        # Milestone 4.16 Small-Sample Warnings
        b_comp = baseline_metrics.get("completed_trades", 0)
        f_comp = filtered_metrics.get("completed_trades", 0)
        is_inconclusive = f_comp < 30 or b_comp < 30

        small_sample_warnings: dict[str, Any] = {
            "threshold_inconclusive": 30,
            "threshold_cohort_insufficient": 10,
            "filtered_completed_trades": f_comp,
            "baseline_completed_trades": b_comp,
            "filtered_status": "INCONCLUSIVE" if f_comp < 30 else "SUFFICIENT",
            "baseline_status": "INCONCLUSIVE" if b_comp < 30 else "SUFFICIENT",
            "is_inconclusive": is_inconclusive,
            "warning_message": (
                "WARNING: Completed trade sample size is below statistical review threshold (N < 30). "
                "All performance metrics (Win Rate, Profit Factor, Expectancy) must be treated as INCONCLUSIVE."
                if is_inconclusive else None
            ),
        }

        return ForwardTrackingSummary(
            total_records=total_count,
            approved_count=len(approved),
            rejected_count=len(rejected),
            pending_fill_count=pending_fill,
            active_count=active,
            resolved_count=resolved,
            expired_count=expired,
            rejection_reasons_tally=rejection_tally,
            completed_trades=comp_count,
            winning_trades=len(winning),
            losing_trades=len(losing),
            win_rate_pct=round(win_rate, 2) if win_rate is not None else None,
            profit_factor=round(profit_factor, 2) if profit_factor is not None else None,
            net_pnl=round(net_pnl, 2),
            avg_r_multiple=round(avg_r, 2) if avg_r is not None else None,
            score_band_distribution=band_dist,
            score_band_win_rates=band_wr,
            baseline_portfolio=baseline_metrics,
            filtered_portfolio=filtered_metrics,
            rejected_audit=rejected_metrics,
            breakdown_by_symbol_tf=by_symbol_tf,
            breakdown_by_volume=by_vol,
            breakdown_by_market_context=by_btc,
            breakdown_by_news=by_news,
            breakdown_by_score_band=breakdown_by_score,
            chronological_windows=chron_windows,
            simulation_settings=sim_settings,
            record_assumptions_summary=record_assumptions_summary,
            small_sample_warnings=small_sample_warnings,
        )

    def format_report(self, *, as_json: bool = False, as_markdown: bool = False) -> str:
        """Format human-readable, markdown, or JSON forward-tracking audit summary."""
        summary = self.get_summary()

        if as_json:
            return json.dumps(summary.to_dict(), indent=2)

        if as_markdown:
            return self._format_markdown_report(summary)

        return self._format_terminal_report(summary)

    def _format_terminal_report(self, summary: ForwardTrackingSummary) -> str:
        """Format clean ASCII terminal summary report."""
        lines = [
            "=" * 72,
            "FORWARD PAPER-TRACKING & SIGNAL AUDIT REPORT",
            "=" * 72,
            f"Total Evaluated Signals: {summary.total_records}",
            f"  Approved Candidates:   {summary.approved_count}",
            f"  Rejected Candidates:   {summary.rejected_count}",
        ]

        if summary.small_sample_warnings.get("is_inconclusive"):
            f_comp = summary.small_sample_warnings.get("filtered_completed_trades", 0)
            b_comp = summary.small_sample_warnings.get("baseline_completed_trades", 0)
            lines.extend([
                "",
                "[!] SAMPLE SIZE WARNING: INCONCLUSIVE (Completed trades < 30)",
                f"    Filtered: {f_comp} completed trade(s) ({summary.filtered_portfolio.get('sample_status', 'INCONCLUSIVE')})",
                f"    Baseline: {b_comp} completed trade(s) ({summary.baseline_portfolio.get('sample_status', 'INCONCLUSIVE')})",
                "    Performance metrics are preliminary and have wide confidence intervals.",
            ])

        lines.extend([
            "",
            "PORTFOLIO PERFORMANCE COMPARISON (IDENTICAL EXECUTION ASSUMPTIONS):",
            "-" * 72,
            f"{'Metric':<28} {'Baseline Portfolio':<22} {'Filtered Portfolio':<20}",
            "-" * 72,
        ])

        bp = summary.baseline_portfolio
        fp = summary.filtered_portfolio

        def _fmt_wr(m: Mapping[str, Any]) -> str:
            w = m.get("win_rate_pct")
            return f"{w:.1f}%" if w is not None else "N/A"

        def _fmt_pf(m: Mapping[str, Any]) -> str:
            p = m.get("profit_factor")
            return f"{p:.2f}" if p is not None else "N/A"

        def _fmt_pnl(m: Mapping[str, Any]) -> str:
            p = m.get("net_pnl", 0.0)
            return f"${p:+.2f}"

        def _fmt_ret(m: Mapping[str, Any]) -> str:
            r = m.get("return_pct", 0.0)
            return f"{r:+.2f}%"

        def _fmt_exp(m: Mapping[str, Any]) -> str:
            e = m.get("expectancy_per_trade")
            return f"${e:+.2f}" if e is not None else "N/A"

        def _fmt_r(m: Mapping[str, Any]) -> str:
            r = m.get("avg_r_multiple")
            return f"{r:+.2f}R" if r is not None else "N/A"

        def _fmt_dd(m: Mapping[str, Any]) -> str:
            d = m.get("max_drawdown_pct", 0.0)
            return f"{d:.1f}%"

        rows = [
            ("Candidates Evaluated", str(bp.get("total_opportunities", 0)), str(fp.get("total_opportunities", 0))),
            ("Trades Executed", str(bp.get("executed_trades", 0)), str(fp.get("executed_trades", 0))),
            ("Completed Trades", str(bp.get("completed_trades", 0)), str(fp.get("completed_trades", 0))),
            ("Sample Status", str(bp.get("sample_status", "N/A")), str(fp.get("sample_status", "N/A"))),
            ("Unresolved (Pending/Active)", f"{bp.get('pending_trades', 0)}/{bp.get('active_trades', 0)}", f"{fp.get('pending_trades', 0)}/{fp.get('active_trades', 0)}"),
            ("Winning / Losing", f"{bp.get('winning_trades', 0)} / {bp.get('losing_trades', 0)}", f"{fp.get('winning_trades', 0)} / {fp.get('losing_trades', 0)}"),
            ("Win Rate", _fmt_wr(bp), _fmt_wr(fp)),
            ("Profit Factor", _fmt_pf(bp), _fmt_pf(fp)),
            ("Net Simulated P&L", _fmt_pnl(bp), _fmt_pnl(fp)),
            ("Return on Capital", _fmt_ret(bp), _fmt_ret(fp)),
            ("Trade Expectancy", _fmt_exp(bp), _fmt_exp(fp)),
            ("Average R-Multiple", _fmt_r(bp), _fmt_r(fp)),
            ("Maximum Drawdown", _fmt_dd(bp), _fmt_dd(fp)),
            ("Total Fees Paid", f"${bp.get('total_fees', 0.0):.2f}", f"${fp.get('total_fees', 0.0):.2f}"),
            ("Total Slippage Cost", f"${bp.get('total_slippage', 0.0):.2f}", f"${fp.get('total_slippage', 0.0):.2f}"),
        ]

        for label, b_val, f_val in rows:
            lines.append(f"{label:<28} {b_val:<22} {f_val:<20}")

        lines.extend([
            "-" * 72,
            "",
            "REJECTED OPPORTUNITIES AUDIT (COUNTERFACTUAL SIMULATION):",
        ])
        rp = summary.rejected_audit
        lines.extend([
            f"  Total Rejected Candidates: {rp.get('total_opportunities', 0)}",
            f"  Hypothetical Trades Taken: {rp.get('executed_trades', 0)} (Completed: {rp.get('completed_trades', 0)})",
            f"  Hypothetical Win Rate:     {_fmt_wr(rp)}",
            f"  Hypothetical Net P&L:      {_fmt_pnl(rp)}",
            "",
            "AUDITED REJECTION REASONS TALLY:",
        ])
        if summary.rejection_reasons_tally:
            for factor, count in sorted(summary.rejection_reasons_tally.items()):
                lines.append(f"  - {factor}: {count}")
        else:
            lines.append("  (None recorded)")

        lines.extend([
            "",
            "EVIDENCE SCORE DISTRIBUTION & CALIBRATION:",
        ])
        for band, count in summary.score_band_distribution.items():
            wr = summary.score_band_win_rates.get(band)
            wr_str = f"{wr:.1f}% Win Rate" if wr is not None else "No Completed Trades"
            lines.append(f"  Score Band [{band}]: {count} candidate(s) -> {wr_str}")

        lines.extend([
            "",
            "FACTOR BREAKDOWNS (SAMPLE COUNTS & CONVERGENCE):",
            "  Volume Conditions:",
        ])
        for cond, c_data in summary.breakdown_by_volume.items():
            f_met = c_data.get("filtered", {})
            f_pnl = f_met.get("net_pnl", 0.0)
            f_comp = f_met.get("completed_trades", 0)
            warn_lbl = f" [{f_met.get('sample_status', 'INSUFFICIENT SAMPLE')}]" if f_comp < 10 else ""
            lines.append(f"    - {cond:<20}: {c_data.get('sample_count', 0)} setups (comp: {f_comp}) | Filtered Net PnL: ${f_pnl:+.2f}{warn_lbl}")

        lines.append("  BTC Market Context:")
        for ctx, c_data in summary.breakdown_by_market_context.items():
            f_met = c_data.get("filtered", {})
            f_pnl = f_met.get("net_pnl", 0.0)
            f_comp = f_met.get("completed_trades", 0)
            warn_lbl = f" [{f_met.get('sample_status', 'INSUFFICIENT SAMPLE')}]" if f_comp < 10 else ""
            lines.append(f"    - {ctx:<20}: {c_data.get('sample_count', 0)} setups (comp: {f_comp}) | Filtered Net PnL: ${f_pnl:+.2f}{warn_lbl}")

        lines.append("  News Sentiment & Status:")
        for n_st, c_data in summary.breakdown_by_news.items():
            f_met = c_data.get("filtered", {})
            f_pnl = f_met.get("net_pnl", 0.0)
            f_comp = f_met.get("completed_trades", 0)
            warn_lbl = f" [{f_met.get('sample_status', 'INSUFFICIENT SAMPLE')}]" if f_comp < 10 else ""
            lines.append(f"    - {n_st:<20}: {c_data.get('sample_count', 0)} setups (comp: {f_comp}) | Filtered Net PnL: ${f_pnl:+.2f}{warn_lbl}")

        lines.extend([
            "",
            "SIMULATION SETTINGS & EXECUTION ASSUMPTIONS:",
            f"  Initial Capital:       ${summary.simulation_settings.get('initial_capital', 10000.0):,.2f}",
            f"  Trade Notional:        ${summary.simulation_settings.get('trade_notional_usd', 1000.0):,.2f}",
            f"  Fee Rate / Slippage:   {summary.simulation_settings.get('fee_rate', 0.001)*100:.2f}% / {summary.simulation_settings.get('slippage_rate', 0.0005)*100:.2f}%",
            f"  Max Expiry Bars:       {summary.simulation_settings.get('max_expiry_bars', 48)} bars",
            f"  Fill Model:            {summary.simulation_settings.get('fill_model', 'NEXT_BAR_OPEN')}",
        ])
        rec_assump = summary.record_assumptions_summary
        if rec_assump.get("has_settings_mismatch"):
            lines.append(
                f"  [!] Note: Persisted records contain multiple max_expiry_bars values: "
                f"{rec_assump.get('distinct_max_expiry_bars', [])} (Active setting: {rec_assump.get('active_settings_max_expiry_bars')})"
            )

        lines.extend([
            "",
            "DISCLAIMER & METHODOLOGY NOTE:",
            "  Evidence scores are heuristic multi-factor confluence rankings and do not",
            "  represent empirical win probabilities. Historical performance and paper",
            "  tracking results are alert/simulation-only with zero live order execution.",
            "=" * 72,
        ])
        return "\n".join(lines)

    def _format_markdown_report(self, summary: ForwardTrackingSummary) -> str:
        """Format GitHub-flavored markdown report with structured tables."""
        bp = summary.baseline_portfolio
        fp = summary.filtered_portfolio

        bp_wr = f"{bp.get('win_rate_pct'):.1f}%" if bp.get("win_rate_pct") is not None else "N/A"
        fp_wr = f"{fp.get('win_rate_pct'):.1f}%" if fp.get("win_rate_pct") is not None else "N/A"
        bp_pf = f"{bp.get('profit_factor'):.2f}" if bp.get("profit_factor") is not None else "N/A"
        fp_pf = f"{fp.get('profit_factor'):.2f}" if fp.get("profit_factor") is not None else "N/A"
        bp_exp = f"${bp.get('expectancy_per_trade'):+.2f}" if bp.get("expectancy_per_trade") is not None else "N/A"
        fp_exp = f"${fp.get('expectancy_per_trade'):+.2f}" if fp.get("expectancy_per_trade") is not None else "N/A"

        lines = [
            "# Forward Paper-Tracking and Strategy Stability Report",
            "",
            f"**Total Signals Evaluated:** {summary.total_records}  ",
            f"**Approved Candidates:** {summary.approved_count} | **Rejected Candidates:** {summary.rejected_count}  ",
            "",
        ]

        if summary.small_sample_warnings.get("is_inconclusive"):
            f_comp = summary.small_sample_warnings.get("filtered_completed_trades", 0)
            b_comp = summary.small_sample_warnings.get("baseline_completed_trades", 0)
            lines.extend([
                "> [!WARNING]",
                "> **Sample Size Notice: INCONCLUSIVE ($N < 30$ Completed Trades)**  ",
                f"> Filtered completed trades: **{f_comp}** ({fp.get('sample_status', 'INCONCLUSIVE')}), Baseline completed trades: **{b_comp}** ({bp.get('sample_status', 'INCONCLUSIVE')}).  ",
                "> Performance metrics (Win Rate, Profit Factor, Expectancy) cannot be interpreted as empirical evidence of strategy edge.",
                "",
            ])

        lines.extend([
            "## Portfolio Comparison (Identical Execution Assumptions)",
            "",
            "| Metric | Baseline Paper Portfolio | Filtered Paper Portfolio |",
            "| :--- | :--- | :--- |",
            f"| Opportunities Evaluated | {bp.get('total_opportunities', 0)} | {fp.get('total_opportunities', 0)} |",
            f"| Trades Executed | {bp.get('executed_trades', 0)} | {fp.get('executed_trades', 0)} |",
            f"| Completed Trades | {bp.get('completed_trades', 0)} | {fp.get('completed_trades', 0)} |",
            f"| Sample Status | {bp.get('sample_status', 'N/A')} | {fp.get('sample_status', 'N/A')} |",
            f"| Winning / Losing | {bp.get('winning_trades', 0)} / {bp.get('losing_trades', 0)} | {fp.get('winning_trades', 0)} / {fp.get('losing_trades', 0)} |",
            f"| Win Rate | {bp_wr} | {fp_wr} |",
            f"| Profit Factor | {bp_pf} | {fp_pf} |",
            f"| Net Simulated P&L | ${bp.get('net_pnl', 0.0):+.2f} | ${fp.get('net_pnl', 0.0):+.2f} |",
            f"| Return on Capital | {bp.get('return_pct', 0.0):+.2f}% | {fp.get('return_pct', 0.0):+.2f}% |",
            f"| Trade Expectancy | {bp_exp} | {fp_exp} |",
            f"| Maximum Drawdown | {bp.get('max_drawdown_pct', 0.0):.1f}% | {fp.get('max_drawdown_pct', 0.0):.1f}% |",
            f"| Total Fees Paid | ${bp.get('total_fees', 0.0):.2f} | ${fp.get('total_fees', 0.0):.2f} |",
            f"| Total Slippage Cost | ${bp.get('total_slippage', 0.0):.2f} | ${fp.get('total_slippage', 0.0):.2f} |",
            "",
            "## Rejected Candidates Counterfactual Audit",
            "",
        ])
        rp = summary.rejected_audit
        lines.extend([
            f"- **Total Rejected Candidates:** {rp.get('total_opportunities', 0)}",
            f"- **Hypothetical Trades Taken:** {rp.get('executed_trades', 0)} (Completed: {rp.get('completed_trades', 0)})",
            f"- **Hypothetical Net P&L:** ${rp.get('net_pnl', 0.0):+.2f}",
            "",
            "## Score Calibration Breakdown",
            "",
            "| Score Band | Candidate Count | Filtered Win Rate | Filtered Net P&L | Cohort Sample Status |",
            "| :--- | :--- | :--- | :--- | :--- |",
        ])
        for band, b_data in summary.breakdown_by_score_band.items():
            f_met = b_data.get("filtered", {})
            wr_str = f"{f_met.get('win_rate_pct'):.1f}%" if f_met.get("win_rate_pct") is not None else "N/A"
            cohort_st = f_met.get("sample_status", "INSUFFICIENT SAMPLE")
            lines.append(f"| [{band}] | {b_data.get('candidate_count', 0)} | {wr_str} | ${f_met.get('net_pnl', 0.0):+.2f} | {cohort_st} |")

        sim = summary.simulation_settings
        lines.extend([
            "",
            "## Simulation Settings & Execution Assumptions",
            "",
            "| Parameter | Value |",
            "| :--- | :--- |",
            f"| Initial Capital | ${sim.get('initial_capital', 10000.0):,.2f} |",
            f"| Trade Notional | ${sim.get('trade_notional_usd', 1000.0):,.2f} |",
            f"| Taker Fee Rate | {sim.get('fee_rate', 0.001)*100:.2f}% (10 bps/leg) |",
            f"| Slippage Rate | {sim.get('slippage_rate', 0.0005)*100:.2f}% (5 bps/leg adverse) |",
            f"| Max Expiry Bars | {sim.get('max_expiry_bars', 48)} bars |",
            f"| Fill Model | {sim.get('fill_model', 'NEXT_BAR_OPEN')} |",
            "",
        ])
        rec_assump = summary.record_assumptions_summary
        if rec_assump.get("has_settings_mismatch"):
            distinct_exp = rec_assump.get("distinct_max_expiry_bars", [])
            lines.extend([
                "> [!NOTE]",
                f"> **Record Assumptions Divergence:** Persisted records contain varying max_expiry_bars values: {distinct_exp}. Active backend setting is {rec_assump.get('active_settings_max_expiry_bars')}.",
                "",
            ])

        lines.extend([
            "> [!NOTE]",
            "> Evidence scores and sentiment indicators represent heuristic confidence metrics and cannot be interpreted as empirical win probabilities.",
            "",
        ])
        return "\n".join(lines)

    def get_active_positions_risk_report(
        self,
        *,
        mark_candles: Mapping[str, Candle] | None = None,
        mark_prices: Mapping[str, float] | None = None,
        reference_time_ms: int | None = None,
    ) -> Any:
        """Generate read-only mark-to-market risk report for active positions."""
        from src.position_risk import generate_active_positions_risk_report
        if self._backend_type == BACKEND_SQLITE and hasattr(self._backend, "_repo"):
            repo = self._backend._repo
            from src.database_models import PaperTrade
            from sqlalchemy.orm import joinedload
            from sqlalchemy import select
            with repo.session_factory() as session:
                trades = list(session.scalars(
                    select(PaperTrade)
                    .options(joinedload(PaperTrade.signal_evaluation))
                    .where(PaperTrade.status.in_(["ACTIVE", "PENDING_FILL"]))
                    .order_by(PaperTrade.id.asc())
                ).all())
                session.expunge_all()
            recs_to_report = trades
        else:
            recs_to_report = self._backend.list_records()

        return generate_active_positions_risk_report(
            recs_to_report,
            mark_candles=mark_candles,
            mark_prices=mark_prices,
            trade_notional_usd=self._trade_notional_usd,
            fee_rate=self._fee_rate,
            slippage_rate=self._slippage_rate,
            max_expiry_bars=self._max_expiry_bars,
            reference_time_ms=reference_time_ms,
        )

    def get_scoring_diagnostics_report(
        self,
        *,
        score_threshold: float = 60.0,
    ) -> Any:
        """Generate read-only signal scoring decomposition and quality diagnostics."""
        from src.scoring_diagnostics import generate_scoring_diagnostics_report
        all_recs = self._backend.list_records()
        return generate_scoring_diagnostics_report(
            all_recs,
            score_threshold=score_threshold,
        )

    def export_summary(self, export_path: str | Path, *, fmt: str | None = None) -> Path:
        """Export summary to file in json, markdown, or text format."""
        target = Path(export_path).resolve()
        target.parent.mkdir(parents=True, exist_ok=True)
        ext = target.suffix.lower()

        if fmt == "json" or ext == ".json":
            content = self.format_report(as_json=True)
        elif fmt in ("markdown", "md") or ext in (".md", ".markdown"):
            content = self.format_report(as_markdown=True)
        else:
            content = self.format_report(as_json=False)

        target.write_text(content, encoding="utf-8")
        return target

    def save_state(self) -> None:
        """Persist tracking records to active backend."""
        self._backend.save_state()

    def load_state(self) -> None:
        """Safely restore state from active backend."""
        self._backend.load_state()
        if self._backend_type == BACKEND_JSON:
            self._records = getattr(self._backend, "records_map", self._records)


def create_forward_tracking_manager(
    *,
    backend: str = BACKEND_JSON,
    state_file_path: str | Path | None = None,
    db_path_or_url: str | Path | None = None,
    repository: ForwardTrackingRepository | None = None,
    fee_rate: float = 0.001,
    slippage_rate: float = 0.0005,
    trade_notional_usd: float = 1000.0,
    initial_capital: float = 10000.0,
    max_expiry_bars: int = 48,
    conservative_same_candle: bool = True,
    acquire_lock: bool = True,
) -> ForwardTrackingManager:
    """Convenience factory function for instantiating ForwardTrackingManager with explicit backend selection."""
    return ForwardTrackingManager(
        backend=backend,
        state_file_path=state_file_path,
        db_path_or_url=db_path_or_url,
        repository=repository,
        fee_rate=fee_rate,
        slippage_rate=slippage_rate,
        trade_notional_usd=trade_notional_usd,
        initial_capital=initial_capital,
        max_expiry_bars=max_expiry_bars,
        conservative_same_candle=conservative_same_candle,
        acquire_lock=acquire_lock,
    )
