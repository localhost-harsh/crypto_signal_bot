"""SQLAlchemy 2.0 ORM Models and Mapping Helpers for Forward Tracking.

Defines:
- SignalEvaluation: Persistent entity for evaluated signals, multi-factor scores, and trade plans.
- PaperTrade: Portfolio-specific execution records (FILTERED and BASELINE counterfactual).
- SimulationSettings: Forward tracking configuration and simulation assumptions.
- SchemaMigration: Minimal schema migration tracking table.
- Conversion helpers between ForwardTrackedRecord dataclass/dicts and ORM entities.
"""

from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Any, Mapping

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    Float,
    ForeignKey,
    Index,
    Integer,
    JSON,
    String,
    Text,
    UniqueConstraint,
)
from sqlalchemy.orm import Mapped, mapped_column, relationship

from src.database import Base
from src.forward_tracking import (
    ForwardTrackedRecord,
    TRACKING_OUTCOME_REJECTED,
    TRACKING_STATUS_PENDING,
    TRACKING_STATUS_REJECTED,
)

logger = logging.getLogger(__name__)

PORTFOLIO_TYPE_FILTERED = "FILTERED"
PORTFOLIO_TYPE_BASELINE = "BASELINE"


class SchemaMigration(Base):
    """Schema version registry for forward tracking database migrations."""

    __tablename__ = "schema_migrations"

    version: Mapped[int] = mapped_column(Integer, primary_key=True)
    migration_name: Mapped[str] = mapped_column(String(128), nullable=False)
    applied_at_utc: Mapped[str] = mapped_column(String(64), nullable=False)

    def __repr__(self) -> str:
        return f"<SchemaMigration(version={self.version}, name='{self.migration_name}')>"


class SimulationSettings(Base):
    """Execution and risk simulation parameters applied to forward tracking portfolios."""

    __tablename__ = "simulation_settings"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    initial_capital: Mapped[float] = mapped_column(Float, default=10000.0, nullable=False)
    allocation_pct: Mapped[float] = mapped_column(Float, default=1.0, nullable=False)
    fee_rate: Mapped[float] = mapped_column(Float, default=0.001, nullable=False)
    slippage_rate: Mapped[float] = mapped_column(Float, default=0.0005, nullable=False)
    trade_notional_usd: Mapped[float] = mapped_column(Float, default=1000.0, nullable=False)
    atr_multiplier_sl: Mapped[float | None] = mapped_column(Float, default=1.5, nullable=True)
    atr_multiplier_tp: Mapped[float | None] = mapped_column(Float, default=2.0, nullable=True)
    max_expiry_bars: Mapped[int] = mapped_column(Integer, default=48, nullable=False)
    conservative_same_candle: Mapped[bool] = mapped_column(Boolean, default=True, nullable=False)
    updated_at_utc: Mapped[str] = mapped_column(String(64), nullable=False)

    def __repr__(self) -> str:
        return (
            f"<SimulationSettings(capital={self.initial_capital}, "
            f"fee={self.fee_rate}, slip={self.slippage_rate}, notional={self.trade_notional_usd})>"
        )


class SignalEvaluation(Base):
    """Auditable record of a single evaluated signal opportunity and its multi-factor decision."""

    __tablename__ = "signal_evaluations"

    # Identity & Closed Candle Reference
    signal_id: Mapped[str] = mapped_column(String(128), primary_key=True)
    symbol: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    timeframe: Mapped[str] = mapped_column(String(16), nullable=False, index=True)
    direction: Mapped[str] = mapped_column(String(8), nullable=False)
    candle_close_time: Mapped[int] = mapped_column(BigInteger, nullable=False, index=True)

    # Evaluation Metadata & Timestamps
    created_at_utc: Mapped[str] = mapped_column(String(64), nullable=False)
    updated_at_utc: Mapped[str] = mapped_column(String(64), nullable=False)
    baseline_signal: Mapped[str] = mapped_column(String(16), nullable=False)
    baseline_rationale: Mapped[str] = mapped_column(Text, default="", nullable=False)
    is_approved: Mapped[bool] = mapped_column(Boolean, nullable=False, index=True)
    final_decision: Mapped[str] = mapped_column(String(32), default="", nullable=False, index=True)
    evidence_score: Mapped[float] = mapped_column(Float, nullable=False)
    approval_reason: Mapped[str] = mapped_column(Text, default="", nullable=False)

    # Factor-Level Evidence and Diagnostics (Stored as JSON)
    rejection_reasons: Mapped[list[str]] = mapped_column(JSON, default=list, nullable=False)
    conflicting_factors: Mapped[list[str]] = mapped_column(JSON, default=list, nullable=False)
    technical_summary: Mapped[str] = mapped_column(Text, default="", nullable=False)
    volume_summary: Mapped[str] = mapped_column(Text, default="", nullable=False)
    market_context_summary: Mapped[str] = mapped_column(Text, default="", nullable=False)
    news_summary: Mapped[str] = mapped_column(Text, default="", nullable=False)

    # Component Classifications
    mtf_component: Mapped[str] = mapped_column(String(32), default="", nullable=False)
    volume_component: Mapped[str] = mapped_column(String(32), default="", nullable=False)
    volume_rvol: Mapped[float | None] = mapped_column(Float, nullable=True)
    btc_context_component: Mapped[str] = mapped_column(String(32), default="", nullable=False)
    news_component: Mapped[str] = mapped_column(String(32), default="", nullable=False)

    # Assumptions & Missing Data Flags (Stored as JSON)
    missing_data_status: Mapped[dict[str, bool]] = mapped_column(JSON, default=dict, nullable=False)
    execution_assumptions: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict, nullable=False)

    # Trade Plan Reference Price Levels
    entry_reference: Mapped[float | None] = mapped_column(Float, nullable=True)
    stop_loss: Mapped[float | None] = mapped_column(Float, nullable=True)
    take_profit_1: Mapped[float | None] = mapped_column(Float, nullable=True)
    take_profit_2: Mapped[float | None] = mapped_column(Float, nullable=True)
    take_profit_3: Mapped[float | None] = mapped_column(Float, nullable=True)
    risk_distance: Mapped[float | None] = mapped_column(Float, nullable=True)

    # Relationships
    trades: Mapped[list[PaperTrade]] = relationship(
        "PaperTrade",
        back_populates="signal_evaluation",
        cascade="all, delete-orphan",
        order_by="PaperTrade.portfolio_type",
    )

    __table_args__ = (
        Index("ix_signal_eval_symbol_tf_candle", "symbol", "timeframe", "candle_close_time"),
    )

    def __repr__(self) -> str:
        return (
            f"<SignalEvaluation(id='{self.signal_id}', dir='{self.direction}', "
            f"score={self.evidence_score:.1f}, approved={self.is_approved})>"
        )


class PaperTrade(Base):
    """Portfolio-specific paper trade lifecycle execution record (FILTERED or BASELINE)."""

    __tablename__ = "paper_trades"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    signal_id: Mapped[str] = mapped_column(
        String(128),
        ForeignKey("signal_evaluations.signal_id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    portfolio_type: Mapped[str] = mapped_column(String(16), nullable=False, index=True)
    status: Mapped[str] = mapped_column(String(24), nullable=False, index=True)
    outcome: Mapped[str] = mapped_column(String(48), default="", nullable=False, index=True)

    # Execution Levels & Timestamps
    fill_price: Mapped[float | None] = mapped_column(Float, nullable=True)
    fill_time_ms: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    exit_price: Mapped[float | None] = mapped_column(Float, nullable=True)
    exit_time_ms: Mapped[int | None] = mapped_column(BigInteger, nullable=True)

    # Financial Performance Accounting
    gross_pnl: Mapped[float | None] = mapped_column(Float, nullable=True)
    fees_paid: Mapped[float | None] = mapped_column(Float, nullable=True)
    slippage_cost: Mapped[float | None] = mapped_column(Float, nullable=True)
    net_pnl: Mapped[float | None] = mapped_column(Float, nullable=True)
    r_multiple: Mapped[float | None] = mapped_column(Float, nullable=True)
    mfe_pct: Mapped[float | None] = mapped_column(Float, nullable=True)
    mae_pct: Mapped[float | None] = mapped_column(Float, nullable=True)
    bars_observed: Mapped[int] = mapped_column(Integer, default=0, nullable=False)

    # Relationship
    signal_evaluation: Mapped[SignalEvaluation] = relationship(
        "SignalEvaluation",
        back_populates="trades",
    )

    __table_args__ = (
        UniqueConstraint("signal_id", "portfolio_type", name="uq_paper_trade_signal_portfolio"),
        CheckConstraint(
            "portfolio_type IN ('FILTERED', 'BASELINE')",
            name="ck_paper_trade_portfolio_type",
        ),
        Index("ix_paper_trades_status_portfolio", "status", "portfolio_type"),
        Index("ix_paper_trades_outcome_portfolio", "outcome", "portfolio_type"),
    )

    def __repr__(self) -> str:
        return (
            f"<PaperTrade(id={self.id}, signal='{self.signal_id}', type='{self.portfolio_type}', "
            f"status='{self.status}', outcome='{self.outcome}', net_pnl={self.net_pnl})>"
        )


# ==============================================================================
# Model Mapping Helpers
# ==============================================================================

def record_to_models(
    record: ForwardTrackedRecord,
) -> tuple[SignalEvaluation, PaperTrade, PaperTrade]:
    """Convert a domain ForwardTrackedRecord into ORM entities.

    Returns:
        tuple of (SignalEvaluation, filtered_paper_trade, baseline_paper_trade).
    """
    eval_model = SignalEvaluation(
        signal_id=record.signal_id,
        symbol=record.symbol,
        timeframe=record.timeframe,
        direction=record.direction,
        candle_close_time=record.candle_close_time,
        created_at_utc=record.created_at_utc,
        updated_at_utc=record.updated_at_utc,
        baseline_signal=record.baseline_signal,
        baseline_rationale=record.baseline_rationale,
        is_approved=record.is_approved,
        final_decision=record.final_decision,
        evidence_score=record.evidence_score,
        approval_reason=record.approval_reason,
        rejection_reasons=list(record.rejection_reasons),
        conflicting_factors=list(record.conflicting_factors),
        technical_summary=record.technical_summary,
        volume_summary=record.volume_summary,
        market_context_summary=record.market_context_summary,
        news_summary=record.news_summary,
        mtf_component=record.mtf_component,
        volume_component=record.volume_component,
        volume_rvol=record.volume_rvol,
        btc_context_component=record.btc_context_component,
        news_component=record.news_component,
        missing_data_status=dict(record.missing_data_status),
        execution_assumptions={
            **dict(record.execution_assumptions),
            **({"last_observed_candle_close_ms": record.last_observed_candle_close_ms} if record.last_observed_candle_close_ms is not None else {}),
            **({"baseline_last_observed_candle_close_ms": record.baseline_last_observed_candle_close_ms} if record.baseline_last_observed_candle_close_ms is not None else {}),
        },
        entry_reference=record.entry_reference,
        stop_loss=record.stop_loss,
        take_profit_1=record.take_profit_1,
        take_profit_2=record.take_profit_2,
        take_profit_3=record.take_profit_3,
        risk_distance=record.risk_distance,
    )

    filtered_trade = PaperTrade(
        signal_id=record.signal_id,
        portfolio_type=PORTFOLIO_TYPE_FILTERED,
        status=record.status,
        outcome=record.outcome,
        fill_price=record.fill_price,
        fill_time_ms=record.fill_time_ms,
        exit_price=record.exit_price,
        exit_time_ms=record.exit_time_ms,
        gross_pnl=record.gross_pnl,
        fees_paid=record.fees_paid,
        slippage_cost=record.slippage_cost,
        net_pnl=record.net_pnl,
        r_multiple=record.r_multiple,
        mfe_pct=record.mfe_pct,
        mae_pct=record.mae_pct,
        bars_observed=record.bars_observed,
    )

    has_baseline_state = bool(record.baseline_status or record.baseline_outcome)

    if has_baseline_state:
        b_status = record.baseline_status or ""
        b_outcome = record.baseline_outcome if record.baseline_outcome is not None else ""
    else:
        # Legacy fallback when baseline-specific fields are absent
        b_status = record.status if record.is_approved else TRACKING_STATUS_REJECTED
        b_outcome = record.outcome if record.is_approved else TRACKING_OUTCOME_REJECTED

    baseline_trade = PaperTrade(
        signal_id=record.signal_id,
        portfolio_type=PORTFOLIO_TYPE_BASELINE,
        status=b_status,
        outcome=b_outcome,
        fill_price=record.baseline_fill_price if record.baseline_fill_price is not None else (record.fill_price if record.is_approved else None),
        fill_time_ms=record.baseline_fill_time_ms if record.baseline_fill_time_ms is not None else (record.fill_time_ms if record.is_approved else None),
        exit_price=record.baseline_exit_price if record.baseline_exit_price is not None else (record.exit_price if record.is_approved else None),
        exit_time_ms=record.baseline_exit_time_ms if record.baseline_exit_time_ms is not None else (record.exit_time_ms if record.is_approved else None),
        gross_pnl=record.baseline_gross_pnl if record.baseline_gross_pnl is not None else (record.gross_pnl if record.is_approved else None),
        fees_paid=record.baseline_fees_paid if record.baseline_fees_paid is not None else (record.fees_paid if record.is_approved else None),
        slippage_cost=record.baseline_slippage_cost if record.baseline_slippage_cost is not None else (record.slippage_cost if record.is_approved else None),
        net_pnl=record.baseline_net_pnl if record.baseline_net_pnl is not None else (record.net_pnl if record.is_approved else None),
        r_multiple=record.baseline_r_multiple if record.baseline_r_multiple is not None else (record.r_multiple if record.is_approved else None),
        mfe_pct=record.baseline_mfe_pct if record.baseline_mfe_pct is not None else (record.mfe_pct if record.is_approved else None),
        mae_pct=record.baseline_mae_pct if record.baseline_mae_pct is not None else (record.mae_pct if record.is_approved else None),
        bars_observed=record.baseline_bars_observed if record.baseline_bars_observed is not None else (record.bars_observed if record.is_approved else 0),
    )

    eval_model.trades = [filtered_trade, baseline_trade]
    return eval_model, filtered_trade, baseline_trade


def models_to_record(
    evaluation: SignalEvaluation,
    filtered_trade: PaperTrade | None = None,
    baseline_trade: PaperTrade | None = None,
) -> ForwardTrackedRecord:
    """Reconstruct domain ForwardTrackedRecord from ORM models."""
    # Find child trades if not provided explicitly
    if filtered_trade is None or baseline_trade is None:
        for t in getattr(evaluation, "trades", []):
            if t.portfolio_type == PORTFOLIO_TYPE_FILTERED and filtered_trade is None:
                filtered_trade = t
            elif t.portfolio_type == PORTFOLIO_TYPE_BASELINE and baseline_trade is None:
                baseline_trade = t

    return ForwardTrackedRecord(
        signal_id=evaluation.signal_id,
        symbol=evaluation.symbol,
        timeframe=evaluation.timeframe,
        direction=evaluation.direction,
        candle_close_time=int(evaluation.candle_close_time),
        baseline_signal=evaluation.baseline_signal,
        baseline_rationale=evaluation.baseline_rationale,
        is_approved=evaluation.is_approved,
        evidence_score=float(evaluation.evidence_score),
        approval_reason=evaluation.approval_reason,
        rejection_reasons=list(evaluation.rejection_reasons or []),
        conflicting_factors=list(evaluation.conflicting_factors or []),
        technical_summary=evaluation.technical_summary,
        volume_summary=evaluation.volume_summary,
        market_context_summary=evaluation.market_context_summary,
        news_summary=evaluation.news_summary,
        entry_reference=evaluation.entry_reference,
        stop_loss=evaluation.stop_loss,
        take_profit_1=evaluation.take_profit_1,
        take_profit_2=evaluation.take_profit_2,
        take_profit_3=evaluation.take_profit_3,
        risk_distance=evaluation.risk_distance,
        status=filtered_trade.status if filtered_trade else TRACKING_STATUS_PENDING,
        fill_price=filtered_trade.fill_price if filtered_trade else None,
        fill_time_ms=filtered_trade.fill_time_ms if filtered_trade else None,
        exit_price=filtered_trade.exit_price if filtered_trade else None,
        exit_time_ms=filtered_trade.exit_time_ms if filtered_trade else None,
        outcome=filtered_trade.outcome if filtered_trade else "",
        gross_pnl=filtered_trade.gross_pnl if filtered_trade else None,
        fees_paid=filtered_trade.fees_paid if filtered_trade else None,
        slippage_cost=filtered_trade.slippage_cost if filtered_trade else None,
        net_pnl=filtered_trade.net_pnl if filtered_trade else None,
        r_multiple=filtered_trade.r_multiple if filtered_trade else None,
        mfe_pct=filtered_trade.mfe_pct if filtered_trade else None,
        mae_pct=filtered_trade.mae_pct if filtered_trade else None,
        bars_observed=filtered_trade.bars_observed if filtered_trade else 0,
        created_at_utc=evaluation.created_at_utc,
        updated_at_utc=evaluation.updated_at_utc,
        final_decision=evaluation.final_decision,
        mtf_component=evaluation.mtf_component,
        volume_component=evaluation.volume_component,
        volume_rvol=evaluation.volume_rvol,
        btc_context_component=evaluation.btc_context_component,
        news_component=evaluation.news_component,
        missing_data_status=dict(evaluation.missing_data_status or {}),
        execution_assumptions=dict(evaluation.execution_assumptions or {}),
        baseline_status=baseline_trade.status if baseline_trade else "",
        baseline_outcome=baseline_trade.outcome if baseline_trade else "",
        baseline_fill_price=baseline_trade.fill_price if baseline_trade else None,
        baseline_fill_time_ms=baseline_trade.fill_time_ms if baseline_trade else None,
        baseline_exit_price=baseline_trade.exit_price if baseline_trade else None,
        baseline_exit_time_ms=baseline_trade.exit_time_ms if baseline_trade else None,
        baseline_gross_pnl=baseline_trade.gross_pnl if baseline_trade else None,
        baseline_fees_paid=baseline_trade.fees_paid if baseline_trade else None,
        baseline_slippage_cost=baseline_trade.slippage_cost if baseline_trade else None,
        baseline_net_pnl=baseline_trade.net_pnl if baseline_trade else None,
        baseline_r_multiple=baseline_trade.r_multiple if baseline_trade else None,
        baseline_mfe_pct=baseline_trade.mfe_pct if baseline_trade else None,
        baseline_mae_pct=baseline_trade.mae_pct if baseline_trade else None,
        baseline_bars_observed=baseline_trade.bars_observed if baseline_trade else 0,
        last_observed_candle_close_ms=(
            int(evaluation.execution_assumptions["last_observed_candle_close_ms"])
            if evaluation.execution_assumptions and "last_observed_candle_close_ms" in evaluation.execution_assumptions
            else None
        ),
        baseline_last_observed_candle_close_ms=(
            int(evaluation.execution_assumptions["baseline_last_observed_candle_close_ms"])
            if evaluation.execution_assumptions and "baseline_last_observed_candle_close_ms" in evaluation.execution_assumptions
            else None
        ),
    )


def dict_to_models(
    data: Mapping[str, Any],
) -> tuple[SignalEvaluation, PaperTrade, PaperTrade]:
    """Convert a JSON dictionary representation into ORM models."""
    record = ForwardTrackedRecord.from_dict(dict(data))
    return record_to_models(record)


def models_to_dict(
    evaluation: SignalEvaluation,
    filtered_trade: PaperTrade | None = None,
    baseline_trade: PaperTrade | None = None,
) -> dict[str, Any]:
    """Convert ORM models back into JSON-compatible dictionary."""
    record = models_to_record(evaluation, filtered_trade, baseline_trade)
    return record.to_dict()
