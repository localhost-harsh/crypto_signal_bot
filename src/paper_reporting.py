"""Paper Portfolio Performance Reporting and Risk Summaries Module.

Provides deterministic reporting, accounting summaries, and export capabilities
for the simulated paper-trading portfolio. Supports JSON serialization, readable
Markdown daily digests, risk controls audit, open position mark-to-market status,
fee/slippage tracking without double-counting, and atomic report persistence.
"""

from __future__ import annotations

import json
import logging
import math
import os
import tempfile
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Mapping, Sequence

from src.market_data import ValidationError, validate_symbol
from src.paper_portfolio import (
    PaperPortfolioManager,
    PaperPosition,
    PaperTradeRecord,
    TradeRejectionRecord,
)

logger = logging.getLogger(__name__)

SIMULATED_PERFORMANCE_DISCLAIMER: str = (
    "All results are simulated paper-trading results, not evidence of guaranteed "
    "or future profitability. Past simulated performance does not guarantee future results."
)

DATA_LIMITATIONS_STATEMENT: str = (
    "Historical daily equity snapshots and continuous equity curves are not persisted "
    "by PaperPortfolioManager. Daily returns, volatility, and Sharpe ratio cannot be "
    "computed from point-in-time state alone. Period metrics reflect simulated trades "
    "closed within the specified window."
)


# ==============================================================================
# Domain Exceptions
# ==============================================================================

class ReportExportError(Exception):
    """Raised when generating or exporting a paper portfolio report fails."""


# ==============================================================================
# Domain Data Structures
# ==============================================================================

@dataclass(frozen=True)
class OpenPositionReport:
    """Immutable reporting container for an active open simulated position."""

    symbol: str
    quantity: float
    entry_price: float
    entry_unadjusted_price: float
    current_price: float
    entry_outlay: float
    estimated_liquidation_value: float
    unrealized_pnl: float
    unrealized_return_pct: float
    stop_loss_price: float | None
    entry_fee: float
    entry_slippage_cost: float
    entry_time_ms: int
    entry_time_utc: str

    def to_dict(self) -> dict[str, Any]:
        """Convert position report to dictionary."""
        return {
            "symbol": self.symbol,
            "quantity": self.quantity,
            "entry_price": self.entry_price,
            "entry_unadjusted_price": self.entry_unadjusted_price,
            "current_price": self.current_price,
            "entry_outlay": self.entry_outlay,
            "estimated_liquidation_value": self.estimated_liquidation_value,
            "unrealized_pnl": self.unrealized_pnl,
            "unrealized_return_pct": self.unrealized_return_pct,
            "stop_loss_price": self.stop_loss_price,
            "entry_fee": self.entry_fee,
            "entry_slippage_cost": self.entry_slippage_cost,
            "entry_time_ms": self.entry_time_ms,
            "entry_time_utc": self.entry_time_utc,
        }


@dataclass(frozen=True)
class ClosedTradesSummary:
    """Immutable aggregate metrics container for a collection of closed trades."""

    total_trades: int
    winning_trades: int
    losing_trades: int
    breakeven_trades: int
    win_rate_pct: float | None
    gross_profit: float
    gross_loss: float
    net_pnl: float
    profit_factor: float | None
    total_fees: float
    total_slippage: float
    avg_trade_pnl: float | None
    avg_win_pnl: float | None
    avg_loss_pnl: float | None
    largest_win_pnl: float | None
    largest_loss_pnl: float | None

    def to_dict(self) -> dict[str, Any]:
        """Convert trades summary to dictionary."""
        return {
            "total_trades": self.total_trades,
            "winning_trades": self.winning_trades,
            "losing_trades": self.losing_trades,
            "breakeven_trades": self.breakeven_trades,
            "win_rate_pct": self.win_rate_pct,
            "gross_profit": self.gross_profit,
            "gross_loss": self.gross_loss,
            "net_pnl": self.net_pnl,
            "profit_factor": self.profit_factor,
            "total_fees": self.total_fees,
            "total_slippage": self.total_slippage,
            "avg_trade_pnl": self.avg_trade_pnl,
            "avg_win_pnl": self.avg_win_pnl,
            "avg_loss_pnl": self.avg_loss_pnl,
            "largest_win_pnl": self.largest_win_pnl,
            "largest_loss_pnl": self.largest_loss_pnl,
        }


@dataclass(frozen=True)
class PaperPortfolioReport:
    """Comprehensive, immutable paper portfolio performance and risk report."""

    # Metadata & Period
    report_type: str = "PAPER_PORTFOLIO_PERFORMANCE_AND_RISK"
    generated_at_utc: str = ""
    generated_at_ms: int = 0
    disclaimer: str = SIMULATED_PERFORMANCE_DISCLAIMER
    data_limitations: str = DATA_LIMITATIONS_STATEMENT
    reporting_period_start_utc: str | None = None
    reporting_period_start_ms: int | None = None
    reporting_period_end_utc: str | None = None
    reporting_period_end_ms: int | None = None
    is_period_filtered: bool = False

    # Capital & Net Liquidation
    initial_capital: float = 0.0
    available_cash: float = 0.0
    current_equity: float = 0.0
    net_liquidation_value: float = 0.0
    gross_market_value: float = 0.0
    total_realized_pnl: float = 0.0
    total_unrealized_pnl: float = 0.0
    total_net_pnl: float = 0.0
    total_return_pct: float = 0.0

    # Drawdown & Circuit Breaker
    high_water_mark: float = 0.0
    current_drawdown_pct: float = 0.0
    max_drawdown_limit_pct: float = 0.0
    circuit_breaker_active: bool = False
    circuit_breaker_triggered_at_utc: str | None = None
    circuit_breaker_triggered_at_ms: int | None = None
    circuit_breaker_reason: str | None = None

    # Portfolio Risk & Capacity
    exposure_pct: float = 0.0
    max_exposure_pct: float = 0.0
    open_position_count: int = 0
    max_open_positions: int = 0
    rejection_count: int = 0

    # Frictions (No double counting)
    total_fees_paid: float = 0.0
    total_slippage_cost: float = 0.0

    # Positions and Closed Trades
    open_positions: tuple[OpenPositionReport, ...] = field(default_factory=tuple)
    lifetime_trades: ClosedTradesSummary = field(
        default_factory=lambda: ClosedTradesSummary(
            total_trades=0,
            winning_trades=0,
            losing_trades=0,
            breakeven_trades=0,
            win_rate_pct=None,
            gross_profit=0.0,
            gross_loss=0.0,
            net_pnl=0.0,
            profit_factor=None,
            total_fees=0.0,
            total_slippage=0.0,
            avg_trade_pnl=None,
            avg_win_pnl=None,
            avg_loss_pnl=None,
            largest_win_pnl=None,
            largest_loss_pnl=None,
        )
    )
    period_trades: ClosedTradesSummary | None = None

    # Audit & Diagnostics
    recent_trades: tuple[dict[str, Any], ...] = field(default_factory=tuple)
    recent_rejections: tuple[dict[str, Any], ...] = field(default_factory=tuple)
    warnings: tuple[str, ...] = field(default_factory=tuple)

    def __getitem__(self, key: str) -> Any:
        """Allow dict-style key access for backward compatibility."""
        return self.to_dict()[key]

    def to_dict(self) -> dict[str, Any]:
        """Convert entire report into a JSON-compliant nested dictionary."""
        return {
            "metadata": {
                "report_type": self.report_type,
                "generated_at_utc": self.generated_at_utc,
                "generated_at_ms": self.generated_at_ms,
                "disclaimer": self.disclaimer,
                "data_limitations": self.data_limitations,
                "reporting_period": {
                    "is_filtered": self.is_period_filtered,
                    "start_time_utc": self.reporting_period_start_utc,
                    "start_time_ms": self.reporting_period_start_ms,
                    "end_time_utc": self.reporting_period_end_utc,
                    "end_time_ms": self.reporting_period_end_ms,
                },
            },
            "capital_and_equity": {
                "initial_capital": self.initial_capital,
                "available_cash": self.available_cash,
                "current_equity": self.current_equity,
                "net_liquidation_value": self.net_liquidation_value,
                "gross_market_value": self.gross_market_value,
                "total_realized_pnl": self.total_realized_pnl,
                "total_unrealized_pnl": self.total_unrealized_pnl,
                "total_net_pnl": self.total_net_pnl,
                "total_return_pct": self.total_return_pct,
            },
            "drawdown_and_circuit_breaker": {
                "high_water_mark": self.high_water_mark,
                "current_drawdown_pct": self.current_drawdown_pct,
                "max_drawdown_limit_pct": self.max_drawdown_limit_pct,
                "circuit_breaker_active": self.circuit_breaker_active,
                "circuit_breaker_triggered_at_utc": self.circuit_breaker_triggered_at_utc,
                "circuit_breaker_triggered_at_ms": self.circuit_breaker_triggered_at_ms,
                "circuit_breaker_reason": self.circuit_breaker_reason,
            },
            "exposure_and_risk": {
                "exposure_pct": self.exposure_pct,
                "max_exposure_pct": self.max_exposure_pct,
                "open_position_count": self.open_position_count,
                "max_open_positions": self.max_open_positions,
                "rejection_count": self.rejection_count,
                "total_fees_paid": self.total_fees_paid,
                "total_slippage_cost": self.total_slippage_cost,
                "warnings": list(self.warnings),
            },
            "open_positions": [p.to_dict() for p in self.open_positions],
            "closed_trades": {
                "lifetime": self.lifetime_trades.to_dict(),
                "period": self.period_trades.to_dict() if self.period_trades is not None else None,
            },
            "recent_activity": {
                "recent_closed_trades": list(self.recent_trades),
                "recent_rejections": list(self.recent_rejections),
            },
        }

    def to_json(self, indent: int = 2) -> str:
        """Format report into a strictly valid, deterministic JSON string."""
        return json.dumps(self.to_dict(), indent=indent, allow_nan=False)


# ==============================================================================
# Timestamp & Formatting Utilities
# ==============================================================================

def format_utc_timestamp(ts_ms: int | None) -> str | None:
    """Format epoch millisecond timestamp to ISO-8601 UTC string."""
    if ts_ms is None:
        return None
    try:
        dt = datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc)
        return dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    except (OSError, OverflowError, ValueError):
        return f"{ts_ms}ms"


def format_utc_display(ts_ms: int | None) -> str:
    """Format epoch millisecond timestamp to human-readable UTC display string."""
    if ts_ms is None:
        return "N/A"
    try:
        dt = datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc)
        return dt.strftime("%Y-%m-%d %H:%M:%S UTC")
    except (OSError, OverflowError, ValueError):
        return f"{ts_ms}ms"


def _format_currency(val: float | None, signed: bool = False) -> str:
    """Format numeric float as currency or N/A."""
    if val is None or not math.isfinite(val):
        return "N/A"
    if signed:
        sign = "+" if val > 0 else ("-" if val < 0 else "")
        return f"{sign}${abs(val):,.2f}"
    return f"${val:,.2f}"


def _format_pct(val: float | None, signed: bool = False) -> str:
    """Format numeric float as percentage or N/A."""
    if val is None or not math.isfinite(val):
        return "N/A"
    if signed:
        return f"{val:+.2f}%"
    return f"{val:.2f}%"


# ==============================================================================
# Metrics Calculation Helpers
# ==============================================================================

def _calculate_closed_trades_summary(
    trades: Sequence[PaperTradeRecord],
) -> ClosedTradesSummary:
    """Calculate aggregate trade metrics for a given sequence of trades."""
    total_trades = len(trades)
    if total_trades == 0:
        return ClosedTradesSummary(
            total_trades=0,
            winning_trades=0,
            losing_trades=0,
            breakeven_trades=0,
            win_rate_pct=None,
            gross_profit=0.0,
            gross_loss=0.0,
            net_pnl=0.0,
            profit_factor=None,
            total_fees=0.0,
            total_slippage=0.0,
            avg_trade_pnl=None,
            avg_win_pnl=None,
            avg_loss_pnl=None,
            largest_win_pnl=None,
            largest_loss_pnl=None,
        )

    winning = [t for t in trades if t.net_pnl > 0.0]
    losing = [t for t in trades if t.net_pnl < 0.0]
    breakeven = [t for t in trades if t.net_pnl == 0.0]

    winning_count = len(winning)
    losing_count = len(losing)
    breakeven_count = len(breakeven)

    win_rate_pct = (winning_count / total_trades) * 100.0

    gross_profit = sum(t.net_pnl for t in winning)
    gross_loss = abs(sum(t.net_pnl for t in losing))
    net_pnl = sum(t.net_pnl for t in trades)

    # Profit factor: mathematically defined only if gross_loss > 0.0
    profit_factor: float | None = None
    if gross_loss > 0.0:
        profit_factor = gross_profit / gross_loss
    else:
        # If gross_loss == 0.0, profit factor is mathematically undefined (None/null, not 0.0)
        profit_factor = None

    total_fees = sum(t.total_fees for t in trades)
    total_slippage = sum(t.slippage_cost for t in trades)

    avg_trade_pnl = net_pnl / total_trades
    avg_win_pnl = (gross_profit / winning_count) if winning_count > 0 else None
    avg_loss_pnl = (-gross_loss / losing_count) if losing_count > 0 else None

    largest_win = max((t.net_pnl for t in winning), default=None)
    largest_loss = min((t.net_pnl for t in losing), default=None)

    return ClosedTradesSummary(
        total_trades=total_trades,
        winning_trades=winning_count,
        losing_trades=losing_count,
        breakeven_trades=breakeven_count,
        win_rate_pct=win_rate_pct,
        gross_profit=gross_profit,
        gross_loss=gross_loss,
        net_pnl=net_pnl,
        profit_factor=profit_factor,
        total_fees=total_fees,
        total_slippage=total_slippage,
        avg_trade_pnl=avg_trade_pnl,
        avg_win_pnl=avg_win_pnl,
        avg_loss_pnl=avg_loss_pnl,
        largest_win_pnl=largest_win,
        largest_loss_pnl=largest_loss,
    )


# ==============================================================================
# Primary Report Generation
# ==============================================================================

def generate_paper_portfolio_report(
    portfolio: PaperPortfolioManager,
    *,
    reporting_period_start_ms: int | None = None,
    reporting_period_end_ms: int | None = None,
    current_prices: Mapping[str, float] | None = None,
    generated_at: datetime | None = None,
) -> PaperPortfolioReport:
    """Generate a comprehensive, non-mutating portfolio performance and risk report.

    Args:
        portfolio: Validated PaperPortfolioManager instance.
        reporting_period_start_ms: Optional period start timestamp in milliseconds.
        reporting_period_end_ms: Optional period end timestamp in milliseconds.
        current_prices: Optional mapping of symbol -> current reference price.
        generated_at: Optional fixed UTC datetime for deterministic test generation.

    Returns:
        Validated PaperPortfolioReport container.

    Raises:
        ValidationError: If portfolio or parameters fail validation.
    """
    if not isinstance(portfolio, PaperPortfolioManager):
        raise ValidationError(
            f"portfolio must be a PaperPortfolioManager instance, got {type(portfolio).__name__}."
        )

    # Validate period boundaries
    if reporting_period_start_ms is not None:
        if (
            isinstance(reporting_period_start_ms, bool)
            or not isinstance(reporting_period_start_ms, int)
            or reporting_period_start_ms <= 0
        ):
            raise ValidationError(
                f"reporting_period_start_ms must be a positive int, got {reporting_period_start_ms!r}."
            )

    if reporting_period_end_ms is not None:
        if (
            isinstance(reporting_period_end_ms, bool)
            or not isinstance(reporting_period_end_ms, int)
            or reporting_period_end_ms <= 0
        ):
            raise ValidationError(
                f"reporting_period_end_ms must be a positive int, got {reporting_period_end_ms!r}."
            )

    if (
        reporting_period_start_ms is not None
        and reporting_period_end_ms is not None
        and reporting_period_end_ms < reporting_period_start_ms
    ):
        raise ValidationError(
            f"reporting_period_end_ms ({reporting_period_end_ms}) cannot be earlier than "
            f"reporting_period_start_ms ({reporting_period_start_ms})."
        )

    is_period_filtered = (
        reporting_period_start_ms is not None or reporting_period_end_ms is not None
    )

    # Resolve timestamp
    if generated_at is not None:
        if not isinstance(generated_at, datetime):
            raise ValidationError("generated_at must be a datetime instance.")
        if generated_at.tzinfo is None:
            now_dt = generated_at.replace(tzinfo=timezone.utc)
        else:
            now_dt = generated_at.astimezone(timezone.utc)
    else:
        now_dt = datetime.now(timezone.utc)

    gen_ms = int(now_dt.timestamp() * 1000)
    gen_utc = now_dt.strftime("%Y-%m-%dT%H:%M:%SZ")

    prices = current_prices if isinstance(current_prices, Mapping) else {}

    # 1. Non-mutating Mark-to-Market Valuation of Open Positions
    open_pos_reports: list[OpenPositionReport] = []
    total_liq_value = 0.0
    total_gross_value = 0.0
    total_unrealized = 0.0

    fee_rate = portfolio.config.fee_rate
    slippage_rate = portfolio.config.slippage_rate

    for sym, pos in sorted(portfolio.positions.items()):
        ref_price = prices.get(sym)
        if (
            ref_price is None
            or isinstance(ref_price, bool)
            or not isinstance(ref_price, (int, float))
            or not math.isfinite(ref_price)
            or ref_price <= 0.0
        ):
            # Fall back to portfolio's last recorded mark or entry unadjusted price
            ref_price = portfolio._last_mark_prices.get(sym, pos.entry_unadjusted_price)

        f_ref_price = float(ref_price)
        liq_val = pos.liquidation_value(f_ref_price, fee_rate, slippage_rate)
        unrealized = pos.unrealized_pnl(f_ref_price, fee_rate, slippage_rate)
        gross_val = pos.gross_market_value(f_ref_price)
        unrealized_return_pct = (
            (unrealized / pos.entry_outlay) * 100.0 if pos.entry_outlay > 0.0 else 0.0
        )

        total_liq_value += liq_val
        total_gross_value += gross_val
        total_unrealized += unrealized

        open_pos_reports.append(
            OpenPositionReport(
                symbol=pos.symbol,
                quantity=pos.quantity,
                entry_price=pos.entry_price,
                entry_unadjusted_price=pos.entry_unadjusted_price,
                current_price=f_ref_price,
                entry_outlay=pos.entry_outlay,
                estimated_liquidation_value=liq_val,
                unrealized_pnl=unrealized,
                unrealized_return_pct=unrealized_return_pct,
                stop_loss_price=pos.stop_loss_price,
                entry_fee=pos.entry_fee,
                entry_slippage_cost=pos.entry_slippage_cost,
                entry_time_ms=pos.entry_time_ms,
                entry_time_utc=format_utc_timestamp(pos.entry_time_ms) or "",
            )
        )

    # 2. Capital & Equity (Without mutating portfolio._high_water_mark)
    initial_cap = portfolio.initial_cash
    avail_cash = portfolio.cash
    current_equity = avail_cash + total_liq_value
    realized_pnl = portfolio.realized_pnl
    total_net_pnl = realized_pnl + total_unrealized
    total_return_pct = (
        (total_net_pnl / initial_cap) * 100.0 if initial_cap > 0.0 else 0.0
    )

    # High-water mark & Drawdown (Reflects highest historical mark observed)
    hwm = max(portfolio.high_water_mark, current_equity)
    current_dd_pct = (
        ((hwm - current_equity) / hwm) * 100.0 if hwm > 0.0 else 0.0
    )
    current_dd_pct = max(0.0, float(current_dd_pct))

    exposure_pct = (
        min(100.0, max(0.0, (total_gross_value / current_equity) * 100.0))
        if current_equity > 0.0
        else 0.0
    )

    # 3. Closed Trades Performance
    all_closed = portfolio.closed_trades
    lifetime_summary = _calculate_closed_trades_summary(all_closed)

    period_summary: ClosedTradesSummary | None = None
    if is_period_filtered:
        filtered_trades = [
            t
            for t in all_closed
            if (reporting_period_start_ms is None or t.exit_time_ms >= reporting_period_start_ms)
            and (reporting_period_end_ms is None or t.exit_time_ms <= reporting_period_end_ms)
        ]
        period_summary = _calculate_closed_trades_summary(filtered_trades)

    # 4. Recent Activity Lists
    recent_trades_data: list[dict[str, Any]] = []
    for t in reversed(all_closed[-10:]):
        recent_trades_data.append({
            "trade_id": t.trade_id,
            "symbol": t.symbol,
            "entry_time_utc": format_utc_timestamp(t.entry_time_ms),
            "exit_time_utc": format_utc_timestamp(t.exit_time_ms),
            "entry_price": t.entry_price,
            "exit_price": t.exit_price,
            "quantity": t.quantity,
            "net_pnl": t.net_pnl,
            "return_pct": t.return_pct,
            "exit_reason": t.exit_reason,
        })

    recent_rejections_data: list[dict[str, Any]] = []
    for r in reversed(portfolio.rejections[-10:]):
        recent_rejections_data.append({
            "timestamp_utc": format_utc_timestamp(r.timestamp_ms),
            "symbol": r.symbol,
            "action": r.action,
            "reason": r.reason,
            "details": dict(r.details),
        })

    # 5. Diagnostic Warnings
    warnings_list: list[str] = []
    max_dd_limit = portfolio.max_drawdown_limit_pct * 100.0

    if portfolio.circuit_breaker_active:
        warnings_list.append(
            f"CIRCUIT BREAKER ACTIVE: New paper trades are halted. "
            f"Triggered at {format_utc_display(portfolio.circuit_breaker_triggered_at_ms)}. "
            f"Reason: {portfolio.circuit_breaker_reason or 'Drawdown limit breached'}."
        )
    elif current_dd_pct >= 0.8 * max_dd_limit:
        warnings_list.append(
            f"HIGH DRAWDOWN WARNING: Current drawdown ({current_dd_pct:.2f}%) is nearing "
            f"the configured threshold limit ({max_dd_limit:.2f}%)."
        )

    if avail_cash < portfolio.config.min_trade_allocation_usd:
        warnings_list.append(
            f"LOW CASH WARNING: Available cash (${avail_cash:,.2f}) is below minimum "
            f"trade allocation (${portfolio.config.min_trade_allocation_usd:,.2f})."
        )

    if len(portfolio.positions) >= portfolio.config.max_open_positions:
        warnings_list.append(
            f"CAPACITY WARNING: Open positions count ({len(portfolio.positions)}) has reached "
            f"configured maximum limit ({portfolio.config.max_open_positions})."
        )

    if portfolio.last_persistence_error is not None:
        warnings_list.append(
            f"PERSISTENCE WARNING: State file persistence error detected: {portfolio.last_persistence_error}."
        )

    return PaperPortfolioReport(
        report_type="PAPER_PORTFOLIO_PERFORMANCE_AND_RISK",
        generated_at_utc=gen_utc,
        generated_at_ms=gen_ms,
        disclaimer=SIMULATED_PERFORMANCE_DISCLAIMER,
        data_limitations=DATA_LIMITATIONS_STATEMENT,
        reporting_period_start_utc=format_utc_timestamp(reporting_period_start_ms),
        reporting_period_start_ms=reporting_period_start_ms,
        reporting_period_end_utc=format_utc_timestamp(reporting_period_end_ms),
        reporting_period_end_ms=reporting_period_end_ms,
        is_period_filtered=is_period_filtered,
        initial_capital=initial_cap,
        available_cash=avail_cash,
        current_equity=current_equity,
        net_liquidation_value=total_liq_value,
        gross_market_value=total_gross_value,
        total_realized_pnl=realized_pnl,
        total_unrealized_pnl=total_unrealized,
        total_net_pnl=total_net_pnl,
        total_return_pct=total_return_pct,
        high_water_mark=hwm,
        current_drawdown_pct=current_dd_pct,
        max_drawdown_limit_pct=max_dd_limit,
        circuit_breaker_active=portfolio.circuit_breaker_active,
        circuit_breaker_triggered_at_utc=format_utc_timestamp(portfolio.circuit_breaker_triggered_at_ms),
        circuit_breaker_triggered_at_ms=portfolio.circuit_breaker_triggered_at_ms,
        circuit_breaker_reason=portfolio.circuit_breaker_reason,
        exposure_pct=exposure_pct,
        max_exposure_pct=portfolio.config.max_portfolio_exposure_pct * 100.0,
        open_position_count=len(open_pos_reports),
        max_open_positions=portfolio.config.max_open_positions,
        rejection_count=len(portfolio.rejections),
        total_fees_paid=portfolio.total_fees_paid,
        total_slippage_cost=portfolio.total_slippage_cost,
        open_positions=tuple(open_pos_reports),
        lifetime_trades=lifetime_summary,
        period_trades=period_summary,
        recent_trades=tuple(recent_trades_data),
        recent_rejections=tuple(recent_rejections_data),
        warnings=tuple(warnings_list),
    )


# ==============================================================================
# Markdown Presentation
# ==============================================================================

def format_paper_portfolio_markdown_report(
    report: PaperPortfolioReport | dict[str, Any],
) -> str:
    """Format report into a clean, human-readable Markdown summary document.

    Args:
        report: PaperPortfolioReport instance or dictionary report.

    Returns:
        Formatted GitHub-flavored Markdown text.
    """
    if isinstance(report, PaperPortfolioReport):
        d = report.to_dict()
    elif isinstance(report, dict):
        d = report
    else:
        raise ValidationError(
            f"report must be PaperPortfolioReport or dict, got {type(report).__name__}."
        )

    meta = d.get("metadata", {})
    cap = d.get("capital_and_equity", {})
    dd = d.get("drawdown_and_circuit_breaker", {})
    exp = d.get("exposure_and_risk", {})
    open_positions = d.get("open_positions", [])
    trades_data = d.get("closed_trades", {})
    lifetime_trades = trades_data.get("lifetime", {})
    period_trades = trades_data.get("period")
    period_meta = meta.get("reporting_period", {})
    warnings = exp.get("warnings", [])

    lines: list[str] = [
        "# Crypto Signal Bot — Paper Portfolio Daily Report",
        "",
        "> ⚠️ **Simulated Paper-Trading Notice:**  ",
        f"> {meta.get('disclaimer', SIMULATED_PERFORMANCE_DISCLAIMER)}",
        "",
        f"- **Generated At:** {meta.get('generated_at_utc', 'N/A')}",
    ]

    if period_meta.get("is_filtered"):
        start_str = period_meta.get("start_time_utc") or "Beginning"
        end_str = period_meta.get("end_time_utc") or "Present"
        lines.append(f"- **Reporting Period:** {start_str} to {end_str}")
    else:
        lines.append("- **Reporting Period:** Full Lifetime History")

    # Capital & Equity Table
    lines.extend([
        "",
        "## Portfolio Capital & Equity",
        "",
        "| Metric | Value |",
        "| :--- | :--- |",
        f"| **Initial Capital** | {_format_currency(cap.get('initial_capital'))} |",
        f"| **Available Cash** | {_format_currency(cap.get('available_cash'))} |",
        f"| **Net Liquidation Value** | {_format_currency(cap.get('net_liquidation_value'))} |",
        f"| **Current Equity (Mark-to-Market)** | {_format_currency(cap.get('current_equity'))} |",
        f"| **Total Net PnL** | {_format_currency(cap.get('total_net_pnl'), signed=True)} ({_format_pct(cap.get('total_return_pct'), signed=True)}) |",
        f"| **Realized Net PnL** | {_format_currency(cap.get('total_realized_pnl'), signed=True)} |",
        f"| **Unrealized Net PnL** | {_format_currency(cap.get('total_unrealized_pnl'), signed=True)} |",
    ])

    # Risk & Circuit Breaker Table
    cb_active = dd.get("circuit_breaker_active", False)
    cb_status_str = "🚨 ACTIVE (HALTED)" if cb_active else "✅ Normal (Inactive)"

    lines.extend([
        "",
        "## Risk & Circuit Breaker Status",
        "",
        "| Metric | Value | Status |",
        "| :--- | :--- | :--- |",
        f"| **High-Water Mark** | {_format_currency(dd.get('high_water_mark'))} | — |",
        f"| **Current Drawdown** | {_format_pct(dd.get('current_drawdown_pct'))} | {'Warning' if dd.get('current_drawdown_pct', 0.0) >= 0.8 * dd.get('max_drawdown_limit_pct', 15.0) else 'Normal'} |",
        f"| **Circuit Breaker Threshold** | {_format_pct(dd.get('max_drawdown_limit_pct'))} | — |",
        f"| **Circuit Breaker State** | {cb_status_str} | {'Tripped' if cb_active else 'Normal'} |",
        f"| **Portfolio Exposure** | {_format_pct(exp.get('exposure_pct'))} (Max: {_format_pct(exp.get('max_exposure_pct'))}) | Normal |",
        f"| **Open Positions** | {exp.get('open_position_count', 0)} / {exp.get('max_open_positions', 0)} | Normal |",
        f"| **Total Rejected Orders** | {exp.get('rejection_count', 0)} | — |",
    ])

    if cb_active and dd.get("circuit_breaker_reason"):
        lines.append(f"  *Trigger Rationale:* `{dd.get('circuit_breaker_reason')}`")

    # Active Open Positions
    lines.extend([
        "",
        "## Active Open Positions",
        "",
    ])

    if not open_positions:
        lines.append("*No open positions.*")
    else:
        lines.extend([
            "| Symbol | Quantity | Entry Fill | Mark Price | Outlay | Est. Liquidation | Unrealized PnL | Return % | Stop Loss |",
            "| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |",
        ])
        for p in open_positions:
            sl_str = _format_currency(p.get("stop_loss_price")) if p.get("stop_loss_price") is not None else "None"
            lines.append(
                f"| **{p.get('symbol')}** "
                f"| {p.get('quantity', 0.0):.6f} "
                f"| {_format_currency(p.get('entry_price'))} "
                f"| {_format_currency(p.get('current_price'))} "
                f"| {_format_currency(p.get('entry_outlay'))} "
                f"| {_format_currency(p.get('estimated_liquidation_value'))} "
                f"| {_format_currency(p.get('unrealized_pnl'), signed=True)} "
                f"| {_format_pct(p.get('unrealized_return_pct'), signed=True)} "
                f"| {sl_str} |"
            )

    # Closed Trades Performance
    def _format_trades_table(t_data: dict[str, Any], title: str) -> list[str]:
        t_lines: list[str] = [
            "",
            f"### {title}",
            "",
            "| Metric | Value |",
            "| :--- | :--- |",
            f"| **Total Closed Trades** | {t_data.get('total_trades', 0)} |",
            f"| **Wins / Losses / Breakeven** | {t_data.get('winning_trades', 0)} Wins / {t_data.get('losing_trades', 0)} Losses / {t_data.get('breakeven_trades', 0)} Breakeven |",
            f"| **Win Rate** | {_format_pct(t_data.get('win_rate_pct'))} |",
        ]
        pf = t_data.get("profit_factor")
        pf_str = f"{pf:.2f}" if pf is not None else "N/A"
        t_lines.extend([
            f"| **Profit Factor** | {pf_str} |",
            f"| **Gross Profit** | {_format_currency(t_data.get('gross_profit'))} |",
            f"| **Gross Loss** | {_format_currency(t_data.get('gross_loss'))} |",
            f"| **Net Realized PnL** | {_format_currency(t_data.get('net_pnl'), signed=True)} |",
            f"| **Total Trade Fees** | {_format_currency(t_data.get('total_fees'))} |",
            f"| **Modeled Slippage** | {_format_currency(t_data.get('total_slippage'))} |",
            f"| **Average Trade PnL** | {_format_currency(t_data.get('avg_trade_pnl'), signed=True)} |",
            f"| **Avg Win / Avg Loss** | {_format_currency(t_data.get('avg_win_pnl'), signed=True)} / {_format_currency(t_data.get('avg_loss_pnl'), signed=True)} |",
        ])
        return t_lines

    lines.extend([
        "",
        "## Closed Trades Performance",
    ])

    if period_trades is not None:
        lines.extend(_format_trades_table(period_trades, "Reporting Period Performance"))

    lines.extend(_format_trades_table(lifetime_trades, "Lifetime Performance"))

    # Frictions Breakdown
    lines.extend([
        "",
        "## Frictions & Execution Costs (Cumulative)",
        "",
        "| Metric | Total | Note |",
        "| :--- | :--- | :--- |",
        f"| **Total Fees Paid** | {_format_currency(exp.get('total_fees_paid'))} | Closed trade entry/exit fees + active open position entry fees |",
        f"| **Modeled Slippage Cost** | {_format_currency(exp.get('total_slippage_cost'))} | Modeled entry/exit execution slippage |",
    ])

    # Warnings Section
    lines.extend([
        "",
        "## Significant Operational Warnings",
        "",
    ])
    if warnings:
        for w in warnings:
            lines.append(f"- ⚠️ {w}")
    else:
        lines.append("- *No active risk or operational warnings.*")

    # Limitations & Disclaimer
    lines.extend([
        "",
        "---",
        "",
        "## Data Limitations",
        f"*{meta.get('data_limitations', DATA_LIMITATIONS_STATEMENT)}*",
        "",
    ])

    return "\n".join(lines)


def format_paper_portfolio_json(
    report: PaperPortfolioReport | dict[str, Any], indent: int = 2
) -> str:
    """Format report into deterministic JSON string."""
    if isinstance(report, PaperPortfolioReport):
        return report.to_json(indent=indent)
    elif isinstance(report, dict):
        return json.dumps(report, indent=indent, allow_nan=False)
    raise ValidationError(
        f"report must be PaperPortfolioReport or dict, got {type(report).__name__}."
    )


# ==============================================================================
# Atomic Persistence & Safe Export
# ==============================================================================

def save_paper_portfolio_report(
    report: PaperPortfolioReport | dict[str, Any],
    output_path: str | Path,
    *,
    output_format: str = "json",
    portfolio: PaperPortfolioManager | None = None,
) -> Path | tuple[Path, Path]:
    """Atomically write performance report to disk without mutating portfolio state.

    Ensures target destination does not overwrite the portfolio's active state file.

    Args:
        report: Validated PaperPortfolioReport or dictionary report.
        output_path: Target filesystem path.
        output_format: "json", "markdown", or "both".
        portfolio: Optional PaperPortfolioManager for collision validation.

    Returns:
        Path or tuple of Paths to the saved report file(s).

    Raises:
        ValidationError: If parameters are invalid or path collides with state file.
        ReportExportError: If file writing or atomic replacement fails.
    """
    if isinstance(output_path, bool) or not isinstance(output_path, (str, Path)):
        raise ValidationError(
            f"output_path must be string or Path, got {type(output_path).__name__}."
        )

    clean_path = str(output_path).strip()
    if not clean_path:
        raise ValidationError("output_path cannot be empty or whitespace.")

    fmt = str(output_format).strip().lower()
    if fmt not in ("json", "markdown", "both"):
        raise ValidationError(
            f"output_format must be 'json', 'markdown', or 'both', got {output_format!r}."
        )

    target_base = Path(clean_path).resolve()

    # Determine files to write
    files_to_write: list[tuple[Path, str]] = []

    if fmt == "json":
        json_content = format_paper_portfolio_json(report)
        files_to_write.append((target_base, json_content))
    elif fmt == "markdown":
        md_content = format_paper_portfolio_markdown_report(report)
        files_to_write.append((target_base, md_content))
    elif fmt == "both":
        # Resolve distinct paths
        if target_base.suffix.lower() == ".json":
            json_path = target_base
            md_path = target_base.with_suffix(".md")
        elif target_base.suffix.lower() == ".md":
            md_path = target_base
            json_path = target_base.with_suffix(".json")
        else:
            json_path = target_base.with_name(f"{target_base.name}.json")
            md_path = target_base.with_name(f"{target_base.name}.md")

        json_content = format_paper_portfolio_json(report)
        md_content = format_paper_portfolio_markdown_report(report)
        files_to_write.append((json_path, json_content))
        files_to_write.append((md_path, md_content))

    # Collision check against active portfolio state file
    if portfolio is not None and portfolio.state_file_path is not None:
        state_file_resolved = portfolio.state_file_path.resolve()
        for p, _ in files_to_write:
            if p == state_file_resolved:
                raise ValidationError(
                    f"output_path '{p}' collides with the active portfolio state file. "
                    "Reports must never overwrite portfolio state."
                )

    # Perform atomic writes
    written_paths: list[Path] = []
    for file_path, content in files_to_write:
        target_dir = file_path.parent
        try:
            target_dir.mkdir(parents=True, exist_ok=True)
        except Exception as exc:
            raise ReportExportError(
                f"Failed to create directory '{target_dir}' for report: {exc}"
            ) from exc

        tmp_path: Path | None = None
        try:
            with tempfile.NamedTemporaryFile(
                mode="w",
                encoding="utf-8",
                dir=target_dir,
                prefix=f"{file_path.stem}_rep_",
                suffix=".tmp",
                delete=False,
            ) as tmp_file:
                tmp_path = Path(tmp_file.name)
                tmp_file.write(content)
                tmp_file.flush()
                os.fsync(tmp_file.fileno())

            os.replace(tmp_path, file_path)
            written_paths.append(file_path)
        except Exception as exc:
            if tmp_path is not None and tmp_path.exists():
                try:
                    tmp_path.unlink()
                except Exception:
                    pass
            raise ReportExportError(
                f"Failed to atomically write report file '{file_path}': {exc}"
            ) from exc

    if fmt == "both":
        return (written_paths[0], written_paths[1])
    return written_paths[0]
