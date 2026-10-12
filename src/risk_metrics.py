"""Risk Metrics Foundation Module.

Deterministic, offline evaluation of portfolio risk and trade performance metrics
derived from historical backtest executions and simulated trade logs.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Any, Sequence

from src.backtest import BacktestResult, HypotheticalTrade
from src.market_data import ValidationError


# ==============================================================================
# Risk Metrics Data Structure
# ==============================================================================

@dataclass(frozen=True)
class RiskMetrics:
    """Immutable evaluation of portfolio risk and trade performance metrics."""

    total_completed_trades: int
    winning_trades: int
    losing_trades: int
    breakeven_trades: int
    win_rate_pct: float | None
    profit_factor: float | None
    gross_profit: float
    gross_loss: float
    max_drawdown_pct: float
    avg_trade_return_pct: float | None
    avg_trade_pnl: float | None
    avg_win_pnl: float | None
    avg_loss_pnl: float | None
    avg_win_return_pct: float | None
    avg_loss_return_pct: float | None
    payoff_ratio: float | None

    def __post_init__(self) -> None:
        """Validate metrics invariants and enforce strict data integrity."""
        # Validate integer trade counts
        for name, val in (
            ("total_completed_trades", self.total_completed_trades),
            ("winning_trades", self.winning_trades),
            ("losing_trades", self.losing_trades),
            ("breakeven_trades", self.breakeven_trades),
        ):
            if isinstance(val, bool) or not isinstance(val, int) or val < 0:
                raise ValidationError(f"{name} must be non-negative int, got {val!r}.")

        if self.total_completed_trades != (
            self.winning_trades + self.losing_trades + self.breakeven_trades
        ):
            raise ValidationError(
                f"total_completed_trades ({self.total_completed_trades}) must equal sum of "
                f"winning ({self.winning_trades}) + losing ({self.losing_trades}) + "
                f"breakeven ({self.breakeven_trades}) trades."
            )

        # Validate gross profit and gross loss
        for name, val in (
            ("gross_profit", self.gross_profit),
            ("gross_loss", self.gross_loss),
            ("max_drawdown_pct", self.max_drawdown_pct),
        ):
            if (
                isinstance(val, bool)
                or not isinstance(val, (int, float))
                or not math.isfinite(val)
                or val < 0.0
            ):
                raise ValidationError(
                    f"{name} must be non-negative finite float, got {val!r}."
                )

        # Validate optional float metrics
        if self.win_rate_pct is not None:
            if (
                isinstance(self.win_rate_pct, bool)
                or not isinstance(self.win_rate_pct, (int, float))
                or not math.isfinite(self.win_rate_pct)
            ):
                raise ValidationError(
                    f"win_rate_pct must be finite float or None, got {self.win_rate_pct!r}."
                )
            if not (0.0 <= self.win_rate_pct <= 100.0):
                raise ValidationError(
                    f"win_rate_pct must be between 0.0 and 100.0, got {self.win_rate_pct}."
                )

        if self.profit_factor is not None:
            if (
                isinstance(self.profit_factor, bool)
                or not isinstance(self.profit_factor, (int, float))
                or not math.isfinite(self.profit_factor)
                or self.profit_factor < 0.0
            ):
                raise ValidationError(
                    f"profit_factor must be non-negative finite float or None, got {self.profit_factor!r}."
                )

        for name, val in (
            ("avg_trade_return_pct", self.avg_trade_return_pct),
            ("avg_trade_pnl", self.avg_trade_pnl),
            ("avg_win_pnl", self.avg_win_pnl),
            ("avg_loss_pnl", self.avg_loss_pnl),
            ("avg_win_return_pct", self.avg_win_return_pct),
            ("avg_loss_return_pct", self.avg_loss_return_pct),
            ("payoff_ratio", self.payoff_ratio),
        ):
            if val is not None:
                if (
                    isinstance(val, bool)
                    or not isinstance(val, (int, float))
                    or not math.isfinite(val)
                ):
                    raise ValidationError(
                        f"{name} must be finite float or None, got {val!r}."
                    )

        if self.avg_win_pnl is not None and self.avg_win_pnl <= 0.0:
            raise ValidationError(
                f"avg_win_pnl must be strictly positive, got {self.avg_win_pnl}."
            )

        if self.avg_loss_pnl is not None and self.avg_loss_pnl >= 0.0:
            raise ValidationError(
                f"avg_loss_pnl must be strictly negative, got {self.avg_loss_pnl}."
            )

        if self.payoff_ratio is not None and self.payoff_ratio < 0.0:
            raise ValidationError(
                f"payoff_ratio must be non-negative, got {self.payoff_ratio}."
            )

    def to_dict(self) -> dict[str, Any]:
        """Return a dictionary representation of risk metrics."""
        return {
            "total_completed_trades": self.total_completed_trades,
            "winning_trades": self.winning_trades,
            "losing_trades": self.losing_trades,
            "breakeven_trades": self.breakeven_trades,
            "win_rate_pct": self.win_rate_pct,
            "profit_factor": self.profit_factor,
            "gross_profit": self.gross_profit,
            "gross_loss": self.gross_loss,
            "max_drawdown_pct": self.max_drawdown_pct,
            "avg_trade_return_pct": self.avg_trade_return_pct,
            "avg_trade_pnl": self.avg_trade_pnl,
            "avg_win_pnl": self.avg_win_pnl,
            "avg_loss_pnl": self.avg_loss_pnl,
            "avg_win_return_pct": self.avg_win_return_pct,
            "avg_loss_return_pct": self.avg_loss_return_pct,
            "payoff_ratio": self.payoff_ratio,
        }


# ==============================================================================
# Calculation Functions
# ==============================================================================

def calculate_risk_metrics(
    trades: Sequence[HypotheticalTrade] | None = None,
    equity_curve: Sequence[float] | None = None,
    initial_capital: float | None = None,
) -> RiskMetrics:
    """Calculate portfolio risk and performance metrics from trades and equity history.

    Parameters
    ----------
    trades : Sequence[HypotheticalTrade] | None, default None
        Completed historical trades in non-decreasing chronological order.
    equity_curve : Sequence[float] | None, default None
        Chronological mark-to-market equity values recorded at bar closes.
    initial_capital : float | None, default None
        Starting portfolio capital. If specified, must be finite and > 0.0.
        Used as the initial peak for drawdown evaluation.

    Returns
    -------
    RiskMetrics
        Immutable container with deterministic risk and performance metrics.

    Raises
    ------
    ValidationError
        If inputs are malformed, non-finite, out of chronological order, or invalid.
    """
    # 1. Validate and normalize trades
    norm_trades: tuple[HypotheticalTrade, ...]
    if trades is None:
        norm_trades = ()
    else:
        if (
            isinstance(trades, (str, bytes, bytearray, dict))
            or not hasattr(trades, "__iter__")
        ):
            raise ValidationError(
                f"trades must be an iterable sequence of HypotheticalTrade instances, "
                f"got {type(trades).__name__}."
            )
        trade_list: list[HypotheticalTrade] = []
        for item in trades:
            if not isinstance(item, HypotheticalTrade):
                raise ValidationError(
                    f"trades elements must be HypotheticalTrade instances, "
                    f"got {type(item).__name__}."
                )
            trade_list.append(item)

        # Verify chronological ordering by entry_time and entry_bar_index
        for i in range(1, len(trade_list)):
            prev = trade_list[i - 1]
            curr = trade_list[i]
            if curr.entry_time < prev.entry_time:
                raise ValidationError(
                    f"trades must be in non-decreasing chronological order by entry_time: "
                    f"trade {curr.trade_id} entered at {curr.entry_time} "
                    f"before trade {prev.trade_id} at {prev.entry_time}."
                )
            if curr.entry_bar_index < prev.entry_bar_index:
                raise ValidationError(
                    f"trades must be in non-decreasing order by entry_bar_index: "
                    f"trade {curr.trade_id} at bar {curr.entry_bar_index} "
                    f"before trade {prev.trade_id} at bar {prev.entry_bar_index}."
                )
        norm_trades = tuple(trade_list)

    # 2. Validate and normalize equity_curve
    norm_equity: tuple[float, ...]
    if equity_curve is None:
        norm_equity = ()
    else:
        if (
            isinstance(equity_curve, (str, bytes, bytearray, dict))
            or not hasattr(equity_curve, "__iter__")
        ):
            raise ValidationError(
                f"equity_curve must be an iterable sequence of numeric floats, "
                f"got {type(equity_curve).__name__}."
            )
        eq_list: list[float] = []
        for eq in equity_curve:
            if isinstance(eq, bool) or not isinstance(eq, (int, float)):
                raise ValidationError(
                    f"equity_curve elements must be numeric floats or ints, "
                    f"got {type(eq).__name__} ({eq!r})."
                )
            f_eq = float(eq)
            if not math.isfinite(f_eq):
                raise ValidationError(
                    f"equity_curve elements must be finite numbers, got {eq!r}."
                )
            eq_list.append(f_eq)
        norm_equity = tuple(eq_list)

    # 3. Validate initial_capital
    f_init_cap: float | None = None
    if initial_capital is not None:
        if isinstance(initial_capital, bool) or not isinstance(initial_capital, (int, float)):
            raise ValidationError(
                f"initial_capital must be numeric float, got {type(initial_capital).__name__} ({initial_capital!r})."
            )
        f_init_cap = float(initial_capital)
        if not math.isfinite(f_init_cap) or f_init_cap <= 0.0:
            raise ValidationError(
                f"initial_capital must be positive and finite, got {initial_capital!r}."
            )

    # 4. Compute Drawdown Metric
    max_drawdown_pct = 0.0
    if norm_equity:
        peak = f_init_cap if f_init_cap is not None else norm_equity[0]
        for eq in norm_equity:
            if eq > peak:
                peak = eq
            elif peak > 0.0:
                dd = ((peak - eq) / peak) * 100.0
                if dd > max_drawdown_pct:
                    max_drawdown_pct = dd

    # 5. Compute Trade Metrics
    total_completed = len(norm_trades)
    winning = sum(1 for t in norm_trades if t.net_pnl > 0.0)
    losing = sum(1 for t in norm_trades if t.net_pnl < 0.0)
    breakeven = sum(1 for t in norm_trades if t.net_pnl == 0.0)

    # Win rate
    win_rate_pct: float | None = None
    if total_completed > 0:
        win_rate_pct = (winning / total_completed) * 100.0

    # Gross profit and gross loss
    gross_profit = sum(t.net_pnl for t in norm_trades if t.net_pnl > 0.0)
    gross_loss = abs(sum(t.net_pnl for t in norm_trades if t.net_pnl < 0.0))

    # Profit factor
    # Explicit behavior: if gross_loss == 0.0, profit factor is undefined (returns None)
    # to avoid returning infinity or NaN.
    profit_factor: float | None = None
    if gross_loss > 0.0:
        profit_factor = gross_profit / gross_loss

    # Average trade return and P&L
    avg_trade_return_pct: float | None = None
    avg_trade_pnl: float | None = None
    if total_completed > 0:
        avg_trade_return_pct = sum(t.return_pct for t in norm_trades) / total_completed
        avg_trade_pnl = sum(t.net_pnl for t in norm_trades) / total_completed

    # Average win and average loss
    avg_win_pnl: float | None = None
    avg_win_return_pct: float | None = None
    if winning > 0:
        avg_win_pnl = gross_profit / winning
        avg_win_return_pct = (
            sum(t.return_pct for t in norm_trades if t.net_pnl > 0.0) / winning
        )

    avg_loss_pnl: float | None = None
    avg_loss_return_pct: float | None = None
    if losing > 0:
        avg_loss_pnl = (
            sum(t.net_pnl for t in norm_trades if t.net_pnl < 0.0) / losing
        )
        avg_loss_return_pct = (
            sum(t.return_pct for t in norm_trades if t.net_pnl < 0.0) / losing
        )

    # Payoff ratio (realized Win/Loss ratio: avg win P&L / |avg loss P&L|)
    payoff_ratio: float | None = None
    if avg_win_pnl is not None and avg_loss_pnl is not None and abs(avg_loss_pnl) > 0.0:
        payoff_ratio = avg_win_pnl / abs(avg_loss_pnl)

    return RiskMetrics(
        total_completed_trades=total_completed,
        winning_trades=winning,
        losing_trades=losing,
        breakeven_trades=breakeven,
        win_rate_pct=win_rate_pct,
        profit_factor=profit_factor,
        gross_profit=gross_profit,
        gross_loss=gross_loss,
        max_drawdown_pct=max_drawdown_pct,
        avg_trade_return_pct=avg_trade_return_pct,
        avg_trade_pnl=avg_trade_pnl,
        avg_win_pnl=avg_win_pnl,
        avg_loss_pnl=avg_loss_pnl,
        avg_win_return_pct=avg_win_return_pct,
        avg_loss_return_pct=avg_loss_return_pct,
        payoff_ratio=payoff_ratio,
    )


def calculate_risk_metrics_from_backtest(
    result: BacktestResult,
) -> RiskMetrics:
    """Calculate risk metrics directly from an executed BacktestResult instance.

    Parameters
    ----------
    result : BacktestResult
        Completed backtest simulation result object.

    Returns
    -------
    RiskMetrics
        Evaluated risk and performance metrics.

    Raises
    ------
    ValidationError
        If result is not an instance of BacktestResult.
    """
    if not isinstance(result, BacktestResult):
        raise ValidationError(
            f"result must be an instance of BacktestResult, got {type(result).__name__}."
        )

    return calculate_risk_metrics(
        trades=result.trades,
        equity_curve=result.equity_curve,
        initial_capital=result.initial_capital,
    )
