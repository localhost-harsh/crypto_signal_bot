"""Performance Reporting Module.

Provides immutable report data structures, deterministic JSON serialization,
and terminal formatting consolidating BacktestResult, RiskMetrics, and SignalQualitySummary.
"""

from __future__ import annotations

import json
import math
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Sequence

from src.backtest import BacktestResult
from src.market_data import ValidationError
from src.risk_metrics import RiskMetrics, calculate_risk_metrics_from_backtest
from src.signal_evaluation import (
    SignalEvaluation,
    SignalQualitySummary,
    aggregate_signal_evaluations,
)


# ==============================================================================
# Performance Report Data Structure
# ==============================================================================

@dataclass(frozen=True)
class PerformanceReport:
    """Immutable comprehensive performance evaluation report container."""

    # Scope & Metadata
    symbol: str
    timeframe: str
    start_time: int
    end_time: int
    total_bars: int
    evaluated_bars: int
    warmup_bars: int

    # Capital & Portfolio Performance
    initial_capital: float
    final_capital: float
    total_net_pnl: float
    total_return_pct: float
    max_drawdown_pct: float

    # Buy-and-Hold Benchmark
    benchmark_return_pct: float | None
    benchmark_start_price: float | None
    benchmark_end_price: float | None

    # Trade & Risk Metrics
    total_completed_trades: int
    winning_trades: int
    losing_trades: int
    breakeven_trades: int
    win_rate_pct: float | None
    profit_factor: float | None
    gross_profit: float
    gross_loss: float
    avg_trade_pnl: float | None
    avg_trade_return_pct: float | None
    avg_win_pnl: float | None
    avg_loss_pnl: float | None
    avg_win_return_pct: float | None
    avg_loss_return_pct: float | None
    payoff_ratio: float | None

    # Execution Frictions
    total_fees: float
    total_slippage_cost: float

    # Signal Quality Evaluation (Optional)
    signal_quality: SignalQualitySummary | None = None

    def __post_init__(self) -> None:
        """Validate report invariants and enforce strict data integrity."""
        if not isinstance(self.symbol, str) or not self.symbol:
            raise ValidationError(f"symbol must be non-empty str, got {self.symbol!r}.")
        if not isinstance(self.timeframe, str) or not self.timeframe:
            raise ValidationError(f"timeframe must be non-empty str, got {self.timeframe!r}.")

        if isinstance(self.start_time, bool) or not isinstance(self.start_time, int) or self.start_time <= 0:
            raise ValidationError(f"start_time must be positive int, got {self.start_time!r}.")
        if isinstance(self.end_time, bool) or not isinstance(self.end_time, int) or self.end_time < self.start_time:
            raise ValidationError(f"end_time must be >= start_time, got {self.end_time!r}.")

        for name, val in (
            ("total_bars", self.total_bars),
            ("evaluated_bars", self.evaluated_bars),
            ("warmup_bars", self.warmup_bars),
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

        for name, val in (
            ("initial_capital", self.initial_capital),
            ("final_capital", self.final_capital),
            ("total_net_pnl", self.total_net_pnl),
            ("total_return_pct", self.total_return_pct),
            ("max_drawdown_pct", self.max_drawdown_pct),
            ("gross_profit", self.gross_profit),
            ("gross_loss", self.gross_loss),
            ("total_fees", self.total_fees),
            ("total_slippage_cost", self.total_slippage_cost),
        ):
            if isinstance(val, bool) or not isinstance(val, (int, float)) or not math.isfinite(val):
                raise ValidationError(f"{name} must be finite float, got {val!r}.")

        if self.initial_capital <= 0.0:
            raise ValidationError(f"initial_capital must be > 0.0, got {self.initial_capital}.")
        if self.max_drawdown_pct < 0.0:
            raise ValidationError(f"max_drawdown_pct must be >= 0.0, got {self.max_drawdown_pct}.")
        if self.gross_profit < 0.0 or self.gross_loss < 0.0:
            raise ValidationError("gross_profit and gross_loss must be >= 0.0.")
        if self.total_fees < 0.0 or self.total_slippage_cost < 0.0:
            raise ValidationError("total_fees and total_slippage_cost must be >= 0.0.")

        for name, val in (
            ("benchmark_return_pct", self.benchmark_return_pct),
            ("benchmark_start_price", self.benchmark_start_price),
            ("benchmark_end_price", self.benchmark_end_price),
            ("win_rate_pct", self.win_rate_pct),
            ("profit_factor", self.profit_factor),
            ("avg_trade_pnl", self.avg_trade_pnl),
            ("avg_trade_return_pct", self.avg_trade_return_pct),
            ("avg_win_pnl", self.avg_win_pnl),
            ("avg_loss_pnl", self.avg_loss_pnl),
            ("avg_win_return_pct", self.avg_win_return_pct),
            ("avg_loss_return_pct", self.avg_loss_return_pct),
            ("payoff_ratio", self.payoff_ratio),
        ):
            if val is not None:
                if isinstance(val, bool) or not isinstance(val, (int, float)) or not math.isfinite(val):
                    raise ValidationError(f"{name} must be finite float or None, got {val!r}.")

        if self.win_rate_pct is not None and not (0.0 <= self.win_rate_pct <= 100.0):
            raise ValidationError(f"win_rate_pct must be between 0.0 and 100.0, got {self.win_rate_pct}.")
        if self.profit_factor is not None and self.profit_factor < 0.0:
            raise ValidationError(f"profit_factor must be >= 0.0, got {self.profit_factor}.")
        if self.payoff_ratio is not None and self.payoff_ratio < 0.0:
            raise ValidationError(f"payoff_ratio must be >= 0.0, got {self.payoff_ratio}.")
        if self.benchmark_start_price is not None and self.benchmark_start_price <= 0.0:
            raise ValidationError(f"benchmark_start_price must be > 0.0, got {self.benchmark_start_price}.")
        if self.benchmark_end_price is not None and self.benchmark_end_price <= 0.0:
            raise ValidationError(f"benchmark_end_price must be > 0.0, got {self.benchmark_end_price}.")

        if self.signal_quality is not None and not isinstance(self.signal_quality, SignalQualitySummary):
            raise ValidationError(
                f"signal_quality must be SignalQualitySummary or None, got {type(self.signal_quality).__name__}."
            )

    def to_dict(self) -> dict[str, Any]:
        """Convert report to a dictionary with stable, JSON-serializable types."""
        return {
            "metadata": {
                "symbol": self.symbol,
                "timeframe": self.timeframe,
                "start_time": self.start_time,
                "end_time": self.end_time,
                "total_bars": self.total_bars,
                "evaluated_bars": self.evaluated_bars,
                "warmup_bars": self.warmup_bars,
            },
            "portfolio": {
                "initial_capital": self.initial_capital,
                "final_capital": self.final_capital,
                "total_net_pnl": self.total_net_pnl,
                "total_return_pct": self.total_return_pct,
                "max_drawdown_pct": self.max_drawdown_pct,
            },
            "benchmark": {
                "benchmark_return_pct": self.benchmark_return_pct,
                "benchmark_start_price": self.benchmark_start_price,
                "benchmark_end_price": self.benchmark_end_price,
            },
            "trade_metrics": {
                "total_completed_trades": self.total_completed_trades,
                "winning_trades": self.winning_trades,
                "losing_trades": self.losing_trades,
                "breakeven_trades": self.breakeven_trades,
                "win_rate_pct": self.win_rate_pct,
                "profit_factor": self.profit_factor,
                "gross_profit": self.gross_profit,
                "gross_loss": self.gross_loss,
                "avg_trade_pnl": self.avg_trade_pnl,
                "avg_trade_return_pct": self.avg_trade_return_pct,
                "avg_win_pnl": self.avg_win_pnl,
                "avg_loss_pnl": self.avg_loss_pnl,
                "avg_win_return_pct": self.avg_win_return_pct,
                "avg_loss_return_pct": self.avg_loss_return_pct,
                "payoff_ratio": self.payoff_ratio,
            },
            "execution_costs": {
                "total_fees": self.total_fees,
                "total_slippage_cost": self.total_slippage_cost,
            },
            "signal_quality": (
                self.signal_quality.to_dict() if self.signal_quality is not None else None
            ),
        }

    def to_json(self, indent: int = 2) -> str:
        """Serialize report to a deterministic, valid JSON string with null for unavailable values."""
        return format_performance_report_json(self, indent=indent)


# ==============================================================================
# Report Construction Function
# ==============================================================================

def build_performance_report(
    backtest_result: BacktestResult,
    *,
    risk_metrics: RiskMetrics | None = None,
    signal_quality: SignalQualitySummary | None = None,
    signal_evaluations: Sequence[SignalEvaluation] | None = None,
) -> PerformanceReport:
    """Build an immutable PerformanceReport consolidating backtest, risk, and signal quality metrics.

    Parameters
    ----------
    backtest_result : BacktestResult
        Completed backtest simulation result object.
    risk_metrics : RiskMetrics | None, default None
        Pre-calculated RiskMetrics. If omitted, calculated automatically from backtest_result.
    signal_quality : SignalQualitySummary | None, default None
        Optional aggregate signal-quality summary.
    signal_evaluations : Sequence[SignalEvaluation] | None, default None
        Optional raw signal evaluations. If supplied, validated for matching symbol/timeframe
        and aggregated automatically. Mutually exclusive with signal_quality.

    Returns
    -------
    PerformanceReport
        Immutable, comprehensive performance report.

    Raises
    ------
    ValidationError
        If inputs are invalid, contradictory, or have mismatched symbol/timeframe scopes.
    """
    if not isinstance(backtest_result, BacktestResult):
        raise ValidationError(
            f"backtest_result must be BacktestResult instance, got {type(backtest_result).__name__}."
        )

    # Resolve RiskMetrics
    resolved_metrics: RiskMetrics
    if risk_metrics is None:
        resolved_metrics = calculate_risk_metrics_from_backtest(backtest_result)
    else:
        if not isinstance(risk_metrics, RiskMetrics):
            raise ValidationError(
                f"risk_metrics must be RiskMetrics instance or None, got {type(risk_metrics).__name__}."
            )
        # Verify trade count and win rate consistency
        if (
            risk_metrics.total_completed_trades != backtest_result.total_completed_trades
            or risk_metrics.winning_trades != backtest_result.winning_trades
            or risk_metrics.losing_trades != backtest_result.losing_trades
        ):
            raise ValidationError(
                f"Supplied risk_metrics trade counts do not match backtest_result "
                f"(risk_metrics trades: {risk_metrics.total_completed_trades}, "
                f"backtest_result trades: {backtest_result.total_completed_trades})."
            )
        if (
            risk_metrics.win_rate_pct is not None
            and backtest_result.win_rate is not None
            and not math.isclose(risk_metrics.win_rate_pct, backtest_result.win_rate, abs_tol=1e-5)
        ):
            raise ValidationError(
                f"Supplied risk_metrics win_rate_pct ({risk_metrics.win_rate_pct}) does not match "
                f"backtest_result win_rate ({backtest_result.win_rate})."
            )
        resolved_metrics = risk_metrics

    # Resolve SignalQualitySummary
    resolved_quality: SignalQualitySummary | None = None
    if signal_quality is not None and signal_evaluations is not None:
        raise ValidationError(
            "Cannot specify both signal_quality and signal_evaluations; provide at most one."
        )

    if signal_evaluations is not None:
        if (
            isinstance(signal_evaluations, (str, bytes, bytearray, dict))
            or not hasattr(signal_evaluations, "__iter__")
        ):
            raise ValidationError(
                f"signal_evaluations must be an iterable sequence of SignalEvaluation instances, "
                f"got {type(signal_evaluations).__name__}."
            )
        eval_list: list[SignalEvaluation] = []
        for ev in signal_evaluations:
            if not isinstance(ev, SignalEvaluation):
                raise ValidationError(
                    f"signal_evaluations elements must be SignalEvaluation instances, got {type(ev).__name__}."
                )
            if ev.signal.symbol != backtest_result.symbol:
                raise ValidationError(
                    f"Signal evaluation symbol ({ev.signal.symbol}) does not match "
                    f"report symbol ({backtest_result.symbol})."
                )
            if ev.signal.timeframe != backtest_result.timeframe:
                raise ValidationError(
                    f"Signal evaluation timeframe ({ev.signal.timeframe}) does not match "
                    f"report timeframe ({backtest_result.timeframe})."
                )
            if (
                ev.signal.timestamp < backtest_result.start_time
                or ev.signal.timestamp > backtest_result.end_time
            ):
                raise ValidationError(
                    f"Signal evaluation timestamp ({ev.signal.timestamp}) is outside "
                    f"backtest time window [{backtest_result.start_time}, {backtest_result.end_time}]."
                )
            eval_list.append(ev)
        resolved_quality = aggregate_signal_evaluations(eval_list)
    elif signal_quality is not None:
        if not isinstance(signal_quality, SignalQualitySummary):
            raise ValidationError(
                f"signal_quality must be SignalQualitySummary instance, got {type(signal_quality).__name__}."
            )
        resolved_quality = signal_quality

    max_drawdown = resolved_metrics.max_drawdown_pct
    if (
        max_drawdown == 0.0
        and backtest_result.max_drawdown_pct > 0.0
        and not backtest_result.equity_curve
    ):
        max_drawdown = backtest_result.max_drawdown_pct

    return PerformanceReport(
        symbol=backtest_result.symbol,
        timeframe=backtest_result.timeframe,
        start_time=backtest_result.start_time,
        end_time=backtest_result.end_time,
        total_bars=backtest_result.total_bars,
        evaluated_bars=backtest_result.evaluated_bars,
        warmup_bars=backtest_result.warmup_bars,
        initial_capital=backtest_result.initial_capital,
        final_capital=backtest_result.final_capital,
        total_net_pnl=backtest_result.total_net_pnl,
        total_return_pct=backtest_result.total_return_pct,
        max_drawdown_pct=max_drawdown,
        benchmark_return_pct=backtest_result.benchmark_return_pct,
        benchmark_start_price=backtest_result.benchmark_start_price,
        benchmark_end_price=backtest_result.benchmark_end_price,
        total_completed_trades=resolved_metrics.total_completed_trades,
        winning_trades=resolved_metrics.winning_trades,
        losing_trades=resolved_metrics.losing_trades,
        breakeven_trades=resolved_metrics.breakeven_trades,
        win_rate_pct=resolved_metrics.win_rate_pct,
        profit_factor=resolved_metrics.profit_factor,
        gross_profit=resolved_metrics.gross_profit,
        gross_loss=resolved_metrics.gross_loss,
        avg_trade_pnl=resolved_metrics.avg_trade_pnl,
        avg_trade_return_pct=resolved_metrics.avg_trade_return_pct,
        avg_win_pnl=resolved_metrics.avg_win_pnl,
        avg_loss_pnl=resolved_metrics.avg_loss_pnl,
        avg_win_return_pct=resolved_metrics.avg_win_return_pct,
        avg_loss_return_pct=resolved_metrics.avg_loss_return_pct,
        payoff_ratio=resolved_metrics.payoff_ratio,
        total_fees=backtest_result.total_fees,
        total_slippage_cost=backtest_result.total_slippage_cost,
        signal_quality=resolved_quality,
    )


# ==============================================================================
# JSON Serialization
# ==============================================================================

def format_performance_report_json(report: PerformanceReport, indent: int = 2) -> str:
    """Format a PerformanceReport as a deterministic, strictly valid JSON string.

    Parameters
    ----------
    report : PerformanceReport
        Validated PerformanceReport instance.
    indent : int, default 2
        JSON indentation spaces.

    Returns
    -------
    str
        Valid JSON string with explicit nulls for unavailable metrics.

    Raises
    ------
    ValidationError
        If report is not a PerformanceReport instance.
    """
    if not isinstance(report, PerformanceReport):
        raise ValidationError(
            f"report must be PerformanceReport instance, got {type(report).__name__}."
        )

    # allow_nan=False guarantees standard JSON compliance (rejects NaN/Infinity)
    return json.dumps(report.to_dict(), indent=indent, allow_nan=False)


# ==============================================================================
# Terminal Output Presentation
# ==============================================================================

def _format_timestamp(ts: int) -> str:
    """Format an epoch ms timestamp to human-readable UTC string safely."""
    try:
        dt = datetime.fromtimestamp(ts / 1000.0, tz=timezone.utc)
        return dt.strftime("%Y-%m-%d %H:%M:%S UTC")
    except (OSError, OverflowError, ValueError):
        return f"{ts} ms"


def _format_currency(val: float | None, signed: bool = False) -> str:
    """Format a numeric float as currency or N/A."""
    if val is None:
        return "N/A"
    if signed:
        sign = "+" if val > 0 else ("-" if val < 0 else "")
        return f"{sign}${abs(val):,.2f}"
    return f"${val:,.2f}"


def _format_pct(val: float | None, signed: bool = False) -> str:
    """Format a numeric float as percentage or N/A."""
    if val is None:
        return "N/A"
    if signed:
        return f"{val:+.2f}%"
    return f"{val:.2f}%"


def format_performance_report(report: PerformanceReport) -> str:
    """Format a PerformanceReport into a clean, human-readable terminal notification block.

    Parameters
    ----------
    report : PerformanceReport
        Validated PerformanceReport instance.

    Returns
    -------
    str
        Formatted multi-line text block suitable for terminal display.

    Raises
    ------
    ValidationError
        If report is not a PerformanceReport instance.
    """
    if not isinstance(report, PerformanceReport):
        raise ValidationError(
            f"report must be PerformanceReport instance, got {type(report).__name__}."
        )

    start_str = _format_timestamp(report.start_time)
    end_str = _format_timestamp(report.end_time)

    lines: list[str] = [
        "=" * 64,
        f"  PERFORMANCE REPORT: {report.symbol} ({report.timeframe})",
        "-" * 64,
        f"  Period:             {start_str} to {end_str}",
        f"  Total Bars:         {report.total_bars} (Evaluated: {report.evaluated_bars}, Warmup: {report.warmup_bars})",
        "",
        "  PORTFOLIO & BENCHMARK PERFORMANCE:",
        "  ----------------------------------",
        f"  Initial Capital:    {_format_currency(report.initial_capital)}",
        f"  Final Capital:      {_format_currency(report.final_capital)}",
        f"  Total Net PnL:      {_format_currency(report.total_net_pnl, signed=True)} ({_format_pct(report.total_return_pct, signed=True)})",
        f"  Max Drawdown:       {_format_pct(report.max_drawdown_pct)}",
    ]

    if report.benchmark_return_pct is not None:
        lines.append(f"  Buy & Hold Return:  {_format_pct(report.benchmark_return_pct, signed=True)}")
    else:
        lines.append("  Buy & Hold Return:  N/A")

    lines.extend([
        "",
        "  TRADE & RISK METRICS:",
        "  ---------------------",
        f"  Completed Trades:   {report.total_completed_trades} (Wins: {report.winning_trades}, Losses: {report.losing_trades}, Breakeven: {report.breakeven_trades})",
        f"  Win Rate:           {_format_pct(report.win_rate_pct)}",
        f"  Profit Factor:      {f'{report.profit_factor:.2f}' if report.profit_factor is not None else 'N/A'}",
        f"  Gross Profit:       {_format_currency(report.gross_profit)}",
        f"  Gross Loss:         {_format_currency(report.gross_loss)}",
        f"  Avg Trade Return:   {_format_pct(report.avg_trade_return_pct, signed=True)}",
        f"  Avg Trade PnL:      {_format_currency(report.avg_trade_pnl, signed=True)}",
        f"  Avg Win PnL:        {_format_currency(report.avg_win_pnl, signed=True)}",
        f"  Avg Loss PnL:       {_format_currency(report.avg_loss_pnl, signed=True)}",
        f"  Payoff Ratio:       {f'{report.payoff_ratio:.2f}' if report.payoff_ratio is not None else 'N/A'}",
        "",
        "  EXECUTION COSTS:",
        "  ----------------",
        f"  Total Fees Paid:    {_format_currency(report.total_fees)}",
        f"  Est Slippage Cost:  {_format_currency(report.total_slippage_cost)}",
    ])

    if report.signal_quality is not None:
        lines.extend([
            "",
            "  SIGNAL QUALITY EVALUATION:",
            "  --------------------------",
            f"  Signals Evaluated:  {report.signal_quality.total_signals_evaluated}",
        ])
        if report.signal_quality.summaries:
            # Group by signal type
            grouped: dict[str, list[Any]] = {}
            for (sig_type, _), s in sorted(report.signal_quality.summaries.items()):
                grouped.setdefault(sig_type, []).append(s)

            for sig_type, s_list in sorted(grouped.items()):
                lines.append(f"  [{sig_type}]")
                for s in s_list:
                    if s.completed_evaluations > 0:
                        ret_str = _format_pct(s.mean_price_return_pct, signed=True)
                        fav_str = _format_pct(s.mean_favorable_excursion_pct, signed=True)
                        adv_str = _format_pct(s.mean_adverse_excursion_pct, signed=True)
                        comp_str = f"Complete: {s.completed_evaluations}/{s.total_evaluations}"
                        lines.append(
                            f"    - Horizon {s.horizon_bars}b:  Return={ret_str} | MFE={fav_str} | MAE={adv_str} ({comp_str})"
                        )
                    else:
                        lines.append(
                            f"    - Horizon {s.horizon_bars}b:  Incomplete (0/{s.total_evaluations} completed)"
                        )
        else:
            lines.append("  (No evaluations recorded)")

    lines.append("=" * 64)
    return "\n".join(lines)
