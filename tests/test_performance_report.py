"""Unit and Integration Tests for Milestone 11 Performance Reporting Layer.

Tests PerformanceReport immutable data structure, build_performance_report,
format_performance_report terminal output, format_performance_report_json,
scope validation, JSON serialization integrity, handling of unavailable metrics,
and error handling.
"""

from __future__ import annotations

import json
import math
from dataclasses import FrozenInstanceError
from types import MappingProxyType
from typing import Any

import pytest

from src import (
    BacktestResult,
    HypotheticalTrade,
    PerformanceReport,
    RiskMetrics,
    SignalEvaluation,
    SignalQualitySummary,
    TradingSignal,
    ValidationError,
    aggregate_signal_evaluations,
    build_performance_report,
    calculate_risk_metrics,
    evaluate_signal,
    format_performance_report,
    format_performance_report_json,
)
from src.candlestick import Candle


# ==============================================================================
# Helper Factories
# ==============================================================================

def make_test_trade(
    trade_id: int = 1,
    symbol: str = "BTCUSDT",
    entry_bar_index: int = 10,
    exit_bar_index: int = 20,
    entry_time: int = 1_700_000_000_000,
    exit_time: int = 1_700_036_000_000,
    entry_price: float = 100.0,
    exit_price: float = 110.0,
    quantity: float = 1.0,
    gross_pnl: float = 10.0,
    net_pnl: float = 8.0,
    return_pct: float = 8.0,
    fees_paid: float = 1.0,
    slippage_cost: float = 1.0,
    exit_reason: str = "SIGNAL_SELL",
) -> HypotheticalTrade:
    """Helper factory for valid HypotheticalTrade instances."""
    return HypotheticalTrade(
        trade_id=trade_id,
        symbol=symbol,
        entry_bar_index=entry_bar_index,
        exit_bar_index=exit_bar_index,
        entry_time=entry_time,
        exit_time=exit_time,
        entry_price=entry_price,
        exit_price=exit_price,
        quantity=quantity,
        gross_pnl=gross_pnl,
        net_pnl=net_pnl,
        return_pct=return_pct,
        fees_paid=fees_paid,
        slippage_cost=slippage_cost,
        exit_reason=exit_reason,
    )


def make_test_backtest_result(
    symbol: str = "BTCUSDT",
    timeframe: str = "1h",
    start_time: int = 1_700_000_000_000,
    end_time: int = 1_700_360_000_000,
    total_bars: int = 100,
    evaluated_bars: int = 80,
    warmup_bars: int = 20,
    signal_counts: dict[str, int] | None = None,
    total_completed_trades: int = 2,
    winning_trades: int = 1,
    losing_trades: int = 1,
    win_rate: float | None = 50.0,
    profit_factor: float | None = 3.0,
    initial_capital: float = 10_000.0,
    final_capital: float = 10_080.0,
    total_net_pnl: float = 80.0,
    total_return_pct: float = 0.8,
    max_drawdown_pct: float = 0.4,
    benchmark_return_pct: float | None = 1.5,
    benchmark_start_price: float | None = 100.0,
    benchmark_end_price: float | None = 101.5,
    benchmark_start_time: int | None = 1_700_000_000_000,
    benchmark_end_time: int | None = 1_700_360_000_000,
    total_fees: float = 4.0,
    total_slippage_cost: float = 2.0,
    trades: tuple[HypotheticalTrade, ...] | None = None,
    equity_curve: tuple[float, ...] | None = None,
) -> BacktestResult:
    """Helper factory for valid BacktestResult instances."""
    if trades is None:
        t1 = make_test_trade(
            trade_id=1,
            entry_time=start_time + 10_000,
            exit_time=start_time + 50_000,
            net_pnl=120.0,
            gross_pnl=124.0,
            return_pct=6.0,
            fees_paid=2.0,
            slippage_cost=2.0,
        )
        t2 = make_test_trade(
            trade_id=2,
            entry_time=start_time + 60_000,
            exit_time=start_time + 90_000,
            net_pnl=-40.0,
            gross_pnl=-38.0,
            return_pct=-2.0,
            fees_paid=2.0,
            slippage_cost=0.0,
        )
        trades = (t1, t2)

    if equity_curve is None:
        equity_curve = (10_000.0, 10_120.0, 10_080.0)

    if signal_counts is None:
        signal_counts = {"BUY": 2, "SELL": 2, "HOLD": 76}

    return BacktestResult(
        symbol=symbol,
        timeframe=timeframe,
        start_time=start_time,
        end_time=end_time,
        total_bars=total_bars,
        evaluated_bars=evaluated_bars,
        warmup_bars=warmup_bars,
        signal_counts=MappingProxyType(signal_counts),
        total_completed_trades=total_completed_trades,
        winning_trades=winning_trades,
        losing_trades=losing_trades,
        win_rate=win_rate,
        profit_factor=profit_factor,
        initial_capital=initial_capital,
        final_capital=final_capital,
        total_net_pnl=total_net_pnl,
        total_return_pct=total_return_pct,
        max_drawdown_pct=max_drawdown_pct,
        benchmark_return_pct=benchmark_return_pct,
        benchmark_start_price=benchmark_start_price,
        benchmark_end_price=benchmark_end_price,
        benchmark_start_time=benchmark_start_time,
        benchmark_end_time=benchmark_end_time,
        total_fees=total_fees,
        total_slippage_cost=total_slippage_cost,
        trades=trades,
        equity_curve=equity_curve,
    )


def make_test_candle(
    symbol: str = "BTCUSDT",
    timeframe: str = "1h",
    open_time: int = 1_700_000_000_000,
    close_time: int = 1_700_003_599_999,
    open_price: float = 100.0,
    high_price: float = 105.0,
    low_price: float = 95.0,
    close_price: float = 102.0,
    volume: float = 10.0,
    is_closed: bool = True,
) -> Candle:
    """Helper factory for valid Candle instances."""
    return Candle(
        symbol=symbol,
        timeframe=timeframe,
        open_time=open_time,
        close_time=close_time,
        open_price=open_price,
        high_price=high_price,
        low_price=low_price,
        close_price=close_price,
        volume=volume,
        is_closed=is_closed,
    )


# ==============================================================================
# 1. Report Construction & Integration Tests
# ==============================================================================

def test_build_performance_report_realistic_backtest() -> None:
    """Build report from realistic BacktestResult with auto-derived risk metrics."""
    b_res = make_test_backtest_result()
    report = build_performance_report(b_res)

    assert isinstance(report, PerformanceReport)
    assert report.symbol == "BTCUSDT"
    assert report.timeframe == "1h"
    assert report.start_time == 1_700_000_000_000
    assert report.end_time == 1_700_360_000_000
    assert report.total_bars == 100
    assert report.evaluated_bars == 80
    assert report.warmup_bars == 20

    # Portfolio metrics
    assert report.initial_capital == 10_000.0
    assert report.final_capital == 10_080.0
    assert report.total_net_pnl == 80.0
    assert report.total_return_pct == 0.8
    assert report.max_drawdown_pct == pytest.approx(0.3952569, rel=1e-3)

    # Benchmark metrics
    assert report.benchmark_return_pct == 1.5
    assert report.benchmark_start_price == 100.0
    assert report.benchmark_end_price == 101.5

    # Trade & risk metrics auto-derived
    assert report.total_completed_trades == 2
    assert report.winning_trades == 1
    assert report.losing_trades == 1
    assert report.breakeven_trades == 0
    assert report.win_rate_pct == 50.0
    assert report.profit_factor == 3.0
    assert report.gross_profit == 120.0
    assert report.gross_loss == 40.0
    assert report.avg_trade_pnl == 40.0
    assert report.avg_trade_return_pct == 2.0
    assert report.avg_win_pnl == 120.0
    assert report.avg_loss_pnl == -40.0
    assert report.payoff_ratio == 3.0

    # Execution costs
    assert report.total_fees == 4.0
    assert report.total_slippage_cost == 2.0

    # Signal quality omitted
    assert report.signal_quality is None


def test_build_performance_report_presupplied_consistent_risk_metrics() -> None:
    """Build report supplying consistent pre-calculated RiskMetrics."""
    b_res = make_test_backtest_result()
    custom_metrics = RiskMetrics(
        total_completed_trades=2,
        winning_trades=1,
        losing_trades=1,
        breakeven_trades=0,
        win_rate_pct=50.0,
        profit_factor=3.0,
        gross_profit=120.0,
        gross_loss=40.0,
        max_drawdown_pct=0.395,
        avg_trade_return_pct=2.0,
        avg_trade_pnl=40.0,
        avg_win_pnl=120.0,
        avg_loss_pnl=-40.0,
        avg_win_return_pct=6.0,
        avg_loss_return_pct=-2.0,
        payoff_ratio=3.0,
    )

    report = build_performance_report(b_res, risk_metrics=custom_metrics)
    assert report.total_completed_trades == 2
    assert report.win_rate_pct == 50.0
    assert report.payoff_ratio == 3.0


def test_build_performance_report_rejects_inconsistent_risk_metrics() -> None:
    """build_performance_report rejects contradictory risk metrics."""
    b_res = make_test_backtest_result()

    # Inconsistent trade count
    bad_metrics_count = RiskMetrics(
        total_completed_trades=3,
        winning_trades=2,
        losing_trades=1,
        breakeven_trades=0,
        win_rate_pct=66.67,
        profit_factor=2.0,
        gross_profit=100.0,
        gross_loss=50.0,
        max_drawdown_pct=1.0,
        avg_trade_return_pct=1.0,
        avg_trade_pnl=10.0,
        avg_win_pnl=50.0,
        avg_loss_pnl=-50.0,
        avg_win_return_pct=2.0,
        avg_loss_return_pct=-2.0,
        payoff_ratio=1.0,
    )
    with pytest.raises(ValidationError, match="Supplied risk_metrics trade counts do not match"):
        build_performance_report(b_res, risk_metrics=bad_metrics_count)

    # Inconsistent win rate
    bad_metrics_winrate = RiskMetrics(
        total_completed_trades=2,
        winning_trades=1,
        losing_trades=1,
        breakeven_trades=0,
        win_rate_pct=75.0,  # Contradicts b_res.win_rate = 50.0
        profit_factor=3.0,
        gross_profit=120.0,
        gross_loss=40.0,
        max_drawdown_pct=0.395,
        avg_trade_return_pct=2.0,
        avg_trade_pnl=40.0,
        avg_win_pnl=120.0,
        avg_loss_pnl=-40.0,
        avg_win_return_pct=6.0,
        avg_loss_return_pct=-2.0,
        payoff_ratio=3.0,
    )
    with pytest.raises(ValidationError, match="Supplied risk_metrics win_rate_pct .* does not match"):
        build_performance_report(b_res, risk_metrics=bad_metrics_winrate)


def test_build_performance_report_zero_trades_empty_backtest() -> None:
    """Zero-trade backtest produces safe neutral report with None for unavailable metrics."""
    b_res = make_test_backtest_result(
        total_completed_trades=0,
        winning_trades=0,
        losing_trades=0,
        win_rate=None,
        profit_factor=None,
        initial_capital=10_000.0,
        final_capital=10_000.0,
        total_net_pnl=0.0,
        total_return_pct=0.0,
        max_drawdown_pct=0.0,
        trades=(),
        equity_curve=(10_000.0,),
    )

    report = build_performance_report(b_res)
    assert report.total_completed_trades == 0
    assert report.winning_trades == 0
    assert report.losing_trades == 0
    assert report.breakeven_trades == 0
    assert report.win_rate_pct is None
    assert report.profit_factor is None
    assert report.gross_profit == 0.0
    assert report.gross_loss == 0.0
    assert report.avg_trade_pnl is None
    assert report.avg_trade_return_pct is None
    assert report.avg_win_pnl is None
    assert report.avg_loss_pnl is None
    assert report.payoff_ratio is None


def test_build_performance_report_buy_and_hold_absent() -> None:
    """When buy-and-hold benchmark is None in BacktestResult, fields remain None."""
    b_res = make_test_backtest_result(
        benchmark_return_pct=None,
        benchmark_start_price=None,
        benchmark_end_price=None,
    )
    report = build_performance_report(b_res)
    assert report.benchmark_return_pct is None
    assert report.benchmark_start_price is None
    assert report.benchmark_end_price is None


# ==============================================================================
# 2. Signal Quality Integration Tests
# ==============================================================================

def test_build_performance_report_with_signal_evaluations_sequence() -> None:
    """Supplying raw SignalEvaluation sequence aggregates quality summary automatically."""
    b_res = make_test_backtest_result(
        start_time=1_000,
        end_time=5_000,
    )

    # Construct candles and signals within the backtest window
    c1 = make_test_candle(open_time=1_000, close_time=1_999, open_price=98.0, high_price=105.0, low_price=95.0, close_price=100.0)
    c2 = make_test_candle(open_time=2_000, close_time=2_999, open_price=100.0, high_price=106.0, low_price=99.0, close_price=105.0)
    c3 = make_test_candle(open_time=3_000, close_time=3_999, open_price=105.0, high_price=112.0, low_price=104.0, close_price=110.0)
    candles = (c1, c2, c3)

    sig1 = TradingSignal(
        signal="BUY",
        symbol="BTCUSDT",
        timeframe="1h",
        timestamp=1_999,
        rationale="Test BUY",
        indicators=MappingProxyType({"rsi": 30.0}),
    )
    ev1 = evaluate_signal(sig1, candles, horizons=[1])

    report = build_performance_report(b_res, signal_evaluations=[ev1])
    assert report.signal_quality is not None
    assert isinstance(report.signal_quality, SignalQualitySummary)
    assert report.signal_quality.total_signals_evaluated == 1
    h_sum = report.signal_quality.get_summary("BUY", 1)
    assert h_sum is not None
    assert h_sum.completed_evaluations == 1
    assert h_sum.mean_price_return_pct == 5.0


def test_build_performance_report_with_presupplied_signal_quality() -> None:
    """Supplying pre-aggregated SignalQualitySummary attaches directly to report."""
    b_res = make_test_backtest_result()
    summary = SignalQualitySummary(
        total_signals_evaluated=5,
        horizons=(1, 3),
        summaries=MappingProxyType({}),
    )
    report = build_performance_report(b_res, signal_quality=summary)
    assert report.signal_quality is summary
    assert report.signal_quality.total_signals_evaluated == 5


def test_build_performance_report_rejects_both_quality_and_evaluations() -> None:
    """Supplying both signal_quality and signal_evaluations raises ValidationError."""
    b_res = make_test_backtest_result()
    summary = SignalQualitySummary(
        total_signals_evaluated=0,
        horizons=(),
        summaries=MappingProxyType({}),
    )
    with pytest.raises(ValidationError, match="Cannot specify both signal_quality and signal_evaluations"):
        build_performance_report(b_res, signal_quality=summary, signal_evaluations=[])


def test_build_performance_report_rejects_symbol_mismatch_in_evaluations() -> None:
    """Signal evaluation symbol mismatch with backtest report raises ValidationError."""
    b_res = make_test_backtest_result(symbol="BTCUSDT")

    c1 = make_test_candle(symbol="ETHUSDT", open_time=1_000, close_time=1_999)
    c2 = make_test_candle(symbol="ETHUSDT", open_time=2_000, close_time=2_999)
    sig = TradingSignal(
        signal="BUY",
        symbol="ETHUSDT",
        timeframe="1h",
        timestamp=1_999,
        rationale="Mismatch test",
        indicators=MappingProxyType({}),
    )
    ev = evaluate_signal(sig, [c1, c2], horizons=[1])

    with pytest.raises(ValidationError, match="Signal evaluation symbol .* does not match"):
        build_performance_report(b_res, signal_evaluations=[ev])


def test_build_performance_report_rejects_timeframe_mismatch_in_evaluations() -> None:
    """Signal evaluation timeframe mismatch with backtest report raises ValidationError."""
    b_res = make_test_backtest_result(timeframe="1h")

    c1 = make_test_candle(symbol="BTCUSDT", timeframe="15m", open_time=1_000, close_time=1_999)
    c2 = make_test_candle(symbol="BTCUSDT", timeframe="15m", open_time=2_000, close_time=2_999)
    sig = TradingSignal(
        signal="BUY",
        symbol="BTCUSDT",
        timeframe="15m",
        timestamp=1_999,
        rationale="Mismatch test",
        indicators=MappingProxyType({}),
    )
    ev = evaluate_signal(sig, [c1, c2], horizons=[1])

    with pytest.raises(ValidationError, match="Signal evaluation timeframe .* does not match"):
        build_performance_report(b_res, signal_evaluations=[ev])


def test_build_performance_report_rejects_timestamp_outside_window() -> None:
    """Signal evaluation with timestamp outside backtest window raises ValidationError."""
    b_res = make_test_backtest_result(start_time=10_000, end_time=20_000)

    # Signal timestamp 5_000 is prior to backtest start_time 10_000
    c1 = make_test_candle(open_time=4_000, close_time=5_000)
    c2 = make_test_candle(open_time=5_001, close_time=6_000)
    sig = TradingSignal(
        signal="BUY",
        symbol="BTCUSDT",
        timeframe="1h",
        timestamp=5_000,
        rationale="Prior signal",
        indicators=MappingProxyType({}),
    )
    ev = evaluate_signal(sig, [c1, c2], horizons=[1])

    with pytest.raises(ValidationError, match="outside backtest time window"):
        build_performance_report(b_res, signal_evaluations=[ev])


# ==============================================================================
# 3. Input Validation & Immutability Tests
# ==============================================================================

def test_build_performance_report_rejects_invalid_types() -> None:
    """build_performance_report rejects invalid input types."""
    with pytest.raises(ValidationError, match="backtest_result must be BacktestResult"):
        build_performance_report("not_a_result")  # type: ignore

    b_res = make_test_backtest_result()
    with pytest.raises(ValidationError, match="risk_metrics must be RiskMetrics instance or None"):
        build_performance_report(b_res, risk_metrics="invalid")  # type: ignore

    with pytest.raises(ValidationError, match="signal_quality must be SignalQualitySummary"):
        build_performance_report(b_res, signal_quality={"invalid": 123})  # type: ignore

    with pytest.raises(ValidationError, match="signal_evaluations must be an iterable sequence"):
        build_performance_report(b_res, signal_evaluations="invalid")  # type: ignore

    with pytest.raises(ValidationError, match="signal_evaluations elements must be SignalEvaluation"):
        build_performance_report(b_res, signal_evaluations=["invalid"])  # type: ignore


def test_performance_report_immutability() -> None:
    """PerformanceReport instances cannot be mutated."""
    b_res = make_test_backtest_result()
    report = build_performance_report(b_res)

    with pytest.raises(FrozenInstanceError):
        report.symbol = "ETHUSDT"  # type: ignore

    with pytest.raises(FrozenInstanceError):
        report.final_capital = 99_999.0  # type: ignore


def test_performance_report_post_init_validation() -> None:
    """Direct instantiation of PerformanceReport enforces invariants strictly."""
    valid_args: dict[str, Any] = {
        "symbol": "BTCUSDT",
        "timeframe": "1h",
        "start_time": 1_000,
        "end_time": 5_000,
        "total_bars": 100,
        "evaluated_bars": 80,
        "warmup_bars": 20,
        "initial_capital": 10_000.0,
        "final_capital": 10_100.0,
        "total_net_pnl": 100.0,
        "total_return_pct": 1.0,
        "max_drawdown_pct": 0.5,
        "benchmark_return_pct": 2.0,
        "benchmark_start_price": 100.0,
        "benchmark_end_price": 102.0,
        "total_completed_trades": 2,
        "winning_trades": 1,
        "losing_trades": 1,
        "breakeven_trades": 0,
        "win_rate_pct": 50.0,
        "profit_factor": 2.0,
        "gross_profit": 200.0,
        "gross_loss": 100.0,
        "avg_trade_pnl": 50.0,
        "avg_trade_return_pct": 0.5,
        "avg_win_pnl": 200.0,
        "avg_loss_pnl": -100.0,
        "avg_win_return_pct": 2.0,
        "avg_loss_return_pct": -1.0,
        "payoff_ratio": 2.0,
        "total_fees": 5.0,
        "total_slippage_cost": 2.0,
    }

    # Inconsistent trade counts
    bad_trades = dict(valid_args, total_completed_trades=5)
    with pytest.raises(ValidationError, match="total_completed_trades .* must equal sum of"):
        PerformanceReport(**bad_trades)

    # Empty symbol
    with pytest.raises(ValidationError, match="symbol must be non-empty str"):
        PerformanceReport(**dict(valid_args, symbol=""))

    # Invalid time range
    with pytest.raises(ValidationError, match="end_time must be >= start_time"):
        PerformanceReport(**dict(valid_args, start_time=5_000, end_time=1_000))

    # Initial capital non-positive
    with pytest.raises(ValidationError, match="initial_capital must be > 0.0"):
        PerformanceReport(**dict(valid_args, initial_capital=0.0))

    # Non-finite float
    with pytest.raises(ValidationError, match="total_net_pnl must be finite float"):
        PerformanceReport(**dict(valid_args, total_net_pnl=float("nan")))

    # Win rate outside [0, 100]
    with pytest.raises(ValidationError, match="win_rate_pct must be between 0.0 and 100.0"):
        PerformanceReport(**dict(valid_args, win_rate_pct=105.0))

    # Negative profit factor
    with pytest.raises(ValidationError, match="profit_factor must be >= 0.0"):
        PerformanceReport(**dict(valid_args, profit_factor=-1.0))

    # Negative benchmark price
    with pytest.raises(ValidationError, match="benchmark_start_price must be > 0.0"):
        PerformanceReport(**dict(valid_args, benchmark_start_price=-5.0))


# ==============================================================================
# 4. JSON Serialization Tests
# ==============================================================================

def test_json_serialization_validity_and_roundtrip() -> None:
    """format_performance_report_json serializes strictly valid JSON matching to_dict."""
    b_res = make_test_backtest_result()
    report = build_performance_report(b_res)

    json_str = format_performance_report_json(report, indent=2)
    assert isinstance(json_str, str)

    # Verify parseability
    parsed = json.loads(json_str)
    assert isinstance(parsed, dict)
    assert set(parsed.keys()) == {
        "metadata",
        "portfolio",
        "benchmark",
        "trade_metrics",
        "execution_costs",
        "signal_quality",
    }

    # Verify metadata
    assert parsed["metadata"]["symbol"] == "BTCUSDT"
    assert parsed["metadata"]["timeframe"] == "1h"

    # Verify to_json convenience method
    assert report.to_json(indent=2) == json_str


def test_json_serialization_null_representation() -> None:
    """Unavailable metrics serialize to explicit JSON null, distinct from zero."""
    b_res = make_test_backtest_result(
        total_completed_trades=0,
        winning_trades=0,
        losing_trades=0,
        win_rate=None,
        profit_factor=None,
        benchmark_return_pct=None,
        benchmark_start_price=None,
        benchmark_end_price=None,
        trades=(),
        equity_curve=(10_000.0,),
    )
    report = build_performance_report(b_res)
    json_str = format_performance_report_json(report)
    parsed = json.loads(json_str)

    # Unavailable metrics are null
    assert parsed["trade_metrics"]["win_rate_pct"] is None
    assert parsed["trade_metrics"]["profit_factor"] is None
    assert parsed["trade_metrics"]["avg_trade_pnl"] is None
    assert parsed["benchmark"]["benchmark_return_pct"] is None
    assert parsed["signal_quality"] is None

    # Zero metrics are numeric 0.0
    assert parsed["trade_metrics"]["gross_profit"] == 0.0
    assert parsed["trade_metrics"]["gross_loss"] == 0.0
    assert parsed["portfolio"]["max_drawdown_pct"] == 0.0


def test_json_serialization_rejects_invalid_type() -> None:
    """format_performance_report_json rejects non-PerformanceReport."""
    with pytest.raises(ValidationError, match="report must be PerformanceReport instance"):
        format_performance_report_json("not_a_report")  # type: ignore


# ==============================================================================
# 5. Terminal Formatting Tests
# ==============================================================================

def test_terminal_formatting_structure_and_headings() -> None:
    """format_performance_report produces readable text with clean sections."""
    b_res = make_test_backtest_result()
    report = build_performance_report(b_res)

    output = format_performance_report(report)
    assert isinstance(output, str)

    # Section headings
    assert "PERFORMANCE REPORT: BTCUSDT (1h)" in output
    assert "PORTFOLIO & BENCHMARK PERFORMANCE:" in output
    assert "TRADE & RISK METRICS:" in output
    assert "EXECUTION COSTS:" in output
    assert "=" * 64 in output

    # Numeric formatting
    assert "Initial Capital:    $10,000.00" in output
    assert "Final Capital:      $10,080.00" in output
    assert "Total Net PnL:      +$80.00 (+0.80%)" in output
    assert "Completed Trades:   2 (Wins: 1, Losses: 1, Breakeven: 0)" in output
    assert "Win Rate:           50.00%" in output
    assert "Profit Factor:      3.00" in output
    assert "Buy & Hold Return:  +1.50%" in output
    assert "Total Fees Paid:    $4.00" in output
    assert "Est Slippage Cost:  $2.00" in output


def test_terminal_formatting_zero_vs_none_distinction() -> None:
    """Terminal formatting clearly distinguishes 'N/A' from '$0.00' and '0.00%'."""
    b_res = make_test_backtest_result(
        total_completed_trades=0,
        winning_trades=0,
        losing_trades=0,
        win_rate=None,
        profit_factor=None,
        benchmark_return_pct=None,
        trades=(),
        equity_curve=(10_000.0,),
    )
    report = build_performance_report(b_res)
    output = format_performance_report(report)

    # Unavailable metrics show N/A
    assert "Win Rate:           N/A" in output
    assert "Profit Factor:      N/A" in output
    assert "Payoff Ratio:       N/A" in output
    assert "Buy & Hold Return:  N/A" in output
    assert "Avg Trade Return:   N/A" in output

    # Zero metrics show explicit numbers
    assert "Gross Profit:       $0.00" in output
    assert "Gross Loss:         $0.00" in output
    assert "Max Drawdown:       0.00%" in output


def test_terminal_formatting_with_signal_quality() -> None:
    """Terminal formatting includes SIGNAL QUALITY EVALUATION section when present."""
    b_res = make_test_backtest_result(start_time=1_000, end_time=5_000)
    c1 = make_test_candle(open_time=1_000, close_time=1_999, close_price=100.0)
    c2 = make_test_candle(open_time=2_000, close_time=2_999, close_price=103.0, high_price=105.0, low_price=98.0)
    sig = TradingSignal(
        signal="BUY",
        symbol="BTCUSDT",
        timeframe="1h",
        timestamp=1_999,
        rationale="Quality Test",
        indicators=MappingProxyType({}),
    )
    ev = evaluate_signal(sig, [c1, c2], horizons=[1])
    report = build_performance_report(b_res, signal_evaluations=[ev])

    output = format_performance_report(report)
    assert "SIGNAL QUALITY EVALUATION:" in output
    assert "Signals Evaluated:  1" in output
    assert "[BUY]" in output
    assert "Horizon 1b:" in output
    assert "Return=+3.00%" in output
    assert "Complete: 1/1" in output


def test_terminal_formatting_rejects_invalid_type() -> None:
    """format_performance_report rejects non-PerformanceReport."""
    with pytest.raises(ValidationError, match="report must be PerformanceReport instance"):
        format_performance_report("not_a_report")  # type: ignore


# ==============================================================================
# 6. Package Exports Compatibility
# ==============================================================================

def test_package_exports() -> None:
    """Verify performance report symbols are exported from src top-level package."""
    import src

    assert hasattr(src, "PerformanceReport")
    assert hasattr(src, "build_performance_report")
    assert hasattr(src, "format_performance_report")
    assert hasattr(src, "format_performance_report_json")

    assert "PerformanceReport" in src.__all__
    assert "build_performance_report" in src.__all__
    assert "format_performance_report" in src.__all__
    assert "format_performance_report_json" in src.__all__


# ==============================================================================
# 7. Additional Edge Case & Branch Coverage Tests
# ==============================================================================

def test_terminal_formatting_with_incomplete_horizons() -> None:
    """Terminal formatting shows Incomplete when horizon has 0 completed evaluations."""
    from src.signal_evaluation import HorizonSummary

    summary = SignalQualitySummary(
        total_signals_evaluated=1,
        horizons=(10,),
        summaries=MappingProxyType({
            ("BUY", 10): HorizonSummary(
                signal_type="BUY",
                horizon_bars=10,
                total_evaluations=1,
                completed_evaluations=0,
                incomplete_evaluations=1,
                mean_price_return_pct=None,
                positive_return_ratio=None,
                negative_return_ratio=None,
                mean_favorable_excursion_pct=None,
                mean_adverse_excursion_pct=None,
            )
        }),
    )
    b_res = make_test_backtest_result()
    report = build_performance_report(b_res, signal_quality=summary)
    output = format_performance_report(report)

    assert "Incomplete (0/1 completed)" in output


def test_terminal_formatting_with_empty_signal_quality() -> None:
    """Terminal formatting handles SignalQualitySummary with 0 evaluations."""
    summary = SignalQualitySummary(
        total_signals_evaluated=0,
        horizons=(),
        summaries=MappingProxyType({}),
    )
    b_res = make_test_backtest_result()
    report = build_performance_report(b_res, signal_quality=summary)
    output = format_performance_report(report)

    assert "Signals Evaluated:  0" in output
    assert "(No evaluations recorded)" in output


def test_terminal_formatting_with_hold_signals() -> None:
    """Terminal formatting renders N/A for MFE/MAE on HOLD signals without crashing."""
    from src.signal_evaluation import HorizonSummary

    summary = SignalQualitySummary(
        total_signals_evaluated=1,
        horizons=(3,),
        summaries=MappingProxyType({
            ("HOLD", 3): HorizonSummary(
                signal_type="HOLD",
                horizon_bars=3,
                total_evaluations=1,
                completed_evaluations=1,
                incomplete_evaluations=0,
                mean_price_return_pct=1.2,
                positive_return_ratio=1.0,
                negative_return_ratio=0.0,
                mean_favorable_excursion_pct=None,
                mean_adverse_excursion_pct=None,
            )
        }),
    )
    b_res = make_test_backtest_result()
    report = build_performance_report(b_res, signal_quality=summary)
    output = format_performance_report(report)

    assert "[HOLD]" in output
    assert "Return=+1.20%" in output
    assert "MFE=N/A" in output
    assert "MAE=N/A" in output


def test_build_performance_report_drawdown_fallback_for_empty_equity_curve() -> None:
    """When equity_curve is empty in BacktestResult, drawdown falls back to backtest_result.max_drawdown_pct."""
    b_res = make_test_backtest_result(
        max_drawdown_pct=4.5,
        trades=(),
        equity_curve=(),
        total_completed_trades=0,
        winning_trades=0,
        losing_trades=0,
        win_rate=None,
        profit_factor=None,
    )
    report = build_performance_report(b_res)
    assert report.max_drawdown_pct == 4.5


def test_performance_report_additional_invariants() -> None:
    """Additional invariant validation for negative values, non-integers, and bounds."""
    b_res = make_test_backtest_result()
    report = build_performance_report(b_res)
    d = report.to_dict()

    # Negative gross loss rejected
    with pytest.raises(ValidationError, match="gross_profit and gross_loss must be >= 0.0"):
        PerformanceReport(**dict(report.__dict__, gross_loss=-1.0))

    # Negative fees rejected
    with pytest.raises(ValidationError, match="total_fees and total_slippage_cost must be >= 0.0"):
        PerformanceReport(**dict(report.__dict__, total_fees=-5.0))

    # Negative slippage rejected
    with pytest.raises(ValidationError, match="total_fees and total_slippage_cost must be >= 0.0"):
        PerformanceReport(**dict(report.__dict__, total_slippage_cost=-1.0))

    # Benchmark end price non-positive rejected
    with pytest.raises(ValidationError, match="benchmark_end_price must be > 0.0"):
        PerformanceReport(**dict(report.__dict__, benchmark_end_price=0.0))

    # Boolean passed for integer field rejected
    with pytest.raises(ValidationError, match="total_bars must be non-negative int"):
        PerformanceReport(**dict(report.__dict__, total_bars=True))  # type: ignore

    # Boolean passed for start_time rejected
    with pytest.raises(ValidationError, match="start_time must be positive int"):
        PerformanceReport(**dict(report.__dict__, start_time=True))  # type: ignore


def test_format_performance_report_json_custom_indent() -> None:
    """Custom indent parameters produce expected valid JSON formatting."""
    b_res = make_test_backtest_result()
    report = build_performance_report(b_res)

    j0 = format_performance_report_json(report, indent=0)
    assert "\n" in j0
    parsed0 = json.loads(j0)
    assert parsed0["metadata"]["symbol"] == "BTCUSDT"

    j4 = format_performance_report_json(report, indent=4)
    assert "    " in j4
    parsed4 = json.loads(j4)
    assert parsed4["metadata"]["symbol"] == "BTCUSDT"
