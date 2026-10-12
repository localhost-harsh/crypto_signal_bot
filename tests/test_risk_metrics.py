"""Unit and Integration Tests for Milestone 11 Risk Metrics Foundation.

Tests RiskMetrics dataclass, calculate_risk_metrics, calculate_risk_metrics_from_backtest,
win rate, profit factor, maximum drawdown, average trade return, average win/loss,
payoff ratio, immutability, edge cases, and input validation.
"""

from __future__ import annotations

import math
from dataclasses import FrozenInstanceError
from types import MappingProxyType

import pytest

from src.backtest import BacktestResult, HypotheticalTrade
from src.market_data import ValidationError
from src.risk_metrics import (
    RiskMetrics,
    calculate_risk_metrics,
    calculate_risk_metrics_from_backtest,
)


# ==============================================================================
# Test Fixtures & Helpers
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
    """Helper factory generating valid HypotheticalTrade instances."""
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


# ==============================================================================
# Trade Metrics Tests (Win Rate, Profit Factor, Averages, Payoff)
# ==============================================================================

def test_empty_trades_and_empty_equity_curve() -> None:
    """Empty trades and empty equity curve produce safe neutral metrics."""
    metrics = calculate_risk_metrics()
    assert metrics.total_completed_trades == 0
    assert metrics.winning_trades == 0
    assert metrics.losing_trades == 0
    assert metrics.breakeven_trades == 0
    assert metrics.win_rate_pct is None
    assert metrics.profit_factor is None
    assert metrics.gross_profit == 0.0
    assert metrics.gross_loss == 0.0
    assert metrics.max_drawdown_pct == 0.0
    assert metrics.avg_trade_return_pct is None
    assert metrics.avg_trade_pnl is None
    assert metrics.avg_win_pnl is None
    assert metrics.avg_loss_pnl is None
    assert metrics.avg_win_return_pct is None
    assert metrics.avg_loss_return_pct is None
    assert metrics.payoff_ratio is None


def test_ordinary_mixed_winning_and_losing_trades() -> None:
    """Mixed set of winning and losing trades produces correct deterministic metrics."""
    t1 = make_test_trade(
        trade_id=1,
        entry_bar_index=10,
        exit_bar_index=15,
        entry_time=1_700_000_000_000,
        exit_time=1_700_018_000_000,
        net_pnl=200.0,
        return_pct=10.0,
    )
    t2 = make_test_trade(
        trade_id=2,
        entry_bar_index=20,
        exit_bar_index=25,
        entry_time=1_700_020_000_000,
        exit_time=1_700_038_000_000,
        net_pnl=-100.0,
        return_pct=-5.0,
    )
    t3 = make_test_trade(
        trade_id=3,
        entry_bar_index=30,
        exit_bar_index=35,
        entry_time=1_700_040_000_000,
        exit_time=1_700_058_000_000,
        net_pnl=100.0,
        return_pct=5.0,
    )
    metrics = calculate_risk_metrics([t1, t2, t3])

    assert metrics.total_completed_trades == 3
    assert metrics.winning_trades == 2
    assert metrics.losing_trades == 1
    assert metrics.breakeven_trades == 0
    # Win rate: 2 / 3 * 100
    assert metrics.win_rate_pct == pytest.approx(66.66666666666667)
    # Gross profit: 200 + 100 = 300, Gross loss: 100
    assert metrics.gross_profit == 300.0
    assert metrics.gross_loss == 100.0
    # Profit factor: 300 / 100 = 3.0
    assert metrics.profit_factor == 3.0
    # Avg trade return: (10.0 - 5.0 + 5.0) / 3 = 3.3333333333333335
    assert metrics.avg_trade_return_pct == pytest.approx(10.0 / 3.0)
    # Avg trade PnL: (200.0 - 100.0 + 100.0) / 3 = 66.66666666666667
    assert metrics.avg_trade_pnl == pytest.approx(200.0 / 3.0)
    # Avg win PnL: 300 / 2 = 150.0
    assert metrics.avg_win_pnl == 150.0
    # Avg loss PnL: -100.0
    assert metrics.avg_loss_pnl == -100.0
    # Avg win return pct: (10 + 5) / 2 = 7.5
    assert metrics.avg_win_return_pct == 7.5
    # Avg loss return pct: -5.0
    assert metrics.avg_loss_return_pct == -5.0
    # Payoff ratio: 150.0 / 100.0 = 1.5
    assert metrics.payoff_ratio == 1.5


def test_all_winning_trades() -> None:
    """All-winning trades set has 100% win rate and None profit factor (zero losses)."""
    t1 = make_test_trade(
        trade_id=1,
        entry_bar_index=1,
        entry_time=1_000,
        exit_time=2_000,
        net_pnl=150.0,
        return_pct=5.0,
    )
    t2 = make_test_trade(
        trade_id=2,
        entry_bar_index=2,
        entry_time=3_000,
        exit_time=4_000,
        net_pnl=250.0,
        return_pct=10.0,
    )
    metrics = calculate_risk_metrics([t1, t2])

    assert metrics.total_completed_trades == 2
    assert metrics.winning_trades == 2
    assert metrics.losing_trades == 0
    assert metrics.breakeven_trades == 0
    assert metrics.win_rate_pct == 100.0
    assert metrics.gross_profit == 400.0
    assert metrics.gross_loss == 0.0
    # Explicitly None to avoid infinity or division by zero
    assert metrics.profit_factor is None
    assert metrics.avg_win_pnl == 200.0
    assert metrics.avg_loss_pnl is None
    assert metrics.avg_win_return_pct == 7.5
    assert metrics.avg_loss_return_pct is None
    assert metrics.payoff_ratio is None


def test_all_losing_trades() -> None:
    """All-losing trades set has 0% win rate, 0.0 profit factor, and negative average loss."""
    t1 = make_test_trade(
        trade_id=1,
        entry_bar_index=1,
        entry_time=1_000,
        exit_time=2_000,
        net_pnl=-50.0,
        return_pct=-2.5,
    )
    t2 = make_test_trade(
        trade_id=2,
        entry_bar_index=2,
        entry_time=3_000,
        exit_time=4_000,
        net_pnl=-150.0,
        return_pct=-7.5,
    )
    metrics = calculate_risk_metrics([t1, t2])

    assert metrics.total_completed_trades == 2
    assert metrics.winning_trades == 0
    assert metrics.losing_trades == 2
    assert metrics.breakeven_trades == 0
    assert metrics.win_rate_pct == 0.0
    assert metrics.gross_profit == 0.0
    assert metrics.gross_loss == 200.0
    # Profit factor: 0.0 / 200.0 = 0.0
    assert metrics.profit_factor == 0.0
    assert metrics.avg_trade_return_pct == -5.0
    assert metrics.avg_trade_pnl == -100.0
    assert metrics.avg_win_pnl is None
    assert metrics.avg_loss_pnl == -100.0
    assert metrics.avg_win_return_pct is None
    assert metrics.avg_loss_return_pct == -5.0
    assert metrics.payoff_ratio is None


def test_breakeven_trades() -> None:
    """Trades with zero net PnL are counted as breakeven without entering win or loss buckets."""
    t1 = make_test_trade(
        trade_id=1,
        entry_bar_index=1,
        entry_time=1_000,
        exit_time=2_000,
        net_pnl=100.0,
        return_pct=5.0,
    )
    t2 = make_test_trade(
        trade_id=2,
        entry_bar_index=2,
        entry_time=3_000,
        exit_time=4_000,
        net_pnl=0.0,
        return_pct=0.0,
    )
    metrics = calculate_risk_metrics([t1, t2])

    assert metrics.total_completed_trades == 2
    assert metrics.winning_trades == 1
    assert metrics.losing_trades == 0
    assert metrics.breakeven_trades == 1
    assert metrics.win_rate_pct == 50.0
    assert metrics.gross_profit == 100.0
    assert metrics.gross_loss == 0.0
    assert metrics.profit_factor is None
    assert metrics.avg_trade_return_pct == 2.5
    assert metrics.avg_trade_pnl == 50.0
    assert metrics.avg_win_pnl == 100.0
    assert metrics.avg_loss_pnl is None
    assert metrics.payoff_ratio is None


def test_all_breakeven_trades() -> None:
    """When all trades have net PnL == 0, win rate is 0%, profit factor is None."""
    t1 = make_test_trade(
        trade_id=1,
        entry_bar_index=1,
        entry_time=1_000,
        exit_time=2_000,
        net_pnl=0.0,
        return_pct=0.0,
    )
    metrics = calculate_risk_metrics([t1])

    assert metrics.total_completed_trades == 1
    assert metrics.winning_trades == 0
    assert metrics.losing_trades == 0
    assert metrics.breakeven_trades == 1
    assert metrics.win_rate_pct == 0.0
    assert metrics.gross_profit == 0.0
    assert metrics.gross_loss == 0.0
    assert metrics.profit_factor is None
    assert metrics.avg_trade_pnl == 0.0
    assert metrics.avg_trade_return_pct == 0.0
    assert metrics.avg_win_pnl is None
    assert metrics.avg_loss_pnl is None
    assert metrics.payoff_ratio is None


# ==============================================================================
# Maximum Drawdown Tests
# ==============================================================================

def test_drawdown_peak_trough_recovery() -> None:
    """Drawdown tracks chronological peak, calculates percentage decline, and handles recovery."""
    # Peak at 120, trough at 90 -> dd = (120 - 90) / 120 * 100 = 25%
    # Then rises to 150 (new peak), trough at 105 -> dd = (150 - 105) / 150 * 100 = 30%
    curve = [100.0, 120.0, 90.0, 110.0, 150.0, 105.0, 140.0]
    metrics = calculate_risk_metrics(equity_curve=curve, initial_capital=100.0)
    assert metrics.max_drawdown_pct == pytest.approx(30.0)


def test_drawdown_immediate_drop_from_initial_capital() -> None:
    """Initial decline below initial capital is captured properly in drawdown."""
    curve = [9_000.0, 8_500.0, 9_500.0]
    metrics = calculate_risk_metrics(equity_curve=curve, initial_capital=10_000.0)
    # Peak starts at 10,000; trough is 8,500 -> dd = 15%
    assert metrics.max_drawdown_pct == pytest.approx(15.0)


def test_drawdown_without_initial_capital() -> None:
    """When initial_capital is None, peak begins at equity_curve[0]."""
    curve = [100.0, 80.0, 110.0]
    metrics = calculate_risk_metrics(equity_curve=curve)
    # Peak at 100.0, trough at 80.0 -> dd = 20%
    assert metrics.max_drawdown_pct == pytest.approx(20.0)


def test_drawdown_monotonically_increasing_is_zero() -> None:
    """Monotonically increasing equity curve yields exactly 0.0% max drawdown."""
    curve = [100.0, 110.0, 120.0, 130.0]
    metrics = calculate_risk_metrics(equity_curve=curve, initial_capital=100.0)
    assert metrics.max_drawdown_pct == 0.0


def test_drawdown_flat_equity_is_zero() -> None:
    """Completely flat equity curve yields exactly 0.0% max drawdown."""
    curve = [100.0, 100.0, 100.0]
    metrics = calculate_risk_metrics(equity_curve=curve, initial_capital=100.0)
    assert metrics.max_drawdown_pct == 0.0


def test_drawdown_monotonically_decreasing() -> None:
    """Monotonically declining equity curve computes peak-to-final decline."""
    curve = [100.0, 80.0, 50.0]
    metrics = calculate_risk_metrics(equity_curve=curve, initial_capital=100.0)
    assert metrics.max_drawdown_pct == pytest.approx(50.0)


def test_drawdown_non_positive_equity_curve() -> None:
    """Equity curve with zero or negative peaks yields 0.0% without division error."""
    curve = [0.0, -10.0, -20.0]
    metrics = calculate_risk_metrics(equity_curve=curve)
    assert metrics.max_drawdown_pct == 0.0


def test_drawdown_recovers_to_positive_after_negative() -> None:
    """Equity curve transitioning from non-positive to positive computes drawdown from positive peak."""
    curve = [0.0, 100.0, 50.0]
    metrics = calculate_risk_metrics(equity_curve=curve)
    assert metrics.max_drawdown_pct == pytest.approx(50.0)


# ==============================================================================
# Validation & Error Handling Tests
# ==============================================================================

def test_validation_trades_not_iterable() -> None:
    """Non-iterable trades argument raises ValidationError."""
    with pytest.raises(ValidationError, match="trades must be an iterable"):
        calculate_risk_metrics(trades=123)  # type: ignore[arg-type]


def test_validation_trades_string_rejected() -> None:
    """String passed as trades raises ValidationError."""
    with pytest.raises(ValidationError, match="trades must be an iterable"):
        calculate_risk_metrics(trades="invalid")  # type: ignore[arg-type]


def test_validation_trade_element_not_hypothetical_trade() -> None:
    """Non-HypotheticalTrade element inside trades raises ValidationError."""
    with pytest.raises(ValidationError, match="trades elements must be HypotheticalTrade"):
        calculate_risk_metrics(trades=["not_a_trade"])  # type: ignore[list-item]


def test_validation_trades_out_of_chronological_order_time() -> None:
    """Trades out of chronological order by entry_time raise ValidationError."""
    t1 = make_test_trade(trade_id=1, entry_bar_index=1, entry_time=2_000, exit_time=3_000)
    t2 = make_test_trade(trade_id=2, entry_bar_index=2, entry_time=1_000, exit_time=4_000)
    with pytest.raises(ValidationError, match="non-decreasing chronological order by entry_time"):
        calculate_risk_metrics(trades=[t1, t2])


def test_validation_trades_out_of_chronological_order_bar_index() -> None:
    """Trades out of order by entry_bar_index raise ValidationError."""
    t1 = make_test_trade(trade_id=1, entry_bar_index=10, entry_time=1_000, exit_time=2_000)
    t2 = make_test_trade(trade_id=2, entry_bar_index=5, entry_time=1_000, exit_time=3_000)
    with pytest.raises(ValidationError, match="non-decreasing order by entry_bar_index"):
        calculate_risk_metrics(trades=[t1, t2])


def test_validation_equity_curve_not_iterable() -> None:
    """Non-iterable equity_curve raises ValidationError."""
    with pytest.raises(ValidationError, match="equity_curve must be an iterable"):
        calculate_risk_metrics(equity_curve=123.0)  # type: ignore[arg-type]


def test_validation_equity_curve_string_rejected() -> None:
    """String passed as equity_curve raises ValidationError."""
    with pytest.raises(ValidationError, match="equity_curve must be an iterable"):
        calculate_risk_metrics(equity_curve="100.0,200.0")  # type: ignore[arg-type]


def test_validation_equity_curve_non_numeric_element() -> None:
    """Non-numeric element in equity_curve raises ValidationError."""
    with pytest.raises(ValidationError, match="equity_curve elements must be numeric"):
        calculate_risk_metrics(equity_curve=[100.0, "bad", 120.0])  # type: ignore[list-item]


def test_validation_equity_curve_boolean_element() -> None:
    """Boolean element in equity_curve raises ValidationError."""
    with pytest.raises(ValidationError, match="equity_curve elements must be numeric"):
        calculate_risk_metrics(equity_curve=[100.0, True, 120.0])  # type: ignore[list-item]


def test_validation_equity_curve_nan_element() -> None:
    """NaN in equity_curve raises ValidationError."""
    with pytest.raises(ValidationError, match="equity_curve elements must be finite"):
        calculate_risk_metrics(equity_curve=[100.0, float("nan")])


def test_validation_equity_curve_inf_element() -> None:
    """Infinite element in equity_curve raises ValidationError."""
    with pytest.raises(ValidationError, match="equity_curve elements must be finite"):
        calculate_risk_metrics(equity_curve=[100.0, float("inf")])


def test_validation_initial_capital_boolean() -> None:
    """Boolean initial_capital raises ValidationError."""
    with pytest.raises(ValidationError, match="initial_capital must be numeric"):
        calculate_risk_metrics(initial_capital=True)  # type: ignore[arg-type]


def test_validation_initial_capital_non_numeric() -> None:
    """String initial_capital raises ValidationError."""
    with pytest.raises(ValidationError, match="initial_capital must be numeric"):
        calculate_risk_metrics(initial_capital="10000")  # type: ignore[arg-type]


def test_validation_initial_capital_zero_or_negative() -> None:
    """Zero or negative initial_capital raises ValidationError."""
    with pytest.raises(ValidationError, match="initial_capital must be positive"):
        calculate_risk_metrics(initial_capital=0.0)
    with pytest.raises(ValidationError, match="initial_capital must be positive"):
        calculate_risk_metrics(initial_capital=-500.0)


def test_validation_initial_capital_non_finite() -> None:
    """NaN or Inf initial_capital raises ValidationError."""
    with pytest.raises(ValidationError, match="initial_capital must be positive and finite"):
        calculate_risk_metrics(initial_capital=float("nan"))
    with pytest.raises(ValidationError, match="initial_capital must be positive and finite"):
        calculate_risk_metrics(initial_capital=float("inf"))


# ==============================================================================
# RiskMetrics Dataclass Validation & Immutability Tests
# ==============================================================================

def test_risk_metrics_immutability() -> None:
    """RiskMetrics is frozen and raises FrozenInstanceError on attribute mutation."""
    metrics = calculate_risk_metrics()
    with pytest.raises(FrozenInstanceError):
        metrics.total_completed_trades = 10  # type: ignore[misc]
    with pytest.raises(FrozenInstanceError):
        metrics.win_rate_pct = 50.0  # type: ignore[misc]


def test_risk_metrics_post_init_validation() -> None:
    """Direct instantiation of RiskMetrics strictly validates all invariant rules."""
    # Negative count
    with pytest.raises(ValidationError, match="total_completed_trades must be non-negative int"):
        RiskMetrics(
            total_completed_trades=-1,
            winning_trades=0,
            losing_trades=0,
            breakeven_trades=0,
            win_rate_pct=None,
            profit_factor=None,
            gross_profit=0.0,
            gross_loss=0.0,
            max_drawdown_pct=0.0,
            avg_trade_return_pct=None,
            avg_trade_pnl=None,
            avg_win_pnl=None,
            avg_loss_pnl=None,
            avg_win_return_pct=None,
            avg_loss_return_pct=None,
            payoff_ratio=None,
        )

    # Count sum mismatch
    with pytest.raises(ValidationError, match="total_completed_trades .* must equal sum"):
        RiskMetrics(
            total_completed_trades=5,
            winning_trades=2,
            losing_trades=2,
            breakeven_trades=0,  # 2 + 2 != 5
            win_rate_pct=None,
            profit_factor=None,
            gross_profit=0.0,
            gross_loss=0.0,
            max_drawdown_pct=0.0,
            avg_trade_return_pct=None,
            avg_trade_pnl=None,
            avg_win_pnl=None,
            avg_loss_pnl=None,
            avg_win_return_pct=None,
            avg_loss_return_pct=None,
            payoff_ratio=None,
        )

    # Negative drawdown
    with pytest.raises(ValidationError, match="max_drawdown_pct must be non-negative"):
        RiskMetrics(
            total_completed_trades=0,
            winning_trades=0,
            losing_trades=0,
            breakeven_trades=0,
            win_rate_pct=None,
            profit_factor=None,
            gross_profit=0.0,
            gross_loss=0.0,
            max_drawdown_pct=-1.0,
            avg_trade_return_pct=None,
            avg_trade_pnl=None,
            avg_win_pnl=None,
            avg_loss_pnl=None,
            avg_win_return_pct=None,
            avg_loss_return_pct=None,
            payoff_ratio=None,
        )

    # Win rate > 100
    with pytest.raises(ValidationError, match="win_rate_pct must be between 0.0 and 100.0"):
        RiskMetrics(
            total_completed_trades=1,
            winning_trades=1,
            losing_trades=0,
            breakeven_trades=0,
            win_rate_pct=105.0,
            profit_factor=None,
            gross_profit=10.0,
            gross_loss=0.0,
            max_drawdown_pct=0.0,
            avg_trade_return_pct=None,
            avg_trade_pnl=None,
            avg_win_pnl=10.0,
            avg_loss_pnl=None,
            avg_win_return_pct=None,
            avg_loss_return_pct=None,
            payoff_ratio=None,
        )

    # Positive avg_loss_pnl
    with pytest.raises(ValidationError, match="avg_loss_pnl must be strictly negative"):
        RiskMetrics(
            total_completed_trades=1,
            winning_trades=0,
            losing_trades=1,
            breakeven_trades=0,
            win_rate_pct=0.0,
            profit_factor=0.0,
            gross_profit=0.0,
            gross_loss=10.0,
            max_drawdown_pct=0.0,
            avg_trade_return_pct=None,
            avg_trade_pnl=None,
            avg_win_pnl=None,
            avg_loss_pnl=5.0,  # Invalid: loss must be negative
            avg_win_return_pct=None,
            avg_loss_return_pct=None,
            payoff_ratio=None,
        )


def test_risk_metrics_to_dict() -> None:
    """to_dict returns a complete and correctly keyed dictionary."""
    t = make_test_trade(trade_id=1, net_pnl=100.0, return_pct=5.0)
    metrics = calculate_risk_metrics([t], equity_curve=[100.0, 110.0], initial_capital=100.0)
    d = metrics.to_dict()
    assert isinstance(d, dict)
    assert d["total_completed_trades"] == 1
    assert d["winning_trades"] == 1
    assert d["losing_trades"] == 0
    assert d["breakeven_trades"] == 0
    assert d["win_rate_pct"] == 100.0
    assert d["profit_factor"] is None
    assert d["gross_profit"] == 100.0
    assert d["gross_loss"] == 0.0
    assert d["max_drawdown_pct"] == 0.0
    assert d["avg_trade_return_pct"] == 5.0
    assert d["avg_trade_pnl"] == 100.0
    assert d["avg_win_pnl"] == 100.0
    assert d["avg_loss_pnl"] is None
    assert d["payoff_ratio"] is None


# ==============================================================================
# BacktestResult Integration Tests
# ==============================================================================

def test_calculate_risk_metrics_from_backtest_integration() -> None:
    """calculate_risk_metrics_from_backtest correctly extracts data from a BacktestResult."""
    t1 = make_test_trade(
        trade_id=1,
        entry_bar_index=1,
        entry_time=1_000,
        exit_time=2_000,
        net_pnl=120.0,
        return_pct=6.0,
    )
    t2 = make_test_trade(
        trade_id=2,
        entry_bar_index=3,
        entry_time=3_000,
        exit_time=4_000,
        net_pnl=-40.0,
        return_pct=-2.0,
    )
    b_res = BacktestResult(
        symbol="BTCUSDT",
        timeframe="1h",
        start_time=1_000,
        end_time=5_000,
        total_bars=10,
        evaluated_bars=8,
        warmup_bars=2,
        signal_counts=MappingProxyType({"BUY": 2, "SELL": 2, "HOLD": 4}),
        total_completed_trades=2,
        winning_trades=1,
        losing_trades=1,
        win_rate=50.0,
        profit_factor=3.0,
        initial_capital=10_000.0,
        final_capital=10_080.0,
        total_net_pnl=80.0,
        total_return_pct=0.8,
        max_drawdown_pct=0.4,
        benchmark_return_pct=1.0,
        benchmark_start_price=100.0,
        benchmark_end_price=101.0,
        benchmark_start_time=1_000,
        benchmark_end_time=5_000,
        total_fees=2.0,
        total_slippage_cost=1.0,
        trades=(t1, t2),
        equity_curve=(10_000.0, 10_120.0, 10_080.0),
    )

    metrics = calculate_risk_metrics_from_backtest(b_res)
    assert metrics.total_completed_trades == 2
    assert metrics.winning_trades == 1
    assert metrics.losing_trades == 1
    assert metrics.breakeven_trades == 0
    assert metrics.win_rate_pct == 50.0
    assert metrics.profit_factor == 3.0
    assert metrics.gross_profit == 120.0
    assert metrics.gross_loss == 40.0
    assert metrics.avg_trade_pnl == 40.0
    assert metrics.avg_trade_return_pct == 2.0
    assert metrics.avg_win_pnl == 120.0
    assert metrics.avg_loss_pnl == -40.0
    assert metrics.payoff_ratio == 3.0


def test_calculate_risk_metrics_from_backtest_invalid_type() -> None:
    """Non-BacktestResult instance passed raises ValidationError."""
    with pytest.raises(ValidationError, match="result must be an instance of BacktestResult"):
        calculate_risk_metrics_from_backtest("invalid_result")  # type: ignore[arg-type]
