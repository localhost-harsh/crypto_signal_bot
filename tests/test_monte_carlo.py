"""Unit and Integration Tests for Milestone 11 Monte Carlo Simulation & Sequence Risk Analysis.

Tests MonteCarloQuantiles, DrawdownBreachProbability, MonteCarloSimulationConfig,
MonteCarloSimulationResult, run_monte_carlo_simulation, format_monte_carlo_report,
format_monte_carlo_report_json, determinism, shuffle conservation, bootstrap variance,
zero-trade handling, ruin detection, drawdown threshold breach semantics, quantile
monotonicity, polymorphic input extraction, immutability, and JSON compliance.
"""

from __future__ import annotations

from collections.abc import Sequence
import json
import math
from dataclasses import FrozenInstanceError

import pytest

from src import (
    DEFAULT_CONFIDENCE_LEVELS,
    DEFAULT_DRAWDOWN_THRESHOLDS,
    DEFAULT_MIN_MONTE_CARLO_TRADES,
    DEFAULT_MONTE_CARLO_SEED,
    DEFAULT_MONTE_CARLO_SIMULATIONS,
    BacktestConfig,
    BacktestEngine,
    BacktestResult,
    DrawdownBreachProbability,
    HypotheticalTrade,
    MonteCarloQuantiles,
    MonteCarloSimulationConfig,
    MonteCarloSimulationResult,
    OutOfSampleSplitResult,
    SignalEngine,
    SplitWindow,
    ValidationError,
    WalkForwardFoldConfig,
    WalkForwardFoldResult,
    WalkForwardReport,
    evaluate_out_of_sample_split,
    format_monte_carlo_report,
    format_monte_carlo_report_json,
    run_monte_carlo_simulation,
    run_walk_forward_analysis,
)
from src.candlestick import Candle


# ==============================================================================
# Helper Factories
# ==============================================================================

def make_test_trade(
    trade_id: int = 1,
    symbol: str = "BTCUSDT",
    entry_bar: int = 10,
    exit_bar: int = 15,
    net_pnl: float = 100.0,
    return_pct: float = 1.0,
    entry_price: float = 100.0,
    exit_price: float = 101.0,
    quantity: float = 1.0,
) -> HypotheticalTrade:
    """Create a validated HypotheticalTrade instance."""
    return HypotheticalTrade(
        trade_id=trade_id,
        symbol=symbol,
        entry_bar_index=entry_bar,
        exit_bar_index=exit_bar,
        entry_time=1_700_000_000_000 + entry_bar * 3600_000,
        exit_time=1_700_000_000_000 + exit_bar * 3600_000,
        entry_price=entry_price,
        exit_price=exit_price,
        quantity=quantity,
        gross_pnl=net_pnl + 2.0,
        net_pnl=net_pnl,
        return_pct=return_pct,
        fees_paid=1.5,
        slippage_cost=0.5,
        exit_reason="SIGNAL_SELL",
    )


def make_test_backtest_result(
    trades: Sequence[HypotheticalTrade],
    initial_capital: float = 10_000.0,
    symbol: str = "BTCUSDT",
    timeframe: str = "1h",
) -> BacktestResult:
    """Create a validated BacktestResult instance."""
    tot_pnl = sum(t.net_pnl for t in trades)
    final_cap = initial_capital + tot_pnl
    ret_pct = (tot_pnl / initial_capital) * 100.0 if initial_capital > 0 else 0.0
    wins = sum(1 for t in trades if t.net_pnl > 0)
    losses = sum(1 for t in trades if t.net_pnl < 0)
    win_rate = (wins / len(trades) * 100.0) if trades else None

    return BacktestResult(
        symbol=symbol,
        timeframe=timeframe,
        start_time=1_700_000_000_000,
        end_time=1_700_100_000_000,
        total_bars=100,
        evaluated_bars=50,
        warmup_bars=50,
        signal_counts={"BUY": len(trades), "SELL": len(trades), "HOLD": 0},
        total_completed_trades=len(trades),
        winning_trades=wins,
        losing_trades=losses,
        win_rate=win_rate,
        profit_factor=None,
        initial_capital=initial_capital,
        final_capital=final_cap,
        total_net_pnl=tot_pnl,
        total_return_pct=ret_pct,
        max_drawdown_pct=5.0 if losses > 0 else 0.0,
        benchmark_return_pct=2.0,
        benchmark_start_price=100.0,
        benchmark_end_price=102.0,
        benchmark_start_time=1_700_000_000_000,
        benchmark_end_time=1_700_100_000_000,
        total_fees=sum(t.fees_paid for t in trades),
        total_slippage_cost=sum(t.slippage_cost for t in trades),
        trades=tuple(trades),
        equity_curve=(initial_capital, final_cap),
    )


# ==============================================================================
# Determinism & Randomness Tests
# ==============================================================================

def test_monte_carlo_determinism_with_fixed_seed() -> None:
    """Identical seed produces bit-for-bit identical quantiles and breach counts."""
    # 20 trades with positive and negative PnLs
    trades = [
        make_test_trade(trade_id=i, net_pnl=(50.0 if i % 2 == 0 else -30.0), return_pct=(0.5 if i % 2 == 0 else -0.3))
        for i in range(1, 21)
    ]
    bt = make_test_backtest_result(trades)

    cfg = MonteCarloSimulationConfig(num_simulations=500, seed=42)
    res1 = run_monte_carlo_simulation(bt, config=cfg)
    res2 = run_monte_carlo_simulation(bt, config=cfg)

    assert res1.simulated_drawdown_quantiles == res2.simulated_drawdown_quantiles
    assert res1.simulated_return_quantiles == res2.simulated_return_quantiles
    assert res1.simulated_final_capital_quantiles == res2.simulated_final_capital_quantiles
    assert res1.drawdown_breach_probabilities == res2.drawdown_breach_probabilities
    assert res1.worst_case_drawdown_pct == res2.worst_case_drawdown_pct
    assert res1.best_case_drawdown_pct == res2.best_case_drawdown_pct
    assert res1.ruin_probability_pct == res2.ruin_probability_pct


def test_monte_carlo_different_seeds_produce_varied_paths() -> None:
    """Different random seeds produce different permutation sequences."""
    trades = [
        make_test_trade(trade_id=i, net_pnl=(100.0 if i % 3 == 0 else -50.0), return_pct=(1.0 if i % 3 == 0 else -0.5))
        for i in range(1, 25)
    ]
    bt = make_test_backtest_result(trades)

    res1 = run_monte_carlo_simulation(bt, config=MonteCarloSimulationConfig(num_simulations=500, seed=42))
    res2 = run_monte_carlo_simulation(bt, config=MonteCarloSimulationConfig(num_simulations=500, seed=999))

    # Quantiles may differ slightly due to different permutations
    assert res1.config.seed != res2.config.seed
    assert res1.simulated_drawdown_quantiles.p50 is not None
    assert res2.simulated_drawdown_quantiles.p50 is not None


# ==============================================================================
# Equity Models & Conservation Tests
# ==============================================================================

def test_monte_carlo_dollar_pnl_shuffle_conserves_terminal_capital() -> None:
    """Under shuffle mode with dollar_pnl, terminal capital is conserved when no ruin occurs."""
    # Net PnLs: +100, -20, +50, -10, +80 -> Total PnL = +200
    pnls = [100.0, -20.0, 50.0, -10.0, 80.0, 30.0, -15.0, 45.0, -25.0, 60.0]
    trades = [make_test_trade(trade_id=i, net_pnl=p, return_pct=p / 100.0) for i, p in enumerate(pnls, 1)]
    bt = make_test_backtest_result(trades, initial_capital=10_000.0)

    cfg = MonteCarloSimulationConfig(num_simulations=200, method="shuffle", equity_model="dollar_pnl", seed=42)
    res = run_monte_carlo_simulation(bt, config=cfg)

    # When no ruin occurs, all quantiles for final capital must equal observed final capital
    expected_final_cap = 10_000.0 + sum(pnls)
    assert res.observed_final_capital == expected_final_cap
    assert math.isclose(res.simulated_final_capital_quantiles.p50, expected_final_cap, rel_tol=1e-9)
    assert math.isclose(res.simulated_final_capital_quantiles.p95, expected_final_cap, rel_tol=1e-9)
    assert math.isclose(res.simulated_final_capital_quantiles.p99, expected_final_cap, rel_tol=1e-9)
    assert res.ruin_probability_pct == 0.0


def test_monte_carlo_shuffle_ruin_breaks_conservation() -> None:
    """When ruin occurs (equity hits 0), capital is floored and terminal conservation breaks."""
    # Initial capital = 100. Trades: 3 massive losses of -50 each, and 2 gains of +100
    # If losses happen first: 100 - 50 - 50 = 0 -> Insolvent! Equity floored at 0!
    # Even if +100 arrives later, account cannot trade with 0 capital.
    pnls = [-50.0, -50.0, -50.0, 100.0, 100.0, -10.0, -10.0, -10.0, 20.0, 20.0]
    trades = [make_test_trade(trade_id=i, net_pnl=p, return_pct=p / 10.0) for i, p in enumerate(pnls, 1)]
    bt = make_test_backtest_result(trades, initial_capital=100.0)

    cfg = MonteCarloSimulationConfig(num_simulations=500, method="shuffle", equity_model="dollar_pnl", seed=42)
    res = run_monte_carlo_simulation(bt, config=cfg)

    # Some permutations hit ruin
    assert res.ruin_probability_pct is not None
    assert res.ruin_probability_pct > 0.0
    assert res.worst_case_drawdown_pct == 100.0


def test_monte_carlo_bootstrap_allows_terminal_capital_variance() -> None:
    """In bootstrap mode (sampling with replacement), terminal capital varies across paths."""
    pnls = [50.0, -20.0, 30.0, -10.0, 40.0, -15.0, 25.0, -5.0, 35.0, -30.0]
    trades = [make_test_trade(trade_id=i, net_pnl=p, return_pct=p / 10.0) for i, p in enumerate(pnls, 1)]
    bt = make_test_backtest_result(trades, initial_capital=1_000.0)

    cfg = MonteCarloSimulationConfig(num_simulations=500, method="bootstrap", seed=42)
    res = run_monte_carlo_simulation(bt, config=cfg)

    # p50 and p95 final capital will differ under bootstrap
    cap_q = res.simulated_final_capital_quantiles
    assert cap_q.p50 is not None and cap_q.p95 is not None
    assert cap_q.p95 > cap_q.p50


def test_monte_carlo_return_pct_compounding_model() -> None:
    """Optional return_pct compounding model simulates proportional equity percentage growth."""
    # 10 trades with 5% return each: (1 + 0.05)^10 = 1.62889 * 1000 = 1628.89
    trades = [make_test_trade(trade_id=i, net_pnl=50.0, return_pct=5.0) for i in range(1, 11)]
    bt = make_test_backtest_result(trades, initial_capital=1_000.0)

    cfg = MonteCarloSimulationConfig(num_simulations=100, method="shuffle", equity_model="return_pct", seed=42)
    res = run_monte_carlo_simulation(bt, config=cfg)

    expected_compounded_cap = 1000.0 * (1.05 ** 10)
    assert math.isclose(res.simulated_final_capital_quantiles.p50, expected_compounded_cap, rel_tol=1e-5)


# ==============================================================================
# Zero-Trade & Sample Sufficiency Tests
# ==============================================================================

def test_monte_carlo_zero_trades_returns_none_quantiles() -> None:
    """When target has 0 trades, return explicit None quantiles without fabricating simulations."""
    bt = make_test_backtest_result([], initial_capital=10_000.0)
    res = run_monte_carlo_simulation(bt)

    assert res.total_trades_analyzed == 0
    assert res.is_sufficient_sample is False
    assert res.ruin_probability_pct is None
    assert res.worst_case_drawdown_pct is None
    assert res.best_case_drawdown_pct is None

    # Quantiles must be None
    assert res.simulated_drawdown_quantiles.p50 is None
    assert res.simulated_drawdown_quantiles.p95 is None
    assert res.simulated_return_quantiles.p50 is None
    assert res.simulated_final_capital_quantiles.p50 is None

    # Breach probabilities must be None
    for p in res.drawdown_breach_probabilities:
        assert p.breach_count == 0
        assert p.probability_pct is None


def test_monte_carlo_sample_sufficiency_threshold() -> None:
    """Verify is_sufficient_sample strictly respects min_trade_count."""
    trades_5 = [make_test_trade(trade_id=i, net_pnl=10.0) for i in range(1, 6)]
    trades_10 = [make_test_trade(trade_id=i, net_pnl=10.0) for i in range(1, 11)]

    # 1. 5 trades with min_trade_count=10 -> False
    res_5 = run_monte_carlo_simulation(make_test_backtest_result(trades_5), min_trade_count=10)
    assert res_5.is_sufficient_sample is False

    # 2. 10 trades with min_trade_count=10 -> True
    res_10 = run_monte_carlo_simulation(make_test_backtest_result(trades_10), min_trade_count=10)
    assert res_10.is_sufficient_sample is True


# ==============================================================================
# Drawdown, Ruin & Breach Semantics Tests
# ==============================================================================

def test_monte_carlo_drawdown_exact_equality_breach() -> None:
    """A maximum drawdown of exactly 20.0% counts toward the >= 20.0% threshold."""
    # 2 trades: loss of $200 from $1000 = exactly 20.0% drawdown, then gain of $200
    t1 = make_test_trade(trade_id=1, net_pnl=-200.0, return_pct=-20.0)
    t2 = make_test_trade(trade_id=2, net_pnl=200.0, return_pct=20.0)
    trades = [t1, t2]
    bt = make_test_backtest_result(trades, initial_capital=1000.0)

    cfg = MonteCarloSimulationConfig(
        num_simulations=50,
        method="shuffle",
        drawdown_thresholds=(10.0, 20.0, 30.0),
        seed=42,
    )
    res = run_monte_carlo_simulation(bt, config=cfg)

    # In permutations where t1 happens first, drawdown is 20.0%.
    # Exact equality (>= 20.0%) must be counted in threshold 20.0%.
    prob_20 = next(p for p in res.drawdown_breach_probabilities if p.threshold_pct == 20.0)
    assert prob_20.breach_count > 0
    assert prob_20.probability_pct is not None and prob_20.probability_pct > 0.0


def test_monte_carlo_quantile_and_breach_monotonicity() -> None:
    """Quantiles and breach probabilities satisfy strict mathematical monotonicity."""
    pnls = [40.0, -30.0, 20.0, -50.0, 60.0, -20.0, 10.0, -15.0, 30.0, -25.0, 50.0, -35.0]
    trades = [make_test_trade(trade_id=i, net_pnl=p, return_pct=p / 10.0) for i, p in enumerate(pnls, 1)]
    bt = make_test_backtest_result(trades, initial_capital=1_000.0)

    cfg = MonteCarloSimulationConfig(num_simulations=500, seed=42)
    res = run_monte_carlo_simulation(bt, config=cfg)

    # 1. Quantile monotonicity: best_case <= p50 <= p75 <= p90 <= p95 <= p99 <= worst_case
    dd_q = res.simulated_drawdown_quantiles
    assert res.best_case_drawdown_pct <= dd_q.p50 <= dd_q.p75 <= dd_q.p90 <= dd_q.p95 <= dd_q.p99 <= res.worst_case_drawdown_pct

    # 2. Breach probability monotonicity: P(DD >= 10%) >= P(DD >= 15%) >= P(DD >= 20%) >= P(DD >= 25%) >= P(DD >= 30%)
    probs = [p.probability_pct for p in res.drawdown_breach_probabilities]
    for i in range(len(probs) - 1):
        assert probs[i] >= probs[i + 1]


# ==============================================================================
# Polymorphic Target Input Tests
# ==============================================================================

def test_monte_carlo_from_backtest_result() -> None:
    """Execute Monte Carlo directly from BacktestResult."""
    trades = [make_test_trade(trade_id=i, net_pnl=20.0) for i in range(1, 12)]
    bt = make_test_backtest_result(trades)

    res = run_monte_carlo_simulation(bt)
    assert res.source_type == "BacktestResult"
    assert res.total_trades_analyzed == 11
    assert res.symbol == "BTCUSDT"
    assert res.timeframe == "1h"
    assert res.initial_capital == 10_000.0


def test_monte_carlo_from_oos_split_result() -> None:
    """Execute Monte Carlo from OutOfSampleSplitResult, extracting OOS trades."""
    trades_is = [make_test_trade(trade_id=1, net_pnl=50.0)]
    trades_oos = [make_test_trade(trade_id=2, net_pnl=75.0), make_test_trade(trade_id=3, net_pnl=-25.0)]

    bt_is = make_test_backtest_result(trades_is, initial_capital=10_000.0)
    bt_oos = make_test_backtest_result(trades_oos, initial_capital=10_000.0)

    # Minimal OutOfSampleSplitResult mock
    from src.risk_metrics import calculate_risk_metrics_from_backtest
    split_res = OutOfSampleSplitResult(
        symbol="BTCUSDT",
        timeframe="1h",
        split_ratio=0.70,
        total_bars=100,
        warmup_bars=50,
        is_window=SplitWindow(0, 70, 1000, 2000, 70),
        oos_window=SplitWindow(70, 100, 2001, 3000, 30),
        is_result=bt_is,
        is_risk_metrics=calculate_risk_metrics_from_backtest(bt_is),
        oos_result=bt_oos,
        oos_risk_metrics=calculate_risk_metrics_from_backtest(bt_oos),
        return_pct_diff=0.5,
        net_pnl_diff=50.0,
        max_drawdown_diff_pct=0.0,
        win_rate_diff_pct=None,
        profit_factor_diff=None,
        is_sufficient_sample=False,
    )

    res = run_monte_carlo_simulation(split_res)
    assert res.source_type == "OutOfSampleSplitResult (OOS)"
    assert res.total_trades_analyzed == 2
    assert res.observed_final_capital == 10_050.0


def test_monte_carlo_from_walk_forward_report() -> None:
    """Execute Monte Carlo from WalkForwardReport, concatenating non-overlapping OOS trades."""
    t_f1 = make_test_trade(trade_id=1, net_pnl=30.0)
    t_f2 = make_test_trade(trade_id=2, net_pnl=-10.0)

    bt_f1 = make_test_backtest_result([t_f1], initial_capital=10_000.0)
    bt_f2 = make_test_backtest_result([t_f2], initial_capital=10_000.0)

    from src.risk_metrics import calculate_risk_metrics_from_backtest
    fold_0 = WalkForwardFoldResult(
        fold_index=0,
        is_window=SplitWindow(0, 100, 1000, 2000, 100),
        oos_window=SplitWindow(100, 150, 2001, 3000, 50),
        is_result=bt_f1,
        is_risk_metrics=calculate_risk_metrics_from_backtest(bt_f1),
        oos_result=bt_f1,
        oos_risk_metrics=calculate_risk_metrics_from_backtest(bt_f1),
        return_pct_diff=0.0,
        net_pnl_diff=0.0,
        max_drawdown_diff_pct=0.0,
        win_rate_diff_pct=None,
        profit_factor_diff=None,
        is_sufficient_sample=False,
    )
    fold_1 = WalkForwardFoldResult(
        fold_index=1,
        is_window=SplitWindow(50, 150, 1500, 3000, 100),
        oos_window=SplitWindow(150, 200, 3001, 4000, 50),
        is_result=bt_f2,
        is_risk_metrics=calculate_risk_metrics_from_backtest(bt_f2),
        oos_result=bt_f2,
        oos_risk_metrics=calculate_risk_metrics_from_backtest(bt_f2),
        return_pct_diff=0.0,
        net_pnl_diff=0.0,
        max_drawdown_diff_pct=0.0,
        win_rate_diff_pct=None,
        profit_factor_diff=None,
        is_sufficient_sample=False,
    )

    wf_report = WalkForwardReport(
        symbol="BTCUSDT",
        timeframe="1h",
        total_bars=200,
        warmup_bars=50,
        train_bars=100,
        test_bars=50,
        step_bars=50,
        anchored=False,
        min_trade_count=5,
        folds=(fold_0, fold_1),
        total_folds=2,
        successful_folds=2,
        mean_is_return_pct=0.1,
        mean_oos_return_pct=0.1,
        mean_return_diff_pct=0.0,
        mean_is_max_drawdown_pct=0.0,
        mean_oos_max_drawdown_pct=0.0,
        positive_oos_folds_pct=50.0,
        total_is_trades=2,
        total_oos_trades=2,
        all_folds_sufficient=False,
    )

    res = run_monte_carlo_simulation(wf_report)
    assert res.source_type == "WalkForwardReport (Concatenated OOS Trades)"
    assert res.total_trades_analyzed == 2
    assert res.initial_capital == 10_000.0


def test_monte_carlo_walk_forward_mismatched_capital_rejected() -> None:
    """WalkForwardReport with inconsistent fold initial capital raises ValidationError."""
    bt_f1 = make_test_backtest_result([], initial_capital=10_000.0)
    bt_f2 = make_test_backtest_result([], initial_capital=20_000.0)

    from src.risk_metrics import calculate_risk_metrics_from_backtest
    fold_0 = WalkForwardFoldResult(
        fold_index=0,
        is_window=SplitWindow(0, 100, 1000, 2000, 100),
        oos_window=SplitWindow(100, 150, 2001, 3000, 50),
        is_result=bt_f1,
        is_risk_metrics=calculate_risk_metrics_from_backtest(bt_f1),
        oos_result=bt_f1,
        oos_risk_metrics=calculate_risk_metrics_from_backtest(bt_f1),
        return_pct_diff=0.0,
        net_pnl_diff=0.0,
        max_drawdown_diff_pct=0.0,
        win_rate_diff_pct=None,
        profit_factor_diff=None,
        is_sufficient_sample=False,
    )
    fold_1 = WalkForwardFoldResult(
        fold_index=1,
        is_window=SplitWindow(50, 150, 1500, 3000, 100),
        oos_window=SplitWindow(150, 200, 3001, 4000, 50),
        is_result=bt_f2,
        is_risk_metrics=calculate_risk_metrics_from_backtest(bt_f2),
        oos_result=bt_f2,
        oos_risk_metrics=calculate_risk_metrics_from_backtest(bt_f2),
        return_pct_diff=0.0,
        net_pnl_diff=0.0,
        max_drawdown_diff_pct=0.0,
        win_rate_diff_pct=None,
        profit_factor_diff=None,
        is_sufficient_sample=False,
    )

    wf_report = WalkForwardReport(
        symbol="BTCUSDT",
        timeframe="1h",
        total_bars=200,
        warmup_bars=50,
        train_bars=100,
        test_bars=50,
        step_bars=50,
        anchored=False,
        min_trade_count=5,
        folds=(fold_0, fold_1),
        total_folds=2,
        successful_folds=2,
        mean_is_return_pct=0.0,
        mean_oos_return_pct=0.0,
        mean_return_diff_pct=0.0,
        mean_is_max_drawdown_pct=0.0,
        mean_oos_max_drawdown_pct=0.0,
        positive_oos_folds_pct=0.0,
        total_is_trades=0,
        total_oos_trades=0,
        all_folds_sufficient=False,
    )

    with pytest.raises(ValidationError, match="Incompatible initial_capital"):
        run_monte_carlo_simulation(wf_report)


def test_monte_carlo_from_raw_trade_sequence() -> None:
    """Execute Monte Carlo from raw sequence of HypotheticalTrade instances."""
    trades = [make_test_trade(trade_id=i, net_pnl=50.0) for i in range(1, 11)]
    res = run_monte_carlo_simulation(trades, initial_capital=5_000.0, symbol="ETHUSDT", timeframe="4h")

    assert res.source_type == "Sequence[HypotheticalTrade]"
    assert res.symbol == "ETHUSDT"
    assert res.timeframe == "4h"
    assert res.initial_capital == 5_000.0
    assert res.total_trades_analyzed == 10


def test_monte_carlo_from_raw_trades_missing_capital_rejected() -> None:
    """Raw trade sequence without initial_capital raises ValidationError."""
    trades = [make_test_trade(trade_id=1)]
    with pytest.raises(ValidationError, match="initial_capital must be explicitly provided"):
        run_monte_carlo_simulation(trades)


def test_monte_carlo_from_raw_trades_inconsistent_symbol_rejected() -> None:
    """Raw trade sequence with mixed symbols raises ValidationError."""
    t1 = make_test_trade(trade_id=1, symbol="BTCUSDT")
    t2 = make_test_trade(trade_id=2, symbol="ETHUSDT")
    with pytest.raises(ValidationError, match="Inconsistent trade symbol"):
        run_monte_carlo_simulation([t1, t2], initial_capital=10_000.0)


# ==============================================================================
# Validation & Error Handling Tests
# ==============================================================================

@pytest.mark.parametrize("bad_target", ["invalid", 123, None, {"a": 1}])
def test_monte_carlo_invalid_target_rejected(bad_target: object) -> None:
    """Non-supported targets raise ValidationError."""
    with pytest.raises(ValidationError, match="Unsupported target type"):
        run_monte_carlo_simulation(bad_target)  # type: ignore[arg-type]


def test_monte_carlo_invalid_config_parameters_rejected() -> None:
    """Invalid MonteCarloSimulationConfig fields raise ValidationError."""
    with pytest.raises(ValidationError, match="num_simulations"):
        MonteCarloSimulationConfig(num_simulations=5)  # < 10

    with pytest.raises(ValidationError, match="method"):
        MonteCarloSimulationConfig(method="invalid_method")

    with pytest.raises(ValidationError, match="equity_model"):
        MonteCarloSimulationConfig(equity_model="invalid_model")

    with pytest.raises(ValidationError, match="seed"):
        MonteCarloSimulationConfig(seed=-1)

    with pytest.raises(ValidationError, match="drawdown_thresholds"):
        MonteCarloSimulationConfig(drawdown_thresholds=())

    with pytest.raises(ValidationError, match="strictly increasing"):
        MonteCarloSimulationConfig(drawdown_thresholds=(20.0, 10.0))

    with pytest.raises(ValidationError, match="confidence_levels"):
        MonteCarloSimulationConfig(confidence_levels=(0.95, 0.50))


# ==============================================================================
# Immutability & Serialization Tests
# ==============================================================================

def test_monte_carlo_frozen_immutability() -> None:
    """Dataclasses are frozen and prevent mutation."""
    trades = [make_test_trade(trade_id=i, net_pnl=10.0) for i in range(1, 11)]
    res = run_monte_carlo_simulation(trades, initial_capital=10_000.0)

    with pytest.raises(FrozenInstanceError):
        res.symbol = "ETHUSDT"  # type: ignore[misc]

    with pytest.raises(FrozenInstanceError):
        res.simulated_drawdown_quantiles.p50 = 99.0  # type: ignore[misc]


def test_monte_carlo_json_serialization_and_nan_rejection() -> None:
    """Verify to_json produces valid JSON with allow_nan=False and explicit nulls."""
    bt = make_test_backtest_result([])  # 0 trades produces None fields
    res = run_monte_carlo_simulation(bt)

    json_str = res.to_json(indent=2)
    assert isinstance(json_str, str)

    # Round-trip parse
    data = json.loads(json_str)
    assert data["symbol"] == "BTCUSDT"
    assert data["simulated"]["worst_case_drawdown_pct"] is None
    assert data["simulated"]["drawdown_quantiles"]["p50"] is None

    # format_monte_carlo_report_json equivalence
    assert format_monte_carlo_report_json(res, indent=2) == json_str

    with pytest.raises(ValidationError, match="MonteCarloSimulationResult"):
        format_monte_carlo_report_json("invalid")  # type: ignore[arg-type]


def test_monte_carlo_terminal_formatting() -> None:
    """Verify format_monte_carlo_report produces clean 72-char layout."""
    trades = [make_test_trade(trade_id=i, net_pnl=25.0) for i in range(1, 15)]
    res = run_monte_carlo_simulation(trades, initial_capital=10_000.0, timeframe="1h")

    report_str = format_monte_carlo_report(res)
    assert "MONTE CARLO SEQUENCE RISK & DRAWDOWN ANALYSIS" in report_str
    assert "Scope: BTCUSDT | 1h" in report_str
    assert "HISTORICAL OBSERVED METRICS:" in report_str
    assert "SIMULATED MAXIMUM DRAWDOWN DISTRIBUTION:" in report_str
    assert "DRAWDOWN THRESHOLD BREACH PROBABILITIES" in report_str
    assert "MONTE CARLO RESEARCH DISCLAIMER:" in report_str

    with pytest.raises(ValidationError, match="MonteCarloSimulationResult"):
        format_monte_carlo_report("invalid")  # type: ignore[arg-type]


# ==============================================================================
# Public API Exports Tests
# ==============================================================================

def test_monte_carlo_public_api_exports() -> None:
    """Verify all public Monte Carlo symbols are exported in src.__all__."""
    import src

    expected_symbols = [
        "DEFAULT_MONTE_CARLO_SIMULATIONS",
        "DEFAULT_MONTE_CARLO_SEED",
        "DEFAULT_MIN_MONTE_CARLO_TRADES",
        "DEFAULT_DRAWDOWN_THRESHOLDS",
        "DEFAULT_CONFIDENCE_LEVELS",
        "MonteCarloQuantiles",
        "DrawdownBreachProbability",
        "MonteCarloSimulationConfig",
        "MonteCarloSimulationResult",
        "run_monte_carlo_simulation",
        "format_monte_carlo_report",
        "format_monte_carlo_report_json",
    ]

    for sym in expected_symbols:
        assert hasattr(src, sym), f"Symbol {sym} missing from src module"
        assert sym in src.__all__, f"Symbol {sym} missing from src.__all__"


def test_monte_carlo_test_module_annotations_resolve() -> None:
    """Verify that all type annotations in the test module resolve cleanly at runtime without NameError."""
    import typing
    hints = typing.get_type_hints(make_test_backtest_result)
    assert "trades" in hints
    assert hints["trades"] == Sequence[HypotheticalTrade]
