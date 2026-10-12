"""End-to-End Integration and Cross-Module Consistency Tests for Milestone 11 Analytics.

Tests the complete multi-stage analytics workflow across:
1. BacktestEngine (backtest execution)
2. RiskMetrics (risk & trade metrics calculation)
3. PerformanceReport (structured reporting & JSON serialization)
4. SignalEngine & evaluate_signals (forward excursion evaluation)
5. HistoricalSignalAnalysis (cohort performance & sample sufficiency)
6. StrategyRobustness (cost & threshold sensitivity stress-testing)
7. WalkForwardAnalysis (chronological OOS splits & walk-forward validation)
8. MonteCarloSimulation (sequence risk & ruin analysis on Backtest & WalkForward)

Verifies symbol and timeframe consistency, initial capital propagation,
trade count agreement, zero-trade edge cases, small-sample warnings,
lookahead protection, and deterministic reproducibility across the entire pipeline.
"""

from __future__ import annotations

import json
import math
from typing import Sequence

import pytest

from src import (
    BacktestConfig,
    BacktestEngine,
    BacktestResult,
    Candle,
    CandlestickClient,
    HistoricalSignalAnalysisResult,
    HypotheticalTrade,
    MarketAnalyzer,
    MonteCarloSimulationConfig,
    MonteCarloSimulationResult,
    OutOfSampleSplitResult,
    PerformanceReport,
    RiskMetrics,
    SignalEngine,
    SignalEvaluation,
    StrategyRobustnessReport,
    TradingSignal,
    ValidationError,
    WalkForwardReport,
    analyze_historical_signal_performance,
    build_performance_report,
    calculate_risk_metrics_from_backtest,
    evaluate_out_of_sample_split,
    evaluate_signals,
    format_historical_signal_analysis,
    format_monte_carlo_report,
    format_performance_report,
    format_strategy_robustness_report,
    format_walk_forward_report,
    run_monte_carlo_simulation,
    run_strategy_robustness_analysis,
    run_walk_forward_analysis,
)


# ==============================================================================
# Synthetic Test Data Helpers
# ==============================================================================

def make_oscillating_candles(
    count: int = 250,
    symbol: str = "BTCUSDT",
    timeframe: str = "1h",
    base_price: float = 100.0,
    base_time: int = 1_700_000_000_000,
) -> list[Candle]:
    """Generate a deterministic synthetic candle series with oscillating trends.

    Produces alternating bullish and bearish waves to trigger genuine BUY and SELL
    signals across SMA and RSI indicators.
    """
    candles: list[Candle] = []
    interval_ms = 3600_000  # 1 hour
    price = base_price

    for i in range(count):
        # Create a cyclical sine-wave price movement with 40-bar cycle
        cycle_phase = (i % 40) / 40.0 * 2.0 * math.pi
        delta = math.sin(cycle_phase) * 1.5

        open_p = max(10.0, price)
        close_p = max(10.0, open_p + delta)
        high_p = max(open_p, close_p) + 0.5
        low_p = min(open_p, close_p) - 0.5

        candle = Candle(
            symbol=symbol,
            timeframe=timeframe,
            open_time=base_time + i * interval_ms,
            open_price=round(open_p, 4),
            high_price=round(high_p, 4),
            low_price=round(low_p, 4),
            close_price=round(close_p, 4),
            volume=100.0,
            close_time=base_time + (i + 1) * interval_ms - 1,
            is_closed=True,
        )
        candles.append(candle)
        price = close_p

    return candles


def make_flat_candles(
    count: int = 100,
    symbol: str = "BTCUSDT",
    timeframe: str = "1h",
    price: float = 100.0,
    base_time: int = 1_700_000_000_000,
) -> list[Candle]:
    """Generate a completely flat candle series that triggers zero signals."""
    candles: list[Candle] = []
    interval_ms = 3600_000
    for i in range(count):
        candles.append(
            Candle(
                symbol=symbol,
                timeframe=timeframe,
                open_time=base_time + i * interval_ms,
                open_price=price,
                high_price=price,
                low_price=price,
                close_price=price,
                volume=100.0,
                close_time=base_time + (i + 1) * interval_ms - 1,
                is_closed=True,
            )
        )
    return candles


# ==============================================================================
# End-to-End Workflow Integration Tests
# ==============================================================================

def test_full_analytics_workflow_end_to_end() -> None:
    """Execute the complete 8-stage analytics workflow end-to-end on oscillating candles.

    Verifies:
    1. Backtest execution produces completed trades.
    2. RiskMetrics accurately calculates Sharpe, win rate, and drawdown.
    3. PerformanceReport integrates BacktestResult and RiskMetrics consistently.
    4. Signal generation and evaluation across forward horizons without lookahead.
    5. Historical signal performance groups cohorts and computes metrics.
    6. Strategy robustness runs stress scenarios without mutating baseline.
    7. Walk-forward analysis partitions non-overlapping OOS folds.
    8. Monte Carlo simulation executes on BacktestResult and WalkForwardReport.
    """
    candles = make_oscillating_candles(count=250, symbol="BTCUSDT", timeframe="1h")
    assert len(candles) == 250

    # Stage 1: Backtest Execution
    engine = BacktestEngine(
        config=BacktestConfig(initial_capital=10_000.0, fee_rate=0.001, slippage_rate=0.0005),
        signal_engine=SignalEngine(),
    )
    bt_result = engine.run(candles)
    assert isinstance(bt_result, BacktestResult)
    assert bt_result.symbol == "BTCUSDT"
    assert bt_result.timeframe == "1h"
    assert bt_result.initial_capital == 10_000.0
    assert bt_result.total_completed_trades > 0

    # Stage 2: Risk Metrics Calculation
    risk_metrics = calculate_risk_metrics_from_backtest(bt_result)
    assert isinstance(risk_metrics, RiskMetrics)
    assert risk_metrics.total_completed_trades == bt_result.total_completed_trades
    assert math.isclose(risk_metrics.gross_profit - risk_metrics.gross_loss, bt_result.total_net_pnl, rel_tol=1e-9)
    assert math.isclose(risk_metrics.max_drawdown_pct, bt_result.max_drawdown_pct, rel_tol=1e-9)

    # Stage 3: Structured Performance Report
    perf_report = build_performance_report(bt_result, risk_metrics=risk_metrics)
    assert isinstance(perf_report, PerformanceReport)
    assert perf_report.symbol == "BTCUSDT"
    assert perf_report.initial_capital == 10_000.0
    assert perf_report.total_completed_trades == bt_result.total_completed_trades

    # Verify terminal and JSON serialization of performance report
    perf_str = format_performance_report(perf_report)
    assert "PERFORMANCE REPORT" in perf_str
    assert "BTCUSDT" in perf_str
    perf_json = perf_report.to_json(indent=2)
    parsed_perf = json.loads(perf_json)
    assert parsed_perf["metadata"]["symbol"] == "BTCUSDT"

    # Stage 4: Signal Evaluation across Horizons
    signal_engine = engine.signal_engine
    signals: list[TradingSignal] = []
    for k in range(signal_engine.min_required_history, len(candles)):
        sig = signal_engine.generate_signal(candles[: k + 1], reference_time_ms=candles[k].close_time)
        if sig.signal in ("BUY", "SELL"):
            signals.append(sig)

    assert len(signals) > 0
    evaluations = evaluate_signals(signals, candles, horizons=(1, 3, 5, 10))
    assert len(evaluations) == len(signals)
    assert all(isinstance(e, SignalEvaluation) for e in evaluations)

    # Stage 5: Historical Signal Performance Analysis
    hist_analysis = analyze_historical_signal_performance(evaluations, min_sample_size=5)
    assert isinstance(hist_analysis, HistoricalSignalAnalysisResult)
    assert hist_analysis.total_evaluations_analyzed == len(evaluations)
    if hist_analysis.groups:
        assert hist_analysis.groups[0].symbol == "BTCUSDT"
        assert hist_analysis.groups[0].timeframe == "1h"

    # Verify terminal and JSON formatting of historical signal analysis
    hist_str = format_historical_signal_analysis(hist_analysis)
    assert "HISTORICAL SIGNAL PERFORMANCE ANALYSIS" in hist_str
    hist_json = hist_analysis.to_json(indent=2)
    parsed_hist = json.loads(hist_json)
    assert parsed_hist["total_evaluations_analyzed"] == len(evaluations)

    # Stage 6: Strategy Robustness Stress-Testing
    robust_report = run_strategy_robustness_analysis(candles, baseline_engine=engine)
    assert isinstance(robust_report, StrategyRobustnessReport)
    assert robust_report.symbol == "BTCUSDT"
    assert robust_report.baseline_result.total_completed_trades == bt_result.total_completed_trades
    assert math.isclose(robust_report.baseline_result.total_net_pnl, bt_result.total_net_pnl, rel_tol=1e-9)

    # Verify terminal and JSON formatting of robustness report
    robust_str = format_strategy_robustness_report(robust_report)
    assert "STRATEGY ROBUSTNESS REPORT" in robust_str
    robust_json = robust_report.to_json(indent=2)
    parsed_robust = json.loads(robust_json)
    assert "scenarios" in parsed_robust

    # Stage 7: Walk-Forward Analysis (Rolling Folds)
    wf_report = run_walk_forward_analysis(
        candles,
        engine=engine,
        train_bars=120,
        test_bars=40,
        step_bars=40,
        anchored=False,
        min_trade_count=1,
    )
    assert isinstance(wf_report, WalkForwardReport)
    assert wf_report.symbol == "BTCUSDT"
    assert wf_report.total_folds >= 2
    assert wf_report.all_folds_sufficient is True

    # Verify terminal and JSON formatting of walk-forward report
    wf_str = format_walk_forward_report(wf_report)
    assert "WALK-FORWARD VALIDATION REPORT" in wf_str
    wf_json = wf_report.to_json(indent=2)
    parsed_wf = json.loads(wf_json)
    assert parsed_wf["summary"]["total_folds"] >= 2

    # Stage 8A: Monte Carlo Simulation on BacktestResult
    mc_bt = run_monte_carlo_simulation(
        bt_result,
        config=MonteCarloSimulationConfig(num_simulations=200, seed=42),
    )
    assert isinstance(mc_bt, MonteCarloSimulationResult)
    assert mc_bt.source_type == "BacktestResult"
    assert mc_bt.total_trades_analyzed == bt_result.total_completed_trades
    assert mc_bt.initial_capital == 10_000.0
    assert mc_bt.simulated_drawdown_quantiles.p50 is not None

    # Stage 8B: Monte Carlo Simulation on WalkForwardReport
    mc_wf = run_monte_carlo_simulation(
        wf_report,
        config=MonteCarloSimulationConfig(num_simulations=200, seed=42),
    )
    assert isinstance(mc_wf, MonteCarloSimulationResult)
    assert mc_wf.source_type == "WalkForwardReport (Concatenated OOS Trades)"
    assert mc_wf.initial_capital == 10_000.0
    assert mc_wf.total_trades_analyzed == wf_report.total_oos_trades

    # Verify terminal formatting of Monte Carlo reports
    mc_bt_str = format_monte_carlo_report(mc_bt)
    assert "MONTE CARLO SEQUENCE RISK & DRAWDOWN ANALYSIS" in mc_bt_str
    assert "Target Source:   BacktestResult" in mc_bt_str

    mc_wf_str = format_monte_carlo_report(mc_wf)
    assert "Target Source:   WalkForwardReport (Concatenated OOS Trades)" in mc_wf_str


# ==============================================================================
# Cross-Module Mathematical & Data Consistency Tests
# ==============================================================================

def test_cross_module_trade_and_capital_consistency() -> None:
    """Verify that trade counts, initial capital, and PnL values are strictly consistent across modules."""
    candles = make_oscillating_candles(count=200, symbol="ETHUSDT", timeframe="1h")
    engine = BacktestEngine(
        config=BacktestConfig(initial_capital=15_000.0, fee_rate=0.001, slippage_rate=0.0005),
        signal_engine=SignalEngine(),
    )
    bt_result = engine.run(candles)

    # 1. Backtest vs Risk Metrics
    risk_metrics = calculate_risk_metrics_from_backtest(bt_result)
    assert risk_metrics.total_completed_trades == bt_result.total_completed_trades
    assert risk_metrics.winning_trades == bt_result.winning_trades
    assert risk_metrics.losing_trades == bt_result.losing_trades
    assert math.isclose(risk_metrics.gross_profit - risk_metrics.gross_loss, bt_result.total_net_pnl, rel_tol=1e-9)

    # 2. Performance Report
    perf_report = build_performance_report(bt_result, risk_metrics=risk_metrics)
    assert perf_report.initial_capital == 15_000.0
    assert perf_report.final_capital == bt_result.final_capital
    assert perf_report.total_net_pnl == bt_result.total_net_pnl

    # 3. Monte Carlo Simulation
    mc_result = run_monte_carlo_simulation(bt_result)
    assert mc_result.initial_capital == 15_000.0
    assert mc_result.total_trades_analyzed == bt_result.total_completed_trades
    assert math.isclose(mc_result.observed_final_capital, bt_result.final_capital, rel_tol=1e-9)
    assert math.isclose(mc_result.observed_total_return_pct, bt_result.total_return_pct, rel_tol=1e-9)
    assert math.isclose(mc_result.observed_max_drawdown_pct, bt_result.max_drawdown_pct, rel_tol=1e-9)


def test_zero_trade_cross_module_graceful_handling() -> None:
    """When candle series produces 0 trades, verify all analytics modules handle zero trades cleanly."""
    candles = make_flat_candles(count=100, symbol="BTCUSDT", price=100.0)
    engine = BacktestEngine(
        config=BacktestConfig(initial_capital=10_000.0),
        signal_engine=SignalEngine(),
    )
    bt_result = engine.run(candles)
    assert bt_result.total_completed_trades == 0
    assert bt_result.total_net_pnl == 0.0

    # 1. Risk Metrics on 0 trades
    rm = calculate_risk_metrics_from_backtest(bt_result)
    assert rm.total_completed_trades == 0
    assert rm.win_rate_pct is None
    assert rm.profit_factor is None
    assert rm.max_drawdown_pct == 0.0

    # 2. Performance Report on 0 trades
    pr = build_performance_report(bt_result, risk_metrics=rm)
    assert pr.total_completed_trades == 0
    pr_str = format_performance_report(pr)
    assert "Win Rate:" in pr_str
    assert "N/A" in pr_str

    # 3. Monte Carlo on 0 trades
    mc = run_monte_carlo_simulation(bt_result)
    assert mc.total_trades_analyzed == 0
    assert mc.is_sufficient_sample is False
    assert mc.simulated_drawdown_quantiles.p50 is None
    assert mc.ruin_probability_pct is None
    mc_str = format_monte_carlo_report(mc)
    assert "SIMULATED DISTRIBUTIONS: N/A (Zero trades available)" in mc_str

    # 4. Strategy Robustness on 0 trades
    rob = run_strategy_robustness_analysis(candles, baseline_engine=engine, min_trade_count=5)
    assert rob.baseline_result.total_completed_trades == 0
    assert rob.baseline_is_sufficient is False
    for sc in rob.scenario_results:
        assert sc.is_sufficient_sample is False

    # 5. Out-of-Sample Split on 0 trades
    oos = evaluate_out_of_sample_split(candles, engine=engine, split_ratio=0.70, min_trade_count=5)
    assert oos.is_result.total_completed_trades == 0
    assert oos.oos_result.total_completed_trades == 0
    assert oos.is_sufficient_sample is False

    # 6. Walk-Forward Analysis on 0 trades
    wf = run_walk_forward_analysis(candles, engine=engine, train_bars=50, test_bars=20, step_bars=20, min_trade_count=5)
    assert wf.total_is_trades == 0
    assert wf.total_oos_trades == 0
    assert wf.all_folds_sufficient is False


def test_small_sample_sufficiency_warnings_across_modules() -> None:
    """Verify sample sufficiency flags (is_sufficient_sample=False) propagate consistently for small samples."""
    # 80 candles produces a small number of trades (< 10)
    candles = make_oscillating_candles(count=80, symbol="BTCUSDT")
    engine = BacktestEngine(
        config=BacktestConfig(initial_capital=10_000.0),
        signal_engine=SignalEngine(),
    )
    bt_result = engine.run(candles)

    # 1. Monte Carlo with min_trade_count=10
    mc = run_monte_carlo_simulation(bt_result, min_trade_count=10)
    if mc.total_trades_analyzed < 10:
        assert mc.is_sufficient_sample is False
        report_str = format_monte_carlo_report(mc)
        assert "[!] SAMPLE WARNING" in report_str

    # 2. Historical Signal Analysis with min_sample_size=20
    signal_engine = engine.signal_engine
    signals = [
        signal_engine.generate_signal(candles[:k + 1], reference_time_ms=candles[k].close_time)
        for k in range(signal_engine.min_required_history, len(candles))
        if signal_engine.generate_signal(candles[:k + 1], reference_time_ms=candles[k].close_time).signal in ("BUY", "SELL")
    ]
    if signals:
        evals = evaluate_signals(signals, candles)
        h_analysis = analyze_historical_signal_performance(evals, min_sample_size=50)
        assert any(not g.is_sufficient_sample for g in h_analysis.groups)
        h_str = format_historical_signal_analysis(h_analysis)
        assert "INSUFFICIENT DATA" in h_str


def test_cross_module_lookahead_protection() -> None:
    """Verify that forward horizon evaluation strictly isolates completed vs incomplete records.

    Incomplete horizons (where future candles have not yet closed) must have
    is_complete=False and must not corrupt completed horizon statistics.
    """
    candles = make_oscillating_candles(count=70, symbol="BTCUSDT")
    signal_engine = SignalEngine()

    # Generate a signal on the very last candle
    sig_last = signal_engine.generate_signal(candles, reference_time_ms=candles[-1].close_time)
    # Evaluate with horizon 5
    eval_last = evaluate_signals([sig_last], candles, horizons=(5,))[0]

    # Exactly 0 subsequent candles exist for the last candle
    h5_eval = eval_last.horizons[5]
    assert h5_eval.is_complete is False
    assert h5_eval.observed_candles_count == 0
    assert h5_eval.price_return_pct is None
    assert h5_eval.favorable_excursion_pct is None
    assert h5_eval.adverse_excursion_pct is None

    # Historical signal analysis must report 0 completed evaluations for horizon 5
    h_analysis = analyze_historical_signal_performance([eval_last])
    if h_analysis.groups:
        grp = h_analysis.groups[0]
        assert grp.completed_evaluations == 0
        assert grp.mean_return_pct is None


def test_end_to_end_deterministic_reproducibility() -> None:
    """Two identical pipeline runs on the same candles produce identical results across all 7 reports."""
    candles = make_oscillating_candles(count=150, symbol="BTCUSDT")

    def run_pipeline() -> tuple[str, str, str, str, str]:
        eng = BacktestEngine(signal_engine=SignalEngine())
        bt = eng.run(candles)
        rm = calculate_risk_metrics_from_backtest(bt)
        pr = build_performance_report(bt, risk_metrics=rm)
        rob = run_strategy_robustness_analysis(candles, baseline_engine=eng)
        wf = run_walk_forward_analysis(candles, engine=eng, train_bars=70, test_bars=30, step_bars=30, min_trade_count=1)
        mc = run_monte_carlo_simulation(bt, config=MonteCarloSimulationConfig(num_simulations=100, seed=42))
        return (
            pr.to_json(),
            rob.to_json(),
            wf.to_json(),
            mc.to_json(),
            str(bt.total_net_pnl),
        )

    run1 = run_pipeline()
    run2 = run_pipeline()

    assert run1 == run2, "Pipeline outputs must be 100% deterministic and bit-for-bit identical."
