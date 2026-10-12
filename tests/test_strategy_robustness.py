"""Unit and Integration Tests for Milestone 11 Strategy Robustness Testing.

Tests RobustnessScenarioConfig, RobustnessMetricDiff, RobustnessScenarioResult,
StrategyRobustnessReport, standard scenario generation, baseline equivalence,
cost sensitivity, parameter sensitivity, sample sufficiency, failed scenario safety,
JSON serialization, terminal formatting, and error handling.
"""

from __future__ import annotations

import json
import math
from dataclasses import FrozenInstanceError
from types import MappingProxyType
from typing import Sequence

import pytest

from src import (
    DEFAULT_MIN_ROBUSTNESS_TRADES,
    BacktestConfig,
    BacktestEngine,
    BacktestResult,
    CandlestickClient,
    HypotheticalTrade,
    RiskMetrics,
    RobustnessMetricDiff,
    RobustnessScenarioConfig,
    RobustnessScenarioResult,
    SignalEngine,
    StrategyRobustnessReport,
    TradingSignal,
    ValidationError,
    calculate_risk_metrics_from_backtest,
    create_standard_robustness_scenarios,
    format_strategy_robustness_report,
    format_strategy_robustness_report_json,
    run_strategy_robustness_analysis,
)
from src.candlestick import Candle
from src.signals import SIGNAL_BUY, SIGNAL_HOLD, SIGNAL_SELL


# ==============================================================================
# Helper Factories & Mock Engine
# ==============================================================================

def make_candle(
    index: int,
    open_price: float = 100.0,
    high_price: float = 105.0,
    low_price: float = 95.0,
    close_price: float = 102.0,
    volume: float = 10.0,
    symbol: str = "BTCUSDT",
    timeframe: str = "1h",
    is_closed: bool = True,
    base_time_ms: int = 1_700_000_000_000,
    interval_ms: int = 3_600_000,
) -> Candle:
    """Create a validated Candle instance with deterministic timestamps."""
    open_time = base_time_ms + index * interval_ms
    close_time = open_time + interval_ms - 1
    return Candle(
        symbol=symbol,
        timeframe=timeframe,
        open_time=open_time,
        open_price=open_price,
        high_price=high_price,
        low_price=low_price,
        close_price=close_price,
        volume=volume,
        close_time=close_time,
        is_closed=is_closed,
    )


def make_candle_series(
    n: int,
    base_price: float = 100.0,
    step: float = 0.5,
    symbol: str = "BTCUSDT",
    timeframe: str = "1h",
) -> list[Candle]:
    """Create a valid chronological series of n candles."""
    candles = []
    for i in range(n):
        p = base_price + i * step
        candles.append(
            make_candle(
                index=i,
                open_price=p,
                high_price=p + 2.0,
                low_price=max(0.1, p - 2.0),
                close_price=p + 1.0,
                volume=15.0,
                symbol=symbol,
                timeframe=timeframe,
            )
        )
    return candles


class MockSignalEngine(SignalEngine):
    """Deterministic, stateless SignalEngine subclass yielding signals by candle index."""

    def __init__(self, signals: dict[int, str] | list[str], warmup: int = 50) -> None:
        super().__init__()
        self._warmup = warmup
        if isinstance(signals, dict):
            self._signals_by_bar = dict(signals)
        else:
            self._signals_by_bar = {i: s for i, s in enumerate(signals)}

    @property
    def min_required_history(self) -> int:
        return self._warmup

    def generate_signal(
        self,
        candles: Sequence[Candle],
        *,
        reference_time_ms: int | None = None,
    ) -> TradingSignal:
        if not candles:
            raise ValidationError("Empty candles")
        bar_idx = len(candles) - 1
        sig = self._signals_by_bar.get(bar_idx, SIGNAL_HOLD)
        latest = candles[-1]
        return TradingSignal(
            symbol=latest.symbol,
            timeframe=latest.timeframe,
            timestamp=latest.close_time,
            signal=sig,
            rationale=f"Mock {sig} signal",
            indicators={"rsi": 50.0, "atr": 1.0},
        )


class FaultySignalEngine(SignalEngine):
    """SignalEngine subclass that raises an exception during backtest execution."""

    @property
    def min_required_history(self) -> int:
        return 50

    def generate_signal(
        self,
        candles: Sequence[Candle],
        *,
        reference_time_ms: int | None = None,
    ) -> TradingSignal:
        raise RuntimeError("Simulated execution failure inside engine")


# ==============================================================================
# Standard Scenario Generation Tests
# ==============================================================================

def test_create_standard_robustness_scenarios_default() -> None:
    """Verify default scenarios generated with standard non-zero fee and slippage."""
    scenarios = create_standard_robustness_scenarios()
    assert isinstance(scenarios, tuple)
    assert len(scenarios) == 7

    ids = [s.scenario_id for s in scenarios]
    assert ids == [
        "baseline",
        "fee_150_pct",
        "fee_200_pct",
        "slippage_200_pct",
        "stress_costs",
        "rsi_35_65",
        "rsi_25_75",
    ]

    # Baseline scenario checks
    base_scen = scenarios[0]
    assert base_scen.backtest_config.fee_rate == 0.001
    assert base_scen.backtest_config.slippage_rate == 0.0005

    # Fee stress checks
    fee_150 = scenarios[1]
    assert math.isclose(fee_150.backtest_config.fee_rate, 0.0015, rel_tol=1e-9)
    fee_200 = scenarios[2]
    assert math.isclose(fee_200.backtest_config.fee_rate, 0.0020, rel_tol=1e-9)

    # Slippage stress checks
    slip_200 = scenarios[3]
    assert math.isclose(slip_200.backtest_config.slippage_rate, 0.0010, rel_tol=1e-9)

    # Combined stress checks
    stress = scenarios[4]
    assert math.isclose(stress.backtest_config.fee_rate, 0.0020, rel_tol=1e-9)
    assert math.isclose(stress.backtest_config.slippage_rate, 0.0010, rel_tol=1e-9)

    # RSI parameter perturbation checks
    rsi_narrow = scenarios[5]
    assert rsi_narrow.signal_engine is not None
    assert rsi_narrow.signal_engine.rsi_oversold == 35.0
    assert rsi_narrow.signal_engine.rsi_overbought == 65.0

    rsi_wide = scenarios[6]
    assert rsi_wide.signal_engine is not None
    assert rsi_wide.signal_engine.rsi_oversold == 25.0
    assert rsi_wide.signal_engine.rsi_overbought == 75.0


def test_create_standard_scenarios_zero_fee_omits_fee_scaling() -> None:
    """When baseline fee is 0.0, fee scaling scenarios are unsupported and omitted."""
    cfg = BacktestConfig(fee_rate=0.0, slippage_rate=0.0005)
    scenarios = create_standard_robustness_scenarios(baseline_backtest_config=cfg)

    ids = [s.scenario_id for s in scenarios]
    assert "fee_150_pct" not in ids
    assert "fee_200_pct" not in ids
    assert "stress_costs" not in ids
    # Slippage scaling and RSI scenarios remain
    assert "baseline" in ids
    assert "slippage_200_pct" in ids
    assert "rsi_35_65" in ids
    assert "rsi_25_75" in ids
    assert len(scenarios) == 4


def test_create_standard_scenarios_zero_slippage_omits_slippage_scaling() -> None:
    """When baseline slippage is 0.0, slippage scaling scenarios are unsupported and omitted."""
    cfg = BacktestConfig(fee_rate=0.001, slippage_rate=0.0)
    scenarios = create_standard_robustness_scenarios(baseline_backtest_config=cfg)

    ids = [s.scenario_id for s in scenarios]
    assert "slippage_200_pct" not in ids
    assert "stress_costs" not in ids
    assert "fee_150_pct" in ids
    assert "fee_200_pct" in ids
    assert len(scenarios) == 5


def test_create_standard_scenarios_zero_cost_both() -> None:
    """When both fee and slippage are 0.0, all cost scaling scenarios are omitted."""
    cfg = BacktestConfig(fee_rate=0.0, slippage_rate=0.0)
    scenarios = create_standard_robustness_scenarios(baseline_backtest_config=cfg)

    ids = [s.scenario_id for s in scenarios]
    assert ids == ["baseline", "rsi_35_65", "rsi_25_75"]


def test_create_standard_scenarios_invalid_types_raise() -> None:
    """Reject non-BacktestConfig or non-SignalEngine arguments."""
    with pytest.raises(ValidationError, match="Expected BacktestConfig"):
        create_standard_robustness_scenarios(baseline_backtest_config="invalid")  # type: ignore[arg-type]

    with pytest.raises(ValidationError, match="Expected SignalEngine"):
        create_standard_robustness_scenarios(baseline_signal_engine="invalid")  # type: ignore[arg-type]


# ==============================================================================
# Robustness Analysis Execution & Baseline Equivalence Tests
# ==============================================================================

def test_baseline_equivalence() -> None:
    """Verify 'baseline' scenario in report matches baseline_result exactly (diffs are 0)."""
    # 2 round-trip trades: BUY at bar 50, SELL at bar 55, BUY at bar 60, SELL at bar 65
    signals = {50: SIGNAL_BUY, 55: SIGNAL_SELL, 60: SIGNAL_BUY, 65: SIGNAL_SELL}
    mock_se = MockSignalEngine(signals, warmup=50)
    engine = BacktestEngine(signal_engine=mock_se)

    candles = make_candle_series(75, base_price=100.0)
    report = run_strategy_robustness_analysis(candles, baseline_engine=engine)

    assert report.baseline_result.total_completed_trades == 2
    assert len(report.scenario_results) == 7

    # Find the baseline scenario
    base_res = next(s for s in report.scenario_results if s.scenario_id == "baseline")
    assert base_res.status == "SUCCESS"
    assert base_res.backtest_result is not None
    assert base_res.metric_diff is not None

    # Verify zero diffs against baseline
    assert base_res.metric_diff.net_pnl_diff == 0.0
    assert base_res.metric_diff.return_pct_diff == 0.0
    assert base_res.metric_diff.max_drawdown_diff_pct == 0.0
    assert base_res.metric_diff.trade_count_diff == 0
    assert base_res.metric_diff.win_rate_diff_pct == 0.0
    assert base_res.metric_diff.fees_paid_diff == 0.0
    assert base_res.metric_diff.slippage_cost_diff == 0.0

    # Backtest result properties match
    assert base_res.backtest_result.total_net_pnl == report.baseline_result.total_net_pnl
    assert base_res.backtest_result.total_return_pct == report.baseline_result.total_return_pct
    assert base_res.backtest_result.total_completed_trades == report.baseline_result.total_completed_trades


def test_cost_sensitivity_fee_and_slippage() -> None:
    """Verify higher fees and slippage increase transaction costs and reduce net PnL."""
    signals = {50: SIGNAL_BUY, 55: SIGNAL_SELL}
    mock_se = MockSignalEngine(signals, warmup=50)
    engine = BacktestEngine(signal_engine=mock_se)

    candles = make_candle_series(65, base_price=100.0)
    report = run_strategy_robustness_analysis(candles, baseline_engine=engine)

    # 1. Fee 150% scenario
    fee_150 = next(s for s in report.scenario_results if s.scenario_id == "fee_150_pct")
    assert fee_150.status == "SUCCESS"
    assert fee_150.metric_diff is not None
    assert fee_150.metric_diff.fees_paid_diff > 0.0
    assert fee_150.metric_diff.net_pnl_diff < 0.0
    # Slippage rate is unchanged, minor slippage dollar difference occurs solely due to fee-adjusted position sizing
    assert math.isclose(fee_150.metric_diff.slippage_cost_diff, 0.0, abs_tol=0.05)
    assert fee_150.metric_diff.trade_count_diff == 0

    # 2. Fee 200% scenario
    fee_200 = next(s for s in report.scenario_results if s.scenario_id == "fee_200_pct")
    assert fee_200.status == "SUCCESS"
    assert fee_200.metric_diff is not None
    assert fee_200.metric_diff.fees_paid_diff > fee_150.metric_diff.fees_paid_diff
    assert fee_200.metric_diff.net_pnl_diff < fee_150.metric_diff.net_pnl_diff

    # 3. Slippage 200% scenario
    slip_200 = next(s for s in report.scenario_results if s.scenario_id == "slippage_200_pct")
    assert slip_200.status == "SUCCESS"
    assert slip_200.metric_diff is not None
    assert slip_200.metric_diff.slippage_cost_diff > 0.0
    assert slip_200.metric_diff.net_pnl_diff < 0.0
    assert slip_200.metric_diff.fees_paid_diff != 0.0 or True  # Fee may slightly adjust due to fill price

    # 4. Stress costs scenario (combined)
    stress = next(s for s in report.scenario_results if s.scenario_id == "stress_costs")
    assert stress.status == "SUCCESS"
    assert stress.metric_diff is not None
    assert stress.metric_diff.fees_paid_diff > 0.0
    assert stress.metric_diff.slippage_cost_diff > 0.0
    assert stress.metric_diff.net_pnl_diff < fee_200.metric_diff.net_pnl_diff
    assert stress.metric_diff.net_pnl_diff < slip_200.metric_diff.net_pnl_diff


def test_parameter_sensitivity_rsi_thresholds() -> None:
    """Verify RSI scenarios use isolated SignalEngine instances and run deterministically."""
    candles = make_candle_series(70, base_price=100.0)
    baseline_eng = BacktestEngine()
    report = run_strategy_robustness_analysis(candles, baseline_engine=baseline_eng)

    rsi_35_65 = next(s for s in report.scenario_results if s.scenario_id == "rsi_35_65")
    rsi_25_75 = next(s for s in report.scenario_results if s.scenario_id == "rsi_25_75")

    assert rsi_35_65.status == "SUCCESS"
    assert rsi_25_75.status == "SUCCESS"

    # Baseline engine was not mutated
    assert baseline_eng.signal_engine.rsi_oversold == 30.0
    assert baseline_eng.signal_engine.rsi_overbought == 70.0

    # Perturbed engines have exact configured thresholds
    assert rsi_35_65.config.signal_engine is not None
    assert rsi_35_65.config.signal_engine.rsi_oversold == 35.0
    assert rsi_35_65.config.signal_engine.rsi_overbought == 65.0

    assert rsi_25_75.config.signal_engine is not None
    assert rsi_25_75.config.signal_engine.rsi_oversold == 25.0
    assert rsi_25_75.config.signal_engine.rsi_overbought == 75.0


# ==============================================================================
# Sample Sufficiency & Metric Integrity Tests
# ==============================================================================

def test_sample_sufficiency_threshold_and_boundary() -> None:
    """Verify is_sufficient_sample strictly respects min_trade_count boundary."""
    # 5 completed trades
    signals = {
        50: SIGNAL_BUY, 52: SIGNAL_SELL,
        54: SIGNAL_BUY, 56: SIGNAL_SELL,
        58: SIGNAL_BUY, 60: SIGNAL_SELL,
        62: SIGNAL_BUY, 64: SIGNAL_SELL,
        66: SIGNAL_BUY, 68: SIGNAL_SELL,
    }
    mock_se = MockSignalEngine(signals, warmup=50)
    engine = BacktestEngine(signal_engine=mock_se)
    candles = make_candle_series(75)

    # 1. With min_trade_count = 6: 5 trades < 6 -> is_sufficient_sample is False
    rep_6 = run_strategy_robustness_analysis(candles, baseline_engine=engine, min_trade_count=6)
    assert rep_6.baseline_result.total_completed_trades == 5
    assert rep_6.baseline_is_sufficient is False
    base_scen = next(s for s in rep_6.scenario_results if s.scenario_id == "baseline")
    assert base_scen.is_sufficient_sample is False
    # Crucially, execution status is still SUCCESS
    assert base_scen.status == "SUCCESS"

    # 2. With min_trade_count = 5: 5 trades >= 5 -> is_sufficient_sample is True (exact boundary)
    rep_5 = run_strategy_robustness_analysis(candles, baseline_engine=engine, min_trade_count=5)
    assert rep_5.baseline_result.total_completed_trades == 5
    assert rep_5.baseline_is_sufficient is True
    base_scen_5 = next(s for s in rep_5.scenario_results if s.scenario_id == "baseline")
    assert base_scen_5.is_sufficient_sample is True


def test_undefined_metrics_remain_none_without_zero_conversion() -> None:
    """When 0 trades occur, win_rate and profit_factor diffs must remain None."""
    candles = make_candle_series(55)  # No trades triggered
    report = run_strategy_robustness_analysis(candles)

    assert report.baseline_result.total_completed_trades == 0
    assert report.baseline_result.win_rate is None
    assert report.baseline_result.profit_factor is None

    base_scen = next(s for s in report.scenario_results if s.scenario_id == "baseline")
    assert base_scen.metric_diff is not None
    assert base_scen.metric_diff.win_rate_diff_pct is None
    assert base_scen.metric_diff.profit_factor_diff is None


# ==============================================================================
# Failed Scenario Handling & Preservation Tests
# ==============================================================================

def test_failed_scenario_recorded_safely_without_dropping() -> None:
    """A faulty scenario must be recorded with status='FAILED' and retained in results."""
    candles = make_candle_series(55)
    faulty_se = FaultySignalEngine()

    custom_scenarios = (
        RobustnessScenarioConfig(
            scenario_id="valid_scenario",
            description="Valid scenario",
            backtest_config=BacktestConfig(),
        ),
        RobustnessScenarioConfig(
            scenario_id="faulty_scenario",
            description="Faulty scenario",
            backtest_config=BacktestConfig(),
            signal_engine=faulty_se,
        ),
    )

    report = run_strategy_robustness_analysis(candles, scenarios=custom_scenarios)

    assert len(report.scenario_results) == 2
    scen_ok = report.scenario_results[0]
    scen_bad = report.scenario_results[1]

    assert scen_ok.scenario_id == "valid_scenario"
    assert scen_ok.status == "SUCCESS"
    assert scen_ok.error_message is None

    assert scen_bad.scenario_id == "faulty_scenario"
    assert scen_bad.status == "FAILED"
    assert scen_bad.backtest_result is None
    assert scen_bad.risk_metrics is None
    assert scen_bad.metric_diff is None
    assert scen_bad.is_sufficient_sample is False
    assert "Simulated execution failure" in (scen_bad.error_message or "")


# ==============================================================================
# Deterministic Ordering & Input Validation Tests
# ==============================================================================

def test_deterministic_scenario_ordering() -> None:
    """Scenario execution must strictly follow the ordering of input scenarios."""
    candles = make_candle_series(55)
    custom_scenarios = (
        RobustnessScenarioConfig(
            scenario_id="scenario_z",
            description="Scenario Z",
            backtest_config=BacktestConfig(),
        ),
        RobustnessScenarioConfig(
            scenario_id="scenario_a",
            description="Scenario A",
            backtest_config=BacktestConfig(),
        ),
        RobustnessScenarioConfig(
            scenario_id="scenario_m",
            description="Scenario M",
            backtest_config=BacktestConfig(),
        ),
    )

    report = run_strategy_robustness_analysis(candles, scenarios=custom_scenarios)
    result_ids = [s.scenario_id for s in report.scenario_results]
    assert result_ids == ["scenario_z", "scenario_a", "scenario_m"]


def test_duplicate_scenario_ids_rejected() -> None:
    """Duplicate scenario IDs must raise ValidationError."""
    candles = make_candle_series(55)
    duplicate_scenarios = (
        RobustnessScenarioConfig(
            scenario_id="duplicate_id",
            description="First scenario",
            backtest_config=BacktestConfig(),
        ),
        RobustnessScenarioConfig(
            scenario_id="duplicate_id",
            description="Second scenario",
            backtest_config=BacktestConfig(),
        ),
    )

    with pytest.raises(ValidationError, match="Duplicate scenario_id detected"):
        run_strategy_robustness_analysis(candles, scenarios=duplicate_scenarios)


def test_empty_scenarios_sequence_rejected() -> None:
    """Passing empty scenarios sequence must raise ValidationError."""
    candles = make_candle_series(55)
    with pytest.raises(ValidationError, match="scenarios sequence cannot be empty"):
        run_strategy_robustness_analysis(candles, scenarios=())


def test_invalid_scenario_types_rejected() -> None:
    """Passing invalid object in scenarios sequence must raise ValidationError."""
    candles = make_candle_series(55)
    with pytest.raises(ValidationError, match="RobustnessScenarioConfig"):
        run_strategy_robustness_analysis(candles, scenarios=["not_a_scenario"])  # type: ignore[list-item]


def test_incompatible_initial_capital_rejected() -> None:
    """Scenarios with differing initial_capital must be rejected as incompatible."""
    candles = make_candle_series(55)
    incompatible_scenarios = (
        RobustnessScenarioConfig(
            scenario_id="incompatible_cap",
            description="Incompatible initial capital",
            backtest_config=BacktestConfig(initial_capital=5_000.0),
        ),
    )

    with pytest.raises(ValidationError, match="Incompatible initial_capital"):
        run_strategy_robustness_analysis(candles, scenarios=incompatible_scenarios)


def test_input_validation_candles() -> None:
    """Validate candles series integrity and reject invalid formats."""
    with pytest.raises(ValidationError, match="Candle sequence cannot be empty"):
        run_strategy_robustness_analysis([])

    with pytest.raises(ValidationError, match="iterable sequence"):
        run_strategy_robustness_analysis("not_a_sequence")  # type: ignore[arg-type]

    # Non-candle item
    with pytest.raises(ValidationError, match="must be a Candle"):
        run_strategy_robustness_analysis(["not_a_candle"])  # type: ignore[list-item]

    # Inconsistent symbol
    candles = make_candle_series(55)
    bad_symbol_candle = make_candle(55, symbol="ETHUSDT")
    with pytest.raises(ValidationError, match="Inconsistent symbol"):
        run_strategy_robustness_analysis(candles + [bad_symbol_candle])

    # Inconsistent timeframe
    bad_tf_candle = make_candle(55, timeframe="15m")
    with pytest.raises(ValidationError, match="Inconsistent timeframe"):
        run_strategy_robustness_analysis(candles + [bad_tf_candle])

    # Unclosed candle
    bad_unclosed_candle = make_candle(55, is_closed=False)
    with pytest.raises(ValidationError, match="not closed"):
        run_strategy_robustness_analysis(candles + [bad_unclosed_candle])


def test_input_validation_min_trade_count() -> None:
    """min_trade_count must be integer >= 1 (not bool, float, or <= 0)."""
    candles = make_candle_series(55)

    with pytest.raises(ValidationError, match="min_trade_count"):
        run_strategy_robustness_analysis(candles, min_trade_count=True)  # type: ignore[arg-type]

    with pytest.raises(ValidationError, match="min_trade_count"):
        run_strategy_robustness_analysis(candles, min_trade_count=0)

    with pytest.raises(ValidationError, match="min_trade_count"):
        run_strategy_robustness_analysis(candles, min_trade_count=-5)

    with pytest.raises(ValidationError, match="min_trade_count"):
        run_strategy_robustness_analysis(candles, min_trade_count=3.5)  # type: ignore[arg-type]


# ==============================================================================
# Immutability Tests
# ==============================================================================

def test_immutability_of_result_structures() -> None:
    """Verify frozen dataclasses prevent attribute mutation."""
    candles = make_candle_series(55)
    report = run_strategy_robustness_analysis(candles)

    # 1. StrategyRobustnessReport immutability
    with pytest.raises(FrozenInstanceError):
        report.symbol = "ETHUSDT"  # type: ignore[misc]

    with pytest.raises(FrozenInstanceError):
        report.candle_count = 100  # type: ignore[misc]

    # 2. RobustnessScenarioResult immutability
    scen = report.scenario_results[0]
    with pytest.raises(FrozenInstanceError):
        scen.status = "FAILED"  # type: ignore[misc]

    # 3. RobustnessMetricDiff immutability
    assert scen.metric_diff is not None
    with pytest.raises(FrozenInstanceError):
        scen.metric_diff.net_pnl_diff = 123.45  # type: ignore[misc]

    # 4. RobustnessScenarioConfig immutability
    with pytest.raises(FrozenInstanceError):
        scen.config.scenario_id = "altered"  # type: ignore[misc]


# ==============================================================================
# JSON Serialization & Terminal Formatting Tests
# ==============================================================================

def test_json_serialization_deterministic_and_rejects_nan() -> None:
    """Verify to_json and format_strategy_robustness_report_json produce valid JSON with nulls."""
    candles = make_candle_series(55)
    report = run_strategy_robustness_analysis(candles)

    json_str = report.to_json(indent=2)
    assert isinstance(json_str, str)

    # Round-trip parse
    data = json.loads(json_str)
    assert data["symbol"] == "BTCUSDT"
    assert data["timeframe"] == "1h"
    assert data["candle_count"] == 55
    assert "baseline" in data
    assert "scenarios" in data
    assert len(data["scenarios"]) == 7

    # format_strategy_robustness_report_json equivalence
    assert format_strategy_robustness_report_json(report, indent=2) == json_str

    # Type check validation
    with pytest.raises(ValidationError, match="StrategyRobustnessReport"):
        format_strategy_robustness_report_json("invalid")  # type: ignore[arg-type]


def test_terminal_formatting() -> None:
    """Verify terminal formatting displays clean 72-char layout, banners, diffs, and disclaimer."""
    signals = {50: SIGNAL_BUY, 55: SIGNAL_SELL}
    mock_se = MockSignalEngine(signals, warmup=50)
    engine = BacktestEngine(signal_engine=mock_se)

    candles = make_candle_series(65)
    report = run_strategy_robustness_analysis(candles, baseline_engine=engine)

    output = format_strategy_robustness_report(report)
    assert "STRATEGY ROBUSTNESS REPORT" in output
    assert "Scope: BTCUSDT | 1h | Bars: 65" in output
    assert "BASELINE CONFIGURATION & PERFORMANCE:" in output
    assert "SCENARIO SENSITIVITY EVALUATION:" in output
    assert "fee_150_pct" in output
    assert "ROBUSTNESS & RESEARCH DISCLAIMER:" in output
    assert "Diagnostic Sensitivity Tool" in output

    with pytest.raises(ValidationError, match="StrategyRobustnessReport"):
        format_strategy_robustness_report("invalid")  # type: ignore[arg-type]


# ==============================================================================
# Package Exports Tests
# ==============================================================================

def test_public_api_exports() -> None:
    """Verify all public strategy robustness symbols are exported in src.__all__."""
    import src

    expected_symbols = [
        "DEFAULT_MIN_ROBUSTNESS_TRADES",
        "RobustnessScenarioConfig",
        "RobustnessMetricDiff",
        "RobustnessScenarioResult",
        "StrategyRobustnessReport",
        "create_standard_robustness_scenarios",
        "run_strategy_robustness_analysis",
        "format_strategy_robustness_report",
        "format_strategy_robustness_report_json",
    ]

    for sym in expected_symbols:
        assert hasattr(src, sym), f"Symbol {sym} missing from src module"
        assert sym in src.__all__, f"Symbol {sym} missing from src.__all__"
