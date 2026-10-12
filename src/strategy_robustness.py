"""Strategy Robustness Testing Module.

Deterministic, offline diagnostic research tool evaluating whether backtested
trading strategy results remain reasonably stable under controlled changes to
strategy parameters (e.g. RSI thresholds) and trading friction assumptions
(fee rates and slippage).

This module provides transparent scenario comparisons versus baseline without
automated parameter optimization, curve-fitting, or live trading claims.
"""

from __future__ import annotations

import json
import math
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Sequence

from src.backtest import BacktestConfig, BacktestEngine, BacktestResult
from src.candlestick import Candle
from src.indicators import validate_candle_series
from src.market_data import ValidationError
from src.risk_metrics import RiskMetrics, calculate_risk_metrics_from_backtest
from src.signals import SignalEngine

# Default minimum completed trades required for sample sufficiency
DEFAULT_MIN_ROBUSTNESS_TRADES: int = 5


# ==============================================================================
# Domain Data Structures
# ==============================================================================

@dataclass(frozen=True)
class RobustnessScenarioConfig:
    """Immutable configuration definition for a robustness testing scenario."""

    scenario_id: str
    description: str
    backtest_config: BacktestConfig
    signal_engine: SignalEngine | None = None

    def __post_init__(self) -> None:
        """Validate scenario configuration invariants."""
        if not isinstance(self.scenario_id, str) or not self.scenario_id.strip():
            raise ValidationError(
                f"scenario_id must be non-empty str, got {self.scenario_id!r}."
            )
        object.__setattr__(self, "scenario_id", self.scenario_id.strip())

        if not isinstance(self.description, str) or not self.description.strip():
            raise ValidationError(
                f"description must be non-empty str, got {self.description!r}."
            )
        object.__setattr__(self, "description", self.description.strip())

        if not isinstance(self.backtest_config, BacktestConfig):
            raise ValidationError(
                f"Expected BacktestConfig instance for backtest_config, got {type(self.backtest_config).__name__}."
            )

        if self.signal_engine is not None and not isinstance(self.signal_engine, SignalEngine):
            raise ValidationError(
                f"Expected SignalEngine instance or None for signal_engine, got {type(self.signal_engine).__name__}."
            )


@dataclass(frozen=True)
class RobustnessMetricDiff:
    """Immutable difference of key metrics between a scenario and the baseline."""

    net_pnl_diff: float
    return_pct_diff: float
    max_drawdown_diff_pct: float
    trade_count_diff: int
    win_rate_diff_pct: float | None
    profit_factor_diff: float | None
    fees_paid_diff: float
    slippage_cost_diff: float

    def __post_init__(self) -> None:
        """Validate metric diff fields."""
        for name, val in (
            ("net_pnl_diff", self.net_pnl_diff),
            ("return_pct_diff", self.return_pct_diff),
            ("max_drawdown_diff_pct", self.max_drawdown_diff_pct),
            ("fees_paid_diff", self.fees_paid_diff),
            ("slippage_cost_diff", self.slippage_cost_diff),
        ):
            if isinstance(val, bool) or not isinstance(val, (int, float)) or not math.isfinite(val):
                raise ValidationError(f"{name} must be finite float, got {val!r}.")
            object.__setattr__(self, name, float(val))

        if isinstance(self.trade_count_diff, bool) or not isinstance(self.trade_count_diff, int):
            raise ValidationError(f"trade_count_diff must be int, got {self.trade_count_diff!r}.")

        for name, val in (
            ("win_rate_diff_pct", self.win_rate_diff_pct),
            ("profit_factor_diff", self.profit_factor_diff),
        ):
            if val is not None:
                if isinstance(val, bool) or not isinstance(val, (int, float)) or not math.isfinite(val):
                    raise ValidationError(f"{name} must be finite float or None, got {val!r}.")
                object.__setattr__(self, name, float(val))

    def to_dict(self) -> dict[str, Any]:
        """Return dictionary representation of metric differences."""
        return {
            "net_pnl_diff": self.net_pnl_diff,
            "return_pct_diff": self.return_pct_diff,
            "max_drawdown_diff_pct": self.max_drawdown_diff_pct,
            "trade_count_diff": self.trade_count_diff,
            "win_rate_diff_pct": self.win_rate_diff_pct,
            "profit_factor_diff": self.profit_factor_diff,
            "fees_paid_diff": self.fees_paid_diff,
            "slippage_cost_diff": self.slippage_cost_diff,
        }


@dataclass(frozen=True)
class RobustnessScenarioResult:
    """Immutable execution outcome of a robustness test scenario."""

    scenario_id: str
    description: str
    status: str  # "SUCCESS" or "FAILED"
    config: RobustnessScenarioConfig
    backtest_result: BacktestResult | None
    risk_metrics: RiskMetrics | None
    metric_diff: RobustnessMetricDiff | None
    error_message: str | None
    is_sufficient_sample: bool

    def __post_init__(self) -> None:
        """Validate scenario result invariants."""
        if not isinstance(self.scenario_id, str) or not self.scenario_id:
            raise ValidationError(f"scenario_id must be non-empty str, got {self.scenario_id!r}.")
        if not isinstance(self.description, str) or not self.description:
            raise ValidationError(f"description must be non-empty str, got {self.description!r}.")
        if self.status not in ("SUCCESS", "FAILED"):
            raise ValidationError(f"status must be 'SUCCESS' or 'FAILED', got {self.status!r}.")
        if not isinstance(self.config, RobustnessScenarioConfig):
            raise ValidationError(
                f"Expected RobustnessScenarioConfig for config, got {type(self.config).__name__}."
            )
        if not isinstance(self.is_sufficient_sample, bool):
            raise ValidationError(
                f"is_sufficient_sample must be bool, got {type(self.is_sufficient_sample).__name__}."
            )

        if self.status == "SUCCESS":
            if self.backtest_result is None or not isinstance(self.backtest_result, BacktestResult):
                raise ValidationError("backtest_result must be a BacktestResult when status is 'SUCCESS'.")
            if self.risk_metrics is None or not isinstance(self.risk_metrics, RiskMetrics):
                raise ValidationError("risk_metrics must be a RiskMetrics when status is 'SUCCESS'.")
            if self.metric_diff is None or not isinstance(self.metric_diff, RobustnessMetricDiff):
                raise ValidationError("metric_diff must be a RobustnessMetricDiff when status is 'SUCCESS'.")
            if self.error_message is not None:
                raise ValidationError("error_message must be None when status is 'SUCCESS'.")
        else:  # FAILED
            if self.error_message is None or not isinstance(self.error_message, str) or not self.error_message:
                raise ValidationError("error_message must be non-empty str when status is 'FAILED'.")
            if self.backtest_result is not None:
                raise ValidationError("backtest_result must be None when status is 'FAILED'.")
            if self.risk_metrics is not None:
                raise ValidationError("risk_metrics must be None when status is 'FAILED'.")
            if self.metric_diff is not None:
                raise ValidationError("metric_diff must be None when status is 'FAILED'.")
            if self.is_sufficient_sample is not False:
                raise ValidationError("is_sufficient_sample must be False when status is 'FAILED'.")

    def to_dict(self) -> dict[str, Any]:
        """Return dictionary representation of scenario outcome."""
        res: dict[str, Any] = {
            "scenario_id": self.scenario_id,
            "description": self.description,
            "status": self.status,
            "is_sufficient_sample": self.is_sufficient_sample,
            "config": {
                "initial_capital": self.config.backtest_config.initial_capital,
                "fee_rate": self.config.backtest_config.fee_rate,
                "slippage_rate": self.config.backtest_config.slippage_rate,
                "trade_allocation": self.config.backtest_config.trade_allocation,
            },
        }
        if (
            self.status == "SUCCESS"
            and self.backtest_result is not None
            and self.risk_metrics is not None
            and self.metric_diff is not None
        ):
            res["metrics"] = {
                "total_net_pnl": self.backtest_result.total_net_pnl,
                "total_return_pct": self.backtest_result.total_return_pct,
                "max_drawdown_pct": self.backtest_result.max_drawdown_pct,
                "total_completed_trades": self.backtest_result.total_completed_trades,
                "winning_trades": self.backtest_result.winning_trades,
                "losing_trades": self.backtest_result.losing_trades,
                "win_rate_pct": self.risk_metrics.win_rate_pct,
                "profit_factor": self.risk_metrics.profit_factor,
                "total_fees": self.backtest_result.total_fees,
                "total_slippage_cost": self.backtest_result.total_slippage_cost,
            }
            res["metric_diff"] = self.metric_diff.to_dict()
            res["error_message"] = None
        else:
            res["metrics"] = None
            res["metric_diff"] = None
            res["error_message"] = self.error_message
        return res


@dataclass(frozen=True)
class StrategyRobustnessReport:
    """Immutable aggregate strategy robustness analysis report."""

    symbol: str
    timeframe: str
    start_time: int
    end_time: int
    candle_count: int
    min_trade_count: int
    baseline_config: BacktestConfig
    baseline_result: BacktestResult
    baseline_risk_metrics: RiskMetrics
    baseline_is_sufficient: bool
    scenario_results: tuple[RobustnessScenarioResult, ...]

    def __post_init__(self) -> None:
        """Enforce immutability and validate invariants."""
        if not isinstance(self.symbol, str) or not self.symbol:
            raise ValidationError(f"symbol must be non-empty str, got {self.symbol!r}.")
        if not isinstance(self.timeframe, str) or not self.timeframe:
            raise ValidationError(f"timeframe must be non-empty str, got {self.timeframe!r}.")
        if isinstance(self.start_time, bool) or not isinstance(self.start_time, int) or self.start_time <= 0:
            raise ValidationError(f"start_time must be positive int, got {self.start_time!r}.")
        if isinstance(self.end_time, bool) or not isinstance(self.end_time, int) or self.end_time < self.start_time:
            raise ValidationError(f"end_time must be >= start_time, got {self.end_time!r}.")
        if isinstance(self.candle_count, bool) or not isinstance(self.candle_count, int) or self.candle_count < 1:
            raise ValidationError(f"candle_count must be positive int, got {self.candle_count!r}.")
        if isinstance(self.min_trade_count, bool) or not isinstance(self.min_trade_count, int) or self.min_trade_count < 1:
            raise ValidationError(f"min_trade_count must be positive int, got {self.min_trade_count!r}.")

        if not isinstance(self.baseline_config, BacktestConfig):
            raise ValidationError(
                f"Expected BacktestConfig for baseline_config, got {type(self.baseline_config).__name__}."
            )
        if not isinstance(self.baseline_result, BacktestResult):
            raise ValidationError(
                f"Expected BacktestResult for baseline_result, got {type(self.baseline_result).__name__}."
            )
        if not isinstance(self.baseline_risk_metrics, RiskMetrics):
            raise ValidationError(
                f"Expected RiskMetrics for baseline_risk_metrics, got {type(self.baseline_risk_metrics).__name__}."
            )

        expected_sufficient = self.baseline_result.total_completed_trades >= self.min_trade_count
        if not isinstance(self.baseline_is_sufficient, bool) or self.baseline_is_sufficient != expected_sufficient:
            raise ValidationError(
                f"baseline_is_sufficient must match (completed_trades >= min_trade_count), "
                f"expected {expected_sufficient}, got {self.baseline_is_sufficient!r}."
            )

        object.__setattr__(self, "scenario_results", tuple(self.scenario_results))
        for i, item in enumerate(self.scenario_results):
            if not isinstance(item, RobustnessScenarioResult):
                raise ValidationError(
                    f"scenario_results item at index {i} must be RobustnessScenarioResult, got {type(item).__name__}."
                )

    def to_dict(self) -> dict[str, Any]:
        """Return complete dictionary representation of the report."""
        return {
            "symbol": self.symbol,
            "timeframe": self.timeframe,
            "start_time": self.start_time,
            "end_time": self.end_time,
            "candle_count": self.candle_count,
            "min_trade_count": self.min_trade_count,
            "baseline": {
                "config": {
                    "initial_capital": self.baseline_config.initial_capital,
                    "fee_rate": self.baseline_config.fee_rate,
                    "slippage_rate": self.baseline_config.slippage_rate,
                    "trade_allocation": self.baseline_config.trade_allocation,
                },
                "is_sufficient_sample": self.baseline_is_sufficient,
                "metrics": {
                    "total_net_pnl": self.baseline_result.total_net_pnl,
                    "total_return_pct": self.baseline_result.total_return_pct,
                    "max_drawdown_pct": self.baseline_result.max_drawdown_pct,
                    "total_completed_trades": self.baseline_result.total_completed_trades,
                    "winning_trades": self.baseline_result.winning_trades,
                    "losing_trades": self.baseline_result.losing_trades,
                    "win_rate_pct": self.baseline_risk_metrics.win_rate_pct,
                    "profit_factor": self.baseline_risk_metrics.profit_factor,
                    "total_fees": self.baseline_result.total_fees,
                    "total_slippage_cost": self.baseline_result.total_slippage_cost,
                },
            },
            "scenarios": [s.to_dict() for s in self.scenario_results],
        }

    def to_json(self, indent: int | None = 2) -> str:
        """Deterministic JSON string representation with allow_nan=False."""
        return format_strategy_robustness_report_json(self, indent=indent)


# ==============================================================================
# Scenario Generation & Execution
# ==============================================================================

def create_standard_robustness_scenarios(
    baseline_backtest_config: BacktestConfig | None = None,
    baseline_signal_engine: SignalEngine | None = None,
) -> tuple[RobustnessScenarioConfig, ...]:
    """Generate deterministic standard cost and parameter sensitivity scenarios.

    Scenarios created:
    1. 'baseline': Exact baseline parameters (for baseline equivalence validation).
    2. 'fee_150_pct': 1.5x fee rate (only if baseline fee_rate > 0.0).
    3. 'fee_200_pct': 2.0x fee rate (only if baseline fee_rate > 0.0).
    4. 'slippage_200_pct': 2.0x slippage rate (only if baseline slippage_rate > 0.0).
    5. 'stress_costs': Combined 2.0x fee rate and 2.0x slippage rate (only if both > 0.0).
    6. 'rsi_35_65': Restricted RSI thresholds (oversold 35.0, overbought 65.0; narrower signal zones).
    7. 'rsi_25_75': Expanded RSI thresholds (oversold 25.0, overbought 75.0; wider signal zones).

    Zero-Cost Handling:
    When baseline fee_rate is 0.0 or slippage_rate is 0.0, multiplying by a stress factor yields 0.0.
    Rather than fabricating an arbitrary exchange fee or falsely claiming stress testing,
    cost-scaling scenarios for zero-cost baselines are marked unsupported and omitted.

    Args:
        baseline_backtest_config: Optional baseline BacktestConfig. Defaults to BacktestConfig().
        baseline_signal_engine: Optional baseline SignalEngine. Defaults to SignalEngine().

    Returns:
        Deterministic tuple of validated RobustnessScenarioConfig instances.

    Raises:
        ValidationError: If input configurations are invalid.
    """
    if baseline_backtest_config is not None:
        if not isinstance(baseline_backtest_config, BacktestConfig):
            raise ValidationError(
                f"Expected BacktestConfig instance for baseline_backtest_config, got {type(baseline_backtest_config).__name__}."
            )
        b_cfg = baseline_backtest_config
    else:
        b_cfg = BacktestConfig()

    if baseline_signal_engine is not None:
        if not isinstance(baseline_signal_engine, SignalEngine):
            raise ValidationError(
                f"Expected SignalEngine instance for baseline_signal_engine, got {type(baseline_signal_engine).__name__}."
            )
        s_eng = baseline_signal_engine
    else:
        s_eng = SignalEngine()

    scenarios: list[RobustnessScenarioConfig] = []

    # 1. Baseline scenario
    scenarios.append(
        RobustnessScenarioConfig(
            scenario_id="baseline",
            description="Baseline strategy parameters and cost assumptions",
            backtest_config=b_cfg,
            signal_engine=s_eng,
        )
    )

    # 2. Fee rate scaling (1.5x and 2.0x) - only supported when baseline fee > 0.0
    if b_cfg.fee_rate > 0.0:
        fee_150 = b_cfg.fee_rate * 1.5
        fee_200 = b_cfg.fee_rate * 2.0
        scenarios.append(
            RobustnessScenarioConfig(
                scenario_id="fee_150_pct",
                description=f"Fee rate increased by 1.5x ({fee_150:.6f})",
                backtest_config=BacktestConfig(
                    initial_capital=b_cfg.initial_capital,
                    fee_rate=fee_150,
                    slippage_rate=b_cfg.slippage_rate,
                    trade_allocation=b_cfg.trade_allocation,
                ),
                signal_engine=s_eng,
            )
        )
        scenarios.append(
            RobustnessScenarioConfig(
                scenario_id="fee_200_pct",
                description=f"Fee rate increased by 2.0x ({fee_200:.6f})",
                backtest_config=BacktestConfig(
                    initial_capital=b_cfg.initial_capital,
                    fee_rate=fee_200,
                    slippage_rate=b_cfg.slippage_rate,
                    trade_allocation=b_cfg.trade_allocation,
                ),
                signal_engine=s_eng,
            )
        )

    # 3. Slippage rate scaling (2.0x) - only supported when baseline slippage > 0.0
    if b_cfg.slippage_rate > 0.0:
        slip_200 = b_cfg.slippage_rate * 2.0
        scenarios.append(
            RobustnessScenarioConfig(
                scenario_id="slippage_200_pct",
                description=f"Slippage rate increased by 2.0x ({slip_200:.6f})",
                backtest_config=BacktestConfig(
                    initial_capital=b_cfg.initial_capital,
                    fee_rate=b_cfg.fee_rate,
                    slippage_rate=slip_200,
                    trade_allocation=b_cfg.trade_allocation,
                ),
                signal_engine=s_eng,
            )
        )

    # 4. Combined cost stress - only supported when both fee > 0.0 and slippage > 0.0
    if b_cfg.fee_rate > 0.0 and b_cfg.slippage_rate > 0.0:
        fee_200 = b_cfg.fee_rate * 2.0
        slip_200 = b_cfg.slippage_rate * 2.0
        scenarios.append(
            RobustnessScenarioConfig(
                scenario_id="stress_costs",
                description=f"Combined stress: 2.0x fees ({fee_200:.6f}) and 2.0x slippage ({slip_200:.6f})",
                backtest_config=BacktestConfig(
                    initial_capital=b_cfg.initial_capital,
                    fee_rate=fee_200,
                    slippage_rate=slip_200,
                    trade_allocation=b_cfg.trade_allocation,
                ),
                signal_engine=s_eng,
            )
        )

    # 5. Parameter Perturbation: Alternative RSI thresholds
    # Restricted RSI thresholds (35.0 / 65.0) -> narrows buy window (50, 65] and sell window [35, 50)
    restricted_engine = SignalEngine(
        analyzer=s_eng.analyzer,
        rsi_oversold=35.0,
        rsi_overbought=65.0,
        max_data_age_seconds=s_eng.max_data_age_seconds,
    )
    scenarios.append(
        RobustnessScenarioConfig(
            scenario_id="rsi_35_65",
            description="Restricted RSI thresholds (oversold 35.0, overbought 65.0; narrower signal zones)",
            backtest_config=b_cfg,
            signal_engine=restricted_engine,
        )
    )

    # Expanded RSI thresholds (25.0 / 75.0) -> widens buy window (50, 75] and sell window [25, 50)
    expanded_engine = SignalEngine(
        analyzer=s_eng.analyzer,
        rsi_oversold=25.0,
        rsi_overbought=75.0,
        max_data_age_seconds=s_eng.max_data_age_seconds,
    )
    scenarios.append(
        RobustnessScenarioConfig(
            scenario_id="rsi_25_75",
            description="Expanded RSI thresholds (oversold 25.0, overbought 75.0; wider signal zones)",
            backtest_config=b_cfg,
            signal_engine=expanded_engine,
        )
    )

    return tuple(scenarios)


def run_strategy_robustness_analysis(
    candles: Sequence[Candle],
    baseline_engine: BacktestEngine | None = None,
    scenarios: Sequence[RobustnessScenarioConfig] | None = None,
    min_trade_count: int = DEFAULT_MIN_ROBUSTNESS_TRADES,
) -> StrategyRobustnessReport:
    """Execute historical strategy robustness analysis across defined scenarios.

    Runs baseline backtest and all scenario backtests over the exact same immutable
    candle sequence without lookahead bias, computing performance diffs and sample
    sufficiency indicators.

    Args:
        candles: Chronological sequence of validated closed Candle instances.
        baseline_engine: Optional baseline BacktestEngine. Defaults to BacktestEngine().
        scenarios: Optional sequence of RobustnessScenarioConfig instances.
            Defaults to create_standard_robustness_scenarios().
        min_trade_count: Minimum completed trades required for sample sufficiency (default: 5).

    Returns:
        Immutable StrategyRobustnessReport.

    Raises:
        ValidationError: On empty/invalid candles, non-integer/invalid min_trade_count,
            duplicate scenario IDs, or incompatible scenario baseline capital.
    """
    # 1. Validate candles sequence
    if not candles:
        raise ValidationError("Candle sequence cannot be empty for robustness testing.")
    if (
        isinstance(candles, (str, bytes, bytearray, dict))
        or not hasattr(candles, "__iter__")
    ):
        raise ValidationError(f"Candles must be an iterable sequence, got {type(candles).__name__}.")

    validate_candle_series(candles)

    first_candle = candles[0]
    symbol = first_candle.symbol
    timeframe = first_candle.timeframe
    start_time = first_candle.open_time
    end_time = candles[-1].close_time

    for i, c in enumerate(candles):
        if not isinstance(c, Candle):
            raise ValidationError(f"Item at index {i} must be a Candle, got {type(c).__name__}.")
        if c.symbol != symbol:
            raise ValidationError(f"Inconsistent symbol at index {i}: expected {symbol!r}, got {c.symbol!r}.")
        if c.timeframe != timeframe:
            raise ValidationError(f"Inconsistent timeframe at index {i}: expected {timeframe!r}, got {c.timeframe!r}.")
        if not c.is_closed:
            raise ValidationError(f"Candle at index {i} is not closed.")

    # 2. Validate min_trade_count
    if (
        isinstance(min_trade_count, bool)
        or not isinstance(min_trade_count, int)
        or min_trade_count < 1
    ):
        raise ValidationError(
            f"min_trade_count must be positive integer >= 1, got {min_trade_count!r}."
        )

    # 3. Validate and resolve baseline engine
    if baseline_engine is not None:
        if not isinstance(baseline_engine, BacktestEngine):
            raise ValidationError(
                f"Expected BacktestEngine instance for baseline_engine, got {type(baseline_engine).__name__}."
            )
        base_eng = baseline_engine
    else:
        base_eng = BacktestEngine()

    # 4. Execute baseline backtest
    baseline_result = base_eng.run(candles)
    baseline_risk_metrics = calculate_risk_metrics_from_backtest(baseline_result)
    baseline_is_sufficient = baseline_result.total_completed_trades >= min_trade_count

    # 5. Resolve and validate scenarios
    resolved_scenarios: tuple[RobustnessScenarioConfig, ...]
    if scenarios is None:
        resolved_scenarios = create_standard_robustness_scenarios(
            base_eng.config, base_eng.signal_engine
        )
    else:
        if (
            isinstance(scenarios, (str, bytes, bytearray, dict))
            or not hasattr(scenarios, "__iter__")
        ):
            raise ValidationError(f"scenarios must be a sequence, got {type(scenarios).__name__}.")
        scen_list = list(scenarios)
        if not scen_list:
            raise ValidationError("scenarios sequence cannot be empty.")
        for i, s in enumerate(scen_list):
            if not isinstance(s, RobustnessScenarioConfig):
                raise ValidationError(
                    f"Item at index {i} in scenarios must be RobustnessScenarioConfig, got {type(s).__name__}."
                )
        resolved_scenarios = tuple(scen_list)

    # Enforce unique scenario IDs
    seen_ids: set[str] = set()
    for s in resolved_scenarios:
        if s.scenario_id in seen_ids:
            raise ValidationError(f"Duplicate scenario_id detected: {s.scenario_id!r}.")
        seen_ids.add(s.scenario_id)

    # Enforce compatible initial_capital
    for s in resolved_scenarios:
        if not math.isclose(
            s.backtest_config.initial_capital,
            base_eng.config.initial_capital,
            rel_tol=1e-9,
            abs_tol=1e-12,
        ):
            raise ValidationError(
                f"Incompatible initial_capital in scenario {s.scenario_id!r}: "
                f"expected {base_eng.config.initial_capital}, got {s.backtest_config.initial_capital}."
            )

    # 6. Execute scenarios deterministically
    scenario_results: list[RobustnessScenarioResult] = []

    for scenario_cfg in resolved_scenarios:
        try:
            # Instantiate BacktestEngine for this scenario without mutating baseline
            scenario_engine = BacktestEngine(
                signal_engine=scenario_cfg.signal_engine or base_eng.signal_engine,
                config=scenario_cfg.backtest_config,
            )
            scen_result = scenario_engine.run(candles)
            scen_risk = calculate_risk_metrics_from_backtest(scen_result)

            # Compute metric differentials
            pnl_diff = scen_result.total_net_pnl - baseline_result.total_net_pnl
            return_diff = scen_result.total_return_pct - baseline_result.total_return_pct
            dd_diff = scen_result.max_drawdown_pct - baseline_result.max_drawdown_pct
            trades_diff = scen_result.total_completed_trades - baseline_result.total_completed_trades

            win_rate_diff = (
                scen_result.win_rate - baseline_result.win_rate
                if scen_result.win_rate is not None and baseline_result.win_rate is not None
                else None
            )
            profit_factor_diff = (
                scen_result.profit_factor - baseline_result.profit_factor
                if scen_result.profit_factor is not None and baseline_result.profit_factor is not None
                else None
            )
            fees_diff = scen_result.total_fees - baseline_result.total_fees
            slippage_diff = scen_result.total_slippage_cost - baseline_result.total_slippage_cost

            diff_obj = RobustnessMetricDiff(
                net_pnl_diff=pnl_diff,
                return_pct_diff=return_diff,
                max_drawdown_diff_pct=dd_diff,
                trade_count_diff=trades_diff,
                win_rate_diff_pct=win_rate_diff,
                profit_factor_diff=profit_factor_diff,
                fees_paid_diff=fees_diff,
                slippage_cost_diff=slippage_diff,
            )

            scenario_results.append(
                RobustnessScenarioResult(
                    scenario_id=scenario_cfg.scenario_id,
                    description=scenario_cfg.description,
                    status="SUCCESS",
                    config=scenario_cfg,
                    backtest_result=scen_result,
                    risk_metrics=scen_risk,
                    metric_diff=diff_obj,
                    error_message=None,
                    is_sufficient_sample=(scen_result.total_completed_trades >= min_trade_count),
                )
            )
        except Exception as exc:
            # Capture failure explicitly without crashing or dropping the scenario
            scenario_results.append(
                RobustnessScenarioResult(
                    scenario_id=scenario_cfg.scenario_id,
                    description=scenario_cfg.description,
                    status="FAILED",
                    config=scenario_cfg,
                    backtest_result=None,
                    risk_metrics=None,
                    metric_diff=None,
                    error_message=str(exc),
                    is_sufficient_sample=False,
                )
            )

    return StrategyRobustnessReport(
        symbol=symbol,
        timeframe=timeframe,
        start_time=start_time,
        end_time=end_time,
        candle_count=len(candles),
        min_trade_count=min_trade_count,
        baseline_config=base_eng.config,
        baseline_result=baseline_result,
        baseline_risk_metrics=baseline_risk_metrics,
        baseline_is_sufficient=baseline_is_sufficient,
        scenario_results=tuple(scenario_results),
    )


# ==============================================================================
# Serialization & Terminal Presentation
# ==============================================================================

def format_strategy_robustness_report(report: StrategyRobustnessReport) -> str:
    """Format strategy robustness report into clean 72-character text presentation.

    Args:
        report: Validated StrategyRobustnessReport instance.

    Returns:
        Structured human-readable terminal string with clear status banners.
    """
    if not isinstance(report, StrategyRobustnessReport):
        raise ValidationError(
            f"Expected StrategyRobustnessReport instance, got {type(report).__name__}."
        )

    dt_start = datetime.fromtimestamp(report.start_time / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    dt_end = datetime.fromtimestamp(report.end_time / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")

    lines: list[str] = [
        "=" * 72,
        "                      STRATEGY ROBUSTNESS REPORT                        ",
        "=" * 72,
        f"Scope: {report.symbol} | {report.timeframe} | Bars: {report.candle_count} | Min Trades: {report.min_trade_count}",
        f"Period: {dt_start} -> {dt_end}",
        "-" * 72,
        "BASELINE CONFIGURATION & PERFORMANCE:",
        f"  Capital: {report.baseline_config.initial_capital:,.2f} USDT | Allocation: {report.baseline_config.trade_allocation * 100:.1f}%",
        f"  Fee Rate: {report.baseline_config.fee_rate * 100:.4f}% | Slippage Rate: {report.baseline_config.slippage_rate * 100:.4f}%",
        f"  Net PnL: {report.baseline_result.total_net_pnl:+,.2f} USDT ({report.baseline_result.total_return_pct:+.2f}%) | Max DD: {report.baseline_result.max_drawdown_pct:.2f}%",
        f"  Trades: {report.baseline_result.total_completed_trades} (Wins: {report.baseline_result.winning_trades} | Losses: {report.baseline_result.losing_trades} | Breakeven: {report.baseline_risk_metrics.breakeven_trades})",
        (
            f"  Win Rate: {report.baseline_risk_metrics.win_rate_pct:.2f}%"
            if report.baseline_risk_metrics.win_rate_pct is not None
            else "  Win Rate: N/A"
        )
        + (
            f" | Profit Factor: {report.baseline_risk_metrics.profit_factor:.2f}"
            if report.baseline_risk_metrics.profit_factor is not None
            else " | Profit Factor: N/A"
        ),
        f"  Frictions: Fees {report.baseline_result.total_fees:,.2f} USDT | Slippage {report.baseline_result.total_slippage_cost:,.2f} USDT",
        (
            f"  Sample Sufficiency: SUFFICIENT (N >= {report.min_trade_count})"
            if report.baseline_is_sufficient
            else f"  Sample Sufficiency: INSUFFICIENT DATA (N={report.baseline_result.total_completed_trades} < {report.min_trade_count})"
        ),
        "-" * 72,
        "SCENARIO SENSITIVITY EVALUATION:",
    ]

    for idx, s in enumerate(report.scenario_results, start=1):
        lines.append(f"[{idx}] {s.scenario_id}: {s.description}")

        if s.status == "FAILED":
            lines.append(f"    Status: FAILED [ERROR: {s.error_message}]")
            lines.append("    Sample: INSUFFICIENT (Execution Failed)")
            lines.append("")
            continue

        assert s.backtest_result is not None
        assert s.metric_diff is not None
        assert s.risk_metrics is not None

        sample_tag = (
            f"SUFFICIENT (N={s.backtest_result.total_completed_trades})"
            if s.is_sufficient_sample
            else f"INSUFFICIENT (N={s.backtest_result.total_completed_trades} < {report.min_trade_count})"
        )
        lines.append(f"    Status: SUCCESS | Sample: {sample_tag}")

        lines.append(
            f"    Net PnL: {s.backtest_result.total_net_pnl:+,.2f} USDT ({s.backtest_result.total_return_pct:+.2f}%) "
            f"[Δ PnL: {s.metric_diff.net_pnl_diff:+,.2f} | Δ Ret: {s.metric_diff.return_pct_diff:+.2f}%]"
        )
        lines.append(
            f"    Max DD: {s.backtest_result.max_drawdown_pct:.2f}% [Δ DD: {s.metric_diff.max_drawdown_diff_pct:+.2f}%] | "
            f"Trades: {s.backtest_result.total_completed_trades} [Δ Trades: {s.metric_diff.trade_count_diff:+d}]"
        )

        wr_str = f"{s.risk_metrics.win_rate_pct:.2f}%" if s.risk_metrics.win_rate_pct is not None else "N/A"
        wr_diff_str = (
            f"[Δ WR: {s.metric_diff.win_rate_diff_pct:+.2f}%]"
            if s.metric_diff.win_rate_diff_pct is not None
            else "[Δ WR: N/A]"
        )
        pf_str = f"{s.risk_metrics.profit_factor:.2f}" if s.risk_metrics.profit_factor is not None else "N/A"
        pf_diff_str = (
            f"[Δ PF: {s.metric_diff.profit_factor_diff:+.2f}]"
            if s.metric_diff.profit_factor_diff is not None
            else "[Δ PF: N/A]"
        )
        lines.append(f"    Win Rate: {wr_str} {wr_diff_str} | Profit Factor: {pf_str} {pf_diff_str}")

        lines.append(
            f"    Fees: {s.backtest_result.total_fees:,.2f} USDT [Δ Fees: {s.metric_diff.fees_paid_diff:+,.2f}] | "
            f"Slippage: {s.backtest_result.total_slippage_cost:,.2f} USDT [Δ Slip: {s.metric_diff.slippage_cost_diff:+,.2f}]"
        )
        lines.append("")

    lines.extend([
        "=" * 72,
        "ROBUSTNESS & RESEARCH DISCLAIMER:",
        "- Diagnostic Sensitivity Tool: Evaluates whether backtested strategy",
        "  results remain reasonably stable under controlled variations in trading",
        "  frictions and parameters. This is NOT an automated optimizer.",
        "- Past Performance Is No Guarantee: Historical simulation resilience",
        "  does not predict future profitability, live market execution, spreads,",
        "  order book depth depletion, or exchange latency.",
        f"- Small Sample Caution: Scenarios with completed trades N < {report.min_trade_count}",
        "  lack statistical power; variance in results may reflect market noise.",
        "=" * 72,
    ])

    return "\n".join(lines)


def format_strategy_robustness_report_json(
    report: StrategyRobustnessReport,
    indent: int | None = 2,
) -> str:
    """Format strategy robustness report into deterministic JSON string.

    Uses allow_nan=False to prevent invalid JSON tokens and ensures clean null representation.

    Args:
        report: Validated StrategyRobustnessReport instance.
        indent: Optional JSON indentation level (default: 2).

    Returns:
        Deterministic JSON string.

    Raises:
        ValidationError: If report is not a StrategyRobustnessReport.
        ValueError: If non-finite numbers are encountered.
    """
    if not isinstance(report, StrategyRobustnessReport):
        raise ValidationError(
            f"Expected StrategyRobustnessReport instance, got {type(report).__name__}."
        )

    return json.dumps(report.to_dict(), indent=indent, allow_nan=False)
