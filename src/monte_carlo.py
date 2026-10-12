"""Monte Carlo Simulation & Sequence Risk Analysis Module.

Evaluates trade sequence risk, path dependency, drawdown distributions,
probability of drawdown breach, and ruin probability over completed backtest
trades and walk-forward evaluations using deterministic resampling.
"""

from __future__ import annotations

import json
import math
import random
from dataclasses import dataclass
from typing import Any, Sequence

from src.backtest import BacktestResult, HypotheticalTrade
from src.market_data import ValidationError
from src.walk_forward import OutOfSampleSplitResult, WalkForwardReport

DEFAULT_MONTE_CARLO_SIMULATIONS: int = 1_000
DEFAULT_MONTE_CARLO_SEED: int = 42
DEFAULT_MIN_MONTE_CARLO_TRADES: int = 10
DEFAULT_DRAWDOWN_THRESHOLDS: tuple[float, ...] = (10.0, 15.0, 20.0, 25.0, 30.0)
DEFAULT_CONFIDENCE_LEVELS: tuple[float, ...] = (0.50, 0.75, 0.90, 0.95, 0.99)
VALID_MONTE_CARLO_METHODS: tuple[str, ...] = ("shuffle", "bootstrap")
VALID_EQUITY_MODELS: tuple[str, ...] = ("dollar_pnl", "return_pct")


# ==============================================================================
# Domain Data Structures
# ==============================================================================

@dataclass(frozen=True)
class MonteCarloQuantiles:
    """Immutable distribution quantiles at standard percentiles (p50, p75, p90, p95, p99)."""

    p50: float | None
    p75: float | None
    p90: float | None
    p95: float | None
    p99: float | None

    def __post_init__(self) -> None:
        """Validate quantile invariants."""
        vals = [self.p50, self.p75, self.p90, self.p95, self.p99]
        names = ["p50", "p75", "p90", "p95", "p99"]

        # All must be float or all must be None
        if all(v is None for v in vals):
            return

        for name, v in zip(names, vals, strict=True):
            if v is None:
                raise ValidationError(f"Incomplete quantiles: {name} is None while others are populated.")
            if isinstance(v, bool) or not isinstance(v, (int, float)) or not math.isfinite(v):
                raise ValidationError(f"{name} must be finite float, got {v!r}.")
            object.__setattr__(self, name, float(v))

    def to_dict(self) -> dict[str, float | None]:
        """Return dictionary representation of quantiles."""
        return {
            "p50": self.p50,
            "p75": self.p75,
            "p90": self.p90,
            "p95": self.p95,
            "p99": self.p99,
        }


@dataclass(frozen=True)
class DrawdownBreachProbability:
    """Empirical probability of maximum drawdown meeting or exceeding a specific risk threshold."""

    threshold_pct: float
    breach_count: int
    probability_pct: float | None

    def __post_init__(self) -> None:
        """Validate breach probability invariants."""
        if (
            isinstance(self.threshold_pct, bool)
            or not isinstance(self.threshold_pct, (int, float))
            or not math.isfinite(self.threshold_pct)
            or self.threshold_pct <= 0.0
        ):
            raise ValidationError(
                f"threshold_pct must be positive finite float, got {self.threshold_pct!r}."
            )
        object.__setattr__(self, "threshold_pct", float(self.threshold_pct))

        if (
            isinstance(self.breach_count, bool)
            or not isinstance(self.breach_count, int)
            or self.breach_count < 0
        ):
            raise ValidationError(
                f"breach_count must be non-negative int, got {self.breach_count!r}."
            )

        if self.probability_pct is not None:
            if (
                isinstance(self.probability_pct, bool)
                or not isinstance(self.probability_pct, (int, float))
                or not math.isfinite(self.probability_pct)
                or not (0.0 <= self.probability_pct <= 100.0)
            ):
                raise ValidationError(
                    f"probability_pct must be float in [0.0, 100.0] or None, got {self.probability_pct!r}."
                )
            object.__setattr__(self, "probability_pct", float(self.probability_pct))

    def to_dict(self) -> dict[str, Any]:
        """Return dictionary representation of breach probability."""
        return {
            "threshold_pct": self.threshold_pct,
            "breach_count": self.breach_count,
            "probability_pct": self.probability_pct,
        }


@dataclass(frozen=True)
class MonteCarloSimulationConfig:
    """Immutable configuration for Monte Carlo sequence simulation."""

    num_simulations: int = DEFAULT_MONTE_CARLO_SIMULATIONS
    method: str = "shuffle"
    equity_model: str = "dollar_pnl"
    seed: int | None = DEFAULT_MONTE_CARLO_SEED
    drawdown_thresholds: tuple[float, ...] = DEFAULT_DRAWDOWN_THRESHOLDS
    confidence_levels: tuple[float, ...] = DEFAULT_CONFIDENCE_LEVELS

    def __post_init__(self) -> None:
        """Validate configuration parameters."""
        if (
            isinstance(self.num_simulations, bool)
            or not isinstance(self.num_simulations, int)
            or self.num_simulations < 10
        ):
            raise ValidationError(
                f"num_simulations must be integer >= 10, got {self.num_simulations!r}."
            )

        if self.method not in VALID_MONTE_CARLO_METHODS:
            raise ValidationError(
                f"method must be one of {VALID_MONTE_CARLO_METHODS}, got {self.method!r}."
            )

        if self.equity_model not in VALID_EQUITY_MODELS:
            raise ValidationError(
                f"equity_model must be one of {VALID_EQUITY_MODELS}, got {self.equity_model!r}."
            )

        if self.seed is not None:
            if isinstance(self.seed, bool) or not isinstance(self.seed, int) or self.seed < 0:
                raise ValidationError(f"seed must be non-negative int or None, got {self.seed!r}.")

        # Validate drawdown thresholds (strictly positive, strictly increasing)
        object.__setattr__(self, "drawdown_thresholds", tuple(self.drawdown_thresholds))
        if not self.drawdown_thresholds:
            raise ValidationError("drawdown_thresholds cannot be empty.")
        for i, t in enumerate(self.drawdown_thresholds):
            if isinstance(t, bool) or not isinstance(t, (int, float)) or not math.isfinite(t) or t <= 0.0:
                raise ValidationError(f"drawdown_thresholds item at index {i} must be positive float, got {t!r}.")
        for i in range(len(self.drawdown_thresholds) - 1):
            if self.drawdown_thresholds[i] >= self.drawdown_thresholds[i + 1]:
                raise ValidationError(
                    f"drawdown_thresholds must be strictly increasing, got {self.drawdown_thresholds}."
                )

        # Validate confidence levels (in (0.0, 1.0), strictly increasing)
        object.__setattr__(self, "confidence_levels", tuple(self.confidence_levels))
        if not self.confidence_levels:
            raise ValidationError("confidence_levels cannot be empty.")
        for i, c in enumerate(self.confidence_levels):
            if isinstance(c, bool) or not isinstance(c, (int, float)) or not math.isfinite(c) or not (0.0 < c < 1.0):
                raise ValidationError(f"confidence_levels item at index {i} must be float in (0.0, 1.0), got {c!r}.")
        for i in range(len(self.confidence_levels) - 1):
            if self.confidence_levels[i] >= self.confidence_levels[i + 1]:
                raise ValidationError(
                    f"confidence_levels must be strictly increasing, got {self.confidence_levels}."
                )

    def to_dict(self) -> dict[str, Any]:
        """Return dictionary representation of configuration."""
        return {
            "num_simulations": self.num_simulations,
            "method": self.method,
            "equity_model": self.equity_model,
            "seed": self.seed,
            "drawdown_thresholds": list(self.drawdown_thresholds),
            "confidence_levels": list(self.confidence_levels),
        }


@dataclass(frozen=True)
class MonteCarloSimulationResult:
    """Immutable result of Monte Carlo trade sequence and drawdown risk evaluation."""

    symbol: str
    timeframe: str
    total_trades_analyzed: int
    initial_capital: float
    config: MonteCarloSimulationConfig
    observed_max_drawdown_pct: float | None
    observed_total_return_pct: float | None
    observed_final_capital: float | None
    simulated_drawdown_quantiles: MonteCarloQuantiles
    simulated_return_quantiles: MonteCarloQuantiles
    simulated_final_capital_quantiles: MonteCarloQuantiles
    drawdown_breach_probabilities: tuple[DrawdownBreachProbability, ...]
    ruin_probability_pct: float | None
    worst_case_drawdown_pct: float | None
    best_case_drawdown_pct: float | None
    is_sufficient_sample: bool
    source_type: str

    def __post_init__(self) -> None:
        """Validate result invariants."""
        if not isinstance(self.symbol, str) or not self.symbol:
            raise ValidationError(f"symbol must be non-empty str, got {self.symbol!r}.")
        if not isinstance(self.timeframe, str) or not self.timeframe:
            raise ValidationError(f"timeframe must be non-empty str, got {self.timeframe!r}.")
        if isinstance(self.total_trades_analyzed, bool) or not isinstance(self.total_trades_analyzed, int) or self.total_trades_analyzed < 0:
            raise ValidationError(f"total_trades_analyzed must be non-negative int, got {self.total_trades_analyzed!r}.")
        if isinstance(self.initial_capital, bool) or not isinstance(self.initial_capital, (int, float)) or self.initial_capital <= 0.0:
            raise ValidationError(f"initial_capital must be positive float, got {self.initial_capital!r}.")
        object.__setattr__(self, "initial_capital", float(self.initial_capital))

        if not isinstance(self.config, MonteCarloSimulationConfig):
            raise ValidationError(f"config must be MonteCarloSimulationConfig, got {type(self.config).__name__}.")

        for name, val in (
            ("observed_max_drawdown_pct", self.observed_max_drawdown_pct),
            ("observed_total_return_pct", self.observed_total_return_pct),
            ("observed_final_capital", self.observed_final_capital),
            ("ruin_probability_pct", self.ruin_probability_pct),
            ("worst_case_drawdown_pct", self.worst_case_drawdown_pct),
            ("best_case_drawdown_pct", self.best_case_drawdown_pct),
        ):
            if val is not None:
                if isinstance(val, bool) or not isinstance(val, (int, float)) or not math.isfinite(val):
                    raise ValidationError(f"{name} must be finite float or None, got {val!r}.")
                object.__setattr__(self, name, float(val))

        if not isinstance(self.simulated_drawdown_quantiles, MonteCarloQuantiles):
            raise ValidationError("simulated_drawdown_quantiles must be MonteCarloQuantiles.")
        if not isinstance(self.simulated_return_quantiles, MonteCarloQuantiles):
            raise ValidationError("simulated_return_quantiles must be MonteCarloQuantiles.")
        if not isinstance(self.simulated_final_capital_quantiles, MonteCarloQuantiles):
            raise ValidationError("simulated_final_capital_quantiles must be MonteCarloQuantiles.")

        object.__setattr__(self, "drawdown_breach_probabilities", tuple(self.drawdown_breach_probabilities))
        for item in self.drawdown_breach_probabilities:
            if not isinstance(item, DrawdownBreachProbability):
                raise ValidationError(f"drawdown_breach_probabilities items must be DrawdownBreachProbability, got {type(item).__name__}.")

        if not isinstance(self.is_sufficient_sample, bool):
            raise ValidationError(f"is_sufficient_sample must be bool, got {type(self.is_sufficient_sample).__name__}.")
        if not isinstance(self.source_type, str) or not self.source_type:
            raise ValidationError(f"source_type must be non-empty str, got {self.source_type!r}.")

    def to_dict(self) -> dict[str, Any]:
        """Return dictionary representation of Monte Carlo result."""
        return {
            "symbol": self.symbol,
            "timeframe": self.timeframe,
            "total_trades_analyzed": self.total_trades_analyzed,
            "initial_capital": self.initial_capital,
            "config": self.config.to_dict(),
            "source_type": self.source_type,
            "is_sufficient_sample": self.is_sufficient_sample,
            "observed": {
                "max_drawdown_pct": self.observed_max_drawdown_pct,
                "total_return_pct": self.observed_total_return_pct,
                "final_capital": self.observed_final_capital,
            },
            "simulated": {
                "worst_case_drawdown_pct": self.worst_case_drawdown_pct,
                "best_case_drawdown_pct": self.best_case_drawdown_pct,
                "ruin_probability_pct": self.ruin_probability_pct,
                "drawdown_quantiles": self.simulated_drawdown_quantiles.to_dict(),
                "return_quantiles": self.simulated_return_quantiles.to_dict(),
                "final_capital_quantiles": self.simulated_final_capital_quantiles.to_dict(),
                "drawdown_breach_probabilities": [p.to_dict() for p in self.drawdown_breach_probabilities],
            },
        }

    def to_json(self, indent: int | None = 2) -> str:
        """Deterministic JSON string representation with allow_nan=False."""
        return format_monte_carlo_report_json(self, indent=indent)


# ==============================================================================
# Statistical & Simulation Computation Helpers
# ==============================================================================

def _calculate_quantile(sorted_values: Sequence[float], p: float) -> float:
    """Calculate empirical sample quantile using linear interpolation (type 7).

    Args:
        sorted_values: Sequence of floats sorted in ascending order.
        p: Quantile value in [0.0, 1.0].

    Returns:
        Interpolated quantile float.
    """
    n = len(sorted_values)
    if n == 0:
        raise ValueError("Cannot calculate quantile of empty sequence.")
    if n == 1:
        return float(sorted_values[0])
    if p <= 0.0:
        return float(sorted_values[0])
    if p >= 1.0:
        return float(sorted_values[-1])

    rank = p * (n - 1)
    i = int(math.floor(rank))
    f = rank - i
    if i >= n - 1:
        return float(sorted_values[-1])
    return float((1.0 - f) * sorted_values[i] + f * sorted_values[i + 1])


def _simulate_equity_path(
    trades: Sequence[HypotheticalTrade],
    initial_capital: float,
    equity_model: str,
) -> tuple[float, float, float, bool]:
    """Simulate a single equity path over a sequence of trades.

    Args:
        trades: Sequence of HypotheticalTrade instances in arrival order.
        initial_capital: Starting capital float > 0.0.
        equity_model: "dollar_pnl" (additive) or "return_pct" (compounding).

    Returns:
        Tuple of (final_capital, total_return_pct, max_drawdown_pct, encountered_ruin).
    """
    capital = initial_capital
    peak = capital
    max_drawdown = 0.0
    encountered_ruin = False

    for t in trades:
        if encountered_ruin:
            # Capital is exhausted; subsequent trades cannot be funded
            break

        if equity_model == "dollar_pnl":
            raw_capital = capital + t.net_pnl
            if raw_capital <= 0.0:
                encountered_ruin = True
                capital = 0.0
            else:
                capital = raw_capital
        elif equity_model == "return_pct":
            raw_capital = capital * (1.0 + t.return_pct / 100.0)
            if raw_capital <= 0.0:
                encountered_ruin = True
                capital = 0.0
            else:
                capital = raw_capital
        else:
            raise ValidationError(f"Unknown equity_model: {equity_model!r}")

        if capital > peak:
            peak = capital

        if peak > 0.0:
            step_dd = ((peak - capital) / peak) * 100.0
        else:
            step_dd = 100.0

        if step_dd > max_drawdown:
            max_drawdown = step_dd

    if encountered_ruin:
        max_drawdown = 100.0

    total_return_pct = (
        ((capital - initial_capital) / initial_capital) * 100.0
        if initial_capital > 0.0
        else 0.0
    )

    return capital, total_return_pct, max_drawdown, encountered_ruin


# ==============================================================================
# Core Simulation Engine
# ==============================================================================

def run_monte_carlo_simulation(
    target: BacktestResult | OutOfSampleSplitResult | WalkForwardReport | Sequence[HypotheticalTrade],
    config: MonteCarloSimulationConfig | None = None,
    initial_capital: float | None = None,
    symbol: str | None = None,
    timeframe: str | None = None,
    min_trade_count: int = DEFAULT_MIN_MONTE_CARLO_TRADES,
) -> MonteCarloSimulationResult:
    """Execute deterministic Monte Carlo trade sequence resampling and drawdown risk evaluation.

    Args:
        target: BacktestResult, OutOfSampleSplitResult, WalkForwardReport,
                or a Sequence of HypotheticalTrade instances.
        config: Optional MonteCarloSimulationConfig (defaults to 1,000 shuffle simulations).
        initial_capital: Optional capital override; defaults to target's initial_capital.
        symbol: Optional symbol override; inferred from target if available.
        timeframe: Optional timeframe override; inferred from target if available.
        min_trade_count: Minimum trades required for sample sufficiency (default: 10).

    Returns:
        Immutable MonteCarloSimulationResult.

    Raises:
        ValidationError: On invalid parameters, missing capital, or unsupported input types.
    """
    cfg = config if config is not None else MonteCarloSimulationConfig()
    if not isinstance(cfg, MonteCarloSimulationConfig):
        raise ValidationError(
            f"config must be MonteCarloSimulationConfig, got {type(cfg).__name__}."
        )

    if (
        isinstance(min_trade_count, bool)
        or not isinstance(min_trade_count, int)
        or min_trade_count < 1
    ):
        raise ValidationError(
            f"min_trade_count must be positive int >= 1, got {min_trade_count!r}."
        )

    # 1. Polymorphic Input Extraction & Validation
    resolved_trades: tuple[HypotheticalTrade, ...]
    resolved_capital: float
    resolved_symbol: str
    resolved_timeframe: str
    observed_max_dd: float | None = None
    observed_total_ret: float | None = None
    observed_final_cap: float | None = None
    source_type: str

    if isinstance(target, BacktestResult):
        resolved_trades = target.trades
        resolved_capital = initial_capital if initial_capital is not None else target.initial_capital
        resolved_symbol = symbol if symbol is not None else target.symbol
        resolved_timeframe = timeframe if timeframe is not None else target.timeframe
        observed_max_dd = target.max_drawdown_pct
        observed_total_ret = target.total_return_pct
        observed_final_cap = target.final_capital
        source_type = "BacktestResult"

    elif isinstance(target, OutOfSampleSplitResult):
        oos = target.oos_result
        resolved_trades = oos.trades
        resolved_capital = initial_capital if initial_capital is not None else oos.initial_capital
        resolved_symbol = symbol if symbol is not None else target.symbol
        resolved_timeframe = timeframe if timeframe is not None else target.timeframe
        observed_max_dd = oos.max_drawdown_pct
        observed_total_ret = oos.total_return_pct
        observed_final_cap = oos.final_capital
        source_type = "OutOfSampleSplitResult (OOS)"

    elif isinstance(target, WalkForwardReport):
        if not target.folds:
            raise ValidationError("WalkForwardReport must contain at least one fold.")
        first_cap = target.folds[0].oos_result.initial_capital
        for i, f in enumerate(target.folds):
            if f.oos_result.initial_capital != first_cap:
                raise ValidationError(
                    f"Incompatible initial_capital in WalkForwardReport fold {i}: "
                    f"expected {first_cap}, got {f.oos_result.initial_capital}."
                )

        # Concatenate non-overlapping OOS trades across all folds
        concatenated_trades: list[HypotheticalTrade] = []
        for f in target.folds:
            concatenated_trades.extend(f.oos_result.trades)
        resolved_trades = tuple(concatenated_trades)

        resolved_capital = initial_capital if initial_capital is not None else first_cap
        resolved_symbol = symbol if symbol is not None else target.symbol
        resolved_timeframe = timeframe if timeframe is not None else target.timeframe

        # For WalkForwardReport, observed sequence metrics are reconstructed
        # from concatenating sequential OOS trades from initial_capital
        if resolved_trades:
            c, ret, dd, _ = _simulate_equity_path(resolved_trades, resolved_capital, cfg.equity_model)
            observed_max_dd = dd
            observed_total_ret = ret
            observed_final_cap = c
        else:
            observed_max_dd = 0.0
            observed_total_ret = 0.0
            observed_final_cap = resolved_capital
        source_type = "WalkForwardReport (Concatenated OOS Trades)"

    elif (
        isinstance(target, Sequence)
        and not isinstance(target, (str, bytes, bytearray, dict))
    ):
        raw_list = list(target)
        for i, item in enumerate(raw_list):
            if not isinstance(item, HypotheticalTrade):
                raise ValidationError(
                    f"Trade sequence item at index {i} must be HypotheticalTrade, got {type(item).__name__}."
                )
        resolved_trades = tuple(raw_list)

        if initial_capital is None:
            raise ValidationError(
                "initial_capital must be explicitly provided when passing a raw trade sequence."
            )
        resolved_capital = initial_capital

        if resolved_trades:
            default_sym = resolved_trades[0].symbol
            for i, t in enumerate(resolved_trades):
                if t.symbol != default_sym:
                    raise ValidationError(
                        f"Inconsistent trade symbol at index {i}: expected {default_sym!r}, got {t.symbol!r}."
                    )
            resolved_symbol = symbol if symbol is not None else default_sym
        else:
            resolved_symbol = symbol if symbol is not None else "UNKNOWN"

        resolved_timeframe = timeframe if timeframe is not None else "UNKNOWN"

        if resolved_trades:
            c, ret, dd, _ = _simulate_equity_path(resolved_trades, resolved_capital, cfg.equity_model)
            observed_max_dd = dd
            observed_total_ret = ret
            observed_final_cap = c
        else:
            observed_max_dd = 0.0
            observed_total_ret = 0.0
            observed_final_cap = resolved_capital
        source_type = "Sequence[HypotheticalTrade]"

    else:
        raise ValidationError(
            f"Unsupported target type for Monte Carlo simulation: {type(target).__name__}. "
            f"Expected BacktestResult, OutOfSampleSplitResult, WalkForwardReport, or Sequence[HypotheticalTrade]."
        )

    if (
        isinstance(resolved_capital, bool)
        or not isinstance(resolved_capital, (int, float))
        or not math.isfinite(resolved_capital)
        or resolved_capital <= 0.0
    ):
        raise ValidationError(
            f"initial_capital must be positive finite float, got {resolved_capital!r}."
        )
    resolved_capital = float(resolved_capital)

    total_trades = len(resolved_trades)
    is_sufficient = total_trades >= min_trade_count

    # 2. Zero-Trade Handling (Return explicit unavailable statistics)
    if total_trades == 0:
        empty_quantiles = MonteCarloQuantiles(p50=None, p75=None, p90=None, p95=None, p99=None)
        empty_breach_probs = tuple(
            DrawdownBreachProbability(threshold_pct=t, breach_count=0, probability_pct=None)
            for t in cfg.drawdown_thresholds
        )
        return MonteCarloSimulationResult(
            symbol=resolved_symbol,
            timeframe=resolved_timeframe,
            total_trades_analyzed=0,
            initial_capital=resolved_capital,
            config=cfg,
            observed_max_drawdown_pct=observed_max_dd if observed_max_dd is not None else 0.0,
            observed_total_return_pct=observed_total_ret if observed_total_ret is not None else 0.0,
            observed_final_capital=observed_final_cap if observed_final_cap is not None else resolved_capital,
            simulated_drawdown_quantiles=empty_quantiles,
            simulated_return_quantiles=empty_quantiles,
            simulated_final_capital_quantiles=empty_quantiles,
            drawdown_breach_probabilities=empty_breach_probs,
            ruin_probability_pct=None,
            worst_case_drawdown_pct=None,
            best_case_drawdown_pct=None,
            is_sufficient_sample=False,
            source_type=source_type,
        )

    # 3. Deterministic Simulation Execution Loop
    rng = random.Random(cfg.seed)
    sim_capitals: list[float] = []
    sim_returns: list[float] = []
    sim_drawdowns: list[float] = []
    ruin_count = 0
    breach_counts: dict[float, int] = {t: 0 for t in cfg.drawdown_thresholds}

    trade_pool = list(resolved_trades)

    for _ in range(cfg.num_simulations):
        if cfg.method == "shuffle":
            path_trades = list(trade_pool)
            rng.shuffle(path_trades)
        elif cfg.method == "bootstrap":
            path_trades = rng.choices(trade_pool, k=total_trades)
        else:
            raise ValidationError(f"Unknown method: {cfg.method!r}")

        c, ret, dd, ruined = _simulate_equity_path(path_trades, resolved_capital, cfg.equity_model)
        sim_capitals.append(c)
        sim_returns.append(ret)
        sim_drawdowns.append(dd)

        if ruined:
            ruin_count += 1

        for thresh in cfg.drawdown_thresholds:
            if dd >= thresh:
                breach_counts[thresh] += 1

    # 4. Distribution Sorting & Quantile Computation
    sorted_drawdowns = sorted(sim_drawdowns)
    sorted_returns = sorted(sim_returns)
    sorted_capitals = sorted(sim_capitals)

    dd_quantiles = MonteCarloQuantiles(
        p50=_calculate_quantile(sorted_drawdowns, 0.50),
        p75=_calculate_quantile(sorted_drawdowns, 0.75),
        p90=_calculate_quantile(sorted_drawdowns, 0.90),
        p95=_calculate_quantile(sorted_drawdowns, 0.95),
        p99=_calculate_quantile(sorted_drawdowns, 0.99),
    )

    ret_quantiles = MonteCarloQuantiles(
        p50=_calculate_quantile(sorted_returns, 0.50),
        p75=_calculate_quantile(sorted_returns, 0.75),
        p90=_calculate_quantile(sorted_returns, 0.90),
        p95=_calculate_quantile(sorted_returns, 0.95),
        p99=_calculate_quantile(sorted_returns, 0.99),
    )

    cap_quantiles = MonteCarloQuantiles(
        p50=_calculate_quantile(sorted_capitals, 0.50),
        p75=_calculate_quantile(sorted_capitals, 0.75),
        p90=_calculate_quantile(sorted_capitals, 0.90),
        p95=_calculate_quantile(sorted_capitals, 0.95),
        p99=_calculate_quantile(sorted_capitals, 0.99),
    )

    worst_case_dd = sorted_drawdowns[-1]
    best_case_dd = sorted_drawdowns[0]
    ruin_prob = (ruin_count / cfg.num_simulations) * 100.0

    breach_probs = tuple(
        DrawdownBreachProbability(
            threshold_pct=thresh,
            breach_count=breach_counts[thresh],
            probability_pct=(breach_counts[thresh] / cfg.num_simulations) * 100.0,
        )
        for thresh in cfg.drawdown_thresholds
    )

    return MonteCarloSimulationResult(
        symbol=resolved_symbol,
        timeframe=resolved_timeframe,
        total_trades_analyzed=total_trades,
        initial_capital=resolved_capital,
        config=cfg,
        observed_max_drawdown_pct=observed_max_dd,
        observed_total_return_pct=observed_total_ret,
        observed_final_capital=observed_final_cap,
        simulated_drawdown_quantiles=dd_quantiles,
        simulated_return_quantiles=ret_quantiles,
        simulated_final_capital_quantiles=cap_quantiles,
        drawdown_breach_probabilities=breach_probs,
        ruin_probability_pct=ruin_prob,
        worst_case_drawdown_pct=worst_case_dd,
        best_case_drawdown_pct=best_case_dd,
        is_sufficient_sample=is_sufficient,
        source_type=source_type,
    )


# ==============================================================================
# Terminal & JSON Formatting
# ==============================================================================

def format_monte_carlo_report(result: MonteCarloSimulationResult) -> str:
    """Format human-readable 72-character boxed terminal report.

    Args:
        result: MonteCarloSimulationResult instance.

    Returns:
        Formatted terminal string.

    Raises:
        ValidationError: If result is not MonteCarloSimulationResult.
    """
    if not isinstance(result, MonteCarloSimulationResult):
        raise ValidationError(
            f"Expected MonteCarloSimulationResult, got {type(result).__name__}."
        )

    width = 72
    border = "=" * width
    divider = "-" * width
    lines: list[str] = []

    lines.append(border)
    lines.append(" MONTE CARLO SEQUENCE RISK & DRAWDOWN ANALYSIS ".center(width))
    lines.append(border)
    lines.append(f" Scope: {result.symbol} | {result.timeframe}")
    lines.append(f" Target Source:   {result.source_type}")
    lines.append(f" Resample Method: {result.config.method.upper()} | Model: {result.config.equity_model}")
    lines.append(f" Simulations:     {result.config.num_simulations:,} | Seed: {result.config.seed}")
    lines.append(divider)

    lines.append(" HISTORICAL OBSERVED METRICS:".ljust(width))
    lines.append(f"   Trades Analyzed:          {result.total_trades_analyzed}")
    lines.append(f"   Initial Capital:          ${result.initial_capital:,.2f}")
    if result.observed_final_capital is not None:
        lines.append(f"   Observed Final Capital:   ${result.observed_final_capital:,.2f}")
    if result.observed_total_return_pct is not None:
        lines.append(f"   Observed Total Return:    {result.observed_total_return_pct:+.2f}%")
    if result.observed_max_drawdown_pct is not None:
        lines.append(f"   Observed Max Drawdown:    {result.observed_max_drawdown_pct:.2f}%")
    lines.append(divider)

    if result.total_trades_analyzed == 0:
        lines.append(" SIMULATED DISTRIBUTIONS: N/A (Zero trades available)".center(width))
        lines.append(" [!] Note: No completed trades exist to evaluate sequence permutations.")
    else:
        lines.append(" SIMULATED MAXIMUM DRAWDOWN DISTRIBUTION:".ljust(width))
        dd_q = result.simulated_drawdown_quantiles
        lines.append(f"   Best Case (Min DD):       {result.best_case_drawdown_pct:.2f}%")
        lines.append(f"   50th Percentile (Median): {dd_q.p50:.2f}%")
        lines.append(f"   75th Percentile:          {dd_q.p75:.2f}%")
        lines.append(f"   90th Percentile:          {dd_q.p90:.2f}%")
        lines.append(f"   95th Percentile:          {dd_q.p95:.2f}%")
        lines.append(f"   99th Percentile:          {dd_q.p99:.2f}%")
        lines.append(f"   Worst Case (Max DD):      {result.worst_case_drawdown_pct:.2f}%")
        lines.append(divider)

        lines.append(" DRAWDOWN THRESHOLD BREACH PROBABILITIES (MaxDD >= Threshold):".ljust(width))
        for p in result.drawdown_breach_probabilities:
            prob_str = f"{p.probability_pct:.2f}%" if p.probability_pct is not None else "N/A"
            lines.append(
                f"   Threshold >= {p.threshold_pct:5.1f}%:   "
                f"{p.breach_count:5d} / {result.config.num_simulations} paths ({prob_str})"
            )
        ruin_str = f"{result.ruin_probability_pct:.2f}%" if result.ruin_probability_pct is not None else "N/A"
        lines.append(f"   Risk of Ruin (Capital <= $0.00): {ruin_str}")
        lines.append(divider)

        lines.append(" SIMULATED ENDING CAPITAL & RETURN QUANTILES:".ljust(width))
        cap_q = result.simulated_final_capital_quantiles
        ret_q = result.simulated_return_quantiles
        lines.append(
            f"   Median (p50):             ${cap_q.p50:,.2f} ({ret_q.p50:+.2f}%)"
            if cap_q.p50 is not None and ret_q.p50 is not None
            else "   Median (p50):             N/A"
        )
        lines.append(
            f"   95th Percentile (p95):    ${cap_q.p95:,.2f} ({ret_q.p95:+.2f}%)"
            if cap_q.p95 is not None and ret_q.p95 is not None
            else "   95th Percentile (p95):    N/A"
        )

    lines.append(divider)
    if not result.is_sufficient_sample:
        lines.append(
            f" [!] SAMPLE WARNING: Trades ({result.total_trades_analyzed}) below sufficiency threshold ({DEFAULT_MIN_MONTE_CARLO_TRADES})."
        )
        lines.append("     Statistical estimates carry wide confidence bounds due to small sample size.")
        lines.append(divider)

    lines.append(" MONTE CARLO RESEARCH DISCLAIMER:".ljust(width))
    lines.append(" - Trade resampling assumes outcomes are independently exchangeable (I.I.D.).")
    lines.append(" - Does not model macroeconomic regime persistence or volatility clustering.")
    lines.append(" - Offline research tool for sequence risk analysis only; not financial advice.")
    lines.append(border)

    return "\n".join(lines)


def format_monte_carlo_report_json(
    result: MonteCarloSimulationResult,
    indent: int | None = 2,
) -> str:
    """Serialize MonteCarloSimulationResult to valid JSON with allow_nan=False.

    Args:
        result: MonteCarloSimulationResult instance.
        indent: Optional indentation level (default: 2).

    Returns:
        JSON string representation.

    Raises:
        ValidationError: If result is not MonteCarloSimulationResult.
    """
    if not isinstance(result, MonteCarloSimulationResult):
        raise ValidationError(
            f"Expected MonteCarloSimulationResult, got {type(result).__name__}."
        )

    return json.dumps(result.to_dict(), indent=indent, allow_nan=False)
