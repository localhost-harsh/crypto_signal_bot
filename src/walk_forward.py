"""Out-of-Sample & Walk-Forward Validation Module.

Deterministic, offline research tool evaluating chronological performance stability
and degradation between In-Sample development/reference windows and held-out
Out-of-Sample evaluation windows.

This module provides evaluation-only chronological splitting and rolling/anchored
walk-forward analysis. The underlying strategy uses fixed, deterministic rules;
no parameter-fitting, hyperparameter search, or curve-fitting is performed.
"""

from __future__ import annotations

import json
import math
import statistics
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from typing import Any, Sequence

from src.backtest import BacktestConfig, BacktestEngine, BacktestResult
from src.candlestick import Candle
from src.indicators import validate_candle_series
from src.market_data import ValidationError
from src.risk_metrics import RiskMetrics, calculate_risk_metrics_from_backtest

# Default chronological split ratio (70% In-Sample, 30% Out-of-Sample)
DEFAULT_IS_SPLIT_RATIO: float = 0.70

# Default minimum completed trades per window required for sample sufficiency
DEFAULT_MIN_WALK_FORWARD_TRADES: int = 5


# ==============================================================================
# Domain Data Structures
# ==============================================================================

@dataclass(frozen=True)
class SplitWindow:
    """Immutable chronological boundary metadata for an evaluation window."""

    start_index: int
    end_index: int          # Exclusive end index in parent candle series
    start_time: int         # Open time of first candle in window (epoch ms)
    end_time: int           # Close time of last candle in window (epoch ms)
    bar_count: int

    def __post_init__(self) -> None:
        """Validate window boundary invariants."""
        if isinstance(self.start_index, bool) or not isinstance(self.start_index, int) or self.start_index < 0:
            raise ValidationError(f"start_index must be non-negative int, got {self.start_index!r}.")
        if isinstance(self.end_index, bool) or not isinstance(self.end_index, int) or self.end_index <= self.start_index:
            raise ValidationError(f"end_index ({self.end_index!r}) must be > start_index ({self.start_index!r}).")
        if isinstance(self.start_time, bool) or not isinstance(self.start_time, int) or self.start_time <= 0:
            raise ValidationError(f"start_time must be positive int, got {self.start_time!r}.")
        if isinstance(self.end_time, bool) or not isinstance(self.end_time, int) or self.end_time < self.start_time:
            raise ValidationError(f"end_time ({self.end_time!r}) must be >= start_time ({self.start_time!r}).")
        expected_bars = self.end_index - self.start_index
        if isinstance(self.bar_count, bool) or not isinstance(self.bar_count, int) or self.bar_count != expected_bars:
            raise ValidationError(
                f"bar_count must equal (end_index - start_index) ({expected_bars}), got {self.bar_count!r}."
            )

    def to_dict(self) -> dict[str, Any]:
        """Return dictionary representation of window boundaries."""
        return {
            "start_index": self.start_index,
            "end_index": self.end_index,
            "start_time": self.start_time,
            "end_time": self.end_time,
            "bar_count": self.bar_count,
        }


@dataclass(frozen=True)
class OutOfSampleSplitResult:
    """Immutable evaluation result of a single chronological In-Sample vs Out-of-Sample partition."""

    symbol: str
    timeframe: str
    split_ratio: float
    total_bars: int
    warmup_bars: int
    is_window: SplitWindow
    oos_window: SplitWindow
    is_result: BacktestResult
    is_risk_metrics: RiskMetrics
    oos_result: BacktestResult
    oos_risk_metrics: RiskMetrics
    return_pct_diff: float          # OOS return % - IS return %
    net_pnl_diff: float             # OOS net PnL - IS net PnL
    max_drawdown_diff_pct: float    # OOS max DD % - IS max DD %
    win_rate_diff_pct: float | None
    profit_factor_diff: float | None
    is_sufficient_sample: bool      # True if both IS and OOS have >= min_trade_count

    def __post_init__(self) -> None:
        """Validate result invariants."""
        if not isinstance(self.symbol, str) or not self.symbol:
            raise ValidationError(f"symbol must be non-empty str, got {self.symbol!r}.")
        if not isinstance(self.timeframe, str) or not self.timeframe:
            raise ValidationError(f"timeframe must be non-empty str, got {self.timeframe!r}.")
        if (
            isinstance(self.split_ratio, bool)
            or not isinstance(self.split_ratio, (int, float))
            or not (0.0 < self.split_ratio < 1.0)
        ):
            raise ValidationError(f"split_ratio must be float in (0.0, 1.0), got {self.split_ratio!r}.")
        if isinstance(self.total_bars, bool) or not isinstance(self.total_bars, int) or self.total_bars < 1:
            raise ValidationError(f"total_bars must be positive int, got {self.total_bars!r}.")
        if isinstance(self.warmup_bars, bool) or not isinstance(self.warmup_bars, int) or self.warmup_bars < 1:
            raise ValidationError(f"warmup_bars must be positive int, got {self.warmup_bars!r}.")

        if not isinstance(self.is_window, SplitWindow):
            raise ValidationError(f"is_window must be SplitWindow, got {type(self.is_window).__name__}.")
        if not isinstance(self.oos_window, SplitWindow):
            raise ValidationError(f"oos_window must be SplitWindow, got {type(self.oos_window).__name__}.")
        if not isinstance(self.is_result, BacktestResult):
            raise ValidationError(f"is_result must be BacktestResult, got {type(self.is_result).__name__}.")
        if not isinstance(self.is_risk_metrics, RiskMetrics):
            raise ValidationError(f"is_risk_metrics must be RiskMetrics, got {type(self.is_risk_metrics).__name__}.")
        if not isinstance(self.oos_result, BacktestResult):
            raise ValidationError(f"oos_result must be BacktestResult, got {type(self.oos_result).__name__}.")
        if not isinstance(self.oos_risk_metrics, RiskMetrics):
            raise ValidationError(f"oos_risk_metrics must be RiskMetrics, got {type(self.oos_risk_metrics).__name__}.")

        for name, val in (
            ("return_pct_diff", self.return_pct_diff),
            ("net_pnl_diff", self.net_pnl_diff),
            ("max_drawdown_diff_pct", self.max_drawdown_diff_pct),
        ):
            if isinstance(val, bool) or not isinstance(val, (int, float)) or not math.isfinite(val):
                raise ValidationError(f"{name} must be finite float, got {val!r}.")
            object.__setattr__(self, name, float(val))

        for name, val in (
            ("win_rate_diff_pct", self.win_rate_diff_pct),
            ("profit_factor_diff", self.profit_factor_diff),
        ):
            if val is not None:
                if isinstance(val, bool) or not isinstance(val, (int, float)) or not math.isfinite(val):
                    raise ValidationError(f"{name} must be finite float or None, got {val!r}.")
                object.__setattr__(self, name, float(val))

        if not isinstance(self.is_sufficient_sample, bool):
            raise ValidationError(f"is_sufficient_sample must be bool, got {type(self.is_sufficient_sample).__name__}.")

    def to_dict(self) -> dict[str, Any]:
        """Return dictionary representation of out-of-sample split result."""
        return {
            "symbol": self.symbol,
            "timeframe": self.timeframe,
            "split_ratio": self.split_ratio,
            "total_bars": self.total_bars,
            "warmup_bars": self.warmup_bars,
            "is_window": self.is_window.to_dict(),
            "oos_window": self.oos_window.to_dict(),
            "is_sufficient_sample": self.is_sufficient_sample,
            "in_sample": {
                "total_net_pnl": self.is_result.total_net_pnl,
                "total_return_pct": self.is_result.total_return_pct,
                "max_drawdown_pct": self.is_result.max_drawdown_pct,
                "total_completed_trades": self.is_result.total_completed_trades,
                "winning_trades": self.is_result.winning_trades,
                "losing_trades": self.is_result.losing_trades,
                "win_rate_pct": self.is_risk_metrics.win_rate_pct,
                "profit_factor": self.is_risk_metrics.profit_factor,
                "total_fees": self.is_result.total_fees,
                "total_slippage_cost": self.is_result.total_slippage_cost,
            },
            "out_of_sample": {
                "total_net_pnl": self.oos_result.total_net_pnl,
                "total_return_pct": self.oos_result.total_return_pct,
                "max_drawdown_pct": self.oos_result.max_drawdown_pct,
                "total_completed_trades": self.oos_result.total_completed_trades,
                "winning_trades": self.oos_result.winning_trades,
                "losing_trades": self.oos_result.losing_trades,
                "win_rate_pct": self.oos_risk_metrics.win_rate_pct,
                "profit_factor": self.oos_risk_metrics.profit_factor,
                "total_fees": self.oos_result.total_fees,
                "total_slippage_cost": self.oos_result.total_slippage_cost,
            },
            "differentials": {
                "return_pct_diff": self.return_pct_diff,
                "net_pnl_diff": self.net_pnl_diff,
                "max_drawdown_diff_pct": self.max_drawdown_diff_pct,
                "win_rate_diff_pct": self.win_rate_diff_pct,
                "profit_factor_diff": self.profit_factor_diff,
            },
        }

    def to_json(self, indent: int | None = 2) -> str:
        """Deterministic JSON string representation with allow_nan=False."""
        return json.dumps(self.to_dict(), indent=indent, allow_nan=False)


@dataclass(frozen=True)
class WalkForwardFoldConfig:
    """Immutable definition of a single walk-forward fold window."""

    fold_index: int
    is_start_index: int
    is_end_index: int       # Exclusive
    oos_start_index: int
    oos_end_index: int      # Exclusive

    def __post_init__(self) -> None:
        """Validate fold window indices."""
        for name, val in (
            ("fold_index", self.fold_index),
            ("is_start_index", self.is_start_index),
            ("is_end_index", self.is_end_index),
            ("oos_start_index", self.oos_start_index),
            ("oos_end_index", self.oos_end_index),
        ):
            if isinstance(val, bool) or not isinstance(val, int) or val < 0:
                raise ValidationError(f"{name} must be non-negative int, got {val!r}.")

        if self.is_end_index <= self.is_start_index:
            raise ValidationError(
                f"is_end_index ({self.is_end_index}) must be > is_start_index ({self.is_start_index})."
            )
        if self.oos_start_index < self.is_end_index:
            raise ValidationError(
                f"oos_start_index ({self.oos_start_index}) must be >= is_end_index ({self.is_end_index})."
            )
        if self.oos_end_index <= self.oos_start_index:
            raise ValidationError(
                f"oos_end_index ({self.oos_end_index}) must be > oos_start_index ({self.oos_start_index})."
            )


@dataclass(frozen=True)
class WalkForwardFoldResult:
    """Immutable execution outcome of a single walk-forward fold."""

    fold_index: int
    is_window: SplitWindow
    oos_window: SplitWindow
    is_result: BacktestResult
    is_risk_metrics: RiskMetrics
    oos_result: BacktestResult
    oos_risk_metrics: RiskMetrics
    return_pct_diff: float
    net_pnl_diff: float
    max_drawdown_diff_pct: float
    win_rate_diff_pct: float | None
    profit_factor_diff: float | None
    is_sufficient_sample: bool

    def __post_init__(self) -> None:
        """Validate fold result invariants."""
        if isinstance(self.fold_index, bool) or not isinstance(self.fold_index, int) or self.fold_index < 0:
            raise ValidationError(f"fold_index must be non-negative int, got {self.fold_index!r}.")
        if not isinstance(self.is_window, SplitWindow):
            raise ValidationError(f"is_window must be SplitWindow, got {type(self.is_window).__name__}.")
        if not isinstance(self.oos_window, SplitWindow):
            raise ValidationError(f"oos_window must be SplitWindow, got {type(self.oos_window).__name__}.")
        if not isinstance(self.is_result, BacktestResult):
            raise ValidationError(f"is_result must be BacktestResult, got {type(self.is_result).__name__}.")
        if not isinstance(self.is_risk_metrics, RiskMetrics):
            raise ValidationError(f"is_risk_metrics must be RiskMetrics, got {type(self.is_risk_metrics).__name__}.")
        if not isinstance(self.oos_result, BacktestResult):
            raise ValidationError(f"oos_result must be BacktestResult, got {type(self.oos_result).__name__}.")
        if not isinstance(self.oos_risk_metrics, RiskMetrics):
            raise ValidationError(f"oos_risk_metrics must be RiskMetrics, got {type(self.oos_risk_metrics).__name__}.")

        for name, val in (
            ("return_pct_diff", self.return_pct_diff),
            ("net_pnl_diff", self.net_pnl_diff),
            ("max_drawdown_diff_pct", self.max_drawdown_diff_pct),
        ):
            if isinstance(val, bool) or not isinstance(val, (int, float)) or not math.isfinite(val):
                raise ValidationError(f"{name} must be finite float, got {val!r}.")
            object.__setattr__(self, name, float(val))

        for name, val in (
            ("win_rate_diff_pct", self.win_rate_diff_pct),
            ("profit_factor_diff", self.profit_factor_diff),
        ):
            if val is not None:
                if isinstance(val, bool) or not isinstance(val, (int, float)) or not math.isfinite(val):
                    raise ValidationError(f"{name} must be finite float or None, got {val!r}.")
                object.__setattr__(self, name, float(val))

        if not isinstance(self.is_sufficient_sample, bool):
            raise ValidationError(f"is_sufficient_sample must be bool, got {type(self.is_sufficient_sample).__name__}.")

    def to_dict(self) -> dict[str, Any]:
        """Return dictionary representation of fold result."""
        return {
            "fold_index": self.fold_index,
            "is_window": self.is_window.to_dict(),
            "oos_window": self.oos_window.to_dict(),
            "is_sufficient_sample": self.is_sufficient_sample,
            "in_sample": {
                "total_net_pnl": self.is_result.total_net_pnl,
                "total_return_pct": self.is_result.total_return_pct,
                "max_drawdown_pct": self.is_result.max_drawdown_pct,
                "total_completed_trades": self.is_result.total_completed_trades,
                "winning_trades": self.is_result.winning_trades,
                "losing_trades": self.is_result.losing_trades,
                "win_rate_pct": self.is_risk_metrics.win_rate_pct,
                "profit_factor": self.is_risk_metrics.profit_factor,
                "total_fees": self.is_result.total_fees,
                "total_slippage_cost": self.is_result.total_slippage_cost,
            },
            "out_of_sample": {
                "total_net_pnl": self.oos_result.total_net_pnl,
                "total_return_pct": self.oos_result.total_return_pct,
                "max_drawdown_pct": self.oos_result.max_drawdown_pct,
                "total_completed_trades": self.oos_result.total_completed_trades,
                "winning_trades": self.oos_result.winning_trades,
                "losing_trades": self.oos_result.losing_trades,
                "win_rate_pct": self.oos_risk_metrics.win_rate_pct,
                "profit_factor": self.oos_risk_metrics.profit_factor,
                "total_fees": self.oos_result.total_fees,
                "total_slippage_cost": self.oos_result.total_slippage_cost,
            },
            "differentials": {
                "return_pct_diff": self.return_pct_diff,
                "net_pnl_diff": self.net_pnl_diff,
                "max_drawdown_diff_pct": self.max_drawdown_diff_pct,
                "win_rate_diff_pct": self.win_rate_diff_pct,
                "profit_factor_diff": self.profit_factor_diff,
            },
        }


@dataclass(frozen=True)
class WalkForwardReport:
    """Immutable aggregate walk-forward validation report across all folds."""

    symbol: str
    timeframe: str
    total_bars: int
    warmup_bars: int
    train_bars: int
    test_bars: int
    step_bars: int
    anchored: bool
    min_trade_count: int
    folds: tuple[WalkForwardFoldResult, ...]
    total_folds: int
    successful_folds: int
    mean_is_return_pct: float | None
    mean_oos_return_pct: float | None
    mean_return_diff_pct: float | None
    mean_is_max_drawdown_pct: float | None
    mean_oos_max_drawdown_pct: float | None
    positive_oos_folds_pct: float | None
    total_is_trades: int
    total_oos_trades: int
    all_folds_sufficient: bool

    def __post_init__(self) -> None:
        """Validate aggregate report invariants."""
        if not isinstance(self.symbol, str) or not self.symbol:
            raise ValidationError(f"symbol must be non-empty str, got {self.symbol!r}.")
        if not isinstance(self.timeframe, str) or not self.timeframe:
            raise ValidationError(f"timeframe must be non-empty str, got {self.timeframe!r}.")

        for name, val in (
            ("total_bars", self.total_bars),
            ("warmup_bars", self.warmup_bars),
            ("train_bars", self.train_bars),
            ("test_bars", self.test_bars),
            ("step_bars", self.step_bars),
            ("min_trade_count", self.min_trade_count),
            ("total_folds", self.total_folds),
            ("successful_folds", self.successful_folds),
            ("total_is_trades", self.total_is_trades),
            ("total_oos_trades", self.total_oos_trades),
        ):
            if isinstance(val, bool) or not isinstance(val, int) or val < 0:
                raise ValidationError(f"{name} must be non-negative int, got {val!r}.")

        if not isinstance(self.anchored, bool):
            raise ValidationError(f"anchored must be bool, got {type(self.anchored).__name__}.")
        if not isinstance(self.all_folds_sufficient, bool):
            raise ValidationError(f"all_folds_sufficient must be bool, got {type(self.all_folds_sufficient).__name__}.")

        for name, val in (
            ("mean_is_return_pct", self.mean_is_return_pct),
            ("mean_oos_return_pct", self.mean_oos_return_pct),
            ("mean_return_diff_pct", self.mean_return_diff_pct),
            ("mean_is_max_drawdown_pct", self.mean_is_max_drawdown_pct),
            ("mean_oos_max_drawdown_pct", self.mean_oos_max_drawdown_pct),
            ("positive_oos_folds_pct", self.positive_oos_folds_pct),
        ):
            if val is not None:
                if isinstance(val, bool) or not isinstance(val, (int, float)) or not math.isfinite(val):
                    raise ValidationError(f"{name} must be finite float or None, got {val!r}.")
                object.__setattr__(self, name, float(val))

        object.__setattr__(self, "folds", tuple(self.folds))
        for i, item in enumerate(self.folds):
            if not isinstance(item, WalkForwardFoldResult):
                raise ValidationError(
                    f"folds item at index {i} must be WalkForwardFoldResult, got {type(item).__name__}."
                )

    def to_dict(self) -> dict[str, Any]:
        """Return dictionary representation of walk-forward report."""
        return {
            "symbol": self.symbol,
            "timeframe": self.timeframe,
            "total_bars": self.total_bars,
            "warmup_bars": self.warmup_bars,
            "train_bars": self.train_bars,
            "test_bars": self.test_bars,
            "step_bars": self.step_bars,
            "anchored": self.anchored,
            "min_trade_count": self.min_trade_count,
            "summary": {
                "total_folds": self.total_folds,
                "successful_folds": self.successful_folds,
                "mean_is_return_pct": self.mean_is_return_pct,
                "mean_oos_return_pct": self.mean_oos_return_pct,
                "mean_return_diff_pct": self.mean_return_diff_pct,
                "mean_is_max_drawdown_pct": self.mean_is_max_drawdown_pct,
                "mean_oos_max_drawdown_pct": self.mean_oos_max_drawdown_pct,
                "positive_oos_folds_pct": self.positive_oos_folds_pct,
                "total_is_trades": self.total_is_trades,
                "total_oos_trades": self.total_oos_trades,
                "all_folds_sufficient": self.all_folds_sufficient,
            },
            "folds": [f.to_dict() for f in self.folds],
        }

    def to_json(self, indent: int | None = 2) -> str:
        """Deterministic JSON string representation with allow_nan=False."""
        return format_walk_forward_report_json(self, indent=indent)


# ==============================================================================
# In-Sample vs Out-of-Sample Partitioning & Execution
# ==============================================================================

def split_candles_chronologically(
    candles: Sequence[Candle],
    split_ratio: float = DEFAULT_IS_SPLIT_RATIO,
) -> tuple[tuple[Candle, ...], tuple[Candle, ...]]:
    """Chronologically partition candle series into In-Sample and Out-of-Sample tuples.

    Args:
        candles: Chronological sequence of validated closed Candle instances.
        split_ratio: Fractional ratio for In-Sample portion (default: 0.70). Must satisfy 0.0 < split_ratio < 1.0.

    Returns:
        Tuple of (in_sample_candles, out_of_sample_candles).

    Raises:
        ValidationError: On empty/invalid candles or invalid split_ratio.
    """
    if not candles:
        raise ValidationError("Candle sequence cannot be empty for chronological splitting.")
    if (
        isinstance(candles, (str, bytes, bytearray, dict))
        or not hasattr(candles, "__iter__")
    ):
        raise ValidationError(f"Candles must be an iterable sequence, got {type(candles).__name__}.")

    if (
        isinstance(split_ratio, bool)
        or not isinstance(split_ratio, (int, float))
        or not math.isfinite(split_ratio)
        or not (0.0 < split_ratio < 1.0)
    ):
        raise ValidationError(
            f"split_ratio must be finite float satisfying 0.0 < split_ratio < 1.0, got {split_ratio!r}."
        )

    validate_candle_series(candles)

    first_candle = candles[0]
    symbol = first_candle.symbol
    timeframe = first_candle.timeframe

    for i, c in enumerate(candles):
        if not isinstance(c, Candle):
            raise ValidationError(f"Item at index {i} must be a Candle instance, got {type(c).__name__}.")
        if c.symbol != symbol:
            raise ValidationError(f"Inconsistent symbol at index {i}: expected {symbol!r}, got {c.symbol!r}.")
        if c.timeframe != timeframe:
            raise ValidationError(f"Inconsistent timeframe at index {i}: expected {timeframe!r}, got {c.timeframe!r}.")
        if not c.is_closed:
            raise ValidationError(f"Candle at index {i} is not closed.")

    total_bars = len(candles)
    split_idx = int(total_bars * split_ratio)

    if split_idx <= 0 or split_idx >= total_bars:
        raise ValidationError(
            f"split_ratio {split_ratio} produces invalid split_index {split_idx} for total_bars {total_bars}."
        )

    is_candles = tuple(candles[:split_idx])
    oos_candles = tuple(candles[split_idx:])

    return is_candles, oos_candles


def evaluate_out_of_sample_split(
    candles: Sequence[Candle],
    engine: BacktestEngine | None = None,
    split_ratio: float = DEFAULT_IS_SPLIT_RATIO,
    min_trade_count: int = DEFAULT_MIN_WALK_FORWARD_TRADES,
    warm_start_oos: bool = True,
) -> OutOfSampleSplitResult:
    """Evaluate a single chronological In-Sample vs Out-of-Sample partition.

    Args:
        candles: Chronological sequence of validated closed Candle instances.
        engine: Optional BacktestEngine instance. Defaults to BacktestEngine().
        split_ratio: Fractional ratio for In-Sample portion (default: 0.70).
        min_trade_count: Minimum completed trades per window required for sample sufficiency (default: 5).
        warm_start_oos: If True (default), supplies preceding warmup candles to OOS backtester
            so indicators at split_index start fully warmed up without lookahead. Warmup candles
            are excluded from OOS evaluation bar counts and trade records.

    Returns:
        Immutable OutOfSampleSplitResult container.

    Raises:
        ValidationError: On invalid candles, split_ratio, min_trade_count, or insufficient history.
    """
    if engine is not None:
        if not isinstance(engine, BacktestEngine):
            raise ValidationError(
                f"Expected BacktestEngine instance for engine, got {type(engine).__name__}."
            )
        base_eng = engine
    else:
        base_eng = BacktestEngine()

    if (
        isinstance(min_trade_count, bool)
        or not isinstance(min_trade_count, int)
        or min_trade_count < 1
    ):
        raise ValidationError(
            f"min_trade_count must be positive int >= 1, got {min_trade_count!r}."
        )

    # Split candles
    is_candles, oos_candles = split_candles_chronologically(candles, split_ratio=split_ratio)
    split_idx = len(is_candles)
    total_bars = len(candles)
    warmup_bars = base_eng.signal_engine.min_required_history

    if len(is_candles) < warmup_bars:
        raise ValidationError(
            f"Insufficient in-sample candles ({len(is_candles)}) for required warmup bars ({warmup_bars})."
        )
    if not oos_candles:
        raise ValidationError("Out-of-sample window cannot be empty.")

    # 1. Execute In-Sample backtest
    is_result = base_eng.run(is_candles)
    is_risk = calculate_risk_metrics_from_backtest(is_result)
    is_window = SplitWindow(
        start_index=0,
        end_index=split_idx,
        start_time=is_candles[0].open_time,
        end_time=is_candles[-1].close_time,
        bar_count=len(is_candles),
    )

    # 2. Execute Out-of-Sample backtest with warm-up accounting
    warmup_needed = warmup_bars - 1
    if warm_start_oos and split_idx >= warmup_needed:
        # Prepend preceding warmup candles from end of IS window for indicator continuity
        oos_input_slice = candles[split_idx - warmup_needed :]
    else:
        oos_input_slice = oos_candles

    raw_oos_result = base_eng.run(oos_input_slice)
    oos_risk = calculate_risk_metrics_from_backtest(raw_oos_result)

    oos_window = SplitWindow(
        start_index=split_idx,
        end_index=total_bars,
        start_time=oos_candles[0].open_time,
        end_time=oos_candles[-1].close_time,
        bar_count=len(oos_candles),
    )

    # Ensure OOS backtest metadata reports exact OOS window boundaries
    if warm_start_oos and split_idx >= warmup_needed:
        oos_bench_start = oos_candles[0].open_price
        oos_bench_end = raw_oos_result.benchmark_end_price
        oos_bench_ret = (
            ((oos_bench_end - oos_bench_start) / oos_bench_start) * 100.0
            if (oos_bench_end is not None and oos_bench_start is not None and oos_bench_start > 0.0)
            else None
        )
        oos_trades = tuple(
            replace(
                t,
                entry_bar_index=t.entry_bar_index - warmup_needed,
                exit_bar_index=t.exit_bar_index - warmup_needed,
            )
            for t in raw_oos_result.trades
        )
        oos_result = BacktestResult(
            symbol=raw_oos_result.symbol,
            timeframe=raw_oos_result.timeframe,
            start_time=oos_candles[0].open_time,
            end_time=oos_candles[-1].close_time,
            total_bars=len(oos_candles),
            evaluated_bars=len(oos_candles),
            warmup_bars=0,
            signal_counts=raw_oos_result.signal_counts,
            total_completed_trades=raw_oos_result.total_completed_trades,
            winning_trades=raw_oos_result.winning_trades,
            losing_trades=raw_oos_result.losing_trades,
            win_rate=raw_oos_result.win_rate,
            profit_factor=raw_oos_result.profit_factor,
            initial_capital=raw_oos_result.initial_capital,
            final_capital=raw_oos_result.final_capital,
            total_net_pnl=raw_oos_result.total_net_pnl,
            total_return_pct=raw_oos_result.total_return_pct,
            max_drawdown_pct=raw_oos_result.max_drawdown_pct,
            benchmark_return_pct=oos_bench_ret,
            benchmark_start_price=oos_bench_start,
            benchmark_end_price=oos_bench_end,
            benchmark_start_time=oos_candles[0].open_time,
            benchmark_end_time=raw_oos_result.benchmark_end_time,
            total_fees=raw_oos_result.total_fees,
            total_slippage_cost=raw_oos_result.total_slippage_cost,
            trades=oos_trades,
            equity_curve=raw_oos_result.equity_curve,
        )
    else:
        oos_result = raw_oos_result

    # 3. Differentials (OOS - IS)
    ret_diff = oos_result.total_return_pct - is_result.total_return_pct
    pnl_diff = oos_result.total_net_pnl - is_result.total_net_pnl
    dd_diff = oos_result.max_drawdown_pct - is_result.max_drawdown_pct

    wr_diff = (
        oos_result.win_rate - is_result.win_rate
        if oos_result.win_rate is not None and is_result.win_rate is not None
        else None
    )
    pf_diff = (
        oos_result.profit_factor - is_result.profit_factor
        if oos_result.profit_factor is not None and is_result.profit_factor is not None
        else None
    )

    is_sufficient = (
        is_result.total_completed_trades >= min_trade_count
        and oos_result.total_completed_trades >= min_trade_count
    )

    return OutOfSampleSplitResult(
        symbol=candles[0].symbol,
        timeframe=candles[0].timeframe,
        split_ratio=split_ratio,
        total_bars=total_bars,
        warmup_bars=warmup_bars,
        is_window=is_window,
        oos_window=oos_window,
        is_result=is_result,
        is_risk_metrics=is_risk,
        oos_result=oos_result,
        oos_risk_metrics=oos_risk,
        return_pct_diff=ret_diff,
        net_pnl_diff=pnl_diff,
        max_drawdown_diff_pct=dd_diff,
        win_rate_diff_pct=wr_diff,
        profit_factor_diff=pf_diff,
        is_sufficient_sample=is_sufficient,
    )


# ==============================================================================
# Walk-Forward Fold Window Generation & Analysis
# ==============================================================================

def generate_walk_forward_windows(
    total_bars: int,
    train_bars: int,
    test_bars: int,
    step_bars: int | None = None,
    anchored: bool = False,
    min_warmup_bars: int = 50,
) -> tuple[WalkForwardFoldConfig, ...]:
    """Generate deterministic chronological walk-forward fold window boundaries.

    Non-Overlapping Out-of-Sample Rule:
    Enforces step_bars >= test_bars to prevent overlapping OOS test periods,
    avoiding double-counting trades or statistical distortion across folds.

    Args:
        total_bars: Total number of candles available in dataset.
        train_bars: In-sample window size in bars (must be >= min_warmup_bars).
        test_bars: Out-of-sample window size in bars (must be >= 1).
        step_bars: Forward step size in bars (defaults to test_bars). Must be >= test_bars.
        anchored: If True, In-Sample expands from index 0. If False (default), In-Sample rolls forward.
        min_warmup_bars: Minimum bars required for indicator warmup (default: 50).

    Returns:
        Tuple of validated WalkForwardFoldConfig instances.

    Raises:
        ValidationError: On invalid parameters, overlapping step_bars, or insufficient total bars.
    """
    for name, val in (
        ("total_bars", total_bars),
        ("train_bars", train_bars),
        ("test_bars", test_bars),
        ("min_warmup_bars", min_warmup_bars),
    ):
        if isinstance(val, bool) or not isinstance(val, int) or val < 1:
            raise ValidationError(f"{name} must be positive int >= 1, got {val!r}.")

    if not isinstance(anchored, bool):
        raise ValidationError(f"anchored must be bool, got {type(anchored).__name__}.")

    if train_bars < min_warmup_bars:
        raise ValidationError(
            f"train_bars ({train_bars}) must be >= min_warmup_bars ({min_warmup_bars})."
        )

    resolved_step: int
    if step_bars is None:
        resolved_step = test_bars
    else:
        if isinstance(step_bars, bool) or not isinstance(step_bars, int) or step_bars < 1:
            raise ValidationError(f"step_bars must be positive int >= 1, got {step_bars!r}.")
        resolved_step = step_bars

    if resolved_step < test_bars:
        raise ValidationError(
            f"step_bars ({resolved_step}) must be >= test_bars ({test_bars}) "
            f"to enforce non-overlapping out-of-sample evaluation folds."
        )

    min_required_bars = train_bars + test_bars
    if total_bars < min_required_bars:
        raise ValidationError(
            f"Insufficient total_bars ({total_bars}) for walk-forward evaluation; "
            f"requires at least train_bars ({train_bars}) + test_bars ({test_bars}) = {min_required_bars}."
        )

    folds: list[WalkForwardFoldConfig] = []
    fold_idx = 0
    offset = 0

    while True:
        if anchored:
            is_start = 0
        else:
            is_start = offset

        is_end = offset + train_bars
        oos_start = is_end
        oos_end = oos_start + test_bars

        if oos_end > total_bars:
            # Trailing incomplete window: stop generating folds cleanly
            break

        folds.append(
            WalkForwardFoldConfig(
                fold_index=fold_idx,
                is_start_index=is_start,
                is_end_index=is_end,
                oos_start_index=oos_start,
                oos_end_index=oos_end,
            )
        )

        fold_idx += 1
        offset += resolved_step

    if not folds:
        raise ValidationError(
            f"No complete walk-forward folds could be constructed from total_bars {total_bars}."
        )

    return tuple(folds)


def run_walk_forward_analysis(
    candles: Sequence[Candle],
    engine: BacktestEngine | None = None,
    train_bars: int = 150,
    test_bars: int = 50,
    step_bars: int | None = None,
    anchored: bool = False,
    min_trade_count: int = DEFAULT_MIN_WALK_FORWARD_TRADES,
    warm_start_oos: bool = True,
) -> WalkForwardReport:
    """Execute evaluation-only walk-forward analysis across chronological historical folds.

    Evaluates fixed strategy rules across rolling or anchored In-Sample and Out-of-Sample
    segments, enforcing portfolio isolation, non-overlapping OOS test windows, and
    accurate warm-up accounting.

    Args:
        candles: Chronological sequence of validated closed Candle instances.
        engine: Optional BacktestEngine instance. Defaults to BacktestEngine().
        train_bars: In-sample window size in bars (default: 150).
        test_bars: Out-of-sample window size in bars (default: 50).
        step_bars: Forward step size in bars (defaults to test_bars, enforcing non-overlap).
        anchored: If True, In-Sample expands from index 0. If False (default), In-Sample rolls forward.
        min_trade_count: Minimum completed trades per window required for sample sufficiency (default: 5).
        warm_start_oos: If True (default), supplies preceding warmup candles to OOS backtester
            so indicators start fully warmed up without lookahead.

    Returns:
        Immutable WalkForwardReport.

    Raises:
        ValidationError: On invalid candles, window configuration, or step_bars < test_bars.
    """
    if not candles:
        raise ValidationError("Candle sequence cannot be empty for walk-forward analysis.")
    if (
        isinstance(candles, (str, bytes, bytearray, dict))
        or not hasattr(candles, "__iter__")
    ):
        raise ValidationError(f"Candles must be an iterable sequence, got {type(candles).__name__}.")

    validate_candle_series(candles)

    first_candle = candles[0]
    symbol = first_candle.symbol
    timeframe = first_candle.timeframe
    total_bars = len(candles)

    for i, c in enumerate(candles):
        if not isinstance(c, Candle):
            raise ValidationError(f"Item at index {i} must be a Candle, got {type(c).__name__}.")
        if c.symbol != symbol:
            raise ValidationError(f"Inconsistent symbol at index {i}: expected {symbol!r}, got {c.symbol!r}.")
        if c.timeframe != timeframe:
            raise ValidationError(f"Inconsistent timeframe at index {i}: expected {timeframe!r}, got {c.timeframe!r}.")
        if not c.is_closed:
            raise ValidationError(f"Candle at index {i} is not closed.")

    if engine is not None:
        if not isinstance(engine, BacktestEngine):
            raise ValidationError(
                f"Expected BacktestEngine instance for engine, got {type(engine).__name__}."
            )
        base_eng = engine
    else:
        base_eng = BacktestEngine()

    warmup_bars = base_eng.signal_engine.min_required_history
    resolved_step = test_bars if step_bars is None else step_bars

    # Generate validated, non-overlapping fold boundaries
    fold_configs = generate_walk_forward_windows(
        total_bars=total_bars,
        train_bars=train_bars,
        test_bars=test_bars,
        step_bars=resolved_step,
        anchored=anchored,
        min_warmup_bars=warmup_bars,
    )

    fold_results: list[WalkForwardFoldResult] = []
    warmup_needed = warmup_bars - 1

    for fold_cfg in fold_configs:
        is_slice = candles[fold_cfg.is_start_index : fold_cfg.is_end_index]
        oos_actual = candles[fold_cfg.oos_start_index : fold_cfg.oos_end_index]

        # 1. In-Sample Execution
        is_result = base_eng.run(is_slice)
        is_risk = calculate_risk_metrics_from_backtest(is_result)
        is_window = SplitWindow(
            start_index=fold_cfg.is_start_index,
            end_index=fold_cfg.is_end_index,
            start_time=is_slice[0].open_time,
            end_time=is_slice[-1].close_time,
            bar_count=len(is_slice),
        )

        # 2. Out-of-Sample Execution with warm-up accounting
        if warm_start_oos and fold_cfg.oos_start_index >= warmup_needed:
            oos_input_slice = candles[fold_cfg.oos_start_index - warmup_needed : fold_cfg.oos_end_index]
        else:
            oos_input_slice = oos_actual

        raw_oos_result = base_eng.run(oos_input_slice)
        oos_risk = calculate_risk_metrics_from_backtest(raw_oos_result)

        oos_window = SplitWindow(
            start_index=fold_cfg.oos_start_index,
            end_index=fold_cfg.oos_end_index,
            start_time=oos_actual[0].open_time,
            end_time=oos_actual[-1].close_time,
            bar_count=len(oos_actual),
        )

        if warm_start_oos and fold_cfg.oos_start_index >= warmup_needed:
            oos_bench_start = oos_actual[0].open_price
            oos_bench_end = raw_oos_result.benchmark_end_price
            oos_bench_ret = (
                ((oos_bench_end - oos_bench_start) / oos_bench_start) * 100.0
                if (oos_bench_end is not None and oos_bench_start is not None and oos_bench_start > 0.0)
                else None
            )
            oos_trades = tuple(
                replace(
                    t,
                    entry_bar_index=t.entry_bar_index - warmup_needed,
                    exit_bar_index=t.exit_bar_index - warmup_needed,
                )
                for t in raw_oos_result.trades
            )
            oos_result = BacktestResult(
                symbol=raw_oos_result.symbol,
                timeframe=raw_oos_result.timeframe,
                start_time=oos_actual[0].open_time,
                end_time=oos_actual[-1].close_time,
                total_bars=len(oos_actual),
                evaluated_bars=len(oos_actual),
                warmup_bars=0,
                signal_counts=raw_oos_result.signal_counts,
                total_completed_trades=raw_oos_result.total_completed_trades,
                winning_trades=raw_oos_result.winning_trades,
                losing_trades=raw_oos_result.losing_trades,
                win_rate=raw_oos_result.win_rate,
                profit_factor=raw_oos_result.profit_factor,
                initial_capital=raw_oos_result.initial_capital,
                final_capital=raw_oos_result.final_capital,
                total_net_pnl=raw_oos_result.total_net_pnl,
                total_return_pct=raw_oos_result.total_return_pct,
                max_drawdown_pct=raw_oos_result.max_drawdown_pct,
                benchmark_return_pct=oos_bench_ret,
                benchmark_start_price=oos_bench_start,
                benchmark_end_price=oos_bench_end,
                benchmark_start_time=oos_actual[0].open_time,
                benchmark_end_time=raw_oos_result.benchmark_end_time,
                total_fees=raw_oos_result.total_fees,
                total_slippage_cost=raw_oos_result.total_slippage_cost,
                trades=oos_trades,
                equity_curve=raw_oos_result.equity_curve,
            )
        else:
            oos_result = raw_oos_result

        # 3. Differentials
        ret_diff = oos_result.total_return_pct - is_result.total_return_pct
        pnl_diff = oos_result.total_net_pnl - is_result.total_net_pnl
        dd_diff = oos_result.max_drawdown_pct - is_result.max_drawdown_pct

        wr_diff = (
            oos_result.win_rate - is_result.win_rate
            if oos_result.win_rate is not None and is_result.win_rate is not None
            else None
        )
        pf_diff = (
            oos_result.profit_factor - is_result.profit_factor
            if oos_result.profit_factor is not None and is_result.profit_factor is not None
            else None
        )

        is_sufficient = (
            is_result.total_completed_trades >= min_trade_count
            and oos_result.total_completed_trades >= min_trade_count
        )

        fold_results.append(
            WalkForwardFoldResult(
                fold_index=fold_cfg.fold_index,
                is_window=is_window,
                oos_window=oos_window,
                is_result=is_result,
                is_risk_metrics=is_risk,
                oos_result=oos_result,
                oos_risk_metrics=oos_risk,
                return_pct_diff=ret_diff,
                net_pnl_diff=pnl_diff,
                max_drawdown_diff_pct=dd_diff,
                win_rate_diff_pct=wr_diff,
                profit_factor_diff=pf_diff,
                is_sufficient_sample=is_sufficient,
            )
        )

    # 4. Summary Aggregates across folds
    total_folds_count = len(fold_results)
    mean_is_ret = statistics.fmean(f.is_result.total_return_pct for f in fold_results) if fold_results else None
    mean_oos_ret = statistics.fmean(f.oos_result.total_return_pct for f in fold_results) if fold_results else None
    mean_ret_diff = statistics.fmean(f.return_pct_diff for f in fold_results) if fold_results else None
    mean_is_dd = statistics.fmean(f.is_result.max_drawdown_pct for f in fold_results) if fold_results else None
    mean_oos_dd = statistics.fmean(f.oos_result.max_drawdown_pct for f in fold_results) if fold_results else None

    positive_oos_pct = (
        (sum(1 for f in fold_results if f.oos_result.total_return_pct > 0.0) / total_folds_count) * 100.0
        if total_folds_count > 0
        else None
    )

    total_is_tr = sum(f.is_result.total_completed_trades for f in fold_results)
    total_oos_tr = sum(f.oos_result.total_completed_trades for f in fold_results)
    all_suff = all(f.is_sufficient_sample for f in fold_results) if fold_results else False

    return WalkForwardReport(
        symbol=symbol,
        timeframe=timeframe,
        total_bars=total_bars,
        warmup_bars=warmup_bars,
        train_bars=train_bars,
        test_bars=test_bars,
        step_bars=resolved_step,
        anchored=anchored,
        min_trade_count=min_trade_count,
        folds=tuple(fold_results),
        total_folds=total_folds_count,
        successful_folds=total_folds_count,
        mean_is_return_pct=mean_is_ret,
        mean_oos_return_pct=mean_oos_ret,
        mean_return_diff_pct=mean_ret_diff,
        mean_is_max_drawdown_pct=mean_is_dd,
        mean_oos_max_drawdown_pct=mean_oos_dd,
        positive_oos_folds_pct=positive_oos_pct,
        total_is_trades=total_is_tr,
        total_oos_trades=total_oos_tr,
        all_folds_sufficient=all_suff,
    )


# ==============================================================================
# Serialization & Terminal Presentation
# ==============================================================================

def format_walk_forward_report(report: WalkForwardReport) -> str:
    """Format walk-forward report into clean 72-character text presentation.

    Args:
        report: Validated WalkForwardReport instance.

    Returns:
        Structured human-readable terminal string with fold breakdown and disclaimer.
    """
    if not isinstance(report, WalkForwardReport):
        raise ValidationError(
            f"Expected WalkForwardReport instance, got {type(report).__name__}."
        )

    mode_str = "Anchored (Expanding Train)" if report.anchored else "Rolling (Fixed Train)"

    lines: list[str] = [
        "=" * 72,
        "                    WALK-FORWARD VALIDATION REPORT                      ",
        "=" * 72,
        f"Scope: {report.symbol} | {report.timeframe} | Total Bars: {report.total_bars} | Mode: {mode_str}",
        f"Windows: Train={report.train_bars}b | Test={report.test_bars}b | Step={report.step_bars}b | Min Trades: {report.min_trade_count}",
        "-" * 72,
        "AGGREGATE WALK-FORWARD SUMMARY:",
        f"  Total Folds: {report.total_folds} (All Successful: {report.successful_folds == report.total_folds})",
        (
            f"  Mean IS Return: {report.mean_is_return_pct:+.2f}% | Mean OOS Return: {report.mean_oos_return_pct:+.2f}%"
            if report.mean_is_return_pct is not None and report.mean_oos_return_pct is not None
            else "  Mean IS/OOS Return: N/A"
        ),
        (
            f"  Mean Return Diff (OOS - IS): {report.mean_return_diff_pct:+.2f}%"
            if report.mean_return_diff_pct is not None
            else "  Mean Return Diff: N/A"
        ),
        (
            f"  Mean IS Max DD: {report.mean_is_max_drawdown_pct:.2f}% | Mean OOS Max DD: {report.mean_oos_max_drawdown_pct:.2f}%"
            if report.mean_is_max_drawdown_pct is not None and report.mean_oos_max_drawdown_pct is not None
            else "  Mean Max DD: N/A"
        ),
        (
            f"  Profitable OOS Folds: {report.positive_oos_folds_pct:.1f}% ({int(report.positive_oos_folds_pct * report.total_folds / 100)}/{report.total_folds})"
            if report.positive_oos_folds_pct is not None and report.total_folds > 0
            else "  Profitable OOS Folds: N/A"
        ),
        f"  Total Trades: IS={report.total_is_trades} | OOS={report.total_oos_trades}",
        (
            "  Sample Sufficiency: ALL FOLDS SUFFICIENT"
            if report.all_folds_sufficient
            else "  Sample Sufficiency: SOME FOLDS INSUFFICIENT DATA (N < min_trade_count)"
        ),
        "-" * 72,
        "CHRONOLOGICAL FOLD DETAILS:",
    ]

    for f in report.folds:
        dt_is_start = datetime.fromtimestamp(f.is_window.start_time / 1000, tz=timezone.utc).strftime("%Y-%m-%d")
        dt_oos_end = datetime.fromtimestamp(f.oos_window.end_time / 1000, tz=timezone.utc).strftime("%Y-%m-%d")

        suff_tag = "SUFFICIENT" if f.is_sufficient_sample else "INSUFFICIENT"
        lines.append(f"[Fold {f.fold_index + 1}/{report.total_folds}] {dt_is_start} -> {dt_oos_end} | Sample: {suff_tag}")
        lines.append(
            f"  IS [{f.is_window.start_index}:{f.is_window.end_index}]: "
            f"Return={f.is_result.total_return_pct:+.2f}% | Max DD={f.is_result.max_drawdown_pct:.2f}% | "
            f"Trades={f.is_result.total_completed_trades} (WR={f.is_risk_metrics.win_rate_pct:.1f}%)"
            if f.is_risk_metrics.win_rate_pct is not None
            else f"  IS [{f.is_window.start_index}:{f.is_window.end_index}]: "
            f"Return={f.is_result.total_return_pct:+.2f}% | Max DD={f.is_result.max_drawdown_pct:.2f}% | Trades=0"
        )
        lines.append(
            f"  OOS [{f.oos_window.start_index}:{f.oos_window.end_index}]: "
            f"Return={f.oos_result.total_return_pct:+.2f}% | Max DD={f.oos_result.max_drawdown_pct:.2f}% | "
            f"Trades={f.oos_result.total_completed_trades} (WR={f.oos_risk_metrics.win_rate_pct:.1f}%)"
            if f.oos_risk_metrics.win_rate_pct is not None
            else f"  OOS [{f.oos_window.start_index}:{f.oos_window.end_index}]: "
            f"Return={f.oos_result.total_return_pct:+.2f}% | Max DD={f.oos_result.max_drawdown_pct:.2f}% | Trades=0"
        )
        lines.append(
            f"  Diffs (OOS - IS): Δ Ret={f.return_pct_diff:+.2f}% | Δ DD={f.max_drawdown_diff_pct:+.2f}% | Δ PnL={f.net_pnl_diff:+,.2f} USDT"
        )
        lines.append("")

    lines.extend([
        "=" * 72,
        "WALK-FORWARD RESEARCH DISCLAIMER:",
        "- Evaluation-Only Analysis: Tests whether fixed strategy rules retain",
        "  comparable return and risk characteristics across held-out segments.",
        "  This is NOT an optimization or parameter-fitting procedure.",
        "- Past Performance Is No Guarantee: Favorable out-of-sample metrics do",
        "  not guarantee live trading profitability or immunity from regime shift.",
        "- Non-Overlapping Out-of-Sample Folds: Evaluated test segments are",
        "  strictly non-overlapping (step_bars >= test_bars) to avoid double-counting.",
        "=" * 72,
    ])

    return "\n".join(lines)


def format_walk_forward_report_json(
    report: WalkForwardReport,
    indent: int | None = 2,
) -> str:
    """Format walk-forward report into deterministic JSON string.

    Uses allow_nan=False to prevent invalid JSON tokens and ensures clean null representation.

    Args:
        report: Validated WalkForwardReport instance.
        indent: Optional JSON indentation level (default: 2).

    Returns:
        Deterministic JSON string.

    Raises:
        ValidationError: If report is not a WalkForwardReport.
        ValueError: If non-finite numbers are encountered.
    """
    if not isinstance(report, WalkForwardReport):
        raise ValidationError(
            f"Expected WalkForwardReport instance, got {type(report).__name__}."
        )

    return json.dumps(report.to_dict(), indent=indent, allow_nan=False)
