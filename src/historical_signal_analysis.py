"""Historical Signal Performance Analysis Module.

Provides deterministic, offline descriptive analysis of historical SignalEvaluation
records grouped strictly by (symbol, timeframe, signal_type, horizon_bars),
with configurable sample-size validation, statistics on completed outcomes,
and standard-compliant JSON/terminal serialization.
"""

from __future__ import annotations

import json
import math
import statistics
from dataclasses import dataclass
from typing import Any, Sequence

from src.market_data import ValidationError
from src.signal_evaluation import HorizonEvaluation, SignalEvaluation
from src.signals import SIGNAL_BUY, SIGNAL_HOLD, SIGNAL_SELL, SUPPORTED_SIGNALS

# Sensible default minimum completed sample size for statistical sufficiency
DEFAULT_MIN_SAMPLE_SIZE: int = 5


# ==============================================================================
# Domain Data Structures
# ==============================================================================

@dataclass(frozen=True)
class HistoricalSignalPerformanceGroup:
    """Immutable performance statistics for a specific (symbol, timeframe, signal_type, horizon) cohort."""

    symbol: str
    timeframe: str
    signal_type: str
    horizon_bars: int
    total_evaluations: int
    completed_evaluations: int
    incomplete_evaluations: int
    mean_return_pct: float | None
    median_return_pct: float | None
    positive_return_pct: float | None
    negative_return_pct: float | None
    mean_favorable_excursion_pct: float | None
    mean_adverse_excursion_pct: float | None
    min_sample_size: int
    is_sufficient_sample: bool

    def __post_init__(self) -> None:
        """Validate cohort invariants and enforce strict numeric integrity."""
        if not isinstance(self.symbol, str) or not self.symbol:
            raise ValidationError(f"symbol must be non-empty str, got {self.symbol!r}.")
        if not isinstance(self.timeframe, str) or not self.timeframe:
            raise ValidationError(f"timeframe must be non-empty str, got {self.timeframe!r}.")
        if not isinstance(self.signal_type, str) or self.signal_type not in SUPPORTED_SIGNALS:
            raise ValidationError(
                f"signal_type must be one of {SUPPORTED_SIGNALS}, got {self.signal_type!r}."
            )
        if (
            isinstance(self.horizon_bars, bool)
            or not isinstance(self.horizon_bars, int)
            or self.horizon_bars < 1
        ):
            raise ValidationError(
                f"horizon_bars must be positive int, got {self.horizon_bars!r}."
            )

        for name, val in (
            ("total_evaluations", self.total_evaluations),
            ("completed_evaluations", self.completed_evaluations),
            ("incomplete_evaluations", self.incomplete_evaluations),
        ):
            if isinstance(val, bool) or not isinstance(val, int) or val < 0:
                raise ValidationError(f"{name} must be non-negative int, got {val!r}.")

        if self.total_evaluations != (self.completed_evaluations + self.incomplete_evaluations):
            raise ValidationError(
                f"total_evaluations ({self.total_evaluations}) must equal completed "
                f"({self.completed_evaluations}) + incomplete ({self.incomplete_evaluations})."
            )

        if (
            isinstance(self.min_sample_size, bool)
            or not isinstance(self.min_sample_size, int)
            or self.min_sample_size < 1
        ):
            raise ValidationError(
                f"min_sample_size must be positive int, got {self.min_sample_size!r}."
            )

        expected_sufficient = self.completed_evaluations >= self.min_sample_size
        if not isinstance(self.is_sufficient_sample, bool) or self.is_sufficient_sample != expected_sufficient:
            raise ValidationError(
                f"is_sufficient_sample must be bool matching completed >= min_sample_size, "
                f"expected {expected_sufficient}, got {self.is_sufficient_sample!r}."
            )

        if self.completed_evaluations == 0:
            # When completed sample count is zero, performance metrics must be strictly None
            for name, val in (
                ("mean_return_pct", self.mean_return_pct),
                ("median_return_pct", self.median_return_pct),
                ("positive_return_pct", self.positive_return_pct),
                ("negative_return_pct", self.negative_return_pct),
                ("mean_favorable_excursion_pct", self.mean_favorable_excursion_pct),
                ("mean_adverse_excursion_pct", self.mean_adverse_excursion_pct),
            ):
                if val is not None:
                    raise ValidationError(
                        f"Zero completed evaluations requires {name} to be None, got {val!r}."
                    )
        else:
            for name, val in (
                ("mean_return_pct", self.mean_return_pct),
                ("median_return_pct", self.median_return_pct),
                ("positive_return_pct", self.positive_return_pct),
                ("negative_return_pct", self.negative_return_pct),
            ):
                if (
                    val is None
                    or isinstance(val, bool)
                    or not isinstance(val, (int, float))
                    or not math.isfinite(val)
                ):
                    raise ValidationError(
                        f"{name} must be finite float when completed_evaluations > 0, got {val!r}."
                    )

            if self.positive_return_pct is not None and not (0.0 <= self.positive_return_pct <= 100.0):
                raise ValidationError(
                    f"positive_return_pct must be in [0.0, 100.0], got {self.positive_return_pct}."
                )
            if self.negative_return_pct is not None and not (0.0 <= self.negative_return_pct <= 100.0):
                raise ValidationError(
                    f"negative_return_pct must be in [0.0, 100.0], got {self.negative_return_pct}."
                )

            for name, val in (
                ("mean_favorable_excursion_pct", self.mean_favorable_excursion_pct),
                ("mean_adverse_excursion_pct", self.mean_adverse_excursion_pct),
            ):
                if val is not None:
                    if (
                        isinstance(val, bool)
                        or not isinstance(val, (int, float))
                        or not math.isfinite(val)
                    ):
                        raise ValidationError(f"{name} must be finite float or None, got {val!r}.")

    def to_dict(self) -> dict[str, Any]:
        """Convert group to dictionary representation with standard primitive types."""
        return {
            "symbol": self.symbol,
            "timeframe": self.timeframe,
            "signal_type": self.signal_type,
            "horizon_bars": self.horizon_bars,
            "total_evaluations": self.total_evaluations,
            "completed_evaluations": self.completed_evaluations,
            "incomplete_evaluations": self.incomplete_evaluations,
            "mean_return_pct": self.mean_return_pct,
            "median_return_pct": self.median_return_pct,
            "positive_return_pct": self.positive_return_pct,
            "negative_return_pct": self.negative_return_pct,
            "mean_favorable_excursion_pct": self.mean_favorable_excursion_pct,
            "mean_adverse_excursion_pct": self.mean_adverse_excursion_pct,
            "min_sample_size": self.min_sample_size,
            "is_sufficient_sample": self.is_sufficient_sample,
        }


@dataclass(frozen=True)
class HistoricalSignalAnalysisResult:
    """Immutable container aggregating historical signal performance groups."""

    total_evaluations_analyzed: int
    min_sample_size: int
    groups: tuple[HistoricalSignalPerformanceGroup, ...]

    def __post_init__(self) -> None:
        """Enforce container immutability and validate group elements."""
        if (
            isinstance(self.total_evaluations_analyzed, bool)
            or not isinstance(self.total_evaluations_analyzed, int)
            or self.total_evaluations_analyzed < 0
        ):
            raise ValidationError(
                f"total_evaluations_analyzed must be non-negative int, got {self.total_evaluations_analyzed!r}."
            )
        if (
            isinstance(self.min_sample_size, bool)
            or not isinstance(self.min_sample_size, int)
            or self.min_sample_size < 1
        ):
            raise ValidationError(
                f"min_sample_size must be positive int, got {self.min_sample_size!r}."
            )

        object.__setattr__(self, "groups", tuple(self.groups))
        for idx, g in enumerate(self.groups):
            if not isinstance(g, HistoricalSignalPerformanceGroup):
                raise ValidationError(
                    f"groups element at index {idx} must be HistoricalSignalPerformanceGroup, got {type(g).__name__}."
                )

    def get_group(
        self, symbol: str, timeframe: str, signal_type: str, horizon_bars: int
    ) -> HistoricalSignalPerformanceGroup | None:
        """Retrieve group statistics by exact cohort identifier."""
        for g in self.groups:
            if (
                g.symbol == symbol
                and g.timeframe == timeframe
                and g.signal_type == signal_type
                and g.horizon_bars == horizon_bars
            ):
                return g
        return None

    def to_dict(self) -> dict[str, Any]:
        """Convert analysis result to dictionary with standard primitive types."""
        return {
            "total_evaluations_analyzed": self.total_evaluations_analyzed,
            "min_sample_size": self.min_sample_size,
            "total_groups": len(self.groups),
            "groups": [g.to_dict() for g in self.groups],
        }

    def to_json(self, indent: int = 2) -> str:
        """Serialize result to a deterministic, valid JSON string."""
        return format_historical_signal_analysis_json(self, indent=indent)


# ==============================================================================
# Analysis Engine Function
# ==============================================================================

def analyze_historical_signal_performance(
    evaluations: Sequence[SignalEvaluation],
    *,
    min_sample_size: int = DEFAULT_MIN_SAMPLE_SIZE,
) -> HistoricalSignalAnalysisResult:
    """Analyze historical SignalEvaluation records grouped strictly by cohort.

    Groups evaluations strictly by (symbol, timeframe, signal_type, horizon_bars).
    Calculates outcome statistics strictly on completed forward outcomes, isolating
    incomplete windows.

    Parameters
    ----------
    evaluations : Sequence[SignalEvaluation]
        Sequence of evaluated SignalEvaluation instances.
    min_sample_size : int, default 5
        Minimum completed evaluations required for a cohort to be flagged as sufficient.

    Returns
    -------
    HistoricalSignalAnalysisResult
        Immutable analysis container with deterministically sorted groups.

    Raises
    ------
    ValidationError
        If evaluations is empty, contains non-SignalEvaluation instances, or if
        min_sample_size is invalid.
    """
    if (
        isinstance(min_sample_size, bool)
        or not isinstance(min_sample_size, int)
        or min_sample_size < 1
    ):
        raise ValidationError(
            f"min_sample_size must be positive int, got {min_sample_size!r}."
        )

    if (
        isinstance(evaluations, (str, bytes, bytearray, dict))
        or not hasattr(evaluations, "__iter__")
    ):
        raise ValidationError(
            f"evaluations must be an iterable sequence of SignalEvaluation instances, "
            f"got {type(evaluations).__name__}."
        )

    eval_list: list[SignalEvaluation] = []
    for idx, ev in enumerate(evaluations):
        if not isinstance(ev, SignalEvaluation):
            raise ValidationError(
                f"evaluations element at index {idx} must be SignalEvaluation instance, got {type(ev).__name__}."
            )
        eval_list.append(ev)

    if not eval_list:
        raise ValidationError("evaluations sequence cannot be empty.")

    # Group completed and incomplete evaluations by (symbol, timeframe, signal_type, horizon_bars)
    grouped: dict[tuple[str, str, str, int], list[HorizonEvaluation]] = {}
    for ev in eval_list:
        sym = ev.signal.symbol
        tf = ev.signal.timeframe
        sig_type = ev.signal.signal
        for h, h_eval in ev.horizons.items():
            key = (sym, tf, sig_type, h)
            grouped.setdefault(key, []).append(h_eval)

    # Sort keys deterministically by (symbol, timeframe, signal_type, horizon_bars)
    sorted_keys = sorted(grouped.keys())

    group_results: list[HistoricalSignalPerformanceGroup] = []
    for (sym, tf, sig_type, h) in sorted_keys:
        h_evals = grouped[(sym, tf, sig_type, h)]
        total_evals = len(h_evals)
        completed = [e for e in h_evals if e.is_complete]
        completed_count = len(completed)
        incomplete_count = total_evals - completed_count

        if completed_count > 0:
            returns = [
                e.price_return_pct for e in completed if e.price_return_pct is not None
            ]
            mean_return = sum(returns) / completed_count if returns else None
            median_return = float(statistics.median(returns)) if returns else None
            pos_pct = (
                (sum(1 for r in returns if r > 0.0) / completed_count) * 100.0
                if returns
                else None
            )
            neg_pct = (
                (sum(1 for r in returns if r < 0.0) / completed_count) * 100.0
                if returns
                else None
            )

            favs = [
                e.favorable_excursion_pct
                for e in completed
                if e.favorable_excursion_pct is not None
            ]
            mean_fav = sum(favs) / len(favs) if favs else None

            advs = [
                e.adverse_excursion_pct
                for e in completed
                if e.adverse_excursion_pct is not None
            ]
            mean_adv = sum(advs) / len(advs) if advs else None
        else:
            mean_return = None
            median_return = None
            pos_pct = None
            neg_pct = None
            mean_fav = None
            mean_adv = None

        is_sufficient = completed_count >= min_sample_size

        group_results.append(
            HistoricalSignalPerformanceGroup(
                symbol=sym,
                timeframe=tf,
                signal_type=sig_type,
                horizon_bars=h,
                total_evaluations=total_evals,
                completed_evaluations=completed_count,
                incomplete_evaluations=incomplete_count,
                mean_return_pct=mean_return,
                median_return_pct=median_return,
                positive_return_pct=pos_pct,
                negative_return_pct=neg_pct,
                mean_favorable_excursion_pct=mean_fav,
                mean_adverse_excursion_pct=mean_adv,
                min_sample_size=min_sample_size,
                is_sufficient_sample=is_sufficient,
            )
        )

    return HistoricalSignalAnalysisResult(
        total_evaluations_analyzed=len(eval_list),
        min_sample_size=min_sample_size,
        groups=tuple(group_results),
    )


# ==============================================================================
# JSON Serialization
# ==============================================================================

def format_historical_signal_analysis_json(
    result: HistoricalSignalAnalysisResult, indent: int = 2
) -> str:
    """Format HistoricalSignalAnalysisResult as deterministic, standard-compliant JSON.

    Parameters
    ----------
    result : HistoricalSignalAnalysisResult
        Validated analysis result container.
    indent : int, default 2
        JSON indentation spaces.

    Returns
    -------
    str
        Valid JSON string with explicit nulls for unavailable metrics.

    Raises
    ------
    ValidationError
        If result is not a HistoricalSignalAnalysisResult instance.
    """
    if not isinstance(result, HistoricalSignalAnalysisResult):
        raise ValidationError(
            f"result must be HistoricalSignalAnalysisResult instance, got {type(result).__name__}."
        )

    # allow_nan=False guarantees standard JSON compliance (rejects NaN/Infinity)
    return json.dumps(result.to_dict(), indent=indent, allow_nan=False)


# ==============================================================================
# Terminal Presentation Formatter
# ==============================================================================

def _format_pct(val: float | None, signed: bool = False) -> str:
    """Format numeric float as percentage or N/A."""
    if val is None:
        return "N/A"
    if signed:
        return f"{val:+.2f}%"
    return f"{val:.2f}%"


def format_historical_signal_analysis(
    result: HistoricalSignalAnalysisResult,
) -> str:
    """Format HistoricalSignalAnalysisResult into a clean terminal report block.

    Parameters
    ----------
    result : HistoricalSignalAnalysisResult
        Validated analysis result container.

    Returns
    -------
    str
        Formatted multi-line text block suitable for terminal display.

    Raises
    ------
    ValidationError
        If result is not a HistoricalSignalAnalysisResult instance.
    """
    if not isinstance(result, HistoricalSignalAnalysisResult):
        raise ValidationError(
            f"result must be HistoricalSignalAnalysisResult instance, got {type(result).__name__}."
        )

    lines: list[str] = [
        "=" * 64,
        "  HISTORICAL SIGNAL PERFORMANCE ANALYSIS",
        "-" * 64,
        f"  Total Evaluations:  {result.total_evaluations_analyzed}",
        f"  Min Sample Size:    {result.min_sample_size}",
        f"  Cohorts Analyzed:   {len(result.groups)}",
    ]

    if not result.groups:
        lines.append("  (No analysis groups recorded)")
        lines.append("=" * 64)
        return "\n".join(lines)

    for g in result.groups:
        lines.append("-" * 64)
        lines.append(f"  [{g.symbol} | {g.timeframe} | {g.signal_type} | Horizon {g.horizon_bars}b]")

        # Sample sufficiency status
        if g.is_sufficient_sample:
            status_str = f"Sufficient Data ({g.completed_evaluations} >= {g.min_sample_size})"
        else:
            status_str = f"INSUFFICIENT DATA ({g.completed_evaluations} < {g.min_sample_size})"
        lines.append(f"  Sample Status:      {status_str}")

        lines.append(
            f"  Evaluations:        {g.total_evaluations} (Completed: {g.completed_evaluations}, Incomplete: {g.incomplete_evaluations})"
        )

        if g.completed_evaluations > 0:
            lines.append(f"  Mean Return:        {_format_pct(g.mean_return_pct, signed=True)}")
            lines.append(f"  Median Return:      {_format_pct(g.median_return_pct, signed=True)}")
            pos_str = _format_pct(g.positive_return_pct)
            neg_str = _format_pct(g.negative_return_pct)
            lines.append(f"  Outcome Split:      {pos_str} Pos / {neg_str} Neg")

            # Directional excursion labels based on signal type semantics
            if g.signal_type == SIGNAL_BUY:
                fav_label = "MFE (peak upside)"
                adv_label = "MAE (max drawdown)"
            elif g.signal_type == SIGNAL_SELL:
                fav_label = "MFE (drawdown avoided)"
                adv_label = "MAE (missed upside)"
            else:
                fav_label = "MFE (continuation)"
                adv_label = "MAE (continuation)"

            lines.append(f"  {fav_label:18}: {_format_pct(g.mean_favorable_excursion_pct, signed=True)}")
            lines.append(f"  {adv_label:18}: {_format_pct(g.mean_adverse_excursion_pct, signed=True)}")
        else:
            lines.append("  Mean Return:        N/A (no completed evaluations)")
            lines.append("  Median Return:      N/A")
            lines.append("  Outcome Split:      N/A")

    lines.append("=" * 64)
    return "\n".join(lines)
