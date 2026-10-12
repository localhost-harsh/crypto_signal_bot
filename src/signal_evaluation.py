"""Signal Quality Evaluation Foundation Module.

Deterministic, lookahead-free evaluation of post-signal market outcomes across
configurable forward horizons using subsequent candlestick data.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from types import MappingProxyType
from typing import Any, Sequence

from src.candlestick import Candle
from src.indicators import validate_candle_series
from src.market_data import ValidationError
from src.signals import (
    SIGNAL_BUY,
    SIGNAL_HOLD,
    SIGNAL_SELL,
    SUPPORTED_SIGNALS,
    TradingSignal,
)

# Default forward evaluation horizons in candle counts
DEFAULT_HORIZONS: tuple[int, ...] = (1, 3, 5, 10)


# ==============================================================================
# Horizon Validation
# ==============================================================================

def validate_evaluation_horizons(horizons: Any) -> tuple[int, ...]:
    """Validate and normalize a sequence of forward evaluation horizons.

    Args:
        horizons: Sequence of candle count intervals (e.g., [1, 3, 5, 10]).

    Returns:
        Sorted immutable tuple of unique positive integers.

    Raises:
        ValidationError: If horizons is empty, contains non-integers, booleans,
                         values < 1, or duplicate entries.
    """
    if (
        isinstance(horizons, (str, bytes, bytearray, dict))
        or not hasattr(horizons, "__iter__")
    ):
        raise ValidationError(
            f"horizons must be an iterable sequence of positive integers, got {type(horizons).__name__}."
        )

    h_list = list(horizons)
    if not h_list:
        raise ValidationError("horizons sequence cannot be empty.")

    seen: set[int] = set()
    validated: list[int] = []
    for h in h_list:
        if isinstance(h, bool) or not isinstance(h, int):
            raise ValidationError(
                f"Evaluation horizon must be positive int, got {type(h).__name__} ({h!r})."
            )
        if h < 1:
            raise ValidationError(f"Evaluation horizon must be >= 1, got {h}.")
        if h in seen:
            raise ValidationError(f"Duplicate horizon detected: {h}.")
        seen.add(h)
        validated.append(h)

    return tuple(sorted(validated))


# ==============================================================================
# Domain Data Structures
# ==============================================================================

@dataclass(frozen=True)
class HorizonEvaluation:
    """Immutable evaluation outcome for a specific forward horizon."""

    horizon_bars: int
    is_complete: bool
    observed_candles_count: int
    price_return_pct: float | None
    favorable_excursion_pct: float | None
    adverse_excursion_pct: float | None
    max_high_pct: float | None
    max_low_pct: float | None

    def __post_init__(self) -> None:
        """Validate horizon invariants and numeric integrity."""
        if (
            isinstance(self.horizon_bars, bool)
            or not isinstance(self.horizon_bars, int)
            or self.horizon_bars < 1
        ):
            raise ValidationError(
                f"horizon_bars must be positive int, got {self.horizon_bars!r}."
            )
        if (
            isinstance(self.observed_candles_count, bool)
            or not isinstance(self.observed_candles_count, int)
            or self.observed_candles_count < 0
        ):
            raise ValidationError(
                f"observed_candles_count must be non-negative int, got {self.observed_candles_count!r}."
            )

        if not self.is_complete:
            # When incomplete, performance metrics must be strictly None
            for name, val in (
                ("price_return_pct", self.price_return_pct),
                ("favorable_excursion_pct", self.favorable_excursion_pct),
                ("adverse_excursion_pct", self.adverse_excursion_pct),
                ("max_high_pct", self.max_high_pct),
                ("max_low_pct", self.max_low_pct),
            ):
                if val is not None:
                    raise ValidationError(
                        f"Incomplete horizon cannot record {name}; expected None, got {val!r}."
                    )
        else:
            if self.observed_candles_count < self.horizon_bars:
                raise ValidationError(
                    f"Complete horizon requires observed_candles_count ({self.observed_candles_count}) "
                    f">= horizon_bars ({self.horizon_bars})."
                )
            for name, val in (
                ("price_return_pct", self.price_return_pct),
                ("max_high_pct", self.max_high_pct),
                ("max_low_pct", self.max_low_pct),
            ):
                if (
                    isinstance(val, bool)
                    or not isinstance(val, (int, float))
                    or not math.isfinite(val)
                ):
                    raise ValidationError(
                        f"Complete horizon requires finite float for {name}, got {val!r}."
                    )

            for name, val in (
                ("favorable_excursion_pct", self.favorable_excursion_pct),
                ("adverse_excursion_pct", self.adverse_excursion_pct),
            ):
                if val is not None:
                    if (
                        isinstance(val, bool)
                        or not isinstance(val, (int, float))
                        or not math.isfinite(val)
                    ):
                        raise ValidationError(
                            f"{name} must be finite float or None, got {val!r}."
                        )

    def to_dict(self) -> dict[str, Any]:
        """Return a dictionary representation of the horizon evaluation."""
        return {
            "horizon_bars": self.horizon_bars,
            "is_complete": self.is_complete,
            "observed_candles_count": self.observed_candles_count,
            "price_return_pct": self.price_return_pct,
            "favorable_excursion_pct": self.favorable_excursion_pct,
            "adverse_excursion_pct": self.adverse_excursion_pct,
            "max_high_pct": self.max_high_pct,
            "max_low_pct": self.max_low_pct,
        }


@dataclass(frozen=True)
class SignalEvaluation:
    """Immutable evaluation outcome for a trading signal across multiple horizons."""

    signal: TradingSignal
    signal_bar_index: int
    reference_price: float
    reference_time_ms: int
    total_subsequent_candles: int
    horizons: MappingProxyType[int, HorizonEvaluation]

    def __post_init__(self) -> None:
        """Validate signal evaluation properties and enforce immutability."""
        if not isinstance(self.signal, TradingSignal):
            raise ValidationError(
                f"signal must be TradingSignal instance, got {type(self.signal).__name__}."
            )
        if (
            isinstance(self.signal_bar_index, bool)
            or not isinstance(self.signal_bar_index, int)
            or self.signal_bar_index < 0
        ):
            raise ValidationError(
                f"signal_bar_index must be non-negative int, got {self.signal_bar_index!r}."
            )
        if (
            isinstance(self.reference_price, bool)
            or not isinstance(self.reference_price, (int, float))
            or not math.isfinite(self.reference_price)
            or self.reference_price <= 0.0
        ):
            raise ValidationError(
                f"reference_price must be positive finite float, got {self.reference_price!r}."
            )
        if (
            isinstance(self.reference_time_ms, bool)
            or not isinstance(self.reference_time_ms, int)
            or self.reference_time_ms <= 0
        ):
            raise ValidationError(
                f"reference_time_ms must be positive int, got {self.reference_time_ms!r}."
            )
        if (
            isinstance(self.total_subsequent_candles, bool)
            or not isinstance(self.total_subsequent_candles, int)
            or self.total_subsequent_candles < 0
        ):
            raise ValidationError(
                f"total_subsequent_candles must be non-negative int, got {self.total_subsequent_candles!r}."
            )

        object.__setattr__(self, "horizons", MappingProxyType(dict(self.horizons)))

    def to_dict(self) -> dict[str, Any]:
        """Return a dictionary representation of the signal evaluation."""
        return {
            "symbol": self.signal.symbol,
            "timeframe": self.signal.timeframe,
            "signal": self.signal.signal,
            "signal_timestamp": self.signal.timestamp,
            "signal_bar_index": self.signal_bar_index,
            "reference_price": self.reference_price,
            "reference_time_ms": self.reference_time_ms,
            "total_subsequent_candles": self.total_subsequent_candles,
            "horizons": {h: ev.to_dict() for h, ev in self.horizons.items()},
        }


# ==============================================================================
# Evaluation Logic
# ==============================================================================

def evaluate_signal(
    signal: TradingSignal,
    candles: Sequence[Candle],
    horizons: Sequence[int] = DEFAULT_HORIZONS,
) -> SignalEvaluation:
    """Evaluate post-signal market outcomes across forward horizons strictly without lookahead.

    Parameters
    ----------
    signal : TradingSignal
        The historical signal to evaluate, generated on a closed candle.
    candles : Sequence[Candle]
        Chronological, non-overlapping candlestick series containing the signal candle
        and subsequent evaluation candles.
    horizons : Sequence[int], default (1, 3, 5, 10)
        Forward evaluation intervals expressed in candle counts.

    Returns
    -------
    SignalEvaluation
        Immutable evaluation results for each requested horizon.

    Raises
    ------
    ValidationError
        If signal or candles are invalid, out-of-order, or if signal timestamp
        is not found in the candle series.
    """
    if not isinstance(signal, TradingSignal):
        raise ValidationError(
            f"signal must be TradingSignal instance, got {type(signal).__name__}."
        )

    if (
        isinstance(candles, (str, bytes, bytearray, dict))
        or not hasattr(candles, "__iter__")
    ):
        raise ValidationError(
            f"candles must be an iterable sequence of Candle instances, got {type(candles).__name__}."
        )

    # Validate candles strictly for chronology, positive prices, and OHLC consistency
    validated_candles = list(validate_candle_series(candles))
    if not validated_candles:
        raise ValidationError("candles sequence cannot be empty for signal evaluation.")

    # Validate evaluation horizons
    norm_horizons = validate_evaluation_horizons(horizons)

    # Locate the signal candle by close timestamp and verify symbol/timeframe attribution
    signal_idx: int | None = None
    for idx, c in enumerate(validated_candles):
        if c.close_time == signal.timestamp:
            if c.symbol != signal.symbol:
                raise ValidationError(
                    f"Symbol mismatch between signal ({signal.symbol}) and candle ({c.symbol}) "
                    f"at timestamp {signal.timestamp}."
                )
            if c.timeframe != signal.timeframe:
                raise ValidationError(
                    f"Timeframe mismatch between signal ({signal.timeframe}) and candle ({c.timeframe}) "
                    f"at timestamp {signal.timestamp}."
                )
            signal_idx = idx
            break

    if signal_idx is None:
        raise ValidationError(
            f"Signal timestamp {signal.timestamp} not found in candle series for "
            f"{signal.symbol} ({signal.timeframe})."
        )

    signal_candle = validated_candles[signal_idx]
    if not signal_candle.is_closed:
        raise ValidationError(
            f"Signal candle at index {signal_idx} (timestamp {signal.timestamp}) must be closed."
        )

    # Reference price is strictly the closing price of the signal candle
    ref_price = signal_candle.close_price
    ref_time_ms = signal_candle.close_time
    total_candles = len(validated_candles)
    total_subsequent = total_candles - 1 - signal_idx

    # Evaluate each horizon using strictly subsequent candles (indices > signal_idx)
    horizon_results: dict[int, HorizonEvaluation] = {}
    for h in norm_horizons:
        if total_subsequent >= h:
            # Complete horizon: exactly h subsequent candles exist
            subsequent_slice = validated_candles[signal_idx + 1 : signal_idx + 1 + h]
            terminal_candle = subsequent_slice[-1]
            p_h = terminal_candle.close_price

            # Raw market price return from reference close to terminal close
            price_return_pct = ((p_h - ref_price) / ref_price) * 100.0

            # Raw maximum high and low excursions across future candles
            max_high = max(c.high_price for c in subsequent_slice)
            min_low = min(c.low_price for c in subsequent_slice)
            max_high_pct = ((max_high - ref_price) / ref_price) * 100.0
            max_low_pct = ((min_low - ref_price) / ref_price) * 100.0

            # Directional interpretation based on signal type
            if signal.signal == SIGNAL_BUY:
                # BUY: upward movement is favorable (+), downward movement is adverse (-)
                favorable_excursion_pct = max(0.0, max_high_pct)
                adverse_excursion_pct = min(0.0, max_low_pct)
            elif signal.signal == SIGNAL_SELL:
                # SELL: In a spot long-only architecture, SELL represents an exit.
                # Downward movement after exit is favorable (drawdown avoided / loss prevented).
                # Upward movement after exit is adverse (missed upside / opportunity cost).
                favorable_excursion_pct = max(0.0, -max_low_pct)
                adverse_excursion_pct = min(0.0, -max_high_pct)
            else:
                # HOLD: Routine continuation without directional entry or exit commitment
                favorable_excursion_pct = None
                adverse_excursion_pct = None

            horizon_results[h] = HorizonEvaluation(
                horizon_bars=h,
                is_complete=True,
                observed_candles_count=h,
                price_return_pct=price_return_pct,
                favorable_excursion_pct=favorable_excursion_pct,
                adverse_excursion_pct=adverse_excursion_pct,
                max_high_pct=max_high_pct,
                max_low_pct=max_low_pct,
            )
        else:
            # Incomplete horizon: insufficient subsequent candles exist
            horizon_results[h] = HorizonEvaluation(
                horizon_bars=h,
                is_complete=False,
                observed_candles_count=total_subsequent,
                price_return_pct=None,
                favorable_excursion_pct=None,
                adverse_excursion_pct=None,
                max_high_pct=None,
                max_low_pct=None,
            )

    return SignalEvaluation(
        signal=signal,
        signal_bar_index=signal_idx,
        reference_price=ref_price,
        reference_time_ms=ref_time_ms,
        total_subsequent_candles=total_subsequent,
        horizons=MappingProxyType(horizon_results),
    )


def evaluate_signals(
    signals: Sequence[TradingSignal],
    candles: Sequence[Candle],
    horizons: Sequence[int] = DEFAULT_HORIZONS,
) -> tuple[SignalEvaluation, ...]:
    """Evaluate a chronological sequence of trading signals against a shared candle series.

    Parameters
    ----------
    signals : Sequence[TradingSignal]
        Chronological sequence of validated TradingSignal instances.
    candles : Sequence[Candle]
        Chronological, non-overlapping candlestick series containing signal candles
        and subsequent evaluation candles.
    horizons : Sequence[int], default (1, 3, 5, 10)
        Forward evaluation intervals expressed in candle counts.

    Returns
    -------
    tuple[SignalEvaluation, ...]
        Tuple of evaluated SignalEvaluation instances.

    Raises
    ------
    ValidationError
        If signals are out of chronological order, invalid, or empty.
    """
    if (
        isinstance(signals, (str, bytes, bytearray, dict))
        or not hasattr(signals, "__iter__")
    ):
        raise ValidationError(
            f"signals must be an iterable sequence of TradingSignal instances, "
            f"got {type(signals).__name__}."
        )

    sig_list: list[TradingSignal] = []
    for s in signals:
        if not isinstance(s, TradingSignal):
            raise ValidationError(
                f"signals elements must be TradingSignal instances, got {type(s).__name__}."
            )
        sig_list.append(s)

    if not sig_list:
        raise ValidationError("signals sequence cannot be empty.")

    # Strictly enforce chronological ordering of signals (do not silently sort)
    for i in range(1, len(sig_list)):
        prev = sig_list[i - 1]
        curr = sig_list[i]
        if curr.timestamp < prev.timestamp:
            raise ValidationError(
                f"signals must be in non-decreasing chronological order by timestamp: "
                f"signal at {curr.timestamp} appeared after {prev.timestamp}."
            )

    results: list[SignalEvaluation] = []
    for sig in sig_list:
        results.append(evaluate_signal(sig, candles, horizons=horizons))

    return tuple(results)


# ==============================================================================
# Aggregation
# ==============================================================================

@dataclass(frozen=True)
class HorizonSummary:
    """Immutable aggregate summary for a specific signal type and forward horizon."""

    signal_type: str
    horizon_bars: int
    total_evaluations: int
    completed_evaluations: int
    incomplete_evaluations: int
    mean_price_return_pct: float | None
    positive_return_ratio: float | None
    negative_return_ratio: float | None
    mean_favorable_excursion_pct: float | None
    mean_adverse_excursion_pct: float | None

    def to_dict(self) -> dict[str, Any]:
        """Return a dictionary representation of the horizon summary."""
        return {
            "signal_type": self.signal_type,
            "horizon_bars": self.horizon_bars,
            "total_evaluations": self.total_evaluations,
            "completed_evaluations": self.completed_evaluations,
            "incomplete_evaluations": self.incomplete_evaluations,
            "mean_price_return_pct": self.mean_price_return_pct,
            "positive_return_ratio": self.positive_return_ratio,
            "negative_return_ratio": self.negative_return_ratio,
            "mean_favorable_excursion_pct": self.mean_favorable_excursion_pct,
            "mean_adverse_excursion_pct": self.mean_adverse_excursion_pct,
        }


@dataclass(frozen=True)
class SignalQualitySummary:
    """Immutable collection of horizon summaries across evaluated signals."""

    total_signals_evaluated: int
    horizons: tuple[int, ...]
    summaries: MappingProxyType[tuple[str, int], HorizonSummary]

    def get_summary(
        self, signal_type: str, horizon_bars: int
    ) -> HorizonSummary | None:
        """Retrieve horizon summary for a specific signal type and horizon."""
        return self.summaries.get((signal_type, horizon_bars))

    def to_dict(self) -> dict[str, Any]:
        """Return a dictionary representation of the aggregate quality summary."""
        return {
            "total_signals_evaluated": self.total_signals_evaluated,
            "horizons": list(self.horizons),
            "summaries": [s.to_dict() for s in self.summaries.values()],
        }


def aggregate_signal_evaluations(
    evaluations: Sequence[SignalEvaluation],
) -> SignalQualitySummary:
    """Aggregate completed signal evaluations grouped by signal type and forward horizon.

    Parameters
    ----------
    evaluations : Sequence[SignalEvaluation]
        Sequence of evaluated SignalEvaluation instances.

    Returns
    -------
    SignalQualitySummary
        Immutable aggregate quality summary keeping incomplete horizons separate.
    """
    if (
        isinstance(evaluations, (str, bytes, bytearray, dict))
        or not hasattr(evaluations, "__iter__")
    ):
        raise ValidationError(
            f"evaluations must be an iterable sequence of SignalEvaluation instances, "
            f"got {type(evaluations).__name__}."
        )

    eval_list: list[SignalEvaluation] = []
    for ev in evaluations:
        if not isinstance(ev, SignalEvaluation):
            raise ValidationError(
                f"evaluations elements must be SignalEvaluation instances, "
                f"got {type(ev).__name__}."
            )
        eval_list.append(ev)

    if not eval_list:
        return SignalQualitySummary(
            total_signals_evaluated=0,
            horizons=(),
            summaries=MappingProxyType({}),
        )

    # Collect unique horizons across evaluations
    horizons_set: set[int] = set()
    for ev in eval_list:
        horizons_set.update(ev.horizons.keys())
    sorted_horizons = tuple(sorted(horizons_set))

    # Group completed and incomplete evaluations by (signal_type, horizon_bars)
    grouped: dict[tuple[str, int], list[HorizonEvaluation]] = {}
    for ev in eval_list:
        sig_type = ev.signal.signal
        for h, h_eval in ev.horizons.items():
            key = (sig_type, h)
            grouped.setdefault(key, []).append(h_eval)

    summaries: dict[tuple[str, int], HorizonSummary] = {}
    for (sig_type, h), h_evals in grouped.items():
        total_count = len(h_evals)
        completed = [e for e in h_evals if e.is_complete]
        incomplete_count = total_count - len(completed)

        if completed:
            completed_count = len(completed)
            returns = [
                e.price_return_pct
                for e in completed
                if e.price_return_pct is not None
            ]
            mean_return = sum(returns) / completed_count if returns else None
            pos_ratio = (
                sum(1 for r in returns if r > 0.0) / completed_count
                if returns
                else None
            )
            neg_ratio = (
                sum(1 for r in returns if r < 0.0) / completed_count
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
            completed_count = 0
            mean_return = None
            pos_ratio = None
            neg_ratio = None
            mean_fav = None
            mean_adv = None

        summaries[(sig_type, h)] = HorizonSummary(
            signal_type=sig_type,
            horizon_bars=h,
            total_evaluations=total_count,
            completed_evaluations=completed_count,
            incomplete_evaluations=incomplete_count,
            mean_price_return_pct=mean_return,
            positive_return_ratio=pos_ratio,
            negative_return_ratio=neg_ratio,
            mean_favorable_excursion_pct=mean_fav,
            mean_adverse_excursion_pct=mean_adv,
        )

    return SignalQualitySummary(
        total_signals_evaluated=len(eval_list),
        horizons=sorted_horizons,
        summaries=MappingProxyType(summaries),
    )
