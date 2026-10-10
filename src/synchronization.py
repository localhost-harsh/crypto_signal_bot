"""Multi-Timeframe Candlestick Synchronization Module.

Provides robust, timestamp-based alignment of candlestick series across different
intervals without array-index assumptions, lookahead bias, or data fabrication.

================================================================================
Synchronization Convention Documentation:
================================================================================
1. Default Convention (close_time alignment):
   - In quantitative financial market analysis, a candlestick's prices and volume
     are finalized and confirmed only when the candle period ends (at close_time).
   - Therefore, by default, alignment evaluates state at the close of each candle
     in the base timeframe (base_candle.close_time).
   - For any secondary timeframe, the aligned candle is the latest confirmed candle
     whose close_time <= base_candle.close_time.
   - This mathematically prevents lookahead bias: future prices that were not yet
     formed or finalized at base_candle.close_time can never leak into the past.

2. Alternative Convention (open_time alignment) & Lookahead Risk:
   - If alignment_key is set to 'open_time', the reference timestamp is
     base_candle.open_time, and secondary candles are aligned where
     other_candle.open_time <= base_candle.open_time.
   - CAUTION / LOOKAHEAD RISK:
     Aligning historical closed candles by open_time pairs a base candle with
     a higher-timeframe candle that opened at the same timestamp. However, that
     higher-timeframe candle did not actually finalize its OHLCV until its much
     later close_time. Accessing its close price or volume at base_candle.open_time
     constitutes lookahead bias.
   - CONTRACT:
     - For causal, strictly lookahead-free trading signals, ALWAYS use the default
       alignment_key="close_time".
     - alignment_key="open_time" is provided explicitly for interval-start bucket
       grouping, session-open comparative studies, and display/visualization.

3. Missing Data & Gaps:
   - If a secondary timeframe has no candle closed at or prior to the reference
     timestamp (e.g., at the start of a series or across market halt gaps),
     its entry is explicitly set to None.
   - Candles are NEVER artificially fabricated, forward-filled, or interpolated.
================================================================================
"""

from __future__ import annotations

import bisect
from dataclasses import dataclass
from typing import Any, Mapping, Sequence

from src.candlestick import Candle
from src.market_data import ValidationError


# ==============================================================================
# Aligned Data Structures
# ==============================================================================

@dataclass(frozen=True)
class AlignedTimeframeBar:
    """Synchronized multi-timeframe candle snapshot aligned to a base timeframe bar."""

    timestamp: int
    alignment_key: str
    base_candle: Candle
    aligned_candles: dict[str, Candle | None]

    def get(self, timeframe: str) -> Candle | None:
        """Retrieve aligned candle for timeframe, or None if missing."""
        return self.aligned_candles.get(timeframe)

    @property
    def is_complete(self) -> bool:
        """Return True if all configured timeframes have confirmed candles."""
        return all(c is not None for c in self.aligned_candles.values())

    def to_dict(self) -> dict[str, Any]:
        """Convert aligned bar to dictionary representation."""
        return {
            "timestamp": self.timestamp,
            "alignment_key": self.alignment_key,
            "base_timeframe": self.base_candle.timeframe,
            "aligned_timeframes": {
                tf: (candle.to_dict() if candle is not None else None)
                for tf, candle in self.aligned_candles.items()
            },
        }


# ==============================================================================
# Validation Helpers
# ==============================================================================

def _validate_candle_series(candles: Sequence[Candle], timeframe: str) -> list[Candle]:
    """Validate chronological ordering and uniqueness of timestamps in series."""
    if not isinstance(candles, (list, tuple)):
        raise ValidationError(
            f"Candle sequence for '{timeframe}' must be a list or tuple, got {type(candles).__name__}."
        )

    series = list(candles)
    if not series:
        return series

    for item in series:
        if not isinstance(item, Candle):
            raise ValidationError(
                f"Items in '{timeframe}' sequence must be Candle instances, got {type(item).__name__}."
            )

    for i in range(len(series) - 1):
        c_curr = series[i]
        c_next = series[i + 1]

        if c_next.open_time == c_curr.open_time:
            raise ValidationError(
                f"Duplicate candle timestamp detected in '{timeframe}' at open_time {c_curr.open_time}."
            )

        if c_next.open_time < c_curr.open_time:
            raise ValidationError(
                f"Candles in '{timeframe}' are not in chronological order: "
                f"{c_curr.open_time} followed by {c_next.open_time}."
            )

    return series


# ==============================================================================
# Multi-Timeframe Alignment Functions
# ==============================================================================

def synchronize_timeframes(
    candles_by_timeframe: Mapping[str, Sequence[Candle]],
    base_timeframe: str,
    *,
    alignment_key: str = "close_time",
    confirmed_only: bool = True,
) -> list[AlignedTimeframeBar]:
    """Align multiple timeframe candle series relative to a base timeframe without lookahead bias.

    Args:
        candles_by_timeframe: Dictionary mapping timeframe strings to Candle sequences.
        base_timeframe: The primary timeframe driving the synchronization steps.
        alignment_key: 'close_time' (default, evaluates completed bars, strictly lookahead-free)
                       or 'open_time' (matches interval start; carries lookahead risk for signals).
        confirmed_only: If True, only closed candles (is_closed=True) are aligned.

    Returns:
        List of AlignedTimeframeBar objects ordered chronologically by base timeframe.

    Raises:
        ValidationError: If base_timeframe is missing, alignment_key is invalid,
                         or any sequence contains duplicates or non-chronological data.
    """
    if not candles_by_timeframe:
        raise ValidationError("candles_by_timeframe mapping cannot be empty.")

    if base_timeframe not in candles_by_timeframe:
        raise ValidationError(
            f"Base timeframe '{base_timeframe}' not found in provided timeframes: {sorted(candles_by_timeframe.keys())}."
        )

    if alignment_key not in ("close_time", "open_time"):
        raise ValidationError(
            f"Invalid alignment_key '{alignment_key}'. Must be 'close_time' or 'open_time'."
        )

    # 1. Validate and clean each series
    cleaned_series: dict[str, list[Candle]] = {}
    time_keys_by_tf: dict[str, list[int]] = {}

    for tf, candles in candles_by_timeframe.items():
        validated = _validate_candle_series(candles, tf)
        if confirmed_only:
            validated = [c for c in validated if c.is_closed]
        cleaned_series[tf] = validated

        # Extract pre-sorted alignment keys for O(log N) bisect lookup
        if alignment_key == "close_time":
            time_keys_by_tf[tf] = [c.close_time for c in validated]
        else:
            time_keys_by_tf[tf] = [c.open_time for c in validated]

    base_candles = cleaned_series[base_timeframe]
    if not base_candles:
        return []

    # 2. Synchronize each base candle against secondary timeframes
    results: list[AlignedTimeframeBar] = []
    all_timeframes = list(candles_by_timeframe.keys())

    for base_c in base_candles:
        ref_timestamp = (
            base_c.close_time if alignment_key == "close_time" else base_c.open_time
        )
        aligned: dict[str, Candle | None] = {}

        for tf in all_timeframes:
            if tf == base_timeframe:
                aligned[tf] = base_c
                continue

            tf_candles = cleaned_series[tf]
            tf_keys = time_keys_by_tf[tf]

            if not tf_candles:
                aligned[tf] = None
                continue

            # Binary search: find rightmost candle with timestamp <= ref_timestamp
            # bisect_right returns insertion point after all values <= ref_timestamp
            idx = bisect.bisect_right(tf_keys, ref_timestamp) - 1

            if idx >= 0:
                selected_candle = tf_candles[idx]
                # Double-check lookahead prevention constraint
                selected_ts = (
                    selected_candle.close_time
                    if alignment_key == "close_time"
                    else selected_candle.open_time
                )
                assert selected_ts <= ref_timestamp, "Lookahead bias violation detected!"
                aligned[tf] = selected_candle
            else:
                # No candle in this timeframe exists at or prior to ref_timestamp
                aligned[tf] = None

        results.append(
            AlignedTimeframeBar(
                timestamp=ref_timestamp,
                alignment_key=alignment_key,
                base_candle=base_c,
                aligned_candles=aligned,
            )
        )

    return results


def align_by_common_timestamps(
    candles_by_timeframe: Mapping[str, Sequence[Candle]],
    *,
    timestamp_key: str = "close_time",
    require_all: bool = False,
    confirmed_only: bool = True,
) -> list[dict[str, Any]]:
    """Align candles across timeframes sharing identical timestamps.

    Args:
        candles_by_timeframe: Dictionary mapping timeframe strings to Candle sequences.
        timestamp_key: 'close_time' or 'open_time'.
        require_all: If True, only timestamps where all timeframes have a candle are returned.
        confirmed_only: If True, only completed candles are included.

    Returns:
        List of dictionaries containing 'timestamp' and 'candles' mapping.
    """
    if not candles_by_timeframe:
        raise ValidationError("candles_by_timeframe mapping cannot be empty.")

    if timestamp_key not in ("close_time", "open_time"):
        raise ValidationError(
            f"Invalid timestamp_key '{timestamp_key}'. Must be 'close_time' or 'open_time'."
        )

    # Collect maps of timestamp -> Candle for each timeframe
    maps_by_tf: dict[str, dict[int, Candle]] = {}
    all_timestamps: set[int] = set()
    all_timeframes = list(candles_by_timeframe.keys())

    for tf, candles in candles_by_timeframe.items():
        validated = _validate_candle_series(candles, tf)
        if confirmed_only:
            validated = [c for c in validated if c.is_closed]

        tf_map: dict[int, Candle] = {}
        for c in validated:
            ts = c.close_time if timestamp_key == "close_time" else c.open_time
            tf_map[ts] = c
            all_timestamps.add(ts)
        maps_by_tf[tf] = tf_map

    sorted_timestamps = sorted(all_timestamps)
    aligned_records: list[dict[str, Any]] = []

    for ts in sorted_timestamps:
        candle_group: dict[str, Candle | None] = {}
        has_all = True

        for tf in all_timeframes:
            candle = maps_by_tf[tf].get(ts)
            candle_group[tf] = candle
            if candle is None:
                has_all = False

        if require_all and not has_all:
            continue

        aligned_records.append({"timestamp": ts, "candles": candle_group})

    return aligned_records
