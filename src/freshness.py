"""Market Data Freshness Assessment Module.

Provides deterministic validation of candlestick recency, detects stale data,
delayed exchange updates, and missing intervals with clock injection.

================================================================================
Timezone, Timestamp & Clock Specification:
================================================================================
1. Epoch Standard:
   - All timestamps (open_time, close_time, reference_time_ms) are strictly integer
     milliseconds since the Unix epoch in UTC (POSIX epoch: 1970-01-01T00:00:00Z).
   - Timezone offsets and local timezones must NEVER be mixed with epoch milliseconds.

2. Binance Inclusive Close-Time Convention:
   - Binance Spot Kline timestamps are inclusive of the final millisecond.
   - For an interval of duration D ms, close_time is exactly `open_time + D - 1`
     (e.g., a 1m candle starting at 00:00:00.000 closes at 00:00:59.999).
   - The subsequent consecutive candle opens at `close_time + 1` (00:01:00.000).
   - At reference_time_ms == close_time, the candle has reached its exact completion
     boundary with elapsed age 0.0s.

3. Reference Clock Injection:
   - If reference_time_ms is omitted or None, it defaults to the system UTC wall clock
     via int(time.time() * 1000).
   - For deterministic automated testing and backtesting simulations, callers should
     explicitly pass reference_time_ms.

4. Configuration Integration:
   - If max_age_seconds is omitted or None, it defaults to the runtime configuration value
     `config.market_data_freshness_max_age_seconds` (or `load_config()`).
================================================================================
"""

from __future__ import annotations

import math
import time
from dataclasses import dataclass
from typing import Any, Sequence

from src.candlestick import Candle, validate_timeframe
from src.market_data import StaleDataError, ValidationError


# ==============================================================================
# Timeframe Duration Mapping
# ==============================================================================

# Exact millisecond durations for fixed intervals (1s through 1w)
TIMEFRAME_MILLISECONDS: dict[str, int] = {
    "1s": 1_000,
    "1m": 60_000,
    "3m": 180_000,
    "5m": 300_000,
    "15m": 900_000,
    "30m": 1_800_000,
    "1h": 3_600_000,
    "2h": 7_200_000,
    "4h": 14_400_000,
    "6h": 21_600_000,
    "8h": 28_800_000,
    "12h": 43_200_000,
    "1d": 86_400_000,
    "3d": 259_200_000,
    "1w": 604_800_000,
}


def timeframe_to_milliseconds(timeframe: str) -> int:
    """Return exact interval duration in milliseconds for fixed-duration timeframes.

    Args:
        timeframe: Standard timeframe identifier (e.g. '1m', '1h', '1d', '1w').

    Returns:
        Exact duration in milliseconds.

    Raises:
        ValidationError: If timeframe is invalid, or if timeframe is '1M' (monthly),
                         which has a variable calendar duration (28-31 days).
    """
    valid_tf = validate_timeframe(timeframe)
    if valid_tf == "1M":
        raise ValidationError(
            "Timeframe '1M' has a variable calendar duration (28-31 days) and cannot "
            "be converted to a fixed millisecond duration. Calculate duration dynamically from "
            "candle timestamps (candle.close_time - candle.open_time + 1)."
        )
    return TIMEFRAME_MILLISECONDS[valid_tf]


# ==============================================================================
# Freshness Report Data Structure
# ==============================================================================

@dataclass(frozen=True)
class FreshnessReport:
    """Result of market data freshness evaluation."""

    is_fresh: bool
    age_seconds: float
    max_age_seconds: float
    reference_time_ms: int
    symbol: str
    timeframe: str
    is_forming: bool
    latest_candle: Candle | None
    reason: str

    def to_dict(self) -> dict[str, Any]:
        """Convert report to standard dictionary."""
        return {
            "is_fresh": self.is_fresh,
            "age_seconds": self.age_seconds,
            "max_age_seconds": self.max_age_seconds,
            "reference_time_ms": self.reference_time_ms,
            "symbol": self.symbol,
            "timeframe": self.timeframe,
            "is_forming": self.is_forming,
            "latest_candle": self.latest_candle.to_dict() if self.latest_candle else None,
            "reason": self.reason,
        }


# ==============================================================================
# Freshness Checking Functions
# ==============================================================================

def _resolve_max_age(max_age_seconds: float | None, config: Any) -> float:
    """Resolve and validate effective max_age_seconds against config."""
    if max_age_seconds is None:
        from src.config import load_config
        cfg = config or load_config()
        return float(cfg.market_data_freshness_max_age_seconds)

    if isinstance(max_age_seconds, bool) or not isinstance(max_age_seconds, (int, float)) or max_age_seconds <= 0:
        raise ValidationError(
            f"max_age_seconds must be greater than zero, got {max_age_seconds}."
        )

    return float(max_age_seconds)


def resolve_timeframe_max_age(
    timeframe: str,
    max_age_seconds: float | None = None,
    config: Any = None,
) -> float:
    """Calculate timeframe-aware maximum allowable data age in seconds.

    Formula:
        max_age = timeframe_seconds + max(300.0, 0.10 * timeframe_seconds)

    Allows the natural interval duration of the completed candle plus a safety grace buffer.
    If an explicit override `max_age_seconds` is provided, it is validated and returned directly.
    If `config` has an explicit non-default `market_data_freshness_max_age_seconds` override
    (i.e. != 300.0), that override is honored.

    Args:
        timeframe: Standard timeframe identifier (e.g. '5m', '15m', '1h', '4h').
        max_age_seconds: Optional baseline max age override in seconds.
        config: Optional AppConfig instance.

    Returns:
        Safe maximum age in seconds.
    """
    if max_age_seconds is not None:
        if (
            isinstance(max_age_seconds, bool)
            or not isinstance(max_age_seconds, (int, float))
            or max_age_seconds <= 0
        ):
            raise ValidationError(
                f"max_age_seconds must be greater than zero, got {max_age_seconds}."
            )
        return float(max_age_seconds)

    if config is not None:
        cfg_val = getattr(config, "market_data_freshness_max_age_seconds", None)
        if cfg_val is not None and cfg_val != 300.0:
            if isinstance(cfg_val, bool) or not isinstance(cfg_val, (int, float)) or cfg_val <= 0:
                raise ValidationError(
                    f"market_data_freshness_max_age_seconds must be greater than zero, got {cfg_val}."
                )
            return float(cfg_val)

    try:
        tf_ms = timeframe_to_milliseconds(timeframe)
        tf_sec = float(tf_ms) / 1000.0
    except (ValidationError, KeyError):
        return 300.0

    grace = max(300.0, 0.10 * tf_sec)
    return tf_sec + grace


def check_candle_freshness(
    candle: Candle,
    max_age_seconds: float | None = None,
    reference_time_ms: int | None = None,
    *,
    config: Any = None,
    timeframe_aware: bool = True,
) -> FreshnessReport:
    """Assess whether a single candle is sufficiently fresh for downstream analysis.

    Args:
        candle: The Candle instance to evaluate.
        max_age_seconds: Maximum permissible data age in seconds. Defaults to
            config.market_data_freshness_max_age_seconds if None.
        reference_time_ms: Optional explicit reference epoch ms (UTC). Defaults to current wall clock.
        config: Optional AppConfig instance used when max_age_seconds is None.
        timeframe_aware: If True, calculates max age scaled to candle.timeframe + grace buffer.

    Returns:
        FreshnessReport detailing recency, age, and freshness decision.

    Raises:
        ValidationError: If candle is invalid, max_age_seconds <= 0, or reference_time_ms is invalid.
    """
    if not isinstance(candle, Candle):
        raise ValidationError(f"Expected Candle instance, got {type(candle).__name__}.")

    if timeframe_aware:
        effective_max_age = resolve_timeframe_max_age(candle.timeframe, max_age_seconds, config)
    else:
        effective_max_age = _resolve_max_age(max_age_seconds, config)

    if reference_time_ms is None:
        ref_ms = int(time.time() * 1000)
    else:
        if isinstance(reference_time_ms, bool) or not isinstance(reference_time_ms, (int, float)) or reference_time_ms <= 0:
            raise ValidationError(
                f"Invalid reference_time_ms timestamp: {reference_time_ms!r}."
            )
        ref_ms = int(reference_time_ms)

    # 1. Handling completed (closed) candle
    if candle.is_closed:
        if ref_ms < candle.close_time:
            # Future timestamp anomaly / clock skew
            diff_sec = (candle.close_time - ref_ms) / 1000.0
            return FreshnessReport(
                is_fresh=False,
                age_seconds=-diff_sec,
                max_age_seconds=effective_max_age,
                reference_time_ms=ref_ms,
                symbol=candle.symbol,
                timeframe=candle.timeframe,
                is_forming=False,
                latest_candle=candle,
                reason=(
                    f"Clock skew detected for {candle.symbol}: candle close_time "
                    f"({candle.close_time}) is {diff_sec:.2f}s in the future relative to reference time ({ref_ms})."
                ),
            )

        age_sec = (ref_ms - candle.close_time) / 1000.0
        if age_sec > effective_max_age:
            return FreshnessReport(
                is_fresh=False,
                age_seconds=age_sec,
                max_age_seconds=effective_max_age,
                reference_time_ms=ref_ms,
                symbol=candle.symbol,
                timeframe=candle.timeframe,
                is_forming=False,
                latest_candle=candle,
                reason=(
                    f"Candle for {candle.symbol} ({candle.timeframe}) is stale: "
                    f"elapsed age {age_sec:.1f}s exceeds threshold {effective_max_age:.1f}s."
                ),
            )

        return FreshnessReport(
            is_fresh=True,
            age_seconds=age_sec,
            max_age_seconds=effective_max_age,
            reference_time_ms=ref_ms,
            symbol=candle.symbol,
            timeframe=candle.timeframe,
            is_forming=False,
            latest_candle=candle,
            reason="Completed candle is fresh.",
        )

    # 2. Handling actively forming (incomplete) candle
    if ref_ms < candle.open_time:
        diff_sec = (candle.open_time - ref_ms) / 1000.0
        return FreshnessReport(
            is_fresh=False,
            age_seconds=-diff_sec,
            max_age_seconds=effective_max_age,
            reference_time_ms=ref_ms,
            symbol=candle.symbol,
            timeframe=candle.timeframe,
            is_forming=True,
            latest_candle=candle,
            reason=(
                f"Clock skew detected for {candle.symbol}: forming candle open_time "
                f"({candle.open_time}) is in the future relative to reference time ({ref_ms})."
            ),
        )

    if ref_ms <= candle.close_time:
        # Actively forming right now
        age_since_open = (ref_ms - candle.open_time) / 1000.0
        return FreshnessReport(
            is_fresh=True,
            age_seconds=age_since_open,
            max_age_seconds=effective_max_age,
            reference_time_ms=ref_ms,
            symbol=candle.symbol,
            timeframe=candle.timeframe,
            is_forming=True,
            latest_candle=candle,
            reason="Candle is actively forming within its current interval.",
        )

    # ref_ms > candle.close_time but candle was not marked closed (delayed update)
    overdue_sec = (ref_ms - candle.close_time) / 1000.0
    if overdue_sec > effective_max_age:
        return FreshnessReport(
            is_fresh=False,
            age_seconds=overdue_sec,
            max_age_seconds=effective_max_age,
            reference_time_ms=ref_ms,
            symbol=candle.symbol,
            timeframe=candle.timeframe,
            is_forming=True,
            latest_candle=candle,
            reason=(
                f"Forming candle for {candle.symbol} ({candle.timeframe}) is overdue to close: "
                f"delayed by {overdue_sec:.1f}s exceeding threshold {effective_max_age:.1f}s."
            ),
        )

    return FreshnessReport(
        is_fresh=True,
        age_seconds=overdue_sec,
        max_age_seconds=effective_max_age,
        reference_time_ms=ref_ms,
        symbol=candle.symbol,
        timeframe=candle.timeframe,
        is_forming=True,
        latest_candle=candle,
        reason="Forming candle is within acceptable delay grace period.",
    )


def check_candles_freshness(
    candles: Sequence[Candle],
    max_age_seconds: float | None = None,
    reference_time_ms: int | None = None,
    *,
    config: Any = None,
    timeframe_aware: bool = True,
) -> FreshnessReport:
    """Assess whether a sequence of candles is fresh and contains no delayed updates.

    Args:
        candles: Sequence of Candle instances (must be chronologically ordered).
        max_age_seconds: Maximum allowed age of the latest candle (defaults to config).
        reference_time_ms: Optional explicit reference timestamp.
        config: Optional AppConfig instance.
        timeframe_aware: If True, evaluates freshness scaled to candle timeframe.

    Returns:
        FreshnessReport for the candle sequence.
    """
    if timeframe_aware and candles:
        effective_max_age = resolve_timeframe_max_age(candles[-1].timeframe, max_age_seconds, config)
    else:
        effective_max_age = _resolve_max_age(max_age_seconds, config)

    if reference_time_ms is None:
        ref_ms = int(time.time() * 1000)
    else:
        if isinstance(reference_time_ms, bool) or not isinstance(reference_time_ms, (int, float)) or reference_time_ms <= 0:
            raise ValidationError(
                f"Invalid reference_time_ms timestamp: {reference_time_ms!r}."
            )
        ref_ms = int(reference_time_ms)

    if not candles:
        return FreshnessReport(
            is_fresh=False,
            age_seconds=math.inf,
            max_age_seconds=effective_max_age,
            reference_time_ms=ref_ms,
            symbol="UNKNOWN",
            timeframe="UNKNOWN",
            is_forming=False,
            latest_candle=None,
            reason="Empty candle sequence: no market data available to evaluate freshness.",
        )

    latest_candle = candles[-1]
    return check_candle_freshness(
        latest_candle,
        max_age_seconds=max_age_seconds,
        reference_time_ms=ref_ms,
        config=config,
        timeframe_aware=timeframe_aware,
    )


def assert_candle_freshness(
    candle_or_candles: Candle | Sequence[Candle],
    max_age_seconds: float | None = None,
    reference_time_ms: int | None = None,
    *,
    config: Any = None,
    timeframe_aware: bool = True,
) -> FreshnessReport:
    """Validate freshness and raise StaleDataError if data is stale.

    Args:
        candle_or_candles: Single Candle or sequence of Candles.
        max_age_seconds: Maximum permissible age in seconds (defaults to config threshold).
        reference_time_ms: Optional reference timestamp.
        config: Optional AppConfig instance.
        timeframe_aware: If True, evaluates freshness scaled to candle timeframe.

    Returns:
        FreshnessReport if data is fresh.

    Raises:
        StaleDataError: If the candle data is stale, delayed, or empty.
    """
    if isinstance(candle_or_candles, Candle):
        report = check_candle_freshness(
            candle_or_candles,
            max_age_seconds=max_age_seconds,
            reference_time_ms=reference_time_ms,
            config=config,
            timeframe_aware=timeframe_aware,
        )
    else:
        report = check_candles_freshness(
            candle_or_candles,
            max_age_seconds=max_age_seconds,
            reference_time_ms=reference_time_ms,
            config=config,
            timeframe_aware=timeframe_aware,
        )

    if not report.is_fresh:
        raise StaleDataError(report.reason)

    return report
