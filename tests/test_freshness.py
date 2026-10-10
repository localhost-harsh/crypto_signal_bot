"""Unit tests for market data freshness assessment module."""

import pytest

from src.candlestick import Candle
from src.freshness import (
    FreshnessReport,
    assert_candle_freshness,
    check_candle_freshness,
    check_candles_freshness,
    timeframe_to_milliseconds,
)
from src.market_data import StaleDataError, ValidationError


def _dummy_candle(
    symbol: str = "BTCUSDT",
    timeframe: str = "1h",
    open_time: int = 1_000_000,
    close_time: int = 4_600_000,
    is_closed: bool = True,
) -> Candle:
    """Helper to instantiate Candle objects with specific timestamps."""
    return Candle(
        symbol=symbol,
        timeframe=timeframe,
        open_time=open_time,
        open_price=100.0,
        high_price=105.0,
        low_price=95.0,
        close_price=102.0,
        volume=50.0,
        close_time=close_time,
        is_closed=is_closed,
    )


# ==============================================================================
# Timeframe Duration Mapping Tests
# ==============================================================================

def test_timeframe_to_milliseconds():
    """Converts supported intervals to exact millisecond durations."""
    assert timeframe_to_milliseconds("1s") == 1_000
    assert timeframe_to_milliseconds("1m") == 60_000
    assert timeframe_to_milliseconds("15m") == 900_000
    assert timeframe_to_milliseconds("1h") == 3_600_000
    assert timeframe_to_milliseconds("4h") == 14_400_000
    assert timeframe_to_milliseconds("1d") == 86_400_000


def test_timeframe_to_milliseconds_invalid():
    """Unsupported timeframe raises ValidationError."""
    with pytest.raises(ValidationError):
        timeframe_to_milliseconds("10m")


def test_timeframe_to_milliseconds_monthly_raises_validation_error():
    """Variable calendar month timeframe '1M' must raise ValidationError rather than assuming a static 30 days."""
    with pytest.raises(ValidationError, match="variable calendar"):
        timeframe_to_milliseconds("1M")


# ==============================================================================
# Completed Candle Freshness Tests
# ==============================================================================

def test_completed_candle_is_fresh():
    """Candle closed within max_age_seconds is evaluated as fresh."""
    # Candle closed at 1_000_000 ms. Reference time is 1_050_000 ms (50 seconds later).
    candle = _dummy_candle(close_time=1_000_000, is_closed=True)
    report = check_candle_freshness(candle, max_age_seconds=60.0, reference_time_ms=1_050_000)

    assert report.is_fresh is True
    assert report.age_seconds == 50.0
    assert report.max_age_seconds == 60.0
    assert report.is_forming is False
    assert "fresh" in report.reason.lower()


def test_completed_candle_is_stale():
    """Candle closed longer ago than max_age_seconds is evaluated as stale."""
    # Candle closed at 1_000_000 ms. Reference time is 1_200_000 ms (200 seconds later).
    candle = _dummy_candle(close_time=1_000_000, is_closed=True)
    report = check_candle_freshness(candle, max_age_seconds=60.0, reference_time_ms=1_200_000)

    assert report.is_fresh is False
    assert report.age_seconds == 200.0
    assert "stale" in report.reason.lower()


def test_completed_candle_clock_skew_future_timestamp():
    """Candle closing in the future relative to reference clock triggers skew detection."""
    # Candle closed at 2_000_000 ms. Reference time is 1_000_000 ms (1000s in past).
    candle = _dummy_candle(close_time=2_000_000, is_closed=True)
    report = check_candle_freshness(candle, max_age_seconds=60.0, reference_time_ms=1_000_000)

    assert report.is_fresh is False
    assert "skew" in report.reason.lower()


# ==============================================================================
# Forming Candle Freshness Tests
# ==============================================================================

def test_forming_candle_actively_forming_is_fresh():
    """Actively forming candle within open_time..close_time is fresh."""
    # Interval: 1_000_000 to 2_000_000. Reference time: 1_500_000 (midway).
    candle = _dummy_candle(open_time=1_000_000, close_time=2_000_000, is_closed=False)
    report = check_candle_freshness(candle, max_age_seconds=60.0, reference_time_ms=1_500_000)

    assert report.is_fresh is True
    assert report.is_forming is True
    assert report.age_seconds == 500.0


def test_forming_candle_overdue_is_stale():
    """Forming candle past its close time exceeding max_age is marked stale."""
    # Interval: 1_000_000 to 2_000_000. Reference time: 2_100_000 (100s past close, max_age=60s).
    candle = _dummy_candle(open_time=1_000_000, close_time=2_000_000, is_closed=False)
    report = check_candle_freshness(candle, max_age_seconds=60.0, reference_time_ms=2_100_000)

    assert report.is_fresh is False
    assert report.is_forming is True
    assert "overdue" in report.reason.lower()


def test_forming_candle_future_open_time():
    """Forming candle whose open time is in the future relative to clock is marked not fresh."""
    # Interval: 3_000_000 to 4_000_000. Reference time: 2_000_000.
    candle = _dummy_candle(open_time=3_000_000, close_time=4_000_000, is_closed=False)
    report = check_candle_freshness(candle, max_age_seconds=60.0, reference_time_ms=2_000_000)

    assert report.is_fresh is False
    assert "skew" in report.reason.lower()


# ==============================================================================
# Candle Sequence Freshness Tests
# ==============================================================================

def test_check_candles_freshness_sequence():
    """Evaluates freshness on latest candle in sequence."""
    c1 = _dummy_candle(close_time=1_000_000)
    c2 = _dummy_candle(close_time=2_000_000)

    # Reference time is 2_030_000 (30s after c2 close, max_age=60s)
    report = check_candles_freshness([c1, c2], max_age_seconds=60.0, reference_time_ms=2_030_000)
    assert report.is_fresh is True
    assert report.latest_candle == c2


def test_check_candles_freshness_empty_sequence():
    """Empty sequence evaluates as not fresh with clear reason."""
    report = check_candles_freshness([], max_age_seconds=60.0, reference_time_ms=1_000_000)
    assert report.is_fresh is False
    assert "Empty candle sequence" in report.reason


# ==============================================================================
# Domain Exception & Assertion Tests
# ==============================================================================

def test_assert_candle_freshness_raises_stale_data_error():
    """assert_candle_freshness raises StaleDataError when data is stale."""
    candle = _dummy_candle(close_time=1_000_000)
    with pytest.raises(StaleDataError, match="stale"):
        assert_candle_freshness(candle, max_age_seconds=60.0, reference_time_ms=1_100_000)


def test_assert_candle_freshness_success():
    """assert_candle_freshness returns report when data is fresh."""
    candle = _dummy_candle(close_time=1_000_000)
    report = assert_candle_freshness(candle, max_age_seconds=60.0, reference_time_ms=1_010_000)
    assert isinstance(report, FreshnessReport)
    assert report.is_fresh is True


# ==============================================================================
# Validation Error Tests
# ==============================================================================

@pytest.mark.parametrize("invalid_max_age", [0, -1, -50.0])
def test_check_candle_freshness_invalid_max_age(invalid_max_age):
    """max_age_seconds <= 0 raises ValidationError."""
    candle = _dummy_candle()
    with pytest.raises(ValidationError, match="max_age_seconds must be greater than zero"):
        check_candle_freshness(candle, max_age_seconds=invalid_max_age)


@pytest.mark.parametrize("invalid_ref", [0, -100, "not_int", True])
def test_check_candle_freshness_invalid_reference_time(invalid_ref):
    """Invalid reference_time_ms raises ValidationError."""
    candle = _dummy_candle()
    with pytest.raises(ValidationError, match="Invalid reference_time_ms"):
        check_candle_freshness(candle, max_age_seconds=60.0, reference_time_ms=invalid_ref)


# ==============================================================================
# Edge-Case Audit Tests
# ==============================================================================

def test_completed_candle_exact_boundaries_before_at_after_close_time():
    """Test exact millisecond boundaries immediately before, at, and after close_time."""
    # Binance 1m candle: 00:00:00.000 (60,000) to 00:00:59.999 (119,999 inclusive)
    candle = _dummy_candle(open_time=60_000, close_time=119_999, is_closed=True)

    # 1. 1 ms BEFORE close_time: clock skew detected (future timestamp)
    rep_before = check_candle_freshness(candle, max_age_seconds=60.0, reference_time_ms=119_998)
    assert rep_before.is_fresh is False
    assert rep_before.age_seconds < 0
    assert "clock skew" in rep_before.reason.lower()

    # 2. AT exact close_time: candle is complete and fresh with 0.0s elapsed age
    rep_at = check_candle_freshness(candle, max_age_seconds=60.0, reference_time_ms=119_999)
    assert rep_at.is_fresh is True
    assert rep_at.age_seconds == 0.0
    assert rep_at.is_forming is False

    # 3. 1 ms AFTER close_time (next interval open): fresh with 0.001s age
    rep_after = check_candle_freshness(candle, max_age_seconds=60.0, reference_time_ms=120_000)
    assert rep_after.is_fresh is True
    assert round(rep_after.age_seconds, 3) == 0.001


def test_completed_candle_exact_staleness_threshold_boundary():
    """Candle is fresh at exact threshold and becomes stale immediately after."""
    candle = _dummy_candle(open_time=60_000, close_time=119_999, is_closed=True)
    # Threshold: 180.0 seconds (180,000 ms) -> boundary is 119_999 + 180_000 = 299_999 ms

    # At exact threshold (age == 180.0s): fresh!
    rep_thresh = check_candle_freshness(candle, max_age_seconds=180.0, reference_time_ms=299_999)
    assert rep_thresh.is_fresh is True
    assert rep_thresh.age_seconds == 180.0

    # 1 ms past threshold (age == 180.001s): stale!
    rep_stale = check_candle_freshness(candle, max_age_seconds=180.0, reference_time_ms=300_000)
    assert rep_stale.is_fresh is False
    assert round(rep_stale.age_seconds, 3) == 180.001
    assert "stale" in rep_stale.reason.lower()


def test_forming_candle_exact_boundaries():
    """Forming candle handles open_time, active interval, and overdue grace threshold."""
    candle = _dummy_candle(open_time=60_000, close_time=119_999, is_closed=False)

    # 1. 1 ms before open_time: clock skew
    rep_before_open = check_candle_freshness(candle, max_age_seconds=180.0, reference_time_ms=59_999)
    assert rep_before_open.is_fresh is False
    assert "clock skew" in rep_before_open.reason.lower()

    # 2. At exact open_time: actively forming, age 0.0s
    rep_at_open = check_candle_freshness(candle, max_age_seconds=180.0, reference_time_ms=60_000)
    assert rep_at_open.is_fresh is True
    assert rep_at_open.age_seconds == 0.0

    # 3. At exact close_time: still within interval
    rep_at_close = check_candle_freshness(candle, max_age_seconds=180.0, reference_time_ms=119_999)
    assert rep_at_close.is_fresh is True

    # 4. 1 ms after close_time: delayed update, but within 180s grace period
    rep_overdue_grace = check_candle_freshness(candle, max_age_seconds=180.0, reference_time_ms=120_000)
    assert rep_overdue_grace.is_fresh is True
    assert "grace period" in rep_overdue_grace.reason.lower()

    # 5. At exact grace boundary (119_999 + 180_000 = 299_999): still within grace
    rep_at_grace_limit = check_candle_freshness(candle, max_age_seconds=180.0, reference_time_ms=299_999)
    assert rep_at_grace_limit.is_fresh is True

    # 6. Past grace limit: overdue and stale
    rep_past_grace = check_candle_freshness(candle, max_age_seconds=180.0, reference_time_ms=300_000)
    assert rep_past_grace.is_fresh is False
    assert "overdue" in rep_past_grace.reason.lower()


def test_freshness_default_max_age_from_config():
    """When max_age_seconds is None, defaults to config.market_data_freshness_max_age_seconds."""
    from src.config import AppConfig

    cfg = AppConfig(market_data_freshness_max_age_seconds=120.0)
    candle = _dummy_candle(open_time=60_000, close_time=119_999, is_closed=True)

    # 1. 100s after close (< 120s): fresh
    rep_fresh = check_candle_freshness(candle, reference_time_ms=219_999, config=cfg)
    assert rep_fresh.is_fresh is True
    assert rep_fresh.max_age_seconds == 120.0

    # 2. 150s after close (> 120s): stale
    rep_stale = check_candle_freshness(candle, reference_time_ms=269_999, config=cfg)
    assert rep_stale.is_fresh is False
    assert rep_stale.max_age_seconds == 120.0

    # 3. assert_candle_freshness uses default config
    assert_candle_freshness(candle, reference_time_ms=219_999, config=cfg)
    with pytest.raises(StaleDataError):
        assert_candle_freshness(candle, reference_time_ms=269_999, config=cfg)


def test_check_candle_freshness_boolean_max_age_raises_error():
    """Passing boolean True/False as max_age_seconds raises ValidationError."""
    candle = _dummy_candle()
    with pytest.raises(ValidationError, match="max_age_seconds must be greater than zero"):
        check_candle_freshness(candle, max_age_seconds=True)
