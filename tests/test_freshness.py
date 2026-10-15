"""Unit tests for market data freshness assessment module."""

import pytest

from src.candlestick import Candle
from src.freshness import (
    FreshnessReport,
    assert_candle_freshness,
    check_candle_freshness,
    check_candles_freshness,
    resolve_timeframe_max_age,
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


# ==============================================================================
# Milestone 22C-1: Timeframe-Aware Freshness & Boundary Tests
# ==============================================================================

def test_resolve_timeframe_max_age_audited_formula():
    """Verify resolve_timeframe_max_age accurately applies tf_sec + max(300, 10% tf_sec)."""
    # 5m: 300s + max(300, 30) = 600s
    assert resolve_timeframe_max_age("5m") == 600.0
    # 15m: 900s + max(300, 90) = 1200s
    assert resolve_timeframe_max_age("15m") == 1200.0
    # 1h: 3600s + max(300, 360) = 3960s
    assert resolve_timeframe_max_age("1h") == 3960.0
    # 4h: 14400s + max(300, 1440) = 15840s
    assert resolve_timeframe_max_age("4h") == 15840.0
    # 1m: 60s + max(300, 6) = 360s
    assert resolve_timeframe_max_age("1m") == 360.0
    # 1d: 86400s + max(300, 8640) = 95040s
    assert resolve_timeframe_max_age("1d") == 95040.0


def test_timeframe_aware_freshness_boundaries_5m():
    """Boundary test for 5m candles: normal, boundary, just-over, future, clock-skew."""
    # 5m candle: duration 300,000 ms. max_age = 600.0s (600,000 ms)
    candle = _dummy_candle(timeframe="5m", open_time=0, close_time=299_999, is_closed=True)

    # 1. Normal age: 150s after close
    rep_normal = check_candle_freshness(candle, reference_time_ms=299_999 + 150_000)
    assert rep_normal.is_fresh is True
    assert rep_normal.age_seconds == 150.0
    assert rep_normal.max_age_seconds == 600.0

    # 2. Exact allowed boundary: age == 600.0s
    rep_boundary = check_candle_freshness(candle, reference_time_ms=299_999 + 600_000)
    assert rep_boundary.is_fresh is True
    assert rep_boundary.age_seconds == 600.0
    assert rep_boundary.max_age_seconds == 600.0

    # 3. Just-over boundary: age == 600.001s (1ms past)
    rep_stale = check_candle_freshness(candle, reference_time_ms=299_999 + 600_001)
    assert rep_stale.is_fresh is False
    assert round(rep_stale.age_seconds, 3) == 600.001
    assert "stale" in rep_stale.reason.lower()
    with pytest.raises(StaleDataError):
        assert_candle_freshness(candle, reference_time_ms=299_999 + 600_001)

    # 4. Clock skew / Future timestamp: 1ms before close_time
    rep_skew = check_candle_freshness(candle, reference_time_ms=299_998)
    assert rep_skew.is_fresh is False
    assert rep_skew.age_seconds < 0.0
    assert "clock skew" in rep_skew.reason.lower()


def test_timeframe_aware_freshness_boundaries_15m():
    """Boundary test for 15m candles: normal, boundary, just-over, future, clock-skew."""
    # 15m candle: duration 900,000 ms. max_age = 1200.0s (1,200,000 ms)
    candle = _dummy_candle(timeframe="15m", open_time=0, close_time=899_999, is_closed=True)

    # 1. Normal age: 450s after close (would fail under old 300s limit!)
    rep_normal = check_candle_freshness(candle, reference_time_ms=899_999 + 450_000)
    assert rep_normal.is_fresh is True
    assert rep_normal.age_seconds == 450.0
    assert rep_normal.max_age_seconds == 1200.0

    # 2. Exact allowed boundary: age == 1200.0s
    rep_boundary = check_candle_freshness(candle, reference_time_ms=899_999 + 1_200_000)
    assert rep_boundary.is_fresh is True
    assert rep_boundary.age_seconds == 1200.0

    # 3. Just-over boundary: age == 1200.001s (1ms past)
    rep_stale = check_candle_freshness(candle, reference_time_ms=899_999 + 1_200_001)
    assert rep_stale.is_fresh is False
    assert round(rep_stale.age_seconds, 3) == 1200.001
    with pytest.raises(StaleDataError):
        assert_candle_freshness(candle, reference_time_ms=899_999 + 1_200_001)

    # 4. Clock skew / Future timestamp: 1ms before close_time
    rep_skew = check_candle_freshness(candle, reference_time_ms=899_998)
    assert rep_skew.is_fresh is False
    assert rep_skew.age_seconds < 0.0
    assert "clock skew" in rep_skew.reason.lower()


def test_timeframe_aware_freshness_boundaries_1h():
    """Boundary test for 1h candles: normal, boundary, just-over, future, clock-skew."""
    # 1h candle: duration 3,600,000 ms. max_age = 3960.0s (3,960,000 ms)
    candle = _dummy_candle(timeframe="1h", open_time=0, close_time=3_599_999, is_closed=True)

    # 1. Normal age: 1800s after close (would fail under old 300s limit!)
    rep_normal = check_candle_freshness(candle, reference_time_ms=3_599_999 + 1_800_000)
    assert rep_normal.is_fresh is True
    assert rep_normal.age_seconds == 1800.0
    assert rep_normal.max_age_seconds == 3960.0

    # 2. Exact allowed boundary: age == 3960.0s
    rep_boundary = check_candle_freshness(candle, reference_time_ms=3_599_999 + 3_960_000)
    assert rep_boundary.is_fresh is True
    assert rep_boundary.age_seconds == 3960.0

    # 3. Just-over boundary: age == 3960.001s (1ms past)
    rep_stale = check_candle_freshness(candle, reference_time_ms=3_599_999 + 3_960_001)
    assert rep_stale.is_fresh is False
    assert round(rep_stale.age_seconds, 3) == 3960.001
    with pytest.raises(StaleDataError):
        assert_candle_freshness(candle, reference_time_ms=3_599_999 + 3_960_001)

    # 4. Clock skew / Future timestamp: 1ms before close_time
    rep_skew = check_candle_freshness(candle, reference_time_ms=3_599_998)
    assert rep_skew.is_fresh is False
    assert rep_skew.age_seconds < 0.0
    assert "clock skew" in rep_skew.reason.lower()


def test_timeframe_aware_freshness_boundaries_4h():
    """Boundary test for 4h candles: normal, boundary, just-over, future, clock-skew."""
    # 4h candle: duration 14,400,000 ms. max_age = 15840.0s (15,840,000 ms)
    candle = _dummy_candle(timeframe="4h", open_time=0, close_time=14_399_999, is_closed=True)

    # 1. Normal age: 7200s after close (would fail under old 300s limit!)
    rep_normal = check_candle_freshness(candle, reference_time_ms=14_399_999 + 7_200_000)
    assert rep_normal.is_fresh is True
    assert rep_normal.age_seconds == 7200.0
    assert rep_normal.max_age_seconds == 15840.0

    # 2. Exact allowed boundary: age == 15840.0s
    rep_boundary = check_candle_freshness(candle, reference_time_ms=14_399_999 + 15_840_000)
    assert rep_boundary.is_fresh is True
    assert rep_boundary.age_seconds == 15840.0

    # 3. Just-over boundary: age == 15840.001s (1ms past)
    rep_stale = check_candle_freshness(candle, reference_time_ms=14_399_999 + 15_840_001)
    assert rep_stale.is_fresh is False
    assert round(rep_stale.age_seconds, 3) == 15840.001
    with pytest.raises(StaleDataError):
        assert_candle_freshness(candle, reference_time_ms=14_399_999 + 15_840_001)

    # 4. Clock skew / Future timestamp: 1ms before close_time
    rep_skew = check_candle_freshness(candle, reference_time_ms=14_399_998)
    assert rep_skew.is_fresh is False
    assert rep_skew.age_seconds < 0.0
    assert "clock skew" in rep_skew.reason.lower()


def test_freshness_user_override_interactions():
    """Verify precedence: explicit argument > custom config override > timeframe-aware default."""
    from src.config import AppConfig

    candle_1h = _dummy_candle(timeframe="1h", open_time=0, close_time=3_599_999, is_closed=True)

    # 1. Explicit max_age_seconds argument overrides timeframe formula
    rep_explicit = check_candle_freshness(
        candle_1h,
        max_age_seconds=45.0,
        reference_time_ms=3_599_999 + 40_000,
    )
    assert rep_explicit.is_fresh is True
    assert rep_explicit.max_age_seconds == 45.0

    rep_explicit_stale = check_candle_freshness(
        candle_1h,
        max_age_seconds=45.0,
        reference_time_ms=3_599_999 + 50_000,
    )
    assert rep_explicit_stale.is_fresh is False
    assert rep_explicit_stale.max_age_seconds == 45.0

    # 2. Custom AppConfig override overrides timeframe formula when max_age_seconds is None
    custom_cfg = AppConfig(market_data_freshness_max_age_seconds=120.0)
    rep_custom_cfg = check_candle_freshness(
        candle_1h,
        reference_time_ms=3_599_999 + 100_000,
        config=custom_cfg,
    )
    assert rep_custom_cfg.is_fresh is True
    assert rep_custom_cfg.max_age_seconds == 120.0

    rep_custom_cfg_stale = check_candle_freshness(
        candle_1h,
        reference_time_ms=3_599_999 + 130_000,
        config=custom_cfg,
    )
    assert rep_custom_cfg_stale.is_fresh is False
    assert rep_custom_cfg_stale.max_age_seconds == 120.0

    # 3. Default AppConfig (300.0) yields to timeframe-aware formula
    default_cfg = AppConfig(market_data_freshness_max_age_seconds=300.0)
    rep_default_cfg = check_candle_freshness(
        candle_1h,
        reference_time_ms=3_599_999 + 1_800_000,
        config=default_cfg,
    )
    assert rep_default_cfg.is_fresh is True
    assert rep_default_cfg.max_age_seconds == 3960.0


def test_closed_candle_rule_and_lookahead_prevention():
    """Verify unclosed candles are strictly rejected to prevent lookahead bias."""
    from src.signals import SignalEngine
    from src.analysis import MarketAnalysisSnapshot, MACDValue, REGIME_BULLISH

    # An unclosed candle even with zero elapsed age must raise ValidationError
    unclosed_candle = _dummy_candle(
        symbol="BTCUSDT",
        timeframe="1h",
        open_time=0,
        close_time=3_599_999,
        is_closed=False,
    )
    snapshot = MarketAnalysisSnapshot(
        symbol="BTCUSDT",
        timeframe="1h",
        timestamp=3_599_999,
        latest_close=102.0,
        sma={20: 100.0, 50: 98.0},
        ema={12: 101.0, 26: 99.0},
        rsi=55.0,
        macd=MACDValue(macd=1.0, signal=0.5, histogram=0.5),
        atr=2.0,
        trend_regime=REGIME_BULLISH,
        summary="Test Bullish",
    )

    engine = SignalEngine(timeframe_aware_freshness=True)

    # evaluate_snapshot must reject unclosed candle with ValidationError
    with pytest.raises(ValidationError, match="unclosed candle"):
        engine.evaluate_snapshot(snapshot, unclosed_candle, reference_time_ms=3_599_999)

    # Forming candle evaluated via check_candle_freshness flags is_forming=True
    forming_rep = check_candle_freshness(unclosed_candle, reference_time_ms=1_000_000)
    assert forming_rep.is_forming is True


def test_signal_engine_multi_timeframe_evaluation():
    """Verify SignalEngine evaluates multi-timeframe candles (5m, 15m, 1h, 4h) at normal ages."""
    from src.signals import SignalEngine
    from src.analysis import MarketAnalysisSnapshot, MACDValue, REGIME_BULLISH

    engine = SignalEngine(timeframe_aware_freshness=True)

    cases = [
        ("5m", 299_999, 150_000),      # 150s age on 5m
        ("15m", 899_999, 500_000),     # 500s age on 15m (>300s!)
        ("1h", 3_599_999, 1_800_000),   # 1800s age on 1h (>300s!)
        ("4h", 14_399_999, 7_200_000),  # 7200s age on 4h (>300s!)
    ]

    for tf, close_ms, delay_ms in cases:
        candle = _dummy_candle(
            symbol="BTCUSDT",
            timeframe=tf,
            open_time=0,
            close_time=close_ms,
            is_closed=True,
        )
        snap = MarketAnalysisSnapshot(
            symbol="BTCUSDT",
            timeframe=tf,
            timestamp=close_ms,
            latest_close=102.0,
            sma={20: 100.0, 50: 98.0},
            ema={12: 101.0, 26: 99.0},
            rsi=55.0,
            macd=MACDValue(macd=1.0, signal=0.5, histogram=0.5),
            atr=2.0,
            trend_regime=REGIME_BULLISH,
            summary=f"Bullish {tf}",
        )
        ref_time = close_ms + delay_ms
        sig = engine.evaluate_snapshot(snap, candle, reference_time_ms=ref_time)
        assert sig.symbol == "BTCUSDT"
        assert sig.timeframe == tf

    # If an engine explicitly configures max_data_age_seconds=300.0, 1h candle at 1800s must fail
    strict_engine = SignalEngine(max_data_age_seconds=300.0)
    c_1h = _dummy_candle(timeframe="1h", open_time=0, close_time=3_599_999, is_closed=True)
    snap_1h = MarketAnalysisSnapshot(
        symbol="BTCUSDT",
        timeframe="1h",
        timestamp=3_599_999,
        latest_close=102.0,
        sma={20: 100.0, 50: 98.0},
        ema={12: 101.0, 26: 99.0},
        rsi=55.0,
        macd=MACDValue(macd=1.0, signal=0.5, histogram=0.5),
        atr=2.0,
        trend_regime=REGIME_BULLISH,
        summary="Bullish 1h",
    )
    with pytest.raises(StaleDataError):
        strict_engine.evaluate_snapshot(snap_1h, c_1h, reference_time_ms=3_599_999 + 1_800_000)
