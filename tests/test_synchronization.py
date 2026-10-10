"""Unit tests for multi-timeframe candlestick synchronization module."""

import pytest

from src.candlestick import Candle
from src.market_data import ValidationError
from src.synchronization import (
    AlignedTimeframeBar,
    align_by_common_timestamps,
    synchronize_timeframes,
)


def _make_candle(
    symbol: str,
    timeframe: str,
    open_time: int,
    close_time: int,
    price: float = 100.0,
    is_closed: bool = True,
) -> Candle:
    """Helper to build consistent Candle instances for synchronization tests."""
    return Candle(
        symbol=symbol,
        timeframe=timeframe,
        open_time=open_time,
        open_price=price,
        high_price=price + 5.0,
        low_price=price - 5.0,
        close_price=price + 2.0,
        volume=100.0,
        close_time=close_time,
        is_closed=is_closed,
    )


# ==============================================================================
# Prevention of Lookahead Bias & Core Alignment Tests
# ==============================================================================

def test_synchronization_prevents_lookahead_bias():
    """Higher-timeframe candles must NEVER be aligned before they have closed."""
    # 1h candle 1: 09:00 - 09:59:59.999
    c_1h_09 = _make_candle("BTCUSDT", "1h", 900_000, 959_999, price=100.0)
    # 1h candle 2: 10:00 - 10:59:59.999
    c_1h_10 = _make_candle("BTCUSDT", "1h", 1_000_000, 1_059_999, price=110.0)

    # Four 15m candles during the 10:00 hour:
    # 15m-1: 10:00 - 10:14:59.999
    c_15m_1 = _make_candle("BTCUSDT", "15m", 1_000_000, 1_014_999, price=101.0)
    # 15m-2: 10:15 - 10:29:59.999
    c_15m_2 = _make_candle("BTCUSDT", "15m", 1_015_000, 1_029_999, price=103.0)
    # 15m-3: 10:30 - 10:44:59.999
    c_15m_3 = _make_candle("BTCUSDT", "15m", 1_030_000, 1_044_999, price=106.0)
    # 15m-4: 10:45 - 10:59:59.999
    c_15m_4 = _make_candle("BTCUSDT", "15m", 1_045_000, 1_059_999, price=110.0)

    series = {
        "15m": [c_15m_1, c_15m_2, c_15m_3, c_15m_4],
        "1h": [c_1h_09, c_1h_10],
    }

    aligned = synchronize_timeframes(series, base_timeframe="15m", alignment_key="close_time")
    assert len(aligned) == 4

    # At 10:14:59.999, the 10:00 1h candle has NOT closed yet!
    # The latest confirmed 1h candle is the 09:00 candle (closed at 959_999).
    bar_1 = aligned[0]
    assert bar_1.base_candle == c_15m_1
    assert bar_1.get("1h") == c_1h_09
    assert bar_1.get("1h") != c_1h_10  # Zero lookahead bias!

    # At 10:29:59.999: still c_1h_09
    bar_2 = aligned[1]
    assert bar_2.get("1h") == c_1h_09

    # At 10:44:59.999: still c_1h_09
    bar_3 = aligned[2]
    assert bar_3.get("1h") == c_1h_09

    # At 10:59:59.999: c_1h_10 has now completed and closed!
    bar_4 = aligned[3]
    assert bar_4.base_candle == c_15m_4
    assert bar_4.get("1h") == c_1h_10  # Now confirmed!


def test_synchronization_missing_past_data_returns_none():
    """If no candle in secondary timeframe has closed prior to base candle close, value is None."""
    # Base 15m candle starts at 10:00
    c_15m = _make_candle("BTCUSDT", "15m", 1_000_000, 1_014_999)
    # 1h candle only starts at 10:00 and closes at 10:59:59.999 (no 09:00 candle exists)
    c_1h = _make_candle("BTCUSDT", "1h", 1_000_000, 1_059_999)

    series = {
        "15m": [c_15m],
        "1h": [c_1h],
    }

    aligned = synchronize_timeframes(series, base_timeframe="15m")
    assert len(aligned) == 1
    # Because c_1h closes AFTER c_15m, and no prior 1h candle exists:
    assert aligned[0].get("1h") is None
    assert aligned[0].is_complete is False


def test_synchronization_open_time_alignment():
    """Alignment using open_time matches candles by open_time <= base_candle.open_time."""
    c_15m_1 = _make_candle("BTCUSDT", "15m", 1000, 1014)
    c_15m_2 = _make_candle("BTCUSDT", "15m", 1015, 1029)
    c_1h_1 = _make_candle("BTCUSDT", "1h", 1000, 1059)

    series = {"15m": [c_15m_1, c_15m_2], "1h": [c_1h_1]}

    aligned = synchronize_timeframes(
        series,
        base_timeframe="15m",
        alignment_key="open_time",
        confirmed_only=False,
    )
    assert len(aligned) == 2
    assert aligned[0].get("1h") == c_1h_1
    assert aligned[1].get("1h") == c_1h_1


def test_synchronization_completed_vs_forming_candles():
    """When confirmed_only=True, forming (unclosed) candles are filtered out."""
    c_15m = _make_candle("BTCUSDT", "15m", 1000, 1014, is_closed=True)
    c_1h_forming = _make_candle("BTCUSDT", "1h", 900, 959, is_closed=False)

    series = {"15m": [c_15m], "1h": [c_1h_forming]}

    # 1. With confirmed_only=True: forming candle is ignored -> None
    aligned_confirmed = synchronize_timeframes(series, base_timeframe="15m", confirmed_only=True)
    assert aligned_confirmed[0].get("1h") is None

    # 2. With confirmed_only=False: forming candle can be aligned
    aligned_unconfirmed = synchronize_timeframes(series, base_timeframe="15m", confirmed_only=False)
    assert aligned_unconfirmed[0].get("1h") == c_1h_forming


# ==============================================================================
# Validation & Error Handling Tests
# ==============================================================================

def test_synchronization_duplicate_timestamps_rejected():
    """Duplicate timestamps in any series must raise ValidationError."""
    c1 = _make_candle("BTCUSDT", "15m", 1000, 1014)
    c2 = _make_candle("BTCUSDT", "15m", 1000, 1014)  # Duplicate open_time!

    series = {"15m": [c1, c2]}
    with pytest.raises(ValidationError, match="Duplicate candle timestamp"):
        synchronize_timeframes(series, base_timeframe="15m")


def test_synchronization_non_chronological_rejected():
    """Out-of-order candles in any series must raise ValidationError."""
    c1 = _make_candle("BTCUSDT", "15m", 2000, 2014)
    c2 = _make_candle("BTCUSDT", "15m", 1000, 1014)  # Earlier timestamp follows!

    series = {"15m": [c1, c2]}
    with pytest.raises(ValidationError, match="chronological order"):
        synchronize_timeframes(series, base_timeframe="15m")


def test_synchronization_missing_base_timeframe():
    """Base timeframe not in mapping raises ValidationError."""
    c1 = _make_candle("BTCUSDT", "1h", 1000, 1059)
    with pytest.raises(ValidationError, match="Base timeframe '15m' not found"):
        synchronize_timeframes({"1h": [c1]}, base_timeframe="15m")


def test_synchronization_invalid_alignment_key():
    """Invalid alignment_key string raises ValidationError."""
    c1 = _make_candle("BTCUSDT", "1h", 1000, 1059)
    with pytest.raises(ValidationError, match="Invalid alignment_key"):
        synchronize_timeframes({"1h": [c1]}, base_timeframe="1h", alignment_key="median_time")


def test_synchronization_empty_mapping():
    """Empty mapping raises ValidationError."""
    with pytest.raises(ValidationError, match="cannot be empty"):
        synchronize_timeframes({}, base_timeframe="1h")


# ==============================================================================
# Common Timestamp Grouping Tests
# ==============================================================================

def test_align_by_common_timestamps():
    """Groups candles sharing exact timestamps with require_all option."""
    c_15m_1 = _make_candle("BTCUSDT", "15m", 1000, 1014)
    c_15m_2 = _make_candle("BTCUSDT", "15m", 1015, 1029)
    c_1h_1 = _make_candle("BTCUSDT", "1h", 900, 1014)  # Closes at 1014 matching 15m_1

    series = {"15m": [c_15m_1, c_15m_2], "1h": [c_1h_1]}

    # 1. require_all=False: returns both 1014 (both present) and 1029 (1h missing)
    records = align_by_common_timestamps(series, timestamp_key="close_time", require_all=False)
    assert len(records) == 2
    assert records[0]["timestamp"] == 1014
    assert records[0]["candles"]["15m"] == c_15m_1
    assert records[0]["candles"]["1h"] == c_1h_1

    assert records[1]["timestamp"] == 1029
    assert records[1]["candles"]["15m"] == c_15m_2
    assert records[1]["candles"]["1h"] is None

    # 2. require_all=True: returns only timestamp 1014 where all timeframes have candles
    strict_records = align_by_common_timestamps(series, timestamp_key="close_time", require_all=True)
    assert len(strict_records) == 1
    assert strict_records[0]["timestamp"] == 1014


# ==============================================================================
# Edge-Case Audit Tests
# ==============================================================================

def test_synchronization_shared_boundary_close_time():
    """When base and secondary candles share the exact close_time boundary, alignment succeeds."""
    # Base 15m candle ending at 10:59:59.999
    c_15m = _make_candle("BTCUSDT", "15m", 1_045_000, 1_059_999, price=105.0)
    # Higher timeframe 1h candle also ending at 10:59:59.999
    c_1h = _make_candle("BTCUSDT", "1h", 1_000_000, 1_059_999, price=100.0)

    series = {"15m": [c_15m], "1h": [c_1h]}
    aligned = synchronize_timeframes(series, base_timeframe="15m", alignment_key="close_time")

    assert len(aligned) == 1
    bar = aligned[0]
    assert bar.timestamp == 1_059_999
    assert bar.base_candle == c_15m
    # Exactly at close boundary, the 1h candle has completed and must be aligned
    assert bar.get("1h") == c_1h
    assert bar.is_complete is True


def test_synchronization_unclosed_or_future_candle_never_influences_earlier_base():
    """An unclosed or future higher-timeframe candle cannot leak into earlier base candles."""
    # Three 15m candles
    c_15m_1 = _make_candle("BTCUSDT", "15m", 1_000_000, 1_014_999)
    c_15m_2 = _make_candle("BTCUSDT", "15m", 1_015_000, 1_029_999)
    c_15m_3 = _make_candle("BTCUSDT", "15m", 1_030_000, 1_044_999)

    # 1h candle that is unclosed (is_closed=False)
    c_1h_forming = _make_candle("BTCUSDT", "1h", 1_000_000, 1_059_999, is_closed=False)
    # Future 1h candle (closing at 1_159_999)
    c_1h_future = _make_candle("BTCUSDT", "1h", 1_100_000, 1_159_999, is_closed=True)

    series = {
        "15m": [c_15m_1, c_15m_2, c_15m_3],
        "1h": [c_1h_forming, c_1h_future],
    }

    # confirmed_only=True: neither the unclosed nor future 1h candle can be matched
    aligned = synchronize_timeframes(series, base_timeframe="15m", confirmed_only=True)
    assert len(aligned) == 3
    for bar in aligned:
        assert bar.get("1h") is None
        assert bar.is_complete is False


def test_synchronization_open_time_vs_close_time_contract():
    """Demonstrates open_time interval-start grouping vs lookahead-free close_time alignment."""
    # 1h candle from 1000 to 1059
    c_1h = _make_candle("BTCUSDT", "1h", 1000, 1059, price=200.0)
    # First 15m candle from 1000 to 1014
    c_15m_1 = _make_candle("BTCUSDT", "15m", 1000, 1014, price=100.0)

    series = {"15m": [c_15m_1], "1h": [c_1h]}

    # 1. Close-time alignment (default, lookahead-free):
    # At 1014, c_1h has not closed yet (closes at 1059). No earlier 1h candle exists -> None
    close_aligned = synchronize_timeframes(series, base_timeframe="15m", alignment_key="close_time")
    assert close_aligned[0].get("1h") is None

    # 2. Open-time alignment (interval-start grouping):
    # Matches other.open_time <= base.open_time (1000 <= 1000) -> c_1h is matched
    open_aligned = synchronize_timeframes(
        series,
        base_timeframe="15m",
        alignment_key="open_time",
        confirmed_only=False,
    )
    assert open_aligned[0].get("1h") == c_1h


def test_synchronization_gaps_remain_none_no_synthetic_candles():
    """Gaps in secondary timeframes are represented as None; no synthetic candles are created."""
    # 4 consecutive 1h candles
    c_1h_1 = _make_candle("BTCUSDT", "1h", 1_000, 1_059)
    c_1h_2 = _make_candle("BTCUSDT", "1h", 1_060, 1_119)
    c_1h_3 = _make_candle("BTCUSDT", "1h", 1_120, 1_179)
    c_1h_4 = _make_candle("BTCUSDT", "1h", 1_180, 1_239)

    # 4h series is missing entirely for this window (e.g., market halt or data gap)
    series = {
        "1h": [c_1h_1, c_1h_2, c_1h_3, c_1h_4],
        "4h": [],  # Completely empty
    }

    aligned = synchronize_timeframes(series, base_timeframe="1h")
    assert len(aligned) == 4
    for bar in aligned:
        # Secondary timeframe missing data must be explicitly None, not a synthetic bar
        assert bar.get("4h") is None
        assert bar.is_complete is False


# ==============================================================================
# Regression Tests (BUG-20261011-01)
# ==============================================================================

def test_synchronize_single_element_invalid_object_raises_validation_error():
    """Single-element sequences containing non-Candle objects must raise ValidationError, not AttributeError."""
    # 1. Single invalid element in base timeframe
    with pytest.raises(ValidationError, match="must be Candle instances"):
        synchronize_timeframes({"15m": ["not-a-candle"]}, base_timeframe="15m")

    # 2. Single invalid element in secondary timeframe
    valid_candle = _make_candle("BTCUSDT", "15m", 1_000, 1_014)
    with pytest.raises(ValidationError, match="must be Candle instances"):
        synchronize_timeframes({"15m": [valid_candle], "1h": [12345]}, base_timeframe="15m")

    # 3. Invalid dict object in single element list
    with pytest.raises(ValidationError, match="must be Candle instances"):
        synchronize_timeframes({"15m": [{"price": 100}]}, base_timeframe="15m")


def test_align_by_common_timestamps_single_element_invalid_object_raises_validation_error():
    """align_by_common_timestamps must reject single-element sequences of non-Candle objects with ValidationError."""
    with pytest.raises(ValidationError, match="must be Candle instances"):
        align_by_common_timestamps({"15m": ["not-a-candle"]})
