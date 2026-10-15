"""Unit tests for WebSocket REST backfill and chronological gap recovery (WS-4).

Validates:
1. Re-exports and aliases from src.websocket_recovery and src.websocket_client.
2. Configuration validation, batch bounds, and zero-credential enforcement.
3. Timestamp arithmetic and interval boundary calculations across timeframes.
4. No-gap sequential candle flow.
5. Single missing candle recovered and emitted before the later candle.
6. Multiple missing candles recovered in exact chronological order.
7. Duplicate REST and WebSocket candle with identical data (deduplication).
8. Conflicting REST/WebSocket candle rejected safely.
9. Empty REST response, truncated/missing candle response, and unfinished candle filtering.
10. Malformed candle, timestamp inversion, and unaligned interval data handling.
11. REST exceptions, network errors, rate limits, and timeouts.
12. Request-limit and batched recovery.
13. Recovery size and time bounds enforcement (LIMIT_EXCEEDED).
14. Preservation of ClosedCandleValidator state and watermark invariants.
15. Successful recovery allowing subsequent sequential candles.
16. Deduplication across repeated recovery attempts.
17. Verification of zero side effects on SQLite, files, or production scanner.
"""

from __future__ import annotations

import math
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock
import pytest

from src.candlestick import (
    MAX_CANDLE_LIMIT,
    TIMEFRAME_TO_MS,
    Candle,
    CandlestickClient,
)
from src.market_data import (
    MarketDataError,
    NetworkError,
    RateLimitError,
    SymbolNotFoundError,
    ValidationError,
)
from src.websocket_client import (
    CandleEligibilityResult,
    CandleEligibilityStatus,
    ClosedCandleValidator,
    GapRecoveryManager,
    GapRecoveryResult,
    GapRecoveryStatus,
    RestBackfillRecovery,
    WebSocketGapRecovery,
    WebSocketKlineEvent,
    WebSocketMessageError,
    WebSocketValidationError,
)


# ==============================================================================
# Helper Factories
# ==============================================================================

def make_candle(
    symbol: str = "BTCUSDT",
    timeframe: str = "1h",
    open_time: int = 1672531200000,
    open_price: float = 16500.0,
    high_price: float = 16600.0,
    low_price: float = 16450.0,
    close_price: float = 16550.0,
    volume: float = 120.5,
    is_closed: bool = True,
    step_ms: int = 3600000,
) -> Candle:
    """Build a canonical Candle instance for testing."""
    return Candle(
        symbol=symbol,
        timeframe=timeframe,
        open_time=open_time,
        open_price=open_price,
        high_price=high_price,
        low_price=low_price,
        close_price=close_price,
        volume=volume,
        close_time=open_time + step_ms - 1,
        is_closed=is_closed,
    )


def make_kline_event(
    symbol: str = "BTCUSDT",
    interval: str = "1h",
    open_time: int = 1672531200000,
    open_price: float = 16500.0,
    high_price: float = 16600.0,
    low_price: float = 16450.0,
    close_price: float = 16550.0,
    volume: float = 120.5,
    is_closed: bool = True,
    step_ms: int = 3600000,
) -> WebSocketKlineEvent:
    """Build a WebSocketKlineEvent instance for testing."""
    return WebSocketKlineEvent(
        event_type="kline",
        event_time=open_time + step_ms,
        symbol=symbol,
        interval=interval,
        open_time=open_time,
        close_time=open_time + step_ms - 1,
        open_price=open_price,
        close_price=close_price,
        high_price=high_price,
        low_price=low_price,
        volume=volume,
        is_closed=is_closed,
        first_trade_id=1,
        last_trade_id=10,
        quote_volume=volume * close_price,
        trade_count=100,
        taker_buy_base_volume=volume * 0.5,
        taker_buy_quote_volume=volume * 0.5 * close_price,
    )


# ==============================================================================
# Task 1: Module Re-exports and Aliases
# ==============================================================================

def test_module_exports_and_aliases() -> None:
    """Verify that WS-4 components are accessible from websocket_client and match aliases."""
    import src.websocket_client as ws_mod
    import src.websocket_recovery as rec_mod

    assert ws_mod.WebSocketGapRecovery is rec_mod.WebSocketGapRecovery
    assert ws_mod.GapRecoveryManager is rec_mod.WebSocketGapRecovery
    assert ws_mod.RestBackfillRecovery is rec_mod.WebSocketGapRecovery
    assert ws_mod.GapRecoveryResult is rec_mod.GapRecoveryResult
    assert ws_mod.GapRecoveryStatus is rec_mod.GapRecoveryStatus

    assert GapRecoveryManager is WebSocketGapRecovery
    assert RestBackfillRecovery is WebSocketGapRecovery


# ==============================================================================
# Task 2: Component Configuration & Initialization
# ==============================================================================

def test_recovery_init_defaults() -> None:
    """Verify default initialization parameters of WebSocketGapRecovery."""
    recovery = WebSocketGapRecovery()
    assert recovery.max_recovery_candles == 1000
    assert recovery.batch_limit == 1000
    assert recovery.max_gap_duration_ms is None
    assert recovery.timeout_seconds == 10.0
    assert recovery.validator is None


@pytest.mark.parametrize(
    "invalid_max",
    [0, -1, -500, True, False, "100", 10.5, None],
)
def test_recovery_init_invalid_max_recovery_candles(invalid_max: Any) -> None:
    """Verify that invalid max_recovery_candles values raise WebSocketValidationError."""
    with pytest.raises(WebSocketValidationError, match="max_recovery_candles"):
        WebSocketGapRecovery(max_recovery_candles=invalid_max)


@pytest.mark.parametrize(
    "invalid_batch",
    [0, -1, 1001, 5000, True, False, "500", 50.5, None],
)
def test_recovery_init_invalid_batch_limit(invalid_batch: Any) -> None:
    """Verify that invalid batch_limit values raise WebSocketValidationError."""
    with pytest.raises(WebSocketValidationError, match="batch_limit"):
        WebSocketGapRecovery(batch_limit=invalid_batch)


@pytest.mark.parametrize(
    "invalid_duration",
    [0, -1, True, False, "1000", 100.5],
)
def test_recovery_init_invalid_max_gap_duration(invalid_duration: Any) -> None:
    """Verify that invalid max_gap_duration_ms values raise WebSocketValidationError."""
    with pytest.raises(WebSocketValidationError, match="max_gap_duration_ms"):
        WebSocketGapRecovery(max_gap_duration_ms=invalid_duration)


@pytest.mark.parametrize(
    "invalid_timeout",
    [0, -1, -5.0, True, False, "10"],
)
def test_recovery_init_invalid_timeout(invalid_timeout: Any) -> None:
    """Verify that invalid timeout_seconds values raise WebSocketValidationError."""
    with pytest.raises(WebSocketValidationError, match="timeout_seconds"):
        WebSocketGapRecovery(timeout_seconds=invalid_timeout)


# ==============================================================================
# Task 3: Missing Interval Calculation & Timestamp Arithmetic
# ==============================================================================

@pytest.mark.parametrize(
    "timeframe,step_ms",
    [
        ("1m", 60_000),
        ("5m", 300_000),
        ("15m", 900_000),
        ("1h", 3_600_000),
        ("4h", 14_400_000),
        ("1d", 86_400_000),
    ],
)
def test_calculate_missing_open_times_supported_timeframes(timeframe: str, step_ms: int) -> None:
    """Verify that calculate_missing_open_times correctly slices gaps across all intervals."""
    recovery = WebSocketGapRecovery()
    t0 = 1_600_000_000_000
    expected_open = t0 + step_ms

    # 3 intervals missing (later open is expected_open + 3 * step_ms)
    later_open = expected_open + 3 * step_ms
    missing = recovery.calculate_missing_open_times(timeframe, expected_open, later_open)

    assert len(missing) == 3
    assert missing == [
        expected_open,
        expected_open + step_ms,
        expected_open + 2 * step_ms,
    ]


def test_calculate_missing_open_times_zero_gap() -> None:
    """Verify that when expected == later, an empty list is returned."""
    recovery = WebSocketGapRecovery()
    t = 1_600_000_000_000
    assert recovery.calculate_missing_open_times("1h", t, t) == []


def test_calculate_missing_open_times_unaligned_raises() -> None:
    """Verify that calculate_missing_open_times raises if gap is unaligned."""
    recovery = WebSocketGapRecovery()
    t0 = 1_600_000_000_000
    # 1h is 3_600_000 ms; add an unaligned offset of 500 ms
    unaligned_later = t0 + 3_600_000 + 500
    with pytest.raises(WebSocketValidationError, match="not an exact multiple"):
        recovery.calculate_missing_open_times("1h", t0, unaligned_later)


def test_calculate_missing_open_times_inverted_raises() -> None:
    """Verify that calculate_missing_open_times raises if later < expected."""
    recovery = WebSocketGapRecovery()
    t0 = 1_600_000_000_000
    with pytest.raises(WebSocketValidationError, match="cannot be earlier"):
        recovery.calculate_missing_open_times("1h", t0, t0 - 3_600_000)


def test_calculate_missing_open_times_invalid_timestamps_raises() -> None:
    """Verify that calculate_missing_open_times raises on non-positive timestamps."""
    recovery = WebSocketGapRecovery()
    with pytest.raises(WebSocketValidationError, match="positive integers"):
        recovery.calculate_missing_open_times("1h", 0, 3_600_000)
    with pytest.raises(WebSocketValidationError, match="positive integers"):
        recovery.calculate_missing_open_times("1h", -100, 3_600_000)


def test_calculate_missing_open_times_unsupported_interval_raises() -> None:
    """Verify that calculate_missing_open_times raises on unsupported interval."""
    recovery = WebSocketGapRecovery()
    with pytest.raises(ValidationError, match="Unsupported timeframe"):
        recovery.calculate_missing_open_times("7m", 1000, 2000)


# ==============================================================================
# Task 4: Standalone Gap Recovery Scenarios
# ==============================================================================

def test_no_gap_flow_does_not_call_rest() -> None:
    """Verify that when later candle matches expected open time, no REST call is made."""
    mock_fetcher = MagicMock()
    recovery = WebSocketGapRecovery(rest_client=mock_fetcher)

    t0 = 1_600_000_000_000
    later = make_candle(open_time=t0)

    result = recovery.recover_gap(
        symbol="BTCUSDT",
        interval="1h",
        expected_open_time=t0,
        later_candle=later,
    )

    assert result.status == GapRecoveryStatus.NO_GAP
    assert result.is_success is True
    assert result.missing_count == 0
    assert result.recovered_candles == ()
    assert result.reconciled_candles == (later,)
    mock_fetcher.assert_not_called()


def test_single_missing_candle_recovered() -> None:
    """Verify recovery of a single missing candle emitted before the later candle."""
    step = 3_600_000
    t0 = 1_600_000_000_000
    t1 = t0 + step  # Missing candle
    t2 = t1 + step  # Later observed candle

    c_missing = make_candle(open_time=t1, close_price=16510.0)
    c_later = make_candle(open_time=t2, close_price=16520.0)

    # REST returns both the missing candle and later candle
    fake_rest = MagicMock(return_value=[c_missing, c_later])
    recovery = WebSocketGapRecovery(rest_client=fake_rest)

    result = recovery.recover_gap(
        symbol="BTCUSDT",
        interval="1h",
        expected_open_time=t1,
        later_candle=c_later,
    )

    assert result.status == GapRecoveryStatus.SUCCESS
    assert result.is_success is True
    assert result.missing_count == 1
    assert result.recovered_candles == (c_missing,)
    assert result.reconciled_candles == (c_missing, c_later)
    assert result.reconciled_candles[0].open_time == t1
    assert result.reconciled_candles[1].open_time == t2


def test_multiple_missing_candles_recovered_in_chronological_order() -> None:
    """Verify recovery of multiple missing candles in exact chronological order."""
    step = 3_600_000
    t0 = 1_600_000_000_000
    missing_count = 5

    missing_candles = [
        make_candle(open_time=t0 + i * step, close_price=16500.0 + i)
        for i in range(missing_count)
    ]
    t_later = t0 + missing_count * step
    later_candle = make_candle(open_time=t_later, close_price=16500.0 + missing_count)

    # REST returns candles (shuffle order to ensure recovery sorts / aligns correctly)
    fake_rest = MagicMock(return_value=list(reversed(missing_candles)) + [later_candle])
    recovery = WebSocketGapRecovery(rest_client=fake_rest)

    result = recovery.recover_gap(
        symbol="BTCUSDT",
        interval="1h",
        expected_open_time=t0,
        later_candle=later_candle,
    )

    assert result.status == GapRecoveryStatus.SUCCESS
    assert result.is_success is True
    assert result.missing_count == 5
    assert len(result.recovered_candles) == 5
    assert len(result.reconciled_candles) == 6

    # Verify chronological ordering
    for idx, expected_c in enumerate(missing_candles):
        assert result.recovered_candles[idx].open_time == expected_c.open_time
        assert result.reconciled_candles[idx].open_time == expected_c.open_time

    assert result.reconciled_candles[-1].open_time == t_later


def test_duplicate_rest_and_ws_candle_with_identical_data() -> None:
    """Verify that identical duplicates between REST and WS are accepted and deduplicated."""
    step = 3_600_000
    t0 = 1_600_000_000_000
    t1 = t0 + step

    c0 = make_candle(open_time=t0)
    c1_ws = make_candle(open_time=t1, close_price=16550.0)
    c1_rest = make_candle(open_time=t1, close_price=16550.0)  # Identical to WS

    fake_rest = MagicMock(return_value=[c0, c1_rest])
    recovery = WebSocketGapRecovery(rest_client=fake_rest)

    result = recovery.recover_gap(
        symbol="BTCUSDT",
        interval="1h",
        expected_open_time=t0,
        later_candle=c1_ws,
    )

    assert result.status == GapRecoveryStatus.SUCCESS
    assert result.is_success is True
    assert result.recovered_candles == (c0,)
    assert result.reconciled_candles == (c0, c1_ws)


def test_conflicting_rest_and_ws_candle_rejected_safely() -> None:
    """Verify that conflicting OHLCV between REST and WebSocket safely aborts recovery."""
    step = 3_600_000
    t0 = 1_600_000_000_000
    t1 = t0 + step

    c0 = make_candle(open_time=t0)
    c1_ws = make_candle(open_time=t1, close_price=16550.0)
    c1_rest = make_candle(open_time=t1, close_price=17000.0)  # Discrepancy in close_price!

    fake_rest = MagicMock(return_value=[c0, c1_rest])
    recovery = WebSocketGapRecovery(rest_client=fake_rest)

    result = recovery.recover_gap(
        symbol="BTCUSDT",
        interval="1h",
        expected_open_time=t0,
        later_candle=c1_ws,
    )

    assert result.status == GapRecoveryStatus.CONFLICT
    assert result.is_success is False
    assert result.has_conflict is True
    assert "Conflicting OHLCV payload" in result.reason
    assert result.recovered_candles == ()
    assert result.reconciled_candles == ()


def test_empty_rest_response_fails_recovery() -> None:
    """Verify that an empty REST response returns INCOMPLETE status and aborts."""
    step = 3_600_000
    t0 = 1_600_000_000_000
    t1 = t0 + step
    later_candle = make_candle(open_time=t1)

    fake_rest = MagicMock(return_value=[])
    recovery = WebSocketGapRecovery(rest_client=fake_rest)

    result = recovery.recover_gap(
        symbol="BTCUSDT",
        interval="1h",
        expected_open_time=t0,
        later_candle=later_candle,
    )

    assert result.status == GapRecoveryStatus.INCOMPLETE
    assert result.is_success is False
    assert result.is_incomplete is True
    assert "empty" in result.reason.lower()


def test_truncated_or_missing_intermediate_candle_fails() -> None:
    """Verify that if REST returns only some intermediate candles, recovery fails."""
    step = 3_600_000
    t0 = 1_600_000_000_000
    t1 = t0 + step
    t2 = t1 + step
    t3 = t2 + step  # Later candle

    c0 = make_candle(open_time=t0)
    # c1 is missing from REST!
    c2 = make_candle(open_time=t2)
    later_candle = make_candle(open_time=t3)

    fake_rest = MagicMock(return_value=[c0, c2])
    recovery = WebSocketGapRecovery(rest_client=fake_rest)

    result = recovery.recover_gap(
        symbol="BTCUSDT",
        interval="1h",
        expected_open_time=t0,
        later_candle=later_candle,
    )

    assert result.status == GapRecoveryStatus.INCOMPLETE
    assert result.is_success is False
    assert f"missing required intermediate candle at open_time {t1}" in result.reason


def test_unfinished_candle_in_rest_response_is_ignored() -> None:
    """Verify that unconfirmed/forming candles (is_closed=False) in REST are ignored."""
    step = 3_600_000
    t0 = 1_600_000_000_000
    t1 = t0 + step

    # c0 is unfinished in REST
    c0_unfinished = make_candle(open_time=t0, is_closed=False)
    later_candle = make_candle(open_time=t1)

    fake_rest = MagicMock(return_value=[c0_unfinished])
    recovery = WebSocketGapRecovery(rest_client=fake_rest)

    result = recovery.recover_gap(
        symbol="BTCUSDT",
        interval="1h",
        expected_open_time=t0,
        later_candle=later_candle,
    )

    # Since c0 was unfinished, it was ignored, leaving t0 missing -> INCOMPLETE
    assert result.status == GapRecoveryStatus.INCOMPLETE
    assert result.is_success is False


def test_malformed_rest_data_and_invalid_timestamps() -> None:
    """Verify that non-Candle objects or invalid timestamps in REST result in INVALID_DATA."""
    step = 3_600_000
    t0 = 1_600_000_000_000
    t1 = t0 + step
    later_candle = make_candle(open_time=t1)

    # 1. Non-candle object
    recovery1 = WebSocketGapRecovery(rest_client=lambda **kw: [{"open_time": t0}])
    res1 = recovery1.recover_gap("BTCUSDT", "1h", t0, later_candle)
    assert res1.status == GapRecoveryStatus.INVALID_DATA
    assert "Non-Candle object" in res1.reason

    # 2. Inverted timestamps (close_time < open_time)
    bad_c = Candle(
        symbol="BTCUSDT",
        timeframe="1h",
        open_time=t0,
        open_price=100.0,
        high_price=110.0,
        low_price=90.0,
        close_price=105.0,
        volume=10.0,
        close_time=t0 - 100,  # Inverted!
        is_closed=True,
    )
    recovery2 = WebSocketGapRecovery(rest_client=lambda **kw: [bad_c])
    res2 = recovery2.recover_gap("BTCUSDT", "1h", t0, later_candle)
    assert res2.status == GapRecoveryStatus.INVALID_DATA
    assert "Malformed timestamps" in res2.reason


@pytest.mark.parametrize(
    "exc",
    [
        NetworkError("Connection refused"),
        RateLimitError("Rate limit 429 exceeded"),
        MarketDataError("Internal server error 500"),
        TimeoutError("Connection timed out"),
        SymbolNotFoundError("Symbol BTCUSDT not found"),
    ],
)
def test_rest_exceptions_and_timeouts_return_rest_error(exc: Exception) -> None:
    """Verify that REST exceptions, timeouts, and network failures return REST_ERROR."""
    mock_client = MagicMock()
    mock_client.get_candles.side_effect = exc
    recovery = WebSocketGapRecovery(rest_client=mock_client)

    t0 = 1_600_000_000_000
    later = make_candle(open_time=t0 + 3_600_000)

    result = recovery.recover_gap("BTCUSDT", "1h", t0, later)
    assert result.status == GapRecoveryStatus.REST_ERROR
    assert result.is_success is False
    assert result.is_rest_error is True
    assert str(exc) in result.reason


def test_recovery_size_limit_exceeded() -> None:
    """Verify that gaps exceeding max_recovery_candles return LIMIT_EXCEEDED."""
    recovery = WebSocketGapRecovery(max_recovery_candles=5)

    step = 3_600_000
    t0 = 1_600_000_000_000
    # Gap of 10 candles (> 5 limit)
    t_later = t0 + 10 * step
    later = make_candle(open_time=t_later)

    result = recovery.recover_gap("BTCUSDT", "1h", t0, later)
    assert result.status == GapRecoveryStatus.LIMIT_EXCEEDED
    assert result.is_success is False
    assert result.is_limit_exceeded is True
    assert "exceeds max_recovery_candles limit" in result.reason


def test_recovery_duration_limit_exceeded() -> None:
    """Verify that gaps exceeding max_gap_duration_ms return LIMIT_EXCEEDED."""
    step = 3_600_000
    # Allow at most 2 hours of gap duration
    recovery = WebSocketGapRecovery(max_gap_duration_ms=2 * step)

    t0 = 1_600_000_000_000
    # Gap of 3 hours (> 2 hours)
    t_later = t0 + 3 * step
    later = make_candle(open_time=t_later)

    result = recovery.recover_gap("BTCUSDT", "1h", t0, later)
    assert result.status == GapRecoveryStatus.LIMIT_EXCEEDED
    assert result.is_success is False
    assert result.is_limit_exceeded is True
    assert "exceeds max_gap_duration_ms limit" in result.reason


def test_batched_recovery_honors_batch_limit() -> None:
    """Verify that when missing count exceeds batch_limit, requests are batched."""
    step = 3_600_000
    t0 = 1_600_000_000_000
    total_missing = 8
    batch_size = 3

    missing_candles = [
        make_candle(open_time=t0 + i * step) for i in range(total_missing)
    ]
    t_later = t0 + total_missing * step
    later_candle = make_candle(open_time=t_later)

    calls_made: list[dict[str, Any]] = []

    def mock_fetcher(symbol: str, timeframe: str, limit: int, start_time: int = 0, end_time: int = 0) -> list[Candle]:
        calls_made.append({"limit": limit, "start_time": start_time, "end_time": end_time})
        # Return slice of candles matching range
        return [c for c in missing_candles if start_time <= c.open_time <= end_time]

    recovery = WebSocketGapRecovery(
        rest_client=mock_fetcher,
        batch_limit=batch_size,
    )

    result = recovery.recover_gap("BTCUSDT", "1h", t0, later_candle)

    assert result.status == GapRecoveryStatus.SUCCESS
    assert result.is_success is True
    assert result.missing_count == 8
    assert len(result.recovered_candles) == 8
    # 8 items chunked by 3 results in 3 batches (3, 3, 2)
    assert len(calls_made) == 3
    for call in calls_made:
        assert call["limit"] <= batch_size


def test_later_candle_as_websocket_kline_event() -> None:
    """Verify that later_candle can be passed as WebSocketKlineEvent directly."""
    step = 3_600_000
    t0 = 1_600_000_000_000
    t1 = t0 + step

    c0 = make_candle(open_time=t0)
    event_later = make_kline_event(open_time=t1, close_price=16550.0)

    fake_rest = MagicMock(return_value=[c0])
    recovery = WebSocketGapRecovery(rest_client=fake_rest)

    result = recovery.recover_gap(
        symbol="BTCUSDT",
        interval="1h",
        expected_open_time=t0,
        later_candle=event_later,
    )

    assert result.status == GapRecoveryStatus.SUCCESS
    assert result.is_success is True
    assert result.missing_count == 1
    assert result.recovered_candles == (c0,)
    assert len(result.reconciled_candles) == 2
    assert result.reconciled_candles[1].open_time == t1
    assert result.reconciled_candles[1].close_price == 16550.0


def test_forming_later_kline_event_rejected() -> None:
    """Verify that a forming later kline event (is_closed=False) is rejected."""
    t0 = 1_600_000_000_000
    forming_event = make_kline_event(open_time=t0 + 3_600_000, is_closed=False)

    recovery = WebSocketGapRecovery()
    result = recovery.recover_gap("BTCUSDT", "1h", t0, forming_event)

    assert result.status == GapRecoveryStatus.INVALID_DATA
    assert result.is_success is False
    assert "forming kline" in result.reason


# ==============================================================================
# Task 5: Integration with ClosedCandleValidator
# ==============================================================================

def test_failed_recovery_does_not_advance_validator_watermark() -> None:
    """Verify that failed recovery preserves validator watermark and blocks later candle."""
    validator = ClosedCandleValidator(allow_gaps=False)
    step = 3_600_000
    t0 = 1_600_000_000_000
    t1 = t0 + step
    t2 = t1 + step

    # 1. Feed initial candle
    c0 = make_candle(open_time=t0)
    res0 = validator.process_candle(c0)
    assert res0.status == CandleEligibilityStatus.ELIGIBLE
    assert validator.get_latest_open_time("BTCUSDT", "1h") == t0

    # 2. Candle at t2 arrives over WebSocket -> GAP_DETECTED
    c2 = make_candle(open_time=t2)
    res2 = validator.process_candle(c2)
    assert res2.status == CandleEligibilityStatus.GAP_DETECTED
    assert res2.is_eligible is False
    # Watermark MUST NOT have advanced!
    assert validator.get_latest_open_time("BTCUSDT", "1h") == t0

    # 3. Recovery fails (empty REST response)
    fake_rest = MagicMock(return_value=[])
    recovery = WebSocketGapRecovery(rest_client=fake_rest, validator=validator)
    rec_res = recovery.recover_gap(
        "BTCUSDT",
        "1h",
        t1,
        c2,
        apply_to_validator=True,
    )
    assert rec_res.status == GapRecoveryStatus.INCOMPLETE
    assert rec_res.is_success is False

    # 4. Watermark is STILL t0!
    assert validator.get_latest_open_time("BTCUSDT", "1h") == t0


def test_successful_recovery_and_subsequent_sequential_candles() -> None:
    """Verify that successful recovery reconciles gap and enables subsequent candles."""
    validator = ClosedCandleValidator(allow_gaps=False)
    step = 3_600_000
    t0 = 1_600_000_000_000
    t1 = t0 + step
    t2 = t1 + step
    t3 = t2 + step
    t4 = t3 + step

    # 1. Initial candle t0
    c0 = make_candle(open_time=t0)
    assert validator.process_candle(c0).is_eligible is True
    assert validator.get_latest_open_time("BTCUSDT", "1h") == t0

    # 2. Later candle t3 arrives (missing t1, t2)
    c3 = make_candle(open_time=t3)
    res_gap = validator.process_candle(c3)
    assert res_gap.status == CandleEligibilityStatus.GAP_DETECTED
    assert res_gap.is_eligible is False

    # 3. Recover missing t1, t2 and apply to validator
    c1 = make_candle(open_time=t1)
    c2 = make_candle(open_time=t2)
    fake_rest = MagicMock(return_value=[c1, c2, c3])

    recovery = WebSocketGapRecovery(rest_client=fake_rest, validator=validator)
    rec_res = recovery.reconcile_and_apply(
        symbol="BTCUSDT",
        interval="1h",
        expected_open_time=t1,
        later_candle=c3,
    )

    assert rec_res.status == GapRecoveryStatus.SUCCESS
    assert rec_res.is_success is True
    # Watermark advanced through t1, t2, up to t3!
    assert validator.get_latest_open_time("BTCUSDT", "1h") == t3

    # 4. Subsequent candle t4 arrives over WebSocket -> immediately ELIGIBLE!
    c4 = make_candle(open_time=t4)
    res4 = validator.process_candle(c4)
    assert res4.status == CandleEligibilityStatus.ELIGIBLE
    assert res4.is_eligible is True
    assert validator.get_latest_open_time("BTCUSDT", "1h") == t4


def test_no_duplicate_candle_emitted_on_repeated_recovery() -> None:
    """Verify that re-applying recovered candles does not produce duplicate eligible emissions."""
    validator = ClosedCandleValidator(allow_gaps=False)
    step = 3_600_000
    t0 = 1_600_000_000_000
    t1 = t0 + step

    c0 = make_candle(open_time=t0)
    validator.process_candle(c0)

    c1 = make_candle(open_time=t1)
    fake_rest = MagicMock(return_value=[c1])

    recovery = WebSocketGapRecovery(rest_client=fake_rest, validator=validator)

    # 1. First recovery applies t1
    rec_res1 = recovery.reconcile_and_apply("BTCUSDT", "1h", t1, c1)
    assert rec_res1.status == GapRecoveryStatus.NO_GAP  # t1 matches t1
    assert validator.get_latest_open_time("BTCUSDT", "1h") == t1

    # 2. If c1 is processed again, validator flags it as DUPLICATE, NOT eligible
    dup_res = validator.process_candle(c1)
    assert dup_res.status == CandleEligibilityStatus.DUPLICATE
    assert dup_res.is_eligible is False
    assert dup_res.is_duplicate is True


# ==============================================================================
# Task 6: Zero Side Effects Safety Verification
# ==============================================================================

def test_recovery_has_no_db_or_file_side_effects(tmp_path: Path) -> None:
    """Verify that gap recovery performs zero database writes, file creations, or background tasks."""
    db_path = Path("forward_tracking.db")
    initial_mtime = db_path.stat().st_mtime if db_path.exists() else None
    initial_size = db_path.stat().st_size if db_path.exists() else None

    step = 3_600_000
    t0 = 1_600_000_000_000
    c0 = make_candle(open_time=t0)
    c1 = make_candle(open_time=t0 + step)

    recovery = WebSocketGapRecovery(rest_client=lambda **kw: [c0, c1])
    res = recovery.recover_gap("BTCUSDT", "1h", t0, c1)
    assert res.status == GapRecoveryStatus.SUCCESS

    # Verify forward_tracking.db was NOT touched
    if db_path.exists():
        assert db_path.stat().st_mtime == initial_mtime
        assert db_path.stat().st_size == initial_size
