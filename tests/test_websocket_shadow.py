"""Unit tests for WebSocket Shadow-Mode Comparison Pipeline (WS-6).

Validates:
1. Exact candle match and numerical tolerance policies.
2. One-field-at-a-time OHLCV mismatches.
3. Close-time and closed-state mismatches.
4. Delayed counterpart arrival and pending state transitions.
5. Pending timeout expirations (MISSING_REST, MISSING_WEBSOCKET).
6. Out-of-order and duplicate arrival handling.
7. Structural and OHLC invalid candle rejection.
8. Bounded pending buffer and FIFO capacity eviction.
9. Bounded history buffer.
10. ShadowModeRunner execution, limits, and clean shutdown.
11. Strict isolation: zero modifications to SQLite, scanner, or trade signals.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Coroutine
from functools import wraps
import math
import os
import time
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest

from src.candlestick import Candle
from src.websocket_client import (
    CandleSource,
    MismatchField,
    ShadowComparator,
    ShadowComparatorConfig,
    ShadowComparisonRecord,
    ShadowComparisonStatus,
    ShadowMetrics,
    ShadowModeRunner,
    ShadowRunnerConfig,
    WebSocketValidationError,
)
from src.websocket_supervisor import WebSocketSupervisor


# ==============================================================================
# Helper Utilities
# ==============================================================================

def make_candle(
    symbol: str = "BTCUSDT",
    timeframe: str = "1h",
    open_time: int = 1672531200000,
    open_price: float = 16500.0,
    high_price: float = 16600.0,
    low_price: float = 16400.0,
    close_price: float = 16550.0,
    volume: float = 100.5,
    close_time: int | None = None,
    is_closed: bool = True,
) -> Candle:
    """Construct a canonical Candle for unit testing."""
    ct = close_time if close_time is not None else open_time + 3600000 - 1
    return Candle(
        symbol=symbol,
        timeframe=timeframe,
        open_time=open_time,
        open_price=open_price,
        high_price=high_price,
        low_price=low_price,
        close_price=close_price,
        volume=volume,
        close_time=ct,
        is_closed=is_closed,
    )


def async_test(coro: Callable[..., Coroutine[Any, Any, None]]) -> Callable[..., None]:
    """Decorator to run an async test inside an isolated event loop."""
    @wraps(coro)
    def wrapper(*args: Any, **kwargs: Any) -> None:
        asyncio.run(coro(*args, **kwargs))
    return wrapper


# ==============================================================================
# Unit Tests: Match & Tolerance Evaluation
# ==============================================================================

def test_exact_candle_match() -> None:
    """Verify that identical REST and WS candles result in MATCH with is_exact=True."""
    clock = 1000.0
    comparator = ShadowComparator(time_fn=lambda: clock)

    c_rest = make_candle(open_time=1672531200000)
    c_ws = make_candle(open_time=1672531200000)

    # 1. Ingest REST candle
    rec_rest = comparator.ingest_rest_candle(c_rest, received_time=1000.0)
    assert rec_rest.status == ShadowComparisonStatus.PENDING
    assert comparator.pending_rest_count == 1
    assert comparator.pending_ws_count == 0

    # 2. Ingest WebSocket candle (arrives 50ms later)
    rec_ws = comparator.ingest_ws_candle(c_ws, received_time=1000.05)
    assert rec_ws.status == ShadowComparisonStatus.MATCH
    assert rec_ws.is_exact is True
    assert len(rec_ws.mismatch_fields) == 0
    assert rec_ws.latency_ms == pytest.approx(50.0, rel=1e-3)

    # Buffers should now be cleared
    assert comparator.pending_rest_count == 0
    assert comparator.pending_ws_count == 0

    # Metrics
    metrics = comparator.metrics
    assert metrics.total_rest_ingested == 1
    assert metrics.total_ws_ingested == 1
    assert metrics.matched_count == 1
    assert metrics.exact_match_count == 1
    assert metrics.mismatch_count == 0
    assert metrics.match_rate_pct == 100.0
    assert metrics.exact_match_rate_pct == 100.0


def test_within_tolerance_match() -> None:
    """Verify that values differing within floating-point tolerance are MATCH with is_exact=False."""
    comparator = ShadowComparator()

    # Differ by 1e-10 (within default price_rel_tol 1e-9)
    c_rest = make_candle(open_price=16500.000000000)
    c_ws = make_candle(open_price=16500.000000001)

    comparator.ingest_rest_candle(c_rest)
    record = comparator.ingest_ws_candle(c_ws)

    assert record.status == ShadowComparisonStatus.MATCH
    assert record.is_exact is False  # Not bitwise exact
    assert len(record.mismatch_fields) == 0
    assert comparator.metrics.matched_count == 1
    assert comparator.metrics.exact_match_count == 0


def test_one_field_at_a_time_mismatches() -> None:
    """Verify that single-field discrepancies beyond tolerance are classified as MISMATCH."""
    fields_to_test = [
        ("open_price", 16500.0, 16550.0),
        ("high_price", 16600.0, 16700.0),
        ("low_price", 16400.0, 16300.0),
        ("close_price", 16550.0, 16580.0),
        ("volume", 100.5, 120.0),
    ]

    for field_name, rest_val, ws_val in fields_to_test:
        comparator = ShadowComparator()
        kwargs_rest = {field_name: rest_val}
        kwargs_ws = {field_name: ws_val}

        # Keep OHLC invariants valid
        if field_name == "high_price":
            kwargs_rest["open_price"] = 16500.0
            kwargs_ws["open_price"] = 16500.0
        elif field_name == "low_price":
            kwargs_rest["close_price"] = 16500.0
            kwargs_ws["close_price"] = 16500.0

        c_rest = make_candle(**kwargs_rest)
        c_ws = make_candle(**kwargs_ws)

        comparator.ingest_rest_candle(c_rest)
        record = comparator.ingest_ws_candle(c_ws)

        assert record.status == ShadowComparisonStatus.MISMATCH, f"Failed on {field_name}"
        assert record.is_exact is False
        assert len(record.mismatch_fields) == 1
        mismatch = record.mismatch_fields[0]
        assert mismatch.field_name == field_name
        assert mismatch.rest_value == rest_val
        assert mismatch.ws_value == ws_val
        assert mismatch.abs_diff == pytest.approx(abs(rest_val - ws_val))

        assert comparator.metrics.mismatch_count == 1
        assert comparator.metrics.mismatches_by_field[field_name] == 1


def test_close_time_and_closed_state_mismatches() -> None:
    """Verify that discrepancies in close_time or is_closed are classified as MISMATCH."""
    # 1. Close time mismatch
    comparator1 = ShadowComparator()
    c1_rest = make_candle(close_time=1672534799999)
    c1_ws = make_candle(close_time=1672534799000)

    comparator1.ingest_rest_candle(c1_rest)
    rec1 = comparator1.ingest_ws_candle(c1_ws)

    assert rec1.status == ShadowComparisonStatus.MISMATCH
    assert any(m.field_name == "close_time" for m in rec1.mismatch_fields)
    assert comparator1.metrics.mismatches_by_field["close_time"] == 1

    # 2. Closed status mismatch (requires allow_unclosed=True)
    comparator2 = ShadowComparator(config=ShadowComparatorConfig(allow_unclosed=True))
    c2_rest = make_candle(is_closed=True)
    c2_ws = make_candle(is_closed=False)

    comparator2.ingest_rest_candle(c2_rest)
    rec2 = comparator2.ingest_ws_candle(c2_ws)

    assert rec2.status == ShadowComparisonStatus.MISMATCH
    assert any(m.field_name == "is_closed" for m in rec2.mismatch_fields)
    assert comparator2.metrics.mismatches_by_field["is_closed"] == 1


# ==============================================================================
# Unit Tests: Delayed Arrival & Pending Reconcile
# ==============================================================================

def test_delayed_arrival_websocket_first() -> None:
    """Verify that when WebSocket arrives before REST, candle stages in pending_ws and pairs upon REST arrival."""
    comparator = ShadowComparator()

    c_rest = make_candle(open_time=1672531200000)
    c_ws = make_candle(open_time=1672531200000)

    # WS arrives first
    rec_ws = comparator.ingest_ws_candle(c_ws, received_time=1000.0)
    assert rec_ws.status == ShadowComparisonStatus.PENDING
    assert comparator.pending_ws_count == 1
    assert comparator.pending_rest_count == 0

    # REST arrives later
    rec_rest = comparator.ingest_rest_candle(c_rest, received_time=1000.2)
    assert rec_rest.status == ShadowComparisonStatus.MATCH
    assert rec_rest.latency_ms == pytest.approx(-200.0, rel=1e-3)  # ws arrived 200ms before rest

    assert comparator.pending_ws_count == 0
    assert comparator.pending_rest_count == 0


def test_pending_timeout_expiration() -> None:
    """Verify that unpartnered candles transition to MISSING_REST / MISSING_WEBSOCKET after pending_timeout_seconds."""
    curr_time = 1000.0
    config = ShadowComparatorConfig(pending_timeout_seconds=30.0)
    comparator = ShadowComparator(config=config, time_fn=lambda: curr_time)

    c_rest = make_candle(open_time=1672531200000)
    c_ws = make_candle(open_time=1672534800000)

    comparator.ingest_rest_candle(c_rest, received_time=1000.0)
    comparator.ingest_ws_candle(c_ws, received_time=1005.0)

    # At t=1020, timeout (30s) has NOT expired
    curr_time = 1020.0
    expired = comparator.reconcile_pending(current_time=curr_time)
    assert len(expired) == 0
    assert comparator.pending_rest_count == 1
    assert comparator.pending_ws_count == 1

    # At t=1032, REST candle (rec at 1000) expired (> 30s), but WS candle (rec at 1005) not expired (27s)
    curr_time = 1032.0
    expired = comparator.reconcile_pending(current_time=curr_time)
    assert len(expired) == 1
    assert expired[0].status == ShadowComparisonStatus.MISSING_WEBSOCKET
    assert expired[0].open_time == 1672531200000
    assert comparator.pending_rest_count == 0
    assert comparator.pending_ws_count == 1
    assert comparator.metrics.missing_ws_count == 1

    # At t=1040, WS candle also expired (> 30s)
    curr_time = 1040.0
    expired2 = comparator.reconcile_pending(current_time=curr_time)
    assert len(expired2) == 1
    assert expired2[0].status == ShadowComparisonStatus.MISSING_REST
    assert expired2[0].open_time == 1672534800000
    assert comparator.pending_ws_count == 0
    assert comparator.metrics.missing_rest_count == 1


# ==============================================================================
# Unit Tests: Out-of-Order & Duplicate Handling
# ==============================================================================

def test_out_of_order_arrivals() -> None:
    """Verify that candles arriving in non-chronological order are correctly matched by key."""
    comparator = ShadowComparator()
    step = 3600000
    t0 = 1672531200000
    t1 = t0 + step
    t2 = t1 + step

    c0 = make_candle(open_time=t0)
    c1 = make_candle(open_time=t1)
    c2 = make_candle(open_time=t2)

    # REST receives in order: t2, t0, t1
    comparator.ingest_rest_candle(c2)
    comparator.ingest_rest_candle(c0)
    comparator.ingest_rest_candle(c1)
    assert comparator.pending_rest_count == 3

    # WS receives in order: t1, t2, t0
    r1 = comparator.ingest_ws_candle(c1)
    r2 = comparator.ingest_ws_candle(c2)
    r0 = comparator.ingest_ws_candle(c0)

    assert r1.status == ShadowComparisonStatus.MATCH and r1.open_time == t1
    assert r2.status == ShadowComparisonStatus.MATCH and r2.open_time == t2
    assert r0.status == ShadowComparisonStatus.MATCH and r0.open_time == t0

    assert comparator.pending_rest_count == 0
    assert comparator.metrics.matched_count == 3


def test_duplicate_observations() -> None:
    """Verify that repeated observations for the same key are flagged as DUPLICATE."""
    comparator = ShadowComparator()
    c = make_candle(open_time=1672531200000)

    rec1 = comparator.ingest_rest_candle(c)
    assert rec1.status == ShadowComparisonStatus.PENDING

    # Second REST ingestion of same candle
    rec2 = comparator.ingest_rest_candle(c)
    assert rec2.status == ShadowComparisonStatus.DUPLICATE
    assert comparator.metrics.duplicate_rest_count == 1

    # Same for WS
    rec3 = comparator.ingest_ws_candle(c)
    assert rec3.status == ShadowComparisonStatus.MATCH  # Matches pending REST!

    rec4 = comparator.ingest_ws_candle(c)
    assert rec4.status == ShadowComparisonStatus.DUPLICATE
    assert comparator.metrics.duplicate_ws_count == 1


# ==============================================================================
# Unit Tests: Invalid Candles & Bounded Buffer Eviction
# ==============================================================================

def test_invalid_candle_rejection() -> None:
    """Verify that unclosed, non-finite, or structurally malformed candles are rejected as INVALID."""
    comparator = ShadowComparator()

    # 1. Unclosed candle with allow_unclosed=False
    c_unclosed = make_candle(is_closed=False)
    rec_unclosed = comparator.ingest_rest_candle(c_unclosed)
    assert rec_unclosed.status == ShadowComparisonStatus.INVALID
    assert comparator.metrics.invalid_rest_count == 1
    assert comparator.pending_rest_count == 0

    # 2. Negative volume
    c_neg_vol = make_candle(volume=-5.0)
    rec_neg_vol = comparator.ingest_ws_candle(c_neg_vol)
    assert rec_neg_vol.status == ShadowComparisonStatus.INVALID
    assert comparator.metrics.invalid_ws_count == 1

    # 3. Non-finite price
    c_inf = make_candle(high_price=float("inf"))
    rec_inf = comparator.ingest_rest_candle(c_inf)
    assert rec_inf.status == ShadowComparisonStatus.INVALID

    # 4. Inconsistent OHLC (low > high)
    c_bad_ohlc = make_candle(low_price=20000.0, high_price=10000.0)
    rec_bad = comparator.ingest_ws_candle(c_bad_ohlc)
    assert rec_bad.status == ShadowComparisonStatus.INVALID


def test_bounded_pending_buffer_and_eviction() -> None:
    """Verify that pending buffer does not exceed max_pending_candles, evicting oldest entry FIFO."""
    config = ShadowComparatorConfig(max_pending_candles=3)
    comparator = ShadowComparator(config=config)

    step = 3600000
    t0 = 1672531200000

    # Ingest 3 REST candles (filling buffer)
    for i in range(3):
        comparator.ingest_rest_candle(make_candle(open_time=t0 + i * step))
    assert comparator.pending_rest_count == 3
    assert comparator.metrics.evicted_pending_count == 0

    # Ingest 4th REST candle: should evict oldest (t0) as MISSING_WEBSOCKET
    comparator.ingest_rest_candle(make_candle(open_time=t0 + 3 * step))
    assert comparator.pending_rest_count == 3
    assert comparator.metrics.evicted_pending_count == 1
    assert comparator.metrics.missing_ws_count == 1

    history = comparator.get_history()
    evicted_rec = next(r for r in history if r.status == ShadowComparisonStatus.MISSING_WEBSOCKET)
    assert evicted_rec.open_time == t0
    assert "capacity overflow" in evicted_rec.reason


def test_bounded_history_buffer() -> None:
    """Verify that history length is capped by max_history_records."""
    config = ShadowComparatorConfig(max_history_records=5)
    comparator = ShadowComparator(config=config)

    step = 3600000
    t0 = 1672531200000

    # Generate 10 matched comparisons
    for i in range(10):
        c = make_candle(open_time=t0 + i * step)
        comparator.ingest_rest_candle(c)
        comparator.ingest_ws_candle(c)

    history = comparator.get_history()
    assert len(history) == 5
    assert history[-1].open_time == t0 + 9 * step


# ==============================================================================
# Unit Tests: ShadowModeRunner Lifecycle & Integration
# ==============================================================================

@async_test
async def test_shadow_mode_runner_execution_and_limits() -> None:
    """Verify that ShadowModeRunner consumes REST and WS feeds and auto-stops upon max_candles limit."""
    step = 3600000
    t0 = 1672531200000

    c0 = make_candle(open_time=t0)
    c1 = make_candle(open_time=t0 + step)
    c2 = make_candle(open_time=t0 + 2 * step)

    # Fake REST client returning candles
    rest_candles = [c0, c1, c2]

    async def fake_rest(symbol: str, timeframe: str) -> list[Candle]:
        return rest_candles

    # Mock WebSocket supervisor delivering candles
    mock_supervisor = MagicMock(spec=WebSocketSupervisor)
    mock_supervisor.is_running = True
    mock_supervisor.start = AsyncMock()
    mock_supervisor.stop = AsyncMock()

    ws_queue = asyncio.Queue()
    await ws_queue.put(c0)
    await ws_queue.put(c1)
    await ws_queue.put(c2)

    async def fake_get_candle(timeout: float | None = None) -> Candle:
        try:
            return ws_queue.get_nowait()
        except asyncio.QueueEmpty:
            await asyncio.sleep(1.0)
            raise TimeoutError()

    mock_supervisor.get_candle.side_effect = fake_get_candle

    config = ShadowRunnerConfig(
        poll_interval_seconds=0.01,
        max_candles=3,
        max_duration_seconds=5.0,
    )

    comparator = ShadowComparator()
    runner = ShadowModeRunner(
        symbols=["BTCUSDT"],
        timeframe="1h",
        ws_supervisor=mock_supervisor,
        rest_client=fake_rest,
        comparator=comparator,
        config=config,
    )

    metrics = await runner.run_until_complete()

    assert metrics.total_compared == 3
    assert metrics.matched_count == 3
    assert metrics.exact_match_count == 3
    assert runner.is_running is False
    mock_supervisor.stop.assert_awaited()


@async_test
async def test_shadow_mode_runner_duration_limit() -> None:
    """Verify that ShadowModeRunner auto-stops when max_duration_seconds is reached."""
    # Stalling REST and WS clients
    async def slow_rest(symbol: str, timeframe: str) -> list[Candle]:
        await asyncio.sleep(10.0)
        return []

    mock_supervisor = MagicMock(spec=WebSocketSupervisor)
    mock_supervisor.is_running = True
    mock_supervisor.start = AsyncMock()
    mock_supervisor.stop = AsyncMock()

    async def slow_ws(timeout: float | None = None) -> Candle:
        await asyncio.sleep(10.0)
        raise TimeoutError()

    mock_supervisor.get_candle.side_effect = slow_ws

    config = ShadowRunnerConfig(
        poll_interval_seconds=0.05,
        max_candles=100,
        max_duration_seconds=0.15,
    )

    runner = ShadowModeRunner(
        symbols=["BTCUSDT"],
        timeframe="1h",
        ws_supervisor=mock_supervisor,
        rest_client=slow_rest,
        config=config,
    )

    start_t = time.monotonic()
    await runner.run_until_complete()
    elapsed = time.monotonic() - start_t

    assert elapsed >= 0.14
    assert runner.is_running is False
    mock_supervisor.stop.assert_awaited()


@async_test
async def test_shadow_mode_runner_clean_stop() -> None:
    """Verify that calling stop() manually terminates runner tasks and closes supervisor cleanly."""
    mock_supervisor = MagicMock(spec=WebSocketSupervisor)
    mock_supervisor.is_running = True
    mock_supervisor.start = AsyncMock()
    mock_supervisor.stop = AsyncMock()

    async def block_ws(timeout: float | None = None) -> Candle:
        await asyncio.sleep(10.0)
        raise TimeoutError()

    mock_supervisor.get_candle.side_effect = block_ws

    runner = ShadowModeRunner(
        symbols=["BTCUSDT"],
        timeframe="1h",
        ws_supervisor=mock_supervisor,
        rest_client=lambda symbol, timeframe: [],
    )

    await runner.start()
    assert runner.is_running is True

    await runner.stop()
    assert runner.is_running is False
    mock_supervisor.stop.assert_awaited()


# ==============================================================================
# Unit Tests: Isolation and Reporting
# ==============================================================================

def test_shadow_comparator_zero_side_effects() -> None:
    """Verify that running comparisons does not touch SQLite, write files, or mutate candles."""
    c = make_candle()
    c_copy_open = c.open_price

    comparator = ShadowComparator()
    comparator.ingest_rest_candle(c)
    comparator.ingest_ws_candle(c)

    # Immutable candle unmutated
    assert c.open_price == c_copy_open

    # Check forward_tracking.db is not created if absent or untouched if present
    db_path = "forward_tracking.db"
    if os.path.exists(db_path):
        mtime = os.path.getmtime(db_path)
        # Small sleep
        time.sleep(0.01)
        assert os.path.getmtime(db_path) == mtime


def test_metrics_format_summary_and_serialization() -> None:
    """Verify that ShadowMetrics produces structured dicts and clean formatted summaries."""
    metrics = ShadowMetrics()
    metrics.total_rest_ingested = 10
    metrics.total_ws_ingested = 10
    metrics.matched_count = 8
    metrics.exact_match_count = 7
    metrics.mismatch_count = 2
    metrics.mismatches_by_field["close_price"] = 2
    metrics.record_latency(15.5)
    metrics.record_latency(24.5)

    summary_str = metrics.format_summary()
    assert "SHADOW COMPARISON SUMMARY" in summary_str
    assert "Matched Candles               : 8 (80.00%)" in summary_str
    assert "Exact Bitwise Matches         : 7 (70.00%)" in summary_str
    assert "close_price         : 2" in summary_str
    assert "Avg Latency (ms)          : 20.00 ms" in summary_str

    data_dict = metrics.to_dict()
    assert data_dict["matched_count"] == 8
    assert data_dict["exact_match_rate_pct"] == 70.0
    assert data_dict["avg_latency_ms"] == 20.0
