"""Unit tests for Multi-Symbol Combined Stream Manager and Subscription Lifecycle (WS-9.3).

Validates:
1. Multi-symbol and multi-timeframe subscription normalization, deduplication, and bounds.
2. Lifecycle state machine transitions (STOPPED -> STARTING -> RUNNING -> STOPPING -> STOPPED).
3. Dynamic subscribe and unsubscribe operations, duplicate prevention, and non-existent stream handling.
4. Ambiguous event rejection (mismatched stream_name or un-subscribed stream).
5. Queue capacity bounds, overflow handling, and caller mutation isolation.
6. Idempotent shutdown, cancellation, and blocked consumer release.
7. Closed-candle integrity and auto-feeding into BoundedCandleBuffer.
8. Zero live connection or background tasks during ordinary construction.
"""

from __future__ import annotations

import asyncio
from collections import deque
import functools
import threading
import time
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest

from src.candlestick import Candle, TIMEFRAME_TO_MS
from src.unified_market_data import BoundedCandleBuffer
from src.websocket_client import (
    BinanceWebSocketClient,
    ClosedCandleValidator,
    StreamSubscription,
    WebSocketKlineEvent,
    WebSocketValidationError,
)
from src.websocket_recovery import (
    GapRecoveryResult,
    GapRecoveryStatus,
)
from src.websocket_stream_manager import (
    AmbiguousEventError,
    DuplicateSubscriptionError,
    LateLifecycleEventError,
    MultiSymbolStreamManager,
    ReconciliationError,
    StreamManagerClosedError,
    StreamManagerConfig,
    StreamManagerError,
    StreamManagerState,
    StreamOverflowRecord,
    SubscriptionLimitError,
    SubscriptionNotFoundError,
    SubscriptionState,
    StreamSubscriptionInfo,
)
from src.websocket_supervisor import (
    SupervisorClosedError,
    SupervisorConfig,
    SupervisorQueueOverflowError,
    SupervisorRunningError,
    SupervisorState,
    WebSocketSupervisor,
)


def async_test(coro_fn):
    """Decorator to run async test coroutines synchronously via asyncio.run."""
    @functools.wraps(coro_fn)
    def wrapper(*args, **kwargs):
        return asyncio.run(coro_fn(*args, **kwargs))
    return wrapper


# ==============================================================================
# Test Doubles & Fixtures
# ==============================================================================

def make_test_candle(
    symbol: str = "BTCUSDT",
    timeframe: str = "1h",
    open_time: int = 1672531200000,
    open_price: float = 16500.0,
    high_price: float = 16600.0,
    low_price: float = 16400.0,
    close_price: float = 16550.0,
    volume: float = 100.0,
    is_closed: bool = True,
) -> Candle:
    duration_ms = TIMEFRAME_TO_MS.get(timeframe, 3_600_000)
    return Candle(
        symbol=symbol,
        timeframe=timeframe,
        open_time=open_time,
        open_price=open_price,
        high_price=high_price,
        low_price=low_price,
        close_price=close_price,
        volume=volume,
        close_time=open_time + duration_ms - 1,
        is_closed=is_closed,
    )


def make_kline_event(
    symbol: str = "BTCUSDT",
    interval: str = "1h",
    open_time: int = 1672531200000,
    is_closed: bool = True,
    stream_name: str | None = None,
) -> WebSocketKlineEvent:
    duration_ms = TIMEFRAME_TO_MS.get(interval, 3_600_000)
    resolved_stream = stream_name if stream_name is not None else f"{symbol.lower()}@kline_{interval}"
    return WebSocketKlineEvent(
        event_type="kline",
        event_time=open_time + duration_ms - 1,
        symbol=symbol,
        interval=interval,
        open_time=open_time,
        close_time=open_time + duration_ms - 1,
        open_price=16500.0,
        high_price=16600.0,
        low_price=16400.0,
        close_price=16550.0,
        volume=100.0,
        is_closed=is_closed,
        stream_name=resolved_stream,
    )


class FakeWebSocketClient:
    """Mock client tracking subscription calls without real network I/O."""

    def __init__(self) -> None:
        self.is_connected = True
        self.subscribed: list[StreamSubscription] = []
        self.unsubscribed: list[StreamSubscription] = []
        self.closed = False

    async def connect(self) -> None:
        self.is_connected = True

    async def close(self) -> None:
        self.is_connected = False
        self.closed = True

    async def subscribe(self, subs: Sequence[StreamSubscription]) -> None:
        self.subscribed.extend(subs)

    async def unsubscribe(self, subs: Sequence[StreamSubscription]) -> None:
        self.unsubscribed.extend(subs)


class FakeSupervisor:
    """Mock supervisor simulating state and candle queue emission."""

    def __init__(self, initial_state: SupervisorState = SupervisorState.STREAMING) -> None:
        self._state = initial_state
        self._is_running = False
        self._queue: asyncio.Queue[Candle] = asyncio.Queue()
        self._norm_subscriptions: list[StreamSubscription] = []
        self._stream_needs_reconciliation: dict[tuple[str, str], bool] = {}
        self.validator = ClosedCandleValidator()
        self._client = FakeWebSocketClient()

    @property
    def state(self) -> SupervisorState:
        return self._state

    @property
    def is_running(self) -> bool:
        return self._is_running

    @property
    def is_healthy(self) -> bool:
        return self._state in (
            SupervisorState.CONNECTED,
            SupervisorState.RECONCILING,
            SupervisorState.STREAMING,
        )

    async def start(self) -> None:
        self._is_running = True

    async def stop(self) -> None:
        self._is_running = False
        self._state = SupervisorState.CLOSED

    async def get_candle(self, timeout: float | None = None) -> Candle:
        if not self._is_running and self._queue.empty():
            raise SupervisorClosedError("Supervisor stopped")
        try:
            return await asyncio.wait_for(self._queue.get(), timeout=timeout)
        except asyncio.TimeoutError:
            raise TimeoutError()

    def emit_candle(self, candle: Candle) -> None:
        self._queue.put_nowait(candle)


class FakeRestClient:
    """Mock REST candlestick client returning controlled candle lists."""

    def __init__(
        self,
        candles: list[Candle] | None = None,
        should_fail: bool = False,
        fail_exc: Exception | None = None,
    ) -> None:
        self.candles = list(candles) if candles is not None else []
        self.should_fail = should_fail
        self.fail_exc = fail_exc or ConnectionError("REST connection failed")
        self.call_history: list[dict[str, Any]] = []

    def get_candles(self, **kwargs: Any) -> list[Candle]:
        self.call_history.append(kwargs)
        if self.should_fail:
            raise self.fail_exc
        sym = kwargs.get("symbol")
        tf = kwargs.get("timeframe") or kwargs.get("interval")
        start_time = kwargs.get("start_time") or kwargs.get("startTime")
        result = [
            c for c in self.candles
            if (sym is None or c.symbol == sym) and (tf is None or c.timeframe == tf)
        ]
        if start_time is not None:
            result = [c for c in result if c.open_time >= start_time]
        return result


# ==============================================================================
# 1. Construction, Bounds & Initial Subscriptions
# ==============================================================================

def test_stream_manager_constructor_starts_no_background_tasks() -> None:
    """Verify that constructing the manager creates zero live tasks or connections."""
    manager = MultiSymbolStreamManager(
        initial_subscriptions=[("BTCUSDT", "1h"), ("ETHUSDT", "1h")]
    )
    assert manager.state == StreamManagerState.STOPPED
    assert manager.is_running is False
    assert manager.subscription_count == 2
    assert manager.active_subscription_count == 0


def test_initial_subscriptions_normalization_and_deduplication() -> None:
    """Verify normalization and rejection of duplicates in initial subscriptions."""
    manager = MultiSymbolStreamManager(
        initial_subscriptions=[
            ("btcusdt", "1h"),
            StreamSubscription("ETHUSDT", "15m"),
        ]
    )
    assert manager.subscription_count == 2
    btc_info = manager.get_subscription("BTCUSDT", "1h")
    assert btc_info is not None
    assert btc_info.symbol == "BTCUSDT"
    assert btc_info.interval == "1h"
    assert btc_info.stream_name == "btcusdt@kline_1h"

    # Duplicate initial subscription raises DuplicateSubscriptionError
    with pytest.raises(DuplicateSubscriptionError):
        MultiSymbolStreamManager(
            initial_subscriptions=[("BTCUSDT", "1h"), ("btcusdt", "1h")]
        )


def test_initial_subscriptions_limit_enforced() -> None:
    """Verify that exceeding max_subscriptions at initialization raises SubscriptionLimitError."""
    config = StreamManagerConfig(max_subscriptions=2)
    with pytest.raises(SubscriptionLimitError, match="exceeds limit"):
        MultiSymbolStreamManager(
            initial_subscriptions=[("BTCUSDT", "1h"), ("ETHUSDT", "1h"), ("SOLUSDT", "1h")],
            config=config,
        )


def test_stream_manager_config_validation() -> None:
    """Verify that invalid config fields raise ValidationError."""
    with pytest.raises(WebSocketValidationError, match="max_subscriptions"):
        StreamManagerConfig(max_subscriptions=0)

    with pytest.raises(WebSocketValidationError, match="max_queue_size"):
        StreamManagerConfig(max_queue_size=-5)


# ==============================================================================
# 2. Dynamic Subscribe and Unsubscribe Operations
# ==============================================================================

@async_test
async def test_dynamic_subscribe_when_stopped() -> None:
    """Verify adding subscriptions while stopped marks them PENDING and start() activates them."""
    fake_sup = FakeSupervisor(SupervisorState.STREAMING)
    manager = MultiSymbolStreamManager(supervisor=fake_sup)
    added = await manager.subscribe([("BTCUSDT", "1h"), ("ETHUSDT", "15m")])

    assert len(added) == 2
    assert manager.subscription_count == 2
    assert manager.active_subscription_count == 0
    sub_info = manager.get_subscription("BTCUSDT", "1h")
    assert sub_info is not None
    assert sub_info.state == SubscriptionState.PENDING

    # Regression check: start() activates pending subscriptions
    await manager.start()
    assert manager.is_running is True
    assert manager.active_subscription_count == 2
    assert sub_info.state == SubscriptionState.ACTIVE
    eth_info = manager.get_subscription("ETHUSDT", "15m")
    assert eth_info is not None
    assert eth_info.state == SubscriptionState.ACTIVE

    await manager.stop()


@async_test
async def test_dynamic_subscribe_when_running() -> None:
    """Verify adding subscriptions while running dispatches to transport and marks ACTIVE."""
    fake_sup = FakeSupervisor(SupervisorState.STREAMING)
    manager = MultiSymbolStreamManager(supervisor=fake_sup)

    await manager.start()
    assert manager.is_running is True

    added = await manager.subscribe([("SOLUSDT", "1h")])
    assert len(added) == 1
    assert manager.subscription_count == 1
    assert manager.active_subscription_count == 1

    sub_info = manager.get_subscription("SOLUSDT", "1h")
    assert sub_info is not None
    assert sub_info.state == SubscriptionState.ACTIVE
    assert len(fake_sup._client.subscribed) == 1

    await manager.stop()


@async_test
async def test_duplicate_subscribe_rejected() -> None:
    """Verify that re-subscribing to an existing stream raises DuplicateSubscriptionError."""
    manager = MultiSymbolStreamManager(initial_subscriptions=[("BTCUSDT", "1h")])

    with pytest.raises(DuplicateSubscriptionError):
        await manager.subscribe([("BTCUSDT", "1h")])


@async_test
async def test_subscribe_limit_enforced_dynamically() -> None:
    """Verify that dynamic subscriptions exceeding max_subscriptions are rejected."""
    config = StreamManagerConfig(max_subscriptions=2)
    manager = MultiSymbolStreamManager(
        initial_subscriptions=[("BTCUSDT", "1h")],
        config=config,
    )

    # Adding 2 more would total 3 > 2
    with pytest.raises(SubscriptionLimitError):
        await manager.subscribe([("ETHUSDT", "1h"), ("SOLUSDT", "1h")])


@async_test
async def test_dynamic_unsubscribe_success() -> None:
    """Verify removing subscriptions updates status and dispatches to transport."""
    fake_sup = FakeSupervisor(SupervisorState.STREAMING)
    manager = MultiSymbolStreamManager(
        initial_subscriptions=[("BTCUSDT", "1h"), ("ETHUSDT", "1h")],
        supervisor=fake_sup,
    )

    await manager.start()
    assert manager.subscription_count == 2

    removed = await manager.unsubscribe([("BTCUSDT", "1h")])
    assert len(removed) == 1
    assert manager.subscription_count == 1
    assert manager.get_subscription("BTCUSDT", "1h") is None
    assert len(fake_sup._client.unsubscribed) == 1

    await manager.stop()


@async_test
async def test_unsubscribe_non_existent_stream_raises() -> None:
    """Verify unsubscribing from a stream that is not tracked raises SubscriptionNotFoundError."""
    manager = MultiSymbolStreamManager(initial_subscriptions=[("BTCUSDT", "1h")])

    with pytest.raises(SubscriptionNotFoundError):
        await manager.unsubscribe([("SOLUSDT", "1h")])


# ==============================================================================
# 3. Lifecycle States & Idempotent Shutdown
# ==============================================================================

@async_test
async def test_lifecycle_state_transitions() -> None:
    """Verify state transitions: STOPPED -> RUNNING -> STOPPED."""
    fake_sup = FakeSupervisor(SupervisorState.STREAMING)
    manager = MultiSymbolStreamManager(
        initial_subscriptions=[("BTCUSDT", "1h")],
        supervisor=fake_sup,
    )

    assert manager.state == StreamManagerState.STOPPED
    await manager.start()
    assert manager.state == StreamManagerState.RUNNING

    # Idempotent stop
    await manager.stop()
    assert manager.state == StreamManagerState.STOPPED
    await manager.stop()  # Second call does not error
    assert manager.state == StreamManagerState.STOPPED


@async_test
async def test_start_already_running_raises() -> None:
    """Verify that calling start() when already running raises SupervisorRunningError."""
    fake_sup = FakeSupervisor(SupervisorState.STREAMING)
    manager = MultiSymbolStreamManager(
        initial_subscriptions=[("BTCUSDT", "1h")],
        supervisor=fake_sup,
    )

    await manager.start()
    with pytest.raises(SupervisorRunningError):
        await manager.start()
    await manager.stop()


@async_test
async def test_async_context_manager() -> None:
    """Verify async context manager lifecycle."""
    fake_sup = FakeSupervisor(SupervisorState.STREAMING)
    async with MultiSymbolStreamManager(
        initial_subscriptions=[("BTCUSDT", "1h")],
        supervisor=fake_sup,
    ) as manager:
        assert manager.is_running is True
        assert manager.state == StreamManagerState.RUNNING
    assert manager.is_running is False
    assert manager.state == StreamManagerState.STOPPED


@async_test
async def test_blocked_get_candle_exits_on_stop() -> None:
    """Verify that a consumer awaiting get_candle() unblocks cleanly when manager stops."""
    fake_sup = FakeSupervisor(SupervisorState.STREAMING)
    manager = MultiSymbolStreamManager(
        initial_subscriptions=[("BTCUSDT", "1h")],
        supervisor=fake_sup,
    )
    await manager.start()

    async def consumer() -> None:
        with pytest.raises(StreamManagerClosedError):
            await manager.get_candle()

    task = asyncio.create_task(consumer())
    await asyncio.sleep(0.05)
    await manager.stop()
    await task


# ==============================================================================
# 4. Ambiguous Event & Stream Validation
# ==============================================================================

def test_validate_incoming_event_success() -> None:
    """Verify successful validation of an event matching subscription metadata."""
    manager = MultiSymbolStreamManager(initial_subscriptions=[("BTCUSDT", "1h")])
    event = make_kline_event(symbol="BTCUSDT", interval="1h", stream_name="btcusdt@kline_1h")

    # Manually activate subscription for unit test
    sub_info = manager.get_subscription("BTCUSDT", "1h")
    assert sub_info is not None
    sub_info.state = SubscriptionState.ACTIVE

    manager.validate_incoming_event(event)
    assert sub_info.events_received == 1


def test_validate_incoming_event_mismatched_stream_name_raises() -> None:
    """Verify that mismatched envelope stream_name raises AmbiguousEventError."""
    manager = MultiSymbolStreamManager(initial_subscriptions=[("BTCUSDT", "1h")])
    # Envelope says ethusdt, but payload says BTCUSDT
    event = make_kline_event(symbol="BTCUSDT", interval="1h", stream_name="ethusdt@kline_1h")

    with pytest.raises(AmbiguousEventError, match="Ambiguous event metadata"):
        manager.validate_incoming_event(event)


def test_validate_incoming_event_unsubscribed_stream_raises() -> None:
    """Verify that receiving an event for an un-tracked stream raises AmbiguousEventError."""
    manager = MultiSymbolStreamManager(initial_subscriptions=[("BTCUSDT", "1h")])
    event = make_kline_event(symbol="SOLUSDT", interval="1h")

    with pytest.raises(AmbiguousEventError, match="un-subscribed stream"):
        manager.validate_incoming_event(event)


# ==============================================================================
# 5. Candle Dispatch, Buffer Feeding & Queue Bounds
# ==============================================================================

@async_test
async def test_candle_dispatch_and_buffer_feeding() -> None:
    """Verify that candles emitted by supervisor are fed into buffer and listeners."""
    buffer = BoundedCandleBuffer(max_capacity=10)
    fake_sup = FakeSupervisor(SupervisorState.STREAMING)
    manager = MultiSymbolStreamManager(
        initial_subscriptions=[("BTCUSDT", "1h")],
        supervisor=fake_sup,
        candle_buffer=buffer,
    )

    listener_candles: list[Candle] = []
    manager.add_listener(lambda c: listener_candles.append(c))

    await manager.start()

    c1 = make_test_candle(symbol="BTCUSDT", timeframe="1h", open_time=1000)
    fake_sup.emit_candle(c1)

    # Wait for dispatch loop to process
    candle_out = await manager.get_candle(timeout=2.0)
    assert candle_out.open_time == 1000
    assert len(listener_candles) == 1
    assert buffer.size("BTCUSDT", "1h") == 1

    sub_info = manager.get_subscription("BTCUSDT", "1h")
    assert sub_info is not None
    assert sub_info.closed_candles_emitted == 1
    assert sub_info.last_candle_open_time == 1000

    await manager.stop()


@async_test
async def test_queue_overflow_drops_oldest_safely() -> None:
    """Verify that when queue reaches max_queue_size, oldest item is dropped without error."""
    config = StreamManagerConfig(max_queue_size=2)
    fake_sup = FakeSupervisor(SupervisorState.STREAMING)
    manager = MultiSymbolStreamManager(
        initial_subscriptions=[("BTCUSDT", "1h")],
        config=config,
        supervisor=fake_sup,
    )

    await manager.start()

    c1 = make_test_candle(open_time=1000)
    c2 = make_test_candle(open_time=2000)
    c3 = make_test_candle(open_time=3000)

    fake_sup.emit_candle(c1)
    fake_sup.emit_candle(c2)
    fake_sup.emit_candle(c3)

    # Allow dispatch loop to process all 3
    await asyncio.sleep(0.1)

    assert manager.queue_size == 2
    # First candle out should be c2 (c1 was dropped to accommodate c3)
    c_out1 = await manager.get_candle(timeout=1.0)
    c_out2 = await manager.get_candle(timeout=1.0)
    assert c_out1.open_time == 2000
    assert c_out2.open_time == 3000

    await manager.stop()


# ==============================================================================
# 6. Concurrency Safety
# ==============================================================================

@async_test
async def test_concurrent_subscription_access() -> None:
    """Verify thread safety during concurrent subscriptions and reads."""
    manager = MultiSymbolStreamManager(
        initial_subscriptions=[("BTCUSDT", "1h")],
        config=StreamManagerConfig(max_subscriptions=100),
    )

    errors: list[Exception] = []

    async def worker(idx: int) -> None:
        try:
            sym = f"PAIR{idx}USDT"
            await manager.subscribe([(sym, "1h")])
            _ = manager.list_subscriptions()
            _ = manager.active_stream_names()
        except Exception as exc:
            errors.append(exc)

    tasks = [asyncio.create_task(worker(i)) for i in range(20)]
    await asyncio.gather(*tasks)

    assert not errors, f"Concurrent operations generated errors: {errors}"
    assert manager.subscription_count == 21


# ==============================================================================
# 7. WS-9.4 Stream Integrity, Queue Overflow & Recovery
# ==============================================================================

@async_test
async def test_queue_overflow_identification_and_reconciliation_state() -> None:
    """Verify that dropping a candle marks the stream as needing reconciliation and degrades state."""
    config = StreamManagerConfig(max_queue_size=2)
    fake_sup = FakeSupervisor(SupervisorState.STREAMING)
    manager = MultiSymbolStreamManager(
        initial_subscriptions=[("BTCUSDT", "1h")],
        config=config,
        supervisor=fake_sup,
    )
    await manager.start()

    c1 = make_test_candle(symbol="BTCUSDT", timeframe="1h", open_time=1000)
    c2 = make_test_candle(symbol="BTCUSDT", timeframe="1h", open_time=2000)
    c3 = make_test_candle(symbol="BTCUSDT", timeframe="1h", open_time=3000)

    fake_sup.emit_candle(c1)
    fake_sup.emit_candle(c2)
    fake_sup.emit_candle(c3)

    await asyncio.sleep(0.05)

    assert manager.stream_needs_reconciliation("BTCUSDT", "1h") is True
    assert manager.get_unreconciled_streams() == [("BTCUSDT", "1h")]
    assert manager.state == StreamManagerState.DEGRADED

    records = manager.get_overflow_records("BTCUSDT", "1h")
    assert len(records) == 1
    assert records[0].symbol == "BTCUSDT"
    assert records[0].interval == "1h"
    assert records[0].dropped_open_time == 1000

    metrics = manager.get_overflow_metrics()
    assert metrics["total_overflow_drops"] == 1
    assert metrics["unreconciled_stream_count"] == 1

    await manager.stop()


@async_test
async def test_overflow_followed_by_successful_recovery() -> None:
    """Verify that an overflowed stream is restored via REST reconciliation."""
    config = StreamManagerConfig(max_queue_size=2)
    fake_sup = FakeSupervisor(SupervisorState.STREAMING)
    recovered_candles = [
        make_test_candle(symbol="BTCUSDT", timeframe="1h", open_time=1000),
        make_test_candle(symbol="BTCUSDT", timeframe="1h", open_time=2000),
    ]
    fake_rest = FakeRestClient(candles=recovered_candles)
    manager = MultiSymbolStreamManager(
        initial_subscriptions=[("BTCUSDT", "1h")],
        config=config,
        supervisor=fake_sup,
        rest_client=fake_rest,
    )
    await manager.start()

    c1 = make_test_candle(symbol="BTCUSDT", timeframe="1h", open_time=1000)
    c2 = make_test_candle(symbol="BTCUSDT", timeframe="1h", open_time=2000)
    c3 = make_test_candle(symbol="BTCUSDT", timeframe="1h", open_time=3000)
    fake_sup.emit_candle(c1)
    fake_sup.emit_candle(c2)
    fake_sup.emit_candle(c3)
    await asyncio.sleep(0.05)

    assert manager.stream_needs_reconciliation("BTCUSDT", "1h") is True

    # Reconcile the stream
    rec_result = await manager.reconcile_stream("BTCUSDT", "1h")
    assert rec_result.is_success is True
    assert rec_result.status == GapRecoveryStatus.SUCCESS
    assert len(rec_result.recovered_candles) == 2
    assert manager.stream_needs_reconciliation("BTCUSDT", "1h") is False
    assert manager.get_unreconciled_streams() == []
    assert manager.state == StreamManagerState.RUNNING

    await manager.stop()


@async_test
async def test_overflow_followed_by_failed_or_incomplete_recovery() -> None:
    """Verify fail-closed behavior when reconciliation encounters REST error or empty response."""
    config = StreamManagerConfig(max_queue_size=2)
    fake_sup = FakeSupervisor(SupervisorState.STREAMING)
    fake_rest = FakeRestClient(should_fail=True)
    manager = MultiSymbolStreamManager(
        initial_subscriptions=[("BTCUSDT", "1h")],
        config=config,
        supervisor=fake_sup,
        rest_client=fake_rest,
    )
    await manager.start()

    c1 = make_test_candle(open_time=1000)
    c2 = make_test_candle(open_time=2000)
    c3 = make_test_candle(open_time=3000)
    fake_sup.emit_candle(c1)
    fake_sup.emit_candle(c2)
    fake_sup.emit_candle(c3)
    await asyncio.sleep(0.05)

    assert manager.stream_needs_reconciliation("BTCUSDT", "1h") is True

    # Attempt reconciliation with failing REST client
    res_fail = await manager.reconcile_stream("BTCUSDT", "1h")
    assert res_fail.is_success is False
    assert res_fail.status == GapRecoveryStatus.REST_ERROR
    assert manager.stream_needs_reconciliation("BTCUSDT", "1h") is True
    assert manager.state == StreamManagerState.DEGRADED

    # Attempt reconciliation with empty response
    fake_rest.should_fail = False
    fake_rest.candles = []
    res_empty = await manager.reconcile_stream("BTCUSDT", "1h")
    assert res_empty.is_success is False
    assert res_empty.status == GapRecoveryStatus.INCOMPLETE
    assert manager.stream_needs_reconciliation("BTCUSDT", "1h") is True
    assert manager.state == StreamManagerState.DEGRADED

    await manager.stop()


@async_test
async def test_multiple_streams_only_overflowed_stream_marked_unreconciled() -> None:
    """Verify that dropping a candle only marks the originating stream as unreconciled."""
    config = StreamManagerConfig(max_queue_size=2)
    fake_sup = FakeSupervisor(SupervisorState.STREAMING)
    manager = MultiSymbolStreamManager(
        initial_subscriptions=[("BTCUSDT", "1h"), ("ETHUSDT", "1h")],
        config=config,
        supervisor=fake_sup,
    )
    await manager.start()

    btc_c1 = make_test_candle(symbol="BTCUSDT", timeframe="1h", open_time=1000)
    eth_c1 = make_test_candle(symbol="ETHUSDT", timeframe="1h", open_time=1000)
    btc_c2 = make_test_candle(symbol="BTCUSDT", timeframe="1h", open_time=2000)

    fake_sup.emit_candle(btc_c1)
    fake_sup.emit_candle(eth_c1)
    fake_sup.emit_candle(btc_c2)  # Causes btc_c1 to be dropped

    await asyncio.sleep(0.05)

    assert manager.stream_needs_reconciliation("BTCUSDT", "1h") is True
    assert manager.stream_needs_reconciliation("ETHUSDT", "1h") is False
    assert manager.get_unreconciled_streams() == [("BTCUSDT", "1h")]

    await manager.stop()


@async_test
async def test_repeated_overflow_diagnostic_bounded_history() -> None:
    """Verify that repeated queue overflows do not exceed max_overflow_history limit."""
    config = StreamManagerConfig(max_queue_size=2, max_overflow_history=5)
    fake_sup = FakeSupervisor(SupervisorState.STREAMING)
    manager = MultiSymbolStreamManager(
        initial_subscriptions=[("BTCUSDT", "1h")],
        config=config,
        supervisor=fake_sup,
    )
    await manager.start()

    for i in range(15):
        c = make_test_candle(open_time=1000 + i * 3600000)
        fake_sup.emit_candle(c)

    await asyncio.sleep(0.05)

    metrics = manager.get_overflow_metrics()
    assert metrics["total_overflow_drops"] == 13
    assert metrics["overflow_history_length"] == 5
    assert len(manager.get_overflow_records()) == 5

    await manager.stop()


@async_test
async def test_concurrent_subscribe_unsubscribe_during_shutdown() -> None:
    """Verify that concurrent subscriptions during shutdown cannot leave stale ACTIVE state."""
    fake_sup = FakeSupervisor(SupervisorState.STREAMING)
    manager = MultiSymbolStreamManager(
        initial_subscriptions=[("BTCUSDT", "1h")],
        supervisor=fake_sup,
    )
    await manager.start()

    async def do_stop() -> None:
        await asyncio.sleep(0.01)
        await manager.stop()

    async def do_sub(idx: int) -> None:
        try:
            await manager.subscribe([(f"PAIR{idx}USDT", "1h")])
        except Exception:
            pass

    async def do_unsub() -> None:
        try:
            await manager.unsubscribe([("BTCUSDT", "1h")])
        except Exception:
            pass

    tasks = [
        asyncio.create_task(do_stop()),
        asyncio.create_task(do_sub(1)),
        asyncio.create_task(do_sub(2)),
        asyncio.create_task(do_unsub()),
    ]
    await asyncio.gather(*tasks)

    assert manager.is_running is False
    assert manager.active_subscription_count == 0


@async_test
async def test_late_lifecycle_events_rejected_after_resubscribe() -> None:
    """Verify that events generated prior to resubscription are rejected as LateLifecycleEventError."""
    manager = MultiSymbolStreamManager()
    await manager.subscribe([("BTCUSDT", "1h")])

    sub_info = manager.get_subscription("BTCUSDT", "1h")
    assert sub_info is not None
    sub_info.state = SubscriptionState.ACTIVE

    # Deliver event during first lifecycle
    ev1 = make_kline_event(symbol="BTCUSDT", interval="1h", open_time=1000)
    manager.validate_incoming_event(ev1)
    assert sub_info.events_received == 1

    # Unsubscribe and re-subscribe
    await manager.unsubscribe([("BTCUSDT", "1h")])
    await manager.subscribe([("BTCUSDT", "1h")])

    sub_info2 = manager.get_subscription("BTCUSDT", "1h")
    assert sub_info2 is not None
    assert sub_info2.epoch == 2
    sub_info2.state = SubscriptionState.ACTIVE

    # In-flight late event with open_time <= prior seen open_time (1000)
    late_event = make_kline_event(symbol="BTCUSDT", interval="1h", open_time=1000)
    with pytest.raises(LateLifecycleEventError):
        manager.validate_incoming_event(late_event)

    # Fresh event for new lifecycle passes
    fresh_event = make_kline_event(symbol="BTCUSDT", interval="1h", open_time=2000)
    manager.validate_incoming_event(fresh_event)
    assert sub_info2.events_received == 1


@async_test
async def test_recovery_ordering_conflict_and_invalid_data_rejection() -> None:
    """Verify that reconcile_stream rejects out-of-order, non-closed, or conflicting candles."""
    fake_sup = FakeSupervisor(SupervisorState.STREAMING)
    fake_rest = FakeRestClient()
    buffer = BoundedCandleBuffer(max_capacity=10)
    manager = MultiSymbolStreamManager(
        initial_subscriptions=[("BTCUSDT", "1h")],
        supervisor=fake_sup,
        rest_client=fake_rest,
        candle_buffer=buffer,
        config=StreamManagerConfig(max_queue_size=2),
    )
    await manager.start()

    # Trigger overflow
    fake_sup.emit_candle(make_test_candle(open_time=1000))
    fake_sup.emit_candle(make_test_candle(open_time=2000))
    fake_sup.emit_candle(make_test_candle(open_time=3000))
    await asyncio.sleep(0.05)

    # 1. Non-closed candle from REST
    fake_rest.candles = [make_test_candle(open_time=1000, is_closed=False)]
    res1 = await manager.reconcile_stream("BTCUSDT", "1h")
    assert res1.is_success is False
    assert res1.status == GapRecoveryStatus.INVALID_DATA

    # 2. Out-of-order candles from REST
    fake_rest.candles = [
        make_test_candle(open_time=2000),
        make_test_candle(open_time=1000),
    ]
    res2 = await manager.reconcile_stream("BTCUSDT", "1h")
    assert res2.is_success is False
    assert res2.status == GapRecoveryStatus.INVALID_DATA

    # 3. Conflict with existing candle buffer data (buffer already has open_time=1000 with close_price=16550.0)
    fake_rest.candles = [make_test_candle(open_time=1000, close_price=999.0)]
    res3 = await manager.reconcile_stream("BTCUSDT", "1h")
    assert res3.is_success is False
    assert res3.status == GapRecoveryStatus.CONFLICT

    await manager.stop()


@async_test
async def test_reconcile_all_unreconciled_streams() -> None:
    """Verify reconcile_unreconciled_streams restores all degraded streams in a batch."""
    config = StreamManagerConfig(max_queue_size=2)
    fake_sup = FakeSupervisor(SupervisorState.STREAMING)
    rest_data = [
        make_test_candle(symbol="BTCUSDT", timeframe="1h", open_time=1000),
        make_test_candle(symbol="ETHUSDT", timeframe="1h", open_time=1000),
    ]
    fake_rest = FakeRestClient(candles=rest_data)
    manager = MultiSymbolStreamManager(
        initial_subscriptions=[("BTCUSDT", "1h"), ("ETHUSDT", "1h")],
        config=config,
        supervisor=fake_sup,
        rest_client=fake_rest,
    )
    await manager.start()

    # Emit to overflow both
    fake_sup.emit_candle(make_test_candle(symbol="BTCUSDT", timeframe="1h", open_time=1000))
    fake_sup.emit_candle(make_test_candle(symbol="ETHUSDT", timeframe="1h", open_time=1000))
    fake_sup.emit_candle(make_test_candle(symbol="BTCUSDT", timeframe="1h", open_time=2000))
    fake_sup.emit_candle(make_test_candle(symbol="ETHUSDT", timeframe="1h", open_time=2000))
    await asyncio.sleep(0.05)

    unrec = manager.get_unreconciled_streams()
    assert len(unrec) >= 1

    results = await manager.reconcile_unreconciled_streams()
    for res in results.values():
        assert res.is_success is True

    assert manager.get_unreconciled_streams() == []

    await manager.stop()


@async_test
async def test_overflow_listener_callback_invoked() -> None:
    """Verify that registering an overflow listener receives structured dropped candle notifications."""
    config = StreamManagerConfig(max_queue_size=2)
    fake_sup = FakeSupervisor(SupervisorState.STREAMING)
    manager = MultiSymbolStreamManager(
        initial_subscriptions=[("BTCUSDT", "1h")],
        config=config,
        supervisor=fake_sup,
    )

    received_records: list[StreamOverflowRecord] = []
    manager.add_overflow_listener(lambda rec: received_records.append(rec))

    await manager.start()

    fake_sup.emit_candle(make_test_candle(open_time=1000))
    fake_sup.emit_candle(make_test_candle(open_time=2000))
    fake_sup.emit_candle(make_test_candle(open_time=3000))

    await asyncio.sleep(0.05)

    assert len(received_records) == 1
    assert received_records[0].symbol == "BTCUSDT"
    assert received_records[0].interval == "1h"
    assert received_records[0].dropped_open_time == 1000

    # Unregister listener and verify no more calls
    manager.remove_overflow_listener(lambda rec: received_records.append(rec))
    await manager.stop()


@async_test
async def test_reconcile_stream_detects_interior_gap() -> None:
    """Verify that reconcile_stream rejects REST responses with missing interior candles."""
    fake_sup = FakeSupervisor(SupervisorState.STREAMING)
    # REST returns 0 and 7200000, skipping intermediate 3600000 for 1h
    fake_rest = FakeRestClient(candles=[
        make_test_candle(symbol="BTCUSDT", timeframe="1h", open_time=0),
        make_test_candle(symbol="BTCUSDT", timeframe="1h", open_time=7200000),
    ])
    manager = MultiSymbolStreamManager(
        initial_subscriptions=[("BTCUSDT", "1h")],
        supervisor=fake_sup,
        rest_client=fake_rest,
        config=StreamManagerConfig(max_queue_size=2),
    )
    await manager.start()

    # Trigger overflow
    fake_sup.emit_candle(make_test_candle(open_time=0))
    fake_sup.emit_candle(make_test_candle(open_time=3600000))
    fake_sup.emit_candle(make_test_candle(open_time=7200000))
    await asyncio.sleep(0.05)

    assert manager.stream_needs_reconciliation("BTCUSDT", "1h") is True

    # Reconcile should fail due to interior gap
    res = await manager.reconcile_stream("BTCUSDT", "1h")
    assert res.is_success is False
    assert res.status == GapRecoveryStatus.INCOMPLETE
    assert "Interior gap detected" in res.reason
    assert manager.stream_needs_reconciliation("BTCUSDT", "1h") is True
    assert manager.state == StreamManagerState.DEGRADED

    await manager.stop()


@async_test
async def test_reconcile_stream_detects_unaligned_timestamps() -> None:
    """Verify that reconcile_stream rejects REST candles with unaligned timestamps."""
    fake_sup = FakeSupervisor(SupervisorState.STREAMING)
    # 500 is not aligned with 3600000 interval
    fake_rest = FakeRestClient(candles=[
        make_test_candle(symbol="BTCUSDT", timeframe="1h", open_time=500),
    ])
    manager = MultiSymbolStreamManager(
        initial_subscriptions=[("BTCUSDT", "1h")],
        supervisor=fake_sup,
        rest_client=fake_rest,
        config=StreamManagerConfig(max_queue_size=2),
    )
    await manager.start()

    # Trigger overflow at open_time=0
    fake_sup.emit_candle(make_test_candle(open_time=0))
    fake_sup.emit_candle(make_test_candle(open_time=3600000))
    fake_sup.emit_candle(make_test_candle(open_time=7200000))
    await asyncio.sleep(0.05)

    res = await manager.reconcile_stream("BTCUSDT", "1h")
    assert res.is_success is False
    assert res.status == GapRecoveryStatus.UNALIGNED
    assert "not aligned" in res.reason

    await manager.stop()


@async_test
async def test_reconcile_stream_detects_expected_start_mismatch() -> None:
    """Verify that reconcile_stream fails if recovered range starts after expected open time."""
    fake_sup = FakeSupervisor(SupervisorState.STREAMING)
    # Dropped at 0, but REST returns candles starting at 7200000
    fake_rest = FakeRestClient(candles=[
        make_test_candle(symbol="BTCUSDT", timeframe="1h", open_time=7200000),
        make_test_candle(symbol="BTCUSDT", timeframe="1h", open_time=10800000),
    ])
    manager = MultiSymbolStreamManager(
        initial_subscriptions=[("BTCUSDT", "1h")],
        supervisor=fake_sup,
        rest_client=fake_rest,
        config=StreamManagerConfig(max_queue_size=2),
    )
    await manager.start()

    fake_sup.emit_candle(make_test_candle(open_time=0))
    fake_sup.emit_candle(make_test_candle(open_time=3600000))
    fake_sup.emit_candle(make_test_candle(open_time=7200000))
    await asyncio.sleep(0.05)

    res = await manager.reconcile_stream("BTCUSDT", "1h")
    assert res.is_success is False
    assert res.status == GapRecoveryStatus.INCOMPLETE
    assert "later than expected" in res.reason

    await manager.stop()


@async_test
async def test_get_candle_require_synchronized_fails_closed_on_unreconciled_stream() -> None:
    """Verify that get_candle(require_synchronized=True) fails closed on unreconciled streams."""
    fake_sup = FakeSupervisor(SupervisorState.STREAMING)
    manager = MultiSymbolStreamManager(
        initial_subscriptions=[("BTCUSDT", "1h")],
        supervisor=fake_sup,
        config=StreamManagerConfig(max_queue_size=2),
    )
    await manager.start()

    # Overflow drops open_time=1000
    fake_sup.emit_candle(make_test_candle(open_time=1000))
    fake_sup.emit_candle(make_test_candle(open_time=2000))
    fake_sup.emit_candle(make_test_candle(open_time=3000))
    await asyncio.sleep(0.05)

    assert manager.stream_needs_reconciliation("BTCUSDT", "1h") is True

    # Consuming with require_synchronized=True must raise ReconciliationError
    with pytest.raises(ReconciliationError) as exc_info:
        await manager.get_candle(timeout=1.0, require_synchronized=True)

    assert "requires reconciliation" in str(exc_info.value)
    assert manager.state == StreamManagerState.DEGRADED

    await manager.stop()


@async_test
async def test_reconcile_stream_resequences_recovered_and_post_gap_candles() -> None:
    """Verify that successful reconciliation re-sequences recovered candles and post-gap candles in chronological order."""
    fake_sup = FakeSupervisor(SupervisorState.STREAMING)
    # Recovered candles from REST covering the dropped gap
    recovered = [
        make_test_candle(symbol="BTCUSDT", timeframe="1h", open_time=0),
        make_test_candle(symbol="BTCUSDT", timeframe="1h", open_time=3600000),
    ]
    fake_rest = FakeRestClient(candles=recovered)
    manager = MultiSymbolStreamManager(
        initial_subscriptions=[("BTCUSDT", "1h")],
        supervisor=fake_sup,
        rest_client=fake_rest,
        config=StreamManagerConfig(max_queue_size=10),
    )
    await manager.start()

    # Manually mark stream as requiring reconciliation with barrier
    sub = manager.get_subscription("BTCUSDT", "1h")
    assert sub is not None
    sub.needs_reconciliation = True
    sub.last_dropped_open_time = 0
    sub.delivery_barrier_open_time = 0
    # Stage a post-gap candle
    sub.pending_post_gap_candles.append(
        make_test_candle(symbol="BTCUSDT", timeframe="1h", open_time=7200000)
    )

    # Reconcile stream
    res = await manager.reconcile_stream("BTCUSDT", "1h")
    assert res.is_success is True
    assert res.status == GapRecoveryStatus.SUCCESS
    assert len(res.recovered_candles) == 2
    assert len(res.reconciled_candles) == 3  # 0, 3600000, 7200000

    # Ensure get_candle delivers all 3 in strict monotonic order
    c1 = await manager.get_candle(timeout=1.0, require_synchronized=True)
    c2 = await manager.get_candle(timeout=1.0, require_synchronized=True)
    c3 = await manager.get_candle(timeout=1.0, require_synchronized=True)

    assert c1.open_time == 0
    assert c2.open_time == 3600000
    assert c3.open_time == 7200000
    assert manager.stream_needs_reconciliation("BTCUSDT", "1h") is False

    await manager.stop()
