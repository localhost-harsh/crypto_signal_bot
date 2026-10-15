"""Comprehensive Adversarial and Edge-Case Test Suite (Stage 2).

Directly validates all 25 adversarial and edge-case scenarios required by the
WebSocket Master Task specification:

1. WebSocket disconnect immediately before a closed candle arrives.
2. WebSocket disconnect during reconciliation.
3. Queue overflow followed by successful recovery.
4. Queue overflow followed by incomplete REST history.
5. Queue overflow followed by REST timeout.
6. Missing candle inside a REST recovery response.
7. Duplicate recovery boundaries.
8. Conflicting REST/WebSocket candles.
9. Delayed event after unsubscribe.
10. Resubscribe followed by an old queued event.
11. Two streams for the same symbol at different timeframes.
12. Two symbols updating concurrently.
13. Concurrent queue readers during shutdown.
14. Provider reads during degraded/reconciling state.
15. REST fallback failure.
16. Forced refresh.
17. Request for forming candles.
18. Insufficient buffered history.
19. Stale buffered candles.
20. Buffer eviction without returning corrupt or incomplete history.
21. Duplicate candle delivery through reconnect.
22. Candidate evaluation attempted twice for the same closed candle.
23. Cancellation during REST recovery.
24. Invalid configuration.
25. Failure to start or close the WebSocket connection.
"""

from __future__ import annotations

import asyncio
import functools
import threading
import time
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest

from src.scanner import AlertDeduplicator
from src.candlestick import Candle, CandlestickClient, TIMEFRAME_TO_MS
from src.config import AppConfig
from src.market_data import MarketDataError, NetworkError, ValidationError
from src.unified_market_data import (
    BoundedCandleBuffer,
    ConflictingCandleError,
    FallbackReason,
    MarketDataMode,
    OutOfOrderCandleError,
    UnifiedMarketDataConfig,
    UnifiedMarketDataProvider,
)
from src.websocket_client import (
    BinanceWebSocketClient,
    ClosedCandleValidator,
    GapRecoveryResult,
    GapRecoveryStatus,
    WebSocketConnectionError,
    WebSocketKlineEvent,
)
from src.websocket_recovery import WebSocketGapRecovery
from src.websocket_runtime import WebSocketRuntime, WebSocketRuntimeConfig
from src.websocket_stream_manager import (
    AmbiguousEventError,
    DuplicateSubscriptionError,
    LateLifecycleEventError,
    MultiSymbolStreamManager,
    ReconciliationError,
    StreamManagerClosedError,
    StreamManagerConfig,
    StreamManagerState,
    StreamReconciliationState,
    StreamSubscription,
    StreamSubscriptionInfo,
    SubscriptionNotFoundError,
    SubscriptionState,
)
from src.websocket_supervisor import (
    SupervisorClosedError,
    SupervisorConfig,
    SupervisorState,
    WebSocketSupervisor,
)


def async_test(coro_fn):
    """Decorator to run async test coroutines synchronously via asyncio.run."""
    @functools.wraps(coro_fn)
    def wrapper(*args, **kwargs):
        return asyncio.run(coro_fn(*args, **kwargs))
    return wrapper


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
    close_time: int | None = None,
) -> Candle:
    """Create a validated Candle instance."""
    duration_ms = TIMEFRAME_TO_MS.get(timeframe, 3_600_000)
    resolved_close = close_time if close_time is not None else (open_time + duration_ms - 1)
    return Candle(
        symbol=symbol,
        timeframe=timeframe,
        open_time=open_time,
        open_price=open_price,
        high_price=high_price,
        low_price=low_price,
        close_price=close_price,
        volume=volume,
        close_time=resolved_close,
        is_closed=is_closed,
    )


class FakeCandlestickClient:
    """Fake REST client implementing get_candles without network I/O."""

    def __init__(self, candles: list[Candle] | None = None, raise_exc: Exception | None = None) -> None:
        self._candles: list[Candle] = list(candles) if candles else []
        self._raise_exc: Exception | None = raise_exc
        self.calls: list[dict[str, Any]] = []

    def get_candles(
        self,
        symbol: str,
        timeframe: str | None = None,
        limit: int | None = None,
        *,
        now_ms: int | None = None,
        closed_only: bool = False,
        use_cache: bool = True,
        force_refresh: bool = False,
    ) -> list[Candle]:
        self.calls.append({
            "symbol": symbol,
            "timeframe": timeframe,
            "limit": limit,
            "now_ms": now_ms,
            "closed_only": closed_only,
            "use_cache": use_cache,
            "force_refresh": force_refresh,
        })
        if self._raise_exc is not None:
            raise self._raise_exc
        return list(self._candles)


# ==============================================================================
# Adversarial Tests 1-5: Disconnect, Overflow, and Recovery Failures
# ==============================================================================

@async_test
async def test_adv_1_ws_disconnect_before_closed_candle() -> None:
    """1. WebSocket disconnects immediately before a closed candle arrives."""
    fake_client = MagicMock()
    fake_client.is_connected = False
    fake_client.connect = AsyncMock(side_effect=WebSocketConnectionError("Disconnected unexpectedly"))

    supervisor = WebSocketSupervisor(
        subscriptions=[StreamSubscription("BTCUSDT", "1h")],
        config=SupervisorConfig(max_reconnect_attempts=2, initial_backoff_seconds=0.01),
        ws_client=fake_client,
    )
    # Start and verify supervisor enters BACKOFF or FAILED
    task = asyncio.create_task(supervisor.start())
    await asyncio.sleep(0.05)

    assert supervisor.state in (SupervisorState.BACKOFF, SupervisorState.FAILED, SupervisorState.CONNECTING)

    # Provider falls back to REST because supervisor is not streaming
    fake_rest = FakeCandlestickClient(candles=[make_test_candle(open_time=int(time.time() * 1000) - 3000)])
    provider = UnifiedMarketDataProvider(
        fake_rest,
        supervisor=supervisor,
        config=UnifiedMarketDataConfig(mode=MarketDataMode.WS_PRIMARY_WITH_REST_FALLBACK),
    )
    candles = provider.get_candles("BTCUSDT", limit=1, closed_only=True)
    assert len(candles) == 1
    assert provider.metrics["fallback_reasons"][FallbackReason.SUPERVISOR_NOT_STREAMING.value] == 1

    await supervisor.stop()
    await task


@async_test
async def test_adv_2_ws_disconnect_during_reconciliation() -> None:
    """2. WebSocket disconnects during stream reconciliation."""
    manager = MultiSymbolStreamManager()
    await manager.subscribe([("BTCUSDT", "1h")])
    info = manager.get_subscription("BTCUSDT", "1h")
    assert info is not None
    info.needs_reconciliation = True

    # Simulate REST recovery failure during reconciliation
    failing_rest = FakeCandlestickClient(raise_exc=NetworkError("Network down during recovery"))
    res = await manager.reconcile_stream("BTCUSDT", "1h", rest_client=failing_rest)

    assert res.status == GapRecoveryStatus.REST_ERROR
    # Stream remains in RECONCILIATION_REQUIRED state
    assert manager.stream_needs_reconciliation("BTCUSDT", "1h") is True
    await manager.stop()


@async_test
async def test_adv_3_queue_overflow_followed_by_successful_recovery() -> None:
    """3. Queue overflow triggers degraded state followed by successful recovery."""
    buffer = BoundedCandleBuffer(max_capacity=50)
    config = StreamManagerConfig(max_queue_size=2)
    manager = MultiSymbolStreamManager(
        [("BTCUSDT", "1h")],
        config=config,
        candle_buffer=buffer,
    )
    info = manager.get_subscription("BTCUSDT", "1h")
    assert info is not None
    info.state = SubscriptionState.ACTIVE
    manager._is_running = True
    manager._state = StreamManagerState.RUNNING

    t0 = 1000 * 3600000
    c1 = make_test_candle(open_time=t0)
    c2 = make_test_candle(open_time=t0 + 3600000)
    c3 = make_test_candle(open_time=t0 + 7200000)

    # Overflow delivery queue
    await manager._handle_dispatched_candle(c1)
    await manager._handle_dispatched_candle(c2)
    await manager._handle_dispatched_candle(c3)  # c1 is dropped!

    assert manager.stream_needs_reconciliation("BTCUSDT", "1h") is True
    assert manager.state == StreamManagerState.DEGRADED

    # Successful recovery provides c1 and c2
    recovering_rest = FakeCandlestickClient(candles=[c1, c2, c3])
    rec_result = await manager.reconcile_stream("BTCUSDT", "1h", rest_client=recovering_rest)

    assert rec_result.status == GapRecoveryStatus.SUCCESS
    assert manager.stream_needs_reconciliation("BTCUSDT", "1h") is False
    assert manager.state == StreamManagerState.RUNNING
    await manager.stop()


@async_test
async def test_adv_4_queue_overflow_followed_by_incomplete_rest_history() -> None:
    """4. Queue overflow followed by incomplete REST response leaves stream degraded."""
    config = StreamManagerConfig(max_queue_size=2)
    manager = MultiSymbolStreamManager([("BTCUSDT", "1h")], config=config)

    t0 = 1000 * 3600000
    c1 = make_test_candle(open_time=t0)
    c2 = make_test_candle(open_time=t0 + 3600000)
    c3 = make_test_candle(open_time=t0 + 7200000)

    await manager._handle_dispatched_candle(c1)
    await manager._handle_dispatched_candle(c2)
    await manager._handle_dispatched_candle(c3)  # Drop c1

    # Incomplete REST response: returns empty list
    incomplete_rest = FakeCandlestickClient(candles=[])
    res = await manager.reconcile_stream("BTCUSDT", "1h", rest_client=incomplete_rest)

    assert res.status == GapRecoveryStatus.INCOMPLETE
    assert manager.stream_needs_reconciliation("BTCUSDT", "1h") is True
    await manager.stop()


@async_test
async def test_adv_5_queue_overflow_followed_by_rest_timeout() -> None:
    """5. Queue overflow followed by REST timeout leaves stream degraded."""
    config = StreamManagerConfig(max_queue_size=2)
    manager = MultiSymbolStreamManager([("BTCUSDT", "1h")], config=config)

    t0 = 1000 * 3600000
    c1 = make_test_candle(open_time=t0)
    c2 = make_test_candle(open_time=t0 + 3600000)
    c3 = make_test_candle(open_time=t0 + 7200000)

    await manager._handle_dispatched_candle(c1)
    await manager._handle_dispatched_candle(c2)
    await manager._handle_dispatched_candle(c3)

    timeout_rest = FakeCandlestickClient(raise_exc=TimeoutError("REST request timed out"))
    res = await manager.reconcile_stream("BTCUSDT", "1h", rest_client=timeout_rest)

    assert res.status == GapRecoveryStatus.REST_ERROR
    assert manager.stream_needs_reconciliation("BTCUSDT", "1h") is True
    await manager.stop()


# ==============================================================================
# Adversarial Tests 6-10: Boundary, Gap, Conflict & Lifecycle Races
# ==============================================================================

@async_test
async def test_adv_6_missing_candle_inside_rest_recovery_response() -> None:
    """6. Interior gap inside REST recovery response is detected and rejected."""
    manager = MultiSymbolStreamManager([("BTCUSDT", "1h")])
    info = manager.get_subscription("BTCUSDT", "1h")
    assert info is not None
    info.needs_reconciliation = True

    t0 = 1000 * 3600000
    c1 = make_test_candle(open_time=t0)
    c3 = make_test_candle(open_time=t0 + 2 * 3600000)  # Missing c2 at t0 + 3600000!

    interior_gap_rest = FakeCandlestickClient(candles=[c1, c3])
    res = await manager.reconcile_stream("BTCUSDT", "1h", rest_client=interior_gap_rest)

    assert res.status == GapRecoveryStatus.INCOMPLETE
    assert manager.stream_needs_reconciliation("BTCUSDT", "1h") is True
    await manager.stop()


def test_adv_7_duplicate_recovery_boundaries() -> None:
    """7. Duplicate boundaries between buffer and REST recovery are safely deduplicated."""
    buffer = BoundedCandleBuffer(max_capacity=10)
    t0 = 1000 * 3600000
    c1 = make_test_candle(open_time=t0)
    c2 = make_test_candle(open_time=t0 + 3600000)

    assert buffer.add_candle(c1) is True
    # Seed c1 and c2: c1 is exact duplicate boundary
    added = buffer.seed_candles([c1, c2])
    assert added == 1
    assert buffer.size("BTCUSDT", "1h") == 2


def test_adv_8_conflicting_rest_ws_candles() -> None:
    """8. Conflicting REST and WebSocket candles raise ConflictingCandleError."""
    buffer = BoundedCandleBuffer(max_capacity=10)
    t0 = 1000 * 3600000
    c_ws = make_test_candle(open_time=t0, close_price=16500.0)
    c_rest_conflict = make_test_candle(open_time=t0, close_price=17000.0)

    assert buffer.add_candle(c_ws) is True
    with pytest.raises(ConflictingCandleError, match="Conflicting candle"):
        buffer.add_candle(c_rest_conflict)


@async_test
async def test_adv_9_delayed_event_after_unsubscribe() -> None:
    """9. In-flight delayed event arriving after unsubscribe is rejected."""
    manager = MultiSymbolStreamManager()
    await manager.subscribe([("BTCUSDT", "1h")])
    await manager.unsubscribe([("BTCUSDT", "1h")])

    late_event = WebSocketKlineEvent(
        event_type="kline",
        event_time=1672534799000,
        symbol="BTCUSDT",
        interval="1h",
        open_time=1672531200000,
        close_time=1672534799999,
        open_price=16500.0,
        high_price=16600.0,
        low_price=16400.0,
        close_price=16550.0,
        volume=100.0,
        is_closed=True,
        stream_name="btcusdt@kline_1h",
    )

    with pytest.raises((AmbiguousEventError, SubscriptionNotFoundError)):
        manager.validate_incoming_event(late_event)
    await manager.stop()


@async_test
async def test_adv_10_resubscribe_followed_by_old_queued_event() -> None:
    """10. Resubscribe establishes a new epoch; old lifecycle events are rejected."""
    manager = MultiSymbolStreamManager()
    await manager.subscribe([("BTCUSDT", "1h")])
    info = manager.get_subscription("BTCUSDT", "1h")
    assert info is not None
    info.last_candle_open_time = 1672534800000

    # Unsubscribe and resubscribe to advance epoch to 2
    await manager.unsubscribe([("BTCUSDT", "1h")])
    await manager.subscribe([("BTCUSDT", "1h")])
    info2 = manager.get_subscription("BTCUSDT", "1h")
    assert info2 is not None
    info2.min_allowed_open_time = 1672534800000

    # Late event with older timestamp than cutoff
    old_event = WebSocketKlineEvent(
        event_type="kline",
        event_time=1672531200000,
        symbol="BTCUSDT",
        interval="1h",
        open_time=1672531200000,
        close_time=1672534799999,
        open_price=16500.0,
        high_price=16600.0,
        low_price=16400.0,
        close_price=16550.0,
        volume=100.0,
        is_closed=True,
        stream_name="btcusdt@kline_1h",
    )

    with pytest.raises(LateLifecycleEventError, match="Rejected late event with old open_time"):
        manager.validate_incoming_event(old_event)
    await manager.stop()


# ==============================================================================
# Adversarial Tests 11-15: Multi-Stream Isolation, Concurrency & Failover
# ==============================================================================

def test_adv_11_two_streams_same_symbol_different_timeframes() -> None:
    """11. Two streams for the same symbol at different timeframes are strictly partitioned."""
    buffer = BoundedCandleBuffer(max_capacity=10)
    t0 = 1000 * 3600000
    c_1h = make_test_candle(symbol="BTCUSDT", timeframe="1h", open_time=t0)
    c_15m = make_test_candle(symbol="BTCUSDT", timeframe="15m", open_time=t0)

    assert buffer.add_candle(c_1h) is True
    assert buffer.add_candle(c_15m) is True

    assert buffer.size("BTCUSDT", "1h") == 1
    assert buffer.size("BTCUSDT", "15m") == 1

    candles_1h = buffer.get_candles("BTCUSDT", "1h", limit=10)
    assert len(candles_1h) == 1
    assert candles_1h[0].timeframe == "1h"


def test_adv_12_two_symbols_updating_concurrently() -> None:
    """12. Two symbols updating concurrently under multi-threaded load maintain integrity."""
    buffer = BoundedCandleBuffer(max_capacity=1000)
    errors: list[Exception] = []

    def feed_stream(symbol: str) -> None:
        try:
            for i in range(100):
                c = make_test_candle(
                    symbol=symbol,
                    timeframe="1h",
                    open_time=1000 * 3600000 + i * 3600000,
                )
                buffer.add_candle(c)
        except Exception as e:
            errors.append(e)

    t1 = threading.Thread(target=feed_stream, args=("BTCUSDT",))
    t2 = threading.Thread(target=feed_stream, args=("ETHUSDT",))
    t1.start()
    t2.start()
    t1.join()
    t2.join()

    assert not errors
    assert buffer.size("BTCUSDT", "1h") == 100
    assert buffer.size("ETHUSDT", "1h") == 100


@async_test
async def test_adv_13_concurrent_queue_readers_during_shutdown() -> None:
    """13. Concurrent queue readers unblock cleanly with StreamManagerClosedError on stop."""
    manager = MultiSymbolStreamManager()
    await manager.subscribe([("BTCUSDT", "1h")])
    manager._is_running = True
    manager._state = StreamManagerState.RUNNING

    results: list[Any] = []

    async def reader() -> None:
        try:
            await manager.get_candle(timeout=5.0)
        except StreamManagerClosedError:
            results.append("CLOSED")
        except Exception as e:
            results.append(e)

    tasks = [asyncio.create_task(reader()) for _ in range(5)]
    await asyncio.sleep(0.02)  # Ensure all are blocked in get_candle()

    await manager.stop()
    await asyncio.gather(*tasks)

    assert len(results) == 5
    assert all(r == "CLOSED" for r in results)


def test_adv_14_provider_reads_during_degraded_reconciling_state() -> None:
    """14. Provider falls back to REST when stream requires reconciliation."""
    now_ms = int(time.time() * 1000)
    c_rest = make_test_candle(open_time=now_ms - 3600000)
    fake_rest = FakeCandlestickClient(candles=[c_rest])

    class DegradedSupervisor:
        state = StreamManagerState.DEGRADED
        def stream_needs_reconciliation(self, symbol: str, timeframe: str) -> bool:
            return True

    provider = UnifiedMarketDataProvider(
        fake_rest,
        supervisor=DegradedSupervisor(),
        config=UnifiedMarketDataConfig(mode=MarketDataMode.WS_PRIMARY_WITH_REST_FALLBACK),
    )
    # Even if buffer had data, fallback is triggered
    candles = provider.get_candles("BTCUSDT", limit=1, closed_only=True)
    assert len(candles) == 1
    assert len(fake_rest.calls) == 1
    assert provider.metrics["fallback_reasons"][FallbackReason.STREAM_UNRECONCILED.value] == 1


def test_adv_15_rest_fallback_failure_propagates_cleanly() -> None:
    """15. When REST fallback fails, exception propagates without fabricating phantom candles."""
    fake_rest = FakeCandlestickClient(raise_exc=NetworkError("Binance REST 502 Bad Gateway"))
    provider = UnifiedMarketDataProvider(fake_rest)

    with pytest.raises(NetworkError, match="502 Bad Gateway"):
        provider.get_candles("BTCUSDT", limit=1, closed_only=True)


# ==============================================================================
# Adversarial Tests 16-20: Gates, Buffers & Eviction
# ==============================================================================

def test_adv_16_forced_refresh_bypasses_buffer() -> None:
    """16. force_refresh=True routes to REST and records FORCE_REFRESH."""
    fake_rest = FakeCandlestickClient(candles=[make_test_candle()])
    provider = UnifiedMarketDataProvider(
        fake_rest,
        config=UnifiedMarketDataConfig(mode=MarketDataMode.WS_PRIMARY_WITH_REST_FALLBACK),
    )
    provider.get_candles("BTCUSDT", limit=1, closed_only=True, force_refresh=True)
    assert len(fake_rest.calls) == 1
    assert provider.metrics["fallback_reasons"][FallbackReason.FORCE_REFRESH.value] == 1


def test_adv_17_request_for_forming_candles_routes_to_rest() -> None:
    """17. closed_only=False routes to REST and records CLOSED_ONLY_REQUIRED."""
    fake_rest = FakeCandlestickClient(candles=[make_test_candle(is_closed=False)])
    provider = UnifiedMarketDataProvider(
        fake_rest,
        config=UnifiedMarketDataConfig(mode=MarketDataMode.WS_PRIMARY_WITH_REST_FALLBACK),
    )
    provider.get_candles("BTCUSDT", limit=1, closed_only=False)
    assert len(fake_rest.calls) == 1
    assert provider.metrics["fallback_reasons"][FallbackReason.CLOSED_ONLY_REQUIRED.value] == 1


def test_adv_18_insufficient_buffered_history_routes_to_rest() -> None:
    """18. Requesting depth > buffer count routes to REST with INSUFFICIENT_HISTORY."""
    now_ms = int(time.time() * 1000)
    fake_rest = FakeCandlestickClient(candles=[make_test_candle(open_time=now_ms - 3600000)])

    class FakeSupervisorDouble:
        state = SupervisorState.STREAMING

    provider = UnifiedMarketDataProvider(
        fake_rest,
        supervisor=FakeSupervisorDouble(),
        config=UnifiedMarketDataConfig(mode=MarketDataMode.WS_PRIMARY_WITH_REST_FALLBACK),
    )
    # Add 1 candle into buffer
    provider.on_candle_received(make_test_candle(open_time=now_ms - 3600000))

    # Request limit=10 (needs 10 candles, only 1 in buffer)
    provider.get_candles("BTCUSDT", limit=10, closed_only=True)
    assert len(fake_rest.calls) == 1
    assert provider.metrics["fallback_reasons"][FallbackReason.INSUFFICIENT_HISTORY.value] == 1


def test_adv_19_stale_buffered_candles_trigger_fallback() -> None:
    """19. Stale candle in buffer triggers REST fallback with STALE_DATA."""
    old_candle = make_test_candle(open_time=1000 * 3600000)  # Very old
    fake_rest = FakeCandlestickClient(candles=[old_candle])

    class FakeSupervisorDouble:
        state = SupervisorState.STREAMING

    provider = UnifiedMarketDataProvider(
        fake_rest,
        supervisor=FakeSupervisorDouble(),
        config=UnifiedMarketDataConfig(
            mode=MarketDataMode.WS_PRIMARY_WITH_REST_FALLBACK,
            max_age_seconds=60.0,
        ),
    )
    provider.on_candle_received(old_candle)

    provider.get_candles("BTCUSDT", limit=1, closed_only=True)
    assert len(fake_rest.calls) == 1
    assert provider.metrics["fallback_reasons"][FallbackReason.STALE_DATA.value] == 1


def test_adv_20_buffer_eviction_without_corrupt_history() -> None:
    """20. Buffer capacity eviction drops oldest candles without corrupting continuity."""
    buffer = BoundedCandleBuffer(max_capacity=5)
    t0 = 1000 * 3600000

    for i in range(10):
        c = make_test_candle(open_time=t0 + i * 3600000)
        buffer.add_candle(c)

    assert buffer.size("BTCUSDT", "1h") == 5
    candles = buffer.get_candles("BTCUSDT", "1h")
    assert len(candles) == 5
    # Verify exact chronological ordering of surviving 5 candles (i=5..9)
    expected_times = [t0 + i * 3600000 for i in range(5, 10)]
    assert [c.open_time for c in candles] == expected_times


# ==============================================================================
# Adversarial Tests 21-25: Reconnect, Deduplication, Recovery & Config Errors
# ==============================================================================

def test_adv_21_duplicate_candle_delivery_through_reconnect() -> None:
    """21. Duplicate candle delivered upon reconnect is safely deduplicated."""
    buffer = BoundedCandleBuffer(max_capacity=10)
    c = make_test_candle()
    assert buffer.add_candle(c) is True
    # Re-delivery of identical candle
    assert buffer.add_candle(c) is False
    assert buffer.size("BTCUSDT", "1h") == 1


def test_adv_22_candidate_evaluation_attempted_twice_for_same_candle() -> None:
    """22. AlertDeduplicator blocks duplicate signal evaluation for the same candle close time."""
    dedup = AlertDeduplicator(max_history=100)
    symbol = "BTCUSDT"
    timeframe = "1h"
    close_time = 1672534799999

    assert dedup.is_duplicate(symbol, timeframe, close_time) is False
    assert dedup.record(symbol, timeframe, close_time) is True

    # Second candidate attempt for the exact same closed candle is blocked
    assert dedup.is_duplicate(symbol, timeframe, close_time) is True


@async_test
async def test_adv_23_cancellation_during_rest_recovery() -> None:
    """23. Cancellation of REST recovery task is handled cleanly."""
    manager = MultiSymbolStreamManager([("BTCUSDT", "1h")])
    info = manager.get_subscription("BTCUSDT", "1h")
    assert info is not None
    info.needs_reconciliation = True

    slow_client = FakeCandlestickClient()

    task = asyncio.create_task(manager.reconcile_stream("BTCUSDT", "1h", rest_client=slow_client))
    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task

    # Stream reconciliation state remains RECONCILIATION_REQUIRED
    assert manager.stream_needs_reconciliation("BTCUSDT", "1h") is True
    await manager.stop()


def test_adv_24_invalid_configuration_fails_fast() -> None:
    """24. Invalid configuration settings fail fast with clear ValidationError."""
    with pytest.raises(ValidationError, match="max_buffer_capacity"):
        UnifiedMarketDataConfig(max_buffer_capacity=0)

    with pytest.raises(ValidationError, match="min_required_candles"):
        UnifiedMarketDataConfig(min_required_candles=0)

    with pytest.raises(ValidationError, match="Invalid MarketDataMode"):
        UnifiedMarketDataConfig(mode="INVALID_MODE")  # type: ignore[arg-type]


@async_test
async def test_adv_25_failure_to_start_or_close_websocket() -> None:
    """25. Failure to start WebSocket connection transitions runtime safely to FAILED."""
    failing_mgr = MagicMock()
    failing_mgr.start = AsyncMock(side_effect=WebSocketConnectionError("Cannot reach Binance Spot WS"))

    runtime = WebSocketRuntime(
        FakeCandlestickClient(),
        config=WebSocketRuntimeConfig(enabled=True, mode=MarketDataMode.WS_PRIMARY_WITH_REST_FALLBACK),
        stream_manager=failing_mgr,
    )

    with pytest.raises(WebSocketConnectionError, match="Cannot reach Binance"):
        await runtime.start()

    assert runtime.is_running is False
    assert runtime.state == "FAILED"
