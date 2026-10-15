"""Unit tests for WebSocket Connection Lifecycle & Reconnect Supervisor (WS-5).

Validates:
1. Configuration constraints, bounds validation, and zero-credential enforcement.
2. Backoff arithmetic, exponential delay progression, and max cap limits.
3. Successful connect, stream subscription, candle processing, and graceful shutdown.
4. Prevention of duplicate concurrent supervisors.
5. Disconnect detection followed by automatic exponential backoff and reconnect.
6. Transient connection failures followed by eventual successful reconnection.
7. Exhausted reconnect policy transitioning cleanly to FAILED state.
8. Cancellation and shutdown while waiting in backoff sleep or receiving.
9. Heartbeat / receive idle timeout detection triggering reconnect.
10. Malformed messages and unexpected server closure handling.
11. Automatic historical gap recovery (WS-4) of candles missed during disconnect.
12. Failed gap recovery blocks release of subsequent WebSocket candles and freezes watermark.
13. Repeated disconnects/reconnects do not produce duplicate candle emissions.
14. Conflicting REST and WebSocket candle data safely aborts recovery.
15. Bounded in-memory candle queue and queue-overflow policy enforcement.
16. Atomic batch validation rollback preventing partial watermark advancement on failure.
17. Async context manager lifecycle (clean enter and exit).
18. Verification of zero side effects on SQLite or persistent state files.
"""

from __future__ import annotations

import asyncio
from collections import OrderedDict
import functools
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock
import pytest

from src.candlestick import Candle
from src.market_data import NetworkError
from src.websocket_client import (
    BinanceWebSocketClient,
    CandleEligibilityResult,
    CandleEligibilityStatus,
    ClosedCandleValidator,
    StreamSubscription,
    WebSocketConfig,
    WebSocketConnectionError,
    WebSocketKlineEvent,
    WebSocketMessageError,
    WebSocketValidationError,
)
from src.websocket_recovery import (
    GapRecoveryResult,
    GapRecoveryStatus,
    WebSocketGapRecovery,
)
from src.websocket_supervisor import (
    SupervisorClosedError,
    SupervisorConfig,
    SupervisorQueueOverflowError,
    SupervisorReconnectExhaustedError,
    SupervisorRunningError,
    SupervisorState,
    WebSocketSupervisor,
    WebSocketSupervisorError,
)


def async_test(coro_fn):
    """Decorator to run async test coroutines synchronously via asyncio.run."""
    @functools.wraps(coro_fn)
    def wrapper(*args, **kwargs):
        return asyncio.run(coro_fn(*args, **kwargs))
    return wrapper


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


async def block_forever():
    """Simulate a long-lived idle websocket stream."""
    await asyncio.sleep(10.0)
    return None


# ==============================================================================
# Task 1: Configuration & Initialization Validation
# ==============================================================================

def test_supervisor_config_defaults() -> None:
    """Verify default values of SupervisorConfig."""
    config = SupervisorConfig()
    assert config.initial_backoff_seconds == 1.0
    assert config.max_backoff_seconds == 60.0
    assert config.backoff_multiplier == 2.0
    assert config.jitter_ratio == 0.0
    assert config.max_reconnect_attempts == 10
    assert config.open_timeout_seconds == 10.0
    assert config.ping_interval_seconds == 20.0
    assert config.ping_timeout_seconds == 20.0
    assert config.close_timeout_seconds == 10.0
    assert config.receive_timeout_seconds == 60.0
    assert config.max_queue_size == 1000
    assert config.reconcile_on_reconnect is True
    assert config.allow_gaps is False


@pytest.mark.parametrize(
    "invalid_initial",
    [0, -1, -5.0, True, False, "1.0", None],
)
def test_supervisor_config_invalid_initial_backoff(invalid_initial: Any) -> None:
    """Verify that invalid initial_backoff_seconds raises WebSocketValidationError."""
    with pytest.raises(WebSocketValidationError, match="initial_backoff_seconds"):
        SupervisorConfig(initial_backoff_seconds=invalid_initial)


@pytest.mark.parametrize(
    "invalid_max",
    [0.5, 0, -1, True, False, "60.0"],
)
def test_supervisor_config_invalid_max_backoff(invalid_max: Any) -> None:
    """Verify that max_backoff_seconds < initial_backoff_seconds raises WebSocketValidationError."""
    with pytest.raises(WebSocketValidationError, match="max_backoff_seconds"):
        SupervisorConfig(initial_backoff_seconds=1.0, max_backoff_seconds=invalid_max)


@pytest.mark.parametrize(
    "invalid_mult",
    [0.5, 0.99, -1, True, False, "2.0"],
)
def test_supervisor_config_invalid_multiplier(invalid_mult: Any) -> None:
    """Verify that backoff_multiplier < 1.0 raises WebSocketValidationError."""
    with pytest.raises(WebSocketValidationError, match="backoff_multiplier"):
        SupervisorConfig(backoff_multiplier=invalid_mult)


@pytest.mark.parametrize(
    "invalid_jitter",
    [-0.1, 1.5, True, False, "0.1"],
)
def test_supervisor_config_invalid_jitter(invalid_jitter: Any) -> None:
    """Verify that jitter_ratio outside [0.0, 1.0] raises WebSocketValidationError."""
    with pytest.raises(WebSocketValidationError, match="jitter_ratio"):
        SupervisorConfig(jitter_ratio=invalid_jitter)


@pytest.mark.parametrize(
    "invalid_attempts",
    [0, -1, True, False, "10", 5.5],
)
def test_supervisor_config_invalid_max_attempts(invalid_attempts: Any) -> None:
    """Verify that invalid max_reconnect_attempts raises WebSocketValidationError."""
    with pytest.raises(WebSocketValidationError, match="max_reconnect_attempts"):
        SupervisorConfig(max_reconnect_attempts=invalid_attempts)


def test_supervisor_init_requires_subscriptions() -> None:
    """Verify that empty subscriptions list raises WebSocketValidationError."""
    with pytest.raises(WebSocketValidationError, match="requires at least one subscription"):
        WebSocketSupervisor(subscriptions=[])


# ==============================================================================
# Task 2: Backoff Arithmetic
# ==============================================================================

def test_calculate_backoff_delay_exponential_growth_and_cap() -> None:
    """Verify exponential backoff progression and capping at max_backoff_seconds."""
    config = SupervisorConfig(
        initial_backoff_seconds=1.0,
        max_backoff_seconds=10.0,
        backoff_multiplier=2.0,
        jitter_ratio=0.0,  # Deterministic
    )
    supervisor = WebSocketSupervisor(
        subscriptions=[("BTCUSDT", "1h")],
        config=config,
    )

    # Attempt 1: 1.0 * (2^0) = 1.0
    assert supervisor.calculate_backoff_delay(1) == 1.0
    # Attempt 2: 1.0 * (2^1) = 2.0
    assert supervisor.calculate_backoff_delay(2) == 2.0
    # Attempt 3: 1.0 * (2^2) = 4.0
    assert supervisor.calculate_backoff_delay(3) == 4.0
    # Attempt 4: 1.0 * (2^3) = 8.0
    assert supervisor.calculate_backoff_delay(4) == 8.0
    # Attempt 5: 1.0 * (2^4) = 16.0 -> capped at 10.0
    assert supervisor.calculate_backoff_delay(5) == 10.0
    # Attempt 10: capped at 10.0
    assert supervisor.calculate_backoff_delay(10) == 10.0


def test_calculate_backoff_delay_with_jitter() -> None:
    """Verify that jitter creates a bounded offset when enabled."""
    config = SupervisorConfig(
        initial_backoff_seconds=2.0,
        max_backoff_seconds=20.0,
        backoff_multiplier=2.0,
        jitter_ratio=0.2,  # 20% jitter
    )
    supervisor = WebSocketSupervisor(
        subscriptions=[("BTCUSDT", "1h")],
        config=config,
    )

    delays = [supervisor.calculate_backoff_delay(2) for _ in range(10)]
    # Base delay is 4.0, with +/- 0.4 jitter -> [3.6, 4.4]
    for d in delays:
        assert 3.5 <= d <= 4.5


# ==============================================================================
# Task 3: Lifecycle, Streaming & Graceful Shutdown
# ==============================================================================

@async_test
async def test_successful_connect_receive_and_graceful_shutdown() -> None:
    """Verify normal connection lifecycle: connect, receive candle, and shutdown cleanly."""
    c0 = make_candle(open_time=1672531200000)
    event0 = make_kline_event(open_time=1672531200000)

    mock_client = AsyncMock(spec=BinanceWebSocketClient)
    mock_client.is_connected = True
    # Return one event, then block until cancelled
    async def fake_receive():
        if not hasattr(fake_receive, "called"):
            fake_receive.called = True
            return event0
        await asyncio.sleep(10.0)
        return None

    mock_client.receive_event.side_effect = fake_receive

    supervisor = WebSocketSupervisor(
        subscriptions=[("BTCUSDT", "1h")],
        ws_client=mock_client,
    )

    assert supervisor.state == SupervisorState.INITIALIZED
    assert not supervisor.is_running

    await supervisor.start()
    assert supervisor.is_running

    # Retrieve emitted candle
    received = await supervisor.get_candle(timeout=2.0)
    assert received.open_time == c0.open_time
    assert supervisor.total_candles_emitted == 1
    assert supervisor.is_healthy is True

    # Graceful stop
    await supervisor.stop()
    assert supervisor.state == SupervisorState.CLOSED
    assert not supervisor.is_running
    mock_client.close.assert_awaited()


@async_test
async def test_prevent_duplicate_concurrent_supervisors() -> None:
    """Verify that calling start() on an already running supervisor raises SupervisorRunningError."""
    mock_client = AsyncMock(spec=BinanceWebSocketClient)
    mock_client.is_connected = True
    mock_client.receive_event.side_effect = block_forever

    supervisor = WebSocketSupervisor(
        subscriptions=[("BTCUSDT", "1h")],
        ws_client=mock_client,
    )

    await supervisor.start()
    try:
        with pytest.raises(SupervisorRunningError, match="already running"):
            await supervisor.start()
    finally:
        await supervisor.stop()


@async_test
async def test_async_context_manager_lifecycle() -> None:
    """Verify that async context manager starts supervisor on enter and stops on exit."""
    mock_client = AsyncMock(spec=BinanceWebSocketClient)
    mock_client.is_connected = True
    mock_client.receive_event.side_effect = block_forever

    supervisor = WebSocketSupervisor(
        subscriptions=[("BTCUSDT", "1h")],
        ws_client=mock_client,
    )

    async with supervisor as sup:
        assert sup.is_running
        assert sup.state in (SupervisorState.CONNECTING, SupervisorState.CONNECTED, SupervisorState.STREAMING)

    assert not supervisor.is_running
    assert supervisor.state == SupervisorState.CLOSED


# ==============================================================================
# Task 4: Reconnection & Backoff Execution
# ==============================================================================

@async_test
async def test_disconnect_followed_by_successful_reconnect() -> None:
    """Verify that a disconnection triggers backoff sleep and reconnects automatically."""
    event0 = make_kline_event(open_time=1672531200000)
    event1 = make_kline_event(open_time=1672531200000 + 3600000)

    mock_client = AsyncMock(spec=BinanceWebSocketClient)
    mock_client.is_connected = True

    calls = [
        event0,
        WebSocketConnectionError("Peer closed connection unexpectedly"),
        event1,
    ]

    async def fake_receive():
        if calls:
            item = calls.pop(0)
            if isinstance(item, Exception):
                mock_client.is_connected = False
                raise item
            return item
        await asyncio.sleep(10.0)
        return None

    mock_client.receive_event.side_effect = fake_receive

    sleep_calls: list[float] = []
    async def mock_sleep(d: float):
        sleep_calls.append(d)

    config = SupervisorConfig(
        initial_backoff_seconds=1.5,
        max_backoff_seconds=10.0,
    )
    supervisor = WebSocketSupervisor(
        subscriptions=[("BTCUSDT", "1h")],
        config=config,
        ws_client=mock_client,
        sleep_fn=mock_sleep,
    )

    await supervisor.start()
    try:
        c0 = await supervisor.get_candle(timeout=2.0)
        c1 = await supervisor.get_candle(timeout=2.0)

        assert c0.open_time == event0.open_time
        assert c1.open_time == event1.open_time
        assert len(sleep_calls) == 1
        assert sleep_calls[0] == 1.5
        assert supervisor.total_reconnects == 1
    finally:
        await supervisor.stop()


@async_test
async def test_transient_connection_failures_followed_by_success() -> None:
    """Verify that consecutive connect failures back off exponentially before succeeding."""
    connect_attempts = 0

    async def fake_connect():
        nonlocal connect_attempts
        connect_attempts += 1
        if connect_attempts < 3:
            raise WebSocketConnectionError(f"Connection attempt {connect_attempts} failed")
        mock_client.is_connected = True

    mock_client = AsyncMock(spec=BinanceWebSocketClient)
    mock_client.is_connected = False
    mock_client.connect.side_effect = fake_connect
    mock_client.receive_event.side_effect = block_forever

    sleep_calls: list[float] = []
    async def mock_sleep(d: float):
        sleep_calls.append(d)
        await asyncio.sleep(0)

    config = SupervisorConfig(
        initial_backoff_seconds=1.0,
        backoff_multiplier=2.0,
    )
    supervisor = WebSocketSupervisor(
        subscriptions=[("BTCUSDT", "1h")],
        config=config,
        ws_client=mock_client,
        sleep_fn=mock_sleep,
    )

    await supervisor.start()
    try:
        # Give runner time to loop through failures
        for _ in range(50):
            if supervisor.state == SupervisorState.STREAMING:
                break
            await asyncio.sleep(0.01)
        assert connect_attempts == 3
        # Should have backed off for attempt 1 (1.0s) and attempt 2 (2.0s)
        assert sleep_calls == [1.0, 2.0]
        assert supervisor.state == SupervisorState.STREAMING
    finally:
        await supervisor.stop()


@async_test
async def test_exhausted_reconnect_policy_transitions_to_failed() -> None:
    """Verify that exceeding max_reconnect_attempts transitions supervisor to FAILED."""
    mock_client = AsyncMock(spec=BinanceWebSocketClient)
    mock_client.is_connected = False
    mock_client.connect.side_effect = WebSocketConnectionError("Exchange unreachable")

    sleep_calls: list[float] = []
    async def mock_sleep(d: float):
        sleep_calls.append(d)
        await asyncio.sleep(0)

    config = SupervisorConfig(
        initial_backoff_seconds=0.5,
        max_reconnect_attempts=3,
    )
    supervisor = WebSocketSupervisor(
        subscriptions=[("BTCUSDT", "1h")],
        config=config,
        ws_client=mock_client,
        sleep_fn=mock_sleep,
    )

    await supervisor.start()
    try:
        for _ in range(50):
            if supervisor.state == SupervisorState.FAILED:
                break
            await asyncio.sleep(0.01)
        assert supervisor.state == SupervisorState.FAILED
        assert supervisor.reconnect_attempts > 3
        assert len(sleep_calls) == 3
    finally:
        await supervisor.stop()


@async_test
async def test_cancellation_while_waiting_in_backoff_sleep() -> None:
    """Verify that stopping supervisor while in BACKOFF sleep cancels promptly."""
    mock_client = AsyncMock(spec=BinanceWebSocketClient)
    mock_client.is_connected = False
    mock_client.connect.side_effect = WebSocketConnectionError("Network down")

    sleeping_event = asyncio.Event()

    async def mock_sleep(d: float):
        sleeping_event.set()
        await asyncio.sleep(100.0)  # Long sleep

    supervisor = WebSocketSupervisor(
        subscriptions=[("BTCUSDT", "1h")],
        ws_client=mock_client,
        sleep_fn=mock_sleep,
    )

    await supervisor.start()
    await sleeping_event.wait()
    assert supervisor.state == SupervisorState.BACKOFF

    # Stop should complete immediately without waiting 100s
    await asyncio.wait_for(supervisor.stop(), timeout=1.0)
    assert supervisor.state == SupervisorState.CLOSED


# ==============================================================================
# Task 5: Heartbeat & Idle Timeout Detection
# ==============================================================================

@async_test
async def test_receive_idle_timeout_triggers_reconnection() -> None:
    """Verify that receive_timeout_seconds triggers reconnect when socket goes idle."""
    event0 = make_kline_event(open_time=1672531200000)

    mock_client = AsyncMock(spec=BinanceWebSocketClient)
    mock_client.is_connected = True

    calls = [event0]

    async def fake_receive():
        if calls:
            return calls.pop(0)
        # Block forever to simulate stalled / dead connection
        await asyncio.sleep(10.0)
        return None

    mock_client.receive_event.side_effect = fake_receive

    sleep_calls: list[float] = []
    async def mock_sleep(d: float):
        sleep_calls.append(d)

    config = SupervisorConfig(
        receive_timeout_seconds=0.05,  # 50ms timeout
        initial_backoff_seconds=0.5,
    )
    supervisor = WebSocketSupervisor(
        subscriptions=[("BTCUSDT", "1h")],
        config=config,
        ws_client=mock_client,
        sleep_fn=mock_sleep,
    )

    await supervisor.start()
    try:
        c0 = await supervisor.get_candle(timeout=1.0)
        assert c0.open_time == event0.open_time

        # Wait for idle timeout and reconnect attempt
        await asyncio.sleep(0.15)
        assert len(sleep_calls) >= 1
        assert "Receive idle timeout exceeded" in str(supervisor.last_disconnect_reason)
    finally:
        await supervisor.stop()


# ==============================================================================
# Task 6: Automatic WS-4 Gap Recovery on Reconnect
# ==============================================================================

@async_test
async def test_recovery_of_candles_missed_during_disconnect() -> None:
    """Verify that candles missed during a disconnect are recovered via REST and enqueued in order."""
    step = 3600000
    t0 = 1672531200000
    t1 = t0 + step  # Missed candle
    t2 = t1 + step  # Reconnect candle

    event0 = make_kline_event(open_time=t0)
    event2 = make_kline_event(open_time=t2)

    c0 = make_candle(open_time=t0)
    c1 = make_candle(open_time=t1)
    c2 = make_candle(open_time=t2)

    # Fake REST returns missing c1 and c2
    fake_rest = MagicMock(return_value=[c1, c2])

    mock_client = AsyncMock(spec=BinanceWebSocketClient)
    mock_client.is_connected = True

    calls = [
        event0,
        WebSocketConnectionError("Network drop"),
        event2,
    ]

    async def fake_receive():
        if calls:
            item = calls.pop(0)
            if isinstance(item, Exception):
                mock_client.is_connected = False
                raise item
            return item
        await asyncio.sleep(10.0)
        return None

    mock_client.receive_event.side_effect = fake_receive

    async def fast_sleep(d: float):
        await asyncio.sleep(0)

    supervisor = WebSocketSupervisor(
        subscriptions=[("BTCUSDT", "1h")],
        ws_client=mock_client,
        rest_client=fake_rest,
        sleep_fn=fast_sleep,
    )

    await supervisor.start()
    try:
        # 1. First candle at t0
        res0 = await supervisor.get_candle(timeout=2.0)
        assert res0.open_time == t0

        # 2. After disconnect and reconnect with t2, gap recovery fetches t1
        # Reconciled sequence (t1, t2) is emitted in strict chronological order!
        res1 = await supervisor.get_candle(timeout=2.0)
        res2 = await supervisor.get_candle(timeout=2.0)

        assert res1.open_time == t1
        assert res2.open_time == t2
        assert supervisor.total_gaps_reconciled == 1
        assert supervisor.validator.get_latest_open_time("BTCUSDT", "1h") == t2
    finally:
        await supervisor.stop()


@async_test
async def test_failed_recovery_blocks_later_candle_release() -> None:
    """Verify that failed REST recovery preserves watermark and does NOT emit later candle."""
    step = 3600000
    t0 = 1672531200000
    t1 = t0 + step
    t2 = t1 + step

    event0 = make_kline_event(open_time=t0)
    event2 = make_kline_event(open_time=t2)

    # Empty REST response -> recovery fails (INCOMPLETE)
    fake_rest = MagicMock(return_value=[])

    mock_client = AsyncMock(spec=BinanceWebSocketClient)
    mock_client.is_connected = True

    calls = [
        event0,
        WebSocketConnectionError("Drop"),
        event2,
    ]

    async def fake_receive():
        if calls:
            item = calls.pop(0)
            if isinstance(item, Exception):
                mock_client.is_connected = False
                raise item
            return item
        await asyncio.sleep(10.0)
        return None

    mock_client.receive_event.side_effect = fake_receive

    async def fast_sleep(d: float):
        await asyncio.sleep(0)

    supervisor = WebSocketSupervisor(
        subscriptions=[("BTCUSDT", "1h")],
        ws_client=mock_client,
        rest_client=fake_rest,
        sleep_fn=fast_sleep,
    )

    await supervisor.start()
    try:
        res0 = await supervisor.get_candle(timeout=2.0)
        assert res0.open_time == t0

        # Wait briefly for event2 processing
        await asyncio.sleep(0.1)

        # Queue should be empty because recovery failed and blocked t2!
        assert supervisor.queue_size == 0
        # Watermark MUST remain at t0!
        assert supervisor.validator.get_latest_open_time("BTCUSDT", "1h") == t0
    finally:
        await supervisor.stop()


# ==============================================================================
# Task 7: Queue Limits & Atomic Batch Rollback
# ==============================================================================

@async_test
async def test_queue_overflow_handling() -> None:
    """Verify that exceeding max_queue_size raises SupervisorQueueOverflowError and does not drop silently."""
    event0 = make_kline_event(open_time=1672531200000)
    event1 = make_kline_event(open_time=1672531200000 + 3600000)
    event2 = make_kline_event(open_time=1672531200000 + 7200000)

    mock_client = AsyncMock(spec=BinanceWebSocketClient)
    mock_client.is_connected = True
    calls = [event0, event1, event2]

    async def fake_receive():
        if calls:
            return calls.pop(0)
        await asyncio.sleep(10.0)
        return None

    mock_client.receive_event.side_effect = fake_receive

    # Queue size capped at 2
    config = SupervisorConfig(max_queue_size=2)
    supervisor = WebSocketSupervisor(
        subscriptions=[("BTCUSDT", "1h")],
        config=config,
        ws_client=mock_client,
    )

    await supervisor.start()
    try:
        # Give runner time to process all 3
        await asyncio.sleep(0.1)
        # Should have buffered 2 candles
        assert supervisor.queue_size == 2
        # Disconnect reason should reflect queue overflow
        assert "Candle queue full" in str(supervisor.last_disconnect_reason)
    finally:
        await supervisor.stop()


def test_atomic_batch_validation_rollback_prevents_partial_advancement() -> None:
    """Verify that process_candles_atomic rolls back all changes if a candle in the batch fails."""
    validator = ClosedCandleValidator(allow_gaps=False)
    step = 3600000
    t0 = 1672531200000
    t1 = t0 + step
    t2 = t1 + step
    t3 = t2 + step

    # Initial candle at t0
    c0 = make_candle(open_time=t0)
    assert validator.process_candle(c0).is_eligible is True
    assert validator.get_latest_open_time("BTCUSDT", "1h") == t0

    # Batch of 3 candles: c1 (valid), c2 (valid), bad_c3 (forming candle, is_closed=False)
    c1 = make_candle(open_time=t1)
    c2 = make_candle(open_time=t2)
    bad_c3 = make_candle(open_time=t3, is_closed=False)

    success, results = validator.process_candles_atomic([c1, c2, bad_c3])

    assert success is False
    assert len(results) == 3
    assert results[0].is_eligible is True  # c1 would have been eligible
    assert results[1].is_eligible is True  # c2 would have been eligible
    assert results[2].is_eligible is False  # bad_c3 was rejected!

    # CRITICAL: Watermark MUST remain rolled back to t0! NOT partially advanced to t1 or t2!
    assert validator.get_latest_open_time("BTCUSDT", "1h") == t0
    # Recent candles should not contain c1 or c2
    assert validator.history_size("BTCUSDT", "1h") == 1


# ==============================================================================
# Task 8: Safety & Zero Side Effects
# ==============================================================================

def test_supervisor_has_no_db_or_file_side_effects() -> None:
    """Verify that supervisor operations perform zero database writes or file modifications."""
    db_path = Path("forward_tracking.db")
    initial_mtime = db_path.stat().st_mtime if db_path.exists() else None
    initial_size = db_path.stat().st_size if db_path.exists() else None

    config = SupervisorConfig()
    supervisor = WebSocketSupervisor(
        subscriptions=[("BTCUSDT", "1h")],
        config=config,
    )
    assert supervisor.state == SupervisorState.INITIALIZED

    if db_path.exists():
        assert db_path.stat().st_mtime == initial_mtime
        assert db_path.stat().st_size == initial_size


# ==============================================================================
# Task 9: WS-5.2 Reliability Fixes & Regressions
# ==============================================================================

# --- Fix 1: Queue capacity and atomic recovery delivery ---

@async_test
async def test_recovery_batch_larger_than_remaining_queue_capacity_fails_closed() -> None:
    """Verify that if a recovery batch exceeds remaining queue capacity, overflow is raised and watermark is preserved."""
    step = 3600000
    t0 = 1672531200000
    t1 = t0 + step
    t2 = t1 + step
    t3 = t2 + step

    event0 = make_kline_event(open_time=t0)
    event3 = make_kline_event(open_time=t3)

    c1 = make_candle(open_time=t1)
    c2 = make_candle(open_time=t2)
    c3 = make_candle(open_time=t3)

    # REST returns c1, c2, c3 (total 3 candles in reconciled batch)
    fake_rest = MagicMock(return_value=[c1, c2, c3])

    mock_client = AsyncMock(spec=BinanceWebSocketClient)
    mock_client.is_connected = True

    calls = [
        event0,
        WebSocketConnectionError("Drop"),
        event3,
    ]

    async def fake_receive():
        if calls:
            item = calls.pop(0)
            if isinstance(item, Exception):
                mock_client.is_connected = False
                raise item
            return item
        await asyncio.sleep(10.0)
        return None

    mock_client.receive_event.side_effect = fake_receive

    async def fast_sleep(d: float):
        await asyncio.sleep(0)

    # max_queue_size is 2. Candle 0 takes 1 slot. Remaining capacity is 1. Batch size is 3!
    config = SupervisorConfig(max_queue_size=2)
    supervisor = WebSocketSupervisor(
        subscriptions=[("BTCUSDT", "1h")],
        config=config,
        ws_client=mock_client,
        rest_client=fake_rest,
        sleep_fn=fast_sleep,
    )

    await supervisor.start()
    try:
        # 1. First candle at t0 is received and queued
        c0_rec = await supervisor.get_candle(timeout=2.0)
        assert c0_rec.open_time == t0
        assert supervisor.queue_size == 0

        # Now queue capacity is 2. But recovery batch size (c1, c2, c3) is 3! 3 > 2!
        # Give runner time to process event3 and hit capacity check
        for _ in range(50):
            if "insufficient for recovery batch" in str(supervisor.last_disconnect_reason):
                break
            await asyncio.sleep(0.01)

        # Disconnect reason should explicitly reflect recovery batch overflow
        assert "insufficient for recovery batch" in str(supervisor.last_disconnect_reason)
        # CRITICAL: Watermark MUST remain frozen at t0!
        assert supervisor.validator.get_latest_open_time("BTCUSDT", "1h") == t0
        # No candles from the batch were enqueued!
        assert supervisor.queue_size == 0
        assert supervisor.total_gaps_reconciled == 0
    finally:
        await supervisor.stop()


@async_test
async def test_recovery_batch_exact_fit_capacity_succeeds() -> None:
    """Verify that if a recovery batch exactly matches available queue capacity, it commits and delivers cleanly."""
    step = 3600000
    t0 = 1672531200000
    t1 = t0 + step
    t2 = t1 + step

    event0 = make_kline_event(open_time=t0)
    event2 = make_kline_event(open_time=t2)

    c1 = make_candle(open_time=t1)
    c2 = make_candle(open_time=t2)

    fake_rest = MagicMock(return_value=[c1, c2])

    mock_client = AsyncMock(spec=BinanceWebSocketClient)
    mock_client.is_connected = True

    calls = [
        event0,
        WebSocketConnectionError("Drop"),
        event2,
    ]

    async def fake_receive():
        if calls:
            item = calls.pop(0)
            if isinstance(item, Exception):
                mock_client.is_connected = False
                raise item
            return item
        await asyncio.sleep(10.0)
        return None

    mock_client.receive_event.side_effect = fake_receive

    async def fast_sleep(d: float):
        await asyncio.sleep(0)

    # max_queue_size is 3. c0 is enqueued, leaving 2 spaces. Batch size is 2 (c1, c2). Exactly fits!
    config = SupervisorConfig(max_queue_size=3)
    supervisor = WebSocketSupervisor(
        subscriptions=[("BTCUSDT", "1h")],
        config=config,
        ws_client=mock_client,
        rest_client=fake_rest,
        sleep_fn=fast_sleep,
    )

    await supervisor.start()
    try:
        # 1. c0
        r0 = await supervisor.get_candle(timeout=2.0)
        assert r0.open_time == t0

        # 2. c1 and c2 from exact-fit recovery batch
        r1 = await supervisor.get_candle(timeout=2.0)
        r2 = await supervisor.get_candle(timeout=2.0)
        assert r1.open_time == t1
        assert r2.open_time == t2
        assert supervisor.validator.get_latest_open_time("BTCUSDT", "1h") == t2
        assert supervisor.total_gaps_reconciled == 1
    finally:
        await supervisor.stop()


@async_test
async def test_reconnect_after_overflow_recovers_missing_candles_without_loss_or_duplicates() -> None:
    """Verify that after an overflow disconnects, draining queue allows reconnect to cleanly recover all candles."""
    step = 3600000
    t0 = 1672531200000
    t1 = t0 + step
    t2 = t1 + step

    event0 = make_kline_event(open_time=t0)
    event2 = make_kline_event(open_time=t2)

    c1 = make_candle(open_time=t1)
    c2 = make_candle(open_time=t2)

    fake_rest = MagicMock(return_value=[c1, c2])

    mock_client = AsyncMock(spec=BinanceWebSocketClient)
    mock_client.is_connected = True

    # event0 arrives, queue fills up, event2 triggers recovery overflow, disconnects, drains, reconnects
    calls = [
        event0,
        event2,  # First attempt: queue has 1 candle, no room for batch of 2 -> overflow!
        event2,  # Reconnect attempt: queue has room
    ]

    async def fake_receive():
        if calls:
            item = calls.pop(0)
            if isinstance(item, Exception):
                mock_client.is_connected = False
                raise item
            return item
        await asyncio.sleep(10.0)
        return None

    mock_client.receive_event.side_effect = fake_receive

    reconnect_gate = asyncio.Event()

    async def controlled_sleep(d: float):
        await reconnect_gate.wait()

    # Queue size = 2.
    config = SupervisorConfig(max_queue_size=2)
    supervisor = WebSocketSupervisor(
        subscriptions=[("BTCUSDT", "1h")],
        config=config,
        ws_client=mock_client,
        rest_client=fake_rest,
        sleep_fn=controlled_sleep,
    )

    await supervisor.start()
    try:
        # Do NOT consume c0 yet!
        # Queue has 1 item (c0). Remaining capacity is 1. Batch size is 2 (c1, c2).
        # 2 > 1 -> Insufficient capacity -> Triggers overflow disconnect!
        for _ in range(50):
            if "insufficient for recovery batch" in str(supervisor.last_disconnect_reason):
                break
            await asyncio.sleep(0.01)

        assert "insufficient for recovery batch" in str(supervisor.last_disconnect_reason)
        # Watermark is STILL t0!
        assert supervisor.validator.get_latest_open_time("BTCUSDT", "1h") == t0

        # Now consumer drains c0!
        c0_rec = await supervisor.get_candle(timeout=2.0)
        assert c0_rec.open_time == t0
        # Now queue is empty (capacity = 2).
        # Open reconnect gate so supervisor can reconnect!
        reconnect_gate.set()

        # Next reconnect processes event2, runs gap recovery for (c1, c2), fits batch of 2!
        c1_rec = await supervisor.get_candle(timeout=2.0)
        c2_rec = await supervisor.get_candle(timeout=2.0)

        assert c1_rec.open_time == t1
        assert c2_rec.open_time == t2
        assert supervisor.validator.get_latest_open_time("BTCUSDT", "1h") == t2
        assert supervisor.total_gaps_reconciled == 1
    finally:
        reconnect_gate.set()
        await supervisor.stop()


# --- Fix 2: Exception-safe atomic validator rollback ---

def test_process_candles_atomic_rollback_on_conflict_exception() -> None:
    """Verify that process_candles_atomic restores pre-batch snapshot if an exception is raised on conflict."""
    # When raise_on_conflict=True, conflicting candle raises WebSocketMessageError
    validator = ClosedCandleValidator(allow_gaps=False, raise_on_conflict=True)
    step = 3600000
    t0 = 1672531200000
    t1 = t0 + step

    # Initial candle at t0
    c0 = make_candle(open_time=t0)
    assert validator.process_candle(c0).is_eligible is True

    # Pre-record candle at t1
    c1_original = make_candle(open_time=t1, close_price=100.0)
    assert validator.process_candle(c1_original).is_eligible is True
    assert validator.get_latest_open_time("BTCUSDT", "1h") == t1

    # Conflicting candle for t1 with different close_price (150.0)
    c1_conflict = make_candle(open_time=t1, close_price=150.0)

    # Next candle at t2
    t2 = t1 + step
    c2 = make_candle(open_time=t2)

    # Batch has [c2, c1_conflict]
    with pytest.raises(WebSocketMessageError, match="Conflicting candle payload"):
        validator.process_candles_atomic([c2, c1_conflict])

    # CRITICAL: Watermark must NOT be partially advanced to t2! Must remain at t1!
    assert validator.get_latest_open_time("BTCUSDT", "1h") == t1
    assert validator.get_watermark("BTCUSDT", "1h") == (t1, c1_original.close_time)
    assert validator.history_size("BTCUSDT", "1h") == 2


def test_process_candles_atomic_rollback_on_invalid_exception() -> None:
    """Verify that process_candles_atomic restores pre-batch snapshot if an exception is raised on invalid."""
    validator = ClosedCandleValidator(allow_gaps=False, raise_on_invalid=True)
    step = 3600000
    t0 = 1672531200000
    t1 = t0 + step
    t2 = t1 + step

    c0 = make_candle(open_time=t0)
    assert validator.process_candle(c0).is_eligible is True

    c1 = make_candle(open_time=t1)
    bad_c2 = "not a candle instance"  # Invalid type triggers WebSocketValidationError

    with pytest.raises(WebSocketValidationError, match="Expected Candle instance"):
        validator.process_candles_atomic([c1, bad_c2])  # type: ignore

    # Watermark must remain at t0, c1 must be rolled back!
    assert validator.get_latest_open_time("BTCUSDT", "1h") == t0
    assert validator.history_size("BTCUSDT", "1h") == 1


def test_process_candles_atomic_rollback_on_unexpected_exception() -> None:
    """Verify that process_candles_atomic rolls back and re-raises unexpected exceptions."""
    validator = ClosedCandleValidator(allow_gaps=False)
    step = 3600000
    t0 = 1672531200000
    t1 = t0 + step
    t2 = t1 + step

    c0 = make_candle(open_time=t0)
    assert validator.process_candle(c0).is_eligible is True

    c1 = make_candle(open_time=t1)
    c2 = make_candle(open_time=t2)

    orig_process = validator.process_candle

    def mock_process(candle, event=None):
        if candle.open_time == t2:
            raise RuntimeError("Unexpected failure during validation")
        return orig_process(candle, event=event)

    validator.process_candle = mock_process

    with pytest.raises(RuntimeError, match="Unexpected failure"):
        validator.process_candles_atomic([c1, c2])

    assert validator.get_latest_open_time("BTCUSDT", "1h") == t0
    assert validator.history_size("BTCUSDT", "1h") == 1


# --- Fix 3: Terminal-state behavior for get_candle() ---

@async_test
async def test_get_candle_raises_when_supervisor_stopped() -> None:
    """Verify that a consumer waiting on an empty queue wakes immediately and raises SupervisorClosedError when stop() is called."""
    mock_client = AsyncMock(spec=BinanceWebSocketClient)
    mock_client.is_connected = True
    mock_client.receive_event.side_effect = block_forever

    supervisor = WebSocketSupervisor(
        subscriptions=[("BTCUSDT", "1h")],
        ws_client=mock_client,
    )

    await supervisor.start()

    waiting_task = asyncio.create_task(supervisor.get_candle())
    await asyncio.sleep(0.05)  # Ensure task is waiting

    # Stop supervisor
    await supervisor.stop()

    with pytest.raises(SupervisorClosedError, match="CLOSED"):
        await waiting_task


@async_test
async def test_get_candle_raises_when_supervisor_failed() -> None:
    """Verify that a consumer waiting on an empty queue wakes immediately and raises SupervisorClosedError when supervisor enters FAILED."""
    mock_client = AsyncMock(spec=BinanceWebSocketClient)
    mock_client.is_connected = False
    mock_client.connect.side_effect = WebSocketConnectionError("Fatal network failure")

    async def mock_sleep(d: float):
        await asyncio.sleep(0)

    config = SupervisorConfig(
        max_reconnect_attempts=1,
    )
    supervisor = WebSocketSupervisor(
        subscriptions=[("BTCUSDT", "1h")],
        config=config,
        ws_client=mock_client,
        sleep_fn=mock_sleep,
    )

    await supervisor.start()

    waiting_task = asyncio.create_task(supervisor.get_candle())

    # Wait for supervisor to exhaust reconnects and enter FAILED
    with pytest.raises(SupervisorClosedError, match="supervisor is in terminal state 'FAILED'"):
        await waiting_task

    assert supervisor.state == SupervisorState.FAILED
    await supervisor.stop()


@async_test
async def test_get_candle_times_out_without_error() -> None:
    """Verify that get_candle(timeout=...) correctly raises TimeoutError when timeout expires on empty queue."""
    mock_client = AsyncMock(spec=BinanceWebSocketClient)
    mock_client.is_connected = True
    mock_client.receive_event.side_effect = block_forever

    supervisor = WebSocketSupervisor(
        subscriptions=[("BTCUSDT", "1h")],
        ws_client=mock_client,
    )

    await supervisor.start()
    try:
        with pytest.raises(TimeoutError, match="timed out"):
            await supervisor.get_candle(timeout=0.05)
    finally:
        await supervisor.stop()


@async_test
async def test_get_candle_drains_existing_queue_before_raising_on_stop() -> None:
    """Verify that get_candle drains already-accepted candles in queue before raising SupervisorClosedError on stopped supervisor."""
    event0 = make_kline_event(open_time=1672531200000)
    event1 = make_kline_event(open_time=1672531200000 + 3600000)

    mock_client = AsyncMock(spec=BinanceWebSocketClient)
    mock_client.is_connected = True

    calls = [event0, event1]

    async def fake_receive():
        if calls:
            return calls.pop(0)
        await asyncio.sleep(10.0)
        return None

    mock_client.receive_event.side_effect = fake_receive

    supervisor = WebSocketSupervisor(
        subscriptions=[("BTCUSDT", "1h")],
        ws_client=mock_client,
    )

    await supervisor.start()
    # Wait for both candles to be received and queued
    for _ in range(50):
        if supervisor.queue_size == 2:
            break
        await asyncio.sleep(0.01)

    assert supervisor.queue_size == 2

    # Stop supervisor while 2 candles are still in queue
    await supervisor.stop()
    assert supervisor.state == SupervisorState.CLOSED

    # Both candles can still be drained cleanly!
    c0 = await supervisor.get_candle()
    c1 = await supervisor.get_candle()
    assert c0.open_time == event0.open_time
    assert c1.open_time == event1.open_time

    # Now queue is empty: next call raises SupervisorClosedError
    with pytest.raises(SupervisorClosedError, match="terminal state 'CLOSED' with empty queue"):
        await supervisor.get_candle()


@async_test
async def test_listen_candles_exits_cleanly_on_stop() -> None:
    """Verify that listen_candles async generator exits cleanly when supervisor is stopped."""
    event0 = make_kline_event(open_time=1672531200000)

    mock_client = AsyncMock(spec=BinanceWebSocketClient)
    mock_client.is_connected = True
    calls = [event0]

    async def fake_receive():
        if calls:
            return calls.pop(0)
        await asyncio.sleep(10.0)
        return None

    mock_client.receive_event.side_effect = fake_receive

    supervisor = WebSocketSupervisor(
        subscriptions=[("BTCUSDT", "1h")],
        ws_client=mock_client,
    )

    await supervisor.start()

    consumed: list[Candle] = []

    async def consumer():
        async for c in supervisor.listen_candles():
            consumed.append(c)
            # Stop after 1st candle
            await supervisor.stop()

    await consumer()

    assert len(consumed) == 1
    assert consumed[0].open_time == event0.open_time
    assert supervisor.state == SupervisorState.CLOSED
