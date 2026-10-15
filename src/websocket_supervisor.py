"""Binance Spot WebSocket Connection Lifecycle & Reconnect Supervisor (WS-5).

Orchestrates:
1. Connection lifecycle: CONNECTING, CONNECTED, RECONCILING, STREAMING, BACKOFF, CLOSING, CLOSED, FAILED.
2. Bounded exponential backoff with configurable initial/max delay, multiplier, and max retry limits.
3. Pluggable clock and sleep functions for deterministic zero-wait unit testing.
4. Automatic gap reconciliation via WS-4 WebSocketGapRecovery upon stream reconnect.
5. In-memory closed-candle validation and atomic watermark progression via WS-3 ClosedCandleValidator.
6. Heartbeat / ping-pong configuration and receive idle timeout detection.
7. Bounded in-memory candle queuing with safe queue-overflow protection.
8. Graceful cancellation and cleanup without leaving background tasks, threads, or open sockets.
9. Fully isolated from production scanning, SQLite persistence, and Telegram delivery.
"""

from __future__ import annotations

import asyncio
from collections import deque
from collections.abc import AsyncGenerator, Sequence
from dataclasses import dataclass
from enum import Enum
import inspect
import logging
import math
import random
import time
from typing import Any, Awaitable, Callable

from src.candlestick import (
    MAX_CANDLE_LIMIT,
    TIMEFRAME_TO_MS,
    Candle,
    CandlestickClient,
    validate_timeframe,
)
from src.market_data import (
    MarketDataError,
    NetworkError,
    RateLimitError,
    SymbolNotFoundError,
    ValidationError,
    validate_symbol,
)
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
    convert_kline_event_to_candle,
    normalize_subscription,
)
from src.websocket_recovery import (
    GapRecoveryResult,
    GapRecoveryStatus,
    WebSocketGapRecovery,
)

logger = logging.getLogger(__name__)


# ==============================================================================
# Exceptions
# ==============================================================================

class WebSocketSupervisorError(Exception):
    """Base exception for WebSocket lifecycle supervisor operations."""


class SupervisorRunningError(WebSocketSupervisorError):
    """Raised when attempting to start a supervisor that is already active."""


class SupervisorReconnectExhaustedError(WebSocketSupervisorError):
    """Raised when reconnect attempts exceed configured maximum limit."""


class SupervisorQueueOverflowError(WebSocketSupervisorError):
    """Raised when the candle queue is full and overflow policy rejects buffering."""


class SupervisorClosedError(WebSocketSupervisorError):
    """Raised when consuming from an empty queue after supervisor has stopped or failed."""


# ==============================================================================
# Lifecycle States
# ==============================================================================

class SupervisorState(str, Enum):
    """State machine states for WebSocket lifecycle supervisor."""

    INITIALIZED = "INITIALIZED"      # Supervisor created, not yet started
    CONNECTING = "CONNECTING"        # Attempting WebSocket connection
    CONNECTED = "CONNECTED"          # Connected, preparing subscriptions
    RECONCILING = "RECONCILING"      # Reconciling missing closed candles via REST
    STREAMING = "STREAMING"          # Actively receiving and dispatching valid candles
    DISCONNECTED = "DISCONNECTED"    # Disconnected from peer or connection failed
    BACKOFF = "BACKOFF"              # Waiting before reconnect attempt
    CLOSING = "CLOSING"              # Graceful shutdown in progress
    CLOSED = "CLOSED"                # Fully stopped and cleaned up
    FAILED = "FAILED"                # Max reconnect attempts exhausted or fatal error


# ==============================================================================
# Supervisor Configuration
# ==============================================================================

@dataclass(frozen=True)
class SupervisorConfig:
    """Configuration container for WebSocket connection lifecycle supervisor.

    Attributes:
        initial_backoff_seconds: Initial backoff delay on disconnect (seconds).
        max_backoff_seconds: Maximum backoff delay cap (seconds).
        backoff_multiplier: Multiplier factor for exponential backoff progression.
        jitter_ratio: Random jitter factor [0.0, 1.0]. 0.0 disables jitter for deterministic testing.
        max_reconnect_attempts: Maximum consecutive reconnect attempts before FAILED. None for infinite.
        open_timeout_seconds: Timeout for establishing WebSocket connection.
        ping_interval_seconds: Interval between WebSocket ping frames.
        ping_timeout_seconds: Timeout waiting for pong response before timing out.
        close_timeout_seconds: Timeout for graceful WebSocket closure.
        receive_timeout_seconds: Maximum idle seconds between events before reconnecting. None disables.
        max_queue_size: Maximum capacity of the bounded in-memory candle buffer.
        reconcile_on_reconnect: Whether to automatically run REST backfill for missing candles on reconnect.
        allow_gaps: Passed to ClosedCandleValidator (safe default False).
    """

    initial_backoff_seconds: float = 1.0
    max_backoff_seconds: float = 60.0
    backoff_multiplier: float = 2.0
    jitter_ratio: float = 0.0
    max_reconnect_attempts: int | None = 10
    open_timeout_seconds: float = 10.0
    ping_interval_seconds: float = 20.0
    ping_timeout_seconds: float = 20.0
    close_timeout_seconds: float = 10.0
    receive_timeout_seconds: float | None = 60.0
    max_queue_size: int = 1000
    reconcile_on_reconnect: bool = True
    allow_gaps: bool = False

    def __post_init__(self) -> None:
        """Validate configuration constraints."""
        if (
            isinstance(self.initial_backoff_seconds, bool)
            or not isinstance(self.initial_backoff_seconds, (int, float))
            or self.initial_backoff_seconds <= 0
        ):
            raise WebSocketValidationError(
                f"initial_backoff_seconds must be a positive number, got {self.initial_backoff_seconds!r}."
            )

        if (
            isinstance(self.max_backoff_seconds, bool)
            or not isinstance(self.max_backoff_seconds, (int, float))
            or self.max_backoff_seconds < self.initial_backoff_seconds
        ):
            raise WebSocketValidationError(
                f"max_backoff_seconds must be >= initial_backoff_seconds ({self.initial_backoff_seconds}), "
                f"got {self.max_backoff_seconds!r}."
            )

        if (
            isinstance(self.backoff_multiplier, bool)
            or not isinstance(self.backoff_multiplier, (int, float))
            or self.backoff_multiplier < 1.0
        ):
            raise WebSocketValidationError(
                f"backoff_multiplier must be >= 1.0, got {self.backoff_multiplier!r}."
            )

        if (
            isinstance(self.jitter_ratio, bool)
            or not isinstance(self.jitter_ratio, (int, float))
            or not (0.0 <= self.jitter_ratio <= 1.0)
        ):
            raise WebSocketValidationError(
                f"jitter_ratio must be between 0.0 and 1.0, got {self.jitter_ratio!r}."
            )

        if self.max_reconnect_attempts is not None:
            if (
                isinstance(self.max_reconnect_attempts, bool)
                or not isinstance(self.max_reconnect_attempts, int)
                or self.max_reconnect_attempts <= 0
            ):
                raise WebSocketValidationError(
                    f"max_reconnect_attempts must be a positive integer or None, got {self.max_reconnect_attempts!r}."
                )

        if (
            isinstance(self.max_queue_size, bool)
            or not isinstance(self.max_queue_size, int)
            or self.max_queue_size <= 0
        ):
            raise WebSocketValidationError(
                f"max_queue_size must be a positive integer, got {self.max_queue_size!r}."
            )

        if self.receive_timeout_seconds is not None:
            if (
                isinstance(self.receive_timeout_seconds, bool)
                or not isinstance(self.receive_timeout_seconds, (int, float))
                or self.receive_timeout_seconds <= 0
            ):
                raise WebSocketValidationError(
                    f"receive_timeout_seconds must be positive number or None, got {self.receive_timeout_seconds!r}."
                )


# ==============================================================================
# WebSocket Supervisor Component
# ==============================================================================

class WebSocketSupervisor:
    """Manages the full connection, backoff, reconnection, and gap recovery lifecycle.

    Key Invariants:
    - Zero Persistence: In-memory state only. Does NOT write to SQLite or state files.
    - Public Market Data Only: Zero API keys, credentials, or private exchange endpoints.
    - Safe Recovery: Gaps detected on reconnect block subsequent candles until historical
      candles are backfilled via REST and sequentially reconciled.
    - Idempotent Reconnection: Repeated disconnects/reconnects never emit duplicate candles.
    - Bounded Resources: In-memory queue sizes, reconnect limits, and backoff delays are capped.
    - Testable: Injected sleep and clock functions allow zero-wait deterministic unit testing.
    """

    def __init__(
        self,
        subscriptions: Sequence[StreamSubscription | tuple[str, str]],
        *,
        config: SupervisorConfig | None = None,
        ws_client: BinanceWebSocketClient | None = None,
        validator: ClosedCandleValidator | None = None,
        gap_recovery: WebSocketGapRecovery | None = None,
        rest_client: Any | None = None,
        sleep_fn: Callable[[float], Awaitable[None]] = asyncio.sleep,
        time_fn: Callable[[], float] = time.monotonic,
        on_event: Callable[[WebSocketKlineEvent], Any] | None = None,
    ) -> None:
        """Initialize WebSocketSupervisor with subscriptions and optional injected dependencies.

        Args:
            subscriptions: Sequence of (symbol, interval) subscriptions to supervise.
            config: Optional SupervisorConfig. Defaults to standard bounded configuration.
            ws_client: Optional BinanceWebSocketClient instance or mock.
            validator: Optional ClosedCandleValidator instance.
            gap_recovery: Optional WebSocketGapRecovery instance.
            rest_client: Optional REST client or mock (used by gap recovery).
            sleep_fn: Injected async sleep function (defaults to asyncio.sleep).
            time_fn: Injected monotonic clock (defaults to time.monotonic).

        Raises:
            WebSocketValidationError: If subscriptions sequence is empty or invalid.
        """
        if not subscriptions:
            raise WebSocketValidationError("WebSocketSupervisor requires at least one subscription.")

        self._norm_subscriptions = [normalize_subscription(s) for s in subscriptions]
        self._config = config or SupervisorConfig()

        # Dependencies
        self._sleep_fn = sleep_fn
        self._time_fn = time_fn

        self._client = ws_client or BinanceWebSocketClient(
            subscriptions=self._norm_subscriptions,
            config=WebSocketConfig(
                open_timeout_seconds=self._config.open_timeout_seconds,
                ping_interval_seconds=self._config.ping_interval_seconds,
                ping_timeout_seconds=self._config.ping_timeout_seconds,
                close_timeout_seconds=self._config.close_timeout_seconds,
            ),
        )

        self._validator = validator or ClosedCandleValidator(
            allowed_subscriptions=self._norm_subscriptions,
            allow_gaps=self._config.allow_gaps,
        )

        self._gap_recovery = gap_recovery or WebSocketGapRecovery(
            rest_client=rest_client,
            validator=self._validator,
        )

        # State machine
        self._state = SupervisorState.INITIALIZED
        self._is_running = False
        self._shutdown_event = asyncio.Event()
        self._terminal_event = asyncio.Event()
        self._runner_task: asyncio.Task[None] | None = None

        # Bounded candle delivery queue & staging buffer
        self._candle_queue: asyncio.Queue[Candle] = asyncio.Queue(
            maxsize=self._config.max_queue_size
        )
        self._pending_delivery: deque[Candle] = deque()

        # Stream recovery tracking: stream_key -> bool (True if stream requires reconciliation)
        self._stream_needs_reconciliation: dict[tuple[str, str], bool] = {
            (s.symbol, s.interval): False for s in self._norm_subscriptions
        }

        # Metrics & diagnostics
        self._reconnect_attempts = 0
        self._total_reconnects = 0
        self._total_candles_emitted = 0
        self._total_gaps_reconciled = 0
        self._last_disconnect_reason: str | None = None
        self._last_disconnect_time: float | None = None
        self._last_event_time: float | None = None
        self._total_frames_received = 0
        self._total_events_received = 0
        self._forming_candles_received = 0
        self._closed_candles_received = 0
        self._on_event: Callable[[WebSocketKlineEvent], Any] | None = on_event

    # --------------------------------------------------------------------------
    # Properties
    # --------------------------------------------------------------------------

    @property
    def state(self) -> SupervisorState:
        """Current lifecycle state."""
        return self._state

    @property
    def config(self) -> SupervisorConfig:
        """Configured supervisor settings."""
        return self._config

    @property
    def is_running(self) -> bool:
        """True if supervisor background runner is active."""
        return self._is_running

    @property
    def reconnect_attempts(self) -> int:
        """Consecutive reconnect attempts in the current backoff sequence."""
        return self._reconnect_attempts

    @property
    def total_reconnects(self) -> int:
        """Cumulative count of successful reconnections."""
        return self._total_reconnects

    @property
    def total_candles_emitted(self) -> int:
        """Total eligible candles queued for consumption."""
        return self._total_candles_emitted

    @property
    def total_frames_received(self) -> int:
        """Total raw frames received while streaming."""
        return self._total_frames_received

    @property
    def total_events_received(self) -> int:
        """Total valid parsed kline events received while streaming."""
        return self._total_events_received

    @property
    def forming_candles_received(self) -> int:
        """Total forming kline updates received (is_closed=False)."""
        return self._forming_candles_received

    @property
    def closed_candles_received(self) -> int:
        """Total finalized closed kline events received (is_closed=True)."""
        return self._closed_candles_received

    @property
    def total_gaps_reconciled(self) -> int:
        """Total gap recovery operations successfully completed."""
        return self._total_gaps_reconciled

    @property
    def last_disconnect_reason(self) -> str | None:
        """Diagnostic string describing the most recent disconnection."""
        return self._last_disconnect_reason

    @property
    def is_healthy(self) -> bool:
        """True if supervisor is currently in CONNECTED, RECONCILING, or STREAMING state."""
        return self._state in (
            SupervisorState.CONNECTED,
            SupervisorState.RECONCILING,
            SupervisorState.STREAMING,
        )

    @property
    def queue_size(self) -> int:
        """Current number of candles buffered in memory."""
        return self._candle_queue.qsize()

    @property
    def pending_delivery_count(self) -> int:
        """Number of validated candles staged in pending delivery buffer."""
        return len(self._pending_delivery)

    @property
    def validator(self) -> ClosedCandleValidator:
        """Attached ClosedCandleValidator instance."""
        return self._validator

    @property
    def gap_recovery(self) -> WebSocketGapRecovery:
        """Attached WebSocketGapRecovery component."""
        return self._gap_recovery

    # --------------------------------------------------------------------------
    # Backoff Arithmetic
    # --------------------------------------------------------------------------

    def calculate_backoff_delay(self, attempt: int) -> float:
        """Calculate the backoff delay in seconds for a given attempt index.

        Formula:
            delay = min(initial_backoff * (multiplier ** (attempt - 1)), max_backoff)
            If jitter_ratio > 0, adds random jitter.

        Args:
            attempt: 1-indexed attempt number (attempt >= 1).

        Returns:
            Calculated delay in seconds.
        """
        attempt_idx = max(1, attempt) - 1
        base_delay = self._config.initial_backoff_seconds * (
            self._config.backoff_multiplier ** attempt_idx
        )
        capped_delay = min(base_delay, self._config.max_backoff_seconds)

        if self._config.jitter_ratio > 0.0:
            jitter_range = capped_delay * self._config.jitter_ratio
            # Uniform random offset within [-jitter_range/2, +jitter_range/2]
            offset = random.uniform(-jitter_range / 2.0, jitter_range / 2.0)
            return max(0.01, capped_delay + offset)

        return capped_delay

    # --------------------------------------------------------------------------
    # Lifecycle Control
    # --------------------------------------------------------------------------

    def _flush_pending_delivery(self) -> None:
        """Deliver pending candles into queue using non-blocking put_nowait."""
        while self._pending_delivery:
            if self._candle_queue.full():
                c = self._pending_delivery[0]
                stream_key = (c.symbol, c.timeframe)
                self._stream_needs_reconciliation[stream_key] = True
                raise SupervisorQueueOverflowError(
                    f"Candle queue full ({self._config.max_queue_size} items) while flushing pending delivery. "
                    f"{len(self._pending_delivery)} candles remain pending for {stream_key}."
                )
            candle = self._pending_delivery.popleft()
            self._candle_queue.put_nowait(candle)
            self._total_candles_emitted += 1

    async def start(self) -> None:
        """Start the supervisor background connection runner.

        Raises:
            SupervisorRunningError: If supervisor is already running.
        """
        if self._is_running:
            raise SupervisorRunningError("WebSocketSupervisor is already running.")

        self._is_running = True
        self._shutdown_event.clear()
        self._terminal_event.clear()
        self._runner_task = asyncio.create_task(self._run_loop(), name="WebSocketSupervisor-runner")
        # Yield control to allow the runner task to initialize state
        await asyncio.sleep(0)
        logger.info("WebSocketSupervisor started.")

    async def stop(self) -> None:
        """Gracefully stop the supervisor, close connections, and await runner termination."""
        if not self._is_running and self._state in (SupervisorState.CLOSED, SupervisorState.INITIALIZED):
            self._terminal_event.set()
            return

        logger.info("Stopping WebSocketSupervisor...")
        self._state = SupervisorState.CLOSING
        self._is_running = False
        self._shutdown_event.set()
        self._terminal_event.set()

        # Cancel runner task if running
        if self._runner_task is not None and not self._runner_task.done():
            self._runner_task.cancel()
            try:
                await self._runner_task
            except (asyncio.CancelledError, Exception) as exc:
                logger.debug("Runner task cancelled during stop: %s", exc)

        # Close client connection
        try:
            await self._client.close()
        except Exception as exc:
            logger.warning("Error closing WebSocket client during supervisor stop: %s", exc)

        self._state = SupervisorState.CLOSED
        self._terminal_event.set()
        logger.info("WebSocketSupervisor stopped cleanly.")

    async def __aenter__(self) -> WebSocketSupervisor:
        """Enter async context manager and start supervisor."""
        await self.start()
        return self

    async def __aexit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        """Exit async context manager and ensure graceful cleanup."""
        await self.stop()

    # --------------------------------------------------------------------------
    # Candle Consumption API
    # --------------------------------------------------------------------------

    async def get_candle(self, timeout: float | None = None) -> Candle:
        """Retrieve the next validated canonical candle from the in-memory queue.

        Args:
            timeout: Optional seconds to wait before raising TimeoutError.

        Returns:
            Canonical validated Candle instance.

        Raises:
            TimeoutError: If timeout expires before a candle is available.
            SupervisorClosedError: If supervisor is stopped or failed and queue is empty.
            asyncio.CancelledError: If task is cancelled.
        """
        # 1. Deliver any already-buffered candle immediately
        try:
            return self._candle_queue.get_nowait()
        except asyncio.QueueEmpty:
            pass

        # 2. If already terminated and queue is empty, raise immediately
        if not self._is_running or self._state in (SupervisorState.CLOSED, SupervisorState.FAILED):
            raise SupervisorClosedError(
                f"Cannot get candle: supervisor is in terminal state '{self._state.value}' with empty queue."
            )

        # 3. Wait for next candle or supervisor termination
        get_task = asyncio.ensure_future(self._candle_queue.get())
        term_task = asyncio.ensure_future(self._terminal_event.wait())

        try:
            done, _ = await asyncio.wait(
                [get_task, term_task],
                timeout=timeout,
                return_when=asyncio.FIRST_COMPLETED,
            )

            if not done:
                get_task.cancel()
                term_task.cancel()
                raise TimeoutError("get_candle() timed out waiting for candle.")

            term_task.cancel()

            if get_task in done:
                return get_task.result()

            # Terminal event fired while waiting
            get_task.cancel()
            try:
                return self._candle_queue.get_nowait()
            except asyncio.QueueEmpty:
                raise SupervisorClosedError(
                    f"Supervisor terminated with state '{self._state.value}' while waiting for candle."
                )
        except asyncio.CancelledError:
            get_task.cancel()
            term_task.cancel()
            raise

    async def listen_candles(self) -> AsyncGenerator[Candle, None]:
        """Async generator yielding canonical candles as they become eligible."""
        while self._is_running or not self._candle_queue.empty() or self._pending_delivery:
            try:
                # Use a small timeout so generator checks _is_running periodically
                candle = await self.get_candle(timeout=0.5)
                yield candle
            except (asyncio.TimeoutError, TimeoutError):
                continue
            except (SupervisorClosedError, asyncio.CancelledError):
                break

    # --------------------------------------------------------------------------
    # Internal Connection & Event Loop
    # --------------------------------------------------------------------------

    async def _run_loop(self) -> None:
        """Primary supervisor reconnection and streaming loop."""
        try:
            while self._is_running and not self._shutdown_event.is_set():
                try:
                    # 1. Connect
                    self._state = SupervisorState.CONNECTING
                    logger.info("Supervisor attempting connection to WebSocket...")
                    await self._client.connect()
                    self._state = SupervisorState.CONNECTED
                    logger.info("Supervisor connected successfully.")

                    # 2. Mark streams as requiring reconciliation if recovering from a disconnect
                    if self._total_reconnects > 0 or self._reconnect_attempts > 0:
                        for s in self._norm_subscriptions:
                            self._stream_needs_reconciliation[(s.symbol, s.interval)] = True

                    # Reset consecutive reconnect attempts counter on successful connect
                    self._reconnect_attempts = 0

                    # 3. Enter event consumption loop
                    self._state = SupervisorState.STREAMING
                    await self._consume_events()

                except (asyncio.CancelledError, KeyboardInterrupt):
                    logger.info("Supervisor run loop cancelled.")
                    break

                except Exception as exc:
                    self._last_disconnect_reason = str(exc)
                    self._last_disconnect_time = self._time_fn()
                    self._state = SupervisorState.DISCONNECTED
                    logger.warning("WebSocket disconnected: %s", exc)

                    # Ensure client connection is closed
                    try:
                        await self._client.close()
                    except Exception:
                        pass

                    if not self._is_running or self._shutdown_event.is_set():
                        break

                    # Handle backoff and retry policy
                    self._reconnect_attempts += 1
                    if (
                        self._config.max_reconnect_attempts is not None
                        and self._reconnect_attempts > self._config.max_reconnect_attempts
                    ):
                        self._state = SupervisorState.FAILED
                        self._is_running = False
                        self._terminal_event.set()
                        logger.error(
                            "Max reconnect attempts (%d) exhausted. Supervisor failing.",
                            self._config.max_reconnect_attempts,
                        )
                        break

                    # Backoff delay
                    backoff_delay = self.calculate_backoff_delay(self._reconnect_attempts)
                    self._state = SupervisorState.BACKOFF
                    logger.info(
                        "Backoff attempt %d: waiting %.2f seconds before reconnect...",
                        self._reconnect_attempts,
                        backoff_delay,
                    )

                    try:
                        await self._sleep_fn(backoff_delay)
                    except asyncio.CancelledError:
                        break

                    self._total_reconnects += 1
        finally:
            if not self._is_running or self._state in (SupervisorState.FAILED, SupervisorState.CLOSED):
                self._terminal_event.set()

    async def _consume_events(self) -> None:
        """Receive incoming WebSocket events, evaluate eligibility, and handle gaps."""
        while self._is_running and not self._shutdown_event.is_set():
            # Receive with optional idle timeout
            event: WebSocketKlineEvent | None
            try:
                if self._config.receive_timeout_seconds is not None:
                    event = await asyncio.wait_for(
                        self._client.receive_event(),
                        timeout=self._config.receive_timeout_seconds,
                    )
                else:
                    event = await self._client.receive_event()
            except (asyncio.TimeoutError, TimeoutError) as exc:
                raise WebSocketConnectionError(
                    f"Receive idle timeout exceeded ({self._config.receive_timeout_seconds}s). Reconnecting."
                ) from exc

            self._last_event_time = self._time_fn()
            self._total_frames_received += 1

            if event is None:
                # Non-kline message or control ACK
                continue

            self._total_events_received += 1
            if event.is_closed:
                self._closed_candles_received += 1
            else:
                self._forming_candles_received += 1

            # Dispatch event to registered observer/manager hook before closed-candle filtering
            if self._on_event is not None:
                try:
                    res = self._on_event(event)
                    if inspect.isawaitable(res):
                        await res
                except Exception as cb_err:
                    logger.debug("Error in supervisor on_event callback: %s", cb_err)

            stream_key = (event.symbol, event.interval)

            # Skip forming candles
            if not event.is_closed:
                continue

            # Convert to canonical Candle
            candle = convert_kline_event_to_candle(event)
            if candle is None:
                continue

            await self._process_stream_candle(stream_key, candle, event)

    async def _process_stream_candle(
        self,
        stream_key: tuple[str, str],
        candle: Candle,
        event: WebSocketKlineEvent,
    ) -> None:
        """Process an incoming closed candle, executing gap recovery if necessary."""
        # 1. Flush any pending delivery from prior interruptions first
        self._flush_pending_delivery()

        symbol, interval = stream_key
        watermark = self._validator.get_latest_open_time(symbol, interval)

        # 2. Initial connection policy:
        # If no prior in-memory watermark exists, this candle seeds the watermark.
        if watermark is None:
            if self._candle_queue.full():
                self._stream_needs_reconciliation[stream_key] = True
                raise SupervisorQueueOverflowError(
                    f"Candle queue full ({self._config.max_queue_size} items) on initial connection. "
                    f"Cannot buffer candle at {candle.open_time} for {symbol} {interval}."
                )
            val_res = self._validator.process_candle(candle, event=event)
            if val_res.is_eligible:
                self._candle_queue.put_nowait(candle)
                self._total_candles_emitted += 1
                self._stream_needs_reconciliation[stream_key] = False
            return

        step_ms = TIMEFRAME_TO_MS.get(interval)
        if step_ms is None:
            # Unsupported timeframe arithmetic
            return

        expected_open_time = watermark + step_ms

        # 3. Check for gap
        if candle.open_time > expected_open_time and self._config.reconcile_on_reconnect:
            self._state = SupervisorState.RECONCILING
            logger.info(
                "Gap detected for %s %s: expected open %d, received %d. Initiating REST backfill...",
                symbol,
                interval,
                expected_open_time,
                candle.open_time,
            )

            # Recover missing candles via REST without modifying validator yet
            rec_res = self._gap_recovery.recover_gap(
                symbol=symbol,
                interval=interval,
                expected_open_time=expected_open_time,
                later_candle=candle,
                apply_to_validator=False,
            )

            if not rec_res.is_success:
                logger.warning(
                    "Gap recovery failed for %s %s (%s): %s. Stream remains blocked.",
                    symbol,
                    interval,
                    rec_res.status.value,
                    rec_res.reason,
                )
                # Keep stream marked as requiring reconciliation, do not release later candle
                self._stream_needs_reconciliation[stream_key] = True
                self._state = SupervisorState.STREAMING
                return

            batch = rec_res.reconciled_candles
            batch_len = len(batch)

            # CRITICAL ATOMIC CAPACITY ENFORCEMENT:
            # Verify queue can fit the ENTIRE recovery batch before advancing validator watermark!
            available_capacity = self._config.max_queue_size - (
                self._candle_queue.qsize() + len(self._pending_delivery)
            )
            if available_capacity < batch_len:
                self._stream_needs_reconciliation[stream_key] = True
                self._state = SupervisorState.STREAMING
                logger.error(
                    "Candle queue capacity (%d) insufficient for recovery batch of %d candles "
                    "(current queue: %d, pending: %d). Preserving watermark and triggering overflow.",
                    self._config.max_queue_size,
                    batch_len,
                    self._candle_queue.qsize(),
                    len(self._pending_delivery),
                )
                raise SupervisorQueueOverflowError(
                    f"Candle queue capacity ({self._config.max_queue_size}) insufficient for recovery batch of "
                    f"{batch_len} candles (available: {available_capacity}). Watermark preserved at {watermark}."
                )

            # Capacity guaranteed: atomically commit batch to ClosedCandleValidator
            success, val_results = self._validator.process_candles_atomic(batch)
            if not success:
                failed_res = next(
                    (r for r in val_results if not r.is_eligible and not r.is_duplicate),
                    val_results[-1] if val_results else None,
                )
                failed_reason = failed_res.reason if failed_res else "Batch validation rejected."
                logger.warning(
                    "Batch validation failed for %s %s: %s. Watermark rolled back.",
                    symbol,
                    interval,
                    failed_reason,
                )
                self._stream_needs_reconciliation[stream_key] = True
                self._state = SupervisorState.STREAMING
                return

            logger.info(
                "Gap successfully reconciled for %s %s: %d missing candles recovered.",
                symbol,
                interval,
                rec_res.missing_count,
            )
            self._total_gaps_reconciled += 1
            self._stream_needs_reconciliation[stream_key] = False
            self._state = SupervisorState.STREAMING

            # Atomically stage into pending delivery and flush to queue
            self._pending_delivery.extend(batch)
            self._flush_pending_delivery()
            return

        # 4. Consecutive or duplicate candle: check capacity BEFORE validator mutation
        if self._candle_queue.full():
            self._stream_needs_reconciliation[stream_key] = True
            logger.error(
                "Candle queue full (maxsize=%d) for %s %s. Stream marked for reconciliation.",
                self._config.max_queue_size,
                candle.symbol,
                candle.timeframe,
            )
            raise SupervisorQueueOverflowError(
                f"Candle queue full ({self._config.max_queue_size} items). "
                f"Cannot buffer candle at {candle.open_time} for {candle.symbol} {candle.timeframe}."
            )

        val_res = self._validator.process_candle(candle, event=event)
        if val_res.is_eligible:
            self._candle_queue.put_nowait(candle)
            self._total_candles_emitted += 1

    async def _enqueue_candle(self, candle: Candle) -> None:
        """Enqueue candle into bounded in-memory buffer with safe overflow handling."""
        self._pending_delivery.append(candle)
        self._flush_pending_delivery()
