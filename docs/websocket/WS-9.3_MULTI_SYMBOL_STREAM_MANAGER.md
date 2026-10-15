# WS-9.3 — Multi-Symbol Combined Stream Manager and Subscription Lifecycle

## 1. Overview and Executive Summary

Milestone **WS-9.3** implements the multi-symbol combined stream manager and subscription lifecycle orchestrator ([`src/websocket_stream_manager.py`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/websocket_stream_manager.py)).

Building on the foundation established in WS-9.2 ([`src/unified_market_data.py`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/unified_market_data.py)) and WS-5 ([`src/websocket_supervisor.py`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/websocket_supervisor.py)), this component coordinates multi-symbol and multi-timeframe WebSocket kline subscriptions over Binance Spot public WebSocket combined streams (`/stream?streams=...`).

### Core Guarantees & Architectural Invariants
- **Isolated Component Boundary**: The manager operates strictly in isolation. Production scanner modules ([`src/scanner.py`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/scanner.py), [`src/scanner_runner.py`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/scanner_runner.py)) remain untouched.
- **REST_ONLY Default Preserved**: Constructing the manager starts zero sockets, threads, or background tasks. Live streaming only occurs upon explicit `start()`.
- **Thread Safety with Zero Lock Contention**: All subscription state mutations are protected by `threading.RLock()`. All network I/O (WebSocket subscribe/unsubscribe frames) executes strictly **outside** any lock frame.
- **Strict Closed-Candle Boundary**: Only validated closed candles (`is_closed=True`) are dispatched to consumers or auto-fed into the in-memory [`BoundedCandleBuffer`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/unified_market_data.py#L190).
- **Prompt, Clean Consumer Shutdown**: Consumers blocked on `get_candle(timeout=None)` are immediately unblocked when `stop()` is called, exiting cleanly without task leakage or unhandled exceptions.
- **Deterministic Pre-Startup Subscription State**: Subscriptions added before `start()` remain `PENDING`, transitioning to `ACTIVE` only upon startup.
- **Fail-Closed Envelope Verification**: Incoming kline events with contradictory stream names or un-subscribed identities are rejected immediately.
- **Bounded Resources**: Subscriptions are capped by `max_subscriptions`, and internal candle delivery queues are bounded by `max_queue_size`.

---

## 2. Implemented Architecture & Source Manifest

| Subsystem | Symbol | Type | Source Location | Description |
| :--- | :--- | :--- | :--- | :--- |
| **Manager** | `MultiSymbolStreamManager` | Class | [`src/websocket_stream_manager.py:L205`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/websocket_stream_manager.py#L205) | Primary orchestrator managing multi-symbol combined streams and subscription lifecycle. |
| **Config** | `StreamManagerConfig` | Dataclass | [`src/websocket_stream_manager.py:L172`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/websocket_stream_manager.py#L172) | Immutable configuration (`max_subscriptions`, `max_queue_size`, `auto_feed_buffer`, etc.). |
| **Diagnostics** | `StreamSubscriptionInfo` | Dataclass | [`src/websocket_stream_manager.py:L132`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/websocket_stream_manager.py#L132) | Per-stream diagnostic container tracking state, timestamps, event counts, and candle counts. |
| **Manager State** | `StreamManagerState` | Enum | [`src/websocket_stream_manager.py:L75`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/websocket_stream_manager.py#L75) | States: `STOPPED`, `STARTING`, `RUNNING`, `RECONNECTING`, `DEGRADED`, `STOPPING`. |
| **Sub State** | `SubscriptionState` | Enum | [`src/websocket_stream_manager.py:L86`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/websocket_stream_manager.py#L86) | States: `INACTIVE`, `PENDING`, `ACTIVE`, `FAILED`. |
| **Exceptions** | `StreamManagerError` | Base Exception | [`src/websocket_stream_manager.py:L99`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/websocket_stream_manager.py#L99) | Base exception inheriting from `WebSocketSupervisorError`. |
| **Exceptions** | `DuplicateSubscriptionError` | Exception | [`src/websocket_stream_manager.py:L107`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/websocket_stream_manager.py#L107) | Raised on duplicate subscription requests. |
| **Exceptions** | `SubscriptionNotFoundError` | Exception | [`src/websocket_stream_manager.py:L111`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/websocket_stream_manager.py#L111) | Raised when unsubscribing from a stream that is not tracked. |
| **Exceptions** | `SubscriptionLimitError` | Exception | [`src/websocket_stream_manager.py:L115`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/websocket_stream_manager.py#L115) | Raised when subscription count exceeds `max_subscriptions`. |
| **Exceptions** | `AmbiguousEventError` | Exception | [`src/websocket_stream_manager.py:L119`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/websocket_stream_manager.py#L119) | Raised when event envelope metadata conflicts with payload identity. |
| **Exceptions** | `StreamManagerClosedError` | Exception | [`src/websocket_stream_manager.py:L123`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/websocket_stream_manager.py#L123) | Raised when attempting operations on a stopped or terminated manager. |

---

## 3. Subscription Lifecycle & State Machine

Each tracked stream transition follows a well-defined state lifecycle:

```mermaid
stateDiagram-v2
    [*] --> PENDING: Initial config or subscribe() while STOPPED
    [*] --> ACTIVE: subscribe() while RUNNING (dispatch succeeded)
    PENDING --> ACTIVE: manager.start() executed
    ACTIVE --> INACTIVE: manager.stop() executed
    ACTIVE --> [*]: unsubscribe()
    PENDING --> [*]: unsubscribe()
    ACTIVE --> FAILED: Transport dispatch failure
```

### 3.1 Pre-Startup vs. Post-Startup Subscription Behavior
1. **Registered While Stopped**:
   - Subscriptions provided in `initial_subscriptions` or added via `await manager.subscribe(...)` prior to `start()` are stored with `state = SubscriptionState.PENDING`.
   - `manager.active_subscription_count` remains `0`.
   - No WebSocket connection or JSON payload is sent over the network.
2. **Transition Upon `start()`**:
   - Calling `await manager.start()` initializes the underlying transport and transitions all `PENDING` subscriptions to `SubscriptionState.ACTIVE`.
   - `subscribed_at` is timestamped with monotonic time.
   - `manager.active_subscription_count` reflects the newly active subscriptions.
3. **Dynamic Subscription While Running**:
   - If `subscribe()` is called while `manager.is_running is True`:
     1. Validations occur under `_lock` (checking for duplicates and capacity limits).
     2. Wire dispatch is executed **outside** `_lock` via `await client.subscribe(...)`.
     3. Upon successful dispatch, state transitions directly to `SubscriptionState.ACTIVE`.
     4. If dispatch fails, state transitions to `SubscriptionState.FAILED` with `error_message` captured.

### 3.2 Duplicate Rejection and Subscription Bounds
- Subscriptions are indexed by `(symbol, interval)` normalized tuples.
- Any attempt to subscribe to a symbol/interval pair that is already `ACTIVE` or `PENDING` raises [`DuplicateSubscriptionError`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/websocket_stream_manager.py#L107).
- If the current subscription count plus new request count exceeds `config.max_subscriptions`, [`SubscriptionLimitError`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/websocket_stream_manager.py#L115) is raised before modifying state.

---

## 4. Combined-Stream Routing & Envelope Verification

Binance Spot public WebSocket multiplexes events across combined streams using the envelope format:
```json
{"stream": "btcusdt@kline_1h", "data": {"e": "kline", "s": "BTCUSDT", "k": {"i": "1h", "x": true, ...}}}
```

### Defensive Envelope Verification
The manager validates incoming events through `validate_incoming_event(event)`:
1. **Type Assertion**: Event must be an instance of [`WebSocketKlineEvent`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/websocket_client.py#L130).
2. **Envelope Match**: If `event.stream_name` is present, it must exactly equal `{event.symbol.lower()}@kline_{event.interval}`. Any discrepancy raises [`AmbiguousEventError`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/websocket_stream_manager.py#L119).
3. **Subscription Membership**: The event's `(symbol, interval)` must correspond to a tracked subscription in `ACTIVE` or `PENDING` state. Unsolicited events raise [`AmbiguousEventError`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/websocket_stream_manager.py#L119).
4. **Diagnostics Accounting**: Validated events increment `events_received` and update `last_event_time` on the corresponding [`StreamSubscriptionInfo`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/websocket_stream_manager.py#L132).

---

## 5. Candle Dispatch, Buffer Ingestion & Queue Bounds

When the supervisor emits an eligible closed candle, the manager's background dispatch loop processes it through a strict 4-stage pipeline:

```mermaid
flowchart LR
    SUP[Supervisor get_candle] --> LOOP[_dispatch_loop]
    LOOP --> DIAG[1. Diagnostics Update]
    DIAG --> BUF[2. Auto-feed BoundedCandleBuffer]
    BUF --> QUEUE[3. Bounded Candle Queue]
    QUEUE --> LISTENER[4. Dispatch to Listeners]
```

1. **Diagnostics Accounting**: Updates `closed_candles_emitted` and `last_candle_open_time` for the stream.
2. **Buffer Auto-Feeding**: If configured with a [`BoundedCandleBuffer`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/unified_market_data.py#L190), invokes `buffer.add_candle(candle)` to maintain warm history in memory.
3. **Bounded FIFO Queue**: Buffers the candle into `_candle_queue`. If the queue reaches `max_queue_size`, the oldest candle is dropped via `get_nowait()` to make space for the freshest candle, preventing memory exhaustion under consumer lag.
4. **Listener Invocation**: Dispatches the candle to all registered callbacks (`add_listener`). Both synchronous and awaitable callbacks are supported.

---

## 6. Shutdown Semantics & Blocked Consumer Wakeup

### 6.1 The Blocked Consumer Race Problem
In asynchronous event loops, a consumer awaiting `get_candle(timeout=None)` on an empty queue can hang indefinitely if `stop()` only cancels the dispatch task without signaling the queue reader.

### 6.2 Proven Shutdown-Wakeup Pattern
To ensure prompt, deterministic shutdown, `MultiSymbolStreamManager.get_candle()` reuses the shutdown-wakeup architecture from `WebSocketSupervisor.get_candle()`:

```python
# 1. Deliver already-buffered candle immediately
try:
    return self._candle_queue.get_nowait()
except asyncio.QueueEmpty:
    pass

# 2. Check terminal state
if not self._is_running or self._shutdown_event.is_set() or self._terminal_event.is_set():
    raise StreamManagerClosedError("Cannot get candle: MultiSymbolStreamManager is stopped with empty queue.")

# 3. Race queue read against shutdown event
get_task = asyncio.ensure_future(self._candle_queue.get())
term_task = asyncio.ensure_future(self._terminal_event.wait())

try:
    done, _ = await asyncio.wait(
        [get_task, term_task],
        timeout=timeout,
        return_when=asyncio.FIRST_COMPLETED,
    )
    ...
```

### 6.3 Cleanup & Determinism Invariants
- **Helper Task Cancellation & Awaiting**: Whichever helper task loses the race is cancelled and explicitly awaited inside `try ... except (asyncio.CancelledError, Exception): pass`. This guarantees zero leaked background tasks or unhandled task exceptions.
- **Simultaneous Queue Delivery & Shutdown**: If `term_task` fires, the method performs a final `_candle_queue.get_nowait()` check before raising `StreamManagerClosedError`. If a candle arrived simultaneously with shutdown, it is delivered deterministically.
- **Idempotence**: Calling `stop()` repeatedly is completely safe and sets `_terminal_event`, ensuring all blocked consumers wake and exit cleanly.

---

## 7. Reconnect & Gap Recovery Boundaries

MultiSymbolStreamManager delegates raw connection lifecycle, backoff, and REST gap recovery to [`WebSocketSupervisor`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/websocket_supervisor.py) and [`WebSocketGapRecovery`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/websocket_recovery.py):
- **Subscription Synchronization**: When subscriptions are added or removed, `_sync_supervisor_subscriptions()` updates `supervisor._norm_subscriptions`, `supervisor._stream_needs_reconciliation`, and `validator._allowed_subscriptions`.
- **State Reflection**: `manager.state` reflects underlying transport health:
  - If the supervisor is in backoff or reconnecting: `StreamManagerState.RECONNECTING`.
  - If any stream is undergoing REST reconciliation: `StreamManagerState.DEGRADED`.
  - If streaming normally: `StreamManagerState.RUNNING`.
- **Intended Subscriptions Preserved**: Subscriptions remain tracked across reconnects, ensuring that reconnection loops automatically restore all active subscriptions.

---

## 8. Known Limitations & Boundaries

1. **Integration Boundary**: WS-9.3 is a standalone market data streaming component. It does NOT wire into [`Scanner`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/scanner.py) or [`ScannerRunner`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/scanner_runner.py). Production scanning continues using the validated REST-only pipeline.
2. **Zero Persistence**: Subscription configurations, event metrics, and queue contents reside purely in volatile memory. No SQLite tables or configuration files are modified.
3. **Binance Combined Stream Limit**: Binance Spot public WebSocket permits a maximum of 1,024 multiplexed streams per connection. The default `max_subscriptions=100` provides generous capacity while remaining well below exchange limits.

---

## 9. Verification & Quality Gate Results

### Focused Test Suite: `tests/test_websocket_stream_manager.py`
Command: `.\.venv\Scripts\pytest.exe -v -o faulthandler_timeout=15 tests\test_websocket_stream_manager.py`

| # | Test Name | Status | Duration | Focus Area |
| :--- | :--- | :--- | :--- | :--- |
| 1 | `test_stream_manager_constructor_starts_no_background_tasks` | PASSED | < 0.1s | Zero network I/O in constructor |
| 2 | `test_initial_subscriptions_normalization_and_deduplication` | PASSED | < 0.1s | Subscriptions normalization & duplicate rejection |
| 3 | `test_initial_subscriptions_limit_enforced` | PASSED | < 0.1s | Initial capacity limit enforcement |
| 4 | `test_stream_manager_config_validation` | PASSED | < 0.1s | Config validation |
| 5 | `test_dynamic_subscribe_when_stopped` | PASSED | < 0.1s | PENDING state before startup & activation on start |
| 6 | `test_dynamic_subscribe_when_running` | PASSED | < 0.1s | Dynamic wire dispatch & ACTIVE state |
| 7 | `test_duplicate_subscribe_rejected` | PASSED | < 0.1s | Duplicate subscription rejection |
| 8 | `test_subscribe_limit_enforced_dynamically` | PASSED | < 0.1s | Dynamic capacity limit enforcement |
| 9 | `test_dynamic_unsubscribe_success` | PASSED | < 0.1s | Dynamic unsubscription & transport dispatch |
| 10 | `test_unsubscribe_non_existent_stream_raises` | PASSED | < 0.1s | Unsubscribing non-existent stream handling |
| 11 | `test_lifecycle_state_transitions` | PASSED | < 0.1s | State machine: STOPPED -> RUNNING -> STOPPED |
| 12 | `test_start_already_running_raises` | PASSED | < 0.1s | Re-entry error prevention |
| 13 | `test_async_context_manager` | PASSED | < 0.1s | Async context manager cleanup |
| 14 | `test_blocked_get_candle_exits_on_stop` | PASSED | < 0.1s | Clean blocked consumer wakeup on stop |
| 15 | `test_validate_incoming_event_success` | PASSED | < 0.1s | Kline event envelope validation |
| 16 | `test_validate_incoming_event_mismatched_stream_name_raises` | PASSED | < 0.1s | Mismatched envelope rejection |
| 17 | `test_validate_incoming_event_unsubscribed_stream_raises` | PASSED | < 0.1s | Un-subscribed event rejection |
| 18 | `test_candle_dispatch_and_buffer_feeding` | PASSED | < 0.1s | Pipeline dispatch & buffer feeding |
| 19 | `test_queue_overflow_drops_oldest_safely` | PASSED | < 0.1s | FIFO queue drop-oldest overflow handling |
| 20 | `test_concurrent_subscription_access` | PASSED | < 0.1s | Multi-task concurrency and thread safety |

**Summary**: 20 collected, 20 passed in 1.89s, 0 failures, 0 leaked background tasks.
