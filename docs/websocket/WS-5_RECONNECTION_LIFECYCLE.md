# WS-5 — Reconnection, Heartbeats, and Connection Lifecycle

## 1. Overview & Objective
Milestone WS-5 delivers a resilient, bounded, and deterministic WebSocket connection lifecycle supervisor (`WebSocketSupervisor`) in `crypto_signal_bot`. Building upon the standalone WebSocket client (WS-2), the closed-candle validator (WS-3), and the REST gap-recovery component (WS-4), this supervisor manages connection establishment, stream subscription, event ingestion, disconnect detection, bounded exponential backoff reconnection, heartbeat/timeout monitoring, and automatic gap backfill.

### Non-Negotiable Operational Constraints Enforced
1. **Zero Production Mutation**: Completely isolated from production scanner (`scanner_runner.py`), trading strategies, and Telegram listeners.
2. **Zero Credential Requirement**: Uses unauthenticated, public Binance Spot market data endpoints (`wss://stream.binance.com:9443/ws` and `wss://stream.binance.com:9443/stream`). No API keys or secrets are ever read, required, or transmitted.
3. **Zero Database Writes**: Operates entirely in memory. Does not read, write, or migrate `forward_tracking.db` or create persistent cursors.
4. **Fail-Closed Validation**: If a reconnect fails, if gap recovery fails, or if an in-memory queue overflows, the stream fails safely or remains blocked rather than dropping candles silently or releasing out-of-order data.

---

## 2. Supervisor Architecture & State Machine

### 2.1 Component Structure
- **Module**: `src/websocket_supervisor.py`
- **Re-exports**: Exported directly from `src/websocket_supervisor.py` and lazily re-exported via PEP 562 from `src/websocket_client.py`:
  - `SupervisorState`
  - `SupervisorConfig`
  - `WebSocketSupervisor`
  - `WebSocketSupervisorError`
  - `SupervisorRunningError`
  - `SupervisorReconnectExhaustedError`
  - `SupervisorQueueOverflowError`
- **Primary Orchestrator**: `WebSocketSupervisor`
- **Configuration**: `SupervisorConfig` (immutable, frozen dataclass with validation)

### 2.2 Lifecycle States (`SupervisorState`)

```
   [ INITIALIZED ]
          │
          │ start() / __aenter__()
          ▼
   [ CONNECTING ] ◄─────────────────────────────────────────────┐
          │                                                     │
          │ socket connected & subscribed                       │
          ▼                                                     │
   [ CONNECTED ]                                                │
          │                                                     │
          │ (if gap reconciliation needed)                      │
          ├──────────────────────────┐                          │
          ▼                          ▼                          │
   [ RECONCILING ]             [ STREAMING ]                    │
          │                          │                          │
          │ gap resolved             │ disconnect / timeout /   │
          └─────────────────────────►│ malformed / overflow     │
                                     ▼                          │
                              [ DISCONNECTED ]                  │
                                     │                          │
                                     │ backoff delay calculation│
                                     ▼                          │
                                [ BACKOFF ] ────────────────────┘
                                     │
                     max attempts    │ stop() / cancel()
                     exhausted       ▼
                 ┌──────────────[ CLOSING ]
                 ▼                   │
            [ FAILED ]               ▼
                                 [ CLOSED ]
```

### 2.3 State Definitions
| State | Semantic Meaning | Transitions To |
| :--- | :--- | :--- |
| `INITIALIZED` | Supervisor instance instantiated, config validated, runner task not yet started. | `CONNECTING` |
| `CONNECTING` | Low-level transport connection and stream subscriptions are being established. | `CONNECTED`, `DISCONNECTED`, `CLOSING` |
| `CONNECTED` | WebSocket transport open and stream subscription confirmed. | `RECONCILING`, `STREAMING`, `DISCONNECTED`, `CLOSING` |
| `RECONCILING` | Gap reconciliation (WS-4) in progress for streams that disconnected. Subsequent WebSocket events are queued or held until reconciliation completes. | `STREAMING`, `DISCONNECTED`, `CLOSING` |
| `STREAMING` | Normal operational event-processing loop; receiving klines, validating closed candles, and buffering canonical models. | `DISCONNECTED`, `CLOSING` |
| `DISCONNECTED` | Socket closure, network drop, timeout, or queue overflow detected. Under-the-hood socket closed cleanly. | `BACKOFF`, `FAILED`, `CLOSING` |
| `BACKOFF` | Sleeping for calculated exponential backoff delay before next reconnection attempt. | `CONNECTING`, `CLOSING` |
| `CLOSING` | Graceful shutdown in progress; background tasks cancelling, sockets closing, buffers flushed. | `CLOSED` |
| `CLOSED` | Supervisor fully stopped and cleaned up. Terminal state for normal operations. | *(Terminal)* |
| `FAILED` | Reconnection retry policy exhausted (`reconnect_attempts > max_reconnect_attempts`). Terminal state for failures. | *(Terminal)* |

---

## 3. Backoff Arithmetic and Reconnection Policy

### 3.1 Bounded Exponential Backoff Formula
To prevent thundering herd problems and tight reconnect loops against Binance public endpoints, the supervisor calculates backoff delay using truncated exponential backoff with optional decorrelated uniform jitter:

$$\text{delay}_{\text{base}} = \min\left(\text{initial\_backoff} \times \text{multiplier}^{(\text{attempt} - 1)}, \; \text{max\_backoff}\right)$$

When jitter is enabled ($J > 0$):
$$\text{delay} = \text{delay}_{\text{base}} \times \left(1.0 + \text{uniform}(-J, J)\right)$$

### 3.2 Configuration Parameters (`SupervisorConfig`)
| Parameter | Default | Valid Range | Description |
| :--- | :--- | :--- | :--- |
| `initial_backoff_seconds` | `1.0` | $> 0.0$ | Initial delay for the first reconnection attempt. |
| `max_backoff_seconds` | `60.0` | $\ge \text{initial\_backoff}$ | Maximum backoff delay ceiling. |
| `backoff_multiplier` | `2.0` | $\ge 1.0$ | Exponential factor applied per failed attempt. |
| `jitter_factor` | `0.1` | $0.0 \le J \le 1.0$ | Randomized jitter bounds ($\pm 10\%$ by default). |
| `max_reconnect_attempts` | `None` | `None` or $\ge 1$ | Maximum number of consecutive reconnect retries before transitioning to `FAILED`. If `None`, retries indefinitely until stopped. |
| `ping_interval_seconds` | `20.0` | `None` or $> 0.0$ | Interval for transport-level WebSocket ping heartbeats. |
| `ping_timeout_seconds` | `10.0` | `None` or $> 0.0$ | Timeout waiting for pong response before declaring connection dead. |
| `receive_timeout_seconds`| `None` | `None` or $> 0.0$ | Maximum duration to wait for an incoming event before declaring stream stalled. |
| `max_queue_size` | `1000` | $\ge 1$ | Maximum number of processed `Candle` models buffered in memory. |
| `auto_reconcile_gaps` | `True` | `bool` | Whether to automatically invoke WS-4 gap recovery on reconnect. |

### 3.3 Testability & Time Inversion Prevention
The supervisor supports dependency injection for all time and sleep operations:
- `sleep_fn`: Custom async sleep callable (defaults to `asyncio.sleep`). Allows unit tests to advance mock time deterministically without real clock delays.
- `time_fn`: Monotonic clock callable (defaults to `time.time`).

---

## 4. Heartbeats, Timeouts, and Disconnect Detection

### 4.1 WebSocket Transport Heartbeats (Ping/Pong)
- **Library Compatibility**: Works with the installed `websockets` (v17.2) API.
- Configures `ping_interval` (default 20s) and `ping_timeout` (default 10s) on `BinanceWebSocketClient`.
- If Binance fails to answer a ping within the timeout window, the underlying `websockets` library raises a `ConnectionClosed` exception, which the supervisor catches, flags as a disconnect, and initiates backoff.

### 4.2 Receive Idle Timeout
- In addition to socket-level ping/pong, high-frequency market data streams can stall without the TCP socket dropping.
- If `receive_timeout_seconds` is configured, `_consume_events` wraps `ws_client.receive_event()` in `asyncio.wait_for`.
- If no event is received within the timeout, `TimeoutError` is raised, triggering a graceful disconnect with diagnostic message: `"Receive idle timeout exceeded (X.XXs)"`.

### 4.3 Clean Disconnect Handling
When an exception occurs during streaming:
1. Disconnect reason and timestamp are captured in `last_disconnect_reason` and `last_disconnect_time`.
2. State transitions to `SupervisorState.DISCONNECTED`.
3. Low-level client socket is explicitly closed (`await self._client.close()`).
4. Reconnection backoff timer is scheduled or supervisor transitions to `FAILED`.

---

## 5. WS-4 Gap Recovery Integration on Reconnection

### 5.1 Recovery Lifecycle
When a stream disconnects and reconnects:
1. **Reconciliation Flagging**: Streams are flagged as requiring reconciliation if prior closed candles had been validated.
2. **Initial Connection Policy**: On the initial connection, no prior watermark exists in memory. The first valid closed kline event received establishes the initial watermark baseline. No spurious REST recovery is triggered.
3. **Reconnect & Gap Detection**: When reconnected, incoming WebSocket candles are compared against the stream's watermark:
   - If the incoming candle's open time is sequential (`open_time == last_open_time + step_ms`), no gap occurred; the candle is accepted.
   - If `open_time > last_open_time + step_ms`, a gap is detected.
4. **Automatic REST Backfill**: If `auto_reconcile_gaps=True` and a `rest_client` is provided:
   - The supervisor calls `WebSocketGapRecovery.reconcile_and_apply`.
   - Missing candles are fetched from Binance public REST (`/api/v3/klines`).
   - The entire reconciled batch (recovered candles + later WebSocket candle) is verified.
5. **Fail-Closed Protection**:
   - If REST recovery fails (network error, rate limit, incomplete data, or conflict), the later WebSocket candle is **rejected and not enqueued**.
   - The stream watermark remains frozen at the pre-gap position.
   - No subsequent candles can advance until the gap is resolved.

### 5.2 Atomic Batch Validation Rollback
A critical reliability feature implemented in WS-5 is **atomic batch validation** (`ClosedCandleValidator.process_candles_atomic`):
- **Problem**: In naive recovery implementations, if a batch of 5 recovered candles has a corrupt 4th candle, processing candles sequentially could advance the validator watermark through candles 1 to 3, leaving the validator in a corrupted, partially advanced state.
- **Solution**: `process_candles_atomic` captures an exact deep copy snapshot of all stream states prior to processing. If any candle in the batch fails eligibility (forming, inverted, out-of-order, or invalid), the entire batch is aborted, and all stream states are rolled back to the pre-batch snapshot.

---

## 6. Memory Bounds and Queue Overflow Policy

### 6.1 Bounded In-Memory Queue
- Incoming validated candles are stored in an `asyncio.Queue(maxsize=config.max_queue_size)`.
- Default queue capacity is bounded to 1,000 candles per supervisor instance.
- Prevents memory exhaustion if downstream consumers are slow or paused.

### 6.2 Overflow Policy: Fail-Closed Disconnect
- When the candle queue reaches `maxsize`:
  - The supervisor does **NOT** silently drop candles. Silently dropping candles would create silent gaps that corrupt technical indicators and watermark tracking.
  - The supervisor raises `SupervisorQueueOverflowError`.
  - The supervisor catches the error, marks the disconnect reason (`"Candle queue full (maxsize=X)"`), closes the socket, and forces a reconnection cycle with gap reconciliation.
  - This guarantees that consumers either receive an unbroken chronological sequence or are explicitly notified of stream interruption.

---

## 7. Cancellation and Shutdown Semantics

### 7.1 Graceful Shutdown (`stop()`)
- Calling `await supervisor.stop()`:
  1. Sets internal `_is_running = False` and signals `_shutdown_event`.
  2. Transitions state to `SupervisorState.CLOSING`.
  3. Cancels and awaits the background runner task (`_runner_task`).
  4. Closes underlying WebSocket connection cleanly (`await ws_client.close()`).
  5. Transitions state to `SupervisorState.CLOSED`.
- Cancellation while in `BACKOFF` sleep exits immediately without waiting for the sleep duration to elapse.

### 7.2 Async Context Manager Support
`WebSocketSupervisor` implements `__aenter__` and `__aexit__`:
```python
async with WebSocketSupervisor(subscriptions=[("BTCUSDT", "1h")]) as supervisor:
    candle = await supervisor.get_candle(timeout=5.0)
    # Process candle...
# Socket and background tasks are cleanly closed on exit
```

### 7.3 Concurrency Protection
Calling `start()` on a supervisor that is already running raises `SupervisorRunningError("WebSocketSupervisor is already running.")`.

---

## 8. Verification and Test Results

### 8.1 Dedicated WS-5 Test Suite (`tests/test_websocket_supervisor.py`)
47 comprehensive unit tests covering all lifecycle requirements:
1. `test_supervisor_config_defaults`: Verifies default parameters and zero-secret guarantee.
2. `test_supervisor_config_invalid_*`: Validates parameter ranges for initial backoff, max backoff, multiplier, jitter, and max attempts.
3. `test_supervisor_init_requires_subscriptions`: Enforces at least one subscription on creation.
4. `test_calculate_backoff_delay_exponential_growth_and_cap`: Verifies exponential delay progression and max cap.
5. `test_calculate_backoff_delay_with_jitter`: Verifies jitter variance within configured factor bounds.
6. `test_successful_connect_receive_and_graceful_shutdown`: End-to-end connect, subscription, event validation, and clean stop.
7. `test_prevent_duplicate_concurrent_supervisors`: Rejects concurrent `start()` calls.
8. `test_async_context_manager_lifecycle`: Confirms start on enter, stop on exit.
9. `test_disconnect_followed_by_successful_reconnect`: Simulates disconnect and validates automatic backoff and reconnect.
10. `test_transient_connection_failures_followed_by_success`: Verifies multiple failed connects back off and eventually succeed.
11. `test_exhausted_reconnect_policy_transitions_to_failed`: Verifies `max_reconnect_attempts` halts retries and transitions to `FAILED`.
12. `test_cancellation_while_waiting_in_backoff_sleep`: Confirms immediate cancellation during backoff sleep.
13. `test_receive_idle_timeout_triggers_reconnection`: Verifies receive idle timeout triggers disconnect and reconnect.
14. `test_recovery_of_candles_missed_during_disconnect`: Validates REST backfill of candles missed while disconnected.
15. `test_failed_recovery_blocks_later_candle_release`: Verifies failed recovery leaves watermark frozen and blocks later candle.
16. `test_queue_overflow_handling`: Verifies full queue triggers fail-closed reconnect rather than silent drop.
17. `test_atomic_batch_validation_rollback_prevents_partial_advancement`: Verifies atomic rollback on batch failure.
18. `test_supervisor_has_no_db_or_file_side_effects`: Confirms zero writes to SQLite database or filesystem.

### 8.2 Test Suite Execution Summary
| Suite | Command | Exit Code | Tests Passed | Tests Failed |
| :--- | :--- | :---: | :---: | :---: |
| Supervisor Lifecycle | `pytest tests/test_websocket_supervisor.py -v` | **0** | **47** | 0 |
| All WebSocket Suites | `pytest tests/test_websocket_client.py tests/test_websocket_recovery.py tests/test_websocket_supervisor.py -v` | **0** | **237** | 0 |
| Market Data Regressions | `pytest tests/test_candlestick.py tests/test_market_data.py tests/test_freshness.py tests/test_synchronization.py tests/test_cache.py tests/test_scanner.py -v` | **0** | **468** | 0 |
| **Full Repository Test Suite** | `pytest -q` | **0** | **2015** | 0 |

---

## 9. Known Limitations & WS-6 Boundary

1. **In-Memory Watermark Scope**: Stream watermarks and deduplication history exist solely in memory. If the Python process restarts, the supervisor begins with a fresh in-memory state; it does not read past state from SQLite or disk.
2. **Scanner Isolation**: WS-5 supervisor runs independently of `scanner_runner.py` and the live signal generation engine. No production signals or paper trades are fed from this component.
3. **Public Market Data Only**: Designed strictly for unauthenticated Binance Spot klines (`kline_<interval>`). Private user data streams (account balances, orders) are intentionally unsupported.
4. **Next Milestone (WS-6)**: WS-6 will address shadow comparison, benchmark validation against REST scanner data, and candidate integration architecture without compromising existing risk limits or trading strategy rules.
