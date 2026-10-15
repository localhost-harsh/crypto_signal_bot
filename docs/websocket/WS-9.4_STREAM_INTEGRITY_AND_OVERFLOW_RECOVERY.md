# WS-9.4 — Stream Integrity, Queue Overflow Recovery, and Lifecycle Audit

## 1. Overview and Executive Summary

Milestone **WS-9.4** hardens the multi-symbol WebSocket stream manager ([`src/websocket_stream_manager.py`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/websocket_stream_manager.py)) against dropped events under queue capacity pressure, dynamic subscription races, and reconnect-related data gaps.

Building upon WS-9.3, this milestone transitions the manager from a passive "drop-oldest" queue behavior to an **active, observable stream integrity and recovery orchestrator**. When queue capacity is exhausted, dropped events cannot go unnoticed: affected streams are immediately flagged as requiring reconciliation, the manager lifecycle state reflects a degraded condition, and deterministic REST backfilling restores data integrity before a stream can be considered healthy again.

### Core Guarantees & Architectural Invariants
- **Observable Queue Overflow**: Dropping a candle creates an immutable, structured [`StreamOverflowRecord`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/websocket_stream_manager.py#L131) and immediately marks the specific `(symbol, interval)` stream as `needs_reconciliation = True`.
- **Automatic State Degradation**: When any active stream has unresolved event loss, `manager.state` evaluates to `StreamManagerState.DEGRADED`, preventing callers from silently treating the feed as synchronized.
- **Fail-Closed REST Reconciliation**: The `reconcile_stream()` method restores missing closed candles in strict chronological order via [`WebSocketGapRecovery`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/websocket_recovery.py#L133). If REST fails, returns incomplete data, or encounters conflict, the stream **remains degraded** and REST remains the authoritative market data source.
- **Lifecycle Generation & In-Flight Protection**: Subscriptions track epoch numbers and historical event/open timestamps. Late in-flight events from previous subscription lifecycles are rejected with [`LateLifecycleEventError`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/websocket_stream_manager.py#L125).
- **Zero Lock Contention**: All network I/O (WebSocket subscribe/unsubscribe and REST backfill calls) executes strictly **outside** internal lock frames.
- **Bounded Resource Usage**: Overflow history is capped by `max_overflow_history` (default 100) using a bounded FIFO deque, guaranteeing $O(1)$ memory growth under continuous stress.
- **Strict In-Memory Isolation**: No production scanner files ([`src/scanner.py`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/scanner.py), [`src/scanner_runner.py`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/scanner_runner.py), [`src/config.py`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/config.py)) were modified, no databases were touched, and the default operational mode remains `REST_ONLY`.

---

## 2. Implemented Architecture & Source Manifest

| Subsystem | Symbol | Type | Source Location | Description |
| :--- | :--- | :--- | :--- | :--- |
| **Record** | `StreamOverflowRecord` | Dataclass | [`src/websocket_stream_manager.py:L131`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/websocket_stream_manager.py#L131) | Immutable record of dropped candle (`symbol`, `interval`, `dropped_open_time`, `dropped_at`). |
| **Info** | `StreamSubscriptionInfo` | Dataclass | [`src/websocket_stream_manager.py:L149`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/websocket_stream_manager.py#L149) | Enhanced diagnostic container with `needs_reconciliation`, `overflow_count`, `epoch`, and cutoffs. |
| **Config** | `StreamManagerConfig` | Dataclass | [`src/websocket_stream_manager.py:L203`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/websocket_stream_manager.py#L203) | Added bounds: `max_overflow_history` (100) and `max_reconciliation_candles` (1000). |
| **Exceptions** | `LateLifecycleEventError` | Exception | [`src/websocket_stream_manager.py:L125`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/websocket_stream_manager.py#L125) | Raised when incoming event timestamp predates current subscription epoch. |
| **Exceptions** | `ReconciliationError` | Exception | [`src/websocket_stream_manager.py:L129`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/websocket_stream_manager.py#L129) | Raised on unrecoverable reconciliation failure. |
| **Manager API** | `stream_needs_reconciliation` | Method | [`src/websocket_stream_manager.py:L417`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/websocket_stream_manager.py#L417) | Thread-safe inspection of stream reconciliation status. |
| **Manager API** | `get_unreconciled_streams` | Method | [`src/websocket_stream_manager.py:L425`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/websocket_stream_manager.py#L425) | Returns list of `(symbol, interval)` streams requiring backfill. |
| **Manager API** | `get_overflow_records` | Method | [`src/websocket_stream_manager.py:L434`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/websocket_stream_manager.py#L434) | Returns shallow copy of bounded overflow records, optionally filtered. |
| **Manager API** | `get_overflow_metrics` | Method | [`src/websocket_stream_manager.py:L450`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/websocket_stream_manager.py#L450) | Telemetry dictionary with total drops, history length, and unreconciled count. |
| **Manager API** | `add_overflow_listener` | Method | [`src/websocket_stream_manager.py:L405`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/websocket_stream_manager.py#L405) | Registers synchronous or asynchronous observer callback for overflow events. |
| **Recovery** | `reconcile_stream` | Method | [`src/websocket_stream_manager.py:L1085`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/websocket_stream_manager.py#L1085) | Reconciles missing closed candles for a single stream via REST. |
| **Recovery** | `reconcile_unreconciled_streams` | Method | [`src/websocket_stream_manager.py:L1285`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/websocket_stream_manager.py#L1285) | Batch reconciles all currently degraded streams. |

---

## 3. Queue Overflow & Reconciliation State Machine

```mermaid
stateDiagram-v2
    [*] --> SYNCHRONIZED: Stream ACTIVE & streaming
    SYNCHRONIZED --> DEGRADED: Queue Full (oldest candle dropped)
    DEGRADED --> DEGRADED: Repeated drops (records appended to bounded history)
    DEGRADED --> RECONCILING: reconcile_stream() initiated
    RECONCILING --> SYNCHRONIZED: REST recovery successful (chronology & buffer match)
    RECONCILING --> DEGRADED: REST error, conflict, or incomplete data (Fail Closed)
```

### 3.1 Overflow Identification Pipeline
1. When `_candle_queue.full()` occurs in `_handle_dispatched_candle()`:
   - The oldest candle is dequeued via `get_nowait()`.
   - The dropped candle's stream key `(dropped_candle.symbol, dropped_candle.timeframe)` and `open_time` are extracted.
   - An immutable [`StreamOverflowRecord`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/websocket_stream_manager.py#L131) is appended to `_overflow_history` (bounded deque, maxlen=100).
   - `sub_info.needs_reconciliation = True` is set under lock.
   - `sub_info.overflow_count` increments, and `last_dropped_open_time` is recorded.
   - If attached, `supervisor._stream_needs_reconciliation[key] = True` is updated.
   - Registered overflow listeners are invoked outside lock.
2. While `needs_reconciliation == True`:
   - `manager.state` reflects `StreamManagerState.DEGRADED`.
   - The stream is considered un-synchronized.

---

## 4. REST Gap Recovery Integration & Safety Guarantees

### 4.1 Strict Monotonic Validation
When `reconcile_stream(symbol, interval)` is called:
1. **Range Calculation**: Expected start timestamp is determined from `last_dropped_open_time` or `last_candle_open_time + step_ms`.
2. **REST Execution**: [`WebSocketGapRecovery._fetch_from_rest()`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/websocket_recovery.py#L270) queries the public REST client for missing candles strictly **outside the lock**.
3. **Data Integrity Verifications**:
   - Every candle must be confirmed closed (`is_closed=True`). Forming candles are rejected with [`GapRecoveryStatus.INVALID_DATA`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/websocket_recovery.py#L58).
   - Monotonic chronology: Every candle must satisfy `c.open_time > previous_open_time`. Out-of-order batches are rejected with [`GapRecoveryStatus.INVALID_DATA`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/websocket_recovery.py#L58).
   - Buffer conflict check: Recovered candles are seeded into [`BoundedCandleBuffer`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/unified_market_data.py#L237). If any existing historical candle differs in OHLCV, [`GapRecoveryStatus.CONFLICT`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/websocket_recovery.py#L55) is returned.
4. **State Transition**:
   - Only on complete verification is `sub_info.needs_reconciliation` reset to `False` under lock.
   - If REST throws an exception, returns empty data, or encounters validation conflict, `needs_reconciliation` **remains True** (fail closed).

---

## 5. Lifecycle Demarcation & In-Flight Event Protection

### 5.1 In-Flight Race Protection
When a symbol is dynamically unsubscribed and subsequently re-subscribed:
- Unsubscribing records a lifecycle tombstone in `_lifecycle_history` storing `epoch`, `unsubscribed_at`, `max_seen_event_time`, and `max_seen_open_time`.
- Re-subscribing increments `epoch` and sets `min_allowed_event_time` and `min_allowed_open_time`.
- Any delayed or in-flight WebSocket message originating from the exchange prior to re-subscription will have `event.event_time <= min_allowed_event_time` or `event.open_time <= min_allowed_open_time`.
- [`validate_incoming_event()`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/websocket_stream_manager.py#L733) identifies these stale frames and rejects them with [`LateLifecycleEventError`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/websocket_stream_manager.py#L125), preventing previous lifecycle frames from contaminating the new stream.

---

## 6. Verification & Quality Gate Results

### Sequential Verification Stages

| Stage | Command | Tests Collected | Passed | Failed | Duration | Exit Code |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **Stage 1: Focused WS-9.4** | `pytest -v tests\test_websocket_stream_manager.py` | 30 | 30 | 0 | 1.87s | 0 |
| **Stage 2: WebSocket Subsystem** | `pytest -q (Get-ChildItem tests\test_websocket_*.py)` | 331 | 331 | 0 | 4.10s | 0 |
| **Stage 3: Market Data & Scanner** | `pytest -q tests\test_unified_market_data.py ...` | 572 | 572 | 0 | 40.79s | 0 |
| **Stage 4: Full Repository Suite** | `pytest -q` | 2,149 | 2,149 | 0 | 110.11s | 0 |

### Test Suite Growth Across Milestones
- WS-9.2 baseline: 2,119 passed
- WS-9.3 baseline: 2,139 passed (+20)
- WS-9.4 completion: **2,149 passed (+10 new deterministic tests)**

---

## 7. Safety Invariants & Database Integrity

- **Database Safety Verification**:
  - File: `forward_tracking.db`
  - Current File Size: `155648` bytes
  - Current SHA-256: `8FA4005832485C4C2969B421A3B98B9DF168F37350246C66025348F4D1DC82D0`
  - Baseline Status: **100% exact match** with WS-9.2 and WS-9.3 baselines.
- **Background Tasks**: 0 background tasks active after test execution.
- **Protected Scanners**: `src/scanner.py`, `src/scanner_runner.py`, and `src/config.py` untouched.
- **Credentials & Mode**: `.env` never accessed; `REST_ONLY` mode strictly preserved.

---

## 8. Known Limitations & Boundaries

1. **Standalone Status**: The stream manager is hardened and tested in isolation. It is NOT yet wired into the production scanning loop (`Scanner` / `ScannerRunner`).
2. **REST Recovery Latency**: Reconciling a stream requires a public REST call. During recovery, the affected stream remains in `DEGRADED` state and downstream consumers must continue serving from the authoritative REST fallback.
3. **In-Flight Discard**: Re-subscribing rejects old frames. If an exchange delivers messages out-of-order across lifecycles, those late frames are dropped defensively.
