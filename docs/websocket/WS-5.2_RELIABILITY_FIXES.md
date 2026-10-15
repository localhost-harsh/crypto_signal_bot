# WS-5.2 — Reliability Fixes & Safety Audit Remediations

## 1. Overview & Purpose
Following the Milestone WS-5.1 read-only lifecycle safety audit, Milestone **WS-5.2** addresses and resolves the three identified edge cases across the WebSocket connection lifecycle, queue management, and closed-candle validation in `crypto_signal_bot`.

All fixes preserve existing strategy thresholds, trade plans, risk limits, REST behavior, and SQLite forward tracking without any production scanner integration or persistent disk/database writes.

---

## 2. Remediated Findings & Technical Solutions

### Fix 1: Queue Capacity Enforcement and Atomic Recovery Delivery (Medium)
- **Finding (FINDING-WS5-01)**: In WS-5, `reconcile_and_apply` committed a recovered batch of historical candles to `ClosedCandleValidator` before placing them into `_candle_queue`. If the queue had space for fewer candles than the recovery batch, mid-batch enqueuing raised `SupervisorQueueOverflowError`. This left the validator's watermark advanced past undelivered candles, causing them to be permanently omitted from consumer queues upon reconnection.
- **Root Cause**: Premature validator mutation without prior queue capacity validation, combined with asynchronous partial delivery.
- **Implemented Fix**:
  1. **Decoupled Recovery from Mutation**: In `WebSocketSupervisor._process_stream_candle()`, gap recovery is invoked with `apply_to_validator=False` via `recover_gap()`. The validator watermark is strictly preserved during fetching and payload validation.
  2. **Atomic Capacity Pre-Check**: The supervisor calculates available queue headroom:
     $$\text{available\_capacity} = \text{max\_queue\_size} - (\text{qsize}() + \text{len}(\text{\_pending\_delivery}))$$
     If $\text{available\_capacity} < \text{batch\_len}$, the supervisor marks the stream as requiring reconciliation, logs a diagnostic error, and raises `SupervisorQueueOverflowError` **before** any validator mutation occurs. The watermark remains frozen at the pre-gap timestamp.
  3. **Atomic Validator Commit**: Only after capacity is guaranteed does `_validator.process_candles_atomic(batch)` execute.
  4. **Bounded Pending Delivery Staging Buffer**: Reconciled candles are staged into `self._pending_delivery: deque[Candle]`. Non-blocking `put_nowait()` flushes them synchronously into `_candle_queue`. If an interruption occurs, `_flush_pending_delivery()` drains the pending buffer before processing any subsequent WebSocket events, guaranteeing zero dropped or out-of-order candles.
  5. **Consecutive Candle Protection**: For normal streaming candles, capacity is likewise verified before `_validator.process_candle()` is invoked.
- **Relevant Tests**:
  - `test_recovery_batch_larger_than_remaining_queue_capacity_fails_closed`
  - `test_recovery_batch_exact_fit_capacity_succeeds`
  - `test_reconnect_after_overflow_recovers_missing_candles_without_loss_or_duplicates`

---

### Fix 2: Exception-Safe Atomic Validator Rollback (Low)
- **Finding (FINDING-WS5-02)**: In `ClosedCandleValidator.process_candles_atomic()`, the iteration loop `for c in candles: res = self.process_candle(c)` was not protected by a `try...except` block. If `raise_on_conflict=True` or `raise_on_invalid=True` was configured, or if an unexpected exception occurred on candle $N > 1$, the exception escaped without executing snapshot rollback, leaving stream state partially advanced.
- **Implemented Fix**:
  1. Added a dedicated `_rollback()` inner helper that restores `latest_open_time`, `latest_close_time`, `recent_candles` (via deep copy), and deletes newly created stream entries via `self._streams.pop(k, None)`.
  2. Protected the batch processing loop with `try ... except BaseException: _rollback(); raise`.
  3. Any exception (conflict, validation, process control, cancellation, or runtime) triggers immediate rollback before re-raising the original exception intact.
  4. Added safe filtering in the stream snapshot generator: `stream_keys = {(c.symbol, c.timeframe) for c in candles if isinstance(c, Candle)}` to prevent crashes when processing malformed input sequences.
- **Relevant Tests**:
  - `test_process_candles_atomic_rollback_on_conflict_exception`
  - `test_process_candles_atomic_rollback_on_invalid_exception`
  - `test_process_candles_atomic_rollback_on_unexpected_exception`

---

### Fix 3: Terminal-State Behavior and Wakeup for `get_candle()` (Low)
- **Finding (FINDING-WS5-03)**: If `get_candle(timeout=None)` was called while the supervisor was stopped, in `SupervisorState.FAILED`, or when `stop()` was invoked while waiting, consumers could block indefinitely on an empty `_candle_queue`.
- **Implemented Fix**:
  1. **Dedicated Terminal Exception**: Created `SupervisorClosedError(WebSocketSupervisorError)`. Re-exported in `src/websocket_supervisor.py` and lazily exported via PEP 562 in `src/websocket_client.py`.
  2. **Wakeup Notification Event**: Introduced `self._terminal_event = asyncio.Event()`. Set when `stop()` is called, when the supervisor enters `SupervisorState.FAILED`, or when `_run_loop` terminates.
  3. **Preserved FIFO Drain**: `get_candle()` first attempts `_candle_queue.get_nowait()`. If candles exist in the queue when the supervisor terminates, consumers drain them in strict chronological order before encountering the terminal error.
  4. **Immediate Wakeup**: If the queue is empty, `get_candle()` waits concurrently on `_candle_queue.get()` and `_terminal_event.wait()` using `asyncio.wait(return_when=FIRST_COMPLETED)`. When shutdown or failure occurs, waiting tasks wake immediately and raise `SupervisorClosedError` without hanging.
  5. **Clean Timeout Contract**: The existing `timeout` argument contract is preserved. If timeout expires, `TimeoutError` is raised and all background futures are cancelled cleanly.
  6. **Generator Lifecycle**: `listen_candles()` catches `SupervisorClosedError` and terminates iteration cleanly.
- **Relevant Tests**:
  - `test_get_candle_raises_when_supervisor_stopped`
  - `test_get_candle_raises_when_supervisor_failed`
  - `test_get_candle_times_out_without_error`
  - `test_get_candle_drains_existing_queue_before_raising_on_stop`
  - `test_listen_candles_exits_cleanly_on_stop`

---

## 3. Test Verification & Results

All 4 test tiers passed with zero failures:

| Suite | Command | Exit Code | Tests Passed | Tests Failed |
| :--- | :--- | :---: | :---: | :---: |
| Supervisor Lifecycle & Fixes | `pytest tests/test_websocket_supervisor.py -v` | **0** | **58** | 0 |
| All WebSocket Suites | `pytest tests/test_websocket_client.py tests/test_websocket_recovery.py tests/test_websocket_supervisor.py -v` | **0** | **248** | 0 |
| Market Data Regressions | `pytest tests/test_candlestick.py tests/test_market_data.py tests/test_freshness.py tests/test_synchronization.py tests/test_cache.py tests/test_scanner.py -v` | **0** | **468** | 0 |
| **Full Repository Test Suite** | `pytest -q` | **0** | **2026** | 0 |

---

## 4. Safety & Constraint Verification

- **Production Scanner Isolation**: Zero imports or invocations of `scanner_runner.py` or `scanner.py`.
- **Credential Protection**: Zero reads, prints, or environment lookups of `.env` or API credentials.
- **Database Immutability**: `forward_tracking.db` remains completely untouched (size: 155,648 bytes, timestamp unchanged).
- **Git State**: Zero commits, resets, stashes, or branch checkouts performed. All pre-existing worktree modifications preserved.

---

## 5. Remaining Limitations & WS-6 Boundary

1. **In-Memory Watermark Scope**: Stream watermarks and deduplication records remain strictly in memory. Supervisor restarts re-seed the watermark baseline from the first confirmed closed candle.
2. **Scanner Pipeline Boundary**: WebSocket-delivered candles are not yet routed to live signal generation or Telegram notifications. Milestone WS-6 will address shadow comparison and candidate integration architectures.
