# WS-6 — Shadow Mode Comparison Architecture & Specification

## 1. Overview & Purpose
Milestone **WS-6** delivers an isolated, in-memory shadow-comparison system that evaluates closed candlestick data produced by the WebSocket streaming pipeline ([`src/websocket_supervisor.py`](file:///C:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/websocket_supervisor.py)) against the authoritative REST market-data pipeline ([`src/candlestick.py`](file:///C:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/candlestick.py)).

The shadow system validates:
- **Correctness**: OHLCV price and volume agreement within explicit, documented numerical tolerances.
- **Completeness**: Identification of missing candles or gaps on either stream.
- **Latency**: Measurement of arrival deltas ($\Delta t = t_{\text{ws}} - t_{\text{rest}}$) between WebSocket events and REST polling.
- **Recovery Behavior**: Preservation of chronological alignment when reconnecting or backfilling after interruptions.
- **Strict Isolation**: Zero side effects on strategy thresholds, signal scoring, SQLite persistence (`forward_tracking.db`), or Telegram dispatch.

---

## 2. Comparison Semantics & Alignment Contract

### 2.1 Candle Identity
Candle identity is defined as the unique 3-tuple:
$$\text{Candle Identity} = (\text{symbol}, \text{timeframe}, \text{open\_time})$$

- Matching candles from REST and WebSocket must share identical normalized symbol (e.g. `'BTCUSDT'`), interval (e.g. `'1h'`), and epoch millisecond start timestamp (`open_time`).
- Arrival order is decoupled: whether REST or WebSocket arrives first, the earlier counterpart is staged in a bounded pending buffer until the counterpart arrives or the pending timeout expires.

### 2.2 Candle Field Comparisons & Tolerances
Candles are compared across 7 core fields:

| Field | Comparison Method | Tolerance | Classification on Discrepancy |
| :--- | :--- | :--- | :--- |
| `open_time` | Exact Integer Match | $0\text{ ms}$ (identity key) | Keys partitioned; never compared |
| `close_time` | Exact Integer Match | $0\text{ ms}$ | `MISMATCH` (`close_time`) |
| `is_closed` | Exact Boolean Match | Must be `True` | `MISMATCH` (`is_closed`) or `INVALID` |
| `open_price` | `math.isclose` | `rel_tol=1e-9`, `abs_tol=1e-9` | `MISMATCH` (`open_price`) |
| `high_price` | `math.isclose` | `rel_tol=1e-9`, `abs_tol=1e-9` | `MISMATCH` (`high_price`) |
| `low_price` | `math.isclose` | `rel_tol=1e-9`, `abs_tol=1e-9` | `MISMATCH` (`low_price`) |
| `close_price` | `math.isclose` | `rel_tol=1e-9`, `abs_tol=1e-9` | `MISMATCH` (`close_price`) |
| `volume` | `math.isclose` | `rel_tol=1e-7`, `abs_tol=1e-7` | `MISMATCH` (`volume`) |

- **Bitwise Exact Matching (`is_exact`)**: When all floating-point prices and volume values match bitwise (`rest_val == ws_val`) without requiring tolerance offsets, `is_exact` is flagged as `True`.
- **Mismatch Diagnostics**: For every discrepant field, a [`MismatchField`](file:///C:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/websocket_shadow.py) record captures `rest_value`, `ws_value`, `abs_diff`, and `pct_diff`.

---

## 3. Classification Taxonomy

The shadow comparator classifies each ingested candle into one of seven mutually exclusive states:

1. **`MATCH`**: Both REST and WebSocket counterparts arrived for the identical identity key, and all fields agree within configured tolerances.
2. **`MISMATCH`**: Both counterparts arrived, but one or more fields failed tolerance verification.
3. **`PENDING`**: One counterpart arrived and is temporarily staged awaiting its partner within the `pending_timeout_seconds` window.
4. **`MISSING_REST`**: A WebSocket candle was observed, but the corresponding REST candle did not arrive before `pending_timeout_seconds` expired.
5. **`MISSING_WEBSOCKET`**: A REST candle was observed, but the corresponding WebSocket candle did not arrive before `pending_timeout_seconds` expired.
6. **`DUPLICATE`**: Repeated observation of a candle for a previously recorded identity key from the same source.
7. **`INVALID`**: Candle failed structural validation (e.g. `is_closed=False`, non-finite float, negative volume, inverted OHLC relationships, or non-positive timestamps).

---

## 4. Resource Bounds & Memory Management

To ensure deterministic memory consumption during prolonged testing, all buffers enforce strict upper bounds:

- **Pending Buffers**: `_pending_rest` and `_pending_ws` are bounded by `max_pending_candles` (default `1000`). If a queue overflows, the oldest unpartnered candle is evicted FIFO, marked as `MISSING_*` with reason `"Evicted from pending buffer due to capacity overflow"`, and appended to history.
- **Comparison History**: Staged in a bounded `deque(maxlen=max_history_records)` (default `5000`).
- **Deduplication Records**: Bounded `OrderedDict` tracking the most recent `5000` seen keys per source with FIFO eviction.

---

## 5. Safe Data Collection & Runner Architecture

The [`ShadowModeRunner`](file:///C:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/websocket_shadow.py) coordinates data acquisition without impacting production components:

```
  +-------------------------------------------------------------+
  |                      ShadowModeRunner                       |
  |                                                             |
  |   +-----------------------+     +-----------------------+   |
  |   |    REST Poller Task   |     |    WS Listener Task   |   |
  |   | (asyncio.to_thread)   |     | (listen_candles queue)|   |
  |   +-----------+-----------+     +-----------+-----------+   |
  |               |                             |               |
  |               v                             v               |
  |       ingest_rest_candle()          ingest_ws_candle()      |
  |               |                             |               |
  |               +--------------+--------------+               |
  |                              v                              |
  |                    +--------------------+                   |
  |                    |  ShadowComparator  |                   |
  |                    +---------+----------+                   |
  |                              |                              |
  |                              v                              |
  |                      [ShadowMetrics]                        |
  |                   [Comparison History]                      |
  +-------------------------------------------------------------+
```

### Safety Guarantees:
- **Thread-Safe Polling**: Synchronous `CandlestickClient.get_candles()` requests are dispatched via `asyncio.to_thread()` to prevent blocking the event loop.
- **Bounded Execution**: Auto-terminates when `max_candles` (default 10) or `max_duration_seconds` (default 60s) is reached.
- **Clean Shutdown**: `stop()` cancels all background tasks, awaits runner task completion, stops `WebSocketSupervisor`, drains pending queues, and reconciles pending items.
- **Offline / Deterministic Testing**: Supports dependency injection for clock (`time_fn`), sleep (`sleep_fn`), custom REST mock callables, and mock WebSocket supervisors.

---

## 6. Diagnostic Metrics

The [`ShadowMetrics`](file:///C:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/websocket_shadow.py) container tracks:
- **Ingestion Counts**: `total_rest_ingested`, `total_ws_ingested`.
- **Match Counts & Rates**: `matched_count`, `exact_match_count`, `match_rate_pct`, `exact_match_rate_pct`.
- **Discrepancy Breakdown**: `mismatch_count` and `mismatches_by_field` (open, high, low, close, volume, close_time, is_closed).
- **Missing & Evicted Counts**: `missing_rest_count`, `missing_ws_count`, `evicted_pending_count`.
- **Anomaly Counts**: `duplicate_rest_count`, `duplicate_ws_count`, `invalid_rest_count`, `invalid_ws_count`.
- **Latency Distribution**: `min_latency_ms`, `max_latency_ms`, `avg_latency_ms` ($\Delta t = t_{\text{ws}} - t_{\text{rest}}$).

---

## 7. Verification & Test Coverage

All test suites passed with 0 failures:

| Suite | Tests Passed | Duration | Exit Code |
| :--- | :---: | :---: | :---: |
| Shadow Mode Unit Tests (`tests/test_websocket_shadow.py`) | **16** | 2.93s | **0** |
| All WebSocket Suites (`client`, `recovery`, `supervisor`, `shadow`) | **264** | 4.30s | **0** |
| Market Data Regressions (`candlestick`, `market_data`, `freshness`, `sync`, `cache`, `scanner`) | **468** | 10.44s | **0** |
| **Full Repository Test Suite** | **2042** | ~110s | **0** |

---

## 8. Boundaries & Limitations

1. **In-Memory Shadow State**: Shadow comparison records are held purely in memory and are discarded upon process exit. No writes are made to SQLite.
2. **Scanner Isolation**: Shadow comparator metrics are not wired into `scanner_runner.py` or strategy decision engines.
3. **Network Isolation**: Unit test suites execute entirely against offline mocks and simulated candle streams. Live Binance validation must be triggered manually via explicit CLI or script invocations.
