# WS-4 — REST Backfill and Chronological Gap Recovery

## 1. Overview & Objective
Milestone WS-4 delivers a typed, safe, and isolated chronological gap recovery component for Binance Spot WebSocket streams in `crypto_signal_bot`. When temporary stream interruptions, packet loss, or latency lead to gaps in WebSocket klines, this component reconciles missing closed candles using the existing public REST candlestick client (`CandlestickClient.get_candles`), strictly validates the sequence, enforces deterministic conflict rules, and safely updates the in-memory closed-candle validator (`ClosedCandleValidator`).

This component remains completely isolated from:
- Production market scanning (`scanner_runner.py`).
- Strategy evaluation, indicators, thresholds, and risk management.
- Live trading or order endpoints (public market data only).
- SQLite persistence (`forward_tracking.db` is never opened or modified).
- Telegram alerts and notification listeners.

---

## 2. Recovery Architecture & State Machine

### 2.1 Component Structure
- **Module**: `src/websocket_recovery.py`
- **Re-exports / Aliases**: `WebSocketGapRecovery`, `GapRecoveryManager`, `RestBackfillRecovery`, `GapRecoveryStatus`, and `GapRecoveryResult` exported directly from `src/websocket_recovery.py` and re-exported from `src/websocket_client.py`.
- **Primary Class**: `WebSocketGapRecovery`
- **Results Dataclass**: `GapRecoveryResult` (immutable, frozen dataclass)
- **Status Classification**: `GapRecoveryStatus` (enum)

### 2.2 Recovery States (`GapRecoveryStatus`)
| Status | Semantic Description | Watermark / Validator State |
| :--- | :--- | :--- |
| `NO_GAP` | Observed candle open timestamp equals expected open time (`expected_open_time == later_open_time`). No gap exists; zero REST calls made. | Advances watermark to observed candle if applied. |
| `SUCCESS` | All missing candles were fetched via REST, verified as confirmed closed, validated against symbol/timeframe/OHLCV invariants, and reconciled in strict chronological order with the later candle. | Watermark sequentially advances through all recovered candles up to the later candle. |
| `INCOMPLETE` | REST returned an empty response, was truncated, or omitted one or more required intermediate intervals. Later candle remains blocked. | **Watermark remains frozen** at its previous state. Later candle is not released. |
| `CONFLICT` | REST and WebSocket both provide data for the same open time, but their OHLCV values differ beyond float tolerance (`1e-9`). | **Watermark remains frozen**. Recovery is safely aborted. |
| `REST_ERROR` | REST client encountered a network failure, rate limit (HTTP 429), server error (HTTP 500), or timeout. | **Watermark remains frozen**. Caller remains in recovery-required state. |
| `LIMIT_EXCEEDED` | The gap size exceeds `max_recovery_candles` or the gap duration exceeds `max_gap_duration_ms`. Unbounded recovery is prevented. | **Watermark remains frozen**. Operator or supervisor intervention required. |
| `INVALID_DATA` | REST returned non-Candle objects, forming candles (`is_closed=False`), inverted timestamps (`close_time < open_time`), or the later candle failed conversion. | **Watermark remains frozen**. |
| `UNALIGNED` | The gap duration between expected open time and observed open time is not an exact integer multiple of the timeframe duration (`gap_ms % step_ms != 0`). | **Watermark remains frozen**. |

---

## 3. Timestamp & Interval Arithmetic

### 3.1 Timeframe Resolution (`TIMEFRAME_TO_MS`)
All calculations use the canonical dictionary from `src/candlestick.py`:
- `1s`: 1,000 ms
- `1m`: 60,000 ms
- `3m`: 180,000 ms
- `5m`: 300,000 ms
- `15m`: 900,000 ms
- `30m`: 1,800,000 ms
- `1h`: 3,600,000 ms
- `2h`: 7,200,000 ms
- `4h`: 14,400,000 ms
- `6h`: 21,600,000 ms
- `8h`: 28,800,000 ms
- `12h`: 43,200,000 ms
- `1d`: 86,400,000 ms
- `3d`: 259,200,000 ms
- `1w`: 604,800,000 ms

### 3.2 Interval Progression & Gap Arithmetic
For a stream with interval duration `step_ms`:
1. **Expected Open Time**: `expected_open_time = last_open_time + step_ms`
2. **Gap Duration**: `gap_ms = later_open_time - expected_open_time`
3. **Alignment Verification**:
   $$\text{gap\_ms} \pmod{\text{step\_ms}} == 0$$
   If this check fails, the gap is rejected immediately with `UNALIGNED`.
4. **Missing Candle Count**:
   $$\text{missing\_count} = \frac{\text{gap\_ms}}{\text{step\_ms}}$$
5. **Expected Timestamp Sequence**:
   $$\text{expected\_open\_times} = [\text{expected\_open\_time} + i \times \text{step\_ms} \quad \text{for } i \in [0, \text{missing\_count} - 1]]$$

---

## 4. REST Validation, Fetching & Reconciliation Rules

### 4.1 Reusing Existing REST Client (`CandlestickClient`)
- Reuses `CandlestickClient.get_candles()` without duplicating HTTP logic or altering existing strategy interfaces.
- Uses signature inspection to dynamically inject arguments (`symbol`, `timeframe`, `limit`, `closed_only=True`, `force_refresh=True`) and optional `start_time` / `end_time` if supported by duck-typed clients or test mocks.
- Enforces strict upper bound `MAX_CANDLE_LIMIT = 1000` on request sizes.
- Supports chunked/batched fetching if `missing_count > batch_limit`.

### 4.2 REST Data Invariants Enforced
Every candle received from REST must satisfy:
1. `isinstance(c, Candle) is True`.
2. `c.is_closed is True`: Forming/unconfirmed candles from REST are never accepted as historical recovery data.
3. Matching symbol and timeframe (`c.symbol == expected_symbol` and `c.timeframe == expected_interval`).
4. Monotonic timestamps: `c.open_time > 0` and `c.close_time >= c.open_time`.
5. Price & volume sanity: All OHLC values $> 0$, $V \ge 0$, $H \ge \max(O, C)$, and $L \le \min(O, C)$.

### 4.3 Conflict Policy
If REST returns a candle with open time equal to the later WebSocket candle's open time:
- Canonical identity and price values are compared using `math.isclose` with relative and absolute tolerances of $10^{-9}$:
  - `close_time == ws_candle.close_time`
  - $|REST.open - WS.open| \le 10^{-9}$
  - $|REST.high - WS.high| \le 10^{-9}$
  - $|REST.low - WS.low| \le 10^{-9}$
  - $|REST.close - WS.close| \le 10^{-9}$
  - $|REST.volume - WS.volume| \le 10^{-9}$
- **Identical Duplicates**: Treated as verified agreement and deduplicated into the final reconciled tuple.
- **Conflicting Payloads**: Flagged as `GapRecoveryStatus.CONFLICT`. Recovery is aborted safely without releasing any candles.

---

## 5. Validator Integration & Safety Invariants

### 5.1 Preservation of ClosedCandleValidator Watermark
- When `allow_gaps=False` is set on `ClosedCandleValidator`, an incoming out-of-sequence WebSocket event produces:
  ```python
  CandleEligibilityResult(
      status=CandleEligibilityStatus.GAP_DETECTED,
      is_eligible=False,
      gap_count=...,
  )
  ```
- The validator does **not** record the later candle and does **not** advance its watermark (`latest_open_time`).
- If recovery fails, the watermark remains frozen at its pre-gap value.
- When recovery succeeds, `reconcile_and_apply()` (or manually feeding `result.reconciled_candles`) passes each candle sequentially to `validator.process_candle()`.
- Each recovered candle advances the watermark by exactly one step (`step_ms`).
- Finally, the later WebSocket candle arrives when its open time matches the newly advanced expected open time, so it is recorded and marked `is_eligible=True`.
- Subsequent sequential WebSocket candles proceed normally.

### 5.2 Repeated Recovery Deduplication
If the caller invokes recovery again or re-processes already applied candles, `validator.process_candle()` identifies them as exact duplicates (`status=DUPLICATE, is_eligible=False, is_duplicate=True`), guaranteeing zero duplicate downstream emissions.

---

## 6. Resource Limits & Bounded Execution
- `max_recovery_candles: int = 1000`: Caps maximum missing candles per gap.
- `batch_limit: int = 1000`: Bounds single-call exchange limits ($1 \le \text{limit} \le 1000$).
- `max_gap_duration_ms: int | None = None`: Optional time span cap (e.g. 24 hours).
- `timeout_seconds: float | None = 10.0`: Execution timeout protection.
- Zero infinite loops, zero unbounded retries, zero background threads.

---

## 7. Tests Executed & Exact Audit Results

Deterministic in-memory unit tests were executed with zero network calls or external exchange connections:

### 7.1 Focused WebSocket Recovery Suite
Command: `.venv\Scripts\python.exe -m pytest tests/test_websocket_recovery.py -v`
- **Result**: 65 passed in 1.89s
- **Exit Code**: 0

Test scenarios covered:
- Module exports & class aliases (`WebSocketGapRecovery`, `GapRecoveryManager`, `RestBackfillRecovery`).
- Parameter bounds & validation (`max_recovery_candles`, `batch_limit`, `max_gap_duration_ms`, `timeout_seconds`).
- Timestamp arithmetic across timeframes (`1m`, `5m`, `15m`, `1h`, `4h`, `1d`).
- No-gap sequential candle flow (zero REST overhead).
- Single missing candle recovery and emission before the later candle.
- Multiple missing candles recovered in strict chronological order.
- Duplicate REST and WebSocket candle with identical data (deduplication).
- Conflicting REST/WebSocket candle rejected safely (`GapRecoveryStatus.CONFLICT`).
- Empty REST response returns `INCOMPLETE` without advancing watermark.
- Truncated or missing intermediate candles detected and failed safely.
- Unfinished/forming candle in REST response filtered out.
- Malformed candle and timestamp inversion handling (`INVALID_DATA`).
- REST exceptions, network failures, rate limits, and timeouts (`REST_ERROR`).
- Batched requests honoring `batch_limit` and chunking.
- Recovery size limits (`max_recovery_candles`) and time bounds (`max_gap_duration_ms`).
- Validator integration: Failed recovery does not advance watermark or release later candle.
- Successful recovery advances watermark and enables subsequent sequential candles.
- Deduplication across repeated recovery attempts.
- Zero side effects on database, filesystem, or scanner.

### 7.2 Combined WebSocket Suite
Command: `.venv\Scripts\python.exe -m pytest tests/test_websocket_client.py tests/test_websocket_recovery.py -v`
- **Result**: 190 passed in 1.98s
- **Exit Code**: 0

### 7.3 Core Market Data & Candle Regression Suite
Command: `.venv\Scripts\python.exe -m pytest tests/test_candlestick.py tests/test_market_data.py tests/test_freshness.py tests/test_synchronization.py tests/test_cache.py tests/test_scanner.py -q`
- **Result**: 468 passed in 6.77s
- **Exit Code**: 0

### 7.4 Full Repository Test Suite
Command: `.venv\Scripts\python.exe -m pytest -q`
- **Result**: 1,968 passed in 116.00s (0:01:56)
- **Exit Code**: 0

---

## 8. Remaining Limitations Before WS-5
- **Orchestration**: WS-4 provides the standalone recovery component and validator integration. Automatic triggering on WebSocket disconnect/reconnect belongs to WS-5 (Reconnect Orchestration & Supervisor).
- **Dynamic Stream Resubscription**: Handled by WS-2 client methods, to be orchestrated by WS-5.
- **Production Pipeline**: WS-4 components are completely decoupled from `scanner_runner.py` and SQLite.
