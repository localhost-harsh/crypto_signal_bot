# WS-9.2 — Unified Market Data Provider and REST Fallback Adapter

## 1. Overview and Executive Summary

Milestone **WS-9.2** introduces a thread-safe, bounded, unified market-data provider and in-memory candlestick buffer abstraction ([`src/unified_market_data.py`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/unified_market_data.py)).

This module provides the architectural bridge designed in WS-9.1, enabling the crypto signal bot to serve validated closed candles from a high-throughput in-memory buffer fed by WebSocket while maintaining seamless, deterministic fallback to the authoritative REST [`CandlestickClient`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/candlestick.py).

### Core Safety Commitments Fulfilled
- **REST_ONLY Default Preserved**: The default operational mode is strictly `REST_ONLY`. No WebSocket connection or background tasks are initiated upon importing or constructing the provider.
- **Zero Production Scanner Disruption**: The active production scanner ([`src/scanner.py`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/scanner.py)) and runner ([`src/scanner_runner.py`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/scanner_runner.py)) remain unmodified; wiring is deferred to subsequent milestones.
- **Zero Lock Contention on Network I/O**: Buffer locks are strictly released before initiating any REST HTTP fallback request.
- **Zero Database Writes & Zero Secret Exposure**: Operates with complete decoupling from `forward_tracking.db` and without reading or modifying `.env`.
- **Comprehensive Deterministic Verification**: 40 new focused unit tests pass; 100% of the 2,119 repository tests pass without regressions.

---

## 2. Implemented Architecture & Source Manifest

| Subsystem | Symbol | Type | Source Location | Description |
| :--- | :--- | :--- | :--- | :--- |
| **Interface** | `CandleDataProvider` | Protocol | [`src/unified_market_data.py:L70`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/unified_market_data.py#L70) | Structural protocol matching `CandlestickClient.get_candles()` contract. |
| **Buffer** | `BoundedCandleBuffer` | Class | [`src/unified_market_data.py:L190`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/unified_market_data.py#L190) | Thread-safe, multi-stream in-memory candle buffer with FIFO capacity eviction. |
| **Provider** | `UnifiedMarketDataProvider` | Class | [`src/unified_market_data.py:L410`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/unified_market_data.py#L410) | Dual-source market data adapter with deterministic REST fallback. |
| **Config** | `UnifiedMarketDataConfig` | Dataclass | [`src/unified_market_data.py:L90`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/unified_market_data.py#L90) | Immutable settings (`mode`, `max_buffer_capacity`, `max_age_seconds`, etc.). |
| **Metrics** | `UnifiedMarketDataMetrics` | Class | [`src/unified_market_data.py:L140`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/unified_market_data.py#L140) | Thread-safe telemetry tracking total requests, hits, fallbacks, and reasons. |
| **Modes** | `MarketDataMode` | Enum | [`src/unified_market_data.py:L45`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/unified_market_data.py#L45) | Modes: `REST_ONLY`, `WS_SHADOW`, `WS_PRIMARY_WITH_REST_FALLBACK`. |
| **Reasons** | `FallbackReason` | Enum | [`src/unified_market_data.py:L55`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/unified_market_data.py#L55) | Granular telemetry classifications for fallback decisions. |
| **Exceptions** | `BufferIntegrityError`, `ConflictingCandleError`, `OutOfOrderCandleError` | Exceptions | [`src/unified_market_data.py:L75`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/unified_market_data.py#L75) | Narrow exceptions inheriting from `MarketDataError`. |

---

## 3. Bounded Candle Buffer Semantics

The [`BoundedCandleBuffer`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/unified_market_data.py#L190) manages validated closed candlestick history in memory with strict integrity constraints:

### 3.1 Candle Identity & Multi-Stream Partitioning
- Streams are partitioned independently by `(symbol, timeframe)` tuples (e.g. `("BTCUSDT", "1h")`, `("ETHUSDT", "15m")`).
- Candle identity is uniquely defined by `(symbol, timeframe, open_time)`.
- Internal storage combines a chronological `collections.deque[Candle]` with an O(1) hash index `dict[int, Candle]` mapping `open_time -> Candle`.

### 3.2 Closed-Candle Boundary Enforcement
- Any attempt to insert an in-flight or forming candle (`is_closed=False`) raises [`BufferIntegrityError`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/unified_market_data.py#L79). Forming ticks are strictly forbidden from entering the buffer.

### 3.3 Exact Duplicate vs. Conflicting Candle Classification
- When a candle arrives whose `open_time` is already recorded in the stream's index:
  - If open, high, low, close, volume, and close_time match within float tolerance ($10^{-6}$), it is recognized as an **exact duplicate**. The insertion returns `False` without duplicating entries or altering buffer order.
  - If any OHLCV or timestamp value differs, the incoming candle is recognized as **conflicting data**. Insertion raises [`ConflictingCandleError`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/unified_market_data.py#L83), preventing silent history corruption.

### 3.4 Monotonic Chronology & Out-of-Order Rejection
- In real-time streaming, closed candles must arrive chronologically.
- If a candle arrives with `open_time < latest_buffered_candle.open_time`, it is rejected with [`OutOfOrderCandleError`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/unified_market_data.py#L87).

### 3.5 Bounded Capacity & FIFO Eviction
- Each stream is bounded by an explicit `max_capacity` (default 500).
- When a stream reaches `max_capacity`, appending a new candle pops the oldest candle from the left (`deque.popleft()`) and purges its timestamp from the seen index. Memory consumption remains strictly bounded at $O(N_{\text{streams}} \times \text{capacity})$.

### 3.6 Thread Safety & Isolation
- All buffer mutations and reads are synchronized under a re-entrant lock (`threading.RLock()`).
- `get_candles()` returns a shallow list copy of immutable `Candle` dataclass instances. Callers cannot mutate internal deque structures.

### 3.7 Deterministic Historical Seeding
- The `seed_candles(candles)` method accepts a sequence of historical closed candles (e.g. from a REST backfill query), validates them, groups them by stream, sorts them chronologically, resolves conflicts, and merges them into the buffer up to `max_capacity`.

---

## 4. Health and Freshness Eligibility Rules

When [`UnifiedMarketDataProvider.get_candles()`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/unified_market_data.py#L480) is invoked, the provider evaluates a strict gating sequence before deciding whether to serve from the in-memory buffer or fall back to REST:

```mermaid
flowchart TD
    REQ[get_candles call] --> MODE{Mode == WS_PRIMARY_WITH_REST_FALLBACK?}
    MODE -- No --> FB_MODE[Fallback: REST_ONLY_MODE / WS_SHADOW_MODE]
    MODE -- Yes --> FORCE{force_refresh == True?}
    FORCE -- Yes --> FB_FORCE[Fallback: FORCE_REFRESH]
    FORCE -- No --> CLOSED{closed_only == True?}
    CLOSED -- No --> FB_CLOSED[Fallback: CLOSED_ONLY_REQUIRED]
    CLOSED -- Yes --> SUP{Supervisor configured & state == STREAMING?}
    SUP -- No --> FB_SUP[Fallback: SUPERVISOR_NOT_STREAMING]
    SUP -- Yes --> BUF_EMPTY{Buffer has candles for stream?}
    BUF_EMPTY -- No --> FB_EMPTY[Fallback: BUFFER_EMPTY]
    BUF_EMPTY -- Yes --> DEPTH{Buffer count >= requested limit?}
    DEPTH -- No --> FB_DEPTH[Fallback: INSUFFICIENT_HISTORY]
    DEPTH -- Yes --> FRESH{check_candle_freshness on newest candle?}
    FRESH -- Stale --> FB_STALE[Fallback: STALE_DATA]
    FRESH -- Clock Skew --> FB_SKEW[Fallback: CLOCK_SKEW]
    FRESH -- Fresh --> HIT[Serve from BoundedCandleBuffer]

    FB_MODE --> REST[Execute REST get_candles without lock]
    FB_FORCE --> REST
    FB_CLOSED --> REST
    FB_SUP --> REST
    FB_EMPTY --> REST
    FB_DEPTH --> REST
    FB_STALE --> REST
    FB_SKEW --> REST
```

1. **Mode Gate**: If mode is `REST_ONLY` (default) or `WS_SHADOW`, REST is authoritative. Fallback reason: `REST_ONLY_MODE` or `WS_SHADOW_MODE`.
2. **Force Refresh Gate**: If caller sets `force_refresh=True`, bypasses buffer. Fallback reason: `FORCE_REFRESH`.
3. **Forming Candle Gate**: The in-memory buffer only stores closed candles. If caller requests `closed_only=False` (requesting the active forming candle), routes to REST. Fallback reason: `CLOSED_ONLY_REQUIRED`.
4. **Supervisor Lifecycle Gate**: If supervisor is None or in any state other than `SupervisorState.STREAMING` (`INITIALIZED`, `CONNECTING`, `CONNECTED`, `RECONCILING`, `DISCONNECTED`, `BACKOFF`, `CLOSING`, `CLOSED`, `FAILED`), routes to REST. Fallback reason: `SUPERVISOR_NOT_CONFIGURED` or `SUPERVISOR_NOT_STREAMING`.
5. **Buffer Depth Gate**: Buffer must contain at least `max(limit, min_required_candles)` closed candles up to `now_ms`. If history is insufficient, routes to REST. Fallback reason: `BUFFER_EMPTY` or `INSUFFICIENT_HISTORY`.
6. **Freshness Assessment Gate**: Evaluates the newest candle against [`src/freshness.py:check_candle_freshness()`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/freshness.py). If elapsed age exceeds `max_age_seconds` (or timeframe-scaled grace threshold), or if close time is in the future relative to `now_ms`, routes to REST. Fallback reason: `STALE_DATA` or `CLOCK_SKEW`.

---

## 5. REST Fallback Behavior Matrix

| Operational Condition | Supervisor State | Buffer State | Fallback Triggered? | Telemetry Reason | Action Taken |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Default Configuration** | Any / None | Empty / Full | **YES** | `REST_ONLY_MODE` | Queries REST client; buffer untouched. |
| **Shadow Mode** | Any / None | Streaming | **YES** | `WS_SHADOW_MODE` | Queries REST client; REST is authoritative. |
| **Supervisor Disconnected** | `DISCONNECTED` | Contains data | **YES** | `SUPERVISOR_NOT_STREAMING` | Queries REST client; avoids serving un-synchronized stream. |
| **Supervisor Reconciling** | `RECONCILING` | Contains data | **YES** | `SUPERVISOR_NOT_STREAMING` | Queries REST client; waits for gap backfill to finish. |
| **Supervisor Backoff** | `BACKOFF` | Contains data | **YES** | `SUPERVISOR_NOT_STREAMING` | Queries REST client. |
| **Supervisor Failed** | `FAILED` | Contains data | **YES** | `SUPERVISOR_NOT_STREAMING` | Queries REST client; fails closed safely. |
| **Supervisor Unconfigured** | None | Contains data | **YES** | `SUPERVISOR_NOT_CONFIGURED`| Queries REST client. |
| **Buffer Cold / Warmup** | `STREAMING` | Count < Limit | **YES** | `INSUFFICIENT_HISTORY` | Queries REST client; auto-seeds buffer with history. |
| **Stale Market Feed** | `STREAMING` | Age > Max Age | **YES** | `STALE_DATA` | Queries REST client to verify live exchange state. |
| **Clock Skew Anomaly** | `STREAMING` | Close > now_ms | **YES** | `CLOCK_SKEW` | Queries REST client. |
| **Active Forming Request** | `STREAMING` | Closed only | **YES** | `CLOSED_ONLY_REQUIRED` | Queries REST client for incomplete candle. |
| **Force Refresh** | `STREAMING` | Valid & fresh | **YES** | `FORCE_REFRESH` | Bypasses buffer and cache; queries REST. |
| **Normal Healthy Stream** | `STREAMING` | Fresh, Count $\ge$ Limit | **NO** | *None (Buffer Hit)* | Serves directly from memory in $<0.1\text{ms}$. |

### Lock Safety Invariant
The fallback execution method [`_execute_rest_fallback()`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/unified_market_data.py#L585) is explicitly called **outside any buffer lock frame**. Internal locks are released prior to initiating network I/O, preventing thread contention or deadlocks during network latency spikes.

### Auto-Seeding Invariant
When `auto_seed_on_fallback=True` (default), successfully retrieved closed candles from the REST client are seeded into the in-memory buffer, warming up historical depth without mutating supervisor state or validator watermarks.

---

## 6. Operating Modes and Configuration Defaults

Three operational modes are defined in [`MarketDataMode`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/unified_market_data.py#L45):

```python
class MarketDataMode(str, Enum):
    REST_ONLY = "REST_ONLY"                                 # Production Default: 100% REST
    WS_SHADOW = "WS_SHADOW"                                 # Observational: REST authoritative, WS observed
    WS_PRIMARY_WITH_REST_FALLBACK = "WS_PRIMARY_WITH_REST_FALLBACK"  # Future Target: Inactive in WS-9.2
```

### Configuration Contract & Backward Compatibility
- Default constructor: `UnifiedMarketDataConfig()` initializes `mode = MarketDataMode.REST_ONLY`.
- Existing `AppConfig` and `ScannerConfig` instances require zero modifications and continue operating on pure REST.
- Production integration is deferred: `MarketScanner` and `ScannerRunner` remain unwired to WebSocket feeds in this milestone.

---

## 7. Verification and Test Results

### 7.1 Focused Unit Test Suite ([`tests/test_unified_market_data.py`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/tests/test_unified_market_data.py))
40 deterministic unit tests covering:
- Protocol conformance (`CandleDataProvider`)
- Argument validation & forwarding
- Buffer boundary enforcement (forming rejection, non-Candle rejection)
- Stream partitioning (BTCUSDT vs ETHUSDT vs 15m)
- Duplicate deduplication and conflicting candle rejection
- Monotonic chronological ordering and out-of-order rejection
- FIFO capacity eviction and memory bounds
- Thread-safe concurrent execution (concurrent writers, readers, seeders)
- Deterministic fallback across all non-STREAMING states (`INITIALIZED`, `CONNECTING`, `CONNECTED`, `RECONCILING`, `DISCONNECTED`, `BACKOFF`, `CLOSING`, `CLOSED`, `FAILED`)
- Fallback on buffer emptiness, insufficiency, staleness, and clock skew
- Zero-lock retention during REST execution
- REST exception propagation without candle fabrication
- Context manager resource closure

```
tests/test_unified_market_data.py ........................................ [100%]
40 passed in 1.73s
```

### 7.2 WebSocket Subsystem Regression Suite
Ran all WebSocket-related test suites:
- `tests/test_websocket_client.py` (124 tests)
- `tests/test_websocket_recovery.py` (65 tests)
- `tests/test_websocket_supervisor.py` (58 tests)
- `tests/test_websocket_shadow.py` (16 tests)
- `tests/test_websocket_shadow_integration.py` (18 tests)
- `tests/test_websocket_shadow_validation.py` (10 tests)
- `tests/test_websocket_evidence_harness.py` (10 tests)

```
301 passed in 4.11s
```

### 7.3 Focused Subsystem Regression Suite
Ran candlestick, freshness, synchronization, market-data, and scanner test suites:
- `tests/test_candlestick.py` (166 tests)
- `tests/test_freshness.py` (33 tests)
- `tests/test_synchronization.py` (16 tests)
- `tests/test_market_data.py` (68 tests)
- `tests/test_scanner.py` (168 tests)
- `tests/test_scanner_runner.py` (81 tests)

```
532 passed in 43.40s
```

### 7.4 Full Repository Test Suite Baseline
Ran full repository test suite across all 60+ test modules:
```
======================= 2119 passed in 95.81s (0:01:35) =======================
```
- **Baseline before WS-9.2**: 2,079 passed.
- **After WS-9.2**: 2,119 passed (40 new tests, 0 failures, 0 skipped, 0 regressions).

---

## 8. Safety and Database Invariants Audit

1. **Production Tracking Database Integrity**:
   - `forward_tracking.db` remains completely untouched:
     - Pre-milestone SHA-256: `8FA4005832485C4C2969B421A3B98B9DF168F37350246C66025348F4D1DC82D0`
     - Post-milestone SHA-256: `8FA4005832485C4C2969B421A3B98B9DF168F37350246C66025348F4D1DC82D0`
     - File size: 155,648 bytes.
2. **Zero-Secret Handling**:
   - `.env` was never read, printed, modified, or loaded during this milestone.
3. **Branch & Workspace Preservation**:
   - Main branch preserved (`main`).
   - Protected directories (`backups/`, `phase2k_trial_20261012_194456/`, `scratch/`) remain untouched.
   - All pre-existing modified and untracked files remain intact.
4. **Execution Invariants**:
   - `MarketScanner`, `ScannerRunner`, Telegram listeners, continuous scanning loops, paper trading execution, and live trading were **never started**.
   - Production WebSocket primary mode remains strictly disabled.

---

## 9. Conclusion and Next Milestone

Milestone **WS-9.2** is successfully completed. The unified market data provider and bounded candle buffer are implemented, tested, and audited with zero regressions.

**Recommended Next Milestone: WS-9.3 — Multi-Symbol Combined Stream Manager and Subscription Lifecycle**.
