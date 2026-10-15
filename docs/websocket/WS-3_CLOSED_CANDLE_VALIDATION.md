# WS-3: Closed-Candle Validation & Canonical Candle Conversion Report

**Status:** Completed<br>
**Milestone:** WS-3 — Closed-Candle Validation and Canonical Candle Conversion<br>
**Target Repository:** `crypto_signal_bot`<br>
**Date:** 2026-10-15<br>
**Author:** AI Pair Programmer (Implementation & Test Verification)<br>

---

## 1. Executive Summary

Milestone **WS-3** extends the standalone Binance Spot WebSocket client with closed-candle validation, final-candle gating, and conversion into the canonical [Candle](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/candlestick.py#L80) model. This establishes the interface between real-time public market data frames and the repository's core data models, while maintaining complete isolation from the production scanner, Telegram alerting, and SQLite persistence pipelines.

### Core Deliverables Achieved:
1. **Canonical Candle Conversion**: Implemented [convert_kline_event_to_candle](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/websocket_client.py) (aliased as `kline_event_to_canonical_candle`), which safely transforms closed WebSocket kline events into canonical [Candle](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/candlestick.py#L80) objects while returning `None` for forming klines.
2. **Strict Semantic & Timing Integrity**: Preserves inclusive close-time milliseconds ($T$) directly from Binance wire frames ($k.T$), ensuring event receipt time ($E$) or wall-clock arrival is never mistaken for candle close time. Preserves exact float OHLCV values without display rounding.
3. **Safe Event Gating & Deduplication**: Implemented [ClosedCandleValidator](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/websocket_client.py) (aliased as `ClosedCandleFilter`) with typed results ([CandleEligibilityResult](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/websocket_client.py), [CandleEligibilityStatus](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/websocket_client.py)). Features exact duplicate detection, conflicting payload rejection, out-of-order classification, rapid-arrival preservation, and interval gap detection.
4. **Bounded In-Memory Tracking**: State is maintained per-stream via an in-memory `OrderedDict` with bounded FIFO eviction. It never writes to [forward_tracking.db](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/forward_tracking.db) or any file system cursor.
5. **Client Stream Ergonomics**: Added `receive_candle()` and `listen_candles()` to [BinanceWebSocketClient](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/websocket_client.py) for stream consumption of validated, eligible canonical candles.
6. **Comprehensive Verification**: 125 focused unit tests in [tests/test_websocket_client.py](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/tests/test_websocket_client.py) passed in 2.23s, 593 regression tests passed in 8.07s, and zero regressions across the entire test suite.

---

## 2. Canonical Candle Conversion

### 2.1 Conversion Function Specification
```python
def convert_kline_event_to_candle(
    event: WebSocketKlineEvent,
    expected_symbol: str | None = None,
    expected_interval: str | None = None,
) -> Candle | None:
```
Also accessible via:
- `kline_event_to_canonical_candle(event, ...)`
- `event.to_canonical_candle(...)`

### 2.2 Timing and Semantic Guarantees
- **Forming Kline Gating**: If `event.is_closed` is `False` ($k.x == \text{false}$), the function immediately returns `None`. Wall-clock elapsed time is **never** used to infer candle completion.
- **Close Time Semantics**: `candle.close_time` is mapped directly from `event.close_time` ($k.T$), representing the inclusive end millisecond of the interval (e.g. `open_time + 3_600_000 - 1` for `1h`). Event receipt time (`event.event_time`, $E$) is never used as candle close time.
- **Value Preservation**: Prices (`open_price`, `high_price`, `low_price`, `close_price`) and `volume` are converted to standard Python `float` without precision loss or display-format rounding.
- **Field Aliasing**: The returned `Candle` instance supports canonical aliases `candle.open`, `candle.high`, `candle.low`, `candle.close`, and `candle.is_forming == False`.

### 2.3 Strict Validation Invariants
The conversion function enforces:
1. `isinstance(event, WebSocketKlineEvent)` check.
2. Symbol and interval validation matching repository standards via `validate_symbol` and `validate_timeframe`.
3. If `expected_symbol` or `expected_interval` are supplied, strict identity is enforced; mismatches raise `WebSocketValidationError`.
4. Positive epoch timestamps: `open_time > 0`, `close_time > 0`, and `close_time >= open_time`.
5. Finite positive prices: `math.isfinite(price) and price > 0.0`.
6. Finite non-negative volume: `math.isfinite(volume) and volume >= 0.0`.
7. Mathematical OHLC consistency:
   $$\text{high} \ge \max(\text{open}, \text{close}, \text{low})$$
   $$\text{low} \le \min(\text{open}, \text{close}, \text{high})$$

Violations raise `WebSocketMessageError` or `WebSocketValidationError` (both inheriting from repository `ValidationError`).

---

## 3. Final-Candle Gating & Eligibility Architecture

### 3.1 Eligibility Status & Result Model

```python
class CandleEligibilityStatus(str, Enum):
    ELIGIBLE = "ELIGIBLE"          # Confirmed new consecutive (or initial) closed candle
    FORMING = "FORMING"            # In-progress kline (k.x is False); not eligible
    DUPLICATE = "DUPLICATE"        # Exact duplicate of already-recorded closed candle
    CONFLICTING = "CONFLICTING"    # Identical open_time but conflicting OHLCV data
    OUT_OF_ORDER = "OUT_OF_ORDER"  # Older open_time than latest observed watermark
    GAP_DETECTED = "GAP_DETECTED"  # Jump past expected interval progression sequence
    INVALID = "INVALID"            # Schema, symbol, interval, or price invariant failure
```

`CandleEligibilityResult` provides an immutable evaluation outcome:
- `status: CandleEligibilityStatus`
- `candle: Candle | None` (populated for `ELIGIBLE` and `GAP_DETECTED`)
- `event: WebSocketKlineEvent | None`
- `gap_count: int` (0 if consecutive or initial)
- `reason: str` (human-readable diagnostic description)
- `is_eligible: bool` (True only when safe to process downstream)
- Boolean property helpers: `is_duplicate`, `is_forming`, `is_conflict`, `is_out_of_order`, `is_gap`, `is_invalid`.

### 3.2 Gating Component: `ClosedCandleValidator`

```python
class ClosedCandleValidator:
    def __init__(
        self,
        *,
        max_history_per_stream: int = 1000,
        expected_symbol: str | None = None,
        expected_interval: str | None = None,
        allowed_subscriptions: Sequence[StreamSubscription | tuple[str, str]] | None = None,
        allow_gaps: bool = False,
        raise_on_conflict: bool = False,
        raise_on_invalid: bool = False,
    ) -> None:
        ...
```
Alias: `ClosedCandleFilter = ClosedCandleValidator`.

#### Core Methods:
- `process_event(event) -> CandleEligibilityResult`: Comprehensive evaluation and classification.
- `filter_event(event) -> Candle | None`: Convenience method returning `Candle` if eligible, otherwise `None`.
- `is_duplicate(event) -> bool`: Read-only check whether an incoming event is an exact duplicate of a recorded candle.
- `reset(symbol=None, interval=None)`: Clears in-memory tracking state for a specific stream or all streams.
- `get_watermark(symbol, interval) -> tuple[int | None, int | None]`: Returns `(latest_open_time, latest_close_time)` for a stream.
- `history_size(symbol, interval) -> int`: Returns number of cached candle signatures for a stream.
- `tracked_streams() -> list[tuple[str, str]]`: Returns list of all active stream tuples.

---

## 4. Duplicate, Conflict, and Ordering Policies

### 4.1 Exact Duplicate Detection
- **Signature Tracking**: Stores `(close_time, open_price, high_price, low_price, close_price, volume)` keyed by `open_time`.
- **Behavior**: If an incoming closed event matches the cached `open_time` and all signature values are equal within floating-point tolerance (`math.isclose`), the event is classified as `DUPLICATE`.
- **Safety**: `is_eligible` is set to `False`. The candle is **never re-emitted** or treated as a new bar.

### 4.2 Conflicting Payload Detection
- **Behavior**: If an incoming closed event has the same `open_time` as a previously recorded closed candle, but differs in close time or OHLCV prices/volume, it is classified as `CONFLICTING`.
- **Safety**: The incoming payload is rejected (`is_eligible = False`, `is_conflict = True`), preventing cache corruption or forged candle updates. If `raise_on_conflict=True` is configured, raises `WebSocketMessageError`.

### 4.3 Out-of-Order Final Events
- **Behavior**: If a closed event arrives with `open_time < latest_open_time` (older than the latest closed candle recorded for that stream) and is not in recent history, it is classified as `OUT_OF_ORDER`.
- **Safety**: `is_eligible` is set to `False`. The tracking watermark is preserved and **never regresses**.

### 4.4 Rapid-Arrival Non-Suppression
- **Debounce Immunity**: Deduplication relies strictly on logical candle `open_time` keys and payload signatures, **never on wall-clock debouncing or sleep delays**.
- **Guarantee**: If candle $T_0$ and candle $T_1$ arrive within sub-millisecond proximity (e.g. buffered burst delivery), both distinct candles are accepted as `ELIGIBLE` without either being dropped.
- **Subsequent Candle Safety**: Receiving a duplicate of candle $T_0$ never suppresses a subsequent legitimate candle $T_1$.

---

## 5. In-Memory State Boundaries

The following architectural boundaries are strictly maintained:
1. **Purely In-Memory**: State is held in Python memory using `_StreamState` with an `OrderedDict` buffer. Zero writes are made to disk, SQLite, or configuration files.
2. **Bounded Capacity & FIFO Eviction**: Per-stream history is bounded by `max_history_per_stream` (default 1000). When capacity is reached, the oldest candle signature is evicted in FIFO order via `popitem(last=False)`.
3. **No Database Integration**: Does not touch, query, or lock [forward_tracking.db](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/forward_tracking.db).
4. **No Forward-Tracking Progression**: Does not advance the forward-tracking baseline cursor or evaluate trading signals.

---

## 6. Gap Detection & Milestone Boundaries

### 6.1 WS-3 Gap Handling
- When an incoming closed candle's `open_time` exceeds the expected consecutive timestamp ($\text{open\_time} > \text{latest\_open\_time} + \Delta T$), a gap is detected.
- The validator calculates `gap_count = (open_time - expected_open_time) // duration_ms`.
- **Default Policy (`allow_gaps=False`)**: The event is classified as `GAP_DETECTED` with `is_eligible = False`. The watermark does not advance, alerting callers to the gap.
- **Permissive Policy (`allow_gaps=True`)**: The event is classified as `GAP_DETECTED` with `is_eligible = True`, advancing the watermark and emitting the candle while recording the skipped count.

### 6.2 Remaining Limitations (Deferred to Later Milestones)
- **REST Gap Backfill (WS-4)**: Automatic backfilling of missing candles via Binance REST `/api/v3/klines` upon gap detection is deferred to **WS-4**.
- **Autonomous Reconnection (WS-5)**: Reconnect state machines, exponential backoff, and socket heartbeats are deferred to **WS-5**.
- **Scanner & Strategy Integration (WS-6)**: Connecting closed candle streams to `MarketScanner`, `MultiFactorEngine`, and `ScannerRunner` is deferred to **WS-6**.

---

## 7. Test Execution & Verification

### 7.1 Focused WebSocket & Closed-Candle Test Suite
- **Command**:
  ```powershell
  .venv\Scripts\python.exe -m pytest tests/test_websocket_client.py -v
  ```
- **Exit Code**: `0`
- **Result**: `125 passed in 2.23s` (24 new focused WS-3 tests + 101 WS-2 tests)

#### Coverage of New WS-3 Tests:
- `test_convert_forming_kline_returns_none`: Verifies forming kline returns `None`.
- `test_convert_closed_kline_maps_all_fields_correctly`: Verifies exact field mapping and aliases.
- `test_convert_preserves_timestamp_units_and_close_time_semantics`: Verifies $k.T$ vs receipt time $E$.
- `test_convert_preserves_float_precision_without_rounding`: Verifies full float fidelity.
- `test_convert_expected_symbol_and_interval_filtering`: Verifies symbol/interval expectations.
- `test_convert_invalid_type_raises`: Verifies rejection of non-event types.
- `test_convert_invalid_timestamps_raises`: Verifies rejection of negative/inverted timestamps.
- `test_convert_invalid_numeric_values_and_invariants_raises`: Verifies rejection of NaN, inf, negative volume, and OHLC violations.
- `test_validator_forming_kline_not_emitted`: Verifies gating of forming events.
- `test_validator_first_closed_candle_eligible`: Verifies initial closed event processing.
- `test_validator_duplicate_detection_does_not_reemit`: Verifies duplicate suppression.
- `test_validator_conflicting_payload_detection`: Verifies detection of divergent prices for same timestamp.
- `test_validator_out_of_order_classification`: Verifies classification of older events and watermark preservation.
- `test_validator_rapid_arrival_consecutive_candles_not_dropped`: Verifies zero-delay burst safety.
- `test_validator_duplicate_does_not_suppress_subsequent_candle`: Verifies independence of distinct bars.
- `test_validator_gap_detection_allow_gaps_false`: Verifies gap detection and gating.
- `test_validator_gap_detection_allow_gaps_true`: Verifies gap detection with permissive emission.
- `test_validator_expected_symbol_and_interval_constraint`: Verifies validator-level constraints.
- `test_validator_allowed_subscriptions_filter`: Verifies whitelist filtering.
- `test_validator_multi_stream_state_isolation`: Verifies independent per-stream watermarks.
- `test_validator_bounded_history_fifo_eviction`: Verifies bounded memory and FIFO eviction.
- `test_validator_init_validation`: Verifies argument validation in constructor.
- `test_client_receive_candle_and_listen_candles`: Verifies end-to-end client async candle streaming.
- `test_validator_has_no_db_or_file_side_effects`: Verifies database and filesystem isolation.

### 7.2 Regression & Full Repository Test Suite
- **Regression Suite**:
  - **Command**:
    ```powershell
    .venv\Scripts\python.exe -m pytest tests/test_websocket_client.py tests/test_market_data.py tests/test_candlestick.py tests/test_freshness.py tests/test_synchronization.py tests/test_cache.py tests/test_scanner.py -v
    ```
  - **Exit Code**: `0`
  - **Result**: `593 passed in 8.07s`

- **Full Repository Test Suite**:
  - **Command**:
    ```powershell
    .venv\Scripts\python.exe -m pytest
    ```
  - **Exit Code**: `0`
  - **Result**: `1903 passed in 111.97s` (100% pass rate across entire repository test base)

---

## 8. Safety & Integrity Audit

| Verification Item | Status | Result Detail |
| :--- | :---: | :--- |
| **Public Market Data Only** | **PASS** | Only public spot kline streams utilized; zero credentials or live endpoints. |
| **Zero Credential Exposure** | **PASS** | No `.env` reading or exposure; `check_forbidden_credentials()` enforced. |
| **`forward_tracking.db` Untouched** | **PASS** | File timestamp and size unmodified; zero database transactions executed. |
| **Protected Folders Intact** | **PASS** | `backups/`, `phase2k_trial_20261012_194456/`, `scratch/` untouched. |
| **Existing Unstaged Changes Preserved** | **PASS** | All 17 pre-existing modified files preserved intact without revert or overwrite. |
| **No Scanner / Telegram Started** | **PASS** | Zero background processes, runners, or alert listeners started. |
| **Stop After WS-3** | **PASS** | Milestone boundaries strictly respected; WS-4 not initiated. |

---

## 9. Modified & Created Files Summary

- **Modified**:
  - [src/websocket_client.py](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/websocket_client.py): Added `convert_kline_event_to_candle`, `CandleEligibilityStatus`, `CandleEligibilityResult`, `_StreamState`, `ClosedCandleValidator`, `ClosedCandleFilter`, and client candle streaming methods (`receive_candle`, `listen_candles`).
  - [tests/test_websocket_client.py](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/tests/test_websocket_client.py): Added 24 new unit tests covering all conversion and gating scenarios (total 125 tests).
- **Created**:
  - [docs/websocket/WS-3_CLOSED_CANDLE_VALIDATION.md](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/docs/websocket/WS-3_CLOSED_CANDLE_VALIDATION.md): Documentation report for Milestone WS-3.
