# WS-2: Standalone Binance Spot WebSocket Client Implementation Report

**Status:** Completed<br>
**Milestone:** WS-2 — Standalone Binance Spot WebSocket Client<br>
**Target Repository:** `crypto_signal_bot`<br>
**Date:** 2026-10-15<br>
**Author:** AI Pair Programmer (Implementation & Test Verification)<br>

---

## 1. Executive Summary

Milestone **WS-2** implements a standalone, unauthenticated, asynchronous Binance Spot public WebSocket client in `crypto_signal_bot`. This milestone establishes the **connection and message-receiving layer only**, operating in complete isolation from the production scanner, Telegram notification system, and SQLite database.

### Core Deliverables Achieved:
1. **Dependency Verified & Installed**: Added `websockets>=13.0` to [requirements.txt](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/requirements.txt) and verified installation of `websockets 17.2` in the project virtual environment (`.venv`).
2. **Standalone Client Implemented**: Created [src/websocket_client.py](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/websocket_client.py) providing typed data structures (`WebSocketConfig`, `StreamSubscription`, `WebSocketKlineEvent`), strict domain exceptions (`WebSocketError`, `WebSocketValidationError`, `WebSocketConnectionError`, `WebSocketMessageError`), pure parsing/validation functions (`parse_kline_event()`, stream name generators), and the asynchronous `BinanceWebSocketClient`.
3. **Comprehensive Non-Mutating Test Suite**: Created [tests/test_websocket_client.py](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/tests/test_websocket_client.py) with 101 unit tests covering subscription validation, endpoint validation, URL credentials rejection, OHLC invariant checking, direct and combined-stream envelopes, connection handling, local loopback WebSocket server testing, and side-effect isolation.
4. **Zero Regressions**: Ran the focused test suite (101/101 passed) and regression test suite across core market data, candlestick, freshness, synchronization, cache, and scanner modules (569/569 passed).
5. **Strict Safety Compliance**:
   - Zero credentials or secrets exposed or loaded; `check_forbidden_credentials()` actively enforced.
   - Public market data only; no private endpoints, API keys, or live trading mechanisms.
   - Production database [forward_tracking.db](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/forward_tracking.db) untouched and unmodified.
   - Protected directories (`backups/`, `phase2k_trial_20261012_194456/`, `scratch/`) untouched.
   - No background threads, scanner runner loops, or Telegram listeners started.
   - Pre-existing git working tree modifications preserved intact.

---

## 2. Architecture & Public API

The standalone client is designed around modular, typed, and side-effect-free components. Connection management is completely decoupled from strategy evaluation and database persistence.

### 2.1 Data Structures

#### `WebSocketConfig`
```python
@dataclass(frozen=True)
class WebSocketConfig:
    base_url: str = DEFAULT_BINANCE_WS_BASE_URL               # wss://stream.binance.com:9443/ws
    combined_base_url: str = DEFAULT_BINANCE_COMBINED_BASE_URL # wss://stream.binance.com:9443/stream
    endpoint_url: str | None = None                           # Optional override (e.g., local mock server)
    open_timeout_seconds: float = 10.0
    ping_interval_seconds: float = 20.0
    ping_timeout_seconds: float = 10.0
    close_timeout_seconds: float = 5.0
```
- **Defense in Depth**: In `__post_init__`, calls `check_forbidden_credentials()`, validates URL schemes (`wss` or `ws` for testing), and explicitly rejects embedded user/pass credentials (e.g., `wss://user:pass@host`).
- **Validation**: Strict positive finite float validation on all timeout/ping parameters.

#### `StreamSubscription`
```python
@dataclass(frozen=True)
class StreamSubscription:
    symbol: str
    interval: str
```
- Validates and normalizes symbols via `src.market_data.validate_symbol` (e.g., rejects lowercase input unless normalized, rejects non-alphanumeric or malformed pairs).
- Validates intervals against canonical `SUPPORTED_TIMEFRAMES` via `src.candlestick.validate_timeframe`.
- Exposes `stream_name`: `<symbol_lower>@kline_<interval>` (e.g., `btcusdt@kline_1h`).

#### `WebSocketKlineEvent`
```python
@dataclass(frozen=True)
class WebSocketKlineEvent:
    event_type: str            # e.g., 'kline'
    event_time_ms: int         # Event timestamp (ms)
    symbol: str                # Normalized pair (e.g., 'BTCUSDT')
    interval: str              # Normalized timeframe (e.g., '1h')
    first_trade_id: int        # First trade ID in kline
    last_trade_id: int         # Last trade ID in kline
    open_time_ms: int          # Kline start time (ms)
    close_time_ms: int         # Kline close time (ms)
    open_price: float          # Open price
    high_price: float          # High price
    low_price: float           # Low price
    close_price: float         # Current / closing price
    base_volume: float         # Base asset volume
    trade_count: int           # Number of completed trades
    is_kline_closed: bool      # True if kline has completed/closed
    quote_volume: float        # Quote asset volume
    taker_buy_base_volume: float
    taker_buy_quote_volume: float
    stream_name: str | None    # Combined stream identifier if present
    raw_payload: Mapping[str, Any] # Read-only immutable mapping proxy
```

### 2.2 Domain Exceptions

All client exceptions inherit from `WebSocketError`, allowing callers to catch specific error conditions or broad client errors:
- `WebSocketError`: Base domain exception.
- `WebSocketValidationError(WebSocketError, ValidationError)`: Subclasses both domain error and repository `ValidationError`. Raised for malformed symbols, unsupported intervals, invalid endpoint URLs, or invalid configuration parameters.
- `WebSocketConnectionError(WebSocketError)`: Raised when a network connection fails to establish, drops unexpectedly, or terminates uncleanly.
- `WebSocketMessageError(WebSocketError)`: Raised when incoming payloads contain malformed JSON, missing required fields, non-finite values, or violate OHLC price invariants.

### 2.3 Pure Parsing & Validation Functions

All parsing functions are pure and deterministic:
- `build_stream_name(symbol: str, interval: str) -> str`: Produces `<symbol>@kline_<interval>` in lowercase.
- `build_combined_stream_url(base_url: str, subscriptions: Sequence[StreamSubscription]) -> str`: Constructs a Binance combined stream URL (e.g., `wss://stream.binance.com:9443/stream?streams=btcusdt@kline_1h/ethusdt@kline_1h`).
- `build_subscribe_message(subscriptions: Sequence[StreamSubscription], id: int = 1) -> str`: Builds a Binance `SUBSCRIBE` JSON frame.
- `build_unsubscribe_message(subscriptions: Sequence[StreamSubscription], id: int = 1) -> str`: Builds a Binance `UNSUBSCRIBE` JSON frame.
- `parse_kline_event(payload: Mapping[str, Any] | str | bytes, expected_symbol: str | None = None, expected_interval: str | None = None) -> WebSocketKlineEvent`:
  - Parses JSON strings, bytes, or pre-decoded dictionary mappings.
  - Automatically unpacks combined-stream envelopes (`{"stream": "...", "data": {...}}`) as well as direct stream payloads (`{"e": "kline", ...}`).
  - Validates all mandatory fields: `e`, `E`, `s`, `k` (and subfields `t`, `T`, `s`, `i`, `f`, `L`, `o`, `c`, `h`, `l`, `v`, `n`, `x`, `q`, `V`, `Q`).
  - Verifies event type is strictly `"kline"`.
  - Verifies symbol and interval match expected values if specified.
  - Ensures timestamps are positive and coherent (`open_time_ms <= close_time_ms`).
  - Enforces mathematical OHLC invariants:
    - $high \ge \max(open, close, low)$
    - $low \le \min(open, close, high)$
    - All prices and volumes must be strictly finite, non-NaN, non-infinite, and non-negative.
  - Returns frozen `WebSocketKlineEvent` wrapping a read-only `MappingProxyType` of the raw payload.

### 2.4 Client API (`BinanceWebSocketClient`)

```python
class BinanceWebSocketClient:
    def __init__(
        self,
        subscriptions: Sequence[StreamSubscription] | None = None,
        config: WebSocketConfig | None = None,
        connector: Callable[..., Any] | None = None,
    ) -> None:
        ...

    async def connect(self) -> None:
        """Establishes the WebSocket connection using either combined URL or direct URL."""

    async def close(self) -> None:
        """Gracefully closes the connection handshake and cleans up resources."""

    @property
    def is_connected(self) -> bool:
        """Returns True if WebSocket connection is open and active."""

    @property
    def subscriptions(self) -> tuple[StreamSubscription, ...]:
        """Returns the current immutable tuple of subscriptions."""

    async def receive_raw(self) -> str:
        """Receives next raw message frame from the stream."""

    async def receive_event(self) -> WebSocketKlineEvent:
        """Receives and defensively parses the next validated kline event."""

    async def listen(self) -> AsyncIterator[WebSocketKlineEvent]:
        """Asynchronous generator yielding validated kline events until closed."""

    async def subscribe(self, new_subscriptions: Sequence[StreamSubscription]) -> None:
        """Dynamically subscribes to additional kline streams over an active connection."""

    async def unsubscribe(self, remove_subscriptions: Sequence[StreamSubscription]) -> None:
        """Dynamically unsubscribes from kline streams over an active connection."""

    async def __aenter__(self) -> BinanceWebSocketClient:
        ...

    async def __aexit__(self, exc_type, exc_val, exc_tb) -> None:
        ...
```

- **Dependency Injection**: The `connector` parameter defaults to `websockets.connect`, but can be replaced with any callable or mock for unit testing without live network calls.
- **Context Manager**: Supports `async with BinanceWebSocketClient(...) as client:` for automatic teardown.
- **Isolation**: Zero threads, zero background polling tasks, zero database calls, and zero external alerts.

---

## 3. Supported Stream Types and Intervals

### 3.1 Stream Types
- **Direct Spot Kline Stream**: `<symbol>@kline_<interval>` delivered via `wss://stream.binance.com:9443/ws/<streamName>` or connected via base endpoint.
- **Combined Spot Kline Stream**: Multiple kline streams multiplexed over a single connection via `wss://stream.binance.com:9443/stream?streams=<stream1>/<stream2>/...`.

### 3.2 Supported Intervals
The client supports all canonical intervals defined in `src.candlestick.SUPPORTED_TIMEFRAMES`:
- `1m`, `3m`, `5m`, `15m`, `30m`, `1h`, `2h`, `4h`, `6h`, `8h`, `12h`, `1d`, `3d`, `1w`, `1M`
- Tested extensively for required intervals: `1m`, `5m`, `15m`, `1h`, `4h`.
- Unsupported intervals (e.g., `2m`, `10m`, `3h`, `raw`, `monthly`) are strictly rejected at construction time with `WebSocketValidationError`.

---

## 4. Connection & Message Format

### 4.1 Subscription Wire Format
When dynamic subscription is used over an active connection:
```json
{
  "method": "SUBSCRIBE",
  "params": [
    "btcusdt@kline_1h",
    "ethusdt@kline_15m"
  ],
  "id": 1
}
```

### 4.2 Raw Binance Spot Kline Payload Structure
Direct stream payload:
```json
{
  "e": "kline",
  "E": 1729000000000,
  "s": "BTCUSDT",
  "k": {
    "t": 1728996400000,
    "T": 1728999999999,
    "s": "BTCUSDT",
    "i": "1h",
    "f": 100,
    "L": 200,
    "o": "65000.00",
    "c": "65500.00",
    "h": "66000.00",
    "l": "64800.00",
    "v": "100.5",
    "n": 1000,
    "x": false,
    "q": "6550000.00",
    "V": "50.2",
    "Q": "3275000.00",
    "B": "0"
  }
}
```

Combined stream payload envelope:
```json
{
  "stream": "btcusdt@kline_1h",
  "data": {
    "e": "kline",
    "E": 1729000000000,
    "s": "BTCUSDT",
    "k": { ... }
  }
}
```

### 4.3 Defense-in-Depth Validation Rules
1. **Schema Integrity**: Must be JSON object with top-level `e: "kline"` or combined `stream` + `data` envelope.
2. **Key Verification**: All 16 mandatory kline keys must exist; missing keys raise `WebSocketMessageError`.
3. **Numeric Finiteness**: All prices and volumes parsed with strict `math.isfinite()`. Non-numeric or NaN strings raise `WebSocketMessageError`.
4. **Coherence & Monotonicity**:
   - `open_time_ms <= close_time_ms`
   - `high >= max(open, close, low)`
   - `low <= min(open, close, high)`
   - `base_volume >= 0.0`, `quote_volume >= 0.0`
5. **Security Enforcements**:
   - `check_forbidden_credentials()` invoked on config initialization.
   - Any URL containing username or password raises `WebSocketValidationError`.
   - Scheme must be `wss://` (or `ws://` for localhost tests).

---

## 5. Current Limitations & Boundaries

The following capabilities are **explicitly not implemented** in WS-2 and remain deferred to subsequent milestones:
- **No Final-Candle Filtering**: The client parses `is_kline_closed` (`x`), but does not perform closed-candle boundary filtering or canonical `Candle` model mapping. (Deferred to **WS-3**).
- **No Scanner or Strategy Integration**: The client does not hook into `MarketScanner`, `ScannerRunner`, `MultiFactorEngine`, or `SignalEngine`. (Deferred to **WS-3 / WS-6**).
- **No Background Daemon / Worker Thread**: The client does not run background daemon threads or queue listeners. (Deferred to **WS-6**).
- **No Automatic Reconnection or Exponential Backoff**: The client does not maintain an autonomous retry/reconnection state machine. (Deferred to **WS-5**).
- **No REST Gap Backfill**: The client does not backfill missed historical candles via REST upon disconnect. (Deferred to **WS-4**).
- **No Database Persistence**: No records are written to `forward_tracking.db` or any SQLite backend.
- **No Telegram Alerts**: No notifications or message dispatches are made.
- **No Live Trading**: Public Spot market data only; zero execution or order capabilities.

---

## 6. Test Execution & Verification

### 6.1 Focused Unit Tests (`tests/test_websocket_client.py`)
- **File**: [tests/test_websocket_client.py](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/tests/test_websocket_client.py)
- **Total Tests**: 101 tests
- **Execution Command**:
  ```powershell
  .venv\Scripts\python.exe -m pytest tests/test_websocket_client.py -v
  ```
- **Exit Code**: `0`
- **Result**: `101 passed in 1.48s`

#### Test Coverage Summary:
- **Subscription & Config Validation**: Valid symbols/intervals, symbol casing normalization, invalid intervals, empty subscriptions, scheme validation (`wss`/`ws`), invalid schemes (`http`, `ftp`), embedded credentials rejection, negative/zero/bool timeout validation, environment credential protection.
- **Payload & Message Parsing**: Valid direct and combined streams, all required intervals (`1m`, `5m`, `15m`, `1h`, `4h`), malformed JSON, non-dictionary payloads, non-kline events (`24hrTicker`, `depthUpdate`, error frames), missing required keys, negative timestamps, inverted timestamps (`open > close`), negative volumes, non-numeric strings, and NaN/infinity values.
- **OHLC Invariant Checks**: Rejection of `high < open`, `high < close`, `high < low`, `low > open`, `low > close`, `low > high`, flat lines (`open == high == low == close`).
- **Connection & Protocol Behavior**: Connect/close lifecycle, context manager lifecycle, double connect/close safety, operation while disconnected, timeout propagation, connection failure propagation, unexpected disconnect handling, in-memory mock connector, and local loopback `websockets.serve` live end-to-end exchange.
- **Isolation & Side-Effect Safety**: Verified zero interaction with `forward_tracking.db`, zero scanner executions, zero Telegram dispatches, and zero strategy runs.

### 6.2 Regression & Full Test Suite
- **Focused Regression Suite**:
  - **Command**:
    ```powershell
    .venv\Scripts\python.exe -m pytest tests/test_websocket_client.py tests/test_market_data.py tests/test_candlestick.py tests/test_freshness.py tests/test_synchronization.py tests/test_cache.py tests/test_scanner.py -v
    ```
  - **Exit Code**: `0`
  - **Result**: `569 passed in 8.06s`

- **Full Repository Test Suite**:
  - **Command**:
    ```powershell
    .venv\Scripts\python.exe -m pytest
    ```
  - **Exit Code**: `0`
  - **Result**: `1879 passed in 114.14s` (100% pass rate across entire test base)

---

## 7. Non-Negotiable Safety Checklist

| Safety Requirement | Status | Verification Detail |
| :--- | :---: | :--- |
| Public Binance Spot market data only | **PASS** | Only public kline streams `<symbol>@kline_<interval>` used; no private endpoints. |
| Zero credentials / `.env` secrets | **PASS** | No credentials accessed; `check_forbidden_credentials()` enforced; embedded URLs rejected. |
| No live trading or orders | **PASS** | Client provides read-only stream ingestion; no trading facilities exist. |
| `forward_tracking.db` untouched | **PASS** | SQLite database not accessed, written, or modified. |
| Protected directories preserved | **PASS** | `backups/`, `phase2k_trial_20261012_194456/`, `scratch/` untouched. |
| Working tree modifications preserved | **PASS** | Pre-existing unstaged files untouched; only expected milestone files modified/created. |
| No scanner or Telegram listeners started | **PASS** | No continuous runner or alert listener launched. |
| Stop after WS-2 | **PASS** | Implementation halted cleanly at WS-2 boundary; WS-3 not initiated. |

---

## 8. Summary of Changes

1. **Dependency Added**:
   - `requirements.txt`: Added `websockets>=13.0`
2. **Core Implementation**:
   - `src/websocket_client.py`: Created standalone unauthenticated Binance Spot WebSocket client (799 lines).
3. **Unit Tests**:
   - `tests/test_websocket_client.py`: Created 101 unit tests (678 lines).
4. **Documentation**:
   - `docs/websocket/WS-2_STANDALONE_CLIENT.md`: Created WS-2 architecture and verification report.
