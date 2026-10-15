# Closed-Candle WebSocket vs REST Parity Validation Report

**Validation Execution Date:** 2026-10-15<br>
**Execution Context:** Standalone bounded validation run (`scripts/validate_closed_candle_parity.py`)<br>
**Verdict:** **`PASS`** (Zero OHLCV discrepancy observed across finalized WebSocket and REST candles)

---

## 1. Executive Summary

A standalone, precision-bounded parity validation was conducted against public Binance Spot market data to verify that a genuine finalized WebSocket candlestick (`is_closed=True`) matches the official historical Binance REST candle with exact precision.

The validation script dynamically discovered eligible Binance Spot USDT pairs, randomly selected one eligible market (**`AMDBUSDT`**), subscribed to its live 1-minute WebSocket stream (**`amdbusdt@kline_1m`**), observed transport frames and forming events across the candle close boundary, captured the single finalized WebSocket candle at epoch `1792081500000`, queried the public Binance REST API by that exact open timestamp, and performed an exact `Decimal` parity comparison.

All 5 OHLCV fields and the close timestamp matched with **0 absolute delta** (`open_delta=0`, `high_delta=0`, `low_delta=0`, `close_delta=0`, `volume_delta=0`, `close_time_delta_ms=0`).

---

## 2. Market Discovery & Stream Configuration

| Attribute | Observed Value | Description / Constraint |
| :--- | :--- | :--- |
| **Discovered Symbol** | **`AMDBUSDT`** | Selected randomly from live Binance Spot exchange metadata |
| **Total Discovered Pairs** | 725 USDT pairs | Full Spot market catalog |
| **Eligible Market Count** | 482 eligible pairs | Filtered by volume, non-leveraged, and non-stablecoin constraints |
| **Discovery Duration** | 2.24s | Dynamic network discovery latency |
| **Stream Target** | `amdbusdt@kline_1m` | 1-minute Binance Kline Stream |
| **Timeframe** | `1m` | 60,000 ms duration |
| **Static Fallback Check** | **None** | No hardcoded BTCUSDT or ETHUSDT substitution occurred |

---

## 3. Real-Time Telemetry & Event Lifecycle

| Telemetry Metric | Count / State | Detail |
| :--- | :--- | :--- |
| **WebSocket Connection** | `True` | Handshake established successfully |
| **Stream State** | `STREAMING` | Reached streaming state via `MultiSymbolStreamManager` |
| **Transport Frames Received** | 7 | Transport-level network frames |
| **Raw Kline Events Received** | 7 | Parsed `WebSocketKlineEvent` messages |
| **Forming Kline Updates Observed** | 6 | Intermediate updates with `is_closed=False` (properly ignored) |
| **Finalized Candles Observed** | 1 | Confirmed closed event with `is_closed=True` |
| **Total Elapsed Duration** | 52.19s | Total wall-clock time within strict 75.0s budget |
| **Clean Shutdown** | `True` | All WebSocket connections and tasks closed cleanly |
| **Cleanup Errors** | 0 (`[]`) | Zero task leaks or hanging socket handles |

---

## 4. Exact OHLCV Parity Comparison (WebSocket vs REST)

### Candle Identifiers & Timestamps
* **WebSocket Candle Open Time:** `1792081500000`
* **REST Candle Open Time:** `1792081500000`
* **WebSocket Candle Close Time:** `1792081559999`
* **REST Candle Close Time:** `1792081559999`
* **Timestamp Delta:** `0 ms` (Exact boundary alignment)

### Numerical Parity Table (Exact `Decimal` Precision)

| Candle Field | WebSocket Value (Live Stream) | REST Value (Authoritative API) | Absolute Delta | Field Verdict |
| :--- | :--- | :--- | :--- | :---: |
| **Open Price** | `548.95` | `548.95` | `0` | **MATCH** |
| **High Price** | `548.96` | `548.96` | `0` | **MATCH** |
| **Low Price** | `547.98` | `547.98` | `0` | **MATCH** |
| **Close Price** | `547.98` | `547.98` | `0` | **MATCH** |
| **Volume** | `0.604` | `0.604` | `0` | **MATCH** |
| **Close Time** | `1792081559999` | `1792081559999` | `0 ms` | **MATCH** |

**Overall Parity Verdict:** **`PASS`**

---

## 5. Source Provenance & Anti-Self-Comparison Verification

To ensure that this test represents an authentic, independent parity verification:
1. **WebSocket Provenance:** The WebSocket candle was received in real time via `MultiSymbolStreamManager.add_listener()` listening directly to inbound frames parsed from Binance Spot stream `amdbusdt@kline_1m`.
2. **REST Provenance:** The REST candle was fetched directly from the public Binance REST endpoint (`GET /api/v3/klines`) via `CandlestickClient.get_candles(limit=5, closed_only=True, force_refresh=True)`.
3. **Independent Comparison:** The comparison was performed between the live WebSocket candle and the REST candle retrieved by matching `open_time == 1792081500000`. The test did **not** read a REST-seeded buffer candle and compare it against itself.

---

## 6. Regression Testing & Test Coverage

Before running the live validation, the entire test suite and focused parity tests were executed:

1. **Focused Parity Unit Tests (`tests/test_validate_closed_candle_parity.py`):**
   * **14 passed** in 7.01s.
   * Verified: exact parity matching, single-field mismatch detection, adjacent candle non-comparison, forming candle gating, timeout handling, REST error handling, clean teardown, and JSON serialization.
2. **Full Repository Test Suite (`pytest -q`):**
   * **2,258 passed** in 130.28s.
   * Zero failures, zero regressions across market data, signals, backtesting, recovery, risk, and portfolio modules.

---

## 7. Safety Invariants & Boundary Compliance

* **Production Scanner:** Not started (`src.scanner_runner` was never invoked).
* **Telegram:** Zero Telegram messages or notifications dispatched.
* **Trading / Execution:** Zero orders placed, zero private endpoints queried, zero API keys loaded.
* **Credentials:** No secrets read or exposed from `.env`; `check_forbidden_credentials()` enforced.
* **Production Database (`forward_tracking.db`):** Completely untouched; no queries or migrations executed; SHA-256 hash verified immutable.
* **Repository State:** All modified and untracked files preserved intact without staging, committing, pushing, or stashing.

---

## 8. Artifact Locations

* **JSON Telemetry Report:** `scratch/closed_candle_parity_report.json`
* **Markdown Audit Document:** `docs/websocket/CLOSED_CANDLE_PARITY_REPORT.md`
* **Standalone Validator Script:** `scripts/validate_closed_candle_parity.py`
* **Focused Mocked Tests:** `tests/test_validate_closed_candle_parity.py`
