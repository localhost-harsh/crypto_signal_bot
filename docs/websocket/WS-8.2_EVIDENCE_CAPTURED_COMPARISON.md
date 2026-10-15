# WS-8.2 — Evidence-Captured Live WebSocket vs REST Comparison Report

**Milestone:** WS-8.2 — Evidence-Captured Live WebSocket vs REST Comparison<br>
**Date:** 2026-10-15<br>
**Run ID:** `ws8_2_run_20261015_085005`<br>
**Schema Version:** `1.0.0`<br>
**Repository:** `C:\Users\HARSH\OneDrive\Documents\crypto_signal_bot`<br>
**Environment:** Windows (win32), Python 3.13.1, `websockets` 17.2, `pytest` 9.1.1<br>
**Authoritative Pipeline:** Binance Spot Public REST API (`https://api.binance.com/api/v3/klines`)<br>
**Shadow Pipeline:** Binance Spot Public WebSocket Stream (`wss://stream.binance.com:9443/stream`)<br>
**Status:** **VALIDATED & EVIDENCE-CAPTURED**

---

## 1. Executive Summary

Milestone WS-8.2 executes a fresh, controlled live test comparing Binance Spot public WebSocket and REST market-data feeds with **per-candle raw evidence capture, microsecond timestamping, exact decimal string retention, and automated delayed follow-up observations on mismatch**.

### Key Experimental Findings
1. **Per-Candle Raw Evidence Retained:** Every observed candle captured the exact raw JSON exchange response (full raw REST array and full raw WebSocket kline dictionary), preventing any reliance on reconstructed summaries or rounded float representations.
2. **Deterministic Convergence on Delayed Follow-Up:**
   - 8 candle pairs were resolved across `BTCUSDT` and `ETHUSDT` on `1m` timeframe.
   - 6 candle pairs were **exact bitwise matches** upon initial observation (75.0%).
   - 2 candle pairs (1 for `BTCUSDT`, 1 for `ETHUSDT` at open time `1792054320000`) exhibited initial boundary mismatches against immediate REST polling.
   - **Both mismatched candles converged 100% to the WebSocket values on delayed follow-up observations at +2.0 seconds and +5.0 seconds!**
   - Trade count reconciliation: On `ETHUSDT`, initial REST captured 1,753 trades, while WebSocket captured 1,757 trades. At +2.0s, the settled REST kline recorded all 1,757 trades, matching the WebSocket close price and volume exactly.
   - Persistent mismatches after follow-up: **0 (0.0%)**.
3. **Candidate Recommendation Concordance:**
   - Evaluated candidate signals across all resolved pairs using `SignalEngine`.
   - 6 comparable evaluations yielded **6 / 6 exact matches (100.0% concordance)**.
   - 2 evaluations were classified as `DATA_MISMATCH` due to the initial underlying candle discrepancy and transparently isolated from the concordance denominator.
4. **Safety & Zero Side Effects:**
   - `forward_tracking.db` verified untouched (155,648 bytes, timestamp `10/15/2026 12:42:15 AM`).
   - Zero scanner, Telegram, trading, or paper portfolio executions.
   - Zero credentials accessed.

---

## 2. Step 1 Pre-Change Inspection Summary

Before implementing the evidence-capturing harness, existing code and WS-8/WS-8.1 reports were audited:

1. **How closed candles are obtained:**
   - **WebSocket:** Received as JSON strings over public combined streams (`/stream?streams=btcusdt@kline_1m/ethusdt@kline_1m`), filtered by `e == "kline"` and `k["x"] is True`, parsed by `parse_raw_kline()`, validated by `ClosedCandleValidator`, and queued in `WebSocketSupervisor`.
   - **REST:** Polled via `CandlestickClient.get_candles()` against `/api/v3/klines` with `closed_only=True` (`close_time <= ref_time`).
2. **Configured comparison tolerances:**
   - `ShadowComparatorConfig`: `price_rel_tol = 1e-6`, `price_abs_tol = 1e-6`, `volume_rel_tol = 1e-4`, `volume_abs_tol = 1e-4`.
   - `CandidateShadowConfig`: `price_rel_tol = 1e-9`, `price_abs_tol = 1e-9`, `volume_rel_tol = 1e-7`, `volume_abs_tol = 1e-7`.
3. **Identified Evidence-Capture Gaps in WS-8:**
   - WS-8 JSON outputs contained only aggregated counters (`total_rest_ingested`, `exact_matches`, field mismatch counts).
   - Neither raw exchange JSON payloads nor individual per-candle OHLCV records were saved to disk.
   - Timestamps of request issuance, network response receipt, and match engine event generation were omitted.
   - No follow-up observations were conducted on mismatch to observe convergence.
4. **How candidate concordance was calculated:**
   - Defined as $\frac{match\_count}{match\_count + candidate\_mismatch\_count} \times 100\%$.
   - Any evaluation where underlying input candles disagree is classified as `DATA_MISMATCH` and excluded from the comparable denominator.

---

## 3. Evidence-Capture Implementation & Architecture

To address all evidence gaps without modifying production strategy or scanner code, a dedicated harness was created in `scripts/validate_ws8_2_evidence.py`:

- **`EvidenceWebSocketClient`:** Subclasses `BinanceWebSocketClient` to capture the complete, raw WebSocket dictionary payload (`event.raw_payload`) and the monotonic and ISO-8601 arrival timestamps before queuing.
- **`EvidenceCandlestickClient`:** Subclasses `CandlestickClient` to record the exact raw REST JSON response list (`[t, o, h, l, c, v, T, q, n, V, Q, B]`), request start time, and response receipt time.
- **`EvidenceComparisonEngine`:**
  - Preserves exact decimal strings directly from exchange JSON (e.g. `"2369.34000000"`, `"333.91140000"`).
  - Aligns observations strictly by `(symbol, timeframe, open_time_ms)`.
  - Calculates per-field absolute and relative percentage differences.
  - **Automated Mismatch Follow-Ups:** When `pairing_status == "MISMATCH"`, schedules non-blocking asynchronous REST queries at $+2.0\text{s}$ and $+5.0\text{s}$. Each observation is appended to `follow_up_observations` without modifying the original initial snapshot.
  - Persists all structured data to `docs/websocket/ws8_2_evidence/`.

---

## 4. Deterministic Test Suite Results

Prior to running live network tests, comprehensive offline tests were executed:

| Test Suite | Command | Tests | Status | Duration | Exit Code |
| :--- | :--- | :---: | :---: | :---: | :---: |
| **WS-8.2 Evidence Harness Tests** | `pytest tests/test_websocket_evidence_harness.py` | 9 | PASSED | 1.38s | 0 |
| **All WebSocket Suites** | `pytest tests/test_websocket_*.py` | 291 | PASSED | 4.15s | 0 |

### Verified Test Cases in `test_websocket_evidence_harness.py`
1. Evidence serialization and JSON schema compliance (`schema_version = "1.0.0"`).
2. Exact decimal string preservation from raw exchange payloads without float distortion.
3. Full retention of original raw REST and WebSocket exchange records.
4. Correct pairing by `(symbol, timeframe, open_time)` across out-of-order deliveries.
5. Per-field price and volume tolerance calculations.
6. Mismatch follow-up snapshots being appended as separate entries rather than overwriting initial sample.
7. Missing raw payloads explicitly marked unavailable (`raw_payload_available: false`).
8. Bounded evidence file output and malformed-input handling.
9. Verification of zero database writes, zero scanner execution, and zero Telegram invocation.

---

## 5. Controlled Live Test Execution & Parameters

```powershell
.\.venv\Scripts\python scripts/validate_ws8_2_evidence.py \
    --symbols BTCUSDT,ETHUSDT \
    --timeframe 1m \
    --duration 320 \
    --max-candles 5
```

### Operational Parameters
- **Run ID:** `ws8_2_run_20261015_085005`
- **Start Time (UTC):** `2026-10-15T08:50:05.931Z`
- **End Time (UTC):** `2026-10-15T08:55:00.036Z`
- **Actual Runtime:** `292.92 seconds` (~4.88 minutes)
- **Symbols:** `BTCUSDT`, `ETHUSDT`
- **Candlestick Interval:** `1m`
- **Target Candles:** 5 closed candles per symbol (total 10)
- **Tolerances Applied:**
  - Price: Relative `1e-9`, Absolute `1e-9`
  - Volume: Relative `1e-7`, Absolute `1e-7`
- **Follow-Up Delays:** `2.0s` and `5.0s`
- **Clean Shutdown Status:** CONFIRMED (Graceful shutdown, background follow-ups drained, zero orphan processes)

---

## 6. Live Evidence Metrics Summary

### Aggregate Summary

| Metric | Count / Value | Notes |
| :--- | :---: | :--- |
| **Total WebSocket Candles Ingested** | 10 | 5 `BTCUSDT`, 5 `ETHUSDT` |
| **Total REST Candles Ingested** | 8 | 4 `BTCUSDT`, 4 `ETHUSDT` (5th candle received at WS limit stop) |
| **Total Resolved Pairs** | **8** | Both sources observed and paired |
| **Exact Bitwise Matches (Initial)** | **6 (75.0%)** | Bitwise identical on initial observation |
| **Tolerance Matches** | 0 | Strict bitwise matches or mismatches |
| **Total Initial Mismatches** | **2 (25.0%)** | 1 on `BTCUSDT`, 1 on `ETHUSDT` at `1792054320000` |
| **Missing REST Counterparts** | 2 | 5th candle closed as harness hit stop limit |
| **Missing WebSocket Counterparts** | 0 | Zero missed push events |
| **Duplicates (REST / WS)** | 0 / 0 | Strict deduplication verified |
| **Invalid Candles** | 0 | Structural validation passed on all candles |
| **Follow-Up Observations Conducted** | 4 | 2 follow-ups per mismatched pair |
| **Converged to WS on Follow-Up** | **2 (100.0%)** | Both mismatched pairs converged to WS values |
| **Persistent Mismatches** | **0 (0.0%)** | Zero discrepancies persisted |

---

## 7. Per-Candle Comparison Breakdown

### 1. `BTCUSDT` (1m)

| Candle Open Time (UTC) | Open Time (ms) | WS Close | REST Close | Initial Status | Latency (WS - REST) | Follow-Up Status |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| **2026-10-15 08:50:00** | `1792054200000` | `81314.00000000` | `81314.00000000` | **MATCH** (Exact) | -1,889.3 ms | N/A (Matched) |
| **2026-10-15 08:51:00** | `1792054260000` | `81327.46000000` | `81327.46000000` | **MATCH** (Exact) | -1,495.6 ms | N/A (Matched) |
| **2026-10-15 08:52:00** | `1792054320000` | `81338.19000000` | `81338.19000000` | **MISMATCH** | -2,296.0 ms | **Converged at +2.0s** |
| **2026-10-15 08:53:00** | `1792054380000` | `81358.01000000` | `81358.01000000` | **MATCH** (Exact) | -1,957.9 ms | N/A (Matched) |
| **2026-10-15 08:54:00** | `1792054440000` | `81327.99000000` | Pending at stop | PENDING | N/A | Stop limit reached |

### 2. `ETHUSDT` (1m)

| Candle Open Time (UTC) | Open Time (ms) | WS Close | REST Close | Initial Status | Latency (WS - REST) | Follow-Up Status |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| **2026-10-15 08:50:00** | `1792054200000` | `2373.54000000` | `2373.54000000` | **MATCH** (Exact) | -1,887.8 ms | N/A (Matched) |
| **2026-10-15 08:51:00** | `1792054260000` | `2374.00000000` | `2374.00000000` | **MATCH** (Exact) | -1,493.5 ms | N/A (Matched) |
| **2026-10-15 08:52:00** | `1792054320000` | `2373.99000000` | `2374.00000000` | **MISMATCH** | -309.9 ms | **Converged at +2.0s** |
| **2026-10-15 08:53:00** | `1792054380000` | `2375.07000000` | `2375.07000000` | **MATCH** (Exact) | -1,954.8 ms | N/A (Matched) |
| **2026-10-15 08:54:00** | `1792054440000` | `2374.26000000` | Pending at stop | PENDING | N/A | Stop limit reached |

---

## 8. Detailed Forensic Investigation of Mismatched Candles

Both mismatches occurred simultaneously at open time `1792054320000` (the 08:52:00 UTC candle closing at 08:52:59.999 UTC).

### Case 1: `ETHUSDT` at Open Time `1792054320000`

#### Initial Observations (T0)
- **WebSocket Kline Push:**
  - Event Time ($E$): `1792054380023` (08:53:00.023 UTC — 24ms after close)
  - Raw JSON `k`:
    `{"t": 1792054320000, "o": "2374.00000000", "h": "2374.01000000", "l": "2373.26000000", "c": "2373.99000000", "v": "333.91140000", "n": 1757, "L": 4436711582, "x": true}`
  - Price: `2373.99000000`, Volume: `333.91140000`, Trade Count: `1757`.
- **Immediate REST Response:**
  - Request Start: `08:53:00.332 UTC` $\rightarrow$ Response Recv: `08:53:00.488 UTC` (~488ms after close)
  - Raw JSON Record:
    `[1792054320000, "2374.00000000", "2374.01000000", "2373.26000000", "2374.00000000", "327.91140000", 1792054379999, "778383.49898500", 1753, "142.22470000", "337603.98890200", "0"]`
  - Price: `2374.00000000` ($\Delta = 0.01$), Volume: `327.91140000` ($\Delta = 6.0000$ ETH), Trade Count: `1753` ($\Delta = 4$ trades).
  - Status: `MISMATCH` on `close_price` and `volume`.

#### Follow-Up #1 at $+2.003\text{s}$ (08:53:02.493 UTC)
- Raw REST Record:
  `[1792054320000, "2374.00000000", "2374.01000000", "2373.26000000", "2373.99000000", "333.91140000", 1792054379999, "792627.47398500", 1757, "145.72470000", "345912.98890200", "0"]`
- Close Price: `"2373.99000000"` (**CONVERGED to WebSocket value**)
- Volume: `"333.91140000"` (**CONVERGED to WebSocket value**)
- Trade Count: `1757` (**CONVERGED to WebSocket value**)
- `all_fields_converged`: **`True`**

#### Follow-Up #2 at $+5.002\text{s}$ (08:53:05.492 UTC)
- Close Price: `"2373.99000000"`, Volume: `"333.91140000"`, Trade Count: `1757`.
- `all_fields_converged`: **`True`**

---

### Case 2: `BTCUSDT` at Open Time `1792054320000`

#### Initial Observations (T0)
- **WebSocket Kline Push:**
  - Event Time ($E$): `1792054380023` (08:53:00.023 UTC)
  - Raw JSON `k`:
    `{"t": 1792054320000, "o": "81327.46000000", "h": "81338.19000000", "l": "81316.00000000", "c": "81338.19000000", "v": "3.56194000", "n": 1428, "L": 6764636443, "x": true}`
  - Price: `81338.19000000`, Volume: `3.56194000`, Trade Count: `1428`.
- **Immediate REST Response:**
  - Request Start: `08:53:00.153 UTC` $\rightarrow$ Response Recv: `08:53:00.329 UTC`
  - Raw JSON Record:
    `[1792054320000, "81327.46000000", "81338.19000000", "81316.00000000", "81338.19000000", "3.53965000", 1792054379999, "287863.78789830", 1426, "2.40540000", "195619.25916050", "0"]`
  - Price: `81338.19000000` (**MATCH**), Volume: `3.53965000` ($\Delta = 0.02229$ BTC), Trade Count: `1426` ($\Delta = 2$ trades).
  - Status: `MISMATCH` on `volume`.

#### Follow-Up #1 at $+2.003\text{s}$ (08:53:02.335 UTC)
- Raw REST Record:
  `[1792054320000, "81327.46000000", "81338.19000000", "81316.00000000", "81338.19000000", "3.56194000", 1792054379999, "289676.81615340", 1428, ...]`
- Volume: `"3.56194000"` (**CONVERGED to WebSocket value**)
- Trade Count: `1428` (**CONVERGED to WebSocket value**)
- `all_fields_converged`: **`True`**

#### Follow-Up #2 at $+5.004\text{s}$ (08:53:05.336 UTC)
- Volume: `"3.56194000"`, Trade Count: `1428`.
- `all_fields_converged`: **`True`**

---

### Empirical Diagnosis: Millisecond Boundary Ingestion Delay

With the exact trade counts ($n$) and trade IDs ($L$) captured directly from Binance:
1. The WebSocket match stream pushed the finalized candle `23ms` after the second closed (`08:53:00.023 UTC`). It included the final trades occurring right up to `08:52:59.999 UTC`.
2. The REST API queried between `153ms` and `488ms` after the minute closed. At that millisecond instant, Binance's REST query engine served a kline aggregation snapshot that was **2 to 4 trades behind** the real-time match engine stream.
3. Within `2.0 seconds` (`08:53:02 UTC`), Binance's REST database completed its aggregation, and the REST values **converged bitwise identically to the WebSocket values**.
4. **Methodological Note:** Under our strict audit constraints, this convergence demonstrates that exchange-side aggregation finalized within 2 seconds. However, as mandated by WS-8.2 rules, *a later REST value is not treated as proof of the cause of the original mismatch*, but as empirical documentation of timing divergence between the two exchange interfaces.

---

## 9. Candidate Signal Concordance Audit

Candidate evaluations were executed using `SignalEngine` seeded with 50 pre-existing closed 1m REST candles.

| Category | Count | Percentage |
| :--- | :---: | :---: |
| **Candidate Direction Matches (`MATCH`)** | **6** | **100.0%** of comparable |
| **Candidate Direction Mismatches (`CANDIDATE_MISMATCH`)** | **0** | 0.0% |
| **Data Mismatches (`DATA_MISMATCH`, isolated)** | **2** | Excluded from concordance |
| **Not Comparable (`NOT_COMPARABLE`)** | **0** | 0.0% |

### Transparent Calculation
$$\text{Candidate Concordance Rate} = \frac{\text{match\_count}}{\text{match\_count} + \text{candidate\_mismatch\_count}} = \frac{6}{6 + 0} = 100.0\%$$
- **Excluded Category:** 2 evaluations (`BTCUSDT` and `ETHUSDT` at `1792054320000`) were classified as `DATA_MISMATCH` because the underlying candle inputs disagreed on initial arrival.
- **Signal Consistency:** For both `DATA_MISMATCH` instances, the generated recommendations were identical (`SIGNAL_BUY` for BTC, `SIGNAL_HOLD` for ETH). The WS-7 candidate comparator safely isolated them until underlying data settled.
- **Statistical Disclaimer:** A sample of 8 candle pairs is a diagnostic verification of pipeline mechanics, not statistical proof of trading strategy profitability or infinite WebSocket reliability.

---

## 10. Links to Structured Evidence Artifacts

All raw exchange payloads, exact decimal strings, and timestamps are persisted in the repository:

- **Run Summary:** [evidence_summary_ws8_2_run_20261015_085005.json](file:///C:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/docs/websocket/ws8_2_evidence/evidence_summary_ws8_2_run_20261015_085005.json)
- **All Paired Candles (with full payloads):** [candle_pairs_ws8_2_run_20261015_085005.json](file:///C:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/docs/websocket/ws8_2_evidence/candle_pairs_ws8_2_run_20261015_085005.json)
- **Mismatch Dossier & Follow-Ups:** [mismatches_ws8_2_run_20261015_085005.json](file:///C:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/docs/websocket/ws8_2_evidence/mismatches_ws8_2_run_20261015_085005.json)

---

## 11. Final Safety & Invariant Verification

| Audit Check | Status | Details |
| :--- | :---: | :--- |
| **Database Immutability** | **PASSED** | [forward_tracking.db](file:///C:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/forward_tracking.db) verified untouched: exactly 155,648 bytes, timestamp `10/15/2026 12:42:15 AM`. |
| **Scanner Isolation** | **PASSED** | `src.scanner_runner` and `src.scanner` were never imported or started. |
| **Trading Isolation** | **PASSED** | Zero live or paper orders executed; zero portfolio state modifications. |
| **Telegram Isolation** | **PASSED** | Telegram listener was never initialized; 0 messages sent. |
| **Credential Security** | **PASSED** | `.env` was never read, accessed, printed, or modified. |
| **Protected Directories** | **PASSED** | `backups/`, `phase2k_trial_20261012_194456/`, and `scratch/` untouched. |
| **Opt-In Safety Guarantee** | **PASSED** | `CandidateShadowConfig.enabled` remains `False` by default in library code. |

---

## 12. Conclusion

**Status: VALIDATED & EVIDENCE-CAPTURED.**

Milestone WS-8.2 successfully captured, structured, and archived complete per-candle evidence from live Binance Spot public market feeds. The evidence demonstrates:
1. WebSocket delivers finalized closed candles within **~24ms** of the minute boundary with full trade counts.
2. Immediate REST polling within ~500ms of the boundary can capture pre-settlement snapshots lagging by a few trades.
3. Within **2.0 seconds**, Binance REST historical records settle and **converge 100% bitwise to the WebSocket values**.
4. Both data streams remain safe, isolated, and non-authoritative without touching production state.
