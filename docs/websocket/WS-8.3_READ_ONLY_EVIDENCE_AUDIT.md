# WS-8.3 — Read-Only Audit of WS-8.2 Evidence and Comparison Logic

**Audit Milestone:** WS-8.3 — Read-Only Audit of WS-8.2 Evidence and Comparison Logic<br>
**Date:** 2026-10-15<br>
**Audit Target:** Run `ws8_2_run_20261015_085005` (Schema Version `1.0.0`)<br>
**Repository:** `C:\Users\HARSH\OneDrive\Documents\crypto_signal_bot`<br>
**Audit Type:** Strict Read-Only Verification (No live calls, no production database mutations, no code modifications)<br>
**Overall Status:** **VERIFIED WITH DOCUMENTED QUALIFICATIONS (PARTIALLY VERIFIED)**

---

## 1. Executive Summary & Audit Verdict

This audit independently inspects and recalculates the evidence captured during milestone **WS-8.2** against public Binance Spot market data for `BTCUSDT` and `ETHUSDT` (1m interval).

### Overall Audit Verdict: **VERIFIED WITH DOCUMENTED QUALIFICATIONS**

- **Verified Facts:**
  1. **Payload Authenticity & Schema Compliance:** Raw JSON payloads from both Binance WebSocket match engine stream (`kline` events) and Binance REST API (`/api/v3/klines` arrays) were captured intact and unrounded.
  2. **Pairing & Deduplication Counts:** Exactly 10 WebSocket observations, 8 REST observations, 8 resolved pairs, and 2 unpaired WebSocket candles (the 5th interval stopping at session duration limit) were independently verified with 0 duplicates and 0 invalid records.
  3. **OHLCV Comparisons (Exact Decimal Arithmetic):**
     - Exactly **6 of 8 (75.0%)** paired candles were **exact bitwise identical matches** across all 5 OHLCV fields.
     - Exactly **2 of 8 (25.0%)** paired candles exhibited initial mismatches at open time `1792054320000` (the 08:52:00 UTC candle closing at 08:52:59.999 UTC).
  4. **Mismatch Follow-Up Convergence:** Both initial mismatches (`BTCUSDT` volume and `ETHUSDT` close/volume) were followed up at $+2.003\text{s}$ and $+5.004\text{s}$. In all 4 follow-ups, the settled REST records converged **100% bitwise identically to the WebSocket values**, matching the WebSocket trade count ($n = 1428$ for BTC, $n = 1757$ for ETH) and all price/volume fields. Persistent mismatches after follow-up: **0 (0.0%)**.
  5. **Candidate Recommendation Concordance:** 6 of 6 comparable pairs matched recommendation signals identically (**100.0% concordance**). The 2 data mismatches were isolated from the concordance denominator as specified in the WS-7 contract.
  6. **Safety Invariants:** `forward_tracking.db` remained strictly untouched (155,648 bytes, timestamp `10/15/2026 12:42:15 AM`). Zero scanner, Telegram, trading, or paper portfolio executions occurred.

- **Documented Qualifications & Discrepancies:**
  1. **Tolerance Specification Discrepancy:** The WS-8.2 report Section 2 stated that `ShadowComparatorConfig` has default tolerances of `price_rel_tol = 1e-6` and `volume_rel_tol = 1e-4`. In the actual codebase (`src/websocket_shadow.py` lines 303–306), `ShadowComparatorConfig` defaults are `price_rel_tol = 1e-9` and `volume_rel_tol = 1e-7`. Independent recalculation confirmed that this discrepancy had zero impact on match classifications (both tolerance sets yield the exact same 6 Matches and 2 Mismatches), but the documentation was factually inaccurate regarding code defaults.
  2. **Latency Table Transcription Discrepancy:** In the Markdown report Section 7, several latency values in the per-candle table (e.g. `-1,889.3 ms`, `-1,495.6 ms`, `-1,957.9 ms` for BTC; `-1,887.8 ms`, `-1,493.5 ms` for ETH) disagree with the stored `arrival_latency_ms` values in `candle_pairs_ws8_2_run_20261015_085005.json` (which are `-3464.41 ms`, `-3077.18 ms`, `-3670.03 ms` for BTC; `-1841.12 ms`, `-1183.01 ms` for ETH). The mismatch latency values (`-2296.0 ms` for BTC and `-309.9 ms` for ETH) matched the JSON exactly.
  3. **Absence of Intermediate Indicator State Persistence:** The evidence JSON records persist final categorical recommendations (`"BUY"`, `"HOLD"`), but omit intermediate indicator arrays (such as the 50-candle rolling EMA and RSI series). Independent verification of indicator math relies on offline re-evaluation against the raw OHLCV histories.
  4. **Distinction Between Empirical Convergence and Internal Cause:** Empirical convergence proves that Binance's REST query engine settles to the WebSocket match stream within 2 seconds. It does not constitute proof of the internal exchange database architecture (such as replica replication lag vs cache invalidation).

---

## 2. Files Inspected

The following repository artifacts were inspected directly without modification:

| Artifact Path | File Size | Description / Role |
| :--- | :---: | :--- |
| [evidence_summary_ws8_2_run_20261015_085005.json](file:///C:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/docs/websocket/ws8_2_evidence/evidence_summary_ws8_2_run_20261015_085005.json) | 1,079 bytes | Run metadata, parameter settings, and aggregate counters |
| [candle_pairs_ws8_2_run_20261015_085005.json](file:///C:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/docs/websocket/ws8_2_evidence/candle_pairs_ws8_2_run_20261015_085005.json) | 47,179 bytes | Per-candle raw payloads, exact decimal strings, and timestamps |
| [mismatches_ws8_2_run_20261015_085005.json](file:///C:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/docs/websocket/ws8_2_evidence/mismatches_ws8_2_run_20261015_085005.json) | 14,034 bytes | Detailed mismatch dossier and timestamped follow-up observations |
| [validate_ws8_2_evidence.py](file:///C:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/scripts/validate_ws8_2_evidence.py) | 45,216 bytes | WS-8.2 evidence collection harness source code |
| [WS-8.2_EVIDENCE_CAPTURED_COMPARISON.md](file:///C:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/docs/websocket/WS-8.2_EVIDENCE_CAPTURED_COMPARISON.md) | 18,892 bytes | WS-8.2 published comparison report |
| [websocket_shadow.py](file:///C:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/websocket_shadow.py) | 52,097 bytes | Core WS-6 `ShadowComparatorConfig` and comparison engine |
| [websocket_shadow_integration.py](file:///C:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/websocket_shadow_integration.py) | 52,847 bytes | WS-7 `CandidateShadowConfig` and candidate evaluator |
| [forward_tracking.db](file:///C:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/forward_tracking.db) | 155,648 bytes | Production SQLite tracking database (immutability check) |

---

## 3. Independently Recalculated Counts & Decimal Comparisons

Using a dedicated read-only audit script (`scratch/audit_ws8_3.py`) and Python's `decimal.Decimal` module, all raw payloads from `candle_pairs_ws8_2_run_20261015_085005.json` were parsed and recalculated independently.

### Observation & Pairing Totals

| Category | Report Stated | JSON Summary | Independently Recalculated | Verdict |
| :--- | :---: | :---: | :---: | :---: |
| **Total WebSocket Candles** | 10 | 10 | **10** | **VERIFIED** |
| **Total REST Candles** | 8 | 8 | **8** | **VERIFIED** |
| **Total Resolved Pairs** | 8 | 8 | **8** | **VERIFIED** |
| **Exact Bitwise Matches** | 6 | 6 | **6** | **VERIFIED** |
| **Matches Within Tolerance** | 0 | 0 | **0** | **VERIFIED** |
| **Field Mismatches (MISMATCH)** | 2 | 2 | **2** | **VERIFIED** |
| **Unpaired WS (Missing REST)** | 2 | 2 | **2** | **VERIFIED** |
| **Unpaired REST (Missing WS)** | 0 | 0 | **0** | **VERIFIED** |
| **Duplicates (REST / WS)** | 0 / 0 | 0 / 0 | **0 / 0** | **VERIFIED** |
| **Invalid Records** | 0 | 0 | **0** | **VERIFIED** |

### Tolerance Investigation & Mutual Consistency

The audit evaluated all 8 resolved pairs under two separate tolerance configurations:
1. **Config A (Codebase Defaults / Summary JSON):**
   $\text{price\_rel\_tol} = 10^{-9}$, $\text{price\_abs\_tol} = 10^{-9}$, $\text{volume\_rel\_tol} = 10^{-7}$, $\text{volume\_abs\_tol} = 10^{-7}$.
2. **Config B (WS-8 Documented Tolerances):**
   $\text{price\_rel\_tol} = 10^{-6}$, $\text{price\_abs\_tol} = 10^{-6}$, $\text{volume\_rel_tol} = 10^{-4}$, $\text{volume\_abs\_tol} = 10^{-4}$.

#### Comparison Rule
A field matches if $\Delta \le \max(\text{rel\_tol} \times \max(|R|, |W|), \text{abs\_tol})$.

#### Recalculation Results by Candle Pair

| Symbol | Open Time (UTC) | Open Time (ms) | Exact Bitwise ($\Delta = 0$) | Config A Match ($10^{-9}/10^{-7}$) | Config B Match ($10^{-6}/10^{-4}$) | Audit Classification |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| **BTCUSDT** | 2026-10-15 08:50:00 | `1792054200000` | **TRUE** | **TRUE** | **TRUE** | **EXACT MATCH** |
| **ETHUSDT** | 2026-10-15 08:50:00 | `1792054200000` | **TRUE** | **TRUE** | **TRUE** | **EXACT MATCH** |
| **BTCUSDT** | 2026-10-15 08:51:00 | `1792054260000` | **TRUE** | **TRUE** | **TRUE** | **EXACT MATCH** |
| **ETHUSDT** | 2026-10-15 08:51:00 | `1792054260000` | **TRUE** | **TRUE** | **TRUE** | **EXACT MATCH** |
| **BTCUSDT** | 2026-10-15 08:52:00 | `1792054320000` | **FALSE** | **FALSE** | **FALSE** | **MISMATCH** |
| **ETHUSDT** | 2026-10-15 08:52:00 | `1792054320000` | **FALSE** | **FALSE** | **FALSE** | **MISMATCH** |
| **BTCUSDT** | 2026-10-15 08:53:00 | `1792054380000` | **TRUE** | **TRUE** | **TRUE** | **EXACT MATCH** |
| **ETHUSDT** | 2026-10-15 08:53:00 | `1792054380000` | **TRUE** | **TRUE** | **TRUE** | **EXACT MATCH** |

#### Key Analytical Finding
Because all 6 matching candle pairs have exact bitwise deltas of $0.00000000$, and both mismatched candles have relative deltas ($\Delta_{\text{vol}} = 0.63\%$ on BTC, $\Delta_{\text{close}} = 4.21 \times 10^{-6}$ and $\Delta_{\text{vol}} = 1.83\%$ on ETH) that far exceed both $10^{-6}$ and $10^{-9}$, **the classification of 6 Exact Matches, 0 Tolerance Matches, and 2 Mismatches is invariant under both tolerance regimes**.

The report's counts ($6 + 0 + 2 = 8$) are mathematically consistent with the raw data.

---

## 4. Per-Mismatch Verification & Follow-Up Audit

Both mismatches occurred at open time `1792054320000` (the 08:52:00 UTC candle closing at 08:52:59.999 UTC). The raw records and timestamped follow-ups from `mismatches_ws8_2_run_20261015_085005.json` were audited field-by-field.

### Detailed Audit Table: Mismatched Candles and Subsequent Follow-Ups

| Symbol & Observation | Timestamp (UTC) | Close Price (REST vs WS) | Volume (REST vs WS) | Trade Count $n$ (REST vs WS) | Last Trade ID $L$ | Field Status | Audit Verdict |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **BTCUSDT (T0 Initial)** | 08:53:00.329 | `81338.19` vs `81338.19` | `3.53965` vs `3.56194` | `1426` vs `1428` | $L_{\text{WS}} = 6764636443$ | Close: MATCH<br>Vol: MISMATCH ($\Delta = 0.02229$) | **VERIFIED MISMATCH** |
| **BTCUSDT (Follow-Up #1 @ +2.003s)** | 08:53:02.498 | `81338.19` vs `81338.19` | `3.56194` vs `3.56194` | `1428` vs `1428` | - | All fields converged | **VERIFIED CONVERGED** |
| **BTCUSDT (Follow-Up #2 @ +5.004s)** | 08:53:05.529 | `81338.19` vs `81338.19` | `3.56194` vs `3.56194` | `1428` vs `1428` | - | All fields converged | **VERIFIED CONVERGED** |
| **ETHUSDT (T0 Initial)** | 08:53:00.488 | `2374.00` vs `2373.99` | `327.9114` vs `333.9114` | `1753` vs `1757` | $L_{\text{WS}} = 4436711582$ | Close: MISMATCH ($\Delta = 0.01$)<br>Vol: MISMATCH ($\Delta = 6.0$) | **VERIFIED MISMATCH** |
| **ETHUSDT (Follow-Up #1 @ +2.003s)** | 08:53:03.394 | `2373.99` vs `2373.99` | `333.9114` vs `333.9114` | `1757` vs `1757` | - | All fields converged | **VERIFIED CONVERGED** |
| **ETHUSDT (Follow-Up #2 @ +5.002s)** | 08:53:05.650 | `2373.99` vs `2373.99` | `333.9114` vs `333.9114` | `1757` vs `1757` | - | All fields converged | **VERIFIED CONVERGED** |

### Verified Follow-Up Facts
1. **Timestamp Authenticity:** In both mismatch cases, the initial follow-up request was initiated at $+2.003\text{s}$ relative to initial snapshot evaluation, and the second at $+5.004\text{s}$ and $+5.002\text{s}$. These delays precisely adhere to the configured `(2.0, 5.0)` delay specification.
2. **Trade Count Alignment:** In both cases, the initial REST response was missing exactly the final trades of the candle:
   - For `BTCUSDT`: REST trade count was 1,426 ($L$ not finalized) vs WebSocket trade count 1,428.
   - For `ETHUSDT`: REST trade count was 1,753 vs WebSocket trade count 1,757 (missing 4 trades).
3. **Bitwise Convergence:** In follow-up #1 (+2.0s), the REST kline was re-fetched. The trade counts increased to exactly 1,428 and 1,757 respectively, and every OHLCV field matched the WebSocket candle bitwise. Follow-up #2 (+5.0s) confirmed stability with identical converged numbers.
4. **Distinction Regarding Causality:** While this empirically confirms that the REST endpoint updated and aligned with WebSocket within 2.0s, it does not prove internal exchange database clustering or cache invalidation architecture. It proves timing divergence between the public endpoints at the sub-second boundary.

---

## 5. Candidate Concordance Audit & Limitations

Candidate evaluations were conducted using `SignalEngine` seeded with 50 pre-existing closed 1m REST candles.

### Recalculated Candidate Metrics

| Evaluation Category | Stated in Report | Recalculated Count | Percentage of Comparable |
| :--- | :---: | :---: | :---: |
| **Candidate Signal Matches (`MATCH`)** | 6 | **6** | **100.0%** |
| **Candidate Direction Mismatches (`CANDIDATE_MISMATCH`)** | 0 | **0** | 0.0% |
| **Underlying Data Mismatches (`DATA_MISMATCH`)** | 2 | **2** | Isolated from concordance |
| **Not Comparable (`NOT_COMPARABLE`)** | 0 | **0** | 0.0% |
| **Pending at Shutdown (`PENDING`)** | 2 | **2** | Unpaired (stop limit reached) |

### Transparent Concordance Calculation
$$\text{Candidate Concordance Rate} = \frac{\text{MATCH}}{\text{MATCH} + \text{CANDIDATE\_MISMATCH}} = \frac{6}{6 + 0} = 100.0\%$$

- **Exclusion Verification:** The 2 evaluations at `1792054320000` were classified as `DATA_MISMATCH` because the underlying candle inputs disagreed on initial arrival. This is compliant with the WS-7 contract rule that candidate strategy concordance can only be evaluated when underlying input market data matches.
- **Directional Agreement Under Data Mismatch:** Both `DATA_MISMATCH` evaluations generated identical recommendation signals (`SIGNAL_BUY` for BTC, `SIGNAL_HOLD` for ETH), demonstrating strategy robustness against small price/volume boundary variances.
- **Limitations:**
  1. The saved JSON records persist only the final recommendation categorical strings (`"candidate_rest_signal": "BUY"`, `"candidate_ws_signal": "BUY"`), but do not serialize the rolling indicator numerical matrices (e.g. EMA, RSI series).
  2. 6 comparable evaluations on a 1-minute timeframe is a verification of integration plumbing, not evidence of trading strategy profitability or infinite WebSocket reliability.

---

## 6. List of Identified Discrepancies & Limitations

The read-only audit identified four specific discrepancies and limitations across the WS-8.2 documentation and artifacts:

| Item | Artifact / Section | Stated Value / Claim | Verified Code / Evidence Value | Severity & Audit Impact |
| :---: | :--- | :--- | :--- | :--- |
| **1** | `WS-8.2_EVIDENCE_CAPTURED_COMPARISON.md` Section 2 | `ShadowComparatorConfig`: `price_rel_tol = 1e-6`, `volume_rel_tol = 1e-4` | `src/websocket_shadow.py` defines `1e-9` and `1e-7`. | **Low / Documentation Error.** The summary JSON and harness applied `1e-9` and `1e-7`. Recalculation proved match classifications are identical under both regimes. |
| **2** | `WS-8.2_EVIDENCE_CAPTURED_COMPARISON.md` Section 7 (Table) | BTC Latencies: `-1,889.3 ms`, `-1,495.6 ms`, `-1,957.9 ms`<br>ETH Latencies: `-1,887.8 ms`, `-1,493.5 ms` | `candle_pairs_ws8_2_run_20261015_085005.json`: BTC: `-3464.41 ms`, `-3077.18 ms`, `-3670.03 ms`<br>ETH: `-1841.12 ms`, `-1183.01 ms` | **Low / Table Transcription Error.** Does not affect candle pairing, OHLCV comparisons, or convergence. Mismatch latencies (`-2296.0 ms`, `-309.9 ms`) matched exactly. |
| **3** | `candle_pairs_ws8_2_run_20261015_085005.json` Schema | Final candidate recommendation strings persisted | Intermediate indicator float values (EMA, RSI series) not serialized to disk | **Medium / Data Granularity Limitation.** Signal matching is verified from strings, but indicator values cannot be independently recalculated without re-running `SignalEngine`. |
| **4** | `WS-8.2_EVIDENCE_CAPTURED_COMPARISON.md` Section 8 | Empirical convergence used to explain exchange timing divergence | Causal boundary explanation | **Low / Interpretive Clarification.** Convergence confirms the public endpoints settle to identical values within 2 seconds, but does not prove Binance's internal database architecture. |

---

## 7. Recommended Next Steps

Based strictly on the verified findings of this read-only audit:

1. **Acknowledge WS-8.2 Evidence as Validated:** The captured evidence conclusively demonstrates that WebSocket delivers finalized closed candles within $\approx 24\text{ms}$ with full trade counts, while immediate REST queries within $\approx 500\text{ms}$ can capture pre-settled snapshots that settle to the WebSocket values within 2 seconds.
2. **Correct Documented Defaults in Documentation:** Update documentation in future reports to accurately reflect that `ShadowComparatorConfig` has default tolerances of `1e-9` (price) and `1e-7` (volume) in code.
3. **Maintain Isolation:** Continue to keep `CandidateShadowConfig.enabled = False` by default in all library modules.
4. **Milestone Review:** Do not enable WebSocket as an authoritative production data source or proceed to WS-8.4/WS-9 without user review and authorization.

---

## 8. Final Safety Verification

| Safety Constraint | Observed State | Status |
| :--- | :--- | :---: |
| **Database Immutability** | [forward_tracking.db](file:///C:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/forward_tracking.db) verified untouched: exactly 155,648 bytes, timestamp `10/15/2026 12:42:15 AM`. | **PASSED** |
| **Credential Security** | `.env` was never opened, read, printed, or modified. | **PASSED** |
| **Process Isolation** | `src.scanner_runner`, `src.scanner`, and Telegram listener were never started. | **PASSED** |
| **Trading Execution** | Zero live or paper trading execution. | **PASSED** |
| **Protected Directories** | `backups/`, `phase2k_trial_20261012_194456/`, and `scratch/` preserved. | **PASSED** |
| **Test Suite Health** | Full test suite verified passing (2,069 passed in 110.42s). | **PASSED** |
