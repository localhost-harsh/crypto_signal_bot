# Forward-Validation Operations Protocol (SQLite Backend)

**Target System:** `crypto_signal_bot`<br>
**Authoritative Backend:** SQLite (`forward_tracking.db`)<br>
**Archived Reference State:** JSON (`forward_tracking_state.json`)<br>
**Safety Classification:** Level 1 — Bounded Read/Write (Zero Live Order Capability)
**Protocol Version:** Milestone 4.50 FINAL (Operations Hardening & Freeze)

---

## 1. Executive Summary & Review Thresholds

The **Forward-Validation Operations Protocol** defines the standard operating procedures for conducting controlled, repeatable forward paper-trading validation sessions using the production SQLite backend (`forward_tracking.db`).

### Primary Objectives:
1. **Operational Rigor:** Maintain disciplined, repeatable, and non-destructive validation passes.
2. **Persistence Integrity:** Ensure atomic state transitions, zero orphan trades, and strict isolation between Filtered and Baseline portfolios.
3. **Statistical Sample Collection:** Accumulate continuous forward paper-trading data until reaching formal review thresholds.

### Formal Review Thresholds (Non-Negotiable):
- **Continuous Calendar Duration:** $\ge \mathbf{30}$ continuous calendar days of forward operation.
- **Completed Sample Size:** $\ge \mathbf{100}$ completed trades in the Filtered portfolio and $\ge \mathbf{100}$ completed trades in the Baseline portfolio.

> [!WARNING]
> **Mandatory Scientific Notice:**
> These targets are **review eligibility thresholds**, **NOT** proof of edge or profitability. Achieving $N \ge 100$ and $30+$ days allows statistically sound evaluation; it does not guarantee that the strategy will be profitable.

---

## 2. Operator Safety Guardrails

Every operator must adhere strictly to the following safety constraints:

1. **Zero Live Trading Capability:**
   The scanner communicates exclusively with public Binance Spot REST endpoints (`/api/v3/ticker/price`, `/api/v3/klines`, `/api/v3/ticker/24hr`). No private account keys, authentication tokens, or order placement endpoints exist or may be added.
2. **Read-Only Audit Isolation:**
   All pre-run and post-run inspections must connect to SQLite in read-only mode (`mode=ro`) or use the audited protocol tool (`scripts/audit_protocol.py`).
3. **Legacy JSON Freeze:**
   `forward_tracking_state.json` is frozen. Its SHA-256 checksum (`bf6f52e96ef3d0aa391f42b7bb23d204ee0af8d908973c4893e5634a846fcd72`) must remain identical across all sessions.
4. **Preservation of Artifacts:**
   Never modify or remove `backups/`, `phase2k_trial_20261012_194456/`, or `scratch/`.
5. **No Parameter Relaxation:**
   Never relax entry thresholds, indicators, or multi-factor filters in an attempt to generate more signals. Strategy rules remain frozen.
6. **Watchlist Scope Limitation:**
   > [!IMPORTANT]
   > The three-symbol validation configuration (`BTCUSDT,ETHUSDT,SOLUSDT`) is a bounded validation universe. It does **not** validate the automatic discovery service or scanning across the full Binance Spot USDT market.

---

## 3. Operator Session Checklist

For every validation pass, follow this three-phase checklist in exact chronological order:

```mermaid
flowchart TD
    A[Start Session] --> B[Phase 1: Pre-Run Safety Gate & Snapshot]
    B --> C{Pre-Run Passed?}
    C -->|No| D[STOP: Fail Closed / Investigate]
    C -->|Yes| E[Phase 2: Authorized Scanner Pass]
    E --> F[Phase 3: Post-Run Integrity & Reconcile]
    F --> G{Post-Run Passed?}
    G -->|No| H[STOP: Tag Incident / Restore Backup]
    G -->|Yes| I[Session Complete: Log Metrics]
```

---

### Phase 1: Pre-Run Safety Gate & Backup

Before executing any scanner pass, perform the following verification steps:

- [ ] **Step 1.1: Verify No Competing Processes**
  Confirm that no background python scanner or Telegram listener process is active:
  ```powershell
  tasklist | findstr /i python
  ```
- [ ] **Step 1.2: Check Dynamic Closed-Candle Cursor**
  Query the dynamic per-symbol/timeframe closed-candle cursor stored in `forward_tracking.db`:
  ```powershell
  .venv\Scripts\python.exe scripts/audit_protocol.py --cursor --symbol BTCUSDT --timeframe 1h
  ```
  *Rules for Candle Closure:*
  1. Do **not** use global `MAX(candle_close_time)` across mixed symbols or timeframes; check the target pair specifically.
  2. The next candidate candle must be **fully closed** on Binance Spot (`candle.is_closed == True`).
  3. The candle close timestamp must be strictly greater than the stored cursor: `candle.close_time > stored_cursor_ms`.
  4. Wall-clock time must satisfy `now_ms >= candle.close_time`. Do **not** claim a candle is closed merely because a timestamp is later than a stored timestamp. If a candle is currently forming, **DO NOT RUN**.
- [ ] **Step 1.3: Run Automated Pre-Run Audit, Hot Backup & Snapshot**
  Execute the protocol audit tool to verify database integrity, foreign keys, JSON hash, create an online collision-safe hot backup, and persist an atomic pre-run snapshot:
  ```powershell
  .venv\Scripts\python.exe scripts/audit_protocol.py --pre-run
  ```
  *Ensure the output concludes with `FINAL AUDIT VERDICT: PASS — SAFE FOR OPERATION` and that both the backup (`backups/*.db`) and snapshot (`backups/.pre_run_snapshot.json`) are confirmed.*

---

### Phase 2: Controlled Scan Execution (Authorized Runs Only)

Only after Phase 1 passes with zero warnings, execute a single bounded scan pass:

- [ ] **Step 2.1: Run Controlled Bounded Scan**
  Execute the verified scanner runner module with explicit SQLite backend parameters:
  ```powershell
  .venv\Scripts\python.exe -m src.scanner_runner `
      --forward-tracking-backend sqlite `
      --forward-tracking-db forward_tracking.db `
      --symbols BTCUSDT,ETHUSDT,SOLUSDT `
      --timeframe 1h `
      --iterations 1 `
      --multi-factor-filter
  ```
  *(Parameter details are documented in Section 4 below).*

---

### Phase 3: Post-Run Integrity & Accounting Verification

Immediately after the scanner completes its single iteration:

- [ ] **Step 3.1: Run Automated Post-Run Snapshot Reconciliation**
  Execute post-run audit to verify database invariants, compare deltas against the pre-run snapshot, and verify existing trade persistence:
  ```powershell
  .venv\Scripts\python.exe scripts/audit_protocol.py --post-run
  ```
- [ ] **Step 3.2: Inspect Portfolio Summary & Sample Size Progress**
  ```powershell
  .venv\Scripts\python.exe scripts/audit_protocol.py --summary
  ```
- [ ] **Step 3.3: Inspect Active Position Risk Report (Safe Cleanup)**
  ```powershell
  .venv\Scripts\python.exe -c "
  from src.position_risk import get_active_positions_risk_report, format_active_positions_risk_report
  from src.forward_tracking import create_forward_tracking_manager, BACKEND_SQLITE
  mgr = create_forward_tracking_manager(backend=BACKEND_SQLITE, db_path_or_url='forward_tracking.db', acquire_lock=False)
  try:
      report = get_active_positions_risk_report(mgr.backend)
      print(format_active_positions_risk_report(report))
  finally:
      mgr.close()
  "
  ```
- [ ] **Step 3.4: Verify Record-Count Invariants**
  Confirm that `COUNT(paper_trades) == 2 * COUNT(signal_evaluations)` and that no orphan records or contaminated rejected records were created.

---

## 4. Exact Command Specifications

### 4.1 Read-Only Audit Commands

| Command Purpose | Exact Shell Command | Write Target |
| :--- | :--- | :---: |
| **Pre-Run Audit + Collision-Safe Backup + Snapshot** | `.venv\Scripts\python.exe scripts/audit_protocol.py --pre-run` | `backups/*.db` & `backups/.pre_run_snapshot.json` only |
| **Dynamic Candle Cursor Inspection** | `.venv\Scripts\python.exe scripts/audit_protocol.py --cursor` | **Strictly Read-Only** |
| **Target Pair Cursor Inspection** | `.venv\Scripts\python.exe scripts/audit_protocol.py --cursor --symbol <SYM> --timeframe <TF>` | **Strictly Read-Only** |
| **Post-Run Integrity & Snapshot Delta Check** | `.venv\Scripts\python.exe scripts/audit_protocol.py --post-run` | **Strictly Read-Only** |
| **Progress & Duration Summary** | `.venv\Scripts\python.exe scripts/audit_protocol.py --summary` | **Strictly Read-Only** |
| **Forward Tracking Manager Report** | `.venv\Scripts\python.exe -m src.scanner_runner --forward-tracking-backend sqlite --forward-tracking-db forward_tracking.db --forward-tracking-summary` | **Strictly Read-Only** |

### 4.2 Scanner Execution Command (Future Authorized Scans Only)

```powershell
.venv\Scripts\python.exe -m src.scanner_runner `
    --forward-tracking-backend sqlite `
    --forward-tracking-db forward_tracking.db `
    --symbols BTCUSDT,ETHUSDT,SOLUSDT `
    --timeframe 1h `
    --iterations 1 `
    --multi-factor-filter
```

#### Detailed Flag Rationale:
- `src.scanner_runner`: The authoritative scanner entry point containing CLI parsing and wiring.
- `--forward-tracking-backend sqlite`: Explicitly binds to SQLite persistence (fails closed if misconfigured).
- `--forward-tracking-db forward_tracking.db`: Target SQLite database.
- `--symbols BTCUSDT,ETHUSDT,SOLUSDT`: Comma-separated list of symbols (matches validator syntax).
- `--timeframe 1h`: Single timeframe string (multi-timeframe strings are rejected by validation).
- `--iterations 1`: Enforces single-cycle bounded execution. Prevents runaway background loops.
- `--multi-factor-filter`: Activates the MultiFactorEngine quality gate to score and filter candidate signals.

---

## 5. Lifecycle Mechanics & Edge Handling

### 5.1 Processing Open Positions When Zero New Signals Occur
As verified in [`tests/test_independent_outcome_processing.py`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/tests/test_independent_outcome_processing.py):
- Even if **zero** new candidate signals appear during a scan pass, `update_outcomes()` retrieves all open records (`PENDING_FILL` and `ACTIVE`).
- Any `PENDING_FILL` record whose eligible next closed candle has arrived transitions to `ACTIVE` at `NEXT_BAR_OPEN` (`fill_price = bar.open_price * (1 ± slippage)`).
- Any `ACTIVE` record whose price breached stop loss, take profit, or maximum expiry (48 bars) transitions to `RESOLVED` / `EXPIRED`.
- If no eligible next candle has closed yet, open positions remain safely untouched.

### 5.2 Restart Safety & Persistence Across Restarts
To verify that SQLite data persists across process restarts **without modifying production records**:
1. Open a connection in read-only mode (`mode=ro`), record table counts and open trade IDs.
2. Terminate the Python process completely.
3. Launch a new Python process connecting in read-only mode.
4. Verify that table counts, trade statuses, fill prices, and bars observed match exactly.
*(Automated test coverage for this guarantee is verified in `test_10_state_persists_correctly_after_closing_and_reopening`)*.

### 5.3 Error Handling & Interruption Recovery
- **ACID Transactions:** All database updates occur inside atomic SQLite transactions. If a process is terminated mid-cycle (e.g. `Ctrl+C`, network failure), SQLite rolls back uncommitted changes automatically.
- **Idempotency:** Re-running a scan cycle on the same closed candles will not produce duplicate fills, duplicate trade records, or mutated P&L.
- **Primary Key Deduplication:** `signal_evaluations` uses `{symbol}_{timeframe}_{candle_close_time}_{direction}` as primary key, preventing duplicate candidate insertion.

### 5.4 Durable Idempotent Candle Progression (`last_observed_candle_close_ms`)
To eliminate the risk of duplicate bar counting or premature trade expiry when re-scanning candles or executing back-to-back iterations:
- Each active record tracks `last_observed_candle_close_ms` (and `baseline_last_observed_candle_close_ms`).
- In `update_outcomes()`, candles are sorted chronologically and filtered: only candles with `candle.close_time > rec.last_observed_candle_close_ms` are evaluated.
- When an active position evaluates an eligible closed candle, `last_observed_candle_close_ms` is updated to that candle's `close_time` and persisted immediately.
- **Zero-Migration Storage:** The marker is serialized within the existing `execution_assumptions` JSON column in `signal_evaluations` (and JSON state files), ensuring 100% backward compatibility without modifying the production SQLite schema.
- **Legacy Record Migration Rule:** For historical records lacking an explicit marker:
  - *Active records:* `derived_marker = fill_time_ms + bars_observed * tf_ms - 1`
  - *Terminal records (RESOLVED / EXPIRED):* `derived_marker = exit_time_ms`

### 5.5 Advisory Process-Level Locking (`StateFileLock`) & Concurrency Guard
To prevent accidental concurrent scanner invocations from corrupting tracking state or causing SQLite database locks:
- `ScannerRunner.run()` acquires an advisory file lock (`<db_path>.lock`) before its scan loop and releases it in `finally:` and `close()`.
- **Cross-Platform Implementation:** Backed by `src/paper_portfolio.py::StateFileLock` using non-blocking OS file locking (`msvcrt.locking` on Windows, `fcntl.flock` on Unix/Linux/macOS).
- **Contention Behavior:** If another scanner instance is already executing, the second instance catches `PortfolioLockError` and exits immediately with process **exit code 1**.
- **Stale Lock Safety:** Advisory OS file locks are automatically released by the operating system kernel if the holding process crashes, terminates abnormally, or is killed.
- **Git Isolation:** Lock files matching `*.lock` are ignored in `.gitignore`.

### 5.6 Expiry Threshold Standard (48 Bars Default vs Historical 50 Bars Retention)
- **Standard Default:** All new simulation settings and forward-tracking managers default to **48 bars** (`DEFAULT_MAX_EXPIRY_BARS = 48`) across `SimulationSettings`, `ForwardTrackingManager`, and `position_risk.py`.
- **Historical Record Integrity:** Records created during earlier trials with 50-bar limits retain their historical limit via stored `execution_assumptions["max_expiry_bars"]`. `update_outcomes()` inspects the stored record assumption first, falling back to 48 only if unspecified. Historical trade outcomes are strictly preserved.

### 5.7 Safe Handling of Delisted or Suspended Symbols (`EXPIRED_DELISTED`)
- When Binance Spot delists, suspends, or invalidates a symbol, candlestick queries raise `SymbolNotFoundError` (HTTP 400 / Binance error `-1121`).
- `ScannerRunner.process_forward_tracking_outcomes()` traps `SymbolNotFoundError` and calls `mgr.expire_delisted_symbol(symbol)`:
  - Active positions transition to `status = EXPIRED`, `outcome = EXPIRED_DELISTED`.
  - To prevent fabricating fictitious exit prices or P&L, `exit_price = None` and `gross_pnl = None`.
  - Accounting reflects actual fees incurred: `fees_paid = entry_fee` and `net_pnl = -entry_fee`.
  - Pending positions are cleanly marked `EXPIRED_DELISTED` with `fees_paid = 0.0` and `net_pnl = 0.0`.
- **Transient Network Glitches:** General network errors (`NetworkError`, connection timeouts, HTTP 5xx) leave active positions untouched and retry on subsequent cycles.

### 5.8 Status of Real-Time Streaming (WebSockets Explicitly Deferred)
- Forward paper-validation operates strictly over REST polling on closed candles.
- **WebSocket streaming is explicitly deferred** from the core operational baseline until REST bot validation meets full duration and sample thresholds.
- The future WebSocket architecture is fully designed and documented in [`milestone_462_websocket_design_and_implementation_plan.md`](file:///C:/Users/HARSH/.gemini/antigravity-ide/brain/082f58f2-bf70-4b78-aac1-9c1b33d516ce/milestone_462_websocket_design_and_implementation_plan.md). Operators must NOT attempt WebSocket implementation until authorized in Milestone 5.x.

---

## 6. Stop Conditions (Fail-Closed Gates)

If **any** of the following conditions occur, the operator must **immediately abort** and mark the session **BLOCKED**:

1. **`PRAGMA integrity_check` $\ne$ `['ok']`:** Database corruption detected.
2. **`PRAGMA foreign_key_check` $\ne$ `[]`:** Orphan paper trades or broken relational constraints.
3. **JSON Checksum Altered:** `forward_tracking_state.json` hash $\ne$ `bf6f52...cd72`.
4. **Candle Incomplete:** Decision candle is currently forming or has not fully closed on exchange.
5. **Concurrent Processes:** Existing Python process detected running in background, or `.lock` file held.
6. **Accounting Mismatch:** Any resolved trade where $\text{net\_pnl} \ne \text{round}(\text{gross\_pnl} - \text{fees\_paid}, 2)$.
7. **Contaminated Rejection:** Any rejected Filtered record with non-null fill price, non-null net P&L, or bars observed $> 0$.
8. **Unpaired Trade Invariant Broken:** `COUNT(paper_trades) != 2 * COUNT(signal_evaluations)`.
9. **Snapshot Delta Ratio Failure:** $\Delta \text{paper\_trades} \ne 2 \times \Delta \text{signal\_evaluations}$ or $\Delta \text{signal\_evaluations} < 0$.
10. **Pre-Existing Record Deletion:** Any trade ID present in pre-run snapshot is missing post-run.

---

## 7. Sample Size & Elapsed Duration Tracking

Progress towards formal review readiness is evaluated automatically via `scripts/audit_protocol.py --summary`:

```text
>>> FORWARD-VALIDATION PROGRESS & SAMPLE-SIZE TRACKING:
  Total Evaluations:       16
  Elapsed Duration:        0.94 / 30 calendar days (Remaining: 29.06 days)
  Filtered Portfolio:      Completed=2 / 100 target | WinRate=50.0% | Net PnL=$-8.78
  Baseline Portfolio:      Completed=13 / 100 target | WinRate=30.77% | Net PnL=$-41.87
  Formal Review Status:    PROVISIONAL (Insufficient sample size/duration)
```

Operators must log progress after each batch of validation passes until the formal review criteria are satisfied.

---

## 8. Automated Testing & Verification Suite

All core functionality, lifecycle invariants, reliability controls, and subprocess behaviors are verified via automated tests:

### 8.1 Targeted Hardening & Lifecycle Gates
```powershell
# Subprocess E2E integration test (CLI execution, mock server, locking)
.venv\Scripts\pytest tests/test_scanner_subprocess_e2e.py -v

# Forward tracking & idempotency tests
.venv\Scripts\pytest tests/test_forward_tracking.py -v

# Scanner runner lifecycle & delisted error handling
.venv\Scripts\pytest tests/test_scanner_runner.py -k "lock or delisted or symbol_not_found" -v

# Telegram long-polling & error classification tests
.venv\Scripts\pytest tests/test_telegram_commands.py -k "poll or timeout or reset" -v
```

### 8.2 Full Repository Test Suite
```powershell
.venv\Scripts\pytest -q
```
*Verification standard: 100% pass rate (1,778 passing tests, 0 failures, 0 skipped).*
