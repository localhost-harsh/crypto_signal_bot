# WS-7 — Candidate Scanner WebSocket Shadow Integration Specification

## 1. Overview & Purpose
Milestone **WS-7** establishes an isolated, strictly opt-in integration boundary that allows candidate-scanning workflows in `crypto_signal_bot` to evaluate closed candlestick data from the WebSocket pipeline against the authoritative REST market-data pipeline.

### Core Principles
1. **REST Remains Authoritative**: Production scanner decisions, signal generation, and trade records are driven solely by the authoritative REST pipeline. WebSocket data is **observational only**.
2. **Strict Isolation & Zero Execution**: WebSocket-derived candidate signals NEVER independently place orders, trigger paper or live trades, alter portfolio records, or send Telegram notifications.
3. **Disabled by Default**: Requires explicit configuration opt-in (`enabled=True`). In default mode, zero WebSocket runner tasks or connections are started.
4. **Data vs. Candidate Discrepancy Isolation**: Distinguishes underlying candlestick data differences from higher-level candidate recommendation differences.
5. **Database & File Immutability**: Zero disk writes to `forward_tracking.db`. All shadow integration state is maintained strictly in memory.

---

## 2. Architecture & Data Flow

The integration bridges the WebSocket supervisor and REST client to the pure strategy evaluation engine ([`SignalEngine`](file:///C:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/signals.py)) via an isolated comparator:

```
                          AUTHORITATIVE REST PIPELINE
                                       |
                   +-------------------+-------------------+
                   |                                       |
                   v                                       v
         [Production Scanner]                    [CandidateShadowRunner]
       (Live Signals / Alerts)                 (Observational Evaluation)
                                                           |
                          +--------------------------------+--------------------------------+
                          |                                                                 |
                          v                                                                 v
                  REST Closed Candles                                             WS Closed Candles
            (CandlestickClient.get_candles)                                    (WebSocketSupervisor)
                          |                                                                 |
                          v                                                                 v
                 Rolling REST History                                              Rolling WS History
              (bounded candle_limit)                                            (bounded candle_limit)
                          |                                                                 |
                          v                                                                 v
                 SignalEngine.evaluate                                             SignalEngine.evaluate
                          |                                                                 |
                          v                                                                 v
                   [REST Candidate]                                                  [WS Candidate]
                          |                                                                 |
                          +--------------------------------+--------------------------------+
                                                           |
                                                           v
                                            [CandidateShadowComparator]
                                            - Aligns by (sym, tf, open_ts)
                                            - Compares Underlying Candles
                                            - Compares Candidate Signals
                                            - Evaluates Indicator Concordance
                                                           |
                                                           v
                                              [CandidateShadowMetrics]
                                            [CandidateComparisonRecords]
```

---

## 3. Candidate Comparison Contract & Status Taxonomy

Candidates are aligned strictly on the unique 3-tuple identity:
$$\text{Candidate Key} = (\text{symbol}, \text{timeframe}, \text{open\_time})$$

### Status Taxonomy

| Classification | Meaning & Trigger Condition |
| :--- | :--- |
| **`MATCH`** | Underlying candle data agrees within numerical tolerance AND both pipelines produced identical strategy signals (e.g. `BUY` == `BUY`, `HOLD` == `HOLD`). |
| **`CANDIDATE_MISMATCH`** | Underlying candle data agrees within tolerance, but the strategy produced conflicting candidate recommendations (e.g. REST produced `BUY`, WS produced `HOLD`). |
| **`DATA_MISMATCH`** | The underlying closed candles differed beyond floating-point price (`1e-9`) or volume (`1e-7`) tolerances, preventing a valid candidate evaluation. |
| **`NOT_COMPARABLE`** | One or both pipelines had insufficient rolling history ($< \text{min\_required\_history}$) or asymmetric inputs. |
| **`MISSING_REST`** | WebSocket candidate evaluated, but REST counterpart failed to arrive before `pending_timeout_seconds` expired. |
| **`MISSING_WEBSOCKET`** | REST candidate evaluated, but WebSocket counterpart failed to arrive before `pending_timeout_seconds` expired. |
| **`PENDING`** | One counterpart evaluated; temporarily staged awaiting its partner within the pending timeout window. |
| **`DUPLICATE`** | Repeated candidate evaluation for an already-recorded key from the same source. |
| **`INVALID_INPUT`** | Input candle failed structural, OHLC, or closed-state validation (e.g. `is_closed=False`, non-finite price, inverted OHLC). |

---

## 4. Resource Bounds & Concurrency Safety

To prevent memory leaks during prolonged shadow runs, all buffers enforce strict upper bounds:

- **Pending Evaluations**: Bounded by `max_pending_evaluations` (default `1000`). Overflows trigger deterministic FIFO eviction, classifying the oldest unpartnered candidate as `MISSING_*` with reason `"capacity overflow"`.
- **Rolling History**: Per-stream rolling candle lists are capped at `candle_history_limit` (default `100`).
- **Audit Records**: Staged in a bounded `deque(maxlen=max_history_records)` (default `5000`).
- **Deduplication Records**: Bounded `OrderedDict` tracking the 5,000 most recent seen evaluations.
- **Clean Shutdown**: `stop()` gracefully cancels poller tasks, drains pending queues, stops `WebSocketSupervisor`, and marks remaining pending entries.

---

## 5. Test Verification & Results

All 4 test tiers passed with zero failures:

| Suite | Command | Tests Passed | Duration | Exit Code |
| :--- | :--- | :---: | :---: | :---: |
| Candidate Shadow Unit Tests | `pytest tests/test_websocket_shadow_integration.py -v` | **18** | 1.74s | **0** |
| All WebSocket Suites | `pytest tests/test_websocket_client.py tests/test_websocket_recovery.py tests/test_websocket_supervisor.py tests/test_websocket_shadow.py tests/test_websocket_shadow_integration.py -v` | **282** | 4.04s | **0** |
| Market Data Regressions | `pytest tests/test_candlestick.py tests/test_market_data.py tests/test_freshness.py tests/test_synchronization.py tests/test_cache.py tests/test_scanner.py -v` | **468** | 7.42s | **0** |
| **Full Repository Test Suite** | `pytest -q` | **2060** | ~115s | **0** |

---

## 6. Safety & Boundary Compliance

1. **Production Scanner Isolation**: Zero imports of `src.scanner_runner`. Production scanner execution was never launched.
2. **Credential Protection**: Zero access, reads, or prints of `.env` or exchange secrets.
3. **Database Immutability**: `forward_tracking.db` remains completely untouched (Size: 155,648 bytes, timestamp unchanged: `10/15/2026 12:42:15 AM`).
4. **Git Repository State**: Zero commits, resets, stashes, or branch checkouts. All pre-existing worktree changes preserved.
5. **No Trading Execution**: Zero real or paper-trading orders placed.

---

## 7. Known Limitations & Why WS-7 Does Not Authorize Production Migration

1. **Observational Scope**: WS-7 establishes data compatibility and candidate signal concordance only. It does not measure trade execution slippage, latency in live order routing, or WebSocket disconnect frequency under heavy market volatility.
2. **Profitability Agnostic**: Candidate signal agreement between REST and WebSocket reflects algorithmic concordance, **not** profitability or trade viability. Agreement must never be conflated with strategy edge.
3. **In-Memory Volatility**: All shadow metrics and candidate records reside in memory and reset upon restart. No persistent shadow ledger exists.
4. **Authoritative Boundary**: The production scanner remains 100% REST-driven. WebSocket data must remain strictly in shadow mode until explicitly approved for live authoritative routing in future milestones.
