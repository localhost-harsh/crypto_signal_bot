# Bug Log & Regression Tracker

This document tracks identified bugs, their root cause analysis, implemented resolutions, and associated regression tests for the **Crypto Signal Bot** project.

---

## Log Format Template

When reporting and resolving bugs, use the following standard structure:

### `[BUG-YYYYMMDD-XX]` Short Bug Summary

- **Status**: `Open` | `In Progress` | `Resolved` | `Closed`
- **Severity**: `Critical` | `High` | `Medium` | `Low`
- **Reported Date**: YYYY-MM-DD
- **Resolved Date**: YYYY-MM-DD
- **Affected Component**: e.g., `src/market_data/binance.py`
- **Description**: Detailed explanation of the observed issue vs expected behavior.
- **Root Cause**: Analysis of why the issue occurred.
- **Fix Summary**: Code changes and architectural adjustments made to fix the bug.
- **Regression Test**: Test file and function name added to prevent regression (e.g., `tests/test_binance.py::test_reconnect_backoff`).

---

## Bug Entries

| Bug ID | Date | Summary | Severity | Status | Regression Test |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `BUG-20261011-01` | 2026-10-11 | Single-element non-Candle series bypassed validation in `synchronize_timeframes` causing `AttributeError` | Medium | `Resolved` | `tests/test_synchronization.py::test_synchronize_single_element_invalid_object_raises_validation_error` |
| `BUG-20261011-02` | 2026-10-11 | Fixed 30-day duration returned for variable calendar-month timeframe `1M` | Medium | `Resolved` | `tests/test_freshness.py::test_timeframe_to_milliseconds_monthly_raises_validation_error` |
| `BUG-20261011-03` | 2026-10-11 | Unsupported "thread-safe" documentation claims in `src/cache.py` and `README.md` without concurrency locking | Low | `Resolved` | *Documentation corrected* |
| `BUG-20261011-04` | 2026-10-11 | Hardcoded SMA periods (20, 50) in `MarketAnalyzer._classify_regime` caused custom `sma_periods` to always return `NEUTRAL` | High | `Resolved` | `tests/test_analysis.py::test_custom_sma_periods_classification` |
| `BUG-20261011-05` | 2026-10-11 | Strict float inequalities in MACD vs Signal comparison allowed IEEE 754 precision noise (~1e-15) to dictate histogram sign | Medium | `Resolved` | `tests/test_analysis.py::test_regime_classification_near_zero_macd_histogram` |
| `BUG-20261011-06` | 2026-10-11 | Warm-start OOS BacktestResult leaks warm-up benchmark return and unadjusted trade bar indices | Medium | `Resolved` | `tests/test_walk_forward.py::test_warm_start_oos_benchmark_return_and_trade_indices_isolated_from_warmup` |
| `BUG-20261011-07` | 2026-10-11 | Missing `Sequence` import in `tests/test_monte_carlo.py` caused unbound name in type hints | Low | `Resolved` | `tests/test_monte_carlo.py::test_monte_carlo_test_module_annotations_resolve` |
| `BUG-20261011-08` | 2026-10-11 | Mismatched constructor argument names and zero-trade inaccuracy in `README.md` Monte Carlo documentation | Low | `Resolved` | *Documentation corrected* |
| `BUG-20261012-01` | 2026-10-12 | In-process module reload mutated exception classes and `__file__`, causing order-dependent delivery test crashes | Medium | `Resolved` | `tests/test_telegram_notifier.py` & `tests/test_scanner_runner.py` bidirectional order test |
| `BUG-20261014-01` | 2026-10-14 | Re-scanning existing closed candle duplicates `bars_observed` and can falsely force premature expiry | High | `Resolved` | `tests/test_forward_tracking.py::test_idempotent_candle_progression_no_duplicate_bars` |
| `BUG-20261014-02` | 2026-10-14 | Concurrent scanner invocations risk race conditions and SQLite database locks | High | `Resolved` | `tests/test_scanner_runner.py::test_scanner_runner_acquires_and_releases_sqlite_process_lock` |
| `BUG-20261014-03` | 2026-10-14 | Telegram long-polling lacks distinct timeout classification and delays shutdown during backoff | Medium | `Resolved` | `tests/test_telegram_commands.py::test_poll_once_timeout_does_not_increment_consecutive_errors` |
| `BUG-20261014-04` | 2026-10-14 | Delisted or suspended symbols in active portfolio crash scanner or freeze position in ACTIVE status | Medium | `Resolved` | `tests/test_forward_tracking.py::test_expire_delisted_symbol_active_position` |
| `BUG-20261014-05` | 2026-10-14 | Audit summary hardcoded TP1 as win and SL as loss, omitting TP2, TP3, and misclassifying negative TP / positive SL | Medium | `Resolved` | `tests/test_protocol_audit.py::test_audit_summary_win_rate_reporting_regression` |
| `BUG-20261015-01` | 2026-10-15 | Stream reconciliation lacked monotonic ordering, allowed non-aligned step, missed interior gaps, and unsorted delivery | High | `Resolved` | `tests/test_websocket_stream_manager.py::test_reconcile_interior_gap_fails_gracefully` |
| `BUG-20261015-02` | 2026-10-15 | Queue overflow dropped candles without blocking downstream delivery or notifying provider | Critical | `Resolved` | `tests/test_websocket_stream_manager.py::test_overflow_blocks_delivery_until_reconciled` |
| `BUG-20261015-03` | 2026-10-15 | Task cancellation during REST recovery left subscription stranded in RECONCILING state | Medium | `Resolved` | `tests/test_websocket_adversarial.py::test_adv_23_cancellation_during_rest_recovery` |
| `BUG-20261015-04` | 2026-10-15 | Strict `isinstance` check in `MarketScanner` blocked injection of compliant `UnifiedMarketDataProvider` | Medium | `Resolved` | `tests/test_websocket_scanner_integration.py::test_integration_8_scanner_deduplicator_with_provider` |

---

### `[BUG-20261011-01]` Single-Element Candle Series Bypasses Validation

- **Status**: `Resolved`
- **Severity**: `Medium`
- **Reported Date**: 2026-10-11
- **Resolved Date**: 2026-10-11
- **Affected Component**: `src/synchronization.py` (`_validate_candle_series`)
- **Description**: When a single-element sequence containing an invalid object (e.g. `["not-a-candle"]` or `[123]`) was passed into `synchronize_timeframes()`, it bypassed item validation and caused an unhandled `AttributeError: 'str' object has no attribute 'is_closed'` downstream rather than raising the documented `ValidationError`.
- **Root Cause**: The validation loop in `_validate_candle_series` iterated over `range(len(series) - 1)`, which is a no-op when `len(series) == 1`, skipping `isinstance(c, Candle)` checks for single-element lists.
- **Fix Summary**: Added an explicit pre-loop item validation pass (`for item in series: if not isinstance(item, Candle): raise ValidationError(...)`) before pairwise ordering checks.
- **Regression Test**: `tests/test_synchronization.py::test_synchronize_single_element_invalid_object_raises_validation_error` and `test_align_by_common_timestamps_single_element_invalid_object_raises_validation_error`.

---

### `[BUG-20261011-02]` Inaccurate Fixed 30-Day Duration for Variable Calendar Month Timeframe

- **Status**: `Resolved`
- **Severity**: `Medium`
- **Reported Date**: 2026-10-11
- **Resolved Date**: 2026-10-11
- **Affected Component**: `src/freshness.py` (`timeframe_to_milliseconds`, `TIMEFRAME_MILLISECONDS`)
- **Description**: `timeframe_to_milliseconds("1M")` returned a static `30 * 86_400_000` ms, which is factually incorrect for 28/29-day February and 31-day months (January, March, May, July, August, October, December), causing potential 24h-48h drift in duration or freshness estimations.
- **Root Cause**: Calendar months have variable durations (28 to 31 days) depending on month and leap year, and cannot be represented as an invariant constant.
- **Fix Summary**: Removed `"1M"` from static `TIMEFRAME_MILLISECONDS` mapping. Updated `timeframe_to_milliseconds("1M")` to raise `ValidationError` instructing callers to derive dynamic duration from candle timestamps (`candle.close_time - candle.open_time + 1`).
- **Regression Test**: `tests/test_freshness.py::test_timeframe_to_milliseconds_monthly_raises_validation_error`.

---

### `[BUG-20261011-03]` Unsupported Thread-Safety Claim in Caching Documentation

- **Status**: `Resolved`
- **Severity**: `Low`
- **Reported Date**: 2026-10-11
- **Resolved Date**: 2026-10-11
- **Affected Component**: `src/cache.py`, `README.md`
- **Description**: Docstrings and README claimed that `MarketDataCache` was "thread-safe", but the implementation relies on unsynchronized `collections.OrderedDict` without mutex or lock primitives.
- **Root Cause**: Architecture is single-threaded and synchronous; thread-safety is neither required nor implemented. The documentation over-claimed thread-safety.
- **Fix Summary**: Corrected documentation in `src/cache.py` and `README.md` to accurately state that `MarketDataCache` is a single-threaded in-memory cache without claiming unsupported thread safety.
- **Regression Test**: N/A (Documentation correction).

---

### `[BUG-20261011-04]` Hardcoded SMA Periods Break Custom `MarketAnalyzer` Configuration

- **Status**: `Resolved`
- **Severity**: `High`
- **Reported Date**: 2026-10-11
- **Resolved Date**: 2026-10-11
- **Affected Component**: `src/analysis.py` (`MarketAnalyzer._classify_regime`, `MarketAnalyzer.__init__`)
- **Description**: When `MarketAnalyzer` was initialized with custom `sma_periods` (such as `(10, 30)`), `_classify_regime` unconditionally queried `sma_values.get(20)` and `sma_values.get(50)`. Since keys `20` and `50` were not present in the calculated SMA dictionary, the function permanently returned `REGIME_NEUTRAL` ("Insufficient candle history"), ignoring the user's custom periods even with ample candle history.
- **Root Cause**: Hardcoded dictionary keys `20` and `50` in `_classify_regime` coupled with lack of dynamic period derivation from `self.sma_periods`.
- **Fix Summary**: Updated `MarketAnalyzer.__init__` to validate that `sma_periods` contains at least two distinct valid periods, dynamically assigning the shortest period as `fast_sma_period` and the longest as `slow_sma_period`. Updated `_classify_regime` to look up and evaluate against `self.fast_sma_period` and `self.slow_sma_period`, preserving default `(20, 50)` behavior while supporting arbitrary valid configurations.
- **Regression Test**: `tests/test_analysis.py::test_custom_sma_periods_classification` and `test_market_analyzer_invalid_sma_periods_distinct_count`.

---

### `[BUG-20261011-05]` Floating-Point Noise Sensitivity in MACD vs Signal Comparison

- **Status**: `Resolved`
- **Severity**: `Medium`
- **Reported Date**: 2026-10-11
- **Resolved Date**: 2026-10-11
- **Affected Component**: `src/analysis.py` (`MarketAnalyzer._classify_regime`)
- **Description**: When price moved at a steady linear rate, the MACD line reached an asymptotic horizontal plateau where MACD and Signal are mathematically identical. Due to standard IEEE 754 float precision, `macd_val` (e.g. 14.0) and `signal_val` (e.g. 14.000000000000004) differed by sub-epsilon noise (-3.55e-15). Strict inequalities `macd_val > signal_val` or `macd_val < signal_val` allowed sub-epsilon noise to dictate the histogram's sign.
- **Root Cause**: Comparison lacked relative floating-point equality tolerance for determining when the histogram is effectively zero.
- **Fix Summary**: Added scale-invariant floating-point equality comparison `math.isclose(macd_val, signal_val, rel_tol=1e-9, abs_tol=1e-15)`. When the difference is within relative float precision tolerance, the histogram is treated as neutral (neither strictly bullish nor strictly bearish).
- **Regression Test**: `tests/test_analysis.py::test_regime_classification_near_zero_macd_histogram`.

---

### `[BUG-20261011-06]` Warm-Start OOS BacktestResult Leaks Warm-Up Benchmark Return and Trade Bar Indices

- **Status**: `Resolved`
- **Severity**: `Medium`
- **Reported Date**: 2026-10-11
- **Resolved Date**: 2026-10-11
- **Affected Component**: `src/walk_forward.py` (`evaluate_out_of_sample_split`, `run_walk_forward_analysis`)
- **Description**: When `warm_start_oos=True`, `raw_oos_result.benchmark_return_pct` was copied directly into `oos_result`. Because `raw_oos_result` was executed over `oos_input_slice` (which includes `warmup_needed` prefix candles from In-Sample), `raw_oos_result.benchmark_return_pct` calculated buy-and-hold market return starting from the warm-up prefix candle rather than the first actual Out-of-Sample candle (`oos_candles[0].open_price`). Additionally, `HypotheticalTrade` records in `oos_result.trades` retained `entry_bar_index` and `exit_bar_index` relative to `oos_input_slice`, causing `entry_bar_index` to exceed `oos_result.total_bars` and point outside the actual OOS candle window.
- **Root Cause**: Blindly copying `raw_oos_result.benchmark_return_pct` and `raw_oos_result.trades` without recomputing the benchmark return across `[oos_candles[0].open_price, oos_candles[-1].close_price]` and without offsetting trade bar indices by `- warmup_needed`.
- **Fix Summary**: In both `evaluate_out_of_sample_split` and `run_walk_forward_analysis`, recomputed `benchmark_return_pct` using `(oos_bench_end - oos_bench_start) / oos_bench_start * 100.0` over the true OOS boundaries, and offset `entry_bar_index` and `exit_bar_index` by `warmup_needed` on each trade using `dataclasses.replace`.
- **Regression Test**: `tests/test_walk_forward.py::test_warm_start_oos_benchmark_return_and_trade_indices_isolated_from_warmup`.

---

### `[BUG-20261011-07]` Missing `Sequence` Import in `tests/test_monte_carlo.py`

- **Status**: `Resolved`
- **Severity**: `Low`
- **Reported Date**: 2026-10-11
- **Resolved Date**: 2026-10-11
- **Affected Component**: `tests/test_monte_carlo.py` (`make_test_backtest_result`)
- **Description**: In `tests/test_monte_carlo.py`, the test factory `make_test_backtest_result` annotated parameter `trades` as `Sequence[HypotheticalTrade]`, but `Sequence` was not imported into the module. While `from __future__ import annotations` deferred evaluation during standard test collection and execution, static analysis, linters, language servers, and runtime inspection via `typing.get_type_hints` raised `NameError: name 'Sequence' is not defined`.
- **Root Cause**: Unimported `Sequence` type annotation name in test helper function.
- **Fix Summary**: Added `from collections.abc import Sequence` to standard library imports in `tests/test_monte_carlo.py`.
- **Regression Test**: `tests/test_monte_carlo.py::test_monte_carlo_test_module_annotations_resolve`.

---

### `[BUG-20261011-08]` Mismatched Constructor Arguments and Zero-Trade Description in `README.md`

- **Status**: `Resolved`
- **Severity**: `Low`
- **Reported Date**: 2026-10-11
- **Resolved Date**: 2026-10-11
- **Affected Component**: `README.md` (Lines 1058–1063, 1182, 1190, 1205)
- **Description**: The Monte Carlo code examples in `README.md` used invalid constructor keyword arguments `simulations` and `resample_method` when instantiating `MonteCarloSimulationConfig` (the actual dataclass fields are `num_simulations` and `method`). Copying the examples raised `TypeError: MonteCarloSimulationConfig.__init__() got an unexpected keyword argument 'simulations'`. Furthermore, the input prerequisites description near line 1205 stated that Monte Carlo simulation requires at least one completed trade, contradicting the actual approved implementation where zero trades return a valid result with `is_sufficient_sample=False` and `None` quantiles.
- **Root Cause**: Copywriting discrepancy in documentation examples and narrative summaries.
- **Fix Summary**: Corrected `simulations` to `num_simulations` and `resample_method` to `method` across all README examples, and updated the prerequisites description to accurately document the graceful zero-trade behavior without raising `ValidationError`.
- **Regression Test**: N/A (*Documentation corrected*; verified via Python smoke test and `tests/test_analytics_integration.py`).

---

### `[BUG-20261012-01]` In-Process Module Reload Causes Test Isolation Failure & Class Identity Mismatch

- **Status**: `Resolved`
- **Severity**: `Medium`
- **Reported Date**: 2026-10-12
- **Resolved Date**: 2026-10-12
- **Affected Component**: `tests/test_telegram_notifier.py`, `tests/test_scanner_runner.py`
- **Description**: When executing `pytest tests/test_telegram_notifier.py tests/test_scanner_runner.py`, delivery failure tests in `tests/test_scanner_runner.py` (`test_telegram_integration_delivery_failure_is_observable` and `test_telegram_integration_delivery_failure_rolls_back_deduplication`) crashed with an uncaught `TelegramNetworkError` / `TelegramServerError`. Furthermore, running `test_telegram_notifier.py` standalone caused pytest collection errors due to `__file__` attribute mismatch.
- **Root Cause**: `test_import_has_no_network_requests` in `tests/test_telegram_notifier.py` called `importlib.reload(src.telegram_notifier)`. In Python, reloading re-executes class statements, creating new class identities for `TelegramDeliveryError`, `TelegramNetworkError`, and `TelegramServerError`. The test also ran `for attr in dir(reloaded): setattr(this_mod, attr, ...)`, overwriting `this_mod.__file__` with `src/telegram_notifier.py`. Later, `test_module_import_has_no_side_effects` in `tests/test_scanner_runner.py` reloaded `src.scanner_runner`, causing `ScannerRunner.run()` to catch the reloaded `TelegramDeliveryError`, while test doubles raised pre-reload exception instances imported at collection time. Because cross-reload exception classes share no subclass relationship, `except TelegramDeliveryError:` failed to catch the exception.
- **Fix Summary**: Refactored `test_import_has_no_network_requests` in `tests/test_telegram_notifier.py` and `test_module_import_has_no_side_effects` in `tests/test_scanner_runner.py` to test import-time behavior in isolated subprocesses using `subprocess.run([sys.executable, "-c", ...])`, matching the established project pattern in `tests/test_logging_config.py::test_zero_import_time_side_effects`. This completely eliminates in-process module reloading, avoids dunder attribute corruption, and guarantees order-independent test isolation.

---

### `[BUG-20261014-01]` Re-Scanning Existing Closed Candle Duplicates `bars_observed` and Induces Premature Expiry

- **Status**: `Resolved`
- **Severity**: `High`
- **Reported Date**: 2026-10-14
- **Resolved Date**: 2026-10-14
- **Affected Component**: `src/forward_tracking.py` (`update_outcomes`), `src/candlestick.py` (`TIMEFRAME_TO_MS`)
- **Description**: When the scanner was re-run within the same candle period or replays past candles, `update_outcomes()` incremented `bars_observed` on every invocation regardless of whether the closed candle had already been evaluated. This artificially accelerated position aging, potentially triggering premature `EXPIRED` status before 48 unique closed candles had elapsed in real market time.
- **Root Cause**: Open positions lacked a durable high-water-mark tracking the close timestamp of the most recently evaluated candle.
- **Fix Summary**: Added `last_observed_candle_close_ms` and `baseline_last_observed_candle_close_ms` to `ForwardTrackedRecord`. Persisted inside `execution_assumptions` JSON column for zero SQLite schema changes. In `update_outcomes()`, sorted candles chronologically and filtered out any candle with `close_time <= last_observed_candle_close_ms`. Added backward-compatibility derivation for historical records.
- **Regression Test**: `tests/test_forward_tracking.py::test_idempotent_candle_progression_no_duplicate_bars` and `tests/test_scanner_subprocess_e2e.py`.

---

### `[BUG-20261014-02]` Concurrent Scanner Invocations Risk Race Conditions and SQLite Database Locks

- **Status**: `Resolved`
- **Severity**: `High`
- **Reported Date**: 2026-10-14
- **Resolved Date**: 2026-10-14
- **Affected Component**: `src/scanner_runner.py` (`run`, `main`), `src/paper_portfolio.py` (`StateFileLock`), `.gitignore`
- **Description**: If an operator or automated cron job triggered a scanner pass while a prior instance was actively running against `forward_tracking.db`, both instances wrote concurrently, causing database lock contention (`sqlite3.OperationalError: database is locked`), interleaved outcomes, or duplicate evaluation processing.
- **Root Cause**: `ScannerRunner` lacked process-level advisory locking for SQLite databases.
- **Fix Summary**: Integrated `StateFileLock(f"{db_path}.lock")` into `ScannerRunner.run()`. The advisory lock is acquired prior to the scan loop and released cleanly in `finally:` and `close()`. Contention raises `PortfolioLockError` which maps to CLI exit code 1. Stale locks automatically clear on process termination. Added `*.lock` to `.gitignore`.
- **Regression Test**: `tests/test_scanner_runner.py::test_scanner_runner_acquires_and_releases_sqlite_process_lock`, `test_scanner_runner_sqlite_lock_contention_raises_portfolio_lock_error`, `test_scanner_runner_main_sqlite_lock_contention_exits_code_1`, and `tests/test_scanner_subprocess_e2e.py`.

---

### `[BUG-20261014-03]` Telegram Long-Polling Lacks Timeout Classification and Delays Shutdown During Backoff

- **Status**: `Resolved`
- **Severity**: `Medium`
- **Reported Date**: 2026-10-14
- **Resolved Date**: 2026-10-14
- **Affected Component**: `src/telegram_notifier.py` (`get_updates`, `TelegramTimeoutError`, `TelegramConnectionResetError`), `src/telegram_commands.py` (`poll_once`, `TelegramCommandListener.run`)
- **Description**: Telegram long-polling requests did not separate connection timeouts from read timeouts, causing expected read timeouts during quiet polling intervals to be logged as errors and trip consecutive error thresholds. Furthermore, backoff sleep used `time.sleep()`, blocking prompt listener shutdown on SIGINT/stop signal.
- **Root Cause**: Monolithic timeout parameter passed to network requests; non-interruptible sleep in listener poll loop; missing error subclasses.
- **Fix Summary**: Created `TelegramTimeoutError` and `TelegramConnectionResetError`. Separated timeouts into `(connect_timeout, read_timeout)`. In `poll_once()`, expected long-poll read timeouts are caught and logged at DEBUG level without incrementing consecutive error counts. Connection resets log distinct warnings with backoff. Listener sleep replaced by `_stop_event.wait(backoff)` for instantaneous cooperative shutdown.
- **Regression Test**: `tests/test_telegram_commands.py::test_poll_once_timeout_does_not_increment_consecutive_errors`, `test_poll_once_connection_reset_increments_consecutive_errors`, `test_poll_once_unknown_error_increments_consecutive_errors`, `test_listener_graceful_shutdown_during_backoff`.

---

### `[BUG-20261014-04]` Delisted or Suspended Symbols in Active Portfolio Crash Scanner or Freeze Positions

- **Status**: `Resolved`
- **Severity**: `Medium`
- **Reported Date**: 2026-10-14
- **Resolved Date**: 2026-10-14
- **Affected Component**: `src/forward_tracking.py` (`expire_delisted_symbol`), `src/scanner_runner.py` (`process_forward_tracking_outcomes`)
- **Description**: When a tracked symbol was delisted or suspended on Binance Spot, candlestick queries returned `SymbolNotFoundError` (HTTP 400 / Binance error `-1121`). Previously, this unhandled exception either crashed the scanner cycle or left the position permanently frozen in `ACTIVE` status without exit pricing.
- **Root Cause**: Scanner lacked dedicated outcome handling for permanent symbol delisting vs transient network errors.
- **Fix Summary**: Added `mgr.expire_delisted_symbol(symbol)` which transitions active positions to `status = EXPIRED`, `outcome = EXPIRED_DELISTED`, leaves `exit_price = None` and `gross_pnl = None` (preventing fictitious price fabrication), and charges only the entry fee (`fees_paid = entry_fee`, `net_pnl = -entry_fee`). `ScannerRunner.process_forward_tracking_outcomes()` catches `SymbolNotFoundError` specifically, while transient network errors leave positions active.
- **Regression Test**: `tests/test_forward_tracking.py::test_expire_delisted_symbol_active_position`, `test_expire_delisted_symbol_pending_position`, and `tests/test_scanner_runner.py::test_process_forward_tracking_outcomes_handles_symbol_not_found`.

---

### `[BUG-20261014-05]` Protocol Audit Summary Hardcoded Outcome Matching Misclassified Win/Loss Metrics

- **Status**: `Resolved`
- **Severity**: `Medium`
- **Reported Date**: 2026-10-14
- **Resolved Date**: 2026-10-14
- **Affected Component**: `scripts/audit_protocol.py` (`compute_sample_and_duration_progress.get_portfolio_stats`)
- **Description**: `scripts/audit_protocol.py --summary` used hardcoded string checks `if r["outcome"] == "TP1_HIT": wins += cnt` and `elif r["outcome"] == "SL_HIT": losses += cnt`. This omitted valid winning trades with `TP2_HIT` or `TP3_HIT` from the win count, misclassified fee-heavy `TP1_HIT` trades with negative net P&L as wins, misclassified trailing `SL_HIT` trades with positive net P&L as losses, and failed to account for breakeven or unknown P&L trades.
- **Root Cause**: Categorization by outcome text label rather than realized net P&L value, diverging from the authoritative rule in `src/forward_tracking.py:_calculate_cohort_metrics`.
- **Fix Summary**: Refactored `get_portfolio_stats` in `scripts/audit_protocol.py` to classify wins and losses strictly by net P&L: `net_pnl > 0.0` as wins, `net_pnl < 0.0` as losses, `net_pnl == 0.0` as breakeven, and `net_pnl is None` as unknown P&L. Completed trade counts now strictly match `_calculate_cohort_metrics`.
- **Regression Test**: `tests/test_protocol_audit.py::test_audit_summary_win_rate_reporting_regression` and `tests/test_protocol_audit.py::test_audit_summary_matches_authoritative_cohort_metrics`.

---

### `[BUG-20261015-01]` Stream Reconciliation Lacked Monotonic Chronology and Allowed Interior Gaps

- **Status**: `Resolved`
- **Severity**: `High`
- **Reported Date**: 2026-10-15
- **Resolved Date**: 2026-10-15
- **Affected Component**: `src/websocket_stream_manager.py` (`MultiSymbolStreamManager.reconcile_stream`)
- **Description**: Stream reconciliation did not enforce input ordering from the REST client, rejected valid epoch 0 timestamps (`open_time == 0`), missed interior gaps between returned candles, did not validate timeframe alignment, and did not re-sequence recovered candles chronologically with candles queued post-gap.
- **Root Cause**: Reliance on unsorted concatenation and absence of pairwise delta alignment checks against timeframe duration.
- **Fix Summary**: Enforced monotonic ordering in returned batches (`c.open_time <= last_t`), allowed `open_time == 0`, computed expected step alignment returning `GapRecoveryStatus.UNALIGNED` on mismatch, detected interior gaps returning `GapRecoveryStatus.INCOMPLETE`, and sorted combined post-gap candles before delivering them to the consumer queue.
- **Regression Test**: `tests/test_websocket_stream_manager.py::test_reconcile_interior_gap_fails_gracefully`, `test_reconcile_unaligned_timestamps_fails_gracefully`, and `tests/test_websocket_adversarial.py::test_adv_6_missing_candle_inside_rest_recovery_response`.

---

### `[BUG-20261015-02]` Queue Overflow Permitted Consumption Across Data Gaps

- **Status**: `Resolved`
- **Severity**: `Critical`
- **Reported Date**: 2026-10-15
- **Resolved Date**: 2026-10-15
- **Affected Component**: `src/websocket_stream_manager.py` & `src/unified_market_data.py`
- **Description**: When the bounded stream queue overflowed and dropped candles, downstream consumers could continue reading candles across the unrecovered gap. Furthermore, `UnifiedMarketDataProvider` did not inspect stream-level reconciliation state during candle requests, risking serving broken time series to the scanner.
- **Root Cause**: Missing delivery barriers in `get_candle` and missing stream-level reconciliation checks in `UnifiedMarketDataProvider._check_stream_health`.
- **Fix Summary**: Introduced `StreamReconciliationState` enum (`SYNCHRONIZED`, `RECONCILIATION_REQUIRED`, `RECONCILING`). Blocked `get_candle` from releasing candles while reconciliation is required; added `FallbackReason.STREAM_UNRECONCILED` and `STREAM_DEGRADED` fallback triggers in `UnifiedMarketDataProvider`.
- **Regression Test**: `tests/test_websocket_stream_manager.py::test_overflow_blocks_delivery_until_reconciled` and `tests/test_websocket_adversarial.py::test_adv_3_queue_overflow_followed_by_successful_recovery`.

---

### `[BUG-20261015-03]` Task Cancellation During Reconciliation Left Stream Stranded

- **Status**: `Resolved`
- **Severity**: `Medium`
- **Reported Date**: 2026-10-15
- **Resolved Date**: 2026-10-15
- **Affected Component**: `src/websocket_stream_manager.py` (`reconcile_stream`)
- **Description**: Cancelling a task executing `reconcile_stream` bypassed the generic `except Exception` handler, leaving the subscription permanently stranded in `StreamReconciliationState.RECONCILING`.
- **Root Cause**: `asyncio.CancelledError` inherits from `BaseException` rather than `Exception` in modern Python.
- **Fix Summary**: Added an explicit `except asyncio.CancelledError:` block that resets `reconciliation_state` back to `RECONCILIATION_REQUIRED` inside the lock before propagating the cancellation. Added cooperative `await asyncio.sleep(0)` yield.
- **Regression Test**: `tests/test_websocket_adversarial.py::test_adv_23_cancellation_during_rest_recovery`.

---

### `[BUG-20261015-04]` Inflexible Type Checking in MarketScanner Blocked Unified Provider

- **Status**: `Resolved`
- **Severity**: `Medium`
- **Reported Date**: 2026-10-15
- **Resolved Date**: 2026-10-15
- **Affected Component**: `src/scanner.py` (`MarketScanner.__init__`)
- **Description**: `MarketScanner` enforced strict `isinstance(candlestick_client, CandlestickClient)` validation, preventing dependency injection of the compliant `UnifiedMarketDataProvider` adapter.
- **Root Cause**: Rigid nominal type assertion rather than structural interface validation.
- **Fix Summary**: Permitted any candlestick client object implementing a callable `get_candles` method while maintaining strict error handling for non-compliant objects.
- **Regression Test**: `tests/test_websocket_scanner_integration.py::test_integration_8_scanner_deduplicator_with_provider`.

### `[BUG-20261015-05]` Partial Initialization Cleanup Double-Closed REST Base Client in `create_scanner_runner`

- **Status**: `Resolved`
- **Severity**: `Medium`
- **Reported Date**: 2026-10-15
- **Resolved Date**: 2026-10-15
- **Affected Component**: `src/scanner_runner.py` (`create_scanner_runner`)
- **Description**: When downstream initialization failed in `create_scanner_runner` (e.g., during `MarketScanner` instantiation), the exception handler invoked both `rest_base.close()` and `resolved_client.close()`. Because `resolved_client` (`UnifiedMarketDataProvider`) delegates its `.close()` to `self._rest_client` (`rest_base`), `rest_base.close()` was executed twice on the same instance.
- **Root Cause**: Unconditional sequential closing of both adapter and adaptee instances.
- **Fix Summary**: Updated error cleanup to close `resolved_client` if present, falling back to closing `rest_base` only if `resolved_client` was not constructed.
- **Regression Test**: `tests/test_scanner_lifecycle.py::test_partial_initialization_cleanup_in_create_scanner_runner`.

---

### `[BUG-20261015-06]` Background Thread Error Handling in `WebSocketRuntime` Masked Failure State and Leaked Coroutine

- **Status**: `Resolved`
- **Severity**: `High`
- **Reported Date**: 2026-10-15
- **Resolved Date**: 2026-10-15
- **Affected Component**: `src/websocket_runtime.py` (`start_background` and `stop_background`)
- **Description**: When `WebSocketRuntime.start()` failed in `start_background`, calling `self.stop_background()` reset the state from `"FAILED"` back to `"STOPPED"`, and attempted to schedule `self.stop()` on a background event loop that had already exited, generating a `coroutine 'WebSocketRuntime.stop' was never awaited` RuntimeWarning.
- **Root Cause**: Premature shutdown invocation during synchronous exception propagation from a terminated loop.
- **Fix Summary**: Cleanly joined the background thread without calling `self.stop()` when startup fails, preserving the authoritative `"FAILED"` runtime state and eliminating unawaited coroutines.
- **Regression Test**: `tests/test_websocket_runtime.py::test_runtime_background_start_failure_raises`.

---

## Operational Verification & Regression Checkpoints

### `[M12-STEP8-VERIFY]` Milestone 12 Step 8: Operational Resilience & Chaos Test Suite

- **Verification Date**: 2026-10-12
- **Test Suite**: [`tests/test_production_resilience.py`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/tests/test_production_resilience.py) (16 automated tests)
- **Suite Baseline**: 1,214 passing tests (1,198 existing + 16 new resilience tests; 0 failures, 0 skipped, 63.98s runtime).
- **Failure Simulation Coverage**:
  1. *Network Outage & Recovery*: 5 consecutive network timeouts, exponential retry backoff, and clean post-outage reconnection (`test_network_outage_five_consecutive_network_timeouts_exhaust_retries_and_raise_network_error`, `test_candlestick_client_recovers_when_network_restored`, `test_scanner_runner_handles_five_consecutive_outage_iterations_and_recovers`).
  2. *Binance Rate Limiting*: HTTP 429 with `Retry-After: 2` header backoff without real sleeps, candle timestamp continuity and boundary alignment validation, excessive wait budget fast-fail, and multi-symbol watchlist error isolation (`test_rate_limiting_http_429_with_retry_after_backs_off_and_recovers`, `test_rate_limiting_retry_after_exceeds_budget_fails_fast_without_sleeping`, `test_rate_limiting_single_symbol_429_does_not_abort_other_watchlist_symbols`).
  3. *Telegram Outage & Circuit Breaker*: HTTP 500 error handling, circuit breaker tripping (`failure_threshold = 3`), alert delivery skipping without network transport while `OPEN`, terminal output deduplication, and cooldown probe recovery (`HALF_OPEN` -> `CLOSED` on success; probe failure re-opening to `OPEN`) (`test_telegram_outage_trips_circuit_breaker_and_suppresses_spams`, `test_telegram_circuit_breaker_probe_recovery_after_cooldown`, `test_telegram_circuit_breaker_failed_probe_reopens_circuit`).
  4. *Process Restart & Persistent Deduplication*: State-file survival across fresh scanner instances preventing duplicate alerts for already-alerted closed candles, runner-level Telegram delivery integration, and delivery-failure rollback persistence (`test_process_restart_prevents_duplicate_alert_for_same_candle`, `test_scanner_runner_restart_with_mock_telegram_delivery`, `test_process_restart_preserves_unrecorded_alert_when_delivery_failed_before_restart`).
  5. *Corrupted Deduplication State on Startup*: Safe quarantine of invalid JSON syntax, empty state files, and malformed schemas to timestamped `.bak` files with clean in-memory fallback, and partial corruption entry filtering (`test_corrupted_json_syntax_quarantined_and_scanner_remains_operational`, `test_empty_state_file_quarantined_and_recovers_fresh`, `test_invalid_json_schema_quarantined_and_recovers_fresh`, `test_partially_corrupted_entries_preserves_valid_entries`).
- **Production Defects Discovered**: None. All production resilience, retry, circuit-breaker, and quarantine safeguards functioned as designed.

---

## Guidelines for Bug Fixes


1. **Reproduce First**: Write or identify a failing test case replicating the bug prior to making code fixes.
2. **Never Mask Secrets**: Ensure no sensitive data (e.g., tokens, endpoints with keys) is ever logged in bug reports or stack traces.
3. **Paper-Trading Guardrails**: If an issue touches balance calculations or simulation state, thoroughly test edge cases (zero balance, rounding precision, partial fills).
4. **Link Tests**: Every bug resolution must be verified with an automated test in `tests/`.
