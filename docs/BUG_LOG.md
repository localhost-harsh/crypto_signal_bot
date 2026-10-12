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
