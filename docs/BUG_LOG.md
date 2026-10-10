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

## Guidelines for Bug Fixes

1. **Reproduce First**: Write or identify a failing test case replicating the bug prior to making code fixes.
2. **Never Mask Secrets**: Ensure no sensitive data (e.g., tokens, endpoints with keys) is ever logged in bug reports or stack traces.
3. **Paper-Trading Guardrails**: If an issue touches balance calculations or simulation state, thoroughly test edge cases (zero balance, rounding precision, partial fills).
4. **Link Tests**: Every bug resolution must be verified with an automated test in `tests/`.
