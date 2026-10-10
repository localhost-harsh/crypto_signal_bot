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
| *None recorded yet* | - | Project initialized | - | - | - |

---

## Guidelines for Bug Fixes

1. **Reproduce First**: Write or identify a failing test case replicating the bug prior to making code fixes.
2. **Never Mask Secrets**: Ensure no sensitive data (e.g., tokens, endpoints with keys) is ever logged in bug reports or stack traces.
3. **Paper-Trading Guardrails**: If an issue touches balance calculations or simulation state, thoroughly test edge cases (zero balance, rounding precision, partial fills).
4. **Link Tests**: Every bug resolution must be verified with an automated test in `tests/`.
