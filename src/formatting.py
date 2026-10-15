"""Adaptive formatting utilities for prices, indicators, and trade levels.

Preserves meaningful numerical precision across all asset tiers:
- Large cap assets (e.g. BTC, ETH, SOL >= $1.00): standard two decimal places.
- Mid/low cap assets ($0.01 to $1.00): four decimal places.
- Micro cap assets ($0.0001 to $0.01): six decimal places.
- Sub-cent / meme tokens (< $0.0001, e.g. BONK): eight decimal places or scientific notation.
- Missing, non-finite (NaN/Inf) values: explicit 'N/A' display, never '0.00'.
"""

from __future__ import annotations

import math
from typing import Any


def format_price(
    value: float | None,
    *,
    prefix: str = "",
    default: str = "N/A",
) -> str:
    """Format a price or currency amount with adaptive precision.

    Args:
        value: Numeric price to format.
        prefix: Optional prefix (e.g. '$').
        default: Fallback string for None or non-finite values.

    Returns:
        Formatted string preserving meaningful nonzero precision.
    """
    if value is None or not isinstance(value, (int, float)) or not math.isfinite(value):
        return default

    if value == 0.0:
        return f"{prefix}0.00"

    sign = "-" if value < 0 else ""
    abs_v = abs(value)

    if abs_v >= 1.0:
        body = f"{abs_v:,.2f}"
    elif 0.01 <= abs_v < 1.0:
        body = f"{abs_v:,.4f}"
    elif 0.0001 <= abs_v < 0.01:
        body = f"{abs_v:,.6f}"
    elif 1e-6 <= abs_v < 0.0001:
        body = f"{abs_v:,.8f}"
    else:
        # Extremely small magnitudes (< 1e-6) use scientific notation to prevent rounding to zero
        body = f"{abs_v:.4e}"

    return f"{sign}{prefix}{body}"


def format_atr(
    value: float | None,
    *,
    default: str = "N/A",
) -> str:
    """Format an Average True Range (ATR) value using adaptive price precision."""
    return format_price(value, prefix="", default=default)


def format_macd(
    value: float | None,
    *,
    default: str = "N/A",
) -> str:
    """Format MACD line, signal line, or histogram with magnitude-appropriate precision.

    Args:
        value: Numeric MACD metric to format.
        default: Fallback string for None or non-finite values.

    Returns:
        Formatted string distinguishing small positive/negative momentum from zero.
    """
    if value is None or not isinstance(value, (int, float)) or not math.isfinite(value):
        return default

    if value == 0.0:
        return "0.0000"

    abs_v = abs(value)

    if abs_v >= 0.01:
        return f"{value:,.4f}"
    elif 0.0001 <= abs_v < 0.01:
        return f"{value:,.6f}"
    else:
        # Sub-0.0001 momentum (common in micro-penny assets) uses scientific notation
        return f"{value:.4e}"


def format_rsi(
    value: float | None,
    *,
    decimals: int = 1,
    default: str = "N/A",
) -> str:
    """Format RSI indicator value."""
    if value is None or not isinstance(value, (int, float)) or not math.isfinite(value):
        return default
    return f"{value:.{decimals}f}"


def format_percentage(
    value: float | None,
    *,
    decimals: int = 1,
    default: str = "N/A",
) -> str:
    """Format percentage metric with '%' suffix."""
    if value is None or not isinstance(value, (int, float)) or not math.isfinite(value):
        return default
    return f"{value:.{decimals}f}%"


def format_indicator_value(
    key: str,
    value: Any,
    *,
    default: str = "N/A",
) -> str:
    """Intelligently format an arbitrary indicator key/value pair for display.

    Args:
        key: Name of the indicator (e.g. 'sma20', 'rsi', 'macd_histogram', 'atr').
        value: Numeric or object value.
        default: Fallback string for None or non-finite floats.
    """
    if value is None:
        return default
    if not isinstance(value, (int, float)):
        return str(value)
    if not math.isfinite(value):
        return default

    k = key.lower()

    if any(tok in k for tok in ("sma", "close", "price", "entry", "stop_loss", "take_profit")) or k == "atr":
        return format_price(value, default=default)

    if "macd" in k:
        return format_macd(value, default=default)

    if "rsi" in k:
        return f"{value:,.2f}"

    if "rvol" in k:
        return f"{value:.2f}x"

    if "rr_" in k or "risk_reward" in k:
        return f"{value:.2f}"

    # General float fallback
    abs_v = abs(value)
    if abs_v == 0.0:
        return "0.0000"
    if abs_v < 0.0001:
        return f"{value:.4e}"
    if abs_v < 10.0:
        return f"{value:,.4f}"
    return f"{value:,.2f}"
