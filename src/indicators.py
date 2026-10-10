"""Technical Indicators Calculation Module.

Provides deterministic, lookahead-free technical indicator calculations
for validated cryptocurrency candlestick data and price series using
Python's standard library.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Any, Sequence

from src.candlestick import Candle
from src.market_data import ValidationError


# ==============================================================================
# Data Structures
# ==============================================================================

@dataclass(frozen=True)
class MACDValue:
    """Immutable container for a single MACD bar calculation."""

    macd: float | None
    signal: float | None
    histogram: float | None


# ==============================================================================
# Validation Helpers
# ==============================================================================

def validate_indicator_period(period: Any, name: str = "period") -> int:
    """Validate that an indicator period is a positive integer.

    Args:
        period: Value to validate.
        name: Parameter name for descriptive error reporting.

    Returns:
        Validated integer period.

    Raises:
        ValidationError: If period is boolean, non-integer, or < 1.
    """
    if isinstance(period, bool) or not isinstance(period, int):
        raise ValidationError(
            f"Invalid {name}: expected positive int, got {type(period).__name__} ({period!r})."
        )
    if period < 1:
        raise ValidationError(
            f"Invalid {name}: must be >= 1, got {period}."
        )
    return period


def validate_macd_periods(
    fast_period: Any, slow_period: Any, signal_period: Any
) -> tuple[int, int, int]:
    """Validate MACD period parameters.

    Args:
        fast_period: Fast EMA period.
        slow_period: Slow EMA period.
        signal_period: Signal line EMA period.

    Returns:
        Tuple of (fast_period, slow_period, signal_period).

    Raises:
        ValidationError: If any period is invalid or fast_period >= slow_period.
    """
    f = validate_indicator_period(fast_period, "fast_period")
    s = validate_indicator_period(slow_period, "slow_period")
    sig = validate_indicator_period(signal_period, "signal_period")

    if f >= s:
        raise ValidationError(
            f"Invalid MACD parameters: fast_period ({f}) must be strictly less than slow_period ({s})."
        )
    return f, s, sig


def validate_candle_series(candles: Sequence[Candle]) -> Sequence[Candle]:
    """Validate a sequence of Candle instances for OHLC consistency and chronology.

    Args:
        candles: Sequence of Candle instances.

    Returns:
        The validated candle sequence.

    Raises:
        ValidationError: On invalid types, non-finite or non-positive prices,
                         OHLC inconsistencies, or non-chronological / overlapping timestamps.
    """
    if not candles:
        return candles

    for i, c in enumerate(candles):
        if not isinstance(c, Candle):
            raise ValidationError(
                f"Item at index {i} must be a Candle instance, got {type(c).__name__}."
            )
        # OHLC relationship and price positivity verification
        for price_name, price_val in (
            ("open_price", c.open_price),
            ("high_price", c.high_price),
            ("low_price", c.low_price),
            ("close_price", c.close_price),
        ):
            if not isinstance(price_val, (int, float)) or isinstance(price_val, bool):
                raise ValidationError(
                    f"Candle at index {i} has non-numeric {price_name}: {price_val!r}."
                )
            if not math.isfinite(price_val):
                raise ValidationError(
                    f"Candle at index {i} has non-finite {price_name}: {price_val}."
                )
            if price_val <= 0.0:
                raise ValidationError(
                    f"Candle at index {i} has non-positive {price_name}: {price_val}."
                )

        if c.high_price < c.open_price:
            raise ValidationError(
                f"Candle at index {i} has high ({c.high_price}) lower than open ({c.open_price})."
            )
        if c.high_price < c.close_price:
            raise ValidationError(
                f"Candle at index {i} has high ({c.high_price}) lower than close ({c.close_price})."
            )
        if c.high_price < c.low_price:
            raise ValidationError(
                f"Candle at index {i} has high ({c.high_price}) lower than low ({c.low_price})."
            )
        if c.low_price > c.open_price:
            raise ValidationError(
                f"Candle at index {i} has low ({c.low_price}) higher than open ({c.open_price})."
            )
        if c.low_price > c.close_price:
            raise ValidationError(
                f"Candle at index {i} has low ({c.low_price}) higher than close ({c.close_price})."
            )
        if c.close_time < c.open_time:
            raise ValidationError(
                f"Candle at index {i} has close_time ({c.close_time}) earlier than open_time ({c.open_time})."
            )

    # Chronology & non-overlapping checks
    for i in range(len(candles) - 1):
        c_curr = candles[i]
        c_next = candles[i + 1]

        if c_next.open_time <= c_curr.open_time:
            raise ValidationError(
                f"Candles at indices {i} and {i + 1} are not in strictly increasing chronological order: "
                f"open_time {c_curr.open_time} followed by {c_next.open_time}."
            )
        if c_next.open_time <= c_curr.close_time:
            raise ValidationError(
                f"Candles at indices {i} and {i + 1} overlap: next open_time ({c_next.open_time}) "
                f"<= current close_time ({c_curr.close_time})."
            )
        if c_next.close_time <= c_curr.close_time:
            raise ValidationError(
                f"Candles at indices {i} and {i + 1} have out-of-order close timestamps: "
                f"close_time {c_curr.close_time} followed by {c_next.close_time}."
            )

    return candles


def validate_price_series(prices: Sequence[float]) -> list[float]:
    """Validate a sequence of raw price numbers.

    Note: Chronological ordering is not checked on raw float sequences because
    pure price numbers carry no timestamps.

    Args:
        prices: Sequence of numeric price values.

    Returns:
        List of validated floats.

    Raises:
        ValidationError: On non-numeric, boolean, non-finite, or non-positive values.
    """
    if not prices:
        return []

    validated: list[float] = []
    for i, p in enumerate(prices):
        if isinstance(p, bool) or not isinstance(p, (int, float)):
            raise ValidationError(
                f"Price at index {i} must be a numeric float, got {type(p).__name__} ({p!r})."
            )
        f_val = float(p)
        if not math.isfinite(f_val):
            raise ValidationError(
                f"Price at index {i} is non-finite: {f_val}."
            )
        if f_val <= 0.0:
            raise ValidationError(
                f"Price at index {i} must be strictly positive, got {f_val}."
            )
        validated.append(f_val)

    return validated


def extract_close_prices(data: Sequence[Candle] | Sequence[float]) -> list[float]:
    """Extract and validate close prices from either Candle or float sequence.

    Args:
        data: Sequence of Candle instances or raw float prices.

    Returns:
        List of validated close price floats.

    Raises:
        ValidationError: If elements fail validation or if the sequence mixes
                         Candles and non-Candles.
    """
    if not data:
        return []

    first = data[0]
    if isinstance(first, Candle):
        # Validate all as Candle
        for i, item in enumerate(data):
            if not isinstance(item, Candle):
                raise ValidationError(
                    f"Mixed sequence detected at index {i}: expected Candle, got {type(item).__name__}."
                )
        validate_candle_series(data)  # type: ignore[arg-type]
        return [c.close_price for c in data]  # type: ignore[union-attr]

    # Validate all as raw prices
    for i, item in enumerate(data):
        if isinstance(item, Candle):
            raise ValidationError(
                f"Mixed sequence detected at index {i}: expected numeric price, got Candle."
            )
    return validate_price_series(data)  # type: ignore[arg-type]


# ==============================================================================
# Technical Indicator Calculations
# ==============================================================================

def calculate_sma(
    data: Sequence[Candle] | Sequence[float],
    period: int = 14,
) -> list[float | None]:
    """Calculate the Simple Moving Average (SMA) over a price or candle series.

    Formula:
        SMA_t = (1 / n) * sum(prices[t - i] for i in range(n))

    First valid index:
        index (period - 1). Indices 0 to (period - 2) are None.

    Args:
        data: Sequence of Candle objects or positive float prices.
        period: Number of periods for the moving average (default: 14).

    Returns:
        List of length len(data), containing None during the warm-up period
        and float SMA values thereafter.

    Raises:
        ValidationError: On invalid period, non-numeric prices, or invalid candles.
    """
    n = validate_indicator_period(period, "period")
    prices = extract_close_prices(data)
    total_len = len(prices)

    if total_len == 0:
        return []

    result: list[float | None] = [None] * total_len
    if total_len < n:
        return result

    # Running sum for precision and efficiency
    window_sum = sum(prices[:n])
    result[n - 1] = window_sum / n

    for t in range(n, total_len):
        window_sum += prices[t] - prices[t - n]
        result[t] = window_sum / n

    return result


def calculate_ema(
    data: Sequence[Candle] | Sequence[float],
    period: int = 14,
) -> list[float | None]:
    """Calculate the Exponential Moving Average (EMA) over a price or candle series.

    Formula:
        multiplier = 2 / (period + 1)
        EMA_{n-1} = SMA_{n-1} (initial seed at index period - 1)
        EMA_t = (price_t * multiplier) + (EMA_{t-1} * (1 - multiplier))

    First valid index:
        index (period - 1). Indices 0 to (period - 2) are None.

    Args:
        data: Sequence of Candle objects or positive float prices.
        period: Number of periods for the exponential moving average (default: 14).

    Returns:
        List of length len(data), containing None during the warm-up period
        and float EMA values thereafter.

    Raises:
        ValidationError: On invalid period, non-numeric prices, or invalid candles.
    """
    n = validate_indicator_period(period, "period")
    prices = extract_close_prices(data)
    total_len = len(prices)

    if total_len == 0:
        return []

    result: list[float | None] = [None] * total_len
    if total_len < n:
        return result

    multiplier = 2.0 / (n + 1.0)

    # Initial seed is the SMA of the first n prices
    ema_prev = sum(prices[:n]) / n
    result[n - 1] = ema_prev

    for t in range(n, total_len):
        ema_curr = (prices[t] * multiplier) + (ema_prev * (1.0 - multiplier))
        result[t] = ema_curr
        ema_prev = ema_curr

    return result


def calculate_rsi(
    data: Sequence[Candle] | Sequence[float],
    period: int = 14,
) -> list[float | None]:
    """Calculate the Relative Strength Index (RSI) using Wilder's smoothing.

    Formula:
        delta_t = price_t - price_{t-1}
        gain_t = max(delta_t, 0), loss_t = max(-delta_t, 0)
        Seed at index n (requires n + 1 candles):
            avg_gain_n = (1 / n) * sum(gain_{1..n})
            avg_loss_n = (1 / n) * sum(loss_{1..n})
        Wilder's smoothing for t > n:
            avg_gain_t = (avg_gain_{t-1} * (n - 1) + gain_t) / n
            avg_loss_t = (avg_loss_{t-1} * (n - 1) + loss_t) / n
        RSI:
            If avg_gain + avg_loss == 0.0: RSI = 50.0 (flat market)
            Else if avg_loss == 0.0: RSI = 100.0 (all gains)
            Else if avg_gain == 0.0: RSI = 0.0 (all losses)
            Else: RSI = 100.0 * (avg_gain / (avg_gain + avg_loss))

    Output range:
        Strictly bounded inclusive [0.0, 100.0].

    First valid index:
        index period. Indices 0 to (period - 1) are None (count of None is period).

    Args:
        data: Sequence of Candle objects or positive float prices.
        period: Number of periods for RSI (default: 14).

    Returns:
        List of length len(data), containing None during warm-up and
        float RSI values in [0.0, 100.0] thereafter.

    Raises:
        ValidationError: On invalid period, non-numeric prices, or invalid candles.
    """
    n = validate_indicator_period(period, "period")
    prices = extract_close_prices(data)
    total_len = len(prices)

    if total_len == 0:
        return []

    result: list[float | None] = [None] * total_len
    # RSI requires at least n + 1 prices for n price deltas
    if total_len < n + 1:
        return result

    # Compute deltas for initial window
    gains: list[float] = []
    losses: list[float] = []
    for i in range(1, n + 1):
        diff = prices[i] - prices[i - 1]
        gains.append(max(diff, 0.0))
        losses.append(max(-diff, 0.0))

    avg_gain = sum(gains) / n
    avg_loss = sum(losses) / n

    def _calc_rsi_val(g: float, l: float) -> float:
        total = g + l
        if total == 0.0:
            return 50.0
        if l == 0.0:
            return 100.0
        if g == 0.0:
            return 0.0
        val = 100.0 * (g / total)
        # Ensure strict mathematical bound within [0.0, 100.0]
        return max(0.0, min(100.0, val))

    result[n] = _calc_rsi_val(avg_gain, avg_loss)

    for t in range(n + 1, total_len):
        diff = prices[t] - prices[t - 1]
        gain = max(diff, 0.0)
        loss = max(-diff, 0.0)

        avg_gain = (avg_gain * (n - 1) + gain) / n
        avg_loss = (avg_loss * (n - 1) + loss) / n

        result[t] = _calc_rsi_val(avg_gain, avg_loss)

    return result


def calculate_atr(
    candles: Sequence[Candle],
    period: int = 14,
) -> list[float | None]:
    """Calculate the Average True Range (ATR) using Wilder's smoothing.

    True Range (TR_t):
        For t = 0:
            TR_0 = high_0 - low_0
        For t >= 1:
            TR_t = max(
                high_t - low_t,
                abs(high_t - close_{t-1}),
                abs(low_t - close_{t-1})
            )

    Smoothing:
        Initial seed at index (period - 1):
            ATR_{n-1} = (1 / n) * sum(TR_0 .. TR_{n-1})
        Wilder's smoothing for t >= period:
            ATR_t = (ATR_{t-1} * (n - 1) + TR_t) / n

    Output range:
        Guaranteed non-negative (>= 0.0).

    First valid index:
        index (period - 1). Indices 0 to (period - 2) are None.

    Args:
        candles: Sequence of validated Candle instances.
        period: Number of periods for ATR (default: 14).

    Returns:
        List of length len(candles), containing None during warm-up and
        non-negative float ATR values thereafter.

    Raises:
        ValidationError: On invalid period or invalid candle sequence.
    """
    n = validate_indicator_period(period, "period")
    if not candles:
        return []

    validate_candle_series(candles)
    total_len = len(candles)

    result: list[float | None] = [None] * total_len
    if total_len < n:
        return result

    # Calculate True Range for all bars
    true_ranges: list[float] = [candles[0].high_price - candles[0].low_price]
    for t in range(1, total_len):
        c_curr = candles[t]
        c_prev_close = candles[t - 1].close_price

        tr_val = max(
            c_curr.high_price - c_curr.low_price,
            abs(c_curr.high_price - c_prev_close),
            abs(c_curr.low_price - c_prev_close),
        )
        true_ranges.append(tr_val)

    # Initial seed at index n - 1
    atr_prev = sum(true_ranges[:n]) / n
    result[n - 1] = max(0.0, atr_prev)

    for t in range(n, total_len):
        atr_curr = (atr_prev * (n - 1) + true_ranges[t]) / n
        result[t] = max(0.0, atr_curr)
        atr_prev = atr_curr

    return result


def calculate_macd(
    data: Sequence[Candle] | Sequence[float],
    fast_period: int = 12,
    slow_period: int = 26,
    signal_period: int = 9,
) -> list[MACDValue]:
    """Calculate Moving Average Convergence Divergence (MACD).

    Components:
        MACD Line: EMA(fast_period) - EMA(slow_period)
        Signal Line: EMA(signal_period) applied to the valid MACD line series
        Histogram: MACD Line - Signal Line

    Warm-up & First-Valid Indices:
        MACD Line: first valid at index (slow_period - 1).
        Signal Line & Histogram: first valid at index (slow_period + signal_period - 2).

    Args:
        data: Sequence of Candle objects or positive float prices.
        fast_period: Fast EMA period (default: 12).
        slow_period: Slow EMA period (default: 26).
        signal_period: Signal line EMA period (default: 9).

    Returns:
        List of MACDValue instances matching len(data).

    Raises:
        ValidationError: If periods are invalid, fast_period >= slow_period,
                         or prices fail validation.
    """
    f, s, sig = validate_macd_periods(fast_period, slow_period, signal_period)
    prices = extract_close_prices(data)
    total_len = len(prices)

    if total_len == 0:
        return []

    # Calculate Fast and Slow EMAs
    fast_ema = calculate_ema(prices, f)
    slow_ema = calculate_ema(prices, s)

    # Calculate MACD Line
    macd_line: list[float | None] = [None] * total_len
    for i in range(total_len):
        if slow_ema[i] is not None and fast_ema[i] is not None:
            macd_line[i] = fast_ema[i] - slow_ema[i]

    # Calculate Signal Line as EMA over valid MACD line points
    signal_line: list[float | None] = [None] * total_len
    histogram: list[float | None] = [None] * total_len

    # First valid index for MACD is s - 1
    # To compute signal EMA of period sig, we need sig valid MACD points
    first_signal_idx = s + sig - 2

    if total_len > first_signal_idx:
        # Collect first sig valid MACD points (from index s - 1 to s + sig - 2)
        valid_initial_macd = [
            macd_line[idx]
            for idx in range(s - 1, first_signal_idx + 1)
        ]
        # Initial seed for Signal is SMA of first sig MACD points
        sig_prev = sum(valid_initial_macd) / sig  # type: ignore[arg-type]
        signal_line[first_signal_idx] = sig_prev
        histogram[first_signal_idx] = macd_line[first_signal_idx] - sig_prev  # type: ignore[operator]

        sig_multiplier = 2.0 / (sig + 1.0)

        for t in range(first_signal_idx + 1, total_len):
            m_val = macd_line[t]
            if m_val is not None:
                sig_curr = (m_val * sig_multiplier) + (sig_prev * (1.0 - sig_multiplier))
                signal_line[t] = sig_curr
                histogram[t] = m_val - sig_curr
                sig_prev = sig_curr

    return [
        MACDValue(
            macd=macd_line[i],
            signal=signal_line[i],
            histogram=histogram[i],
        )
        for i in range(total_len)
    ]
