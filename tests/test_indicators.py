"""Unit Tests for Technical Indicators Calculation Module.

Tests cover mathematical accuracy, first-valid index boundaries, Wilder's smoothing,
precision preservation, edge cases (flat prices, zero volatility, inclusive RSI bounds,
decelerating MACD), and input validation.
"""

from __future__ import annotations

import math
import pytest

from src.candlestick import Candle
from src.indicators import (
    MACDValue,
    calculate_atr,
    calculate_ema,
    calculate_macd,
    calculate_rsi,
    calculate_sma,
    extract_close_prices,
    validate_candle_series,
    validate_indicator_period,
    validate_macd_periods,
    validate_price_series,
)
from src.market_data import ValidationError


# ==============================================================================
# Helper Factories
# ==============================================================================

def make_candle(
    index: int,
    open_price: float = 100.0,
    high_price: float = 105.0,
    low_price: float = 95.0,
    close_price: float = 100.0,
    volume: float = 10.0,
    symbol: str = "BTCUSDT",
    timeframe: str = "1h",
    duration_ms: int = 3_600_000,
) -> Candle:
    """Create a validated test candle with deterministic timestamps."""
    open_time = index * duration_ms
    close_time = open_time + duration_ms - 1
    return Candle(
        symbol=symbol,
        timeframe=timeframe,
        open_time=open_time,
        open_price=open_price,
        high_price=high_price,
        low_price=low_price,
        close_price=close_price,
        volume=volume,
        close_time=close_time,
        is_closed=True,
    )


# ==============================================================================
# 1. Validation Helper Tests
# ==============================================================================

def test_validate_indicator_period_valid():
    """Verify that positive integers pass validation."""
    assert validate_indicator_period(1) == 1
    assert validate_indicator_period(14) == 14
    assert validate_indicator_period(200) == 200


@pytest.mark.parametrize("invalid_p", [0, -1, -50, True, False, 14.5, "14", None])
def test_validate_indicator_period_invalid(invalid_p):
    """Verify that zero, negatives, booleans, floats, and strings raise ValidationError."""
    with pytest.raises(ValidationError):
        validate_indicator_period(invalid_p)


def test_validate_macd_periods_valid():
    """Verify valid MACD periods."""
    assert validate_macd_periods(12, 26, 9) == (12, 26, 9)
    assert validate_macd_periods(5, 10, 3) == (5, 10, 3)


@pytest.mark.parametrize(
    "f,s,sig",
    [
        (26, 12, 9),  # fast > slow
        (12, 12, 9),  # fast == slow
        (0, 26, 9),   # fast <= 0
        (12, 0, 9),   # slow <= 0
        (12, 26, 0),  # signal <= 0
        (True, 26, 9),# boolean
    ],
)
def test_validate_macd_periods_invalid(f, s, sig):
    """Verify invalid MACD combinations raise ValidationError."""
    with pytest.raises(ValidationError):
        validate_macd_periods(f, s, sig)


def test_validate_price_series_valid():
    """Verify valid float and int prices are accepted and converted to float."""
    prices = [10, 20.5, 30]
    result = validate_price_series(prices)
    assert result == [10.0, 20.5, 30.0]


@pytest.mark.parametrize(
    "invalid_prices",
    [
        [10.0, -5.0, 20.0],
        [10.0, 0.0, 20.0],
        [10.0, float("nan"), 20.0],
        [10.0, float("inf"), 20.0],
        [10.0, True, 20.0],
        [10.0, "not-a-number", 20.0],
    ],
)
def test_validate_price_series_invalid(invalid_prices):
    """Verify non-finite, negative, zero, and non-numeric prices raise ValidationError."""
    with pytest.raises(ValidationError):
        validate_price_series(invalid_prices)


def test_validate_candle_series_invalid_item():
    """Verify non-Candle items raise ValidationError."""
    with pytest.raises(ValidationError, match="must be a Candle instance"):
        validate_candle_series([make_candle(0), "not-a-candle"])  # type: ignore[list-item]


def test_validate_candle_series_out_of_order():
    """Verify out-of-order candle timestamps raise ValidationError."""
    c0 = make_candle(1)
    c1 = make_candle(0)
    with pytest.raises(ValidationError, match="chronological order"):
        validate_candle_series([c0, c1])


def test_validate_candle_series_overlapping():
    """Verify overlapping candle timestamps raise ValidationError."""
    # c0 opens at 0, closes at 3599999. c1 opens at 1000000 (before c0 closed)
    c0 = make_candle(0, duration_ms=3_600_000)
    c1 = Candle(
        symbol="BTCUSDT",
        timeframe="1h",
        open_time=1_000_000,
        open_price=100.0,
        high_price=105.0,
        low_price=95.0,
        close_price=100.0,
        volume=10.0,
        close_time=4_599_999,
        is_closed=True,
    )
    with pytest.raises(ValidationError, match="overlap"):
        validate_candle_series([c0, c1])


def test_extract_close_prices_mixed_raises():
    """Verify mixing Candle and float in a sequence raises ValidationError."""
    mixed = [make_candle(0), 100.0]
    with pytest.raises(ValidationError, match="Mixed sequence"):
        extract_close_prices(mixed)  # type: ignore[arg-type]

    mixed_reverse = [100.0, make_candle(1)]
    with pytest.raises(ValidationError, match="Mixed sequence"):
        extract_close_prices(mixed_reverse)  # type: ignore[arg-type]


# ==============================================================================
# 2. SMA (Simple Moving Average) Tests
# ==============================================================================

def test_sma_known_calculation():
    """Verify SMA calculation against known manual vector."""
    prices = [10.0, 20.0, 30.0, 40.0, 50.0]
    # Period = 3
    # index 0: None
    # index 1: None
    # index 2: (10 + 20 + 30) / 3 = 20.0
    # index 3: (20 + 30 + 40) / 3 = 30.0
    # index 4: (30 + 40 + 50) / 3 = 40.0
    res = calculate_sma(prices, period=3)
    assert len(res) == 5
    assert res[0] is None
    assert res[1] is None
    assert math.isclose(res[2], 20.0)
    assert math.isclose(res[3], 30.0)
    assert math.isclose(res[4], 40.0)


def test_sma_first_valid_index_boundary():
    """Verify SMA has exactly (period - 1) None values and index (period - 1) is valid."""
    prices = [100.0] * 20
    period = 5
    res = calculate_sma(prices, period=period)
    assert len(res) == 20
    # First 4 must be None
    assert all(res[i] is None for i in range(period - 1))
    # Index 4 must be 100.0
    assert math.isclose(res[period - 1], 100.0)
    # Remaining must be 100.0
    assert all(math.isclose(res[i], 100.0) for i in range(period - 1, 20))


def test_sma_empty_and_insufficient():
    """Verify SMA handles empty and shorter-than-period sequences cleanly."""
    assert calculate_sma([], period=5) == []
    prices = [10.0, 20.0]
    res = calculate_sma(prices, period=5)
    assert res == [None, None]


def test_sma_with_candle_objects():
    """Verify calculate_sma extracts close_price from Candle sequences."""
    candles = [
        make_candle(
            i,
            open_price=float(10 * (i + 1)),
            high_price=float(10 * (i + 1) + 2),
            low_price=float(10 * (i + 1) - 2),
            close_price=float(10 * (i + 1)),
        )
        for i in range(5)
    ]
    res = calculate_sma(candles, period=3)
    assert res[0] is None
    assert res[1] is None
    assert math.isclose(res[2], 20.0)
    assert math.isclose(res[4], 40.0)


def test_sma_preserves_precision():
    """Verify SMA does not round prematurely."""
    prices = [1.123456789, 2.987654321, 3.555555555]
    res = calculate_sma(prices, period=3)
    expected = sum(prices) / 3.0
    assert res[2] == expected


# ==============================================================================
# 3. EMA (Exponential Moving Average) Tests
# ==============================================================================

def test_ema_known_calculation():
    """Verify EMA calculation against known manual vector."""
    prices = [10.0, 20.0, 30.0, 40.0]
    period = 2
    # alpha = 2 / (2 + 1) = 2/3
    # index 0: None
    # index 1: SMA([10, 20]) = 15.0
    # index 2: 30 * (2/3) + 15 * (1/3) = 25.0
    # index 3: 40 * (2/3) + 25 * (1/3) = 80/3 + 25/3 = 105/3 = 35.0
    res = calculate_ema(prices, period=period)
    assert len(res) == 4
    assert res[0] is None
    assert math.isclose(res[1], 15.0)
    assert math.isclose(res[2], 25.0)
    assert math.isclose(res[3], 35.0)


def test_ema_first_valid_index_boundary():
    """Verify EMA first valid index is (period - 1)."""
    prices = [50.0] * 10
    period = 4
    res = calculate_ema(prices, period=period)
    assert len(res) == 10
    assert all(res[i] is None for i in range(period - 1))
    assert math.isclose(res[period - 1], 50.0)


def test_ema_flat_prices():
    """Verify EMA of constant prices remains constant."""
    prices = [42.0] * 15
    res = calculate_ema(prices, period=5)
    for i in range(4, 15):
        assert math.isclose(res[i], 42.0)


def test_ema_insufficient_history():
    """Verify EMA with fewer elements than period returns all None."""
    assert calculate_ema([10.0, 20.0], period=5) == [None, None]
    assert calculate_ema([], period=5) == []


# ==============================================================================
# 4. RSI (Relative Strength Index) Tests
# ==============================================================================

def test_rsi_first_valid_index():
    """Verify RSI first valid index is exactly period (requiring period + 1 prices)."""
    period = 14
    prices = [100.0 + i for i in range(30)]
    res = calculate_rsi(prices, period=period)
    assert len(res) == 30
    # Indices 0 to 13 must be None
    assert all(res[i] is None for i in range(period))
    # Index 14 must be a valid float
    assert isinstance(res[period], float)


def test_rsi_all_gains_is_100():
    """Verify strictly increasing prices result in RSI == 100.0."""
    period = 5
    prices = [10.0, 11.0, 12.0, 13.0, 14.0, 15.0, 16.0]
    res = calculate_rsi(prices, period=period)
    # First valid is index 5
    assert res[5] == 100.0
    assert res[6] == 100.0


def test_rsi_all_losses_is_0():
    """Verify strictly decreasing prices result in RSI == 0.0."""
    period = 5
    prices = [20.0, 19.0, 18.0, 17.0, 16.0, 15.0, 14.0]
    res = calculate_rsi(prices, period=period)
    assert res[5] == 0.0
    assert res[6] == 0.0


def test_rsi_flat_prices_is_50():
    """Verify constant prices result in neutral RSI == 50.0."""
    period = 5
    prices = [100.0] * 10
    res = calculate_rsi(prices, period=period)
    for i in range(period, 10):
        assert res[i] == 50.0


def test_rsi_inclusive_bounds():
    """Verify all valid RSI values stay strictly within [0.0, 100.0]."""
    import random
    rng = random.Random(42)
    price = 100.0
    prices = [price]
    for _ in range(100):
        price += rng.uniform(-5.0, 5.0)
        prices.append(max(price, 1.0))

    res = calculate_rsi(prices, period=14)
    for val in res[14:]:
        assert val is not None
        assert 0.0 <= val <= 100.0


def test_rsi_insufficient_history():
    """Verify RSI with fewer than period + 1 prices returns all None."""
    prices = [10.0] * 14
    res = calculate_rsi(prices, period=14)
    assert len(res) == 14
    assert all(v is None for v in res)


# ==============================================================================
# 5. ATR (Average True Range) Tests
# ==============================================================================

def test_atr_first_valid_index():
    """Verify ATR first valid index is (period - 1)."""
    period = 14
    candles = [make_candle(i) for i in range(20)]
    res = calculate_atr(candles, period=period)
    assert len(res) == 20
    assert all(res[i] is None for i in range(period - 1))
    assert isinstance(res[period - 1], float)


def test_atr_flat_candles_zero():
    """Verify candles with high == low == close produce ATR == 0.0."""
    candles = [
        make_candle(i, open_price=100.0, high_price=100.0, low_price=100.0, close_price=100.0)
        for i in range(10)
    ]
    res = calculate_atr(candles, period=5)
    for i in range(4, 10):
        assert res[i] == 0.0


def test_atr_known_true_range_formula():
    """Verify ATR computes max(high-low, abs(high-prev_close), abs(low-prev_close))."""
    # Candle 0: high 110, low 100, close 105 -> TR0 = 10.0
    # Candle 1: gap up. high 130, low 120, close 125.
    #   high - low = 10.0
    #   abs(high - prev_close) = abs(130 - 105) = 25.0
    #   abs(low - prev_close) = abs(120 - 105) = 15.0
    #   TR1 = max(10, 25, 15) = 25.0
    c0 = make_candle(0, open_price=100.0, high_price=110.0, low_price=100.0, close_price=105.0)
    c1 = make_candle(1, open_price=120.0, high_price=130.0, low_price=120.0, close_price=125.0)
    res = calculate_atr([c0, c1], period=2)
    # Seed at index 1 is average of TR0 (10) and TR1 (25) = 17.5
    assert res[0] is None
    assert math.isclose(res[1], 17.5)


def test_atr_non_negative():
    """Verify ATR is always >= 0.0."""
    candles = [make_candle(i, high_price=100.0 + i, low_price=100.0 - i) for i in range(10)]
    res = calculate_atr(candles, period=3)
    for v in res[2:]:
        assert v is not None
        assert v >= 0.0


# ==============================================================================
# 6. MACD Tests
# ==============================================================================

def test_macd_first_valid_indices():
    """Verify MACD line, signal line, and histogram first valid indices."""
    prices = [100.0 + i for i in range(50)]
    # fast=12, slow=26, signal=9
    res = calculate_macd(prices, fast_period=12, slow_period=26, signal_period=9)
    assert len(res) == 50

    # MACD line valid from index 25 (slow - 1)
    assert all(res[i].macd is None for i in range(25))
    assert res[25].macd is not None

    # Signal & Histogram valid from index 33 (slow + signal - 2 = 26 + 9 - 2 = 33)
    assert all(res[i].signal is None for i in range(33))
    assert all(res[i].histogram is None for i in range(33))
    assert res[33].signal is not None
    assert res[33].histogram is not None

    # Verify histogram == macd - signal
    for i in range(33, 50):
        assert math.isclose(res[i].histogram, res[i].macd - res[i].signal)


def test_macd_flat_prices():
    """Verify flat prices produce zero MACD, signal, and histogram."""
    prices = [100.0] * 40
    res = calculate_macd(prices, fast_period=12, slow_period=26, signal_period=9)
    for i in range(33, 40):
        assert math.isclose(res[i].macd, 0.0)
        assert math.isclose(res[i].signal, 0.0)
        assert math.isclose(res[i].histogram, 0.0)


def test_macd_decelerating_price_produces_negative_histogram():
    """Verify that decelerating price growth can cause histogram < 0 despite monotonic price rise."""
    # Rapid price rise (+10 each bar) for 40 bars, then sudden deceleration (+0.01 each bar) for 10 bars
    prices = [100.0]
    for _ in range(40):
        prices.append(prices[-1] + 10.0)
    for _ in range(15):
        prices.append(prices[-1] + 0.01)

    # All prices are strictly monotonically increasing
    for i in range(1, len(prices)):
        assert prices[i] > prices[i - 1]

    res = calculate_macd(prices, fast_period=12, slow_period=26, signal_period=9)
    # In the deceleration phase, MACD drops below signal line, producing negative histogram
    has_negative_histogram = any(
        item.histogram is not None and item.histogram < 0.0 for item in res[42:]
    )
    assert has_negative_histogram, "Decelerating monotonic prices should produce a negative histogram"


# ==============================================================================
# 7. Lookahead Bias & Determinism Tests
# ==============================================================================

def test_no_lookahead_bias():
    """Verify that adding a future candle does not alter past indicator values."""
    prices_history = [100.0 + (i % 5) for i in range(30)]
    sma_before = calculate_sma(prices_history, period=10)
    ema_before = calculate_ema(prices_history, period=10)
    rsi_before = calculate_rsi(prices_history, period=10)

    # Append a future candle
    prices_extended = prices_history + [999.0]
    sma_after = calculate_sma(prices_extended, period=10)
    ema_after = calculate_ema(prices_extended, period=10)
    rsi_after = calculate_rsi(prices_extended, period=10)

    for i in range(len(prices_history)):
        assert sma_before[i] == sma_after[i]
        assert ema_before[i] == ema_after[i]
        assert rsi_before[i] == rsi_after[i]


# ==============================================================================
# 8. Additional Edge Cases & Standard Datasets
# ==============================================================================

def test_rsi_wilder_sample_table():
    """Verify RSI calculation against Wilder's standard 14-day sample table."""
    # Welles Wilder Jr. (1978) sample dataset
    prices = [
        44.34, 44.09, 44.15, 43.61, 44.33, 44.83, 45.10, 45.42,
        45.84, 46.08, 45.89, 46.03, 45.61, 46.28, 46.28, 46.00,
    ]
    res = calculate_rsi(prices, period=14)
    assert len(res) == 16
    # First 14 are None
    assert all(res[i] is None for i in range(14))
    # At index 14, standard Wilder RSI is ~70.46
    assert res[14] is not None
    assert math.isclose(res[14], 70.464135, abs_tol=1e-4)


def test_atr_empty_and_insufficient():
    """Verify ATR handles empty and insufficient candle sequences."""
    assert calculate_atr([], period=14) == []
    candles = [make_candle(i) for i in range(5)]
    res = calculate_atr(candles, period=14)
    assert len(res) == 5
    assert all(v is None for v in res)


def test_atr_invalid_period_raises():
    """Verify calculate_atr raises ValidationError on invalid period."""
    candles = [make_candle(0)]
    with pytest.raises(ValidationError):
        calculate_atr(candles, period=0)
    with pytest.raises(ValidationError):
        calculate_atr(candles, period=-1)


def test_macd_empty_and_insufficient():
    """Verify MACD with empty list and fewer candles than slow period."""
    assert calculate_macd([], 12, 26, 9) == []
    prices = [100.0] * 20
    res = calculate_macd(prices, 12, 26, 9)
    assert len(res) == 20
    assert all(item.macd is None for item in res)
    assert all(item.signal is None for item in res)
    assert all(item.histogram is None for item in res)


def test_macd_partial_warmup():
    """Verify MACD line is populated before Signal line during intermediate warmup."""
    prices = [100.0 + i for i in range(30)]
    # slow=26, signal=9. MACD line starts at 25. Signal starts at 33.
    res = calculate_macd(prices, 12, 26, 9)
    # Indices 25 through 29 should have macd populated, but signal and histogram None
    for i in range(25, 30):
        assert res[i].macd is not None
        assert res[i].signal is None
        assert res[i].histogram is None


def test_single_price_indicators():
    """Verify behavior on single-price input."""
    assert calculate_sma([100.0], period=1) == [100.0]
    assert calculate_ema([100.0], period=1) == [100.0]
    assert calculate_rsi([100.0], period=1) == [None]


def test_calculate_atr_rejects_raw_price_floats():
    """Verify calculate_atr rejects raw price floats with ValidationError."""
    with pytest.raises(ValidationError, match="must be a Candle instance"):
        calculate_atr([100.0, 105.0, 110.0])  # type: ignore[list-item]


def test_calculate_atr_rejects_mixed_objects():
    """Verify calculate_atr rejects sequences with non-Candle items."""
    with pytest.raises(ValidationError, match="must be a Candle instance"):
        calculate_atr([make_candle(0), "not-a-candle"])  # type: ignore[list-item]


def test_calculate_atr_rejects_invalid_candle_ohlc():
    """Verify calculate_atr rejects candle sequences with invalid OHLC relationships."""
    invalid_candle = make_candle(0, high_price=90.0, low_price=100.0)
    with pytest.raises(ValidationError, match="lower than"):
        calculate_atr([invalid_candle])


def test_calculate_atr_rejects_non_positive_prices():
    """Verify calculate_atr rejects candle sequences with non-positive prices."""
    invalid_candle = make_candle(0, close_price=-10.0)
    with pytest.raises(ValidationError, match="non-positive"):
        calculate_atr([invalid_candle])
