"""Unit Tests for Market Analysis Engine Module.

Tests cover MarketAnalyzer, MarketAnalysisSnapshot immutability,
deterministic trend regime classification (BULLISH, BEARISH, NEUTRAL),
insufficient history handling, and zero volatility detection.
"""

from __future__ import annotations

import math
from dataclasses import FrozenInstanceError
from types import MappingProxyType
import pytest

from src.analysis import (
    REGIME_BEARISH,
    REGIME_BULLISH,
    REGIME_NEUTRAL,
    MarketAnalysisSnapshot,
    MarketAnalyzer,
)
from src.candlestick import Candle
from src.indicators import MACDValue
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
# 1. MarketAnalyzer Initialization Tests
# ==============================================================================

def test_market_analyzer_defaults():
    """Verify default initialization parameters."""
    analyzer = MarketAnalyzer()
    assert analyzer.sma_periods == (20, 50)
    assert analyzer.ema_periods == (12, 26)
    assert analyzer.rsi_period == 14
    assert analyzer.macd_fast == 12
    assert analyzer.macd_slow == 26
    assert analyzer.macd_signal == 9
    assert analyzer.atr_period == 14


def test_market_analyzer_empty_periods_raises():
    """Verify empty period lists raise ValidationError."""
    with pytest.raises(ValidationError):
        MarketAnalyzer(sma_periods=())
    with pytest.raises(ValidationError):
        MarketAnalyzer(ema_periods=())


def test_market_analyzer_invalid_periods_raises():
    """Verify invalid periods raise ValidationError."""
    with pytest.raises(ValidationError):
        MarketAnalyzer(rsi_period=0)
    with pytest.raises(ValidationError):
        MarketAnalyzer(macd_fast=26, macd_slow=12)


# ==============================================================================
# 2. Input Validation Tests
# ==============================================================================

def test_analyze_empty_sequence_raises():
    """Verify analyze on empty candle sequence raises ValidationError."""
    analyzer = MarketAnalyzer()
    with pytest.raises(ValidationError, match="cannot be empty"):
        analyzer.analyze([])


def test_analyze_invalid_items_raises():
    """Verify analyze with non-Candle items raises ValidationError."""
    analyzer = MarketAnalyzer()
    with pytest.raises(ValidationError):
        analyzer.analyze([make_candle(0), "bad-candle"])  # type: ignore[list-item]


# ==============================================================================
# 3. Snapshot Immutability & Defensive Copies
# ==============================================================================

def test_snapshot_frozen():
    """Verify MarketAnalysisSnapshot is immutable and frozen."""
    snapshot = MarketAnalysisSnapshot(
        symbol="BTCUSDT",
        timeframe="1h",
        timestamp=1000,
        latest_close=100.0,
        sma=MappingProxyType({20: 100.0}),
        ema=MappingProxyType({12: 100.0}),
        rsi=50.0,
        macd=MACDValue(macd=0.0, signal=0.0, histogram=0.0),
        atr=1.5,
        trend_regime=REGIME_NEUTRAL,
        summary="Test summary",
    )
    with pytest.raises((FrozenInstanceError, AttributeError)):
        snapshot.symbol = "ETHUSDT"  # type: ignore[misc]

    with pytest.raises(TypeError):
        snapshot.sma[20] = 999.0  # type: ignore[index]


def test_snapshot_defensive_dict_copy():
    """Verify modifying a dictionary passed into snapshot does not mutate the snapshot."""
    raw_sma = {20: 100.0, 50: 95.0}
    raw_ema = {12: 101.0, 26: 98.0}
    snapshot = MarketAnalysisSnapshot(
        symbol="BTCUSDT",
        timeframe="1h",
        timestamp=1000,
        latest_close=100.0,
        sma=raw_sma,  # type: ignore[arg-type]
        ema=raw_ema,  # type: ignore[arg-type]
        rsi=50.0,
        macd=None,
        atr=1.5,
        trend_regime=REGIME_NEUTRAL,
        summary="Defensive copy test",
    )
    # Mutate the external dictionaries
    raw_sma[20] = 999999.0
    raw_ema[12] = 888888.0

    # Snapshot values must remain unchanged
    assert snapshot.sma[20] == 100.0
    assert snapshot.ema[12] == 101.0


# ==============================================================================
# 4. Snapshot Metadata Alignment
# ==============================================================================

def test_snapshot_metadata_alignment():
    """Verify snapshot metadata originates strictly from the latest candle."""
    candles = [make_candle(i, symbol="SOLUSDT", timeframe="15m") for i in range(10)]
    analyzer = MarketAnalyzer()
    snapshot = analyzer.analyze(candles)

    assert snapshot.symbol == "SOLUSDT"
    assert snapshot.timeframe == "15m"
    assert snapshot.timestamp == candles[-1].close_time
    assert snapshot.latest_close == candles[-1].close_price


# ==============================================================================
# 5. Trend Regime Classification Tests
# ==============================================================================

def test_insufficient_history_is_neutral():
    """Verify insufficient candle history (<50 bars) classifies regime as NEUTRAL."""
    candles = [make_candle(i) for i in range(30)]
    analyzer = MarketAnalyzer()
    snapshot = analyzer.analyze(candles)

    assert snapshot.trend_regime == REGIME_NEUTRAL
    assert "Insufficient candle history" in snapshot.summary
    assert snapshot.sma[50] is None


def test_zero_volatility_is_neutral():
    """Verify ATR == 0.0 (zero market volatility) classifies regime as NEUTRAL."""
    # 60 candles with identical high, low, close
    candles = [
        make_candle(i, open_price=100.0, high_price=100.0, low_price=100.0, close_price=100.0)
        for i in range(60)
    ]
    analyzer = MarketAnalyzer()
    snapshot = analyzer.analyze(candles)

    assert snapshot.atr == 0.0
    assert snapshot.trend_regime == REGIME_NEUTRAL
    assert "Zero market volatility" in snapshot.summary


def test_bullish_regime_classification():
    """Verify clear uptrend produces REGIME_BULLISH."""
    # 65 candles trending upward with momentum expansion
    candles = []
    for i in range(65):
        price = 100.0 + (i * 2.0) + (0.05 * i * i)
        c = make_candle(
            i,
            open_price=price - 1.0,
            high_price=price + 2.0,
            low_price=price - 2.0,
            close_price=price,
        )
        candles.append(c)

    analyzer = MarketAnalyzer()
    snapshot = analyzer.analyze(candles)

    assert snapshot.trend_regime == REGIME_BULLISH
    assert "Bullish regime" in snapshot.summary
    assert snapshot.latest_close > snapshot.sma[50]
    assert snapshot.sma[20] > snapshot.sma[50]
    assert snapshot.macd.histogram > 0.0
    assert snapshot.rsi > 50.0


def test_bearish_regime_classification():
    """Verify clear downtrend produces REGIME_BEARISH."""
    # 65 candles trending downward with momentum expansion
    candles = []
    for i in range(65):
        price = 1000.0 - (i * 2.0) - (0.05 * i * i)
        c = make_candle(
            i,
            open_price=price + 1.0,
            high_price=price + 2.0,
            low_price=price - 2.0,
            close_price=price,
        )
        candles.append(c)

    analyzer = MarketAnalyzer()
    snapshot = analyzer.analyze(candles)

    assert snapshot.trend_regime == REGIME_BEARISH
    assert "Bearish regime" in snapshot.summary
    assert snapshot.latest_close < snapshot.sma[50]
    assert snapshot.sma[20] < snapshot.sma[50]
    assert snapshot.macd.histogram < 0.0
    assert snapshot.rsi < 50.0


def test_mixed_signals_is_neutral():
    """Verify mixed/conflicting indicator signals produce REGIME_NEUTRAL."""
    # Create an oscillating price series
    candles = []
    for i in range(60):
        # Oscillate price around 100
        offset = 5.0 if i % 2 == 0 else -5.0
        c = make_candle(
            i,
            open_price=100.0,
            high_price=105.0 + abs(offset),
            low_price=95.0 - abs(offset),
            close_price=100.0 + offset,
        )
        candles.append(c)

    analyzer = MarketAnalyzer()
    snapshot = analyzer.analyze(candles)

    assert snapshot.trend_regime == REGIME_NEUTRAL


# ==============================================================================
# 6. Regression Tests for Audit Findings (BUG-20261011-04 & BUG-20261011-05)
# ==============================================================================

def test_custom_sma_periods_classification():
    """Regression test for BUG-20261011-04:

    Verify MarketAnalyzer respects custom sma_periods=(10, 30) rather than
    falsely returning NEUTRAL because hardcoded keys 20 and 50 are absent.
    """
    candles = []
    for i in range(45):
        price = 100.0 + (i * 2.0) + (0.05 * i * i)
        c = make_candle(
            i,
            open_price=price - 1.0,
            high_price=price + 2.0,
            low_price=price - 2.0,
            close_price=price,
        )
        candles.append(c)

    analyzer = MarketAnalyzer(sma_periods=(10, 30))
    snapshot = analyzer.analyze(candles)

    assert snapshot.trend_regime == REGIME_BULLISH
    assert "SMA30" in snapshot.summary
    assert "SMA10" in snapshot.summary
    assert snapshot.latest_close > snapshot.sma[30]
    assert snapshot.sma[10] > snapshot.sma[30]


@pytest.mark.parametrize(
    "invalid_sma_periods",
    [
        (20,),          # Only 1 period
        (20, 20),       # Duplicate periods
        (50, 50, 50),   # All identical
    ],
)
def test_market_analyzer_invalid_sma_periods_distinct_count(invalid_sma_periods):
    """Verify MarketAnalyzer rejects sma_periods with fewer than two distinct periods."""
    with pytest.raises(ValidationError, match="at least two distinct periods"):
        MarketAnalyzer(sma_periods=invalid_sma_periods)


def test_regime_classification_near_zero_macd_histogram():
    """Regression test for BUG-20261011-05:

    Verify that when price moves at a constant slope and MACD plateaus such that
    MACD and Signal are mathematically identical within IEEE 754 precision,
    sub-epsilon noise (-3.55e-15) does not falsely trigger a bearish regime.
    """
    # 65 candles with constant linear slope (+2.0 each bar)
    candles = []
    base_price = 100.0
    for i in range(65):
        base_price += 2.0
        c = make_candle(
            i,
            open_price=base_price - 1.0,
            high_price=base_price + 2.0,
            low_price=base_price - 2.0,
            close_price=base_price,
        )
        candles.append(c)

    analyzer = MarketAnalyzer()
    snapshot = analyzer.analyze(candles)

    # In a linear price trend, MACD plateaus at 14.0 and signal line converges to 14.0.
    # The histogram is 0.0 within floating point noise; regime must be NEUTRAL (momentum plateau).
    assert snapshot.trend_regime == REGIME_NEUTRAL
    assert "mixed indicator conditions" in snapshot.summary
