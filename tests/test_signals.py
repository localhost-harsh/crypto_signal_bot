"""Unit and Integration Tests for Signal Generation Engine Module.

Comprehensive test suite verifying:
- Public API signatures and delegation
- BUY, SELL, and deterministic HOLD outcomes
- Decision precedence: ATR volatility and MACD floating-point noise
- Strict configurable RSI thresholds and sensitivity
- Closed-candle, snapshot/candle consistency, and freshness enforcement
- Complete indicator validation: structural invalidity vs completeness
- Minimum history warm-up with default and custom analyzer periods
- Lookahead-bias protection with diverging futures and state isolation
- Immutability of TradingSignal and indicator metadata
"""

from __future__ import annotations

import math
from dataclasses import FrozenInstanceError
from types import MappingProxyType
from typing import Any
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
from src.market_data import StaleDataError, ValidationError
from src.signals import (
    SIGNAL_BUY,
    SIGNAL_HOLD,
    SIGNAL_SELL,
    SUPPORTED_SIGNALS,
    SignalEngine,
    TradingSignal,
)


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
    is_closed: bool = True,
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
        is_closed=is_closed,
    )


_DEFAULT_SENTINEL = object()


def make_snapshot(
    symbol: str = "BTCUSDT",
    timeframe: str = "1h",
    timestamp: int = 3_599_999,
    latest_close: float = 100.0,
    sma: Any = _DEFAULT_SENTINEL,
    ema: Any = _DEFAULT_SENTINEL,
    rsi: float | None = 55.0,
    macd: Any = _DEFAULT_SENTINEL,
    atr: float | None = 2.0,
    trend_regime: str = REGIME_BULLISH,
    summary: str = "Test market summary",
) -> MarketAnalysisSnapshot:
    """Create a test MarketAnalysisSnapshot with default valid indicators."""
    final_sma = {20: 95.0, 50: 90.0} if sma is _DEFAULT_SENTINEL else ({} if sma is None else sma)
    final_ema = {12: 98.0, 26: 92.0} if ema is _DEFAULT_SENTINEL else ({} if ema is None else ema)
    final_macd = MACDValue(macd=1.5, signal=0.5, histogram=1.0) if macd is _DEFAULT_SENTINEL else macd

    return MarketAnalysisSnapshot(
        symbol=symbol,
        timeframe=timeframe,
        timestamp=timestamp,
        latest_close=latest_close,
        sma=MappingProxyType(final_sma),
        ema=MappingProxyType(final_ema),
        rsi=rsi,
        macd=final_macd,
        atr=atr,
        trend_regime=trend_regime,
        summary=summary,
    )


# ==============================================================================
# 1. Domain Constants & TradingSignal Immutability Tests
# ==============================================================================

def test_supported_signals_constants() -> None:
    """Verify supported signals tuple contains BUY, SELL, HOLD."""
    assert SUPPORTED_SIGNALS == ("BUY", "SELL", "HOLD")
    assert SIGNAL_BUY == "BUY"
    assert SIGNAL_SELL == "SELL"
    assert SIGNAL_HOLD == "HOLD"


def test_trading_signal_immutability_and_validation() -> None:
    """Verify TradingSignal is frozen and enforces scalar-only indicator values."""
    sig = TradingSignal(
        symbol="BTCUSDT",
        timeframe="1h",
        timestamp=1000,
        signal=SIGNAL_BUY,
        rationale="Test rationale",
        indicators=MappingProxyType({"rsi": 55.0, "valid": True}),
    )

    with pytest.raises(FrozenInstanceError):
        sig.signal = SIGNAL_SELL  # type: ignore[misc]

    with pytest.raises(TypeError):
        sig.indicators["rsi"] = 60.0  # type: ignore[index]

    # Rejection of invalid signal type
    with pytest.raises(ValidationError, match="Invalid signal 'INVALID'"):
        TradingSignal(
            symbol="BTCUSDT",
            timeframe="1h",
            timestamp=1000,
            signal="INVALID",
            rationale="Test",
            indicators=MappingProxyType({}),
        )

    # Rejection of non-scalar indicator values (e.g. list, dict)
    with pytest.raises(ValidationError, match="must be scalar"):
        TradingSignal(
            symbol="BTCUSDT",
            timeframe="1h",
            timestamp=1000,
            signal=SIGNAL_HOLD,
            rationale="Test",
            indicators=MappingProxyType({"nested": [1, 2, 3]}),  # type: ignore[dict-item]
        )

    # Rejection of non-finite float in indicators
    with pytest.raises(ValidationError, match="must be finite float"):
        TradingSignal(
            symbol="BTCUSDT",
            timeframe="1h",
            timestamp=1000,
            signal=SIGNAL_HOLD,
            rationale="Test",
            indicators=MappingProxyType({"rsi": float("nan")}),
        )

    # Rejection of empty symbol, timeframe, rationale, invalid timestamp
    with pytest.raises(ValidationError, match="Signal symbol must be non-empty str"):
        TradingSignal(
            symbol="",
            timeframe="1h",
            timestamp=1000,
            signal=SIGNAL_HOLD,
            rationale="Test",
            indicators=MappingProxyType({}),
        )
    with pytest.raises(ValidationError, match="Signal timeframe must be non-empty str"):
        TradingSignal(
            symbol="BTCUSDT",
            timeframe="",
            timestamp=1000,
            signal=SIGNAL_HOLD,
            rationale="Test",
            indicators=MappingProxyType({}),
        )
    with pytest.raises(ValidationError, match="Signal timestamp must be positive int"):
        TradingSignal(
            symbol="BTCUSDT",
            timeframe="1h",
            timestamp=-10,
            signal=SIGNAL_HOLD,
            rationale="Test",
            indicators=MappingProxyType({}),
        )
    with pytest.raises(ValidationError, match="Signal timestamp must be positive int"):
        TradingSignal(
            symbol="BTCUSDT",
            timeframe="1h",
            timestamp=True,  # type: ignore[arg-type]
            signal=SIGNAL_HOLD,
            rationale="Test",
            indicators=MappingProxyType({}),
        )
    with pytest.raises(ValidationError, match="Signal rationale must be non-empty str"):
        TradingSignal(
            symbol="BTCUSDT",
            timeframe="1h",
            timestamp=1000,
            signal=SIGNAL_HOLD,
            rationale="",
            indicators=MappingProxyType({}),
        )
    with pytest.raises(ValidationError, match="Indicator key must be str"):
        TradingSignal(
            symbol="BTCUSDT",
            timeframe="1h",
            timestamp=1000,
            signal=SIGNAL_HOLD,
            rationale="Test",
            indicators=MappingProxyType({123: "val"}),  # type: ignore[dict-item]
        )


# ==============================================================================
# 2. SignalEngine Initialization & Parameter Invariant Tests
# ==============================================================================

def test_signal_engine_defaults_and_history_derivation() -> None:
    """Verify default engine attributes and derived minimum history."""
    engine = SignalEngine()
    assert engine.rsi_overbought == 70.0
    assert engine.rsi_oversold == 30.0
    assert engine.max_data_age_seconds is None
    assert engine.fast_sma_period == 20
    assert engine.slow_sma_period == 50
    # Formula: max(50, 14 + 1, 26 + 9 - 1, 14) = 50
    assert engine.min_required_history == 50


def test_signal_engine_custom_analyzer_periods() -> None:
    """Verify custom analyzer periods derive fast/slow SMA and minimum history."""
    analyzer = MarketAnalyzer(sma_periods=(10, 30))
    engine = SignalEngine(analyzer=analyzer)
    assert engine.fast_sma_period == 10
    assert engine.slow_sma_period == 30
    # Formula: max(30, 14 + 1, 26 + 9 - 1, 14) = max(30, 15, 34, 14) = 34
    assert engine.min_required_history == 34


def test_signal_engine_invalid_rsi_thresholds_rejected() -> None:
    """Verify invariant 0.0 < rsi_oversold < 50.0 < rsi_overbought < 100.0 is enforced."""
    # Oversold <= 0
    with pytest.raises(ValidationError, match="0.0 < rsi_oversold < 50.0"):
        SignalEngine(rsi_oversold=0.0)
    with pytest.raises(ValidationError, match="0.0 < rsi_oversold < 50.0"):
        SignalEngine(rsi_oversold=-5.0)

    # Oversold >= 50
    with pytest.raises(ValidationError, match="0.0 < rsi_oversold < 50.0"):
        SignalEngine(rsi_oversold=50.0)
    with pytest.raises(ValidationError, match="0.0 < rsi_oversold < 50.0"):
        SignalEngine(rsi_oversold=55.0)

    # Overbought <= 50
    with pytest.raises(ValidationError, match="50.0 < rsi_overbought < 100.0"):
        SignalEngine(rsi_overbought=50.0)
    with pytest.raises(ValidationError, match="50.0 < rsi_overbought < 100.0"):
        SignalEngine(rsi_overbought=45.0)

    # Overbought >= 100
    with pytest.raises(ValidationError, match="50.0 < rsi_overbought < 100.0"):
        SignalEngine(rsi_overbought=100.0)
    with pytest.raises(ValidationError, match="50.0 < rsi_overbought < 100.0"):
        SignalEngine(rsi_overbought=105.0)

    # Inverted thresholds: oversold >= overbought
    with pytest.raises(ValidationError, match="must be strictly less than rsi_overbought"):
        SignalEngine(rsi_oversold=49.0, rsi_overbought=49.0)

    # Booleans and non-numeric
    with pytest.raises(ValidationError, match="must be numeric float"):
        SignalEngine(rsi_overbought=True)  # type: ignore[arg-type]
    with pytest.raises(ValidationError, match="must be numeric float"):
        SignalEngine(rsi_oversold="30.0")  # type: ignore[arg-type]

    # Non-finite floats
    with pytest.raises(ValidationError, match="must be finite"):
        SignalEngine(rsi_overbought=float("nan"))
    with pytest.raises(ValidationError, match="must be finite"):
        SignalEngine(rsi_oversold=float("inf"))


def test_signal_engine_invalid_max_age_and_analyzer() -> None:
    """Verify rejection of invalid max_data_age_seconds and analyzer instances."""
    with pytest.raises(ValidationError, match="max_data_age_seconds must be positive"):
        SignalEngine(max_data_age_seconds=-10.0)
    with pytest.raises(ValidationError, match="max_data_age_seconds must be positive"):
        SignalEngine(max_data_age_seconds=0.0)
    with pytest.raises(ValidationError, match="max_data_age_seconds must be positive"):
        SignalEngine(max_data_age_seconds=True)  # type: ignore[arg-type]

    with pytest.raises(ValidationError, match="Expected MarketAnalyzer instance"):
        SignalEngine(analyzer="not-an-analyzer")  # type: ignore[arg-type]


# ==============================================================================
# 3. Closed-Candle, Snapshot Consistency, and Freshness Tests
# ==============================================================================

def test_evaluate_snapshot_unclosed_candle_rejected() -> None:
    """Verify evaluating an unclosed forming candle raises ValidationError."""
    candle = make_candle(0, is_closed=False)
    snapshot = make_snapshot(timestamp=candle.close_time, latest_close=candle.close_price)
    engine = SignalEngine()

    with pytest.raises(ValidationError, match="Cannot evaluate signal on unclosed candle"):
        engine.evaluate_snapshot(snapshot, candle, reference_time_ms=candle.close_time)


def test_evaluate_snapshot_mismatches_rejected() -> None:
    """Verify snapshot/candle mismatches (symbol, timeframe, timestamp, price) raise ValidationError."""
    candle = make_candle(0, close_price=100.0)
    engine = SignalEngine()
    ref_time = candle.close_time

    # Symbol mismatch
    snap_sym = make_snapshot(symbol="ETHUSDT", timestamp=candle.close_time, latest_close=candle.close_price)
    with pytest.raises(ValidationError, match="Snapshot symbol 'ETHUSDT' does not match"):
        engine.evaluate_snapshot(snap_sym, candle, reference_time_ms=ref_time)

    # Timeframe mismatch
    snap_tf = make_snapshot(timeframe="15m", timestamp=candle.close_time, latest_close=candle.close_price)
    with pytest.raises(ValidationError, match="Snapshot timeframe '15m' does not match"):
        engine.evaluate_snapshot(snap_tf, candle, reference_time_ms=ref_time)

    # Timestamp mismatch
    snap_ts = make_snapshot(timestamp=candle.close_time + 1000, latest_close=candle.close_price)
    with pytest.raises(ValidationError, match="Snapshot timestamp"):
        engine.evaluate_snapshot(snap_ts, candle, reference_time_ms=ref_time)

    # Close price mismatch
    snap_pr = make_snapshot(timestamp=candle.close_time, latest_close=105.0)
    with pytest.raises(ValidationError, match="Snapshot latest_close 105.0 does not match"):
        engine.evaluate_snapshot(snap_pr, candle, reference_time_ms=ref_time)


def test_freshness_enforcement() -> None:
    """Verify stale candle data raises StaleDataError under injected reference_time."""
    candle = make_candle(0)
    snapshot = make_snapshot(timestamp=candle.close_time, latest_close=candle.close_price)
    engine = SignalEngine(max_data_age_seconds=60.0)

    # Fresh candle (ref_time == close_time) -> Passes
    signal = engine.evaluate_snapshot(snapshot, candle, reference_time_ms=candle.close_time)
    assert signal.signal in SUPPORTED_SIGNALS

    # Stale candle (age 61s > max 60s) -> Raises StaleDataError
    stale_ref = candle.close_time + 61_000
    with pytest.raises(StaleDataError):
        engine.evaluate_snapshot(snapshot, candle, reference_time_ms=stale_ref)


# ==============================================================================
# 4. Indicator Validation: Structural Invalidity vs Completeness
# ==============================================================================

def test_incomplete_indicator_data_safely_returns_hold() -> None:
    """Verify any indicator being None (insufficient history) safely returns HOLD."""
    candle = make_candle(0, close_price=100.0)
    engine = SignalEngine()
    ref_time = candle.close_time

    # Missing fast SMA
    s_fast = make_snapshot(timestamp=candle.close_time, sma={20: None, 50: 90.0})
    res = engine.evaluate_snapshot(s_fast, candle, reference_time_ms=ref_time)
    assert res.signal == SIGNAL_HOLD
    assert "Incomplete indicator data" in res.rationale

    # Missing slow SMA
    s_slow = make_snapshot(timestamp=candle.close_time, sma={20: 95.0, 50: None})
    res = engine.evaluate_snapshot(s_slow, candle, reference_time_ms=ref_time)
    assert res.signal == SIGNAL_HOLD
    assert "Incomplete indicator data" in res.rationale

    # Missing RSI
    s_rsi = make_snapshot(timestamp=candle.close_time, rsi=None)
    res = engine.evaluate_snapshot(s_rsi, candle, reference_time_ms=ref_time)
    assert res.signal == SIGNAL_HOLD

    # Missing ATR
    s_atr = make_snapshot(timestamp=candle.close_time, atr=None)
    res = engine.evaluate_snapshot(s_atr, candle, reference_time_ms=ref_time)
    assert res.signal == SIGNAL_HOLD

    # Missing MACD object or individual fields
    s_macd_none = make_snapshot(timestamp=candle.close_time, macd=None)
    res = engine.evaluate_snapshot(s_macd_none, candle, reference_time_ms=ref_time)
    assert res.signal == SIGNAL_HOLD

    for field, val in (("macd", None), ("signal", None), ("histogram", None)):
        m_kwargs = {"macd": 1.0, "signal": 0.5, "histogram": 0.5}
        m_kwargs[field] = val
        s_m = make_snapshot(timestamp=candle.close_time, macd=MACDValue(**m_kwargs))
        res = engine.evaluate_snapshot(s_m, candle, reference_time_ms=ref_time)
        assert res.signal == SIGNAL_HOLD
        assert "Incomplete indicator data" in res.rationale


def test_structurally_invalid_indicator_data_raises_validation_error() -> None:
    """Verify structurally invalid indicator data raises ValidationError."""
    candle = make_candle(0, close_price=100.0)
    engine = SignalEngine()
    ref_time = candle.close_time

    # Invalid latest_close (NaN, Inf, negative, bool)
    with pytest.raises(ValidationError, match="Invalid snapshot latest_close"):
        s = make_snapshot(timestamp=candle.close_time, latest_close=float("nan"))
        # Must match candle close for consistency test:
        c_nan = make_candle(0, close_price=float("nan"))
        engine.evaluate_snapshot(s, c_nan, reference_time_ms=ref_time)

    # Invalid SMA (negative, bool, NaN)
    with pytest.raises(ValidationError, match="Invalid snapshot SMA"):
        s = make_snapshot(timestamp=candle.close_time, sma={20: float("nan"), 50: 90.0})
        engine.evaluate_snapshot(s, candle, reference_time_ms=ref_time)

    with pytest.raises(ValidationError, match="Snapshot SMA for period 20 must be positive"):
        s = make_snapshot(timestamp=candle.close_time, sma={20: -10.0, 50: 90.0})
        engine.evaluate_snapshot(s, candle, reference_time_ms=ref_time)

    # Invalid RSI (out of range, NaN, bool)
    with pytest.raises(ValidationError, match="Snapshot RSI must be within"):
        s = make_snapshot(timestamp=candle.close_time, rsi=105.0)
        engine.evaluate_snapshot(s, candle, reference_time_ms=ref_time)

    with pytest.raises(ValidationError, match="Invalid snapshot RSI value"):
        s = make_snapshot(timestamp=candle.close_time, rsi=True)  # type: ignore[arg-type]
        engine.evaluate_snapshot(s, candle, reference_time_ms=ref_time)

    # Invalid ATR (negative, NaN, bool)
    with pytest.raises(ValidationError, match="Snapshot ATR must be non-negative"):
        s = make_snapshot(timestamp=candle.close_time, atr=-1.0)
        engine.evaluate_snapshot(s, candle, reference_time_ms=ref_time)

    # Invalid MACD field
    with pytest.raises(ValidationError, match="Invalid snapshot MACD histogram value"):
        s = make_snapshot(
            timestamp=candle.close_time,
            macd=MACDValue(macd=1.0, signal=0.5, histogram=float("nan")),
        )
        engine.evaluate_snapshot(s, candle, reference_time_ms=ref_time)

    # Invalid trend regime
    with pytest.raises(ValidationError, match="Invalid snapshot trend_regime"):
        s = make_snapshot(timestamp=candle.close_time, trend_regime="SUPER_BULLISH")
        engine.evaluate_snapshot(s, candle, reference_time_ms=ref_time)


# ==============================================================================
# 5. ATR Decision Precedence & MACD Floating Precision Tests
# ==============================================================================

def test_atr_zero_volatility_precedence() -> None:
    """Verify ATR <= 1e-12 forces HOLD before any BUY/SELL rule evaluation."""
    candle = make_candle(0, close_price=100.0)
    engine = SignalEngine()
    ref_time = candle.close_time

    # Exactly 0.0
    s_zero = make_snapshot(timestamp=candle.close_time, atr=0.0)
    res_zero = engine.evaluate_snapshot(s_zero, candle, reference_time_ms=ref_time)
    assert res_zero.signal == SIGNAL_HOLD
    assert "Zero market volatility detected" in res_zero.rationale

    # Exactly 1e-12
    s_tol = make_snapshot(timestamp=candle.close_time, atr=1e-12)
    res_tol = engine.evaluate_snapshot(s_tol, candle, reference_time_ms=ref_time)
    assert res_tol.signal == SIGNAL_HOLD
    assert "Zero market volatility detected" in res_tol.rationale

    # Just above 1e-12 -> Should evaluate normal BUY
    s_above = make_snapshot(timestamp=candle.close_time, atr=1.5e-12)
    res_above = engine.evaluate_snapshot(s_above, candle, reference_time_ms=ref_time)
    assert res_above.signal == SIGNAL_BUY


def test_macd_near_zero_tolerance_precedence() -> None:
    """Verify sub-epsilon MACD noise forces HOLD before directional evaluation."""
    candle = make_candle(0, close_price=100.0)
    engine = SignalEngine()
    ref_time = candle.close_time

    # Identical MACD and Signal
    s_flat = make_snapshot(
        timestamp=candle.close_time,
        macd=MACDValue(macd=1.0, signal=1.0, histogram=0.0),
    )
    res_flat = engine.evaluate_snapshot(s_flat, candle, reference_time_ms=ref_time)
    assert res_flat.signal == SIGNAL_HOLD
    assert "effectively equal within floating-point tolerance" in res_flat.rationale

    # Sub-epsilon floating noise difference (1e-16)
    s_noise = make_snapshot(
        timestamp=candle.close_time,
        macd=MACDValue(macd=1.0, signal=1.0 + 1e-16, histogram=-1e-16),
    )
    res_noise = engine.evaluate_snapshot(s_noise, candle, reference_time_ms=ref_time)
    assert res_noise.signal == SIGNAL_HOLD
    assert "effectively equal within floating-point tolerance" in res_noise.rationale


# ==============================================================================
# 6. Directional Rules, Boundary Precedence, and HOLD Fallbacks
# ==============================================================================

def test_bullish_buy_and_boundary_handling() -> None:
    """Verify bullish BUY conditions and exact RSI boundaries."""
    candle = make_candle(0, close_price=100.0)
    engine = SignalEngine(rsi_overbought=70.0)
    ref_time = candle.close_time

    # Standard BUY: close > slow_sma, fast_sma > slow_sma, macd > signal, 50 < rsi <= 70
    s_buy = make_snapshot(
        timestamp=candle.close_time,
        latest_close=100.0,
        sma={20: 95.0, 50: 90.0},
        macd=MACDValue(macd=2.0, signal=1.0, histogram=1.0),
        rsi=60.0,
        trend_regime=REGIME_BULLISH,
    )
    res_buy = engine.evaluate_snapshot(s_buy, candle, reference_time_ms=ref_time)
    assert res_buy.signal == SIGNAL_BUY
    assert "Bullish signal generated" in res_buy.rationale

    # Exact upper boundary: rsi == 70.0 -> BUY permitted
    s_exact = make_snapshot(
        timestamp=candle.close_time,
        latest_close=100.0,
        sma={20: 95.0, 50: 90.0},
        macd=MACDValue(macd=2.0, signal=1.0, histogram=1.0),
        rsi=70.0,
        trend_regime=REGIME_BULLISH,
    )
    res_exact = engine.evaluate_snapshot(s_exact, candle, reference_time_ms=ref_time)
    assert res_exact.signal == SIGNAL_BUY

    # Strictly overbought: rsi == 70.0001 -> HOLD
    s_ob = make_snapshot(
        timestamp=candle.close_time,
        latest_close=100.0,
        sma={20: 95.0, 50: 90.0},
        macd=MACDValue(macd=2.0, signal=1.0, histogram=1.0),
        rsi=70.0001,
        trend_regime=REGIME_BULLISH,
    )
    res_ob = engine.evaluate_snapshot(s_ob, candle, reference_time_ms=ref_time)
    assert res_ob.signal == SIGNAL_HOLD
    assert "in overbought territory (>70.0)" in res_ob.rationale

    # Neutral midpoint: rsi == 50.0 -> HOLD
    s_mid = make_snapshot(
        timestamp=candle.close_time,
        latest_close=100.0,
        sma={20: 95.0, 50: 90.0},
        macd=MACDValue(macd=2.0, signal=1.0, histogram=1.0),
        rsi=50.0,
        trend_regime=REGIME_BULLISH,
    )
    res_mid = engine.evaluate_snapshot(s_mid, candle, reference_time_ms=ref_time)
    assert res_mid.signal == SIGNAL_HOLD
    assert "neutral midpoint (50.0)" in res_mid.rationale

    # Price/SMA failure: latest_close <= slow_sma -> Deterministic Fallback HOLD
    candle_low = make_candle(0, close_price=85.0)
    s_low = make_snapshot(
        timestamp=candle_low.close_time,
        latest_close=85.0,
        sma={20: 95.0, 50: 90.0},
        macd=MACDValue(macd=2.0, signal=1.0, histogram=1.0),
        rsi=60.0,
        trend_regime=REGIME_BULLISH,
    )
    res_low = engine.evaluate_snapshot(s_low, candle_low, reference_time_ms=candle_low.close_time)
    assert res_low.signal == SIGNAL_HOLD
    assert "Bullish regime detected, but confirmation criteria not met" in res_low.rationale


def test_bearish_sell_and_boundary_handling() -> None:
    """Verify bearish SELL conditions and exact RSI boundaries."""
    candle = make_candle(0, close_price=80.0)
    engine = SignalEngine(rsi_oversold=30.0)
    ref_time = candle.close_time

    # Standard SELL: close < slow_sma, fast_sma < slow_sma, macd < signal, 30 <= rsi < 50
    s_sell = make_snapshot(
        timestamp=candle.close_time,
        latest_close=80.0,
        sma={20: 85.0, 50: 90.0},
        macd=MACDValue(macd=-2.0, signal=-1.0, histogram=-1.0),
        rsi=40.0,
        trend_regime=REGIME_BEARISH,
    )
    res_sell = engine.evaluate_snapshot(s_sell, candle, reference_time_ms=ref_time)
    assert res_sell.signal == SIGNAL_SELL
    assert "Bearish signal generated" in res_sell.rationale

    # Exact lower boundary: rsi == 30.0 -> SELL permitted
    s_exact = make_snapshot(
        timestamp=candle.close_time,
        latest_close=80.0,
        sma={20: 85.0, 50: 90.0},
        macd=MACDValue(macd=-2.0, signal=-1.0, histogram=-1.0),
        rsi=30.0,
        trend_regime=REGIME_BEARISH,
    )
    res_exact = engine.evaluate_snapshot(s_exact, candle, reference_time_ms=ref_time)
    assert res_exact.signal == SIGNAL_SELL

    # Strictly oversold: rsi == 29.9999 -> HOLD
    s_os = make_snapshot(
        timestamp=candle.close_time,
        latest_close=80.0,
        sma={20: 85.0, 50: 90.0},
        macd=MACDValue(macd=-2.0, signal=-1.0, histogram=-1.0),
        rsi=29.9999,
        trend_regime=REGIME_BEARISH,
    )
    res_os = engine.evaluate_snapshot(s_os, candle, reference_time_ms=ref_time)
    assert res_os.signal == SIGNAL_HOLD
    assert "in oversold territory (<30.0)" in res_os.rationale

    # Price/SMA failure: latest_close >= slow_sma -> Deterministic Fallback HOLD
    candle_high = make_candle(0, close_price=95.0)
    s_high = make_snapshot(
        timestamp=candle_high.close_time,
        latest_close=95.0,
        sma={20: 85.0, 50: 90.0},
        macd=MACDValue(macd=-2.0, signal=-1.0, histogram=-1.0),
        rsi=40.0,
        trend_regime=REGIME_BEARISH,
    )
    res_high = engine.evaluate_snapshot(s_high, candle_high, reference_time_ms=candle_high.close_time)
    assert res_high.signal == SIGNAL_HOLD
    assert "Bearish regime detected, but confirmation criteria not met" in res_high.rationale


def test_additional_directional_fallbacks_and_macd_validation() -> None:
    """Verify fallback HOLD when specific indicators do not confirm directional regime."""
    candle = make_candle(0, close_price=100.0)
    ref_time = candle.close_time
    engine = SignalEngine()

    # 1. Invalid MACD type (not MACDValue) raises ValidationError
    with pytest.raises(ValidationError, match="Expected MACDValue instance"):
        s_bad_macd = make_snapshot(timestamp=candle.close_time, macd="not-macd-value")  # type: ignore[arg-type]
        engine.evaluate_snapshot(s_bad_macd, candle, reference_time_ms=ref_time)

    # 2. Bullish regime with fast_sma <= slow_sma -> fallback HOLD
    s_b_sma = make_snapshot(
        timestamp=candle.close_time,
        latest_close=100.0,
        sma={20: 88.0, 50: 90.0},
        macd=MACDValue(macd=2.0, signal=1.0, histogram=1.0),
        rsi=60.0,
        trend_regime=REGIME_BULLISH,
    )
    r_b_sma = engine.evaluate_snapshot(s_b_sma, candle, reference_time_ms=ref_time)
    assert r_b_sma.signal == SIGNAL_HOLD
    assert "Bullish regime detected, but confirmation criteria not met" in r_b_sma.rationale

    # 3. Bullish regime with macd <= signal -> fallback HOLD
    s_b_macd = make_snapshot(
        timestamp=candle.close_time,
        latest_close=100.0,
        sma={20: 95.0, 50: 90.0},
        macd=MACDValue(macd=0.5, signal=1.0, histogram=-0.5),
        rsi=60.0,
        trend_regime=REGIME_BULLISH,
    )
    r_b_macd = engine.evaluate_snapshot(s_b_macd, candle, reference_time_ms=ref_time)
    assert r_b_macd.signal == SIGNAL_HOLD

    # 4. Bullish regime with rsi < 50.0 -> fallback HOLD
    s_b_rsi = make_snapshot(
        timestamp=candle.close_time,
        latest_close=100.0,
        sma={20: 95.0, 50: 90.0},
        macd=MACDValue(macd=2.0, signal=1.0, histogram=1.0),
        rsi=45.0,
        trend_regime=REGIME_BULLISH,
    )
    r_b_rsi = engine.evaluate_snapshot(s_b_rsi, candle, reference_time_ms=ref_time)
    assert r_b_rsi.signal == SIGNAL_HOLD

    # 5. Bearish regime with rsi == 50.0 -> neutral midpoint HOLD
    candle_b = make_candle(0, close_price=80.0)
    s_bear_mid = make_snapshot(
        timestamp=candle_b.close_time,
        latest_close=80.0,
        sma={20: 85.0, 50: 90.0},
        macd=MACDValue(macd=-2.0, signal=-1.0, histogram=-1.0),
        rsi=50.0,
        trend_regime=REGIME_BEARISH,
    )
    r_bear_mid = engine.evaluate_snapshot(s_bear_mid, candle_b, reference_time_ms=candle_b.close_time)
    assert r_bear_mid.signal == SIGNAL_HOLD
    assert "neutral midpoint (50.0)" in r_bear_mid.rationale

    # 6. Bearish regime with fast_sma >= slow_sma -> fallback HOLD
    s_bear_sma = make_snapshot(
        timestamp=candle_b.close_time,
        latest_close=80.0,
        sma={20: 92.0, 50: 90.0},
        macd=MACDValue(macd=-2.0, signal=-1.0, histogram=-1.0),
        rsi=40.0,
        trend_regime=REGIME_BEARISH,
    )
    r_bear_sma = engine.evaluate_snapshot(s_bear_sma, candle_b, reference_time_ms=candle_b.close_time)
    assert r_bear_sma.signal == SIGNAL_HOLD

    # 7. Bearish regime with macd >= signal -> fallback HOLD
    s_bear_macd = make_snapshot(
        timestamp=candle_b.close_time,
        latest_close=80.0,
        sma={20: 85.0, 50: 90.0},
        macd=MACDValue(macd=-0.5, signal=-1.0, histogram=0.5),
        rsi=40.0,
        trend_regime=REGIME_BEARISH,
    )
    r_bear_macd = engine.evaluate_snapshot(s_bear_macd, candle_b, reference_time_ms=candle_b.close_time)
    assert r_bear_macd.signal == SIGNAL_HOLD

    # 8. Bearish regime with rsi > 50.0 -> fallback HOLD
    s_bear_rsi = make_snapshot(
        timestamp=candle_b.close_time,
        latest_close=80.0,
        sma={20: 85.0, 50: 90.0},
        macd=MACDValue(macd=-2.0, signal=-1.0, histogram=-1.0),
        rsi=55.0,
        trend_regime=REGIME_BEARISH,
    )
    r_bear_rsi = engine.evaluate_snapshot(s_bear_rsi, candle_b, reference_time_ms=candle_b.close_time)
def test_neutral_regime_produces_hold() -> None:
    """Verify neutral regime produces HOLD."""
    candle = make_candle(0, close_price=100.0)
    engine = SignalEngine()
    s_neu = make_snapshot(
        timestamp=candle.close_time,
        trend_regime=REGIME_NEUTRAL,
        summary="Mixed signals without directional consensus.",
    )
    res = engine.evaluate_snapshot(s_neu, candle, reference_time_ms=candle.close_time)
    assert res.signal == SIGNAL_HOLD
    assert "Market regime is NEUTRAL" in res.rationale


# ==============================================================================
# 7. Configurable RSI Threshold Sensitivity Tests
# ==============================================================================

def test_custom_rsi_thresholds_shift_decisions() -> None:
    """Verify custom RSI thresholds change signal outcomes compared to defaults."""
    candle = make_candle(0, close_price=100.0)
    ref_time = candle.close_time

    # 1. Bullish scenario with RSI = 75.0
    snap_bull = make_snapshot(
        timestamp=candle.close_time,
        latest_close=100.0,
        sma={20: 95.0, 50: 90.0},
        macd=MACDValue(macd=2.0, signal=1.0, histogram=1.0),
        rsi=75.0,
        trend_regime=REGIME_BULLISH,
    )
    engine_default = SignalEngine(rsi_overbought=70.0)
    engine_lenient = SignalEngine(rsi_overbought=80.0)

    # Default -> HOLD (overbought >70.0)
    sig_def = engine_default.evaluate_snapshot(snap_bull, candle, reference_time_ms=ref_time)
    assert sig_def.signal == SIGNAL_HOLD
    assert "overbought territory (>70.0)" in sig_def.rationale

    # Lenient -> BUY (75.0 <= 80.0)
    sig_len = engine_lenient.evaluate_snapshot(snap_bull, candle, reference_time_ms=ref_time)
    assert sig_len.signal == SIGNAL_BUY
    assert "in buy zone (50.0, 80.0]" in sig_len.rationale

    # 2. Bearish scenario with RSI = 25.0
    candle_bear = make_candle(0, close_price=80.0)
    snap_bear = make_snapshot(
        timestamp=candle_bear.close_time,
        latest_close=80.0,
        sma={20: 85.0, 50: 90.0},
        macd=MACDValue(macd=-2.0, signal=-1.0, histogram=-1.0),
        rsi=25.0,
        trend_regime=REGIME_BEARISH,
    )
    engine_bear_def = SignalEngine(rsi_oversold=30.0)
    engine_bear_len = SignalEngine(rsi_oversold=20.0)

    # Default -> HOLD (oversold <30.0)
    sig_bear_def = engine_bear_def.evaluate_snapshot(snap_bear, candle_bear, reference_time_ms=candle_bear.close_time)
    assert sig_bear_def.signal == SIGNAL_HOLD
    assert "oversold territory (<30.0)" in sig_bear_def.rationale

    # Lenient -> SELL (20.0 <= 25.0 < 50.0)
    sig_bear_len = engine_bear_len.evaluate_snapshot(snap_bear, candle_bear, reference_time_ms=candle_bear.close_time)
    assert sig_bear_len.signal == SIGNAL_SELL
    assert "in sell zone [20.0, 50.0)" in sig_bear_len.rationale


# ==============================================================================
# 8. Minimum History & Warm-up Verification Tests
# ==============================================================================

def test_minimum_history_default_50_vs_49_candles() -> None:
    """Verify default engine requires 50 candles for valid indicators; 49 safely returns HOLD."""
    engine = SignalEngine()
    assert engine.min_required_history == 50

    # 50 candles -> SMA50 is valid float, indicators fully warm up
    candles_50 = [
        make_candle(i, open_price=100.0 + i, close_price=101.0 + i, high_price=102.0 + i, low_price=99.0 + i)
        for i in range(50)
    ]
    sig_50 = engine.generate_signal(candles_50, reference_time_ms=candles_50[-1].close_time)
    assert sig_50.signal in SUPPORTED_SIGNALS
    assert sig_50.indicators["sma_50"] is not None
    assert sig_50.indicators["rsi"] is not None
    assert sig_50.indicators["macd"] is not None
    assert sig_50.indicators["atr"] is not None

    # 49 candles -> SMA50 is None, returns safe HOLD with incomplete history
    candles_49 = candles_50[:49]
    sig_49 = engine.generate_signal(candles_49, reference_time_ms=candles_49[-1].close_time)
    assert sig_49.signal == SIGNAL_HOLD
    assert "Incomplete indicator data" in sig_49.rationale
    assert sig_49.indicators["sma_50"] is None


def test_minimum_history_custom_34_vs_33_candles() -> None:
    """Verify custom analyzer (sma 10, 30) requires 34 candles; 33 safely returns HOLD."""
    analyzer = MarketAnalyzer(sma_periods=(10, 30))
    engine = SignalEngine(analyzer=analyzer)
    assert engine.min_required_history == 34

    # 34 candles -> All indicators warm up (MACD signal requires 26 + 9 - 1 = 34)
    candles_34 = [
        make_candle(i, open_price=100.0 + i, close_price=101.0 + i, high_price=102.0 + i, low_price=99.0 + i)
        for i in range(34)
    ]
    sig_34 = engine.generate_signal(candles_34, reference_time_ms=candles_34[-1].close_time)
    assert sig_34.signal in SUPPORTED_SIGNALS
    assert sig_34.indicators["sma_30"] is not None
    assert sig_34.indicators["macd_signal"] is not None

    # 33 candles -> MACD signal is None, returns safe HOLD
    candles_33 = candles_34[:33]
    sig_33 = engine.generate_signal(candles_33, reference_time_ms=candles_33[-1].close_time)
    assert sig_33.signal == SIGNAL_HOLD
    assert "Incomplete indicator data" in sig_33.rationale
    assert sig_33.indicators["macd_signal"] is None


# ==============================================================================
# 9. Public API Delegation & Validation
# ==============================================================================

def test_generate_signal_validates_candle_input() -> None:
    """Verify generate_signal rejects empty sequence or non-Candle items."""
    engine = SignalEngine()

    with pytest.raises(ValidationError, match="Candle sequence cannot be empty"):
        engine.generate_signal([])

    with pytest.raises(ValidationError, match="must be a Candle instance"):
        engine.generate_signal(["not-a-candle"])  # type: ignore[list-item]


# ==============================================================================
# 10. Lookahead-Bias Protection with Diverging Futures & State Isolation
# ==============================================================================

def test_lookahead_bias_diverging_futures_and_state_isolation() -> None:
    """Verify future candles cannot influence past signal at T across diverging futures."""
    # Build shared baseline prefix of 55 candles ending at bar T (index 54)
    baseline_candles = [
        make_candle(
            i,
            open_price=100.0 + i * 0.5,
            high_price=102.0 + i * 0.5,
            low_price=99.0 + i * 0.5,
            close_price=101.0 + i * 0.5,
        )
        for i in range(55)
    ]
    candle_at_T = baseline_candles[54]
    ref_time_T = candle_at_T.close_time

    # Universe A: 15 future candles of massive bull run (+10.0 per candle)
    rally_candles = list(baseline_candles)
    last_close = candle_at_T.close_price
    for j in range(15):
        idx = 55 + j
        open_p = last_close + 5.0
        close_p = open_p + 10.0
        high_p = close_p + 2.0
        low_p = open_p - 1.0
        c = make_candle(idx, open_price=open_p, high_price=high_p, low_price=low_p, close_price=close_p)
        rally_candles.append(c)
        last_close = close_p

    # Universe B: 15 future candles of severe crash (-10.0 per candle)
    crash_candles = list(baseline_candles)
    last_close = candle_at_T.close_price
    for j in range(15):
        idx = 55 + j
        open_p = max(5.0, last_close - 5.0)
        close_p = max(2.0, open_p - 10.0)
        high_p = open_p + 1.0
        low_p = max(1.0, close_p - 2.0)
        c = make_candle(idx, open_price=open_p, high_price=high_p, low_price=low_p, close_price=close_p)
        crash_candles.append(c)
        last_close = close_p

    engine = SignalEngine()

    # Evaluate signal for time T on Universe A prefix
    sig_rally_T = engine.generate_signal(rally_candles[:55], reference_time_ms=ref_time_T)

    # Evaluate signal for time T on Universe B prefix
    sig_crash_T = engine.generate_signal(crash_candles[:55], reference_time_ms=ref_time_T)

    # 1. Diverging Futures Invariance: future events cannot alter historical bar T
    assert sig_rally_T.signal == sig_crash_T.signal
    assert sig_rally_T.rationale == sig_crash_T.rationale
    assert sig_rally_T.timestamp == sig_crash_T.timestamp
    assert sig_rally_T.indicators == sig_crash_T.indicators

    # 2. State Isolation & Post-Future Execution:
    # Process full future rally on the same engine instance
    _ = engine.generate_signal(rally_candles, reference_time_ms=rally_candles[-1].close_time)

    # Now re-evaluate bar T on crash dataset
    sig_retest_T = engine.generate_signal(crash_candles[:55], reference_time_ms=ref_time_T)

    assert sig_retest_T == sig_rally_T
    assert sig_retest_T == sig_crash_T
