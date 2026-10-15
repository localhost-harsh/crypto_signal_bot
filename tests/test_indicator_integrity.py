"""Tests verifying indicator integrity, zero-value handling, and sub-cent formatting."""

import math
import pytest
from src.candlestick import Candle
from src.market_data import ValidationError, StaleDataError
from src.formatting import (
    format_atr,
    format_indicator_value,
    format_macd,
    format_percentage,
    format_price,
    format_rsi,
)
from src.indicators import (
    calculate_sma,
    calculate_ema,
    calculate_rsi,
    calculate_atr,
    calculate_macd,
    validate_candle_series,
    validate_price_series,
)
from src.analysis import MarketAnalyzer, REGIME_NEUTRAL, REGIME_BEARISH
from src.signals import SignalEngine, SIGNAL_HOLD, SIGNAL_SELL, SIGNAL_BUY
from src.multi_factor import MultiFactorEngine
from src.scanner import ScannerAlert
from src.scanner_runner import format_alert
from src.trade_plan import TradePlanCalculator
from src.trade_setup import TradeSetup


def _make_dummy_candles(n: int, base_price: float = 100.0, price_step: float = 0.0, volume: float = 1000.0) -> list[Candle]:
    candles = []
    base_time = 1700000000000
    interval_ms = 3600000
    for i in range(n):
        p = base_price + i * price_step
        candles.append(
            Candle(
                symbol="TESTUSDT",
                timeframe="1h",
                open_time=base_time + i * interval_ms,
                open_price=p,
                high_price=p + 0.5,
                low_price=p - 0.5,
                close_price=p,
                volume=volume,
                close_time=base_time + (i + 1) * interval_ms - 1,
                is_closed=True,
            )
        )
    return candles


def test_insufficient_candle_history_returns_none_and_defaults_to_hold():
    """Verify that insufficient candles (< 50) return None for indicators and SignalEngine defaults to HOLD."""
    candles = _make_dummy_candles(25)  # Less than SMA50 requirement
    analyzer = MarketAnalyzer()
    snapshot = analyzer.analyze(candles)

    # SMA50 must be None
    assert snapshot.sma[50] is None
    assert snapshot.trend_regime == REGIME_NEUTRAL
    assert "Insufficient candle history" in snapshot.summary

    engine = SignalEngine(analyzer=analyzer)
    ref_time = candles[-1].close_time + 1000
    signal_res = engine.generate_signal(candles, reference_time_ms=ref_time)
    assert signal_res.signal == SIGNAL_HOLD
    assert "Incomplete indicator data" in signal_res.rationale


def test_malformed_and_non_finite_inputs_strictly_rejected():
    """Verify that non-finite, zero, or negative prices are rejected by validate_candle_series and validate_price_series."""
    with pytest.raises(ValidationError):
        validate_price_series([10.0, 0.0, 12.0])

    with pytest.raises(ValidationError):
        validate_price_series([10.0, -5.0, 12.0])

    with pytest.raises(ValidationError):
        validate_price_series([10.0, float("nan"), 12.0])

    with pytest.raises(ValidationError):
        validate_price_series([10.0, float("inf"), 12.0])

    # Candle series validation
    c_bad_price = Candle(
        symbol="BADUSDT", timeframe="1h", open_time=1000,
        open_price=0.0, high_price=10.0, low_price=0.0, close_price=5.0,
        volume=100.0, close_time=2000, is_closed=True
    )
    with pytest.raises(ValidationError):
        validate_candle_series([c_bad_price])


def test_valid_exact_zero_volatility_triggers_safeguard_to_hold():
    """Verify that perfectly flat candles (zero volatility, ATR == 0.0) trigger zero-volatility safeguard."""
    base_time = 1700000000000
    flat_candles = []
    for i in range(60):
        flat_candles.append(
            Candle(
                symbol="FLATUSDT",
                timeframe="1h",
                open_time=base_time + i * 3600000,
                open_price=10.0,
                high_price=10.0,
                low_price=10.0,
                close_price=10.0,
                volume=500.0,
                close_time=base_time + (i + 1) * 3600000 - 1,
                is_closed=True,
            )
        )
    analyzer = MarketAnalyzer()
    snapshot = analyzer.analyze(flat_candles)
    assert snapshot.atr == 0.0
    assert snapshot.trend_regime == REGIME_NEUTRAL
    assert "Zero market volatility" in snapshot.summary

    engine = SignalEngine(analyzer=analyzer)
    ref_time = flat_candles[-1].close_time + 1000
    sig = engine.generate_signal(flat_candles, reference_time_ms=ref_time)
    assert sig.signal == SIGNAL_HOLD
    assert "Zero market volatility" in sig.rationale


def test_sub_cent_tokens_preserve_floating_point_math_despite_display_zero():
    """Verify that sub-cent tokens (e.g. BONK at 0.00000312) preserve full precision in calculation,
    even though :.2f display formatting formats them as '0.00'.
    """
    # Create descending sub-cent series simulating BONKUSDT breakdown
    base_time = 1700000000000
    tiny_candles = []
    p = 5.0e-6
    for i in range(50):
        p -= 0.005e-6
        tiny_candles.append(
            Candle(
                symbol="BONKUSDT",
                timeframe="1h",
                open_time=base_time + i * 3600000,
                open_price=p,
                high_price=p + 0.01e-6,
                low_price=p - 0.01e-6,
                close_price=p,
                volume=100000.0,
                close_time=base_time + (i + 1) * 3600000 - 1,
                is_closed=True,
            )
        )
    for i in range(50, 75):
        if i % 2 == 0:
            p += 0.015e-6
        else:
            p -= 0.035e-6
        tiny_candles.append(
            Candle(
                symbol="BONKUSDT",
                timeframe="1h",
                open_time=base_time + i * 3600000,
                open_price=p,
                high_price=p + 0.01e-6,
                low_price=p - 0.01e-6,
                close_price=p,
                volume=200000.0,
                close_time=base_time + (i + 1) * 3600000 - 1,
                is_closed=True,
            )
        )

    analyzer = MarketAnalyzer()
    snapshot = analyzer.analyze(tiny_candles)

    # Underlying values are strictly non-zero positive floats
    assert snapshot.latest_close > 0.0
    assert snapshot.latest_close < 0.0001
    assert snapshot.sma[20] > 0.0
    assert snapshot.sma[50] > 0.0
    assert snapshot.atr > 0.0
    assert snapshot.macd.histogram < 0.0  # Bearish momentum is mathematically confirmed
    assert snapshot.trend_regime == REGIME_BEARISH

    # Verify adaptive price formatting in rationale
    engine = SignalEngine(analyzer=analyzer)
    ref_time = tiny_candles[-1].close_time + 1000
    signal_res = engine.generate_signal(tiny_candles, reference_time_ms=ref_time)
    assert signal_res.signal == SIGNAL_SELL

    # The rationale text must now display adaptive non-zero precision, never misleading 0.00
    assert "price (0.00)" not in signal_res.rationale
    assert "SMA50 (0.00)" not in signal_res.rationale
    assert "MACD histogram (-0.0000)" not in signal_res.rationale
    # Formatted values preserving non-zero precision
    assert f"price ({format_price(snapshot.latest_close)}) < SMA50 ({format_price(snapshot.sma[50])})" in signal_res.rationale
    assert f"MACD histogram ({format_macd(snapshot.macd.histogram)}) < 0" in signal_res.rationale


def test_volume_deficient_blocks_multi_factor_approval():
    """Verify that volume-deficient tokens (RVOL < 0.50x) are strictly rejected by MultiFactorEngine."""
    candles = _make_dummy_candles(60, base_price=10.0, price_step=-0.05, volume=1000.0)
    last = candles[-1]
    candles[-1] = Candle(
        symbol=last.symbol,
        timeframe=last.timeframe,
        open_time=last.open_time,
        open_price=last.open_price,
        high_price=last.high_price,
        low_price=last.low_price,
        close_price=last.close_price,
        volume=50.0,  # 0.05x volume
        close_time=last.close_time,
        is_closed=last.is_closed,
    )
    mf_engine = MultiFactorEngine()
    res = mf_engine.evaluate(
        symbol="TESTUSDT",
        baseline_signal=SIGNAL_SELL,
        timeframe="1h",
        closed_candles=candles,
    )
    assert not res.is_approved
    assert "volume_deficient" in res.conflicting_factors
    assert any("Volume is deficient" in r for r in res.rejection_reasons)


def test_missing_optional_news_receives_neutral_score_without_bypassing_rules():
    """Verify that unavailable news data receives neutral contribution without bypassing required technical filters."""
    candles = _make_dummy_candles(60, base_price=100.0, price_step=0.1, volume=5000.0)
    mf_engine = MultiFactorEngine()
    res = mf_engine.evaluate(
        symbol="TESTUSDT",
        baseline_signal=SIGNAL_BUY,
        timeframe="1h",
        closed_candles=candles,
    )
    assert res.news_evidence.overall_sentiment in ("NEUTRAL", "UNAVAILABLE")
    assert res.news_evidence.article_count == 0


def test_adaptive_price_formatting_across_all_asset_tiers():
    """Verify adaptive price formatting across sub-cent, micro, mid, and large-cap asset tiers."""
    # Sub-cent tokens (e.g. BONK at 0.00000312)
    assert format_price(0.00000312, prefix="$") == "$0.00000312"
    assert format_price(0.00000312) == "0.00000312"
    assert format_price(3.12e-6, prefix="$") == "$0.00000312"

    # Micro-cap tokens (e.g. CKB at 0.00154, ROBO at 0.00714)
    assert format_price(0.00154, prefix="$") == "$0.001540"
    assert format_price(0.00714, prefix="$") == "$0.007140"
    assert format_price(0.00514) == "0.005140"

    # Mid-tier tokens (0.01 to 1.00, e.g. TST, SUN, AGLD)
    assert format_price(0.01563, prefix="$") == "$0.0156"
    assert format_price(0.1837, prefix="$") == "$0.1837"
    assert format_price(0.4470, prefix="$") == "$0.4470"

    # Large-cap tokens (>= 1.0, e.g. SOL, ETH, BTC)
    assert format_price(1.35, prefix="$") == "$1.35"
    assert format_price(104.86, prefix="$") == "$104.86"
    assert format_price(3200.25, prefix="$") == "$3,200.25"
    assert format_price(68000.50, prefix="$") == "$68,000.50"

    # Exact zero
    assert format_price(0.0, prefix="$") == "$0.00"
    assert format_price(0.0) == "0.00"

    # Missing and non-finite values must return N/A, never 0.00
    assert format_price(None) == "N/A"
    assert format_price(None, prefix="$") == "N/A"
    assert format_price(float("nan")) == "N/A"
    assert format_price(float("inf")) == "N/A"
    assert format_price(float("-inf")) == "N/A"


def test_macd_and_atr_adaptive_formatting():
    """Verify magnitude-appropriate precision for MACD momentum and ATR volatility."""
    # Small positive and negative MACD histograms (sub-0.0001)
    assert format_macd(0.00003412) == "3.4120e-05"
    assert format_macd(-2.7104e-8) == "-2.7104e-08"

    # Standard MACD histograms (>= 0.01)
    assert format_macd(-0.1966) == "-0.1966"
    assert format_macd(1.2345) == "1.2345"

    # Exact zero and missing MACD
    assert format_macd(0.0) == "0.0000"
    assert format_macd(None) == "N/A"
    assert format_macd(float("nan")) == "N/A"

    # Small ATR values (sub-cent asset volatility)
    assert format_atr(4.9312e-8) == "4.9312e-08"
    assert format_atr(0.0001042) == "0.000104"

    # Standard ATR values
    assert format_atr(3.85) == "3.85"
    assert format_atr(1450.25) == "1,450.25"

    # Exact zero and missing ATR
    assert format_atr(0.0) == "0.00"
    assert format_atr(None) == "N/A"
    assert format_atr(float("nan")) == "N/A"


def test_terminal_alert_formatting_with_adaptive_precision():
    """Verify terminal alert output presents sub-cent prices and indicators with meaningful precision."""
    alert = ScannerAlert(
        symbol="BONKUSDT",
        timeframe="1h",
        candle_close_time=1700000000000,
        signal=SIGNAL_SELL,
        latest_close=0.00000312,
        trend_regime="BEARISH",
        rationale="Bearish breakdown below moving averages.",
        indicators={
            "atr": 4.9312e-8,
            "macd_histogram": -2.7104e-8,
            "sma20": 3.2201e-6,
            "sma50": 3.2435e-6,
            "rsi": 31.3,
        },
        generated_at=1700000005000,
    )

    setup = TradeSetup(
        setup_id="BONK_TEST_1",
        symbol="BONKUSDT",
        timeframe="1h",
        direction="SELL",
        status="ACTIVE",
        timestamp_ms=1700000000000,
        entry_price=0.00000312,
        stop_loss=0.00000319,
        risk_distance=0.00000007,
        take_profit_1=0.00000305,
        take_profit_2=0.00000298,
        take_profit_3=0.00000291,
        risk_reward_ratio=1.0,
        confidence=0.85,
        rationale="Bearish breakdown",
        invalidation_condition="Close above stop loss",
        indicators={"rr_tp1": 1.0, "rr_tp2": 2.0, "rr_tp3": 3.0},
    )

    formatted = format_alert(alert, trade_setup=setup)

    # Latest close must be adaptive 8-decimal, not truncated 0.00
    assert "Latest Close:       0.00000312" in formatted
    assert "Latest Close:       0.00\n" not in formatted

    # Setup plan levels must show meaningful precision with $ prefix
    assert "Reference Entry: $0.00000312" in formatted
    assert "Stop Loss:       $0.00000319" in formatted
    assert "Take Profit 1:   $0.00000305" in formatted

    # Indicators must not be truncated to 0.0000
    assert "atr: 4.9312e-08" in formatted
    assert "macd_histogram: -2.7104e-08" in formatted
    assert "sma20: 0.00000322" in formatted
    assert "sma50: 0.00000324" in formatted


def test_formatting_invariance_guarantees_numeric_integrity():
    """Verify that formatting is strictly presentational and does not mutate numeric calculations or signals."""
    calc = TradePlanCalculator()
    plan = calc.calculate_trade_plan(
        signal=SIGNAL_BUY,
        entry_reference=0.00000312,
        atr=4.9312e-8,
        symbol="BONKUSDT",
        timeframe="1h",
        candle_close_time=1700000000000,
    )

    # Numeric values in domain objects must remain unaltered floats
    assert isinstance(plan.entry_reference, float)
    assert plan.entry_reference == 0.00000312
    assert isinstance(plan.stop_loss, float)
    assert plan.stop_loss < plan.entry_reference
    assert isinstance(plan.risk_distance, float)
    assert plan.risk_distance > 0.0

    # Display formatting produces strings without modifying underlying floats
    s_entry = format_price(plan.entry_reference, prefix="$")
    assert s_entry == "$0.00000312"
    assert plan.entry_reference == 0.00000312
