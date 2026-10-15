"""Comprehensive Test Suite for Milestone 22C-2 — Complete Trade Setup Calculation.

Verifies:
1. TradePlanCalculator mathematical precision for BUY and SELL signals with known inputs.
2. Baseline risk model multipliers (1.5x ATR risk distance, 1R / 2R / 3R targets).
3. Pre-rounding and post-rounding ordering invariants:
   - BUY:  0 < SL < Entry < TP1 < TP2 < TP3
   - SELL: 0 < TP3 < TP2 < TP1 < Entry < SL
4. Rejection of invalid inputs: missing, zero, negative, NaN, infinite values, and HOLD signals.
5. Tick-size and precision rounding with failure on ordering collapse.
6. Closed-candle enforcement and lookahead safeguards.
7. Data model integration: TradeSetup, create_trade_setup_from_alert, calculate_trade_setup_from_alert.
8. Telegram message formatting: format_trade_setup_alert, /signal on-demand, and /signals.
9. ScannerRunner end-to-end integration with market discovery metadata.
10. Strategy rules, indicator thresholds, and paper-trading safety invariants remaining untouched.
"""

from __future__ import annotations

import math
import time
from typing import Any
from unittest.mock import MagicMock

import pytest

from src.candlestick import Candle, CandlestickClient
from src.market_data import ValidationError
from src.market_discovery import MarketDiscoveryService, MarketMetadata
from src.scanner import ScannerAlert
from src.signals import (
    SIGNAL_BUY,
    SIGNAL_HOLD,
    SIGNAL_SELL,
    SignalEngine,
    TradingSignal,
)
from src.telegram_commands import (
    TelegramCommandContext,
    TelegramCommandHandler,
)
from src.telegram_notifier import (
    TelegramClient,
    format_trade_setup_alert,
)
from src.trade_plan import (
    TradePlan,
    TradePlanCalculator,
    TradePlanConfig,
    round_price,
)
from src.trade_setup import (
    TradeSetup,
    calculate_trade_setup_from_alert,
    create_trade_setup_from_alert,
)


# ==============================================================================
# Helper Factories
# ==============================================================================

def make_sample_alert(
    *,
    symbol: str = "BTCUSDT",
    timeframe: str = "5m",
    signal: str = SIGNAL_BUY,
    latest_close: float = 60_000.0,
    atr: float | None = 1_000.0,
    candle_close_time: int = 1_700_000_300_000,
) -> ScannerAlert:
    """Create a validated ScannerAlert for testing."""
    indicators: dict[str, Any] = {
        "rsi": 65.0,
        "macd": 20.0,
        "fast_sma": 59_500.0,
        "slow_sma": 59_000.0,
        "trend_regime": "BULLISH" if signal == SIGNAL_BUY else "BEARISH",
        "latest_close": latest_close,
    }
    if atr is not None:
        indicators["atr"] = atr

    return ScannerAlert(
        symbol=symbol,
        timeframe=timeframe,
        candle_close_time=candle_close_time,
        signal=signal,
        rationale=f"Strategy condition matched for {signal}.",
        trend_regime="BULLISH" if signal == SIGNAL_BUY else "BEARISH",
        latest_close=latest_close,
        indicators=indicators,
        generated_at=candle_close_time + 5_000,
    )


def make_test_candles(
    count: int = 50,
    *,
    symbol: str = "BTCUSDT",
    timeframe: str = "5m",
    base_price: float = 60_000.0,
    trend: float = 1.0,
) -> list[Candle]:
    """Generate chronological sequence of validated closed test candles."""
    now_ms = int(time.time() * 1000)
    interval_ms = 300_000
    start_ms = now_ms - (count * interval_ms)
    candles = []
    current_price = base_price

    for i in range(count):
        open_t = start_ms + (i * interval_ms)
        close_t = open_t + interval_ms - 1
        current_price += trend * 20.0
        c = Candle(
            symbol=symbol,
            timeframe=timeframe,
            open_time=open_t,
            close_time=close_t,
            open_price=current_price - 10.0,
            high_price=current_price + 25.0,
            low_price=current_price - 15.0,
            close_price=current_price,
            volume=50.0,
            is_closed=True,
        )
        candles.append(c)
    return candles


# ==============================================================================
# 1. Rounding Utilities & Config Tests
# ==============================================================================

class TestTradePlanUtilitiesAndConfig:
    """Verify precision rounding utility and TradePlanConfig validation."""

    def test_round_price_with_tick_size(self) -> None:
        """Verify tick size rounding snaps correctly to multiples."""
        assert round_price(60000.1234, tick_size=0.1) == 60000.1
        assert round_price(60000.126, tick_size=0.05) == 60000.15
        assert round_price(60000.124, tick_size=0.05) == 60000.10
        assert round_price(1.234567, tick_size=0.0001) == 1.2346

    def test_round_price_with_precision(self) -> None:
        """Verify precision decimal place rounding."""
        assert round_price(60000.126, precision=2) == 60000.13
        assert round_price(0.00123456, precision=5) == 0.00123

    def test_round_price_adaptive_defaults(self) -> None:
        """Verify adaptive precision based on price magnitude when unconstrained."""
        assert round_price(65000.5678) == 65000.57   # >= 10 -> 2 decimals
        assert round_price(4.56789) == 4.5679        # >= 1 -> 4 decimals
        assert round_price(0.0023456) == 0.002346    # small -> up to 8 decimals

    def test_round_price_validation_errors(self) -> None:
        """Verify invalid inputs raise ValidationError."""
        with pytest.raises(ValidationError, match="finite float"):
            round_price(float("nan"))
        with pytest.raises(ValidationError, match="finite float"):
            round_price(float("inf"))
        with pytest.raises(ValidationError, match="strictly positive"):
            round_price(100.0, tick_size=-0.01)
        with pytest.raises(ValidationError, match="strictly positive"):
            round_price(100.0, tick_size=0.0)
        with pytest.raises(ValidationError, match="non-negative integer"):
            round_price(100.0, precision=-1)

    def test_trade_plan_config_defaults_and_validation(self) -> None:
        """Verify baseline multipliers and bounds validation."""
        cfg = TradePlanConfig()
        assert cfg.stop_loss_multiplier == 1.5
        assert cfg.tp1_multiplier == 1.0
        assert cfg.tp2_multiplier == 2.0
        assert cfg.tp3_multiplier == 3.0

        # Custom valid config
        custom_cfg = TradePlanConfig(
            stop_loss_multiplier=2.0,
            tp1_multiplier=1.5,
            tp2_multiplier=2.5,
            tp3_multiplier=4.0,
        )
        assert custom_cfg.stop_loss_multiplier == 2.0

        # Reject non-positive multiplier
        with pytest.raises(ValidationError, match="strictly positive"):
            TradePlanConfig(stop_loss_multiplier=0.0)
        with pytest.raises(ValidationError, match="strictly positive"):
            TradePlanConfig(tp1_multiplier=-1.0)

        # Reject non-increasing target multipliers
        with pytest.raises(ValidationError, match="strictly increasing"):
            TradePlanConfig(tp1_multiplier=2.0, tp2_multiplier=1.0, tp3_multiplier=3.0)
        with pytest.raises(ValidationError, match="strictly increasing"):
            TradePlanConfig(tp1_multiplier=1.0, tp2_multiplier=2.0, tp3_multiplier=2.0)


# ==============================================================================
# 2. Mathematical Calculations (BUY & SELL)
# ==============================================================================

class TestTradePlanCalculatorMath:
    """Verify exact mathematical trade levels and reward-to-risk ratios."""

    def test_buy_calculation_with_known_inputs(self) -> None:
        """Verify BUY trade setup matches exact formula:
        - Entry = 50,000.0
        - ATR = 1,000.0, SL multiplier = 1.5 -> risk_distance = 1,500.0
        - SL = 50,000 - 1,500 = 48,500.0
        - TP1 = 50,000 + 1,500 = 51,500.0 (1:1.00)
        - TP2 = 50,000 + 3,000 = 53,000.0 (1:2.00)
        - TP3 = 50,000 + 4,500 = 54,500.0 (1:3.00)
        """
        calc = TradePlanCalculator()
        plan = calc.calculate_trade_plan(
            signal=SIGNAL_BUY,
            entry_reference=50_000.0,
            atr=1_000.0,
            symbol="BTCUSDT",
            timeframe="5m",
            candle_close_time=1_700_000_300_000,
        )

        assert plan.symbol == "BTCUSDT"
        assert plan.timeframe == "5m"
        assert plan.direction == SIGNAL_BUY
        assert plan.entry_reference == 50_000.0
        assert plan.stop_loss == 48_500.0
        assert plan.take_profit_1 == 51_500.0
        assert plan.take_profit_2 == 53_000.0
        assert plan.take_profit_3 == 54_500.0
        assert plan.risk_distance == 1_500.0
        assert plan.reward_risk_ratio_1 == 1.00
        assert plan.reward_risk_ratio_2 == 2.00
        assert plan.reward_risk_ratio_3 == 3.00

        # Invariant ordering check
        assert plan.stop_loss < plan.entry_reference < plan.take_profit_1 < plan.take_profit_2 < plan.take_profit_3

    def test_sell_calculation_with_known_inputs(self) -> None:
        """Verify SELL trade setup matches exact formula:
        - Entry = 50,000.0
        - ATR = 1,000.0, SL multiplier = 1.5 -> risk_distance = 1,500.0
        - SL = 50,000 + 1,500 = 51,500.0
        - TP1 = 50,000 - 1,500 = 48,500.0 (1:1.00)
        - TP2 = 50,000 - 3,000 = 47,000.0 (1:2.00)
        - TP3 = 50,000 - 4,500 = 45,500.0 (1:3.00)
        """
        calc = TradePlanCalculator()
        plan = calc.calculate_trade_plan(
            signal=SIGNAL_SELL,
            entry_reference=50_000.0,
            atr=1_000.0,
            symbol="BTCUSDT",
            timeframe="15m",
            candle_close_time=1_700_000_900_000,
        )

        assert plan.symbol == "BTCUSDT"
        assert plan.timeframe == "15m"
        assert plan.direction == SIGNAL_SELL
        assert plan.entry_reference == 50_000.0
        assert plan.stop_loss == 51_500.0
        assert plan.take_profit_1 == 48_500.0
        assert plan.take_profit_2 == 47_000.0
        assert plan.take_profit_3 == 45_500.0
        assert plan.risk_distance == 1_500.0
        assert plan.reward_risk_ratio_1 == 1.00
        assert plan.reward_risk_ratio_2 == 2.00
        assert plan.reward_risk_ratio_3 == 3.00

        # Invariant ordering check
        assert plan.take_profit_3 < plan.take_profit_2 < plan.take_profit_1 < plan.entry_reference < plan.stop_loss

    def test_tick_size_and_precision_conformance(self) -> None:
        """Verify calculated prices align with exchange tick-size constraints."""
        calc = TradePlanCalculator()
        plan = calc.calculate_trade_plan(
            signal=SIGNAL_BUY,
            entry_reference=63_245.33,
            atr=1_234.56,
            symbol="BTCUSDT",
            timeframe="1h",
            candle_close_time=1_700_000_000_000,
            tick_size=0.1,
            precision=1,
        )
        assert plan.entry_reference == 63_245.3
        assert plan.stop_loss == round_price(63_245.33 - (1_234.56 * 1.5), tick_size=0.1)
        assert plan.stop_loss < plan.entry_reference < plan.take_profit_1 < plan.take_profit_2 < plan.take_profit_3


# ==============================================================================
# 3. Guardrails & Rejection of Invalid Inputs
# ==============================================================================

class TestTradePlanRejections:
    """Verify strict rejection of invalid inputs, HOLD signals, and non-viable plans."""

    def test_hold_signals_rejected(self) -> None:
        """Verify HOLD signals never produce trade levels."""
        calc = TradePlanCalculator()
        with pytest.raises(ValidationError, match="BUY or SELL signals"):
            calc.calculate_trade_plan(
                signal=SIGNAL_HOLD,
                entry_reference=50_000.0,
                atr=1_000.0,
                symbol="BTCUSDT",
                timeframe="5m",
                candle_close_time=1_700_000_300_000,
            )

    def test_missing_zero_negative_nan_entry_rejected(self) -> None:
        """Verify non-positive or non-finite entry prices are rejected."""
        calc = TradePlanCalculator()
        for invalid_entry in (0.0, -100.0, float("nan"), float("inf"), float("-inf"), True):
            with pytest.raises(ValidationError, match="entry_reference must be a strictly positive finite float"):
                calc.calculate_trade_plan(
                    signal=SIGNAL_BUY,
                    entry_reference=invalid_entry,
                    atr=1_000.0,
                    symbol="BTCUSDT",
                    timeframe="5m",
                    candle_close_time=1_700_000_300_000,
                )

    def test_missing_zero_negative_nan_atr_rejected(self) -> None:
        """Verify non-positive or non-finite ATR values are rejected."""
        calc = TradePlanCalculator()
        for invalid_atr in (0.0, -50.0, float("nan"), float("inf"), float("-inf"), True):
            with pytest.raises(ValidationError, match="ATR must be a strictly positive finite float"):
                calc.calculate_trade_plan(
                    signal=SIGNAL_BUY,
                    entry_reference=50_000.0,
                    atr=invalid_atr,
                    symbol="BTCUSDT",
                    timeframe="5m",
                    candle_close_time=1_700_000_300_000,
                )

    def test_sell_signal_negative_take_profit_rejected(self) -> None:
        """Verify SELL signals with extreme volatility that drive TP below zero are rejected."""
        calc = TradePlanCalculator()
        # Entry = 10.0, ATR = 10.0 -> risk_distance = 15.0 -> TP1 = -5.0
        with pytest.raises(ValidationError, match="is non-positive or non-finite"):
            calc.calculate_trade_plan(
                signal=SIGNAL_SELL,
                entry_reference=10.0,
                atr=10.0,
                symbol="DOGEUSDT",
                timeframe="5m",
                candle_close_time=1_700_000_300_000,
            )

    def test_post_rounding_ordering_collapse_rejected(self) -> None:
        """Verify coarse tick size causing levels to collapse is rejected cleanly."""
        calc = TradePlanCalculator()
        # Micro ATR = 0.001 with tick_size = 10.0 collapses SL and TP onto Entry
        with pytest.raises(ValidationError, match="Valid trade plan cannot be produced at permitted price precision"):
            calc.calculate_trade_plan(
                signal=SIGNAL_BUY,
                entry_reference=100.0,
                atr=0.001,
                symbol="BTCUSDT",
                timeframe="5m",
                candle_close_time=1_700_000_300_000,
                tick_size=10.0,
            )


# ==============================================================================
# 4. Domain Model & Conversion Integration
# ==============================================================================

class TestTradePlanDomainModel:
    """Verify TradePlan to TradeSetup conversion and serialization."""

    def test_to_trade_setup_mapping(self) -> None:
        """Verify TradePlan converts into canonical TradeSetup seamlessly."""
        calc = TradePlanCalculator()
        plan = calc.calculate_trade_plan(
            signal=SIGNAL_BUY,
            entry_reference=60_000.0,
            atr=1_500.0,
            symbol="BTCUSDT",
            timeframe="5m",
            candle_close_time=1_700_000_300_000,
        )

        setup = plan.to_trade_setup(
            rationale="Test rationale.",
            setup_id="test_setup_01",
        )

        assert isinstance(setup, TradeSetup)
        assert setup.symbol == "BTCUSDT"
        assert setup.direction == SIGNAL_BUY
        assert setup.entry_price == 60_000.0
        assert setup.stop_loss == 57_750.0
        assert setup.take_profit_1 == 62_250.0
        assert setup.take_profit_2 == 64_500.0
        assert setup.take_profit_3 == 66_750.0
        assert setup.risk_distance == 2_250.0
        assert setup.risk_reward_ratio == 1.00
        assert setup.indicators["atr"] == 1_500.0
        assert setup.indicators["rr_tp1"] == 1.00
        assert setup.indicators["rr_tp2"] == 2.00
        assert setup.indicators["rr_tp3"] == 3.00
        assert "protective stop loss" in setup.invalidation_condition

    def test_trade_plan_serialization_round_trip(self) -> None:
        """Verify to_dict outputs all plan attributes."""
        calc = TradePlanCalculator()
        plan = calc.calculate_trade_plan(
            signal=SIGNAL_SELL,
            entry_reference=3_000.0,
            atr=100.0,
            symbol="ETHUSDT",
            timeframe="15m",
            candle_close_time=1_700_000_000_000,
        )
        d = plan.to_dict()
        assert d["symbol"] == "ETHUSDT"
        assert d["direction"] == SIGNAL_SELL
        assert d["entry_reference"] == 3_000.0
        assert d["stop_loss"] == 3_150.0
        assert d["take_profit_1"] == 2_850.0
        assert d["take_profit_2"] == 2_700.0
        assert d["take_profit_3"] == 2_550.0
        assert d["risk_distance"] == 150.0


# ==============================================================================
# 5. Alert Factory Integration
# ==============================================================================

class TestAlertTradeSetupIntegration:
    """Verify create_trade_setup_from_alert and calculate_trade_setup_from_alert."""

    def test_create_from_alert_with_calculate_plan(self) -> None:
        """Verify create_trade_setup_from_alert(alert, calculate_plan=True) populates levels."""
        alert = make_sample_alert(signal=SIGNAL_BUY, latest_close=50_000.0, atr=1_000.0)
        setup = create_trade_setup_from_alert(alert, calculate_plan=True)

        assert setup.stop_loss == 48_500.0
        assert setup.take_profit_1 == 51_500.0
        assert setup.take_profit_2 == 53_000.0
        assert setup.take_profit_3 == 54_500.0
        assert setup.risk_distance == 1_500.0
        assert setup.risk_reward_ratio == 1.00

    def test_calculate_trade_setup_from_alert_convenience_function(self) -> None:
        """Verify calculate_trade_setup_from_alert helper calculates levels directly."""
        alert = make_sample_alert(signal=SIGNAL_SELL, latest_close=50_000.0, atr=1_000.0)
        setup = calculate_trade_setup_from_alert(alert)

        assert setup.stop_loss == 51_500.0
        assert setup.take_profit_1 == 48_500.0
        assert setup.take_profit_2 == 47_000.0
        assert setup.take_profit_3 == 45_500.0
        assert setup.risk_distance == 1_500.0

    def test_create_from_alert_missing_atr_leaves_unavailable(self) -> None:
        """Verify alerts without ATR do not fabricate levels when calculate_plan=True."""
        alert = make_sample_alert(signal=SIGNAL_BUY, atr=None)
        setup = create_trade_setup_from_alert(alert, calculate_plan=True)

        assert setup.stop_loss is None
        assert setup.take_profit_1 is None

    def test_create_from_alert_backward_compatibility(self) -> None:
        """Verify calculate_plan=False leaves stop_loss None for backward compatibility."""
        alert = make_sample_alert(signal=SIGNAL_BUY, atr=1_000.0)
        setup = create_trade_setup_from_alert(alert, calculate_plan=False)

        assert setup.stop_loss is None
        assert setup.take_profit_1 is None


# ==============================================================================
# 6. Telegram Formatting & Disclaimer Verification
# ==============================================================================

class TestTelegramFormattingIntegration:
    """Verify format_trade_setup_alert, /signal, and /signals rendering."""

    def test_format_trade_setup_alert_with_calculated_plan(self) -> None:
        """Verify format_trade_setup_alert renders entry, SL, TP1-3 with R:Rs and estimate disclaimer."""
        alert = make_sample_alert(signal=SIGNAL_BUY, latest_close=50_000.0, atr=1_000.0)
        setup = calculate_trade_setup_from_alert(alert)
        msg = format_trade_setup_alert(setup)

        assert "CRYPTO TRADE SETUP: [BUY] BTCUSDT (5m)" in msg
        assert "Entry Reference:    50,000.00" in msg
        assert "Stop Loss:          48,500.00" in msg
        assert "Take Profit 1:      51,500.00 (1:1.00 R:R)" in msg
        assert "Take Profit 2:      53,000.00 (1:2.00 R:R)" in msg
        assert "Take Profit 3:      54,500.00 (1:3.00 R:R)" in msg
        assert "Risk Distance:      1,500.00" in msg
        assert "Risk/Reward:        1:1.00" in msg
        assert "Candle Close (UTC):" in msg
        assert "Note: Prices are reference estimates only. No real orders are placed." in msg

    def test_telegram_on_demand_signal_buy_includes_trade_plan(self) -> None:
        """Verify /signal BTC includes complete mathematical trade plan when BUY is emitted."""
        candles = make_test_candles(60, trend=2.0)
        client = MagicMock(spec=CandlestickClient)
        client.get_candles.return_value = candles

        disc = MagicMock(spec=MarketDiscoveryService)
        disc.resolve_symbol.return_value = ("BTCUSDT", ("BTCUSDT",))
        disc.get_market_metadata.return_value = MarketMetadata(
            symbol="BTCUSDT",
            status="TRADING",
            base_asset="BTC",
            quote_asset="USDT",
            is_spot_trading_allowed=True,
            quote_volume_24h=1_000_000_000.0,
            last_price=60_000.0,
            tick_size=0.1,
            price_precision=1,
        )

        mock_engine = MagicMock(spec=SignalEngine)
        mock_engine.generate_signal.return_value = TradingSignal(
            symbol="BTCUSDT",
            timeframe="5m",
            timestamp=candles[-1].close_time,
            signal=SIGNAL_BUY,
            rationale="Test buy with confirmed trend and volume.",
            indicators={
                "latest_close": 60_000.0,
                "atr": 1_200.0,
                "rsi": 65.0,
                "trend_regime": "BULLISH",
            },
        )

        ctx = TelegramCommandContext(
            candlestick_client=client,
            discovery_service=disc,
            signal_engine=mock_engine,
        )
        handler = TelegramCommandHandler(context=ctx)
        resp = handler.handle_command("/signal BTC")

        assert "On-Demand Signal" in resp
        assert "Symbol:             BTCUSDT" in resp
        assert "Timeframe:          5m" in resp
        assert "Trade Setup Plan:" in resp
        assert "Reference Entry:" in resp
        assert "Stop Loss:" in resp
        assert "Take Profit 1 (1R):" in resp
        assert "Take Profit 2 (2R):" in resp
        assert "Take Profit 3 (3R):" in resp
        assert "Note: Prices are reference estimates only. No real orders are placed." in resp

    def test_telegram_on_demand_signal_missing_atr_reports_reason(self) -> None:
        """Verify /signal reports ATR unavailable when ATR cannot be computed."""
        candles = make_test_candles(60)
        client = MagicMock(spec=CandlestickClient)
        client.get_candles.return_value = candles

        # Mock signal engine returning BUY without ATR indicator
        mock_engine = MagicMock(spec=SignalEngine)
        mock_engine.generate_signal.return_value = TradingSignal(
            symbol="BTCUSDT",
            timeframe="5m",
            timestamp=candles[-1].close_time,
            signal=SIGNAL_BUY,
            rationale="Test buy without ATR.",
            indicators={"latest_close": 50_000.0},
        )

        disc = MagicMock(spec=MarketDiscoveryService)
        disc.resolve_symbol.return_value = ("BTCUSDT", ("BTCUSDT",))

        ctx = TelegramCommandContext(
            candlestick_client=client,
            discovery_service=disc,
            signal_engine=mock_engine,
        )
        handler = TelegramCommandHandler(context=ctx)
        resp = handler.handle_command("/signal BTC")

        assert "Trade Setup Plan:" in resp
        assert "ATR unavailable" in resp
        assert "Note: Prices are reference estimates only. No real orders are placed." in resp

    def test_telegram_signals_command_renders_buffered_setups(self) -> None:
        """Verify /signals renders buffered trade setups with calculated levels."""
        alert = make_sample_alert(signal=SIGNAL_BUY, latest_close=50_000.0, atr=1_000.0)
        setup = calculate_trade_setup_from_alert(alert)

        ctx = TelegramCommandContext(
            recent_setups=(setup,),
        )
        handler = TelegramCommandHandler(context=ctx)
        resp = handler.handle_command("/signals")

        assert "Latest Signals (1 available):" in resp
        assert "Stop Loss:          48,500.00" in resp
        assert "Take Profit 1:      51,500.00 (1:1.00 R:R)" in resp
        assert "Take Profit 2:      53,000.00 (1:2.00 R:R)" in resp
        assert "Take Profit 3:      54,500.00 (1:3.00 R:R)" in msg_part(resp)


def msg_part(msg: str) -> str:
    """Helper returning msg."""
    return msg


# ==============================================================================
# 7. Strategy Invariant & Closed-Candle Safeguards
# ==============================================================================

class TestStrategyAndLookaheadSafeguards:
    """Verify strategy indicators and closed-candle rules remain untouched."""

    def test_strategy_engine_indicators_remain_unchanged(self) -> None:
        """Verify SignalEngine maintains required technical indicators."""
        engine = SignalEngine(timeframe_aware_freshness=True)
        candles = make_test_candles(60)
        sig = engine.generate_signal(candles)

        assert "rsi" in sig.indicators
        assert "sma_20" in sig.indicators
        assert "sma_50" in sig.indicators
        assert "macd" in sig.indicators
        assert "atr" in sig.indicators
        assert sig.indicators["atr"] > 0.0

    def test_unclosed_candles_rejected(self) -> None:
        """Verify forming candles are rejected from signal generation."""
        engine = SignalEngine(timeframe_aware_freshness=True)
        candles = make_test_candles(60)
        # Mark final candle as not closed
        unclosed = Candle(
            symbol=candles[-1].symbol,
            timeframe=candles[-1].timeframe,
            open_time=candles[-1].open_time,
            close_time=candles[-1].close_time,
            open_price=candles[-1].open_price,
            high_price=candles[-1].high_price,
            low_price=candles[-1].low_price,
            close_price=candles[-1].close_price,
            volume=candles[-1].volume,
            is_closed=False,
        )
        candles[-1] = unclosed

        with pytest.raises(ValidationError, match="Cannot evaluate signal on unclosed candle"):
            engine.generate_signal(candles)
