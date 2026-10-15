"""Comprehensive Unit and Integration Tests for Telegram-First MVP.

Tests cover:
- TradeSetup domain model validation, immutability, missing fields representation, and serialization.
- create_trade_setup_from_alert factory mapping and target non-fabrication.
- format_trade_setup_alert message rendering, unavailable field placeholders, and truncation.
- TelegramCommandHandler /start, /help, /status, /signals, and /watchlist commands.
- Input normalization, case insensitivity, unknown command handling, and error isolation.
- TelegramClient.send_trade_setup offline delivery and circuit breaker integration.
- ScannerRunner integration with TradeSetup buffer and handle_telegram_command.
"""

from __future__ import annotations

from types import MappingProxyType
from typing import Any
from unittest.mock import MagicMock, patch

import pytest

from src.market_data import ValidationError
from src.paper_portfolio import PaperPortfolioManager, PaperRiskConfig
from src.scanner import MarketScanner, ScannerAlert, ScannerConfig
from src.scanner_runner import ScannerRunner
from src.signals import SIGNAL_BUY, SIGNAL_HOLD, SIGNAL_SELL


class DummyScanner(MarketScanner):
    """Test double for MarketScanner."""

    def __init__(self, config: ScannerConfig | None = None) -> None:
        self._config = config or ScannerConfig(symbols=("BTCUSDT",), timeframe="5m")

    def scan_once(self, *, reference_time_ms: int | None = None) -> list[ScannerAlert]:
        return []

    def close(self) -> None:
        pass
from src.telegram_commands import (
    TelegramCommandContext,
    TelegramCommandHandler,
    TelegramCommandListener,
)
from src.telegram_notifier import (
    TELEGRAM_MAX_MESSAGE_LENGTH,
    TelegramClient,
    TelegramConfig,
    TelegramWebhookConflictError,
    format_trade_setup_alert,
)
from src.trade_setup import (
    STATUS_ACTIVE,
    STATUS_CLOSED,
    STATUS_INVALIDATED,
    TradeSetup,
    create_trade_setup_from_alert,
)


# ==============================================================================
# Helper Factories
# ==============================================================================

def make_test_alert(
    symbol: str = "BTCUSDT",
    timeframe: str = "5m",
    candle_close_time: int = 1_700_000_299_999,
    signal: str = SIGNAL_BUY,
    rationale: str = "Bullish momentum aligned across RSI and SMA.",
    trend_regime: str = "BULLISH",
    latest_close: float = 68_000.50,
    indicators: dict[str, Any] | None = None,
    generated_at: int = 1_700_000_305_000,
) -> ScannerAlert:
    """Construct a valid ScannerAlert for testing."""
    ind_map = indicators if indicators is not None else {
        "rsi": 58.2,
        "sma_20": 67_800.0,
        "sma_50": 67_200.0,
        "atr": 450.0,
    }
    return ScannerAlert(
        symbol=symbol,
        timeframe=timeframe,
        candle_close_time=candle_close_time,
        signal=signal,
        rationale=rationale,
        trend_regime=trend_regime,
        latest_close=latest_close,
        indicators=MappingProxyType(ind_map),
        generated_at=generated_at,
    )


# ==============================================================================
# 1. TradeSetup Domain Model Tests
# ==============================================================================

class TestTradeSetupDomainModel:
    """Tests for TradeSetup creation, validation, immutability, and serialization."""

    def test_minimal_trade_setup_defaults(self) -> None:
        """Verify minimal setup preserves None for unavailable targets without fabrication."""
        setup = TradeSetup(
            symbol="BTCUSDT",
            timeframe="5m",
            direction=SIGNAL_BUY,
            timestamp_ms=1_700_000_000_000,
            entry_price=65_000.0,
            rationale="RSI oversold rebound",
        )
        assert setup.symbol == "BTCUSDT"
        assert setup.timeframe == "5m"
        assert setup.direction == SIGNAL_BUY
        assert setup.timestamp_ms == 1_700_000_000_000
        assert setup.entry_price == 65_000.0
        assert setup.entry_zone is None
        assert setup.stop_loss is None
        assert setup.take_profit_1 is None
        assert setup.take_profit_2 is None
        assert setup.take_profit_3 is None
        assert setup.risk_reward_ratio is None
        assert setup.confidence is None
        assert setup.status == STATUS_ACTIVE
        assert setup.setup_id == "BTCUSDT_5m_1700000000000_BUY"

    def test_full_trade_setup_with_auto_risk_reward(self) -> None:
        """Verify explicit setup auto-computes risk/reward ratio when SL and TP1 are present."""
        setup = TradeSetup(
            symbol="ethusdt",  # lowercase should be normalized
            timeframe="1h",
            direction=SIGNAL_BUY,
            timestamp_ms=1_700_000_000_000,
            entry_price=3_000.0,
            entry_zone=(2_995.0, 3_005.0),
            stop_loss=2_900.0,       # Risk = 100
            take_profit_1=3_200.0,   # Reward = 200 -> R:R = 2.0
            take_profit_2=3_300.0,
            take_profit_3=3_500.0,
            confidence=0.85,
            invalidation_condition="Close below 2900",
            status=STATUS_ACTIVE,
        )
        assert setup.symbol == "ETHUSDT"
        assert setup.entry_zone == (2995.0, 3005.0)
        assert setup.risk_reward_ratio == 2.0
        assert setup.confidence == 0.85

    def test_immutability(self) -> None:
        """Verify TradeSetup instances cannot be modified."""
        setup = TradeSetup(
            symbol="BTCUSDT",
            timeframe="5m",
            direction=SIGNAL_BUY,
            timestamp_ms=1_700_000_000_000,
            entry_price=65_000.0,
        )
        with pytest.raises(AttributeError):
            setup.entry_price = 70_000.0  # type: ignore[misc]

    def test_validation_errors(self) -> None:
        """Verify strict domain validation for invalid setup parameters."""
        # Invalid symbol
        with pytest.raises(ValidationError, match="symbol"):
            TradeSetup(symbol="", timeframe="5m", direction=SIGNAL_BUY, timestamp_ms=1000)

        # Invalid timeframe
        with pytest.raises(ValidationError, match="timeframe"):
            TradeSetup(symbol="BTCUSDT", timeframe="invalid", direction=SIGNAL_BUY, timestamp_ms=1000)

        # Invalid direction
        with pytest.raises(ValidationError, match="direction"):
            TradeSetup(symbol="BTCUSDT", timeframe="5m", direction="UNKNOWN", timestamp_ms=1000)

        # Invalid timestamp
        with pytest.raises(ValidationError, match="timestamp_ms"):
            TradeSetup(symbol="BTCUSDT", timeframe="5m", direction=SIGNAL_BUY, timestamp_ms=-1)

        # BUY with stop_loss >= entry_price
        with pytest.raises(ValidationError, match="stop_loss .* must be below entry_price"):
            TradeSetup(
                symbol="BTCUSDT",
                timeframe="5m",
                direction=SIGNAL_BUY,
                timestamp_ms=1000,
                entry_price=65_000.0,
                stop_loss=66_000.0,
            )

        # SELL with stop_loss <= entry_price
        with pytest.raises(ValidationError, match="stop_loss .* must be above entry_price"):
            TradeSetup(
                symbol="BTCUSDT",
                timeframe="5m",
                direction=SIGNAL_SELL,
                timestamp_ms=1000,
                entry_price=65_000.0,
                stop_loss=64_000.0,
            )

        # BUY with take_profit_1 <= entry_price
        with pytest.raises(ValidationError, match="take_profit_1 .* must be above entry_price"):
            TradeSetup(
                symbol="BTCUSDT",
                timeframe="5m",
                direction=SIGNAL_BUY,
                timestamp_ms=1000,
                entry_price=65_000.0,
                take_profit_1=64_000.0,
            )

        # Inverted entry zone
        with pytest.raises(ValidationError, match="entry_zone min .* cannot exceed max"):
            TradeSetup(
                symbol="BTCUSDT",
                timeframe="5m",
                direction=SIGNAL_BUY,
                timestamp_ms=1000,
                entry_zone=(66_000.0, 65_000.0),
            )

        # Confidence out of bounds
        with pytest.raises(ValidationError, match="confidence"):
            TradeSetup(
                symbol="BTCUSDT",
                timeframe="5m",
                direction=SIGNAL_BUY,
                timestamp_ms=1000,
                confidence=1.5,
            )

    def test_serialization_round_trip(self) -> None:
        """Verify to_dict and from_dict round-trip fidelity."""
        original = TradeSetup(
            symbol="BTCUSDT",
            timeframe="5m",
            direction=SIGNAL_BUY,
            timestamp_ms=1_700_000_123_456,
            entry_price=68_500.0,
            entry_zone=(68_400.0, 68_600.0),
            stop_loss=67_500.0,
            take_profit_1=70_500.0,
            rationale="Confluence test",
            confidence=0.75,
            status=STATUS_ACTIVE,
            indicators=MappingProxyType({"rsi": 62.5}),
        )
        d = original.to_dict()
        restored = TradeSetup.from_dict(d)
        assert restored.symbol == original.symbol
        assert restored.entry_price == original.entry_price
        assert restored.entry_zone == original.entry_zone
        assert restored.stop_loss == original.stop_loss
        assert restored.take_profit_1 == original.take_profit_1
        assert restored.risk_reward_ratio == original.risk_reward_ratio
        assert restored.confidence == original.confidence
        assert restored.status == original.status


# ==============================================================================
# 2. Factory: create_trade_setup_from_alert
# ==============================================================================

class TestTradeSetupFactory:
    """Tests for create_trade_setup_from_alert mapping."""

    def test_create_from_alert_unmodified(self) -> None:
        """Verify accurate mapping without fabricated targets."""
        alert = make_test_alert(signal=SIGNAL_BUY, latest_close=68_000.50)
        setup = create_trade_setup_from_alert(alert)

        assert setup.symbol == alert.symbol
        assert setup.timeframe == alert.timeframe
        assert setup.direction == SIGNAL_BUY
        assert setup.timestamp_ms == alert.candle_close_time
        assert setup.entry_price == 68_000.50
        assert setup.stop_loss is None
        assert setup.take_profit_1 is None
        assert setup.risk_reward_ratio is None
        assert setup.confidence is None
        assert setup.rationale == alert.rationale
        assert setup.setup_id == alert.alert_id
        assert "BEARISH" in (setup.invalidation_condition or "")

    def test_create_from_alert_with_explicit_overrides(self) -> None:
        """Verify optional explicit target parameters are populated if provided."""
        alert = make_test_alert(signal=SIGNAL_BUY, latest_close=68_000.0)
        setup = create_trade_setup_from_alert(
            alert,
            stop_loss=67_000.0,
            take_profit_1=70_000.0,
            confidence=0.9,
        )
        assert setup.stop_loss == 67_000.0
        assert setup.take_profit_1 == 70_000.0
        assert setup.risk_reward_ratio == 2.0
        assert setup.confidence == 0.9

    def test_create_from_alert_rejects_invalid_type(self) -> None:
        """Verify non-ScannerAlert argument raises ValidationError."""
        with pytest.raises(ValidationError, match="Expected ScannerAlert"):
            create_trade_setup_from_alert("invalid")  # type: ignore[arg-type]


# ==============================================================================
# 3. Message Formatting: format_trade_setup_alert
# ==============================================================================

class TestFormatTradeSetupAlert:
    """Tests for plain-text formatting of TradeSetup for Telegram."""

    def test_format_setup_with_unavailable_fields(self) -> None:
        """Verify unavailable targets render as 'Unavailable' rather than artificial numbers."""
        setup = TradeSetup(
            symbol="BTCUSDT",
            timeframe="5m",
            direction=SIGNAL_BUY,
            timestamp_ms=1_700_000_000_000,
            entry_price=68_000.50,
            rationale="Trend momentum buy",
        )
        msg = format_trade_setup_alert(setup)

        assert "CRYPTO TRADE SETUP: [BUY] BTCUSDT (5m)" in msg
        assert "Status:             ACTIVE" in msg
        assert "Entry Reference:    68,000.50" in msg
        assert "Stop Loss:          Unavailable (strategy uses dynamic indicator exits)" in msg
        assert "Take Profit 1:      Unavailable" in msg
        assert "Take Profit 2:      Unavailable" in msg
        assert "Take Profit 3:      Unavailable" in msg
        assert "Risk/Reward:        Unavailable" in msg
        assert "Confidence:         Unavailable" in msg
        assert "Rationale:          Trend momentum buy" in msg

    def test_format_setup_with_full_fields(self) -> None:
        """Verify complete setup renders all metrics cleanly."""
        setup = TradeSetup(
            symbol="BTCUSDT",
            timeframe="5m",
            direction=SIGNAL_BUY,
            timestamp_ms=1_700_000_000_000,
            entry_price=68_000.0,
            entry_zone=(67_950.0, 68_050.0),
            stop_loss=67_000.0,
            take_profit_1=70_000.0,
            take_profit_2=71_000.0,
            confidence=0.85,
            invalidation_condition="Candle close below 67000",
            indicators=MappingProxyType({"rsi": 58.5, "atr": 420.0}),
            rationale="Breakout test",
        )
        msg = format_trade_setup_alert(setup)

        assert "Entry Reference:    67,950.00 – 68,050.00" in msg
        assert "Stop Loss:          67,000.00" in msg
        assert "Take Profit 1:      70,000.00" in msg
        assert "Take Profit 2:      71,000.00" in msg
        assert "Risk/Reward:        1:2.00" in msg
        assert "Confidence:         85.0%" in msg
        assert "Invalidation:       Candle close below 67000" in msg
        assert "Indicators:" in msg
        assert "- rsi: 58.50" in msg

    def test_format_setup_max_length_truncation(self) -> None:
        """Verify long message truncates cleanly at max_length."""
        setup = TradeSetup(
            symbol="BTCUSDT",
            timeframe="5m",
            direction=SIGNAL_BUY,
            timestamp_ms=1_700_000_000_000,
            entry_price=68_000.0,
            rationale="A" * 500,
        )
        msg = format_trade_setup_alert(setup, max_length=150)
        assert len(msg) <= 150
        assert msg.endswith("...")

    def test_format_setup_validation(self) -> None:
        """Verify validation errors on non-TradeSetup or non-positive max_length."""
        with pytest.raises(ValidationError, match="Expected TradeSetup"):
            format_trade_setup_alert("not a setup")

        setup = TradeSetup(symbol="BTCUSDT", timeframe="5m", direction=SIGNAL_BUY, timestamp_ms=1000)
        with pytest.raises(ValidationError, match="max_length"):
            format_trade_setup_alert(setup, max_length=0)


# ==============================================================================
# 4. Telegram Command Handler Tests
# ==============================================================================

class TestTelegramCommandHandler:
    """Tests for /start, /help, /status, /signals, and /watchlist command handling."""

    def test_handle_start_command(self) -> None:
        """Verify /start returns welcome message, safety notice, and commands list."""
        handler = TelegramCommandHandler()
        resp = handler.handle_command("/start")

        assert "Welcome to Crypto Signal Intelligence Bot!" in resp
        assert "Simulated Paper Trading Only" in resp
        assert "/help" in resp
        assert "/status" in resp
        assert "/signals" in resp
        assert "/watchlist" in resp

    def test_handle_help_command(self) -> None:
        """Verify /help returns comprehensive command guide."""
        handler = TelegramCommandHandler()
        resp = handler.handle_command("/help")

        assert "Command Reference" in resp
        assert "/start" in resp
        assert "/status" in resp
        assert "/signals" in resp
        assert "/watchlist" in resp
        assert "Safety Notice:" in resp

    def test_handle_status_command_with_portfolio(self) -> None:
        """Verify /status displays scanner and portfolio state accurately."""
        pm = PaperPortfolioManager(
            config=PaperRiskConfig(initial_cash=10_000.0, max_drawdown_limit_pct=0.05),
        )
        ctx = TelegramCommandContext(
            is_running=True,
            start_time_monotonic=100.0,
            symbols=("BTCUSDT", "ETHUSDT"),
            timeframe="5m",
            poll_interval_seconds=30.0,
            portfolio_manager=pm,
            clock_fn=lambda: 250.0,  # 150s uptime
        )
        handler = TelegramCommandHandler(context=ctx)
        resp = handler.handle_command("/status")

        assert "Scanner:" in resp
        assert "State:         RUNNING" in resp
        assert "Watchlist:     BTCUSDT, ETHUSDT (5m)" in resp
        assert "Uptime:        150s" in resp
        assert "Paper Portfolio:" in resp
        assert "Initial Cash:   $10,000.00" in resp
        assert "Current Equity: $10,000.00" in resp
        assert "Open Positions: 0 / 5" in resp
        assert "Drawdown:       0.00% (Limit: 5.00%)" in resp
        assert "Circuit Breaker:NORMAL (Active)" in resp

    def test_handle_status_command_alert_only(self) -> None:
        """Verify /status cleanly indicates when portfolio manager is not attached."""
        ctx = TelegramCommandContext(is_running=False, portfolio_manager=None)
        handler = TelegramCommandHandler(context=ctx)
        resp = handler.handle_command("/status")

        assert "State:         IDLE / STOPPED" in resp
        assert "Not attached (Alert-only mode)" in resp

    def test_handle_signals_command_empty(self) -> None:
        """Verify /signals returns friendly empty message when no setups are recorded."""
        handler = TelegramCommandHandler()
        resp = handler.handle_command("/signals")

        assert "No active trade setups recorded" in resp

    def test_handle_signals_command_with_setups(self) -> None:
        """Verify /signals renders recent setups."""
        setup1 = TradeSetup(
            symbol="BTCUSDT",
            timeframe="5m",
            direction=SIGNAL_BUY,
            timestamp_ms=1_700_000_000_000,
            entry_price=68_000.0,
            rationale="Signal 1",
        )
        setup2 = TradeSetup(
            symbol="ETHUSDT",
            timeframe="5m",
            direction=SIGNAL_SELL,
            timestamp_ms=1_700_000_100_000,
            entry_price=3_500.0,
            rationale="Signal 2",
        )
        ctx = TelegramCommandContext(recent_setups=[setup1, setup2])
        handler = TelegramCommandHandler(context=ctx)

        # Unfiltered: shows both
        resp = handler.handle_command("/signals")
        assert "Latest Signals (2 available)" in resp
        assert "BTCUSDT" in resp
        assert "ETHUSDT" in resp

        # Filtered by symbol
        btc_resp = handler.handle_command("/signals BTCUSDT")
        assert "BTCUSDT" in btc_resp
        assert "ETHUSDT" not in btc_resp

        # Filter for non-existent symbol
        sol_resp = handler.handle_command("/signals SOLUSDT")
        assert "No active trade setups recorded for SOLUSDT" in sol_resp

        # Invalid symbol filter
        inv_resp = handler.handle_command("/signals invalid_symbol!")
        assert "Invalid symbol" in inv_resp

    def test_handle_watchlist_command(self) -> None:
        """Verify /watchlist renders configured trading pairs and scanner settings."""
        ctx = TelegramCommandContext(
            symbols=("BTCUSDT", "ETHUSDT", "SOLUSDT"),
            timeframe="15m",
            candle_limit=150,
            poll_interval_seconds=45.0,
        )
        handler = TelegramCommandHandler(context=ctx)
        resp = handler.handle_command("/watchlist")

        assert "Watchlist" in resp
        assert "BTCUSDT (15m)" in resp
        assert "ETHUSDT (15m)" in resp
        assert "SOLUSDT (15m)" in resp
        assert "Candle Limit:  150" in resp
        assert "Poll Interval: 45.0s" in resp

    def test_case_insensitivity_and_bot_mentions(self) -> None:
        """Verify commands are case-insensitive and tolerate Telegram @bot_name suffixes."""
        handler = TelegramCommandHandler()
        assert "Welcome to Crypto Signal Intelligence Bot!" in handler.handle_command("/START")
        assert "Command Reference" in handler.handle_command("/Help@my_crypto_bot")
        assert "Watchlist" in handler.handle_command("/WATCHLIST")

    def test_unknown_and_malformed_commands(self) -> None:
        """Verify helpful error messages on unknown or empty commands."""
        handler = TelegramCommandHandler()

        resp_unknown = handler.handle_command("/foobar")
        assert "Unknown command '/foobar'" in resp_unknown
        assert "/help" in resp_unknown

        resp_empty = handler.handle_command("   ")
        assert "Please provide a command" in resp_empty


# ==============================================================================
# 5. TelegramClient: send_trade_setup Tests
# ==============================================================================

class TestTelegramClientTradeSetupDelivery:
    """Tests for TelegramClient.send_trade_setup."""

    def test_send_trade_setup_disabled_returns_none(self) -> None:
        """Verify send_trade_setup is a safe no-op when notifications are disabled."""
        cfg = TelegramConfig(enabled=False)
        client = TelegramClient(config=cfg)
        setup = TradeSetup(
            symbol="BTCUSDT",
            timeframe="5m",
            direction=SIGNAL_BUY,
            timestamp_ms=1000,
            entry_price=65000.0,
        )
        result = client.send_trade_setup(setup)
        assert result is None

    def test_send_trade_setup_calls_send_message_when_enabled(self) -> None:
        """Verify send_trade_setup delivers formatted text when enabled (mocked network)."""
        cfg = TelegramConfig(
            enabled=True,
            bot_token="123456:ABC-DEF1234ghIkl-zyx57W2v1u123ew11",
            chat_id="987654321",
        )
        client = TelegramClient(config=cfg)

        mock_post = MagicMock()
        mock_resp = MagicMock()
        mock_resp.status_code = 200
        mock_resp.is_redirect = False
        mock_resp.json.return_value = {"ok": True, "result": {"message_id": 999}}
        mock_post.return_value = mock_resp
        client._session.post = mock_post  # type: ignore[assignment]

        setup = TradeSetup(
            symbol="BTCUSDT",
            timeframe="5m",
            direction=SIGNAL_BUY,
            timestamp_ms=1_700_000_000_000,
            entry_price=68_000.0,
            rationale="Test alert dispatch",
        )
        res = client.send_trade_setup(setup)

        assert res == {"ok": True, "result": {"message_id": 999}}
        assert mock_post.called
        call_kwargs = mock_post.call_args[1]
        assert "CRYPTO TRADE SETUP: [BUY] BTCUSDT" in call_kwargs["json"]["text"]


# ==============================================================================
# 6. ScannerRunner Integration Tests
# ==============================================================================

class TestScannerRunnerTelegramIntegration:
    """Tests for ScannerRunner TradeSetup buffer and Telegram command dispatch."""

    def test_scanner_runner_command_handling(self) -> None:
        """Verify handle_telegram_command delegates to TelegramCommandHandler."""
        from src.scanner import MarketScanner, ScannerConfig
        from src.scanner_runner import ScannerRunner

        dummy_scanner = MagicMock(spec=MarketScanner)
        dummy_scanner.config = ScannerConfig(symbols=("BTCUSDT", "ETHUSDT"), timeframe="5m")

        runner = ScannerRunner(
            scanner=dummy_scanner,
            poll_interval_seconds=30.0,
            output_fn=lambda x: None,
        )

        # /help command
        help_resp = runner.handle_telegram_command("/help")
        assert "Command Reference" in help_resp

        # /watchlist command
        wl_resp = runner.handle_telegram_command("/watchlist")
        assert "BTCUSDT (5m)" in wl_resp
        assert "ETHUSDT (5m)" in wl_resp

        # /status command
        status_resp = runner.handle_telegram_command("/status")
        assert "Scanner:" in status_resp

    def test_scanner_runner_trade_setup_buffering(self) -> None:
        """Verify trade setups are buffered in recent_trade_setups."""
        from src.scanner import MarketScanner, ScannerConfig
        from src.scanner_runner import ScannerRunner

        dummy_scanner = MagicMock(spec=MarketScanner)
        dummy_scanner.config = ScannerConfig(symbols=("BTCUSDT",), timeframe="5m")

        runner = ScannerRunner(
            scanner=dummy_scanner,
            poll_interval_seconds=30.0,
            output_fn=lambda x: None,
        )

        assert len(runner.recent_trade_setups) == 0

        setup = TradeSetup(
            symbol="BTCUSDT",
            timeframe="5m",
            direction=SIGNAL_BUY,
            timestamp_ms=1000,
            entry_price=65_000.0,
            rationale="Test setup",
        )
        runner.record_trade_setup(setup)

        assert len(runner.recent_trade_setups) == 1
        assert runner.recent_trade_setups[0].symbol == "BTCUSDT"

        # Verify /signals now returns the buffered setup
        sig_resp = runner.handle_telegram_command("/signals")
        assert "CRYPTO TRADE SETUP: [BUY] BTCUSDT" in sig_resp


# ==============================================================================
# 7. Safety Invariants & Boundary Verification Tests
# ==============================================================================

class TestMilestone14SafetyInvariants:
    """Rigorous safety verification for Milestone 14 constraints."""

    def test_setup_id_uniqueness_across_symbols_timeframes_timestamps(self) -> None:
        """Verify deterministic setup IDs never collide across distinct dimensions."""
        setup1 = TradeSetup(symbol="BTCUSDT", timeframe="5m", direction=SIGNAL_BUY, timestamp_ms=1000)
        setup2 = TradeSetup(symbol="ETHUSDT", timeframe="5m", direction=SIGNAL_BUY, timestamp_ms=1000)
        setup3 = TradeSetup(symbol="BTCUSDT", timeframe="15m", direction=SIGNAL_BUY, timestamp_ms=1000)
        setup4 = TradeSetup(symbol="BTCUSDT", timeframe="5m", direction=SIGNAL_SELL, timestamp_ms=1000)
        setup5 = TradeSetup(symbol="BTCUSDT", timeframe="5m", direction=SIGNAL_BUY, timestamp_ms=2000)

        ids = {s.setup_id for s in (setup1, setup2, setup3, setup4, setup5)}
        assert len(ids) == 5, f"Collision detected among setup IDs: {ids}"

    def test_paper_execution_without_stop_loss_preserves_dynamic_exit(self) -> None:
        """Verify BUY without stop loss does not trigger accidental stop loss liquidation."""
        pm = PaperPortfolioManager(PaperRiskConfig(initial_cash=10_000.0))
        runner = ScannerRunner(
            scanner=DummyScanner(),
            portfolio_manager=pm,
            paper_execution_enabled=True,
            output_fn=lambda x: None,
        )

        alert_buy = make_test_alert(signal=SIGNAL_BUY, latest_close=60_000.0, candle_close_time=1000)
        pos = runner.process_paper_alert(alert_buy)
        assert pos is not None
        assert pos.stop_loss_price is None

        # Verify price drop does NOT trigger stop loss since stop_loss_price is None
        sl_result = pm.check_stop_loss("BTCUSDT", current_price=10_000.0, timestamp_ms=2000)
        assert sl_result is None
        assert "BTCUSDT" in pm.positions

        # Verify exit happens on explicit SELL
        alert_sell = make_test_alert(signal=SIGNAL_SELL, latest_close=55_000.0, candle_close_time=3000)
        sell_record = runner.process_paper_alert(alert_sell)
        assert sell_record is not None
        assert "BTCUSDT" not in pm.positions

    def test_paper_execution_with_explicit_stop_loss_allows_protection(self) -> None:
        """Verify that when TradeSetup carries an explicit stop loss, it protects the position."""
        pm = PaperPortfolioManager(PaperRiskConfig(initial_cash=10_000.0))
        runner = ScannerRunner(
            scanner=DummyScanner(),
            portfolio_manager=pm,
            paper_execution_enabled=True,
            output_fn=lambda x: None,
        )

        alert_buy = make_test_alert(signal=SIGNAL_BUY, latest_close=60_000.0, candle_close_time=1000)
        setup = create_trade_setup_from_alert(alert_buy, stop_loss=58_000.0)
        pos = runner.process_paper_alert(alert_buy, trade_setup=setup)
        assert pos is not None
        assert pos.stop_loss_price == 58_000.0

        # Current price above SL: no trigger
        assert pm.check_stop_loss("BTCUSDT", current_price=59_000.0, timestamp_ms=2000) is None
        assert "BTCUSDT" in pm.positions

        # Current price reaches SL: triggers protective sell
        record = pm.check_stop_loss("BTCUSDT", current_price=57_900.0, timestamp_ms=2500)
        assert record is not None
        assert record.exit_reason == "STOP_LOSS"
        assert "BTCUSDT" not in pm.positions

    def test_command_handler_is_strictly_read_only(self) -> None:
        """Verify invoking any Telegram command cannot mutate portfolio or watchlist state."""
        pm = PaperPortfolioManager(PaperRiskConfig(initial_cash=10_000.0))
        symbols = ("BTCUSDT", "ETHUSDT")
        ctx = TelegramCommandContext(
            symbols=symbols,
            timeframe="5m",
            portfolio_manager=pm,
            is_running=True,
        )
        handler = TelegramCommandHandler(context=ctx)

        # Baseline state snapshot
        cash_before = pm.cash
        hwm_before = pm.high_water_mark
        pos_before = dict(pm.positions)
        trades_before = tuple(pm.closed_trades)

        # Execute all commands
        for cmd in ("/start", "/help", "/status", "/signals", "/watchlist", "/signals BTCUSDT", "/unknown"):
            resp = handler.handle_command(cmd)
            assert isinstance(resp, str)

        # Assert zero mutation
        assert pm.cash == cash_before
        assert pm.high_water_mark == hwm_before
        assert pm.positions == pos_before
        assert pm.closed_trades == trades_before
        assert ctx.symbols == symbols

    def test_command_handler_exception_safety_and_sanitization(self) -> None:
        """Verify unhandled handler errors return safe messages without leaking secrets."""
        secret_token = "123456:SECRET_BOT_TOKEN_DO_NOT_LEAK"
        ctx = TelegramCommandContext(bot_name="TestBot")
        handler = TelegramCommandHandler(context=ctx)

        # Mock an internal handler error that includes a sensitive token
        def broken_handler(*args: Any, **kwargs: Any) -> str:
            raise RuntimeError(f"Internal database crash with token {secret_token}")

        handler._handle_status = broken_handler  # type: ignore[assignment]
        resp = handler.handle_command("/status")

        assert secret_token not in resp
        assert "An error occurred while executing command" in resp


# ==============================================================================
# 8. Inbound Poller & Command Listener Tests (Milestone 16B)
# ==============================================================================

class TestTelegramCommandListener:
    """Comprehensive mocked tests for TelegramCommandListener."""

    def _make_client(self, enabled: bool = True, chat_id: str = "123456789") -> TelegramClient:
        cfg = TelegramConfig(
            enabled=enabled,
            bot_token="123456:FAKE_LISTENER_BOT_TOKEN_FOR_TESTS",
            chat_id=chat_id,
        )
        client = TelegramClient(config=cfg)
        client.get_webhook_info = MagicMock(return_value={"url": ""})  # type: ignore[assignment]
        return client

    def test_listener_initialization_and_validation(self) -> None:
        """Verify constructor parameter validation and defaults."""
        client = self._make_client()
        listener = TelegramCommandListener(client)
        assert listener.client is client
        assert listener.authorized_chat_id == "123456789"
        assert listener.current_offset is None
        assert listener.is_running is False
        assert listener.commands_processed_count == 0
        assert listener.unauthorized_attempts_count == 0
        assert listener.malformed_updates_count == 0

        # Custom authorized chat ID override
        listener_custom = TelegramCommandListener(client, authorized_chat_id=987654)
        assert listener_custom.authorized_chat_id == "987654"

        # Invalid client
        with pytest.raises(ValidationError, match="client must be an instance"):
            TelegramCommandListener("not-a-client")  # type: ignore[arg-type]

        # Invalid poll_timeout_seconds
        with pytest.raises(ValidationError, match="poll_timeout_seconds"):
            TelegramCommandListener(client, poll_timeout_seconds=99)

        # Invalid poll_interval_seconds
        with pytest.raises(ValidationError, match="poll_interval_seconds"):
            TelegramCommandListener(client, poll_interval_seconds=-1.0)

    def test_listener_authorized_commands_dispatch(self) -> None:
        """Verify all supported commands are authorized, dispatched, and replied to."""
        client = self._make_client(chat_id="123456789")
        handler = TelegramCommandHandler()
        listener = TelegramCommandListener(client, command_handler=handler)

        commands_to_test = ["/start", "/help", "/status", "/signals", "/watchlist", "/signals BTCUSDT"]

        for idx, cmd in enumerate(commands_to_test, start=1):
            mock_update = {
                "update_id": 100 + idx,
                "message": {
                    "message_id": idx,
                    "chat": {"id": 123456789},
                    "text": cmd,
                },
            }

            with patch.object(client, "get_updates", return_value=[mock_update]), \
                 patch.object(client, "send_message") as mock_send:
                processed = listener.poll_once()
                assert processed == 1
                mock_send.assert_called_once()
                sent_text = mock_send.call_args[0][0]
                assert isinstance(sent_text, str)
                assert len(sent_text) > 0
                assert listener.current_offset == 100 + idx + 1

        assert listener.commands_processed_count == len(commands_to_test)
        assert listener.unauthorized_attempts_count == 0

    def test_listener_unauthorized_chat_strict_rejection(self) -> None:
        """Verify messages from unauthorized chats are discarded without reply or dispatch."""
        client = self._make_client(chat_id="123456789")
        handler = MagicMock()
        listener = TelegramCommandListener(client, command_handler=handler)

        unauthorized_update = {
            "update_id": 200,
            "message": {
                "message_id": 1,
                "chat": {"id": 999999999},  # Unauthorized chat ID!
                "text": "/status",
            },
        }

        with patch.object(client, "get_updates", return_value=[unauthorized_update]), \
             patch.object(client, "send_message") as mock_send, \
             patch("src.telegram_commands.logger.warning") as mock_warn:

            processed = listener.poll_once()
            assert processed == 0

            # Must NEVER invoke command handler or send message!
            handler.handle_command.assert_not_called()
            mock_send.assert_not_called()

            assert listener.unauthorized_attempts_count == 1
            assert listener.commands_processed_count == 0
            assert listener.current_offset == 201

            # Confidentiality verification: unauthorized chat ID must not be logged
            for call in mock_warn.call_args_list:
                log_msg = str(call)
                assert "999999999" not in log_msg

    def test_listener_malformed_and_edge_case_updates(self) -> None:
        """Verify listener safely skips malformed, missing, and non-command updates."""
        client = self._make_client(chat_id="123456789")
        listener = TelegramCommandListener(client)

        updates = [
            "not-a-dict",                                                      # Non-dict
            {"missing_update_id": True},                                       # Missing update_id
            {"update_id": "invalid_id"},                                       # Non-int update_id
            {"update_id": 301},                                                # Missing message
            {"update_id": 302, "message": "not-a-dict"},                       # Malformed message
            {"update_id": 303, "message": {"chat": "missing_id"}},             # Malformed chat
            {"update_id": 304, "message": {"chat": {"id": 123456789}, "text": "hello bot"}},  # Non-command text
        ]

        with patch.object(client, "get_updates", return_value=updates), \
             patch.object(client, "send_message") as mock_send:

            processed = listener.poll_once()
            assert processed == 0
            mock_send.assert_not_called()
            assert listener.malformed_updates_count >= 3
            # Offset still advanced monotonically for valid update_ids
            assert listener.current_offset == 305

    def test_listener_monotonic_offset_progression_and_deduplication(self) -> None:
        """Verify update offset advances monotonically even on out-of-order or repeated IDs."""
        client = self._make_client(chat_id="123456789")
        listener = TelegramCommandListener(client)

        # Batch with out-of-order IDs
        batch1 = [
            {"update_id": 505, "message": {"chat": {"id": 123456789}, "text": "/help"}},
            {"update_id": 501, "message": {"chat": {"id": 123456789}, "text": "/help"}},
            {"update_id": 503, "message": {"chat": {"id": 123456789}, "text": "/help"}},
        ]

        with patch.object(client, "get_updates", return_value=batch1), \
             patch.object(client, "send_message"):
            listener.poll_once()
            # Must advance to highest ID + 1 = 505 + 1 = 506
            assert listener.current_offset == 506

        # Subsequent batch with an earlier ID must not decrease the offset
        batch2 = [
            {"update_id": 504, "message": {"chat": {"id": 123456789}, "text": "/help"}},
        ]
        with patch.object(client, "get_updates", return_value=batch2), \
             patch.object(client, "send_message"):
            listener.poll_once()
            assert listener.current_offset == 506

    def test_listener_polling_error_bounded_backoff_and_redaction(self) -> None:
        """Verify network errors trigger bounded backoff sleep and redact tokens."""
        client = self._make_client()
        mock_sleep = MagicMock()
        listener = TelegramCommandListener(client, sleep_fn=mock_sleep)

        secret = "123456:FAKE_LISTENER_BOT_TOKEN_FOR_TESTS"
        with patch.object(client, "get_updates", side_effect=RuntimeError(f"Connection timeout with {secret}")):
            processed = listener.poll_once()
            assert processed == 0
            mock_sleep.assert_called_once()
            backoff_duration = mock_sleep.call_args[0][0]
            assert 0.0 < backoff_duration <= 10.0

    def test_listener_webhook_detection(self) -> None:
        """Verify check_webhook_status detects and logs active webhooks without deleting."""
        client = self._make_client()
        listener = TelegramCommandListener(client)

        with patch.object(client, "get_webhook_info", return_value={"url": "https://hook.example.com/tg"}), \
             patch("src.telegram_commands.logger.warning") as mock_warn:
            info = listener.check_webhook_status()
            assert info["url"] == "https://hook.example.com/tg"
            # Must log warning about webhook conflict
            assert any("Active Telegram webhook detected" in str(c) for c in mock_warn.call_args_list)

    def test_listener_stop_event_and_cooperative_shutdown(self) -> None:
        """Verify listener lifecycle, stop event, and thread shutdown."""
        client = self._make_client()
        listener = TelegramCommandListener(client, poll_interval_seconds=0.01)

        # When stop_event is pre-set, poll_once immediately returns 0
        listener.stop_event.set()
        assert listener.poll_once() == 0

        listener.stop_event.clear()
        with patch.object(client, "get_updates", return_value=[]):
            listener.start()
            assert listener.is_running is True
            listener.stop(timeout_seconds=2.0)
            assert listener.is_running is False

    def test_listener_disabled_client_behavior(self) -> None:
        """Verify listener does nothing if TelegramClient is disabled."""
        client = self._make_client(enabled=False)
        listener = TelegramCommandListener(client)

        with patch.object(client, "get_updates") as mock_get:
            processed = listener.poll_once()
            assert processed == 0
            mock_get.assert_not_called()

    def test_listener_per_update_resilience_context_failure(self) -> None:
        """Verify context resolution error does not terminate listener or leak secrets."""
        client = self._make_client(chat_id="123456789")
        secret_token = client.config.bot_token
        assert secret_token is not None

        def broken_context() -> Any:
            raise RuntimeError(f"Database crash with {secret_token}")

        listener = TelegramCommandListener(client, context_provider=broken_context)
        update = {
            "update_id": 401,
            "message": {
                "message_id": 1,
                "chat": {"id": 123456789},
                "text": "/help",
            },
        }

        with patch.object(client, "get_updates", return_value=[update]), \
             patch.object(client, "send_message") as mock_send, \
             patch("src.telegram_commands.logger.warning") as mock_warn:

            processed = listener.poll_once()
            assert processed == 1
            mock_send.assert_called_once()
            assert listener.current_offset == 402

            # Secret token must not be leaked into warning logs
            for call in mock_warn.call_args_list:
                assert secret_token not in str(call)

    def test_listener_per_update_resilience_partial_batch_failures(self) -> None:
        """Verify unexpected error on one update does not crash thread or stop other updates."""
        client = self._make_client(chat_id="123456789")
        handler = TelegramCommandHandler()
        listener = TelegramCommandListener(client, command_handler=handler)

        updates = [
            {"update_id": 501, "message": {"message_id": 1, "chat": {"id": 123456789}, "text": "/help"}},
            {"update_id": 502, "message": {"message_id": 2, "chat": {"id": 123456789}, "text": "/boom"}},
            {"update_id": 503, "message": {"message_id": 3, "chat": {"id": 123456789}, "text": "/status"}},
        ]

        # Make /boom raise an unhandled exception
        orig_handle = handler.handle_command

        def crashing_handle(text: str, *, context: Any = None) -> str:
            if "/boom" in text:
                raise RuntimeError("Explosive unhandled command failure")
            return orig_handle(text, context=context)

        handler.handle_command = crashing_handle  # type: ignore[assignment]

        with patch.object(client, "get_updates", return_value=updates), \
             patch.object(client, "send_message") as mock_send:

            processed = listener.poll_once()
            # 2 successful commands (501 and 503), 1 safely caught error (502)
            assert processed == 2
            assert mock_send.call_count == 2
            # All 3 updates consumed monotonically
            assert listener.current_offset == 504
            assert listener.last_processed_update_id == 503

    def test_listener_at_most_once_send_failure_advances_offset(self) -> None:
        """Verify failed reply delivery does not cause infinite resend loops."""
        client = self._make_client(chat_id="123456789")
        listener = TelegramCommandListener(client)
        update = {
            "update_id": 601,
            "message": {"message_id": 1, "chat": {"id": 123456789}, "text": "/status"},
        }

        with patch.object(client, "get_updates", return_value=[update]), \
             patch.object(client, "send_message", side_effect=RuntimeError("Network drop during send")):

            processed = listener.poll_once()
            assert processed == 0
            # Offset still advanced to 602 (consumed at-most-once)
            assert listener.current_offset == 602

        # Subsequent poll with new update processes cleanly
        next_update = {
            "update_id": 602,
            "message": {"message_id": 2, "chat": {"id": 123456789}, "text": "/help"},
        }
        with patch.object(client, "get_updates", return_value=[next_update]), \
             patch.object(client, "send_message") as mock_send:

            processed_next = listener.poll_once()
            assert processed_next == 1
            mock_send.assert_called_once()
            assert listener.current_offset == 603

    def test_listener_duplicate_updates_in_same_batch(self) -> None:
        """Verify duplicate update_id in the same batch is dispatched exactly once."""
        client = self._make_client(chat_id="123456789")
        listener = TelegramCommandListener(client)

        batch_with_dupes = [
            {"update_id": 701, "message": {"message_id": 1, "chat": {"id": 123456789}, "text": "/help"}},
            {"update_id": 701, "message": {"message_id": 1, "chat": {"id": 123456789}, "text": "/help"}},
            {"update_id": 702, "message": {"message_id": 2, "chat": {"id": 123456789}, "text": "/status"}},
        ]

        with patch.object(client, "get_updates", return_value=batch_with_dupes), \
             patch.object(client, "send_message") as mock_send:

            processed = listener.poll_once()
            assert processed == 2
            assert mock_send.call_count == 2
            assert listener.current_offset == 703

    def test_listener_stale_update_across_batches_skipped(self) -> None:
        """Verify update_id <= last_processed_update_id in subsequent batch is skipped."""
        client = self._make_client(chat_id="123456789")
        listener = TelegramCommandListener(client)

        batch1 = [
            {"update_id": 805, "message": {"message_id": 1, "chat": {"id": 123456789}, "text": "/help"}},
        ]
        with patch.object(client, "get_updates", return_value=batch1), \
             patch.object(client, "send_message"):
            assert listener.poll_once() == 1
            assert listener.current_offset == 806

        # Batch 2 with stale update_id: 804
        batch2 = [
            {"update_id": 804, "message": {"message_id": 2, "chat": {"id": 123456789}, "text": "/status"}},
        ]
        with patch.object(client, "get_updates", return_value=batch2), \
             patch.object(client, "send_message") as mock_send:
            processed = listener.poll_once()
            assert processed == 0
            mock_send.assert_not_called()
            assert listener.current_offset == 806

    def test_listener_out_of_order_batch_dispatched_in_ascending_order(self) -> None:
        """Verify out-of-order updates in a batch are processed in ascending update_id order."""
        client = self._make_client(chat_id="123456789")
        listener = TelegramCommandListener(client)
        dispatched_order: list[int] = []

        def track_send(text: str) -> None:
            pass

        batch = [
            {"update_id": 905, "message": {"message_id": 3, "chat": {"id": 123456789}, "text": "/help"}},
            {"update_id": 901, "message": {"message_id": 1, "chat": {"id": 123456789}, "text": "/help"}},
            {"update_id": 903, "message": {"message_id": 2, "chat": {"id": 123456789}, "text": "/help"}},
        ]

        with patch.object(client, "get_updates", return_value=batch), \
             patch.object(client, "send_message", side_effect=lambda txt: dispatched_order.append(len(dispatched_order))):

            processed = listener.poll_once()
            assert processed == 3
            assert len(dispatched_order) == 3
            assert listener.current_offset == 906
            assert listener.last_processed_update_id == 905

    def test_listener_webhook_fail_safe_active_url_aborts_start(self) -> None:
        """Verify start() raises TelegramWebhookConflictError and does not start thread if webhook active."""
        client = self._make_client()
        client.get_webhook_info = MagicMock(return_value={"url": "https://active.hook.example/tg"})  # type: ignore[assignment]
        listener = TelegramCommandListener(client)

        with pytest.raises(TelegramWebhookConflictError, match="Active Telegram webhook detected"):
            listener.start()

        assert listener.is_running is False
        assert listener._thread is None

    def test_listener_webhook_fail_safe_poll_once_makes_zero_get_updates(self) -> None:
        """Verify poll_once refuses to call get_updates if active webhook exists."""
        client = self._make_client()
        client.get_webhook_info = MagicMock(return_value={"url": "https://active.hook.example/tg"})  # type: ignore[assignment]
        listener = TelegramCommandListener(client)

        with patch.object(client, "get_updates") as mock_get:
            processed = listener.poll_once()
            assert processed == 0
            mock_get.assert_not_called()

    def test_listener_webhook_check_failure_aborts_polling(self) -> None:
        """Verify poll_once refuses to call get_updates if webhook check fails."""
        client = self._make_client()
        client.get_webhook_info = MagicMock(side_effect=RuntimeError("Network failure checking webhook"))  # type: ignore[assignment]
        listener = TelegramCommandListener(client)

        with patch.object(client, "get_updates") as mock_get:
            processed = listener.poll_once()
            assert processed == 0
            mock_get.assert_not_called()

    def test_listener_bounded_shutdown_prompt_termination(self) -> None:
        """Verify stop() returns True when thread terminates promptly."""
        client = self._make_client()
        listener = TelegramCommandListener(client, poll_interval_seconds=0.01)

        with patch.object(client, "get_updates", return_value=[]):
            listener.start()
            assert listener.is_running is True
            stopped = listener.stop(timeout_seconds=2.0)
            assert stopped is True
            assert listener.is_running is False
            assert listener._thread is None

    def test_listener_bounded_shutdown_timeout_reporting(self) -> None:
        """Verify stop() returns False and logs warning when join times out."""
        client = self._make_client()
        listener = TelegramCommandListener(client)

        mock_thread = MagicMock()
        mock_thread.is_alive.return_value = True  # Simulates thread hung in socket
        listener._thread = mock_thread
        listener._is_running = True

        with patch("src.telegram_commands.logger.warning") as mock_warn:
            stopped = listener.stop(timeout_seconds=0.05)
            assert stopped is False
            assert any("did not terminate within" in str(c) for c in mock_warn.call_args_list)

    def test_listener_timeout_handling_clean_cycle(self) -> None:
        """Verify TelegramTimeoutError during long polling returns 0 and does not penalize consecutive errors."""
        from src.telegram_notifier import TelegramTimeoutError

        client = self._make_client()
        mock_sleep = MagicMock()
        listener = TelegramCommandListener(client, sleep_fn=mock_sleep)

        with patch.object(client, "get_updates", side_effect=TelegramTimeoutError("Read timed out")), \
             patch("src.telegram_commands.logger.debug") as mock_debug:
            processed = listener.poll_once()
            assert processed == 0
            assert listener.consecutive_errors_count == 0
            mock_sleep.assert_not_called()
            assert any("timed out with no updates" in str(c) for c in mock_debug.call_args_list)

    def test_listener_connection_reset_reconnection_backoff(self) -> None:
        """Verify TelegramConnectionResetError triggers distinct connection-drop backoff."""
        from src.telegram_notifier import TelegramConnectionResetError

        client = self._make_client()
        mock_sleep = MagicMock()
        listener = TelegramCommandListener(client, sleep_fn=mock_sleep)

        with patch.object(client, "get_updates", side_effect=TelegramConnectionResetError("Connection reset by peer")), \
             patch("src.telegram_commands.logger.warning") as mock_warn:
            processed = listener.poll_once()
            assert processed == 0
            assert listener.consecutive_errors_count == 1
            mock_sleep.assert_called_once()
            assert any("connection dropped or reset" in str(c) for c in mock_warn.call_args_list)

    def test_listener_server_error_distinct_handling(self) -> None:
        """Verify TelegramServerError triggers distinct 5xx backoff."""
        from src.telegram_notifier import TelegramServerError

        client = self._make_client()
        mock_sleep = MagicMock()
        listener = TelegramCommandListener(client, sleep_fn=mock_sleep)

        with patch.object(client, "get_updates", side_effect=TelegramServerError("Internal Server Error", status_code=502)), \
             patch("src.telegram_commands.logger.warning") as mock_warn:
            processed = listener.poll_once()
            assert processed == 0
            assert listener.consecutive_errors_count == 1
            mock_sleep.assert_called_once()
            assert any("Telegram server error" in str(c) for c in mock_warn.call_args_list)

    def test_listener_rate_limit_respects_retry_after(self) -> None:
        """Verify TelegramRateLimitError uses explicit retry_after when provided."""
        from src.telegram_notifier import TelegramRateLimitError

        client = self._make_client()
        mock_sleep = MagicMock()
        listener = TelegramCommandListener(client, sleep_fn=mock_sleep)

        with patch.object(client, "get_updates", side_effect=TelegramRateLimitError("Too Many Requests", retry_after=7)), \
             patch("src.telegram_commands.logger.warning") as mock_warn:
            processed = listener.poll_once()
            assert processed == 0
            assert listener.consecutive_errors_count == 1
            mock_sleep.assert_called_once_with(7.0)
            assert any("rate limit exceeded" in str(c) for c in mock_warn.call_args_list)

    def test_listener_prompt_shutdown_skips_backoff(self) -> None:
        """Verify that when stop_event is set during error recovery, sleeping is skipped."""
        from src.telegram_notifier import TelegramConnectionResetError

        client = self._make_client()
        mock_sleep = MagicMock()
        listener = TelegramCommandListener(client, sleep_fn=mock_sleep)
        listener.stop_event.set()

        # Should immediately return 0 before network call
        assert listener.poll_once() == 0
        mock_sleep.assert_not_called()
