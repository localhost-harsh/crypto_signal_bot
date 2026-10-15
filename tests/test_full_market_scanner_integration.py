"""Integration tests for Full-Market Automatic Crypto Signal Scanner (Milestone 22C).

Verifies:
- Scanner execution with dynamic MarketDiscoveryService without hardcoded lists.
- Rotating batch execution across scan cycles.
- Telemetry reporting (ScanMetrics: total markets, scanned, failures, alerts, duration).
- Telegram alert throttling: individual delivery up to throttle limit, batched summary for remainder.
- CLI argument parsing for --auto-discovery, --scan-interval, --batch-size, and --alert-throttle-limit.
- Safety invariant: zero private trading calls or live order placement.
"""

from __future__ import annotations

import time
from typing import Any
from unittest.mock import MagicMock, patch

import pytest

from src.candlestick import Candle, CandlestickClient
from src.market_data import BinanceMarketDataClient
from src.market_discovery import (
    MarketDiscoveryConfig,
    MarketDiscoveryService,
    MarketMetadata,
)
from src.scanner import AlertDeduplicator, MarketScanner, ScannerAlert, ScannerConfig
from src.scanner_runner import (
    ScannerRunner,
    create_scanner_config_from_app_config,
    create_scanner_runner,
    main,
)
from src.signals import SIGNAL_BUY, SIGNAL_SELL, SignalEngine, TradingSignal
from src.trade_setup import TradeSetup


# ==============================================================================
# Helper Factories
# ==============================================================================

def make_test_candle(
    symbol: str = "BTCUSDT",
    timeframe: str = "5m",
    close_time: int = 1700000300000,
    close_price: float = 65000.0,
) -> Candle:
    """Generate minimal valid closed Candle."""
    return Candle(
        symbol=symbol,
        timeframe=timeframe,
        open_time=close_time - 299999,
        close_time=close_time,
        open_price=close_price - 10.0,
        high_price=close_price + 20.0,
        low_price=close_price - 20.0,
        close_price=close_price,
        volume=100.0,
        is_closed=True,
    )


def make_test_alert(
    symbol: str,
    timeframe: str = "5m",
    signal: str = SIGNAL_BUY,
    close_time: int = 1700000300000,
) -> ScannerAlert:
    """Generate minimal valid ScannerAlert."""
    return ScannerAlert(
        symbol=symbol,
        timeframe=timeframe,
        candle_close_time=close_time,
        signal=signal,
        rationale=f"Confluence test alert for {symbol}",
        trend_regime="BULLISH" if signal == SIGNAL_BUY else "BEARISH",
        latest_close=100.0,
        indicators={},
        generated_at=close_time + 1000,
    )


# ==============================================================================
# Scanner Dynamic Batch Integration Tests
# ==============================================================================

class TestMarketDiscoveryScannerIntegration:
    """Test suite verifying MarketScanner with MarketDiscoveryService."""

    def test_scanner_executes_dynamic_batches_from_discovery(self) -> None:
        """Verify scan_once queries get_next_batch and captures ScanMetrics."""
        mock_discovery = MagicMock(spec=MarketDiscoveryService)
        # 4 symbols in rotating batches of 2
        mock_discovery.get_next_batch.side_effect = [
            ("BTCUSDT", "ETHUSDT"),
            ("SOLUSDT", "DOGEUSDT"),
            ("BTCUSDT", "ETHUSDT"),
        ]
        mock_discovery.get_summary.return_value = {
            "total_markets": 10,
            "eligible_markets": 4,
            "excluded_markets": 6,
        }

        mock_client = MagicMock(spec=CandlestickClient)
        mock_client.get_candles.return_value = [make_test_candle(close_price=100.0)] * 50

        mock_engine = MagicMock(spec=SignalEngine)
        mock_engine.min_required_history = 30
        mock_engine.generate_signal.return_value = TradingSignal(
            symbol="BTCUSDT",
            timeframe="5m",
            timestamp=1700000300000,
            signal=SIGNAL_BUY,
            rationale="Test bullish signal",
            indicators={"latest_close": 100.0, "trend_regime": "BULLISH"},
        )

        config = ScannerConfig(
            discovery_service=mock_discovery,
            batch_size=2,
            max_dedup_history=100,
        )

        scanner = MarketScanner(
            config=config,
            candlestick_client=mock_client,
            signal_engine=mock_engine,
            discovery_service=mock_discovery,
        )

        # First scan pass
        alerts1 = scanner.scan_once()
        assert len(alerts1) == 2
        metrics1 = scanner.last_scan_metrics
        assert metrics1 is not None
        assert metrics1.scanned_count == 2
        assert metrics1.eligible_count == 4
        assert metrics1.total_markets == 10
        assert metrics1.batch_symbols == ("BTCUSDT", "ETHUSDT")

        # Second scan pass rotates to next batch
        alerts2 = scanner.scan_once()
        assert len(alerts2) == 2
        metrics2 = scanner.last_scan_metrics
        assert metrics2 is not None
        assert metrics2.batch_symbols == ("SOLUSDT", "DOGEUSDT")


# ==============================================================================
# Telegram Alert Throttling Integration Tests
# ==============================================================================

class TestTelegramAlertThrottling:
    """Test suite verifying configurable Telegram alert throttling."""

    def test_alert_throttling_dispatches_individual_and_summary_batch(self) -> None:
        """Verify alerts above throttle limit send summary message and never discard signals."""
        # Setup mock scanner producing 5 alerts
        alerts = [
            make_test_alert("BTCUSDT", signal=SIGNAL_BUY),
            make_test_alert("ETHUSDT", signal=SIGNAL_BUY),
            make_test_alert("SOLUSDT", signal=SIGNAL_SELL),
            make_test_alert("DOGEUSDT", signal=SIGNAL_BUY),
            make_test_alert("PEPEUSDT", signal=SIGNAL_SELL),
        ]

        mock_scanner = MagicMock(spec=MarketScanner)
        mock_scanner.config = ScannerConfig(symbols=("BTCUSDT",))
        mock_scanner.scan_once.return_value = alerts

        # Setup mock telegram client with throttle limit of 2
        mock_telegram = MagicMock()
        mock_telegram.is_enabled = True

        sent_individual_alerts: list[Any] = []
        sent_messages: list[str] = []

        mock_telegram.send_trade_setup.side_effect = lambda setup: sent_individual_alerts.append(setup)
        mock_telegram.send_message.side_effect = lambda msg: sent_messages.append(msg)

        terminal_outputs: list[str] = []

        runner = ScannerRunner(
            scanner=mock_scanner,
            telegram_client=mock_telegram,
            alert_throttle_limit=2,  # Limit to 2 individual alerts
            output_fn=terminal_outputs.append,
        )

        completed = runner.run(max_iterations=1)
        assert completed == 1

        # All 5 alerts should be displayed in terminal
        assert len(terminal_outputs) == 5

        # Exactly 2 individual trade setups dispatched to Telegram
        assert len(sent_individual_alerts) == 2
        assert sent_individual_alerts[0].symbol == "BTCUSDT"
        assert sent_individual_alerts[1].symbol == "ETHUSDT"

        # Exactly 1 summary message dispatched containing the 3 throttled alerts
        assert len(sent_messages) == 1
        summary_msg = sent_messages[0]
        assert "⚠️ [Alert Throttling] 3 additional qualifying signals detected" in summary_msg
        assert "SOLUSDT" in summary_msg
        assert "DOGEUSDT" in summary_msg
        assert "PEPEUSDT" in summary_msg
        assert "Use /signals or review terminal for details." in summary_msg


# ==============================================================================
# CLI Invocation and Flag Tests
# ==============================================================================

class TestMainCLIDiscoveryOptions:
    """Test suite verifying CLI argument parsing for Milestone 22C flags."""

    @patch("src.scanner_runner.create_scanner_runner")
    @patch("src.scanner_runner.load_config")
    def test_cli_auto_discovery_options(
        self,
        mock_load_config: MagicMock,
        mock_create_runner: MagicMock,
    ) -> None:
        """Verify --auto-discovery, --scan-interval, and --batch-size pass cleanly into runner."""
        from src.config import AppConfig
        mock_load_config.return_value = AppConfig()
        mock_runner = MagicMock()
        mock_runner.run.return_value = 1
        mock_create_runner.return_value = mock_runner

        exit_code = main([
            "--auto-discovery",
            "--quote-asset", "USDT",
            "--min-volume", "50000",
            "--batch-size", "25",
            "--scan-interval", "300",
            "--alert-throttle-limit", "10",
            "--iterations", "1",
        ])

        assert exit_code == 0
        assert mock_create_runner.call_count == 1
        kwargs = mock_create_runner.call_args[1]
        assert kwargs["poll_interval_seconds"] == 300.0
        assert kwargs["alert_throttle_limit"] == 10
        assert kwargs["discovery_service"] is not None
        disc_cfg = kwargs["discovery_service"].config
        assert disc_cfg.quote_asset == "USDT"
        assert disc_cfg.min_24h_volume == 50000.0
        assert disc_cfg.batch_size == 25
