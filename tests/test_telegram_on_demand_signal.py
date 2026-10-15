"""Tests for On-Demand Telegram Signal Command Module.

Verifies:
- Command parsing for /signal <SYMBOL> with and without timeframe arguments.
- Symbol resolution against active exchange metadata.
- Support for 5m, 15m, 1h, and 4h timeframes.
- Closed candle enforcement and lookahead-free indicator calculation.
- Error handling for delisted, inactive, ambiguous, and unsupported coins.
- Rejection of invalid timeframes and handling of stale/insufficient market data.
- Strict isolation from live trading and paper portfolio mutation.
"""

from __future__ import annotations

import time
from typing import Sequence
from unittest.mock import MagicMock

import pytest

from src.candlestick import Candle, CandlestickClient
from src.market_data import BinanceMarketDataClient, MarketDataError, StaleDataError
from src.market_discovery import MarketDiscoveryConfig, MarketDiscoveryService, MarketMetadata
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
    TelegramCommandListener,
)


# ==============================================================================
# Candle Helpers
# ==============================================================================

def make_test_candles(
    count: int = 60,
    *,
    symbol: str = "BTCUSDT",
    timeframe: str = "5m",
    base_price: float = 65000.0,
    interval_ms: int = 300_000,
    trend: float = 1.0,
) -> list[Candle]:
    """Generate chronological sequence of validated closed test candles."""
    now_ms = int(time.time() * 1000)
    start_ms = now_ms - (count * interval_ms)
    candles = []
    current_price = base_price

    for i in range(count):
        open_t = start_ms + (i * interval_ms)
        close_t = open_t + interval_ms - 1
        current_price += trend * 10.0
        c = Candle(
            symbol=symbol,
            timeframe=timeframe,
            open_time=open_t,
            close_time=close_t,
            open_price=current_price - 5.0,
            high_price=current_price + 15.0,
            low_price=current_price - 10.0,
            close_price=current_price,
            volume=100.0,
            is_closed=True,
        )
        candles.append(c)
    return candles


# ==============================================================================
# /signal Command Tests
# ==============================================================================

class TestTelegramOnDemandSignalCommand:
    """Test suite verifying /signal Telegram command behavior."""

    @pytest.fixture
    def mock_discovery(self) -> MarketDiscoveryService:
        """Create mock MarketDiscoveryService with known active and inactive coins."""
        disc = MagicMock(spec=MarketDiscoveryService)

        def mock_resolve(coin: str) -> tuple[str | None, tuple[str, ...]]:
            cleaned = coin.strip().upper()
            if cleaned in ("BTC", "BTCUSDT"):
                return "BTCUSDT", ("BTCUSDT",)
            if cleaned in ("ETH", "ETHUSDT"):
                return "ETHUSDT", ("ETHUSDT",)
            if cleaned in ("DOGE", "DOGEUSDT"):
                return "DOGEUSDT", ("DOGEUSDT",)
            if cleaned in ("PEPE", "PEPEUSDT"):
                return "PEPEUSDT", ("PEPEUSDT",)
            if cleaned == "AMBIGUOUS":
                return None, ("AMBIGUOUSUSDT", "AMBIGUOUSFDUSD")
            if cleaned in ("INACTIVE", "INACTIVEUSDT"):
                return "INACTIVEUSDT", ("INACTIVEUSDT",)
            return None, ()

        def mock_get_meta(sym: str) -> MarketMetadata | None:
            if sym in ("BTCUSDT", "ETHUSDT", "DOGEUSDT", "PEPEUSDT"):
                return MarketMetadata(
                    symbol=sym,
                    status="TRADING",
                    base_asset=sym.replace("USDT", ""),
                    quote_asset="USDT",
                    is_spot_trading_allowed=True,
                    quote_volume_24h=500_000_000.0,
                    last_price=65000.0,
                )
            if sym == "INACTIVEUSDT":
                return MarketMetadata(
                    symbol=sym,
                    status="BREAK",
                    base_asset="INACTIVE",
                    quote_asset="USDT",
                    is_spot_trading_allowed=False,
                    quote_volume_24h=0.0,
                    last_price=1.0,
                )
            return None

        disc.resolve_symbol.side_effect = mock_resolve
        disc.get_market_metadata.side_effect = mock_get_meta
        return disc

    @pytest.fixture
    def mock_candlestick_client(self) -> CandlestickClient:
        """Create mock CandlestickClient returning valid candles."""
        client = MagicMock(spec=CandlestickClient)

        def mock_get_candles(symbol: str, timeframe: str, **kwargs: Any) -> list[Candle]:
            return make_test_candles(60, symbol=symbol, timeframe=timeframe)

        client.get_candles.side_effect = mock_get_candles
        return client

    def test_signal_command_empty_args_shows_usage(self) -> None:
        """Verify /signal without arguments returns usage guide."""
        handler = TelegramCommandHandler()
        resp = handler.handle_command("/signal")
        assert "Usage: /signal <COIN> [timeframe=5m|15m|1h|4h]" in resp
        assert "Examples:" in resp
        assert "/signal BTC" in resp

    def test_signal_command_base_asset_resolves_and_calculates(
        self,
        mock_discovery: MarketDiscoveryService,
        mock_candlestick_client: CandlestickClient,
    ) -> None:
        """Verify /signal BTC resolves to BTCUSDT and returns formatted analysis."""
        ctx = TelegramCommandContext(
            discovery_service=mock_discovery,
            candlestick_client=mock_candlestick_client,
            signal_engine=SignalEngine(timeframe_aware_freshness=True),
        )
        handler = TelegramCommandHandler(context=ctx)

        resp = handler.handle_command("/signal BTC")
        assert "On-Demand Signal" in resp
        assert "Symbol:             BTCUSDT" in resp
        assert "Timeframe:          5m" in resp
        assert "Signal:" in resp
        assert "Trend Regime:" in resp
        assert "Latest Close:" in resp
        assert "Candle Close (UTC):" in resp
        assert "Reason / Rationale:" in resp
        assert "Key Indicators:" in resp

    def test_signal_command_custom_timeframe_parameters(
        self,
        mock_discovery: MarketDiscoveryService,
        mock_candlestick_client: CandlestickClient,
    ) -> None:
        """Verify /signal supports timeframe=15m and positional timeframe arguments."""
        ctx = TelegramCommandContext(
            discovery_service=mock_discovery,
            candlestick_client=mock_candlestick_client,
            signal_engine=SignalEngine(timeframe_aware_freshness=True),
        )
        handler = TelegramCommandHandler(context=ctx)

        # 1. timeframe=15m
        resp1 = handler.handle_command("/signal DOGE timeframe=15m")
        assert "Symbol:             DOGEUSDT" in resp1
        assert "Timeframe:          15m" in resp1

        # 2. Positional 1h
        resp2 = handler.handle_command("/signal ETH 1h")
        assert "Symbol:             ETHUSDT" in resp2
        assert "Timeframe:          1h" in resp2

        # 3. Positional 4h with tf= prefix
        resp3 = handler.handle_command("/signal PEPE tf=4h")
        assert "Symbol:             PEPEUSDT" in resp3
        assert "Timeframe:          4h" in resp3

    def test_signal_command_unsupported_timeframe_rejected(
        self,
        mock_discovery: MarketDiscoveryService,
        mock_candlestick_client: CandlestickClient,
    ) -> None:
        """Verify unsupported timeframes return clean error message without crashing."""
        ctx = TelegramCommandContext(
            discovery_service=mock_discovery,
            candlestick_client=mock_candlestick_client,
        )
        handler = TelegramCommandHandler(context=ctx)

        resp = handler.handle_command("/signal BTC timeframe=2h")
        assert "Timeframe '2h' is not supported for on-demand signals" in resp
        assert "Supported timeframes: 5m, 15m, 1h, 4h" in resp

    def test_signal_command_unknown_coin_reported_cleanly(
        self,
        mock_discovery: MarketDiscoveryService,
        mock_candlestick_client: CandlestickClient,
    ) -> None:
        """Verify unknown coin queries report that symbol was not found in exchange metadata."""
        ctx = TelegramCommandContext(
            discovery_service=mock_discovery,
            candlestick_client=mock_candlestick_client,
        )
        handler = TelegramCommandHandler(context=ctx)

        resp = handler.handle_command("/signal UNKNOWNCOINXYZ")
        assert "Coin 'UNKNOWNCOINXYZ' was not found in exchange market metadata" in resp

    def test_signal_command_inactive_market_warns_user(
        self,
        mock_discovery: MarketDiscoveryService,
        mock_candlestick_client: CandlestickClient,
    ) -> None:
        """Verify inactive or non-trading markets warn user rather than computing false signal."""
        ctx = TelegramCommandContext(
            discovery_service=mock_discovery,
            candlestick_client=mock_candlestick_client,
        )
        handler = TelegramCommandHandler(context=ctx)

        resp = handler.handle_command("/signal INACTIVE")
        assert "Market INACTIVEUSDT is currently inactive or non-trading" in resp
        assert "status: BREAK" in resp

    def test_signal_command_ambiguous_matches_requests_clarification(
        self,
        mock_discovery: MarketDiscoveryService,
        mock_candlestick_client: CandlestickClient,
    ) -> None:
        """Verify ambiguous coin symbol queries prompt user to select exact pair without guessing."""
        ctx = TelegramCommandContext(
            discovery_service=mock_discovery,
            candlestick_client=mock_candlestick_client,
        )
        handler = TelegramCommandHandler(context=ctx)

        resp = handler.handle_command("/signal AMBIGUOUS")
        assert "Multiple trading pairs matched 'AMBIGUOUS': AMBIGUOUSUSDT, AMBIGUOUSFDUSD" in resp
        assert "Please specify the exact pair, e.g. /signal AMBIGUOUSUSDT" in resp

    def test_signal_command_insufficient_data_handled_gracefully(
        self,
        mock_discovery: MarketDiscoveryService,
    ) -> None:
        """Verify markets with insufficient data history return clean message."""
        mock_client = MagicMock(spec=CandlestickClient)
        # Return only 5 candles (minimum required is typically 50)
        mock_client.get_candles.return_value = make_test_candles(5, symbol="BTCUSDT")

        ctx = TelegramCommandContext(
            discovery_service=mock_discovery,
            candlestick_client=mock_client,
            signal_engine=SignalEngine(timeframe_aware_freshness=True),
        )
        handler = TelegramCommandHandler(context=ctx)

        resp = handler.handle_command("/signal BTC")
        assert "Insufficient historical data for BTCUSDT (5m)" in resp
        assert "A reliable signal cannot currently be calculated." in resp

    def test_signal_command_market_data_error_handled_gracefully(
        self,
        mock_discovery: MarketDiscoveryService,
    ) -> None:
        """Verify network or transport errors return clean message without leaking exceptions."""
        mock_client = MagicMock(spec=CandlestickClient)
        mock_client.get_candles.side_effect = MarketDataError("Exchange connection timeout")

        ctx = TelegramCommandContext(
            discovery_service=mock_discovery,
            candlestick_client=mock_client,
        )
        handler = TelegramCommandHandler(context=ctx)

        resp = handler.handle_command("/signal BTC")
        assert "Market data error fetching candles for BTCUSDT (5m)" in resp
        assert "A reliable signal cannot currently be calculated." in resp

    def test_signal_command_read_only_invariance(
        self,
        mock_discovery: MarketDiscoveryService,
        mock_candlestick_client: CandlestickClient,
    ) -> None:
        """Verify /signal never mutates portfolio state or places live trading orders."""
        mock_pm = MagicMock()
        ctx = TelegramCommandContext(
            discovery_service=mock_discovery,
            candlestick_client=mock_candlestick_client,
            portfolio_manager=mock_pm,
            signal_engine=SignalEngine(timeframe_aware_freshness=True),
        )
        handler = TelegramCommandHandler(context=ctx)

        resp = handler.handle_command("/signal BTC")
        assert "On-Demand Signal" in resp

        # Portfolio manager must not be mutated
        assert mock_pm.execute_buy.call_count == 0
        assert mock_pm.execute_sell.call_count == 0
