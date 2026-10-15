"""Tests for dynamic Binance Spot market discovery, random selection, and WebSocket alignment.

Covers:
1. Dynamic discovery of eligible Binance Spot USDT pairs.
2. Random selection across the entire eligible market (not just top 50).
3. Configurable selection count (default 1).
4. Natural re-selection allowed across scan passes.
5. Discovery failure reporting and skipping passes (never reverting to BTC/ETH).
6. Explicit symbol overrides for manual testing.
7. Timeframe alignment between scanner and WebSocket subscription (5m).
8. Dynamic WebSocket subscription updating on symbol change.
9. Indicator warm-up history via REST fallback and buffer auto-seeding.
10. ScanMetrics telemetry reporting (selected symbol, eligible count, timeframe, data source).
"""

from __future__ import annotations

import logging
import random
from typing import Any
from unittest.mock import MagicMock, patch
import pytest

from src.candlestick import Candle, CandlestickClient
from src.config import AppConfig
from src.market_data import BinanceMarketDataClient, MarketDataError, ValidationError
from src.market_discovery import (
    MarketDiscoveryConfig,
    MarketDiscoveryResult,
    MarketDiscoveryService,
    MarketMetadata,
)
from src.scanner import (
    AlertDeduplicator,
    MarketScanner,
    ScanMetrics,
    ScannerAlert,
    ScannerConfig,
)
from src.scanner_runner import (
    ScannerRunner,
    create_scanner_config_from_app_config,
    create_scanner_runner,
)
from src.signals import SIGNAL_BUY, SIGNAL_HOLD, SIGNAL_SELL, SignalEngine, TradingSignal
from src.unified_market_data import (
    BoundedCandleBuffer,
    FallbackReason,
    MarketDataMode,
    UnifiedMarketDataConfig,
    UnifiedMarketDataProvider,
)
from src.websocket_client import StreamSubscription
from src.websocket_runtime import (
    WebSocketRuntime,
    WebSocketRuntimeConfig,
)
from src.websocket_stream_manager import (
    MultiSymbolStreamManager,
    StreamManagerConfig,
    SubscriptionState,
)


# ==============================================================================
# Helper Fixtures & Stubs
# ==============================================================================

def create_sample_closed_candle(
    symbol: str = "BTCUSDT",
    timeframe: str = "5m",
    open_time: int = 1_700_000_000_000,
    close_time: int = 1_700_000_299_999,
    close_price: float = 65000.0,
) -> Candle:
    return Candle(
        symbol=symbol,
        timeframe=timeframe,
        open_time=open_time,
        close_time=close_time,
        open_price=close_price - 10.0,
        high_price=close_price + 20.0,
        low_price=close_price - 20.0,
        close_price=close_price,
        volume=100.0,
        is_closed=True,
    )


def generate_candle_series(
    symbol: str,
    timeframe: str = "5m",
    count: int = 100,
    end_time_ms: int = 1_700_000_000_000,
    interval_ms: int = 300_000,
) -> list[Candle]:
    candles = []
    for i in range(count):
        close_time = end_time_ms - (count - 1 - i) * interval_ms
        open_time = close_time - interval_ms + 1
        px = 100.0 + (i * 0.5)
        candles.append(
            Candle(
                symbol=symbol,
                timeframe=timeframe,
                open_time=open_time,
                close_time=close_time,
                open_price=px - 0.2,
                high_price=px + 0.5,
                low_price=px - 0.5,
                close_price=px,
                volume=500.0,
                is_closed=True,
            )
        )
    return candles


class StubMarketDataClient:
    """Mock public Binance API client returning mock exchangeInfo and 24hr tickers."""

    def __init__(self, symbols_count: int = 100) -> None:
        self.config = AppConfig()
        self._symbols_count = symbols_count

    def get_exchange_info(self, permissions: str = "SPOT") -> dict[str, Any]:
        symbols_list = []
        # Add normal tradable USDT pairs
        for i in range(self._symbols_count):
            base = f"COIN{i:03d}"
            symbols_list.append({
                "symbol": f"{base}USDT",
                "baseAsset": base,
                "quoteAsset": "USDT",
                "status": "TRADING",
                "isSpotTradingAllowed": True,
                "filters": [{"filterType": "PRICE_FILTER", "tickSize": "0.01"}],
            })
        # Add some ineligible pairs: leveraged, stablecoin, inactive
        symbols_list.append({
            "symbol": "BTCUPUSDT",
            "baseAsset": "BTCUP",
            "quoteAsset": "USDT",
            "status": "TRADING",
            "isSpotTradingAllowed": True,
        })
        symbols_list.append({
            "symbol": "USDCUSDT",
            "baseAsset": "USDC",
            "quoteAsset": "USDT",
            "status": "TRADING",
            "isSpotTradingAllowed": True,
        })
        symbols_list.append({
            "symbol": "HALTEDUSDT",
            "baseAsset": "HALTED",
            "quoteAsset": "USDT",
            "status": "HALT",
            "isSpotTradingAllowed": True,
        })
        return {"symbols": symbols_list}

    def get_24h_ticker(self) -> list[dict[str, Any]]:
        tickers = []
        for i in range(self._symbols_count):
            base = f"COIN{i:03d}"
            tickers.append({
                "symbol": f"{base}USDT",
                "quoteVolume": str(200_000.0 + i * 10_000.0),
                "lastPrice": str(10.0 + i),
            })
        tickers.append({"symbol": "BTCUPUSDT", "quoteVolume": "500000.0", "lastPrice": "50.0"})
        tickers.append({"symbol": "USDCUSDT", "quoteVolume": "10000000.0", "lastPrice": "1.0"})
        tickers.append({"symbol": "HALTEDUSDT", "quoteVolume": "500000.0", "lastPrice": "20.0"})
        return tickers


class StubCandleClient:
    """Mock candlestick client returning synthetic candle data."""

    def __init__(self, candles_map: dict[str, list[Candle]] | None = None) -> None:
        self.candles_map = candles_map or {}
        self.calls: list[tuple[str, str, int]] = []

    def get_candles(
        self,
        symbol: str,
        timeframe: str = "5m",
        limit: int = 100,
        *,
        now_ms: int | None = None,
        closed_only: bool = True,
        use_cache: bool = True,
        force_refresh: bool = False,
    ) -> list[Candle]:
        self.calls.append((symbol, timeframe, limit))
        if symbol in self.candles_map:
            return list(self.candles_map[symbol][-limit:])
        return generate_candle_series(symbol, timeframe=timeframe, count=limit)


# ==============================================================================
# 1. Dynamic Market Discovery & Random Selection Tests
# ==============================================================================

def test_market_discovery_get_random_symbols_full_market() -> None:
    """Verify get_random_symbols selects from entire discovered market, not just top 50."""
    client = StubMarketDataClient(symbols_count=120)
    service = MarketDiscoveryService(client=client)

    eligible = service.get_eligible_symbols()
    assert len(eligible) == 120
    # Confirm leveraged, stablecoin, halted were filtered out
    assert "BTCUPUSDT" not in eligible
    assert "USDCUSDT" not in eligible
    assert "HALTEDUSDT" not in eligible

    # Select 1 coin by default
    selected = service.get_random_symbols(count=1)
    assert len(selected) == 1
    assert selected[0] in eligible

    # Run 200 random selections and confirm broad distribution across ranks
    rng = random.Random(42)
    selected_set: set[str] = set()
    for _ in range(200):
        sym = service.get_random_symbols(count=1, rng=rng)[0]
        selected_set.add(sym)

    # In 200 picks across 120 coins, we should select coins beyond the top 50
    high_index_coins = [s for s in selected_set if int(s.replace("COIN", "").replace("USDT", "")) >= 50]
    assert len(high_index_coins) > 20, "Random selection must draw from the full eligible market, not only top 50!"


def test_market_discovery_get_random_symbols_count_config() -> None:
    """Verify selection count is configurable and samples without replacement within a pass."""
    client = StubMarketDataClient(symbols_count=30)
    service = MarketDiscoveryService(client=client)

    selected_3 = service.get_random_symbols(count=3)
    assert len(selected_3) == 3
    assert len(set(selected_3)) == 3  # All distinct within this single pass

    # Count exceeding total available returns all available
    selected_excess = service.get_random_symbols(count=100)
    assert len(selected_excess) == 30


def test_market_discovery_get_random_symbols_validation() -> None:
    """Verify invalid count types or non-positive integers raise ValidationError."""
    client = StubMarketDataClient(symbols_count=10)
    service = MarketDiscoveryService(client=client)

    with pytest.raises(ValidationError, match="selection count must be a positive integer"):
        service.get_random_symbols(count=0)

    with pytest.raises(ValidationError, match="selection count must be a positive integer"):
        service.get_random_symbols(count=-5)

    with pytest.raises(ValidationError, match="selection count must be a positive integer"):
        service.get_random_symbols(count=True)  # type: ignore[arg-type]


def test_market_discovery_natural_reselection_allowed() -> None:
    """Verify the same coin can be selected again naturally in subsequent passes."""
    client = StubMarketDataClient(symbols_count=2)  # COIN000USDT and COIN001USDT
    service = MarketDiscoveryService(client=client)

    rng = random.Random(123)
    selections = [service.get_random_symbols(count=1, rng=rng)[0] for _ in range(10)]
    assert "COIN000USDT" in selections
    assert "COIN001USDT" in selections
    # Re-selection is natural
    assert selections.count("COIN000USDT") > 1 or selections.count("COIN001USDT") > 1


# ==============================================================================
# 2. Scanner Random Selection & Failure Skipping Tests
# ==============================================================================

def test_scanner_random_selection_pass_lifecycle() -> None:
    """Verify MarketScanner randomly chooses an eligible coin on each pass when selection_mode='random'."""
    disc_client = StubMarketDataClient(symbols_count=60)
    disc_service = MarketDiscoveryService(client=disc_client)
    candle_client = StubCandleClient()
    signal_engine = SignalEngine()

    config = ScannerConfig(
        symbols=("BTCUSDT", "ETHUSDT"),  # Default fallback symbols
        timeframe="5m",
        discovery_service=disc_service,
        selection_mode="random",
        selection_count=1,
    )

    scanner = MarketScanner(
        config=config,
        candlestick_client=candle_client,  # type: ignore[arg-type]
        signal_engine=signal_engine,
        discovery_service=disc_service,
    )

    # Run multiple scan passes
    scanned_symbols = []
    for _ in range(5):
        scanner.scan_once()
        metrics = scanner.last_scan_metrics
        assert metrics is not None
        assert len(metrics.batch_symbols) == 1
        assert metrics.eligible_count == 60
        assert metrics.total_markets == 63
        assert metrics.excluded_count == 3
        assert metrics.timeframe == "5m"
        scanned_symbols.append(metrics.batch_symbols[0])

    # All scanned symbols came from discovered market
    for sym in scanned_symbols:
        assert sym.startswith("COIN")
        assert sym.endswith("USDT")


def test_scanner_discovery_failure_skips_pass_never_reverts_to_btc_eth() -> None:
    """Requirement 6: If discovery fails or no eligible pairs exist, skip pass and never revert to BTC/ETH."""
    failing_service = MagicMock()
    failing_service.get_random_symbols.side_effect = MarketDataError("Binance API 500 Internal Error")
    failing_service.get_summary.return_value = {"total_markets": 0, "eligible_markets": 0, "excluded_markets": 0}

    candle_client = StubCandleClient()
    signal_engine = SignalEngine()

    config = ScannerConfig(
        symbols=("BTCUSDT", "ETHUSDT"),  # Must NEVER silently revert to these!
        timeframe="5m",
        discovery_service=failing_service,
        selection_mode="random",
        selection_count=1,
    )

    scanner = MarketScanner(
        config=config,
        candlestick_client=candle_client,  # type: ignore[arg-type]
        signal_engine=signal_engine,
        discovery_service=failing_service,
    )

    alerts = scanner.scan_once()
    assert alerts == []

    metrics = scanner.last_scan_metrics
    assert metrics is not None
    assert metrics.scanned_count == 0
    assert metrics.batch_symbols == ()
    assert metrics.discovery_error is not None
    assert "Binance API 500" in metrics.discovery_error

    # Verify candle_client was NEVER called with BTCUSDT or ETHUSDT!
    assert len(candle_client.calls) == 0, "Scanner must not call market data for BTC/ETH when discovery fails!"


def test_scanner_discovery_zero_eligible_pairs_skips_pass() -> None:
    """Verify that when 0 eligible pairs are found, scan pass is skipped without fallback to static symbols."""
    empty_service = MagicMock()
    empty_service.get_random_symbols.return_value = ()
    empty_service.get_summary.return_value = {"total_markets": 50, "eligible_markets": 0, "excluded_markets": 50}

    candle_client = StubCandleClient()
    signal_engine = SignalEngine()

    config = ScannerConfig(
        symbols=("BTCUSDT", "ETHUSDT"),
        discovery_service=empty_service,
        selection_mode="random",
    )

    scanner = MarketScanner(
        config=config,
        candlestick_client=candle_client,  # type: ignore[arg-type]
        signal_engine=signal_engine,
        discovery_service=empty_service,
    )

    alerts = scanner.scan_once()
    assert alerts == []

    metrics = scanner.last_scan_metrics
    assert metrics is not None
    assert metrics.scanned_count == 0
    assert metrics.batch_symbols == ()
    assert metrics.discovery_error is not None
    assert "No eligible trading pairs" in metrics.discovery_error
    assert len(candle_client.calls) == 0


def test_scanner_explicit_symbols_override_random_selection() -> None:
    """Requirement 7: Keep explicitly requested symbols supported for manual testing."""
    disc_client = StubMarketDataClient(symbols_count=10)
    disc_service = MarketDiscoveryService(client=disc_client)
    candle_client = StubCandleClient()
    signal_engine = SignalEngine()

    config = ScannerConfig(
        symbols=("BTCUSDT", "ETHUSDT"),
        discovery_service=disc_service,
        selection_mode="random",
    )

    scanner = MarketScanner(
        config=config,
        candlestick_client=candle_client,  # type: ignore[arg-type]
        signal_engine=signal_engine,
        discovery_service=disc_service,
    )

    # Calling scan_once with explicit symbols must evaluate those specific symbols
    scanner.scan_once(symbols=["SOLUSDT", "ADAUSDT"])
    metrics = scanner.last_scan_metrics
    assert metrics is not None
    assert metrics.batch_symbols == ("SOLUSDT", "ADAUSDT")
    assert [c[0] for c in candle_client.calls] == ["SOLUSDT", "ADAUSDT"]


# ==============================================================================
# 3. Timeframe Alignment Tests (Fix 1h vs 5m)
# ==============================================================================

def test_timeframe_alignment_between_scanner_and_websocket_runtime() -> None:
    """Requirement 10: Verify WebSocket subscription uses configured scanner timeframe (5m), not default 1h."""
    app_cfg = AppConfig(
        default_interval="1h",  # App default remains 1h
        websocket_enabled=True,
        market_data_mode="WS_PRIMARY_WITH_REST_FALLBACK",
    )

    # Scanner configured for 5m
    scanner_cfg = ScannerConfig(
        symbols=("BTCUSDT", "ETHUSDT"),
        timeframe="5m",
    )

    runner = create_scanner_runner(
        config=scanner_cfg,
        app_config=app_cfg,
    )

    try:
        ws_runtime = runner.websocket_runtime
        assert ws_runtime is not None
        # Must match scanner timeframe ("5m"), not AppConfig.default_interval ("1h")!
        assert ws_runtime.config.timeframes == ("5m",)
    finally:
        runner.close()


def test_timeframe_alignment_custom_timeframe() -> None:
    """Verify arbitrary valid timeframes like 15m or 1h align properly."""
    app_cfg = AppConfig(
        default_interval="1h",
        websocket_enabled=True,
        market_data_mode="WS_PRIMARY_WITH_REST_FALLBACK",
    )

    scanner_cfg_15m = ScannerConfig(timeframe="15m")
    runner_15m = create_scanner_runner(config=scanner_cfg_15m, app_config=app_cfg)
    try:
        assert runner_15m.websocket_runtime.config.timeframes == ("15m",)
    finally:
        runner_15m.close()


# ==============================================================================
# 4. Dynamic WebSocket Subscription & Warm-Up History Tests
# ==============================================================================

def test_dynamic_websocket_subscription_and_bounded_pruning() -> None:
    """Requirement 11 & 13: Verify safe dynamic stream subscriptions and LRU pruning."""
    fake_rest = StubCandleClient()
    mgr_cfg = StreamManagerConfig(
        max_subscriptions=3,  # Strict bound
        auto_feed_buffer=True,
    )
    buffer = BoundedCandleBuffer(max_capacity=500)
    mgr = MultiSymbolStreamManager(
        initial_subscriptions=[StreamSubscription(symbol="BTCUSDT", interval="5m")],
        config=mgr_cfg,
        candle_buffer=buffer,
        rest_client=fake_rest,  # type: ignore[arg-type]
    )

    runtime_cfg = WebSocketRuntimeConfig(
        enabled=True,
        mode=MarketDataMode.WS_PRIMARY_WITH_REST_FALLBACK,
        symbols=("BTCUSDT",),
        timeframes=("5m",),
    )
    runtime = WebSocketRuntime(
        rest_client=fake_rest,  # type: ignore[arg-type]
        config=runtime_cfg,
        stream_manager=mgr,
        candle_buffer=buffer,
    )

    # Initial subscription: BTCUSDT
    assert mgr.subscription_count == 1
    assert ("BTCUSDT", "5m") in mgr._subscriptions

    # Add second subscription dynamically
    res = runtime.ensure_subscribed("ETHUSDT", "5m")
    assert res is True
    assert ("ETHUSDT", "5m") in mgr._subscriptions
    assert mgr.subscription_count == 2

    # Add third subscription
    res = runtime.ensure_subscribed("SOLUSDT", "5m")
    assert res is True
    assert ("SOLUSDT", "5m") in mgr._subscriptions
    assert mgr.subscription_count == 3

    # Adding a 4th subscription should prune the oldest (BTCUSDT) to stay <= max_subscriptions (3)
    res = runtime.ensure_subscribed("AVAXUSDT", "5m")
    assert res is True
    assert ("AVAXUSDT", "5m") in mgr._subscriptions
    assert mgr.subscription_count <= 3


def test_warmup_history_via_rest_fallback_and_buffer_auto_seeding() -> None:
    """Requirement 11: Verify newly selected symbols retrieve warm-up history via REST and auto-seed buffer."""
    fake_rest = StubCandleClient()
    buffer = BoundedCandleBuffer(max_capacity=500)
    provider_cfg = UnifiedMarketDataConfig(
        mode=MarketDataMode.WS_PRIMARY_WITH_REST_FALLBACK,
        min_required_candles=60,
        auto_seed_on_fallback=True,
    )

    provider = UnifiedMarketDataProvider(
        rest_client=fake_rest,  # type: ignore[arg-type]
        buffer=buffer,
        config=provider_cfg,
        auto_seed_on_fallback=True,
    )

    # Buffer for NEWCOINUSDT is initially empty
    assert buffer.size("NEWCOINUSDT", "5m") == 0

    # Query 100 candles: triggers REST fallback (Gate 5 INSUFFICIENT_HISTORY / BUFFER_EMPTY)
    candles = provider.get_candles("NEWCOINUSDT", "5m", limit=100, closed_only=True)
    assert len(candles) == 100
    assert provider.metrics["rest_fallbacks"] == 1

    # Buffer was auto-seeded with the 100 historical candles!
    assert buffer.size("NEWCOINUSDT", "5m") == 100


def test_scan_metrics_telemetry_reporting() -> None:
    """Requirement 12: Verify reporting of selected symbol, eligible count, timeframe, and data source."""
    disc_client = StubMarketDataClient(symbols_count=75)
    disc_service = MarketDiscoveryService(client=disc_client)

    fake_rest = StubCandleClient()
    buffer = BoundedCandleBuffer(max_capacity=500)
    provider = UnifiedMarketDataProvider(
        rest_client=fake_rest,  # type: ignore[arg-type]
        buffer=buffer,
        config=UnifiedMarketDataConfig(mode=MarketDataMode.REST_ONLY),
    )

    scanner_cfg = ScannerConfig(
        timeframe="5m",
        discovery_service=disc_service,
        selection_mode="random",
        selection_count=1,
    )

    scanner = MarketScanner(
        config=scanner_cfg,
        candlestick_client=provider,  # type: ignore[arg-type]
        signal_engine=SignalEngine(),
        discovery_service=disc_service,
    )

    scanner.scan_once()
    m = scanner.last_scan_metrics
    assert m is not None
    assert len(m.batch_symbols) == 1
    assert m.eligible_count == 75
    assert m.total_markets == 78
    assert m.excluded_count == 3
    assert m.timeframe == "5m"
    assert "REST" in m.data_source


def test_scanner_runner_pass_reporting(caplog: pytest.LogCaptureFixture) -> None:
    """Requirement 12: Verify reporting of selected symbol, eligible count, timeframe, and data source."""
    with caplog.at_level(logging.INFO):
        disc_client = StubMarketDataClient(symbols_count=50)
        disc_service = MarketDiscoveryService(client=disc_client)
        candle_client = StubCandleClient()

        scanner_cfg = ScannerConfig(
            timeframe="5m",
            discovery_service=disc_service,
            selection_mode="random",
            selection_count=1,
        )

        scanner = MarketScanner(
            config=scanner_cfg,
            candlestick_client=candle_client,  # type: ignore[arg-type]
            signal_engine=SignalEngine(),
            discovery_service=disc_service,
        )

        runner = ScannerRunner(
            scanner=scanner,
            sleep_fn=lambda _: None,
        )

        completed = runner.run(max_iterations=1)
        assert completed == 1

        # Check telemetry metrics
        metrics = scanner.last_scan_metrics
        assert metrics is not None
        assert len(metrics.batch_symbols) == 1
        assert metrics.eligible_count == 50
        assert metrics.timeframe == "5m"
        assert "REST" in metrics.data_source or "WebSocket" in metrics.data_source
        assert metrics.discovery_error is None

        # Check logger reporting captured all required fields
        log_text = caplog.text
        assert "Selected:" in log_text
        assert "Eligible: 50" in log_text
        assert "Timeframe: 5m" in log_text
        assert "Source:" in log_text
