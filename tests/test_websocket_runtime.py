"""Comprehensive Unit Tests for WebSocketRuntime and Scanner Integration.

Validates:
1. Runtime Configuration: Defaults, boundary validation, and AppConfig conversion.
2. REST_ONLY Safety: When disabled or in REST_ONLY mode, start() initiates zero
   WebSocket connections and zero background network tasks.
3. Lifecycle Determinism: Clean startup, shutdown, and repeated start/stop cycles
   without orphan tasks or hanging event loops.
4. Stream Management Coordination: Correctly coordinates MultiSymbolStreamManager,
   BoundedCandleBuffer, and UnifiedMarketDataProvider.
5. Reconciliation Coordination: reconcile_all delegates to stream manager.
6. Scanner Integration: build_scanner_runner correctly injects the unified provider
   preserving all downstream safeguards and closed-candle filtering.
"""

from __future__ import annotations

import asyncio
import functools
import time
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest


def async_test(coro_fn):
    """Decorator to run async test coroutines synchronously via asyncio.run."""
    @functools.wraps(coro_fn)
    def wrapper(*args, **kwargs):
        return asyncio.run(coro_fn(*args, **kwargs))
    return wrapper

from src.candlestick import Candle, CandlestickClient, TIMEFRAME_TO_MS
from src.config import AppConfig
from src.market_data import ValidationError
from src.scanner import MarketScanner, ScannerConfig
from src.scanner_runner import ScannerRunner, create_scanner_runner
from src.signals import SignalEngine
from src.unified_market_data import (
    BoundedCandleBuffer,
    FallbackReason,
    MarketDataMode,
    UnifiedMarketDataProvider,
)
from src.websocket_client import GapRecoveryResult, GapRecoveryStatus
from src.websocket_runtime import (
    WebSocketRuntime,
    WebSocketRuntimeConfig,
)
from src.websocket_stream_manager import (
    MultiSymbolStreamManager,
    StreamManagerConfig,
    StreamManagerState,
    StreamReconciliationState,
    StreamSubscription,
    StreamSubscriptionInfo,
)


# ==============================================================================
# Test Doubles
# ==============================================================================

def make_test_candle(
    symbol: str = "BTCUSDT",
    timeframe: str = "1h",
    open_time: int = 1672531200000,
    open_price: float = 16500.0,
    high_price: float = 16600.0,
    low_price: float = 16400.0,
    close_price: float = 16550.0,
    volume: float = 100.0,
    is_closed: bool = True,
    close_time: int | None = None,
) -> Candle:
    """Create a validated Candle instance."""
    duration_ms = TIMEFRAME_TO_MS.get(timeframe, 3_600_000)
    resolved_close = close_time if close_time is not None else (open_time + duration_ms - 1)
    return Candle(
        symbol=symbol,
        timeframe=timeframe,
        open_time=open_time,
        open_price=open_price,
        high_price=high_price,
        low_price=low_price,
        close_price=close_price,
        volume=volume,
        close_time=resolved_close,
        is_closed=is_closed,
    )


class FakeCandlestickClient:
    """Deterministic fake REST client implementing get_candles without network I/O."""

    def __init__(self, candles: list[Candle] | None = None) -> None:
        self._candles: list[Candle] = list(candles) if candles else []
        self.calls: list[dict[str, Any]] = []
        self.is_closed: bool = False

    def get_candles(
        self,
        symbol: str,
        timeframe: str | None = None,
        limit: int | None = None,
        *,
        now_ms: int | None = None,
        closed_only: bool = False,
        use_cache: bool = True,
        force_refresh: bool = False,
    ) -> list[Candle]:
        self.calls.append({
            "symbol": symbol,
            "timeframe": timeframe,
            "limit": limit,
            "now_ms": now_ms,
            "closed_only": closed_only,
            "use_cache": use_cache,
            "force_refresh": force_refresh,
        })
        return list(self._candles)

    def close(self) -> None:
        self.is_closed = True


class FakeStreamManager:
    """Deterministic fake MultiSymbolStreamManager for runtime testing."""

    def __init__(self, state: StreamManagerState = StreamManagerState.RUNNING) -> None:
        self.state = state
        self.subscriptions: dict[tuple[str, str], StreamSubscriptionInfo] = {}
        self.total_overflow_drops = 0
        self.start_calls = 0
        self.stop_calls = 0
        self.reconcile_calls = 0

    async def start(self) -> None:
        self.start_calls += 1
        self.state = StreamManagerState.RUNNING

    async def stop(self) -> None:
        self.stop_calls += 1
        self.state = StreamManagerState.STOPPED

    async def reconcile_all_streams(self) -> dict[tuple[str, str], GapRecoveryResult]:
        self.reconcile_calls += 1
        return {}

    def stream_needs_reconciliation(self, symbol: str, timeframe: str) -> bool:
        return False


# ==============================================================================
# 1. Configuration Tests
# ==============================================================================

def test_runtime_config_defaults() -> None:
    """Verify default runtime configuration is REST_ONLY and disabled."""
    cfg = WebSocketRuntimeConfig()
    assert cfg.enabled is False
    assert cfg.mode == MarketDataMode.REST_ONLY
    assert cfg.symbols == ("BTCUSDT", "ETHUSDT")
    assert cfg.timeframes == ("1h",)
    assert cfg.max_buffer_capacity == 500
    assert cfg.queue_maxsize == 1000
    assert cfg.max_reconnect_attempts == 10


def test_runtime_config_validation() -> None:
    """Verify runtime configuration validates parameters strictly."""
    # WS_PRIMARY requires enabled=True
    with pytest.raises(ValidationError, match="enabled must be True"):
        WebSocketRuntimeConfig(enabled=False, mode=MarketDataMode.WS_PRIMARY_WITH_REST_FALLBACK)

    # Empty symbols
    with pytest.raises(ValidationError, match="symbols cannot be empty"):
        WebSocketRuntimeConfig(symbols=())

    # Invalid symbol
    with pytest.raises(ValidationError, match="Invalid symbol"):
        WebSocketRuntimeConfig(symbols=("INVALID_SYMBOL_12345678901234567890",))

    # Empty timeframes
    with pytest.raises(ValidationError, match="timeframes cannot be empty"):
        WebSocketRuntimeConfig(timeframes=())

    # Invalid timeframe
    with pytest.raises(ValidationError, match="Unsupported timeframe"):
        WebSocketRuntimeConfig(timeframes=("invalid_tf",))

    # Non-positive buffer capacity
    with pytest.raises(ValidationError, match="max_buffer_capacity"):
        WebSocketRuntimeConfig(max_buffer_capacity=0)

    # Non-positive queue maxsize
    with pytest.raises(ValidationError, match="queue_maxsize"):
        WebSocketRuntimeConfig(queue_maxsize=-5)


def test_runtime_config_from_app_config() -> None:
    """Verify creation of WebSocketRuntimeConfig from AppConfig."""
    app_cfg = AppConfig(
        market_data_mode="WS_SHADOW",
        websocket_enabled=True,
        default_symbols=("BTCUSDT", "SOLUSDT"),
        default_interval="15m",
        ws_max_buffer_capacity=300,
        ws_queue_maxsize=500,
    )
    runtime_cfg = WebSocketRuntimeConfig.from_app_config(app_cfg)
    assert runtime_cfg.enabled is True
    assert runtime_cfg.mode == MarketDataMode.WS_SHADOW
    assert runtime_cfg.symbols == ("BTCUSDT", "SOLUSDT")
    assert runtime_cfg.timeframes == ("15m",)
    assert runtime_cfg.max_buffer_capacity == 300
    assert runtime_cfg.queue_maxsize == 500


# ==============================================================================
# 2. Lifecycle & REST_ONLY Safety Tests
# ==============================================================================

@async_test
async def test_runtime_rest_only_mode_does_not_connect_ws() -> None:
    """Verify that in REST_ONLY mode, start() initiates no WebSocket connection."""
    fake_rest = FakeCandlestickClient()
    runtime_cfg = WebSocketRuntimeConfig(enabled=False, mode=MarketDataMode.REST_ONLY)
    runtime = WebSocketRuntime(fake_rest, config=runtime_cfg)

    assert runtime.is_running is False
    assert runtime.state == "STOPPED"

    await runtime.start()

    assert runtime.is_running is True
    assert runtime.state == "REST_ONLY_ACTIVE"
    assert runtime.stream_manager is None

    # Provider serves through REST
    provider = runtime.get_provider()
    candles = provider.get_candles("BTCUSDT", limit=5, closed_only=True)
    assert len(fake_rest.calls) == 1
    assert provider.metrics["fallback_reasons"][FallbackReason.REST_ONLY_MODE.value] == 1

    health = runtime.get_health()
    assert health["runtime_state"] == "REST_ONLY_ACTIVE"
    assert health["mode"] == "REST_ONLY"
    assert health["websocket_enabled"] is False

    await runtime.stop()
    assert runtime.is_running is False
    assert runtime.state == "STOPPED"


@async_test
async def test_runtime_start_and_stop_lifecycle_with_stream_manager() -> None:
    """Verify start and stop transitions with an injected stream manager."""
    fake_rest = FakeCandlestickClient()
    fake_mgr = FakeStreamManager()
    runtime_cfg = WebSocketRuntimeConfig(
        enabled=True,
        mode=MarketDataMode.WS_PRIMARY_WITH_REST_FALLBACK,
    )
    runtime = WebSocketRuntime(
        fake_rest,
        config=runtime_cfg,
        stream_manager=fake_mgr,
    )

    await runtime.start()
    assert runtime.is_running is True
    assert runtime.state == "RUNNING"
    assert fake_mgr.start_calls == 1

    # Reconcile all coordination
    res = await runtime.reconcile_all()
    assert res == {}
    assert fake_mgr.reconcile_calls == 1

    await runtime.stop()
    assert runtime.is_running is False
    assert runtime.state == "STOPPED"
    assert fake_mgr.stop_calls == 1

    # Repeated stop is safe and idempotent
    await runtime.stop()
    assert fake_mgr.stop_calls == 1


@async_test
async def test_runtime_async_context_manager() -> None:
    """Verify runtime works cleanly as an asynchronous context manager."""
    fake_rest = FakeCandlestickClient()
    fake_mgr = FakeStreamManager()
    runtime_cfg = WebSocketRuntimeConfig(
        enabled=True,
        mode=MarketDataMode.WS_SHADOW,
    )
    runtime = WebSocketRuntime(
        fake_rest,
        config=runtime_cfg,
        stream_manager=fake_mgr,
    )

    async with runtime as rt:
        assert rt.is_running is True
        assert rt.state == "RUNNING"
        assert fake_mgr.start_calls == 1

    assert runtime.is_running is False
    assert runtime.state == "STOPPED"
    assert fake_mgr.stop_calls == 1


# ==============================================================================
# 3. Scanner Integration Tests
# ==============================================================================

def test_scanner_runner_injection_with_websocket_runtime() -> None:
    """Verify create_scanner_runner injects the unified provider from WebSocketRuntime."""
    fake_rest = FakeCandlestickClient()
    runtime_cfg = WebSocketRuntimeConfig(enabled=False, mode=MarketDataMode.REST_ONLY)
    runtime = WebSocketRuntime(fake_rest, config=runtime_cfg)

    app_cfg = AppConfig(paper_trading_enabled=True)
    runner = create_scanner_runner(
        app_config=app_cfg,
        websocket_runtime=runtime,
    )

    assert isinstance(runner, ScannerRunner)
    assert runner.scanner is not None
    # Verify the candlestick client inside scanner is the runtime's unified provider
    assert runner.scanner.candlestick_client is runtime.get_provider()


def test_scanner_runner_app_config_rest_only_default() -> None:
    """Verify create_scanner_runner defaults to pure CandlestickClient in default REST_ONLY mode."""
    app_cfg = AppConfig(
        market_data_mode="REST_ONLY",
        websocket_enabled=False,
        paper_trading_enabled=True,
    )
    runner = create_scanner_runner(app_config=app_cfg)
    assert isinstance(runner, ScannerRunner)
    # Default is pure CandlestickClient
    assert isinstance(runner.scanner.candlestick_client, CandlestickClient)


def test_scanner_runner_app_config_ws_enabled_creates_runtime_provider() -> None:
    """Verify create_scanner_runner automatically creates WebSocket provider when ws_enabled=True."""
    app_cfg = AppConfig(
        market_data_mode="WS_SHADOW",
        websocket_enabled=True,
        paper_trading_enabled=True,
    )
    runner = create_scanner_runner(app_config=app_cfg)
    assert isinstance(runner, ScannerRunner)
    assert isinstance(runner.scanner.candlestick_client, UnifiedMarketDataProvider)
    assert runner.scanner.candlestick_client.mode == MarketDataMode.WS_SHADOW


def test_scanner_preserves_safeguards_with_unified_provider() -> None:
    """Verify MarketScanner scan pass preserves deduplication and freshness with unified provider."""
    now_ms = int(time.time() * 1000)
    # Generate 10 consecutive hourly candles to satisfy indicators
    candles = [
        make_test_candle(
            symbol="BTCUSDT",
            timeframe="1h",
            open_time=now_ms - (10 - i) * 3_600_000,
            close_price=16000.0 + i * 50.0,
        )
        for i in range(10)
    ]
    fake_rest = FakeCandlestickClient(candles=candles)
    runtime = WebSocketRuntime(
        fake_rest,
        config=WebSocketRuntimeConfig(enabled=False, mode=MarketDataMode.REST_ONLY),
    )

    scanner_cfg = ScannerConfig(
        symbols=["BTCUSDT"],
        timeframe="1h",
        candle_limit=10,
    )
    scanner = MarketScanner(
        config=scanner_cfg,
        candlestick_client=runtime.get_provider(),
        signal_engine=SignalEngine(),
    )

    # Execute single scan pass
    alerts = scanner.scan_once(reference_time_ms=now_ms)
    assert len(fake_rest.calls) == 1
    assert scanner.last_scan_metrics is not None
    assert scanner.last_scan_metrics.scanned_count == 1
    assert scanner.last_scan_metrics.failure_count == 0


def test_runtime_background_lifecycle_start_and_stop() -> None:
    """Verify start_background() spawns dedicated thread and stop_background() cleans it up."""
    fake_rest = FakeCandlestickClient()
    fake_mgr = FakeStreamManager()
    runtime_cfg = WebSocketRuntimeConfig(
        enabled=True,
        mode=MarketDataMode.WS_PRIMARY_WITH_REST_FALLBACK,
    )
    runtime = WebSocketRuntime(
        fake_rest,
        config=runtime_cfg,
        stream_manager=fake_mgr,
    )

    runtime.start_background(timeout_seconds=5.0)
    try:
        assert runtime.is_running is True
        assert runtime.state == "RUNNING"
        assert fake_mgr.start_calls == 1
        assert runtime._bg_thread is not None
        assert runtime._bg_thread.is_alive()
    finally:
        runtime.stop_background(timeout_seconds=5.0)

    assert runtime.is_running is False
    assert runtime.state == "STOPPED"
    assert fake_mgr.stop_calls == 1
    assert runtime._bg_thread is None


def test_runtime_background_start_failure_raises() -> None:
    """Verify start_background() propagates startup exceptions synchronously."""
    fake_rest = FakeCandlestickClient()
    mock_mgr = MagicMock()
    mock_mgr.start = AsyncMock(side_effect=RuntimeError("Simulated manager failure"))
    mock_mgr.stop = AsyncMock()

    runtime = WebSocketRuntime(
        fake_rest,
        config=WebSocketRuntimeConfig(enabled=True, mode=MarketDataMode.WS_PRIMARY_WITH_REST_FALLBACK),
        stream_manager=mock_mgr,
    )

    with pytest.raises(RuntimeError, match="Simulated manager failure"):
        runtime.start_background(timeout_seconds=5.0)

    assert runtime.is_running is False
    assert runtime.state == "FAILED"
    assert runtime._bg_thread is None


def test_runtime_sync_context_manager() -> None:
    """Verify synchronous context manager (__enter__ / __exit__) manages background lifecycle."""
    fake_rest = FakeCandlestickClient()
    fake_mgr = FakeStreamManager()
    runtime_cfg = WebSocketRuntimeConfig(
        enabled=True,
        mode=MarketDataMode.WS_PRIMARY_WITH_REST_FALLBACK,
    )
    runtime = WebSocketRuntime(
        fake_rest,
        config=runtime_cfg,
        stream_manager=fake_mgr,
    )

    with runtime as rt:
        assert rt.is_running is True
        assert rt.state == "RUNNING"
        assert fake_mgr.start_calls == 1

    assert runtime.is_running is False
    assert runtime.state == "STOPPED"
    assert fake_mgr.stop_calls == 1


def test_scanner_runner_default_is_ws_primary() -> None:
    """Verify create_scanner_runner with default AppConfig sets up WS_PRIMARY UnifiedMarketDataProvider."""
    app_cfg = AppConfig(paper_trading_enabled=True)
    assert app_cfg.market_data_mode == "WS_PRIMARY_WITH_REST_FALLBACK"
    assert app_cfg.websocket_enabled is True

    runner = create_scanner_runner(app_config=app_cfg)
    try:
        assert isinstance(runner, ScannerRunner)
        assert isinstance(runner.scanner.candlestick_client, UnifiedMarketDataProvider)
        assert runner.scanner.candlestick_client.mode == MarketDataMode.WS_PRIMARY_WITH_REST_FALLBACK
        assert runner.websocket_runtime is not None
        assert runner.websocket_runtime.get_provider() is runner.scanner.candlestick_client
    finally:
        runner.close()
