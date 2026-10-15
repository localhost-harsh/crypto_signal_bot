"""Unit tests for scripts/validate_live_scanner_market_data.py.

Uses mocks to verify discovery, REST fallback, buffer auto-seeding, 5m subscription,
forming/finalized candle distinction, comparison, timeout handling, and cleanup paths
WITHOUT requiring live Binance API or WebSocket network access.
"""

from __future__ import annotations

import asyncio
import functools
from typing import Any, Callable, Coroutine
from unittest.mock import AsyncMock, MagicMock, patch
import pytest

def async_test(coro_fn: Callable[..., Coroutine[Any, Any, None]]) -> Callable[..., None]:
    @functools.wraps(coro_fn)
    def wrapper(*args: Any, **kwargs: Any) -> None:
        asyncio.run(coro_fn(*args, **kwargs))
    return wrapper

import time
from scripts.validate_live_scanner_market_data import (
    EXIT_ENV_TIMEOUT,
    EXIT_LOGIC_ERROR,
    EXIT_SUCCESS,
    LiveValidationReport,
    WarmupMetrics,
    discover_one_random_symbol,
    run_live_validation,
    verify_rest_warmup_and_buffer_seeding,
)
from src.candlestick import Candle
from src.config import AppConfig
from src.market_data import MarketDataError, ValidationError
from src.market_discovery import MarketDiscoveryService
from src.unified_market_data import (
    BoundedCandleBuffer,
    MarketDataMode,
    UnifiedMarketDataConfig,
    UnifiedMarketDataProvider,
)
from src.websocket_runtime import WebSocketRuntime, WebSocketRuntimeConfig


# ==============================================================================
# Helper Factories
# ==============================================================================

def make_test_candle(
    symbol: str = "SOLUSDT",
    timeframe: str = "5m",
    open_time: int = 1700000000000,
    close_price: float = 150.0,
    is_closed: bool = True,
) -> Candle:
    """Generate minimal valid test Candle."""
    close_time = open_time + 299999
    return Candle(
        symbol=symbol,
        timeframe=timeframe,
        open_time=open_time,
        close_time=close_time,
        open_price=close_price - 1.0,
        high_price=close_price + 2.0,
        low_price=close_price - 2.0,
        close_price=close_price,
        volume=1000.0,
        is_closed=is_closed,
    )


def make_fresh_test_candles(
    count: int = 60,
    symbol: str = "SOLUSDT",
    timeframe: str = "5m",
) -> list[Candle]:
    """Generate fresh valid closed candles ending near current wall clock time."""
    now_ms = int(time.time() * 1000)
    return [
        make_test_candle(
            symbol=symbol,
            timeframe=timeframe,
            open_time=now_ms - (count - i) * 300_000,
            close_price=150.0 + i,
        )
        for i in range(count)
    ]


def create_mock_runtime_with_provider(
    mock_rest: Any,
    symbol: str = "SOLUSDT",
    timeframe: str = "5m",
    events_received: int = 12,
) -> tuple[MagicMock, UnifiedMarketDataProvider, MagicMock]:
    """Create a mock WebSocketRuntime configured with a real UnifiedMarketDataProvider."""
    buffer = BoundedCandleBuffer(max_capacity=500)
    mock_mgr = MagicMock()
    mock_mgr.state.value = "STOPPED"
    mock_mgr.stream_needs_reconciliation.return_value = False
    mock_sub_info = MagicMock()
    mock_sub_info.events_received = events_received
    mock_sub_info.state.value = "SUBSCRIBED"
    mock_sub_info.reconciliation_state.value = "SYNCHRONIZED"
    mock_mgr.get_subscription.return_value = mock_sub_info
    mock_mgr.get_stream_info.return_value = mock_sub_info

    provider_cfg = UnifiedMarketDataConfig(
        mode=MarketDataMode.WS_PRIMARY_WITH_REST_FALLBACK,
        max_buffer_capacity=500,
        auto_seed_on_fallback=True,
    )
    provider = UnifiedMarketDataProvider(
        rest_client=mock_rest,
        supervisor=None,  # Cold start: not streaming yet
        buffer=buffer,
        config=provider_cfg,
        auto_seed_on_fallback=True,
    )

    mock_runtime = MagicMock(spec=WebSocketRuntime)
    mock_runtime.config = WebSocketRuntimeConfig(
        timeframes=(timeframe,),
        symbols=(symbol,),
    )
    mock_runtime.stream_manager = mock_mgr
    mock_runtime.get_provider.return_value = provider

    async def mock_start() -> None:
        mock_mgr.state.value = "RUNNING"
        provider._supervisor = mock_mgr

    mock_runtime.start = AsyncMock(side_effect=mock_start)
    mock_runtime.stop = AsyncMock()

    return mock_runtime, provider, mock_mgr


# ==============================================================================
# 1. Discovery Tests
# ==============================================================================

def test_discover_one_random_symbol_success() -> None:
    """Requirement 1: Discover exactly one random eligible pair without hardcoded fallbacks."""
    mock_discovery = MagicMock(spec=MarketDiscoveryService)
    mock_discovery.get_random_symbols.return_value = ("AVAXUSDT",)
    mock_discovery.get_summary.return_value = {"eligible_markets": 250}

    symbol, eligible_count, dur = discover_one_random_symbol(mock_discovery)

    assert symbol == "AVAXUSDT"
    assert eligible_count == 250
    assert dur >= 0.0
    mock_discovery.get_random_symbols.assert_called_once_with(count=1, force_refresh=True)


def test_discover_one_random_symbol_empty_raises_validation_error() -> None:
    """Requirement 1: Empty discovery raises ValidationError and never reverts to BTC/ETH."""
    mock_discovery = MagicMock(spec=MarketDiscoveryService)
    mock_discovery.get_random_symbols.return_value = ()
    mock_discovery.get_summary.return_value = {"eligible_markets": 0}

    with pytest.raises(ValidationError, match="Market discovery returned 0 eligible USDT pairs"):
        discover_one_random_symbol(mock_discovery)


def test_discover_one_random_symbol_market_data_error() -> None:
    """Requirement 1: API error propagates without fallback."""
    mock_discovery = MagicMock(spec=MarketDiscoveryService)
    mock_discovery.get_random_symbols.side_effect = MarketDataError("Binance API error")

    with pytest.raises(MarketDataError, match="Binance API error"):
        discover_one_random_symbol(mock_discovery)


# ==============================================================================
# 2. REST Warm-Up & Buffer Seeding Tests
# ==============================================================================

def test_verify_rest_warmup_and_buffer_seeding_success() -> None:
    """Requirement 3: Cold buffer triggers REST fallback; auto-seeds; warm query records buffer hit."""
    fake_candles = make_fresh_test_candles(60, symbol="SOLUSDT")
    mock_rest = MagicMock()
    mock_rest.get_candles.return_value = fake_candles

    mock_sup = MagicMock()
    mock_sup.state.value = "STREAMING"
    mock_sup.stream_needs_reconciliation.return_value = False
    mock_info = MagicMock()
    mock_info.state.value = "SUBSCRIBED"
    mock_info.reconciliation_state.value = "SYNCHRONIZED"
    mock_sup.get_stream_info.return_value = mock_info

    buffer = BoundedCandleBuffer(max_capacity=500)
    provider_cfg = UnifiedMarketDataConfig(
        mode=MarketDataMode.WS_PRIMARY_WITH_REST_FALLBACK,
        max_buffer_capacity=500,
        auto_seed_on_fallback=True,
    )
    provider = UnifiedMarketDataProvider(
        rest_client=mock_rest,
        supervisor=mock_sup,
        buffer=buffer,
        config=provider_cfg,
        auto_seed_on_fallback=True,
    )

    metrics, candles = verify_rest_warmup_and_buffer_seeding(
        provider=provider,
        symbol="SOLUSDT",
        timeframe="5m",
        limit=60,
    )

    assert len(candles) == 60
    assert metrics.warmup_succeeded is True
    assert metrics.initial_buffer_size == 0
    assert metrics.first_fallbacks_count >= 1
    assert metrics.seeded_buffer_size == 60
    assert metrics.second_buffer_hits == 1
    assert metrics.second_fallbacks_count == metrics.first_fallbacks_count  # No second fallback


def test_verify_rest_warmup_seeding_failure_detected() -> None:
    """Requirement 3: Detect if auto-seeding fails to populate buffer."""
    mock_rest = MagicMock()
    mock_rest.get_candles.return_value = [make_test_candle()]

    buffer = BoundedCandleBuffer(max_capacity=500)
    provider_cfg = UnifiedMarketDataConfig(
        mode=MarketDataMode.WS_PRIMARY_WITH_REST_FALLBACK,
        max_buffer_capacity=500,
        auto_seed_on_fallback=False,  # Intentionally disabled to trigger failure
    )
    provider = UnifiedMarketDataProvider(
        rest_client=mock_rest,
        buffer=buffer,
        config=provider_cfg,
        auto_seed_on_fallback=False,
    )

    metrics, _ = verify_rest_warmup_and_buffer_seeding(
        provider=provider,
        symbol="SOLUSDT",
        timeframe="5m",
        limit=60,
    )

    assert metrics.warmup_succeeded is False
    assert "Buffer auto-seeding failed" in str(metrics.error_message)


# ==============================================================================
# 3. End-to-End Orchestrator Tests
# ==============================================================================

@async_test
async def test_run_live_validation_success_path() -> None:
    """Requirement 2, 4, 7, 8: Successful mock validation with 5m subscription, clean shutdown, exit 0."""
    mock_discovery = MagicMock(spec=MarketDiscoveryService)
    mock_discovery.get_random_symbols.return_value = ("NEARUSDT",)
    mock_discovery.get_summary.return_value = {"eligible_markets": 150}

    candles = make_fresh_test_candles(60, symbol="NEARUSDT")
    mock_rest = MagicMock()
    mock_rest.get_candles.return_value = candles

    mock_runtime, provider, mock_mgr = create_mock_runtime_with_provider(
        mock_rest, symbol="NEARUSDT", events_received=12
    )

    report = await run_live_validation(
        symbol_override="NEARUSDT",
        timeframe="5m",
        timeout_seconds=5.0,
        live_wait_seconds=0.1,
        discovery_service=mock_discovery,
        rest_client=mock_rest,
        runtime=mock_runtime,
    )

    assert report.status == "SUCCESS"
    assert report.exit_code == EXIT_SUCCESS
    assert report.symbol == "NEARUSDT"
    assert report.timeframe == "5m"
    assert report.stream_name == "nearusdt@kline_5m"
    assert report.subscription_timeframe_matches is True
    assert report.ws_connected is True
    assert report.raw_ws_events_received == 12
    assert report.forming_ws_candles_observed == 12
    assert report.finalized_ws_candles_observed == 0
    assert report.clean_shutdown is True
    assert "INSUFFICIENT_OVERLAP" in report.candle_comparison_status
    mock_runtime.stop.assert_awaited_once()


@async_test
async def test_run_live_validation_discovery_failure_exits_nonzero() -> None:
    """Requirement 8: Discovery failure returns exit code 1 or 2 without falling back."""
    mock_discovery = MagicMock(spec=MarketDiscoveryService)
    mock_discovery.get_random_symbols.side_effect = MarketDataError("Network connection reset")

    report = await run_live_validation(
        symbol_override=None,
        timeframe="5m",
        timeout_seconds=5.0,
        discovery_service=mock_discovery,
    )

    assert report.status == "FAILED"
    assert report.failure_category == "DISCOVERY_FAILURE"
    assert report.exit_code in (EXIT_LOGIC_ERROR, EXIT_ENV_TIMEOUT)


@async_test
async def test_run_live_validation_timeframe_mismatch_fails() -> None:
    """Requirement 4 & 8: Target timeframe mismatch exits nonzero."""
    with pytest.raises(ValidationError, match="Target timeframe must be '5m'"):
        await run_live_validation(timeframe="15m")


@async_test
async def test_run_live_validation_connection_timeout_exits_env_timeout() -> None:
    """Requirement 7 & 8: WebSocket connection timeout exits EXIT_ENV_TIMEOUT."""
    mock_rest = MagicMock()
    mock_rest.get_candles.return_value = make_fresh_test_candles(60, symbol="SOLUSDT")

    mock_runtime, provider, mock_mgr = create_mock_runtime_with_provider(
        mock_rest, symbol="SOLUSDT"
    )

    # Simulate start hanging forever
    async def hang_forever() -> None:
        await asyncio.sleep(100.0)
    mock_runtime.start = hang_forever

    report = await run_live_validation(
        symbol_override="SOLUSDT",
        timeframe="5m",
        timeout_seconds=0.5,
        rest_client=mock_rest,
        runtime=mock_runtime,
    )

    assert report.status == "TIMEOUT"
    assert report.exit_code == EXIT_ENV_TIMEOUT
    assert report.failure_category == "ENV_CONNECTION_TIMEOUT"
    mock_runtime.stop.assert_awaited_once()


@async_test
async def test_run_live_validation_closed_candle_comparison_match() -> None:
    """Requirement 5 & 6: Live closed candle matches REST counterpart."""
    fresh_candles = make_fresh_test_candles(60, symbol="SOLUSDT")
    closed_c = fresh_candles[-1]

    mock_rest = MagicMock()
    mock_rest.get_candles.side_effect = [
        fresh_candles,  # Cold start warm-up query
        [closed_c],     # Comparison check query
    ]

    mock_runtime, provider, mock_mgr = create_mock_runtime_with_provider(
        mock_rest, symbol="SOLUSDT", events_received=1
    )
    # When listener is added, deliver closed_c
    mock_mgr.add_listener.side_effect = lambda cb: cb(closed_c)

    report = await run_live_validation(
        symbol_override="SOLUSDT",
        timeframe="5m",
        timeout_seconds=5.0,
        live_wait_seconds=0.1,
        rest_client=mock_rest,
        runtime=mock_runtime,
    )

    assert report.status == "SUCCESS"
    assert report.finalized_ws_candles_observed == 1
    assert report.candle_comparison_status == "MATCH"
    assert report.candle_comparison_details["close_diff"] == 0.0


@async_test
async def test_run_live_validation_cleanup_failure_exits_nonzero() -> None:
    """Requirement 7 & 8: Resource cleanup failure in finally block marks report as FAILED."""
    mock_rest = MagicMock()
    mock_rest.get_candles.return_value = make_fresh_test_candles(60, symbol="SOLUSDT")
    mock_rest.close.side_effect = OSError("Socket close failed")

    mock_runtime, provider, mock_mgr = create_mock_runtime_with_provider(
        mock_rest, symbol="SOLUSDT"
    )
    mock_runtime.stop = AsyncMock(side_effect=RuntimeError("Runtime teardown hung"))

    report = await run_live_validation(
        symbol_override="SOLUSDT",
        timeframe="5m",
        timeout_seconds=5.0,
        live_wait_seconds=0.1,
        rest_client=mock_rest,
        runtime=mock_runtime,
    )

    assert report.status == "FAILED"
    assert report.exit_code == EXIT_LOGIC_ERROR
    assert report.failure_category == "RESOURCE_CLEANUP_FAILURE"
    assert report.clean_shutdown is False
    assert len(report.cleanup_errors) == 2


# ==============================================================================
# 4. Regression Tests: Buffer Seeding, Depth Matching & Connection Readiness
# ==============================================================================

def test_regression_cold_rest_warmup_seeds_buffer_and_warm_retrieval_hits_buffer() -> None:
    """Requirement 5: Prove same provider/buffer is seeded by REST warm-up and warm query hits buffer."""
    # Simulate Binance REST returning 59 closed candles (after dropping the 60th forming candle)
    fake_candles = make_fresh_test_candles(59, symbol="SOLUSDT", timeframe="5m")
    mock_rest = MagicMock()
    mock_rest.get_candles.return_value = fake_candles

    mock_sup = MagicMock()
    mock_sup.state.value = "STREAMING"
    mock_sup.stream_needs_reconciliation.return_value = False
    mock_info = MagicMock()
    mock_info.state.value = "SUBSCRIBED"
    mock_info.reconciliation_state.value = "SYNCHRONIZED"
    mock_sup.get_stream_info.return_value = mock_info

    # Explicit buffer instance shared by provider
    buffer = BoundedCandleBuffer(max_capacity=500)
    provider_cfg = UnifiedMarketDataConfig(
        mode=MarketDataMode.WS_PRIMARY_WITH_REST_FALLBACK,
        max_buffer_capacity=500,
        auto_seed_on_fallback=True,
    )
    provider = UnifiedMarketDataProvider(
        rest_client=mock_rest,
        supervisor=mock_sup,
        buffer=buffer,
        config=provider_cfg,
        auto_seed_on_fallback=True,
    )

    # 1. Cold query: buffer is empty -> must trigger REST fallback & auto-seed buffer
    assert buffer.size("SOLUSDT", "5m") == 0
    cold_candles = provider.get_candles("SOLUSDT", "5m", limit=60, closed_only=True)
    assert len(cold_candles) == 59
    assert mock_rest.get_candles.call_count == 1
    assert provider.metrics["rest_fallbacks"] == 1
    assert provider.metrics["buffer_hits"] == 0

    # Verify the EXACT same buffer instance was auto-seeded with 59 candles
    assert buffer.size("SOLUSDT", "5m") == 59
    assert provider.buffer is buffer

    # 2. Warm query: requesting seeded depth (59) -> must serve from buffer without REST call
    warm_candles = provider.get_candles("SOLUSDT", "5m", limit=len(cold_candles), closed_only=True)
    assert len(warm_candles) == 59
    assert mock_rest.get_candles.call_count == 1  # No new REST network call!
    assert provider.metrics["rest_fallbacks"] == 1  # Unchanged
    assert provider.metrics["buffer_hits"] == 1     # Incremented!


def test_regression_warm_retrieval_insufficient_depth_causes_fallback() -> None:
    """Requirement 5: Prove requesting 60 candles when only 59 exist triggers INSUFFICIENT_HISTORY."""
    fake_candles = make_fresh_test_candles(59, symbol="SOLUSDT", timeframe="5m")
    mock_rest = MagicMock()
    mock_rest.get_candles.return_value = fake_candles

    mock_sup = MagicMock()
    mock_sup.state.value = "STREAMING"
    mock_sup.stream_needs_reconciliation.return_value = False
    mock_info = MagicMock()
    mock_info.state.value = "SUBSCRIBED"
    mock_info.reconciliation_state.value = "SYNCHRONIZED"
    mock_sup.get_stream_info.return_value = mock_info

    buffer = BoundedCandleBuffer(max_capacity=500)
    provider = UnifiedMarketDataProvider(
        rest_client=mock_rest,
        supervisor=mock_sup,
        buffer=buffer,
        config=UnifiedMarketDataConfig(
            mode=MarketDataMode.WS_PRIMARY_WITH_REST_FALLBACK,
            max_buffer_capacity=500,
            auto_seed_on_fallback=True,
        ),
        auto_seed_on_fallback=True,
    )

    # Cold query seeds 59 candles
    provider.get_candles("SOLUSDT", "5m", limit=60, closed_only=True)
    assert buffer.size("SOLUSDT", "5m") == 59

    # Warm query asks for 60 candles (exceeds seeded depth 59)
    provider.get_candles("SOLUSDT", "5m", limit=60, closed_only=True)
    # Must trigger fallback because 59 < 60
    assert provider.metrics["rest_fallbacks"] == 2
    assert provider.metrics["fallback_reasons"].get("INSUFFICIENT_HISTORY") == 1
    assert provider.metrics["buffer_hits"] == 0


@async_test
async def test_regression_ws_connecting_state_waits_until_streaming() -> None:
    """Requirement 5: Prove validator polls through CONNECTING state until STREAMING before warm query."""
    mock_rest = MagicMock()
    mock_rest.get_candles.return_value = make_fresh_test_candles(59, symbol="SOLUSDT")

    mock_runtime, provider, mock_mgr = create_mock_runtime_with_provider(
        mock_rest, symbol="SOLUSDT"
    )

    # Simulate supervisor starting in CONNECTING state, then transitioning to STREAMING after delay
    mock_sup = MagicMock()
    mock_sup.state.value = "CONNECTING"
    mock_mgr.supervisor = mock_sup
    mock_mgr.state.value = "RECONNECTING"

    async def delayed_streaming() -> None:
        await asyncio.sleep(0.05)
        mock_sup.state.value = "STREAMING"
        mock_mgr.state.value = "RUNNING"
        provider._supervisor = mock_mgr

    async def mock_start() -> None:
        # Spawn transition task
        asyncio.create_task(delayed_streaming())

    mock_runtime.start = mock_start

    report = await run_live_validation(
        symbol_override="SOLUSDT",
        timeframe="5m",
        timeout_seconds=5.0,
        live_wait_seconds=0.1,
        rest_client=mock_rest,
        runtime=mock_runtime,
    )

    assert report.status == "SUCCESS"
    assert report.ws_connected is True
    assert report.warmup_metrics is not None
    assert report.warmup_metrics.warmup_succeeded is True
    assert report.warmup_metrics.second_buffer_hits == 1
    assert report.warmup_metrics.second_fallbacks_count == 1


@async_test
async def test_regression_cleanup_timeout_records_exception_type_and_nonzero_exit() -> None:
    """Requirement 2 & 5: Ensure runtime.stop() timeout records 'TimeoutError' and produces nonzero exit."""
    mock_rest = MagicMock()
    mock_rest.get_candles.return_value = make_fresh_test_candles(60, symbol="SOLUSDT")

    mock_runtime, provider, mock_mgr = create_mock_runtime_with_provider(
        mock_rest, symbol="SOLUSDT"
    )

    # Simulate runtime.stop timing out (raises TimeoutError)
    mock_runtime.stop = AsyncMock(side_effect=TimeoutError())

    report = await run_live_validation(
        symbol_override="SOLUSDT",
        timeframe="5m",
        timeout_seconds=5.0,
        live_wait_seconds=0.1,
        rest_client=mock_rest,
        runtime=mock_runtime,
    )

    assert report.status == "FAILED"
    assert report.exit_code == EXIT_LOGIC_ERROR
    assert report.clean_shutdown is False
    assert report.failure_category == "RESOURCE_CLEANUP_FAILURE"
    # Ensure TimeoutError is explicitly recorded in failure reason, NOT an empty string
    assert "TimeoutError" in (report.failure_reason or "")
    assert len(report.cleanup_errors) == 1
    assert "runtime.stop() failure: TimeoutError" in report.cleanup_errors[0]


@async_test
async def test_regression_runtime_stop_idempotent() -> None:
    """Requirement 5: Ensure WebSocketRuntime.stop() is idempotent and handles repeated stop calls."""
    mock_rest = MagicMock()
    runtime_cfg = WebSocketRuntimeConfig(
        enabled=True,
        mode=MarketDataMode.REST_ONLY,
        symbols=("SOLUSDT",),
        timeframes=("5m",),
    )
    runtime = WebSocketRuntime(
        rest_client=mock_rest,
        config=runtime_cfg,
        symbols=("SOLUSDT",),
        timeframe="5m",
    )

    await runtime.start()
    assert runtime._state == "REST_ONLY_ACTIVE"

    # First stop
    await runtime.stop()
    assert runtime._state == "STOPPED"

    # Second stop (idempotency check)
    await runtime.stop()
    assert runtime._state == "STOPPED"


@async_test
async def test_regression_live_validation_runtime_init_configures_fast_close_timeout() -> None:
    """Requirement 4: Ensure unmanaged runtime setup injects ws_client with 2.0s close timeout."""
    mock_rest = MagicMock()
    mock_rest.get_candles.return_value = make_fresh_test_candles(60, symbol="SOLUSDT")

    created_runtimes: list[WebSocketRuntime] = []
    original_init = WebSocketRuntime.__init__

    def intercept_init(self: Any, *args: Any, **kwargs: Any) -> None:
        original_init(self, *args, **kwargs)
        created_runtimes.append(self)

    with patch.object(WebSocketRuntime, "__init__", intercept_init):
        with patch.object(WebSocketRuntime, "start", AsyncMock()):
            with patch.object(WebSocketRuntime, "stop", AsyncMock()):
                report = await run_live_validation(
                    symbol_override="SOLUSDT",
                    timeframe="5m",
                    timeout_seconds=5.0,
                    live_wait_seconds=0.1,
                    rest_client=mock_rest,
                    runtime=None,  # Triggers default runtime creation
                )

    assert len(created_runtimes) == 1
    rt = created_runtimes[0]
    assert rt._ws_client is not None
    assert rt._ws_client.config.close_timeout_seconds == 2.0


@async_test
async def test_regression_forming_kline_event_dispatch_and_counting() -> None:
    """Requirement 4 & 6: Validate that forming klines (is_closed=False) increment forming count."""
    mock_rest = MagicMock()
    mock_rest.get_candles.return_value = make_fresh_test_candles(60, symbol="SOLUSDT")

    mock_runtime, provider, mock_mgr = create_mock_runtime_with_provider(
        mock_rest, symbol="SOLUSDT", events_received=0
    )

    from src.websocket_client import WebSocketKlineEvent

    forming_event = WebSocketKlineEvent(
        event_type="kline",
        event_time=1700000050000,
        symbol="SOLUSDT",
        interval="5m",
        open_time=1700000000000,
        close_time=1700000299999,
        open_price=150.0,
        high_price=152.0,
        low_price=149.0,
        close_price=151.0,
        volume=500.0,
        is_closed=False,
        first_trade_id=1,
        last_trade_id=10,
        quote_volume=75500.0,
        trade_count=10,
        taker_buy_base_volume=250.0,
        taker_buy_quote_volume=37750.0,
        stream_name="solusdt@kline_5m",
    )

    # When add_event_listener is called, dispatch 3 forming events
    def fake_add_event_listener(cb: Any) -> None:
        cb(forming_event)
        cb(forming_event)
        cb(forming_event)

    mock_mgr.add_event_listener = fake_add_event_listener

    report = await run_live_validation(
        symbol_override="SOLUSDT",
        timeframe="5m",
        timeout_seconds=5.0,
        live_wait_seconds=0.1,
        rest_client=mock_rest,
        runtime=mock_runtime,
    )

    assert report.status == "SUCCESS"
    assert report.raw_ws_events_received == 3
    assert report.forming_ws_candles_observed == 3
    assert report.finalized_ws_candles_observed == 0
    assert "3 forming updates observed" in report.candle_comparison_status


@async_test
async def test_regression_warmup_metrics_exposed_in_json_dict() -> None:
    """Requirement 5: Prove report.to_dict() includes full structured warmup_metrics."""
    mock_rest = MagicMock()
    mock_rest.get_candles.return_value = make_fresh_test_candles(60, symbol="SOLUSDT")

    mock_runtime, provider, mock_mgr = create_mock_runtime_with_provider(
        mock_rest, symbol="SOLUSDT"
    )

    report = await run_live_validation(
        symbol_override="SOLUSDT",
        timeframe="5m",
        timeout_seconds=5.0,
        live_wait_seconds=0.1,
        rest_client=mock_rest,
        runtime=mock_runtime,
    )

    d = report.to_dict()
    assert "warmup_metrics" in d
    wm = d["warmup_metrics"]
    assert wm is not None
    assert wm["warmup_succeeded"] is True
    assert wm["initial_buffer_size"] == 0
    assert wm["seeded_buffer_size"] == 60
    assert wm["first_fallbacks_count"] == 1
    assert wm["second_buffer_hits"] == 1
    assert wm["second_fallbacks_count"] == 1
    assert "transport_frames_received" in d
    assert "candles_delivered_to_provider" in d
