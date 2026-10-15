"""Unit and regression tests for scripts/validate_closed_candle_parity.py.

Uses mocks only:
- Zero Binance network access.
- Zero production scanner invocation.
- Zero Telegram access.
- Zero database or persistence usage.
"""

from __future__ import annotations

import asyncio
from decimal import Decimal
import functools
import json
import os
import time
from typing import Any, Callable, Coroutine
from unittest.mock import AsyncMock, MagicMock, patch
import pytest

from scripts.validate_closed_candle_parity import (
    EXIT_ENV_TIMEOUT,
    EXIT_FAILURE,
    EXIT_SUCCESS,
    ClosedCandleParityReport,
    candle_to_dict,
    compare_candles,
    discover_one_random_symbol,
    run_closed_candle_parity_validation,
)
from src.candlestick import Candle
from src.config import AppConfig
from src.market_data import MarketDataError, ValidationError
from src.market_discovery import MarketDiscoveryService
from src.websocket_runtime import WebSocketRuntime, WebSocketRuntimeConfig


def async_test(coro_fn: Callable[..., Coroutine[Any, Any, None]]) -> Callable[..., None]:
    @functools.wraps(coro_fn)
    def wrapper(*args: Any, **kwargs: Any) -> None:
        asyncio.run(coro_fn(*args, **kwargs))
    return wrapper


def make_test_candle(
    symbol: str = "NEARUSDT",
    timeframe: str = "1m",
    open_time: int = 1700000000000,
    open_price: float = 5.25,
    high_price: float = 5.30,
    low_price: float = 5.20,
    close_price: float = 5.28,
    volume: float = 12500.5,
    is_closed: bool = True,
) -> Candle:
    """Helper to generate a canonical test Candle."""
    close_time = open_time + 59999
    return Candle(
        symbol=symbol,
        timeframe=timeframe,
        open_time=open_time,
        close_time=close_time,
        open_price=open_price,
        high_price=high_price,
        low_price=low_price,
        close_price=close_price,
        volume=volume,
        is_closed=is_closed,
    )


def create_mock_runtime_env(
    symbol: str = "NEARUSDT",
    timeframe: str = "1m",
) -> tuple[MagicMock, MagicMock, list[Callable[[Candle], Any]], list[Callable[[Any], Any]]]:
    """Create a mock WebSocketRuntime with simulated stream manager listeners."""
    closed_listeners: list[Callable[[Candle], Any]] = []
    event_listeners: list[Callable[[Any], Any]] = []

    mock_mgr = MagicMock()
    mock_mgr.state.value = "RUNNING"
    mock_mgr.add_listener.side_effect = closed_listeners.append
    mock_mgr.add_event_listener.side_effect = event_listeners.append

    mock_sup = MagicMock()
    mock_sup.state.value = "STREAMING"
    mock_sup.total_frames_received = 5
    mock_sup.total_events_received = 10
    mock_sup.forming_candles_received = 9
    mock_mgr.supervisor = mock_sup

    mock_runtime = MagicMock(spec=WebSocketRuntime)
    mock_runtime.config = WebSocketRuntimeConfig(
        timeframes=(timeframe,),
        symbols=(symbol,),
    )
    mock_runtime.stream_manager = mock_mgr
    mock_runtime.start = AsyncMock()
    mock_runtime.stop = AsyncMock()

    return mock_runtime, mock_mgr, closed_listeners, event_listeners


# ==============================================================================
# Helper Function & Unit Tests
# ==============================================================================

def test_compare_candles_exact_parity() -> None:
    """Exact OHLCV matching returns PASS with delta 0."""
    c1 = make_test_candle(open_price=5.25, high_price=5.30, low_price=5.20, close_price=5.28, volume=100.0)
    c2 = make_test_candle(open_price=5.25, high_price=5.30, low_price=5.20, close_price=5.28, volume=100.0)

    is_parity, deltas, verdict = compare_candles(c1, c2)
    assert is_parity is True
    assert verdict == "PASS"
    assert deltas["open_delta"] == "0"
    assert deltas["high_delta"] == "0"
    assert deltas["low_delta"] == "0"
    assert deltas["close_delta"] == "0"
    assert deltas["volume_delta"] == "0"
    assert deltas["close_time_delta_ms"] == "0"


def test_compare_candles_single_field_mismatch() -> None:
    """Single differing OHLCV field returns MISMATCH."""
    c1 = make_test_candle(close_price=5.28)
    c2 = make_test_candle(close_price=5.29)

    is_parity, deltas, verdict = compare_candles(c1, c2)
    assert is_parity is False
    assert verdict == "MISMATCH"
    assert Decimal(deltas["close_delta"]) == Decimal("0.01")


def test_compare_candles_open_time_mismatch() -> None:
    """Mismatched open_time fails comparison immediately."""
    c1 = make_test_candle(open_time=1700000000000)
    c2 = make_test_candle(open_time=1700000060000)

    is_parity, deltas, verdict = compare_candles(c1, c2)
    assert is_parity is False
    assert "Open time mismatch" in verdict


def test_compare_candles_symbol_mismatch() -> None:
    """Mismatched symbol fails comparison immediately."""
    c1 = make_test_candle(symbol="NEARUSDT")
    c2 = make_test_candle(symbol="SOLUSDT")

    is_parity, deltas, verdict = compare_candles(c1, c2)
    assert is_parity is False
    assert "Symbol mismatch" in verdict


def test_discover_one_random_symbol_success() -> None:
    """Discovery selects symbol and counts eligible markets without static fallbacks."""
    mock_disc = MagicMock(spec=MarketDiscoveryService)
    mock_disc.get_random_symbols.return_value = ("RENDERUSDT",)
    mock_disc.get_summary.return_value = {"eligible_markets": 480}

    sym, count, dur = discover_one_random_symbol(mock_disc, "USDT")
    assert sym == "RENDERUSDT"
    assert count == 480
    assert dur >= 0.0


def test_discover_one_random_symbol_zero_eligible_raises() -> None:
    """Zero eligible symbols raises ValidationError without hardcoding BTC/ETH."""
    mock_disc = MagicMock(spec=MarketDiscoveryService)
    mock_disc.get_random_symbols.return_value = ()

    with pytest.raises(ValidationError, match="0 eligible USDT pairs"):
        discover_one_random_symbol(mock_disc, "USDT")


# ==============================================================================
# End-to-End Orchestrator Mocked Tests
# ==============================================================================

@async_test
async def test_run_closed_candle_parity_validation_pass() -> None:
    """End-to-end validation returns PASS when WebSocket finalized candle matches REST."""
    symbol = "INJUSDT"
    open_ts = 1700000000000
    candle_ws = make_test_candle(symbol=symbol, open_time=open_ts)
    candle_rest = make_test_candle(symbol=symbol, open_time=open_ts)

    mock_runtime, mock_mgr, closed_listeners, event_listeners = create_mock_runtime_env(symbol=symbol)
    mock_rest = MagicMock()
    mock_rest.get_candles.return_value = [candle_rest]

    # Simulate arrival of finalized candle as soon as start finishes
    async def simulate_candle_delivery() -> None:
        await asyncio.sleep(0.05)
        for l in closed_listeners:
            l(candle_ws)

    asyncio.create_task(simulate_candle_delivery())

    report = await run_closed_candle_parity_validation(
        symbol_override=symbol,
        timeframe="1m",
        timeout_seconds=5.0,
        rest_client=mock_rest,
        runtime=mock_runtime,
    )

    assert report.status == "PASS"
    assert report.exit_code == EXIT_SUCCESS
    assert report.parity_verdict == "PASS"
    assert report.ws_candle_open_time == open_ts
    assert report.rest_candle_open_time == open_ts
    assert report.deltas["close_delta"] == "0"
    assert report.clean_shutdown is True
    assert report.provenance["buffer_self_comparison_prevented"] is True


@async_test
async def test_run_closed_candle_parity_validation_mismatch() -> None:
    """End-to-end validation returns MISMATCH when an OHLCV value differs."""
    symbol = "SUIUSDT"
    open_ts = 1700000000000
    candle_ws = make_test_candle(symbol=symbol, open_time=open_ts, close_price=2.15)
    candle_rest = make_test_candle(symbol=symbol, open_time=open_ts, close_price=2.18)

    mock_runtime, mock_mgr, closed_listeners, _ = create_mock_runtime_env(symbol=symbol)
    mock_rest = MagicMock()
    mock_rest.get_candles.return_value = [candle_rest]

    async def deliver() -> None:
        await asyncio.sleep(0.05)
        for l in closed_listeners:
            l(candle_ws)

    asyncio.create_task(deliver())

    report = await run_closed_candle_parity_validation(
        symbol_override=symbol,
        timeframe="1m",
        timeout_seconds=5.0,
        rest_client=mock_rest,
        runtime=mock_runtime,
    )

    assert report.status == "MISMATCH"
    assert report.exit_code == EXIT_FAILURE
    assert report.parity_verdict == "MISMATCH"
    assert report.failure_category == "OHLCV_MISMATCH"
    assert Decimal(report.deltas["close_delta"]) == Decimal("0.03")


@async_test
async def test_run_closed_candle_parity_validation_forming_events_ignored() -> None:
    """Forming candle updates (is_closed=False) are ignored and do not count as finalized."""
    symbol = "TIAUSDT"
    mock_runtime, mock_mgr, closed_listeners, event_listeners = create_mock_runtime_env(symbol=symbol)
    mock_rest = MagicMock()

    forming_event = MagicMock()
    forming_event.symbol = symbol
    forming_event.interval = "1m"
    forming_event.is_closed = False

    # Simulate forming event arrival
    for el in event_listeners:
        el(forming_event)

    # Deliver forming candle to closed listeners to verify closed-gate filter
    forming_candle = make_test_candle(symbol=symbol, is_closed=False)
    for cl in closed_listeners:
        cl(forming_candle)

    report = await run_closed_candle_parity_validation(
        symbol_override=symbol,
        timeframe="1m",
        timeout_seconds=1.0,
        rest_client=mock_rest,
        runtime=mock_runtime,
    )

    assert report.status == "NO_FINALIZED_CANDLE"
    assert report.finalized_ws_candles_observed == 0
    assert report.forming_ws_candles_observed >= 1


@async_test
async def test_run_closed_candle_parity_validation_no_finalized_candle_timeout() -> None:
    """Timeout with 0 finalized events returns NO_FINALIZED_CANDLE."""
    symbol = "APTUSDT"
    mock_runtime, _, _, _ = create_mock_runtime_env(symbol=symbol)
    mock_rest = MagicMock()

    report = await run_closed_candle_parity_validation(
        symbol_override=symbol,
        timeframe="1m",
        timeout_seconds=0.8,
        rest_client=mock_rest,
        runtime=mock_runtime,
    )

    assert report.status == "NO_FINALIZED_CANDLE"
    assert report.exit_code == EXIT_FAILURE
    assert report.finalized_ws_candles_observed == 0


@async_test
async def test_run_closed_candle_parity_validation_rest_fetch_error() -> None:
    """REST exception during matching candle query returns REST_COMPARISON_FAILED."""
    symbol = "SEIUSDT"
    open_ts = 1700000000000
    candle_ws = make_test_candle(symbol=symbol, open_time=open_ts)

    mock_runtime, _, closed_listeners, _ = create_mock_runtime_env(symbol=symbol)
    mock_rest = MagicMock()
    mock_rest.get_candles.side_effect = MarketDataError("Binance REST 502 Bad Gateway")

    async def deliver() -> None:
        await asyncio.sleep(0.05)
        for l in closed_listeners:
            l(candle_ws)

    asyncio.create_task(deliver())

    report = await run_closed_candle_parity_validation(
        symbol_override=symbol,
        timeframe="1m",
        timeout_seconds=5.0,
        rest_client=mock_rest,
        runtime=mock_runtime,
    )

    assert report.status == "REST_COMPARISON_FAILED"
    assert report.exit_code == EXIT_FAILURE
    assert "502 Bad Gateway" in str(report.failure_reason)


@async_test
async def test_run_closed_candle_parity_validation_adjacent_candle_not_compared() -> None:
    """If REST only returns prior or next candle, exact open_time matching prevents false comparison."""
    symbol = "FETUSDT"
    ws_open_ts = 1700000060000
    candle_ws = make_test_candle(symbol=symbol, open_time=ws_open_ts)
    candle_prior = make_test_candle(symbol=symbol, open_time=ws_open_ts - 60000)

    mock_runtime, _, closed_listeners, _ = create_mock_runtime_env(symbol=symbol)
    mock_rest = MagicMock()
    mock_rest.get_candles.return_value = [candle_prior]

    async def deliver() -> None:
        await asyncio.sleep(0.05)
        for l in closed_listeners:
            l(candle_ws)

    asyncio.create_task(deliver())

    report = await run_closed_candle_parity_validation(
        symbol_override=symbol,
        timeframe="1m",
        timeout_seconds=5.0,
        rest_client=mock_rest,
        runtime=mock_runtime,
    )

    assert report.status == "REST_COMPARISON_FAILED"
    assert f"No REST candle found matching exact open_time {ws_open_ts}" in str(report.failure_reason)


@async_test
async def test_run_closed_candle_parity_validation_cleanup_failure_reported() -> None:
    """Cleanup error during stop() sets status to CLEANUP_FAILED."""
    symbol = "ARBUSDT"
    open_ts = 1700000000000
    candle_ws = make_test_candle(symbol=symbol, open_time=open_ts)
    candle_rest = make_test_candle(symbol=symbol, open_time=open_ts)

    mock_runtime, _, closed_listeners, _ = create_mock_runtime_env(symbol=symbol)
    mock_runtime.stop.side_effect = RuntimeError("Resource cleanup deadlock")

    mock_rest = MagicMock()
    mock_rest.get_candles.return_value = [candle_rest]

    async def deliver() -> None:
        await asyncio.sleep(0.05)
        for l in closed_listeners:
            l(candle_ws)

    asyncio.create_task(deliver())

    report = await run_closed_candle_parity_validation(
        symbol_override=symbol,
        timeframe="1m",
        timeout_seconds=5.0,
        rest_client=mock_rest,
        runtime=mock_runtime,
    )

    assert report.status == "CLEANUP_FAILED"
    assert report.clean_shutdown is False
    assert "Resource cleanup deadlock" in report.failure_reason


@async_test
async def test_run_closed_candle_parity_validation_json_artifact_values() -> None:
    """JSON output contains complete telemetry, provenance, and exact values."""
    symbol = "OPUSDT"
    open_ts = 1700000000000
    candle_ws = make_test_candle(symbol=symbol, open_time=open_ts)
    candle_rest = make_test_candle(symbol=symbol, open_time=open_ts)

    mock_runtime, _, closed_listeners, _ = create_mock_runtime_env(symbol=symbol)
    mock_rest = MagicMock()
    mock_rest.get_candles.return_value = [candle_rest]

    async def deliver() -> None:
        await asyncio.sleep(0.05)
        for l in closed_listeners:
            l(candle_ws)

    asyncio.create_task(deliver())

    report = await run_closed_candle_parity_validation(
        symbol_override=symbol,
        timeframe="1m",
        timeout_seconds=5.0,
        rest_client=mock_rest,
        runtime=mock_runtime,
    )

    d = report.to_dict()
    assert d["status"] == "PASS"
    assert d["symbol"] == symbol
    assert d["timeframe"] == "1m"
    assert d["ws_candle"]["open_time"] == open_ts
    assert d["rest_candle"]["open_time"] == open_ts
    assert d["deltas"]["open_delta"] == "0"
    assert d["provenance"]["independent_sources"] is True
    # Ensure serializable to JSON
    serialized = json.dumps(d)
    assert len(serialized) > 100
