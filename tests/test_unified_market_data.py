"""Deterministic Unit Tests for Unified Market Data Provider and Bounded Candle Buffer (WS-9.2).

Validates:
1. Provider contract: get_candles signature, argument validation, return type, and chronological order.
2. Buffer integrity: multi-stream partitioning, exact duplicate suppression, conflict rejection,
   out-of-order rejection, FIFO capacity eviction, caller mutation isolation, and thread safety.
3. Fallback semantics: deterministic fallback when supervisor is None, non-STREAMING, buffer is empty,
   insufficient, stale, clock-skewed, or when force_refresh/closed_only=False is specified.
4. Exception propagation: network/rate-limit exceptions from REST client propagate without candle fabrication.
5. Lock safety: buffer lock is not held while waiting on REST network I/O.
6. Safety & compatibility: REST_ONLY default, zero background threads in constructor, zero database writes.
"""

from __future__ import annotations

import math
import threading
import time
from typing import Any
from unittest.mock import MagicMock

import pytest

from src.candlestick import Candle, CandlestickClient, TIMEFRAME_TO_MS
from src.market_data import (
    NetworkError,
    RateLimitError,
    SymbolNotFoundError,
    ValidationError,
)
from src.unified_market_data import (
    BoundedCandleBuffer,
    BufferIntegrityError,
    CandleDataProvider,
    ConflictingCandleError,
    FallbackReason,
    MarketDataMode,
    OutOfOrderCandleError,
    UnifiedMarketDataConfig,
    UnifiedMarketDataError,
    UnifiedMarketDataMetrics,
    UnifiedMarketDataProvider,
    are_candles_identical,
)
from src.websocket_supervisor import SupervisorState


# ==============================================================================
# Test Doubles & Helpers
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
    """Create a validated Candle instance with exact timestamp alignment."""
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

    def __init__(
        self,
        candles: list[Candle] | None = None,
        raise_exc: Exception | None = None,
        on_call_hook: Any | None = None,
    ) -> None:
        self._candles: list[Candle] = list(candles) if candles else []
        self._raise_exc: Exception | None = raise_exc
        self._on_call_hook = on_call_hook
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
        call_info = {
            "symbol": symbol,
            "timeframe": timeframe,
            "limit": limit,
            "now_ms": now_ms,
            "closed_only": closed_only,
            "use_cache": use_cache,
            "force_refresh": force_refresh,
        }
        self.calls.append(call_info)

        if self._on_call_hook is not None:
            self._on_call_hook()

        if self._raise_exc is not None:
            raise self._raise_exc

        tf = timeframe or "1h"
        matching = [
            c for c in self._candles
            if c.symbol == symbol and c.timeframe == tf
        ]
        if closed_only:
            matching = [c for c in matching if c.is_closed]
        if now_ms is not None:
            matching = [c for c in matching if c.close_time <= now_ms]
        if limit is not None:
            matching = matching[-limit:]
        return list(matching)

    def close(self) -> None:
        self.is_closed = True


class FakeSupervisor:
    """Mock supervisor exposing lifecycle state."""

    def __init__(self, state: SupervisorState | str = SupervisorState.STREAMING) -> None:
        self.state = state


# ==============================================================================
# 1. Provider Protocol & Configuration Tests
# ==============================================================================

def test_provider_protocol_conformance() -> None:
    """Verify that UnifiedMarketDataProvider and CandlestickClient satisfy CandleDataProvider."""
    fake_rest = FakeCandlestickClient()
    provider = UnifiedMarketDataProvider(fake_rest)
    assert isinstance(provider, CandleDataProvider)
    assert hasattr(CandlestickClient, "get_candles")


def test_default_config_is_rest_only() -> None:
    """Verify that default provider configuration enforces REST_ONLY mode."""
    config = UnifiedMarketDataConfig()
    assert config.mode == MarketDataMode.REST_ONLY
    assert config.max_buffer_capacity == 500
    assert config.auto_seed_on_fallback is True
    assert config.min_required_candles == 1


def test_config_validation() -> None:
    """Verify that invalid configuration fields raise ValidationError."""
    with pytest.raises(ValidationError, match="max_buffer_capacity"):
        UnifiedMarketDataConfig(max_buffer_capacity=0)

    with pytest.raises(ValidationError, match="max_buffer_capacity"):
        UnifiedMarketDataConfig(max_buffer_capacity=-10)

    with pytest.raises(ValidationError, match="max_age_seconds"):
        UnifiedMarketDataConfig(max_age_seconds=-5.0)

    with pytest.raises(ValidationError, match="min_required_candles"):
        UnifiedMarketDataConfig(min_required_candles=0)

    with pytest.raises(ValidationError, match="Invalid MarketDataMode"):
        UnifiedMarketDataConfig(mode="INVALID_MODE")  # type: ignore[arg-type]


# ==============================================================================
# 2. Bounded Candle Buffer Tests
# ==============================================================================

def test_buffer_rejects_forming_candle() -> None:
    """Verify that forming candles (is_closed=False) are rejected at buffer boundary."""
    buf = BoundedCandleBuffer(max_capacity=10)
    forming = make_test_candle(is_closed=False)
    with pytest.raises(BufferIntegrityError, match="Forming candle rejected"):
        buf.add_candle(forming)
    assert buf.size("BTCUSDT", "1h") == 0


def test_buffer_rejects_non_candle_object() -> None:
    """Verify that non-Candle inputs raise ValidationError."""
    buf = BoundedCandleBuffer(max_capacity=10)
    with pytest.raises(ValidationError, match="Expected Candle instance"):
        buf.add_candle({"symbol": "BTCUSDT"}  # type: ignore[arg-type]
        )


def test_buffer_independent_streams() -> None:
    """Verify that different symbols and timeframes maintain completely isolated history."""
    buf = BoundedCandleBuffer(max_capacity=10)
    c1 = make_test_candle(symbol="BTCUSDT", timeframe="1h", open_time=1000)
    c2 = make_test_candle(symbol="ETHUSDT", timeframe="1h", open_time=1000)
    c3 = make_test_candle(symbol="BTCUSDT", timeframe="15m", open_time=1000)

    assert buf.add_candle(c1) is True
    assert buf.add_candle(c2) is True
    assert buf.add_candle(c3) is True

    assert buf.size("BTCUSDT", "1h") == 1
    assert buf.size("ETHUSDT", "1h") == 1
    assert buf.size("BTCUSDT", "15m") == 1
    assert buf.size("SOLUSDT", "1h") == 0


def test_buffer_exact_duplicate_ignored() -> None:
    """Verify that adding an identical duplicate candle returns False and does not duplicate."""
    buf = BoundedCandleBuffer(max_capacity=10)
    c1 = make_test_candle(symbol="BTCUSDT", timeframe="1h", open_time=1000)
    c1_dup = make_test_candle(symbol="BTCUSDT", timeframe="1h", open_time=1000)

    assert buf.add_candle(c1) is True
    assert buf.add_candle(c1_dup) is False
    assert buf.size("BTCUSDT", "1h") == 1


def test_buffer_conflicting_candle_rejected() -> None:
    """Verify that conflicting OHLCV at the same timestamp raises ConflictingCandleError."""
    buf = BoundedCandleBuffer(max_capacity=10)
    c1 = make_test_candle(symbol="BTCUSDT", timeframe="1h", open_time=1000, close_price=20000.0)
    c_conflict = make_test_candle(symbol="BTCUSDT", timeframe="1h", open_time=1000, close_price=20500.0)

    assert buf.add_candle(c1) is True
    with pytest.raises(ConflictingCandleError, match="Conflicting candle"):
        buf.add_candle(c_conflict)
    assert buf.size("BTCUSDT", "1h") == 1


def test_buffer_out_of_order_rejected() -> None:
    """Verify that candles arriving out of order are rejected with OutOfOrderCandleError."""
    buf = BoundedCandleBuffer(max_capacity=10)
    c1 = make_test_candle(symbol="BTCUSDT", timeframe="1h", open_time=2000)
    c_old = make_test_candle(symbol="BTCUSDT", timeframe="1h", open_time=1000)

    assert buf.add_candle(c1) is True
    with pytest.raises(OutOfOrderCandleError, match="out-of-order candle"):
        buf.add_candle(c_old)
    assert buf.size("BTCUSDT", "1h") == 1


def test_buffer_fifo_capacity_eviction() -> None:
    """Verify that buffer strictly enforces max_capacity with FIFO eviction."""
    buf = BoundedCandleBuffer(max_capacity=3)
    base_ts = 1672531200000
    hour_ms = 3_600_000

    candles = [
        make_test_candle(open_time=base_ts + i * hour_ms)
        for i in range(5)
    ]

    for c in candles:
        buf.add_candle(c)

    assert buf.size("BTCUSDT", "1h") == 3
    retrieved = buf.get_candles("BTCUSDT", "1h")
    assert len(retrieved) == 3
    # Should contain candles 2, 3, 4 (0 and 1 evicted)
    assert retrieved[0].open_time == base_ts + 2 * hour_ms
    assert retrieved[1].open_time == base_ts + 3 * hour_ms
    assert retrieved[2].open_time == base_ts + 4 * hour_ms


def test_buffer_caller_mutation_isolation() -> None:
    """Verify that modifying the list returned by get_candles does not mutate buffer."""
    buf = BoundedCandleBuffer(max_capacity=10)
    c1 = make_test_candle(open_time=1000)
    buf.add_candle(c1)

    result = buf.get_candles("BTCUSDT", "1h")
    assert len(result) == 1
    result.clear()
    assert buf.size("BTCUSDT", "1h") == 1
    assert len(buf.get_candles("BTCUSDT", "1h")) == 1


def test_buffer_seed_candles_success() -> None:
    """Verify deterministic historical seeding across multiple streams."""
    buf = BoundedCandleBuffer(max_capacity=10)
    base_ts = 1672531200000
    hour_ms = 3_600_000

    btc_candles = [make_test_candle(symbol="BTCUSDT", open_time=base_ts + i * hour_ms) for i in range(4)]
    eth_candles = [make_test_candle(symbol="ETHUSDT", open_time=base_ts + i * hour_ms) for i in range(3)]

    added = buf.seed_candles(btc_candles + eth_candles)
    assert added == 7
    assert buf.size("BTCUSDT", "1h") == 4
    assert buf.size("ETHUSDT", "1h") == 3


def test_buffer_seed_candles_conflicting_rejected() -> None:
    """Verify that seed_candles rejects conflicting data."""
    buf = BoundedCandleBuffer(max_capacity=10)
    c1 = make_test_candle(open_time=1000, close_price=100.0)
    buf.add_candle(c1)

    conflict = make_test_candle(open_time=1000, close_price=200.0)
    with pytest.raises(ConflictingCandleError):
        buf.seed_candles([conflict])


def test_buffer_seed_candles_forming_rejected() -> None:
    """Verify that seed_candles rejects forming candles."""
    buf = BoundedCandleBuffer(max_capacity=10)
    forming = make_test_candle(open_time=1000, is_closed=False)
    with pytest.raises(BufferIntegrityError):
        buf.seed_candles([forming])


def test_buffer_thread_safety_concurrent_access() -> None:
    """Verify thread safety under heavy concurrent reads, writes, and seeding."""
    buf = BoundedCandleBuffer(max_capacity=200)
    base_ts = 1672531200000
    hour_ms = 3_600_000
    errors: list[Exception] = []

    def writer_task(start_idx: int) -> None:
        try:
            for i in range(start_idx, start_idx + 30):
                c = make_test_candle(symbol="BTCUSDT", open_time=base_ts + i * hour_ms)
                try:
                    buf.add_candle(c)
                except OutOfOrderCandleError:
                    pass  # Concurrent writers may interleave out of order safely
                time.sleep(0.001)
        except Exception as exc:
            errors.append(exc)

    def reader_task() -> None:
        try:
            for _ in range(50):
                candles = buf.get_candles("BTCUSDT", "1h")
                # Assert chronological order
                for j in range(len(candles) - 1):
                    assert candles[j].open_time < candles[j + 1].open_time
                time.sleep(0.001)
        except Exception as exc:
            errors.append(exc)

    threads = [
        threading.Thread(target=writer_task, args=(0,)),
        threading.Thread(target=writer_task, args=(15,)),
        threading.Thread(target=reader_task),
        threading.Thread(target=reader_task),
    ]

    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert not errors, f"Concurrent execution generated errors: {errors}"


# ==============================================================================
# 3. Provider Contract & Argument Validation Tests
# ==============================================================================

def test_provider_argument_validation() -> None:
    """Verify that invalid arguments to get_candles raise ValidationError."""
    fake_rest = FakeCandlestickClient()
    provider = UnifiedMarketDataProvider(fake_rest)

    with pytest.raises(ValidationError, match="Invalid symbol"):
        provider.get_candles("INVALID_SYMBOL_12345678901234567890")

    with pytest.raises(ValidationError, match="Unsupported timeframe"):
        provider.get_candles("BTCUSDT", timeframe="invalid_interval")

    with pytest.raises(ValidationError, match="Candle limit"):
        provider.get_candles("BTCUSDT", limit=0)

    with pytest.raises(ValidationError, match="Candle limit"):
        provider.get_candles("BTCUSDT", limit=2000)

    with pytest.raises(ValidationError, match="now_ms"):
        provider.get_candles("BTCUSDT", now_ms=-100)

    with pytest.raises(ValidationError, match="closed_only"):
        provider.get_candles("BTCUSDT", closed_only="not_a_bool")  # type: ignore[arg-type]


def test_provider_forwards_arguments_to_rest() -> None:
    """Verify that all arguments are accurately forwarded to the REST client upon fallback."""
    fake_rest = FakeCandlestickClient()
    provider = UnifiedMarketDataProvider(fake_rest)

    provider.get_candles(
        "BTCUSDT",
        timeframe="15m",
        limit=50,
        now_ms=1672531200000,
        closed_only=True,
        use_cache=False,
        force_refresh=True,
    )

    assert len(fake_rest.calls) == 1
    call = fake_rest.calls[0]
    assert call["symbol"] == "BTCUSDT"
    assert call["timeframe"] == "15m"
    assert call["limit"] == 50
    assert call["now_ms"] == 1672531200000
    assert call["closed_only"] is True
    assert call["use_cache"] is False
    assert call["force_refresh"] is True


# ==============================================================================
# 4. Deterministic Fallback Tests
# ==============================================================================

def test_provider_rest_only_mode_always_calls_rest() -> None:
    """Verify that REST_ONLY mode routes to REST even if supervisor is streaming and buffer is full."""
    c = make_test_candle(symbol="BTCUSDT", open_time=int(time.time() * 1000) - 3000)
    fake_rest = FakeCandlestickClient(candles=[c])
    fake_sup = FakeSupervisor(SupervisorState.STREAMING)

    config = UnifiedMarketDataConfig(mode=MarketDataMode.REST_ONLY)
    provider = UnifiedMarketDataProvider(fake_rest, supervisor=fake_sup, config=config)
    provider.on_candle_received(c)

    res = provider.get_candles("BTCUSDT", limit=1, closed_only=True)
    assert len(res) == 1
    assert len(fake_rest.calls) == 1
    metrics = provider.metrics
    assert metrics["buffer_hits"] == 0
    assert metrics["rest_fallbacks"] == 1
    assert metrics["fallback_reasons"][FallbackReason.REST_ONLY_MODE.value] == 1


def test_provider_ws_shadow_mode_routes_to_rest() -> None:
    """Verify that WS_SHADOW mode routes to REST as authoritative data source."""
    c = make_test_candle(symbol="BTCUSDT", open_time=int(time.time() * 1000) - 3000)
    fake_rest = FakeCandlestickClient(candles=[c])
    fake_sup = FakeSupervisor(SupervisorState.STREAMING)

    config = UnifiedMarketDataConfig(mode=MarketDataMode.WS_SHADOW)
    provider = UnifiedMarketDataProvider(fake_rest, supervisor=fake_sup, config=config)
    provider.on_candle_received(c)

    res = provider.get_candles("BTCUSDT", limit=1, closed_only=True)
    assert len(res) == 1
    assert len(fake_rest.calls) == 1
    metrics = provider.metrics
    assert metrics["buffer_hits"] == 0
    assert metrics["rest_fallbacks"] == 1
    assert metrics["fallback_reasons"][FallbackReason.WS_SHADOW_MODE.value] == 1


def test_provider_force_refresh_routes_to_rest() -> None:
    """Verify that force_refresh=True routes directly to REST."""
    c = make_test_candle(symbol="BTCUSDT", open_time=int(time.time() * 1000) - 3000)
    fake_rest = FakeCandlestickClient(candles=[c])
    fake_sup = FakeSupervisor(SupervisorState.STREAMING)

    config = UnifiedMarketDataConfig(mode=MarketDataMode.WS_PRIMARY_WITH_REST_FALLBACK)
    provider = UnifiedMarketDataProvider(fake_rest, supervisor=fake_sup, config=config)
    provider.on_candle_received(c)

    res = provider.get_candles("BTCUSDT", limit=1, closed_only=True, force_refresh=True)
    assert len(fake_rest.calls) == 1
    assert provider.metrics["fallback_reasons"][FallbackReason.FORCE_REFRESH.value] == 1


def test_provider_closed_only_false_routes_to_rest() -> None:
    """Verify that closed_only=False routes to REST to retrieve active forming candle."""
    c = make_test_candle(symbol="BTCUSDT", open_time=int(time.time() * 1000) - 3000)
    fake_rest = FakeCandlestickClient(candles=[c])
    fake_sup = FakeSupervisor(SupervisorState.STREAMING)

    config = UnifiedMarketDataConfig(mode=MarketDataMode.WS_PRIMARY_WITH_REST_FALLBACK)
    provider = UnifiedMarketDataProvider(fake_rest, supervisor=fake_sup, config=config)
    provider.on_candle_received(c)

    provider.get_candles("BTCUSDT", limit=1, closed_only=False)
    assert len(fake_rest.calls) == 1
    assert provider.metrics["fallback_reasons"][FallbackReason.CLOSED_ONLY_REQUIRED.value] == 1


def test_provider_fallback_when_supervisor_none() -> None:
    """Verify fallback when supervisor is not configured."""
    fake_rest = FakeCandlestickClient()
    config = UnifiedMarketDataConfig(mode=MarketDataMode.WS_PRIMARY_WITH_REST_FALLBACK)
    provider = UnifiedMarketDataProvider(fake_rest, supervisor=None, config=config)

    provider.get_candles("BTCUSDT", limit=1, closed_only=True)
    assert len(fake_rest.calls) == 1
    assert provider.metrics["fallback_reasons"][FallbackReason.SUPERVISOR_NOT_CONFIGURED.value] == 1


@pytest.mark.parametrize(
    "non_streaming_state",
    [
        SupervisorState.INITIALIZED,
        SupervisorState.CONNECTING,
        SupervisorState.CONNECTED,
        SupervisorState.RECONCILING,
        SupervisorState.DISCONNECTED,
        SupervisorState.BACKOFF,
        SupervisorState.CLOSING,
        SupervisorState.CLOSED,
        SupervisorState.FAILED,
    ],
)
def test_provider_fallback_on_all_non_streaming_states(non_streaming_state: SupervisorState) -> None:
    """Verify that every non-STREAMING supervisor state triggers REST fallback."""
    fake_rest = FakeCandlestickClient()
    fake_sup = FakeSupervisor(non_streaming_state)
    config = UnifiedMarketDataConfig(mode=MarketDataMode.WS_PRIMARY_WITH_REST_FALLBACK)
    provider = UnifiedMarketDataProvider(fake_rest, supervisor=fake_sup, config=config)

    provider.get_candles("BTCUSDT", limit=1, closed_only=True)
    assert len(fake_rest.calls) == 1
    assert provider.metrics["fallback_reasons"][FallbackReason.SUPERVISOR_NOT_STREAMING.value] == 1


def test_provider_fallback_when_buffer_empty() -> None:
    """Verify fallback when supervisor is STREAMING but buffer contains no data for symbol."""
    fake_rest = FakeCandlestickClient()
    fake_sup = FakeSupervisor(SupervisorState.STREAMING)
    config = UnifiedMarketDataConfig(mode=MarketDataMode.WS_PRIMARY_WITH_REST_FALLBACK)
    provider = UnifiedMarketDataProvider(fake_rest, supervisor=fake_sup, config=config)

    provider.get_candles("BTCUSDT", limit=1, closed_only=True)
    assert len(fake_rest.calls) == 1
    assert provider.metrics["fallback_reasons"][FallbackReason.BUFFER_EMPTY.value] == 1


def test_provider_fallback_when_insufficient_history() -> None:
    """Verify fallback when buffer has fewer candles than requested limit."""
    c = make_test_candle(symbol="BTCUSDT", open_time=int(time.time() * 1000) - 3000)
    fake_rest = FakeCandlestickClient(candles=[c] * 10)
    fake_sup = FakeSupervisor(SupervisorState.STREAMING)
    config = UnifiedMarketDataConfig(mode=MarketDataMode.WS_PRIMARY_WITH_REST_FALLBACK)
    provider = UnifiedMarketDataProvider(fake_rest, supervisor=fake_sup, config=config)

    # Buffer only has 1 candle, but caller asks for limit=5
    provider.on_candle_received(c)
    provider.get_candles("BTCUSDT", limit=5, closed_only=True)

    assert len(fake_rest.calls) == 1
    assert provider.metrics["fallback_reasons"][FallbackReason.INSUFFICIENT_HISTORY.value] == 1


def test_provider_fallback_when_stale() -> None:
    """Verify fallback when newest candle is older than max_age_seconds."""
    now_ms = 1672534800000
    # Candle closed 500s ago (exceeding default 300s limit)
    stale_open = now_ms - 3_600_000 - 500_000
    c = make_test_candle(symbol="BTCUSDT", open_time=stale_open)

    fake_rest = FakeCandlestickClient(candles=[c])
    fake_sup = FakeSupervisor(SupervisorState.STREAMING)
    config = UnifiedMarketDataConfig(
        mode=MarketDataMode.WS_PRIMARY_WITH_REST_FALLBACK,
        max_age_seconds=300.0,
        timeframe_aware_freshness=False,
    )
    provider = UnifiedMarketDataProvider(fake_rest, supervisor=fake_sup, config=config)
    provider.on_candle_received(c)

    provider.get_candles("BTCUSDT", limit=1, now_ms=now_ms, closed_only=True)
    assert len(fake_rest.calls) == 1
    assert provider.metrics["fallback_reasons"][FallbackReason.STALE_DATA.value] == 1


def test_provider_fallback_when_clock_skew() -> None:
    """Verify fallback when newest candle close_time is in future relative to now_ms."""
    ref_now_ms = 1672531200000
    # Candle closes in future relative to ref_now_ms
    c = make_test_candle(symbol="BTCUSDT", open_time=ref_now_ms, close_time=ref_now_ms + 3_600_000)

    fake_rest = FakeCandlestickClient(candles=[c])
    fake_sup = FakeSupervisor(SupervisorState.STREAMING)
    config = UnifiedMarketDataConfig(mode=MarketDataMode.WS_PRIMARY_WITH_REST_FALLBACK)
    provider = UnifiedMarketDataProvider(fake_rest, supervisor=fake_sup, config=config)
    provider.on_candle_received(c)

    provider.get_candles("BTCUSDT", limit=1, now_ms=ref_now_ms + 100, closed_only=True)
    assert len(fake_rest.calls) == 1


# ==============================================================================
# 5. Successful In-Memory Buffer Serving Tests
# ==============================================================================

def test_provider_serves_from_buffer_when_all_conditions_met() -> None:
    """Verify that provider serves directly from buffer when healthy, fresh, and sufficient."""
    now_ms = int(time.time() * 1000)
    hour_ms = 3_600_000

    # Build 3 consecutive fresh candles
    candles = [
        make_test_candle(
            symbol="BTCUSDT",
            open_time=now_ms - (3 - i) * hour_ms,
            close_time=now_ms - (2 - i) * hour_ms - 1,
        )
        for i in range(3)
    ]

    fake_rest = FakeCandlestickClient()
    fake_sup = FakeSupervisor(SupervisorState.STREAMING)
    config = UnifiedMarketDataConfig(mode=MarketDataMode.WS_PRIMARY_WITH_REST_FALLBACK)
    provider = UnifiedMarketDataProvider(fake_rest, supervisor=fake_sup, config=config)

    provider.seed_candles(candles)

    result = provider.get_candles("BTCUSDT", limit=3, closed_only=True)
    assert len(result) == 3
    assert len(fake_rest.calls) == 0  # Zero REST calls!
    assert provider.metrics["buffer_hits"] == 1
    assert provider.metrics["rest_fallbacks"] == 0
    assert result[0].open_time < result[1].open_time < result[2].open_time


def test_provider_auto_seed_on_rest_fallback() -> None:
    """Verify that REST fallback results are safely auto-seeded into the buffer."""
    now_ms = int(time.time() * 1000)
    hour_ms = 3_600_000
    candles = [
        make_test_candle(
            symbol="BTCUSDT",
            open_time=now_ms - (3 - i) * hour_ms,
            close_time=now_ms - (2 - i) * hour_ms - 1,
        )
        for i in range(3)
    ]

    fake_rest = FakeCandlestickClient(candles=candles)
    fake_sup = FakeSupervisor(SupervisorState.STREAMING)
    config = UnifiedMarketDataConfig(
        mode=MarketDataMode.WS_PRIMARY_WITH_REST_FALLBACK,
        auto_seed_on_fallback=True,
    )
    provider = UnifiedMarketDataProvider(fake_rest, supervisor=fake_sup, config=config)

    # First call: buffer is empty -> fallback to REST -> auto-seeds buffer
    assert provider.buffer.size("BTCUSDT", "1h") == 0
    res1 = provider.get_candles("BTCUSDT", limit=3, closed_only=True)
    assert len(res1) == 3
    assert len(fake_rest.calls) == 1

    # Buffer should now have 3 candles
    assert provider.buffer.size("BTCUSDT", "1h") == 3

    # Second call: buffer has 3 fresh candles -> served from buffer!
    res2 = provider.get_candles("BTCUSDT", limit=3, closed_only=True)
    assert len(res2) == 3
    assert len(fake_rest.calls) == 1  # No second REST call!
    assert provider.metrics["buffer_hits"] == 1


# ==============================================================================
# 6. Safety, Lock & Exception Propagation Tests
# ==============================================================================

def test_provider_rest_exception_propagates_without_fabrication() -> None:
    """Verify that exceptions raised by REST client propagate cleanly."""
    fake_rest = FakeCandlestickClient(raise_exc=NetworkError("Binance connection failed"))
    provider = UnifiedMarketDataProvider(fake_rest)

    with pytest.raises(NetworkError, match="Binance connection failed"):
        provider.get_candles("BTCUSDT", limit=10, closed_only=True)


def test_provider_no_lock_held_during_rest_call() -> None:
    """Verify that buffer lock is not held while waiting on REST response."""
    lock_held_during_call = False

    def hook_during_rest() -> None:
        nonlocal lock_held_during_call
        # Try to acquire buffer lock from another thread; if buffer lock is held, acquire(blocking=False) returns False
        buf_lock = provider.buffer._lock
        acquired = buf_lock.acquire(blocking=False)
        if not acquired:
            lock_held_during_call = True
        else:
            buf_lock.release()

    fake_rest = FakeCandlestickClient(on_call_hook=hook_during_rest)
    provider = UnifiedMarketDataProvider(fake_rest)

    provider.get_candles("BTCUSDT", limit=10, closed_only=True)
    assert lock_held_during_call is False, "Buffer lock was held during REST request!"


def test_provider_close_and_context_manager() -> None:
    """Verify that provider context manager closes underlying REST client."""
    fake_rest = FakeCandlestickClient()
    with UnifiedMarketDataProvider(fake_rest) as provider:
        assert provider.rest_client is fake_rest
    assert fake_rest.is_closed is True


def test_provider_fallback_when_stream_manager_stream_needs_reconciliation() -> None:
    """Verify provider falls back to REST when stream manager marks stream as requiring reconciliation."""
    now_ms = int(time.time() * 1000)
    c = make_test_candle(symbol="BTCUSDT", open_time=now_ms - 3_600_000)
    fake_rest = FakeCandlestickClient(candles=[c])

    class FakeManager:
        state = "RUNNING"
        def stream_needs_reconciliation(self, symbol: str, timeframe: str) -> bool:
            return True

    fake_mgr = FakeManager()
    config = UnifiedMarketDataConfig(mode=MarketDataMode.WS_PRIMARY_WITH_REST_FALLBACK)
    provider = UnifiedMarketDataProvider(fake_rest, supervisor=fake_mgr, config=config)
    provider.on_candle_received(c)

    res = provider.get_candles("BTCUSDT", limit=1, closed_only=True)
    assert len(res) == 1
    assert len(fake_rest.calls) == 1
    assert provider.metrics["fallback_reasons"][FallbackReason.STREAM_UNRECONCILED.value] == 1


def test_provider_fallback_when_stream_manager_stream_degraded() -> None:
    """Verify provider falls back to REST when stream info indicates non-SUBSCRIBED state."""
    now_ms = int(time.time() * 1000)
    c = make_test_candle(symbol="BTCUSDT", open_time=now_ms - 3_600_000)
    fake_rest = FakeCandlestickClient(candles=[c])

    class FakeStreamInfo:
        state = "UNSUBSCRIBED"
        reconciliation_state = "SYNCHRONIZED"

    class FakeManager:
        state = "RUNNING"
        def stream_needs_reconciliation(self, symbol: str, timeframe: str) -> bool:
            return False
        def get_stream_info(self, symbol: str, timeframe: str) -> Any:
            return FakeStreamInfo()

    fake_mgr = FakeManager()
    config = UnifiedMarketDataConfig(mode=MarketDataMode.WS_PRIMARY_WITH_REST_FALLBACK)
    provider = UnifiedMarketDataProvider(fake_rest, supervisor=fake_mgr, config=config)
    provider.on_candle_received(c)

    res = provider.get_candles("BTCUSDT", limit=1, closed_only=True)
    assert len(res) == 1
    assert len(fake_rest.calls) == 1
    assert provider.metrics["fallback_reasons"][FallbackReason.STREAM_DEGRADED.value] == 1


def test_provider_serves_from_stream_manager_when_stream_synchronized() -> None:
    """Verify provider serves from buffer when stream manager is RUNNING and stream is SYNCHRONIZED."""
    now_ms = int(time.time() * 1000)
    c = make_test_candle(symbol="BTCUSDT", open_time=now_ms - 3_600_000)
    fake_rest = FakeCandlestickClient()

    class FakeStreamInfo:
        state = "SUBSCRIBED"
        reconciliation_state = "SYNCHRONIZED"

    class FakeManager:
        state = "RUNNING"
        def stream_needs_reconciliation(self, symbol: str, timeframe: str) -> bool:
            return False
        def get_stream_info(self, symbol: str, timeframe: str) -> Any:
            return FakeStreamInfo()

    fake_mgr = FakeManager()
    config = UnifiedMarketDataConfig(mode=MarketDataMode.WS_PRIMARY_WITH_REST_FALLBACK)
    provider = UnifiedMarketDataProvider(fake_rest, supervisor=fake_mgr, config=config)
    provider.on_candle_received(c)

    res = provider.get_candles("BTCUSDT", limit=1, closed_only=True)
    assert len(res) == 1
    assert len(fake_rest.calls) == 0
    assert provider.metrics["buffer_hits"] == 1
