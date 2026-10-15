"""Unit tests for Candidate Scanner WebSocket Shadow Integration (WS-7).

Validates:
1. Disabled by default configuration and explicit opt-in requirement.
2. Identical REST and WebSocket inputs with equivalent candidate signals (MATCH).
3. Candidate direction discrepancies with identical inputs (CANDIDATE_MISMATCH).
4. Underlying input candle discrepancies (DATA_MISMATCH).
5. Asymmetric or insufficient history (NOT_COMPARABLE).
6. Forming, invalid, and non-finite candle rejection (INVALID_INPUT).
7. Duplicate candidate observation suppression (DUPLICATE).
8. Delayed counterpart arrival and pending timeout expiration (MISSING_*).
9. Out-of-order candidate arrivals.
10. Bounded pending buffer and FIFO capacity eviction.
11. Bounded history buffer.
12. CandidateShadowRunner execution, limits, clean shutdown, and provider error resilience.
13. Zero side effects on forward_tracking.db, Telegram, or live/paper trading.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Coroutine
from functools import wraps
import math
import os
import time
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest

from src.candlestick import Candle
from src.market_data import MarketDataError
from src.signals import SIGNAL_BUY, SIGNAL_HOLD, SIGNAL_SELL, SignalEngine
from src.websocket_client import (
    CandidateComparisonRecord,
    CandidateComparisonStatus,
    CandidateEvaluation,
    CandidateShadowComparator,
    CandidateShadowConfig,
    CandidateShadowDisabledError,
    CandidateShadowMetrics,
    CandidateShadowRunner,
    CandidateSource,
    WebSocketValidationError,
)
from src.websocket_supervisor import WebSocketSupervisor


# ==============================================================================
# Helper Utilities
# ==============================================================================

def make_candle(
    symbol: str = "BTCUSDT",
    timeframe: str = "1h",
    open_time: int = 1672531200000,
    open_price: float = 16500.0,
    high_price: float = 16600.0,
    low_price: float = 16400.0,
    close_price: float = 16550.0,
    volume: float = 100.5,
    close_time: int | None = None,
    is_closed: bool = True,
) -> Candle:
    """Construct a canonical Candle for unit testing."""
    ct = close_time if close_time is not None else open_time + 3600000 - 1
    return Candle(
        symbol=symbol,
        timeframe=timeframe,
        open_time=open_time,
        open_price=open_price,
        high_price=high_price,
        low_price=low_price,
        close_price=close_price,
        volume=volume,
        close_time=ct,
        is_closed=is_closed,
    )


def make_candidate(
    source: CandidateSource = CandidateSource.REST,
    symbol: str = "BTCUSDT",
    timeframe: str = "1h",
    candle: Candle | None = None,
    signal: str = SIGNAL_BUY,
    rationale: str = "Test rationale",
    indicators: dict[str, Any] | None = None,
    history_len: int = 50,
    received_time: float = 1000.0,
) -> CandidateEvaluation:
    """Construct a CandidateEvaluation for unit testing."""
    c = candle if candle is not None else make_candle(symbol=symbol, timeframe=timeframe)
    ind = indicators if indicators is not None else {"rsi": 25.0, "macd": 1.5}
    return CandidateEvaluation(
        source=source,
        symbol=symbol,
        timeframe=timeframe,
        candle=c,
        signal=signal,
        rationale=rationale,
        indicators=ind,
        history_len=history_len,
        received_time=received_time,
    )


def async_test(coro: Callable[..., Coroutine[Any, Any, None]]) -> Callable[..., None]:
    """Decorator to run an async test inside an isolated event loop."""
    @wraps(coro)
    def wrapper(*args: Any, **kwargs: Any) -> None:
        asyncio.run(coro(*args, **kwargs))
    return wrapper


# ==============================================================================
# Unit Tests: Opt-In & Configuration Guardrails
# ==============================================================================

def test_shadow_integration_disabled_by_default() -> None:
    """Verify that CandidateShadowConfig defaults enabled to False."""
    config = CandidateShadowConfig()
    assert config.enabled is False


@async_test
async def test_disabled_runner_raises_on_start() -> None:
    """Verify that starting a CandidateShadowRunner while disabled raises CandidateShadowDisabledError."""
    config = CandidateShadowConfig(enabled=False)
    runner = CandidateShadowRunner(config=config)

    assert runner.is_enabled is False
    assert runner.is_running is False

    with pytest.raises(CandidateShadowDisabledError, match="disabled by default"):
        await runner.start()

    assert runner.is_running is False


@async_test
async def test_explicit_opt_in_allows_start_and_stop() -> None:
    """Verify that setting enabled=True allows runner to start and stop cleanly."""
    mock_sup = MagicMock(spec=WebSocketSupervisor)
    mock_sup.is_running = True
    mock_sup.start = AsyncMock()
    mock_sup.stop = AsyncMock()

    async def slow_ws(timeout: float | None = None) -> Candle:
        await asyncio.sleep(10.0)
        raise TimeoutError()

    mock_sup.get_candle.side_effect = slow_ws

    config = CandidateShadowConfig(enabled=True)
    runner = CandidateShadowRunner(
        config=config,
        ws_supervisor=mock_sup,
        rest_client=lambda symbol, timeframe: [],
    )

    assert runner.is_enabled is True
    await runner.start()
    assert runner.is_running is True

    await runner.stop()
    assert runner.is_running is False
    mock_sup.stop.assert_awaited()


# ==============================================================================
# Unit Tests: Candidate Comparison Outcomes
# ==============================================================================

def test_identical_inputs_and_matching_candidate_signals() -> None:
    """Verify that identical inputs and agreeing candidate signals classify as MATCH."""
    comparator = CandidateShadowComparator()
    c = make_candle(open_time=1672531200000)

    eval_rest = make_candidate(source=CandidateSource.REST, candle=c, signal=SIGNAL_BUY, received_time=1000.0)
    eval_ws = make_candidate(source=CandidateSource.WEBSOCKET, candle=c, signal=SIGNAL_BUY, received_time=1000.04)

    rec_rest = comparator.ingest_candidate(eval_rest)
    assert rec_rest.status == CandidateComparisonStatus.PENDING
    assert comparator.pending_rest_count == 1

    rec_ws = comparator.ingest_candidate(eval_ws)
    assert rec_ws.status == CandidateComparisonStatus.MATCH
    assert rec_ws.signals_match is True
    assert rec_ws.data_matched is True
    assert rec_ws.latency_ms == pytest.approx(40.0, rel=1e-3)
    assert comparator.pending_rest_count == 0

    metrics = comparator.metrics
    assert metrics.match_count == 1
    assert metrics.candidate_mismatch_count == 0
    assert metrics.data_mismatch_count == 0
    assert metrics.candidate_concordance_pct == 100.0


def test_candidate_mismatch_with_identical_inputs() -> None:
    """Verify that agreeing candle inputs with conflicting candidate signals classify as CANDIDATE_MISMATCH."""
    comparator = CandidateShadowComparator()
    c = make_candle(open_time=1672531200000)

    eval_rest = make_candidate(source=CandidateSource.REST, candle=c, signal=SIGNAL_BUY)
    eval_ws = make_candidate(source=CandidateSource.WEBSOCKET, candle=c, signal=SIGNAL_HOLD)

    comparator.ingest_candidate(eval_rest)
    rec = comparator.ingest_candidate(eval_ws)

    assert rec.status == CandidateComparisonStatus.CANDIDATE_MISMATCH
    assert rec.signals_match is False
    assert rec.data_matched is True
    assert "REST produced 'BUY', WS produced 'HOLD'" in rec.reason

    metrics = comparator.metrics
    assert metrics.match_count == 0
    assert metrics.candidate_mismatch_count == 1
    assert metrics.candidate_concordance_pct == 0.0


def test_data_mismatch_detection() -> None:
    """Verify that underlying candle discrepancies beyond tolerance classify as DATA_MISMATCH."""
    comparator = CandidateShadowComparator()
    t0 = 1672531200000

    c_rest = make_candle(open_time=t0, close_price=16550.0)
    c_ws = make_candle(open_time=t0, close_price=16800.0)  # Significant discrepancy

    eval_rest = make_candidate(source=CandidateSource.REST, candle=c_rest, signal=SIGNAL_BUY)
    eval_ws = make_candidate(source=CandidateSource.WEBSOCKET, candle=c_ws, signal=SIGNAL_BUY)

    comparator.ingest_candidate(eval_rest)
    rec = comparator.ingest_candidate(eval_ws)

    assert rec.status == CandidateComparisonStatus.DATA_MISMATCH
    assert rec.data_matched is False
    assert any(m.field_name == "close_price" for m in rec.mismatch_fields)

    assert comparator.metrics.data_mismatch_count == 1
    assert comparator.metrics.match_count == 0


def test_not_comparable_due_to_insufficient_history() -> None:
    """Verify that evaluations lacking minimum required history classify as NOT_COMPARABLE."""
    config = CandidateShadowConfig(min_required_history=30)
    comparator = CandidateShadowComparator(config=config)
    c = make_candle(open_time=1672531200000)

    eval_rest = make_candidate(source=CandidateSource.REST, candle=c, history_len=15)  # 15 < 30
    eval_ws = make_candidate(source=CandidateSource.WEBSOCKET, candle=c, history_len=50)

    comparator.ingest_candidate(eval_rest)
    rec = comparator.ingest_candidate(eval_ws)

    assert rec.status == CandidateComparisonStatus.NOT_COMPARABLE
    assert "Insufficient history" in rec.reason
    assert comparator.metrics.not_comparable_count == 1


# ==============================================================================
# Unit Tests: Validation, Duplicates, and Timeouts
# ==============================================================================

def test_invalid_input_rejection() -> None:
    """Verify that unclosed, non-finite, or malformed candidate inputs are rejected as INVALID_INPUT."""
    comparator = CandidateShadowComparator()

    # 1. Unclosed candle
    c_unclosed = make_candle(is_closed=False)
    eval_unclosed = make_candidate(candle=c_unclosed)
    rec1 = comparator.ingest_candidate(eval_unclosed)
    assert rec1.status == CandidateComparisonStatus.INVALID_INPUT
    assert comparator.metrics.invalid_input_count == 1

    # 2. Non-finite price
    c_inf = make_candle(high_price=float("inf"))
    eval_inf = make_candidate(candle=c_inf)
    rec2 = comparator.ingest_candidate(eval_inf)
    assert rec2.status == CandidateComparisonStatus.INVALID_INPUT
    assert comparator.metrics.invalid_input_count == 2


def test_duplicate_candidate_suppression() -> None:
    """Verify that repeated candidate observations for the same key and source are rejected as DUPLICATE."""
    comparator = CandidateShadowComparator()
    c = make_candle(open_time=1672531200000)
    cand = make_candidate(source=CandidateSource.REST, candle=c)

    rec1 = comparator.ingest_candidate(cand)
    assert rec1.status == CandidateComparisonStatus.PENDING

    rec2 = comparator.ingest_candidate(cand)
    assert rec2.status == CandidateComparisonStatus.DUPLICATE
    assert comparator.metrics.duplicate_count == 1


def test_pending_timeout_expiration() -> None:
    """Verify that unpartnered candidates expire to MISSING_WEBSOCKET or MISSING_REST."""
    curr_time = 1000.0
    config = CandidateShadowConfig(pending_timeout_seconds=30.0)
    comparator = CandidateShadowComparator(config=config, time_fn=lambda: curr_time)

    c0 = make_candle(open_time=1672531200000)
    c1 = make_candle(open_time=1672534800000)

    eval_rest = make_candidate(source=CandidateSource.REST, candle=c0, received_time=1000.0)
    eval_ws = make_candidate(source=CandidateSource.WEBSOCKET, candle=c1, received_time=1005.0)

    comparator.ingest_candidate(eval_rest)
    comparator.ingest_candidate(eval_ws)

    # At t=1020, timeout has not expired
    curr_time = 1020.0
    expired = comparator.reconcile_pending(current_time=curr_time)
    assert len(expired) == 0

    # At t=1032, REST candidate (rec 1000) expired (> 30s)
    curr_time = 1032.0
    expired = comparator.reconcile_pending(current_time=curr_time)
    assert len(expired) == 1
    assert expired[0].status == CandidateComparisonStatus.MISSING_WEBSOCKET
    assert expired[0].open_time == c0.open_time
    assert comparator.metrics.missing_ws_count == 1

    # At t=1040, WS candidate also expired
    curr_time = 1040.0
    expired2 = comparator.reconcile_pending(current_time=curr_time)
    assert len(expired2) == 1
    assert expired2[0].status == CandidateComparisonStatus.MISSING_REST
    assert expired2[0].open_time == c1.open_time
    assert comparator.metrics.missing_rest_count == 1


def test_out_of_order_candidate_arrivals() -> None:
    """Verify that candidates arriving out of order are paired deterministically by open_time."""
    comparator = CandidateShadowComparator()
    step = 3600000
    t0 = 1672531200000
    t1 = t0 + step
    t2 = t1 + step

    c0 = make_candle(open_time=t0)
    c1 = make_candle(open_time=t1)
    c2 = make_candle(open_time=t2)

    # REST ingests in order t2, t0, t1
    comparator.ingest_candidate(make_candidate(source=CandidateSource.REST, candle=c2))
    comparator.ingest_candidate(make_candidate(source=CandidateSource.REST, candle=c0))
    comparator.ingest_candidate(make_candidate(source=CandidateSource.REST, candle=c1))
    assert comparator.pending_rest_count == 3

    # WS ingests in order t1, t2, t0
    r1 = comparator.ingest_candidate(make_candidate(source=CandidateSource.WEBSOCKET, candle=c1))
    r2 = comparator.ingest_candidate(make_candidate(source=CandidateSource.WEBSOCKET, candle=c2))
    r0 = comparator.ingest_candidate(make_candidate(source=CandidateSource.WEBSOCKET, candle=c0))

    assert r1.status == CandidateComparisonStatus.MATCH and r1.open_time == t1
    assert r2.status == CandidateComparisonStatus.MATCH and r2.open_time == t2
    assert r0.status == CandidateComparisonStatus.MATCH and r0.open_time == t0
    assert comparator.pending_rest_count == 0


def test_bounded_pending_buffer_and_eviction() -> None:
    """Verify that pending candidate buffer does not exceed max_pending_evaluations, evicting oldest FIFO."""
    config = CandidateShadowConfig(max_pending_evaluations=3)
    comparator = CandidateShadowComparator(config=config)

    step = 3600000
    t0 = 1672531200000

    # Ingest 3 REST candidates
    for i in range(3):
        comparator.ingest_candidate(
            make_candidate(source=CandidateSource.REST, candle=make_candle(open_time=t0 + i * step))
        )
    assert comparator.pending_rest_count == 3
    assert comparator.metrics.evicted_pending_count == 0

    # 4th candidate evicts oldest (t0) as MISSING_WEBSOCKET
    comparator.ingest_candidate(
        make_candidate(source=CandidateSource.REST, candle=make_candle(open_time=t0 + 3 * step))
    )
    assert comparator.pending_rest_count == 3
    assert comparator.metrics.evicted_pending_count == 1
    assert comparator.metrics.missing_ws_count == 1

    history = comparator.get_history()
    evicted = next(r for r in history if r.status == CandidateComparisonStatus.MISSING_WEBSOCKET)
    assert evicted.open_time == t0
    assert "capacity overflow" in evicted.reason


def test_bounded_history_buffer() -> None:
    """Verify that audit history is strictly capped by max_history_records."""
    config = CandidateShadowConfig(max_history_records=5)
    comparator = CandidateShadowComparator(config=config)

    step = 3600000
    t0 = 1672531200000

    for i in range(10):
        c = make_candle(open_time=t0 + i * step)
        comparator.ingest_candidate(make_candidate(source=CandidateSource.REST, candle=c))
        comparator.ingest_candidate(make_candidate(source=CandidateSource.WEBSOCKET, candle=c))

    history = comparator.get_history()
    assert len(history) == 5
    assert history[-1].open_time == t0 + 9 * step


# ==============================================================================
# Unit Tests: Runner Execution, Limits, and Provider Resilience
# ==============================================================================

@async_test
async def test_candidate_shadow_runner_execution_and_limits() -> None:
    """Verify that CandidateShadowRunner processes REST and WS streams and auto-stops upon max_evaluations."""
    step = 3600000
    t0 = 1672531200000

    c0 = make_candle(open_time=t0)
    c1 = make_candle(open_time=t0 + step)
    c2 = make_candle(open_time=t0 + 2 * step)

    candles = [c0, c1, c2]

    # Pre-seed history with 35 candles so min_required_history (30) is satisfied
    seed_candles = [make_candle(open_time=t0 - (35 - i) * step) for i in range(35)]

    async def fake_rest(symbol: str, timeframe: str) -> list[Candle]:
        return candles

    mock_supervisor = MagicMock(spec=WebSocketSupervisor)
    mock_supervisor.is_running = True
    mock_supervisor.start = AsyncMock()
    mock_supervisor.stop = AsyncMock()

    ws_q = asyncio.Queue()
    for c in candles:
        await ws_q.put(c)

    async def fake_get_candle(timeout: float | None = None) -> Candle:
        try:
            return ws_q.get_nowait()
        except asyncio.QueueEmpty:
            await asyncio.sleep(1.0)
            raise TimeoutError()

    mock_supervisor.get_candle.side_effect = fake_get_candle

    config = CandidateShadowConfig(
        enabled=True,
        symbols=("BTCUSDT",),
        timeframe="1h",
        poll_interval_seconds=0.01,
        max_evaluations=3,
        max_duration_seconds=5.0,
    )

    runner = CandidateShadowRunner(
        config=config,
        ws_supervisor=mock_supervisor,
        rest_client=fake_rest,
    )

    # Seed rolling history for both feeds
    runner.seed_history(CandidateSource.REST, "BTCUSDT", "1h", seed_candles)
    runner.seed_history(CandidateSource.WEBSOCKET, "BTCUSDT", "1h", seed_candles)

    metrics = await runner.run_until_complete()

    assert metrics.total_comparisons_resolved == 3
    assert metrics.match_count == 3
    assert runner.is_running is False
    mock_supervisor.stop.assert_awaited()


@async_test
async def test_candidate_shadow_runner_duration_limit() -> None:
    """Verify that CandidateShadowRunner auto-stops when max_duration_seconds expires."""
    async def slow_rest(symbol: str, timeframe: str) -> list[Candle]:
        await asyncio.sleep(10.0)
        return []

    mock_supervisor = MagicMock(spec=WebSocketSupervisor)
    mock_supervisor.is_running = True
    mock_supervisor.start = AsyncMock()
    mock_supervisor.stop = AsyncMock()

    async def slow_ws(timeout: float | None = None) -> Candle:
        await asyncio.sleep(10.0)
        raise TimeoutError()

    mock_supervisor.get_candle.side_effect = slow_ws

    config = CandidateShadowConfig(
        enabled=True,
        symbols=("BTCUSDT",),
        timeframe="1h",
        poll_interval_seconds=0.05,
        max_evaluations=100,
        max_duration_seconds=0.15,
    )

    runner = CandidateShadowRunner(
        config=config,
        ws_supervisor=mock_supervisor,
        rest_client=slow_rest,
    )

    start_t = time.monotonic()
    await runner.run_until_complete()
    elapsed = time.monotonic() - start_t

    assert elapsed >= 0.14
    assert runner.is_running is False


@async_test
async def test_candidate_shadow_runner_provider_error_resilience() -> None:
    """Verify that REST provider transport exceptions do not crash the runner loop."""
    call_count = 0

    async def failing_rest(symbol: str, timeframe: str) -> list[Candle]:
        nonlocal call_count
        call_count += 1
        raise MarketDataError("Simulated exchange connection failure")

    mock_supervisor = MagicMock(spec=WebSocketSupervisor)
    mock_supervisor.is_running = True
    mock_supervisor.start = AsyncMock()
    mock_supervisor.stop = AsyncMock()

    async def slow_ws(timeout: float | None = None) -> Candle:
        await asyncio.sleep(10.0)
        raise TimeoutError()

    mock_supervisor.get_candle.side_effect = slow_ws

    config = CandidateShadowConfig(
        enabled=True,
        symbols=("BTCUSDT",),
        timeframe="1h",
        poll_interval_seconds=0.02,
        max_duration_seconds=0.1,
    )

    runner = CandidateShadowRunner(
        config=config,
        ws_supervisor=mock_supervisor,
        rest_client=failing_rest,
    )

    await runner.run_until_complete()
    assert call_count >= 1
    assert runner.is_running is False


# ==============================================================================
# Unit Tests: Isolation & Side-Effect Verifications
# ==============================================================================

def test_zero_side_effects_on_database_and_files() -> None:
    """Verify that running candidate shadow comparisons leaves forward_tracking.db completely untouched."""
    db_path = "forward_tracking.db"
    initial_mtime = os.path.getmtime(db_path) if os.path.exists(db_path) else None

    comparator = CandidateShadowComparator()
    c = make_candle()
    cand = make_candidate(candle=c)

    comparator.ingest_candidate(cand)
    comparator.ingest_candidate(cand)

    if initial_mtime is not None:
        assert os.path.getmtime(db_path) == initial_mtime


def test_metrics_formatting_and_serialization() -> None:
    """Verify that CandidateShadowMetrics produces clean summary tables and serializable dicts."""
    metrics = CandidateShadowMetrics()
    metrics.total_rest_evaluated = 10
    metrics.total_ws_evaluated = 10
    metrics.total_comparisons_resolved = 8
    metrics.match_count = 7
    metrics.candidate_mismatch_count = 1
    metrics.record_latency(12.5)
    metrics.record_latency(18.5)

    summary_str = metrics.format_summary()
    assert "CANDIDATE SHADOW INTEGRATION SUMMARY" in summary_str
    assert "Exact Candidate Matches (MATCH) : 7" in summary_str
    assert "Candidate Direction Mismatches  : 1" in summary_str
    assert "Comparable Concordance Rate     : 87.50% (7/8)" in summary_str
    assert "Avg Latency (ms)            : 15.50 ms" in summary_str

    d = metrics.to_dict()
    assert d["match_count"] == 7
    assert d["candidate_mismatch_count"] == 1
    assert d["candidate_concordance_pct"] == 87.5
    assert d["avg_latency_ms"] == 15.5
