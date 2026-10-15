"""Controlled, strictly bounded, read-only integration validator for market data.

Validates the crypto_signal_bot market-data pipeline against public Binance endpoints:
1. Dynamic discovery of 1 random eligible Binance Spot USDT pair (no hardcoded BTC/ETH fallback).
2. Timeframe alignment on 5m with UnifiedMarketDataProvider in WS_PRIMARY_WITH_REST_FALLBACK.
3. Verification of REST warm-up fallback and in-memory buffer auto-seeding.
4. Live WebSocket connection establishment and subscription to @kline_5m.
5. Strict distinction between historical REST candles, forming WebSocket updates, and finalized candles.
6. Comparison of closed candles when overlapping data is available.
7. Strict 25-second overall timeout with guaranteed resource cleanup in a finally block.
8. Deterministic nonzero exit on code failure, discovery failure, timeout, or cleanup errors.

Safety Invariants:
- Zero scanner execution: Never invokes MarketScanner or ScannerRunner.
- Zero persistence: Never opens, queries, or touches forward_tracking.db or state files.
- Zero Telegram: Never sends notifications or commands.
- Zero trading: Never accesses private endpoints, API keys, or executes trades.
"""

from __future__ import annotations

import argparse
import asyncio
from dataclasses import dataclass, field
import json
import logging
import math
import os
import sys
import time
from typing import Any, Callable, Sequence

# Ensure workspace root is in sys.path
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from src.candlestick import (
    Candle,
    CandlestickClient,
    validate_symbol,
    validate_timeframe,
)
from src.config import AppConfig
from src.market_data import BinanceMarketDataClient, MarketDataError, ValidationError
from src.market_discovery import (
    MarketDiscoveryConfig,
    MarketDiscoveryService,
)
from src.unified_market_data import (
    BoundedCandleBuffer,
    FallbackReason,
    MarketDataMode,
    UnifiedMarketDataConfig,
    UnifiedMarketDataProvider,
)
from src.websocket_client import (
    BinanceWebSocketClient,
    WebSocketConfig,
)
from src.websocket_runtime import (
    WebSocketRuntime,
    WebSocketRuntimeConfig,
)
from src.websocket_stream_manager import (
    MultiSymbolStreamManager,
    StreamManagerState,
    StreamSubscription,
    SubscriptionState,
)

logger = logging.getLogger("validate_live_scanner_market_data")

EXIT_SUCCESS = 0
EXIT_LOGIC_ERROR = 1
EXIT_ENV_TIMEOUT = 2


# ==============================================================================
# Telemetry Data Structures
# ==============================================================================

@dataclass
class WarmupMetrics:
    """Observed metrics from the cold-start warm-up verification."""

    symbol: str
    timeframe: str
    initial_buffer_size: int
    first_request_count: int
    first_fallbacks_count: int
    first_buffer_hits: int
    first_fallback_reasons: dict[str, int]
    seeded_buffer_size: int
    second_request_count: int
    second_fallbacks_count: int
    second_buffer_hits: int
    warmup_succeeded: bool
    error_message: str | None = None

    def to_dict(self) -> dict[str, Any]:
        """Convert metrics to dictionary for JSON output."""
        return {
            "symbol": self.symbol,
            "timeframe": self.timeframe,
            "initial_buffer_size": self.initial_buffer_size,
            "first_request_count": self.first_request_count,
            "first_fallbacks_count": self.first_fallbacks_count,
            "first_buffer_hits": self.first_buffer_hits,
            "first_fallback_reasons": self.first_fallback_reasons,
            "seeded_buffer_size": self.seeded_buffer_size,
            "second_request_count": self.second_request_count,
            "second_fallbacks_count": self.second_fallbacks_count,
            "second_buffer_hits": self.second_buffer_hits,
            "warmup_succeeded": self.warmup_succeeded,
            "error_message": self.error_message,
        }


@dataclass
class LiveValidationReport:
    """Comprehensive diagnostic report from the bounded live validation."""

    symbol: str
    timeframe: str
    discovery_duration_seconds: float = 0.0
    total_eligible_discovered: int = 0
    warmup_metrics: WarmupMetrics | None = None
    stream_name: str = ""
    subscription_timeframe_matches: bool = False
    ws_connected: bool = False
    ws_stream_state: str = "UNKNOWN"
    transport_frames_received: int = 0
    raw_ws_events_received: int = 0
    forming_ws_candles_observed: int = 0
    finalized_ws_candles_observed: int = 0
    candles_delivered_to_provider: int = 0
    ws_last_event_time: float | None = None
    historical_rest_candles_count: int = 0
    candle_comparison_status: str = "SKIPPED"
    candle_comparison_details: dict[str, Any] = field(default_factory=dict)
    actual_duration_seconds: float = 0.0
    clean_shutdown: bool = False
    exit_code: int = EXIT_LOGIC_ERROR
    status: str = "FAILED"
    failure_category: str = "UNKNOWN"
    failure_reason: str | None = None
    cleanup_errors: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        """Convert report to dictionary for JSON output."""
        return {
            "status": self.status,
            "exit_code": self.exit_code,
            "failure_category": self.failure_category,
            "failure_reason": self.failure_reason,
            "symbol": self.symbol,
            "timeframe": self.timeframe,
            "discovery_duration_seconds": round(self.discovery_duration_seconds, 2),
            "total_eligible_discovered": self.total_eligible_discovered,
            "stream_name": self.stream_name,
            "subscription_timeframe_matches": self.subscription_timeframe_matches,
            "ws_connected": self.ws_connected,
            "ws_stream_state": self.ws_stream_state,
            "ws_last_event_time": self.ws_last_event_time,
            "transport_frames_received": self.transport_frames_received,
            "raw_ws_events_received": self.raw_ws_events_received,
            "forming_ws_candles_observed": self.forming_ws_candles_observed,
            "finalized_ws_candles_observed": self.finalized_ws_candles_observed,
            "candles_delivered_to_provider": self.candles_delivered_to_provider,
            "historical_rest_candles_count": self.historical_rest_candles_count,
            "candle_comparison_status": self.candle_comparison_status,
            "candle_comparison_details": self.candle_comparison_details,
            "warmup_metrics": self.warmup_metrics.to_dict() if self.warmup_metrics else None,
            "actual_duration_seconds": round(self.actual_duration_seconds, 2),
            "clean_shutdown": self.clean_shutdown,
            "cleanup_errors": self.cleanup_errors,
        }


# ==============================================================================
# Core Validation Steps
# ==============================================================================

def discover_one_random_symbol(
    discovery_service: MarketDiscoveryService,
    *,
    quote_asset: str = "USDT",
) -> tuple[str, int, float]:
    """Discover dynamic eligible pairs from Binance Spot and select exactly 1 randomly.

    Never falls back to BTCUSDT or ETHUSDT.

    Returns:
        Tuple of (selected_symbol, total_eligible_count, duration_seconds).

    Raises:
        MarketDataError: If discovery fails or API returns error.
        ValidationError: If 0 eligible pairs are found.
    """
    t0 = time.monotonic()
    random_symbols = discovery_service.get_random_symbols(count=1, force_refresh=True)
    dur = time.monotonic() - t0

    if not random_symbols:
        raise ValidationError(
            f"Market discovery returned 0 eligible {quote_asset} pairs. "
            "Failing pass cleanly without hardcoding fallback symbols."
        )

    summary = discovery_service.get_summary()
    eligible_count = summary.get("eligible_markets", len(random_symbols))
    selected = random_symbols[0]
    return selected, eligible_count, dur


def verify_rest_warmup_and_buffer_seeding(
    provider: UnifiedMarketDataProvider,
    symbol: str,
    timeframe: str,
    *,
    limit: int = 60,
) -> tuple[WarmupMetrics, list[Candle]]:
    """Verify REST fallback on empty buffer and subsequent in-memory buffer hit.

    Returns:
        Tuple of (WarmupMetrics, initial_retrieved_candles).
    """
    sym = validate_symbol(symbol)
    tf = validate_timeframe(timeframe)

    init_buf_sz = provider.buffer.size(sym, tf)

    # 1. First retrieval: Buffer is cold/empty. Must trigger REST fallback and seed buffer.
    c1 = provider.get_candles(sym, tf, limit=limit, closed_only=True)
    m1 = provider.metrics

    seeded_sz = provider.buffer.size(sym, tf)
    req1 = m1.get("requests", 0)
    fb1 = m1.get("rest_fallbacks", 0)
    hits1 = m1.get("buffer_hits", 0)
    reasons1 = dict(m1.get("fallback_reasons", {}))

    # 2. Second retrieval: If stream is healthy/streaming, serves from buffer.
    is_healthy, _ = provider._check_stream_health(sym, tf)
    warm_limit = min(limit, len(c1)) if c1 else limit
    c2 = provider.get_candles(sym, tf, limit=warm_limit, closed_only=True)
    m2 = provider.metrics

    req2 = m2.get("requests", 0)
    fb2 = m2.get("rest_fallbacks", 0)
    hits2 = m2.get("buffer_hits", 0)

    # Validate warm-up invariants
    success = True
    err: str | None = None

    if fb1 < 1:
        success = False
        err = f"Expected at least 1 REST fallback on cold buffer, got {fb1}."
    elif seeded_sz < len(c1):
        success = False
        err = f"Buffer auto-seeding failed: expected size >= {len(c1)}, got {seeded_sz}."
    elif is_healthy and hits2 <= hits1:
        success = False
        err = f"Second retrieval failed to record buffer hit: hits1={hits1}, hits2={hits2}."
    elif is_healthy and fb2 > fb1:
        success = False
        err = f"Second retrieval unexpectedly triggered REST fallback: fb1={fb1}, fb2={fb2}."

    metrics = WarmupMetrics(
        symbol=sym,
        timeframe=tf,
        initial_buffer_size=init_buf_sz,
        first_request_count=req1,
        first_fallbacks_count=fb1,
        first_buffer_hits=hits1,
        first_fallback_reasons=reasons1,
        seeded_buffer_size=seeded_sz,
        second_request_count=req2,
        second_fallbacks_count=fb2,
        second_buffer_hits=hits2,
        warmup_succeeded=success,
        error_message=err,
    )
    return metrics, c1


# ==============================================================================
# Live Validation Orchestrator
# ==============================================================================

async def run_live_validation(
    *,
    symbol_override: str | None = None,
    timeframe: str = "5m",
    timeout_seconds: float = 25.0,
    live_wait_seconds: float = 10.0,
    discovery_service: MarketDiscoveryService | None = None,
    app_config: AppConfig | None = None,
    rest_client: CandlestickClient | None = None,
    runtime: WebSocketRuntime | None = None,
) -> LiveValidationReport:
    """Execute bounded, read-only live market data validation.

    Strictly guarantees all resources are closed in a finally path and that
    execution respects timeout_seconds (maximum 25.0s).
    """
    session_start = time.monotonic()
    timeout_limit = min(float(timeout_seconds), 25.0)

    cfg = app_config or AppConfig()
    norm_tf = validate_timeframe(timeframe)
    if norm_tf != "5m":
        raise ValidationError(f"Target timeframe must be '5m', got {norm_tf!r}.")

    cleanup_errors: list[str] = []
    own_rest_client = False
    own_runtime = False

    active_symbol = symbol_override
    discovery_dur = 0.0
    eligible_count = 0

    report = LiveValidationReport(
        symbol=active_symbol or "UNKNOWN",
        timeframe=norm_tf,
    )

    try:
        # Step 1: Dynamic Market Discovery (if not overridden)
        if active_symbol is None:
            disc = discovery_service or MarketDiscoveryService(
                config=MarketDiscoveryConfig(quote_asset="USDT")
            )
            try:
                active_symbol, eligible_count, discovery_dur = discover_one_random_symbol(disc)
            except Exception as disc_err:
                report.status = "FAILED"
                report.failure_category = "DISCOVERY_FAILURE"
                report.failure_reason = str(disc_err)
                report.exit_code = EXIT_LOGIC_ERROR if isinstance(disc_err, ValidationError) else EXIT_ENV_TIMEOUT
                return report

        report.symbol = active_symbol
        report.total_eligible_discovered = eligible_count
        report.discovery_duration_seconds = discovery_dur

        # Step 2: REST Client Setup
        if rest_client is None:
            rest_client = CandlestickClient(config=cfg)
            own_rest_client = True

        # Step 3: Minimum WebSocket Runtime Setup & 5m Subscription Verification
        if runtime is None:
            runtime_cfg = WebSocketRuntimeConfig(
                enabled=True,
                mode=MarketDataMode.WS_PRIMARY_WITH_REST_FALLBACK,
                symbols=(active_symbol,),
                timeframes=(norm_tf,),
                max_buffer_capacity=500,
                auto_seed_on_fallback=True,
            )
            # Inject client with fast close handshake (2.0s) to avoid slow TCP shutdown
            ws_client = BinanceWebSocketClient(
                subscriptions=[(active_symbol, norm_tf)],
                config=WebSocketConfig(close_timeout_seconds=2.0),
            )
            runtime = WebSocketRuntime(
                rest_client=rest_client,
                config=runtime_cfg,
                app_config=cfg,
                symbols=(active_symbol,),
                timeframe=norm_tf,
                ws_client=ws_client,
            )
            own_runtime = True

        expected_stream = f"{active_symbol.lower()}@kline_{norm_tf}"
        report.stream_name = expected_stream

        # Confirm configured subscription timeframe matches
        if norm_tf not in runtime.config.timeframes:
            report.status = "FAILED"
            report.failure_category = "TIMEFRAME_MISMATCH"
            report.failure_reason = (
                f"WebSocketRuntime configured with timeframes {runtime.config.timeframes}, "
                f"expected {norm_tf}."
            )
            report.exit_code = EXIT_LOGIC_ERROR
            return report

        report.subscription_timeframe_matches = True
        provider = runtime.get_provider()

        # Step 4: Verify Cold-Start REST Fallback & Buffer Auto-Seeding (Before Stream Start)
        init_buf_sz = provider.buffer.size(active_symbol, norm_tf)
        c1 = provider.get_candles(active_symbol, norm_tf, limit=60, closed_only=True)
        m1 = provider.metrics
        seeded_sz = provider.buffer.size(active_symbol, norm_tf)

        req1 = m1.get("requests", 0)
        fb1 = m1.get("rest_fallbacks", 0)
        hits1 = m1.get("buffer_hits", 0)
        reasons1 = dict(m1.get("fallback_reasons", {}))

        report.historical_rest_candles_count = len(c1)

        if fb1 < 1:
            report.status = "FAILED"
            report.failure_category = "WARMUP_SEEDING_FAILURE"
            report.failure_reason = f"Expected at least 1 REST fallback on cold buffer, got {fb1}."
            report.exit_code = EXIT_LOGIC_ERROR
            return report

        if seeded_sz < len(c1) or len(c1) == 0:
            report.status = "FAILED"
            report.failure_category = "WARMUP_SEEDING_FAILURE"
            report.failure_reason = f"Buffer auto-seeding failed: expected size >= {len(c1)}, got {seeded_sz}."
            report.exit_code = EXIT_LOGIC_ERROR
            return report

        # Step 5: Start WebSocket Connection & Wait for Streaming Readiness
        elapsed_so_far = time.monotonic() - session_start
        remaining_budget = max(1.0, timeout_limit - elapsed_so_far - 5.0)  # Reserve 5s for cleanup
        observe_duration = min(live_wait_seconds, remaining_budget)

        closed_candles_observed: list[Candle] = []
        forming_events_observed: list[Any] = []
        raw_events_observed: list[Any] = []

        # Connect and start runner
        try:
            await asyncio.wait_for(runtime.start(), timeout=min(8.0, remaining_budget))
        except asyncio.TimeoutError:
            report.status = "TIMEOUT"
            report.failure_category = "ENV_CONNECTION_TIMEOUT"
            report.failure_reason = f"WebSocket connection handshake timed out after {min(8.0, remaining_budget):.1f}s."
            report.exit_code = EXIT_ENV_TIMEOUT
            return report
        except Exception as ws_conn_err:
            report.status = "FAILED"
            report.failure_category = "ENV_CONNECTION_ERROR"
            report.failure_reason = f"Failed to connect to Binance WebSocket: {ws_conn_err}"
            report.exit_code = EXIT_ENV_TIMEOUT
            return report

        # Wait for WebSocket stream connection to establish and enter streaming state
        conn_wait_timeout = min(8.0, remaining_budget)
        t_wait_start = time.monotonic()
        ws_is_ready = False
        mgr_str = "UNKNOWN"
        sup_str = "UNKNOWN"
        while (time.monotonic() - t_wait_start) < conn_wait_timeout:
            mgr = runtime.stream_manager
            sup = getattr(mgr, "supervisor", None) if mgr else None
            sup_state = getattr(sup, "state", None) if sup else None
            sup_str = sup_state.value if hasattr(sup_state, "value") else str(sup_state or "")
            mgr_state = getattr(mgr, "state", None) if mgr else None
            mgr_str = mgr_state.value if hasattr(mgr_state, "value") else str(mgr_state or "")

            if sup_str == "STREAMING" or mgr_str in ("RUNNING", "STREAMING"):
                ws_is_ready = True
                report.ws_connected = True
                report.ws_stream_state = sup_str if sup_str in ("STREAMING", "RUNNING") else mgr_str
                break
            await asyncio.sleep(0.1)

        if not ws_is_ready:
            report.status = "TIMEOUT"
            report.failure_category = "ENV_CONNECTION_TIMEOUT"
            report.failure_reason = (
                f"WebSocket stream connection did not reach streaming state within {conn_wait_timeout:.1f}s "
                f"(stream state: '{mgr_str}', supervisor: '{sup_str}')."
            )
            report.exit_code = EXIT_ENV_TIMEOUT
            return report

        # Step 6: Verify Warm-Start Buffer Hit (Stream is now active)
        warm_limit = min(60, len(c1)) if c1 else 60
        c2 = provider.get_candles(active_symbol, norm_tf, limit=warm_limit, closed_only=True)
        m2 = provider.metrics
        req2 = m2.get("requests", 0)
        fb2 = m2.get("rest_fallbacks", 0)
        hits2 = m2.get("buffer_hits", 0)

        warmup_success = True
        warmup_err = None
        if hits2 <= hits1:
            warmup_success = False
            warmup_err = f"Warm retrieval failed to record buffer hit: hits1={hits1}, hits2={hits2}."
        elif fb2 > fb1:
            warmup_success = False
            warmup_err = f"Warm retrieval unexpectedly triggered REST fallback: fb1={fb1}, fb2={fb2}."

        report.warmup_metrics = WarmupMetrics(
            symbol=active_symbol,
            timeframe=norm_tf,
            initial_buffer_size=init_buf_sz,
            first_request_count=req1,
            first_fallbacks_count=fb1,
            first_buffer_hits=hits1,
            first_fallback_reasons=reasons1,
            seeded_buffer_size=seeded_sz,
            second_request_count=req2,
            second_fallbacks_count=fb2,
            second_buffer_hits=hits2,
            warmup_succeeded=warmup_success,
            error_message=warmup_err,
        )

        if not warmup_success:
            report.status = "FAILED"
            report.failure_category = "WARMUP_SEEDING_FAILURE"
            report.failure_reason = warmup_err
            report.exit_code = EXIT_LOGIC_ERROR
            return report

        mgr = runtime.stream_manager
        if mgr is not None:
            # Register listener to catch any closed candles completing in the window
            mgr.add_listener(closed_candles_observed.append)

            # Register listener for all incoming kline events (forming and finalized)
            def _on_kline_event(evt: Any) -> None:
                raw_events_observed.append(evt)
                if hasattr(evt, "is_closed") and not evt.is_closed:
                    forming_events_observed.append(evt)

            if hasattr(mgr, "add_event_listener"):
                mgr.add_event_listener(_on_kline_event)

            # Observe for requested duration
            t_obs_start = time.monotonic()
            while (time.monotonic() - t_obs_start) < observe_duration:
                # Check for overall deadline breach (reserve 5.0s for guaranteed cleanup)
                if (time.monotonic() - session_start) >= (timeout_limit - 5.0):
                    break
                await asyncio.sleep(0.5)

            # Inspect stream subscription & supervisor metrics
            sup = getattr(mgr, "supervisor", None) if mgr else None
            ws_client = getattr(runtime, "_ws_client", None) or (getattr(sup, "_client", None) if sup else None)

            # 1. Transport frames received
            t_frames = None
            if ws_client is not None:
                t_frames = getattr(ws_client, "transport_frames_received", None)
            if not isinstance(t_frames, int) or isinstance(t_frames, bool):
                if sup is not None:
                    t_frames = getattr(sup, "total_frames_received", None)
            if isinstance(t_frames, int) and not isinstance(t_frames, bool):
                report.transport_frames_received = t_frames

            # 2. Parsed kline events received
            key = (active_symbol, norm_tf)
            sub_info = mgr.get_subscription(active_symbol, norm_tf) if hasattr(mgr, "get_subscription") else None
            if sub_info is None and hasattr(mgr, "_subscriptions"):
                sub_info = mgr._subscriptions.get(key)

            sub_events = getattr(sub_info, "events_received", 0) if sub_info else 0
            if not isinstance(sub_events, int) or isinstance(sub_events, bool):
                sub_events = 0

            sup_events = getattr(sup, "total_events_received", 0) if sup else 0
            if not isinstance(sup_events, int) or isinstance(sup_events, bool):
                sup_events = 0

            report.raw_ws_events_received = max(len(raw_events_observed), sub_events, sup_events)

            # 3. Finalized candles observed
            report.finalized_ws_candles_observed = len(closed_candles_observed)

            # 4. Forming updates observed
            sup_forming = getattr(sup, "forming_candles_received", 0) if sup else 0
            if not isinstance(sup_forming, int) or isinstance(sup_forming, bool):
                sup_forming = 0

            report.forming_ws_candles_observed = max(
                len(forming_events_observed),
                sup_forming,
                max(0, report.raw_ws_events_received - report.finalized_ws_candles_observed),
            )

            # 5. Candles delivered to provider buffer
            prov = runtime.get_provider() if hasattr(runtime, "get_provider") else None
            if prov is not None and hasattr(prov, "buffer"):
                buf_sz_fn = getattr(prov.buffer, "size", None)
                if callable(buf_sz_fn):
                    sz_val = buf_sz_fn(active_symbol, norm_tf)
                    if isinstance(sz_val, int) and not isinstance(sz_val, bool):
                        report.candles_delivered_to_provider = sz_val

            # 6. Stream state & last event timestamp
            if sub_info is not None:
                st = getattr(sub_info, "state", None)
                report.ws_stream_state = getattr(st, "value", str(st or ""))
            else:
                st = getattr(mgr, "state", None)
                report.ws_stream_state = getattr(st, "value", str(st or ""))

            if sup is not None:
                last_t = getattr(sup, "_last_event_time", None)
                if isinstance(last_t, (int, float)) and not isinstance(last_t, bool):
                    report.ws_last_event_time = float(last_t)

        # Step 6: Candle Overlap & Agreement Check
        if closed_candles_observed:
            latest_closed_ws = closed_candles_observed[-1]
            # Fetch corresponding REST candle to compare
            try:
                rest_matching = rest_client.get_candles(
                    symbol=active_symbol,
                    timeframe=norm_tf,
                    limit=5,
                    closed_only=True,
                )
                match = next((c for c in rest_matching if c.open_time == latest_closed_ws.open_time), None)
                if match is not None:
                    o_diff = abs(match.open_price - latest_closed_ws.open_price)
                    c_diff = abs(match.close_price - latest_closed_ws.close_price)
                    h_diff = abs(match.high_price - latest_closed_ws.high_price)
                    l_diff = abs(match.low_price - latest_closed_ws.low_price)
                    v_diff = abs(match.volume - latest_closed_ws.volume)
                    is_match = max(o_diff, c_diff, h_diff, l_diff) < 0.01

                    report.candle_comparison_status = "MATCH" if is_match else "MISMATCH"
                    report.candle_comparison_details = {
                        "matched_open_time": match.open_time,
                        "open_diff": o_diff,
                        "close_diff": c_diff,
                        "high_diff": h_diff,
                        "low_diff": l_diff,
                        "volume_diff": v_diff,
                    }
                else:
                    report.candle_comparison_status = "NO_REST_COUNTERPART"
            except Exception as comp_err:
                report.candle_comparison_status = f"COMPARISON_ERROR: {comp_err}"
        else:
            report.candle_comparison_status = (
                "INSUFFICIENT_OVERLAP (0 closed 5m candles completed during window; "
                f"{report.forming_ws_candles_observed} forming updates observed)"
            )

        report.status = "SUCCESS"
        report.exit_code = EXIT_SUCCESS
        return report

    except asyncio.TimeoutError:
        report.status = "TIMEOUT"
        report.failure_category = "SESSION_TIMEOUT"
        report.failure_reason = f"Session overall deadline reached ({timeout_limit:.1f}s)."
        report.exit_code = EXIT_ENV_TIMEOUT
        return report
    except Exception as exc:
        report.status = "FAILED"
        report.failure_category = "UNHANDLED_EXCEPTION"
        report.failure_reason = str(exc)
        report.exit_code = EXIT_LOGIC_ERROR
        return report

    finally:
        # Step 7: Guaranteed Resource Cleanup Path
        t_clean_start = time.monotonic()
        elapsed_so_far = t_clean_start - session_start
        cleanup_budget = max(5.0, min(10.0, timeout_limit - elapsed_so_far - 0.2))

        if runtime is not None and hasattr(runtime, "stop") and callable(runtime.stop):
            try:
                await asyncio.wait_for(runtime.stop(), timeout=cleanup_budget)
            except Exception as r_err:
                err_detail = f"{type(r_err).__name__}: {r_err}".rstrip(": ")
                cleanup_errors.append(f"runtime.stop() failure: {err_detail}")

        if rest_client is not None and hasattr(rest_client, "close") and callable(rest_client.close):
            try:
                rest_client.close()
            except Exception as rc_err:
                err_detail = f"{type(rc_err).__name__}: {rc_err}".rstrip(": ")
                cleanup_errors.append(f"rest_client.close() failure: {err_detail}")

        report.clean_shutdown = len(cleanup_errors) == 0
        report.cleanup_errors = cleanup_errors
        report.actual_duration_seconds = time.monotonic() - session_start

        if cleanup_errors:
            report.status = "FAILED"
            report.failure_category = "RESOURCE_CLEANUP_FAILURE"
            report.failure_reason = f"Cleanup failed: {', '.join(cleanup_errors)}"
            report.exit_code = EXIT_LOGIC_ERROR


# ==============================================================================
# Reporting Formatter
# ==============================================================================

def print_validation_report(report: LiveValidationReport) -> None:
    """Print ASCII terminal report of the validation session."""
    print("\n" + "=" * 78)
    print("      LIVE SCANNER MARKET-DATA INTEGRATION VALIDATION REPORT (READ-ONLY) ")
    print("=" * 78)
    print(f" Status                      : {report.status}")
    print(f" Exit Code                   : {report.exit_code}")
    if report.failure_reason:
        print(f" Failure Reason ({report.failure_category}): {report.failure_reason}")
    print(f" Symbol Evaluated            : {report.symbol}")
    print(f" Candlestick Timeframe       : {report.timeframe}")
    print(f" Dynamic Discovery Count     : {report.total_eligible_discovered} eligible pairs")
    print(f" Discovery Duration          : {report.discovery_duration_seconds:.2f}s")
    print("-" * 78)

    print(">>> 1. REST WARM-UP & BUFFER SEEDING:")
    wm = report.warmup_metrics
    if wm is not None:
        print(f"   Initial Buffer Size       : {wm.initial_buffer_size}")
        print(f"   First Retrieval (Cold)    : {wm.first_request_count} reqs, {wm.first_fallbacks_count} REST fallbacks, {wm.first_buffer_hits} hits")
        print(f"   Fallback Reasons          : {wm.first_fallback_reasons}")
        print(f"   Auto-Seeded Buffer Size   : {wm.seeded_buffer_size}")
        print(f"   Second Retrieval (Warm)   : {wm.second_request_count} reqs, {wm.second_fallbacks_count} REST fallbacks, {wm.second_buffer_hits} hits")
        print(f"   Warm-Up Verification      : {'PASSED' if wm.warmup_succeeded else 'FAILED'}")
    else:
        print("   Warm-Up Verification      : SKIPPED (Discovery failed)")

    print("\n>>> 2. WEBSOCKET SUBSCRIPTION & STREAMING:")
    print(f"   Stream Identifier         : {report.stream_name}")
    print(f"   Timeframe Match (5m)      : {'CONFIRMED (5m)' if report.subscription_timeframe_matches else 'FAILED'}")
    print(f"   WebSocket Connected       : {'YES' if report.ws_connected else 'NO'}")
    print(f"   Stream Manager State      : {report.ws_stream_state}")
    if report.ws_last_event_time is not None:
        print(f"   Last Transport Event Time : {report.ws_last_event_time:.3f}")
    print(f"   Transport Frames Received : {report.transport_frames_received}")
    print(f"   Raw Kline Events Received : {report.raw_ws_events_received}")
    print(f"   Forming Updates Observed  : {report.forming_ws_candles_observed}")
    print(f"   Finalized Candles Closed  : {report.finalized_ws_candles_observed}")
    print(f"   Candles Delivered Buffer  : {report.candles_delivered_to_provider}")

    print("\n>>> 3. CANDLE OVERLAP & COMPARISON:")
    print(f"   Historical REST Candles   : {report.historical_rest_candles_count}")
    print(f"   Comparison Status         : {report.candle_comparison_status}")
    if report.candle_comparison_details:
        print(f"   Comparison Details        : {report.candle_comparison_details}")

    print("\n>>> 4. LIFECYCLE & CLEANUP:")
    print(f"   Total Session Duration    : {report.actual_duration_seconds:.2f}s (Budget: 25.0s)")
    print(f"   Clean Shutdown            : {'YES' if report.clean_shutdown else 'NO'}")
    if report.cleanup_errors:
        print(f"   Cleanup Errors            : {report.cleanup_errors}")
    print("=" * 78 + "\n")


# ==============================================================================
# CLI Entry Point
# ==============================================================================

async def async_main(argv: Sequence[str] | None = None) -> int:
    """Async CLI entry point."""
    parser = argparse.ArgumentParser(
        description="Controlled, bounded live market-data validation for crypto_signal_bot"
    )
    parser.add_argument(
        "--symbol",
        default=None,
        help="Optional explicit symbol override (defaults to 1 randomly discovered pair)",
    )
    parser.add_argument(
        "--timeframe",
        default="5m",
        help="Candlestick timeframe (default: 5m)",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=25.0,
        help="Strict session timeout in seconds (default and max: 25.0)",
    )
    parser.add_argument(
        "--live-wait-seconds",
        type=float,
        default=10.0,
        help="Duration in seconds to observe live WebSocket stream events (default: 10.0)",
    )
    parser.add_argument(
        "--json-out",
        default="",
        help="Optional path to output structured JSON report",
    )

    args = parser.parse_args(argv)

    report = await run_live_validation(
        symbol_override=args.symbol,
        timeframe=args.timeframe,
        timeout_seconds=args.timeout,
        live_wait_seconds=args.live_wait_seconds,
    )

    print_validation_report(report)

    if args.json_out:
        try:
            with open(args.json_out, "w", encoding="utf-8") as f:
                json.dump(report.to_dict(), f, indent=2)
            print(f"[REPORT] Saved JSON metrics to '{args.json_out}'.")
        except Exception as io_err:
            print(f"[WARNING] Failed to write JSON output: {io_err}", file=sys.stderr)

    return report.exit_code


def main(argv: Sequence[str] | None = None) -> int:
    """Synchronous entry point."""
    return asyncio.run(async_main(argv))


if __name__ == "__main__":
    sys.exit(main())
