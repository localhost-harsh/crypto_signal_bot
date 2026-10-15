"""Controlled, standalone live validator for closed-candle WebSocket vs REST parity.

Validates finalized 1-minute candlestick OHLCV parity on public Binance Spot:
1. Dynamic discovery of 1 random eligible Binance Spot USDT pair (no hardcoded BTC/ETH).
2. Subscription to exact <symbol>@kline_1m stream.
3. Strict gating: ignores forming candles and waits for genuine finalized (is_closed=True) event.
4. Immediate retrieval of matching public REST kline by exact open_time.
5. Precision-safe Decimal comparison of open, high, low, close, and volume.
6. Guaranteed resource teardown in finally block within strict timeout budget (<= 75s).
7. Honest outcome reporting (PASS, MISMATCH, NO_FINALIZED_CANDLE, REST_COMPARISON_FAILED, WEBSOCKET_FAILED, CLEANUP_FAILED).

Safety Invariants:
- Zero scanner execution: Never invokes MarketScanner or ScannerRunner.
- Zero persistence: Never opens, queries, writes, or migrates forward_tracking.db or state files.
- Zero Telegram: Never sends notifications or commands.
- Zero trading: Never accesses private endpoints, API keys, or executes trades.
"""

from __future__ import annotations

import argparse
import asyncio
from dataclasses import dataclass, field
from decimal import Decimal
import json
import logging
import math
import os
import sys
import time
from typing import Any, Sequence

# Ensure workspace root is in sys.path
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from src.candlestick import (
    Candle,
    CandlestickClient,
    validate_symbol,
    validate_timeframe,
)
from src.config import AppConfig
from src.market_data import MarketDataError, ValidationError
from src.market_discovery import (
    MarketDiscoveryConfig,
    MarketDiscoveryService,
)
from src.unified_market_data import (
    MarketDataMode,
    UnifiedMarketDataConfig,
)
from src.websocket_client import (
    BinanceWebSocketClient,
    WebSocketConfig,
)
from src.websocket_runtime import (
    WebSocketRuntime,
    WebSocketRuntimeConfig,
)

logger = logging.getLogger("validate_closed_candle_parity")

EXIT_SUCCESS = 0
EXIT_FAILURE = 1
EXIT_ENV_TIMEOUT = 2


# ==============================================================================
# Telemetry & Report Dataclass
# ==============================================================================

@dataclass
class ClosedCandleParityReport:
    """Comprehensive diagnostic report from the closed-candle parity validation."""

    status: str = "FAILED"
    exit_code: int = EXIT_FAILURE
    failure_category: str = "UNKNOWN"
    failure_reason: str | None = None
    symbol: str = "UNKNOWN"
    timeframe: str = "1m"
    total_eligible_discovered: int = 0
    discovery_duration_seconds: float = 0.0
    stream_name: str = ""
    ws_connected: bool = False
    ws_stream_state: str = "UNKNOWN"
    transport_frames_received: int = 0
    raw_ws_events_received: int = 0
    forming_ws_candles_observed: int = 0
    finalized_ws_candles_observed: int = 0
    ws_candle_open_time: int | None = None
    rest_candle_open_time: int | None = None
    ws_candle: dict[str, Any] | None = None
    rest_candle: dict[str, Any] | None = None
    deltas: dict[str, str] = field(default_factory=dict)
    parity_verdict: str = "PENDING"
    actual_duration_seconds: float = 0.0
    clean_shutdown: bool = False
    cleanup_errors: list[str] = field(default_factory=list)
    provenance: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        """Convert report to dictionary for JSON serialization."""
        return {
            "status": self.status,
            "exit_code": self.exit_code,
            "failure_category": self.failure_category,
            "failure_reason": self.failure_reason,
            "symbol": self.symbol,
            "timeframe": self.timeframe,
            "total_eligible_discovered": self.total_eligible_discovered,
            "discovery_duration_seconds": round(self.discovery_duration_seconds, 2),
            "stream_name": self.stream_name,
            "ws_connected": self.ws_connected,
            "ws_stream_state": self.ws_stream_state,
            "transport_frames_received": self.transport_frames_received,
            "raw_ws_events_received": self.raw_ws_events_received,
            "forming_ws_candles_observed": self.forming_ws_candles_observed,
            "finalized_ws_candles_observed": self.finalized_ws_candles_observed,
            "ws_candle_open_time": self.ws_candle_open_time,
            "rest_candle_open_time": self.rest_candle_open_time,
            "ws_candle": self.ws_candle,
            "rest_candle": self.rest_candle,
            "deltas": self.deltas,
            "parity_verdict": self.parity_verdict,
            "actual_duration_seconds": round(self.actual_duration_seconds, 2),
            "clean_shutdown": self.clean_shutdown,
            "cleanup_errors": self.cleanup_errors,
            "provenance": self.provenance,
        }


# ==============================================================================
# Helper Functions
# ==============================================================================

def candle_to_dict(candle: Candle) -> dict[str, Any]:
    """Convert Candle instance to dictionary representation."""
    return {
        "symbol": candle.symbol,
        "timeframe": candle.timeframe,
        "open_time": candle.open_time,
        "close_time": candle.close_time,
        "open": candle.open_price,
        "high": candle.high_price,
        "low": candle.low_price,
        "close": candle.close_price,
        "volume": candle.volume,
        "is_closed": candle.is_closed,
    }


def compare_candles(
    ws_candle: Candle,
    rest_candle: Candle,
) -> tuple[bool, dict[str, str], str]:
    """Compare WebSocket candle and REST candle with exact Decimal representation.

    Returns:
        (is_parity, deltas_dict, verdict_string)
    """
    if ws_candle.symbol != rest_candle.symbol:
        return False, {}, f"Symbol mismatch: {ws_candle.symbol} vs {rest_candle.symbol}"
    if ws_candle.timeframe != rest_candle.timeframe:
        return False, {}, f"Timeframe mismatch: {ws_candle.timeframe} vs {rest_candle.timeframe}"
    if ws_candle.open_time != rest_candle.open_time:
        return False, {}, f"Open time mismatch: {ws_candle.open_time} vs {rest_candle.open_time}"

    ws_o = Decimal(str(ws_candle.open_price))
    ws_h = Decimal(str(ws_candle.high_price))
    ws_l = Decimal(str(ws_candle.low_price))
    ws_c = Decimal(str(ws_candle.close_price))
    ws_v = Decimal(str(ws_candle.volume))

    rest_o = Decimal(str(rest_candle.open_price))
    rest_h = Decimal(str(rest_candle.high_price))
    rest_l = Decimal(str(rest_candle.low_price))
    rest_c = Decimal(str(rest_candle.close_price))
    rest_v = Decimal(str(rest_candle.volume))

    delta_o = abs(ws_o - rest_o)
    delta_h = abs(ws_h - rest_h)
    delta_l = abs(ws_l - rest_l)
    delta_c = abs(ws_c - rest_c)
    delta_v = abs(ws_v - rest_v)
    delta_t = abs(ws_candle.close_time - rest_candle.close_time)

    deltas = {
        "open_delta": "0" if delta_o == Decimal("0") else str(delta_o),
        "high_delta": "0" if delta_h == Decimal("0") else str(delta_h),
        "low_delta": "0" if delta_l == Decimal("0") else str(delta_l),
        "close_delta": "0" if delta_c == Decimal("0") else str(delta_c),
        "volume_delta": "0" if delta_v == Decimal("0") else str(delta_v),
        "close_time_delta_ms": str(delta_t),
    }

    # Exact equality across all fields
    is_parity = (
        delta_o == Decimal("0")
        and delta_h == Decimal("0")
        and delta_l == Decimal("0")
        and delta_c == Decimal("0")
        and delta_v == Decimal("0")
        and delta_t == 0
    )

    verdict = "PASS" if is_parity else "MISMATCH"
    return is_parity, deltas, verdict


def discover_one_random_symbol(
    discovery_service: MarketDiscoveryService,
    quote_asset: str = "USDT",
) -> tuple[str, int, float]:
    """Discover one random eligible spot pair without static fallbacks."""
    t0 = time.monotonic()
    random_symbols = discovery_service.get_random_symbols(count=1, force_refresh=True)
    dur = time.monotonic() - t0

    if not random_symbols:
        raise ValidationError(
            f"Market discovery returned 0 eligible {quote_asset} pairs. "
            "Failing cleanly without substituting static symbols."
        )

    summary = discovery_service.get_summary()
    eligible_count = summary.get("eligible_markets", len(random_symbols))
    return random_symbols[0], eligible_count, dur


# ==============================================================================
# Core Validation Orchestrator
# ==============================================================================

async def run_closed_candle_parity_validation(
    *,
    symbol_override: str | None = None,
    timeframe: str = "1m",
    timeout_seconds: float = 75.0,
    discovery_service: MarketDiscoveryService | None = None,
    app_config: AppConfig | None = None,
    rest_client: CandlestickClient | None = None,
    runtime: WebSocketRuntime | None = None,
) -> ClosedCandleParityReport:
    """Execute bounded 1-minute WebSocket vs REST closed-candle parity check."""
    session_start = time.monotonic()
    timeout_limit = min(float(timeout_seconds), 75.0)

    cfg = app_config or AppConfig()
    norm_tf = validate_timeframe(timeframe)
    if norm_tf != "1m":
        raise ValidationError(f"Target timeframe must be '1m', got {norm_tf!r}.")

    cleanup_errors: list[str] = []
    own_rest_client = False
    own_runtime = False

    active_symbol = symbol_override
    discovery_dur = 0.0
    eligible_count = 0

    report = ClosedCandleParityReport(
        symbol=active_symbol or "UNKNOWN",
        timeframe=norm_tf,
    )

    try:
        # Step 1: Dynamic Market Discovery (if not overridden)
        if active_symbol is None:
            if discovery_service is None:
                disc_cfg = MarketDiscoveryConfig(
                    quote_asset=getattr(cfg, "discovery_quote_asset", "USDT"),
                    min_24h_volume=getattr(cfg, "discovery_min_24h_volume", 100_000.0),
                    refresh_interval_seconds=getattr(cfg, "discovery_refresh_interval_seconds", 3600.0),
                    batch_size=getattr(cfg, "discovery_batch_size", 50),
                    exclude_leveraged=getattr(cfg, "discovery_exclude_leveraged", True),
                    exclude_stablecoins=getattr(cfg, "discovery_exclude_stablecoins", True),
                )
                discovery_service = MarketDiscoveryService(config=disc_cfg)

            try:
                active_symbol, eligible_count, discovery_dur = discover_one_random_symbol(
                    discovery_service,
                    quote_asset=getattr(cfg, "discovery_quote_asset", "USDT"),
                )
            except Exception as disc_err:
                report.status = "WEBSOCKET_FAILED"
                report.failure_category = "DISCOVERY_FAILURE"
                report.failure_reason = f"Market discovery failed: {disc_err}"
                report.exit_code = EXIT_FAILURE
                return report

        report.symbol = active_symbol
        report.total_eligible_discovered = eligible_count
        report.discovery_duration_seconds = discovery_dur

        # Step 2: Initialize REST Client
        if rest_client is None:
            rest_client = CandlestickClient(config=cfg)
            own_rest_client = True

        # Step 3: Configure WebSocket Runtime for 1m stream
        expected_stream = f"{active_symbol.lower()}@kline_{norm_tf}"
        report.stream_name = expected_stream

        if runtime is None:
            runtime_cfg = WebSocketRuntimeConfig(
                enabled=True,
                mode=MarketDataMode.WS_PRIMARY_WITH_REST_FALLBACK,
                symbols=(active_symbol,),
                timeframes=(norm_tf,),
                max_buffer_capacity=getattr(cfg, "ws_max_buffer_capacity", 500),
                queue_maxsize=getattr(cfg, "ws_queue_maxsize", 1000),
                max_reconnect_attempts=getattr(cfg, "ws_max_reconnect_attempts", 10),
                heartbeat_interval_seconds=getattr(cfg, "ws_heartbeat_interval_seconds", 30.0),
                idle_timeout_seconds=getattr(cfg, "ws_idle_timeout_seconds", 60.0),
                rest_recovery_timeout_seconds=getattr(cfg, "ws_rest_recovery_timeout_seconds", 10.0),
                rest_recovery_max_candles=getattr(cfg, "ws_rest_recovery_max_candles", 1000),
                auto_seed_on_fallback=True,
                timeframe_aware_freshness=True,
                max_age_seconds=getattr(cfg, "market_data_freshness_max_age_seconds", 300.0),
            )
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

        closed_ws_candles: list[Candle] = []
        raw_events: list[Any] = []
        forming_events: list[Any] = []

        # Step 4: Start WebSocket Runtime
        cleanup_reserve = min(5.0, max(0.5, timeout_limit * 0.1))
        elapsed_so_far = time.monotonic() - session_start
        remaining_budget = max(1.0, timeout_limit - elapsed_so_far - cleanup_reserve)

        try:
            await asyncio.wait_for(runtime.start(), timeout=min(10.0, remaining_budget))
        except asyncio.TimeoutError:
            report.status = "WEBSOCKET_FAILED"
            report.failure_category = "ENV_CONNECTION_TIMEOUT"
            report.failure_reason = "WebSocket connection handshake timed out."
            report.exit_code = EXIT_ENV_TIMEOUT
            return report
        except Exception as ws_err:
            report.status = "WEBSOCKET_FAILED"
            report.failure_category = "ENV_CONNECTION_ERROR"
            report.failure_reason = f"WebSocket connection failed: {ws_err}"
            report.exit_code = EXIT_FAILURE
            return report

        mgr = runtime.stream_manager
        if mgr is not None:
            # Register listener for finalized closed candles
            def _on_closed_candle(candle: Candle) -> None:
                if (
                    isinstance(candle, Candle)
                    and candle.is_closed
                    and candle.symbol == active_symbol
                    and candle.timeframe == norm_tf
                ):
                    closed_ws_candles.append(candle)

            mgr.add_listener(_on_closed_candle)

            # Register listener for raw events to track transport & forming telemetry
            def _on_raw_event(evt: Any) -> None:
                raw_events.append(evt)
                evt_sym = getattr(evt, "symbol", None)
                evt_int = getattr(evt, "interval", None)
                if evt_sym and evt_sym != active_symbol:
                    return
                if evt_int and evt_int != norm_tf:
                    return
                if hasattr(evt, "is_closed") and not evt.is_closed:
                    forming_events.append(evt)

            if hasattr(mgr, "add_event_listener"):
                mgr.add_event_listener(_on_raw_event)

        # Wait for streaming readiness
        conn_timeout = min(10.0, remaining_budget)
        t_wait_start = time.monotonic()
        ws_ready = False
        mgr_str = "UNKNOWN"
        sup_str = "UNKNOWN"
        while (time.monotonic() - t_wait_start) < conn_timeout:
            mgr = runtime.stream_manager
            sup = getattr(mgr, "supervisor", None) if mgr else None
            sup_state = getattr(sup, "state", None) if sup else None
            sup_str = sup_state.value if hasattr(sup_state, "value") else str(sup_state or "")
            mgr_state = getattr(mgr, "state", None) if mgr else None
            mgr_str = mgr_state.value if hasattr(mgr_state, "value") else str(mgr_state or "")

            if sup_str in ("STREAMING", "RUNNING") or mgr_str in ("RUNNING", "STREAMING"):
                ws_ready = True
                report.ws_connected = True
                report.ws_stream_state = sup_str if sup_str in ("STREAMING", "RUNNING") else mgr_str
                break
            await asyncio.sleep(0.1)

        if not ws_ready:
            report.status = "WEBSOCKET_FAILED"
            report.failure_category = "STREAM_NOT_READY"
            report.failure_reason = f"Stream failed to reach streaming state (mgr: {mgr_str}, sup: {sup_str})."
            report.exit_code = EXIT_FAILURE
            return report

        # Step 5: Bounded Observation Loop for Finalized Candle
        obs_deadline = session_start + timeout_limit - cleanup_reserve
        while time.monotonic() < obs_deadline:
            if closed_ws_candles:
                break
            await asyncio.sleep(0.05)

        # Inspect stream telemetry
        sup = getattr(mgr, "supervisor", None) if mgr else None
        ws_client = getattr(runtime, "_ws_client", None) or (getattr(sup, "_client", None) if sup else None)
        t_frames = getattr(ws_client, "transport_frames_received", None) if ws_client else None
        if not isinstance(t_frames, int) or isinstance(t_frames, bool):
            t_frames = getattr(sup, "total_frames_received", 0) if sup else 0
        report.transport_frames_received = t_frames if isinstance(t_frames, int) and not isinstance(t_frames, bool) else 0

        sup_events = getattr(sup, "total_events_received", 0) if sup else 0
        report.raw_ws_events_received = max(len(raw_events), sup_events if isinstance(sup_events, int) else 0)

        sup_forming = getattr(sup, "forming_candles_received", 0) if sup else 0
        report.forming_ws_candles_observed = max(len(forming_events), sup_forming if isinstance(sup_forming, int) else 0)
        report.finalized_ws_candles_observed = len(closed_ws_candles)

        # Step 6: Evaluate Finalized Candle vs REST
        if not closed_ws_candles:
            report.status = "NO_FINALIZED_CANDLE"
            report.failure_category = "NO_FINALIZED_CANDLE"
            report.failure_reason = (
                f"No finalized 1m candle received within observation window "
                f"({report.forming_ws_candles_observed} forming events observed)."
            )
            report.parity_verdict = "NO_FINALIZED_CANDLE"
            report.exit_code = EXIT_FAILURE
            return report

        ws_finalized = closed_ws_candles[0]
        report.ws_candle_open_time = ws_finalized.open_time
        report.ws_candle = candle_to_dict(ws_finalized)

        # Retrieve matching REST candle (retry up to 4 times with 0.5s pause to ensure exchange REST indexing)
        matching_rest: Candle | None = None
        rest_err: str | None = None
        for _ in range(4):
            try:
                rest_candles = rest_client.get_candles(
                    symbol=active_symbol,
                    timeframe=norm_tf,
                    limit=5,
                    closed_only=True,
                    force_refresh=True,
                )
                matching_rest = next(
                    (c for c in rest_candles if c.open_time == ws_finalized.open_time and c.is_closed),
                    None,
                )
                if matching_rest is not None:
                    break
            except Exception as r_exc:
                rest_err = str(r_exc)
            await asyncio.sleep(0.5)

        if matching_rest is None:
            report.status = "REST_COMPARISON_FAILED"
            report.failure_category = "REST_COMPARISON_FAILED"
            report.failure_reason = (
                rest_err or f"No REST candle found matching exact open_time {ws_finalized.open_time}."
            )
            report.parity_verdict = "REST_COMPARISON_FAILED"
            report.exit_code = EXIT_FAILURE
            return report

        report.rest_candle_open_time = matching_rest.open_time
        report.rest_candle = candle_to_dict(matching_rest)

        # Step 7: Precision-Safe Exact Parity Comparison
        is_parity, deltas, verdict = compare_candles(ws_finalized, matching_rest)
        report.deltas = deltas
        report.parity_verdict = verdict
        report.provenance = {
            "websocket_provenance": "Live Binance WebSocket kline stream via MultiSymbolStreamManager listener",
            "rest_provenance": "Direct Binance REST API endpoint /api/v3/klines via CandlestickClient",
            "independent_sources": True,
            "buffer_self_comparison_prevented": True,
        }

        if is_parity:
            report.status = "PASS"
            report.exit_code = EXIT_SUCCESS
            report.failure_category = "NONE"
            report.failure_reason = None
        else:
            report.status = "MISMATCH"
            report.failure_category = "OHLCV_MISMATCH"
            report.failure_reason = f"Disparities detected between WebSocket and REST: {deltas}"
            report.exit_code = EXIT_FAILURE

        return report

    except asyncio.TimeoutError:
        report.status = "WEBSOCKET_FAILED"
        report.failure_category = "SESSION_TIMEOUT"
        report.failure_reason = f"Overall session timeout reached ({timeout_limit:.1f}s)."
        report.exit_code = EXIT_ENV_TIMEOUT
        return report
    except Exception as exc:
        report.status = "WEBSOCKET_FAILED"
        report.failure_category = "UNHANDLED_EXCEPTION"
        report.failure_reason = str(exc)
        report.exit_code = EXIT_FAILURE
        return report

    finally:
        # Step 8: Guaranteed Teardown Path with Bounded Budget
        cleanup_budget = max(4.0, min(8.0, timeout_limit - (time.monotonic() - session_start) - 0.2))

        if runtime is not None and hasattr(runtime, "stop") and callable(runtime.stop):
            try:
                await asyncio.wait_for(runtime.stop(), timeout=cleanup_budget)
            except Exception as r_err:
                err_detail = f"{type(r_err).__name__}: {r_err}".rstrip(": ")
                cleanup_errors.append(f"runtime.stop() failure: {err_detail}")

        if own_rest_client and rest_client is not None and hasattr(rest_client, "close") and callable(rest_client.close):
            try:
                rest_client.close()
            except Exception as rc_err:
                err_detail = f"{type(rc_err).__name__}: {rc_err}".rstrip(": ")
                cleanup_errors.append(f"rest_client.close() failure: {err_detail}")

        report.clean_shutdown = len(cleanup_errors) == 0
        report.cleanup_errors = cleanup_errors
        report.actual_duration_seconds = time.monotonic() - session_start

        if cleanup_errors:
            report.status = "CLEANUP_FAILED"
            report.failure_category = "RESOURCE_CLEANUP_FAILURE"
            report.failure_reason = f"Cleanup failed: {', '.join(cleanup_errors)}"
            report.exit_code = EXIT_FAILURE


# ==============================================================================
# Reporting Formatter
# ==============================================================================

def print_parity_report(report: ClosedCandleParityReport) -> None:
    """Print ASCII terminal report of the parity validation session."""
    print("\n" + "=" * 78)
    print("      CLOSED-CANDLE WEBSOCKET VS REST PARITY VALIDATION REPORT ")
    print("=" * 78)
    print(f" Status                      : {report.status}")
    print(f" Exit Code                   : {report.exit_code}")
    print(f" Parity Verdict              : {report.parity_verdict}")
    if report.failure_reason:
        print(f" Failure Reason ({report.failure_category}): {report.failure_reason}")
    print(f" Symbol Evaluated            : {report.symbol}")
    print(f" Timeframe                   : {report.timeframe}")
    print(f" Eligible Markets Discovered : {report.total_eligible_discovered}")
    print(f" WebSocket Stream Name       : {report.stream_name}")
    print(f" WS Connected / Stream State : {report.ws_connected} ({report.ws_stream_state})")
    print(f" Transport Frames Received   : {report.transport_frames_received}")
    print(f" Raw WS Events Received      : {report.raw_ws_events_received}")
    print(f" Forming WS Candles Observed : {report.forming_ws_candles_observed}")
    print(f" Finalized WS Candles        : {report.finalized_ws_candles_observed}")
    print(f" WS Open Time                : {report.ws_candle_open_time}")
    print(f" REST Open Time              : {report.rest_candle_open_time}")

    if report.ws_candle and report.rest_candle:
        print("-" * 78)
        print(" CANDLE OHLCV COMPARISON (DECIMAL EXACT):")
        print(f"  Field    | WebSocket Value         | REST Value              | Absolute Delta")
        print(f"  ---------+-------------------------+-------------------------+---------------")
        for fld in ("open", "high", "low", "close", "volume"):
            ws_val = report.ws_candle.get(fld)
            rst_val = report.rest_candle.get(fld)
            d_val = report.deltas.get(f"{fld}_delta", "N/A")
            print(f"  {fld:<8} | {str(ws_val):<23} | {str(rst_val):<23} | {str(d_val)}")
        print(f"  close_t  | {report.ws_candle.get('close_time')}           | {report.rest_candle.get('close_time')}           | {report.deltas.get('close_time_delta_ms')} ms")
        print("-" * 78)

    print(f" Clean Shutdown              : {report.clean_shutdown}")
    if report.cleanup_errors:
        print(f" Cleanup Errors              : {report.cleanup_errors}")
    print(f" Total Elapsed Duration      : {report.actual_duration_seconds:.2f}s")
    print("=" * 78 + "\n")


# ==============================================================================
# CLI Entry Point
# ==============================================================================

def main(argv: Sequence[str] | None = None) -> int:
    """CLI entry point for validate_closed_candle_parity.py."""
    parser = argparse.ArgumentParser(
        description="Controlled, bounded live validator for closed-candle WebSocket vs REST parity.",
    )
    parser.add_argument(
        "--symbol",
        type=str,
        default=None,
        help="Optional specific symbol override (default: dynamic random discovery).",
    )
    parser.add_argument(
        "--timeframe",
        type=str,
        default="1m",
        help="Target candlestick timeframe (default: '1m'). Must be '1m'.",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=75.0,
        help="Strict maximum execution timeout in seconds (default: 75.0s, max: 75.0s).",
    )
    parser.add_argument(
        "--json-out",
        type=str,
        default="scratch/closed_candle_parity_report.json",
        help="Destination path for JSON diagnostic report artifact.",
    )

    args = parser.parse_args(argv)

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )

    try:
        report = asyncio.run(
            run_closed_candle_parity_validation(
                symbol_override=args.symbol,
                timeframe=args.timeframe,
                timeout_seconds=args.timeout,
            )
        )
    except Exception as exc:
        logger.error("Fatal runner error: %s", exc)
        return EXIT_FAILURE

    print_parity_report(report)

    # Save JSON report
    if args.json_out:
        out_path = os.path.abspath(args.json_out)
        os.makedirs(os.path.dirname(out_path), exist_ok=True)
        with open(out_path, "w", encoding="utf-8") as f:
            json.dump(report.to_dict(), f, indent=2)
        logger.info("JSON report saved to: %s", out_path)

    return report.exit_code


if __name__ == "__main__":
    sys.exit(main())
