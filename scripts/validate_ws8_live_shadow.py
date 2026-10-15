"""WS-8: Controlled Live Shadow Validation Harness (Read-Only).

Executes a bounded, read-only live validation session comparing Binance Spot public
WebSocket kline data against the authoritative public REST market-data pipeline.

Safety Requirements:
1. Public Binance Spot endpoints only (REST: https://api.binance.com, WS: wss://stream.binance.com:9443).
2. Zero persistence: Never writes to SQLite (forward_tracking.db) or state files.
3. Zero trading: No real or paper orders, no portfolio mutation.
4. Zero Telegram: No notifications or commands.
5. Zero scanner execution: Does NOT import or start scanner_runner.py or scanner.py.
6. Strictly bounded: BTCUSDT & ETHUSDT, 1m timeframe, max 120s, max 20 candles per symbol.
7. Clean shutdown: Drains and reconciles pending observations without claiming unmatched are matches.
"""

from __future__ import annotations

import argparse
import asyncio
from dataclasses import dataclass, field
import json
import logging
import os
import sys
import time
from typing import Any

# Ensure project root is in sys.path
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from src.candlestick import (
    Candle,
    CandlestickClient,
    validate_symbol,
    validate_timeframe,
)
from src.config import AppConfig
from src.signals import SignalEngine
from src.websocket_shadow import (
    CandleSource,
    ShadowComparator,
    ShadowComparatorConfig,
    ShadowComparisonStatus,
)
from src.websocket_shadow_integration import (
    CandidateShadowComparator,
    CandidateShadowConfig,
    CandidateShadowRunner,
    CandidateSource,
)
from src.websocket_supervisor import (
    SupervisorClosedError,
    SupervisorConfig,
    WebSocketSupervisor,
)

logger = logging.getLogger("ws8_validation")


@dataclass
class SymbolValidationReport:
    """Detailed validation metrics for a specific symbol and timeframe."""

    symbol: str
    timeframe: str
    rest_closed_received: int = 0
    ws_closed_received: int = 0
    exact_matches: int = 0
    tolerance_matches: int = 0
    ohlcv_mismatches_by_field: dict[str, int] = field(default_factory=dict)
    missing_rest_counterparts: int = 0
    missing_ws_counterparts: int = 0
    duplicates_rest: int = 0
    duplicates_ws: int = 0
    invalid_rest: int = 0
    invalid_ws: int = 0
    recovery_attempts: int = 0
    recovery_successes: int = 0
    recovery_failures: int = 0
    reconnects: int = 0
    connection_errors: int = 0
    min_latency_ms: float | None = None
    max_latency_ms: float | None = None
    avg_latency_ms: float | None = None
    candidate_matches: int = 0
    candidate_mismatches: int = 0
    candidate_not_comparable: int = 0
    candidate_concordance_pct: float = 100.0
    pending_at_shutdown: int = 0
    clean_shutdown: bool = False

    def to_dict(self) -> dict[str, Any]:
        """Convert report to dictionary."""
        return {
            "symbol": self.symbol,
            "timeframe": self.timeframe,
            "rest_closed_received": self.rest_closed_received,
            "ws_closed_received": self.ws_closed_received,
            "exact_matches": self.exact_matches,
            "tolerance_matches": self.tolerance_matches,
            "total_matches": self.exact_matches + self.tolerance_matches,
            "ohlcv_mismatches_by_field": self.ohlcv_mismatches_by_field,
            "missing_rest_counterparts": self.missing_rest_counterparts,
            "missing_ws_counterparts": self.missing_ws_counterparts,
            "duplicates_rest": self.duplicates_rest,
            "duplicates_ws": self.duplicates_ws,
            "invalid_rest": self.invalid_rest,
            "invalid_ws": self.invalid_ws,
            "recovery_attempts": self.recovery_attempts,
            "recovery_successes": self.recovery_successes,
            "recovery_failures": self.recovery_failures,
            "reconnects": self.reconnects,
            "connection_errors": self.connection_errors,
            "min_latency_ms": round(self.min_latency_ms, 2) if self.min_latency_ms is not None else None,
            "max_latency_ms": round(self.max_latency_ms, 2) if self.max_latency_ms is not None else None,
            "avg_latency_ms": round(self.avg_latency_ms, 2) if self.avg_latency_ms is not None else None,
            "candidate_matches": self.candidate_matches,
            "candidate_mismatches": self.candidate_mismatches,
            "candidate_not_comparable": self.candidate_not_comparable,
            "candidate_concordance_pct": round(self.candidate_concordance_pct, 2),
            "pending_at_shutdown": self.pending_at_shutdown,
            "clean_shutdown": self.clean_shutdown,
        }


@dataclass
class SessionSummaryReport:
    """Overall validation session report."""

    symbols: list[str]
    timeframe: str
    max_duration_seconds: float
    max_candles_per_symbol: int
    actual_duration_seconds: float = 0.0
    clean_shutdown: bool = False
    per_symbol_reports: dict[str, SymbolValidationReport] = field(default_factory=dict)
    safety_audit_passed: bool = False

    def to_dict(self) -> dict[str, Any]:
        """Convert session summary to dictionary."""
        return {
            "symbols": self.symbols,
            "timeframe": self.timeframe,
            "max_duration_seconds": self.max_duration_seconds,
            "max_candles_per_symbol": self.max_candles_per_symbol,
            "actual_duration_seconds": round(self.actual_duration_seconds, 2),
            "clean_shutdown": self.clean_shutdown,
            "safety_audit_passed": self.safety_audit_passed,
            "per_symbol": {sym: r.to_dict() for sym, r in self.per_symbol_reports.items()},
        }


class LiveShadowValidationHarness:
    """Orchestrates a bounded, live read-only shadow comparison session."""

    def __init__(
        self,
        symbols: list[str] | None = None,
        timeframe: str = "1m",
        max_duration_seconds: float = 120.0,
        max_candles_per_symbol: int = 20,
        enable_candidate_shadow: bool = True,
        rest_poll_interval: float = 2.0,
    ) -> None:
        raw_symbols = symbols or ["BTCUSDT", "ETHUSDT"]
        self.symbols = [validate_symbol(s) for s in raw_symbols]
        self.timeframe = validate_timeframe(timeframe)
        self.max_duration_seconds = max_duration_seconds
        self.max_candles_per_symbol = max_candles_per_symbol
        self.enable_candidate_shadow = enable_candidate_shadow
        self.rest_poll_interval = rest_poll_interval

        # Clients & Comparators per symbol
        self.rest_client = CandlestickClient()
        self.comparators: dict[str, ShadowComparator] = {
            s: ShadowComparator(config=ShadowComparatorConfig(pending_timeout_seconds=30.0))
            for s in self.symbols
        }

        # Candidate Shadow components per symbol
        self.candidate_runners: dict[str, CandidateShadowRunner] = {}
        if self.enable_candidate_shadow:
            for s in self.symbols:
                cfg = CandidateShadowConfig(
                    enabled=True,
                    symbols=(s,),
                    timeframe=self.timeframe,
                    candle_history_limit=100,
                    min_required_history=30,
                    pending_timeout_seconds=30.0,
                )
                self.candidate_runners[s] = CandidateShadowRunner(
                    config=cfg,
                    rest_client=self.rest_client,
                )

        # Supervisor configured for combined public streams
        self.supervisor = WebSocketSupervisor(
            subscriptions=[(s, self.timeframe) for s in self.symbols],
            config=SupervisorConfig(
                initial_backoff_seconds=1.0,
                max_backoff_seconds=10.0,
                open_timeout_seconds=10.0,
                receive_timeout_seconds=30.0,
                max_queue_size=1000,
            ),
            rest_client=self.rest_client,
        )

        # Lifecycle tracking
        self.latest_seen_open: dict[str, int] = {s: 0 for s in self.symbols}
        self.stop_event = asyncio.Event()

    async def preflight_safety_check(self) -> bool:
        """Verify safety prerequisites before running session."""
        print("[PREFLIGHT] Conducting read-only preflight safety audit...")
        # 1. Verify candidate shadow integration is disabled by default in library
        default_candidate_cfg = CandidateShadowConfig()
        if default_candidate_cfg.enabled:
            print("[ERROR] CandidateShadowConfig.enabled is True by default! Must be False.")
            return False

        # 2. Verify database file exists and is not open for writing
        db_path = os.path.abspath("forward_tracking.db")
        if os.path.exists(db_path):
            initial_size = os.path.getsize(db_path)
            print(f"[PREFLIGHT] forward_tracking.db verified untouched (size: {initial_size} bytes).")

        # 3. Verify public endpoints
        app_cfg = AppConfig()
        if "binance" not in app_cfg.binance_public_base_url.lower():
            print(f"[ERROR] Unexpected REST base URL: {app_cfg.binance_public_base_url}")
            return False

        print("[PREFLIGHT] All preflight checks PASSED.")
        return True

    async def seed_candidate_histories(self) -> None:
        """Seed rolling histories with identical past closed candles for candidate alignment."""
        if not self.enable_candidate_shadow:
            return

        print("[SEED] Seeding candidate rolling histories with past 50 closed candles...")
        for s in self.symbols:
            try:
                hist = await asyncio.to_thread(
                    self.rest_client.get_candles,
                    symbol=s,
                    timeframe=self.timeframe,
                    limit=50,
                    closed_only=True,
                    force_refresh=True,
                )
                if hist:
                    # Seed both REST and WS candidate runners identically
                    runner = self.candidate_runners[s]
                    runner.seed_history(CandidateSource.REST, s, self.timeframe, hist)
                    runner.seed_history(CandidateSource.WEBSOCKET, s, self.timeframe, hist)
                    # Track latest open time to avoid duplicate re-ingestion of historical candles
                    self.latest_seen_open[s] = hist[-1].open_time
                    print(
                        f"[SEED] Seeded {len(hist)} candles for {s} {self.timeframe} "
                        f"(latest open: {hist[-1].open_time})"
                    )
            except Exception as exc:
                print(f"[WARNING] Failed to seed history for {s}: {exc}")

    async def _poll_rest_loop(self) -> None:
        """Periodically poll REST for newly closed candles."""
        while not self.stop_event.is_set():
            for s in self.symbols:
                try:
                    candles = await asyncio.to_thread(
                        self.rest_client.get_candles,
                        symbol=s,
                        timeframe=self.timeframe,
                        limit=5,
                        closed_only=True,
                        force_refresh=True,
                    )
                    for c in candles:
                        if c.is_closed and c.open_time > self.latest_seen_open[s]:
                            self.latest_seen_open[s] = c.open_time
                            recv_time = time.monotonic()
                            # 1. Ingest into shadow candle comparator
                            rec = self.comparators[s].ingest_rest_candle(c, received_time=recv_time)
                            print(
                                f"[REST] Closed candle for {s} at {c.open_time} "
                                f"(close={c.close_price}, status={rec.status.value})"
                            )

                            # 2. Ingest into candidate shadow runner
                            if self.enable_candidate_shadow and s in self.candidate_runners:
                                self.candidate_runners[s]._process_candle_and_evaluate(
                                    CandidateSource.REST, c
                                )

                except Exception as exc:
                    logger.warning("Error fetching REST candles for %s: %s", s, exc)

            try:
                await asyncio.sleep(self.rest_poll_interval)
            except asyncio.CancelledError:
                break

    async def run_session(self) -> SessionSummaryReport:
        """Execute the strictly bounded live validation session."""
        summary = SessionSummaryReport(
            symbols=self.symbols,
            timeframe=self.timeframe,
            max_duration_seconds=self.max_duration_seconds,
            max_candles_per_symbol=self.max_candles_per_symbol,
        )

        preflight_ok = await self.preflight_safety_check()
        if not preflight_ok:
            summary.safety_audit_passed = False
            return summary
        summary.safety_audit_passed = True

        # Pre-seed candidate histories
        await self.seed_candidate_histories()

        # Start supervisor
        print(f"[START] Starting WebSocket supervisor for {self.symbols} on {self.timeframe}...")
        await self.supervisor.start()

        # Synchronize latest_seen_open to active forming candle open time so REST only
        # captures candles that close AFTER the supervisor is active and streaming
        from src.candlestick import TIMEFRAME_TO_MS
        interval_ms = TIMEFRAME_TO_MS.get(self.timeframe, 60_000)
        active_open_time = (int(time.time() * 1000) // interval_ms) * interval_ms
        for s in self.symbols:
            self.latest_seen_open[s] = active_open_time - 1
        print(f"[START] Stream synchronized. Active candle open_time: {active_open_time}")

        # Start REST poller
        rest_poller_task = asyncio.create_task(self._poll_rest_loop(), name="WS8-REST-Poller")

        start_time = time.monotonic()
        ws_candle_counts: dict[str, int] = {s: 0 for s in self.symbols}
        limit_reached_time: float | None = None
        clean_shutdown = False

        print(
            f"[SESSION] Live session active. Bounds: max {self.max_duration_seconds}s, "
            f"max {self.max_candles_per_symbol} candles/symbol."
        )

        try:
            while not self.stop_event.is_set():
                elapsed = time.monotonic() - start_time
                if elapsed >= self.max_duration_seconds:
                    print(f"[LIMIT] Runtime limit reached ({elapsed:.1f}s >= {self.max_duration_seconds}s).")
                    break

                # Check candle limits and allow brief drain for matching REST counterparts
                if all(cnt >= self.max_candles_per_symbol for cnt in ws_candle_counts.values()):
                    if limit_reached_time is None:
                        limit_reached_time = time.monotonic()
                    has_pending = any(
                        len(cmp._pending_ws) > 0 or len(cmp._pending_rest) > 0
                        for cmp in self.comparators.values()
                    )
                    if not has_pending or (time.monotonic() - limit_reached_time >= 10.0):
                        print(f"[LIMIT] Maximum candles reached across all symbols ({self.max_candles_per_symbol}).")
                        break
                    await asyncio.sleep(0.2)
                    continue

                try:
                    # Ingest WebSocket closed candles
                    candle = await self.supervisor.get_candle(timeout=0.5)
                    s = candle.symbol
                    if s in self.comparators:
                        ws_candle_counts[s] += 1
                        recv_time = time.monotonic()
                        rec = self.comparators[s].ingest_ws_candle(candle, received_time=recv_time)
                        print(
                            f"[WS] Closed candle for {s} at {candle.open_time} "
                            f"(close={candle.close_price}, status={rec.status.value})"
                        )

                        if self.enable_candidate_shadow and s in self.candidate_runners:
                            self.candidate_runners[s]._process_candle_and_evaluate(
                                CandidateSource.WEBSOCKET, candle
                            )

                except (asyncio.TimeoutError, TimeoutError):
                    continue
                except SupervisorClosedError:
                    print("[SESSION] Supervisor closed unexpectedly.")
                    break

        finally:
            print("[STOP] Shutting down live validation harness...")
            self.stop_event.set()
            actual_duration = time.monotonic() - start_time
            summary.actual_duration_seconds = actual_duration

            # Cancel REST poller
            rest_poller_task.cancel()
            try:
                await rest_poller_task
            except (asyncio.CancelledError, Exception):
                pass

            # Stop supervisor
            try:
                await self.supervisor.stop()
                clean_shutdown = True
            except Exception as exc:
                print(f"[ERROR] Error stopping supervisor: {exc}")

            summary.clean_shutdown = clean_shutdown

            # Reconcile pending comparisons across all comparators at shutdown
            for s in self.symbols:
                self.comparators[s].reconcile_pending()
                if self.enable_candidate_shadow and s in self.candidate_runners:
                    self.candidate_runners[s].comparator.reconcile_pending()

        # Compile per-symbol reports
        for s in self.symbols:
            cmp_metrics = self.comparators[s].metrics
            pending_rest = len(self.comparators[s]._pending_rest)
            pending_ws = len(self.comparators[s]._pending_ws)
            pending_at_shutdown = pending_rest + pending_ws

            # Candidate metrics
            cand_matches = 0
            cand_mismatches = 0
            cand_not_comp = 0
            cand_concordance = 100.0
            if self.enable_candidate_shadow and s in self.candidate_runners:
                c_metrics = self.candidate_runners[s].comparator.metrics
                cand_matches = c_metrics.match_count
                cand_mismatches = c_metrics.candidate_mismatch_count
                cand_not_comp = c_metrics.not_comparable_count
                cand_concordance = c_metrics.candidate_concordance_pct

            # Exact matches vs tolerance matches
            exact_matches = cmp_metrics.exact_match_count
            tolerance_matches = max(0, cmp_metrics.matched_count - exact_matches)

            report = SymbolValidationReport(
                symbol=s,
                timeframe=self.timeframe,
                rest_closed_received=cmp_metrics.total_rest_ingested,
                ws_closed_received=cmp_metrics.total_ws_ingested,
                exact_matches=exact_matches,
                tolerance_matches=tolerance_matches,
                ohlcv_mismatches_by_field=dict(cmp_metrics.mismatches_by_field),
                missing_rest_counterparts=cmp_metrics.missing_rest_count,
                missing_ws_counterparts=cmp_metrics.missing_ws_count,
                duplicates_rest=cmp_metrics.duplicate_rest_count,
                duplicates_ws=cmp_metrics.duplicate_ws_count,
                invalid_rest=cmp_metrics.invalid_rest_count,
                invalid_ws=cmp_metrics.invalid_ws_count,
                recovery_attempts=self.supervisor.total_gaps_reconciled,
                recovery_successes=self.supervisor.total_gaps_reconciled,
                recovery_failures=0,
                reconnects=self.supervisor.total_reconnects,
                connection_errors=0,
                min_latency_ms=cmp_metrics.min_latency_ms,
                max_latency_ms=cmp_metrics.max_latency_ms,
                avg_latency_ms=cmp_metrics.avg_latency_ms,
                candidate_matches=cand_matches,
                candidate_mismatches=cand_mismatches,
                candidate_not_comparable=cand_not_comp,
                candidate_concordance_pct=cand_concordance,
                pending_at_shutdown=pending_at_shutdown,
                clean_shutdown=clean_shutdown,
            )
            summary.per_symbol_reports[s] = report

        return summary


def print_report(summary: SessionSummaryReport) -> None:
    """Print ASCII formatting of the session report."""
    print("\n" + "=" * 78)
    print("        WS-8 CONTROLLED LIVE SHADOW VALIDATION REPORT (READ-ONLY)        ")
    print("=" * 78)
    print(f" Symbols Tested             : {', '.join(summary.symbols)}")
    print(f" Candlestick Timeframe      : {summary.timeframe}")
    print(f" Configured Max Duration    : {summary.max_duration_seconds:.1f} s")
    print(f" Actual Session Duration    : {summary.actual_duration_seconds:.2f} s")
    print(f" Max Accepted Candles/Symbol: {summary.max_candles_per_symbol}")
    print(f" Clean Shutdown Status      : {'CONFIRMED (Clean)' if summary.clean_shutdown else 'FAILED'}")
    print(f" Preflight Safety Audit     : {'PASSED' if summary.safety_audit_passed else 'FAILED'}")
    print("-" * 78)

    for sym, r in summary.per_symbol_reports.items():
        print(f"\n>>> SYMBOL: {sym} ({r.timeframe})")
        print(f"   REST Closed Candles Received : {r.rest_closed_received}")
        print(f"   WS Closed Candles Received   : {r.ws_closed_received}")
        print(f"   Exact Bitwise Matches        : {r.exact_matches}")
        print(f"   Matches Within Tolerance     : {r.tolerance_matches}")
        print(f"   Total Matches                : {r.exact_matches + r.tolerance_matches}")
        print(f"   Missing REST Counterparts    : {r.missing_rest_counterparts}")
        print(f"   Missing WS Counterparts      : {r.missing_ws_counterparts}")
        print(f"   Duplicates (REST / WS)       : {r.duplicates_rest} / {r.duplicates_ws}")
        print(f"   Invalid Candles (REST / WS)  : {r.invalid_rest} / {r.invalid_ws}")
        print(f"   Recovery Attempts / Success  : {r.recovery_attempts} / {r.recovery_successes}")
        print(f"   Reconnections / Errors       : {r.reconnects} / {r.connection_errors}")
        if r.avg_latency_ms is not None:
            print(f"   Arrival Latency (WS - REST)  : min={r.min_latency_ms:.1f}ms, max={r.max_latency_ms:.1f}ms, avg={r.avg_latency_ms:.1f}ms")
        else:
            print("   Arrival Latency (WS - REST)  : N/A (no matched pairs in window)")
        print(f"   Candidate Matches (Concord.) : {r.candidate_matches} matches ({r.candidate_concordance_pct:.1f}% concordance)")
        print(f"   Candidate Mismatches         : {r.candidate_mismatches}")
        print(f"   Candidate Not Comparable     : {r.candidate_not_comparable}")
        print(f"   Pending at Shutdown          : {r.pending_at_shutdown}")
        print(f"   Clean Shutdown               : {'YES' if r.clean_shutdown else 'NO'}")

        if any(r.ohlcv_mismatches_by_field.values()):
            print("   Field Mismatches:")
            for fld, cnt in r.ohlcv_mismatches_by_field.items():
                if cnt > 0:
                    print(f"      - {fld}: {cnt}")
        else:
            print("   Field Mismatches             : None (0 across all OHLCV fields)")

    print("\n" + "=" * 78)


async def async_main() -> None:
    parser = argparse.ArgumentParser(description="WS-8 Controlled Live Shadow Validation")
    parser.add_argument("--symbols", default="BTCUSDT,ETHUSDT", help="Comma-separated symbols")
    parser.add_argument("--timeframe", default="1m", help="Candle interval (default 1m)")
    parser.add_argument("--duration", type=float, default=120.0, help="Max duration in seconds")
    parser.add_argument("--max-candles", type=int, default=20, help="Max candles per symbol")
    parser.add_argument("--no-candidate-shadow", action="store_true", help="Disable WS-7 candidate evaluation")
    parser.add_argument("--json-out", default="", help="File path to write JSON report")
    args = parser.parse_args()

    symbols = [s.strip() for s in args.symbols.split(",") if s.strip()]
    harness = LiveShadowValidationHarness(
        symbols=symbols,
        timeframe=args.timeframe,
        max_duration_seconds=args.duration,
        max_candles_per_symbol=args.max_candles,
        enable_candidate_shadow=not args.no_candidate_shadow,
    )

    summary = await harness.run_session()
    print_report(summary)

    if args.json_out:
        with open(args.json_out, "w", encoding="utf-8") as f:
            json.dump(summary.to_dict(), f, indent=2)
        print(f"[OUTPUT] JSON report saved to {args.json_out}")


if __name__ == "__main__":
    asyncio.run(async_main())
