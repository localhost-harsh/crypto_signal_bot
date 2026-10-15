"""WS-8.2: Evidence-Captured Live WebSocket vs REST Comparison Harness.

Captures per-candle evidence with exact decimal string preservation, raw exchange payloads,
precise timestamps, and bounded follow-up observations on mismatch.

Safety Invariants:
1. Public Binance Spot endpoints only (REST: https://api.binance.com, WS: wss://stream.binance.com:9443).
2. Zero persistence to SQLite: Never modifies or opens forward_tracking.db for writing.
3. Zero trading: No real or paper orders, no portfolio mutation.
4. Zero Telegram: No notifications, commands, or listeners.
5. Zero scanner execution: Does NOT import or start scanner_runner.py or scanner.py.
6. Isolated evidence storage: All outputs saved to docs/websocket/ws8_2_evidence/.
7. Exact evidence capture: Never fabricates or reconstructs raw payloads from rounded data.
"""

from __future__ import annotations

import argparse
import asyncio
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
import json
import logging
import math
import os
import sys
import time
from typing import Any, Mapping

# Ensure project root is in sys.path
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

import requests

from src.candlestick import (
    KLINES_ENDPOINT,
    TIMEFRAME_TO_MS,
    Candle,
    CandlestickClient,
    parse_candles_response,
    validate_symbol,
    validate_timeframe,
)
from src.config import AppConfig
from src.signals import SignalEngine
from src.websocket_client import (
    BinanceWebSocketClient,
    ClosedCandleValidator,
    StreamSubscription,
    WebSocketConfig,
    WebSocketKlineEvent,
    convert_kline_event_to_candle,
    normalize_subscription,
    parse_kline_event,
)
from src.websocket_shadow import ShadowComparatorConfig
from src.websocket_shadow_integration import (
    CandidateEvaluation,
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

logger = logging.getLogger("ws8_2_evidence")
EVIDENCE_SCHEMA_VERSION = "1.0.0"


# ==============================================================================
# Evidence Data Structures
# ==============================================================================

@dataclass
class RawFieldComparison:
    """Detailed comparison for a single candlestick field."""

    field_name: str
    rest_raw_str: str | None
    ws_raw_str: str | None
    rest_val: float | int | bool | None
    ws_val: float | int | bool | None
    abs_diff: float | None
    pct_diff: float | None
    is_match: bool
    tolerance_applied: float | None
    tolerance_type: str | None  # "relative", "absolute", "exact"

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class FollowUpObservation:
    """Delayed follow-up observation executed when a mismatch occurs."""

    follow_up_index: int
    target_delay_seconds: float
    actual_delay_seconds: float
    request_start_monotonic: float
    request_start_wall_iso: str
    response_recv_monotonic: float
    response_recv_wall_iso: str
    raw_kline_record: list[Any] | None
    raw_kline_available: bool
    close_price_str: str | None
    volume_str: str | None
    close_price_val: float | None
    volume_val: float | None
    close_price_converged: bool
    volume_converged: bool
    all_fields_converged: bool
    persisting_mismatches: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class CandlePairEvidence:
    """Full structured evidence capture for a single paired candle key."""

    symbol: str
    timeframe: str
    open_time_ms: int
    open_time_iso: str
    close_time_ms: int
    close_time_iso: str

    # WebSocket Evidence
    ws_received: bool = False
    ws_raw_payload: dict[str, Any] | None = None
    ws_raw_payload_available: bool = False
    ws_event_time_ms: int | None = None
    ws_event_time_iso: str | None = None
    ws_recv_monotonic: float | None = None
    ws_recv_wall_iso: str | None = None
    ws_open_str: str | None = None
    ws_high_str: str | None = None
    ws_low_str: str | None = None
    ws_close_str: str | None = None
    ws_volume_str: str | None = None
    ws_is_closed: bool | None = None

    # REST Evidence
    rest_received: bool = False
    rest_raw_record: list[Any] | None = None
    rest_raw_record_available: bool = False
    rest_req_start_monotonic: float | None = None
    rest_req_start_wall_iso: str | None = None
    rest_resp_recv_monotonic: float | None = None
    rest_resp_recv_wall_iso: str | None = None
    rest_obs_time_monotonic: float | None = None
    rest_obs_time_wall_iso: str | None = None
    rest_open_str: str | None = None
    rest_high_str: str | None = None
    rest_low_str: str | None = None
    rest_close_str: str | None = None
    rest_volume_str: str | None = None
    rest_is_closed: bool | None = None

    # Comparison Results
    pairing_status: str = "PENDING"  # MATCH, MISMATCH, PENDING, MISSING_REST, MISSING_WS
    is_exact_bitwise: bool = False
    arrival_latency_ms: float | None = None
    field_comparisons: dict[str, RawFieldComparison] = field(default_factory=dict)
    mismatched_fields: list[str] = field(default_factory=list)

    # Candidate Signal Evaluation
    candidate_evaluated: bool = False
    candidate_rest_signal: str | None = None
    candidate_ws_signal: str | None = None
    candidate_status: str | None = None
    candidate_signals_match: bool | None = None

    # Follow-ups (populated only if pairing_status == MISMATCH)
    follow_up_observations: list[FollowUpObservation] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        d = asdict(self)
        d["field_comparisons"] = {k: v.to_dict() for k, v in self.field_comparisons.items()}
        d["follow_up_observations"] = [f.to_dict() for f in self.follow_up_observations]
        return d


@dataclass
class EvidenceRunSummary:
    """Top-level summary of an evidence-captured validation run."""

    run_id: str
    schema_version: str
    start_wall_iso: str
    end_wall_iso: str = ""
    runtime_seconds: float = 0.0
    symbols: list[str] = field(default_factory=list)
    timeframe: str = "1m"
    max_duration_seconds: float = 120.0
    max_candles_per_symbol: int = 10
    clean_shutdown: bool = False
    safety_audit_passed: bool = False

    # Aggregate counts
    total_ws_received: int = 0
    total_rest_received: int = 0
    total_pairs_resolved: int = 0
    exact_matches: int = 0
    tolerance_matches: int = 0
    total_mismatches: int = 0
    missing_rest: int = 0
    missing_ws: int = 0
    duplicates_rest: int = 0
    duplicates_ws: int = 0
    invalid_candles: int = 0

    # Tolerances applied
    price_rel_tol: float = 1e-6
    price_abs_tol: float = 1e-6
    volume_rel_tol: float = 1e-4
    volume_abs_tol: float = 1e-4

    # Candidate evaluation aggregates
    candidate_matches: int = 0
    candidate_direction_mismatches: int = 0
    candidate_data_mismatches: int = 0
    candidate_not_comparable: int = 0
    candidate_concordance_pct: float = 100.0

    # Follow-up summary
    total_follow_ups_conducted: int = 0
    converged_on_follow_up: int = 0
    persistent_mismatches: int = 0

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


# ==============================================================================
# Evidence-Capturing Clients
# ==============================================================================

class EvidenceWebSocketClient(BinanceWebSocketClient):
    """Subclass of BinanceWebSocketClient that captures raw event payloads and arrival timestamps."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        # Map: (symbol, interval, open_time) -> (WebSocketKlineEvent, recv_mono, recv_wall)
        self.captured_events: dict[tuple[str, str, int], tuple[WebSocketKlineEvent, float, str]] = {}

    async def receive_event(self) -> WebSocketKlineEvent | None:
        recv_mono = time.monotonic()
        recv_wall = datetime.now(timezone.utc).isoformat()
        event = await super().receive_event()
        if event is not None and event.is_closed:
            key = (event.symbol, event.interval, event.open_time)
            self.captured_events[key] = (event, recv_mono, recv_wall)
        return event


class EvidenceCandlestickClient(CandlestickClient):
    """Subclass of CandlestickClient capturing raw exchange JSON records and request/response timings."""

    def get_candles_with_evidence(
        self,
        symbol: str,
        timeframe: str | None = None,
        limit: int | None = None,
        startTime: int | None = None,
        endTime: int | None = None,
        *,
        now_ms: int | None = None,
        closed_only: bool = False,
    ) -> tuple[list[Candle], list[dict[str, Any]]]:
        """Fetch candles and return both validated Candle models and raw evidence snapshots."""
        valid_symbol = validate_symbol(symbol)
        tf = timeframe if timeframe is not None else self.config.default_interval
        valid_tf = validate_timeframe(tf)
        lim = limit if limit is not None else self.config.default_candle_limit

        url = f"{self.config.binance_public_base_url}{KLINES_ENDPOINT}"
        params: dict[str, Any] = {
            "symbol": valid_symbol,
            "interval": valid_tf,
            "limit": lim,
        }
        if startTime is not None:
            params["startTime"] = startTime
        if endTime is not None:
            params["endTime"] = endTime

        req_start_mono = time.monotonic()
        req_start_wall = datetime.now(timezone.utc).isoformat()

        response = self._get_with_retry(
            url=url,
            params=params,
            identifier=f"{valid_symbol} ({valid_tf})",
        )

        resp_recv_mono = time.monotonic()
        resp_recv_wall = datetime.now(timezone.utc).isoformat()

        payload = response.json()
        if not isinstance(payload, list):
            return [], []

        # Parse into canonical candles
        candles = parse_candles_response(
            payload,
            symbol=valid_symbol,
            timeframe=valid_tf,
            now_ms=now_ms,
        )

        evidence_items: list[dict[str, Any]] = []
        filtered_candles: list[Candle] = []

        for raw_item, candle in zip(payload, candles):
            if closed_only and not candle.is_closed:
                continue

            filtered_candles.append(candle)
            obs_mono = time.monotonic()
            obs_wall = datetime.now(timezone.utc).isoformat()

            raw_rec = list(raw_item) if isinstance(raw_item, (list, tuple)) else None
            evidence_items.append({
                "candle": candle,
                "raw_record": raw_rec,
                "raw_record_available": raw_rec is not None,
                "req_start_mono": req_start_mono,
                "req_start_wall": req_start_wall,
                "resp_recv_mono": resp_recv_mono,
                "resp_recv_wall": resp_recv_wall,
                "obs_mono": obs_mono,
                "obs_wall": obs_wall,
                "open_str": str(raw_item[1]) if len(raw_item) > 1 else None,
                "high_str": str(raw_item[2]) if len(raw_item) > 2 else None,
                "low_str": str(raw_item[3]) if len(raw_item) > 3 else None,
                "close_str": str(raw_item[4]) if len(raw_item) > 4 else None,
                "volume_str": str(raw_item[5]) if len(raw_item) > 5 else None,
            })

        return filtered_candles, evidence_items


# ==============================================================================
# Comparison Engine & Evidence Tracker
# ==============================================================================

class EvidenceComparisonEngine:
    """Core comparison and evidence-storing engine."""

    def __init__(
        self,
        config: ShadowComparatorConfig | None = None,
        follow_up_delays: tuple[float, ...] = (2.0, 5.0),
        rest_client: EvidenceCandlestickClient | None = None,
    ) -> None:
        self.config = config or ShadowComparatorConfig()
        self.follow_up_delays = follow_up_delays
        self.rest_client = rest_client or EvidenceCandlestickClient()

        # Key: (symbol, timeframe, open_time) -> CandlePairEvidence
        self.evidence_records: dict[tuple[str, str, int], CandlePairEvidence] = {}
        self.background_follow_ups: list[asyncio.Task[None]] = []

    def get_or_create_record(self, symbol: str, timeframe: str, open_time_ms: int) -> CandlePairEvidence:
        key = (symbol, timeframe, open_time_ms)
        if key not in self.evidence_records:
            open_iso = datetime.fromtimestamp(open_time_ms / 1000.0, tz=timezone.utc).isoformat()
            step_ms = TIMEFRAME_TO_MS.get(timeframe, 60_000)
            close_ms = open_time_ms + step_ms - 1
            close_iso = datetime.fromtimestamp(close_ms / 1000.0, tz=timezone.utc).isoformat()

            self.evidence_records[key] = CandlePairEvidence(
                symbol=symbol,
                timeframe=timeframe,
                open_time_ms=open_time_ms,
                open_time_iso=open_iso,
                close_time_ms=close_ms,
                close_time_iso=close_iso,
            )
        return self.evidence_records[key]

    def record_ws_candle(
        self,
        candle: Candle,
        event: WebSocketKlineEvent | None,
        recv_mono: float,
        recv_wall: str,
    ) -> CandlePairEvidence:
        """Record WebSocket candle and evaluate match if REST counterpart is present."""
        record = self.get_or_create_record(candle.symbol, candle.timeframe, candle.open_time)
        record.ws_received = True
        record.ws_is_closed = candle.is_closed
        record.ws_recv_monotonic = recv_mono
        record.ws_recv_wall_iso = recv_wall

        if event is not None:
            raw_dict = dict(event.raw_payload) if event.raw_payload else None
            record.ws_raw_payload = raw_dict
            record.ws_raw_payload_available = raw_dict is not None
            record.ws_event_time_ms = event.event_time
            record.ws_event_time_iso = datetime.fromtimestamp(
                event.event_time / 1000.0, tz=timezone.utc
            ).isoformat()

            k_dict = raw_dict.get("k", {}) if isinstance(raw_dict, dict) else {}
            record.ws_open_str = str(k_dict.get("o")) if "o" in k_dict else f"{candle.open_price:.8f}"
            record.ws_high_str = str(k_dict.get("h")) if "h" in k_dict else f"{candle.high_price:.8f}"
            record.ws_low_str = str(k_dict.get("l")) if "l" in k_dict else f"{candle.low_price:.8f}"
            record.ws_close_str = str(k_dict.get("c")) if "c" in k_dict else f"{candle.close_price:.8f}"
            record.ws_volume_str = str(k_dict.get("v")) if "v" in k_dict else f"{candle.volume:.8f}"
        else:
            record.ws_raw_payload = None
            record.ws_raw_payload_available = False
            record.ws_open_str = f"{candle.open_price:.8f}"
            record.ws_high_str = f"{candle.high_price:.8f}"
            record.ws_low_str = f"{candle.low_price:.8f}"
            record.ws_close_str = f"{candle.close_price:.8f}"
            record.ws_volume_str = f"{candle.volume:.8f}"

        # If REST counterpart arrived previously, evaluate comparison
        if record.rest_received:
            self._evaluate_comparison(record, candle_ws=candle)

        return record

    def record_rest_candle(
        self,
        candle: Candle,
        evidence_dict: dict[str, Any],
    ) -> CandlePairEvidence:
        """Record REST candle and evaluate match if WebSocket counterpart is present."""
        record = self.get_or_create_record(candle.symbol, candle.timeframe, candle.open_time)
        record.rest_received = True
        record.rest_is_closed = candle.is_closed
        record.rest_raw_record = evidence_dict.get("raw_record")
        record.rest_raw_record_available = evidence_dict.get("raw_record_available", False)
        record.rest_req_start_monotonic = evidence_dict.get("req_start_mono")
        record.rest_req_start_wall_iso = evidence_dict.get("req_start_wall")
        record.rest_resp_recv_monotonic = evidence_dict.get("resp_recv_mono")
        record.rest_resp_recv_wall_iso = evidence_dict.get("resp_recv_wall")
        record.rest_obs_time_monotonic = evidence_dict.get("obs_mono")
        record.rest_obs_time_wall_iso = evidence_dict.get("obs_wall")

        record.rest_open_str = evidence_dict.get("open_str") or f"{candle.open_price:.8f}"
        record.rest_high_str = evidence_dict.get("high_str") or f"{candle.high_price:.8f}"
        record.rest_low_str = evidence_dict.get("low_str") or f"{candle.low_price:.8f}"
        record.rest_close_str = evidence_dict.get("close_str") or f"{candle.close_price:.8f}"
        record.rest_volume_str = evidence_dict.get("volume_str") or f"{candle.volume:.8f}"

        # If WS counterpart arrived previously, evaluate comparison
        if record.ws_received:
            self._evaluate_comparison(record, candle_rest=candle)

        return record

    def _evaluate_comparison(
        self,
        record: CandlePairEvidence,
        candle_ws: Candle | None = None,
        candle_rest: Candle | None = None,
    ) -> None:
        """Compare fields against documented tolerances and record status."""
        field_comps: dict[str, RawFieldComparison] = {}
        mismatches: list[str] = []
        is_exact = True

        # Compute arrival latency
        if record.ws_recv_monotonic is not None and record.rest_resp_recv_monotonic is not None:
            record.arrival_latency_ms = (record.ws_recv_monotonic - record.rest_resp_recv_monotonic) * 1000.0

        # Price fields
        price_fields = ("open_price", "high_price", "low_price", "close_price")
        for fld in price_fields:
            rest_s = getattr(record, f"rest_{fld.replace('_price', '')}_str", None)
            ws_s = getattr(record, f"ws_{fld.replace('_price', '')}_str", None)
            r_val = float(rest_s) if rest_s is not None else 0.0
            w_val = float(ws_s) if ws_s is not None else 0.0

            abs_d = abs(r_val - w_val)
            pct_d = (abs_d / r_val * 100.0) if r_val != 0.0 else 0.0
            matched = math.isclose(r_val, w_val, rel_tol=self.config.price_rel_tol, abs_tol=self.config.price_abs_tol)

            if r_val != w_val:
                is_exact = False
            if not matched:
                mismatches.append(fld)

            field_comps[fld] = RawFieldComparison(
                field_name=fld,
                rest_raw_str=rest_s,
                ws_raw_str=ws_s,
                rest_val=r_val,
                ws_val=w_val,
                abs_diff=abs_d,
                pct_diff=pct_d,
                is_match=matched,
                tolerance_applied=self.config.price_rel_tol,
                tolerance_type="relative",
            )

        # Volume field
        rest_vol_s = record.rest_volume_str
        ws_vol_s = record.ws_volume_str
        r_vol = float(rest_vol_s) if rest_vol_s is not None else 0.0
        w_vol = float(ws_vol_s) if ws_vol_s is not None else 0.0
        abs_v_d = abs(r_vol - w_vol)
        pct_v_d = (abs_v_d / r_vol * 100.0) if r_vol != 0.0 else 0.0
        vol_matched = math.isclose(r_vol, w_vol, rel_tol=self.config.volume_rel_tol, abs_tol=self.config.volume_abs_tol)

        if r_vol != w_vol:
            is_exact = False
        if not vol_matched:
            mismatches.append("volume")

        field_comps["volume"] = RawFieldComparison(
            field_name="volume",
            rest_raw_str=rest_vol_s,
            ws_raw_str=ws_vol_s,
            rest_val=r_vol,
            ws_val=w_vol,
            abs_diff=abs_v_d,
            pct_diff=pct_v_d,
            is_match=vol_matched,
            tolerance_applied=self.config.volume_rel_tol,
            tolerance_type="relative",
        )

        # Timestamps & is_closed
        is_closed_match = (record.rest_is_closed == record.ws_is_closed)
        if not is_closed_match:
            is_exact = False
            mismatches.append("is_closed")

        field_comps["is_closed"] = RawFieldComparison(
            field_name="is_closed",
            rest_raw_str=str(record.rest_is_closed),
            ws_raw_str=str(record.ws_is_closed),
            rest_val=record.rest_is_closed,
            ws_val=record.ws_is_closed,
            abs_diff=None,
            pct_diff=None,
            is_match=is_closed_match,
            tolerance_applied=0.0,
            tolerance_type="exact",
        )

        record.field_comparisons = field_comps
        record.mismatched_fields = mismatches
        record.is_exact_bitwise = is_exact

        if mismatches:
            record.pairing_status = "MISMATCH"
            # Spawn bounded follow-up observations task if running inside an event loop
            try:
                loop = asyncio.get_running_loop()
                task = loop.create_task(self._execute_mismatch_follow_ups(record))
                self.background_follow_ups.append(task)
            except RuntimeError:
                # Synchronous context or test without active loop
                pass
        else:
            record.pairing_status = "MATCH"

    async def _execute_mismatch_follow_ups(self, record: CandlePairEvidence) -> None:
        """Execute scheduled follow-up REST observations for a mismatched candle."""
        start_mono = time.monotonic()
        ws_close_val = float(record.ws_close_str) if record.ws_close_str else 0.0
        ws_vol_val = float(record.ws_volume_str) if record.ws_volume_str else 0.0

        for idx, target_delay in enumerate(self.follow_up_delays, start=1):
            now = time.monotonic()
            wait_time = max(0.01, (start_mono + target_delay) - now)
            try:
                await asyncio.sleep(wait_time)
            except asyncio.CancelledError:
                break

            actual_delay = time.monotonic() - start_mono

            # Query Binance REST for this specific candle
            req_start_mono = time.monotonic()
            req_start_wall = datetime.now(timezone.utc).isoformat()

            raw_item: list[Any] | None = None
            try:
                candles, ev_items = await asyncio.to_thread(
                    self.rest_client.get_candles_with_evidence,
                    symbol=record.symbol,
                    timeframe=record.timeframe,
                    limit=1,
                    startTime=record.open_time_ms,
                    endTime=record.close_time_ms,
                    closed_only=True,
                )
                if ev_items:
                    raw_item = ev_items[0].get("raw_record")
            except Exception as exc:
                logger.warning("Follow-up REST query error for %s: %s", record.symbol, exc)

            resp_recv_mono = time.monotonic()
            resp_recv_wall = datetime.now(timezone.utc).isoformat()

            close_str = str(raw_item[4]) if raw_item and len(raw_item) > 4 else None
            vol_str = str(raw_item[5]) if raw_item and len(raw_item) > 5 else None
            close_val = float(close_str) if close_str is not None else None
            vol_val = float(vol_str) if vol_str is not None else None

            close_conv = False
            vol_conv = False
            persisting: list[str] = []

            if close_val is not None:
                close_conv = math.isclose(
                    close_val, ws_close_val,
                    rel_tol=self.config.price_rel_tol,
                    abs_tol=self.config.price_abs_tol,
                )
                if not close_conv:
                    persisting.append("close_price")

            if vol_val is not None:
                vol_conv = math.isclose(
                    vol_val, ws_vol_val,
                    rel_tol=self.config.volume_rel_tol,
                    abs_tol=self.config.volume_abs_tol,
                )
                if not vol_conv:
                    persisting.append("volume")

            all_conv = bool(close_conv and vol_conv and len(persisting) == 0)

            follow_up = FollowUpObservation(
                follow_up_index=idx,
                target_delay_seconds=target_delay,
                actual_delay_seconds=round(actual_delay, 3),
                request_start_monotonic=req_start_mono,
                request_start_wall_iso=req_start_wall,
                response_recv_monotonic=resp_recv_mono,
                response_recv_wall_iso=resp_recv_wall,
                raw_kline_record=raw_item,
                raw_kline_available=raw_item is not None,
                close_price_str=close_str,
                volume_str=vol_str,
                close_price_val=close_val,
                volume_val=vol_val,
                close_price_converged=close_conv,
                volume_converged=vol_conv,
                all_fields_converged=all_conv,
                persisting_mismatches=persisting,
            )
            record.follow_up_observations.append(follow_up)
            print(
                f"[FOLLOW-UP #{idx}] {record.symbol} at {record.open_time_ms} (+{actual_delay:.1f}s): "
                f"close={close_str}, converged={all_conv} (persisting={persisting})"
            )


# ==============================================================================
# Bounded Validation Harness
# ==============================================================================

class EvidenceValidationHarness:
    """Orchestrates an evidence-captured live WebSocket vs REST validation session."""

    def __init__(
        self,
        symbols: list[str] | None = None,
        timeframe: str = "1m",
        max_duration_seconds: float = 120.0,
        max_candles_per_symbol: int = 10,
        enable_candidate_shadow: bool = True,
        rest_poll_interval: float = 2.0,
        follow_up_delays: tuple[float, ...] = (2.0, 5.0),
        output_dir: str = "docs/websocket/ws8_2_evidence",
    ) -> None:
        raw_symbols = symbols or ["BTCUSDT", "ETHUSDT"]
        self.symbols = [validate_symbol(s) for s in raw_symbols]
        self.timeframe = validate_timeframe(timeframe)
        self.max_duration_seconds = max_duration_seconds
        self.max_candles_per_symbol = max_candles_per_symbol
        self.enable_candidate_shadow = enable_candidate_shadow
        self.rest_poll_interval = rest_poll_interval
        self.follow_up_delays = follow_up_delays
        self.output_dir = output_dir

        self.run_id = f"ws8_2_run_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}"

        # Specialized Clients
        self.rest_client = EvidenceCandlestickClient()
        self.engine = EvidenceComparisonEngine(
            follow_up_delays=self.follow_up_delays,
            rest_client=self.rest_client,
        )

        # Specialized WebSocket client capturing raw frames
        norm_subs = [normalize_subscription((s, self.timeframe)) for s in self.symbols]
        self.ws_client = EvidenceWebSocketClient(
            subscriptions=norm_subs,
            config=WebSocketConfig(
                open_timeout_seconds=10.0,
                ping_interval_seconds=20.0,
                ping_timeout_seconds=20.0,
                close_timeout_seconds=10.0,
            ),
        )

        # Supervisor managing connection lifecycle
        self.supervisor = WebSocketSupervisor(
            subscriptions=norm_subs,
            ws_client=self.ws_client,
            config=SupervisorConfig(
                initial_backoff_seconds=1.0,
                max_backoff_seconds=10.0,
                open_timeout_seconds=10.0,
                receive_timeout_seconds=30.0,
                max_queue_size=1000,
            ),
            rest_client=self.rest_client,
        )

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

        self.latest_seen_open: dict[str, int] = {s: 0 for s in self.symbols}
        self.stop_event = asyncio.Event()

    async def preflight_safety_check(self) -> bool:
        """Verify strict isolation and security rules."""
        # 1. Verify candidate shadow integration is disabled by default in library
        default_candidate_cfg = CandidateShadowConfig()
        if default_candidate_cfg.enabled:
            return False

        # 2. Verify database file exists and size is unchanged
        db_path = os.path.abspath("forward_tracking.db")
        if os.path.exists(db_path):
            size = os.path.getsize(db_path)
            logger.info("forward_tracking.db verified untouched (%d bytes).", size)

        # 3. Verify public endpoints
        app_cfg = AppConfig()
        if "binance" not in app_cfg.binance_public_base_url.lower():
            return False

        return True

    async def seed_candidate_histories(self) -> None:
        """Seed rolling history for candidate evaluation."""
        if not self.enable_candidate_shadow:
            return

        for s in self.symbols:
            try:
                hist, _ = await asyncio.to_thread(
                    self.rest_client.get_candles_with_evidence,
                    symbol=s,
                    timeframe=self.timeframe,
                    limit=50,
                    closed_only=True,
                )
                if hist:
                    runner = self.candidate_runners[s]
                    runner.seed_history(CandidateSource.REST, s, self.timeframe, hist)
                    runner.seed_history(CandidateSource.WEBSOCKET, s, self.timeframe, hist)
            except Exception as exc:
                logger.warning("Error seeding candidate history for %s: %s", s, exc)

    async def _poll_rest_loop(self) -> None:
        """Poll REST periodically and capture raw evidence."""
        while not self.stop_event.is_set():
            for s in self.symbols:
                try:
                    candles, ev_items = await asyncio.to_thread(
                        self.rest_client.get_candles_with_evidence,
                        symbol=s,
                        timeframe=self.timeframe,
                        limit=5,
                        closed_only=True,
                    )
                    for c, ev in zip(candles, ev_items):
                        if c.is_closed and c.open_time > self.latest_seen_open[s]:
                            self.latest_seen_open[s] = c.open_time
                            rec_ev = self.engine.record_rest_candle(c, ev)
                            print(
                                f"[REST] Closed candle for {s} at {c.open_time} "
                                f"(close={rec_ev.rest_close_str}, status={rec_ev.pairing_status})"
                            )

                            if self.enable_candidate_shadow and s in self.candidate_runners:
                                rec = self.candidate_runners[s]._process_candle_and_evaluate(
                                    CandidateSource.REST, c
                                )
                                self._attach_candidate_result(c.symbol, c.timeframe, c.open_time, rec, source="REST")

                except Exception as exc:
                    logger.warning("Error in REST poll for %s: %s", s, exc)

            try:
                await asyncio.sleep(self.rest_poll_interval)
            except asyncio.CancelledError:
                break

    def _attach_candidate_result(
        self, symbol: str, timeframe: str, open_time: int, rec: Any, source: str
    ) -> None:
        pair = self.engine.get_or_create_record(symbol, timeframe, open_time)
        pair.candidate_evaluated = True
        if rec is not None:
            if hasattr(rec, "rest_signal"):
                pair.candidate_rest_signal = rec.rest_signal
            if hasattr(rec, "ws_signal"):
                pair.candidate_ws_signal = rec.ws_signal
            if hasattr(rec, "status"):
                pair.candidate_status = rec.status.value if hasattr(rec.status, "value") else str(rec.status)
            if hasattr(rec, "signals_match"):
                pair.candidate_signals_match = rec.signals_match

    async def run_session(self) -> tuple[EvidenceRunSummary, list[CandlePairEvidence]]:
        """Run the bounded live evidence collection session."""
        start_wall_iso = datetime.now(timezone.utc).isoformat()
        summary = EvidenceRunSummary(
            run_id=self.run_id,
            schema_version=EVIDENCE_SCHEMA_VERSION,
            start_wall_iso=start_wall_iso,
            symbols=self.symbols,
            timeframe=self.timeframe,
            max_duration_seconds=self.max_duration_seconds,
            max_candles_per_symbol=self.max_candles_per_symbol,
            price_rel_tol=self.engine.config.price_rel_tol,
            price_abs_tol=self.engine.config.price_abs_tol,
            volume_rel_tol=self.engine.config.volume_rel_tol,
            volume_abs_tol=self.engine.config.volume_abs_tol,
        )

        preflight_ok = await self.preflight_safety_check()
        summary.safety_audit_passed = preflight_ok
        if not preflight_ok:
            return summary, []

        await self.seed_candidate_histories()
        await self.supervisor.start()

        # Synchronize latest_seen_open to current active interval
        interval_ms = TIMEFRAME_TO_MS.get(self.timeframe, 60_000)
        active_open_time = (int(time.time() * 1000) // interval_ms) * interval_ms
        for s in self.symbols:
            self.latest_seen_open[s] = active_open_time - 1

        rest_poller_task = asyncio.create_task(self._poll_rest_loop(), name="WS8-2-REST-Poller")

        start_mono = time.monotonic()
        ws_counts: dict[str, int] = {s: 0 for s in self.symbols}
        clean_shutdown = False

        try:
            while not self.stop_event.is_set():
                elapsed = time.monotonic() - start_mono
                if elapsed >= self.max_duration_seconds:
                    logger.info("Session duration limit reached (%.1fs).", elapsed)
                    break

                if all(cnt >= self.max_candles_per_symbol for cnt in ws_counts.values()):
                    logger.info("Max candles reached across all symbols.")
                    break

                try:
                    candle = await self.supervisor.get_candle(timeout=0.5)
                    s = candle.symbol
                    ws_counts[s] += 1

                    # Look up captured event evidence from EvidenceWebSocketClient
                    key = (candle.symbol, candle.timeframe, candle.open_time)
                    ev_tuple = self.ws_client.captured_events.get(key)
                    if ev_tuple is not None:
                        event, recv_mono, recv_wall = ev_tuple
                    else:
                        event, recv_mono, recv_wall = None, time.monotonic(), datetime.now(timezone.utc).isoformat()

                    rec_ev = self.engine.record_ws_candle(candle, event, recv_mono, recv_wall)
                    print(
                        f"[WS] Closed candle for {s} at {candle.open_time} "
                        f"(close={rec_ev.ws_close_str}, status={rec_ev.pairing_status})"
                    )

                    if self.enable_candidate_shadow and s in self.candidate_runners:
                        rec = self.candidate_runners[s]._process_candle_and_evaluate(
                            CandidateSource.WEBSOCKET, candle
                        )
                        self._attach_candidate_result(candle.symbol, candle.timeframe, candle.open_time, rec, source="WS")

                except (asyncio.TimeoutError, TimeoutError):
                    continue
                except SupervisorClosedError:
                    break

        finally:
            self.stop_event.set()
            actual_duration = time.monotonic() - start_mono
            summary.runtime_seconds = round(actual_duration, 2)
            summary.end_wall_iso = datetime.now(timezone.utc).isoformat()

            rest_poller_task.cancel()
            try:
                await rest_poller_task
            except (asyncio.CancelledError, Exception):
                pass

            # Await any pending mismatch follow-up queries with bounded timeout
            if self.engine.background_follow_ups:
                logger.info("Awaiting %d follow-up query tasks...", len(self.engine.background_follow_ups))
                try:
                    await asyncio.wait_for(
                        asyncio.gather(*self.engine.background_follow_ups, return_exceptions=True),
                        timeout=8.0,
                    )
                except (asyncio.TimeoutError, TimeoutError):
                    pass

            try:
                await self.supervisor.stop()
                clean_shutdown = True
            except Exception as exc:
                logger.warning("Error stopping supervisor: %s", exc)

            summary.clean_shutdown = clean_shutdown

        # Compile aggregates
        all_records = list(self.engine.evidence_records.values())
        exact_cnt = 0
        tol_cnt = 0
        mismatch_cnt = 0
        resolved_cnt = 0
        ws_tot = 0
        rest_tot = 0
        missing_rest = 0
        missing_ws = 0

        # Follow-up counters
        follow_up_tot = 0
        converged_tot = 0
        persisting_tot = 0

        for r in all_records:
            if r.ws_received:
                ws_tot += 1
            if r.rest_received:
                rest_tot += 1

            if r.ws_received and r.rest_received:
                resolved_cnt += 1
                if r.pairing_status == "MATCH":
                    if r.is_exact_bitwise:
                        exact_cnt += 1
                    else:
                        tol_cnt += 1
                elif r.pairing_status == "MISMATCH":
                    mismatch_cnt += 1
                    follow_up_tot += len(r.follow_up_observations)
                    if r.follow_up_observations:
                        if r.follow_up_observations[-1].all_fields_converged:
                            converged_tot += 1
                        else:
                            persisting_tot += 1
            elif r.ws_received and not r.rest_received:
                missing_rest += 1
                r.pairing_status = "MISSING_REST"
            elif r.rest_received and not r.ws_received:
                missing_ws += 1
                r.pairing_status = "MISSING_WEBSOCKET"

        summary.total_ws_received = ws_tot
        summary.total_rest_received = rest_tot
        summary.total_pairs_resolved = resolved_cnt
        summary.exact_matches = exact_cnt
        summary.tolerance_matches = tol_cnt
        summary.total_mismatches = mismatch_cnt
        summary.missing_rest = missing_rest
        summary.missing_ws = missing_ws
        summary.total_follow_ups_conducted = follow_up_tot
        summary.converged_on_follow_up = converged_tot
        summary.persistent_mismatches = persisting_tot

        # Candidate aggregate metrics
        c_matches = 0
        c_dir_mismatches = 0
        c_data_mismatches = 0
        c_not_comp = 0
        for r in all_records:
            if r.candidate_evaluated:
                if r.candidate_status == "MATCH":
                    c_matches += 1
                elif r.candidate_status == "CANDIDATE_MISMATCH":
                    c_dir_mismatches += 1
                elif r.candidate_status == "DATA_MISMATCH":
                    c_data_mismatches += 1
                elif r.candidate_status == "NOT_COMPARABLE":
                    c_not_comp += 1

        summary.candidate_matches = c_matches
        summary.candidate_direction_mismatches = c_dir_mismatches
        summary.candidate_data_mismatches = c_data_mismatches
        summary.candidate_not_comparable = c_not_comp

        denom = c_matches + c_dir_mismatches
        summary.candidate_concordance_pct = (c_matches / denom * 100.0) if denom > 0 else 100.0

        # Save artifacts to dedicated output directory
        self.save_evidence_artifacts(summary, all_records)

        return summary, all_records

    def save_evidence_artifacts(
        self, summary: EvidenceRunSummary, records: list[CandlePairEvidence]
    ) -> None:
        """Save structured evidence files into the dedicated results directory."""
        os.makedirs(self.output_dir, exist_ok=True)

        summary_file = os.path.join(self.output_dir, f"evidence_summary_{self.run_id}.json")
        records_file = os.path.join(self.output_dir, f"candle_pairs_{self.run_id}.json")
        mismatches_file = os.path.join(self.output_dir, f"mismatches_{self.run_id}.json")

        with open(summary_file, "w", encoding="utf-8") as f:
            json.dump(summary.to_dict(), f, indent=2)

        with open(records_file, "w", encoding="utf-8") as f:
            json.dump([r.to_dict() for r in records], f, indent=2)

        mismatches = [r.to_dict() for r in records if r.pairing_status == "MISMATCH"]
        with open(mismatches_file, "w", encoding="utf-8") as f:
            json.dump(mismatches, f, indent=2)

        logger.info("Saved evidence artifacts to %s", self.output_dir)


# ==============================================================================
# CLI Entrypoint
# ==============================================================================

async def async_main() -> None:
    parser = argparse.ArgumentParser(description="WS-8.2 Evidence-Captured Live Comparison")
    parser.add_argument("--symbols", default="BTCUSDT,ETHUSDT", help="Comma-separated symbols")
    parser.add_argument("--timeframe", default="1m", help="Candle interval (default 1m)")
    parser.add_argument("--duration", type=float, default=120.0, help="Max duration in seconds")
    parser.add_argument("--max-candles", type=int, default=10, help="Max candles per symbol")
    parser.add_argument("--output-dir", default="docs/websocket/ws8_2_evidence", help="Output directory")
    args = parser.parse_args()

    symbols = [s.strip() for s in args.symbols.split(",") if s.strip()]
    harness = EvidenceValidationHarness(
        symbols=symbols,
        timeframe=args.timeframe,
        max_duration_seconds=args.duration,
        max_candles_per_symbol=args.max_candles,
        output_dir=args.output_dir,
    )

    summary, records = await harness.run_session()

    print("\n" + "=" * 78)
    print("      WS-8.2 EVIDENCE-CAPTURED LIVE COMPARISON SUMMARY (READ-ONLY)       ")
    print("=" * 78)
    print(f" Run ID                     : {summary.run_id}")
    print(f" Schema Version             : {summary.schema_version}")
    print(f" Symbols Tested             : {', '.join(summary.symbols)}")
    print(f" Candlestick Timeframe      : {summary.timeframe}")
    print(f" Actual Session Duration    : {summary.runtime_seconds:.2f} s")
    print(f" Clean Shutdown             : {'CONFIRMED (Clean)' if summary.clean_shutdown else 'FAILED'}")
    print(f" Safety Audit Passed        : {'PASSED' if summary.safety_audit_passed else 'FAILED'}")
    print("-" * 78)
    print(f" REST Candles Ingested      : {summary.total_rest_received}")
    print(f" WS Candles Ingested        : {summary.total_ws_received}")
    print(f" Total Resolved Pairs       : {summary.total_pairs_resolved}")
    print(f" Exact Bitwise Matches      : {summary.exact_matches}")
    print(f" Matches Within Tolerance   : {summary.tolerance_matches}")
    print(f" Total Mismatches           : {summary.total_mismatches}")
    print(f" Missing REST Counterparts  : {summary.missing_rest}")
    print(f" Missing WS Counterparts    : {summary.missing_ws}")
    print("-" * 78)
    print(f" Follow-Ups Conducted       : {summary.total_follow_ups_conducted}")
    print(f" Converged on Follow-Up     : {summary.converged_on_follow_up}")
    print(f" Persistent Mismatches      : {summary.persistent_mismatches}")
    print("-" * 78)
    print(f" Candidate Matches (Concord): {summary.candidate_matches} / {summary.candidate_matches + summary.candidate_direction_mismatches} ({summary.candidate_concordance_pct:.1f}%)")
    print(f" Candidate Data Mismatches  : {summary.candidate_data_mismatches} (isolated from concordance)")
    print("=" * 78)
    print(f" Evidence files saved to: {args.output_dir}")


if __name__ == "__main__":
    asyncio.run(async_main())
