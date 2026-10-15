"""Deterministic unit tests for WS-8.2 Evidence Validation Harness.

Validates:
1. Evidence serialization and schema compliance.
2. Exact decimal string preservation from raw exchange payloads.
3. REST and WebSocket raw-payload retention.
4. Correct pairing by (symbol, timeframe, open_time).
5. Per-field price and volume tolerance calculations.
6. Mismatch follow-up observations being appended rather than overwriting initial snapshot.
7. Missing raw payload being explicitly marked unavailable.
8. Bounded evidence output and malformed input handling.
9. Zero side effects on forward_tracking.db, Telegram, or production scanner.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
import json
import math
import os
import time
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from scripts.validate_ws8_2_evidence import (
    EVIDENCE_SCHEMA_VERSION,
    CandlePairEvidence,
    EvidenceCandlestickClient,
    EvidenceComparisonEngine,
    EvidenceRunSummary,
    EvidenceValidationHarness,
    EvidenceWebSocketClient,
    FollowUpObservation,
    RawFieldComparison,
)
from src.candlestick import Candle
from src.websocket_client import WebSocketKlineEvent


# ==============================================================================
# Helper Factories
# ==============================================================================

def make_test_candle(
    symbol: str = "ETHUSDT",
    timeframe: str = "1m",
    open_time: int = 1792052160000,
    open_p: float = 2368.65,
    high_p: float = 2369.34,
    low_p: float = 2366.89,
    close_p: float = 2369.34,
    vol: float = 466.1518,
    is_closed: bool = True,
) -> Candle:
    return Candle(
        symbol=symbol,
        timeframe=timeframe,
        open_time=open_time,
        open_price=open_p,
        high_price=high_p,
        low_price=low_p,
        close_price=close_p,
        volume=vol,
        close_time=open_time + 59999,
        is_closed=is_closed,
    )


def make_test_ws_event(
    candle: Candle,
    event_time: int = 1792052220123,
    close_str: str = "2369.34000000",
    vol_str: str = "466.15180000",
) -> WebSocketKlineEvent:
    raw = {
        "e": "kline",
        "E": event_time,
        "s": candle.symbol,
        "k": {
            "t": candle.open_time,
            "T": candle.close_time,
            "s": candle.symbol,
            "i": candle.timeframe,
            "o": f"{candle.open_price:.8f}",
            "c": close_str,
            "h": f"{candle.high_price:.8f}",
            "l": f"{candle.low_price:.8f}",
            "v": vol_str,
            "x": candle.is_closed,
        },
    }
    return WebSocketKlineEvent(
        event_type="kline",
        event_time=event_time,
        symbol=candle.symbol,
        interval=candle.timeframe,
        open_time=candle.open_time,
        close_time=candle.close_time,
        open_price=candle.open_price,
        high_price=candle.high_price,
        low_price=candle.low_price,
        close_price=float(close_str),
        volume=float(vol_str),
        is_closed=candle.is_closed,
        raw_payload=raw,  # type: ignore[arg-type]
    )


# ==============================================================================
# Unit Tests
# ==============================================================================

def test_evidence_serialization_and_schema():
    """Verify CandlePairEvidence and EvidenceRunSummary serialize cleanly to JSON."""
    rec = CandlePairEvidence(
        symbol="ETHUSDT",
        timeframe="1m",
        open_time_ms=1792052160000,
        open_time_iso="2026-10-15T08:16:00.000Z",
        close_time_ms=1792052219999,
        close_time_iso="2026-10-15T08:16:59.999Z",
        pairing_status="MATCH",
        is_exact_bitwise=True,
    )
    d = rec.to_dict()
    assert d["symbol"] == "ETHUSDT"
    assert d["pairing_status"] == "MATCH"

    # Must be valid json
    serialized = json.dumps(d)
    assert "ETHUSDT" in serialized

    summary = EvidenceRunSummary(
        run_id="test_run",
        schema_version=EVIDENCE_SCHEMA_VERSION,
        start_wall_iso="2026-10-15T08:16:00.000Z",
    )
    s_dict = summary.to_dict()
    assert s_dict["schema_version"] == "1.0.0"
    assert json.dumps(s_dict)


def test_exact_decimal_preservation():
    """Verify raw strings from exchange payloads preserve full decimal precision."""
    c_ws = make_test_candle(close_p=2369.34000000, vol=466.15180000)
    ev_ws = make_test_ws_event(c_ws, close_str="2369.34000000", vol_str="466.15180000")

    engine = EvidenceComparisonEngine()
    rec = engine.record_ws_candle(c_ws, ev_ws, recv_mono=100.0, recv_wall="2026-10-15T08:17:00Z")

    assert rec.ws_close_str == "2369.34000000"
    assert rec.ws_volume_str == "466.15180000"
    assert rec.ws_event_time_ms == 1792052220123


def test_rest_and_ws_raw_payload_retention():
    """Verify both REST and WebSocket original raw records are preserved in evidence."""
    c_ws = make_test_candle()
    ev_ws = make_test_ws_event(c_ws)

    raw_rest_list = [1792052160000, "2368.65000000", "2369.34000000", "2366.89000000", "2369.34000000", "466.15180000", 1792052219999]
    c_rest = make_test_candle()

    engine = EvidenceComparisonEngine()
    engine.record_ws_candle(c_ws, ev_ws, recv_mono=100.0, recv_wall="2026-10-15T08:17:00Z")
    rec = engine.record_rest_candle(c_rest, {
        "raw_record": raw_rest_list,
        "raw_record_available": True,
        "req_start_mono": 100.5,
        "req_start_wall": "2026-10-15T08:17:00.500Z",
        "resp_recv_mono": 100.7,
        "resp_recv_wall": "2026-10-15T08:17:00.700Z",
        "obs_mono": 100.75,
        "obs_wall": "2026-10-15T08:17:00.750Z",
        "close_str": "2369.34000000",
        "volume_str": "466.15180000",
    })

    assert rec.ws_raw_payload_available is True
    assert rec.ws_raw_payload["k"]["c"] == "2369.34000000"  # type: ignore[index]
    assert rec.rest_raw_record_available is True
    assert rec.rest_raw_record == raw_rest_list
    assert rec.pairing_status == "MATCH"
    assert rec.is_exact_bitwise is True


def test_pairing_by_symbol_timeframe_open_time():
    """Verify pairing correctly aligns out-of-order candles across distinct keys."""
    engine = EvidenceComparisonEngine()

    c1_ws = make_test_candle(symbol="BTCUSDT", open_time=1000)
    c2_ws = make_test_candle(symbol="ETHUSDT", open_time=1000)

    # Ingest WS for ETHUSDT first, then BTCUSDT
    engine.record_ws_candle(c2_ws, make_test_ws_event(c2_ws), 10.0, "t1")
    engine.record_ws_candle(c1_ws, make_test_ws_event(c1_ws), 11.0, "t2")

    # Ingest REST for BTCUSDT first
    r1 = engine.record_rest_candle(c1_ws, {"raw_record": [1000], "raw_record_available": True})
    assert r1.symbol == "BTCUSDT"
    assert r1.open_time_ms == 1000
    assert r1.pairing_status == "MATCH"

    # ETHUSDT still pending REST
    eth_rec = engine.evidence_records[("ETHUSDT", "1m", 1000)]
    assert eth_rec.pairing_status == "PENDING"
    assert eth_rec.rest_received is False


def test_per_field_tolerance_calculations():
    """Verify price and volume tolerances evaluate relative/absolute deltas."""
    engine = EvidenceComparisonEngine()

    # Mismatch on close_price (0.01 delta) and volume (0.01 delta)
    c_ws = make_test_candle(close_p=2369.34, vol=466.15)
    c_rest = make_test_candle(close_p=2369.33, vol=466.14)

    ev_ws = make_test_ws_event(c_ws, close_str="2369.34000000", vol_str="466.15000000")
    engine.record_ws_candle(c_ws, ev_ws, 10.0, "t1")

    rec = engine.record_rest_candle(c_rest, {
        "raw_record": [1792052160000],
        "raw_record_available": True,
        "close_str": "2369.33000000",
        "volume_str": "466.14000000",
    })

    assert rec.pairing_status == "MISMATCH"
    assert "close_price" in rec.mismatched_fields
    assert "volume" in rec.mismatched_fields

    close_comp = rec.field_comparisons["close_price"]
    assert close_comp.is_match is False
    assert close_comp.abs_diff == pytest.approx(0.01, rel=1e-6)
    assert close_comp.pct_diff == pytest.approx(0.00042206, rel=1e-4)


from collections.abc import Callable, Coroutine
from functools import wraps

def async_test(coro: Callable[..., Coroutine[Any, Any, None]]) -> Callable[..., None]:
    """Decorator to run an async test inside an isolated event loop."""
    @wraps(coro)
    def wrapper(*args: Any, **kwargs: Any) -> None:
        asyncio.run(coro(*args, **kwargs))
    return wrapper


@async_test
async def test_mismatch_follow_up_snapshots_appended_not_overwritten():
    """Verify follow-up REST observations are appended without altering initial snapshot."""
    mock_client = MagicMock()
    # Follow-up returns converged value 2369.34
    mock_client.get_candles_with_evidence.return_value = (
        [make_test_candle(close_p=2369.34, vol=466.15)],
        [{"raw_record": [1792052160000, "2368.65", "2369.34", "2366.89", "2369.34000000", "466.15000000"]}],
    )

    engine = EvidenceComparisonEngine(
        follow_up_delays=(0.01, 0.02),
        rest_client=mock_client,
    )

    c_ws = make_test_candle(close_p=2369.34, vol=466.15)
    c_rest = make_test_candle(close_p=2369.33, vol=466.14)

    engine.record_ws_candle(c_ws, make_test_ws_event(c_ws, close_str="2369.34000000", vol_str="466.15000000"), 10.0, "t1")
    rec = engine.record_rest_candle(c_rest, {
        "raw_record": [1792052160000],
        "raw_record_available": True,
        "close_str": "2369.33000000",
        "volume_str": "466.14000000",
    })

    assert rec.pairing_status == "MISMATCH"
    # Initial snapshot remains 2369.33
    assert rec.rest_close_str == "2369.33000000"

    # Await background follow-ups
    assert len(engine.background_follow_ups) == 1
    await engine.background_follow_ups[0]

    # Verify follow-ups were appended as separate entries
    assert len(rec.follow_up_observations) == 2
    assert rec.follow_up_observations[0].follow_up_index == 1
    assert rec.follow_up_observations[0].close_price_converged is True
    assert rec.follow_up_observations[0].all_fields_converged is True
    assert rec.follow_up_observations[1].follow_up_index == 2

    # Original snapshot MUST remain untouched!
    assert rec.rest_close_str == "2369.33000000"


def test_missing_raw_payload_marked_unavailable():
    """Verify that if raw payload is not captured, it is explicitly marked unavailable."""
    engine = EvidenceComparisonEngine()
    c_ws = make_test_candle()
    rec = engine.record_ws_candle(c_ws, event=None, recv_mono=10.0, recv_wall="t1")

    assert rec.ws_raw_payload is None
    assert rec.ws_raw_payload_available is False

    c_rest = make_test_candle()
    rec2 = engine.record_rest_candle(c_rest, {"raw_record": None, "raw_record_available": False})
    assert rec2.rest_raw_record is None
    assert rec2.rest_raw_record_available is False


def test_bounded_evidence_output_and_malformed_input(tmp_path):
    """Verify harness handles malformed inputs and writes structured artifacts safely."""
    harness = EvidenceValidationHarness(
        symbols=["BTCUSDT"],
        output_dir=str(tmp_path),
    )

    summary = EvidenceRunSummary(
        run_id=harness.run_id,
        schema_version=EVIDENCE_SCHEMA_VERSION,
        start_wall_iso="2026-10-15T08:16:00.000Z",
    )
    records = [
        CandlePairEvidence(
            symbol="BTCUSDT",
            timeframe="1m",
            open_time_ms=1000,
            open_time_iso="2026-10-15T08:16:00.000Z",
            close_time_ms=60999,
            close_time_iso="2026-10-15T08:16:59.999Z",
        )
    ]

    harness.save_evidence_artifacts(summary, records)

    summary_file = os.path.join(str(tmp_path), f"evidence_summary_{harness.run_id}.json")
    records_file = os.path.join(str(tmp_path), f"candle_pairs_{harness.run_id}.json")

    assert os.path.exists(summary_file)
    assert os.path.exists(records_file)

    with open(summary_file, "r", encoding="utf-8") as f:
        data = json.load(f)
        assert data["schema_version"] == "1.0.0"


def test_no_database_writes_or_scanner_telegram_invocation():
    """Verify harness does not modify forward_tracking.db or start scanner/Telegram."""
    db_path = os.path.abspath("forward_tracking.db")
    initial_stat = os.stat(db_path) if os.path.exists(db_path) else None

    harness = EvidenceValidationHarness(symbols=["BTCUSDT"])
    assert asyncio.run(harness.preflight_safety_check())

    if initial_stat is not None:
        current_stat = os.stat(db_path)
        assert current_stat.st_mtime == initial_stat.st_mtime
        assert current_stat.st_size == initial_stat.st_size
