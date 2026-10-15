"""Milestone 4.26: Forward-Collection Reliability and Resilience Tests.

Verifies the 12 mandatory operational reliability and failure scenarios:
 1. A scan produces no new alerts, but existing trades still progress.
 2. A required candle is missing.
 3. A public API call fails.
 4. One symbol fails while other symbols remain processable.
 5. A record is created during a scan (not double-filled on decision cycle).
 6. A duplicate candle is presented (idempotency).
 7. A process stops during a transaction (atomic rollback).
 8. The process restarts and resumes from persisted state.
 9. A terminal trade is encountered again (status monotonicity).
10. A rejected FILTERED trade is encountered again (never executed).
11. Multiple open records share the same symbol and timeframe.
12. Multiple symbols have different latest closed-candle timestamps.
"""

from __future__ import annotations

import copy
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch
import pytest

from src.candlestick import Candle
from src.database_models import (
    PORTFOLIO_TYPE_BASELINE,
    PORTFOLIO_TYPE_FILTERED,
)
from src.forward_tracking import (
    BACKEND_SQLITE,
    TRACKING_OUTCOME_REJECTED,
    TRACKING_OUTCOME_TP1,
    TRACKING_STATUS_ACTIVE,
    TRACKING_STATUS_PENDING,
    TRACKING_STATUS_REJECTED,
    TRACKING_STATUS_RESOLVED,
    ForwardTrackingManager,
    create_forward_tracking_manager,
)
from src.market_data import MarketDataError
from src.scanner import MarketScanner
from src.scanner_runner import ScannerRunner
from src.signals import SIGNAL_BUY, SIGNAL_SELL
from src.trade_plan import TradePlan, TradePlanCalculator


# ==============================================================================
# Helpers
# ==============================================================================

def _make_dummy_mf(is_approved: bool = True, score: float = 85.0) -> Any:
    res = MagicMock()
    res.is_approved = is_approved
    res.evidence_score = score
    res.approval_reason = "Approved" if is_approved else "Rejected"
    res.rejection_reasons = () if is_approved else ("Filter rejected",)
    res.conflicting_factors = () if is_approved else ("market_context",)

    t_ev = MagicMock()
    t_ev.summary = "Bullish"
    t_ev.status = "BULLISH_CONFIRMATION"
    res.technical_evidence = t_ev

    v_ev = MagicMock()
    v_ev.summary = "Volume up"
    v_ev.status = "VOLUME_EXPANSION"
    v_ev.relative_volume = 1.8
    v_ev.is_volume_expansion = True
    v_ev.is_breakout_supported = True
    v_ev.is_climax_volume = False
    v_ev.is_volume_deficient = False
    res.volume_evidence = v_ev

    c_ev = MagicMock()
    c_ev.summary = "Market ok"
    c_ev.status = "FAVORABLE"
    res.market_context_evidence = c_ev

    n_ev = MagicMock()
    n_ev.summary = "News neutral"
    n_ev.status = "NEUTRAL"
    n_ev.provider_status = "OK"
    n_ev.articles = ["article"]
    n_ev.overall_sentiment = "NEUTRAL"
    res.news_evidence = n_ev
    return res


def _make_plan(
    entry: float = 50000.0,
    atr: float = 500.0,
    signal: str = SIGNAL_BUY,
    symbol: str = "BTCUSDT",
    timeframe: str = "1h",
    candle_close_time: int = 1_700_000_000_000,
) -> TradePlan:
    calc = TradePlanCalculator()
    return calc.calculate_trade_plan(
        signal=signal,
        entry_reference=entry,
        atr=atr,
        symbol=symbol,
        timeframe=timeframe,
        candle_close_time=candle_close_time,
    )


def _make_candle(
    symbol: str = "BTCUSDT",
    timeframe: str = "1h",
    open_time: int = 1_700_000_000_000,
    open_p: float = 50000.0,
    high_p: float | None = None,
    low_p: float | None = None,
    close_p: float | None = None,
    volume: float = 100.0,
    close_time: int | None = None,
    is_closed: bool = True,
) -> Candle:
    hp = high_p if high_p is not None else round(open_p * 1.002, 4)
    lp = low_p if low_p is not None else round(open_p * 0.998, 4)
    cp = close_p if close_p is not None else open_p
    c_close = close_time if close_time is not None else (open_time + 3_599_999)
    return Candle(
        symbol=symbol,
        timeframe=timeframe,
        open_time=open_time,
        open_price=open_p,
        high_price=hp,
        low_price=lp,
        close_price=cp,
        volume=volume,
        close_time=c_close,
        is_closed=is_closed,
    )


# ==============================================================================
# Reliability Scenarios (1 through 12)
# ==============================================================================

def test_rel_01_no_new_alerts_existing_trades_progress(tmp_path: Path) -> None:
    """1. A scan produces no new alerts, but existing trades still progress."""
    db_file = tmp_path / "rel01.db"
    mgr = create_forward_tracking_manager(backend=BACKEND_SQLITE, db_path_or_url=db_file)
    try:
        t0 = 1_700_000_000_000
        rec = mgr.record_decision(
            symbol="BTCUSDT",
            timeframe="1h",
            candle_close_time=t0,
            baseline_signal=SIGNAL_BUY,
            multi_factor_result=_make_dummy_mf(is_approved=True),
            trade_plan=_make_plan(entry=50000.0, candle_close_time=t0),
        )

        c_next = _make_candle(open_time=t0, open_p=50000.0)
        mock_scanner = MagicMock(spec=MarketScanner)
        mock_cclient = MagicMock()
        mock_cclient.get_candles.return_value = [c_next]
        mock_scanner.candlestick_client = mock_cclient
        mock_scanner.scan_once.return_value = []  # 0 alerts

        runner = ScannerRunner(scanner=mock_scanner, forward_tracking_manager=mgr)
        completed = runner.run(max_iterations=1)
        assert completed == 1

        res = mgr.get_record(rec.signal_id)
        assert res.status == TRACKING_STATUS_ACTIVE
        assert res.fill_price is not None
    finally:
        mgr.close()


def test_rel_02_required_candle_missing(tmp_path: Path) -> None:
    """2. A required candle is missing."""
    db_file = tmp_path / "rel02.db"
    mgr = create_forward_tracking_manager(backend=BACKEND_SQLITE, db_path_or_url=db_file)
    try:
        t0 = 1_700_000_000_000
        rec = mgr.record_decision(
            symbol="BTCUSDT",
            timeframe="1h",
            candle_close_time=t0,
            baseline_signal=SIGNAL_BUY,
            multi_factor_result=_make_dummy_mf(is_approved=True),
            trade_plan=_make_plan(entry=50000.0, candle_close_time=t0),
        )

        mock_scanner = MagicMock(spec=MarketScanner)
        mock_cclient = MagicMock()
        mock_cclient.get_candles.return_value = []  # Missing candles
        mock_scanner.candlestick_client = mock_cclient
        mock_scanner.scan_once.return_value = []

        runner = ScannerRunner(scanner=mock_scanner, forward_tracking_manager=mgr)
        runner.run(max_iterations=1)

        res = mgr.get_record(rec.signal_id)
        assert res.status == TRACKING_STATUS_PENDING
        assert res.fill_price is None
    finally:
        mgr.close()


def test_rel_03_public_api_call_fails(tmp_path: Path) -> None:
    """3. A public API call fails."""
    db_file = tmp_path / "rel03.db"
    mgr = create_forward_tracking_manager(backend=BACKEND_SQLITE, db_path_or_url=db_file)
    try:
        t0 = 1_700_000_000_000
        rec = mgr.record_decision(
            symbol="BTCUSDT",
            timeframe="1h",
            candle_close_time=t0,
            baseline_signal=SIGNAL_BUY,
            multi_factor_result=_make_dummy_mf(is_approved=True),
            trade_plan=_make_plan(entry=50000.0, candle_close_time=t0),
        )

        mock_scanner = MagicMock(spec=MarketScanner)
        mock_cclient = MagicMock()
        mock_cclient.get_candles.side_effect = MarketDataError("HTTP 502 Bad Gateway")
        mock_scanner.candlestick_client = mock_cclient
        mock_scanner.scan_once.return_value = []

        runner = ScannerRunner(scanner=mock_scanner, forward_tracking_manager=mgr)
        runner.run(max_iterations=1)

        res = mgr.get_record(rec.signal_id)
        assert res.status == TRACKING_STATUS_PENDING
        assert res.fill_price is None
    finally:
        mgr.close()


def test_rel_04_one_symbol_fails_other_symbols_remain_processable(tmp_path: Path) -> None:
    """4. One symbol fails while other symbols remain processable."""
    db_file = tmp_path / "rel04.db"
    mgr = create_forward_tracking_manager(backend=BACKEND_SQLITE, db_path_or_url=db_file)
    try:
        t0 = 1_700_000_000_000
        # Trade 1: BTCUSDT (will fail on candle fetch)
        rec_btc = mgr.record_decision(
            symbol="BTCUSDT",
            timeframe="1h",
            candle_close_time=t0,
            baseline_signal=SIGNAL_BUY,
            multi_factor_result=_make_dummy_mf(is_approved=True),
            trade_plan=_make_plan(entry=50000.0, candle_close_time=t0, symbol="BTCUSDT"),
        )
        # Trade 2: ETHUSDT (will succeed)
        rec_eth = mgr.record_decision(
            symbol="ETHUSDT",
            timeframe="1h",
            candle_close_time=t0,
            baseline_signal=SIGNAL_BUY,
            multi_factor_result=_make_dummy_mf(is_approved=True),
            trade_plan=_make_plan(entry=2500.0, candle_close_time=t0, symbol="ETHUSDT"),
        )

        c_eth = _make_candle(symbol="ETHUSDT", open_time=t0, open_p=2500.0)

        def mock_get_candles(symbol: str, timeframe: str, **kwargs: Any) -> list[Candle]:
            if symbol == "BTCUSDT":
                raise MarketDataError("Binance API error for BTCUSDT")
            elif symbol == "ETHUSDT":
                return [c_eth]
            return []

        mock_scanner = MagicMock(spec=MarketScanner)
        mock_cclient = MagicMock()
        mock_cclient.get_candles.side_effect = mock_get_candles
        mock_scanner.candlestick_client = mock_cclient
        mock_scanner.scan_once.return_value = []

        runner = ScannerRunner(scanner=mock_scanner, forward_tracking_manager=mgr)
        # runner.run catches outcome processing error and logs warning
        runner.run(max_iterations=1)

        # ETHUSDT must have progressed to ACTIVE despite BTCUSDT failing!
        eth_res = mgr.get_record(rec_eth.signal_id)
        assert eth_res.status == TRACKING_STATUS_ACTIVE
        assert eth_res.fill_price is not None

        # BTCUSDT remains safely in PENDING_FILL without corruption
        btc_res = mgr.get_record(rec_btc.signal_id)
        assert btc_res.status == TRACKING_STATUS_PENDING
        assert btc_res.fill_price is None
    finally:
        mgr.close()


def test_rel_05_record_created_during_scan_not_double_filled(tmp_path: Path) -> None:
    """5. A record is created during a scan and not filled on decision cycle."""
    db_file = tmp_path / "rel05.db"
    mgr = create_forward_tracking_manager(backend=BACKEND_SQLITE, db_path_or_url=db_file)
    try:
        t0 = 1_700_000_000_000
        # Scanner runner creates record during scan cycle
        mock_scanner = MagicMock(spec=MarketScanner)
        c_candle = _make_candle(open_time=t0, open_p=50000.0)
        mock_cclient = MagicMock()
        mock_cclient.get_candles.return_value = [c_candle]
        mock_scanner.candlestick_client = mock_cclient

        runner = ScannerRunner(scanner=mock_scanner, forward_tracking_manager=mgr)

        # In run_scan_cycle, open_signal_ids_at_start is inspected before scan_once
        # Now create a record as if discovered during scan_once
        def scan_and_record():
            rec = mgr.record_decision(
                symbol="BTCUSDT",
                timeframe="1h",
                candle_close_time=t0,
                baseline_signal=SIGNAL_BUY,
                multi_factor_result=_make_dummy_mf(is_approved=True),
                trade_plan=_make_plan(entry=50000.0, candle_close_time=t0),
            )
            return []

        mock_scanner.scan_once.side_effect = scan_and_record
        runner.run(max_iterations=1)

        # The new record must still be PENDING_FILL because it was not in open_signal_ids_at_start!
        records = mgr.list_open_records()
        assert len(records) == 1
        assert records[0].status == TRACKING_STATUS_PENDING
        assert records[0].fill_price is None
    finally:
        mgr.close()


def test_rel_06_duplicate_candle_presented(tmp_path: Path) -> None:
    """6. A duplicate candle is presented (idempotency)."""
    db_file = tmp_path / "rel06.db"
    mgr = create_forward_tracking_manager(backend=BACKEND_SQLITE, db_path_or_url=db_file)
    try:
        t0 = 1_700_000_000_000
        rec = mgr.record_decision(
            symbol="BTCUSDT",
            timeframe="1h",
            candle_close_time=t0,
            baseline_signal=SIGNAL_BUY,
            multi_factor_result=_make_dummy_mf(is_approved=True),
            trade_plan=_make_plan(entry=50000.0, candle_close_time=t0),
        )
        c1 = _make_candle(open_time=t0, open_p=50000.0)
        mgr.update_outcomes([c1])
        r1 = mgr.get_record(rec.signal_id)

        # Feed the exact same candle again
        mgr.update_outcomes([c1])
        r2 = mgr.get_record(rec.signal_id)

        assert r1.status == r2.status == TRACKING_STATUS_ACTIVE
        assert r1.fill_price == r2.fill_price
        assert r1.bars_observed == r2.bars_observed
    finally:
        mgr.close()


def test_rel_07_process_stops_during_transaction(tmp_path: Path) -> None:
    """7. A process stops during a transaction (atomic rollback)."""
    db_file = tmp_path / "rel07.db"
    mgr = create_forward_tracking_manager(backend=BACKEND_SQLITE, db_path_or_url=db_file)
    try:
        t0 = 1_700_000_000_000
        rec1 = mgr.record_decision(
            symbol="BTCUSDT",
            timeframe="1h",
            candle_close_time=t0,
            baseline_signal=SIGNAL_BUY,
            multi_factor_result=_make_dummy_mf(is_approved=True),
            trade_plan=_make_plan(entry=50000.0, candle_close_time=t0, symbol="BTCUSDT"),
        )
        rec2 = mgr.record_decision(
            symbol="ETHUSDT",
            timeframe="1h",
            candle_close_time=t0,
            baseline_signal=SIGNAL_BUY,
            multi_factor_result=_make_dummy_mf(is_approved=True),
            trade_plan=_make_plan(entry=2500.0, candle_close_time=t0, symbol="ETHUSDT"),
        )

        repo = getattr(mgr.backend, "_repo")
        orig_update = repo.update_record
        count = 0

        def crash_on_second(record: Any, *args: Any, **kwargs: Any) -> Any:
            nonlocal count
            count += 1
            if count == 2:
                raise SystemExit("Simulated abrupt process termination")
            return orig_update(record, *args, **kwargs)

        r1_mod = copy.copy(rec1)
        r1_mod.status = TRACKING_STATUS_ACTIVE
        r2_mod = copy.copy(rec2)
        r2_mod.status = TRACKING_STATUS_ACTIVE

        with patch.object(repo, "update_record", side_effect=crash_on_second):
            with pytest.raises(SystemExit):
                mgr.backend.save_updated_records([r1_mod, r2_mod])

        # Verify neither was partially committed
        assert repo.get_record(rec1.signal_id).status == TRACKING_STATUS_PENDING
        assert repo.get_record(rec2.signal_id).status == TRACKING_STATUS_PENDING
    finally:
        mgr.close()


def test_rel_08_restart_and_resume_from_persisted_state(tmp_path: Path) -> None:
    """8. The process restarts and resumes from persisted state."""
    db_file = tmp_path / "rel08.db"
    t0 = 1_700_000_000_000

    # Phase 1: create and fill trade
    mgr1 = create_forward_tracking_manager(backend=BACKEND_SQLITE, db_path_or_url=db_file)
    rec = mgr1.record_decision(
        symbol="BTCUSDT",
        timeframe="1h",
        candle_close_time=t0,
        baseline_signal=SIGNAL_BUY,
        multi_factor_result=_make_dummy_mf(is_approved=True),
        trade_plan=_make_plan(entry=50000.0, candle_close_time=t0),
    )
    c1 = _make_candle(open_time=t0, open_p=50000.0)
    mgr1.update_outcomes([c1])
    assert mgr1.get_record(rec.signal_id).status == TRACKING_STATUS_ACTIVE
    mgr1.close()

    # Phase 2: process restarts, loads state, and resolves trade
    mgr2 = create_forward_tracking_manager(backend=BACKEND_SQLITE, db_path_or_url=db_file)
    try:
        assert mgr2.get_record(rec.signal_id).status == TRACKING_STATUS_ACTIVE
        c2 = _make_candle(open_time=t0 + 3_600_000, open_p=50000.0, high_p=51000.0)  # TP1
        mgr2.update_outcomes([c2])
        res = mgr2.get_record(rec.signal_id)
        assert res.status == TRACKING_STATUS_RESOLVED
        assert res.outcome == TRACKING_OUTCOME_TP1
    finally:
        mgr2.close()


def test_rel_09_terminal_trade_encountered_again(tmp_path: Path) -> None:
    """9. A terminal trade is encountered again."""
    db_file = tmp_path / "rel09.db"
    mgr = create_forward_tracking_manager(backend=BACKEND_SQLITE, db_path_or_url=db_file)
    try:
        t0 = 1_700_000_000_000
        rec = mgr.record_decision(
            symbol="BTCUSDT",
            timeframe="1h",
            candle_close_time=t0,
            baseline_signal=SIGNAL_BUY,
            multi_factor_result=_make_dummy_mf(is_approved=True),
            trade_plan=_make_plan(entry=50000.0, candle_close_time=t0),
        )
        c1 = _make_candle(open_time=t0, open_p=50000.0)
        c2 = _make_candle(open_time=t0 + 3_600_000, open_p=50000.0, high_p=51000.0)
        mgr.update_outcomes([c1, c2])

        res = mgr.get_record(rec.signal_id)
        assert res.status == TRACKING_STATUS_RESOLVED

        # Feed 10 more candles; terminal trade must ignore them all
        more_candles = [_make_candle(open_time=t0 + i * 3_600_000, open_p=52000.0) for i in range(2, 12)]
        updated = mgr.update_outcomes(more_candles)
        assert updated == 0
        assert mgr.get_record(rec.signal_id).status == TRACKING_STATUS_RESOLVED
    finally:
        mgr.close()


def test_rel_10_rejected_filtered_trade_encountered_again(tmp_path: Path) -> None:
    """10. A rejected FILTERED trade is encountered again."""
    db_file = tmp_path / "rel10.db"
    mgr = create_forward_tracking_manager(backend=BACKEND_SQLITE, db_path_or_url=db_file)
    try:
        t0 = 1_700_000_000_000
        rec = mgr.record_decision(
            symbol="BTCUSDT",
            timeframe="1h",
            candle_close_time=t0,
            baseline_signal=SIGNAL_BUY,
            multi_factor_result=_make_dummy_mf(is_approved=False),
            trade_plan=_make_plan(entry=50000.0, candle_close_time=t0),
        )
        assert rec.status == TRACKING_STATUS_REJECTED

        c1 = _make_candle(open_time=t0, open_p=50000.0)
        mgr.update_outcomes([c1])

        res = mgr.get_record(rec.signal_id)
        assert res.status == TRACKING_STATUS_REJECTED
        assert res.fill_price is None
    finally:
        mgr.close()


def test_rel_11_multiple_open_records_share_same_symbol_and_timeframe(tmp_path: Path) -> None:
    """11. Multiple open records share the same symbol and timeframe."""
    db_file = tmp_path / "rel11.db"
    mgr = create_forward_tracking_manager(backend=BACKEND_SQLITE, db_path_or_url=db_file)
    try:
        t0 = 1_700_000_000_000
        # Two signals for BTCUSDT 1h at t0 and t0 + 3_600_000
        rec1 = mgr.record_decision(
            symbol="BTCUSDT",
            timeframe="1h",
            candle_close_time=t0,
            baseline_signal=SIGNAL_BUY,
            multi_factor_result=_make_dummy_mf(is_approved=True),
            trade_plan=_make_plan(entry=50000.0, candle_close_time=t0),
        )
        rec2 = mgr.record_decision(
            symbol="BTCUSDT",
            timeframe="1h",
            candle_close_time=t0 + 3_600_000,
            baseline_signal=SIGNAL_BUY,
            multi_factor_result=_make_dummy_mf(is_approved=True),
            trade_plan=_make_plan(entry=50500.0, candle_close_time=t0 + 3_600_000),
        )

        c1 = _make_candle(open_time=t0, open_p=50000.0)
        c2 = _make_candle(open_time=t0 + 3_600_000, open_p=50500.0)

        mgr.update_outcomes([c1, c2])

        r1 = mgr.get_record(rec1.signal_id)
        r2 = mgr.get_record(rec2.signal_id)

        assert r1.status == TRACKING_STATUS_ACTIVE
        assert r2.status == TRACKING_STATUS_ACTIVE
        assert r1.fill_time_ms == t0
        assert r2.fill_time_ms == t0 + 3_600_000
    finally:
        mgr.close()


def test_rel_12_multiple_symbols_different_latest_candle_timestamps(tmp_path: Path) -> None:
    """12. Multiple symbols have different latest closed-candle timestamps."""
    db_file = tmp_path / "rel12.db"
    mgr = create_forward_tracking_manager(backend=BACKEND_SQLITE, db_path_or_url=db_file)
    try:
        t_btc = 1_700_000_000_000
        t_eth = 1_700_003_600_000  # 1 hour later

        rec_btc = mgr.record_decision(
            symbol="BTCUSDT",
            timeframe="1h",
            candle_close_time=t_btc,
            baseline_signal=SIGNAL_BUY,
            multi_factor_result=_make_dummy_mf(is_approved=True),
            trade_plan=_make_plan(entry=50000.0, candle_close_time=t_btc, symbol="BTCUSDT"),
        )
        rec_eth = mgr.record_decision(
            symbol="ETHUSDT",
            timeframe="1h",
            candle_close_time=t_eth,
            baseline_signal=SIGNAL_BUY,
            multi_factor_result=_make_dummy_mf(is_approved=True),
            trade_plan=_make_plan(entry=2500.0, candle_close_time=t_eth, symbol="ETHUSDT"),
        )

        c_btc = _make_candle(symbol="BTCUSDT", open_time=t_btc, open_p=50000.0)
        c_eth = _make_candle(symbol="ETHUSDT", open_time=t_eth, open_p=2500.0)

        # Batch update with mixed timestamps
        mgr.update_outcomes([c_btc, c_eth])

        r_btc = mgr.get_record(rec_btc.signal_id)
        r_eth = mgr.get_record(rec_eth.signal_id)

        assert r_btc.status == TRACKING_STATUS_ACTIVE
        assert r_btc.fill_time_ms == t_btc

        assert r_eth.status == TRACKING_STATUS_ACTIVE
        assert r_eth.fill_time_ms == t_eth
    finally:
        mgr.close()
