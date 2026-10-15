"""Milestone 4.24: Complete Trade Lifecycle and Persistence Audit Tests.

Systematically verifies all 17 mandatory lifecycle and persistence invariants:
 1. New signals begin in the correct pending state.
 2. A signal cannot fill on its own decision candle.
 3. The next eligible closed candle controls the fill.
 4. Entry slippage is applied exactly once.
 5. Fees are calculated using the documented accounting convention.
 6. Only eligible subsequent candles can advance an open trade.
 7. SL and TP checks use the documented conservative ambiguity rule.
 8. Expiry occurs only at the configured threshold.
 9. Terminal records cannot regress during normal lifecycle operations.
10. Rejected FILTERED candidates cannot be executed accidentally.
11. BASELINE and FILTERED positions remain distinct.
12. Reprocessing identical data is idempotent.
13. Missing candles do not create false fills or exits.
14. API errors do not create fabricated outcomes.
15. Database transactions roll back correctly on injected failures.
16. Closing and reopening SQLite preserves all expected fields.
17. JSON and SQLite behavior is consistent where the interface promises equivalent behavior.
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
    BACKEND_JSON,
    BACKEND_SQLITE,
    TRACKING_OUTCOME_AMBIGUOUS,
    TRACKING_OUTCOME_EXPIRED,
    TRACKING_OUTCOME_REJECTED,
    TRACKING_OUTCOME_SL,
    TRACKING_OUTCOME_TP1,
    TRACKING_STATUS_ACTIVE,
    TRACKING_STATUS_EXPIRED,
    TRACKING_STATUS_PENDING,
    TRACKING_STATUS_REJECTED,
    TRACKING_STATUS_RESOLVED,
    ForwardTrackedRecord,
    ForwardTrackingManager,
    create_forward_tracking_manager,
)
from src.repository import (
    IntegrityViolationError,
)
from src.signals import SIGNAL_BUY, SIGNAL_SELL
from src.trade_plan import TradePlan, TradePlanCalculator


# ==============================================================================
# Helpers & Fixtures
# ==============================================================================

def _make_dummy_mf(is_approved: bool = True, score: float = 85.0) -> Any:
    res = MagicMock()
    res.is_approved = is_approved
    res.evidence_score = score
    res.approval_reason = "Strong setup" if is_approved else "Rejection"
    res.rejection_reasons = () if is_approved else ("Filter blocked",)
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
# Invariant Tests (1 through 17)
# ==============================================================================

def test_inv_01_new_signals_begin_in_correct_pending_state(tmp_path: Path) -> None:
    """Invariant 1: New signals begin in the correct pending state."""
    db_file = tmp_path / "inv01.db"
    mgr = create_forward_tracking_manager(backend=BACKEND_SQLITE, db_path_or_url=db_file)
    try:
        # Case A: Approved
        rec_app = mgr.record_decision(
            symbol="BTCUSDT",
            timeframe="1h",
            candle_close_time=1_700_000_000_000,
            baseline_signal=SIGNAL_BUY,
            multi_factor_result=_make_dummy_mf(is_approved=True),
            trade_plan=_make_plan(entry=50000.0),
        )
        assert rec_app.status == TRACKING_STATUS_PENDING
        assert rec_app.baseline_status == TRACKING_STATUS_PENDING
        assert rec_app.fill_price is None

        # Case B: Rejected
        rec_rej = mgr.record_decision(
            symbol="ETHUSDT",
            timeframe="1h",
            candle_close_time=1_700_000_000_000,
            baseline_signal=SIGNAL_SELL,
            multi_factor_result=_make_dummy_mf(is_approved=False),
            trade_plan=_make_plan(entry=2500.0, signal=SIGNAL_SELL, symbol="ETHUSDT"),
        )
        assert rec_rej.status == TRACKING_STATUS_REJECTED
        assert rec_rej.baseline_status == TRACKING_STATUS_PENDING
        assert rec_rej.fill_price is None
    finally:
        mgr.close()


def test_inv_02_signal_cannot_fill_on_its_own_decision_candle(tmp_path: Path) -> None:
    """Invariant 2: A signal cannot fill on its own decision candle."""
    db_file = tmp_path / "inv02.db"
    mgr = create_forward_tracking_manager(backend=BACKEND_SQLITE, db_path_or_url=db_file)
    try:
        t_decision_close = 1_700_003_599_999
        t_decision_open = 1_700_000_000_000
        rec = mgr.record_decision(
            symbol="BTCUSDT",
            timeframe="1h",
            candle_close_time=t_decision_close,
            baseline_signal=SIGNAL_BUY,
            multi_factor_result=_make_dummy_mf(is_approved=True),
            trade_plan=_make_plan(entry=50000.0, candle_close_time=t_decision_close),
        )

        # Candle that IS the decision candle (open_time < t_decision_close, close_time == t_decision_close)
        c_decision = _make_candle(open_time=t_decision_open, open_p=50000.0, close_time=t_decision_close)

        updated = mgr.update_outcomes([c_decision])
        assert updated == 0
        rec_check = mgr.get_record(rec.signal_id)
        assert rec_check is not None
        assert rec_check.status == TRACKING_STATUS_PENDING
        assert rec_check.fill_price is None
    finally:
        mgr.close()


def test_inv_03_next_eligible_closed_candle_controls_fill(tmp_path: Path) -> None:
    """Invariant 3: The next eligible closed candle controls the fill."""
    db_file = tmp_path / "inv03.db"
    slip_rate = 0.0005
    mgr = create_forward_tracking_manager(
        backend=BACKEND_SQLITE,
        db_path_or_url=db_file,
        slippage_rate=slip_rate,
    )
    try:
        t_decision_close = 1_700_000_000_000
        rec = mgr.record_decision(
            symbol="BTCUSDT",
            timeframe="1h",
            candle_close_time=t_decision_close,
            baseline_signal=SIGNAL_BUY,
            multi_factor_result=_make_dummy_mf(is_approved=True),
            trade_plan=_make_plan(entry=50000.0, candle_close_time=t_decision_close),
        )

        # Unclosed next candle should not fill
        c_unclosed = _make_candle(open_time=t_decision_close, open_p=50100.0, is_closed=False)
        mgr.update_outcomes([c_unclosed])
        assert mgr.get_record(rec.signal_id).status == TRACKING_STATUS_PENDING

        # Fully closed next candle fills
        c_closed = _make_candle(open_time=t_decision_close, open_p=50100.0, is_closed=True)
        mgr.update_outcomes([c_closed])
        rec_active = mgr.get_record(rec.signal_id)
        assert rec_active.status == TRACKING_STATUS_ACTIVE
        assert rec_active.fill_price == pytest.approx(50100.0 * (1.0 + slip_rate), abs=1e-4)
        assert rec_active.fill_time_ms == t_decision_close
    finally:
        mgr.close()


def test_inv_04_entry_slippage_applied_exactly_once(tmp_path: Path) -> None:
    """Invariant 4: Entry slippage is applied exactly once."""
    db_file = tmp_path / "inv04.db"
    slip_rate = 0.001
    mgr = create_forward_tracking_manager(
        backend=BACKEND_SQLITE,
        db_path_or_url=db_file,
        slippage_rate=slip_rate,
    )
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
        rec1 = mgr.get_record(rec.signal_id)
        expected_fill = 50000.0 * 1.001
        assert rec1.fill_price == pytest.approx(expected_fill, abs=1e-4)

        # Subsequent bar
        c2 = _make_candle(open_time=t0 + 3_600_000, open_p=50100.0)
        mgr.update_outcomes([c2])
        rec2 = mgr.get_record(rec.signal_id)
        assert rec2.fill_price == pytest.approx(expected_fill, abs=1e-4)
    finally:
        mgr.close()


def test_inv_05_fees_calculated_using_documented_accounting_convention(tmp_path: Path) -> None:
    """Invariant 5: Fees are calculated using the documented accounting convention."""
    db_file = tmp_path / "inv05.db"
    fee_rate = 0.001
    slip_rate = 0.0005
    notional = 1000.0
    mgr = create_forward_tracking_manager(
        backend=BACKEND_SQLITE,
        db_path_or_url=db_file,
        fee_rate=fee_rate,
        slippage_rate=slip_rate,
        trade_notional_usd=notional,
    )
    try:
        t0 = 1_700_000_000_000
        rec = mgr.record_decision(
            symbol="BTCUSDT",
            timeframe="1h",
            candle_close_time=t0,
            baseline_signal=SIGNAL_BUY,
            multi_factor_result=_make_dummy_mf(is_approved=True),
            trade_plan=_make_plan(entry=50000.0, atr=500.0, candle_close_time=t0),  # TP1=50750
        )
        # Bar 1 fill: open 50000 -> fill = 50000 * 1.0005 = 50025.0
        c1 = _make_candle(open_time=t0, open_p=50000.0)
        # Bar 2 hits TP1: high 51000 -> raw_exit 50750 -> exit_p = 50750 * 0.9995 = 50724.625
        c2 = _make_candle(open_time=t0 + 3_600_000, open_p=50050.0, high_p=51000.0)
        mgr.update_outcomes([c1, c2])

        res = mgr.get_record(rec.signal_id)
        fill_p = res.fill_price
        exit_p = res.exit_price
        qty = notional / fill_p
        expected_entry_fee = notional * fee_rate
        expected_exit_fee = qty * exit_p * fee_rate
        expected_tot_fees = round(expected_entry_fee + expected_exit_fee, 2)
        assert res.fees_paid == pytest.approx(expected_tot_fees, abs=0.01)
    finally:
        mgr.close()


def test_inv_06_only_eligible_subsequent_candles_advance_open_trade(tmp_path: Path) -> None:
    """Invariant 6: Only eligible subsequent candles can advance an open trade."""
    db_file = tmp_path / "inv06.db"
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
        # Fill on bar 1
        c1 = _make_candle(open_time=t0, open_p=50000.0)
        mgr.update_outcomes([c1])
        assert mgr.get_record(rec.signal_id).bars_observed == 1

        # Feed old candle (prior to fill)
        c_old = _make_candle(open_time=t0 - 3_600_000, open_p=49000.0)
        mgr.update_outcomes([c_old])
        assert mgr.get_record(rec.signal_id).bars_observed == 1

        # Feed candle for different symbol
        c_eth = _make_candle(symbol="ETHUSDT", open_time=t0 + 3_600_000, open_p=2500.0)
        mgr.update_outcomes([c_eth])
        assert mgr.get_record(rec.signal_id).bars_observed == 1
    finally:
        mgr.close()


def test_inv_07_sl_tp_conservative_ambiguity_rule(tmp_path: Path) -> None:
    """Invariant 7: SL and TP checks use the documented conservative ambiguity rule."""
    db_file = tmp_path / "inv07.db"
    mgr = create_forward_tracking_manager(
        backend=BACKEND_SQLITE,
        db_path_or_url=db_file,
        conservative_same_candle=True,
    )
    try:
        t0 = 1_700_000_000_000
        plan = _make_plan(entry=50000.0, atr=500.0, candle_close_time=t0)  # SL=49000, TP1=50750
        rec = mgr.record_decision(
            symbol="BTCUSDT",
            timeframe="1h",
            candle_close_time=t0,
            baseline_signal=SIGNAL_BUY,
            multi_factor_result=_make_dummy_mf(is_approved=True),
            trade_plan=plan,
        )
        c1 = _make_candle(open_time=t0, open_p=50000.0)
        # Candle touching both TP1 (50750) and SL (49000)
        c_both = _make_candle(open_time=t0 + 3_600_000, open_p=50000.0, high_p=51000.0, low_p=48000.0)
        mgr.update_outcomes([c1, c_both])

        res = mgr.get_record(rec.signal_id)
        assert res.status == TRACKING_STATUS_RESOLVED
        assert res.outcome == TRACKING_OUTCOME_AMBIGUOUS
        assert res.net_pnl < 0.0
    finally:
        mgr.close()


def test_inv_08_expiry_occurs_only_at_configured_threshold(tmp_path: Path) -> None:
    """Invariant 8: Expiry occurs only at the configured threshold."""
    db_file = tmp_path / "inv08.db"
    mgr = create_forward_tracking_manager(
        backend=BACKEND_SQLITE,
        db_path_or_url=db_file,
        max_expiry_bars=5,
    )
    try:
        t0 = 1_700_000_000_000
        rec = mgr.record_decision(
            symbol="BTCUSDT",
            timeframe="1h",
            candle_close_time=t0,
            baseline_signal=SIGNAL_BUY,
            multi_factor_result=_make_dummy_mf(is_approved=True),
            trade_plan=_make_plan(entry=50000.0, atr=500.0, candle_close_time=t0),
        )
        # Bar 1 to 4: within bounds
        bars = [_make_candle(open_time=t0 + i * 3_600_000, open_p=50000.0, high_p=50100.0, low_p=49900.0) for i in range(4)]
        mgr.update_outcomes(bars)
        assert mgr.get_record(rec.signal_id).status == TRACKING_STATUS_ACTIVE
        assert mgr.get_record(rec.signal_id).bars_observed == 4

        # Bar 5: hits max_expiry_bars (5)
        bar5 = _make_candle(open_time=t0 + 4 * 3_600_000, open_p=50000.0, high_p=50100.0, low_p=49900.0)
        mgr.update_outcomes([bar5])
        res = mgr.get_record(rec.signal_id)
        assert res.status == TRACKING_STATUS_EXPIRED
        assert res.outcome == TRACKING_OUTCOME_EXPIRED
        assert res.bars_observed == 5
    finally:
        mgr.close()


def test_inv_09_terminal_records_cannot_regress_during_normal_lifecycle(tmp_path: Path) -> None:
    """Invariant 9: Terminal records cannot regress during normal lifecycle operations."""
    db_file = tmp_path / "inv09.db"
    mgr = create_forward_tracking_manager(backend=BACKEND_SQLITE, db_path_or_url=db_file)
    try:
        t0 = 1_700_000_000_000
        rec = mgr.record_decision(
            symbol="BTCUSDT",
            timeframe="1h",
            candle_close_time=t0,
            baseline_signal=SIGNAL_BUY,
            multi_factor_result=_make_dummy_mf(is_approved=True),
            trade_plan=_make_plan(entry=50000.0, atr=500.0, candle_close_time=t0),
        )
        c1 = _make_candle(open_time=t0, open_p=50000.0)
        c2 = _make_candle(open_time=t0 + 3_600_000, open_p=50000.0, high_p=51000.0)  # TP1
        mgr.update_outcomes([c1, c2])

        res = mgr.get_record(rec.signal_id)
        assert res.status == TRACKING_STATUS_RESOLVED

        repo = getattr(mgr.backend, "_repo")
        rec_mutated = copy.copy(res)
        rec_mutated.status = TRACKING_STATUS_ACTIVE
        with pytest.raises(IntegrityViolationError, match="Cannot revert terminal FILTERED trade"):
            repo.update_record(rec_mutated)
    finally:
        mgr.close()


def test_inv_10_rejected_filtered_candidates_cannot_be_executed_accidentally(tmp_path: Path) -> None:
    """Invariant 10: Rejected FILTERED candidates cannot be executed accidentally."""
    db_file = tmp_path / "inv10.db"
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

        # Feed candles
        c1 = _make_candle(open_time=t0, open_p=50000.0)
        c2 = _make_candle(open_time=t0 + 3_600_000, open_p=50000.0, high_p=51000.0)
        mgr.update_outcomes([c1, c2])

        res = mgr.get_record(rec.signal_id)
        assert res.status == TRACKING_STATUS_REJECTED
        assert res.fill_price is None
        assert res.net_pnl is None
        assert res.outcome == TRACKING_OUTCOME_REJECTED
    finally:
        mgr.close()


def test_inv_11_baseline_and_filtered_positions_remain_distinct(tmp_path: Path) -> None:
    """Invariant 11: BASELINE and FILTERED positions remain distinct."""
    db_file = tmp_path / "inv11.db"
    mgr = create_forward_tracking_manager(backend=BACKEND_SQLITE, db_path_or_url=db_file)
    try:
        t0 = 1_700_000_000_000
        rec = mgr.record_decision(
            symbol="BTCUSDT",
            timeframe="1h",
            candle_close_time=t0,
            baseline_signal=SIGNAL_BUY,
            multi_factor_result=_make_dummy_mf(is_approved=False),
            trade_plan=_make_plan(entry=50000.0, atr=500.0, candle_close_time=t0),
        )
        c1 = _make_candle(open_time=t0, open_p=50000.0)
        c2 = _make_candle(open_time=t0 + 3_600_000, open_p=50000.0, high_p=51000.0)
        mgr.update_outcomes([c1, c2])

        res = mgr.get_record(rec.signal_id)
        # FILTERED stays REJECTED
        assert res.status == TRACKING_STATUS_REJECTED
        assert res.outcome == TRACKING_OUTCOME_REJECTED
        # BASELINE progressed to RESOLVED
        assert res.baseline_status == TRACKING_STATUS_RESOLVED
        assert res.baseline_outcome == TRACKING_OUTCOME_TP1
        assert res.baseline_net_pnl is not None and res.baseline_net_pnl > 0.0
    finally:
        mgr.close()


def test_inv_12_reprocessing_identical_data_is_idempotent(tmp_path: Path) -> None:
    """Invariant 12: Reprocessing identical data is idempotent."""
    db_file = tmp_path / "inv12.db"
    mgr = create_forward_tracking_manager(backend=BACKEND_SQLITE, db_path_or_url=db_file)
    try:
        t0 = 1_700_000_000_000
        rec = mgr.record_decision(
            symbol="BTCUSDT",
            timeframe="1h",
            candle_close_time=t0,
            baseline_signal=SIGNAL_BUY,
            multi_factor_result=_make_dummy_mf(is_approved=True),
            trade_plan=_make_plan(entry=50000.0, atr=500.0, candle_close_time=t0),
        )
        c1 = _make_candle(open_time=t0, open_p=50000.0)
        c2 = _make_candle(open_time=t0 + 3_600_000, open_p=50000.0, high_p=51000.0)

        mgr.update_outcomes([c1, c2])
        r1 = mgr.get_record(rec.signal_id)

        # Reprocess exactly the same candles
        mgr.update_outcomes([c1, c2])
        r2 = mgr.get_record(rec.signal_id)

        assert r1.status == r2.status
        assert r1.fill_price == r2.fill_price
        assert r1.exit_price == r2.exit_price
        assert r1.net_pnl == r2.net_pnl
        assert r1.fees_paid == r2.fees_paid
        assert r1.bars_observed == r2.bars_observed
    finally:
        mgr.close()


def test_inv_13_missing_candles_do_not_create_false_fills_or_exits(tmp_path: Path) -> None:
    """Invariant 13: Missing candles do not create false fills or exits."""
    db_file = tmp_path / "inv13.db"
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
        # Empty list
        mgr.update_outcomes([])
        assert mgr.get_record(rec.signal_id).status == TRACKING_STATUS_PENDING

        # Gapped candle far in future without next bar
        c_far = _make_candle(open_time=t0 + 86_400_000, open_p=50000.0)
        # It will fill at c_far, but no subsequent candle -> stays ACTIVE
        mgr.update_outcomes([c_far])
        assert mgr.get_record(rec.signal_id).status == TRACKING_STATUS_ACTIVE
        assert mgr.get_record(rec.signal_id).exit_price is None
    finally:
        mgr.close()


def test_inv_14_api_errors_do_not_create_fabricated_outcomes(tmp_path: Path) -> None:
    """Invariant 14: API errors do not create fabricated outcomes."""
    from src.scanner_runner import ScannerRunner
    from src.config import AppConfig

    db_file = tmp_path / "inv14.db"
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

        from src.scanner import MarketScanner
        mock_scanner = MagicMock(spec=MarketScanner)
        mock_cclient = MagicMock()
        mock_cclient.get_candles.side_effect = RuntimeError("Binance API 500 error")
        mock_scanner.candlestick_client = mock_cclient

        runner = ScannerRunner(scanner=mock_scanner, forward_tracking_manager=mgr)
        with pytest.raises(RuntimeError, match="Binance API 500 error"):
            runner.process_forward_tracking_outcomes()

        # Trade must still be strictly PENDING with 0 fills
        res = mgr.get_record(rec.signal_id)
        assert res.status == TRACKING_STATUS_PENDING
        assert res.fill_price is None
    finally:
        mgr.close()


def test_inv_15_database_transactions_rollback_on_injected_failures(tmp_path: Path) -> None:
    """Invariant 15: Database transactions roll back correctly on injected failures."""
    db_file = tmp_path / "inv15.db"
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
        call_count = 0

        def failing_update(record: Any, *args: Any, **kwargs: Any) -> Any:
            nonlocal call_count
            call_count += 1
            if call_count == 2:
                raise RuntimeError("Injected database crash on record 2")
            return orig_update(record, *args, **kwargs)

        r1_mod = copy.copy(rec1)
        r1_mod.status = TRACKING_STATUS_ACTIVE
        r1_mod.fill_price = 50025.0

        r2_mod = copy.copy(rec2)
        r2_mod.status = TRACKING_STATUS_ACTIVE
        r2_mod.fill_price = 2501.0

        with patch.object(repo, "update_record", side_effect=failing_update):
            with pytest.raises(RuntimeError, match="Injected database crash on record 2"):
                mgr.backend.save_updated_records([r1_mod, r2_mod])

        # Assert rec1 was rolled back completely
        db_r1 = repo.get_record(rec1.signal_id)
        assert db_r1.status == TRACKING_STATUS_PENDING
        assert db_r1.fill_price is None

        # Assert rec2 was also untouched
        db_r2 = repo.get_record(rec2.signal_id)
        assert db_r2.status == TRACKING_STATUS_PENDING
        assert db_r2.fill_price is None
    finally:
        mgr.close()


def test_inv_16_closing_and_reopening_sqlite_preserves_all_fields(tmp_path: Path) -> None:
    """Invariant 16: Closing and reopening SQLite preserves all expected fields."""
    db_file = tmp_path / "inv16.db"
    mgr1 = create_forward_tracking_manager(backend=BACKEND_SQLITE, db_path_or_url=db_file)
    t0 = 1_700_000_000_000
    rec = mgr1.record_decision(
        symbol="BTCUSDT",
        timeframe="1h",
        candle_close_time=t0,
        baseline_signal=SIGNAL_BUY,
        multi_factor_result=_make_dummy_mf(is_approved=True),
        trade_plan=_make_plan(entry=50000.0, atr=500.0, candle_close_time=t0),
    )
    c1 = _make_candle(open_time=t0, open_p=50000.0)
    c2 = _make_candle(open_time=t0 + 3_600_000, open_p=50000.0, high_p=51000.0)
    mgr1.update_outcomes([c1, c2])
    r1 = mgr1.get_record(rec.signal_id)
    mgr1.close()

    # Reopen
    mgr2 = create_forward_tracking_manager(backend=BACKEND_SQLITE, db_path_or_url=db_file)
    try:
        r2 = mgr2.get_record(rec.signal_id)
        assert r2 is not None
        assert r2.signal_id == r1.signal_id
        assert r2.symbol == r1.symbol
        assert r2.status == r1.status
        assert r2.outcome == r1.outcome
        assert r2.fill_price == r1.fill_price
        assert r2.exit_price == r1.exit_price
        assert r2.gross_pnl == r1.gross_pnl
        assert r2.net_pnl == r1.net_pnl
        assert r2.fees_paid == r1.fees_paid
        assert r2.slippage_cost == r1.slippage_cost
        assert r2.r_multiple == r1.r_multiple
        assert r2.bars_observed == r1.bars_observed
    finally:
        mgr2.close()


def test_inv_17_json_and_sqlite_backend_behavior_consistency(tmp_path: Path) -> None:
    """Invariant 17: JSON and SQLite behavior is consistent where the interface promises equivalent behavior."""
    db_file = tmp_path / "inv17.db"
    json_file = tmp_path / "inv17.json"

    mgr_sq = create_forward_tracking_manager(backend=BACKEND_SQLITE, db_path_or_url=db_file)
    mgr_js = create_forward_tracking_manager(backend=BACKEND_JSON, state_file_path=json_file)

    try:
        t0 = 1_700_000_000_000
        plan = _make_plan(entry=50000.0, atr=500.0, candle_close_time=t0)
        mf = _make_dummy_mf(is_approved=True)

        rec_sq = mgr_sq.record_decision(
            symbol="BTCUSDT",
            timeframe="1h",
            candle_close_time=t0,
            baseline_signal=SIGNAL_BUY,
            multi_factor_result=mf,
            trade_plan=plan,
        )
        rec_js = mgr_js.record_decision(
            symbol="BTCUSDT",
            timeframe="1h",
            candle_close_time=t0,
            baseline_signal=SIGNAL_BUY,
            multi_factor_result=mf,
            trade_plan=plan,
        )
        assert rec_sq.signal_id == rec_js.signal_id
        assert rec_sq.status == rec_js.status == TRACKING_STATUS_PENDING

        c1 = _make_candle(open_time=t0, open_p=50000.0)
        c2 = _make_candle(open_time=t0 + 3_600_000, open_p=50000.0, high_p=51000.0)

        mgr_sq.update_outcomes([c1, c2])
        mgr_js.update_outcomes([c1, c2])

        res_sq = mgr_sq.get_record(rec_sq.signal_id)
        res_js = mgr_js.get_record(rec_js.signal_id)

        assert res_sq.status == res_js.status == TRACKING_STATUS_RESOLVED
        assert res_sq.outcome == res_js.outcome == TRACKING_OUTCOME_TP1
        assert res_sq.fill_price == pytest.approx(res_js.fill_price, abs=1e-4)
        assert res_sq.exit_price == pytest.approx(res_js.exit_price, abs=1e-4)
        assert res_sq.gross_pnl == pytest.approx(res_js.gross_pnl, abs=0.01)
        assert res_sq.net_pnl == pytest.approx(res_js.net_pnl, abs=0.01)
        assert res_sq.fees_paid == pytest.approx(res_js.fees_paid, abs=0.01)
        assert res_sq.slippage_cost == pytest.approx(res_js.slippage_cost, abs=0.01)
        assert res_sq.bars_observed == res_js.bars_observed
    finally:
        mgr_sq.close()
        mgr_js.close()
