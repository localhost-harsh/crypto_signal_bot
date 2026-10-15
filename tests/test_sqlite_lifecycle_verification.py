"""Milestone 4.9: Isolated SQLite Paper-Trade Lifecycle Verification Tests.

Validates the full forward paper-trading lifecycle using temporary, isolated
SQLite databases with deterministic synthetic fixtures outside the repository.
Never touches or mutates the production database or JSON state.

Covers the 12 mandatory lifecycle verification dimensions:
1. PENDING_FILL transitions to ACTIVE only when a valid next candle is available.
2. A missing next candle does not invent a fill.
3. Entry slippage and fees are applied exactly once.
4. BASELINE and FILTERED records progress independently.
5. Rejected FILTERED candidates never become executed trades.
6. SL/TP outcomes resolve correctly, including same-candle ambiguity.
7. Maximum-bars expiry works correctly.
8. Terminal records cannot be reverted through normal lifecycle APIs.
9. Repeated processing does not duplicate fills, outcomes, or accounting.
10. State persists correctly after closing and reopening the SQLite database.
11. A failed multi-record transaction rolls back without partial state changes.
12. Summary/export metrics remain chronologically correct after reopening.
"""

from __future__ import annotations

import copy
import random
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch
import pytest

from src.candlestick import Candle
from src.database_models import (
    PORTFOLIO_TYPE_BASELINE,
    PORTFOLIO_TYPE_FILTERED,
    PaperTrade,
)
from src.forward_tracking import (
    BACKEND_SQLITE,
    TRACKING_OUTCOME_AMBIGUOUS,
    TRACKING_OUTCOME_EXPIRED,
    TRACKING_OUTCOME_REJECTED,
    TRACKING_OUTCOME_SL,
    TRACKING_OUTCOME_TP1,
    TRACKING_OUTCOME_TP2,
    TRACKING_OUTCOME_TP3,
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
    DuplicateEntityError,
    EntityNotFoundError,
    ForwardTrackingRepository,
    IntegrityViolationError,
)
from src.signals import SIGNAL_BUY, SIGNAL_SELL
from src.trade_plan import TradePlan, TradePlanCalculator


# ==============================================================================
# Deterministic Synthetic Fixture Generators
# ==============================================================================

def _make_dummy_mf_result(
    is_approved: bool = True,
    score: float = 85.0,
    rejection_reasons: tuple[str, ...] = (),
    conflicting_factors: tuple[str, ...] = (),
) -> Any:
    """Create a lightweight deterministic mock MultiFactorAnalysisResult."""
    res = MagicMock()
    res.is_approved = is_approved
    res.evidence_score = score
    res.approval_reason = "Strong confluence across technicals and volume" if is_approved else "Failed criteria"
    res.rejection_reasons = rejection_reasons
    res.conflicting_factors = conflicting_factors

    t_ev = MagicMock()
    t_ev.summary = "Bullish multi-timeframe alignment"
    t_ev.status = "BULLISH_CONFIRMATION"
    res.technical_evidence = t_ev

    v_ev = MagicMock()
    v_ev.summary = "Volume expansion detected"
    v_ev.status = "VOLUME_EXPANSION"
    v_ev.relative_volume = 1.8
    v_ev.is_volume_expansion = True
    v_ev.is_breakout_supported = True
    v_ev.is_climax_volume = False
    v_ev.is_volume_deficient = False
    res.volume_evidence = v_ev

    c_ev = MagicMock()
    c_ev.summary = "BTC trending bullish"
    c_ev.status = "FAVORABLE"
    res.market_context_evidence = c_ev

    n_ev = MagicMock()
    n_ev.summary = "Neutral sentiment"
    n_ev.status = "NEUTRAL"
    n_ev.provider_status = "OK"
    n_ev.articles = ["mock_article"]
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
    """Create a deterministic TradePlan."""
    calc = TradePlanCalculator()
    return calc.calculate_trade_plan(
        signal=signal,
        entry_reference=entry,
        atr=atr,
        symbol=symbol,
        timeframe=timeframe,
        candle_close_time=candle_close_time,
    )


# ==============================================================================
# Isolated Lifecycle Tests
# ==============================================================================

def test_1_pending_fill_transitions_to_active_only_when_valid_next_candle(tmp_path: Path) -> None:
    """1. PENDING_FILL transitions to ACTIVE only when a valid next closed candle is available."""
    db_file = tmp_path / "lifecycle_fill.db"
    mgr = create_forward_tracking_manager(
        backend=BACKEND_SQLITE,
        db_path_or_url=db_file,
        slippage_rate=0.001,  # 0.1% adverse slippage
    )
    try:
        plan = _make_plan(entry=50000.0, atr=500.0)
        mf = _make_dummy_mf_result(is_approved=True)

        rec = mgr.record_decision(
            symbol="BTCUSDT",
            timeframe="1h",
            candle_close_time=1_700_000_000_000,
            baseline_signal=SIGNAL_BUY,
            multi_factor_result=mf,
            trade_plan=plan,
        )
        assert rec.status == TRACKING_STATUS_PENDING
        assert rec.fill_price is None

        # Candle arriving with open_time == candle_close_time (the next bar)
        c_next = Candle(
            symbol="BTCUSDT",
            timeframe="1h",
            open_time=1_700_000_000_000,
            open_price=50000.0,
            high_price=50100.0,
            low_price=49950.0,
            close_price=50050.0,
            volume=100.0,
            close_time=1_700_003_599_999,
            is_closed=True,
        )
        updated_count = mgr.update_outcomes([c_next])
        assert updated_count == 1

        rec_active = mgr.get_record(rec.signal_id)
        assert rec_active is not None
        assert rec_active.status == TRACKING_STATUS_ACTIVE
        assert rec_active.baseline_status == TRACKING_STATUS_ACTIVE
        # Adverse slippage for BUY: 50000 * 1.001 = 50050.0
        assert rec_active.fill_price == pytest.approx(50050.0, abs=1e-4)
        assert rec_active.fill_time_ms == 1_700_000_000_000
    finally:
        mgr.close()


def test_2_missing_next_candle_does_not_invent_fill(tmp_path: Path) -> None:
    """2. A missing next candle does not invent a fill."""
    db_file = tmp_path / "lifecycle_no_candle.db"
    mgr = create_forward_tracking_manager(
        backend=BACKEND_SQLITE,
        db_path_or_url=db_file,
    )
    try:
        plan = _make_plan(entry=50000.0, atr=500.0)
        mf = _make_dummy_mf_result(is_approved=True)

        rec = mgr.record_decision(
            symbol="BTCUSDT",
            timeframe="1h",
            candle_close_time=1_700_000_000_000,
            baseline_signal=SIGNAL_BUY,
            multi_factor_result=mf,
            trade_plan=plan,
        )

        # 1. Update with empty candle sequence
        mgr.update_outcomes([])
        rec1 = mgr.get_record(rec.signal_id)
        assert rec1 is not None and rec1.status == TRACKING_STATUS_PENDING
        assert rec1.fill_price is None

        # 2. Update with candle belonging to different symbol
        c_diff_sym = Candle(
            symbol="ETHUSDT",
            timeframe="1h",
            open_time=1_700_000_000_000,
            open_price=2000.0,
            high_price=2010.0,
            low_price=1990.0,
            close_price=2005.0,
            volume=50.0,
            close_time=1_700_003_599_999,
            is_closed=True,
        )
        mgr.update_outcomes([c_diff_sym])
        rec2 = mgr.get_record(rec.signal_id)
        assert rec2 is not None and rec2.status == TRACKING_STATUS_PENDING
        assert rec2.fill_price is None

        # 3. Update with candle prior to decision candle close time
        c_past = Candle(
            symbol="BTCUSDT",
            timeframe="1h",
            open_time=1_699_996_400_000,  # Prior candle
            open_price=49800.0,
            high_price=50000.0,
            low_price=49700.0,
            close_price=49900.0,
            volume=100.0,
            close_time=1_699_999_999_999,
            is_closed=True,
        )
        mgr.update_outcomes([c_past])
        rec3 = mgr.get_record(rec.signal_id)
        assert rec3 is not None and rec3.status == TRACKING_STATUS_PENDING
        assert rec3.fill_price is None
    finally:
        mgr.close()


def test_3_entry_slippage_and_fees_applied_exactly_once(tmp_path: Path) -> None:
    """3. Entry slippage and fees are applied exactly once."""
    db_file = tmp_path / "lifecycle_fees.db"
    fee_rate = 0.001       # 0.1% fee
    slippage_rate = 0.0005  # 0.05% slippage
    notional = 1000.0

    mgr = create_forward_tracking_manager(
        backend=BACKEND_SQLITE,
        db_path_or_url=db_file,
        fee_rate=fee_rate,
        slippage_rate=slippage_rate,
        trade_notional_usd=notional,
    )
    try:
        plan = _make_plan(entry=50000.0, atr=500.0)  # TP1=50750
        mf = _make_dummy_mf_result(is_approved=True)

        rec = mgr.record_decision(
            symbol="BTCUSDT",
            timeframe="1h",
            candle_close_time=1_700_000_000_000,
            baseline_signal=SIGNAL_BUY,
            multi_factor_result=mf,
            trade_plan=plan,
        )

        # Bar 1: Fill at open=50000 -> fill_p = 50000 * 1.0005 = 50025.0
        c1 = Candle(
            symbol="BTCUSDT",
            timeframe="1h",
            open_time=1_700_000_000_000,
            open_price=50000.0,
            high_price=50100.0,
            low_price=49950.0,
            close_price=50050.0,
            volume=100.0,
            close_time=1_700_003_599_999,
            is_closed=True,
        )
        # Bar 2: Hits TP1 (50750) -> exit_raw = 50750, exit_p = 50750 * (1 - 0.0005) = 50724.625
        c2 = Candle(
            symbol="BTCUSDT",
            timeframe="1h",
            open_time=1_700_003_600_000,
            open_price=50050.0,
            high_price=51000.0,
            low_price=50000.0,
            close_price=50800.0,
            volume=100.0,
            close_time=1_700_007_199_999,
            is_closed=True,
        )
        mgr.update_outcomes([c1, c2])

        rec_resolved = mgr.get_record(rec.signal_id)
        assert rec_resolved is not None
        assert rec_resolved.status == TRACKING_STATUS_RESOLVED
        assert rec_resolved.outcome == TRACKING_OUTCOME_TP1

        fill_p = rec_resolved.fill_price
        exit_p = rec_resolved.exit_price
        assert fill_p == pytest.approx(50025.0, abs=1e-4)
        assert exit_p == pytest.approx(50724.625, abs=1e-4)

        qty = notional / fill_p
        expected_entry_fee = notional * fee_rate
        expected_exit_fee = qty * exit_p * fee_rate
        expected_tot_fees = round(expected_entry_fee + expected_exit_fee, 2)

        expected_entry_slip = qty * fill_p * slippage_rate
        expected_exit_slip = qty * exit_p * slippage_rate
        expected_tot_slip = round(expected_entry_slip + expected_exit_slip, 2)

        assert rec_resolved.fees_paid == pytest.approx(expected_tot_fees, abs=0.01)
        assert rec_resolved.slippage_cost == pytest.approx(expected_tot_slip, abs=0.01)

        # Call update_outcomes again with a 3rd candle; fees and slippage must NOT double
        c3 = Candle(
            symbol="BTCUSDT",
            timeframe="1h",
            open_time=1_700_007_200_000,
            open_price=50800.0,
            high_price=51200.0,
            low_price=50700.0,
            close_price=51000.0,
            volume=100.0,
            close_time=1_700_010_799_999,
            is_closed=True,
        )
        mgr.update_outcomes([c3])
        rec_rechecked = mgr.get_record(rec.signal_id)
        assert rec_rechecked is not None
        assert rec_rechecked.fees_paid == rec_resolved.fees_paid
        assert rec_rechecked.slippage_cost == rec_resolved.slippage_cost
        assert rec_rechecked.net_pnl == rec_resolved.net_pnl
    finally:
        mgr.close()


def test_4_baseline_and_filtered_records_progress_independently(tmp_path: Path) -> None:
    """4. BASELINE and FILTERED records progress independently."""
    db_file = tmp_path / "lifecycle_indep.db"
    mgr = create_forward_tracking_manager(
        backend=BACKEND_SQLITE,
        db_path_or_url=db_file,
    )
    try:
        plan = _make_plan(entry=50000.0, atr=500.0)
        # Rejected candidate
        mf_rej = _make_dummy_mf_result(
            is_approved=False,
            score=40.0,
            rejection_reasons=("Market context neutral",),
            conflicting_factors=("market_context",),
        )
        rec = mgr.record_decision(
            symbol="BTCUSDT",
            timeframe="1h",
            candle_close_time=1_700_000_000_000,
            baseline_signal=SIGNAL_BUY,
            multi_factor_result=mf_rej,
            trade_plan=plan,
        )
        # Initial states
        assert rec.status == TRACKING_STATUS_REJECTED
        assert rec.baseline_status == TRACKING_STATUS_PENDING

        c_fill = Candle(
            symbol="BTCUSDT",
            timeframe="1h",
            open_time=1_700_000_000_000,
            open_price=50000.0,
            high_price=50100.0,
            low_price=49900.0,
            close_price=50050.0,
            volume=100.0,
            close_time=1_700_003_599_999,
            is_closed=True,
        )
        mgr.update_outcomes([c_fill])

        rec_filled = mgr.get_record(rec.signal_id)
        assert rec_filled is not None
        # FILTERED trade stays strictly REJECTED
        assert rec_filled.status == TRACKING_STATUS_REJECTED
        assert rec_filled.fill_price is None
        # BASELINE trade transitions to ACTIVE
        assert rec_filled.baseline_status == TRACKING_STATUS_ACTIVE
        assert rec_filled.baseline_fill_price is not None
    finally:
        mgr.close()


def test_5_rejected_filtered_candidates_never_become_executed_trades(tmp_path: Path) -> None:
    """5. Rejected FILTERED candidates never become executed trades."""
    db_file = tmp_path / "lifecycle_rejected_invariant.db"
    mgr = create_forward_tracking_manager(
        backend=BACKEND_SQLITE,
        db_path_or_url=db_file,
    )
    try:
        plan = _make_plan(entry=50000.0, atr=500.0)
        mf_rej = _make_dummy_mf_result(is_approved=False, score=35.0)

        rec = mgr.record_decision(
            symbol="BTCUSDT",
            timeframe="1h",
            candle_close_time=1_700_000_000_000,
            baseline_signal=SIGNAL_BUY,
            multi_factor_result=mf_rej,
            trade_plan=plan,
        )

        repo = getattr(mgr.backend, "_repo")

        # Attempt 1: Direct update_paper_trade invariant check
        with pytest.raises(IntegrityViolationError, match="Cannot activate or fill FILTERED trade"):
            repo.update_paper_trade(
                rec.signal_id,
                PORTFOLIO_TYPE_FILTERED,
                {"status": TRACKING_STATUS_ACTIVE, "fill_price": 50025.0},
            )

        # Attempt 2: Direct update_record invariant check
        rec_mutated = copy.copy(rec)
        rec_mutated.status = TRACKING_STATUS_ACTIVE
        rec_mutated.fill_price = 50025.0
        with pytest.raises(IntegrityViolationError, match="Cannot activate or fill FILTERED trade"):
            repo.update_record(rec_mutated)
    finally:
        mgr.close()


def test_6_sltp_outcomes_resolve_correctly_including_ambiguity(tmp_path: Path) -> None:
    """6. SL/TP outcomes resolve correctly, including same-candle ambiguity."""
    db_file = tmp_path / "lifecycle_ambiguity.db"
    mgr = create_forward_tracking_manager(
        backend=BACKEND_SQLITE,
        db_path_or_url=db_file,
        conservative_same_candle=True,
    )
    try:
        # Case A: Same-candle touch of both SL (49000) and TP1 (50750)
        plan_a = _make_plan(entry=50000.0, atr=500.0, symbol="BTCUSDT")  # SL=49000, TP1=50750
        mf_a = _make_dummy_mf_result(is_approved=True)
        rec_a = mgr.record_decision(
            symbol="BTCUSDT",
            timeframe="1h",
            candle_close_time=1_700_000_000_000,
            baseline_signal=SIGNAL_BUY,
            multi_factor_result=mf_a,
            trade_plan=plan_a,
        )

        c_fill = Candle(
            symbol="BTCUSDT",
            timeframe="1h",
            open_time=1_700_000_000_000,
            open_price=50000.0,
            high_price=50100.0,
            low_price=49950.0,
            close_price=50020.0,
            volume=50.0,
            close_time=1_700_003_599_999,
            is_closed=True,
        )
        c_wild = Candle(
            symbol="BTCUSDT",
            timeframe="1h",
            open_time=1_700_003_600_000,
            open_price=50000.0,
            high_price=51500.0,  # Exceeds TP1 (50750)
            low_price=48500.0,   # Breaches SL (49000)
            close_price=50000.0,
            volume=500.0,
            close_time=1_700_007_199_999,
            is_closed=True,
        )
        mgr.update_outcomes([c_fill, c_wild])

        rec_res_a = mgr.get_record(rec_a.signal_id)
        assert rec_res_a is not None
        assert rec_res_a.status == TRACKING_STATUS_RESOLVED
        assert rec_res_a.outcome == TRACKING_OUTCOME_AMBIGUOUS
        # Under conservative assumption, exit raw price defaults to SL (loss)
        assert rec_res_a.net_pnl is not None and rec_res_a.net_pnl < 0.0

        # Case B: Clean SL hit
        plan_b = _make_plan(entry=50000.0, atr=500.0, symbol="ETHUSDT")
        mf_b = _make_dummy_mf_result(is_approved=True)
        rec_b = mgr.record_decision(
            symbol="ETHUSDT",
            timeframe="1h",
            candle_close_time=1_700_000_000_000,
            baseline_signal=SIGNAL_BUY,
            multi_factor_result=mf_b,
            trade_plan=plan_b,
        )
        c_fill_b = Candle(
            symbol="ETHUSDT",
            timeframe="1h",
            open_time=1_700_000_000_000,
            open_price=50000.0,
            high_price=50100.0,
            low_price=49950.0,
            close_price=50020.0,
            volume=50.0,
            close_time=1_700_003_599_999,
            is_closed=True,
        )
        c_sl_b = Candle(
            symbol="ETHUSDT",
            timeframe="1h",
            open_time=1_700_003_600_000,
            open_price=50000.0,
            high_price=50020.0,
            low_price=48800.0,  # Below SL 49000, TP not touched
            close_price=48900.0,
            volume=100.0,
            close_time=1_700_007_199_999,
            is_closed=True,
        )
        mgr.update_outcomes([c_fill_b, c_sl_b])

        rec_res_b = mgr.get_record(rec_b.signal_id)
        assert rec_res_b is not None
        assert rec_res_b.status == TRACKING_STATUS_RESOLVED
        assert rec_res_b.outcome == TRACKING_OUTCOME_SL

        # Case C: Clean TP1 hit
        plan_c = _make_plan(entry=50000.0, atr=500.0, symbol="SOLUSDT")
        mf_c = _make_dummy_mf_result(is_approved=True)
        rec_c = mgr.record_decision(
            symbol="SOLUSDT",
            timeframe="1h",
            candle_close_time=1_700_000_000_000,
            baseline_signal=SIGNAL_BUY,
            multi_factor_result=mf_c,
            trade_plan=plan_c,
        )
        c_fill_c = Candle(
            symbol="SOLUSDT",
            timeframe="1h",
            open_time=1_700_000_000_000,
            open_price=50000.0,
            high_price=50100.0,
            low_price=49950.0,
            close_price=50020.0,
            volume=50.0,
            close_time=1_700_003_599_999,
            is_closed=True,
        )
        c_tp_c = Candle(
            symbol="SOLUSDT",
            timeframe="1h",
            open_time=1_700_003_600_000,
            open_price=50050.0,
            high_price=50900.0,  # Above TP1 (50750), SL (49000) not breached
            low_price=50010.0,
            close_price=50850.0,
            volume=100.0,
            close_time=1_700_007_199_999,
            is_closed=True,
        )
        mgr.update_outcomes([c_fill_c, c_tp_c])

        rec_res_c = mgr.get_record(rec_c.signal_id)
        assert rec_res_c is not None
        assert rec_res_c.status == TRACKING_STATUS_RESOLVED
        assert rec_res_c.outcome == TRACKING_OUTCOME_TP1
    finally:
        mgr.close()


def test_7_maximum_bars_expiry_works_correctly(tmp_path: Path) -> None:
    """7. Maximum-bars expiry works correctly."""
    db_file = tmp_path / "lifecycle_expiry.db"
    max_expiry = 3
    mgr = create_forward_tracking_manager(
        backend=BACKEND_SQLITE,
        db_path_or_url=db_file,
        max_expiry_bars=max_expiry,
    )
    try:
        plan = _make_plan(entry=50000.0, atr=500.0)  # SL=49000, TP1=50750
        mf = _make_dummy_mf_result(is_approved=True)

        rec = mgr.record_decision(
            symbol="BTCUSDT",
            timeframe="1h",
            candle_close_time=1_700_000_000_000,
            baseline_signal=SIGNAL_BUY,
            multi_factor_result=mf,
            trade_plan=plan,
        )

        # 3 bars where price stays strictly between SL and TP
        bars = []
        for i in range(max_expiry):
            b_open = 1_700_000_000_000 + i * 3_600_000
            bars.append(Candle(
                symbol="BTCUSDT",
                timeframe="1h",
                open_time=b_open,
                open_price=50000.0 + i * 10,
                high_price=50200.0,
                low_price=49800.0,
                close_price=50010.0 + i * 10,
                volume=50.0,
                close_time=b_open + 3_599_999,
                is_closed=True,
            ))

        mgr.update_outcomes(bars)

        rec_expired = mgr.get_record(rec.signal_id)
        assert rec_expired is not None
        assert rec_expired.status == TRACKING_STATUS_EXPIRED
        assert rec_expired.outcome == TRACKING_OUTCOME_EXPIRED
        assert rec_expired.bars_observed == max_expiry
        assert rec_expired.exit_price is not None
    finally:
        mgr.close()


def test_8_terminal_records_cannot_be_reverted(tmp_path: Path) -> None:
    """8. Terminal records cannot be reverted through normal lifecycle APIs."""
    db_file = tmp_path / "lifecycle_terminal_protection.db"
    mgr = create_forward_tracking_manager(
        backend=BACKEND_SQLITE,
        db_path_or_url=db_file,
    )
    try:
        plan = _make_plan(entry=50000.0, atr=500.0)
        mf = _make_dummy_mf_result(is_approved=True)

        rec = mgr.record_decision(
            symbol="BTCUSDT",
            timeframe="1h",
            candle_close_time=1_700_000_000_000,
            baseline_signal=SIGNAL_BUY,
            multi_factor_result=mf,
            trade_plan=plan,
        )

        c1 = Candle(
            symbol="BTCUSDT",
            timeframe="1h",
            open_time=1_700_000_000_000,
            open_price=50000.0,
            high_price=50100.0,
            low_price=49950.0,
            close_price=50020.0,
            volume=50.0,
            close_time=1_700_003_599_999,
            is_closed=True,
        )
        c2 = Candle(
            symbol="BTCUSDT",
            timeframe="1h",
            open_time=1_700_003_600_000,
            open_price=50050.0,
            high_price=51000.0,  # Hits TP1
            low_price=50000.0,
            close_price=50800.0,
            volume=100.0,
            close_time=1_700_007_199_999,
            is_closed=True,
        )
        mgr.update_outcomes([c1, c2])

        rec_resolved = mgr.get_record(rec.signal_id)
        assert rec_resolved is not None and rec_resolved.status == TRACKING_STATUS_RESOLVED

        repo = getattr(mgr.backend, "_repo")

        # Attempt to revert status to ACTIVE
        revert_active = copy.copy(rec_resolved)
        revert_active.status = TRACKING_STATUS_ACTIVE
        with pytest.raises(IntegrityViolationError, match="Cannot revert terminal FILTERED trade"):
            repo.update_record(revert_active)

        # Attempt to revert status to PENDING
        revert_pending = copy.copy(rec_resolved)
        revert_pending.status = TRACKING_STATUS_PENDING
        with pytest.raises(IntegrityViolationError, match="Cannot revert terminal FILTERED trade"):
            repo.update_record(revert_pending)
    finally:
        mgr.close()


def test_9_repeated_processing_does_not_duplicate_fills_outcomes_or_accounting(tmp_path: Path) -> None:
    """9. Repeated processing does not duplicate fills, outcomes, or accounting."""
    db_file = tmp_path / "lifecycle_idempotency.db"
    mgr = create_forward_tracking_manager(
        backend=BACKEND_SQLITE,
        db_path_or_url=db_file,
    )
    try:
        plan = _make_plan(entry=50000.0, atr=500.0)
        mf = _make_dummy_mf_result(is_approved=True)

        rec = mgr.record_decision(
            symbol="BTCUSDT",
            timeframe="1h",
            candle_close_time=1_700_000_000_000,
            baseline_signal=SIGNAL_BUY,
            multi_factor_result=mf,
            trade_plan=plan,
        )

        c1 = Candle(
            symbol="BTCUSDT",
            timeframe="1h",
            open_time=1_700_000_000_000,
            open_price=50000.0,
            high_price=50100.0,
            low_price=49950.0,
            close_price=50020.0,
            volume=50.0,
            close_time=1_700_003_599_999,
            is_closed=True,
        )
        c2 = Candle(
            symbol="BTCUSDT",
            timeframe="1h",
            open_time=1_700_003_600_000,
            open_price=50050.0,
            high_price=51000.0,
            low_price=50000.0,
            close_price=50800.0,
            volume=100.0,
            close_time=1_700_007_199_999,
            is_closed=True,
        )

        # Run 1
        mgr.update_outcomes([c1, c2])
        rec1 = mgr.get_record(rec.signal_id)
        assert rec1 is not None and rec1.status == TRACKING_STATUS_RESOLVED

        # Run 2 with same candles
        mgr.update_outcomes([c1, c2])
        rec2 = mgr.get_record(rec.signal_id)
        assert rec2 is not None

        assert rec2.fill_price == rec1.fill_price
        assert rec2.exit_price == rec1.exit_price
        assert rec2.net_pnl == rec1.net_pnl
        assert rec2.fees_paid == rec1.fees_paid
        assert rec2.bars_observed == rec1.bars_observed
        assert len(mgr.records) == 1
    finally:
        mgr.close()


def test_10_state_persists_correctly_after_closing_and_reopening(tmp_path: Path) -> None:
    """10. State persists correctly after closing and reopening the SQLite database."""
    db_file = tmp_path / "lifecycle_reopen.db"

    # Phase A: Create, fill, and resolve in manager 1
    mgr1 = create_forward_tracking_manager(
        backend=BACKEND_SQLITE,
        db_path_or_url=db_file,
    )
    plan = _make_plan(entry=50000.0, atr=500.0)
    mf = _make_dummy_mf_result(is_approved=True)

    rec = mgr1.record_decision(
        symbol="BTCUSDT",
        timeframe="1h",
        candle_close_time=1_700_000_000_000,
        baseline_signal=SIGNAL_BUY,
        multi_factor_result=mf,
        trade_plan=plan,
    )
    c1 = Candle(
        symbol="BTCUSDT",
        timeframe="1h",
        open_time=1_700_000_000_000,
        open_price=50000.0,
        high_price=50100.0,
        low_price=49950.0,
        close_price=50020.0,
        volume=50.0,
        close_time=1_700_003_599_999,
        is_closed=True,
    )
    c2 = Candle(
        symbol="BTCUSDT",
        timeframe="1h",
        open_time=1_700_003_600_000,
        open_price=50050.0,
        high_price=51000.0,
        low_price=50000.0,
        close_price=50800.0,
        volume=100.0,
        close_time=1_700_007_199_999,
        is_closed=True,
    )
    mgr1.update_outcomes([c1, c2])
    rec1 = mgr1.get_record(rec.signal_id)
    assert rec1 is not None and rec1.status == TRACKING_STATUS_RESOLVED
    mgr1.close()

    # Phase B: Reopen in manager 2 and inspect
    mgr2 = create_forward_tracking_manager(
        backend=BACKEND_SQLITE,
        db_path_or_url=db_file,
    )
    try:
        assert rec.signal_id in mgr2.records
        rec2 = mgr2.get_record(rec.signal_id)
        assert rec2 is not None
        assert rec2.signal_id == rec1.signal_id
        assert rec2.symbol == rec1.symbol
        assert rec2.timeframe == rec1.timeframe
        assert rec2.status == TRACKING_STATUS_RESOLVED
        assert rec2.outcome == TRACKING_OUTCOME_TP1
        assert rec2.fill_price == rec1.fill_price
        assert rec2.exit_price == rec1.exit_price
        assert rec2.net_pnl == rec1.net_pnl
        assert rec2.fees_paid == rec1.fees_paid
        assert rec2.baseline_status == TRACKING_STATUS_RESOLVED
        assert rec2.baseline_outcome == TRACKING_OUTCOME_TP1
    finally:
        mgr2.close()


def test_11_failed_multi_record_transaction_rolls_back_without_partial_state(tmp_path: Path) -> None:
    """11. A failed multi-record transaction rolls back without partial state changes."""
    db_file = tmp_path / "lifecycle_rollback.db"
    mgr = create_forward_tracking_manager(
        backend=BACKEND_SQLITE,
        db_path_or_url=db_file,
    )
    try:
        plan1 = _make_plan(entry=50000.0, atr=500.0, symbol="BTCUSDT")
        plan2 = _make_plan(entry=2000.0, atr=20.0, symbol="ETHUSDT")
        mf = _make_dummy_mf_result(is_approved=True)

        rec1 = mgr.record_decision(
            symbol="BTCUSDT",
            timeframe="1h",
            candle_close_time=1_700_000_000_000,
            baseline_signal=SIGNAL_BUY,
            multi_factor_result=mf,
            trade_plan=plan1,
        )
        rec2 = mgr.record_decision(
            symbol="ETHUSDT",
            timeframe="1h",
            candle_close_time=1_700_000_000_000,
            baseline_signal=SIGNAL_BUY,
            multi_factor_result=mf,
            trade_plan=plan2,
        )

        rec1_copy = copy.copy(rec1)
        rec1_copy.status = TRACKING_STATUS_ACTIVE
        rec1_copy.fill_price = 50025.0

        rec2_copy = copy.copy(rec2)
        rec2_copy.status = TRACKING_STATUS_ACTIVE
        rec2_copy.fill_price = 2001.0

        repo = getattr(mgr.backend, "_repo")
        orig_update = repo.update_record
        count = 0

        def failing_update(record: Any, *args: Any, **kwargs: Any) -> Any:
            nonlocal count
            count += 1
            if count == 2:
                raise RuntimeError("Simulated DB failure on record 2")
            return orig_update(record, *args, **kwargs)

        with patch.object(repo, "update_record", side_effect=failing_update):
            with pytest.raises(RuntimeError, match="Simulated DB failure on record 2"):
                mgr.backend.save_updated_records([rec1_copy, rec2_copy])

        # Assert rec1 was rolled back completely
        db_rec1 = repo.get_record(rec1.signal_id)
        assert db_rec1 is not None
        assert db_rec1.status == TRACKING_STATUS_PENDING
        assert db_rec1.fill_price is None

        # Assert rec2 is also untouched
        db_rec2 = repo.get_record(rec2.signal_id)
        assert db_rec2 is not None
        assert db_rec2.status == TRACKING_STATUS_PENDING
        assert db_rec2.fill_price is None
    finally:
        mgr.close()


def test_12_summary_export_metrics_chronologically_correct_after_reopening(tmp_path: Path) -> None:
    """12. Summary/export metrics remain chronologically correct after reopening."""
    db_file = tmp_path / "lifecycle_chrono_reopen.db"

    # Step 1: Create 4 trades with distinct timestamps and P&Ls written out-of-order
    trades_data = [
        ("BTC_T3", 1_700_000_180_000, 150.0),
        ("BTC_T1", 1_700_000_060_000, 200.0),
        ("BTC_T4", 1_700_000_240_000, -350.0),
        ("BTC_T2", 1_700_000_120_000, -250.0),
    ]

    mgr1 = create_forward_tracking_manager(
        backend=BACKEND_SQLITE,
        db_path_or_url=db_file,
    )
    for sid, ctime, pnl in trades_data:
        plan = _make_plan(entry=50000.0, atr=500.0, candle_close_time=ctime)
        mf = _make_dummy_mf_result(is_approved=True)
        rec = mgr1.record_decision(
            symbol="BTCUSDT",
            timeframe="1h",
            candle_close_time=ctime,
            baseline_signal=SIGNAL_BUY,
            multi_factor_result=mf,
            trade_plan=plan,
        )
        # Advance directly to resolved state for metric verification
        rec.status = TRACKING_STATUS_RESOLVED
        rec.outcome = TRACKING_OUTCOME_TP1 if pnl > 0 else TRACKING_OUTCOME_SL
        rec.fill_price = 50000.0
        rec.fill_time_ms = ctime
        rec.exit_price = 51000.0 if pnl > 0 else 49000.0
        rec.exit_time_ms = ctime + 3_600_000
        rec.net_pnl = pnl
        rec.fees_paid = 2.0
        rec.slippage_cost = 1.0
        rec.baseline_status = rec.status
        rec.baseline_outcome = rec.outcome
        rec.baseline_fill_price = rec.fill_price
        rec.baseline_fill_time_ms = rec.fill_time_ms
        rec.baseline_exit_price = rec.exit_price
        rec.baseline_exit_time_ms = rec.exit_time_ms
        rec.baseline_net_pnl = pnl
        rec.baseline_fees_paid = 2.0
        rec.baseline_slippage_cost = 1.0

        repo = getattr(mgr1.backend, "_repo")
        repo.update_record(rec)

    mgr1.close()

    # Step 2: Reopen in manager 2 and verify metrics
    mgr2 = create_forward_tracking_manager(
        backend=BACKEND_SQLITE,
        db_path_or_url=db_file,
    )
    try:
        summary = mgr2.get_summary()
        assert summary.total_records == 4
        assert summary.approved_count == 4
        assert summary.rejected_count == 0

        filt_metrics = summary.filtered_portfolio
        assert filt_metrics["completed_trades"] == 4
        assert filt_metrics["winning_trades"] == 2
        assert filt_metrics["losing_trades"] == 2
        assert filt_metrics["net_pnl"] == pytest.approx(-250.0, abs=0.01)

        # Expected chronological curve:
        # Initial: 10000.0
        # t=60s (T1): +200 -> 10200, peak 10200, dd 0%
        # t=120s (T2): -250 -> 9950, peak 10200, dd (10200 - 9950) / 10200 = 250 / 10200 = 2.45%
        # t=180s (T3): +150 -> 10100, peak 10200, dd (10200 - 10100) / 10200 = 100 / 10200 = 0.98%
        # t=240s (T4): -350 -> 9750, peak 10200, dd (10200 - 9750) / 10200 = 450 / 10200 = 4.41%
        # Max DD: 4.41%
        expected_dd = round(450.0 / 10200.0 * 100.0, 2)
        assert filt_metrics["max_drawdown_pct"] == pytest.approx(expected_dd, abs=0.02)
    finally:
        mgr2.close()
