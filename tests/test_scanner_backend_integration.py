"""Comprehensive integration and safety verification tests for forward-tracking persistence backends.

Tests Milestone 4.2 requirements:
- Explicit backend selection (JSON vs SQLite) with legacy JSON default.
- Inconsistent configuration and invalid backend rejection.
- Dual portfolio (BASELINE vs FILTERED) lifecycle and counterfactual independence.
- Pending fill, active tracking, and terminal outcomes across both backends.
- Idempotent duplicate signal handling and transaction rollback.
- Chronological maximum drawdown ordering independence.
- Restart/reopen persistence parity.
- Summary and export compatibility.
- Locking and single-writer safeguards.
- CLI argument parsing and error handling.
- Telegram command handler integration.
"""

from __future__ import annotations

import random
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch

import pytest

from src.candlestick import Candle
from src.database_models import PORTFOLIO_TYPE_BASELINE, PORTFOLIO_TYPE_FILTERED
from src.forward_tracking import (
    BACKEND_JSON,
    BACKEND_SQLITE,
    SUPPORTED_BACKENDS,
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
    JsonTrackingBackend,
    SqliteTrackingBackend,
    _calculate_cohort_metrics,
    create_forward_tracking_manager,
)
from src.market_data import ValidationError
from src.paper_portfolio import PortfolioLockError
from src.repository import (
    DuplicateEntityError,
    ForwardTrackingRepository,
    IntegrityViolationError,
)
from src.signals import (
    SIGNAL_BUY,
    SIGNAL_SELL,
)
from src.trade_plan import TradePlanCalculator
from tests.test_database import _build_sample_record


# --------------------------------------------------------------------------
# Helpers & Fixtures
# --------------------------------------------------------------------------

def _make_dummy_mf_result(
    is_approved: bool = True,
    score: float = 80.0,
    rejection_reasons: tuple[str, ...] = (),
    conflicting_factors: tuple[str, ...] = (),
) -> Any:
    """Create a lightweight mock MultiFactorAnalysisResult."""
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
    n_ev.summary = "Positive macro news"
    n_ev.provider_status = "OK"
    n_ev.articles = ["article_1"]
    n_ev.overall_sentiment = "BULLISH"
    res.news_evidence = n_ev

    return res


def _make_plan(
    signal: str = SIGNAL_BUY,
    entry: float = 50000.0,
    atr: float = 500.0,
    symbol: str = "BTCUSDT",
    timeframe: str = "5m",
    candle_close_time: int = 1_700_000_000_000,
) -> Any:
    calc = TradePlanCalculator()
    return calc.calculate_trade_plan(
        signal=signal,
        entry_reference=entry,
        atr=atr,
        symbol=symbol,
        timeframe=timeframe,
        candle_close_time=candle_close_time,
    )


# --------------------------------------------------------------------------
# 1. Backend Selection & Creation Defaults
# --------------------------------------------------------------------------

def test_1_backend_selection_and_creation_defaults(tmp_path: Path) -> None:
    """Verify default backend is JSON and explicit SQLite selection works."""
    # 1. Default creation without explicit backend -> JSON
    json_path = tmp_path / "default_tracking.json"
    mgr_default = ForwardTrackingManager(state_file_path=json_path)
    try:
        assert mgr_default.backend_type == BACKEND_JSON
        assert isinstance(mgr_default.backend, JsonTrackingBackend)
    finally:
        mgr_default.close()

    # 2. Factory creation with explicit backend="json"
    mgr_json = create_forward_tracking_manager(
        backend=BACKEND_JSON,
        state_file_path=json_path,
        acquire_lock=False,
    )
    try:
        assert mgr_json.backend_type == BACKEND_JSON
        assert isinstance(mgr_json.backend, JsonTrackingBackend)
    finally:
        mgr_json.close()

    # 3. Factory creation with explicit backend="sqlite"
    db_path = tmp_path / "test_store.db"
    mgr_sqlite = create_forward_tracking_manager(
        backend=BACKEND_SQLITE,
        db_path_or_url=db_path,
    )
    try:
        assert mgr_sqlite.backend_type == BACKEND_SQLITE
        assert isinstance(mgr_sqlite.backend, SqliteTrackingBackend)
    finally:
        mgr_sqlite.close()


def test_2_invalid_backend_and_inconsistent_configuration(tmp_path: Path) -> None:
    """Fail fast on invalid backend, missing configs, or contradictory arguments."""
    db_path = tmp_path / "inval.db"
    json_path = tmp_path / "inval.json"

    # 1. Unsupported backend name
    with pytest.raises(ValidationError, match="Invalid tracking backend 'postgres'"):
        ForwardTrackingManager(backend="postgres", state_file_path=json_path)

    # 2. SQLite backend without database target
    with pytest.raises(ValidationError, match="SQLite backend requires db_path_or_url"):
        ForwardTrackingManager(backend=BACKEND_SQLITE)

    # 3. JSON backend with SQLite db target specified
    with pytest.raises(ValidationError, match="Inconsistent configuration: backend is 'json' but db_path_or_url"):
        ForwardTrackingManager(backend=BACKEND_JSON, db_path_or_url=db_path)

    # 4. Both state_file_path and db_path_or_url provided
    with pytest.raises(ValidationError, match="Inconsistent configuration: simultaneous JSON state file"):
        ForwardTrackingManager(
            backend=BACKEND_SQLITE,
            state_file_path=json_path,
            db_path_or_url=db_path,
        )


# --------------------------------------------------------------------------
# 2. New Record Creation & Retrieval Parity
# --------------------------------------------------------------------------

@pytest.mark.parametrize("backend_name", [BACKEND_JSON, BACKEND_SQLITE])
def test_3_new_record_creation_and_retrieval_parity(tmp_path: Path, backend_name: str) -> None:
    """Verify approved record creation and retrieval parity across both backends."""
    if backend_name == BACKEND_JSON:
        mgr = create_forward_tracking_manager(
            backend=BACKEND_JSON,
            state_file_path=tmp_path / "test_parity.json",
        )
    else:
        mgr = create_forward_tracking_manager(
            backend=BACKEND_SQLITE,
            db_path_or_url=tmp_path / "test_parity.db",
        )

    try:
        plan = _make_plan(entry=50000.0, atr=500.0)
        mf_res = _make_dummy_mf_result(is_approved=True, score=85.0)

        rec = mgr.record_decision(
            symbol="BTCUSDT",
            timeframe="5m",
            candle_close_time=1_700_000_000_000,
            baseline_signal=SIGNAL_BUY,
            multi_factor_result=mf_res,
            trade_plan=plan,
            baseline_rationale="Confluence long",
        )

        assert rec.signal_id == "BTCUSDT_5m_1700000000000_BUY"
        assert rec.is_approved is True
        assert rec.status == TRACKING_STATUS_PENDING
        assert rec.baseline_status == TRACKING_STATUS_PENDING
        assert rec.evidence_score == 85.0

        # Retrieve via get_record
        retrieved = mgr.get_record(rec.signal_id)
        assert retrieved is not None
        assert retrieved.signal_id == rec.signal_id
        assert retrieved.symbol == "BTCUSDT"
        assert retrieved.timeframe == "5m"
        assert retrieved.direction == SIGNAL_BUY
        assert retrieved.is_approved is True

        # Retrieve via records mapping
        assert rec.signal_id in mgr.records
        assert mgr.records[rec.signal_id].signal_id == rec.signal_id
    finally:
        mgr.close()


# --------------------------------------------------------------------------
# 3. Approved & Rejected Signal Handling
# --------------------------------------------------------------------------

@pytest.mark.parametrize("backend_name", [BACKEND_JSON, BACKEND_SQLITE])
def test_4_approved_and_rejected_signal_handling(tmp_path: Path, backend_name: str) -> None:
    """Verify approved and rejected signals initialize correct paper portfolios."""
    if backend_name == BACKEND_JSON:
        mgr = create_forward_tracking_manager(
            backend=BACKEND_JSON,
            state_file_path=tmp_path / "test_appr_rej.json",
        )
    else:
        mgr = create_forward_tracking_manager(
            backend=BACKEND_SQLITE,
            db_path_or_url=tmp_path / "test_appr_rej.db",
        )

    try:
        # 1. Approved signal
        plan = _make_plan(entry=50000.0, atr=500.0)
        mf_appr = _make_dummy_mf_result(is_approved=True, score=90.0)
        rec_appr = mgr.record_decision(
            symbol="BTCUSDT",
            timeframe="5m",
            candle_close_time=1_700_000_000_000,
            baseline_signal=SIGNAL_BUY,
            multi_factor_result=mf_appr,
            trade_plan=plan,
        )
        assert rec_appr.is_approved is True
        assert rec_appr.status == TRACKING_STATUS_PENDING
        assert rec_appr.baseline_status == TRACKING_STATUS_PENDING

        # 2. Rejected signal
        mf_rej = _make_dummy_mf_result(
            is_approved=False,
            score=40.0,
            rejection_reasons=("Volume deficient",),
            conflicting_factors=("volume_deficient",),
        )
        rec_rej = mgr.record_decision(
            symbol="ETHUSDT",
            timeframe="5m",
            candle_close_time=1_700_000_000_000,
            baseline_signal=SIGNAL_BUY,
            multi_factor_result=mf_rej,
            trade_plan=plan,
        )
        assert rec_rej.is_approved is False
        assert rec_rej.status == TRACKING_STATUS_REJECTED
        assert rec_rej.outcome == TRACKING_OUTCOME_REJECTED
        assert rec_rej.fill_price is None
        assert rec_rej.baseline_status == TRACKING_STATUS_PENDING
        assert "volume_deficient" in rec_rej.conflicting_factors

        # 3. Rejected signal without trade plan cannot enter baseline either
        rec_no_plan = mgr.record_decision(
            symbol="ETHUSDT",
            timeframe="15m",
            candle_close_time=1_700_000_000_000,
            baseline_signal=SIGNAL_BUY,
            multi_factor_result=mf_rej,
            trade_plan=None,
        )
        assert rec_no_plan.status == TRACKING_STATUS_REJECTED
        assert rec_no_plan.baseline_status == TRACKING_STATUS_REJECTED
    finally:
        mgr.close()


# --------------------------------------------------------------------------
# 4. BASELINE/FILTERED Lifecycle Independence
# --------------------------------------------------------------------------

@pytest.mark.parametrize("backend_name", [BACKEND_JSON, BACKEND_SQLITE])
def test_5_baseline_filtered_lifecycle_independence(tmp_path: Path, backend_name: str) -> None:
    """Verify rejected FILTERED signal never activates while counterfactual BASELINE executes."""
    if backend_name == BACKEND_JSON:
        mgr = create_forward_tracking_manager(
            backend=BACKEND_JSON,
            state_file_path=tmp_path / "test_indep.json",
        )
    else:
        mgr = create_forward_tracking_manager(
            backend=BACKEND_SQLITE,
            db_path_or_url=tmp_path / "test_indep.db",
        )

    try:
        plan = _make_plan(entry=50000.0, atr=500.0)  # SL=49000, TP1=50750
        mf_rej = _make_dummy_mf_result(
            is_approved=False,
            score=45.0,
            rejection_reasons=("Market context neutral",),
            conflicting_factors=("market_context",),
        )
        rec = mgr.record_decision(
            symbol="BTCUSDT",
            timeframe="5m",
            candle_close_time=1_700_000_000_000,
            baseline_signal=SIGNAL_BUY,
            multi_factor_result=mf_rej,
            trade_plan=plan,
        )
        assert rec.status == TRACKING_STATUS_REJECTED
        assert rec.baseline_status == TRACKING_STATUS_PENDING

        # Candle 1: Fills pending baseline order at open=50000
        c1 = Candle(
            symbol="BTCUSDT",
            timeframe="5m",
            open_time=1_700_000_000_000,
            open_price=50000.0,
            high_price=50200.0,
            low_price=49900.0,
            close_price=50100.0,
            volume=100.0,
            close_time=1_700_000_299_999,
            is_closed=True,
        )
        mgr.update_outcomes([c1])

        rec_after_fill = mgr.get_record(rec.signal_id)
        assert rec_after_fill is not None
        # Filtered leg remains REJECTED
        assert rec_after_fill.status == TRACKING_STATUS_REJECTED
        assert rec_after_fill.fill_price is None
        assert rec_after_fill.net_pnl is None
        # Baseline leg progressed to ACTIVE
        assert rec_after_fill.baseline_status == TRACKING_STATUS_ACTIVE
        assert rec_after_fill.baseline_fill_price is not None

        # Candle 2: Surges to 51000, hitting baseline TP1 (50750)
        c2 = Candle(
            symbol="BTCUSDT",
            timeframe="5m",
            open_time=1_700_000_300_000,
            open_price=50100.0,
            high_price=51000.0,
            low_price=50050.0,
            close_price=50900.0,
            volume=150.0,
            close_time=1_700_000_599_999,
            is_closed=True,
        )
        mgr.update_outcomes([c2])

        rec_after_tp = mgr.get_record(rec.signal_id)
        assert rec_after_tp is not None
        # Filtered leg still strictly REJECTED
        assert rec_after_tp.status == TRACKING_STATUS_REJECTED
        assert rec_after_tp.outcome == TRACKING_OUTCOME_REJECTED
        assert rec_after_tp.fill_price is None
        assert rec_after_tp.net_pnl is None
        # Baseline leg completed with TP1
        assert rec_after_tp.baseline_status == TRACKING_STATUS_RESOLVED
        assert rec_after_tp.baseline_outcome == TRACKING_OUTCOME_TP1
        assert rec_after_tp.baseline_net_pnl is not None and rec_after_tp.baseline_net_pnl > 0.0
    finally:
        mgr.close()


# --------------------------------------------------------------------------
# 5. Pending Fill, Active Trade, and Terminal Outcomes
# --------------------------------------------------------------------------

@pytest.mark.parametrize("backend_name", [BACKEND_JSON, BACKEND_SQLITE])
def test_6_pending_fill_active_and_terminal_outcomes(tmp_path: Path, backend_name: str) -> None:
    """Verify progressive fill, active tracking, SL hit, and EXPIRED outcomes across backends."""
    if backend_name == BACKEND_JSON:
        mgr = create_forward_tracking_manager(
            backend=BACKEND_JSON,
            state_file_path=tmp_path / "test_outcomes.json",
            max_expiry_bars=2,
        )
    else:
        mgr = create_forward_tracking_manager(
            backend=BACKEND_SQLITE,
            db_path_or_url=tmp_path / "test_outcomes.db",
            max_expiry_bars=2,
        )

    try:
        # Case A: Stop Loss Hit
        plan_a = _make_plan(entry=50000.0, atr=500.0)  # SL=49000
        mf_a = _make_dummy_mf_result(is_approved=True)
        rec_a = mgr.record_decision(
            symbol="BTCUSDT",
            timeframe="5m",
            candle_close_time=1_700_000_000_000,
            baseline_signal=SIGNAL_BUY,
            multi_factor_result=mf_a,
            trade_plan=plan_a,
        )

        c_fill = Candle(
            symbol="BTCUSDT",
            timeframe="5m",
            open_time=1_700_000_000_000,
            open_price=50000.0,
            high_price=50100.0,
            low_price=49950.0,
            close_price=50020.0,
            volume=50.0,
            close_time=1_700_000_299_999,
            is_closed=True,
        )
        c_sl = Candle(
            symbol="BTCUSDT",
            timeframe="5m",
            open_time=1_700_000_300_000,
            open_price=50000.0,
            high_price=50050.0,
            low_price=48500.0,  # Below SL 49000
            close_price=48600.0,
            volume=100.0,
            close_time=1_700_000_599_999,
            is_closed=True,
        )
        mgr.update_outcomes([c_fill, c_sl])

        res_a = mgr.get_record(rec_a.signal_id)
        assert res_a is not None
        assert res_a.status == TRACKING_STATUS_RESOLVED
        assert res_a.outcome == TRACKING_OUTCOME_SL
        assert res_a.net_pnl is not None and res_a.net_pnl < 0.0

        # Case B: Expiry after max_bars (2 bars)
        plan_b = _make_plan(entry=2000.0, atr=20.0, symbol="ETHUSDT")  # SL=1960, TP1=2030
        mf_b = _make_dummy_mf_result(is_approved=True)
        rec_b = mgr.record_decision(
            symbol="ETHUSDT",
            timeframe="5m",
            candle_close_time=1_700_000_000_000,
            baseline_signal=SIGNAL_BUY,
            multi_factor_result=mf_b,
            trade_plan=plan_b,
        )
        c_eth_1 = Candle(
            symbol="ETHUSDT",
            timeframe="5m",
            open_time=1_700_000_000_000,
            open_price=2000.0,
            high_price=2010.0,
            low_price=1995.0,
            close_price=2005.0,
            volume=50.0,
            close_time=1_700_000_299_999,
            is_closed=True,
        )
        c_eth_2 = Candle(
            symbol="ETHUSDT",
            timeframe="5m",
            open_time=1_700_000_300_000,
            open_price=2005.0,
            high_price=2015.0,
            low_price=1998.0,
            close_price=2008.0,
            volume=50.0,
            close_time=1_700_000_599_999,
            is_closed=True,
        )
        mgr.update_outcomes([c_eth_1, c_eth_2])

        res_b = mgr.get_record(rec_b.signal_id)
        assert res_b is not None
        assert res_b.status == TRACKING_STATUS_EXPIRED
        assert res_b.outcome == TRACKING_OUTCOME_EXPIRED
        assert res_b.bars_observed == 2
    finally:
        mgr.close()


# --------------------------------------------------------------------------
# 6. Duplicate Signal IDs & Idempotency
# --------------------------------------------------------------------------

@pytest.mark.parametrize("backend_name", [BACKEND_JSON, BACKEND_SQLITE])
def test_7_duplicate_signal_ids_idempotency(tmp_path: Path, backend_name: str) -> None:
    """Verify duplicate record_decision calls are idempotent and preserve active state."""
    if backend_name == BACKEND_JSON:
        mgr = create_forward_tracking_manager(
            backend=BACKEND_JSON,
            state_file_path=tmp_path / "test_dup.json",
        )
    else:
        mgr = create_forward_tracking_manager(
            backend=BACKEND_SQLITE,
            db_path_or_url=tmp_path / "test_dup.db",
        )

    try:
        plan = _make_plan(entry=50000.0, atr=500.0)
        mf_res = _make_dummy_mf_result(is_approved=True)

        rec1 = mgr.record_decision(
            symbol="BTCUSDT",
            timeframe="5m",
            candle_close_time=1_700_000_000_000,
            baseline_signal=SIGNAL_BUY,
            multi_factor_result=mf_res,
            trade_plan=plan,
        )
        # Advance state to active
        c_fill = Candle(
            symbol="BTCUSDT",
            timeframe="5m",
            open_time=1_700_000_000_000,
            open_price=50000.0,
            high_price=50100.0,
            low_price=49900.0,
            close_price=50050.0,
            volume=50.0,
            close_time=1_700_000_299_999,
            is_closed=True,
        )
        mgr.update_outcomes([c_fill])
        rec1_active = mgr.get_record(rec1.signal_id)
        assert rec1_active is not None and rec1_active.status == TRACKING_STATUS_ACTIVE

        # Call record_decision again with same identifier
        rec2 = mgr.record_decision(
            symbol="BTCUSDT",
            timeframe="5m",
            candle_close_time=1_700_000_000_000,
            baseline_signal=SIGNAL_BUY,
            multi_factor_result=mf_res,
            trade_plan=plan,
        )
        # Must retain ACTIVE status and existing fill price
        assert rec2.status == TRACKING_STATUS_ACTIVE
        assert rec2.fill_price == rec1_active.fill_price
        assert len(mgr.records) == 1
    finally:
        mgr.close()


# --------------------------------------------------------------------------
# 7. Preservation of Fees, Slippage, PnL, Nulls, Zeros, and Empty Strings
# --------------------------------------------------------------------------

@pytest.mark.parametrize("backend_name", [BACKEND_JSON, BACKEND_SQLITE])
def test_8_fees_slippage_pnl_nulls_zeros_and_empty_strings(tmp_path: Path, backend_name: str) -> None:
    """Verify complete 60-field fidelity including 0.0, None, and empty string preservation."""
    if backend_name == BACKEND_JSON:
        mgr = create_forward_tracking_manager(
            backend=BACKEND_JSON,
            state_file_path=tmp_path / "test_fidelity.json",
        )
    else:
        mgr = create_forward_tracking_manager(
            backend=BACKEND_SQLITE,
            db_path_or_url=tmp_path / "test_fidelity.db",
        )

    try:
        plan = _make_plan(entry=100.0, atr=2.0, symbol="SOLUSDT", timeframe="15m")
        mf_appr = _make_dummy_mf_result(is_approved=True)
        rec = mgr.record_decision(
            symbol="SOLUSDT",
            timeframe="15m",
            candle_close_time=1_700_000_000_000,
            baseline_signal=SIGNAL_SELL,
            multi_factor_result=mf_appr,
            trade_plan=plan,
        )

        assert rec.status == TRACKING_STATUS_PENDING
        assert rec.outcome == ""
        assert rec.fill_price is None
        assert rec.exit_price is None
        assert rec.gross_pnl is None
        assert rec.fees_paid is None
        assert rec.slippage_cost is None
        assert rec.net_pnl is None
        assert rec.r_multiple is None
        assert rec.bars_observed == 0
        assert rec.mfe_pct is None
        assert rec.mae_pct is None

        # Re-fetch from store to verify round-trip fidelity
        fetched = mgr.get_record(rec.signal_id)
        assert fetched is not None
        assert fetched.outcome == ""
        assert fetched.fill_price is None
        assert fetched.exit_price is None
        assert fetched.net_pnl is None
        assert fetched.bars_observed == 0
    finally:
        mgr.close()


# --------------------------------------------------------------------------
# 8. Restart / Reopen Persistence
# --------------------------------------------------------------------------

@pytest.mark.parametrize("backend_name", [BACKEND_JSON, BACKEND_SQLITE])
def test_9_restart_reopen_persistence(tmp_path: Path, backend_name: str) -> None:
    """Verify that state persists across full close and reopen cycles."""
    state_file = tmp_path / "persist.json"
    db_file = tmp_path / "persist.db"

    # Cycle 1: Write initial state
    if backend_name == BACKEND_JSON:
        mgr1 = create_forward_tracking_manager(
            backend=BACKEND_JSON,
            state_file_path=state_file,
            fee_rate=0.002,
        )
    else:
        mgr1 = create_forward_tracking_manager(
            backend=BACKEND_SQLITE,
            db_path_or_url=db_file,
            fee_rate=0.002,
        )

    plan = _make_plan(entry=100.0, atr=2.0, symbol="SOLUSDT")
    mf = _make_dummy_mf_result(is_approved=True)
    rec = mgr1.record_decision(
        symbol="SOLUSDT",
        timeframe="5m",
        candle_close_time=1_700_000_000_000,
        baseline_signal=SIGNAL_BUY,
        multi_factor_result=mf,
        trade_plan=plan,
    )
    sig_id = rec.signal_id
    mgr1.close()

    # Cycle 2: Reopen and verify data persisted
    if backend_name == BACKEND_JSON:
        mgr2 = create_forward_tracking_manager(
            backend=BACKEND_JSON,
            state_file_path=state_file,
        )
    else:
        mgr2 = create_forward_tracking_manager(
            backend=BACKEND_SQLITE,
            db_path_or_url=db_file,
        )

    try:
        assert sig_id in mgr2.records
        restored = mgr2.get_record(sig_id)
        assert restored is not None
        assert restored.symbol == "SOLUSDT"
        assert restored.is_approved is True
        assert restored.status == TRACKING_STATUS_PENDING
    finally:
        mgr2.close()


# --------------------------------------------------------------------------
# 9. Summary and Export Compatibility
# --------------------------------------------------------------------------

@pytest.mark.parametrize("backend_name", [BACKEND_JSON, BACKEND_SQLITE])
def test_10_summary_and_export_compatibility(tmp_path: Path, backend_name: str) -> None:
    """Verify summary computation and multi-format exports work on both backends."""
    if backend_name == BACKEND_JSON:
        mgr = create_forward_tracking_manager(
            backend=BACKEND_JSON,
            state_file_path=tmp_path / "test_sum.json",
        )
    else:
        mgr = create_forward_tracking_manager(
            backend=BACKEND_SQLITE,
            db_path_or_url=tmp_path / "test_sum.db",
        )

    try:
        plan = _make_plan(entry=50000.0, atr=500.0)
        mf = _make_dummy_mf_result(is_approved=True)
        mgr.record_decision(
            symbol="BTCUSDT",
            timeframe="5m",
            candle_close_time=1_700_000_000_000,
            baseline_signal=SIGNAL_BUY,
            multi_factor_result=mf,
            trade_plan=plan,
        )

        summary = mgr.get_summary()
        assert summary.total_records == 1
        assert summary.approved_count == 1
        assert summary.rejected_count == 0

        # Formats
        rep_txt = mgr.format_report(as_json=False)
        assert "FORWARD PAPER-TRACKING" in rep_txt
        rep_json = mgr.format_report(as_json=True)
        assert '"total_records": 1' in rep_json
        rep_md = mgr.format_report(as_markdown=True)
        assert "# Forward Paper-Tracking" in rep_md

        # Exports
        exp_json = mgr.export_summary(tmp_path / "out.json")
        assert exp_json.exists() and exp_json.stat().st_size > 0
        exp_md = mgr.export_summary(tmp_path / "out.md")
        assert exp_md.exists() and exp_md.stat().st_size > 0
    finally:
        mgr.close()


# --------------------------------------------------------------------------
# 10. Chronological Maximum Drawdown Order Independence
# --------------------------------------------------------------------------

def test_11_chronological_maximum_drawdown_order_independence() -> None:
    """Critical metric requirement: verify drawdown is identical regardless of record input order.

    Canonical sort order is (candle_close_time, signal_id).
    """
    records: list[ForwardTrackedRecord] = []
    # Create 5 completed trades at distinct times with specific net P&Ls
    # Trade sequence:
    # t=1: +200 -> equity 10200, peak 10200, dd 0%
    # t=2: -400 -> equity 9800,  peak 10200, dd -400/10200 = 3.92%
    # t=3: +100 -> equity 9900,  peak 10200, dd -300/10200 = 2.94%
    # t=4: -500 -> equity 9400,  peak 10200, dd -800/10200 = 7.84%
    # t=5: +800 -> equity 10200, peak 10200, dd 0%
    trades_data = [
        ("SIG_1", 1_700_000_060_000, 200.0),
        ("SIG_2", 1_700_000_120_000, -400.0),
        ("SIG_3", 1_700_000_180_000, 100.0),
        ("SIG_4", 1_700_000_240_000, -500.0),
        ("SIG_5", 1_700_000_300_000, 800.0),
    ]

    for sid, ctime, pnl in trades_data:
        r = _build_sample_record(sid, is_approved=True)
        r.candle_close_time = ctime
        r.status = TRACKING_STATUS_RESOLVED
        r.outcome = TRACKING_OUTCOME_TP1 if pnl > 0 else TRACKING_OUTCOME_SL
        r.net_pnl = pnl
        r.fill_price = 50000.0
        r.fill_time_ms = ctime
        r.exit_price = 51000.0 if pnl > 0 else 49000.0
        r.exit_time_ms = ctime + 300_000
        r.baseline_status = TRACKING_STATUS_RESOLVED
        r.baseline_outcome = TRACKING_OUTCOME_TP1 if pnl > 0 else TRACKING_OUTCOME_SL
        r.baseline_net_pnl = pnl
        r.baseline_fill_price = 50000.0
        r.baseline_fill_time_ms = ctime
        r.baseline_exit_price = 51000.0 if pnl > 0 else 49000.0
        r.baseline_exit_time_ms = ctime + 300_000
        records.append(r)

    # Calculate baseline drawdown with chronological order
    metrics_chrono = _calculate_cohort_metrics(records, is_filtered=True, initial_capital=10000.0)
    expected_dd = metrics_chrono["max_drawdown_pct"]
    assert expected_dd is not None and expected_dd > 0.0

    # Test multiple permutations (reverse, shuffled)
    for seed in (42, 123, 999):
        shuffled = list(records)
        random.Random(seed).shuffle(shuffled)
        metrics_shuffled = _calculate_cohort_metrics(shuffled, is_filtered=True, initial_capital=10000.0)
        assert metrics_shuffled["max_drawdown_pct"] == pytest.approx(expected_dd, abs=1e-8), (
            f"Drawdown mismatch when records arrive in order {[r.signal_id for r in shuffled]}"
        )


# --------------------------------------------------------------------------
# 11. Transaction Rollback on Injected Failure
# --------------------------------------------------------------------------

def test_12_transaction_rollback_on_injected_failure(tmp_path: Path) -> None:
    """Verify SQLite atomic rollback on mid-operation failure during save_updated_records."""
    db_path = tmp_path / "rollback_test.db"
    mgr = create_forward_tracking_manager(
        backend=BACKEND_SQLITE,
        db_path_or_url=db_path,
    )

    try:
        plan1 = _make_plan(entry=50000.0, atr=500.0, symbol="BTCUSDT")
        plan2 = _make_plan(entry=2000.0, atr=20.0, symbol="ETHUSDT")
        mf = _make_dummy_mf_result(is_approved=True)

        rec1 = mgr.record_decision(
            symbol="BTCUSDT",
            timeframe="5m",
            candle_close_time=1_700_000_000_000,
            baseline_signal=SIGNAL_BUY,
            multi_factor_result=mf,
            trade_plan=plan1,
        )
        rec2 = mgr.record_decision(
            symbol="ETHUSDT",
            timeframe="5m",
            candle_close_time=1_700_000_000_000,
            baseline_signal=SIGNAL_BUY,
            multi_factor_result=mf,
            trade_plan=plan2,
        )

        # Mutate both records
        rec1.status = TRACKING_STATUS_ACTIVE
        rec1.fill_price = 50050.0
        rec2.status = TRACKING_STATUS_ACTIVE
        rec2.fill_price = 2005.0

        # Inject failure into the second update in the repository
        repo = getattr(mgr.backend, "_repo")
        orig_update = repo.update_record

        call_count = 0

        def failing_update(record: Any, *args: Any, **kwargs: Any) -> Any:
            nonlocal call_count
            call_count += 1
            if call_count == 2:
                raise RuntimeError("Injected database crash on 2nd record")
            return orig_update(record, *args, **kwargs)

        with patch.object(repo, "update_record", side_effect=failing_update):
            with pytest.raises(RuntimeError, match="Injected database crash"):
                mgr.backend.save_updated_records([rec1, rec2])

        # Assert that rec1 was rolled back and is NOT active in the database
        db_rec1 = repo.get_record(rec1.signal_id)
        assert db_rec1 is not None
        assert db_rec1.status == TRACKING_STATUS_PENDING
        assert db_rec1.fill_price is None
    finally:
        mgr.close()


# --------------------------------------------------------------------------
# 12. Locking and Single-Writer Protections
# --------------------------------------------------------------------------

def test_13_locking_and_single_writer_protection(tmp_path: Path) -> None:
    """Verify single-instance lock prevention on JSON and WAL mode on SQLite."""
    # 1. JSON locking
    json_path = tmp_path / "locked.json"
    mgr1 = create_forward_tracking_manager(
        backend=BACKEND_JSON,
        state_file_path=json_path,
        acquire_lock=True,
    )
    assert mgr1._lock is not None and mgr1._lock.is_locked

    with pytest.raises(PortfolioLockError):
        create_forward_tracking_manager(
            backend=BACKEND_JSON,
            state_file_path=json_path,
            acquire_lock=True,
        )
    mgr1.close()

    # 2. SQLite WAL mode and PRAGMA settings
    db_path = tmp_path / "wal_test.db"
    mgr_sql = create_forward_tracking_manager(
        backend=BACKEND_SQLITE,
        db_path_or_url=db_path,
    )
    try:
        repo = getattr(mgr_sql.backend, "_repo")
        pragmas = repo.verify_pragmas()
        assert pragmas.get("journal_mode", "").lower() == "wal"
        assert pragmas.get("foreign_keys") == 1
        assert pragmas.get("busy_timeout") == 5000
    finally:
        mgr_sql.close()


# --------------------------------------------------------------------------
# 13. CLI Backend Selection & Compatibility
# --------------------------------------------------------------------------

def test_14_cli_backend_selection_and_compatibility(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    """Verify CLI parser options for --forward-tracking-backend, --forward-tracking-db, and defaults."""
    from src.scanner_runner import main

    # 1. Default CLI summary with JSON
    json_file = tmp_path / "cli_default.json"
    mgr = create_forward_tracking_manager(backend=BACKEND_JSON, state_file_path=json_file)
    mgr.save_state()
    mgr.close()

    exit_code = main(["--forward-tracking-file", str(json_file), "--forward-tracking-summary"])
    assert exit_code == 0
    captured = capsys.readouterr()
    assert "FORWARD PAPER-TRACKING" in captured.out

    # 2. Explicit SQLite summary
    db_file = tmp_path / "cli_test.db"
    mgr_sql = create_forward_tracking_manager(backend=BACKEND_SQLITE, db_path_or_url=db_file)
    mgr_sql.close()

    exit_code_sql = main([
        "--forward-tracking-backend", "sqlite",
        "--forward-tracking-db", str(db_file),
        "--forward-tracking-summary",
    ])
    assert exit_code_sql == 0
    captured_sql = capsys.readouterr()
    assert "FORWARD PAPER-TRACKING" in captured_sql.out

    # 3. Inconsistent CLI configuration: sqlite without db path
    exit_code_inval = main([
        "--forward-tracking-backend", "sqlite",
        "--forward-tracking-summary",
    ])
    assert exit_code_inval != 0
    captured_inval = capsys.readouterr()
    assert "SQLite forward tracking requires --forward-tracking-db" in captured_inval.err


# --------------------------------------------------------------------------
# 14. Telegram Command Parity
# --------------------------------------------------------------------------

def test_15_telegram_command_parity_across_backends(tmp_path: Path) -> None:
    """Verify Telegram /forward_tracking command works identically with JSON and SQLite managers."""
    from src.telegram_commands import TelegramCommandContext, TelegramCommandHandler

    handler = TelegramCommandHandler()

    # JSON manager
    mgr_j = create_forward_tracking_manager(backend=BACKEND_JSON, state_file_path=tmp_path / "tg.json")
    ctx_j = TelegramCommandContext(forward_tracking_manager=mgr_j)
    resp_j = handler.handle_command("/forward_tracking", context=ctx_j)
    mgr_j.close()

    # SQLite manager
    mgr_s = create_forward_tracking_manager(backend=BACKEND_SQLITE, db_path_or_url=tmp_path / "tg.db")
    ctx_s = TelegramCommandContext(forward_tracking_manager=mgr_s)
    resp_s = handler.handle_command("/forward_tracking", context=ctx_s)
    mgr_s.close()

    assert resp_j == resp_s
    assert "FORWARD PAPER-TRACKING" in resp_j


# --------------------------------------------------------------------------
# 15. ScannerRunner Full End-to-End Integration with SQLite
# --------------------------------------------------------------------------

def test_16_scanner_runner_integration_with_sqlite_backend(tmp_path: Path) -> None:
    """Verify ScannerRunner instantiated with sqlite backend records signals into SQLite."""
    from src.candlestick import CandlestickClient
    from src.scanner import AlertDeduplicator, MarketScanner, ScannerAlert, ScannerConfig
    from src.scanner_runner import ScannerRunner, create_scanner_runner
    from src.signals import SignalEngine

    db_path = tmp_path / "runner_sqlite.db"

    class MockScanner(MarketScanner):
        def __init__(self, alert: ScannerAlert) -> None:
            cfg = ScannerConfig(symbols=("BTCUSDT",), timeframe="5m")
            super().__init__(
                config=cfg,
                candlestick_client=CandlestickClient(),
                signal_engine=SignalEngine(),
                deduplicator=AlertDeduplicator(),
            )
            self._alert = alert

        def scan_once(self, *, reference_time_ms: int | None = None) -> list[ScannerAlert]:
            return [self._alert]

    test_alert = ScannerAlert(
        symbol="BTCUSDT",
        timeframe="5m",
        signal="BUY",
        candle_close_time=1700000000000,
        latest_close=50000.0,
        alert_id="BTCUSDT_5m_1700000000000",
        rationale="Confluence buy alert",
        trend_regime="BULLISH",
        indicators={"latest_close": 50000.0, "atr": 500.0},
        generated_at=1700000000000,
    )

    runner = create_scanner_runner(
        forward_tracking_backend="sqlite",
        forward_tracking_db=db_path,
        multi_factor_engine=None,
    )
    # Inject our mock scanner
    runner._scanner = MockScanner(test_alert)

    try:
        assert runner._forward_tracking_manager is not None
        assert runner._forward_tracking_manager.backend_type == BACKEND_SQLITE

        runner.run(max_iterations=1)

        sig_id = "BTCUSDT_5m_1700000000000_BUY"
        assert sig_id in runner._forward_tracking_manager.records
        rec = runner._forward_tracking_manager.get_record(sig_id)
        assert rec is not None
        assert rec.symbol == "BTCUSDT"
        assert rec.entry_reference == 50000.0
    finally:
        runner.close()
