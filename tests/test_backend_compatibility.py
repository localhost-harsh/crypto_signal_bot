"""Differential Compatibility and State-Transition Tests for JSON and SQLite Backends.

Validates Milestone 4.1 requirements:
1. A rejected signal with an ACTIVE BASELINE trade and baseline_outcome="".
2. A rejected signal with a PENDING_FILL BASELINE trade.
3. An approved signal with corresponding BASELINE and FILTERED trades.
4. Terminal outcomes including SL_HIT and TP1_HIT.
5. Null fill prices and timestamps.
6. Zero-valued accounting fields and bars_observed=0.
7. Duplicate IDs and duplicate portfolio trades (documenting explicit backend differences).
8. Updates and rollback after a deliberate mid-operation failure.
9. Multiple records with deterministic ordering.
10. Portfolio summaries and accounting totals.
11. Serialization and reconstruction across all 60 fields.
12. Restart/reopen behavior for persistent test stores.
13. State-transition invariants on rejected FILTERED trades.
14. Missing record behavior across backends.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any
import pytest

from src.database_models import (
    PORTFOLIO_TYPE_BASELINE,
    PORTFOLIO_TYPE_FILTERED,
    record_to_models,
)
from src.forward_tracking import (
    Candle,
    ForwardTrackedRecord,
    ForwardTrackingManager,
    TRACKING_OUTCOME_EXPIRED,
    TRACKING_OUTCOME_REJECTED,
    TRACKING_OUTCOME_SL,
    TRACKING_OUTCOME_TP1,
    TRACKING_STATUS_ACTIVE,
    TRACKING_STATUS_EXPIRED,
    TRACKING_STATUS_PENDING,
    TRACKING_STATUS_REJECTED,
    TRACKING_STATUS_RESOLVED,
    _calculate_cohort_metrics,
)
from src.repository import (
    DuplicateEntityError,
    EntityNotFoundError,
    ForwardTrackingRepository,
    IntegrityViolationError,
)
from tests.test_database import _build_sample_record


# ==============================================================================
# Test Fixtures & Helpers
# ==============================================================================

@pytest.fixture
def isolated_stores(tmp_path: Path) -> tuple[ForwardTrackingManager, ForwardTrackingRepository]:
    """Provide isolated file-backed JSON manager and SQLite repository instances."""
    json_path = tmp_path / "forward_tracking_compat.json"
    sqlite_path = tmp_path / "forward_tracking_compat.db"

    json_mgr = ForwardTrackingManager(state_file_path=json_path, acquire_lock=False)
    sqlite_repo = ForwardTrackingRepository(sqlite_path)

    yield json_mgr, sqlite_repo

    json_mgr.close()
    sqlite_repo.close()


def _assert_records_equivalent(json_rec: ForwardTrackedRecord, sqlite_rec: ForwardTrackedRecord) -> None:
    """Assert 100% field parity across all 60 fields between JSON and SQLite records."""
    j_dict = json_rec.to_dict()
    s_dict = sqlite_rec.to_dict()

    assert len(j_dict) == 62
    assert len(s_dict) == 62
    assert sorted(j_dict.keys()) == sorted(s_dict.keys())

    for k in sorted(j_dict.keys()):
        j_val = j_dict[k]
        s_val = s_dict[k]
        if isinstance(j_val, float) and isinstance(s_val, float):
            assert abs(j_val - s_val) < 1e-9, f"Field '{k}' float divergence: JSON={j_val} vs SQLite={s_val}"
        else:
            assert j_val == s_val, f"Field '{k}' mismatch: JSON={j_val!r} vs SQLite={s_val!r}"


# ==============================================================================
# Compatibility Scenarios
# ==============================================================================

def test_1_rejected_signal_active_baseline_empty_outcome(
    isolated_stores: tuple[ForwardTrackingManager, ForwardTrackingRepository],
) -> None:
    """1. Scenario 1: Rejected signal with an ACTIVE BASELINE trade and baseline_outcome=""."""
    json_mgr, sqlite_repo = isolated_stores

    rec = _build_sample_record("ETHUSDT_5m_1001_BUY", is_approved=False)
    rec.status = TRACKING_STATUS_REJECTED
    rec.outcome = TRACKING_OUTCOME_REJECTED
    rec.fill_price = None
    rec.baseline_status = TRACKING_STATUS_ACTIVE
    rec.baseline_outcome = ""
    rec.baseline_fill_price = 2523.92
    rec.baseline_fill_time_ms = 1791901500000

    # Store in JSON
    json_mgr._records[rec.signal_id] = rec
    json_mgr.save_state()

    # Store in SQLite
    sqlite_repo.create_record(rec)

    # Retrieve and compare
    j_rec = json_mgr.records[rec.signal_id]
    s_rec = sqlite_repo.get_record(rec.signal_id)
    assert s_rec is not None

    _assert_records_equivalent(j_rec, s_rec)
    assert j_rec.baseline_outcome == ""
    assert s_rec.baseline_outcome == ""
    assert j_rec.status == TRACKING_STATUS_REJECTED
    assert s_rec.status == TRACKING_STATUS_REJECTED


def test_2_rejected_signal_pending_fill_baseline(
    isolated_stores: tuple[ForwardTrackingManager, ForwardTrackingRepository],
) -> None:
    """2. Scenario 2: Rejected signal with a PENDING_FILL BASELINE trade and null fill price."""
    json_mgr, sqlite_repo = isolated_stores

    rec = _build_sample_record("ETHUSDT_5m_1002_BUY", is_approved=False)
    rec.status = TRACKING_STATUS_REJECTED
    rec.outcome = TRACKING_OUTCOME_REJECTED
    rec.fill_price = None
    rec.baseline_status = TRACKING_STATUS_PENDING
    rec.baseline_outcome = ""
    rec.baseline_fill_price = None

    json_mgr._records[rec.signal_id] = rec
    json_mgr.save_state()
    sqlite_repo.create_record(rec)

    j_rec = json_mgr.records[rec.signal_id]
    s_rec = sqlite_repo.get_record(rec.signal_id)
    assert s_rec is not None

    _assert_records_equivalent(j_rec, s_rec)
    assert j_rec.baseline_status == TRACKING_STATUS_PENDING
    assert s_rec.baseline_status == TRACKING_STATUS_PENDING
    assert j_rec.baseline_outcome == ""
    assert s_rec.baseline_outcome == ""
    assert j_rec.baseline_fill_price is None
    assert s_rec.baseline_fill_price is None


def test_3_approved_signal_baseline_and_filtered_trades(
    isolated_stores: tuple[ForwardTrackingManager, ForwardTrackingRepository],
) -> None:
    """3. Scenario 3: Approved signal with corresponding BASELINE and FILTERED trades."""
    json_mgr, sqlite_repo = isolated_stores

    rec = _build_sample_record("BTCUSDT_1h_1003_BUY", is_approved=True)
    rec.status = TRACKING_STATUS_ACTIVE
    rec.outcome = ""
    rec.fill_price = 65000.0
    rec.baseline_status = TRACKING_STATUS_ACTIVE
    rec.baseline_outcome = ""
    rec.baseline_fill_price = 65000.0

    json_mgr._records[rec.signal_id] = rec
    json_mgr.save_state()
    sqlite_repo.create_record(rec)

    j_rec = json_mgr.records[rec.signal_id]
    s_rec = sqlite_repo.get_record(rec.signal_id)
    assert s_rec is not None

    _assert_records_equivalent(j_rec, s_rec)
    assert j_rec.is_approved is True
    assert s_rec.is_approved is True
    assert j_rec.fill_price == 65000.0
    assert s_rec.fill_price == 65000.0


def test_4_terminal_outcomes_sl_hit_and_tp1_hit(
    isolated_stores: tuple[ForwardTrackingManager, ForwardTrackingRepository],
) -> None:
    """4. Scenario 4: Terminal outcomes including SL_HIT and TP1_HIT."""
    json_mgr, sqlite_repo = isolated_stores

    rec_sl = _build_sample_record("SOLUSDT_15m_1004_BUY", is_approved=True)
    rec_sl.status = TRACKING_STATUS_RESOLVED
    rec_sl.outcome = TRACKING_OUTCOME_SL
    rec_sl.exit_price = 142.5
    rec_sl.net_pnl = -12.45
    rec_sl.baseline_status = TRACKING_STATUS_RESOLVED
    rec_sl.baseline_outcome = TRACKING_OUTCOME_SL
    rec_sl.baseline_net_pnl = -12.45

    rec_tp = _build_sample_record("AVAXUSDT_1h_1005_BUY", is_approved=True)
    rec_tp.status = TRACKING_STATUS_RESOLVED
    rec_tp.outcome = TRACKING_OUTCOME_TP1
    rec_tp.exit_price = 28.5
    rec_tp.net_pnl = 22.30
    rec_tp.baseline_status = TRACKING_STATUS_RESOLVED
    rec_tp.baseline_outcome = TRACKING_OUTCOME_TP1
    rec_tp.baseline_net_pnl = 22.30

    for r in (rec_sl, rec_tp):
        json_mgr._records[r.signal_id] = r
        sqlite_repo.create_record(r)
    json_mgr.save_state()

    _assert_records_equivalent(json_mgr.records[rec_sl.signal_id], sqlite_repo.get_record(rec_sl.signal_id))
    _assert_records_equivalent(json_mgr.records[rec_tp.signal_id], sqlite_repo.get_record(rec_tp.signal_id))


def test_5_null_fill_prices_and_timestamps(
    isolated_stores: tuple[ForwardTrackingManager, ForwardTrackingRepository],
) -> None:
    """5. Scenario 5: Null fill prices, timestamps, exit levels, and P&L fields."""
    json_mgr, sqlite_repo = isolated_stores

    rec = _build_sample_record("NULL_SYM_1h_1006_BUY", is_approved=False)
    rec.fill_price = None
    rec.fill_time_ms = None
    rec.exit_price = None
    rec.exit_time_ms = None
    rec.gross_pnl = None
    rec.fees_paid = None
    rec.slippage_cost = None
    rec.net_pnl = None
    rec.baseline_fill_price = None
    rec.baseline_fill_time_ms = None
    rec.baseline_exit_price = None
    rec.baseline_exit_time_ms = None
    rec.baseline_net_pnl = None

    json_mgr._records[rec.signal_id] = rec
    json_mgr.save_state()
    sqlite_repo.create_record(rec)

    j_rec = json_mgr.records[rec.signal_id]
    s_rec = sqlite_repo.get_record(rec.signal_id)
    assert s_rec is not None

    _assert_records_equivalent(j_rec, s_rec)
    for attr in ("fill_price", "fill_time_ms", "exit_price", "exit_time_ms", "gross_pnl", "net_pnl"):
        assert getattr(j_rec, attr) is None
        assert getattr(s_rec, attr) is None


def test_6_zero_valued_accounting_fields_and_zero_bars(
    isolated_stores: tuple[ForwardTrackingManager, ForwardTrackingRepository],
) -> None:
    """6. Scenario 6: Zero-valued accounting metrics and bars_observed=0."""
    json_mgr, sqlite_repo = isolated_stores

    rec = _build_sample_record("ZERO_SYM_1h_1007_BUY", is_approved=True)
    rec.gross_pnl = 0.0
    rec.fees_paid = 0.0
    rec.slippage_cost = 0.0
    rec.net_pnl = 0.0
    rec.r_multiple = 0.0
    rec.mfe_pct = 0.0
    rec.mae_pct = 0.0
    rec.bars_observed = 0
    rec.baseline_gross_pnl = 0.0
    rec.baseline_fees_paid = 0.0
    rec.baseline_slippage_cost = 0.0
    rec.baseline_net_pnl = 0.0
    rec.baseline_r_multiple = 0.0
    rec.baseline_mfe_pct = 0.0
    rec.baseline_mae_pct = 0.0
    rec.baseline_bars_observed = 0

    json_mgr._records[rec.signal_id] = rec
    json_mgr.save_state()
    sqlite_repo.create_record(rec)

    j_rec = json_mgr.records[rec.signal_id]
    s_rec = sqlite_repo.get_record(rec.signal_id)
    assert s_rec is not None

    _assert_records_equivalent(j_rec, s_rec)
    assert j_rec.bars_observed == 0
    assert s_rec.bars_observed == 0
    assert j_rec.net_pnl == 0.0
    assert s_rec.net_pnl == 0.0


def test_7_duplicate_handling_differences(
    isolated_stores: tuple[ForwardTrackingManager, ForwardTrackingRepository],
) -> None:
    """7. Scenario 7: Duplicate ID handling reflects documented backend contract differences.

    - JSON ForwardTrackingManager.record_decision() implements idempotent return of existing record.
    - SQLite ForwardTrackingRepository.create_record() enforces primary key uniqueness and raises DuplicateEntityError.
    """
    json_mgr, sqlite_repo = isolated_stores

    rec = _build_sample_record("BTCUSDT_1h_1791899000000_BUY", is_approved=True)

    # First insertion succeeds on both
    json_mgr._records[rec.signal_id] = rec
    json_mgr.save_state()
    sqlite_repo.create_record(rec)

    # JSON backend: record_decision on existing ID returns existing record idempotently
    returned_json = json_mgr.record_decision(
        symbol=rec.symbol,
        timeframe=rec.timeframe,
        candle_close_time=rec.candle_close_time,
        baseline_signal=rec.baseline_signal,
    )
    assert returned_json.signal_id == rec.signal_id

    # SQLite backend: create_record strictly rejects duplicates
    with pytest.raises(DuplicateEntityError) as exc_info:
        sqlite_repo.create_record(rec)
    assert "already exists" in str(exc_info.value)


def test_8_updates_and_rollback_guarantees(
    isolated_stores: tuple[ForwardTrackingManager, ForwardTrackingRepository],
) -> None:
    """8. Scenario 8: Updates and transaction rollback after deliberate mid-operation failure.

    - SQLite rolls back cleanly to previous state via ACID transaction.
    - JSON file is protected by atomic replace, but in-memory state is only consistent if reloaded.
    """
    json_mgr, sqlite_repo = isolated_stores

    rec = _build_sample_record("BTCUSDT_1h_1009000_BUY", is_approved=True)
    rec.status = TRACKING_STATUS_ACTIVE
    rec.outcome = ""
    json_mgr._records[rec.signal_id] = rec
    json_mgr.save_state()
    sqlite_repo.create_record(rec)

    # Deliberate failure in SQLite transaction scope
    with pytest.raises(RuntimeError):
        with sqlite_repo.transaction() as session:
            sqlite_repo.update_paper_trade(
                rec.signal_id,
                PORTFOLIO_TYPE_FILTERED,
                {"status": TRACKING_STATUS_RESOLVED, "outcome": TRACKING_OUTCOME_TP1},
                session=session,
            )
            raise RuntimeError("Deliberate mid-transaction failure")

    # Verify SQLite trade state was rolled back to original ACTIVE state
    trade = sqlite_repo.get_paper_trade(rec.signal_id, PORTFOLIO_TYPE_FILTERED)
    assert trade is not None
    assert trade.status == TRACKING_STATUS_ACTIVE  # Preserved original ACTIVE state!
    assert trade.outcome == ""


def test_9_multiple_records_deterministic_ordering(
    isolated_stores: tuple[ForwardTrackingManager, ForwardTrackingRepository],
) -> None:
    """9. Scenario 9: Multiple records with deterministic ordering across backends."""
    json_mgr, sqlite_repo = isolated_stores

    # Insert 4 records with distinct close times
    recs = []
    for i in range(4):
        r = _build_sample_record(f"ORDER_{i}_1h_{2000 + i}_BUY", is_approved=(i % 2 == 0))
        r.candle_close_time = 1791899000000 + (i * 300_000)
        recs.append(r)
        json_mgr._records[r.signal_id] = r
        sqlite_repo.create_record(r)
    json_mgr.save_state()

    # SQLite returns ordered by candle_close_time DESC, signal_id ASC
    db_recs = sqlite_repo.list_records()
    # Normalize JSON records with identical deterministic sort
    sorted_json_recs = sorted(
        json_mgr.records.values(),
        key=lambda x: (x.candle_close_time, x.signal_id),
        reverse=True,
    )

    assert len(db_recs) == len(sorted_json_recs) == 4
    for j_r, s_r in zip(sorted_json_recs, db_recs):
        assert j_r.signal_id == s_r.signal_id
        assert j_r.candle_close_time == s_r.candle_close_time


def test_10_portfolio_summaries_and_accounting_totals(
    isolated_stores: tuple[ForwardTrackingManager, ForwardTrackingRepository],
) -> None:
    """10. Scenario 10: Portfolio summaries and accounting totals match identically."""
    json_mgr, sqlite_repo = isolated_stores

    # Create approved winning trade
    rec_win = _build_sample_record("WIN_1h_3001_BUY", is_approved=True)
    rec_win.status = TRACKING_STATUS_RESOLVED
    rec_win.outcome = TRACKING_OUTCOME_TP1
    rec_win.net_pnl = 35.50
    rec_win.fees_paid = 2.10
    rec_win.slippage_cost = 1.05
    rec_win.baseline_status = TRACKING_STATUS_RESOLVED
    rec_win.baseline_outcome = TRACKING_OUTCOME_TP1
    rec_win.baseline_net_pnl = 35.50

    # Create rejected loss trade (counterfactual in baseline)
    rec_loss = _build_sample_record("LOSS_1h_3002_BUY", is_approved=False)
    rec_loss.status = TRACKING_STATUS_REJECTED
    rec_loss.outcome = TRACKING_OUTCOME_REJECTED
    rec_loss.net_pnl = None
    rec_loss.baseline_status = TRACKING_STATUS_RESOLVED
    rec_loss.baseline_outcome = TRACKING_OUTCOME_SL
    rec_loss.baseline_net_pnl = -18.20

    for r in (rec_win, rec_loss):
        json_mgr._records[r.signal_id] = r
        sqlite_repo.create_record(r)
    json_mgr.save_state()

    # Calculate metrics from both record sets
    j_records = list(json_mgr.records.values())
    s_records = sqlite_repo.list_records()

    j_filt_metrics = _calculate_cohort_metrics(j_records, is_filtered=True)
    s_filt_metrics = _calculate_cohort_metrics(s_records, is_filtered=True)
    assert j_filt_metrics == s_filt_metrics

    j_base_metrics = _calculate_cohort_metrics(j_records, is_filtered=False)
    s_base_metrics = _calculate_cohort_metrics(s_records, is_filtered=False)
    assert j_base_metrics == s_base_metrics


def test_11_serialization_and_reconstruction_60_fields(
    isolated_stores: tuple[ForwardTrackingManager, ForwardTrackingRepository],
) -> None:
    """11. Scenario 11: Exact 60-field serialization and reconstruction across backends."""
    json_mgr, sqlite_repo = isolated_stores

    rec = _build_sample_record("FULL_60_1h_4001_BUY", is_approved=True)
    json_mgr._records[rec.signal_id] = rec
    json_mgr.save_state()
    sqlite_repo.create_record(rec)

    j_d = json_mgr.records[rec.signal_id].to_dict()
    s_d = sqlite_repo.get_record(rec.signal_id).to_dict()

    assert len(j_d) == 62
    assert len(s_d) == 62
    assert j_d == s_d


def test_12_restart_and_reopen_persistent_test_stores(tmp_path: Path) -> None:
    """12. Scenario 12: Restart/reopen behavior for persistent test stores matches across reloads."""
    json_path = tmp_path / "restart_test.json"
    sqlite_path = tmp_path / "restart_test.db"

    # Step 1: Write to both stores
    mgr1 = ForwardTrackingManager(state_file_path=json_path, acquire_lock=False)
    repo1 = ForwardTrackingRepository(sqlite_path)

    rec = _build_sample_record("RESTART_1h_5001_BUY", is_approved=True)
    mgr1._records[rec.signal_id] = rec
    mgr1.save_state()
    repo1.create_record(rec)

    # Step 2: Close both stores
    mgr1.close()
    repo1.close()

    # Step 3: Reopen both stores independently from disk
    mgr2 = ForwardTrackingManager(state_file_path=json_path, acquire_lock=False)
    repo2 = ForwardTrackingRepository(sqlite_path, auto_init_schema=False)

    rec_j = mgr2.records["RESTART_1h_5001_BUY"]
    rec_s = repo2.get_record("RESTART_1h_5001_BUY")
    assert rec_s is not None

    _assert_records_equivalent(rec_j, rec_s)

    mgr2.close()
    repo2.close()


def test_13_state_transition_invariants_rejected_filtered_trades(
    isolated_stores: tuple[ForwardTrackingManager, ForwardTrackingRepository],
) -> None:
    """13. Enforce that rejected candidates can never execute in the FILTERED portfolio."""
    _, sqlite_repo = isolated_stores

    rec = _build_sample_record("REJ_INV_1h_6001_BUY", is_approved=False)
    sqlite_repo.create_record(rec)

    # Attempting to activate filtered trade in SQLite must fail
    with pytest.raises(IntegrityViolationError):
        sqlite_repo.update_paper_trade(
            rec.signal_id,
            PORTFOLIO_TYPE_FILTERED,
            {"status": TRACKING_STATUS_ACTIVE, "fill_price": 65000.0},
        )


def test_14_missing_record_handling(
    isolated_stores: tuple[ForwardTrackingManager, ForwardTrackingRepository],
) -> None:
    """14. Missing record queries return None or raise EntityNotFoundError on update."""
    json_mgr, sqlite_repo = isolated_stores

    assert json_mgr.records.get("NON_EXISTENT") is None
    assert sqlite_repo.get_record("NON_EXISTENT") is None
    assert sqlite_repo.get_evaluation("NON_EXISTENT") is None
    assert sqlite_repo.get_paper_trade("NON_EXISTENT", PORTFOLIO_TYPE_FILTERED) is None

    with pytest.raises(EntityNotFoundError):
        sqlite_repo.update_record(_build_sample_record("NON_EXISTENT", is_approved=True))


# ==============================================================================
# Milestone 4.1.1 — Ordering Semantics & Terminal State Transition Tests
# ==============================================================================

def test_15_ordering_semantics_unsorted_insertion_vs_query_order(
    isolated_stores: tuple[ForwardTrackingManager, ForwardTrackingRepository],
) -> None:
    """15. Task A: Verify ordering semantics between JSON insertion-order and SQLite query-order.

    Inserts deliberately unsorted signal IDs with non-monotonic candle close times.
    Verifies actual returned ordering from both backends and tests order-independent
    equivalence for summaries and accounting.
    """
    json_mgr, sqlite_repo = isolated_stores

    # Create 4 synthetic records with non-monotonic timestamps and mixed IDs
    r1 = _build_sample_record("Z_SYM_1h_1000_BUY", is_approved=True)
    r1.candle_close_time = 1_700_000_000_000
    r1.status = TRACKING_STATUS_RESOLVED
    r1.outcome = TRACKING_OUTCOME_TP1
    r1.net_pnl = 50.0
    r1.fees_paid = 2.0
    r1.slippage_cost = 1.0

    r2 = _build_sample_record("A_SYM_1h_3000_BUY", is_approved=True)
    r2.candle_close_time = 1_700_000_600_000
    r2.status = TRACKING_STATUS_RESOLVED
    r2.outcome = TRACKING_OUTCOME_SL
    r2.net_pnl = -30.0
    r2.fees_paid = 2.0
    r2.slippage_cost = 1.0

    r3 = _build_sample_record("M_SYM_1h_2000_BUY", is_approved=True)
    r3.candle_close_time = 1_700_000_300_000
    r3.status = TRACKING_STATUS_RESOLVED
    r3.outcome = TRACKING_OUTCOME_TP1
    r3.net_pnl = 40.0
    r3.fees_paid = 2.0
    r3.slippage_cost = 1.0

    r4 = _build_sample_record("B_SYM_1h_2000_BUY", is_approved=True)
    r4.candle_close_time = 1_700_000_300_000  # Same time as r3, tie-breaker tests signal_id ASC
    r4.status = TRACKING_STATUS_RESOLVED
    r4.outcome = TRACKING_OUTCOME_SL
    r4.net_pnl = -20.0
    r4.fees_paid = 2.0
    r4.slippage_cost = 1.0

    insertion_sequence = [r1, r2, r3, r4]

    for r in insertion_sequence:
        json_mgr._records[r.signal_id] = r
        sqlite_repo.create_record(r)
    json_mgr.save_state()

    # 1. JSON actual returned order: preserves exact dictionary insertion order
    json_returned_ids = [r.signal_id for r in json_mgr.records.values()]
    assert json_returned_ids == [
        "Z_SYM_1h_1000_BUY",
        "A_SYM_1h_3000_BUY",
        "M_SYM_1h_2000_BUY",
        "B_SYM_1h_2000_BUY",
    ], "JSON backend must preserve insertion order"

    # 2. SQLite actual returned order: deterministic query order (candle_close_time DESC, signal_id ASC)
    sqlite_returned_ids = [r.signal_id for r in sqlite_repo.list_records()]
    assert sqlite_returned_ids == [
        "A_SYM_1h_3000_BUY",  # t = 600,000 (newest)
        "B_SYM_1h_2000_BUY",  # t = 300,000, signal_id "B" < "M"
        "M_SYM_1h_2000_BUY",  # t = 300,000, signal_id "M"
        "Z_SYM_1h_1000_BUY",  # t = 000,000 (oldest)
    ], "SQLite backend must return deterministic order by candle_close_time DESC, signal_id ASC"

    # 3. Order-independent portfolio accounting metrics
    j_records = list(json_mgr.records.values())
    s_records = sqlite_repo.list_records()

    j_metrics = _calculate_cohort_metrics(j_records, is_filtered=True)
    s_metrics = _calculate_cohort_metrics(s_records, is_filtered=True)

    # All commutative metrics match 100% regardless of ordering:
    assert j_metrics["total_opportunities"] == s_metrics["total_opportunities"] == 4
    assert j_metrics["completed_trades"] == s_metrics["completed_trades"] == 4
    assert j_metrics["winning_trades"] == s_metrics["winning_trades"] == 2
    assert j_metrics["losing_trades"] == s_metrics["losing_trades"] == 2
    assert j_metrics["win_rate_pct"] == s_metrics["win_rate_pct"] == 50.0
    assert j_metrics["net_pnl"] == s_metrics["net_pnl"] == 40.0
    assert j_metrics["profit_factor"] == s_metrics["profit_factor"] == 1.8
    assert j_metrics["total_fees"] == s_metrics["total_fees"] == 8.0
    assert j_metrics["total_slippage"] == s_metrics["total_slippage"] == 4.0

    # 4. Demonstrate path-dependence on raw lists vs equivalence when sorted chronologically
    # Chronological sort: r1 (t=000k, +50), r4 (t=300k, -20), r3 (t=300k, +40), r2 (t=600k, -30)
    # Peak starts at 10000, goes to 10050, 10030, 10070, 10040. Max DD is ~0.30%
    chron_j = sorted(j_records, key=lambda r: (r.candle_close_time, r.signal_id))
    chron_s = sorted(s_records, key=lambda r: (r.candle_close_time, r.signal_id))
    assert _calculate_cohort_metrics(chron_j, is_filtered=True) == _calculate_cohort_metrics(chron_s, is_filtered=True)


def test_16_terminal_state_sl_hit_reversion_behavior(
    isolated_stores: tuple[ForwardTrackingManager, ForwardTrackingRepository],
) -> None:
    """16. Task B: Test SL_HIT terminal state cannot be reverted by candle progression in JSON,

    and verify explicit SQLite update semantics.
    """
    json_mgr, sqlite_repo = isolated_stores

    rec = _build_sample_record("BTCUSDT_1h_1001_BUY", is_approved=True, symbol="BTCUSDT", timeframe="1h")
    rec.candle_close_time = 1_700_000_000_000
    rec.status = TRACKING_STATUS_RESOLVED
    rec.outcome = TRACKING_OUTCOME_SL
    rec.fill_price = 50000.0
    rec.fill_time_ms = 1_700_000_060_000
    rec.exit_price = 49000.0
    rec.exit_time_ms = 1_700_000_120_000
    rec.net_pnl = -100.0
    rec.baseline_status = TRACKING_STATUS_RESOLVED
    rec.baseline_outcome = TRACKING_OUTCOME_SL
    rec.baseline_fill_price = 50000.0
    rec.baseline_fill_time_ms = 1_700_000_060_000
    rec.baseline_exit_price = 49000.0
    rec.baseline_exit_time_ms = 1_700_000_120_000
    rec.baseline_net_pnl = -100.0

    json_mgr._records[rec.signal_id] = rec
    json_mgr.save_state()
    sqlite_repo.create_record(rec)

    # Candle that exceeds take-profit
    candle_tp = Candle(
        symbol="BTCUSDT",
        timeframe="1h",
        open_time=1_700_000_180_000,
        open_price=51000.0,
        high_price=53000.0,
        low_price=50900.0,
        close_price=52500.0,
        volume=100.0,
        close_time=1_700_000_239_999,
        is_closed=True,
    )

    # In JSON: update_outcomes skips terminal records completely
    updated_count = json_mgr.update_outcomes([candle_tp])
    assert updated_count == 0
    j_rec = json_mgr.records[rec.signal_id]
    assert j_rec.status == TRACKING_STATUS_RESOLVED
    assert j_rec.outcome == TRACKING_OUTCOME_SL
    assert j_rec.exit_price == 49000.0
    assert j_rec.net_pnl == -100.0

    # In SQLite: update_paper_trade permits explicit field updates unless rejected FILTERED
    # Demonstrating that neither backend has a schema-level block on explicit manual reversion,
    # but normal candle update processing never requests or allows it.
    sqlite_repo.update_paper_trade(
        rec.signal_id,
        PORTFOLIO_TYPE_BASELINE,
        {"status": TRACKING_STATUS_ACTIVE, "exit_price": None},
    )
    s_trade = sqlite_repo.get_paper_trade(rec.signal_id, PORTFOLIO_TYPE_BASELINE)
    assert s_trade is not None and s_trade.status == TRACKING_STATUS_ACTIVE


def test_17_terminal_state_tp1_hit_reversion_behavior(
    isolated_stores: tuple[ForwardTrackingManager, ForwardTrackingRepository],
) -> None:
    """17. Task B: Test TP1_HIT terminal state cannot be reverted by candle progression in JSON."""
    json_mgr, sqlite_repo = isolated_stores

    rec = _build_sample_record("BTCUSDT_1h_1002_BUY", is_approved=True, symbol="BTCUSDT", timeframe="1h")
    rec.candle_close_time = 1_700_000_000_000
    rec.status = TRACKING_STATUS_RESOLVED
    rec.outcome = TRACKING_OUTCOME_TP1
    rec.fill_price = 50000.0
    rec.fill_time_ms = 1_700_000_060_000
    rec.exit_price = 51000.0
    rec.exit_time_ms = 1_700_000_120_000
    rec.net_pnl = 100.0
    rec.baseline_status = TRACKING_STATUS_RESOLVED
    rec.baseline_outcome = TRACKING_OUTCOME_TP1
    rec.baseline_fill_price = 50000.0
    rec.baseline_fill_time_ms = 1_700_000_060_000
    rec.baseline_exit_price = 51000.0
    rec.baseline_exit_time_ms = 1_700_000_120_000
    rec.baseline_net_pnl = 100.0

    json_mgr._records[rec.signal_id] = rec
    json_mgr.save_state()
    sqlite_repo.create_record(rec)

    # Candle that hits stop-loss
    candle_sl = Candle(
        symbol="BTCUSDT",
        timeframe="1h",
        open_time=1_700_000_180_000,
        open_price=49000.0,
        high_price=49100.0,
        low_price=48000.0,
        close_price=48500.0,
        volume=100.0,
        close_time=1_700_000_239_999,
        is_closed=True,
    )

    # In JSON: update_outcomes skips terminal records
    updated_count = json_mgr.update_outcomes([candle_sl])
    assert updated_count == 0
    j_rec = json_mgr.records[rec.signal_id]
    assert j_rec.status == TRACKING_STATUS_RESOLVED
    assert j_rec.outcome == TRACKING_OUTCOME_TP1
    assert j_rec.exit_price == 51000.0
    assert j_rec.net_pnl == 100.0


def test_18_terminal_state_expired_reversion_behavior(
    isolated_stores: tuple[ForwardTrackingManager, ForwardTrackingRepository],
) -> None:
    """18. Task B: Test EXPIRED terminal state cannot be reverted by candle progression in JSON."""
    json_mgr, sqlite_repo = isolated_stores

    rec = _build_sample_record("BTCUSDT_1h_1003_BUY", is_approved=True, symbol="BTCUSDT", timeframe="1h")
    rec.candle_close_time = 1_700_000_000_000
    rec.status = TRACKING_STATUS_EXPIRED
    rec.outcome = TRACKING_OUTCOME_EXPIRED
    rec.fill_price = 50000.0
    rec.fill_time_ms = 1_700_000_060_000
    rec.exit_price = 50100.0
    rec.exit_time_ms = 1_700_000_120_000
    rec.net_pnl = 10.0
    rec.baseline_status = TRACKING_STATUS_EXPIRED
    rec.baseline_outcome = TRACKING_OUTCOME_EXPIRED
    rec.baseline_fill_price = 50000.0
    rec.baseline_fill_time_ms = 1_700_000_060_000
    rec.baseline_exit_price = 50100.0
    rec.baseline_exit_time_ms = 1_700_000_120_000
    rec.baseline_net_pnl = 10.0

    json_mgr._records[rec.signal_id] = rec
    json_mgr.save_state()
    sqlite_repo.create_record(rec)

    candle_active = Candle(
        symbol="BTCUSDT",
        timeframe="1h",
        open_time=1_700_000_180_000,
        open_price=50500.0,
        high_price=51000.0,
        low_price=50400.0,
        close_price=50800.0,
        volume=50.0,
        close_time=1_700_000_239_999,
        is_closed=True,
    )

    updated_count = json_mgr.update_outcomes([candle_active])
    assert updated_count == 0
    j_rec = json_mgr.records[rec.signal_id]
    assert j_rec.status == TRACKING_STATUS_EXPIRED
    assert j_rec.outcome == TRACKING_OUTCOME_EXPIRED


def test_19_terminal_state_rejected_filtered_and_counterfactual_baseline(
    isolated_stores: tuple[ForwardTrackingManager, ForwardTrackingRepository],
) -> None:
    """19. Task B: Test rejected FILTERED trade cannot be activated or filled in either backend,

    while counterfactual BASELINE trade progresses independently.
    """
    json_mgr, sqlite_repo = isolated_stores

    rec = _build_sample_record("BTCUSDT_1h_1004_BUY", is_approved=False, symbol="BTCUSDT", timeframe="1h")
    rec.candle_close_time = 1_700_000_000_000
    rec.status = TRACKING_STATUS_REJECTED
    rec.outcome = TRACKING_OUTCOME_REJECTED
    rec.fill_price = None
    rec.fill_time_ms = None
    rec.baseline_status = TRACKING_STATUS_PENDING
    rec.baseline_outcome = ""
    rec.baseline_fill_price = None
    rec.baseline_fill_time_ms = None

    json_mgr._records[rec.signal_id] = rec
    json_mgr.save_state()
    sqlite_repo.create_record(rec)

    # 1. In JSON: feed candle that triggers fill for baseline (price between SL=64200 and TP=66200)
    c_fill = Candle(
        symbol="BTCUSDT",
        timeframe="1h",
        open_time=1_700_000_060_000,
        open_price=65000.0,
        high_price=65500.0,
        low_price=64800.0,
        close_price=65100.0,
        volume=50.0,
        close_time=1_700_000_119_999,
        is_closed=True,
    )
    json_mgr.update_outcomes([c_fill])

    j_rec = json_mgr.records[rec.signal_id]
    # Filtered leg remained strictly REJECTED
    assert j_rec.status == TRACKING_STATUS_REJECTED
    assert j_rec.outcome == TRACKING_OUTCOME_REJECTED
    assert j_rec.fill_price is None
    # Baseline leg activated
    assert j_rec.baseline_status == TRACKING_STATUS_ACTIVE
    assert j_rec.baseline_fill_price is not None

    # 2. In SQLite: enforce invariant that rejected FILTERED trade cannot be activated or filled
    with pytest.raises(IntegrityViolationError):
        sqlite_repo.update_paper_trade(
            rec.signal_id,
            PORTFOLIO_TYPE_FILTERED,
            {"status": TRACKING_STATUS_ACTIVE, "fill_price": 65000.0},
        )

    with pytest.raises(IntegrityViolationError):
        sqlite_repo.update_paper_trade(
            rec.signal_id,
            PORTFOLIO_TYPE_FILTERED,
            {"fill_price": 65000.0},
        )

    # Baseline counterfactual trade in SQLite progresses freely
    updated_b = sqlite_repo.update_paper_trade(
        rec.signal_id,
        PORTFOLIO_TYPE_BASELINE,
        {"status": TRACKING_STATUS_ACTIVE, "fill_price": round(65000.0 * 1.0005, 8), "fill_time_ms": 1_700_000_060_000},
    )
    assert updated_b.status == TRACKING_STATUS_ACTIVE
    assert updated_b.fill_price is not None


def test_20_valid_nonterminal_transition_pending_to_active(
    isolated_stores: tuple[ForwardTrackingManager, ForwardTrackingRepository],
) -> None:
    """20. Task B: Valid nonterminal transition: PENDING_FILL -> ACTIVE across both backends."""
    json_mgr, sqlite_repo = isolated_stores

    rec = _build_sample_record("BTCUSDT_1h_1005_BUY", is_approved=True, symbol="BTCUSDT", timeframe="1h")
    rec.candle_close_time = 1_700_000_000_000
    rec.status = TRACKING_STATUS_PENDING
    rec.outcome = ""
    rec.fill_price = None
    rec.fill_time_ms = None
    rec.baseline_status = TRACKING_STATUS_PENDING
    rec.baseline_outcome = ""
    rec.baseline_fill_price = None
    rec.baseline_fill_time_ms = None

    json_mgr._records[rec.signal_id] = rec
    json_mgr.save_state()
    sqlite_repo.create_record(rec)

    # Feed fill candle in JSON (price within bounds, fill without immediate SL/TP exit)
    c_fill = Candle(
        symbol="BTCUSDT",
        timeframe="1h",
        open_time=1_700_000_060_000,
        open_price=65000.0,
        high_price=65500.0,
        low_price=64800.0,
        close_price=65100.0,
        volume=10.0,
        close_time=1_700_000_119_999,
        is_closed=True,
    )
    updated = json_mgr.update_outcomes([c_fill])
    assert updated == 1

    j_rec = json_mgr.records[rec.signal_id]
    assert j_rec.status == TRACKING_STATUS_ACTIVE
    assert j_rec.baseline_status == TRACKING_STATUS_ACTIVE
    assert j_rec.fill_price == round(65000.0 * 1.0005, 8)
    assert j_rec.baseline_fill_price == round(65000.0 * 1.0005, 8)

    # Update in SQLite via update_paper_trade
    sqlite_repo.update_paper_trade(
        rec.signal_id,
        PORTFOLIO_TYPE_FILTERED,
        {
            "status": TRACKING_STATUS_ACTIVE,
            "fill_price": j_rec.fill_price,
            "fill_time_ms": c_fill.open_time,
            "bars_observed": j_rec.bars_observed,
            "mfe_pct": j_rec.mfe_pct,
            "mae_pct": j_rec.mae_pct,
        },
    )
    sqlite_repo.update_paper_trade(
        rec.signal_id,
        PORTFOLIO_TYPE_BASELINE,
        {
            "status": TRACKING_STATUS_ACTIVE,
            "fill_price": j_rec.baseline_fill_price,
            "fill_time_ms": c_fill.open_time,
            "bars_observed": j_rec.baseline_bars_observed,
            "mfe_pct": j_rec.baseline_mfe_pct,
            "mae_pct": j_rec.baseline_mae_pct,
        },
    )

    f_trade = sqlite_repo.get_paper_trade(rec.signal_id, PORTFOLIO_TYPE_FILTERED)
    assert f_trade is not None and f_trade.status == TRACKING_STATUS_ACTIVE
    assert f_trade.fill_price == j_rec.fill_price

    b_trade = sqlite_repo.get_paper_trade(rec.signal_id, PORTFOLIO_TYPE_BASELINE)
    assert b_trade is not None and b_trade.status == TRACKING_STATUS_ACTIVE
    assert b_trade.fill_price == j_rec.baseline_fill_price

    # Full atomic record update in SQLite matches all 60 fields of JSON active record
    s_rec = sqlite_repo.update_record(j_rec)
    _assert_records_equivalent(j_rec, s_rec)
