"""Isolated Comprehensive Unit and Regression Tests for SQLite Repository Layer.

Validates all Milestone 4.0 requirements:
1. Insert and retrieve a complete signal evaluation.
2. Insert and retrieve both BASELINE and FILTERED trades.
3. Reconstruct a full tracking record without field loss (60/60 fields).
4. Duplicate signal_id handling (DuplicateEntityError).
5. Duplicate (signal_id, portfolio_type) handling (DuplicateEntityError).
6. Foreign-key enforcement (IntegrityViolationError / EntityNotFoundError).
7. Transaction rollback after a deliberate mid-operation failure.
8. Empty-string baseline_outcome="" preservation for ACTIVE and PENDING_FILL records.
9. Preservation of null fill prices, timestamps, and accounting values.
10. Preservation of terminal outcomes such as SL_HIT and TP1_HIT.
11. Deterministic ordering and bounded pagination.
12. Simulation settings retrieval and explicit updates.
13. Separation of BASELINE and FILTERED portfolio queries.
14. Behavior when a requested record does not exist (None / EntityNotFoundError).
15. Connection and session cleanup after exceptions.
16. Rejected FILTERED trade execution guard (never execute rejected candidate in FILTERED).
"""

from __future__ import annotations

from pathlib import Path
from typing import Any
import pytest
from sqlalchemy import select

from src.database_models import (
    PORTFOLIO_TYPE_BASELINE,
    PORTFOLIO_TYPE_FILTERED,
    PaperTrade,
    SignalEvaluation,
    record_to_models,
)
from src.forward_tracking import (
    ForwardTrackedRecord,
    TRACKING_OUTCOME_REJECTED,
    TRACKING_OUTCOME_SL,
    TRACKING_OUTCOME_TP1,
    TRACKING_STATUS_ACTIVE,
    TRACKING_STATUS_PENDING,
    TRACKING_STATUS_REJECTED,
    TRACKING_STATUS_RESOLVED,
)
from src.repository import (
    DuplicateEntityError,
    EntityNotFoundError,
    ForwardTrackingRepository,
    IntegrityViolationError,
    RepositoryError,
)
from tests.test_database import _build_sample_record


# ==============================================================================
# Test Fixtures & Helpers
# ==============================================================================

@pytest.fixture
def in_memory_repo() -> ForwardTrackingRepository:
    """Create an isolated in-memory ForwardTrackingRepository for testing."""
    repo = ForwardTrackingRepository("sqlite:///:memory:")
    yield repo
    repo.close()


@pytest.fixture
def file_repo(tmp_path: Path) -> ForwardTrackingRepository:
    """Create an isolated file-backed ForwardTrackingRepository for testing."""
    db_file = tmp_path / "test_isolated_repo.db"
    repo = ForwardTrackingRepository(db_file)
    yield repo
    repo.close()


# ==============================================================================
# Test Cases
# ==============================================================================

def test_1_insert_and_retrieve_complete_signal_evaluation(in_memory_repo: ForwardTrackingRepository) -> None:
    """1. Insert and retrieve a complete SignalEvaluation entity."""
    record = _build_sample_record("BTCUSDT_1h_1000000_BUY", is_approved=True)
    eval_model, _, _ = record_to_models(record)

    created = in_memory_repo.create_evaluation(eval_model)
    assert created.signal_id == "BTCUSDT_1h_1000000_BUY"

    loaded = in_memory_repo.get_evaluation("BTCUSDT_1h_1000000_BUY")
    assert loaded is not None
    assert loaded.symbol == "BTCUSDT"
    assert loaded.timeframe == "1h"
    assert loaded.evidence_score == 82.5
    assert loaded.is_approved is True
    assert loaded.mtf_component == "ALIGNED"
    assert loaded.candle_close_time == 1791899000000


def test_2_insert_and_retrieve_both_baseline_and_filtered_trades(in_memory_repo: ForwardTrackingRepository) -> None:
    """2. Insert and retrieve both BASELINE and FILTERED trades independently."""
    record = _build_sample_record("ETHUSDT_15m_2000000_BUY", is_approved=False)
    eval_model, f_trade, b_trade = record_to_models(record)

    # Detach cascade trades so we can test inserting parent evaluation first, then trades explicitly
    eval_model.trades = []
    in_memory_repo.create_evaluation(eval_model)

    # Insert trades explicitly
    trade_f = PaperTrade(
        signal_id="ETHUSDT_15m_2000000_BUY",
        portfolio_type=PORTFOLIO_TYPE_FILTERED,
        status=TRACKING_STATUS_REJECTED,
        outcome=TRACKING_OUTCOME_REJECTED,
    )
    trade_b = PaperTrade(
        signal_id="ETHUSDT_15m_2000000_BUY",
        portfolio_type=PORTFOLIO_TYPE_BASELINE,
        status=TRACKING_STATUS_RESOLVED,
        outcome=TRACKING_OUTCOME_SL,
    )
    in_memory_repo.create_paper_trade(trade_f)
    in_memory_repo.create_paper_trade(trade_b)

    loaded_f = in_memory_repo.get_paper_trade("ETHUSDT_15m_2000000_BUY", PORTFOLIO_TYPE_FILTERED)
    loaded_b = in_memory_repo.get_paper_trade("ETHUSDT_15m_2000000_BUY", PORTFOLIO_TYPE_BASELINE)

    assert loaded_f is not None
    assert loaded_b is not None
    assert loaded_f.portfolio_type == PORTFOLIO_TYPE_FILTERED
    assert loaded_f.status == TRACKING_STATUS_REJECTED
    assert loaded_f.outcome == TRACKING_OUTCOME_REJECTED
    assert loaded_b.portfolio_type == PORTFOLIO_TYPE_BASELINE
    assert loaded_b.status == TRACKING_STATUS_RESOLVED


def test_3_reconstruct_full_tracking_record_without_field_loss(in_memory_repo: ForwardTrackingRepository) -> None:
    """3. Reconstruct a full ForwardTrackedRecord from ORM entities without any field loss."""
    orig_record = _build_sample_record("SOLUSDT_5m_3000000_BUY", is_approved=True)

    in_memory_repo.create_record(orig_record)

    loaded_record = in_memory_repo.get_record("SOLUSDT_5m_3000000_BUY")
    assert loaded_record is not None

    orig_dict = orig_record.to_dict()
    loaded_dict = loaded_record.to_dict()

    assert len(orig_dict) == 62
    assert len(loaded_dict) == 62
    assert orig_dict == loaded_dict


def test_4_duplicate_signal_id_handling(in_memory_repo: ForwardTrackingRepository) -> None:
    """4. Reject duplicate signal_id on SignalEvaluation and create_record."""
    rec1 = _build_sample_record("DUP_SYM_1h_4000000_BUY", is_approved=True)
    in_memory_repo.create_record(rec1)

    # Attempt duplicate create_record
    rec2 = _build_sample_record("DUP_SYM_1h_4000000_BUY", is_approved=False)
    with pytest.raises(DuplicateEntityError) as exc_info:
        in_memory_repo.create_record(rec2)
    assert "already exists" in str(exc_info.value)

    # Attempt duplicate create_evaluation
    eval_m, _, _ = record_to_models(rec2)
    with pytest.raises(DuplicateEntityError):
        in_memory_repo.create_evaluation(eval_m)


def test_5_duplicate_signal_portfolio_handling(in_memory_repo: ForwardTrackingRepository) -> None:
    """5. Enforce unique constraint on (signal_id, portfolio_type) when inserting paper trades."""
    record = _build_sample_record("UNI_SYM_1h_5000000_BUY", is_approved=True)
    eval_m, _, _ = record_to_models(record)
    eval_m.trades = []
    in_memory_repo.create_evaluation(eval_m)

    first_trade = PaperTrade(
        signal_id="UNI_SYM_1h_5000000_BUY",
        portfolio_type=PORTFOLIO_TYPE_FILTERED,
        status=TRACKING_STATUS_PENDING,
    )
    in_memory_repo.create_paper_trade(first_trade)

    duplicate_f = PaperTrade(
        signal_id="UNI_SYM_1h_5000000_BUY",
        portfolio_type=PORTFOLIO_TYPE_FILTERED,
        status=TRACKING_STATUS_ACTIVE,
    )
    with pytest.raises(DuplicateEntityError) as exc_info:
        in_memory_repo.create_paper_trade(duplicate_f)
    assert "already exists" in str(exc_info.value)


def test_6_foreign_key_enforcement(file_repo: ForwardTrackingRepository) -> None:
    """6. Enforce foreign-key constraint on PaperTrade referencing non-existent parent."""
    orphan_trade = PaperTrade(
        signal_id="NON_EXISTENT_SIGNAL_1h_6000000_BUY",
        portfolio_type=PORTFOLIO_TYPE_BASELINE,
        status=TRACKING_STATUS_ACTIVE,
    )
    with pytest.raises(EntityNotFoundError) as exc_info:
        file_repo.create_paper_trade(orphan_trade)
    assert "does not exist" in str(exc_info.value)


def test_7_transaction_rollback_after_mid_operation_failure(file_repo: ForwardTrackingRepository) -> None:
    """7. Transaction rollback after deliberate mid-operation failure preserves clean state."""
    rec = _build_sample_record("ROLLBACK_SYM_1h_7000000_BUY", is_approved=True)

    with pytest.raises(RuntimeError):
        with file_repo.transaction() as session:
            eval_m, f_trade, _ = record_to_models(rec)
            session.add(eval_m)
            session.add(f_trade)
            session.flush()
            # Deliberate failure before exit
            raise RuntimeError("Deliberate mid-transaction failure")

    # Verify no partial rows leaked
    assert file_repo.get_evaluation("ROLLBACK_SYM_1h_7000000_BUY") is None
    assert file_repo.get_paper_trade("ROLLBACK_SYM_1h_7000000_BUY", PORTFOLIO_TYPE_FILTERED) is None


def test_8_empty_string_baseline_outcome_preservation(in_memory_repo: ForwardTrackingRepository) -> None:
    """8. Ensure empty-string baseline_outcome="" is strictly preserved for ACTIVE and PENDING_FILL records."""
    # Active baseline record
    rec_active = _build_sample_record("ACTIVE_BL_5m_8000000_BUY", is_approved=False)
    rec_active.baseline_status = TRACKING_STATUS_ACTIVE
    rec_active.baseline_outcome = ""
    rec_active.baseline_fill_price = 2520.5
    rec_active.baseline_fill_time_ms = 1791900000000

    in_memory_repo.create_record(rec_active)
    loaded_active = in_memory_repo.get_record("ACTIVE_BL_5m_8000000_BUY")
    assert loaded_active is not None
    assert loaded_active.baseline_status == TRACKING_STATUS_ACTIVE
    assert loaded_active.baseline_outcome == ""
    assert loaded_active.baseline_fill_price == 2520.5

    # Pending baseline record
    rec_pending = _build_sample_record("PENDING_BL_5m_8000001_BUY", is_approved=False)
    rec_pending.baseline_status = TRACKING_STATUS_PENDING
    rec_pending.baseline_outcome = ""
    rec_pending.baseline_fill_price = None

    in_memory_repo.create_record(rec_pending)
    loaded_pending = in_memory_repo.get_record("PENDING_BL_5m_8000001_BUY")
    assert loaded_pending is not None
    assert loaded_pending.baseline_status == TRACKING_STATUS_PENDING
    assert loaded_pending.baseline_outcome == ""
    assert loaded_pending.baseline_fill_price is None


def test_9_preservation_of_null_fill_prices_timestamps_accounting(in_memory_repo: ForwardTrackingRepository) -> None:
    """9. Preserve null fill prices, timestamps, and accounting metrics without default substitution."""
    rec = _build_sample_record("NULL_FIELDS_1h_9000000_BUY", is_approved=False)
    rec.fill_price = None
    rec.fill_time_ms = None
    rec.exit_price = None
    rec.exit_time_ms = None
    rec.gross_pnl = None
    rec.fees_paid = None
    rec.slippage_cost = None
    rec.net_pnl = None
    rec.r_multiple = None
    rec.mfe_pct = None
    rec.mae_pct = None
    rec.bars_observed = 0

    in_memory_repo.create_record(rec)
    loaded = in_memory_repo.get_record("NULL_FIELDS_1h_9000000_BUY")
    assert loaded is not None
    assert loaded.fill_price is None
    assert loaded.fill_time_ms is None
    assert loaded.exit_price is None
    assert loaded.exit_time_ms is None
    assert loaded.gross_pnl is None
    assert loaded.fees_paid is None
    assert loaded.slippage_cost is None
    assert loaded.net_pnl is None
    assert loaded.r_multiple is None
    assert loaded.mfe_pct is None
    assert loaded.mae_pct is None
    assert loaded.bars_observed == 0


def test_10_preservation_of_terminal_outcomes_sl_tp1(in_memory_repo: ForwardTrackingRepository) -> None:
    """10. Preserve resolved terminal outcomes such as SL_HIT and TP1_HIT."""
    rec_sl = _build_sample_record("SL_SYM_1h_10000000_BUY", is_approved=True)
    rec_sl.status = TRACKING_STATUS_RESOLVED
    rec_sl.outcome = TRACKING_OUTCOME_SL
    rec_sl.exit_price = 64180.0
    rec_sl.baseline_status = TRACKING_STATUS_RESOLVED
    rec_sl.baseline_outcome = TRACKING_OUTCOME_SL

    rec_tp = _build_sample_record("TP_SYM_1h_10000001_BUY", is_approved=True)
    rec_tp.status = TRACKING_STATUS_RESOLVED
    rec_tp.outcome = TRACKING_OUTCOME_TP1
    rec_tp.exit_price = 66250.0
    rec_tp.baseline_status = TRACKING_STATUS_RESOLVED
    rec_tp.baseline_outcome = TRACKING_OUTCOME_TP1

    in_memory_repo.create_record(rec_sl)
    in_memory_repo.create_record(rec_tp)

    loaded_sl = in_memory_repo.get_record("SL_SYM_1h_10000000_BUY")
    loaded_tp = in_memory_repo.get_record("TP_SYM_1h_10000001_BUY")

    assert loaded_sl is not None and loaded_sl.outcome == TRACKING_OUTCOME_SL
    assert loaded_sl.baseline_outcome == TRACKING_OUTCOME_SL
    assert loaded_tp is not None and loaded_tp.outcome == TRACKING_OUTCOME_TP1
    assert loaded_tp.baseline_outcome == TRACKING_OUTCOME_TP1


def test_11_deterministic_ordering_and_bounded_pagination(in_memory_repo: ForwardTrackingRepository) -> None:
    """11. Verify deterministic ordering by candle_close_time DESC, signal_id ASC, and pagination."""
    # Insert 5 records with varied close times
    for i in range(5):
        r = _build_sample_record(f"ORDER_SYM_{i:02d}_1h_{1000 + i}_BUY", is_approved=True)
        r.candle_close_time = 1791899000000 + (i * 1000)
        in_memory_repo.create_record(r)

    # Page 1: limit 2
    page1 = in_memory_repo.list_records(offset=0, limit=2)
    assert len(page1) == 2
    assert page1[0].candle_close_time == 1791899000000 + 4000  # Newest first
    assert page1[1].candle_close_time == 1791899000000 + 3000

    # Page 2: offset 2, limit 2
    page2 = in_memory_repo.list_records(offset=2, limit=2)
    assert len(page2) == 2
    assert page2[0].candle_close_time == 1791899000000 + 2000
    assert page2[1].candle_close_time == 1791899000000 + 1000

    # Page 3: offset 4, limit 2
    page3 = in_memory_repo.list_records(offset=4, limit=2)
    assert len(page3) == 1
    assert page3[0].candle_close_time == 1791899000000


def test_12_simulation_settings_retrieval_and_explicit_updates(in_memory_repo: ForwardTrackingRepository) -> None:
    """12. Simulation settings retrieval and explicit transactional updates."""
    # Initially None
    assert in_memory_repo.get_simulation_settings() is None

    # Create initial settings
    init_cfg = {
        "initial_capital": 15000.0,
        "fee_rate": 0.0006,
        "slippage_rate": 0.0004,
        "trade_notional_usd": 1500.0,
        "max_expiry_bars": 75,
    }
    created = in_memory_repo.update_simulation_settings(init_cfg)
    assert created.initial_capital == 15000.0
    assert created.fee_rate == 0.0006
    assert created.updated_at_utc != ""

    # Explicit update
    updated = in_memory_repo.update_simulation_settings({"trade_notional_usd": 2000.0, "fee_rate": 0.0008})
    assert updated.trade_notional_usd == 2000.0
    assert updated.fee_rate == 0.0008
    assert updated.initial_capital == 15000.0

    # Verify retrieval
    loaded = in_memory_repo.get_simulation_settings()
    assert loaded is not None
    assert loaded.trade_notional_usd == 2000.0


def test_13_separation_of_baseline_and_filtered_portfolio_queries(in_memory_repo: ForwardTrackingRepository) -> None:
    """13. Ensure queries cleanly separate BASELINE and FILTERED portfolio trades."""
    rec = _build_sample_record("SEP_SYM_1h_13000000_BUY", is_approved=False)
    in_memory_repo.create_record(rec)

    filtered_trades = in_memory_repo.list_paper_trades(portfolio_type=PORTFOLIO_TYPE_FILTERED)
    baseline_trades = in_memory_repo.list_paper_trades(portfolio_type=PORTFOLIO_TYPE_BASELINE)

    assert len(filtered_trades) == 1
    assert filtered_trades[0].portfolio_type == PORTFOLIO_TYPE_FILTERED
    assert filtered_trades[0].status == TRACKING_STATUS_REJECTED

    assert len(baseline_trades) == 1
    assert baseline_trades[0].portfolio_type == PORTFOLIO_TYPE_BASELINE
    assert baseline_trades[0].status == TRACKING_STATUS_RESOLVED


def test_14_behavior_when_requested_record_does_not_exist(in_memory_repo: ForwardTrackingRepository) -> None:
    """14. Retrieve returns None when entity does not exist; updates raise EntityNotFoundError."""
    assert in_memory_repo.get_evaluation("GHOST_SIGNAL") is None
    assert in_memory_repo.get_paper_trade("GHOST_SIGNAL", PORTFOLIO_TYPE_FILTERED) is None
    assert in_memory_repo.get_record("GHOST_SIGNAL") is None

    with pytest.raises(EntityNotFoundError):
        in_memory_repo.update_paper_trade("GHOST_SIGNAL", PORTFOLIO_TYPE_FILTERED, {"status": "ACTIVE"})

    rec_ghost = _build_sample_record("GHOST_SIGNAL", is_approved=True)
    with pytest.raises(EntityNotFoundError):
        in_memory_repo.update_record(rec_ghost)


def test_15_connection_and_session_cleanup_after_exceptions(file_repo: ForwardTrackingRepository) -> None:
    """15. Connection and session cleanup after exceptions does not leave locked or corrupted engine."""
    # Trigger an exception during an operation
    bad_trade = PaperTrade(
        signal_id="NON_EXISTENT_ID",
        portfolio_type=PORTFOLIO_TYPE_FILTERED,
        status="ACTIVE",
    )
    with pytest.raises(EntityNotFoundError):
        file_repo.create_paper_trade(bad_trade)

    # Immediately perform a valid operation to verify session and engine are fully operational
    valid_rec = _build_sample_record("RECOVERY_SYM_1h_15000000_BUY", is_approved=True)
    file_repo.create_record(valid_rec)

    loaded = file_repo.get_record("RECOVERY_SYM_1h_15000000_BUY")
    assert loaded is not None
    assert loaded.symbol == "RECOVERY"

    # Confirm foreign keys PRAGMA remains clean
    assert len(file_repo.check_foreign_keys()) == 0


def test_16_cannot_turn_rejected_filtered_trade_into_executed(in_memory_repo: ForwardTrackingRepository) -> None:
    """16. Enforce that FILTERED trades for rejected candidates cannot be activated or filled."""
    rec = _build_sample_record("REJ_GUARD_1h_16000000_BUY", is_approved=False)
    in_memory_repo.create_record(rec)

    # Attempting to activate filtered trade must fail
    with pytest.raises(IntegrityViolationError) as exc_info:
        in_memory_repo.update_paper_trade(
            "REJ_GUARD_1h_16000000_BUY",
            PORTFOLIO_TYPE_FILTERED,
            {"status": TRACKING_STATUS_ACTIVE, "fill_price": 65000.0},
        )
    assert "Cannot activate or fill FILTERED trade" in str(exc_info.value)


def test_17_update_record_atomically(in_memory_repo: ForwardTrackingRepository) -> None:
    """17. Atomically update a ForwardTrackedRecord including evaluation and child trades."""
    rec = _build_sample_record("ATOMIC_UPDATE_1h_17000000_BUY", is_approved=True)
    in_memory_repo.create_record(rec)

    # Modify domain record (e.g. trade resolves)
    rec.status = TRACKING_STATUS_RESOLVED
    rec.outcome = TRACKING_OUTCOME_TP1
    rec.exit_price = 66200.0
    rec.exit_time_ms = 1791905000000
    rec.net_pnl = 18.25
    rec.bars_observed = 12
    rec.baseline_status = TRACKING_STATUS_RESOLVED
    rec.baseline_outcome = TRACKING_OUTCOME_TP1
    rec.baseline_exit_price = 66200.0
    rec.baseline_net_pnl = 18.25

    updated = in_memory_repo.update_record(rec)
    assert updated.status == TRACKING_STATUS_RESOLVED
    assert updated.net_pnl == 18.25
    assert updated.baseline_net_pnl == 18.25

    loaded = in_memory_repo.get_record("ATOMIC_UPDATE_1h_17000000_BUY")
    assert loaded is not None
    assert loaded.status == TRACKING_STATUS_RESOLVED
    assert loaded.net_pnl == 18.25
    assert loaded.bars_observed == 12
