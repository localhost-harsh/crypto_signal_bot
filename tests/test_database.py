"""Isolated Unit Tests for SQLite Database Foundation and SQLAlchemy 2.0 ORM Models.

Validates:
1. Database initialization and idempotent repeat initialization.
2. ORM model creation, persistence, and 58-field bidirectional mapping.
3. Stable signal ID primary key constraint enforcement.
4. Coexistence of one BASELINE and one FILTERED row for the same signal.
5. Unique constraint enforcement for duplicate (signal_id, portfolio_type) combinations.
6. SQLite foreign key enforcement on PaperTrade.signal_id.
7. Transactional session_scope commit, rollback, and close behaviors.
8. Multi-threaded access using separate short-lived sessions per thread.
9. SQLite PRAGMAs (WAL mode, busy timeout, foreign keys) on file and in-memory engines.
10. Preservation of rejected-candidate counterfactual semantics.
11. Persistence across engine close and reopen cycles.
12. Error handling and check constraint enforcement.
"""

from __future__ import annotations

import concurrent.futures
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
import pytest
from sqlalchemy import inspect, select
from sqlalchemy.exc import IntegrityError

from src.database import (
    Base,
    create_db_engine,
    create_session_factory,
    init_db,
    session_scope,
    verify_connection_pragmas,
)
from src.database_models import (
    PORTFOLIO_TYPE_BASELINE,
    PORTFOLIO_TYPE_FILTERED,
    PaperTrade,
    SchemaMigration,
    SignalEvaluation,
    SimulationSettings,
    models_to_dict,
    models_to_record,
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


def _build_sample_record(
    signal_id: str = "BTCUSDT_1h_1791899000000_BUY",
    is_approved: bool = True,
    symbol: str | None = None,
    timeframe: str | None = None,
) -> ForwardTrackedRecord:
    """Construct a fully populated ForwardTrackedRecord for testing."""
    parts = signal_id.split("_")
    sym = symbol or (parts[0] if len(parts) >= 1 else "BTCUSDT")
    tf = timeframe or (parts[1] if len(parts) >= 2 else "1h")
    return ForwardTrackedRecord(
        signal_id=signal_id,
        symbol=sym,
        timeframe=tf,
        direction="BUY",
        candle_close_time=1791899000000,
        baseline_signal="BUY",
        baseline_rationale="Trend momentum breakout above 20 EMA",
        is_approved=is_approved,
        evidence_score=82.5 if is_approved else 45.0,
        approval_reason="High MTF alignment and strong volume expansion" if is_approved else "",
        rejection_reasons=[] if is_approved else ["BTC_CONTEXT_CONFLICT", "DEFICIENT_VOLUME"],
        conflicting_factors=[] if is_approved else ["market_context", "volume"],
        technical_summary="Daily and 4h aligned bullish",
        volume_summary="RVOL 2.45 breakout confirmation",
        market_context_summary="BTC macro uptrend positive",
        news_summary="Neutral macroeconomic news backdrop",
        entry_reference=65000.0,
        stop_loss=64200.0,
        take_profit_1=66200.0,
        take_profit_2=67000.0,
        take_profit_3=68000.0,
        risk_distance=800.0,
        status=TRACKING_STATUS_RESOLVED if is_approved else TRACKING_STATUS_REJECTED,
        fill_price=65032.5 if is_approved else None,
        fill_time_ms=1791899060000 if is_approved else None,
        exit_price=66167.0 if is_approved else None,
        exit_time_ms=1791902660000 if is_approved else None,
        outcome=TRACKING_OUTCOME_TP1 if is_approved else TRACKING_OUTCOME_REJECTED,
        gross_pnl=17.45 if is_approved else None,
        fees_paid=1.31 if is_approved else None,
        slippage_cost=0.65 if is_approved else None,
        net_pnl=15.49 if is_approved else None,
        r_multiple=1.42 if is_approved else None,
        mfe_pct=2.15 if is_approved else None,
        mae_pct=0.35 if is_approved else None,
        bars_observed=6 if is_approved else 0,
        created_at_utc="2026-10-13T12:00:00.000000+00:00",
        updated_at_utc="2026-10-13T13:00:00.000000+00:00",
        final_decision="APPROVED" if is_approved else "REJECTED",
        mtf_component="ALIGNED",
        volume_component="VOLUME_EXPANSION" if is_approved else "DEFICIENT",
        volume_rvol=2.45 if is_approved else 0.65,
        btc_context_component="SUPPORTIVE" if is_approved else "CONFLICTING",
        news_component="NEUTRAL",
        missing_data_status={"mtf": False, "volume": False, "news": False},
        execution_assumptions={"fee_rate": 0.001, "slippage_rate": 0.0005},
        baseline_status=TRACKING_STATUS_RESOLVED,
        baseline_outcome=TRACKING_OUTCOME_TP1 if is_approved else TRACKING_OUTCOME_SL,
        baseline_fill_price=65032.5,
        baseline_fill_time_ms=1791899060000,
        baseline_exit_price=66167.0 if is_approved else 64167.8,
        baseline_exit_time_ms=1791902660000,
        baseline_gross_pnl=17.45 if is_approved else -12.80,
        baseline_fees_paid=1.31,
        baseline_slippage_cost=0.65,
        baseline_net_pnl=15.49 if is_approved else -14.76,
        baseline_r_multiple=1.42 if is_approved else -1.02,
        baseline_mfe_pct=2.15 if is_approved else 0.45,
        baseline_mae_pct=0.35 if is_approved else 1.25,
        baseline_bars_observed=6 if is_approved else 4,
    )


# ==============================================================================
# Tests
# ==============================================================================

def test_1_db_initialization_and_repeat_initialization(tmp_path: Path) -> None:
    """1. Test database schema creation and repeat idempotent execution."""
    db_file = tmp_path / "test_init.db"
    engine = init_db(db_file)

    inspector = inspect(engine)
    table_names = set(inspector.get_table_names())
    expected_tables = {"signal_evaluations", "paper_trades", "simulation_settings", "schema_migrations"}
    assert expected_tables.issubset(table_names)

    # Insert a migration row
    with session_scope(engine) as session:
        session.add(SchemaMigration(version=1, migration_name="m1_init", applied_at_utc=datetime.now(timezone.utc).isoformat()))

    # Repeat init_db should be completely safe and not drop existing data
    init_db(engine)

    with session_scope(engine) as session:
        mig = session.scalar(select(SchemaMigration).where(SchemaMigration.version == 1))
        assert mig is not None
        assert mig.migration_name == "m1_init"


def test_2_orm_model_creation_and_field_mapping(tmp_path: Path) -> None:
    """2. Test complete 58-field bidirectional mapping between domain record and ORM models."""
    db_file = tmp_path / "test_mapping.db"
    engine = init_db(db_file)

    original_rec = _build_sample_record("ETHUSDT_5m_1791899399999_BUY", is_approved=True)
    eval_model, f_trade, b_trade = record_to_models(original_rec)

    with session_scope(engine) as session:
        session.add(eval_model)

    with session_scope(engine) as session:
        loaded_eval = session.scalar(
            select(SignalEvaluation).where(SignalEvaluation.signal_id == "ETHUSDT_5m_1791899399999_BUY")
        )
        assert loaded_eval is not None
        assert len(loaded_eval.trades) == 2

        # Reconstruct domain record
        reconstructed = models_to_record(loaded_eval)
        orig_dict = original_rec.to_dict()
        recon_dict = reconstructed.to_dict()

        # All 58 attributes must match exactly
        assert orig_dict == recon_dict
        assert reconstructed.symbol == "ETHUSDT"
        assert reconstructed.evidence_score == 82.5
        assert reconstructed.net_pnl == 15.49
        assert reconstructed.baseline_net_pnl == 15.49


def test_3_stable_signal_id_primary_key_behavior(tmp_path: Path) -> None:
    """3. Test primary key constraint on SignalEvaluation.signal_id prevents duplicate keys."""
    db_file = tmp_path / "test_pk.db"
    engine = init_db(db_file)

    rec1 = _build_sample_record("SOLUSDT_15m_1000000_BUY", is_approved=True)
    rec2 = _build_sample_record("SOLUSDT_15m_1000000_BUY", is_approved=False)

    model1, _, _ = record_to_models(rec1)
    model2, _, _ = record_to_models(rec2)

    with session_scope(engine) as session:
        session.add(model1)

    with pytest.raises(IntegrityError):
        with session_scope(engine) as session:
            session.add(model2)


def test_4_one_baseline_and_one_filtered_row_for_same_signal(tmp_path: Path) -> None:
    """4. Test that exactly one BASELINE and one FILTERED row coexist cleanly for a single signal."""
    db_file = tmp_path / "test_dual_portfolio.db"
    engine = init_db(db_file)

    rec = _build_sample_record("ADAUSDT_4h_2000000_BUY", is_approved=True)
    eval_m, f_m, b_m = record_to_models(rec)

    with session_scope(engine) as session:
        session.add(eval_m)

    with session_scope(engine) as session:
        trades = session.scalars(
            select(PaperTrade).where(PaperTrade.signal_id == "ADAUSDT_4h_2000000_BUY")
        ).all()
        assert len(trades) == 2
        types = {t.portfolio_type for t in trades}
        assert types == {PORTFOLIO_TYPE_FILTERED, PORTFOLIO_TYPE_BASELINE}


def test_5_uniqueness_enforcement_for_duplicate_portfolio_type(tmp_path: Path) -> None:
    """5. Test UNIQUE(signal_id, portfolio_type) constraint prevents two rows of the same portfolio type."""
    db_file = tmp_path / "test_unique_portfolio.db"
    engine = init_db(db_file)

    eval_m = SignalEvaluation(
        signal_id="AVAXUSDT_1h_3000000_BUY",
        symbol="AVAXUSDT",
        timeframe="1h",
        direction="BUY",
        candle_close_time=3000000,
        created_at_utc=datetime.now(timezone.utc).isoformat(),
        updated_at_utc=datetime.now(timezone.utc).isoformat(),
        baseline_signal="BUY",
        baseline_rationale="",
        is_approved=True,
        final_decision="APPROVED",
        evidence_score=75.0,
        approval_reason="",
        rejection_reasons=[],
        conflicting_factors=[],
        technical_summary="",
        volume_summary="",
        market_context_summary="",
        news_summary="",
        mtf_component="ALIGNED",
        volume_component="BREAKOUT_SUPPORTED",
        btc_context_component="SUPPORTIVE",
        news_component="NEUTRAL",
        missing_data_status={},
        execution_assumptions={},
    )

    t1 = PaperTrade(
        signal_id="AVAXUSDT_1h_3000000_BUY",
        portfolio_type=PORTFOLIO_TYPE_FILTERED,
        status=TRACKING_STATUS_PENDING,
    )
    t2 = PaperTrade(
        signal_id="AVAXUSDT_1h_3000000_BUY",
        portfolio_type=PORTFOLIO_TYPE_FILTERED,  # Duplicate portfolio type for same signal_id
        status=TRACKING_STATUS_ACTIVE,
    )

    with session_scope(engine) as session:
        session.add(eval_m)
        session.add(t1)

    with pytest.raises(IntegrityError):
        with session_scope(engine) as session:
            session.add(t2)


def test_6_foreign_key_enforcement(tmp_path: Path) -> None:
    """6. Test foreign-key enforcement prevents orphaned PaperTrade rows referencing missing SignalEvaluation."""
    db_file = tmp_path / "test_fk.db"
    engine = init_db(db_file)

    orphan_trade = PaperTrade(
        signal_id="NON_EXISTENT_SIGNAL_ID",
        portfolio_type=PORTFOLIO_TYPE_FILTERED,
        status=TRACKING_STATUS_PENDING,
    )

    with pytest.raises(IntegrityError):
        with session_scope(engine) as session:
            session.add(orphan_trade)


def test_7_session_commit_rollback_and_close_behavior(tmp_path: Path) -> None:
    """7. Test transaction commit, rollback on error, and automatic session closure."""
    db_file = tmp_path / "test_tx.db"
    engine = init_db(db_file)

    # Successful commit
    with session_scope(engine) as session:
        session.add(SimulationSettings(initial_capital=50000.0, updated_at_utc=datetime.now(timezone.utc).isoformat()))

    with session_scope(engine) as session:
        settings = session.scalar(select(SimulationSettings))
        assert settings is not None
        assert settings.initial_capital == 50000.0

    # Rollback on exception
    with pytest.raises(ValueError, match="Simulated failure"):
        with session_scope(engine) as session:
            session.add(SimulationSettings(initial_capital=99999.0, updated_at_utc=datetime.now(timezone.utc).isoformat()))
            raise ValueError("Simulated failure")

    with session_scope(engine) as session:
        settings_count = len(session.scalars(select(SimulationSettings)).all())
        assert settings_count == 1  # 99999.0 was not committed


def test_8_separate_sessions_from_different_threads(tmp_path: Path) -> None:
    """8. Test safe multi-threaded concurrency using separate short-lived sessions per thread."""
    db_file = tmp_path / "test_concurrency.db"
    engine = init_db(db_file)

    def _worker(thread_id: int) -> str:
        sig_id = f"THREAD_SYM_{thread_id}_5m_1000000_BUY"
        rec = _build_sample_record(sig_id, is_approved=True)
        eval_m, _, _ = record_to_models(rec)
        with session_scope(engine) as session:
            session.add(eval_m)
        return sig_id

    # Execute 10 concurrent worker threads
    with concurrent.futures.ThreadPoolExecutor(max_workers=5) as executor:
        futures = [executor.submit(_worker, i) for i in range(10)]
        results = [f.result() for f in futures]

    assert len(results) == 10

    with session_scope(engine) as session:
        total_evals = len(session.scalars(select(SignalEvaluation)).all())
        total_trades = len(session.scalars(select(PaperTrade)).all())
        assert total_evals == 10
        assert total_trades == 20  # 10 * 2 (filtered + baseline)


def test_9_wal_and_busy_timeout_configuration(tmp_path: Path) -> None:
    """9. Test PRAGMA foreign_keys, busy_timeout, and WAL mode configuration."""
    # File-backed database
    file_db = tmp_path / "test_wal.db"
    engine_file = init_db(file_db)
    pragmas_file = verify_connection_pragmas(engine_file)
    assert pragmas_file["foreign_keys"] is True
    assert pragmas_file["busy_timeout"] == 5000
    assert pragmas_file["journal_mode"] == "WAL"

    # In-memory database
    engine_mem = init_db("sqlite:///:memory:")
    pragmas_mem = verify_connection_pragmas(engine_mem)
    assert pragmas_mem["foreign_keys"] is True
    assert pragmas_mem["busy_timeout"] == 5000
    assert pragmas_mem["journal_mode"] == "MEMORY"


def test_10_rejected_candidate_counterfactual_semantics(tmp_path: Path) -> None:
    """10. Verify that a rejected candidate preserves rejection in FILTERED while tracking BASELINE counterfactual."""
    db_file = tmp_path / "test_rejected_semantics.db"
    engine = init_db(db_file)

    rejected_rec = _build_sample_record("LINKUSDT_1h_4000000_BUY", is_approved=False)
    eval_m, f_m, b_m = record_to_models(rejected_rec)

    with session_scope(engine) as session:
        session.add(eval_m)

    with session_scope(engine) as session:
        filtered = session.scalar(
            select(PaperTrade).where(
                PaperTrade.signal_id == "LINKUSDT_1h_4000000_BUY",
                PaperTrade.portfolio_type == PORTFOLIO_TYPE_FILTERED,
            )
        )
        baseline = session.scalar(
            select(PaperTrade).where(
                PaperTrade.signal_id == "LINKUSDT_1h_4000000_BUY",
                PaperTrade.portfolio_type == PORTFOLIO_TYPE_BASELINE,
            )
        )
        assert filtered is not None
        assert baseline is not None

        # Filtered portfolio must strictly reflect rejection and zero execution
        assert filtered.status == TRACKING_STATUS_REJECTED
        assert filtered.outcome == TRACKING_OUTCOME_REJECTED
        assert filtered.fill_price is None
        assert filtered.net_pnl is None

        # Baseline portfolio must reflect counterfactual trade progression
        assert baseline.status == TRACKING_STATUS_RESOLVED
        assert baseline.outcome == TRACKING_OUTCOME_SL
        assert baseline.fill_price == 65032.5
        assert baseline.net_pnl == -14.76


def test_11_persistence_after_closing_and_reopening(tmp_path: Path) -> None:
    """11. Test that data persists completely when database engine is closed and reopened."""
    db_file = tmp_path / "test_reopen.db"

    # First session: write data
    engine1 = init_db(db_file)
    rec = _build_sample_record("DOGEUSDT_1h_5000000_BUY", is_approved=True)
    eval_m, _, _ = record_to_models(rec)
    with session_scope(engine1) as session:
        session.add(eval_m)
    engine1.dispose()

    # Reopen database with new engine
    engine2 = create_db_engine(db_file)
    with session_scope(engine2) as session:
        loaded = session.scalar(
            select(SignalEvaluation).where(SignalEvaluation.signal_id == "DOGEUSDT_1h_5000000_BUY")
        )
        assert loaded is not None
        assert loaded.symbol == "DOGEUSDT"
        assert len(loaded.trades) == 2
    engine2.dispose()


def test_12_error_handling_and_check_constraint_enforcement(tmp_path: Path) -> None:
    """12. Test database check constraints and invalid operation handling."""
    db_file = tmp_path / "test_constraints.db"
    engine = init_db(db_file)

    rec = _build_sample_record("XRPUSDT_1h_6000000_BUY", is_approved=True)
    eval_m, _, _ = record_to_models(rec)

    with session_scope(engine) as session:
        session.add(eval_m)

    # Attempt to insert an invalid portfolio_type that violates CHECK constraint
    invalid_trade = PaperTrade(
        signal_id="XRPUSDT_1h_6000000_BUY",
        portfolio_type="INVALID_TYPE",
        status=TRACKING_STATUS_PENDING,
    )

    with pytest.raises(IntegrityError):
        with session_scope(engine) as session:
            session.add(invalid_trade)


def test_13_baseline_outcome_empty_string_preservation(tmp_path: Path) -> None:
    """13. Test that active and pending baseline trades preserve empty-string outcome without coercion."""
    db_file = tmp_path / "test_baseline_active.db"
    engine = init_db(db_file)

    # 1. Rejected signal with baseline ACTIVE and baseline_outcome=""
    rec_active = _build_sample_record("ETHUSDT_5m_1000000_BUY", is_approved=False)
    rec_active.baseline_status = TRACKING_STATUS_ACTIVE
    rec_active.baseline_outcome = ""
    rec_active.baseline_fill_price = 2520.0
    rec_active.baseline_fill_time_ms = 1791900000000

    eval_active, f_trade_active, b_trade_active = record_to_models(rec_active)

    # Assert ORM models directly
    assert f_trade_active.status == TRACKING_STATUS_REJECTED
    assert f_trade_active.outcome == TRACKING_OUTCOME_REJECTED
    assert f_trade_active.fill_price is None
    assert b_trade_active.status == TRACKING_STATUS_ACTIVE
    assert b_trade_active.outcome == ""
    assert b_trade_active.fill_price == 2520.0

    # 2. Rejected signal with baseline PENDING_FILL and baseline_outcome=""
    rec_pending = _build_sample_record("ETHUSDT_5m_2000000_BUY", is_approved=False)
    rec_pending.baseline_status = TRACKING_STATUS_PENDING
    rec_pending.baseline_outcome = ""
    rec_pending.baseline_fill_price = None

    eval_pending, f_trade_pending, b_trade_pending = record_to_models(rec_pending)
    assert f_trade_pending.status == TRACKING_STATUS_REJECTED
    assert f_trade_pending.outcome == TRACKING_OUTCOME_REJECTED
    assert b_trade_pending.status == TRACKING_STATUS_PENDING
    assert b_trade_pending.outcome == ""
    assert b_trade_pending.fill_price is None

    # 3. Persist and round-trip from SQLite
    with session_scope(engine) as session:
        session.add(eval_active)
        session.add(eval_pending)

    with session_scope(engine) as session:
        loaded_active = session.scalar(
            select(SignalEvaluation).where(SignalEvaluation.signal_id == "ETHUSDT_5m_1000000_BUY")
        )
        loaded_pending = session.scalar(
            select(SignalEvaluation).where(SignalEvaluation.signal_id == "ETHUSDT_5m_2000000_BUY")
        )

        recon_active = models_to_record(loaded_active)
        assert recon_active.status == TRACKING_STATUS_REJECTED
        assert recon_active.outcome == TRACKING_OUTCOME_REJECTED
        assert recon_active.baseline_status == TRACKING_STATUS_ACTIVE
        assert recon_active.baseline_outcome == ""
        assert recon_active.baseline_fill_price == 2520.0
        # Assert not converted to None or REJECTED_BY_POLICY
        assert recon_active.baseline_outcome is not None
        assert recon_active.baseline_outcome != TRACKING_OUTCOME_REJECTED

        recon_pending = models_to_record(loaded_pending)
        assert recon_pending.status == TRACKING_STATUS_REJECTED
        assert recon_pending.outcome == TRACKING_OUTCOME_REJECTED
        assert recon_pending.baseline_status == TRACKING_STATUS_PENDING
        assert recon_pending.baseline_outcome == ""
        assert recon_pending.baseline_outcome is not None
        assert recon_pending.baseline_outcome != TRACKING_OUTCOME_REJECTED

    engine.dispose()


def test_14_legacy_record_fallback_behavior(tmp_path: Path) -> None:
    """14. Test fallback compatibility for genuinely legacy records lacking baseline fields."""
    # Legacy approved record: no baseline fields
    rec_legacy_app = _build_sample_record("BTCUSDT_1h_7000000_BUY", is_approved=True)
    rec_legacy_app.baseline_status = ""
    rec_legacy_app.baseline_outcome = ""
    rec_legacy_app.baseline_fill_price = None

    eval_app, f_app, b_app = record_to_models(rec_legacy_app)
    # Legacy approved inherits filtered status and outcome
    assert b_app.status == rec_legacy_app.status
    assert b_app.outcome == rec_legacy_app.outcome

    # Legacy rejected record: no baseline fields
    rec_legacy_rej = _build_sample_record("BTCUSDT_1h_8000000_BUY", is_approved=False)
    rec_legacy_rej.baseline_status = ""
    rec_legacy_rej.baseline_outcome = ""
    rec_legacy_rej.baseline_fill_price = None

    eval_rej, f_rej, b_rej = record_to_models(rec_legacy_rej)
    # Legacy rejected falls back to REJECTED / REJECTED_BY_POLICY
    assert b_rej.status == TRACKING_STATUS_REJECTED
    assert b_rej.outcome == TRACKING_OUTCOME_REJECTED

    # Baseline resolved terminal outcome (e.g. SL_HIT) remains unchanged
    rec_resolved = _build_sample_record("BTCUSDT_1h_9000000_BUY", is_approved=False)
    rec_resolved.baseline_status = TRACKING_STATUS_RESOLVED
    rec_resolved.baseline_outcome = TRACKING_OUTCOME_SL

    _, _, b_res = record_to_models(rec_resolved)
    assert b_res.status == TRACKING_STATUS_RESOLVED
    assert b_res.outcome == TRACKING_OUTCOME_SL
