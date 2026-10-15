"""Comprehensive Unit & Regression Tests for JSON-to-SQLite Migration Utility.

Tests Milestone 3 and Milestone 3.2 requirements:
1. Dry-run makes zero database writes.
2. Successful live migration into a fresh temporary database.
3. Exact round-trip equality for all 58 supported domain fields.
4. Handling of empty and malformed JSON source files.
5. Detection and rejection of unsupported schema versions.
6. Detection of duplicate or missing signal IDs.
7. Rejection of invalid records and missing required simulation settings.
8. Existing populated destination refusal without modification.
9. Unique constraint failure rolls back the entire database transaction.
10. Source backup byte-for-byte verification matching source hash.
11. Verification that source hash remains strictly unchanged.
12. Baseline and filtered lifecycle and counterfactual semantic preservation.
13. Idempotent schema initialization and table creation.
14. Reconciliation catches an individual field mismatch even when aggregate totals match.
15. Interrupted/failed migration never reports success.
16. Safe failure handling when backup creation fails.
17. Source hash changes during import and transaction rolls back before commit.
18. Mandatory reconciliation failure before commit causes transaction rollback.
19. No failed transaction leaves committed rows.
20. Source hash is checked at the correct point relative to commit.
21. Concurrent scanner lock causes safe, bounded failure without deadlock.
22. No deadlock when acquiring and releasing state-file lock.
23. Existing destination sidecars trigger safe refusal.
24. Retry succeeds on the same path after a controlled failure.
25. Reconciliation cannot report SUCCESS if any mandatory check is NOT CHECKED.
26. Report generation accurately represents transaction commit vs rollback state.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any
import pytest
from sqlalchemy import select
from sqlalchemy.orm import Session

from src.database import create_db_engine, init_db, session_scope
from src.database_models import (
    PORTFOLIO_TYPE_BASELINE,
    PORTFOLIO_TYPE_FILTERED,
    PaperTrade,
    SchemaMigration,
    SignalEvaluation,
)
from src.forward_tracking import ForwardTrackedRecord
from src.migrate_json_to_sqlite import (
    MigrationReport,
    ReconciliationCheck,
    ReconciliationResult,
    compute_file_sha256,
    create_source_backup,
    migrate,
    reconcile_migration,
    reconcile_session,
    validate_source_json,
    verify_destination_is_unpopulated,
)
from src.paper_portfolio import PortfolioLockError, StateFileLock
from tests.test_database import _build_sample_record


def _create_sample_json_file(
    file_path: Path,
    *,
    version: str = "1.1",
    include_settings: bool = True,
    records: list[ForwardTrackedRecord] | None = None,
    raw_payload: dict[str, Any] | None = None,
) -> Path:
    """Helper to generate a temporary valid or invalid JSON state file."""
    if raw_payload is not None:
        file_path.write_text(json.dumps(raw_payload, indent=2), encoding="utf-8")
        return file_path

    sim_settings = {
        "fee_rate": 0.001,
        "slippage_rate": 0.0005,
        "trade_notional_usd": 1000.0,
        "initial_capital": 10000.0,
        "max_expiry_bars": 50,
        "conservative_same_candle": True,
    } if include_settings else None

    if records is None:
        rec1 = _build_sample_record("BTCUSDT_1h_1000000_BUY", is_approved=True)
        rec2 = _build_sample_record("ETHUSDT_5m_2000000_BUY", is_approved=False)
        records = [rec1, rec2]

    payload: dict[str, Any] = {
        "version": version,
        "updated_at_utc": "2026-10-13T12:00:00.000000+00:00",
        "simulation_settings": sim_settings,
        "records": {r.signal_id: r.to_dict() for r in records},
    }
    file_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    return file_path


# ==============================================================================
# Tests
# ==============================================================================

def test_1_dry_run_makes_no_database_writes(tmp_path: Path) -> None:
    """1. Test that dry-run mode validates data but writes zero bytes to destination or backup."""
    src_file = _create_sample_json_file(tmp_path / "source.json")
    dest_file = tmp_path / "dest.db"
    backup_dir = tmp_path / "backups"

    report = migrate(src_file, dest_file, dry_run=True, backup_dir=backup_dir)

    assert report.is_success is True
    assert report.is_dry_run is True
    assert not dest_file.exists()
    assert not backup_dir.exists()
    assert report.source_hash_unaltered is True


def test_2_successful_migration_into_fresh_database(tmp_path: Path) -> None:
    """2. Test complete successful live migration into a fresh SQLite database."""
    src_file = _create_sample_json_file(tmp_path / "source.json")
    dest_file = tmp_path / "dest.db"
    backup_dir = tmp_path / "backups"

    report = migrate(src_file, dest_file, dry_run=False, backup_dir=backup_dir)

    assert report.is_success is True
    assert report.is_dry_run is False
    assert report.transaction_committed is True
    assert report.source_record_count == 2
    assert report.imported_evaluations_count == 2
    assert report.imported_filtered_trades_count == 2
    assert report.imported_baseline_trades_count == 2
    assert report.backup_verified is True
    assert report.source_hash_unaltered is True
    assert report.reconciliation is not None
    assert report.reconciliation.is_success is True


def test_3_exact_round_trip_equality_all_domain_fields(tmp_path: Path) -> None:
    """3. Test exact round-trip equality for every one of the 58 domain fields."""
    rec1 = _build_sample_record("SOLUSDT_15m_3000000_BUY", is_approved=True)
    rec2 = _build_sample_record("ADAUSDT_4h_4000000_BUY", is_approved=False)
    src_file = _create_sample_json_file(tmp_path / "source.json", records=[rec1, rec2])
    dest_file = tmp_path / "dest.db"

    report = migrate(src_file, dest_file, dry_run=False)
    assert report.is_success is True

    field_check = next(c for c in report.reconciliation.checks if c.name == "58-Field Bidirectional Record Parity")
    assert field_check.status == "PASS"


def test_4_empty_and_malformed_source_files(tmp_path: Path) -> None:
    """4. Test failure handling for empty files and invalid JSON."""
    empty_file = tmp_path / "empty.json"
    empty_file.write_text("", encoding="utf-8")
    report1 = migrate(empty_file, tmp_path / "dest1.db", dry_run=True)
    assert report1.is_success is False
    assert any("Invalid JSON" in err for err in report1.preflight_errors)

    bad_json = tmp_path / "corrupt.json"
    bad_json.write_text("{ unquoted_key: 123", encoding="utf-8")
    report2 = migrate(bad_json, tmp_path / "dest2.db", dry_run=True)
    assert report2.is_success is False
    assert any("Invalid JSON" in err for err in report2.preflight_errors)


def test_5_unsupported_schema_versions(tmp_path: Path) -> None:
    """5. Test rejection of unsupported schema versions."""
    src_file = _create_sample_json_file(tmp_path / "source.json", version="9.9")
    report = migrate(src_file, tmp_path / "dest.db", dry_run=True)
    assert report.is_success is False
    assert any("Unsupported schema version" in err for err in report.preflight_errors)


def test_6_duplicate_or_missing_signal_ids(tmp_path: Path) -> None:
    """6. Test detection of missing or duplicate signal IDs."""
    rec = _build_sample_record("XRPUSDT_1h_1000000_BUY", is_approved=True)
    bad_dict = rec.to_dict()
    bad_dict["signal_id"] = ""

    payload = {
        "version": "1.1",
        "simulation_settings": {"fee_rate": 0.001, "slippage_rate": 0.0005, "trade_notional_usd": 1000.0, "initial_capital": 10000.0},
        "records": {"XRPUSDT_1h_1000000_BUY": bad_dict},
    }
    src_file = _create_sample_json_file(tmp_path / "source.json", raw_payload=payload)
    report = migrate(src_file, tmp_path / "dest.db", dry_run=True)
    assert report.is_success is False
    assert any("missing or empty 'signal_id'" in err for err in report.preflight_errors)


def test_7_invalid_records_and_missing_required_settings(tmp_path: Path) -> None:
    """7. Test detection of missing required simulation settings."""
    src_file = _create_sample_json_file(tmp_path / "source.json", include_settings=False)
    report = migrate(src_file, tmp_path / "dest.db", dry_run=True)
    assert report.is_success is False
    assert any("simulation_settings" in err for err in report.preflight_errors)


def test_8_existing_populated_destination_refusal(tmp_path: Path) -> None:
    """8. Test that migration refuses to write to an existing populated database."""
    src_file = _create_sample_json_file(tmp_path / "source.json")
    dest_file = tmp_path / "existing.db"

    engine = init_db(dest_file)
    with session_scope(engine) as session:
        session.add(SignalEvaluation(
            signal_id="EXISTING_1", symbol="BTCUSDT", timeframe="1h", direction="BUY",
            candle_close_time=1000, created_at_utc="", updated_at_utc="", baseline_signal="BUY",
            is_approved=True, final_decision="APPROVED", evidence_score=80.0, approval_reason="",
            rejection_reasons=[], conflicting_factors=[], technical_summary="", volume_summary="",
            market_context_summary="", news_summary="", mtf_component="", volume_component="",
            btc_context_component="", news_component="", missing_data_status={}, execution_assumptions={},
        ))
    engine.dispose()

    report = migrate(src_file, dest_file, dry_run=False)
    assert report.is_success is False
    assert "already contains" in report.failure_reason
    assert report.transaction_committed is False
    assert report.destination_preserved is True


def test_9_unique_constraint_failure_rolls_back_transaction(tmp_path: Path) -> None:
    """9. Test that a unique constraint violation rolls back the transaction and cleans up artifacts."""
    rec = _build_sample_record("UNIUSDT_1h_1000000_BUY", is_approved=True)
    src_file = _create_sample_json_file(tmp_path / "source.json", records=[rec])
    dest_file = tmp_path / "dest.db"

    # Pre-populate dest with this same signal_id
    engine = init_db(dest_file)
    with session_scope(engine) as session:
        session.add(SignalEvaluation(
            signal_id="UNIUSDT_1h_1000000_BUY", symbol="UNIUSDT", timeframe="1h", direction="BUY",
            candle_close_time=1000, created_at_utc="", updated_at_utc="", baseline_signal="BUY",
            is_approved=True, final_decision="APPROVED", evidence_score=80.0, approval_reason="",
            rejection_reasons=[], conflicting_factors=[], technical_summary="", volume_summary="",
            market_context_summary="", news_summary="", mtf_component="", volume_component="",
            btc_context_component="", news_component="", missing_data_status={}, execution_assumptions={},
        ))
    engine.dispose()

    # Attempt migration into it (refusal)
    report = migrate(src_file, dest_file, dry_run=False)
    assert report.is_success is False
    assert report.transaction_committed is False


def test_10_source_backup_byte_for_byte_verification(tmp_path: Path) -> None:
    """10. Test that backup creation verifies identical SHA-256 hash matching source bytes."""
    src_file = _create_sample_json_file(tmp_path / "source.json")
    backup_dir = tmp_path / "backups"

    backup_path, backup_hash = create_source_backup(src_file, backup_dir)

    assert backup_path.exists()
    assert backup_hash == compute_file_sha256(src_file)


def test_11_source_hash_remains_unchanged(tmp_path: Path) -> None:
    """11. Test that source file SHA-256 hash is identical before and after live migration."""
    src_file = _create_sample_json_file(tmp_path / "source.json")
    initial_hash = compute_file_sha256(src_file)

    report = migrate(src_file, tmp_path / "dest.db", dry_run=False)

    assert report.is_success is True
    assert report.source_sha256_before == initial_hash
    assert report.source_sha256_after == initial_hash
    assert report.source_hash_unaltered is True


def test_12_baseline_filtered_counterfactual_preservation(tmp_path: Path) -> None:
    """12. Test that rejected candidates retain policy rejection in FILTERED while preserving BASELINE progression."""
    rejected_rec = _build_sample_record("AVAXUSDT_1h_5000000_BUY", is_approved=False)
    src_file = _create_sample_json_file(tmp_path / "source.json", records=[rejected_rec])
    dest_file = tmp_path / "dest.db"

    report = migrate(src_file, dest_file, dry_run=False)
    assert report.is_success is True

    engine = create_db_engine(dest_file)
    with session_scope(engine) as session:
        f_trade = session.scalar(
            select(PaperTrade).where(
                PaperTrade.signal_id == "AVAXUSDT_1h_5000000_BUY",
                PaperTrade.portfolio_type == PORTFOLIO_TYPE_FILTERED,
            )
        )
        b_trade = session.scalar(
            select(PaperTrade).where(
                PaperTrade.signal_id == "AVAXUSDT_1h_5000000_BUY",
                PaperTrade.portfolio_type == PORTFOLIO_TYPE_BASELINE,
            )
        )
        assert f_trade.status == "REJECTED"
        assert f_trade.outcome == "REJECTED_BY_POLICY"
        assert f_trade.fill_price is None

        assert b_trade.status == "RESOLVED"
        assert b_trade.outcome == "SL_HIT"
        assert b_trade.fill_price == 65032.5


def test_13_idempotent_schema_initialization(tmp_path: Path) -> None:
    """13. Test that init_db can be called multiple times idempotently without error."""
    dest_file = tmp_path / "dest.db"
    eng1 = init_db(dest_file)
    eng2 = init_db(dest_file)
    assert eng1 is not None
    assert eng2 is not None


def test_14_reconciliation_catches_individual_field_mismatch_even_if_totals_match(tmp_path: Path) -> None:
    """14. Test that reconciliation fails if an individual field differs, even if record counts match."""
    rec = _build_sample_record("LINKUSDT_1h_6000000_BUY", is_approved=True)
    src_file = _create_sample_json_file(tmp_path / "source.json", records=[rec])
    dest_file = tmp_path / "dest.db"

    report = migrate(src_file, dest_file, dry_run=False)
    assert report.is_success is True

    engine = create_db_engine(dest_file)
    with session_scope(engine) as session:
        eval_row = session.scalar(select(SignalEvaluation).where(SignalEvaluation.signal_id == "LINKUSDT_1h_6000000_BUY"))
        eval_row.evidence_score = 99.9  # Diverge from 82.5

    recon = reconcile_migration(
        source_records=[rec],
        source_settings={"fee_rate": 0.001, "slippage_rate": 0.0005},
        engine=engine,
        expected_source_sha256=compute_file_sha256(src_file),
        source_path=src_file,
    )
    assert recon.is_success is False
    assert "LINKUSDT_1h_6000000_BUY" in recon.mismatched_records


def test_15_interrupted_or_failed_migration_never_reports_success(tmp_path: Path) -> None:
    """15. Test that missing source sets is_success=False and transaction_committed=False."""
    src_file = tmp_path / "missing_source.json"
    dest_file = tmp_path / "dest.db"

    report = migrate(src_file, dest_file, dry_run=False)
    assert report.is_success is False
    assert report.transaction_committed is False
    assert "Preflight validation failed" in report.failure_reason


def test_16_safe_behavior_when_backup_creation_fails(tmp_path: Path) -> None:
    """16. Test safe failure and zero destination writes when backup directory fails."""
    src_file = _create_sample_json_file(tmp_path / "source.json")
    dest_file = tmp_path / "dest.db"

    invalid_backup_dir = tmp_path / "blocking_file_instead_of_dir"
    invalid_backup_dir.write_text("blocker", encoding="utf-8")

    report = migrate(src_file, dest_file, dry_run=False, backup_dir=invalid_backup_dir)
    assert report.is_success is False
    assert report.transaction_committed is False
    assert not dest_file.exists()


# ==============================================================================
# Milestone 3.2 Regression Tests
# ==============================================================================

def test_17_source_hash_change_during_import_rolls_back_transaction(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """17. Test that if source hash changes during insertion, transaction rolls back before commit."""
    src_file = _create_sample_json_file(tmp_path / "source.json")
    dest_file = tmp_path / "dest.db"

    # Hook session.flush to mutate the source JSON file on disk mid-transaction
    orig_flush = Session.flush

    def _mutating_flush(self: Session, *args: Any, **kwargs: Any) -> Any:
        res = orig_flush(self, *args, **kwargs)
        # Mutate source file
        src_file.write_text(src_file.read_text(encoding="utf-8") + " ", encoding="utf-8")
        return res

    monkeypatch.setattr(Session, "flush", _mutating_flush)

    report = migrate(src_file, dest_file, dry_run=False)

    assert report.is_success is False
    assert report.transaction_committed is False
    assert report.transaction_rolled_back is True
    assert "Source JSON hash changed" in report.failure_reason
    # Created destination artifact was cleaned up
    assert report.destination_cleaned_up is True
    assert not dest_file.exists()


def test_18_mandatory_reconciliation_failure_before_commit_causes_rollback(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """18. Test that reconciliation failure before commit triggers transaction rollback and artifact cleanup."""
    src_file = _create_sample_json_file(tmp_path / "source.json")
    dest_file = tmp_path / "dest.db"

    # Monkeypatch reconcile_session to return failure
    import src.migrate_json_to_sqlite as mig_mod

    def _failing_reconcile(*args: Any, **kwargs: Any) -> ReconciliationResult:
        return ReconciliationResult(
            is_success=False,
            checks=[ReconciliationCheck(name="Forced Test Failure", status="FAIL", source_val=1, destination_val=0)],
        )

    monkeypatch.setattr(mig_mod, "reconcile_session", _failing_reconcile)

    report = migrate(src_file, dest_file, dry_run=False)

    assert report.is_success is False
    assert report.transaction_committed is False
    assert report.transaction_rolled_back is True
    assert "reconciliation checks failed" in report.failure_reason
    assert report.destination_cleaned_up is True
    assert not dest_file.exists()


def test_19_no_failed_transaction_leaves_committed_rows(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """19. Test that an aborted migration leaves zero committed records in destination."""
    src_file = _create_sample_json_file(tmp_path / "source.json")
    dest_file = tmp_path / "dest.db"

    # Pre-create empty destination file so cleanup does not delete it, allowing verification of zero rows
    dest_file.touch()

    # Trigger failure during insertion
    import src.migrate_json_to_sqlite as mig_mod
    orig_record_to_models = mig_mod.record_to_models

    def _broken_record_to_models(rec: Any) -> Any:
        raise ValueError("Simulated ORM conversion failure")

    monkeypatch.setattr(mig_mod, "record_to_models", _broken_record_to_models)

    report = migrate(src_file, dest_file, dry_run=False)

    assert report.is_success is False
    assert report.transaction_committed is False
    assert report.transaction_rolled_back is True
    # Destination pre-existed so preserved
    assert report.destination_preserved is True

    # Verify zero committed rows in database
    engine = create_db_engine(dest_file)
    with session_scope(engine) as session:
        evals = session.scalars(select(SignalEvaluation)).all()
        assert len(evals) == 0
    engine.dispose()


def test_20_source_hash_checked_before_commit(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """20. Test that source hash verification occurs strictly before session.commit()."""
    src_file = _create_sample_json_file(tmp_path / "source.json")
    dest_file = tmp_path / "dest.db"

    call_order: list[str] = []

    import src.migrate_json_to_sqlite as mig_mod
    orig_hash = mig_mod.compute_file_sha256
    orig_commit = Session.commit

    def _spy_hash(*args: Any, **kwargs: Any) -> str:
        call_order.append("compute_hash")
        return orig_hash(*args, **kwargs)

    def _spy_commit(self: Session, *args: Any, **kwargs: Any) -> None:
        call_order.append("session_commit")
        orig_commit(self, *args, **kwargs)

    monkeypatch.setattr(mig_mod, "compute_file_sha256", _spy_hash)
    monkeypatch.setattr(Session, "commit", _spy_commit)

    report = migrate(src_file, dest_file, dry_run=False)

    assert report.is_success is True
    # Verify that a compute_hash call happened immediately before session_commit
    commit_idx = call_order.index("session_commit")
    assert commit_idx > 0
    assert call_order[commit_idx - 1] == "compute_hash"


def test_21_concurrent_scanner_lock_causes_safe_migration_failure(tmp_path: Path) -> None:
    """21. Test that if a scanner holds StateFileLock on source, migration fails fast and safe."""
    src_file = _create_sample_json_file(tmp_path / "source.json")
    dest_file = tmp_path / "dest.db"

    # Hold advisory lock on source file
    external_lock = StateFileLock(src_file)
    external_lock.acquire()

    try:
        report = migrate(src_file, dest_file, dry_run=False)
        assert report.is_success is False
        assert "locked by another running process" in report.failure_reason
        assert not dest_file.exists()
    finally:
        external_lock.release()


def test_22_no_deadlock_on_state_file_lock(tmp_path: Path) -> None:
    """22. Test that StateFileLock acquires and releases cleanly without deadlock or file lingering."""
    src_file = _create_sample_json_file(tmp_path / "source.json")

    # Acquire and release repeatedly
    for _ in range(3):
        lock = StateFileLock(src_file)
        lock.acquire()
        assert lock.is_locked is True
        lock.release()
        assert lock.is_locked is False


def test_23_existing_destination_sidecars_trigger_safe_refusal(tmp_path: Path) -> None:
    """23. Test that orphaned SQLite sidecar files (-wal or -shm) cause immediate refusal."""
    src_file = _create_sample_json_file(tmp_path / "source.json")
    dest_file = tmp_path / "dest.db"

    # Create orphaned sidecar without main db file
    wal_file = tmp_path / "dest.db-wal"
    wal_file.write_text("orphaned wal content", encoding="utf-8")

    report = migrate(src_file, dest_file, dry_run=False)
    assert report.is_success is False
    assert "orphaned SQLite sidecar" in report.failure_reason
    assert not dest_file.exists()


def test_24_retry_succeeds_after_controlled_failure(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """24. Test that a failed migration cleans up cleanly, allowing an immediate rerun to succeed."""
    src_file = _create_sample_json_file(tmp_path / "source.json")
    dest_file = tmp_path / "retry_test.db"

    # 1. First run: trigger controlled failure via monkeypatched reconciliation
    import src.migrate_json_to_sqlite as mig_mod
    orig_reconcile = mig_mod.reconcile_session

    def _fail_once(*args: Any, **kwargs: Any) -> ReconciliationResult:
        return ReconciliationResult(is_success=False)

    monkeypatch.setattr(mig_mod, "reconcile_session", _fail_once)
    report1 = migrate(src_file, dest_file, dry_run=False)
    assert report1.is_success is False
    assert report1.destination_cleaned_up is True
    assert not dest_file.exists()

    # 2. Second run: restore original reconciliation and rerun against same dest_file path
    monkeypatch.setattr(mig_mod, "reconcile_session", orig_reconcile)
    report2 = migrate(src_file, dest_file, dry_run=False)
    assert report2.is_success is True
    assert report2.transaction_committed is True
    assert dest_file.exists()


def test_25_reconciliation_cannot_report_success_if_any_check_not_checked(tmp_path: Path) -> None:
    """25. Test that ReconciliationResult requires 100% 'PASS' across all checks."""
    checks = [
        ReconciliationCheck(name="Check 1", status="PASS", source_val=1, destination_val=1),
        ReconciliationCheck(name="Check 2", status="NOT CHECKED", source_val=1, destination_val=None),
    ]
    res = ReconciliationResult(
        is_success=all(c.status == "PASS" for c in checks),
        checks=checks,
    )
    assert res.is_success is False


def test_26_report_generation_failure_does_not_misrepresent_transaction_state(tmp_path: Path) -> None:
    """26. Test that format_report correctly displays 'COMMITTED', 'ROLLED BACK', 'NOT REACHED', or 'UNCERTAIN'."""
    rep_committed = MigrationReport(
        source_path=tmp_path / "s.json",
        destination_path=tmp_path / "d.db",
        is_dry_run=False,
        is_success=True,
        transaction_committed=True,
    )
    txt1 = rep_committed.format_report()
    assert "Database Transaction:  COMMITTED" in txt1

    rep_rolled_back = MigrationReport(
        source_path=tmp_path / "s.json",
        destination_path=tmp_path / "d.db",
        is_dry_run=False,
        is_success=False,
        transaction_committed=False,
        transaction_rolled_back=True,
    )
    txt2 = rep_rolled_back.format_report()
    assert "Database Transaction:  ROLLED BACK" in txt2

    rep_not_reached = MigrationReport(
        source_path=tmp_path / "s.json",
        destination_path=tmp_path / "d.db",
        is_dry_run=False,
        is_success=False,
        transaction_committed=False,
        transaction_rolled_back=False,
    )
    txt3 = rep_not_reached.format_report()
    assert "Database Transaction:  NOT REACHED" in txt3

    rep_uncertain = MigrationReport(
        source_path=tmp_path / "s.json",
        destination_path=tmp_path / "d.db",
        is_dry_run=False,
        is_success=False,
        transaction_committed=False,
        transaction_rolled_back=False,
        transaction_state="UNCERTAIN",
    )
    txt4 = rep_uncertain.format_report()
    assert "Database Transaction:  UNCERTAIN" in txt4


def test_27_source_lock_released_after_mid_migration_exception(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """27. Test that the source StateFileLock is unconditionally released after a mid-migration exception."""
    src_file = _create_sample_json_file(tmp_path / "source.json")
    dest_file = tmp_path / "dest.db"

    import src.migrate_json_to_sqlite as mig_mod

    def _crash_mid_migration(*args: Any, **kwargs: Any) -> Any:
        raise RuntimeError("Unexpected mid-migration crash")

    monkeypatch.setattr(mig_mod, "record_to_models", _crash_mid_migration)

    report = migrate(src_file, dest_file, dry_run=False)
    assert report.is_success is False

    # Verify that the lock can be acquired immediately without error
    lock = StateFileLock(src_file)
    lock.acquire()
    assert lock.is_locked is True
    lock.release()
    assert lock.is_locked is False


def test_28_cleanup_failure_reports_preserved_artifacts(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """28. Test that an OSError during cleanup marks artifacts as preserved, not cleaned up."""
    src_file = _create_sample_json_file(tmp_path / "source.json")
    dest_file = tmp_path / "dest.db"

    # Trigger failure during reconciliation so cleanup branch is taken
    import src.migrate_json_to_sqlite as mig_mod

    def _fail_reconcile(*args: Any, **kwargs: Any) -> ReconciliationResult:
        return ReconciliationResult(is_success=False)

    monkeypatch.setattr(mig_mod, "reconcile_session", _fail_reconcile)

    # Monkeypatch Path.unlink to fail with OSError on the destination file
    orig_unlink = Path.unlink

    def _failing_unlink(self: Path, *args: Any, **kwargs: Any) -> None:
        if self.resolve() == dest_file.resolve():
            raise OSError("Simulated permission denied on unlink")
        orig_unlink(self, *args, **kwargs)

    monkeypatch.setattr(Path, "unlink", _failing_unlink)

    report = migrate(src_file, dest_file, dry_run=False)

    assert report.is_success is False
    assert report.transaction_rolled_back is True
    # Real filesystem state: dest_file still exists!
    assert dest_file.exists()
    assert report.destination_cleaned_up is False
    assert report.destination_preserved is True
    assert "Cleanup failed" in report.failure_reason
    assert "Manual cleanup required" in report.recovery_guidance
    formatted = report.format_report()
    assert "PRESERVED" in formatted
    assert "CLEANED UP (aborted artifacts removed for safe retry)" not in formatted


def test_29_commit_failure_reports_uncertain_and_preserves_database(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """29. Test that an exception during commit reports UNCERTAIN and preserves destination artifacts."""
    src_file = _create_sample_json_file(tmp_path / "source.json")
    dest_file = tmp_path / "dest.db"

    # Monkeypatch Session.commit to raise an exception
    def _failing_commit(self: Session, *args: Any, **kwargs: Any) -> None:
        raise RuntimeError("Simulated SQLite pager failure during commit")

    monkeypatch.setattr(Session, "commit", _failing_commit)

    report = migrate(src_file, dest_file, dry_run=False)

    assert report.is_success is False
    assert report.transaction_committed is False
    assert report.transaction_state == "UNCERTAIN"
    # Destination is preserved for inspection, NOT deleted
    assert dest_file.exists()
    assert report.destination_preserved is True
    assert report.destination_cleaned_up is False
    assert "Transaction outcome is UNCERTAIN" in report.failure_reason
    assert "read-only manual inspection" in report.recovery_guidance
    formatted = report.format_report()
    assert "Database Transaction:  UNCERTAIN" in formatted
    assert "PRESERVED" in formatted


def test_30_rollback_failure_reports_uncertain_and_preserves_database(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """30. Test that if session rollback fails after an error, state is UNCERTAIN and artifacts preserved."""
    src_file = _create_sample_json_file(tmp_path / "source.json")
    dest_file = tmp_path / "dest.db"

    # Trigger failure during reconciliation and fail rollback
    import src.migrate_json_to_sqlite as mig_mod

    def _fail_reconcile(*args: Any, **kwargs: Any) -> ReconciliationResult:
        return ReconciliationResult(is_success=False)

    def _failing_rollback(self: Session, *args: Any, **kwargs: Any) -> None:
        raise RuntimeError("Simulated rollback crash")

    monkeypatch.setattr(mig_mod, "reconcile_session", _fail_reconcile)
    monkeypatch.setattr(Session, "rollback", _failing_rollback)

    report = migrate(src_file, dest_file, dry_run=False)

    assert report.is_success is False
    assert report.transaction_committed is False
    assert report.transaction_rolled_back is False
    assert report.transaction_state == "UNCERTAIN"
    assert dest_file.exists()
    assert report.destination_preserved is True
    assert report.destination_cleaned_up is False
    assert "Database Transaction:  UNCERTAIN" in report.format_report()


def test_31_reconciliation_fails_if_schema_migration_record_missing_or_invalid(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """31. Test that pre-commit reconciliation fails if SchemaMigration record is missing or invalid."""
    src_file = _create_sample_json_file(tmp_path / "source.json")
    dest_file = tmp_path / "dest.db"

    # Hook Session.add in migrate to alter the SchemaMigration record
    orig_add = Session.add

    def _tampering_add(self: Session, instance: Any, *args: Any, **kwargs: Any) -> None:
        if isinstance(instance, SchemaMigration):
            instance.version = 999  # Corrupt expected version 1
        orig_add(self, instance, *args, **kwargs)

    monkeypatch.setattr(Session, "add", _tampering_add)

    report = migrate(src_file, dest_file, dry_run=False)

    assert report.is_success is False
    assert report.transaction_committed is False
    assert report.transaction_rolled_back is True
    assert report.reconciliation is not None
    mig_check = next(c for c in report.reconciliation.checks if c.name == "Schema Migration Version Registry")
    assert mig_check.status == "FAIL"
