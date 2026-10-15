"""Lossless JSON-to-SQLite Migration Utility and Automated Reconciliation.

Provides safe, auditable, non-destructive migration from `forward_tracking_state.json`
to SQLite using SQLAlchemy 2.0.

Key Guarantees:
- Source JSON is treated as strictly read-only and never modified.
- Advisory state-file locking coordinates with running scanner processes to prevent race conditions.
- Preflight SHA-256 hash verification and mandatory verified source backup before any destination writes.
- Dry-run validation by default (requires explicit `--execute` to write).
- Refuses to write into a populated destination database or directories with orphaned SQLite sidecars.
- Atomic in-transaction import with pre-commit source-hash verification and pre-commit reconciliation.
- Complete transaction rollback and safe cleanup of newly created artifacts if any failure occurs before commit.
- Multi-dimensional automated reconciliation comparing counts, set equality,
  individual 58-field records, financial accounting, and relational constraints.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import math
import shutil
import sys
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Mapping, Sequence

from sqlalchemy import Engine, inspect, select
from sqlalchemy.orm import Session

from src.database import (
    Base,
    create_db_engine,
    create_session_factory,
    init_db,
    session_scope,
)
from src.database_models import (
    PORTFOLIO_TYPE_BASELINE,
    PORTFOLIO_TYPE_FILTERED,
    PaperTrade,
    SchemaMigration,
    SignalEvaluation,
    SimulationSettings,
    models_to_record,
    record_to_models,
)
from src.forward_tracking import (
    ForwardTrackedRecord,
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
)
from src.paper_portfolio import PortfolioLockError, StateFileLock

logger = logging.getLogger(__name__)

SUPPORTED_SCHEMA_VERSIONS = {"1.0", "1.1"}
VALID_STATUSES = {
    TRACKING_STATUS_PENDING,
    TRACKING_STATUS_ACTIVE,
    TRACKING_STATUS_RESOLVED,
    TRACKING_STATUS_REJECTED,
    TRACKING_STATUS_EXPIRED,
}
VALID_OUTCOMES = {
    "",
    TRACKING_OUTCOME_SL,
    TRACKING_OUTCOME_TP1,
    TRACKING_OUTCOME_TP2,
    TRACKING_OUTCOME_TP3,
    TRACKING_OUTCOME_AMBIGUOUS,
    TRACKING_OUTCOME_EXPIRED,
    TRACKING_OUTCOME_REJECTED,
}
FLOAT_COMPARISON_EPSILON = 1e-6


class MigrationError(Exception):
    """Base exception for migration failures."""


class SourceIntegrityError(MigrationError):
    """Raised when source JSON hash changes during migration."""


class ReconciliationError(MigrationError):
    """Raised when pre-commit reconciliation checks fail."""


def compute_file_sha256(file_path: Path) -> str:
    """Compute hex SHA-256 digest of file contents in chunks."""
    hasher = hashlib.sha256()
    with open(file_path, "rb") as f:
        while chunk := f.read(65536):
            hasher.update(chunk)
    return hasher.hexdigest()


# ==============================================================================
# Data Structures
# ==============================================================================

@dataclass
class PreflightValidationResult:
    """Preflight validation report for the source JSON state file."""

    is_valid: bool
    source_path: Path
    source_sha256: str
    schema_version: str = ""
    record_count: int = 0
    status_counts: dict[str, int] = field(default_factory=dict)
    decision_counts: dict[str, int] = field(default_factory=dict)
    simulation_settings: dict[str, Any] = field(default_factory=dict)
    validated_records: list[ForwardTrackedRecord] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)


@dataclass
class ReconciliationCheck:
    """Individual assertion check in the reconciliation audit."""

    name: str
    status: str  # "PASS", "FAIL", "NOT CHECKED"
    source_val: Any
    destination_val: Any
    detail: str = ""


@dataclass
class ReconciliationResult:
    """Aggregate result of post-migration reconciliation."""

    is_success: bool
    checks: list[ReconciliationCheck] = field(default_factory=list)
    mismatched_records: list[str] = field(default_factory=list)


@dataclass
class CleanupResult:
    """Detailed summary of destination artifact cleanup."""

    all_removed: bool
    removed_files: list[Path] = field(default_factory=list)
    remaining_files: list[Path] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)


@dataclass
class MigrationReport:
    """Comprehensive summary of migration execution."""

    source_path: Path
    destination_path: Path
    is_dry_run: bool
    is_success: bool
    source_sha256_before: str = ""
    source_sha256_after: str = ""
    source_hash_unaltered: bool = False
    source_locked: bool = False
    backup_path: Path | None = None
    backup_verified: bool = False
    schema_version: str = ""
    source_record_count: int = 0
    imported_evaluations_count: int = 0
    imported_filtered_trades_count: int = 0
    imported_baseline_trades_count: int = 0
    schema_created: bool = False
    transaction_committed: bool = False
    transaction_rolled_back: bool = False
    transaction_state: str = ""  # "NOT REACHED", "COMMITTED", "ROLLED BACK", "UNCERTAIN"
    destination_cleaned_up: bool = False
    destination_preserved: bool = False
    destination_partially_cleaned: bool = False
    preflight_errors: list[str] = field(default_factory=list)
    reconciliation: ReconciliationResult | None = None
    failure_reason: str = ""
    recovery_guidance: str = ""

    def format_report(self) -> str:
        """Format human-readable migration and audit summary report."""
        if self.transaction_state:
            tx_str = self.transaction_state
        elif self.transaction_committed:
            tx_str = "COMMITTED"
        elif self.transaction_rolled_back:
            tx_str = "ROLLED BACK"
        else:
            tx_str = "NOT REACHED"

        if self.destination_cleaned_up:
            dest_state_str = "CLEANED UP (aborted artifacts removed for safe retry)"
        elif self.destination_partially_cleaned:
            dest_state_str = "PARTIALLY CLEANED (some artifacts could not be deleted; manual cleanup required)"
        elif self.destination_preserved:
            dest_state_str = "PRESERVED (intact for inspection)"
        else:
            dest_state_str = "N/A"

        lock_str = "ACQUIRED (exclusive lock held)" if self.source_locked else "NOT ACQUIRED"

        lines = [
            "=" * 78,
            "FORWARD TRACKING JSON-TO-SQLITE MIGRATION & RECONCILIATION REPORT",
            "=" * 78,
            f"Execution Mode:        {'DRY-RUN (Validation Only, No Writes)' if self.is_dry_run else 'EXECUTE (Live Migration)'}",
            f"Overall Status:        {'SUCCESS' if self.is_success else 'FAILED'}",
            f"Source File:           {self.source_path}",
            f"Destination Database:  {self.destination_path}",
            f"Source State Lock:     {lock_str}",
            f"Source SHA-256 Before: {self.source_sha256_before or 'N/A'}",
            f"Source SHA-256 After:  {self.source_sha256_after or 'N/A'}",
            f"Source Byte Integrity: {'VERIFIED (Source Unaltered)' if self.source_hash_unaltered else ('UNCHECKED' if self.is_dry_run else 'CRITICAL: HASH CHANGED')}",
        ]

        if self.backup_path:
            b_status = "VERIFIED (Bytes Match Source)" if self.backup_verified else "FAILED VERIFICATION"
            lines.append(f"Backup Path:           {self.backup_path} [{b_status}]")
        else:
            lines.append("Backup Path:           None (Dry-run mode or stopped prior to backup)")

        lines.extend([
            f"Schema Version:        {self.schema_version or 'N/A'}",
            f"Source Record Count:   {self.source_record_count}",
            f"Imported Evaluations:  {self.imported_evaluations_count}",
            f"Imported Filtered:     {self.imported_filtered_trades_count}",
            f"Imported Baseline:     {self.imported_baseline_trades_count}",
            f"Schema Status:         {'CREATED' if self.schema_created else 'NOT CREATED'}",
            f"Database Transaction:  {tx_str}",
            f"Destination State:     {dest_state_str}",
            "-" * 78,
        ])

        if self.preflight_errors:
            lines.append("PREFLIGHT VALIDATION ERRORS:")
            for err in self.preflight_errors:
                lines.append(f"  [ERROR] {err}")
            lines.append("-" * 78)

        if self.reconciliation:
            lines.append("PRE-COMMIT RECONCILIATION AUDIT RESULTS:")
            lines.append(f"  Audit Status: {'ALL CHECKS PASSED' if self.reconciliation.is_success else 'FAILURES DETECTED'}")
            lines.append(f"  {'Check Name':<38} | {'Status':<11} | {'Details'}")
            lines.append("  " + "-" * 74)
            for c in self.reconciliation.checks:
                lines.append(f"  {c.name:<38} | {c.status:<11} | {c.detail}")

            if self.reconciliation.mismatched_records:
                lines.append("  Mismatched Record IDs:")
                for rec_id in self.reconciliation.mismatched_records:
                    lines.append(f"    - {rec_id}")
            lines.append("-" * 78)

        if self.failure_reason:
            lines.append(f"FAILURE CAUSE:     {self.failure_reason}")
            if self.recovery_guidance:
                lines.append(f"RECOVERY GUIDANCE: {self.recovery_guidance}")
            lines.append("-" * 78)

        lines.append("=" * 78)
        return "\n".join(lines)


# ==============================================================================
# Preflight Validation
# ==============================================================================

def validate_source_json(source_path: Path) -> PreflightValidationResult:
    """Validate source JSON structure, schema version, required settings, and record integrity."""
    target = source_path.resolve()
    result = PreflightValidationResult(
        is_valid=False,
        source_path=target,
        source_sha256="",
    )

    if not target.exists():
        result.errors.append(f"Source file does not exist: {target}")
        return result

    if not target.is_file():
        result.errors.append(f"Source path is not a regular file: {target}")
        return result

    try:
        result.source_sha256 = compute_file_sha256(target)
    except Exception as exc:
        result.errors.append(f"Failed to read source file for hashing: {exc}")
        return result

    try:
        with open(target, "r", encoding="utf-8") as f:
            data = json.load(f)
    except json.JSONDecodeError as err:
        result.errors.append(f"Invalid JSON at line {err.lineno}, column {err.colno}: {err.msg}")
        return result
    except Exception as exc:
        result.errors.append(f"Unexpected error reading source file: {exc}")
        return result

    if not isinstance(data, dict):
        result.errors.append("Top-level JSON payload must be an object/dict.")
        return result

    # Check top-level required fields
    version_val = str(data.get("version", "")).strip()
    result.schema_version = version_val
    if not version_val:
        result.errors.append("Missing required top-level field: 'version'.")
    elif version_val not in SUPPORTED_SCHEMA_VERSIONS:
        result.errors.append(
            f"Unsupported schema version '{version_val}'. Supported versions: {sorted(SUPPORTED_SCHEMA_VERSIONS)}"
        )

    sim_settings = data.get("simulation_settings")
    if sim_settings is None or not isinstance(sim_settings, dict):
        result.errors.append("Missing or invalid required top-level object: 'simulation_settings'.")
    else:
        result.simulation_settings = dict(sim_settings)
        for required_key in ("fee_rate", "slippage_rate", "initial_capital", "trade_notional_usd"):
            if required_key not in sim_settings or not isinstance(sim_settings[required_key], (int, float)):
                result.errors.append(f"Missing or invalid numeric simulation setting: '{required_key}'.")

    raw_records = data.get("records")
    if raw_records is None or not isinstance(raw_records, dict):
        result.errors.append("Missing or invalid required top-level dictionary: 'records'.")
        return result

    result.record_count = len(raw_records)
    seen_signal_ids: set[str] = set()

    for idx, (key, rec_dict) in enumerate(raw_records.items()):
        if not isinstance(rec_dict, dict):
            result.errors.append(f"Record at index {idx} with key '{key}' is not an object/dict.")
            continue

        raw_id = rec_dict.get("signal_id")
        if not raw_id:
            result.errors.append(f"Record at index {idx} has missing or empty 'signal_id'.")
            continue

        str_id = str(raw_id)
        if str_id != str(key):
            result.errors.append(
                f"Record at index {idx} key '{key}' does not match payload signal_id '{str_id}'."
            )

        if str_id in seen_signal_ids:
            result.errors.append(f"Duplicate signal_id encountered at index {idx}: '{str_id}'.")
        seen_signal_ids.add(str_id)

        try:
            domain_rec = ForwardTrackedRecord.from_dict(rec_dict)
        except Exception as parse_err:
            result.errors.append(
                f"Validation failed for record index {idx} ('{str_id}'): {parse_err}"
            )
            continue

        if domain_rec.status not in VALID_STATUSES:
            result.errors.append(f"Record '{str_id}' has invalid status '{domain_rec.status}'.")

        if domain_rec.baseline_status and domain_rec.baseline_status not in VALID_STATUSES:
            result.errors.append(f"Record '{str_id}' has invalid baseline_status '{domain_rec.baseline_status}'.")

        if domain_rec.outcome not in VALID_OUTCOMES:
            result.errors.append(f"Record '{str_id}' has invalid outcome '{domain_rec.outcome}'.")

        if domain_rec.status in (TRACKING_STATUS_RESOLVED, TRACKING_STATUS_EXPIRED) and not domain_rec.outcome:
            result.errors.append(f"Record '{str_id}' has terminal status '{domain_rec.status}' but empty outcome.")

        if domain_rec.status == TRACKING_STATUS_ACTIVE and domain_rec.fill_price is None:
            result.errors.append(f"Record '{str_id}' is ACTIVE but has no fill_price.")

        if not domain_rec.is_approved:
            if domain_rec.status == TRACKING_STATUS_ACTIVE:
                result.errors.append(
                    f"Record '{str_id}' is unapproved (rejected) but marked ACTIVE in filtered portfolio."
                )
            if domain_rec.fill_price is not None:
                result.errors.append(
                    f"Record '{str_id}' is unapproved but has non-null fill_price in filtered portfolio."
                )

        result.status_counts[domain_rec.status] = result.status_counts.get(domain_rec.status, 0) + 1
        dec = domain_rec.final_decision or ("APPROVED" if domain_rec.is_approved else "REJECTED")
        result.decision_counts[dec] = result.decision_counts.get(dec, 0) + 1
        result.validated_records.append(domain_rec)

    result.is_valid = len(result.errors) == 0
    return result


# ==============================================================================
# Backup and Destination Verification
# ==============================================================================

def create_source_backup(source_path: Path, backup_dir: Path | None = None) -> tuple[Path, str]:
    """Create a byte-for-byte verified timestamped backup copy of the source JSON."""
    source = source_path.resolve()
    target_dir = backup_dir.resolve() if backup_dir else source.parent / "backups"
    target_dir.mkdir(parents=True, exist_ok=True)

    timestamp_str = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    stem = source.stem
    backup_path = target_dir / f"{stem}_backup_{timestamp_str}.json"

    shutil.copy2(source, backup_path)

    source_hash = compute_file_sha256(source)
    backup_hash = compute_file_sha256(backup_path)

    if source_hash != backup_hash:
        raise IOError(
            f"Backup verification failed! Source SHA-256 ({source_hash}) does not match backup SHA-256 ({backup_hash})."
        )

    return backup_path, backup_hash


def verify_destination_is_unpopulated(dest_path: Path) -> tuple[bool, str, bool]:
    """Ensure the destination database path does not contain existing tables or records.

    Checks:
    - Sibling SQLite sidecar files (`-wal` and `-shm`).
    - File non-existence (clean).
    - 0-byte file (clean).
    - Table non-existence if SQLite file exists.

    Returns:
        tuple of (is_safe_to_proceed, message, file_pre_existed).
    """
    target = dest_path.resolve()
    wal_path = target.with_name(f"{target.name}-wal")
    shm_path = target.with_name(f"{target.name}-shm")

    # Detect orphaned SQLite sidecars
    sidecars = [p for p in (wal_path, shm_path) if p.exists()]
    if sidecars:
        return (
            False,
            f"Destination directory contains orphaned SQLite sidecar file(s): {[str(p) for p in sidecars]}. "
            "Remove stale sidecar files before attempting migration.",
            target.exists(),
        )

    if not target.exists():
        return True, "Destination file does not exist (clean).", False

    # Pre-existing file exists
    if target.is_file() and target.stat().st_size == 0:
        return True, "Destination file exists but is 0 bytes (clean).", True

    try:
        engine = create_db_engine(target)
        inspector = inspect(engine)
        existing_tables = inspector.get_table_names()
        engine.dispose()

        if not existing_tables:
            return True, "Destination SQLite database exists but contains zero tables (clean).", True

        return (
            False,
            f"Destination database already contains {len(existing_tables)} tables: {existing_tables}. "
            "Refusing to overwrite or reset existing data.",
            True,
        )
    except Exception as exc:
        return False, f"Failed to inspect destination database at {target}: {exc}", True


def _cleanup_destination_artifacts(dest_path: Path) -> CleanupResult:
    """Safely unlink destination database and any associated SQLite sidecar files.

    Verifies actual filesystem state after attempting deletion and returns a
    structured CleanupResult.
    """
    target = dest_path.resolve()
    candidate_paths = [
        target,
        target.with_name(f"{target.name}-wal"),
        target.with_name(f"{target.name}-shm"),
    ]

    removed: list[Path] = []
    errors: list[str] = []

    for p in candidate_paths:
        if p.exists():
            try:
                p.unlink()
                removed.append(p)
            except OSError as err:
                errors.append(f"Failed to unlink {p.name}: {err}")
                logger.warning("Could not unlink artifact %s: %s", p, err)

    remaining = [p for p in candidate_paths if p.exists()]
    all_removed = len(remaining) == 0

    return CleanupResult(
        all_removed=all_removed,
        removed_files=removed,
        remaining_files=remaining,
        errors=errors,
    )


# ==============================================================================
# In-Transaction Automated Reconciliation
# ==============================================================================

def reconcile_session(
    session: Session,
    source_records: Sequence[ForwardTrackedRecord],
    source_settings: Mapping[str, Any],
    expected_source_sha256: str,
    source_path: Path,
) -> ReconciliationResult:
    """Perform exhaustive pre-commit reconciliation using the active uncommitted session."""
    checks: list[ReconciliationCheck] = []
    mismatched_ids: list[str] = []

    # 1. Source SHA-256 Hash Invariance Check
    current_source_hash = compute_file_sha256(source_path)
    hash_match = current_source_hash == expected_source_sha256
    checks.append(
        ReconciliationCheck(
            name="Source File Hash Unaltered",
            status="PASS" if hash_match else "FAIL",
            source_val=expected_source_sha256,
            destination_val=current_source_hash,
            detail="Source JSON bytes were preserved strictly untouched." if hash_match else "CRITICAL: Source hash changed!",
        )
    )

    # 2. SQLite Foreign Key Integrity Check (executed on active transaction connection)
    fk_rows = session.connection().exec_driver_sql("PRAGMA foreign_key_check;").fetchall()
    fk_ok = len(fk_rows) == 0
    checks.append(
        ReconciliationCheck(
            name="SQLite Foreign Key Integrity",
            status="PASS" if fk_ok else "FAIL",
            source_val=0,
            destination_val=len(fk_rows),
            detail="All child rows reference valid parents." if fk_ok else f"Found {len(fk_rows)} foreign key violations.",
        )
    )

    # 2B. Schema Migration Version Registry Check (Defense in Depth)
    migrations = session.scalars(select(SchemaMigration)).all()
    mig_ok = (
        len(migrations) == 1
        and migrations[0].version == 1
        and migrations[0].migration_name == "milestone3_lossless_json_migration"
        and bool(migrations[0].applied_at_utc)
    )
    checks.append(
        ReconciliationCheck(
            name="Schema Migration Version Registry",
            status="PASS" if mig_ok else "FAIL",
            source_val="version=1, name='milestone3_lossless_json_migration'",
            destination_val=(
                f"version={migrations[0].version}, name='{migrations[0].migration_name}'"
                if migrations
                else "No records"
            ),
            detail=(
                "Schema migration record exists exactly once with correct version and name."
                if mig_ok
                else f"Schema migration check failed: found {len(migrations)} record(s)."
            ),
        )
    )

    # 3. Signal Evaluation Count Check
    db_evals = session.scalars(select(SignalEvaluation)).all()
    eval_count_match = len(source_records) == len(db_evals)
    checks.append(
        ReconciliationCheck(
            name="Signal Evaluation Count Parity",
            status="PASS" if eval_count_match else "FAIL",
            source_val=len(source_records),
            destination_val=len(db_evals),
            detail=f"Source={len(source_records)}, DB={len(db_evals)}",
        )
    )

    # 4. Exact Set Equality of Signal IDs
    source_id_set = {r.signal_id for r in source_records}
    db_id_set = {e.signal_id for e in db_evals}
    id_set_match = source_id_set == db_id_set
    checks.append(
        ReconciliationCheck(
            name="Signal ID Set Equality",
            status="PASS" if id_set_match else "FAIL",
            source_val=len(source_id_set),
            destination_val=len(db_id_set),
            detail="100% exact identifier match." if id_set_match else f"Mismatches: missing in DB={len(source_id_set - db_id_set)}, extra in DB={len(db_id_set - source_id_set)}",
        )
    )

    # 5. Dual Portfolio Trade Row Counts
    filtered_trades = session.scalars(
        select(PaperTrade).where(PaperTrade.portfolio_type == PORTFOLIO_TYPE_FILTERED)
    ).all()
    baseline_trades = session.scalars(
        select(PaperTrade).where(PaperTrade.portfolio_type == PORTFOLIO_TYPE_BASELINE)
    ).all()

    f_count_match = len(filtered_trades) == len(source_records)
    b_count_match = len(baseline_trades) == len(source_records)
    checks.append(
        ReconciliationCheck(
            name="Filtered PaperTrade Count",
            status="PASS" if f_count_match else "FAIL",
            source_val=len(source_records),
            destination_val=len(filtered_trades),
            detail=f"Exactly one FILTERED trade per evaluation ({len(filtered_trades)} rows)." if f_count_match else "Count discrepancy",
        )
    )
    checks.append(
        ReconciliationCheck(
            name="Baseline PaperTrade Count",
            status="PASS" if b_count_match else "FAIL",
            source_val=len(source_records),
            destination_val=len(baseline_trades),
            detail=f"Exactly one BASELINE trade per evaluation ({len(baseline_trades)} rows)." if b_count_match else "Count discrepancy",
        )
    )

    # 6. Simulation Settings Parity
    db_settings = session.scalar(select(SimulationSettings))
    settings_ok = db_settings is not None
    if db_settings and source_settings:
        for s_key in ("initial_capital", "fee_rate", "slippage_rate", "trade_notional_usd", "max_expiry_bars"):
            if s_key in source_settings:
                src_v = source_settings[s_key]
                db_v = getattr(db_settings, s_key, None)
                if isinstance(src_v, float):
                    if not math.isclose(src_v, float(db_v), abs_tol=FLOAT_COMPARISON_EPSILON):
                        settings_ok = False
                elif src_v != db_v:
                    settings_ok = False
    checks.append(
        ReconciliationCheck(
            name="Simulation Settings Equality",
            status="PASS" if settings_ok else "FAIL",
            source_val=dict(source_settings),
            destination_val=f"ID={getattr(db_settings, 'id', None)}" if db_settings else None,
            detail="All simulation parameters match exactly." if settings_ok else "Discrepancy in simulation settings",
        )
    )

    # 7. Exhaustive Field-by-Field Record Reconciliation
    db_eval_map = {e.signal_id: e for e in db_evals}
    field_match_count = 0
    pnl_diff_sum = 0.0
    fees_diff_sum = 0.0
    slip_diff_sum = 0.0

    for src_rec in source_records:
        eval_entity = db_eval_map.get(src_rec.signal_id)
        if not eval_entity:
            mismatched_ids.append(src_rec.signal_id)
            continue

        recon_rec = models_to_record(eval_entity)
        src_d = src_rec.to_dict()
        recon_d = recon_rec.to_dict()

        record_matches = True
        for k, src_val in src_d.items():
            rec_val = recon_d.get(k)
            if isinstance(src_val, float) and isinstance(rec_val, float):
                if not math.isclose(src_val, rec_val, abs_tol=FLOAT_COMPARISON_EPSILON):
                    record_matches = False
                    break
            elif src_val != rec_val:
                record_matches = False
                break

        if record_matches:
            field_match_count += 1
        else:
            mismatched_ids.append(src_rec.signal_id)

        pnl_diff_sum += abs((src_rec.net_pnl or 0.0) - (recon_rec.net_pnl or 0.0))
        fees_diff_sum += abs((src_rec.fees_paid or 0.0) - (recon_rec.fees_paid or 0.0))
        slip_diff_sum += abs((src_rec.slippage_cost or 0.0) - (recon_rec.slippage_cost or 0.0))

    all_fields_match = (field_match_count == len(source_records)) and (len(mismatched_ids) == 0)
    checks.append(
        ReconciliationCheck(
            name="58-Field Bidirectional Record Parity",
            status="PASS" if all_fields_match else "FAIL",
            source_val=f"{len(source_records)} records",
            destination_val=f"{field_match_count} matched",
            detail=f"All {len(source_records)} records match 100% field-for-field." if all_fields_match else f"{len(mismatched_ids)} records failed field parity.",
        )
    )

    financials_ok = (
        (pnl_diff_sum < FLOAT_COMPARISON_EPSILON)
        and (fees_diff_sum < FLOAT_COMPARISON_EPSILON)
        and (slip_diff_sum < FLOAT_COMPARISON_EPSILON)
    )
    checks.append(
        ReconciliationCheck(
            name="Financial Precision Parity (P&L/Fees)",
            status="PASS" if financials_ok else "FAIL",
            source_val="$0.00 drift",
            destination_val=f"P&L diff={pnl_diff_sum:.8f}, Fees diff={fees_diff_sum:.8f}",
            detail="Net P&L, fees, and slippage match to stored precision." if financials_ok else "Financial drift detected.",
        )
    )

    # 8. Counterfactual Semantics Integrity Check
    counterfactual_ok = True
    for src_rec in source_records:
        if not src_rec.is_approved:
            eval_e = db_eval_map.get(src_rec.signal_id)
            if eval_e:
                f_trade = next((t for t in eval_e.trades if t.portfolio_type == PORTFOLIO_TYPE_FILTERED), None)
                b_trade = next((t for t in eval_e.trades if t.portfolio_type == PORTFOLIO_TYPE_BASELINE), None)
                if not f_trade or f_trade.status != TRACKING_STATUS_REJECTED or f_trade.outcome != TRACKING_OUTCOME_REJECTED or f_trade.fill_price is not None:
                    counterfactual_ok = False
                    break
                if not b_trade or b_trade.status != src_rec.baseline_status or b_trade.outcome != src_rec.baseline_outcome:
                    counterfactual_ok = False
                    break

    checks.append(
        ReconciliationCheck(
            name="Counterfactual Semantics Integrity",
            status="PASS" if counterfactual_ok else "FAIL",
            source_val="Rejected status preserved",
            destination_val="FILTERED rejected, BASELINE intact",
            detail="Rejected signals never execute in FILTERED; BASELINE outcomes intact." if counterfactual_ok else "Violation of counterfactual semantics detected.",
        )
    )

    # Strictly require all checks to be 'PASS'
    overall_success = (len(checks) > 0) and all(c.status == "PASS" for c in checks)
    return ReconciliationResult(
        is_success=overall_success,
        checks=checks,
        mismatched_records=mismatched_ids,
    )


def reconcile_migration(
    source_records: Sequence[ForwardTrackedRecord],
    source_settings: Mapping[str, Any],
    engine: Engine,
    expected_source_sha256: str,
    source_path: Path,
) -> ReconciliationResult:
    """Backwards-compatible wrapper reconciling against a committed engine."""
    with session_scope(engine) as session:
        return reconcile_session(
            session=session,
            source_records=source_records,
            source_settings=source_settings,
            expected_source_sha256=expected_source_sha256,
            source_path=source_path,
        )


# ==============================================================================
# Migration Orchestration
# ==============================================================================

def migrate(
    source_path: str | Path,
    destination_path: str | Path,
    *,
    dry_run: bool = True,
    backup_dir: str | Path | None = None,
) -> MigrationReport:
    """Execute lossless migration from source JSON to SQLite database."""
    src = Path(source_path).resolve()
    dest = Path(destination_path).resolve()

    report = MigrationReport(
        source_path=src,
        destination_path=dest,
        is_dry_run=dry_run,
        is_success=False,
    )

    # 1. Path Safety Precondition
    if src == dest:
        report.failure_reason = f"Source and destination paths must not be identical: {src}"
        report.recovery_guidance = "Specify distinct paths for --source and --destination."
        return report

    # 2. Acquire StateFileLock to coordinate with scanner runner
    source_lock = StateFileLock(src)
    try:
        source_lock.acquire()
        report.source_locked = True
    except PortfolioLockError as lock_err:
        report.failure_reason = (
            f"Source state file is locked by another running process (lockfile '{source_lock.lock_path}'). "
            "Concurrent scanner execution detected. Migration halted safely to prevent state corruption."
        )
        report.recovery_guidance = (
            "Stop any running scanner instances accessing the source tracking file before attempting migration."
        )
        return report
    except Exception as exc:
        report.failure_reason = f"Could not acquire advisory lock on source file: {exc}"
        return report

    try:
        # 3. Preflight Validation
        preflight = validate_source_json(src)
        report.source_sha256_before = preflight.source_sha256
        report.schema_version = preflight.schema_version
        report.source_record_count = preflight.record_count
        report.preflight_errors = list(preflight.errors)

        if not preflight.is_valid:
            report.failure_reason = (
                f"Preflight validation failed: {preflight.errors[0]}"
                if preflight.errors
                else "Preflight validation failed."
            )
            report.recovery_guidance = "Inspect source JSON file and correct schema violations listed in preflight errors."
            return report

        # If Dry-Run: Exit cleanly here with zero disk writes
        if dry_run:
            report.is_success = True
            report.source_sha256_after = compute_file_sha256(src)
            report.source_hash_unaltered = (report.source_sha256_before == report.source_sha256_after)
            return report

        # 4. Verify Destination Is Unpopulated and Safe
        dest_ok, dest_msg, dest_pre_existed = verify_destination_is_unpopulated(dest)
        if not dest_ok:
            report.failure_reason = dest_msg
            report.destination_preserved = dest_pre_existed
            report.recovery_guidance = "Specify a new, unpopulated destination path or remove conflicting artifacts."
            return report

        # 5. Create and Verify Source Backup
        b_dir = Path(backup_dir).resolve() if backup_dir else src.parent / "backups"
        try:
            backup_path, backup_hash = create_source_backup(src, b_dir)
            report.backup_path = backup_path
            report.backup_verified = (backup_hash == report.source_sha256_before)
        except Exception as b_err:
            report.failure_reason = f"Backup creation failed: {b_err}"
            report.recovery_guidance = "Verify write permissions and disk space in the backup directory."
            return report

        # 6. Initialize Database Schema and Execute Atomic In-Transaction Import & Reconciliation
        engine: Engine | None = None
        session: Session | None = None
        created_dest_file = not dest_pre_existed
        commit_attempted = False

        try:
            engine = init_db(dest)
            report.schema_created = True

            session_factory = create_session_factory(engine)
            session = session_factory()
            session.begin()

            # Insert Migration Version Metadata
            migration_meta = SchemaMigration(
                version=1,
                migration_name="milestone3_lossless_json_migration",
                applied_at_utc=datetime.now(timezone.utc).isoformat(),
            )
            session.add(migration_meta)

            # Insert Simulation Settings
            sim_cfg = preflight.simulation_settings
            settings_entity = SimulationSettings(
                initial_capital=float(sim_cfg.get("initial_capital", 10000.0)),
                allocation_pct=float(sim_cfg.get("allocation_pct", 1.0)),
                fee_rate=float(sim_cfg.get("fee_rate", 0.001)),
                slippage_rate=float(sim_cfg.get("slippage_rate", 0.0005)),
                trade_notional_usd=float(sim_cfg.get("trade_notional_usd", 1000.0)),
                atr_multiplier_sl=float(sim_cfg["atr_multiplier_sl"]) if sim_cfg.get("atr_multiplier_sl") is not None else 1.5,
                atr_multiplier_tp=float(sim_cfg["atr_multiplier_tp"]) if sim_cfg.get("atr_multiplier_tp") is not None else 2.0,
                max_expiry_bars=int(sim_cfg.get("max_expiry_bars", 50)),
                conservative_same_candle=bool(sim_cfg.get("conservative_same_candle", True)),
                updated_at_utc=datetime.now(timezone.utc).isoformat(),
            )
            session.add(settings_entity)

            # Insert Signal Evaluations and Paper Trades
            for rec in preflight.validated_records:
                eval_model, f_trade, b_trade = record_to_models(rec)
                session.add(eval_model)

            # Flush all pending inserts to the database connection within transaction (WITHOUT COMMITTING)
            session.flush()

            # Step 6A: Check source hash immediately before reconciliation and commit
            current_source_hash = compute_file_sha256(src)
            report.source_sha256_after = current_source_hash
            report.source_hash_unaltered = (current_source_hash == report.source_sha256_before)
            if not report.source_hash_unaltered:
                raise SourceIntegrityError(
                    f"Source JSON hash changed during insertion! "
                    f"Initial={report.source_sha256_before}, Current={current_source_hash}."
                )

            # Step 6B: Perform mandatory reconciliation within the active, uncommitted session
            reconciliation = reconcile_session(
                session=session,
                source_records=preflight.validated_records,
                source_settings=preflight.simulation_settings,
                expected_source_sha256=report.source_sha256_before,
                source_path=src,
            )
            report.reconciliation = reconciliation

            if not reconciliation.is_success:
                raise ReconciliationError(
                    "Mandatory pre-commit reconciliation checks failed. Rolling back transaction."
                )

            # Tally counts from flushed session
            report.imported_evaluations_count = len(session.scalars(select(SignalEvaluation)).all())
            report.imported_filtered_trades_count = len(
                session.scalars(select(PaperTrade).where(PaperTrade.portfolio_type == PORTFOLIO_TYPE_FILTERED)).all()
            )
            report.imported_baseline_trades_count = len(
                session.scalars(select(PaperTrade).where(PaperTrade.portfolio_type == PORTFOLIO_TYPE_BASELINE)).all()
            )

            # Step 6C: COMMIT ONLY AFTER ALL INTEGRITY CHECKS PASS 100%
            commit_attempted = True
            session.commit()
            report.transaction_committed = True
            report.transaction_rolled_back = False
            report.transaction_state = "COMMITTED"
            report.is_success = True

        except Exception as imp_err:
            report.is_success = False
            report.transaction_committed = False

            rollback_confirmed = False
            if session is not None:
                try:
                    session.rollback()
                    rollback_confirmed = True
                except Exception as rb_err:
                    logger.warning("Error during session rollback: %s", rb_err)
                    rollback_confirmed = False

            if commit_attempted:
                # Commit was attempted but failed/errored; outcome cannot be established as cleanly rolled back
                report.transaction_state = "UNCERTAIN"
                report.transaction_rolled_back = False
                report.failure_reason = f"Exception occurred during commit: {imp_err}. Transaction outcome is UNCERTAIN."
                report.recovery_guidance = (
                    "Database commit was attempted but raised an exception; its outcome is uncertain. "
                    "Database file and sidecars are PRESERVED for read-only manual inspection. "
                    "Do NOT automatically retry migration until the destination database state is inspected."
                )
            elif rollback_confirmed:
                report.transaction_state = "ROLLED BACK"
                report.transaction_rolled_back = True
                report.failure_reason = f"Import aborted and transaction rolled back: {imp_err}"
                report.recovery_guidance = (
                    "Review failure details. If retrying, ensure source file is unmodified and destination path is clean."
                )
            else:
                # Commit was not attempted, but rollback failed
                report.transaction_state = "UNCERTAIN"
                report.transaction_rolled_back = False
                report.failure_reason = f"Import aborted and rollback failed: {imp_err}. Transaction outcome is UNCERTAIN."
                report.recovery_guidance = (
                    "Transaction rollback failed. Database state is uncertain; artifacts are PRESERVED for inspection."
                )

            # Close session and dispose engine before safe file cleanup
            if session is not None:
                try:
                    session.close()
                except Exception:
                    pass
                session = None

            if engine is not None:
                try:
                    engine.dispose()
                except Exception:
                    pass
                engine = None

            # Clean up destination artifacts ONLY IF:
            # 1. This migration attempt created the destination file (created_dest_file is True).
            # 2. Transaction outcome is confirmed ROLLED BACK (never delete when outcome is UNCERTAIN).
            if created_dest_file and report.transaction_state == "ROLLED BACK" and dest.exists():
                cleanup_res = _cleanup_destination_artifacts(dest)
                if cleanup_res.all_removed:
                    report.destination_cleaned_up = True
                    report.destination_preserved = False
                else:
                    report.destination_cleaned_up = False
                    report.destination_preserved = True
                    report.destination_partially_cleaned = len(cleanup_res.removed_files) > 0
                    rem_str = ", ".join(p.name for p in cleanup_res.remaining_files)
                    report.failure_reason += f" (Cleanup failed; remaining: {rem_str})"
                    report.recovery_guidance = (
                        f"Manual cleanup required. Remove remaining artifacts before retry: {rem_str}."
                    )
            else:
                report.destination_cleaned_up = False
                report.destination_preserved = True

            return report

        finally:
            if session is not None:
                try:
                    session.close()
                except Exception:
                    pass
            if engine is not None:
                try:
                    engine.dispose()
                except Exception:
                    pass

        return report

    finally:
        if source_lock.is_locked:
            try:
                source_lock.release()
            except Exception as rel_err:
                logger.warning("Error releasing source lock: %s", rel_err)


# ==============================================================================
# CLI Entry Point
# ==============================================================================

def main(argv: Sequence[str] | None = None) -> int:
    """CLI entry point for the lossless JSON-to-SQLite migration utility."""
    parser = argparse.ArgumentParser(
        description="Lossless JSON-to-SQLite Migration Utility for Forward Tracking Data."
    )
    parser.add_argument(
        "--source",
        type=str,
        default="forward_tracking_state.json",
        help="Path to authoritative source JSON state file (default: forward_tracking_state.json).",
    )
    parser.add_argument(
        "--destination",
        type=str,
        default="forward_tracking.db",
        help="Path to target SQLite database file (default: forward_tracking.db).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        default=True,
        help="Validate source schema and data without writing to destination (default: True).",
    )
    parser.add_argument(
        "--execute",
        action="store_true",
        default=False,
        help="Execute live migration transaction and write to destination database.",
    )
    parser.add_argument(
        "--backup-dir",
        type=str,
        default=None,
        help="Optional directory to store verified source JSON backups.",
    )

    args = parser.parse_args(argv)

    is_dry_run = not args.execute

    try:
        report = migrate(
            source_path=args.source,
            destination_path=args.destination,
            dry_run=is_dry_run,
            backup_dir=args.backup_dir,
        )
        print(report.format_report())
        return 0 if report.is_success else 1
    except Exception as exc:
        print(f"[FATAL ERROR]: Migration utility crashed: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
