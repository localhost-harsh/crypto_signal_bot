"""Forward-Validation Operations Protocol Audit Utility.

Provides deterministic, read-only pre-run and post-run audit procedures
for the forward paper-trading validation workflow using SQLite.

Guarantees:
- Strictly read-only connection to SQLite database (`mode=ro`).
- Collision-safe online hot backups: never overwrites or deletes existing backups.
- Dynamic per-symbol/timeframe closed-candle cursor validation.
- Persistent pre-run snapshot & post-run delta reconciliation across CLI boundaries.
- Verifies SHA-256 hash preservation of legacy JSON state.
- Executes SQLite `PRAGMA integrity_check` and `PRAGMA foreign_key_check`.
- Verifies table invariants (e.g. paper_trades count == 2 * signal_evaluations).
- Verifies trade accounting and isolation of rejected candidates.
- Safe resource cleanup using try/finally semantics throughout.
- Emits explicit PASS / BLOCKED readiness verdicts.
"""

from __future__ import annotations

import argparse
import datetime
import hashlib
import json
import os
import sqlite3
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping, Sequence

AUTHORITATIVE_JSON_HASH = "bf6f52e96ef3d0aa391f42b7bb23d204ee0af8d908973c4893e5634a846fcd72"
REVIEW_THRESHOLD_DAYS = 30
REVIEW_THRESHOLD_COMPLETED_TRADES = 100
DEFAULT_SNAPSHOT_PATH = Path("backups") / ".pre_run_snapshot.json"


@dataclass(frozen=True)
class AuditResult:
    """Immutable result of a protocol audit check."""

    check_name: str
    passed: bool
    details: str
    error: str | None = None


# ==============================================================================
# 1. Checksums, Integrity, and Foreign Keys (Strictly Read-Only)
# ==============================================================================

def verify_json_checksum(
    json_path: str | Path,
    expected_hash: str = AUTHORITATIVE_JSON_HASH,
) -> AuditResult:
    """Verify SHA-256 hash of authoritative legacy state JSON."""
    path = Path(json_path)
    if not path.exists():
        return AuditResult(
            check_name="Legacy JSON Checksum",
            passed=False,
            details=f"File not found: {path}",
            error="FILE_NOT_FOUND",
        )
    content = path.read_bytes()
    actual_hash = hashlib.sha256(content).hexdigest()
    if actual_hash != expected_hash:
        return AuditResult(
            check_name="Legacy JSON Checksum",
            passed=False,
            details=f"Hash mismatch: expected {expected_hash}, got {actual_hash}",
            error="HASH_MISMATCH",
        )
    return AuditResult(
        check_name="Legacy JSON Checksum",
        passed=True,
        details=f"SHA-256 verified: {actual_hash[:16]}...{actual_hash[-8:]}",
    )


def verify_sqlite_integrity(db_path: str | Path) -> AuditResult:
    """Verify SQLite database integrity using read-only URI mode."""
    path = Path(db_path)
    if not path.exists():
        return AuditResult(
            check_name="SQLite Database Integrity",
            passed=False,
            details=f"Database file not found: {path}",
            error="FILE_NOT_FOUND",
        )
    conn: sqlite3.Connection | None = None
    try:
        conn = sqlite3.connect(f"file:{path.resolve()}?mode=ro", uri=True)
        cursor = conn.cursor()
        rows = cursor.execute("PRAGMA integrity_check;").fetchall()
        results = [r[0] for r in rows]
        if results == ["ok"]:
            return AuditResult(
                check_name="SQLite Database Integrity",
                passed=True,
                details="PRAGMA integrity_check: ok",
            )
        return AuditResult(
            check_name="SQLite Database Integrity",
            passed=False,
            details=f"PRAGMA integrity_check failed: {results}",
            error="CORRUPT_DATABASE",
        )
    except Exception as exc:
        return AuditResult(
            check_name="SQLite Database Integrity",
            passed=False,
            details=f"Exception during integrity check: {exc}",
            error=type(exc).__name__,
        )
    finally:
        if conn is not None:
            conn.close()


def verify_sqlite_foreign_keys(db_path: str | Path) -> AuditResult:
    """Verify foreign key consistency in read-only mode."""
    path = Path(db_path)
    if not path.exists():
        return AuditResult(
            check_name="SQLite Foreign Key Check",
            passed=False,
            details=f"Database file not found: {path}",
            error="FILE_NOT_FOUND",
        )
    conn: sqlite3.Connection | None = None
    try:
        conn = sqlite3.connect(f"file:{path.resolve()}?mode=ro", uri=True)
        cursor = conn.cursor()
        violations = cursor.execute("PRAGMA foreign_key_check;").fetchall()
        if not violations:
            return AuditResult(
                check_name="SQLite Foreign Key Check",
                passed=True,
                details="PRAGMA foreign_key_check: 0 violations",
            )
        return AuditResult(
            check_name="SQLite Foreign Key Check",
            passed=False,
            details=f"Foreign key violations detected: {violations}",
            error="FK_VIOLATIONS",
        )
    except Exception as exc:
        return AuditResult(
            check_name="SQLite Foreign Key Check",
            passed=False,
            details=f"Exception during FK check: {exc}",
            error=type(exc).__name__,
        )
    finally:
        if conn is not None:
            conn.close()


def get_table_counts(db_path: str | Path) -> dict[str, int]:
    """Retrieve row counts for all database tables in read-only mode."""
    path = Path(db_path)
    conn = sqlite3.connect(f"file:{path.resolve()}?mode=ro", uri=True)
    try:
        cursor = conn.cursor()
        tables = [r[0] for r in cursor.execute("SELECT name FROM sqlite_master WHERE type='table';").fetchall()]
        counts = {}
        for t in sorted(tables):
            cnt = cursor.execute(f"SELECT COUNT(*) FROM {t};").fetchone()[0]
            counts[t] = cnt
        return counts
    finally:
        conn.close()


# ==============================================================================
# 2. Database Invariants (Structural & Accounting Isolation)
# ==============================================================================

def verify_database_invariants(db_path: str | Path) -> list[AuditResult]:
    """Verify structural and accounting invariants across signal evaluations and paper trades."""
    path = Path(db_path)
    conn = sqlite3.connect(f"file:{path.resolve()}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    results: list[AuditResult] = []

    try:
        cursor = conn.cursor()

        # Invariant 1: Exactly 2 paper trades per signal evaluation (1 FILTERED, 1 BASELINE)
        se_count = cursor.execute("SELECT COUNT(*) FROM signal_evaluations;").fetchone()[0]
        pt_count = cursor.execute("SELECT COUNT(*) FROM paper_trades;").fetchone()[0]
        ratio_ok = (pt_count == 2 * se_count)
        results.append(AuditResult(
            check_name="Trade Pairing Invariant",
            passed=ratio_ok,
            details=f"signal_evaluations={se_count}, paper_trades={pt_count} (ratio: {pt_count}/{se_count*2 if se_count else 0})",
            error="UNPAIRED_TRADES" if not ratio_ok else None,
        ))

        # Invariant 2: Unique portfolio pairing (no duplicate FILTERED or BASELINE for same signal)
        dups = cursor.execute("""
            SELECT signal_id, portfolio_type, COUNT(*)
            FROM paper_trades
            GROUP BY signal_id, portfolio_type
            HAVING COUNT(*) > 1;
        """).fetchall()
        results.append(AuditResult(
            check_name="Unique Portfolio Pairing",
            passed=(len(dups) == 0),
            details="No duplicate (signal_id, portfolio_type) pairs" if not dups else f"Duplicates found: {len(dups)}",
            error="DUPLICATE_PORTFOLIO_PAIRING" if dups else None,
        ))

        # Invariant 3: Rejected FILTERED records must have NULL fill, NULL net PnL, 0 bars observed
        bad_rejected = cursor.execute("""
            SELECT id, signal_id, fill_price, net_pnl, bars_observed
            FROM paper_trades
            WHERE portfolio_type = 'FILTERED' AND status = 'REJECTED'
              AND (fill_price IS NOT NULL OR net_pnl IS NOT NULL OR bars_observed > 0);
        """).fetchall()
        results.append(AuditResult(
            check_name="Rejected Record Isolation",
            passed=(len(bad_rejected) == 0),
            details="All rejected filtered records have NULL execution data" if not bad_rejected else f"Contaminated records: {len(bad_rejected)}",
            error="CONTAMINATED_REJECTED_RECORD" if bad_rejected else None,
        ))

        # Invariant 4: Resolved trades accounting check (net_pnl == round(gross_pnl - fees_paid, 2))
        accounting_mismatches = cursor.execute("""
            SELECT id, signal_id, gross_pnl, fees_paid, net_pnl,
                   ROUND(gross_pnl - fees_paid, 2) AS expected_net
            FROM paper_trades
            WHERE status = 'RESOLVED'
              AND net_pnl IS NOT NULL
              AND ROUND(net_pnl, 2) != ROUND(gross_pnl - fees_paid, 2);
        """).fetchall()
        results.append(AuditResult(
            check_name="Realized Accounting Consistency",
            passed=(len(accounting_mismatches) == 0),
            details="All resolved trades satisfy net_pnl = round(gross_pnl - fees_paid, 2)" if not accounting_mismatches else f"Accounting mismatches: {len(accounting_mismatches)}",
            error="ACCOUNTING_MISMATCH" if accounting_mismatches else None,
        ))

    finally:
        conn.close()

    return results


# ==============================================================================
# 3. Collision-Safe Online Hot Backup
# ==============================================================================

def create_online_hot_backup(
    db_path: str | Path,
    backup_dir: str | Path = "backups",
    prefix: str = "forward_tracking_pre_run",
) -> Path:
    """Create an online hot backup using SQLite Backup API with collision prevention.

    Guarantees:
    - Never silently overwrites an existing backup.
    - Appends an incremental counter if invoked within the same second.
    - Connects to source database strictly in read-only mode (`mode=ro`).
    - Produces a single-file, standalone SQLite database.
    """
    src_path = Path(db_path)
    b_dir = Path(backup_dir)
    b_dir.mkdir(parents=True, exist_ok=True)

    now_utc = datetime.datetime.now(datetime.timezone.utc)
    base_ts = now_utc.strftime("%Y%m%d_%H%M%S")
    candidate_path = b_dir / f"{prefix}_{base_ts}.db"

    # Collision-safe resolution: never overwrite an existing backup
    if candidate_path.exists():
        counter = 1
        while candidate_path.exists():
            candidate_path = b_dir / f"{prefix}_{base_ts}_{counter}.db"
            counter += 1

    dst_path = candidate_path

    src_conn: sqlite3.Connection | None = None
    dst_conn: sqlite3.Connection | None = None
    try:
        src_conn = sqlite3.connect(f"file:{src_path.resolve()}?mode=ro", uri=True)
        dst_conn = sqlite3.connect(dst_path)
        src_conn.backup(dst_conn)
    finally:
        if dst_conn is not None:
            dst_conn.close()
        if src_conn is not None:
            src_conn.close()

    return dst_path


# ==============================================================================
# 4. Dynamic Closed-Candle Cursor Validation
# ==============================================================================

def get_candle_cursor(
    db_path: str | Path,
    symbol: str | None = None,
    timeframe: str | None = None,
) -> dict[str, Any]:
    """Retrieve dynamic closed-candle cursor per symbol and timeframe.

    Important:
    - Does NOT use global MAX(candle_close_time) across mixed symbols/timeframes.
    - Accurately reports the latest stored decision candle close timestamp for the target (symbol, timeframe).
    - An eligible next candle must have close_time > stored_cursor and is_closed == True.
    """
    path = Path(db_path)
    conn = sqlite3.connect(f"file:{path.resolve()}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row

    try:
        cursor = conn.cursor()

        # All distinct (symbol, timeframe) cursors stored in DB
        rows = cursor.execute("""
            SELECT symbol, timeframe, MAX(candle_close_time) as max_close, COUNT(*) as signal_count
            FROM signal_evaluations
            GROUP BY symbol, timeframe
            ORDER BY symbol, timeframe;
        """).fetchall()

        cursors_by_pair: dict[str, dict[str, Any]] = {}
        for r in rows:
            sym = r["symbol"]
            tf = r["timeframe"]
            key = f"{sym}_{tf}"
            c_close = r["max_close"]
            dt_utc = datetime.datetime.fromtimestamp(c_close / 1000.0, tz=datetime.timezone.utc).isoformat() if c_close else None
            cursors_by_pair[key] = {
                "symbol": sym,
                "timeframe": tf,
                "last_candle_close_time_ms": c_close,
                "last_candle_close_time_utc": dt_utc,
                "stored_evaluations_count": r["signal_count"],
            }

        target_key = f"{symbol.upper()}_{timeframe.lower()}" if (symbol and timeframe) else None
        target_cursor = cursors_by_pair.get(target_key) if target_key else None

        return {
            "target_pair": target_key,
            "target_cursor": target_cursor,
            "all_stored_cursors": cursors_by_pair,
            "total_pairs_tracked": len(cursors_by_pair),
        }
    finally:
        conn.close()


# ==============================================================================
# 5. Persistent Pre-Run / Post-Run State Reconciliation
# ==============================================================================

def create_pre_run_snapshot(
    db_path: str | Path,
    json_path: str | Path,
    snapshot_path: str | Path = DEFAULT_SNAPSHOT_PATH,
) -> Path:
    """Create an atomic, isolated protocol-state snapshot before scanner execution."""
    db_p = Path(db_path).resolve()
    json_p = Path(json_path).resolve()
    snap_p = Path(snapshot_path).resolve()
    snap_p.parent.mkdir(parents=True, exist_ok=True)

    # Read-only extraction
    counts = get_table_counts(db_p)
    json_hash = hashlib.sha256(json_p.read_bytes()).hexdigest() if json_p.exists() else None

    conn = sqlite3.connect(f"file:{db_p}?mode=ro", uri=True)
    try:
        cursor = conn.cursor()
        se_count = cursor.execute("SELECT COUNT(*) FROM signal_evaluations;").fetchone()[0]
        pt_count = cursor.execute("SELECT COUNT(*) FROM paper_trades;").fetchone()[0]
        open_count = cursor.execute("SELECT COUNT(*) FROM paper_trades WHERE status IN ('ACTIVE', 'PENDING_FILL');").fetchone()[0]
        resolved_count = cursor.execute("SELECT COUNT(*) FROM paper_trades WHERE status IN ('RESOLVED', 'EXPIRED');").fetchone()[0]
        rejected_count = cursor.execute("SELECT COUNT(*) FROM paper_trades WHERE status = 'REJECTED';").fetchone()[0]

        # Extract list of existing trade IDs and their portfolio types for delta verification
        trade_ids = [
            {"id": r[0], "signal_id": r[1], "portfolio_type": r[2], "status": r[3]}
            for r in cursor.execute("SELECT id, signal_id, portfolio_type, status FROM paper_trades ORDER BY id;").fetchall()
        ]
    finally:
        conn.close()

    snapshot_data = {
        "snapshot_version": "1.0",
        "created_at_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "database_identity": {
            "path": str(db_p),
            "size_bytes": db_p.stat().st_size if db_p.exists() else 0,
        },
        "json_state_hash": json_hash,
        "table_counts": counts,
        "signal_evaluations_count": se_count,
        "paper_trades_count": pt_count,
        "open_trades_count": open_count,
        "resolved_trades_count": resolved_count,
        "rejected_trades_count": rejected_count,
        "existing_trade_ids": [t["id"] for t in trade_ids],
    }

    # Write atomically via temporary file
    tmp_snap = snap_p.with_suffix(".tmp")
    tmp_snap.write_text(json.dumps(snapshot_data, indent=2), encoding="utf-8")
    tmp_snap.replace(snap_p)

    return snap_p


def load_and_validate_snapshot(
    snapshot_path: str | Path,
    expected_db_path: str | Path,
) -> dict[str, Any]:
    """Load and validate protocol snapshot integrity and database identity."""
    snap_p = Path(snapshot_path)
    if not snap_p.exists():
        raise FileNotFoundError(f"Protocol snapshot file not found: {snap_p}")

    data = json.loads(snap_p.read_text(encoding="utf-8"))

    # Validate database identity
    expected_canonical = str(Path(expected_db_path).resolve())
    recorded_path = data.get("database_identity", {}).get("path")
    if recorded_path and recorded_path != expected_canonical:
        raise ValueError(
            f"Snapshot database identity mismatch: snapshot recorded '{recorded_path}', "
            f"current target is '{expected_canonical}'."
        )

    return data


# ==============================================================================
# 6. Sample Size & Duration Progress Tracking
# ==============================================================================

def compute_sample_and_duration_progress(db_path: str | Path) -> dict[str, Any]:
    """Calculate sample size, completed trade counts, and elapsed calendar days."""
    path = Path(db_path)
    conn = sqlite3.connect(f"file:{path.resolve()}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row

    try:
        cursor = conn.cursor()

        # Time span from signal_evaluations
        time_row = cursor.execute("""
            SELECT MIN(candle_close_time) as min_t, MAX(candle_close_time) as max_t, COUNT(*) as cnt
            FROM signal_evaluations;
        """).fetchone()

        min_t = time_row["min_t"]
        max_t = time_row["max_t"]
        eval_cnt = time_row["cnt"]

        if min_t and max_t and max_t > min_t:
            elapsed_days = (max_t - min_t) / (86_400 * 1000.0)
        else:
            elapsed_days = 0.0

        def get_portfolio_stats(port_type: str) -> dict[str, Any]:
            rows = cursor.execute("""
                SELECT status, outcome, net_pnl
                FROM paper_trades
                WHERE portfolio_type = ?;
            """, (port_type,)).fetchall()

            completed = 0
            wins = 0
            losses = 0
            breakeven = 0
            unknown_pnl = 0
            net_pnl = 0.0
            active = 0
            pending = 0
            rejected = 0

            for r in rows:
                st = r["status"]
                pnl = r["net_pnl"]
                if st in ("RESOLVED", "EXPIRED"):
                    if pnl is not None:
                        completed += 1
                        net_pnl += pnl
                        if pnl > 0.0:
                            wins += 1
                        elif pnl < 0.0:
                            losses += 1
                        else:
                            breakeven += 1
                    else:
                        unknown_pnl += 1
                elif st == "ACTIVE":
                    active += 1
                elif st == "PENDING_FILL":
                    pending += 1
                elif st == "REJECTED":
                    rejected += 1

            return {
                "completed_trades": completed,
                "winning_trades": wins,
                "losing_trades": losses,
                "breakeven_trades": breakeven,
                "unknown_pnl_trades": unknown_pnl,
                "active_trades": active,
                "pending_fill_trades": pending,
                "rejected_trades": rejected,
                "net_pnl": round(net_pnl, 2),
                "win_rate_pct": round(wins / completed * 100.0, 2) if completed > 0 else None,
            }

        filtered_stats = get_portfolio_stats("FILTERED")
        baseline_stats = get_portfolio_stats("BASELINE")

        return {
            "evaluation_count": eval_cnt,
            "elapsed_calendar_days": round(elapsed_days, 2),
            "target_calendar_days": REVIEW_THRESHOLD_DAYS,
            "calendar_days_remaining": max(0.0, round(REVIEW_THRESHOLD_DAYS - elapsed_days, 2)),
            "target_completed_trades": REVIEW_THRESHOLD_COMPLETED_TRADES,
            "filtered_portfolio": filtered_stats,
            "baseline_portfolio": baseline_stats,
            "is_review_ready": (
                elapsed_days >= REVIEW_THRESHOLD_DAYS
                and filtered_stats["completed_trades"] >= REVIEW_THRESHOLD_COMPLETED_TRADES
                and baseline_stats["completed_trades"] >= REVIEW_THRESHOLD_COMPLETED_TRADES
            ),
        }
    finally:
        conn.close()


# ==============================================================================
# 7. Audit Orchestration: Pre-Run and Post-Run Pipelines
# ==============================================================================

def run_pre_run_audit(
    db_path: str | Path = "forward_tracking.db",
    json_path: str | Path = "forward_tracking_state.json",
    backup_dir: str | Path = "backups",
    snapshot_path: str | Path = DEFAULT_SNAPSHOT_PATH,
    create_backup: bool = True,
    create_snapshot: bool = True,
    expected_json_hash: str = AUTHORITATIVE_JSON_HASH,
) -> tuple[bool, list[AuditResult], Path | None, Path | None]:
    """Execute complete read-only pre-run audit suite, collision-safe hot backup, and atomic snapshot."""
    results: list[AuditResult] = []

    # 1. JSON state hash
    results.append(verify_json_checksum(json_path, expected_hash=expected_json_hash))

    # 2. SQLite integrity
    results.append(verify_sqlite_integrity(db_path))

    # 3. Foreign keys
    results.append(verify_sqlite_foreign_keys(db_path))

    # 4. Invariants
    results.extend(verify_database_invariants(db_path))

    # 5. Collision-safe hot backup
    backup_path: Path | None = None
    if create_backup and all(r.passed for r in results):
        try:
            backup_path = create_online_hot_backup(db_path, backup_dir=backup_dir)
            # Verify backup integrity
            b_integ = verify_sqlite_integrity(backup_path)
            b_fk = verify_sqlite_foreign_keys(backup_path)
            if b_integ.passed and b_fk.passed:
                results.append(AuditResult(
                    check_name="Pre-Run Hot Backup",
                    passed=True,
                    details=f"Created & verified backup: {backup_path}",
                ))
            else:
                results.append(AuditResult(
                    check_name="Pre-Run Hot Backup",
                    passed=False,
                    details=f"Backup failed verification: {b_integ.details}, {b_fk.details}",
                    error="BACKUP_VERIFICATION_FAILED",
                ))
        except Exception as exc:
            results.append(AuditResult(
                check_name="Pre-Run Hot Backup",
                passed=False,
                details=f"Failed to create hot backup: {exc}",
                error=type(exc).__name__,
            ))

    # 6. Atomic pre-run snapshot creation
    snap_out: Path | None = None
    if create_snapshot and all(r.passed for r in results):
        try:
            snap_out = create_pre_run_snapshot(db_path, json_path, snapshot_path=snapshot_path)
            results.append(AuditResult(
                check_name="Pre-Run State Snapshot",
                passed=True,
                details=f"Saved atomic snapshot: {snap_out}",
            ))
        except Exception as exc:
            results.append(AuditResult(
                check_name="Pre-Run State Snapshot",
                passed=False,
                details=f"Failed to save snapshot: {exc}",
                error=type(exc).__name__,
            ))

    all_passed = all(r.passed for r in results)
    return all_passed, results, backup_path, snap_out


def run_post_run_audit(
    db_path: str | Path = "forward_tracking.db",
    json_path: str | Path = "forward_tracking_state.json",
    snapshot_path: str | Path = DEFAULT_SNAPSHOT_PATH,
    expected_json_hash: str = AUTHORITATIVE_JSON_HASH,
) -> tuple[bool, list[AuditResult]]:
    """Execute complete post-run audit suite comparing deltas against pre-run snapshot."""
    results: list[AuditResult] = []

    # 1. Verify JSON hash was preserved
    results.append(verify_json_checksum(json_path, expected_hash=expected_json_hash))

    # 2. SQLite integrity
    results.append(verify_sqlite_integrity(db_path))

    # 3. Foreign keys
    results.append(verify_sqlite_foreign_keys(db_path))

    # 4. Database invariants across all records
    results.extend(verify_database_invariants(db_path))

    # 5. Snapshot reconciliation and delta checks
    snap_p = Path(snapshot_path)
    if snap_p.exists():
        try:
            snapshot = load_and_validate_snapshot(snap_p, expected_db_path=db_path)
            current_counts = get_table_counts(db_path)

            pre_se = snapshot.get("signal_evaluations_count", 0)
            pre_pt = snapshot.get("paper_trades_count", 0)
            cur_se = current_counts.get("signal_evaluations", 0)
            cur_pt = current_counts.get("paper_trades", 0)

            se_delta = cur_se - pre_se
            pt_delta = cur_pt - pre_pt

            # Invariant: each new evaluation must create exactly 2 paper trades (1 Filtered, 1 Baseline)
            delta_ok = (pt_delta == 2 * se_delta) and (se_delta >= 0)
            results.append(AuditResult(
                check_name="Snapshot Delta Reconciliation",
                passed=delta_ok,
                details=f"Delta evaluations: +{se_delta}, Delta paper trades: +{pt_delta}",
                error="INVALID_DELTA_RATIO" if not delta_ok else None,
            ))

            # Verify no existing trade IDs were deleted or re-keyed
            existing_ids = set(snapshot.get("existing_trade_ids", []))
            conn = sqlite3.connect(f"file:{Path(db_path).resolve()}?mode=ro", uri=True)
            try:
                current_ids = {r[0] for r in conn.execute("SELECT id FROM paper_trades;").fetchall()}
                missing_ids = existing_ids - current_ids
                results.append(AuditResult(
                    check_name="Existing Records Persistence",
                    passed=(len(missing_ids) == 0),
                    details=f"All {len(existing_ids)} pre-run trade IDs preserved" if not missing_ids else f"Missing trade IDs: {missing_ids}",
                    error="DELETED_OR_MUTATED_RECORDS" if missing_ids else None,
                ))
            finally:
                conn.close()

        except Exception as exc:
            results.append(AuditResult(
                check_name="Snapshot Delta Reconciliation",
                passed=False,
                details=f"Failed to reconcile snapshot: {exc}",
                error=type(exc).__name__,
            ))
    else:
        results.append(AuditResult(
            check_name="Snapshot Delta Reconciliation",
            passed=True,
            details=f"Notice: No snapshot found at {snap_p}. Evaluated global invariants only.",
        ))

    all_passed = all(r.passed for r in results)
    return all_passed, results


# ==============================================================================
# 8. Command-Line Entry Point
# ==============================================================================

def main() -> int:
    """CLI interface for forward-validation protocol audit utility."""
    parser = argparse.ArgumentParser(
        description="Forward-Validation Operations Protocol Audit Utility (Strictly Read-Only on Target DB)"
    )
    parser.add_argument("--db", default="forward_tracking.db", help="SQLite database path (default: forward_tracking.db)")
    parser.add_argument("--json-file", default="forward_tracking_state.json", help="Authoritative JSON file path")
    parser.add_argument("--pre-run", action="store_true", help="Execute pre-run audit, collision-safe hot backup, & atomic snapshot")
    parser.add_argument("--post-run", action="store_true", help="Execute post-run audit & snapshot delta verification")
    parser.add_argument("--summary", action="store_true", help="Display forward-validation progress and sample sizes")
    parser.add_argument("--cursor", action="store_true", help="Display dynamic closed-candle cursor for symbols/timeframes")
    parser.add_argument("--symbol", default=None, help="Target symbol for cursor check (e.g. BTCUSDT)")
    parser.add_argument("--timeframe", default=None, help="Target timeframe for cursor check (e.g. 1h)")
    parser.add_argument("--no-backup", action="store_true", help="Skip hot backup creation in pre-run")
    parser.add_argument("--snapshot-file", default=str(DEFAULT_SNAPSHOT_PATH), help="Path for pre-run snapshot JSON")

    args = parser.parse_args()

    if not (args.pre_run or args.post_run or args.summary or args.cursor):
        parser.print_help()
        return 1

    print("=" * 72)
    print("  CRYPTO SIGNAL BOT — FORWARD-VALIDATION PROTOCOL AUDIT")
    print("=" * 72)
    print(f"Target Database:    {args.db}")
    print(f"Authoritative JSON: {args.json_file}")
    print(f"Timestamp (UTC):    {datetime.datetime.now(datetime.timezone.utc).isoformat()}")
    print("-" * 72)

    overall_pass = True

    if args.cursor:
        print("\n>>> DYNAMIC CLOSED-CANDLE CURSOR STATUS:")
        cursor_info = get_candle_cursor(args.db, symbol=args.symbol, timeframe=args.timeframe)
        if cursor_info["target_cursor"]:
            tc = cursor_info["target_cursor"]
            print(f"  Target Pair: {tc['symbol']} ({tc['timeframe']})")
            print(f"    - Last Stored Candle Close: {tc['last_candle_close_time_ms']} ({tc['last_candle_close_time_utc']})")
            print(f"    - Stored Evaluations:       {tc['stored_evaluations_count']}")
            print(f"    - Next Scan Requirement:    Exchange candle MUST be closed with close_time > {tc['last_candle_close_time_ms']}.")
        else:
            if args.symbol and args.timeframe:
                print(f"  Notice: No prior records stored for {args.symbol}_{args.timeframe}. Any closed candle will be initial.")
            print(f"  Total Tracked Symbol/Timeframe Pairs: {cursor_info['total_pairs_tracked']}")
            for k, v in cursor_info["all_stored_cursors"].items():
                print(f"    - {k}: last_close={v['last_candle_close_time_ms']} ({v['last_candle_close_time_utc']}) | evals={v['stored_evaluations_count']}")

    if args.pre_run:
        print("\n>>> EXECUTING PRE-RUN SAFETY AUDIT & ATOMIC SNAPSHOT...")
        passed, results, backup, snapshot = run_pre_run_audit(
            db_path=args.db,
            json_path=args.json_file,
            snapshot_path=args.snapshot_file,
            create_backup=not args.no_backup,
        )
        for r in results:
            status = "PASS" if r.passed else "FAIL"
            print(f"  [{status}] {r.check_name}: {r.details}")
        if not passed:
            overall_pass = False
        else:
            counts = get_table_counts(args.db)
            print(f"\n  Pre-run table counts: {counts}")

    if args.post_run:
        print("\n>>> EXECUTING POST-RUN INTEGRITY & DELTA AUDIT...")
        passed, results = run_post_run_audit(
            db_path=args.db,
            json_path=args.json_file,
            snapshot_path=args.snapshot_file,
        )
        for r in results:
            status = "PASS" if r.passed else "FAIL"
            print(f"  [{status}] {r.check_name}: {r.details}")
        if not passed:
            overall_pass = False

    if args.summary:
        print("\n>>> FORWARD-VALIDATION PROGRESS & SAMPLE-SIZE TRACKING:")
        stats = compute_sample_and_duration_progress(args.db)
        print(f"  Total Evaluations:       {stats['evaluation_count']}")
        print(f"  Elapsed Duration:        {stats['elapsed_calendar_days']} / {stats['target_calendar_days']} calendar days (Remaining: {stats['calendar_days_remaining']} days)")
        print(f"  Filtered Portfolio:      Completed={stats['filtered_portfolio']['completed_trades']} / {stats['target_completed_trades']} target | WinRate={stats['filtered_portfolio']['win_rate_pct']}% | Net PnL=${stats['filtered_portfolio']['net_pnl']}")
        print(f"  Baseline Portfolio:      Completed={stats['baseline_portfolio']['completed_trades']} / {stats['target_completed_trades']} target | WinRate={stats['baseline_portfolio']['win_rate_pct']}% | Net PnL=${stats['baseline_portfolio']['net_pnl']}")
        print(f"  Formal Review Status:    {'READY' if stats['is_review_ready'] else 'PROVISIONAL (Insufficient sample size/duration)'}")

    print("\n" + "=" * 72)
    verdict = "PASS — SAFE FOR OPERATION" if overall_pass else "BLOCKED — AUDIT FAILURE"
    print(f"FINAL AUDIT VERDICT: {verdict}")
    print("=" * 72)

    return 0 if overall_pass else 1


if __name__ == "__main__":
    sys.exit(main())
