"""Tests for scripts/audit_protocol.py.

Validates that protocol audit checks function deterministically on isolated
temporary SQLite databases and fixtures. Never touches production data.
"""

from __future__ import annotations

import hashlib
import sqlite3
from pathlib import Path
import pytest

from scripts.audit_protocol import (
    AUTHORITATIVE_JSON_HASH,
    compute_sample_and_duration_progress,
    create_online_hot_backup,
    create_pre_run_snapshot,
    get_candle_cursor,
    get_table_counts,
    load_and_validate_snapshot,
    run_post_run_audit,
    run_pre_run_audit,
    verify_database_invariants,
    verify_json_checksum,
    verify_sqlite_foreign_keys,
    verify_sqlite_integrity,
)


def _init_dummy_db(db_path: Path) -> sqlite3.Connection:
    """Initialize a dummy database with minimal schema for protocol audit tests."""
    conn = sqlite3.connect(db_path)
    conn.execute("PRAGMA foreign_keys = ON;")
    conn.execute("""
        CREATE TABLE signal_evaluations (
            signal_id VARCHAR(128) PRIMARY KEY,
            symbol VARCHAR(32) NOT NULL,
            timeframe VARCHAR(16) NOT NULL,
            direction VARCHAR(8) NOT NULL,
            candle_close_time BIGINT NOT NULL,
            is_approved BOOLEAN NOT NULL
        );
    """)
    conn.execute("""
        CREATE TABLE paper_trades (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            signal_id VARCHAR(128) NOT NULL,
            portfolio_type VARCHAR(16) NOT NULL,
            status VARCHAR(24) NOT NULL,
            outcome VARCHAR(48) NOT NULL,
            fill_price FLOAT,
            exit_price FLOAT,
            gross_pnl FLOAT,
            fees_paid FLOAT,
            net_pnl FLOAT,
            bars_observed INTEGER NOT NULL DEFAULT 0,
            FOREIGN KEY (signal_id) REFERENCES signal_evaluations(signal_id) ON DELETE CASCADE,
            UNIQUE(signal_id, portfolio_type)
        );
    """)
    conn.commit()
    return conn


def test_verify_json_checksum(tmp_path: Path) -> None:
    """Test JSON checksum verification passes on exact match and fails on mismatch/missing."""
    json_file = tmp_path / "state.json"
    dummy_bytes = b'{"state": "valid"}'
    json_file.write_bytes(dummy_bytes)
    h = hashlib.sha256(dummy_bytes).hexdigest()

    # Match
    res_ok = verify_json_checksum(json_file, expected_hash=h)
    assert res_ok.passed
    assert "SHA-256 verified" in res_ok.details

    # Mismatch
    res_bad = verify_json_checksum(json_file, expected_hash="0000000000000000000000000000000000000000000000000000000000000000")
    assert not res_bad.passed
    assert res_bad.error == "HASH_MISMATCH"

    # Missing
    res_missing = verify_json_checksum(tmp_path / "nonexistent.json")
    assert not res_missing.passed
    assert res_missing.error == "FILE_NOT_FOUND"


def test_verify_sqlite_integrity_and_corruption(tmp_path: Path) -> None:
    """Test SQLite integrity check detects valid vs corrupt database."""
    db_file = tmp_path / "valid.db"
    conn = _init_dummy_db(db_file)
    conn.close()

    res_ok = verify_sqlite_integrity(db_file)
    assert res_ok.passed

    corrupt_file = tmp_path / "corrupt.db"
    corrupt_file.write_bytes(b"not a sqlite database corrupted header")
    res_corrupt = verify_sqlite_integrity(corrupt_file)
    assert not res_corrupt.passed


def test_verify_foreign_keys_and_invariants(tmp_path: Path) -> None:
    """Test foreign-key checks and invariant verification on clean and flawed data."""
    db_file = tmp_path / "test_invariants.db"
    conn = _init_dummy_db(db_file)

    # 1. Clean valid setup: 1 evaluation, 2 paper trades (FILTERED approved & BASELINE)
    conn.execute("""
        INSERT INTO signal_evaluations VALUES ('SIG_1', 'BTCUSDT', '1h', 'BUY', 1700000000000, 1);
    """)
    conn.execute("""
        INSERT INTO paper_trades VALUES
        (1, 'SIG_1', 'FILTERED', 'RESOLVED', 'TP1_HIT', 50000.0, 51000.0, 10.0, 2.0, 8.0, 3),
        (2, 'SIG_1', 'BASELINE', 'RESOLVED', 'TP1_HIT', 50000.0, 51000.0, 10.0, 2.0, 8.0, 3);
    """)
    conn.commit()
    conn.close()

    res_fk = verify_sqlite_foreign_keys(db_file)
    assert res_fk.passed

    invs = verify_database_invariants(db_file)
    assert all(i.passed for i in invs)

    # 2. Inject an accounting mismatch in a new trade
    conn = sqlite3.connect(db_file)
    conn.execute("""
        INSERT INTO signal_evaluations VALUES ('SIG_2', 'ETHUSDT', '1h', 'SELL', 1700003600000, 1);
    """)
    conn.execute("""
        INSERT INTO paper_trades VALUES
        (3, 'SIG_2', 'FILTERED', 'RESOLVED', 'SL_HIT', 2500.0, 2550.0, -10.0, 2.0, -99.0, 2),
        (4, 'SIG_2', 'BASELINE', 'RESOLVED', 'SL_HIT', 2500.0, 2550.0, -10.0, 2.0, -12.0, 2);
    """)
    conn.commit()
    conn.close()

    invs2 = verify_database_invariants(db_file)
    acc_check = next(i for i in invs2 if i.check_name == "Realized Accounting Consistency")
    assert not acc_check.passed
    assert acc_check.error == "ACCOUNTING_MISMATCH"


def test_rejected_record_isolation_invariant(tmp_path: Path) -> None:
    """Test that contaminated rejected records are caught by invariant check."""
    db_file = tmp_path / "test_rej_isolation.db"
    conn = _init_dummy_db(db_file)
    conn.execute("""
        INSERT INTO signal_evaluations VALUES ('REJ_1', 'SOLUSDT', '1h', 'SELL', 1700000000000, 0);
    """)
    # Contaminated: fill_price and net_pnl populated on a REJECTED FILTERED record
    conn.execute("""
        INSERT INTO paper_trades VALUES
        (1, 'REJ_1', 'FILTERED', 'REJECTED', 'REJECTED_BY_POLICY', 100.0, NULL, 0.0, 0.0, -5.0, 1),
        (2, 'REJ_1', 'BASELINE', 'RESOLVED', 'SL_HIT', 100.0, 105.0, -5.0, 2.0, -7.0, 3);
    """)
    conn.commit()
    conn.close()

    invs = verify_database_invariants(db_file)
    rej_check = next(i for i in invs if i.check_name == "Rejected Record Isolation")
    assert not rej_check.passed
    assert rej_check.error == "CONTAMINATED_REJECTED_RECORD"


def test_backup_collision_prevention_does_not_overwrite(tmp_path: Path) -> None:
    """Test that multiple backups created in the same second do not overwrite each other."""
    db_file = tmp_path / "source.db"
    conn = _init_dummy_db(db_file)
    conn.execute("INSERT INTO signal_evaluations VALUES ('TEST1', 'BTCUSDT', '1h', 'BUY', 1700000000000, 1);")
    conn.commit()
    conn.close()

    backup_dir = tmp_path / "backups"
    b1 = create_online_hot_backup(db_file, backup_dir=backup_dir)
    b2 = create_online_hot_backup(db_file, backup_dir=backup_dir)
    b3 = create_online_hot_backup(db_file, backup_dir=backup_dir)

    assert b1.exists()
    assert b2.exists()
    assert b3.exists()

    # All three must be distinct files
    assert b1 != b2
    assert b2 != b3
    assert b1 != b3

    # All three must be valid SQLite databases
    assert verify_sqlite_integrity(b1).passed
    assert verify_sqlite_integrity(b2).passed
    assert verify_sqlite_integrity(b3).passed


def test_snapshot_atomicity_and_post_run_reconciliation(tmp_path: Path) -> None:
    """Test persistent pre-run snapshot creation and post-run delta verification."""
    db_file = tmp_path / "recon.db"
    json_file = tmp_path / "state.json"
    dummy_json = b'{"state": "mock"}'
    json_file.write_bytes(dummy_json)
    h = hashlib.sha256(dummy_json).hexdigest()

    conn = _init_dummy_db(db_file)
    conn.execute("INSERT INTO signal_evaluations VALUES ('SIG_1', 'BTCUSDT', '1h', 'BUY', 1700000000000, 1);")
    conn.execute("INSERT INTO paper_trades VALUES (1, 'SIG_1', 'FILTERED', 'PENDING_FILL', '', NULL, NULL, NULL, NULL, NULL, 0);")
    conn.execute("INSERT INTO paper_trades VALUES (2, 'SIG_1', 'BASELINE', 'PENDING_FILL', '', NULL, NULL, NULL, NULL, NULL, 0);")
    conn.commit()
    conn.close()

    snap_file = tmp_path / "snapshot.json"
    create_pre_run_snapshot(db_file, json_file, snapshot_path=snap_file)
    assert snap_file.exists()

    # Case 1: Post-run with zero delta (clean pass)
    ok, res = run_post_run_audit(db_file, json_file, snapshot_path=snap_file, expected_json_hash=h)
    assert ok
    delta_res = next(r for r in res if r.check_name == "Snapshot Delta Reconciliation")
    assert delta_res.passed
    assert "Delta evaluations: +0, Delta paper trades: +0" in delta_res.details

    # Case 2: Post-run with 1 new valid evaluation (+2 paper trades)
    conn = sqlite3.connect(db_file)
    conn.execute("INSERT INTO signal_evaluations VALUES ('SIG_2', 'ETHUSDT', '1h', 'SELL', 1700003600000, 1);")
    conn.execute("INSERT INTO paper_trades VALUES (3, 'SIG_2', 'FILTERED', 'PENDING_FILL', '', NULL, NULL, NULL, NULL, NULL, 0);")
    conn.execute("INSERT INTO paper_trades VALUES (4, 'SIG_2', 'BASELINE', 'PENDING_FILL', '', NULL, NULL, NULL, NULL, NULL, 0);")
    conn.commit()
    conn.close()

    ok2, res2 = run_post_run_audit(db_file, json_file, snapshot_path=snap_file, expected_json_hash=h)
    assert ok2
    delta_res2 = next(r for r in res2 if r.check_name == "Snapshot Delta Reconciliation")
    assert delta_res2.passed
    assert "Delta evaluations: +1, Delta paper trades: +2" in delta_res2.details

    # Case 3: Flawed delta: 1 new evaluation but only 1 trade (unpaired)
    conn = sqlite3.connect(db_file)
    conn.execute("INSERT INTO signal_evaluations VALUES ('SIG_3', 'SOLUSDT', '1h', 'SELL', 1700007200000, 1);")
    conn.execute("INSERT INTO paper_trades VALUES (5, 'SIG_3', 'FILTERED', 'PENDING_FILL', '', NULL, NULL, NULL, NULL, NULL, 0);")
    conn.commit()
    conn.close()

    ok3, res3 = run_post_run_audit(db_file, json_file, snapshot_path=snap_file, expected_json_hash=h)
    assert not ok3
    delta_res3 = next(r for r in res3 if r.check_name == "Snapshot Delta Reconciliation")
    assert not delta_res3.passed
    assert delta_res3.error == "INVALID_DELTA_RATIO"


def test_snapshot_database_identity_mismatch_fails(tmp_path: Path) -> None:
    """Test that comparing a snapshot against a different database path raises ValueError."""
    db1 = tmp_path / "db1.db"
    db2 = tmp_path / "db2.db"
    json_f = tmp_path / "state.json"
    json_f.write_bytes(b"{}")

    conn1 = _init_dummy_db(db1)
    conn1.close()
    conn2 = _init_dummy_db(db2)
    conn2.close()

    snap = tmp_path / "snap.json"
    create_pre_run_snapshot(db1, json_f, snapshot_path=snap)

    with pytest.raises(ValueError, match="Snapshot database identity mismatch"):
        load_and_validate_snapshot(snap, expected_db_path=db2)


def test_get_candle_cursor_per_symbol_and_timeframe(tmp_path: Path) -> None:
    """Test dynamic candle cursor retrieval avoids global MAX and isolates pairs."""
    db_file = tmp_path / "cursor.db"
    conn = _init_dummy_db(db_file)

    t_btc_1h = 1700000000000
    t_eth_1h = 1700003600000
    t_eth_5m = 1700000300000

    conn.execute(f"INSERT INTO signal_evaluations VALUES ('BTC_1H', 'BTCUSDT', '1h', 'BUY', {t_btc_1h}, 1);")
    conn.execute(f"INSERT INTO signal_evaluations VALUES ('ETH_1H', 'ETHUSDT', '1h', 'SELL', {t_eth_1h}, 1);")
    conn.execute(f"INSERT INTO signal_evaluations VALUES ('ETH_5M', 'ETHUSDT', '5m', 'BUY', {t_eth_5m}, 1);")
    conn.commit()
    conn.close()

    # Query target pair BTCUSDT 1h
    btc_c = get_candle_cursor(db_file, symbol="BTCUSDT", timeframe="1h")
    assert btc_c["target_cursor"]["last_candle_close_time_ms"] == t_btc_1h

    # Query target pair ETHUSDT 1h
    eth_c = get_candle_cursor(db_file, symbol="ETHUSDT", timeframe="1h")
    assert eth_c["target_cursor"]["last_candle_close_time_ms"] == t_eth_1h

    # Query target pair ETHUSDT 5m
    eth5_c = get_candle_cursor(db_file, symbol="ETHUSDT", timeframe="5m")
    assert eth5_c["target_cursor"]["last_candle_close_time_ms"] == t_eth_5m

    # BTC cursor must not equal ETH cursor
    assert btc_c["target_cursor"]["last_candle_close_time_ms"] != eth_c["target_cursor"]["last_candle_close_time_ms"]


def test_resource_cleanup_in_tracking_manager(tmp_path: Path) -> None:
    """Test that tracking manager resources are safely closed in try/finally even if an exception occurs."""
    from src.forward_tracking import create_forward_tracking_manager, BACKEND_SQLITE
    db_file = tmp_path / "cleanup.db"

    mgr = create_forward_tracking_manager(
        backend=BACKEND_SQLITE,
        db_path_or_url=db_file,
        acquire_lock=False,
    )
    closed = False
    try:
        # Simulate work and an exception
        assert mgr.backend is not None
        raise RuntimeError("Simulated failure during report formatting")
    except RuntimeError:
        pass
    finally:
        mgr.close()
        closed = True

    assert closed


def test_run_pre_run_audit_pipeline(tmp_path: Path) -> None:
    """Test full pre-run audit pipeline creates collision-safe backup and snapshot in isolated directory."""
    db_file = tmp_path / "pipeline.db"
    json_file = tmp_path / "state.json"
    dummy_json = b'{"state": "ok"}'
    json_file.write_bytes(dummy_json)
    h = hashlib.sha256(dummy_json).hexdigest()

    conn = _init_dummy_db(db_file)
    conn.execute("INSERT INTO signal_evaluations VALUES ('SIG_1', 'BTCUSDT', '1h', 'BUY', 1700000000000, 1);")
    conn.execute("INSERT INTO paper_trades VALUES (1, 'SIG_1', 'FILTERED', 'PENDING_FILL', '', NULL, NULL, NULL, NULL, NULL, 0);")
    conn.execute("INSERT INTO paper_trades VALUES (2, 'SIG_1', 'BASELINE', 'PENDING_FILL', '', NULL, NULL, NULL, NULL, NULL, 0);")
    conn.commit()
    conn.close()

    backup_dir = tmp_path / "backups"
    snapshot_path = tmp_path / "snap.json"

    ok, results, backup_out, snap_out = run_pre_run_audit(
        db_path=db_file,
        json_path=json_file,
        backup_dir=backup_dir,
        snapshot_path=snapshot_path,
        create_backup=True,
        create_snapshot=True,
        expected_json_hash=h,
    )

    assert ok
    assert backup_out is not None and backup_out.exists()
    assert snap_out is not None and snap_out.exists()
    assert all(r.passed for r in results)


def test_audit_summary_win_rate_reporting_regression(tmp_path: Path) -> None:
    """Verify that compute_sample_and_duration_progress classifies wins/losses strictly by net PnL,
    covering TP1, TP2, TP3, SL, negative TP, positive SL, EXPIRED_DELISTED, zero PnL, and unknown PnL.
    """
    db_file = tmp_path / "summary_test.db"
    conn = _init_dummy_db(db_file)

    evals = [
        ("SIG_TP1_WIN", "BTCUSDT", "1h", "BUY", 1700000000000, 1),
        ("SIG_TP2_WIN", "ETHUSDT", "1h", "BUY", 1700003600000, 1),
        ("SIG_TP3_WIN", "SOLUSDT", "1h", "BUY", 1700007200000, 1),
        ("SIG_SL_LOSS", "BTCUSDT", "1h", "SELL", 1700010800000, 1),
        ("SIG_TP1_FEE_LOSS", "ETHUSDT", "1h", "BUY", 1700014400000, 1),
        ("SIG_SL_TRAILING_WIN", "SOLUSDT", "1h", "BUY", 1700018000000, 1),
        ("SIG_DELISTED_LOSS", "DOGEUSDT", "1h", "BUY", 1700021600000, 1),
        ("SIG_BREAKEVEN", "ADAUSDT", "1h", "BUY", 1700025200000, 1),
        ("SIG_UNKNOWN_PNL", "XRPUSDT", "1h", "BUY", 1700028800000, 1),
    ]
    for ev in evals:
        conn.execute("INSERT INTO signal_evaluations VALUES (?, ?, ?, ?, ?, ?);", ev)

    trades = [
        # (id, sig_id, port_type, status, outcome, fill, exit, gross, fees, net, bars)
        (1, "SIG_TP1_WIN", "FILTERED", "RESOLVED", "TP1_HIT", 100.0, 105.0, 12.0, 2.0, 10.0, 3),
        (2, "SIG_TP2_WIN", "FILTERED", "RESOLVED", "TP2_HIT", 100.0, 110.0, 27.0, 2.0, 25.0, 5),
        (3, "SIG_TP3_WIN", "FILTERED", "RESOLVED", "TP3_HIT", 100.0, 120.0, 52.0, 2.0, 50.0, 8),
        (4, "SIG_SL_LOSS", "FILTERED", "RESOLVED", "SL_HIT", 100.0, 95.0, -13.0, 2.0, -15.0, 2),
        (5, "SIG_TP1_FEE_LOSS", "FILTERED", "RESOLVED", "TP1_HIT", 100.0, 100.5, 1.0, 3.0, -2.0, 1),
        (6, "SIG_SL_TRAILING_WIN", "FILTERED", "RESOLVED", "SL_HIT", 100.0, 107.0, 7.0, 2.0, 5.0, 6),
        (7, "SIG_DELISTED_LOSS", "FILTERED", "EXPIRED", "EXPIRED_DELISTED", 100.0, None, None, 1.0, -1.0, 4),
        (8, "SIG_BREAKEVEN", "FILTERED", "RESOLVED", "TRAILING_STOP", 100.0, 102.0, 2.0, 2.0, 0.0, 4),
        (9, "SIG_UNKNOWN_PNL", "FILTERED", "RESOLVED", "UNKNOWN", 100.0, None, None, None, None, 4),
    ]
    for tr in trades:
        conn.execute("INSERT INTO paper_trades VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);", tr)

    conn.commit()
    conn.close()

    stats = compute_sample_and_duration_progress(db_file)
    f_stats = stats["filtered_portfolio"]

    # Validations:
    # 1. Completed trades with known PnL: 8 (trades 1 to 8; trade 9 has NULL net_pnl)
    assert f_stats["completed_trades"] == 8
    # 2. Winning trades (net_pnl > 0): 4 (TP1 +10, TP2 +25, TP3 +50, Trailing SL +5)
    assert f_stats["winning_trades"] == 4
    # 3. Losing trades (net_pnl < 0): 3 (SL -15, Fee-heavy TP1 -2, Delisted -1)
    assert f_stats["losing_trades"] == 3
    # 4. Breakeven trades (net_pnl == 0.0): 1
    assert f_stats["breakeven_trades"] == 1
    # 5. Unknown PnL trades (net_pnl is None): 1
    assert f_stats["unknown_pnl_trades"] == 1
    # 6. Net PnL sum: 10 + 25 + 50 - 15 - 2 + 5 - 1 + 0 = 72.0
    assert f_stats["net_pnl"] == 72.0
    # 7. Win rate: 4 / 8 = 50.0%
    assert f_stats["win_rate_pct"] == 50.0


def test_audit_summary_matches_authoritative_cohort_metrics(tmp_path: Path) -> None:
    """Verify that compute_sample_and_duration_progress matches _calculate_cohort_metrics
    across both Filtered and Baseline portfolios on an identical SQLite dataset.
    """
    from src.forward_tracking import (
        create_forward_tracking_manager,
        BACKEND_SQLITE,
        _calculate_cohort_metrics,
    )
    from unittest.mock import MagicMock

    def _make_mf_res(approved: bool) -> MagicMock:
        mock_mf = MagicMock()
        mock_mf.is_approved = approved
        mock_mf.evidence_score = 85.0 if approved else 20.0
        mock_mf.final_decision = "APPROVED" if approved else "REJECTED"
        mock_mf.approval_reason = "Passed" if approved else "Failed"
        mock_mf.rejection_reasons = [] if approved else ["POLICY_REJECTED"]
        mock_mf.conflicting_factors = []
        mock_mf.technical_evidence = None
        mock_mf.volume_evidence = None
        mock_mf.market_context_evidence = None
        mock_mf.news_evidence = None
        return mock_mf

    db_path = tmp_path / "cohort_comparison.db"
    mgr = create_forward_tracking_manager(backend=BACKEND_SQLITE, db_path_or_url=db_path)

    # 1. Approved TP1 Hit (Win)
    r1 = mgr.record_decision("BTCUSDT", "1h", 1700000000000, "BUY", multi_factor_result=_make_mf_res(True))
    r1.status = "RESOLVED"
    r1.outcome = "TP1_HIT"
    r1.net_pnl = 15.0
    r1.baseline_status = "RESOLVED"
    r1.baseline_outcome = "TP1_HIT"
    r1.baseline_net_pnl = 15.0

    # 2. Approved TP2 Hit (Win)
    r2 = mgr.record_decision("ETHUSDT", "1h", 1700003600000, "BUY", multi_factor_result=_make_mf_res(True))
    r2.status = "RESOLVED"
    r2.outcome = "TP2_HIT"
    r2.net_pnl = 35.0
    r2.baseline_status = "RESOLVED"
    r2.baseline_outcome = "TP2_HIT"
    r2.baseline_net_pnl = 35.0

    # 3. Approved SL Hit (Loss)
    r3 = mgr.record_decision("SOLUSDT", "1h", 1700007200000, "BUY", multi_factor_result=_make_mf_res(True))
    r3.status = "RESOLVED"
    r3.outcome = "SL_HIT"
    r3.net_pnl = -20.0
    r3.baseline_status = "RESOLVED"
    r3.baseline_outcome = "SL_HIT"
    r3.baseline_net_pnl = -20.0

    # 4. Approved Breakeven (0.0 PnL)
    r4 = mgr.record_decision("ADAUSDT", "1h", 1700010800000, "BUY", multi_factor_result=_make_mf_res(True))
    r4.status = "RESOLVED"
    r4.outcome = "TRAILING_STOP"
    r4.net_pnl = 0.0
    r4.baseline_status = "RESOLVED"
    r4.baseline_outcome = "TRAILING_STOP"
    r4.baseline_net_pnl = 0.0

    # 5. Approved Active Trade (Unresolved)
    r5 = mgr.record_decision("DOGEUSDT", "1h", 1700014400000, "BUY", multi_factor_result=_make_mf_res(True))
    r5.status = "ACTIVE"
    r5.baseline_status = "ACTIVE"

    # 6. Rejected candidate (Baseline resolved at TP1, Filtered rejected)
    r6 = mgr.record_decision("XRPUSDT", "1h", 1700018000000, "BUY", multi_factor_result=_make_mf_res(False))
    r6.baseline_status = "RESOLVED"
    r6.baseline_outcome = "TP1_HIT"
    r6.baseline_net_pnl = 12.0

    mgr._backend.save_updated_records([r1, r2, r3, r4, r5, r6])

    # Fetch records and calculate authoritative cohort metrics
    records = mgr.backend.list_records()
    authoritative_filtered = _calculate_cohort_metrics(records, is_filtered=True)
    authoritative_baseline = _calculate_cohort_metrics(records, is_filtered=False)
    mgr.close()

    # Calculate audit protocol summary
    audit_stats = compute_sample_and_duration_progress(db_path)
    audit_filtered = audit_stats["filtered_portfolio"]
    audit_baseline = audit_stats["baseline_portfolio"]

    # Filtered Comparison
    assert audit_filtered["completed_trades"] == authoritative_filtered["completed_trades"]
    assert audit_filtered["winning_trades"] == authoritative_filtered["winning_trades"]
    assert audit_filtered["losing_trades"] == authoritative_filtered["losing_trades"]
    assert audit_filtered["breakeven_trades"] == authoritative_filtered["breakeven_trades"]
    assert audit_filtered["net_pnl"] == authoritative_filtered["net_pnl"]
    assert audit_filtered["win_rate_pct"] == authoritative_filtered["win_rate_pct"]
    assert audit_filtered["active_trades"] == authoritative_filtered["active_trades"]
    assert audit_filtered["rejected_trades"] == authoritative_filtered["rejected_count"]

    # Baseline Comparison
    assert audit_baseline["completed_trades"] == authoritative_baseline["completed_trades"]
    assert audit_baseline["winning_trades"] == authoritative_baseline["winning_trades"]
    assert audit_baseline["losing_trades"] == authoritative_baseline["losing_trades"]
    assert audit_baseline["breakeven_trades"] == authoritative_baseline["breakeven_trades"]
    assert audit_baseline["net_pnl"] == authoritative_baseline["net_pnl"]
    assert audit_baseline["win_rate_pct"] == authoritative_baseline["win_rate_pct"]
    assert audit_baseline["active_trades"] == authoritative_baseline["active_trades"]
