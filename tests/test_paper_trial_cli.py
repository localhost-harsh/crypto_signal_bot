"""Tests for Phase 2G: Safe Paper-Trial Preparation CLI and Single-Writer Protection.

Validates:
1. Alert-only default behavior when --paper-trading is omitted.
2. Explicit opt-in simulated paper execution when --paper-trading is passed.
3. Strict CLI pre-flight validation (required/invalid flags, timeframe, collision checks).
4. Safe state loading without resetting existing capital or positions.
5. Corrupt or inaccessible state file aborts startup cleanly without fresh capital.
6. Single-writer file lock protection (StateFileLock and PortfolioLockError).
7. Report-on-shutdown export and failure isolation.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from unittest.mock import MagicMock

import pytest

import src.scanner_runner
from src.market_data import ValidationError
from src.paper_portfolio import (
    PaperPortfolioManager,
    PaperRiskConfig,
    PortfolioLockError,
    PortfolioStateError,
    StateFileLock,
)
from src.scanner import ScannerAlert, ScannerConfig
from src.scanner_runner import ScannerRunner, create_scanner_runner, main
from src.signals import SIGNAL_BUY


def test_default_cli_mode_is_alert_only(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    """Verify default CLI invocation without --paper-trading operates in alert-only mode."""
    captured_kwargs: dict = {}

    def mock_create_runner(**kwargs):
        captured_kwargs.update(kwargs)
        runner = MagicMock()
        runner.run = MagicMock(return_value=1)
        return runner

    monkeypatch.setattr(src.scanner_runner, "create_scanner_runner", mock_create_runner)

    exit_code = main(["--iterations", "1"])
    assert exit_code == 0
    assert captured_kwargs.get("paper_execution_enabled") is False
    assert captured_kwargs.get("portfolio_manager") is None
    assert captured_kwargs.get("report_output_path") is None
    assert captured_kwargs.get("report_on_shutdown") is False


def test_paper_trading_explicit_opt_in(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify --paper-trading with valid --portfolio-state-file enables simulated execution."""
    state_file = tmp_path / "paper_state.json"
    captured_kwargs: dict = {}

    def mock_create_runner(**kwargs):
        captured_kwargs.update(kwargs)
        runner = MagicMock()
        runner.run = MagicMock(return_value=1)
        return runner

    monkeypatch.setattr(src.scanner_runner, "create_scanner_runner", mock_create_runner)

    exit_code = main([
        "--paper-trading",
        "--portfolio-state-file",
        str(state_file),
        "--iterations",
        "1",
    ])
    assert exit_code == 0
    assert captured_kwargs.get("paper_execution_enabled") is True
    pm = captured_kwargs.get("portfolio_manager")
    assert isinstance(pm, PaperPortfolioManager)
    assert pm.state_file_path == state_file.resolve()
    assert state_file.exists()


def test_paper_trading_without_state_file_rejected(capsys: pytest.CaptureFixture[str]) -> None:
    """Verify --paper-trading without --portfolio-state-file fails fast with validation error."""
    exit_code = main(["--paper-trading"])
    assert exit_code == 1
    err = capsys.readouterr().err
    assert "--paper-trading requires an explicit --portfolio-state-file PATH" in err


def test_state_file_without_paper_trading_rejected(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """Verify passing --portfolio-state-file without --paper-trading fails fast."""
    state_file = tmp_path / "unused.json"
    exit_code = main(["--portfolio-state-file", str(state_file)])
    assert exit_code == 1
    err = capsys.readouterr().err
    assert "--portfolio-state-file was specified, but --paper-trading is not enabled" in err


def test_report_path_without_paper_trading_rejected(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """Verify passing --report-output-path without --paper-trading fails fast."""
    rep_path = tmp_path / "report.json"
    exit_code = main(["--report-output-path", str(rep_path)])
    assert exit_code == 1
    err = capsys.readouterr().err
    assert "--report-output-path was specified, but --paper-trading is not enabled" in err


def test_report_on_shutdown_without_paper_trading_rejected(capsys: pytest.CaptureFixture[str]) -> None:
    """Verify passing --report-on-shutdown without --paper-trading fails fast."""
    exit_code = main(["--report-on-shutdown"])
    assert exit_code == 1
    err = capsys.readouterr().err
    assert "--report-on-shutdown requires --paper-trading to be enabled" in err


def test_report_on_shutdown_without_output_path_rejected(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """Verify --report-on-shutdown requires --report-output-path."""
    state_file = tmp_path / "state.json"
    exit_code = main([
        "--paper-trading",
        "--portfolio-state-file",
        str(state_file),
        "--report-on-shutdown",
    ])
    assert exit_code == 1
    err = capsys.readouterr().err
    assert "--report-on-shutdown requires --report-output-path PATH" in err


def test_invalid_report_format_rejected(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """Verify invalid report format produces an error and exits cleanly."""
    state_file = tmp_path / "state.json"
    rep_file = tmp_path / "report.json"
    with pytest.raises(SystemExit) as exc_info:
        main([
            "--paper-trading",
            "--portfolio-state-file",
            str(state_file),
            "--report-output-path",
            str(rep_file),
            "--report-format",
            "pdf",
        ])
    assert exc_info.value.code == 2
    err = capsys.readouterr().err
    assert "invalid choice: 'pdf'" in err


def test_multi_timeframe_rejected(capsys: pytest.CaptureFixture[str]) -> None:
    """Verify unsupported multi-timeframe arguments are rejected explicitly."""
    exit_code = main(["--timeframe", "5m,1h"])
    assert exit_code == 1
    err = capsys.readouterr().err
    assert "Multi-timeframe operation is not supported for paper-trading trial ('5m,1h')" in err

    exit_code_space = main(["--timeframe", "1m 5m"])
    assert exit_code_space == 1
    err_space = capsys.readouterr().err
    assert "Multi-timeframe operation is not supported" in err_space


def test_unsupported_single_timeframe_rejected(capsys: pytest.CaptureFixture[str]) -> None:
    """Verify invalid single timeframe is rejected by validator."""
    exit_code = main(["--timeframe", "99x"])
    assert exit_code == 1
    err = capsys.readouterr().err
    assert "Unsupported timeframe '99x'" in err


def test_report_and_state_path_exact_collision_rejected(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """Verify exact collision between state file and report output path is rejected."""
    target_path = tmp_path / "portfolio.json"
    exit_code = main([
        "--paper-trading",
        "--portfolio-state-file",
        str(target_path),
        "--report-output-path",
        str(target_path),
    ])
    assert exit_code == 1
    err = capsys.readouterr().err
    assert "collides with portfolio state file path" in err


def test_report_and_state_path_both_format_collision_rejected(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """Verify format='both' expanding into .json/.md colliding with state path is rejected."""
    base_name = tmp_path / "trial_report"
    state_json = tmp_path / "trial_report.json"

    exit_code = main([
        "--paper-trading",
        "--portfolio-state-file",
        str(state_json),
        "--report-output-path",
        str(base_name),
        "--report-format",
        "both",
    ])
    assert exit_code == 1
    err = capsys.readouterr().err
    assert "collides with portfolio state file" in err


def test_existing_valid_state_is_loaded_not_reset(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify pre-existing portfolio state on disk is preserved and loaded with existing cash."""
    state_file = tmp_path / "existing_state.json"
    # Create existing portfolio with modified cash and state
    pm_init = PaperPortfolioManager(
        config=PaperRiskConfig(initial_cash=5000.0),
        state_file_path=state_file,
        auto_persist=True,
    )
    # Simulate a trade execution
    pos = pm_init.buy(
        symbol="BTCUSDT",
        reference_price=50000.0,
        timestamp_ms=1000000,
        allocation_pct=0.2,
    )
    assert pos is not None
    saved_cash = pm_init.cash
    assert saved_cash < 5000.0
    assert pm_init.open_position_count == 1

    captured_kwargs: dict = {}

    def mock_create_runner(**kwargs):
        captured_kwargs.update(kwargs)
        runner = MagicMock()
        runner.run = MagicMock(return_value=1)
        return runner

    monkeypatch.setattr(src.scanner_runner, "create_scanner_runner", mock_create_runner)

    exit_code = main([
        "--paper-trading",
        "--portfolio-state-file",
        str(state_file),
        "--iterations",
        "1",
    ])
    assert exit_code == 0
    loaded_pm = captured_kwargs.get("portfolio_manager")
    assert isinstance(loaded_pm, PaperPortfolioManager)
    # State must match persisted state, NOT fresh $10,000 capital
    assert loaded_pm.initial_cash == 5000.0
    assert loaded_pm.cash == saved_cash
    assert loaded_pm.open_position_count == 1
    assert "BTCUSDT" in loaded_pm.positions


def test_corrupt_state_aborts_startup_without_fresh_capital(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """Verify corrupt state file halts startup with exit code 1 and never creates fresh capital."""
    state_file = tmp_path / "corrupt_state.json"
    state_file.write_text("{malformed_json: true,", encoding="utf-8")

    exit_code = main([
        "--paper-trading",
        "--portfolio-state-file",
        str(state_file),
        "--iterations",
        "1",
    ])
    assert exit_code == 1
    err = capsys.readouterr().err
    assert "Error:" in err
    assert "Corrupted JSON" in err or "Quarantined" in err


def test_inaccessible_state_path_directory_aborts_startup(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """Verify directory path passed as state file is rejected cleanly."""
    state_dir = tmp_path / "state_dir"
    state_dir.mkdir()

    exit_code = main([
        "--paper-trading",
        "--portfolio-state-file",
        str(state_dir),
        "--iterations",
        "1",
    ])
    assert exit_code == 1
    err = capsys.readouterr().err
    assert "is not a regular file" in err


def test_state_file_lock_mutual_exclusion(tmp_path: Path) -> None:
    """Verify StateFileLock enforces single-writer mutual exclusion on the same state file."""
    state_file = tmp_path / "locked_state.json"
    lock1 = StateFileLock(state_file)
    lock2 = StateFileLock(state_file)

    assert not lock1.is_locked
    assert not lock2.is_locked

    lock1.acquire()
    assert lock1.is_locked

    with pytest.raises(PortfolioLockError, match="already locked by another running process"):
        lock2.acquire()

    assert not lock2.is_locked

    lock1.release()
    assert not lock1.is_locked

    # Second lock can now acquire cleanly
    lock2.acquire()
    assert lock2.is_locked
    lock2.release()
    assert not lock2.is_locked


def test_state_file_lock_context_manager(tmp_path: Path) -> None:
    """Verify StateFileLock functions cleanly as a context manager."""
    state_file = tmp_path / "ctx_state.json"
    lock = StateFileLock(state_file)

    with lock:
        assert lock.is_locked
        # Sibling lock attempt fails inside context
        lock_other = StateFileLock(state_file)
        with pytest.raises(PortfolioLockError):
            lock_other.acquire()

    assert not lock.is_locked


from src.candlestick import CandlestickClient
from src.scanner import AlertDeduplicator
from src.signals import SignalEngine


class _DummyScanner(src.scanner_runner.MarketScanner):
    def __init__(self, symbols: list[str] | None = None) -> None:
        cfg = ScannerConfig(symbols=symbols or ["BTCUSDT"])
        super().__init__(
            config=cfg,
            candlestick_client=CandlestickClient(),
            signal_engine=SignalEngine(),
            deduplicator=AlertDeduplicator(max_history=cfg.max_dedup_history),
        )

    def scan_once(self, *, reference_time_ms: int | None = None) -> list[ScannerAlert]:
        return []


def test_scanner_runner_acquires_and_releases_state_file_lock(tmp_path: Path) -> None:
    """Verify ScannerRunner acquires StateFileLock during run and releases on completion."""
    state_file = tmp_path / "runner_state.json"
    pm = PaperPortfolioManager(state_file_path=state_file, auto_persist=True)

    runner = ScannerRunner(
        scanner=_DummyScanner(),
        portfolio_manager=pm,
        paper_execution_enabled=True,
    )

    assert runner.state_lock is None

    completed = runner.run(max_iterations=1)
    assert completed == 1
    assert runner.state_lock is None  # Released in finally:


def test_concurrent_scanner_runners_blocked_by_lock(tmp_path: Path) -> None:
    """Verify concurrent runner execution against the same state file is rejected."""
    state_file = tmp_path / "shared_state.json"
    pm1 = PaperPortfolioManager(state_file_path=state_file, auto_persist=True)
    pm2 = PaperPortfolioManager(state_file_path=state_file, auto_persist=True)

    # Process 1 acquires lock
    lock1 = StateFileLock(state_file)
    lock1.acquire()

    try:
        runner2 = ScannerRunner(
            scanner=_DummyScanner(),
            portfolio_manager=pm2,
            paper_execution_enabled=True,
        )
        with pytest.raises(PortfolioLockError, match="already locked by another running process"):
            runner2.run(max_iterations=1)
    finally:
        lock1.release()


def test_main_cli_fails_cleanly_on_lock_conflict(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """Verify main() exits with code 1 when state file is locked by another process."""
    state_file = tmp_path / "conflicted_state.json"
    # Create valid initial state
    PaperPortfolioManager(state_file_path=state_file, auto_persist=True)

    # Pre-lock state file to simulate running instance
    external_lock = StateFileLock(state_file)
    external_lock.acquire()

    try:
        class MockScanner:
            config = ScannerConfig(symbols=["BTCUSDT"])
            def scan_once(self):
                return []

        exit_code = main([
            "--paper-trading",
            "--portfolio-state-file",
            str(state_file),
            "--iterations",
            "1",
        ])
        assert exit_code == 1
        err = capsys.readouterr().err
        assert "Error: State file" in err
        assert "is already locked by another running process" in err
    finally:
        external_lock.release()


def test_report_on_shutdown_exports_cleanly_on_exit(tmp_path: Path) -> None:
    """Verify opt-in report-on-shutdown exports report to disk upon runner shutdown."""
    state_file = tmp_path / "paper_state.json"
    rep_file = tmp_path / "report.json"
    pm = PaperPortfolioManager(state_file_path=state_file, auto_persist=True)

    runner = ScannerRunner(
        scanner=_DummyScanner(),
        portfolio_manager=pm,
        paper_execution_enabled=True,
        report_output_path=rep_file,
        report_on_shutdown=True,
        report_format="json",
    )

    completed = runner.run(max_iterations=1)
    assert completed == 1
    assert rep_file.exists()
    data = json.loads(rep_file.read_text(encoding="utf-8"))
    assert "capital_and_equity" in data
    assert "metadata" in data


def test_report_on_shutdown_error_does_not_hide_scan_success(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture) -> None:
    """Verify that reporting failure on shutdown does not abort or mask scan completion."""
    import logging
    state_file = tmp_path / "paper_state.json"
    rep_file = tmp_path / "report.json"
    pm = PaperPortfolioManager(state_file_path=state_file, auto_persist=True)

    runner = ScannerRunner(
        scanner=_DummyScanner(),
        portfolio_manager=pm,
        paper_execution_enabled=True,
        report_output_path=rep_file,
        report_on_shutdown=True,
        report_format="json",
    )

    def mock_fail_report(*args, **kwargs):
        raise OSError("Simulated disk write permission failure")

    monkeypatch.setattr(runner, "generate_portfolio_report", mock_fail_report)

    with caplog.at_level(logging.WARNING):
        completed = runner.run(max_iterations=1)

    assert completed == 1
    assert "Failed to export portfolio report on shutdown" in caplog.text
