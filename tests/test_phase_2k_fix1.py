"""Focused Regression Tests for Phase 2K-Fix 1.

Validates:
1. Default risk settings remain unchanged (0.20 allocation, 0.15 drawdown).
2. Explicit 10% allocation and 5% drawdown are applied correctly to fresh portfolios.
3. Invalid risk values (<= 0, > 1.0, NaN, Inf) and risk flags without --paper-trading are rejected.
4. Conflicting settings with persisted portfolio state fail safely with ValidationError.
5. Matching settings or omitted settings with existing state file succeed without resetting state.
6. Duration expires based on monotonic elapsed time, not scan count.
7. No new iteration begins after duration expiry.
8. Graceful shutdown and report export occur once idempotently.
9. State lock is cleanly released upon duration expiry.
10. Open positions remain persisted without forced liquidation upon duration expiry.
11. Existing invocations without the new flags retain prior behavior.
12. Invalid duration values (<= 0, NaN, Inf) are rejected.
13. CLI help execution via `python -m src.scanner_runner --help` produces zero RuntimeWarnings.
"""

from __future__ import annotations

import json
import math
import subprocess
import sys
import threading
import time
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

import src.scanner_runner
from src.candlestick import CandlestickClient
from src.market_data import ValidationError
from src.paper_portfolio import (
    DEFAULT_MAX_ALLOCATION_PCT,
    DEFAULT_MAX_DRAWDOWN_LIMIT_PCT,
    PaperPortfolioManager,
    PaperRiskConfig,
    StateFileLock,
)
from src.scanner import (
    AlertDeduplicator,
    MarketScanner,
    ScannerAlert,
    ScannerConfig,
)
from src.scanner_runner import (
    ScannerRunner,
    create_scanner_runner,
    main,
    run_scanner,
)
from src.signals import SIGNAL_BUY, SignalEngine


class DeterministicClock:
    """Mock monotonic clock for deterministic time manipulation."""

    def __init__(self, initial_time: float = 1000.0) -> None:
        self._current_time = float(initial_time)

    def __call__(self) -> float:
        return self._current_time

    def advance(self, seconds: float) -> None:
        self._current_time += float(seconds)


class DummyScanner(MarketScanner):
    """Mock scanner returning predetermined alerts or empty results."""

    def __init__(self, responses: list[list[ScannerAlert]] | None = None) -> None:
        cfg = ScannerConfig(
            symbols=("BTCUSDT",),
            timeframe="5m",
            poll_interval_seconds=10.0,
            alert_on_signals=(SIGNAL_BUY,),
        )
        super().__init__(
            config=cfg,
            candlestick_client=CandlestickClient(),
            signal_engine=SignalEngine(),
            deduplicator=AlertDeduplicator(max_history=cfg.max_dedup_history),
        )
        self.responses = responses or [[]]
        self.call_count = 0

    def scan_once(self, *, reference_time_ms: int | None = None) -> list[ScannerAlert]:
        if self.call_count < len(self.responses):
            resp = self.responses[self.call_count]
        else:
            resp = []
        self.call_count += 1
        return list(resp)


def make_sample_alert(
    symbol: str = "BTCUSDT",
    timeframe: str = "5m",
    candle_close_time: int = 1_700_000_299_999,
    signal: str = SIGNAL_BUY,
    rationale: str = "Bullish momentum.",
    trend_regime: str = "BULLISH",
    latest_close: float = 50_000.0,
    indicators: dict | None = None,
    generated_at: int = 1_700_000_305_000,
) -> ScannerAlert:
    """Create a validated ScannerAlert for testing."""
    ind_map = indicators if indicators is not None else {
        "rsi": 62.5,
        "fast_sma": 49_500.0,
        "slow_sma": 49_000.0,
        "macd": 15.25,
        "macd_signal": 10.0,
        "trend_regime": trend_regime,
        "latest_close": latest_close,
    }
    return ScannerAlert(
        symbol=symbol,
        timeframe=timeframe,
        candle_close_time=candle_close_time,
        signal=signal,
        rationale=rationale,
        trend_regime=trend_regime,
        latest_close=latest_close,
        indicators=ind_map,
        generated_at=generated_at,
    )


def test_default_risk_settings_remain_globally_unchanged() -> None:
    """Requirement 1: Verify global default risk settings in PaperRiskConfig are unchanged."""
    cfg = PaperRiskConfig()
    assert math.isclose(cfg.max_position_allocation_pct, 0.20, abs_tol=1e-7)
    assert math.isclose(cfg.max_drawdown_limit_pct, 0.15, abs_tol=1e-7)
    assert math.isclose(DEFAULT_MAX_ALLOCATION_PCT, 0.20, abs_tol=1e-7)
    assert math.isclose(DEFAULT_MAX_DRAWDOWN_LIMIT_PCT, 0.15, abs_tol=1e-7)


def test_cli_omitted_risk_flags_preserve_defaults_on_fresh_portfolio(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Requirement 1: Verify omitting risk flags on fresh portfolio applies standard defaults."""
    state_file = tmp_path / "fresh_default_state.json"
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
    pm = captured_kwargs["portfolio_manager"]
    assert pm is not None
    assert math.isclose(pm.config.max_position_allocation_pct, 0.20, abs_tol=1e-7)
    assert math.isclose(pm.config.max_drawdown_limit_pct, 0.15, abs_tol=1e-7)

    # Verify persisted state file on disk has default risk policy
    assert state_file.exists()
    disk_data = json.loads(state_file.read_text(encoding="utf-8"))
    assert math.isclose(disk_data["config"]["max_position_allocation_pct"], 0.20, abs_tol=1e-7)
    assert math.isclose(disk_data["config"]["max_drawdown_limit_pct"], 0.15, abs_tol=1e-7)


def test_cli_explicit_trial_risk_flags_applied_to_fresh_portfolio(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Requirement 2: Explicit 10% allocation and 5% drawdown are applied and persisted."""
    state_file = tmp_path / "fresh_trial_state.json"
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
        "--max-position-allocation-pct",
        "0.10",
        "--max-drawdown-limit-pct",
        "0.05",
        "--iterations",
        "1",
    ])
    assert exit_code == 0
    pm = captured_kwargs["portfolio_manager"]
    assert pm is not None
    assert math.isclose(pm.config.max_position_allocation_pct, 0.10, abs_tol=1e-7)
    assert math.isclose(pm.config.max_drawdown_limit_pct, 0.05, abs_tol=1e-7)

    # Verify disk persistence reflects explicit trial risk policy
    assert state_file.exists()
    disk_data = json.loads(state_file.read_text(encoding="utf-8"))
    assert math.isclose(disk_data["config"]["max_position_allocation_pct"], 0.10, abs_tol=1e-7)
    assert math.isclose(disk_data["config"]["max_drawdown_limit_pct"], 0.05, abs_tol=1e-7)


@pytest.mark.parametrize(
    "flag,val,expected_snippet",
    [
        ("--max-position-allocation-pct", "0.0", "must be a finite number in (0.0, 1.0]"),
        ("--max-position-allocation-pct", "-0.10", "must be a finite number in (0.0, 1.0]"),
        ("--max-position-allocation-pct", "1.5", "must be a finite number in (0.0, 1.0]"),
        ("--max-position-allocation-pct", "nan", "must be a finite number in (0.0, 1.0]"),
        ("--max-position-allocation-pct", "inf", "must be a finite number in (0.0, 1.0]"),
        ("--max-drawdown-limit-pct", "0.0", "must be a finite number in (0.0, 1.0]"),
        ("--max-drawdown-limit-pct", "-0.05", "must be a finite number in (0.0, 1.0]"),
        ("--max-drawdown-limit-pct", "1.2", "must be a finite number in (0.0, 1.0]"),
        ("--max-drawdown-limit-pct", "nan", "must be a finite number in (0.0, 1.0]"),
        ("--max-drawdown-limit-pct", "inf", "must be a finite number in (0.0, 1.0]"),
    ],
)
def test_invalid_risk_values_rejected_without_clamping(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], flag: str, val: str, expected_snippet: str
) -> None:
    """Requirement 2: Validate inputs explicitly without clamping."""
    state_file = tmp_path / "dummy.json"
    exit_code = main([
        "--paper-trading",
        "--portfolio-state-file",
        str(state_file),
        flag,
        val,
    ])
    assert exit_code == 1
    err = capsys.readouterr().err
    assert expected_snippet in err


def test_risk_flags_without_paper_trading_rejected(capsys: pytest.CaptureFixture[str]) -> None:
    """Requirement 2: Risk flags require --paper-trading to be active."""
    exit_code = main(["--max-position-allocation-pct", "0.10"])
    assert exit_code == 1
    err = capsys.readouterr().err
    assert "--max-position-allocation-pct was specified, but --paper-trading is not enabled" in err

    exit_code = main(["--max-drawdown-limit-pct", "0.05"])
    assert exit_code == 1
    err = capsys.readouterr().err
    assert "--max-drawdown-limit-pct was specified, but --paper-trading is not enabled" in err


def test_conflicting_settings_with_persisted_portfolio_fail_safely(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Requirement 5: Fail safely if CLI settings conflict with existing persisted portfolio."""
    state_file = tmp_path / "existing_portfolio.json"

    # Seed an existing portfolio with default risk configuration (alloc=0.20, dd=0.15)
    pm = PaperPortfolioManager(
        config=PaperRiskConfig(max_position_allocation_pct=0.20, max_drawdown_limit_pct=0.15),
        state_file_path=state_file,
        auto_persist=True,
    )

    # Attempt to run with conflicting allocation (CLI: 0.10 vs Persisted: 0.20)
    exit_code = main([
        "--paper-trading",
        "--portfolio-state-file",
        str(state_file),
        "--max-position-allocation-pct",
        "0.10",
        "--iterations",
        "1",
    ])
    assert exit_code == 1
    err = capsys.readouterr().err
    assert "Configured CLI risk limits conflict with persisted portfolio policy" in err
    assert "max_position_allocation_pct (CLI: 0.1, persisted: 0.2)" in err

    # Attempt to run with conflicting drawdown (CLI: 0.05 vs Persisted: 0.15)
    exit_code = main([
        "--paper-trading",
        "--portfolio-state-file",
        str(state_file),
        "--max-drawdown-limit-pct",
        "0.05",
        "--iterations",
        "1",
    ])
    assert exit_code == 1
    err = capsys.readouterr().err
    assert "Configured CLI risk limits conflict with persisted portfolio policy" in err
    assert "max_drawdown_limit_pct (CLI: 0.05, persisted: 0.15)" in err

    # Verify state file content was not overwritten or corrupted
    loaded_pm = PaperPortfolioManager.load_from_file(state_file)
    assert math.isclose(loaded_pm.config.max_position_allocation_pct, 0.20, abs_tol=1e-7)
    assert math.isclose(loaded_pm.config.max_drawdown_limit_pct, 0.15, abs_tol=1e-7)


def test_matching_explicit_settings_with_persisted_portfolio_succeeds(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Requirement 5: Explicit CLI settings that match persisted state file load smoothly."""
    state_file = tmp_path / "existing_matched.json"
    pm = PaperPortfolioManager(
        config=PaperRiskConfig(max_position_allocation_pct=0.10, max_drawdown_limit_pct=0.05),
        state_file_path=state_file,
        auto_persist=True,
    )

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
        "--max-position-allocation-pct",
        "0.10",
        "--max-drawdown-limit-pct",
        "0.05",
        "--iterations",
        "1",
    ])
    assert exit_code == 0
    loaded_pm = captured_kwargs["portfolio_manager"]
    assert math.isclose(loaded_pm.config.max_position_allocation_pct, 0.10, abs_tol=1e-7)
    assert math.isclose(loaded_pm.config.max_drawdown_limit_pct, 0.05, abs_tol=1e-7)


def test_omitted_flags_with_existing_portfolio_succeeds_without_overwrite(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Requirement 5: Omitted CLI flags respect existing portfolio's persisted policy without error."""
    state_file = tmp_path / "existing_custom.json"
    pm = PaperPortfolioManager(
        config=PaperRiskConfig(max_position_allocation_pct=0.12, max_drawdown_limit_pct=0.08),
        state_file_path=state_file,
        auto_persist=True,
    )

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
    loaded_pm = captured_kwargs["portfolio_manager"]
    assert math.isclose(loaded_pm.config.max_position_allocation_pct, 0.12, abs_tol=1e-7)
    assert math.isclose(loaded_pm.config.max_drawdown_limit_pct, 0.08, abs_tol=1e-7)


def test_wall_clock_duration_expires_based_on_elapsed_time_not_iteration_count() -> None:
    """Task 2: Wall-clock duration expires based on monotonic elapsed time, not scan count."""
    clock = DeterministicClock(initial_time=100.0)
    scanner = DummyScanner()

    # Configure runner with poll interval 10s and mock clock
    def mock_sleep(seconds: float) -> None:
        clock.advance(seconds)

    runner = ScannerRunner(
        scanner=scanner,
        poll_interval_seconds=10.0,
        clock_fn=clock,
        sleep_fn=mock_sleep,
    )

    # Allow up to 100 iterations, but limit duration to 25 seconds
    # Scan 1: at t=100s. Sleep 10s -> clock=110s.
    # Scan 2: at t=110s. Sleep 10s -> clock=120s.
    # Scan 3: at t=120s. Remaining to deadline (125s) is 5s. Sleep 5s -> clock=125s.
    # Deadline reached! Stops before Scan 4.
    completed = runner.run(
        max_iterations=100,
        max_duration_seconds=25.0,
    )

    assert completed == 3
    assert scanner.call_count == 3
    assert clock() >= 125.0
    assert runner.is_shutdown_requested is True


def test_no_new_iteration_begins_after_deadline_expiry() -> None:
    """Task 2: If deadline expires during iteration 1, no inter-iteration sleep or iteration 2 begins."""
    clock = DeterministicClock(initial_time=1000.0)

    class AdvancingScanner(DummyScanner):
        def scan_once(self, *, reference_time_ms: int | None = None) -> list[ScannerAlert]:
            # Advance clock past deadline during the first scan pass
            clock.advance(35.0)
            return super().scan_once(reference_time_ms=reference_time_ms)

    scanner = AdvancingScanner()
    sleep_called = False

    def mock_sleep(seconds: float) -> None:
        nonlocal sleep_called
        sleep_called = True

    runner = ScannerRunner(
        scanner=scanner,
        clock_fn=clock,
        sleep_fn=mock_sleep,
    )

    # max_duration is 30.0s. Scan 1 executes and advances clock by 35s.
    # The runner immediately detects clock >= deadline, requests shutdown, does NOT sleep,
    # and does NOT execute iteration 2.
    completed = runner.run(
        max_iterations=10,
        max_duration_seconds=30.0,
    )

    assert completed == 1
    assert scanner.call_count == 1
    assert not sleep_called
    assert runner.is_shutdown_requested is True


def test_graceful_shutdown_report_export_and_lock_release_on_duration_expiry(
    tmp_path: Path
) -> None:
    """Task 2: At deadline, runner exports report once, releases state lock, and stops."""
    state_file = tmp_path / "lock_test_state.json"
    rep_file = tmp_path / "duration_report.json"
    pm = PaperPortfolioManager(state_file_path=state_file, auto_persist=True)

    clock = DeterministicClock(initial_time=0.0)
    scanner = DummyScanner()

    output_lines: list[str] = []

    def mock_sleep(seconds: float) -> None:
        clock.advance(seconds)

    runner = ScannerRunner(
        scanner=scanner,
        portfolio_manager=pm,
        paper_execution_enabled=True,
        report_output_path=rep_file,
        report_on_shutdown=True,
        clock_fn=clock,
        sleep_fn=mock_sleep,
        output_fn=output_lines.append,
    )

    completed = runner.run(
        max_iterations=50,
        max_duration_seconds=15.0,
    )

    assert completed >= 1
    # 1. State lock released
    assert runner.state_lock is None
    # Verify another lock can now be acquired immediately on the state file
    test_lock = StateFileLock(state_file)
    test_lock.acquire()
    test_lock.release()

    # 2. Report exported cleanly
    assert rep_file.exists()
    rep_data = json.loads(rep_file.read_text(encoding="utf-8"))
    assert "capital_and_equity" in rep_data

    # 3. Shutdown message emitted cleanly once
    shutdown_msgs = [line for line in output_lines if "Scanner shutdown requested" in line]
    assert len(shutdown_msgs) == 1
    assert "Wall-clock deadline reached" in shutdown_msgs[0]


def test_open_positions_remain_persisted_without_forced_liquidation_on_deadline(
    tmp_path: Path
) -> None:
    """Task 2 Requirement 5: Open positions remain open upon duration deadline; never force closed."""
    state_file = tmp_path / "open_pos_deadline.json"
    rep_file = tmp_path / "open_pos_report.json"
    pm = PaperPortfolioManager(
        config=PaperRiskConfig(initial_cash=10000.0),
        state_file_path=state_file,
        auto_persist=True,
    )

    buy_alert = make_sample_alert(
        symbol="BTCUSDT",
        signal=SIGNAL_BUY,
        latest_close=50000.0,
        candle_close_time=1700000000000,
    )

    clock = DeterministicClock(initial_time=0.0)
    scanner = DummyScanner(responses=[[buy_alert]])

    def mock_sleep(seconds: float) -> None:
        clock.advance(seconds)

    runner = ScannerRunner(
        scanner=scanner,
        portfolio_manager=pm,
        paper_execution_enabled=True,
        report_output_path=rep_file,
        report_on_shutdown=True,
        clock_fn=clock,
        sleep_fn=mock_sleep,
    )

    # 1st scan buys BTCUSDT. Sleep advances past deadline (5s). Runner exits cleanly.
    completed = runner.run(
        max_iterations=10,
        max_duration_seconds=5.0,
    )

    assert completed == 1
    # Verify position was opened
    assert pm.open_position_count == 1
    assert "BTCUSDT" in pm.positions
    assert len(pm.closed_trades) == 0

    # Reload from disk: confirm position is STILL persisted and NOT liquidated
    loaded_pm = PaperPortfolioManager.load_from_file(state_file)
    assert loaded_pm.open_position_count == 1
    assert "BTCUSDT" in loaded_pm.positions
    assert len(loaded_pm.closed_trades) == 0
    assert loaded_pm.positions["BTCUSDT"].quantity == pm.positions["BTCUSDT"].quantity


@pytest.mark.parametrize("val", [0.0, -10.0, float("nan"), float("inf")])
def test_invalid_max_duration_seconds_rejected_by_runner(val: float) -> None:
    """Task 2 Requirement 8: Reject invalid duration values in ScannerRunner.run."""
    scanner = DummyScanner()
    runner = ScannerRunner(scanner=scanner)

    with pytest.raises(ValidationError, match="max_duration_seconds must be a positive finite number"):
        runner.run(max_duration_seconds=val)


@pytest.mark.parametrize("val", ["0.0", "-10.0", "nan", "inf"])
def test_invalid_max_duration_seconds_rejected_by_cli(
    capsys: pytest.CaptureFixture[str], val: str
) -> None:
    """Task 2 Requirement 8: Reject invalid duration values in CLI."""
    exit_code = main(["--max-duration-seconds", val])
    assert exit_code == 1
    err = capsys.readouterr().err
    assert "--max-duration-seconds must be a positive finite number" in err


def test_existing_invocations_without_new_flags_retain_prior_behavior(
    monkeypatch: pytest.MonkeyPatch
) -> None:
    """Requirement 7: Invocations without new flags retain prior behavior."""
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


def test_cli_help_is_free_of_runtime_warnings() -> None:
    """Requirement 11: `python -m src.scanner_runner --help` remains free of RuntimeWarnings."""
    result = subprocess.run(
        [sys.executable, "-W", "error", "-m", "src.scanner_runner", "--help"],
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0
    assert "usage:" in result.stdout
    assert "RuntimeWarning" not in result.stderr
    assert result.stderr.strip() == ""
