"""Unit and integration tests for Process Lifecycle and OS Signal Handling (Milestone 12 Step 5).

Covers:
- Graceful shutdown requested during active scanner execution.
- No new scan iterations begin once shutdown is requested.
- Idempotent repeated shutdown requests.
- SignalShutdownContext registration and safe handler restoration.
- Resilience when signals are unsupported or unregistrable (e.g. worker threads).
- Partial initialization cleanup in create_scanner_runner.
- Resource closure when owned vs preserved when injected.
- Persistent alert deduplication state survival across runner shutdowns.
- Alert rollback consistency on delivery failure during shutdown.
- CLI main() lifecycle and exit semantics.
"""

from __future__ import annotations

import signal
import sys
import threading
import time
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
import requests

from src.candlestick import Candle, CandlestickClient
from src.config import AppConfig
from src.market_data import BinanceMarketDataClient, MarketDataError, ValidationError
from src.scanner import (
    AlertDeduplicator,
    MarketScanner,
    ScannerAlert,
    ScannerConfig,
)
from src.scanner_runner import (
    ScannerRunner,
    SignalShutdownContext,
    create_scanner_runner,
    main,
    run_scanner,
)
from src.signals import SIGNAL_BUY, SignalEngine
from src.telegram_notifier import (
    TelegramClient,
    TelegramConfig,
    TelegramDeliveryError,
    TelegramNetworkError,
)


def make_test_alert(
    symbol: str = "BTCUSDT",
    timeframe: str = "5m",
    candle_close_time: int = 1_700_000_300_000,
    signal_type: str = SIGNAL_BUY,
) -> ScannerAlert:
    """Create a validated ScannerAlert for testing."""
    return ScannerAlert(
        symbol=symbol,
        timeframe=timeframe,
        candle_close_time=candle_close_time,
        signal=signal_type,
        rationale="Strong RSI momentum.",
        trend_regime="BULLISH",
        latest_close=65_000.0,
        indicators={"rsi": 65.0},
        generated_at=1_700_000_305_000,
    )


class MockLifecycleScanner(MarketScanner):
    """Mock MarketScanner for lifecycle testing."""

    def __init__(
        self,
        config: ScannerConfig | None = None,
        responses: list[Any] | None = None,
        candlestick_client: CandlestickClient | None = None,
        deduplicator: AlertDeduplicator | None = None,
    ) -> None:
        cfg = config or ScannerConfig(symbols=("BTCUSDT",), timeframe="5m")
        client = candlestick_client or CandlestickClient(config=AppConfig())
        engine = SignalEngine()
        dedup = deduplicator or AlertDeduplicator(max_history=cfg.max_dedup_history)
        super().__init__(
            config=cfg,
            candlestick_client=client,
            signal_engine=engine,
            deduplicator=dedup,
        )
        self._responses = list(responses) if responses is not None else [[]]
        self.scan_count = 0

    def scan_once(self, reference_time_ms: int | None = None) -> list[ScannerAlert]:
        self.scan_count += 1
        if self._responses:
            item = self._responses.pop(0)
            if isinstance(item, Exception):
                raise item
            if callable(item):
                return item()
            return item
        return []


# ==============================================================================
# 1. Graceful Shutdown & Scan Iteration Control Tests
# ==============================================================================

def test_shutdown_requested_before_run_starts() -> None:
    """Verify that if shutdown is requested before run() begins, zero iterations run."""
    scanner = MockLifecycleScanner(responses=[[]])
    runner = ScannerRunner(scanner=scanner)

    runner.request_shutdown("Pre-run abort")
    assert runner.is_shutdown_requested is True

    completed = runner.run(max_iterations=10)
    assert completed == 0
    assert scanner.scan_count == 0


def test_shutdown_requested_during_active_scan_iteration() -> None:
    """Verify shutdown requested during scan_once finishes the active pass and stops."""
    alert = make_test_alert()
    runner_ref: list[ScannerRunner] = []

    def scan_callback() -> list[ScannerAlert]:
        if runner_ref:
            runner_ref[0].request_shutdown("SIGTERM")
        return [alert]

    scanner = MockLifecycleScanner(responses=[scan_callback, []])
    output_lines: list[str] = []
    delivered_alerts: list[ScannerAlert] = []

    runner = ScannerRunner(
        scanner=scanner,
        output_fn=output_lines.append,
        on_alert_fn=delivered_alerts.append,
    )
    runner_ref.append(runner)

    completed = runner.run(max_iterations=5)
    # The active iteration completes and delivers its alert safely
    assert completed == 1
    assert scanner.scan_count == 1
    assert delivered_alerts == [alert]
    assert any("BTCUSDT" in line for line in output_lines)
    assert any("SIGTERM" in line for line in output_lines)


def test_no_new_scan_begins_after_shutdown_requested() -> None:
    """Verify that no subsequent iteration starts after shutdown is requested in on_alert_fn."""
    alert = make_test_alert()
    runner_ref: list[ScannerRunner] = []

    def on_alert(a: ScannerAlert) -> None:
        if runner_ref:
            runner_ref[0].request_shutdown("Stop after first alert")

    scanner = MockLifecycleScanner(responses=[[alert], [], []])
    runner = ScannerRunner(
        scanner=scanner,
        on_alert_fn=on_alert,
    )
    runner_ref.append(runner)

    completed = runner.run(max_iterations=10)
    assert completed == 1
    assert scanner.scan_count == 1


def test_repeated_shutdown_requests_are_idempotent() -> None:
    """Verify that multiple shutdown requests do not corrupt state or raise errors."""
    scanner = MockLifecycleScanner(responses=[[]])
    runner = ScannerRunner(scanner=scanner)

    runner.request_shutdown("Initial signal")
    runner.request_shutdown("Second signal")
    runner.request_shutdown("Third signal")

    assert runner.is_shutdown_requested is True
    # Preserves initial reason
    assert runner._shutdown_reason == "Initial signal"

    completed = runner.run(max_iterations=5)
    assert completed == 0


def test_responsive_sleep_interrupted_by_shutdown() -> None:
    """Verify that default sleep_fn unblocks promptly when shutdown is requested."""
    scanner = MockLifecycleScanner(responses=[[], []])
    runner = ScannerRunner(
        scanner=scanner,
        poll_interval_seconds=60.0,  # Long poll interval
    )

    def trigger_delayed_shutdown() -> None:
        time.sleep(0.05)
        runner.request_shutdown("Responsive test")

    t = threading.Thread(target=trigger_delayed_shutdown, daemon=True)
    t.start()

    start_time = time.time()
    completed = runner.run(max_iterations=5)
    elapsed = time.time() - start_time

    assert completed == 1
    # Should exit within a fraction of a second, far below the 60s poll interval
    assert elapsed < 5.0
    t.join(timeout=1.0)


# ==============================================================================
# 2. OS Signal Handling Context Tests
# ==============================================================================

def test_signal_shutdown_context_registers_and_restores() -> None:
    """Verify SignalShutdownContext saves previous handlers and restores them on exit."""
    recorded_reasons: list[str] = []

    def on_shutdown(sig_name: str) -> None:
        recorded_reasons.append(sig_name)

    ctx = SignalShutdownContext(on_shutdown)
    orig_sigint = signal.getsignal(signal.SIGINT)

    with ctx:
        assert ctx.is_installed is True
        # In main thread, handler should now be installed
        current_sigint = signal.getsignal(signal.SIGINT)
        assert current_sigint == ctx._handler

    assert ctx.is_installed is False
    restored_sigint = signal.getsignal(signal.SIGINT)
    assert restored_sigint == orig_sigint


def test_signal_shutdown_context_handler_invokes_target() -> None:
    """Verify _handler delegates minimally to the target callback without I/O or logging."""
    received_signals: list[str] = []

    def target(name: str) -> None:
        received_signals.append(name)

    ctx = SignalShutdownContext(target)
    # Direct handler invocation simulates Python runtime signal dispatch
    ctx._handler(signal.SIGINT, None)

    assert received_signals == ["SIGINT"]


def test_signal_shutdown_context_unsupported_or_unregistrable_signal() -> None:
    """Verify that ValueError/OSError on signal registration is caught safely without crashing."""
    target = MagicMock()
    ctx = SignalShutdownContext(target, signals=[signal.SIGINT])

    with patch("signal.signal", side_effect=ValueError("signal only works in main thread")):
        # Must not raise
        ctx.install()
        assert ctx.is_installed is True
        ctx.restore()
        assert ctx.is_installed is False


def test_runner_run_with_install_signal_handlers_flag() -> None:
    """Verify ScannerRunner.run(install_signal_handlers=True) executes and restores cleanly."""
    scanner = MockLifecycleScanner(responses=[[]])
    runner = ScannerRunner(scanner=scanner)

    orig_handler = signal.getsignal(signal.SIGINT)
    completed = runner.run(max_iterations=1, install_signal_handlers=True)

    assert completed == 1
    # Signal handlers must be cleanly restored after run completes
    assert signal.getsignal(signal.SIGINT) == orig_handler


# ==============================================================================
# 3. Resource Ownership and Cleanup Tests
# ==============================================================================

def test_binance_market_data_client_session_close() -> None:
    """Verify BinanceMarketDataClient closes internally owned sessions and enters context."""
    client = BinanceMarketDataClient(config=AppConfig())
    session = client._session
    assert client._injected_session is False

    with patch.object(session, "close") as mock_close:
        client.close()
        mock_close.assert_called_once()

    # Re-closing is safe
    client.close()


def test_binance_market_data_client_injected_session_not_closed() -> None:
    """Verify BinanceMarketDataClient does NOT close an injected external session."""
    injected_session = requests.Session()
    client = BinanceMarketDataClient(config=AppConfig(), session=injected_session)
    assert client._injected_session is True

    with patch.object(injected_session, "close") as mock_close:
        client.close()
        mock_close.assert_not_called()
    injected_session.close()


def test_market_scanner_close_closes_candlestick_client() -> None:
    """Verify MarketScanner.close() delegates to candlestick_client.close()."""
    mock_client = MagicMock(spec=CandlestickClient)
    scanner = MarketScanner(
        config=ScannerConfig(symbols=("BTCUSDT",)),
        candlestick_client=mock_client,
        signal_engine=SignalEngine(),
    )
    scanner.close()
    mock_client.close.assert_called_once()


def test_create_scanner_runner_owns_and_closes_resources() -> None:
    """Verify create_scanner_runner creates owned resources that are closed by runner.close()."""
    runner = create_scanner_runner()
    assert runner._close_scanner is True

    with patch.object(runner.scanner.candlestick_client, "close") as mock_close:
        runner.close()
        mock_close.assert_called_once()

    assert runner.is_closed is True
    # Repeated close is idempotent
    runner.close()


def test_scanner_runner_does_not_close_injected_dependencies() -> None:
    """Verify runner created with injected scanner and telegram_client does not close them."""
    candlestick_client = CandlestickClient(config=AppConfig(), session=requests.Session())
    scanner = MarketScanner(
        config=ScannerConfig(symbols=("BTCUSDT",)),
        candlestick_client=candlestick_client,
        signal_engine=SignalEngine(),
    )
    telegram_client = TelegramClient(
        config=TelegramConfig(enabled=True, bot_token="fake-token", chat_id="123"),
        session=requests.Session(),
    )

    runner = ScannerRunner(
        scanner=scanner,
        telegram_client=telegram_client,
        close_scanner=False,
        close_telegram_client=False,
    )

    with patch.object(candlestick_client, "close") as mock_sc_close, \
         patch.object(telegram_client, "close") as mock_tg_close:
        runner.close()
        mock_sc_close.assert_not_called()
        mock_tg_close.assert_not_called()

    candlestick_client.close()
    telegram_client.close()


def test_partial_initialization_cleanup_in_create_scanner_runner() -> None:
    """Verify create_scanner_runner closes newly created CandlestickClient if initialization fails."""
    closed_clients: list[Any] = []

    real_candlestick_init = CandlestickClient.__init__

    def tracked_init(self: Any, *args: Any, **kwargs: Any) -> None:
        real_candlestick_init(self, *args, **kwargs)
        orig_close = self.close
        def tracked_close() -> None:
            closed_clients.append(self)
            orig_close()
        self.close = tracked_close

    with patch.object(CandlestickClient, "__init__", tracked_init), \
         patch("src.scanner_runner.MarketScanner", side_effect=ValidationError("Simulated scanner init failure")):
        with pytest.raises(ValidationError, match="Simulated scanner init failure"):
            create_scanner_runner()

    # The CandlestickClient created before the failure should have been closed
    assert len(closed_clients) == 1


# ==============================================================================
# 4. State Persistence and Delivery Rollback Across Shutdown Tests
# ==============================================================================

def test_persistent_state_survives_runner_shutdown(tmp_path: Path) -> None:
    """Verify deduplication state file survives runner shutdown and prevents re-alerting."""
    state_file = tmp_path / "lifecycle_state.json"
    alert = make_test_alert(candle_close_time=1_700_000_100_000)

    # Instance 1: Alert is generated and runner shuts down
    scanner_1 = MockLifecycleScanner(
        config=ScannerConfig(symbols=("BTCUSDT",), state_file_path=state_file),
        responses=[[alert]],
        deduplicator=AlertDeduplicator(max_history=10, state_file_path=state_file),
    )
    scanner_1.deduplicator.record_alert(alert)

    runner_1 = ScannerRunner(scanner=scanner_1)
    runner_1.run(max_iterations=1)
    runner_1.close()

    assert state_file.exists()

    # Instance 2: Reload from disk after shutdown
    dedup_2 = AlertDeduplicator(max_history=10, state_file_path=state_file)
    assert dedup_2.is_recorded_alert(alert) is True
    # Trying to record the same alert again returns False (deduplicated)
    assert dedup_2.record_alert(alert) is False


def test_delivery_failure_rolls_back_dedup_even_if_shutdown_requested() -> None:
    """Verify TelegramDeliveryError triggers rollback so failed alert is not lost on shutdown."""
    alert = make_test_alert()
    mock_tg = MagicMock(spec=TelegramClient)
    mock_tg.is_enabled = True
    mock_tg.send_alert.side_effect = TelegramNetworkError("Delivery timed out")

    scanner = MockLifecycleScanner(responses=[[alert]])
    scanner.deduplicator.record_alert(alert)
    assert scanner.deduplicator.is_recorded_alert(alert) is True

    runner = ScannerRunner(
        scanner=scanner,
        telegram_client=mock_tg,
    )

    def failing_send_with_shutdown(a: ScannerAlert) -> None:
        runner.request_shutdown("Shutdown during failed delivery")
        raise TelegramNetworkError("Delivery timed out")

    mock_tg.send_alert.side_effect = failing_send_with_shutdown

    completed = runner.run(max_iterations=5)
    assert completed == 1
    # Alert was rolled back because delivery failed!
    assert scanner.deduplicator.is_recorded_alert(alert) is False


# ==============================================================================
# 5. CLI main() Lifecycle & Signal Exit Semantics Tests
# ==============================================================================

def test_main_cli_clean_execution_and_resource_close(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify main() executes requested iterations and closes runner cleanly."""
    mock_runner = MagicMock(spec=ScannerRunner)
    mock_runner.run.return_value = 1

    monkeypatch.setattr(
        "src.scanner_runner.create_scanner_runner",
        lambda **kwargs: mock_runner,
    )

    exit_code = main(["--iterations", "1", "--timeframe", "5m"])
    assert exit_code == 0
    mock_runner.run.assert_called_once_with(max_iterations=1, install_signal_handlers=True)
    mock_runner.close.assert_called_once()


def test_main_cli_keyboard_interrupt_exits_with_code_0(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify main() catching KeyboardInterrupt exits with status 0 and closes runner."""
    mock_runner = MagicMock(spec=ScannerRunner)
    mock_runner.run.side_effect = KeyboardInterrupt()

    monkeypatch.setattr(
        "src.scanner_runner.create_scanner_runner",
        lambda **kwargs: mock_runner,
    )

    exit_code = main(["--iterations", "1"])
    assert exit_code == 0
    mock_runner.close.assert_called_once()


def test_main_cli_validation_error_closes_resources_and_exits_1(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Verify main() on validation error exits with code 1 and writes to stderr."""
    exit_code = main(["--poll-interval", "0"])
    assert exit_code == 1
    captured = capsys.readouterr()
    assert "Error:" in captured.err
