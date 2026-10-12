"""Unit and Integration Tests for Continuous Scanner Runner and Terminal Interface.

Tests verify:
- Terminal alert card formatting and UTC timestamps
- Configuration wiring reusing AppConfig.default_symbols
- Runner lifecycle: single iteration, multiple iterations, indefinite mode
- Sleep occurs strictly between iterations and never after the final iteration
- Deterministic shutdown through injected stop_event
- Graceful Ctrl+C (KeyboardInterrupt) handling
- Multiple alerts and empty scans presentation
- Transient MarketDataError resilience and prevention of tight retry loops
- Unhandled programmer exceptions (TypeError, AttributeError) propagate cleanly
- Zero side effects on module import and CLI entry point execution
"""

from __future__ import annotations

import threading
from types import MappingProxyType
from typing import Any, Callable, Sequence
from unittest.mock import MagicMock, patch

import pytest

from src.candlestick import Candle, CandlestickClient
from src.config import AppConfig
from src.market_data import MarketDataError, NetworkError, ValidationError
from src.scanner import (
    AlertDeduplicator,
    MarketScanner,
    ScannerAlert,
    ScannerConfig,
)
from src.scanner_runner import (
    ScannerRunner,
    create_scanner_config_from_app_config,
    create_scanner_runner,
    format_alert,
    main,
    run_scanner,
)
from src.signals import (
    SIGNAL_BUY,
    SIGNAL_HOLD,
    SIGNAL_SELL,
    SignalEngine,
    TradingSignal,
)
from src.telegram_notifier import (
    TelegramClient,
    TelegramConfig,
    TelegramDeliveryError,
    TelegramNetworkError,
    TelegramServerError,
)



# ==============================================================================
# Helper Factories and Test Doubles
# ==============================================================================

def make_sample_alert(
    symbol: str = "BTCUSDT",
    timeframe: str = "5m",
    candle_close_time: int = 1_700_000_299_999,
    signal: str = SIGNAL_BUY,
    rationale: str = "Bullish RSI momentum and trend alignment.",
    trend_regime: str = "BULLISH",
    latest_close: float = 68_000.50,
    indicators: dict[str, Any] | None = None,
    generated_at: int = 1_700_000_305_000,
) -> ScannerAlert:
    """Create a validated ScannerAlert for testing."""
    ind_map = indicators if indicators is not None else {
        "rsi": 62.5,
        "fast_sma": 67_500.0,
        "slow_sma": 67_000.0,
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


class MockScanner(MarketScanner):
    """Test double for MarketScanner returning predetermined alert sequences."""

    def __init__(
        self,
        config: ScannerConfig | None = None,
        responses: list[list[ScannerAlert] | Exception] | None = None,
    ) -> None:
        cfg = config or ScannerConfig()
        super().__init__(
            config=cfg,
            candlestick_client=CandlestickClient(),
            signal_engine=SignalEngine(),
            deduplicator=AlertDeduplicator(max_history=cfg.max_dedup_history),
        )
        self.responses: list[list[ScannerAlert] | Exception] = responses or [[]]
        self.scan_count: int = 0

    def scan_once(self, *, reference_time_ms: int | None = None) -> list[ScannerAlert]:
        if self.scan_count < len(self.responses):
            resp = self.responses[self.scan_count]
        else:
            resp = []
        self.scan_count += 1

        if isinstance(resp, BaseException):
            raise resp
        return list(resp)


# ==============================================================================
# 1. Terminal Alert Presentation Tests (format_alert)
# ==============================================================================

def test_format_alert_buy() -> None:
    """Verify format_alert renders all required fields including readable UTC time."""
    # 1_700_000_299_999 epoch ms corresponds to 2023-11-14 22:18:19 UTC
    alert = make_sample_alert(
        symbol="BTCUSDT",
        timeframe="5m",
        candle_close_time=1_700_000_299_999,
        signal=SIGNAL_BUY,
        latest_close=68000.50,
        trend_regime="BULLISH",
        rationale="Strong buyer pressure.",
        indicators={"rsi": 65.5, "flag": True, "none_val": None},
    )

    formatted = format_alert(alert)

    assert "CRYPTO SIGNAL ALERT: [BUY] BTCUSDT (5m)" in formatted
    assert "Symbol:             BTCUSDT" in formatted
    assert "Timeframe:          5m" in formatted
    assert "Signal:             BUY" in formatted
    assert "Latest Close:       68,000.50" in formatted
    assert "Trend Regime:       BULLISH" in formatted
    assert "Candle Close (UTC): 2023-11-14 22:18:19 UTC" in formatted
    assert f"Alert ID:           {alert.alert_id}" in formatted
    assert "Rationale:          Strong buyer pressure." in formatted
    assert "Indicators:" in formatted
    assert "rsi: 65.50" in formatted
    assert "flag: True" in formatted
    assert "none_val: None" in formatted


def test_format_alert_sell() -> None:
    """Verify format_alert renders SELL signal badge and bearish regime."""
    alert = make_sample_alert(
        symbol="ETHUSDT",
        timeframe="15m",
        signal=SIGNAL_SELL,
        trend_regime="BEARISH",
        latest_close=3200.25,
        rationale="Bearish EMA breakdown.",
    )

    formatted = format_alert(alert)
    assert "[SELL] ETHUSDT (15m)" in formatted
    assert "Signal:             SELL" in formatted
    assert "Trend Regime:       BEARISH" in formatted
    assert "Latest Close:       3,200.25" in formatted


def test_format_alert_empty_indicators() -> None:
    """Verify format_alert handles empty indicators gracefully."""
    alert = ScannerAlert(
        symbol="SOLUSDT",
        timeframe="5m",
        candle_close_time=1_700_000_000_000,
        signal=SIGNAL_BUY,
        rationale="Simple signal",
        trend_regime="NEUTRAL",
        latest_close=150.0,
        indicators={},
        generated_at=1_700_000_005_000,
    )
    formatted = format_alert(alert)
    assert "SOLUSDT (5m)" in formatted
    assert "Indicators:" not in formatted


# ==============================================================================
# 2. Configuration Wiring Tests
# ==============================================================================

def test_create_scanner_config_from_app_config_defaults() -> None:
    """Verify configuration wiring reuses AppConfig.default_symbols without duplicate hardcoding."""
    app_cfg = AppConfig(
        default_symbols=("BTCUSDT", "ETHUSDT", "SOLUSDT"),
        default_candle_limit=150,
    )

    config = create_scanner_config_from_app_config(app_cfg)
    assert config.symbols == ("BTCUSDT", "ETHUSDT", "SOLUSDT")
    assert config.candle_limit == 150
    assert config.timeframe == "5m"
    assert config.poll_interval_seconds == 30.0
    assert config.alert_on_signals == (SIGNAL_BUY, SIGNAL_SELL)


def test_create_scanner_config_from_app_config_custom_overrides() -> None:
    """Verify explicit parameters override AppConfig defaults."""
    app_cfg = AppConfig(default_symbols=("BTCUSDT",))

    config = create_scanner_config_from_app_config(
        app_cfg,
        symbols=["BNBUSDT", "ADAUSDT"],
        timeframe="15m",
        candle_limit=200,
        poll_interval_seconds=15.0,
        alert_on_signals=[SIGNAL_BUY, SIGNAL_SELL, SIGNAL_HOLD],
        max_dedup_history=500,
    )

    assert config.symbols == ("BNBUSDT", "ADAUSDT")
    assert config.timeframe == "15m"
    assert config.candle_limit == 200
    assert config.poll_interval_seconds == 15.0
    assert config.alert_on_signals == (SIGNAL_BUY, SIGNAL_SELL, SIGNAL_HOLD)
    assert config.max_dedup_history == 500


def test_create_scanner_runner_assembly() -> None:
    """Verify create_scanner_runner assembles MarketScanner and ScannerRunner cleanly."""
    runner = create_scanner_runner(
        app_config=AppConfig(default_symbols=("BTCUSDT", "ETHUSDT")),
        poll_interval_seconds=10.0,
    )
    assert isinstance(runner, ScannerRunner)
    assert runner.poll_interval_seconds == 10.0
    assert runner.scanner.config.symbols == ("BTCUSDT", "ETHUSDT")


# ==============================================================================
# 3. ScannerRunner Initialization and Validation Tests
# ==============================================================================

def test_scanner_runner_init_validation() -> None:
    """Verify ScannerRunner rejects invalid scanner, interval, or callbacks."""
    scanner = MockScanner()

    with pytest.raises(ValidationError, match="Expected MarketScanner instance"):
        ScannerRunner(scanner="not-a-scanner")  # type: ignore[arg-type]

    with pytest.raises(ValidationError, match="poll_interval_seconds must be a positive number"):
        ScannerRunner(scanner, poll_interval_seconds=0.0)

    with pytest.raises(ValidationError, match="poll_interval_seconds must be a positive number"):
        ScannerRunner(scanner, poll_interval_seconds=-5.0)

    with pytest.raises(ValidationError, match="poll_interval_seconds must be a positive number"):
        ScannerRunner(scanner, poll_interval_seconds=True)  # type: ignore[arg-type]

    with pytest.raises(ValidationError, match="output_fn must be a callable"):
        ScannerRunner(scanner, output_fn="not-callable")  # type: ignore[arg-type]

    with pytest.raises(ValidationError, match="sleep_fn must be a callable"):
        ScannerRunner(scanner, sleep_fn="not-callable")  # type: ignore[arg-type]

    with pytest.raises(ValidationError, match="on_alert_fn must be a callable"):
        ScannerRunner(scanner, on_alert_fn="not-callable")  # type: ignore[arg-type]


@pytest.mark.parametrize("invalid_iter", [0, -1, True, False, "5", 5.5])
def test_scanner_runner_invalid_max_iterations(invalid_iter: object) -> None:
    """Verify max_iterations rejects non-positive or non-integer values."""
    runner = ScannerRunner(MockScanner())
    with pytest.raises(ValidationError, match="max_iterations must be a positive integer"):
        runner.run(max_iterations=invalid_iter)  # type: ignore[arg-type]


# ==============================================================================
# 4. Iteration Count and Sleep Timing Tests
# ==============================================================================

def test_run_single_iteration_does_not_sleep() -> None:
    """Verify single iteration scan does not call sleep_fn after completion."""
    sleep_calls: list[float] = []
    output_calls: list[str] = []

    scanner = MockScanner(responses=[[]])
    runner = ScannerRunner(
        scanner=scanner,
        sleep_fn=sleep_calls.append,
        output_fn=output_calls.append,
    )

    completed = runner.run(max_iterations=1)
    assert completed == 1
    assert scanner.scan_count == 1
    # Sleep must NOT be called after the final iteration
    assert len(sleep_calls) == 0


def test_run_multiple_iterations_sleeps_strictly_between() -> None:
    """Verify for N iterations, sleep_fn is called exactly N - 1 times with poll interval."""
    sleep_calls: list[float] = []
    scanner = MockScanner(responses=[[], [], []])
    runner = ScannerRunner(
        scanner=scanner,
        poll_interval_seconds=12.5,
        sleep_fn=sleep_calls.append,
    )

    completed = runner.run(max_iterations=3)
    assert completed == 3
    assert scanner.scan_count == 3
    # Exactly 2 sleeps for 3 iterations
    assert len(sleep_calls) == 2
    assert sleep_calls == [12.5, 12.5]


def test_run_zero_iterations_with_pre_set_stop_event() -> None:
    """Verify runner exits immediately with 0 iterations if stop_event is already set."""
    stop_event = threading.Event()
    stop_event.set()

    sleep_calls: list[float] = []
    scanner = MockScanner()
    runner = ScannerRunner(scanner=scanner, sleep_fn=sleep_calls.append)

    completed = runner.run(stop_event=stop_event)
    assert completed == 0
    assert scanner.scan_count == 0
    assert len(sleep_calls) == 0


# ==============================================================================
# 5. Stop Event and Indefinite Loop Control Tests
# ==============================================================================

def test_run_indefinite_stopped_via_injected_stop_event() -> None:
    """Verify indefinite loop (max_iterations=None) terminates deterministically via stop_event."""
    stop_event = threading.Event()
    sleep_count = 0

    def fake_sleep(dur: float) -> None:
        nonlocal sleep_count
        sleep_count += 1
        if sleep_count >= 2:
            stop_event.set()

    scanner = MockScanner(responses=[[], [], []])
    runner = ScannerRunner(
        scanner=scanner,
        poll_interval_seconds=5.0,
        sleep_fn=fake_sleep,
    )

    # Indefinite run stopped after 2 iterations by stop_event
    completed = runner.run(max_iterations=None, stop_event=stop_event)
    assert completed == 2
    assert sleep_count == 2


def test_run_stopped_via_on_alert_callback() -> None:
    """Verify stop_event signaled inside on_alert_fn stops the loop before sleeping."""
    stop_event = threading.Event()
    sleep_calls: list[float] = []
    alert = make_sample_alert()

    def on_alert(a: ScannerAlert) -> None:
        stop_event.set()

    scanner = MockScanner(responses=[[alert], []])
    runner = ScannerRunner(
        scanner=scanner,
        sleep_fn=sleep_calls.append,
        on_alert_fn=on_alert,
    )

    completed = runner.run(max_iterations=5, stop_event=stop_event)
    assert completed == 1
    # Stopped immediately after alert in iteration 1 -> no sleep
    assert len(sleep_calls) == 0


# ==============================================================================
# 6. KeyboardInterrupt (Ctrl+C) Graceful Shutdown Tests
# ==============================================================================

def test_run_keyboard_interrupt_during_sleep() -> None:
    """Verify KeyboardInterrupt during sleep exits cleanly and outputs exit message."""
    output_messages: list[str] = []

    def interrupting_sleep(dur: float) -> None:
        raise KeyboardInterrupt()

    scanner = MockScanner(responses=[[], []])
    runner = ScannerRunner(
        scanner=scanner,
        sleep_fn=interrupting_sleep,
        output_fn=output_messages.append,
    )

    completed = runner.run(max_iterations=5)
    # Iteration 1 completed before interrupt during sleep
    assert completed == 1
    assert any("Scanner stopped by user (Ctrl+C)" in msg for msg in output_messages)


def test_run_keyboard_interrupt_during_scan_once() -> None:
    """Verify KeyboardInterrupt during scan_once exits cleanly without crashing."""
    output_messages: list[str] = []
    scanner = MockScanner(responses=[KeyboardInterrupt()])
    runner = ScannerRunner(
        scanner=scanner,
        output_fn=output_messages.append,
    )

    completed = runner.run(max_iterations=5)
    assert completed == 0
    assert any("Scanner stopped by user (Ctrl+C)" in msg for msg in output_messages)


# ==============================================================================
# 7. Alert Emission and Presentation Tests
# ==============================================================================

def test_run_presents_multiple_alerts() -> None:
    """Verify multiple alerts from a scan pass are formatted and passed to output_fn."""
    alert1 = make_sample_alert(symbol="BTCUSDT", signal=SIGNAL_BUY)
    alert2 = make_sample_alert(symbol="ETHUSDT", signal=SIGNAL_SELL)

    output_lines: list[str] = []
    emitted_alerts: list[ScannerAlert] = []

    scanner = MockScanner(responses=[[alert1, alert2]])
    runner = ScannerRunner(
        scanner=scanner,
        output_fn=output_lines.append,
        on_alert_fn=emitted_alerts.append,
    )

    completed = runner.run(max_iterations=1)
    assert completed == 1
    assert len(output_lines) == 2
    assert "BTCUSDT" in output_lines[0]
    assert "ETHUSDT" in output_lines[1]
    assert emitted_alerts == [alert1, alert2]


def test_run_empty_scan_produces_no_output() -> None:
    """Verify empty scan produces zero terminal outputs."""
    output_lines: list[str] = []
    scanner = MockScanner(responses=[[]])
    runner = ScannerRunner(scanner=scanner, output_fn=output_lines.append)

    completed = runner.run(max_iterations=1)
    assert completed == 1
    assert len(output_lines) == 0


def test_run_suppresses_hold_signals_when_unconfigured() -> None:
    """Verify HOLD signal is not displayed if not present in alert_on_signals."""
    hold_alert = make_sample_alert(signal=SIGNAL_HOLD)
    output_lines: list[str] = []

    # Config only alerts on BUY, SELL
    config = ScannerConfig(alert_on_signals=(SIGNAL_BUY, SIGNAL_SELL))
    scanner = MockScanner(config=config, responses=[[hold_alert]])
    runner = ScannerRunner(scanner=scanner, output_fn=output_lines.append)

    runner.run(max_iterations=1)
    assert len(output_lines) == 0


# ==============================================================================
# 8. Failure Resilience and Programmer Error Propagation Tests
# ==============================================================================

def test_run_handles_transient_market_data_error_and_sleeps() -> None:
    """Verify transient MarketDataError is caught, logged, and sleeps before retrying."""
    sleep_calls: list[float] = []
    alert = make_sample_alert()

    # Pass 1 raises NetworkError, Pass 2 succeeds
    scanner = MockScanner(responses=[
        NetworkError("Binance 502 Bad Gateway"),
        [alert],
    ])
    runner = ScannerRunner(
        scanner=scanner,
        poll_interval_seconds=10.0,
        sleep_fn=sleep_calls.append,
    )

    completed = runner.run(max_iterations=2)
    assert completed == 2
    assert scanner.scan_count == 2
    # Sleep must be called between Pass 1 and Pass 2 to prevent tight loop
    assert len(sleep_calls) == 1
    assert sleep_calls == [10.0]


def test_run_does_not_mask_programmer_errors() -> None:
    """Verify programmer bugs (TypeError, AttributeError) are NOT caught by the runner."""
    scanner = MockScanner(responses=[TypeError("Bug in calculation")])
    runner = ScannerRunner(scanner=scanner)

    with pytest.raises(TypeError, match="Bug in calculation"):
        runner.run(max_iterations=1)

    scanner_attr = MockScanner(responses=[AttributeError("Object has no attribute 'foo'")])
    runner_attr = ScannerRunner(scanner=scanner_attr)

    with pytest.raises(AttributeError, match="Object has no attribute 'foo'"):
        runner_attr.run(max_iterations=1)


# ==============================================================================
# 9. Convenience run_scanner Function and CLI Tests
# ==============================================================================

def test_run_scanner_convenience_function() -> None:
    """Verify run_scanner convenience function instantiates runner and executes cleanly."""
    sleep_calls: list[float] = []
    scanner = MockScanner(responses=[[]])

    completed = run_scanner(
        scanner=scanner,
        max_iterations=1,
        sleep_fn=sleep_calls.append,
    )
    assert completed == 1


def test_module_import_has_no_side_effects() -> None:
    """Verify importing scanner_runner does not execute any scans or print output."""
    import subprocess
    import sys

    # Execute import in an isolated subprocess to verify zero import-time side effects
    # without mutating in-process module dictionaries or reloading dependencies.
    code = (
        "import sys\n"
        "import src.scanner_runner\n"
        "assert hasattr(src.scanner_runner, 'ScannerRunner')\n"
    )
    res = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
    assert res.returncode == 0, f"Import had unexpected side effects: {res.stderr}"


def test_main_cli_execution_with_iterations(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify main() entry point parses args and executes requested iterations."""
    import src.scanner_runner
    from src.scanner_runner import main

    mock_runner = MagicMock()
    mock_runner.run = MagicMock(return_value=1)
    monkeypatch.setattr(src.scanner_runner, "create_scanner_runner", lambda **kwargs: mock_runner)

    exit_code = main(["--iterations", "1", "--timeframe", "15m", "--poll-interval", "5.0"])
    assert exit_code == 0
    assert mock_runner.run.called
    assert mock_runner.run.call_args[1]["max_iterations"] == 1


# ==============================================================================
# 10. Step 4 Integration Tests (Exports, Shutdown, Error Boundaries, CLI)
# ==============================================================================

def test_public_exports_and_all() -> None:
    """Verify package public exports and __all__ declarations in src."""
    import src

    expected_exports = [
        "ScannerConfig",
        "ScannerAlert",
        "AlertDeduplicator",
        "MarketScanner",
        "ScannerRunner",
        "SignalShutdownContext",
        "format_alert",
        "create_scanner_config_from_app_config",
        "create_scanner_runner",
        "run_scanner",
    ]
    for sym in expected_exports:
        assert hasattr(src, sym), f"src is missing public export {sym}"
        assert sym in src.__all__, f"{sym} missing from src.__all__"


def test_no_circular_imports() -> None:
    """Verify that importing all scanner modules produces no circular dependency errors."""
    import subprocess
    import sys

    cmd = [
        sys.executable,
        "-c",
        "import src; import src.scanner; import src.scanner_runner; print('OK')",
    ]
    res = subprocess.run(cmd, capture_output=True, text=True, check=True)
    assert "OK" in res.stdout


def test_run_responsive_shutdown_using_stop_event_wait() -> None:
    """Verify runner uses stop_event.wait for interruptible sleep and shuts down responsively."""
    stop_event = threading.Event()
    wait_calls: list[float] = []

    # Mock stop_event.wait to track timeout argument and immediately signal the event
    real_wait = stop_event.wait

    def mock_wait(timeout: float | None = None) -> bool:
        if timeout is not None:
            wait_calls.append(timeout)
        stop_event.set()
        return True

    stop_event.wait = mock_wait  # type: ignore[method-assign]

    scanner = MockScanner(responses=[[], []])
    runner = ScannerRunner(
        scanner=scanner,
        poll_interval_seconds=25.0,
        # Default sleep_fn (time.sleep) is preserved so stop_event.wait branch is taken
    )

    completed = runner.run(max_iterations=5, stop_event=stop_event)
    assert completed == 1
    assert len(wait_calls) == 1
    assert wait_calls[0] == 25.0


def test_callback_failure_is_not_masked_as_scanner_market_data_error() -> None:
    """Verify that if an alert callback raises MarketDataError, it is NOT caught as a transient scan failure."""
    alert = make_sample_alert()
    scanner = MockScanner(responses=[[alert]])

    def failing_callback(a: ScannerAlert) -> None:
        raise MarketDataError("Callback failure should not be swallowed!")

    runner = ScannerRunner(
        scanner=scanner,
        on_alert_fn=failing_callback,
    )

    with pytest.raises(MarketDataError, match="Callback failure should not be swallowed!"):
        runner.run(max_iterations=1)


def test_output_fn_exception_propagates() -> None:
    """Verify that if output_fn raises an exception, it propagates out immediately."""
    alert = make_sample_alert()
    scanner = MockScanner(responses=[[alert]])

    def failing_output(text: str) -> None:
        raise RuntimeError("Terminal output crashed")

    runner = ScannerRunner(
        scanner=scanner,
        output_fn=failing_output,
    )

    with pytest.raises(RuntimeError, match="Terminal output crashed"):
        runner.run(max_iterations=1)


def test_format_alert_boundary_timestamp() -> None:
    """Verify format_alert renders epoch 1000 ms as exact 1970-01-01 00:00:01 UTC."""
    alert = make_sample_alert(candle_close_time=1_000)
    formatted = format_alert(alert)
    assert "Candle Close (UTC): 1970-01-01 00:00:01 UTC" in formatted


def test_main_cli_validation_error_exits_with_code_1_and_stderr(capsys: pytest.CaptureFixture[str]) -> None:
    """Verify main() exits with code 1 and writes concise error to stderr on invalid arguments."""
    from src.scanner_runner import main

    # Passing iterations 0
    exit_code = main(["--iterations", "0"])
    assert exit_code == 1
    captured = capsys.readouterr()
    assert "Error: max_iterations must be a positive integer" in captured.err

    # Passing negative poll-interval
    exit_code_poll = main(["--poll-interval", "-5.0"])
    assert exit_code_poll == 1
    captured_poll = capsys.readouterr()
    assert "Error: poll_interval_seconds must be a positive" in captured_poll.err


def test_main_cli_invalid_symbols_exits_with_code_1(capsys: pytest.CaptureFixture[str]) -> None:
    """Verify main() exits with code 1 and writes concise error to stderr when symbols are empty or malformed."""
    from src.scanner_runner import main

    exit_code = main(["--symbols", ""])
    assert exit_code == 1
    captured = capsys.readouterr()
    assert "Error: symbols cannot be empty" in captured.err


# ==============================================================================
# 11. Scanner-to-Telegram Integration Tests (Milestone 10 Step 3)
# ==============================================================================

def test_telegram_integration_disabled_by_default() -> None:
    """Verify Telegram integration is disabled by default in create_scanner_runner."""
    runner = create_scanner_runner()
    # When TELEGRAM_ENABLED is not in environment, telegram_client is None
    assert runner.telegram_client is None


def test_telegram_integration_disabled_client_not_invoked() -> None:
    """Verify disabled TelegramClient is not invoked when alerts are produced."""
    mock_client = MagicMock(spec=TelegramClient)
    mock_client.is_enabled = False

    alert = make_sample_alert()
    scanner = MockScanner(responses=[[alert]])
    output_lines: list[str] = []

    runner = ScannerRunner(
        scanner=scanner,
        telegram_client=mock_client,
        output_fn=output_lines.append,
    )

    completed = runner.run(max_iterations=1)
    assert completed == 1
    mock_client.send_alert.assert_not_called()
    assert any("CRYPTO SIGNAL ALERT: [BUY] BTCUSDT" in line for line in output_lines)


def test_telegram_integration_none_client_does_not_fail() -> None:
    """Verify telegram_client=None runs normally with zero errors."""
    alert = make_sample_alert()
    scanner = MockScanner(responses=[[alert]])
    output_lines: list[str] = []

    runner = ScannerRunner(
        scanner=scanner,
        telegram_client=None,
        output_fn=output_lines.append,
    )

    completed = runner.run(max_iterations=1)
    assert completed == 1
    assert any("CRYPTO SIGNAL ALERT" in line for line in output_lines)


def test_telegram_integration_enabled_client_sends_alert() -> None:
    """Verify enabled TelegramClient receives and dispatches eligible alerts."""
    mock_client = MagicMock(spec=TelegramClient)
    mock_client.is_enabled = True
    mock_client.send_alert.return_value = {"ok": True, "result": {"message_id": 999}}

    alert = make_sample_alert(symbol="BTCUSDT", signal=SIGNAL_BUY)
    scanner = MockScanner(responses=[[alert]])
    output_lines: list[str] = []

    runner = ScannerRunner(
        scanner=scanner,
        telegram_client=mock_client,
        output_fn=output_lines.append,
    )

    completed = runner.run(max_iterations=1)
    assert completed == 1
    mock_client.send_alert.assert_called_once_with(alert)
    assert any("CRYPTO SIGNAL ALERT: [BUY] BTCUSDT" in line for line in output_lines)


def test_telegram_integration_empty_scan_sends_nothing() -> None:
    """Verify empty scan iteration produces no Telegram calls."""
    mock_client = MagicMock(spec=TelegramClient)
    mock_client.is_enabled = True

    scanner = MockScanner(responses=[[]])
    runner = ScannerRunner(
        scanner=scanner,
        telegram_client=mock_client,
    )

    completed = runner.run(max_iterations=1)
    assert completed == 1
    mock_client.send_alert.assert_not_called()


def test_telegram_integration_deduplicated_alert_not_sent_twice() -> None:
    """Verify duplicate alerts on subsequent iterations are not re-sent to Telegram."""
    mock_client = MagicMock(spec=TelegramClient)
    mock_client.is_enabled = True

    alert = make_sample_alert()
    # Iteration 1 returns alert; iteration 2 returns empty (deduplicated)
    scanner = MockScanner(responses=[[alert], []])

    runner = ScannerRunner(
        scanner=scanner,
        telegram_client=mock_client,
    )

    completed = runner.run(max_iterations=2)
    assert completed == 2
    # Only sent once across both iterations
    assert mock_client.send_alert.call_count == 1


def test_telegram_integration_client_injection_without_credentials() -> None:
    """Verify client injection works in create_scanner_runner without environment variables."""
    mock_client = MagicMock(spec=TelegramClient)
    mock_client.is_enabled = True

    runner = create_scanner_runner(telegram_client=mock_client)
    assert runner.telegram_client is mock_client


def test_telegram_integration_delivery_failure_is_observable() -> None:
    """Verify TelegramDeliveryError is reported to terminal and logged, without crashing runner."""
    mock_client = MagicMock(spec=TelegramClient)
    mock_client.is_enabled = True
    mock_client.send_alert.side_effect = TelegramNetworkError("Request timed out connecting to Telegram")

    alert = make_sample_alert()
    scanner = MockScanner(responses=[[alert]])
    output_lines: list[str] = []

    runner = ScannerRunner(
        scanner=scanner,
        telegram_client=mock_client,
        output_fn=output_lines.append,
    )

    # Runner should complete iteration 1 cleanly without raising
    completed = runner.run(max_iterations=1)
    assert completed == 1
    # Failure is observable in output_fn
    error_outputs = [line for line in output_lines if "[Telegram Delivery Error]" in line]
    assert len(error_outputs) == 1
    assert "Request timed out" in error_outputs[0]
    assert alert.alert_id in error_outputs[0]


def test_telegram_integration_delivery_failure_rolls_back_deduplication() -> None:
    """Verify delivery failure unrecords alert, enabling retry on subsequent scan without infinite loop."""
    mock_client = MagicMock(spec=TelegramClient)
    mock_client.is_enabled = True

    alert = make_sample_alert()

    # MockScanner: iteration 1 fails delivery, iteration 2 succeeds
    scanner = MockScanner(responses=[[alert], [alert]])

    # Record the alert in scanner deduplicator (simulating what MarketScanner does)
    scanner.deduplicator.record_alert(alert)
    assert scanner.deduplicator.is_recorded_alert(alert) is True

    # Iteration 1: Telegram raises delivery error
    mock_client.send_alert.side_effect = TelegramServerError("502 Bad Gateway")

    output_lines: list[str] = []
    runner = ScannerRunner(
        scanner=scanner,
        telegram_client=mock_client,
        output_fn=output_lines.append,
    )

    # Run iteration 1
    completed_1 = runner.run(max_iterations=1)
    assert completed_1 == 1
    assert mock_client.send_alert.call_count == 1

    # Verify deduplication was rolled back!
    assert scanner.deduplicator.is_recorded_alert(alert) is False

    # Iteration 2: Telegram is restored and succeeds
    mock_client.send_alert.side_effect = None
    mock_client.send_alert.return_value = {"ok": True}
    # Simulate scanner re-recording on iteration 2
    scanner.deduplicator.record_alert(alert)

    completed_2 = runner.run(max_iterations=1)
    assert completed_2 == 1
    assert mock_client.send_alert.call_count == 2

    # Now deduplication remains intact after successful delivery
    assert scanner.deduplicator.is_recorded_alert(alert) is True


def test_telegram_integration_invalid_telegram_client_type_rejected() -> None:
    """Verify ScannerRunner rejects non-TelegramClient objects."""
    scanner = MockScanner()
    with pytest.raises(ValidationError, match="Expected TelegramClient instance"):
        ScannerRunner(scanner=scanner, telegram_client="not-a-client")  # type: ignore[arg-type]


def test_run_scanner_passes_telegram_client() -> None:
    """Verify convenience run_scanner entry point wires telegram_client cleanly."""
    mock_client = MagicMock(spec=TelegramClient)
    mock_client.is_enabled = True

    alert = make_sample_alert()
    scanner = MockScanner(responses=[[alert]])

    completed = run_scanner(
        scanner=scanner,
        max_iterations=1,
        telegram_client=mock_client,
    )
    assert completed == 1
    mock_client.send_alert.assert_called_once_with(alert)


# ==============================================================================
# Telegram Delivery Reliability & Retry Integration Tests (Step 4)
# ==============================================================================

def test_scanner_runner_with_real_client_and_retry_policy_transient_recovery() -> None:
    """Verify ScannerRunner with TelegramClient and retry policy recovers from transient failure."""
    import requests
    from src.telegram_notifier import TelegramRetryConfig, TelegramRetryPolicy

    alert = make_sample_alert()
    scanner = MockScanner(responses=[[alert]])
    scanner.deduplicator.record_alert(alert)

    # Injected session that fails on attempt 1 with Timeout, then succeeds on attempt 2
    mock_session = MagicMock(spec=requests.Session)
    mock_resp = requests.Response()
    mock_resp.status_code = 200
    mock_resp._content = b'{"ok": true, "result": {"message_id": 123}}'
    mock_resp.headers["content-type"] = "application/json"
    mock_session.post.side_effect = [
        requests.exceptions.Timeout("Read timed out"),
        mock_resp,
    ]

    delays: list[float] = []
    retry_policy = TelegramRetryPolicy(
        config=TelegramRetryConfig(max_attempts=3, base_delay_seconds=1.0),
        sleep_fn=delays.append,
    )
    client = TelegramClient(
        config=TelegramConfig(enabled=True, bot_token="fake-token", chat_id="12345"),
        session=mock_session,
        retry_policy=retry_policy,
    )

    output_lines: list[str] = []
    runner = ScannerRunner(
        scanner=scanner,
        telegram_client=client,
        output_fn=output_lines.append,
    )

    completed = runner.run(max_iterations=1)
    assert completed == 1
    # Client retried and succeeded: exactly 2 posts, 1 sleep
    assert mock_session.post.call_count == 2
    assert delays == [1.0]
    # Alert remains deduplicated (NOT rolled back because it succeeded)
    assert scanner.deduplicator.is_recorded_alert(alert) is True
    # No delivery error in output
    assert not any("[Telegram Delivery Error]" in line for line in output_lines)


def test_scanner_runner_with_real_client_and_retry_policy_exhaustion_rollback() -> None:
    """Verify ScannerRunner rolls back deduplication after retry attempts are completely exhausted."""
    import requests
    from src.telegram_notifier import TelegramRetryConfig, TelegramRetryPolicy

    alert = make_sample_alert()
    scanner = MockScanner(responses=[[alert]])
    scanner.deduplicator.record_alert(alert)

    # Injected session that continuously fails with 503
    mock_session = MagicMock(spec=requests.Session)
    mock_resp_503 = requests.Response()
    mock_resp_503.status_code = 503
    mock_resp_503._content = b'{"ok": false, "error_code": 503, "description": "Service Unavailable"}'
    mock_resp_503.headers["content-type"] = "application/json"
    mock_session.post.return_value = mock_resp_503

    delays: list[float] = []
    retry_policy = TelegramRetryPolicy(
        config=TelegramRetryConfig(max_attempts=3, base_delay_seconds=1.0),
        sleep_fn=delays.append,
    )
    client = TelegramClient(
        config=TelegramConfig(enabled=True, bot_token="fake-token", chat_id="12345"),
        session=mock_session,
        retry_policy=retry_policy,
    )

    output_lines: list[str] = []
    runner = ScannerRunner(
        scanner=scanner,
        telegram_client=client,
        output_fn=output_lines.append,
    )

    completed = runner.run(max_iterations=1)
    assert completed == 1
    # Exactly 3 post attempts, 2 sleeps
    assert mock_session.post.call_count == 3
    assert delays == [1.0, 2.0]
    # Final failure observed in runner output
    delivery_errors = [line for line in output_lines if "[Telegram Delivery Error]" in line]
    assert len(delivery_errors) == 1
    assert "Service Unavailable" in delivery_errors[0]
    # Alert was rolled back after final exhaustion!
    assert scanner.deduplicator.is_recorded_alert(alert) is False


def test_create_scanner_runner_state_file_path_wiring(tmp_path):
    """Verify state_file_path is properly wired through runner creation helpers."""
    state_file = tmp_path / "runner_state.json"
    runner = create_scanner_runner(state_file_path=state_file)
    assert runner.scanner.config.state_file_path == str(state_file.resolve())
    assert runner.scanner.deduplicator.state_file_path == state_file.resolve()
