"""Tests for Milestone 12 Step 6: Operational Health Telemetry & Telegram Circuit Breaker.

Verifies deterministic health snapshots, secret redaction, UTC timestamping,
circuit breaker state machine transitions, half-open probes, log flood suppression,
deduplication rollback semantics, and CLI health commands.
"""

from __future__ import annotations

import json
import logging
import math
import os
import time
from datetime import datetime, timezone
from typing import Any
from unittest.mock import MagicMock, patch

import pytest

from src.config import AppConfig
from src.health import HealthMonitor, HealthSnapshot
from src.market_data import MarketDataError, ValidationError
from src.scanner import (
    AlertDeduplicator,
    MarketScanner,
    ScannerAlert,
    ScannerConfig,
)
from src.scanner_runner import ScannerRunner, create_scanner_runner, main
from src.signals import TradingSignal
from src.telegram_notifier import (
    CIRCUIT_CLOSED,
    CIRCUIT_HALF_OPEN,
    CIRCUIT_OPEN,
    TelegramCircuitBreaker,
    TelegramCircuitBreakerConfig,
    TelegramCircuitBreakerOpenError,
    TelegramClient,
    TelegramConfig,
    TelegramDeliveryError,
    TelegramNetworkError,
    load_telegram_circuit_breaker_config,
)


class MockClock:
    """Deterministic simulated clock for time-dependent unit testing."""

    def __init__(self, initial_time: float = 1_700_000_000.0) -> None:
        self.current_time = float(initial_time)

    def time(self) -> float:
        return self.current_time

    def advance(self, seconds: float) -> None:
        self.current_time += float(seconds)


def create_sample_alert(alert_id: str = "BTCUSDT:5m:1700000000000") -> ScannerAlert:
    """Helper creating a valid ScannerAlert for testing."""
    return ScannerAlert(
        symbol="BTCUSDT",
        timeframe="5m",
        candle_close_time=1700000000000,
        signal="BUY",
        rationale="Strong trend",
        trend_regime="BULLISH",
        latest_close=50000.0,
        indicators={"EMA_20": 49000.0, "RSI": 62.5},
        generated_at=1700000001000,
        alert_id=alert_id,
    )


# ==============================================================================
# Part 1: Circuit Breaker Configuration & Validation Tests
# ==============================================================================

class TestCircuitBreakerConfig:
    def test_default_configuration(self) -> None:
        cfg = TelegramCircuitBreakerConfig()
        assert cfg.failure_threshold == 3
        assert cfg.cooldown_seconds == 60.0
        assert cfg.to_dict() == {
            "failure_threshold": 3,
            "cooldown_seconds": 60.0,
        }

    def test_custom_valid_configuration(self) -> None:
        cfg = TelegramCircuitBreakerConfig(failure_threshold=5, cooldown_seconds=120.0)
        assert cfg.failure_threshold == 5
        assert cfg.cooldown_seconds == 120.0

    @pytest.mark.parametrize("invalid_threshold", [0, -1, 1.5, "3", True, False, None])
    def test_invalid_failure_threshold(self, invalid_threshold: Any) -> None:
        with pytest.raises(ValidationError, match="failure_threshold"):
            TelegramCircuitBreakerConfig(failure_threshold=invalid_threshold)

    @pytest.mark.parametrize("invalid_cooldown", [0, -10.0, float("inf"), float("nan"), "60", True, False, None])
    def test_invalid_cooldown_seconds(self, invalid_cooldown: Any) -> None:
        with pytest.raises(ValidationError, match="cooldown_seconds"):
            TelegramCircuitBreakerConfig(cooldown_seconds=invalid_cooldown)

    def test_load_from_environment_variables(self) -> None:
        env = {
            "TELEGRAM_CIRCUIT_BREAKER_FAILURE_THRESHOLD": "4",
            "TELEGRAM_CIRCUIT_BREAKER_COOLDOWN_SECONDS": "45.5",
        }
        cfg = load_telegram_circuit_breaker_config(env=env)
        assert cfg.failure_threshold == 4
        assert cfg.cooldown_seconds == 45.5

    def test_load_from_environment_variables_invalid(self) -> None:
        with pytest.raises(ValidationError, match="TELEGRAM_CIRCUIT_BREAKER_FAILURE_THRESHOLD"):
            load_telegram_circuit_breaker_config(env={"TELEGRAM_CIRCUIT_BREAKER_FAILURE_THRESHOLD": "abc"})

        with pytest.raises(ValidationError, match="TELEGRAM_CIRCUIT_BREAKER_COOLDOWN_SECONDS"):
            load_telegram_circuit_breaker_config(env={"TELEGRAM_CIRCUIT_BREAKER_COOLDOWN_SECONDS": "xyz"})


# ==============================================================================
# Part 2: Circuit Breaker State Machine & Transitions Tests
# ==============================================================================

class TestCircuitBreakerStateMachine:
    def test_initial_closed_state(self) -> None:
        clock = MockClock(1000.0)
        cb = TelegramCircuitBreaker(clock_fn=clock.time)
        assert cb.state == CIRCUIT_CLOSED
        assert cb.consecutive_failures == 0
        assert cb.opened_at is None
        assert cb.before_request() is True

    def test_closed_state_success_resets_failures(self) -> None:
        clock = MockClock(1000.0)
        cb = TelegramCircuitBreaker(clock_fn=clock.time)
        cb.record_failure(Exception("Transient failure 1"))
        assert cb.consecutive_failures == 1
        assert cb.state == CIRCUIT_CLOSED

        cb.record_success()
        assert cb.consecutive_failures == 0
        assert cb.state == CIRCUIT_CLOSED
        assert cb.last_success_time == 1000.0

    def test_circuit_trips_to_open_at_threshold(self) -> None:
        clock = MockClock(1000.0)
        config = TelegramCircuitBreakerConfig(failure_threshold=3, cooldown_seconds=30.0)
        cb = TelegramCircuitBreaker(config=config, clock_fn=clock.time)

        cb.record_failure(Exception("Failure 1"))
        assert cb.state == CIRCUIT_CLOSED
        assert cb.consecutive_failures == 1

        cb.record_failure(Exception("Failure 2"))
        assert cb.state == CIRCUIT_CLOSED
        assert cb.consecutive_failures == 2

        clock.advance(5.0)
        cb.record_failure(Exception("Failure 3"))
        assert cb.consecutive_failures == 3
        assert cb.state == CIRCUIT_OPEN
        assert cb.opened_at == 1005.0

    def test_open_circuit_skips_delivery_and_raises(self) -> None:
        clock = MockClock(1000.0)
        config = TelegramCircuitBreakerConfig(failure_threshold=2, cooldown_seconds=60.0)
        cb = TelegramCircuitBreaker(config=config, clock_fn=clock.time)

        cb.record_failure(Exception("Fail 1"))
        cb.record_failure(Exception("Fail 2"))
        assert cb.state == CIRCUIT_OPEN

        # Advance only 10s (50s remaining)
        clock.advance(10.0)
        with pytest.raises(TelegramCircuitBreakerOpenError) as exc_info:
            cb.before_request()

        assert "circuit breaker is OPEN" in str(exc_info.value)
        assert pytest.approx(exc_info.value.remaining_cooldown_seconds, 0.1) == 50.0
        assert cb.open_skip_count == 1

        # Second skip
        with pytest.raises(TelegramCircuitBreakerOpenError):
            cb.before_request()
        assert cb.open_skip_count == 2

    def test_half_open_probe_after_cooldown_elapsed(self) -> None:
        clock = MockClock(1000.0)
        config = TelegramCircuitBreakerConfig(failure_threshold=2, cooldown_seconds=60.0)
        cb = TelegramCircuitBreaker(config=config, clock_fn=clock.time)

        cb.record_failure(Exception("Fail 1"))
        cb.record_failure(Exception("Fail 2"))
        assert cb.state == CIRCUIT_OPEN

        # Advance clock past cooldown
        clock.advance(60.1)
        assert cb.state == CIRCUIT_HALF_OPEN

        # before_request permits the probe
        assert cb.before_request() is True

        # Second concurrent attempt while probe is in flight is rejected
        with pytest.raises(TelegramCircuitBreakerOpenError, match="probe is already in progress"):
            cb.before_request()

    def test_successful_probe_closes_circuit_and_resets_failures(self) -> None:
        clock = MockClock(1000.0)
        config = TelegramCircuitBreakerConfig(failure_threshold=2, cooldown_seconds=60.0)
        cb = TelegramCircuitBreaker(config=config, clock_fn=clock.time)

        cb.record_failure(Exception("Fail 1"))
        cb.record_failure(Exception("Fail 2"))
        assert cb.state == CIRCUIT_OPEN

        clock.advance(60.1)
        assert cb.before_request() is True

        # Probe succeeds
        cb.record_success()
        assert cb.state == CIRCUIT_CLOSED
        assert cb.consecutive_failures == 0
        assert cb.opened_at is None
        assert cb.open_skip_count == 0

    def test_failed_probe_reopens_circuit_with_fresh_cooldown(self) -> None:
        clock = MockClock(1000.0)
        config = TelegramCircuitBreakerConfig(failure_threshold=2, cooldown_seconds=60.0)
        cb = TelegramCircuitBreaker(config=config, clock_fn=clock.time)

        cb.record_failure(Exception("Fail 1"))
        cb.record_failure(Exception("Fail 2"))
        assert cb.opened_at == 1000.0

        clock.advance(60.1)
        assert cb.before_request() is True

        # Probe fails at t=1060.1
        cb.record_failure(Exception("Probe network failure"))
        assert cb.state == CIRCUIT_OPEN
        assert cb.opened_at == 1060.1  # Fresh cooldown timestamp!
        assert cb.consecutive_failures == 3

        # Advance only 10s: still OPEN
        clock.advance(10.0)
        assert cb.state == CIRCUIT_OPEN
        with pytest.raises(TelegramCircuitBreakerOpenError):
            cb.before_request()

    def test_manual_reset(self) -> None:
        clock = MockClock(1000.0)
        config = TelegramCircuitBreakerConfig(failure_threshold=2, cooldown_seconds=60.0)
        cb = TelegramCircuitBreaker(config=config, clock_fn=clock.time)

        cb.record_failure(Exception("Fail 1"))
        cb.record_failure(Exception("Fail 2"))
        assert cb.state == CIRCUIT_OPEN

        cb.reset()
        assert cb.state == CIRCUIT_CLOSED
        assert cb.consecutive_failures == 0
        assert cb.opened_at is None

    def test_repeated_skips_do_not_flood_warning_logs(self, caplog: pytest.LogCaptureFixture) -> None:
        clock = MockClock(1000.0)
        config = TelegramCircuitBreakerConfig(failure_threshold=1, cooldown_seconds=100.0)
        cb = TelegramCircuitBreaker(config=config, clock_fn=clock.time)

        with caplog.at_level(logging.DEBUG):
            cb.record_failure(Exception("Initial failure"))

        # Clear captured logs after open transition warning
        caplog.clear()

        with caplog.at_level(logging.DEBUG):
            for _ in range(10):
                with pytest.raises(TelegramCircuitBreakerOpenError):
                    cb.before_request()

        # All 10 skip events must be logged at DEBUG level, zero WARNING logs
        warning_records = [r for r in caplog.records if r.levelno >= logging.WARNING]
        assert len(warning_records) == 0
        debug_records = [r for r in caplog.records if r.levelno == logging.DEBUG and "skipping delivery" in r.message]
        assert len(debug_records) == 10


# ==============================================================================
# Part 3: TelegramClient Integration with Circuit Breaker Tests
# ==============================================================================

class TestTelegramClientCircuitBreakerIntegration:
    def test_client_circuit_breaker_prevents_network_calls_when_open(self) -> None:
        clock = MockClock(1000.0)
        config = TelegramConfig(
            enabled=True,
            bot_token="123456:ABC-DEF1234ghIkl-zyx57W2v1u123ew11",
            chat_id="12345678",
            circuit_breaker_config=TelegramCircuitBreakerConfig(failure_threshold=2, cooldown_seconds=60.0),
        )

        mock_session = MagicMock()
        mock_response = MagicMock()
        mock_response.status_code = 500
        mock_response.is_redirect = False
        mock_response.json.return_value = {"ok": False, "error_code": 500, "description": "Internal server error"}
        mock_session.post.return_value = mock_response

        client = TelegramClient(
            config=config,
            session=mock_session,
            clock_fn=clock.time,
        )

        # First failure
        with pytest.raises(TelegramDeliveryError):
            client.send_message("Test message 1")
        assert client.circuit_breaker.state == CIRCUIT_CLOSED
        assert client.circuit_breaker.consecutive_failures == 1

        # Second failure -> trips breaker
        with pytest.raises(TelegramDeliveryError):
            client.send_message("Test message 2")
        assert client.circuit_breaker.state == CIRCUIT_OPEN
        assert client.circuit_breaker.consecutive_failures == 2
        assert mock_session.post.call_count == 2

        # Third attempt: circuit is OPEN. Must NOT call mock_session.post!
        with pytest.raises(TelegramCircuitBreakerOpenError):
            client.send_message("Test message 3")
        assert mock_session.post.call_count == 2  # No new network call!

    def test_half_open_probe_success_resets_client_circuit_breaker(self) -> None:
        clock = MockClock(1000.0)
        config = TelegramConfig(
            enabled=True,
            bot_token="123456:ABC-DEF1234ghIkl-zyx57W2v1u123ew11",
            chat_id="12345678",
            circuit_breaker_config=TelegramCircuitBreakerConfig(failure_threshold=1, cooldown_seconds=30.0),
        )

        mock_session = MagicMock()
        fail_resp = MagicMock()
        fail_resp.status_code = 500
        fail_resp.is_redirect = False
        fail_resp.json.return_value = {"ok": False, "error_code": 500, "description": "Server error"}

        ok_resp = MagicMock()
        ok_resp.status_code = 200
        ok_resp.is_redirect = False
        ok_resp.json.return_value = {"ok": True, "result": {"message_id": 999}}

        mock_session.post.side_effect = [fail_resp, ok_resp]

        client = TelegramClient(
            config=config,
            session=mock_session,
            clock_fn=clock.time,
        )

        with pytest.raises(TelegramDeliveryError):
            client.send_message("Initial fail")
        assert client.circuit_breaker.state == CIRCUIT_OPEN

        # Advance past cooldown
        clock.advance(35.0)
        assert client.circuit_breaker.state == CIRCUIT_HALF_OPEN

        # Probe succeeds
        result = client.send_message("Probe message")
        assert result == {"ok": True, "result": {"message_id": 999}}
        assert client.circuit_breaker.state == CIRCUIT_CLOSED
        assert client.circuit_breaker.consecutive_failures == 0


# ==============================================================================
# Part 4: Deduplication Rollback & Scanner Runner Integration Tests
# ==============================================================================

class TestScannerRunnerCircuitBreakerIntegration:
    def test_deduplication_rollback_when_circuit_breaker_is_open(self) -> None:
        clock = MockClock(1000.0)
        mock_scanner = MagicMock(spec=MarketScanner)
        mock_scanner.config = ScannerConfig(symbols=("BTCUSDT",), timeframe="5m", alert_on_signals=("BUY",))
        mock_scanner.deduplicator = MagicMock(spec=AlertDeduplicator)

        alert = create_sample_alert("BTCUSDT:5m:1700000000000")
        mock_scanner.scan_once.return_value = [alert]

        mock_tg_client = MagicMock(spec=TelegramClient)
        mock_tg_client.is_enabled = True
        # Simulate circuit breaker open
        mock_tg_client.send_alert.side_effect = TelegramCircuitBreakerOpenError(
            "Telegram circuit breaker is OPEN", remaining_cooldown_seconds=45.0
        )

        output_messages: list[str] = []
        runner = ScannerRunner(
            scanner=mock_scanner,
            output_fn=output_messages.append,
            telegram_client=mock_tg_client,
            health_monitor=HealthMonitor(clock_fn=clock.time),
        )

        iterations = runner.run(max_iterations=1)
        assert iterations == 1

        # Verify deduplication was rolled back!
        mock_scanner.deduplicator.unrecord_alert.assert_called_once_with(alert)

        # Verify concise terminal output
        assert any("[Telegram Circuit Breaker] Skipped alert" in msg for msg in output_messages)

        # Verify health snapshot records skipped delivery
        snapshot = runner.get_health_snapshot()
        assert snapshot.delivery_attempts == 1
        assert snapshot.delivery_successes == 0

    def test_deduplication_preserved_on_successful_delivery(self) -> None:
        clock = MockClock(1000.0)
        mock_scanner = MagicMock(spec=MarketScanner)
        mock_scanner.config = ScannerConfig(symbols=("BTCUSDT",), timeframe="5m", alert_on_signals=("BUY",))
        mock_scanner.deduplicator = MagicMock(spec=AlertDeduplicator)

        alert = create_sample_alert("BTCUSDT:5m:1700000000000")
        mock_scanner.scan_once.return_value = [alert]

        mock_tg_client = MagicMock(spec=TelegramClient)
        mock_tg_client.is_enabled = True
        mock_tg_client.send_alert.return_value = {"ok": True}

        runner = ScannerRunner(
            scanner=mock_scanner,
            output_fn=lambda _: None,
            telegram_client=mock_tg_client,
            health_monitor=HealthMonitor(clock_fn=clock.time),
        )

        runner.run(max_iterations=1)

        # Deduplication must NOT be unrecorded on success!
        mock_scanner.deduplicator.unrecord_alert.assert_not_called()

        snapshot = runner.get_health_snapshot()
        assert snapshot.delivery_attempts == 1
        assert snapshot.delivery_successes == 1
        assert snapshot.delivery_failures == 0


# ==============================================================================
# Part 5: Operational Health Telemetry & Snapshot Tests
# ==============================================================================

class TestOperationalHealthTelemetry:
    def test_health_snapshot_before_startup(self) -> None:
        clock = MockClock(1700000000.0)
        monitor = HealthMonitor(clock_fn=clock.time)
        snapshot = monitor.get_snapshot()

        assert snapshot.scanner_status == "idle"
        assert snapshot.is_running is False
        assert snapshot.is_closed is False
        assert snapshot.shutdown_requested is False
        assert snapshot.iterations_attempted == 0
        assert snapshot.iterations_completed == 0
        assert snapshot.last_scan_outcome is None
        assert snapshot.last_scan_time is None
        assert snapshot.delivery_attempts == 0
        assert snapshot.uptime_seconds is None
        assert snapshot.snapshot_time.endswith("Z")

    def test_health_snapshot_while_running_and_after_success(self) -> None:
        clock = MockClock(1700000000.0)
        monitor = HealthMonitor(clock_fn=clock.time)

        monitor.record_run_start()
        clock.advance(10.0)
        monitor.record_iteration_start()
        monitor.record_scan_success(alert_count=2, market_data_time=1700000010.0)

        snapshot = monitor.get_snapshot()
        assert snapshot.scanner_status == "running"
        assert snapshot.is_running is True
        assert snapshot.iterations_attempted == 1
        assert snapshot.iterations_completed == 1
        assert snapshot.last_scan_outcome == "SUCCESS"
        assert snapshot.last_scan_alert_count == 2
        assert snapshot.uptime_seconds == 10.0

    def test_health_snapshot_transient_error(self) -> None:
        clock = MockClock(1700000000.0)
        monitor = HealthMonitor(clock_fn=clock.time)

        monitor.record_run_start()
        monitor.record_iteration_start()
        monitor.record_scan_error(MarketDataError("Binance 503 Service Unavailable"))

        snapshot = monitor.get_snapshot()
        assert snapshot.last_scan_outcome == "ERROR"
        assert "Binance 503" in (snapshot.last_scan_error or "")
        assert snapshot.iterations_attempted == 1
        assert snapshot.iterations_completed == 0

    def test_health_snapshot_shutdown_requested(self) -> None:
        clock = MockClock(1700000000.0)
        monitor = HealthMonitor(clock_fn=clock.time)

        monitor.record_run_start()
        monitor.record_shutdown_requested("SIGTERM")

        snapshot = monitor.get_snapshot()
        assert snapshot.scanner_status == "shutting_down"
        assert snapshot.shutdown_requested is True
        assert snapshot.shutdown_reason == "SIGTERM"

        monitor.record_run_stop()
        snapshot_stopped = monitor.get_snapshot()
        assert snapshot_stopped.scanner_status == "stopped"

    def test_health_snapshot_utc_and_json_serialization(self) -> None:
        clock = MockClock(1700000000.0)
        monitor = HealthMonitor(clock_fn=clock.time)
        snapshot = monitor.get_snapshot()

        # UTC formatting check
        assert snapshot.snapshot_time == "2023-11-14T22:13:20Z"

        # Dictionary and JSON serialization
        as_dict = snapshot.to_dict()
        assert isinstance(as_dict, dict)
        assert as_dict["snapshot_time"] == "2023-11-14T22:13:20Z"

        as_json = snapshot.to_json(indent=2)
        parsed = json.loads(as_json)
        assert parsed["snapshot_time"] == "2023-11-14T22:13:20Z"

        # Terminal layout check
        terminal_str = snapshot.format_terminal()
        assert "CRYPTO SIGNAL BOT — OPERATIONAL HEALTH STATUS" in terminal_str
        assert "Snapshot Time (UTC):       2023-11-14T22:13:20Z" in terminal_str

    def test_health_snapshot_secrets_are_redacted(self) -> None:
        secret_token = "123456:ABC-DEF1234ghIkl-zyx57W2v1u123ew11"
        clock = MockClock(1700000000.0)
        monitor = HealthMonitor(clock_fn=clock.time)

        # Simulate exception containing token
        monitor.record_scan_error(Exception(f"Failed calling https://api.telegram.org/bot{secret_token}/sendMessage"))
        snapshot = monitor.get_snapshot()

        json_output = snapshot.to_json()
        terminal_output = snapshot.format_terminal()

        # Token must never appear in raw format!
        assert secret_token not in json_output
        assert secret_token not in terminal_output
        assert "[REDACTED]" in json_output

    def test_telemetry_failure_does_not_crash_scanner(self) -> None:
        # A buggy clock raising RuntimeError
        def buggy_clock() -> float:
            raise RuntimeError("Clock hardware failure")

        monitor = HealthMonitor(clock_fn=buggy_clock)

        # Defensive methods must not raise!
        monitor.record_run_start()
        monitor.record_iteration_start()
        monitor.record_scan_success(alert_count=1)
        monitor.record_scan_error(Exception("test"))
        monitor.record_delivery_attempt()
        monitor.record_delivery_success()
        monitor.record_delivery_failure()
        monitor.record_delivery_skipped()
        monitor.record_run_stop()


# ==============================================================================
# Part 6: CLI --health and --health-json Flags
# ==============================================================================

class TestCLIHealthCommands:
    def test_cli_health_flag(self, capsys: pytest.CaptureFixture[str]) -> None:
        exit_code = main(["--health"])
        assert exit_code == 0
        captured = capsys.readouterr()
        assert "CRYPTO SIGNAL BOT — OPERATIONAL HEALTH STATUS" in captured.out
        assert "Scanner Status:" in captured.out

    def test_cli_health_json_flag(self, capsys: pytest.CaptureFixture[str]) -> None:
        exit_code = main(["--health-json"])
        assert exit_code == 0
        captured = capsys.readouterr()
        data = json.loads(captured.out)
        assert "scanner_status" in data
        assert "iterations_attempted" in data
        assert "snapshot_time" in data
