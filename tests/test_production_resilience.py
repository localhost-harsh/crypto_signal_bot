"""Operational Failure Simulation & Chaos Test Suite (Milestone 12 Step 8).

Validates that the Crypto Signal Bot handles realistic operational disruptions
deterministically, safely, and without duplicate alerts or unhandled crashes:

A. Network outage and recovery (repeated timeouts, backoff, restoration).
B. Binance rate limiting (HTTP 429, Retry-After header, boundary/alignment checks).
C. Telegram outage during an active signal (HTTP 500, circuit breaker opening,
   log/output flood protection, half-open probe recovery).
D. Process restart and persistent deduplication (state file survival across fresh instances).
E. Corrupted deduplication state on startup (quarantine of malformed JSON/schema, clean boot).

Zero live network calls and zero real-time sleep delays.
"""

from __future__ import annotations

import json
from pathlib import Path
from types import MappingProxyType
from typing import Any, Callable
from unittest.mock import MagicMock

import pytest
import requests

from src.candlestick import Candle, CandlestickClient
from src.config import AppConfig
from src.health import HealthMonitor
from src.market_data import (
    MarketDataError,
    MarketDataRetryConfig,
    MarketDataRetryPolicy,
    NetworkError,
    RateLimitError,
)
from src.scanner import (
    AlertDeduplicator,
    MarketScanner,
    ScannerAlert,
    ScannerConfig,
)
from src.scanner_runner import ScannerRunner
from src.signals import SIGNAL_BUY, SignalEngine, TradingSignal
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
    TelegramRetryConfig,
    TelegramRetryPolicy,
    TelegramServerError,
)


# ==============================================================================
# Deterministic Test Doubles & Clock Utilities
# ==============================================================================

class ControlledClock:
    """Deterministic simulated clock for testing time-dependent transitions."""

    def __init__(self, start_time: float = 1_700_000_000.0) -> None:
        self.current_time = float(start_time)

    def time(self) -> float:
        return self.current_time

    def advance(self, seconds: float) -> None:
        self.current_time += float(seconds)


def make_dummy_candle(
    symbol: str = "BTCUSDT",
    timeframe: str = "1h",
    open_time: int = 1_700_000_000_000,
    duration_ms: int = 3_600_000,
    close_price: float = 65_000.0,
    is_closed: bool = True,
) -> Candle:
    """Create a validated Candle instance with exact boundary calculations."""
    close_time = open_time + duration_ms - 1
    return Candle(
        symbol=symbol,
        timeframe=timeframe,
        open_time=open_time,
        open_price=close_price - 100.0,
        high_price=close_price + 200.0,
        low_price=close_price - 150.0,
        close_price=close_price,
        volume=10.0,
        close_time=close_time,
        is_closed=is_closed,
    )


def make_dummy_kline_payload(
    open_time: int,
    open_p: str = "64000.0",
    high_p: str = "66000.0",
    low_p: str = "63500.0",
    close_p: str = "65000.0",
    duration_ms: int = 3_600_000,
) -> list[Any]:
    """Create a raw Binance kline JSON array element."""
    close_time = open_time + duration_ms - 1
    return [
        open_time,
        open_p,
        high_p,
        low_p,
        close_p,
        "15.5",
        close_time,
        "1000000.0",
        100,
        "7.5",
        "500000.0",
        "0",
    ]


def make_test_alert(
    symbol: str = "BTCUSDT",
    timeframe: str = "1h",
    candle_close_time: int = 1_700_003_599_999,
    signal: str = SIGNAL_BUY,
    latest_close: float = 65_000.0,
) -> ScannerAlert:
    """Create a valid ScannerAlert for testing."""
    return ScannerAlert(
        symbol=symbol,
        timeframe=timeframe,
        candle_close_time=candle_close_time,
        signal=signal,
        rationale="Strong trend and RSI divergence",
        trend_regime="BULLISH",
        latest_close=latest_close,
        indicators={"EMA_20": 64_000.0, "RSI": 65.0},
        generated_at=candle_close_time + 1000,
    )


class ControlledResponse:
    """Lightweight test double for requests.Response."""

    def __init__(
        self,
        status_code: int = 200,
        json_data: Any = None,
        headers: dict[str, str] | None = None,
        text: str = "",
        is_redirect: bool = False,
    ) -> None:
        self.status_code = status_code
        self._json_data = json_data
        self.headers = headers or {}
        self.text = text or (json.dumps(json_data) if json_data is not None else "")
        self.is_redirect = is_redirect

    def json(self) -> Any:
        if self._json_data is not None:
            return self._json_data
        if self.text:
            return json.loads(self.text)
        raise ValueError("No JSON data")


# ==============================================================================
# Scenario A: Network Outage and Recovery
# ==============================================================================

class TestScenarioANetworkOutageAndRecovery:
    """Simulate consecutive network timeouts, verify clean handling and recovery."""

    def test_five_consecutive_network_timeouts_exhaust_retries_and_raise_network_error(self) -> None:
        """Verify 5 consecutive network timeouts exhaust retries without unhandled exceptions."""
        slept_intervals: list[float] = []
        retry_config = MarketDataRetryConfig(
            max_attempts=3,
            base_delay_seconds=0.1,
            max_delay_seconds=1.0,
        )
        policy = MarketDataRetryPolicy(config=retry_config, sleep_fn=slept_intervals.append)

        # Call 1: 3 timeouts -> exhausts 3 attempts
        call_count_1 = 0

        def failing_op_1() -> requests.Response:
            nonlocal call_count_1
            call_count_1 += 1
            raise requests.exceptions.Timeout("Read timeout on socket")

        with pytest.raises(NetworkError) as exc_info:
            policy.execute(failing_op_1, identifier="BTCUSDT")

        assert call_count_1 == 3
        assert "after 3 attempts" in str(exc_info.value)
        assert len(slept_intervals) == 2  # slept before attempts 2 and 3
        assert pytest.approx(slept_intervals[0], rel=1e-5) == 0.1
        assert pytest.approx(slept_intervals[1], rel=1e-5) == 0.2

        # Call 2 (simulating next iteration / attempt): 2 more timeouts -> total 5 timeouts
        slept_intervals.clear()
        call_count_2 = 0

        def failing_op_2() -> requests.Response:
            nonlocal call_count_2
            call_count_2 += 1
            raise requests.exceptions.Timeout("Connection timed out")

        with pytest.raises(NetworkError):
            policy.execute(failing_op_2, identifier="BTCUSDT")

        assert call_count_2 == 3
        # Across both calls, 6 total timeout attempts were intercepted cleanly without uncaught requests exceptions
        assert len(slept_intervals) == 2

    def test_candlestick_client_recovers_when_network_restored(self) -> None:
        """Verify CandlestickClient handles repeated timeouts and recovers cleanly upon reconnection."""
        mock_session = MagicMock(spec=requests.Session)
        slept_delays: list[float] = []

        retry_cfg = MarketDataRetryConfig(
            max_attempts=3,
            base_delay_seconds=0.05,
            max_delay_seconds=0.5,
        )
        policy = MarketDataRetryPolicy(config=retry_cfg, sleep_fn=slept_delays.append)

        app_cfg = AppConfig(
            binance_public_base_url="https://api.binance.com",
            default_candle_limit=2,
            market_data_cache_enabled=False,
        )
        client = CandlestickClient(
            config=app_cfg,
            session=mock_session,
            retry_policy=policy,
        )

        # Step 1: Network outage (2 timeouts then success)
        kline_data = [
            make_dummy_kline_payload(1_700_000_000_000),
            make_dummy_kline_payload(1_700_003_600_000),
        ]
        success_resp = ControlledResponse(status_code=200, json_data=kline_data)

        mock_session.get.side_effect = [
            requests.exceptions.Timeout("DNS lookup timeout"),
            requests.exceptions.Timeout("Socket connect timeout"),
            success_resp,
        ]

        candles = client.get_candles("BTCUSDT", "1h", limit=2, now_ms=1_700_010_000_000)

        assert len(candles) == 2
        assert candles[0].symbol == "BTCUSDT"
        assert candles[1].symbol == "BTCUSDT"
        assert mock_session.get.call_count == 3
        assert len(slept_delays) == 2
        assert pytest.approx(slept_delays[0], rel=1e-5) == 0.05
        assert pytest.approx(slept_delays[1], rel=1e-5) == 0.10

    def test_scanner_runner_handles_five_consecutive_outage_iterations_and_recovers(self) -> None:
        """Verify ScannerRunner survives 5 consecutive failed scan passes without crashing, then recovers."""
        mock_scanner = MagicMock(spec=MarketScanner)
        mock_scanner.config = ScannerConfig(symbols=("BTCUSDT",), timeframe="1h")

        alert = make_test_alert(symbol="BTCUSDT", timeframe="1h")
        # 5 consecutive MarketDataErrors (representing network outages), then 1 clean pass
        mock_scanner.scan_once.side_effect = [
            NetworkError("Connection dropped by peer (outage 1)"),
            NetworkError("Request timed out (outage 2)"),
            NetworkError("DNS resolution failed (outage 3)"),
            NetworkError("Socket timeout (outage 4)"),
            NetworkError("Gateway unreachable (outage 5)"),
            [alert],  # Restored on iteration 6
        ]

        output_logs: list[str] = []
        health_monitor = HealthMonitor()

        runner = ScannerRunner(
            scanner=mock_scanner,
            poll_interval_seconds=1.0,
            output_fn=output_logs.append,
            sleep_fn=lambda _: None,
            health_monitor=health_monitor,
        )

        # Execute 6 iterations
        completed = runner.run(max_iterations=6)
        assert completed == 6

        # Verify health monitor correctly tracked the 5 failures and subsequent success
        snapshot = health_monitor.get_snapshot(runner=runner)
        assert snapshot.iterations_attempted == 6
        assert snapshot.iterations_completed == 1
        assert snapshot.last_scan_outcome == "SUCCESS"
        assert snapshot.last_scan_alert_count == 1
        # Output should display the alert generated on iteration 6
        assert any("CRYPTO SIGNAL ALERT: [BUY] BTCUSDT" in line for line in output_logs)


# ==============================================================================
# Scenario B: Binance Rate Limiting
# ==============================================================================

class TestScenarioBBinanceRateLimiting:
    """Simulate HTTP 429 with Retry-After: 2, verify backoff, zero real sleeps, and candle alignment."""

    def test_rate_limiting_http_429_with_retry_after_backs_off_and_recovers(self) -> None:
        """Simulate HTTP 429 with Retry-After: 2 header, verify backoff delay and subsequent recovery."""
        slept_amounts: list[float] = []
        retry_config = MarketDataRetryConfig(
            max_attempts=3,
            base_delay_seconds=0.1,
            max_delay_seconds=5.0,
            max_retry_after_seconds=30.0,
        )
        policy = MarketDataRetryPolicy(config=retry_config, sleep_fn=slept_amounts.append)

        mock_session = MagicMock(spec=requests.Session)
        app_cfg = AppConfig(binance_public_base_url="https://api.binance.com", market_data_cache_enabled=False)
        client = CandlestickClient(config=app_cfg, session=mock_session, retry_policy=policy)

        # 3 hourly candles with strict timestamps: 0h, 1h, 2h
        t0 = 1_700_000_000_000
        t1 = t0 + 3_600_000
        t2 = t1 + 3_600_000
        kline_data = [
            make_dummy_kline_payload(t0),
            make_dummy_kline_payload(t1),
            make_dummy_kline_payload(t2),
        ]

        resp_429 = ControlledResponse(
            status_code=429,
            headers={"Retry-After": "2"},
            text='{"code": -1003, "msg": "Too many requests; IP banned until 2s"}',
        )
        resp_200 = ControlledResponse(status_code=200, json_data=kline_data)

        mock_session.get.side_effect = [resp_429, resp_200]

        candles = client.get_candles("BTCUSDT", "1h", limit=3, now_ms=t2 + 7_200_000)

        # 1. Verify exact backoff behavior without real 2-second sleep
        assert mock_session.get.call_count == 2
        assert len(slept_amounts) == 1
        assert pytest.approx(slept_amounts[0], rel=1e-5) == 2.0  # honored Retry-After: 2

        # 2. Check candle timestamps and boundaries for gaps or misalignment
        assert len(candles) == 3
        for i in range(len(candles)):
            assert candles[i].symbol == "BTCUSDT"
            assert candles[i].timeframe == "1h"
            assert candles[i].is_closed is True
            # Exactly 3,600,000 ms duration per candle
            assert (candles[i].close_time - candles[i].open_time + 1) == 3_600_000

        # Boundary continuity: candle[i+1].open_time == candle[i].close_time + 1
        assert candles[1].open_time == candles[0].close_time + 1
        assert candles[2].open_time == candles[1].close_time + 1
        assert candles[0].open_time == t0
        assert candles[1].open_time == t1
        assert candles[2].open_time == t2

    def test_rate_limiting_retry_after_exceeds_budget_fails_fast_without_sleeping(self) -> None:
        """Verify Retry-After exceeding max_retry_after_seconds immediately raises RateLimitError with zero sleeps."""
        slept_amounts: list[float] = []
        retry_config = MarketDataRetryConfig(
            max_attempts=3,
            max_retry_after_seconds=30.0,
        )
        policy = MarketDataRetryPolicy(config=retry_config, sleep_fn=slept_amounts.append)

        mock_session = MagicMock(spec=requests.Session)
        app_cfg = AppConfig(market_data_cache_enabled=False)
        client = CandlestickClient(config=app_cfg, session=mock_session, retry_policy=policy)

        # Retry-After header says 120s, which violates max_retry_after_seconds (30s)
        resp_429_excessive = ControlledResponse(
            status_code=429,
            headers={"Retry-After": "120"},
            text='{"code": -1003, "msg": "Way too many requests"}',
        )
        mock_session.get.return_value = resp_429_excessive

        with pytest.raises(RateLimitError) as exc_info:
            client.get_candles("BTCUSDT", "1h")

        assert "exceeds maximum permitted wait" in str(exc_info.value)
        assert len(slept_amounts) == 0  # Failed fast immediately, zero sleep

    def test_rate_limiting_single_symbol_429_does_not_abort_other_watchlist_symbols(self) -> None:
        """Verify when symbol A hits a rate limit, the scanner continues and successfully evaluates symbol B."""
        mock_candlestick = MagicMock(spec=CandlestickClient)
        candle_eth = make_dummy_candle(symbol="ETHUSDT", timeframe="1h")

        # BTC hits RateLimitError, ETH succeeds
        def get_candles_side_effect(symbol: str, *args: Any, **kwargs: Any) -> list[Candle]:
            if symbol == "BTCUSDT":
                raise RateLimitError("Rate limit exceeded for BTCUSDT")
            return [candle_eth]

        mock_candlestick.get_candles.side_effect = get_candles_side_effect

        mock_engine = MagicMock(spec=SignalEngine)
        mock_engine.min_required_history = 1
        mock_engine.generate_signal.return_value = TradingSignal(
            symbol="ETHUSDT",
            timeframe="1h",
            timestamp=candle_eth.close_time,
            signal=SIGNAL_BUY,
            rationale="ETH trend bullish",
            indicators=MappingProxyType({"EMA_20": 3500.0}),
        )

        config = ScannerConfig(symbols=("BTCUSDT", "ETHUSDT"), timeframe="1h")
        scanner = MarketScanner(
            config=config,
            candlestick_client=mock_candlestick,
            signal_engine=mock_engine,
        )

        alerts = scanner.scan_once(reference_time_ms=candle_eth.close_time + 1000)
        # BTC failure was safely caught, ETH alert was generated
        assert len(alerts) == 1
        assert alerts[0].symbol == "ETHUSDT"



# ==============================================================================
# Scenario C: Telegram Outage During an Active Signal
# ==============================================================================

class TestScenarioCTelegramOutageDuringActiveSignal:
    """Simulate Telegram HTTP 500 responses, verify circuit breaker trips, suppresses spam, and recovers."""

    def test_telegram_outage_trips_circuit_breaker_and_suppresses_spams(self) -> None:
        """Verify repeated HTTP 500 responses trip circuit breaker to OPEN, skip network calls, and avoid output flood."""
        clock = ControlledClock(start_time=1_700_000_000.0)
        mock_session = MagicMock(spec=requests.Session)

        # HTTP 500 response double
        resp_500 = ControlledResponse(
            status_code=500,
            json_data={"ok": False, "error_code": 500, "description": "Internal Server Error"},
        )
        mock_session.post.return_value = resp_500

        retry_cfg = TelegramRetryConfig(max_attempts=2, base_delay_seconds=0.01, max_delay_seconds=0.02)
        cb_cfg = TelegramCircuitBreakerConfig(failure_threshold=3, cooldown_seconds=60.0)
        cb = TelegramCircuitBreaker(config=cb_cfg, clock_fn=clock.time)

        telegram_cfg = TelegramConfig(
            enabled=True,
            bot_token="123456:ABC-DEF1234ghIkl-zyx57W2v1u123ew11",
            chat_id="123456789",
            retry_config=retry_cfg,
            circuit_breaker_config=cb_cfg,
        )

        telegram_client = TelegramClient(
            config=telegram_cfg,
            session=mock_session,
            sleep_fn=lambda _: None,
            circuit_breaker=cb,
            clock_fn=clock.time,
        )

        mock_scanner = MagicMock(spec=MarketScanner)
        mock_scanner.config = ScannerConfig(symbols=("BTCUSDT",), timeframe="1h")
        mock_scanner.deduplicator = AlertDeduplicator(max_history=100)

        # Create 5 distinct alerts across 5 iterations
        alerts = [
            make_test_alert(candle_close_time=1_700_000_000_000 + i * 3_600_000)
            for i in range(5)
        ]
        mock_scanner.scan_once.side_effect = [[alerts[0]], [alerts[1]], [alerts[2]], [alerts[3]], [alerts[4]]]

        output_lines: list[str] = []
        health = HealthMonitor()

        runner = ScannerRunner(
            scanner=mock_scanner,
            telegram_client=telegram_client,
            output_fn=output_lines.append,
            sleep_fn=lambda _: None,
            health_monitor=health,
        )

        # Iterations 1, 2, 3: delivery attempts fail with HTTP 500 (2 attempts each)
        # On iteration 3, consecutive failures reach 3 -> breaker transitions to OPEN
        completed = runner.run(max_iterations=3)
        assert completed == 3

        assert cb.state == CIRCUIT_OPEN
        assert cb.consecutive_failures == 3
        # Iteration 1-3 each made 2 HTTP attempts = 6 total HTTP posts
        assert mock_session.post.call_count == 6

        # Terminal output recorded failures
        failure_outputs = [line for line in output_lines if "[Telegram Delivery Error]" in line]
        assert len(failure_outputs) == 3

        # Iterations 4 and 5: breaker is OPEN -> fast skips deliveries without network calls!
        output_lines.clear()
        completed2 = runner.run(max_iterations=2)
        assert completed2 == 2

        # CRITICAL ASSERTION: No additional HTTP requests while breaker is OPEN
        assert mock_session.post.call_count == 6
        assert cb.open_skip_count == 2

        # Terminal output received clean concise skips, not duplicate retry error dumps
        skip_outputs = [line for line in output_lines if "[Telegram Circuit Breaker] Skipped alert" in line]
        assert len(skip_outputs) == 2
        assert all("circuit is OPEN" in line for line in skip_outputs)

        # Deduplication rollback verification: skipped alerts were rolled back
        assert not mock_scanner.deduplicator.is_recorded("BTCUSDT", "1h", alerts[3].candle_close_time)
        assert not mock_scanner.deduplicator.is_recorded("BTCUSDT", "1h", alerts[4].candle_close_time)

    def test_telegram_circuit_breaker_probe_recovery_after_cooldown(self) -> None:
        """Verify after cooldown elapses, a single probe is dispatched, recovers, and resets circuit state."""
        clock = ControlledClock(start_time=1_700_000_000.0)
        mock_session = MagicMock(spec=requests.Session)

        cb_cfg = TelegramCircuitBreakerConfig(failure_threshold=2, cooldown_seconds=60.0)
        cb = TelegramCircuitBreaker(config=cb_cfg, clock_fn=clock.time)

        # Trip the breaker directly
        cb.record_failure(TelegramServerError("Server error 1"))
        cb.record_failure(TelegramServerError("Server error 2"))
        assert cb.state == CIRCUIT_OPEN

        telegram_cfg = TelegramConfig(
            enabled=True,
            bot_token="123456:ABC-DEF1234ghIkl-zyx57W2v1u123ew11",
            chat_id="123456789",
        )
        client = TelegramClient(
            config=telegram_cfg,
            session=mock_session,
            circuit_breaker=cb,
            clock_fn=clock.time,
        )

        alert = make_test_alert()

        # Step 1: Still in cooldown -> fast fails with TelegramCircuitBreakerOpenError
        clock.advance(30.0)  # Only 30s elapsed (< 60s)
        with pytest.raises(TelegramCircuitBreakerOpenError) as exc_info:
            client.send_alert(alert)
        assert exc_info.value.remaining_cooldown_seconds > 0
        mock_session.post.assert_not_called()

        # Step 2: Advance beyond cooldown -> transitions to HALF_OPEN probe
        clock.advance(35.0)  # Total 65s elapsed (> 60s)
        assert cb.state == CIRCUIT_HALF_OPEN

        # Mock successful Telegram response for the probe
        mock_session.post.return_value = ControlledResponse(
            status_code=200,
            json_data={"ok": True, "result": {"message_id": 999}},
        )

        result = client.send_alert(alert)

        assert result is not None
        assert result["ok"] is True
        mock_session.post.assert_called_once()

        # Probe succeeded -> circuit is CLOSED and counters reset to 0
        assert cb.state == CIRCUIT_CLOSED
        assert cb.consecutive_failures == 0
        assert cb.open_skip_count == 0

    def test_telegram_circuit_breaker_failed_probe_reopens_circuit(self) -> None:
        """Verify that when a probe in HALF_OPEN encounters an error, the circuit immediately reopens."""
        clock = ControlledClock(start_time=1_700_000_000.0)
        mock_session = MagicMock(spec=requests.Session)

        cb_cfg = TelegramCircuitBreakerConfig(failure_threshold=2, cooldown_seconds=60.0)
        cb = TelegramCircuitBreaker(config=cb_cfg, clock_fn=clock.time)

        # Trip to OPEN
        cb.record_failure(TelegramServerError("Outage 1"))
        cb.record_failure(TelegramServerError("Outage 2"))
        assert cb.state == CIRCUIT_OPEN

        # Advance past cooldown to HALF_OPEN
        clock.advance(65.0)
        assert cb.state == CIRCUIT_HALF_OPEN

        # Probe fails with HTTP 500
        mock_session.post.return_value = ControlledResponse(
            status_code=500,
            json_data={"ok": False, "error_code": 500, "description": "Still failing"},
        )

        telegram_cfg = TelegramConfig(
            enabled=True,
            bot_token="123456:ABC-DEF1234ghIkl-zyx57W2v1u123ew11",
            chat_id="123456789",
        )
        client = TelegramClient(
            config=telegram_cfg,
            session=mock_session,
            circuit_breaker=cb,
            clock_fn=clock.time,
        )

        with pytest.raises(TelegramDeliveryError):
            client.send_alert(make_test_alert())

        # Failed probe immediately trips circuit back to OPEN with fresh cooldown
        assert cb.state == CIRCUIT_OPEN
        assert cb.consecutive_failures == 3



# ==============================================================================
# Scenario D: Process Restart and Persistent Deduplication
# ==============================================================================

class TestScenarioDProcessRestartAndPersistentDeduplication:
    """Verify state file survival across process instances, preventing duplicate alerts for alerted candles."""

    def test_process_restart_prevents_duplicate_alert_for_same_candle(self, tmp_path: Path) -> None:
        """Verify that persisting alert deduplication prevents duplicate notifications after process restart."""
        state_file = tmp_path / "production_scanner_state.json"
        config = ScannerConfig(
            symbols=("BTCUSDT",),
            timeframe="1h",
            state_file_path=state_file,
            max_dedup_history=50,
        )

        # Closed candle at 1_700_003_599_999
        t_close = 1_700_003_599_999
        candle_1 = make_dummy_candle(symbol="BTCUSDT", timeframe="1h", open_time=1_700_000_000_000)

        # Mock engine returning BUY signal for candle 1
        mock_engine = MagicMock(spec=SignalEngine)
        mock_engine.min_required_history = 1
        mock_engine.generate_signal.return_value = TradingSignal(
            symbol="BTCUSDT",
            timeframe="1h",
            timestamp=t_close,
            signal=SIGNAL_BUY,
            rationale="Trend momentum",
            indicators=MappingProxyType({"EMA_20": 64000.0}),
        )

        mock_candlestick_client = MagicMock(spec=CandlestickClient)
        mock_candlestick_client.get_candles.return_value = [candle_1]

        # -------------------------------------------------------------
        # Process Run 1: Scanner instance 1
        # -------------------------------------------------------------
        scanner_inst1 = MarketScanner(
            config=config,
            candlestick_client=mock_candlestick_client,
            signal_engine=mock_engine,
        )

        alerts_run1 = scanner_inst1.scan_once(reference_time_ms=t_close + 1000)
        assert len(alerts_run1) == 1
        assert alerts_run1[0].symbol == "BTCUSDT"
        assert alerts_run1[0].candle_close_time == t_close
        assert scanner_inst1.deduplicator.size == 1

        # Check state file exists on disk
        assert state_file.exists()
        with open(state_file, "r", encoding="utf-8") as f:
            persisted = json.load(f)
        assert len(persisted["entries"]) == 1
        assert persisted["entries"][0]["symbol"] == "BTCUSDT"
        assert persisted["entries"][0]["candle_close_time"] == t_close

        # Simulate process shutdown by discarding scanner_inst1
        del scanner_inst1

        # -------------------------------------------------------------
        # Process Run 2: Fresh Scanner instance 2 using same state file
        # -------------------------------------------------------------
        scanner_inst2 = MarketScanner(
            config=config,
            candlestick_client=mock_candlestick_client,
            signal_engine=mock_engine,
        )

        # Boot verification: loaded persisted entry
        assert scanner_inst2.deduplicator.size == 1
        assert scanner_inst2.deduplicator.is_recorded("BTCUSDT", "1h", t_close)

        # Rescan with the EXACT SAME candle 1 data
        alerts_rescan = scanner_inst2.scan_once(reference_time_ms=t_close + 1000)
        # CRITICAL ASSERTION: Zero duplicate alert produced!
        assert len(alerts_rescan) == 0

        # Now supply a NEW Candle 2 for the subsequent hour
        t2_close = t_close + 3_600_000
        candle_2 = make_dummy_candle(
            symbol="BTCUSDT",
            timeframe="1h",
            open_time=candle_1.close_time + 1,
        )
        mock_candlestick_client.get_candles.return_value = [candle_2]
        mock_engine.generate_signal.return_value = TradingSignal(
            symbol="BTCUSDT",
            timeframe="1h",
            timestamp=t2_close,
            signal=SIGNAL_BUY,
            rationale="Continuing trend",
            indicators=MappingProxyType({"EMA_20": 64500.0}),
        )

        alerts_candle2 = scanner_inst2.scan_once(reference_time_ms=t2_close + 1000)
        # Eligible new candle produces exactly 1 new alert
        assert len(alerts_candle2) == 1
        assert alerts_candle2[0].candle_close_time == t2_close
        assert scanner_inst2.deduplicator.size == 2

    def test_scanner_runner_restart_with_mock_telegram_delivery(self, tmp_path: Path) -> None:
        """Verify ScannerRunner across restart delivers new alerts once and suppresses repeated candles."""
        state_file = tmp_path / "runner_restart_state.json"
        config = ScannerConfig(symbols=("BTCUSDT",), timeframe="1h", state_file_path=state_file)

        mock_telegram = MagicMock(spec=TelegramClient)
        mock_telegram.is_enabled = True

        alert_1 = make_test_alert(candle_close_time=1_700_000_000_000)
        alert_2 = make_test_alert(candle_close_time=1_700_003_600_000)

        # Runner 1: emits alert_1, delivers to Telegram
        mock_scanner_1 = MagicMock(spec=MarketScanner)
        mock_scanner_1.config = config
        mock_scanner_1.deduplicator = AlertDeduplicator(state_file_path=state_file)
        # Record alert 1
        mock_scanner_1.deduplicator.record_alert(alert_1)
        mock_scanner_1.scan_once.return_value = [alert_1]

        runner_1 = ScannerRunner(
            scanner=mock_scanner_1,
            telegram_client=mock_telegram,
            sleep_fn=lambda _: None,
        )
        runner_1.run(max_iterations=1)
        mock_telegram.send_alert.assert_called_once_with(alert_1)

        # Runner 2 (simulating restart): fresh runner, fresh scanner, fresh telegram double
        mock_telegram_2 = MagicMock(spec=TelegramClient)
        mock_telegram_2.is_enabled = True

        mock_scanner_2 = MagicMock(spec=MarketScanner)
        mock_scanner_2.config = config
        # Deduplicator loads persisted state_file
        dedup_2 = AlertDeduplicator(state_file_path=state_file)
        assert dedup_2.is_recorded("BTCUSDT", "1h", alert_1.candle_close_time)
        mock_scanner_2.deduplicator = dedup_2

        # Iteration 1 of runner 2: scanner produces alert_2
        dedup_2.record_alert(alert_2)
        mock_scanner_2.scan_once.return_value = [alert_2]

        runner_2 = ScannerRunner(
            scanner=mock_scanner_2,
            telegram_client=mock_telegram_2,
            sleep_fn=lambda _: None,
        )
        runner_2.run(max_iterations=1)

        # alert_2 was sent; alert_1 was never sent on runner 2
        mock_telegram_2.send_alert.assert_called_once_with(alert_2)

    def test_process_restart_preserves_unrecorded_alert_when_delivery_failed_before_restart(self, tmp_path: Path) -> None:
        """Verify that if alert delivery fails and rolls back before a restart, the alert remains deliverable on restart."""
        state_file = tmp_path / "rollback_restart_state.json"
        config = ScannerConfig(symbols=("BTCUSDT",), timeframe="1h", state_file_path=state_file)

        # Runner 1: delivery fails with TelegramDeliveryError -> triggers unrecord_alert rollback
        mock_telegram_1 = MagicMock(spec=TelegramClient)
        mock_telegram_1.is_enabled = True
        mock_telegram_1.send_alert.side_effect = TelegramDeliveryError("Gateway 504 timeout")

        alert_1 = make_test_alert(candle_close_time=1_700_000_000_000)
        mock_scanner_1 = MagicMock(spec=MarketScanner)
        mock_scanner_1.config = config
        dedup_1 = AlertDeduplicator(state_file_path=state_file)
        dedup_1.record_alert(alert_1)
        mock_scanner_1.deduplicator = dedup_1
        mock_scanner_1.scan_once.return_value = [alert_1]

        runner_1 = ScannerRunner(
            scanner=mock_scanner_1,
            telegram_client=mock_telegram_1,
            output_fn=lambda _: None,
            sleep_fn=lambda _: None,
        )
        runner_1.run(max_iterations=1)

        # Delivery failed -> alert_1 unrecorded in dedup_1 and on disk
        assert not dedup_1.is_recorded("BTCUSDT", "1h", alert_1.candle_close_time)

        # Runner 2: Process boots fresh after crash. Alert 1 is scanned again.
        mock_telegram_2 = MagicMock(spec=TelegramClient)
        mock_telegram_2.is_enabled = True

        mock_scanner_2 = MagicMock(spec=MarketScanner)
        mock_scanner_2.config = config
        dedup_2 = AlertDeduplicator(state_file_path=state_file)
        # Because rollback persisted 0 entries, dedup_2 does not see alert_1 as recorded
        assert not dedup_2.is_recorded("BTCUSDT", "1h", alert_1.candle_close_time)
        mock_scanner_2.deduplicator = dedup_2
        mock_scanner_2.scan_once.return_value = [alert_1]

        runner_2 = ScannerRunner(
            scanner=mock_scanner_2,
            telegram_client=mock_telegram_2,
            output_fn=lambda _: None,
            sleep_fn=lambda _: None,
        )
        runner_2.run(max_iterations=1)

        # Telegram delivery was attempted again on restart rather than permanently lost
        mock_telegram_2.send_alert.assert_called_once_with(alert_1)



# ==============================================================================
# Scenario E: Corrupted Deduplication State on Startup
# ==============================================================================

class TestScenarioECorruptedDeduplicationStateOnStartup:
    """Verify invalid JSON or schemas are quarantined to .bak, and fresh safe state initialized."""

    def test_corrupted_json_syntax_quarantined_and_scanner_remains_operational(self, tmp_path: Path) -> None:
        """Verify malformed JSON syntax is safely quarantined and a fresh state initialized."""
        state_file = tmp_path / "malformed_dedup_state.json"
        corrupted_content = "{ this is invalid [json: text <<< !!!"
        state_file.write_text(corrupted_content, encoding="utf-8")

        # Initialize deduplicator with corrupted file
        dedup = AlertDeduplicator(max_history=100, state_file_path=state_file)

        # 1. Deduplicator starts fresh with 0 entries
        assert dedup.size == 0

        # 2. Corrupted file was quarantined with timestamped .bak extension
        bak_files = list(tmp_path.glob("malformed_dedup_state.corrupted.*.bak"))
        assert len(bak_files) == 1
        assert bak_files[0].read_text(encoding="utf-8") == corrupted_content

        # 3. Scanner remains completely usable and writes clean persistent state
        assert dedup.record("BTCUSDT", "1h", 1_700_000_000_000) is True
        assert state_file.exists()
        with open(state_file, "r", encoding="utf-8") as f:
            clean_data = json.load(f)
        assert clean_data["version"] == 1
        assert len(clean_data["entries"]) == 1
        assert clean_data["entries"][0]["symbol"] == "BTCUSDT"

    def test_empty_state_file_quarantined_and_recovers_fresh(self, tmp_path: Path) -> None:
        """Verify empty (0-byte) state file is quarantined and recovers with clean state."""
        state_file = tmp_path / "empty_state.json"
        state_file.write_text("   \n  ", encoding="utf-8")

        dedup = AlertDeduplicator(max_history=50, state_file_path=state_file)

        assert dedup.size == 0
        bak_files = list(tmp_path.glob("empty_state.corrupted.*.bak"))
        assert len(bak_files) == 1

        assert dedup.record("ETHUSDT", "15m", 1_700_000_000_000) is True
        assert dedup.size == 1

    def test_invalid_json_schema_quarantined_and_recovers_fresh(self, tmp_path: Path) -> None:
        """Verify valid JSON with invalid top-level schema (e.g. list or missing entries) is quarantined."""
        state_file = tmp_path / "invalid_schema.json"
        state_file.write_text(json.dumps({"version": 1, "entries": "not_a_list"}), encoding="utf-8")

        dedup = AlertDeduplicator(max_history=50, state_file_path=state_file)

        assert dedup.size == 0
        bak_files = list(tmp_path.glob("invalid_schema.corrupted.*.bak"))
        assert len(bak_files) == 1

        assert dedup.record("SOLUSDT", "5m", 1_700_000_000_000) is True
        assert dedup.size == 1

    def test_partially_corrupted_entries_preserves_valid_entries(self, tmp_path: Path) -> None:
        """Verify state file containing valid schema preserves valid entries while skipping corrupted records."""
        state_file = tmp_path / "mixed_state.json"
        mixed_payload = {
            "version": 1,
            "max_history": 50,
            "updated_at": 1_700_000_000_000,
            "entries": [
                {"symbol": "BTCUSDT", "timeframe": "1h", "candle_close_time": 1_700_000_000_000},
                {"symbol": "INVALID_SYM_!!!", "timeframe": "1h", "candle_close_time": 1_700_003_600_000},
                {"symbol": "ETHUSDT", "timeframe": "unsupported_tf", "candle_close_time": 1_700_007_200_000},
                {"symbol": "SOLUSDT", "timeframe": "15m", "candle_close_time": 1_700_010_800_000},
            ],
        }
        state_file.write_text(json.dumps(mixed_payload), encoding="utf-8")

        dedup = AlertDeduplicator(max_history=50, state_file_path=state_file)

        # 2 valid entries should be loaded; invalid entries skipped; file NOT quarantined
        assert dedup.size == 2
        assert dedup.is_recorded("BTCUSDT", "1h", 1_700_000_000_000)
        assert dedup.is_recorded("SOLUSDT", "15m", 1_700_010_800_000)
        assert len(list(tmp_path.glob("mixed_state.corrupted.*.bak"))) == 0
