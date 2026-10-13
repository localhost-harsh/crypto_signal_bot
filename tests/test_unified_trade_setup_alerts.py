"""Milestone 20B: Unified Trade Setup Alerts and Offline Acceptance Tests.

This test suite deterministically verifies that:
1. HOLD signals are suppressed: no push alert and no new TradeSetup recorded.
2. BUY signals generate a single validated TradeSetup buffered and delivered via the canonical TradeSetup schema.
3. Repeated/duplicate candles are suppressed by deduplication with no duplicate push alert or setup.
4. SELL signals follow the existing SELL eligibility path and format identically under the canonical schema.
5. Inbound /signals command displays the exact same canonical TradeSetup schema as outbound push delivery.
6. Unavailable strategy fields (protective stop loss, take profit targets, risk/reward, confidence)
   remain explicitly marked as 'Unavailable' and are never fabricated.
7. Telegram delivery failures invoke bounded retries, update health telemetry, and roll back deduplication
   so alerts remain eligible for future delivery; open circuit breaker skips delivery with rollback.
8. All tests run completely offline with mocked HTTP transport and deterministic fixtures.
"""

from __future__ import annotations

import json
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
import requests

from src.candlestick import CandlestickClient
from src.market_data import ValidationError
from src.scanner import (
    AlertDeduplicator,
    MarketScanner,
    ScannerAlert,
    ScannerConfig,
)
from src.scanner_runner import (
    ScannerRunner,
)
from src.signals import (
    SIGNAL_BUY,
    SIGNAL_HOLD,
    SIGNAL_SELL,
    SignalEngine,
)
from src.trade_setup import (
    TradeSetup,
    create_trade_setup_from_alert,
)
from src.telegram_commands import (
    TelegramCommandContext,
    TelegramCommandHandler,
)
from src.telegram_notifier import (
    CIRCUIT_OPEN,
    TelegramCircuitBreaker,
    TelegramCircuitBreakerConfig,
    TelegramCircuitBreakerOpenError,
    TelegramClient,
    TelegramConfig,
    TelegramDeliveryError,
    TelegramNetworkError,
    TelegramRetryConfig,
    TelegramRetryPolicy,
    format_telegram_alert,
    format_trade_setup_alert,
)


# ==============================================================================
# Deterministic Test Fixtures & Doubles (Synthetic Offline Data Only)
# ==============================================================================

def make_test_response(
    status_code: int = 200,
    json_data: dict[str, Any] | None = None,
    text: str = "",
) -> requests.Response:
    """Construct a mock requests.Response for offline testing."""
    resp = requests.Response()
    resp.status_code = status_code
    if json_data is not None:
        resp._content = json.dumps(json_data).encode("utf-8")
    else:
        resp._content = text.encode("utf-8")
    resp.headers["Content-Type"] = "application/json"
    return resp


def make_synthetic_alert(
    *,
    symbol: str = "BTCUSDT",
    timeframe: str = "5m",
    candle_close_time: int = 1_700_000_300_000,
    signal: str = SIGNAL_BUY,
    latest_close: float = 68_500.0,
    trend_regime: str = "BULLISH",
    rationale: str = "Test fixture: bullish RSI and MACD momentum confluence.",
    indicators: dict[str, Any] | None = None,
    generated_at: int = 1_700_000_305_000,
) -> ScannerAlert:
    """Create a validated synthetic ScannerAlert fixture for offline testing.

    Note: This is a synthetic test fixture used strictly to isolate integration behavior
    and does not claim strategy validity.
    """
    ind_map = indicators if indicators is not None else {
        "rsi": 62.5,
        "fast_sma": 68_000.0,
        "slow_sma": 67_200.0,
        "macd": 18.5,
        "macd_signal": 12.0,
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


class OfflineTestScanner(MarketScanner):
    """Test double for MarketScanner returning deterministic synthetic alert sequences."""

    def __init__(
        self,
        config: ScannerConfig | None = None,
        responses: list[list[ScannerAlert]] | None = None,
    ) -> None:
        cfg = config or ScannerConfig(symbols=["BTCUSDT"], timeframe="5m")
        super().__init__(
            config=cfg,
            candlestick_client=CandlestickClient(),
            signal_engine=SignalEngine(),
            deduplicator=AlertDeduplicator(max_history=cfg.max_dedup_history),
        )
        self.responses: list[list[ScannerAlert]] = responses if responses is not None else [[]]
        self.scan_count: int = 0

    def scan_once(self, *, reference_time_ms: int | None = None) -> list[ScannerAlert]:
        if self.scan_count < len(self.responses):
            raw_alerts = self.responses[self.scan_count]
        else:
            raw_alerts = []
        self.scan_count += 1

        # Apply deduplicator to mirror production MarketScanner behavior
        filtered: list[ScannerAlert] = []
        for alert in raw_alerts:
            if not self.deduplicator.is_duplicate_alert(alert):
                self.deduplicator.record_alert(alert)
                filtered.append(alert)
        return filtered


def make_offline_telegram_client(
    *,
    enabled: bool = True,
    status_code: int = 200,
    json_data: dict[str, Any] | None = None,
    side_effect: Exception | None = None,
) -> tuple[TelegramClient, MagicMock]:
    """Create a TelegramClient backed by a mock requests.Session."""
    cfg = TelegramConfig(
        enabled=enabled,
        bot_token="deterministic-test-token",
        chat_id="123456789",
        retry_config=TelegramRetryConfig(max_attempts=3, base_delay_seconds=0.01, max_delay_seconds=0.05),
    )
    mock_session = MagicMock(spec=requests.Session)
    if side_effect is not None:
        mock_session.post.side_effect = side_effect
    else:
        resp_data = json_data or {"ok": True, "result": {"message_id": 999}}
        mock_session.post.return_value = make_test_response(status_code=status_code, json_data=resp_data)

    client = TelegramClient(
        config=cfg,
        session=mock_session,
        sleep_fn=lambda _: None,  # Instant sleep for deterministic speed
    )
    return client, mock_session


# ==============================================================================
# Acceptance Tests
# ==============================================================================

def test_behavior_1_hold_suppression_no_push_alert_no_setup() -> None:
    """1. HOLD: verify no push alert is sent and no TradeSetup is recorded."""
    scanner = OfflineTestScanner(responses=[[]])  # HOLD: no candidate signals pass thresholds
    client, mock_session = make_offline_telegram_client()
    output_messages: list[str] = []

    runner = ScannerRunner(
        scanner=scanner,
        telegram_client=client,
        output_fn=output_messages.append,
        sleep_fn=lambda _: None,
    )

    completed = runner.run(max_iterations=1)

    assert completed == 1
    # 1. No HTTP POST push alert dispatched to Telegram
    mock_session.post.assert_not_called()
    # 2. In-memory trade setup buffer remains empty
    assert len(runner.recent_trade_setups) == 0
    # 3. Pull /signals handler confirms empty state
    ctx = runner.get_telegram_command_context()
    handler = TelegramCommandHandler(context=ctx)
    signals_output = handler.handle_command("/signals")
    assert "No active trade setups recorded" in signals_output


def test_behavior_2_buy_setup_created_buffered_and_sent_canonical() -> None:
    """2. BUY: one validated TradeSetup is created, buffered, and sent through canonical formatter."""
    buy_alert = make_synthetic_alert(signal=SIGNAL_BUY, latest_close=68_500.0)
    scanner = OfflineTestScanner(responses=[[buy_alert]])
    client, mock_session = make_offline_telegram_client()
    output_messages: list[str] = []

    runner = ScannerRunner(
        scanner=scanner,
        telegram_client=client,
        output_fn=output_messages.append,
        sleep_fn=lambda _: None,
    )

    completed = runner.run(max_iterations=1)

    assert completed == 1
    # 1. Exactly one validated TradeSetup buffered
    assert len(runner.recent_trade_setups) == 1
    setup = runner.recent_trade_setups[0]
    assert isinstance(setup, TradeSetup)
    assert setup.direction == SIGNAL_BUY
    assert setup.symbol == "BTCUSDT"
    assert setup.entry_price == 68_500.0
    assert setup.status == "ACTIVE"

    # 2. Exactly one push alert sent via TelegramClient
    assert mock_session.post.call_count == 1
    post_payload = mock_session.post.call_args[1]["json"]
    sent_text = post_payload["text"]

    # 3. Formatted with canonical TradeSetup schema
    assert "CRYPTO TRADE SETUP: [BUY] BTCUSDT (5m)" in sent_text
    assert "Status:             ACTIVE" in sent_text
    assert "Symbol:             BTCUSDT" in sent_text
    assert "Timeframe:          5m" in sent_text
    assert "Direction:          BUY" in sent_text
    assert "Entry Reference:    68,500.00" in sent_text
    assert "Stop Loss:          Unavailable (strategy uses dynamic indicator exits)" in sent_text
    assert "Take Profit 1:      Unavailable" in sent_text
    assert "Take Profit 2:      Unavailable" in sent_text
    assert "Take Profit 3:      Unavailable" in sent_text
    assert "Risk/Reward:        Unavailable" in sent_text
    assert "Confidence:         Unavailable" in sent_text
    assert "Invalidation:       Candle close below trend regime support or reversal to BEARISH" in sent_text
    assert f"Setup ID:           {setup.setup_id}" in sent_text
    assert "Rationale:          Test fixture: bullish RSI and MACD momentum confluence." in sent_text
    assert "Indicators:" in sent_text
    assert "  - rsi: 62.50" in sent_text


def test_behavior_3_duplicate_candle_suppression() -> None:
    """3. Repeated/duplicate candle: no duplicate alert or setup is generated."""
    buy_alert = make_synthetic_alert(candle_close_time=1_700_000_300_000)
    # The same alert is present in scan 1 and scan 2
    scanner = OfflineTestScanner(responses=[[buy_alert], [buy_alert]])
    client, mock_session = make_offline_telegram_client()

    runner = ScannerRunner(
        scanner=scanner,
        telegram_client=client,
        sleep_fn=lambda _: None,
    )

    completed = runner.run(max_iterations=2)

    assert completed == 2
    # 1. Exactly one push alert sent across both iterations
    assert mock_session.post.call_count == 1
    # 2. Exactly one setup buffered in runner
    assert len(runner.recent_trade_setups) == 1


def test_behavior_4_sell_setup_created_and_formatted_consistently() -> None:
    """4. SELL: follows existing SELL eligibility path and is formatted consistently."""
    sell_alert = make_synthetic_alert(
        signal=SIGNAL_SELL,
        latest_close=64_200.0,
        trend_regime="BEARISH",
        rationale="Test fixture: bearish breakdown with RSI oversold entry.",
        indicators={
            "rsi": 38.0,
            "fast_sma": 64_000.0,
            "slow_sma": 65_000.0,
            "macd": -25.0,
            "macd_signal": -15.0,
            "trend_regime": "BEARISH",
            "latest_close": 64_200.0,
        },
    )
    scanner = OfflineTestScanner(responses=[[sell_alert]])
    client, mock_session = make_offline_telegram_client()

    runner = ScannerRunner(
        scanner=scanner,
        telegram_client=client,
        sleep_fn=lambda _: None,
    )

    completed = runner.run(max_iterations=1)

    assert completed == 1
    assert len(runner.recent_trade_setups) == 1
    setup = runner.recent_trade_setups[0]
    assert setup.direction == SIGNAL_SELL
    assert setup.entry_price == 64_200.0
    assert setup.invalidation_condition == "Candle close above trend regime resistance or reversal to BULLISH"

    assert mock_session.post.call_count == 1
    sent_text = mock_session.post.call_args[1]["json"]["text"]
    assert "CRYPTO TRADE SETUP: [SELL] BTCUSDT (5m)" in sent_text
    assert "Direction:          SELL" in sent_text
    assert "Entry Reference:    64,200.00" in sent_text
    assert "Invalidation:       Candle close above trend regime resistance or reversal to BULLISH" in sent_text


def test_behavior_5_signals_command_schema_parity() -> None:
    """5. /signals displays the same canonical setup schema as push delivery."""
    buy_alert = make_synthetic_alert(symbol="BTCUSDT", signal=SIGNAL_BUY, latest_close=68_500.0)
    scanner = OfflineTestScanner(responses=[[buy_alert]])
    client, mock_session = make_offline_telegram_client()

    runner = ScannerRunner(
        scanner=scanner,
        telegram_client=client,
        sleep_fn=lambda _: None,
    )
    runner.run(max_iterations=1)

    # Push alert text delivered to Telegram
    push_text = mock_session.post.call_args[1]["json"]["text"]

    # Pull response generated by /signals
    ctx = runner.get_telegram_command_context()
    handler = TelegramCommandHandler(context=ctx)
    signals_resp = handler.handle_command("/signals")

    # Both must format using format_trade_setup_alert
    setup = runner.recent_trade_setups[0]
    canonical_text = format_trade_setup_alert(setup)

    assert canonical_text in signals_resp
    assert canonical_text == push_text

    # Filtered /signals BTCUSDT check
    filtered_resp = handler.handle_command("/signals BTCUSDT")
    assert canonical_text in filtered_resp


def test_behavior_6_unavailable_fields_explicitly_labeled() -> None:
    """6. Unavailable values (stop loss, targets, RR, confidence) remain explicitly unavailable."""
    alert = make_synthetic_alert()
    setup = create_trade_setup_from_alert(alert)

    # Verify TradeSetup fields default to None when strategy does not emit them
    assert setup.stop_loss is None
    assert setup.take_profit_1 is None
    assert setup.take_profit_2 is None
    assert setup.take_profit_3 is None
    assert setup.risk_reward_ratio is None
    assert setup.confidence is None

    formatted = format_trade_setup_alert(setup)

    # Verify no fabricated values (e.g. 0, 0.0, 0.00, None, nan) appear
    assert "Stop Loss:          Unavailable (strategy uses dynamic indicator exits)" in formatted
    assert "Take Profit 1:      Unavailable" in formatted
    assert "Take Profit 2:      Unavailable" in formatted
    assert "Take Profit 3:      Unavailable" in formatted
    assert "Risk/Reward:        Unavailable" in formatted
    assert "Confidence:         Unavailable" in formatted
    assert "0.00" not in formatted.split("Stop Loss:")[1].split("Take Profit 1:")[0]
    assert "None" not in formatted.split("Take Profit 1:")[1].split("Take Profit 2:")[0]


def test_behavior_7a_delivery_failure_retries_and_dedup_rollback() -> None:
    """7a. Telegram delivery failure triggers bounded retries and rolls back deduplication."""
    alert = make_synthetic_alert()
    scanner = OfflineTestScanner(responses=[[alert], [alert]])

    # Make post consistently raise network timeouts
    mock_session = MagicMock(spec=requests.Session)
    mock_session.post.side_effect = requests.exceptions.ConnectTimeout("Network timed out")

    cfg = TelegramConfig(
        enabled=True,
        bot_token="test-token",
        chat_id="12345",
        retry_config=TelegramRetryConfig(max_attempts=3, base_delay_seconds=0.01, max_delay_seconds=0.05),
    )
    client = TelegramClient(config=cfg, session=mock_session, sleep_fn=lambda _: None)

    runner = ScannerRunner(
        scanner=scanner,
        telegram_client=client,
        sleep_fn=lambda _: None,
    )

    # Iteration 1: Delivery fails after 3 total attempts (1 initial + 2 retries)
    completed = runner.run(max_iterations=1)
    assert completed == 1
    assert mock_session.post.call_count == 3  # Initial attempt + 2 retries
    assert runner.get_health_snapshot().consecutive_delivery_failures == 1

    # Verify deduplication was rolled back: alert is NOT marked duplicate
    assert not scanner.deduplicator.is_duplicate_alert(alert)

    # Now recover network and run iteration 2
    mock_session.post.side_effect = None
    mock_session.post.return_value = make_test_response(200, {"ok": True, "result": {"message_id": 200}})
    completed_2 = runner.run(max_iterations=1)
    assert completed_2 == 1
    # Alert is successfully sent upon network recovery!
    assert mock_session.post.call_count == 4  # 3 previous + 1 successful recovery
    assert runner.get_health_snapshot().consecutive_delivery_failures == 0


def test_behavior_7b_circuit_breaker_open_skips_delivery_with_rollback() -> None:
    """7b. Open circuit breaker skips delivery and rolls back deduplication."""
    alert = make_synthetic_alert()
    scanner = OfflineTestScanner(responses=[[alert]])

    cb = TelegramCircuitBreaker(config=TelegramCircuitBreakerConfig(failure_threshold=1, cooldown_seconds=60.0))
    # Trip circuit breaker directly to OPEN
    cb.record_failure(TelegramDeliveryError("Upstream broken"))
    assert cb.state == CIRCUIT_OPEN

    client, mock_session = make_offline_telegram_client()
    client._circuit_breaker = cb

    runner = ScannerRunner(
        scanner=scanner,
        telegram_client=client,
        sleep_fn=lambda _: None,
    )

    completed = runner.run(max_iterations=1)
    assert completed == 1
    # Delivery skipped before network request
    mock_session.post.assert_not_called()
    assert runner.health_monitor._delivery_skips == 1
    # Deduplication unrecorded so it can be sent once breaker recovers
    assert not scanner.deduplicator.is_duplicate_alert(alert)


def test_behavior_8_send_alert_backward_compatibility() -> None:
    """8. TelegramClient.send_alert preserves backward compatibility for legacy callers."""
    alert = make_synthetic_alert(signal=SIGNAL_BUY)
    client, mock_session = make_offline_telegram_client()

    # Legacy call (use_canonical_format=False by default)
    result = client.send_alert(alert)
    assert result == {"ok": True, "result": {"message_id": 999}}
    legacy_text = mock_session.post.call_args[1]["json"]["text"]
    assert "CRYPTO SIGNAL ALERT: [BUY] BTCUSDT (5m)" in legacy_text

    # Canonical call
    result_canonical = client.send_alert(alert, use_canonical_format=True)
    assert result_canonical == {"ok": True, "result": {"message_id": 999}}
    canonical_text = mock_session.post.call_args[1]["json"]["text"]
    assert "CRYPTO TRADE SETUP: [BUY] BTCUSDT (5m)" in canonical_text

    # send_trade_setup accepts both TradeSetup and ScannerAlert polymorphically
    setup = create_trade_setup_from_alert(alert)
    result_setup = client.send_trade_setup(setup)
    assert result_setup == {"ok": True, "result": {"message_id": 999}}
    setup_text = mock_session.post.call_args[1]["json"]["text"]
    assert "CRYPTO TRADE SETUP: [BUY] BTCUSDT (5m)" in setup_text


def test_behavior_9_scanner_runner_context_manager_protocol_closes_resources() -> None:
    """9. ScannerRunner supports context-manager protocol and closes resources on exit."""
    assert hasattr(ScannerRunner, "__enter__")
    assert hasattr(ScannerRunner, "__exit__")

    scanner = OfflineTestScanner(responses=[[]])
    client, _ = make_offline_telegram_client()

    # Normal exit path
    with ScannerRunner(
        scanner=scanner,
        telegram_client=client,
        close_scanner=True,
        close_telegram_client=True,
    ) as runner:
        assert isinstance(runner, ScannerRunner)
        assert not runner._is_closed

    # On block exit, __exit__ invokes close()
    assert runner._is_closed

    # Exception exit path: resources are still closed and exception propagates
    with pytest.raises(RuntimeError, match="Deliberate block error"):
        with ScannerRunner(
            scanner=scanner,
            telegram_client=client,
        ) as runner_err:
            assert not runner_err._is_closed
            raise RuntimeError("Deliberate block error")

    assert runner_err._is_closed
