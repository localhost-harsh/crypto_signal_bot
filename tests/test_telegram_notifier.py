"""Unit and Integration Tests for Telegram Notification Foundation.

Tests verify:
- TelegramConfig defaults and safety constraints
- Secret token masking in representations, string formatting, and error messages
- Environment variable parsing and validation via load_telegram_config
- Plain-text alert formatting, UTC timestamps, indicator formatting, and truncation
- Zero network requests on import and complete module isolation
"""

from __future__ import annotations

import json
import os
from types import MappingProxyType
from typing import Any
from unittest.mock import MagicMock

import pytest
import requests

from src.market_data import ValidationError
from src.scanner import ScannerAlert
from src.signals import SIGNAL_BUY, SIGNAL_HOLD, SIGNAL_SELL
from src.telegram_notifier import (
    TELEGRAM_MAX_MESSAGE_LENGTH,
    TelegramAPIError,
    TelegramAuthError,
    TelegramClient,
    TelegramConfig,
    TelegramConfigurationError,
    TelegramDeliveryError,
    TelegramError,
    TelegramNetworkError,
    TelegramRateLimitError,
    TelegramRetryConfig,
    TelegramRetryPolicy,
    TelegramServerError,
    _sanitize_text,
    format_telegram_alert,
    load_telegram_config,
    load_telegram_retry_config,
)



# ==============================================================================
# Helper Factories
# ==============================================================================

def make_test_alert(
    symbol: str = "BTCUSDT",
    timeframe: str = "5m",
    candle_close_time: int = 1_700_000_299_999,
    signal: str = SIGNAL_BUY,
    rationale: str = "Bullish momentum aligned across RSI and SMA.",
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


# ==============================================================================
# 1. TelegramConfig Structure & Validation Tests
# ==============================================================================

def test_telegram_config_defaults() -> None:
    """Verify TelegramConfig is disabled by default with standard safety defaults."""
    cfg = TelegramConfig()
    assert cfg.enabled is False
    assert cfg.bot_token is None
    assert cfg.chat_id is None
    assert cfg.timeout_seconds == 10.0
    assert cfg.max_message_length == TELEGRAM_MAX_MESSAGE_LENGTH


def test_telegram_config_disabled_allows_missing_credentials() -> None:
    """Verify missing credentials are fully valid when notifications are disabled."""
    cfg = TelegramConfig(enabled=False, bot_token=None, chat_id=None)
    assert cfg.enabled is False
    assert cfg.bot_token is None
    assert cfg.chat_id is None


def test_telegram_config_disabled_normalizes_credentials() -> None:
    """Verify credentials provided while disabled are trimmed cleanly."""
    cfg = TelegramConfig(
        enabled=False,
        bot_token="  fake-token-placeholder  ",
        chat_id="  123456789  ",
    )
    assert cfg.bot_token == "fake-token-placeholder"
    assert cfg.chat_id == "123456789"


def test_telegram_config_enabled_requires_bot_token() -> None:
    """Verify enabling Telegram without a bot token raises ValidationError."""
    with pytest.raises(ValidationError, match="TELEGRAM_BOT_TOKEN is required"):
        TelegramConfig(enabled=True, bot_token=None, chat_id="12345")


def test_telegram_config_enabled_rejects_empty_bot_token() -> None:
    """Verify enabling Telegram with empty or whitespace token raises ValidationError."""
    with pytest.raises(ValidationError, match="TELEGRAM_BOT_TOKEN cannot be empty"):
        TelegramConfig(enabled=True, bot_token="   ", chat_id="12345")


def test_telegram_config_enabled_requires_chat_id() -> None:
    """Verify enabling Telegram without a chat ID raises ValidationError."""
    with pytest.raises(ValidationError, match="TELEGRAM_CHAT_ID is required"):
        TelegramConfig(enabled=True, bot_token="fake-test-token", chat_id=None)


def test_telegram_config_enabled_rejects_empty_chat_id() -> None:
    """Verify enabling Telegram with empty or whitespace chat ID raises ValidationError."""
    with pytest.raises(ValidationError, match="TELEGRAM_CHAT_ID cannot be empty"):
        TelegramConfig(enabled=True, bot_token="fake-test-token", chat_id="   ")


def test_telegram_config_enabled_accepts_integer_chat_id() -> None:
    """Verify integer chat IDs (e.g. negative group/channel IDs) are normalized to strings."""
    cfg = TelegramConfig(
        enabled=True,
        bot_token="fake-test-token",
        chat_id=-100123456789,
    )
    assert cfg.chat_id == "-100123456789"
    assert cfg.enabled is True


def test_telegram_config_enabled_rejects_boolean_chat_id() -> None:
    """Verify boolean chat IDs are rejected."""
    with pytest.raises(ValidationError, match="TELEGRAM_CHAT_ID must be a string or integer"):
        TelegramConfig(enabled=True, bot_token="fake-test-token", chat_id=True)  # type: ignore[arg-type]


def test_telegram_config_repr_masks_token() -> None:
    """Verify repr(config) masks the bot token and never leaks secrets."""
    secret_token = "dummy-secret-bot-token-12345"
    cfg = TelegramConfig(
        enabled=True,
        bot_token=secret_token,
        chat_id="987654321",
    )
    repr_str = repr(cfg)
    assert secret_token not in repr_str
    assert "'[REDACTED]'" in repr_str
    assert "987654321" in repr_str


def test_telegram_config_repr_when_token_is_none() -> None:
    """Verify repr(config) displays 'None' when bot_token is None."""
    cfg = TelegramConfig(enabled=False)
    assert "bot_token=None" in repr(cfg)


def test_telegram_config_validation_error_never_exposes_token() -> None:
    """Verify that exception messages never include sensitive tokens."""
    sensitive_token = "ultra-secret-test-token-abcdef"
    try:
        # Invalid chat_id while enabled with a sensitive token
        TelegramConfig(enabled=True, bot_token=sensitive_token, chat_id="")
    except ValidationError as exc:
        assert sensitive_token not in str(exc)
    else:
        pytest.fail("Expected ValidationError was not raised.")


@pytest.mark.parametrize("invalid_timeout", [0.0, -5.0, float("nan"), float("inf"), True])
def test_telegram_config_invalid_timeout(invalid_timeout: Any) -> None:
    """Verify non-positive or non-finite timeouts are rejected."""
    with pytest.raises(ValidationError, match="timeout_seconds must be a positive finite number"):
        TelegramConfig(timeout_seconds=invalid_timeout)


@pytest.mark.parametrize("invalid_len", [0, -1, 50, 5000, True])
def test_telegram_config_invalid_max_message_length(invalid_len: Any) -> None:
    """Verify out-of-bounds message lengths are rejected."""
    with pytest.raises(ValidationError, match="max_message_length must be an integer between"):
        TelegramConfig(max_message_length=invalid_len)


# ==============================================================================
# 2. load_telegram_config Environment Variable Ingestion Tests
# ==============================================================================

def test_load_telegram_config_empty_env() -> None:
    """Verify load_telegram_config defaults to disabled when env is empty."""
    cfg = load_telegram_config(env={})
    assert cfg.enabled is False
    assert cfg.bot_token is None
    assert cfg.chat_id is None
    assert cfg.timeout_seconds == 10.0


@pytest.mark.parametrize("truthy", ["1", "true", "True", "YES", "on"])
def test_load_telegram_config_truthy_enabled(truthy: str) -> None:
    """Verify truthy string variants enable Telegram configuration."""
    env = {
        "TELEGRAM_ENABLED": truthy,
        "TELEGRAM_BOT_TOKEN": "mock-token-123",
        "TELEGRAM_CHAT_ID": "mock-chat-456",
    }
    cfg = load_telegram_config(env=env)
    assert cfg.enabled is True
    assert cfg.bot_token == "mock-token-123"
    assert cfg.chat_id == "mock-chat-456"


@pytest.mark.parametrize("falsy", ["0", "false", "False", "no", "off", ""])
def test_load_telegram_config_falsy_enabled(falsy: str) -> None:
    """Verify falsy string variants disable Telegram configuration."""
    env = {"TELEGRAM_ENABLED": falsy}
    cfg = load_telegram_config(env=env)
    assert cfg.enabled is False


def test_load_telegram_config_invalid_enabled_string() -> None:
    """Verify invalid enabled string raises ValidationError with clear message."""
    with pytest.raises(ValidationError, match="Invalid boolean value for TELEGRAM_ENABLED"):
        load_telegram_config(env={"TELEGRAM_ENABLED": "enabled-please"})


def test_load_telegram_config_missing_credentials_when_enabled() -> None:
    """Verify load_telegram_config fails safely when enabled without credentials."""
    with pytest.raises(ValidationError, match="TELEGRAM_BOT_TOKEN is required"):
        load_telegram_config(env={"TELEGRAM_ENABLED": "true"})


def test_load_telegram_config_timeout_override() -> None:
    """Verify custom timeout seconds parsed from environment."""
    env = {
        "TELEGRAM_ENABLED": "false",
        "TELEGRAM_TIMEOUT_SECONDS": "25.5",
    }
    cfg = load_telegram_config(env=env)
    assert cfg.timeout_seconds == 25.5


def test_load_telegram_config_invalid_timeout() -> None:
    """Verify non-numeric timeout string raises ValidationError."""
    env = {
        "TELEGRAM_TIMEOUT_SECONDS": "not-a-number",
    }
    with pytest.raises(ValidationError, match="Invalid TELEGRAM_TIMEOUT_SECONDS"):
        load_telegram_config(env=env)


def test_load_telegram_config_reads_os_environ(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify load_telegram_config reads from actual os.environ when env is None."""
    monkeypatch.setenv("TELEGRAM_ENABLED", "true")
    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "test-token-from-env")
    monkeypatch.setenv("TELEGRAM_CHAT_ID", "-1001234567")

    cfg = load_telegram_config()
    assert cfg.enabled is True
    assert cfg.bot_token == "test-token-from-env"
    assert cfg.chat_id == "-1001234567"


# ==============================================================================
# 3. Message Formatting Tests (format_telegram_alert)
# ==============================================================================

def test_format_telegram_alert_buy() -> None:
    """Verify format_telegram_alert formats BUY alert with all core fields and UTC time."""
    # 1_700_000_299_999 corresponds to 2023-11-14 22:18:19 UTC
    alert = make_test_alert(
        symbol="BTCUSDT",
        timeframe="5m",
        candle_close_time=1_700_000_299_999,
        signal=SIGNAL_BUY,
        latest_close=68_500.25,
        trend_regime="BULLISH",
        rationale="Strong buyer momentum with SMA confirmation.",
        indicators={"rsi": 68.4, "fast_sma": 68_100.0},
    )

    msg = format_telegram_alert(alert)

    assert "CRYPTO SIGNAL ALERT: [BUY] BTCUSDT (5m)" in msg
    assert "Symbol:             BTCUSDT" in msg
    assert "Timeframe:          5m" in msg
    assert "Signal:             BUY" in msg
    assert "Latest Close:       68,500.25" in msg
    assert "Trend Regime:       BULLISH" in msg
    assert "Candle Close (UTC): 2023-11-14 22:18:19 UTC" in msg
    assert f"Alert ID:           {alert.alert_id}" in msg
    assert "Rationale:          Strong buyer momentum with SMA confirmation." in msg
    assert "Indicators:" in msg
    assert "fast_sma: 68,100.00" in msg
    assert "rsi: 68.40" in msg


def test_format_telegram_alert_sell() -> None:
    """Verify format_telegram_alert formats SELL alert."""
    alert = make_test_alert(
        symbol="ETHUSDT",
        timeframe="15m",
        signal=SIGNAL_SELL,
        latest_close=3_450.75,
        trend_regime="BEARISH",
        rationale="Bearish breakdown below key moving average.",
    )
    msg = format_telegram_alert(alert)
    assert "[SELL] ETHUSDT (15m)" in msg
    assert "Signal:             SELL" in msg
    assert "Trend Regime:       BEARISH" in msg
    assert "Latest Close:       3,450.75" in msg


def test_format_telegram_alert_hold() -> None:
    """Verify format_telegram_alert formats HOLD alert."""
    alert = make_test_alert(
        symbol="SOLUSDT",
        timeframe="1h",
        signal=SIGNAL_HOLD,
        latest_close=180.0,
        trend_regime="NEUTRAL",
        rationale="Consolidation regime; no clear breakout.",
    )
    msg = format_telegram_alert(alert)
    assert "[HOLD] SOLUSDT (1h)" in msg
    assert "Signal:             HOLD" in msg
    assert "Trend Regime:       NEUTRAL" in msg


def test_format_telegram_alert_boundary_timestamp() -> None:
    """Verify format_telegram_alert formats exact boundary timestamp 1000 ms."""
    alert = make_test_alert(candle_close_time=1_000)
    msg = format_telegram_alert(alert)
    assert "Candle Close (UTC): 1970-01-01 00:00:01 UTC" in msg


def test_format_telegram_alert_empty_indicators() -> None:
    """Verify format_telegram_alert omits Indicators block when indicators dict is empty."""
    alert = ScannerAlert(
        symbol="BTCUSDT",
        timeframe="5m",
        candle_close_time=1_700_000_000_000,
        signal=SIGNAL_BUY,
        rationale="Basic test rationale",
        trend_regime="BULLISH",
        latest_close=65_000.0,
        indicators={},
        generated_at=1_700_000_005_000,
    )
    msg = format_telegram_alert(alert)
    assert "BTCUSDT" in msg
    assert "Indicators:" not in msg


def test_format_telegram_alert_does_not_mutate_alert() -> None:
    """Verify format_telegram_alert does not mutate the passed ScannerAlert."""
    indicators = {"rsi": 55.0}
    alert = make_test_alert(indicators=indicators)

    # Format message
    _ = format_telegram_alert(alert)

    # Validate alert fields remain unchanged
    assert alert.symbol == "BTCUSDT"
    assert alert.indicators["rsi"] == 55.0


def test_format_telegram_alert_untrusted_text_safety() -> None:
    """Verify untrusted text containing Markdown or HTML characters formats safely as plain text."""
    weird_rationale = "<script>alert('xss')</script> *bold* _italic_ [link](http://test) & 'quoted'"
    alert = make_test_alert(rationale=weird_rationale)
    msg = format_telegram_alert(alert)

    # Plain-text retains exact string without breaking
    assert weird_rationale in msg


def test_format_telegram_alert_max_length_truncation() -> None:
    """Verify messages exceeding max_length are deterministically truncated with an ellipsis."""
    huge_rationale = "A" * 5000
    alert = make_test_alert(rationale=huge_rationale)

    msg = format_telegram_alert(alert, max_length=4096)
    assert len(msg) == 4096
    assert msg.endswith("...")
    assert "CRYPTO SIGNAL ALERT:" in msg


def test_format_telegram_alert_custom_small_max_length() -> None:
    """Verify deterministic truncation with a small custom max_length."""
    alert = make_test_alert()
    msg = format_telegram_alert(alert, max_length=100)
    assert len(msg) == 100
    assert msg.endswith("...")


def test_format_telegram_alert_invalid_alert_type() -> None:
    """Verify format_telegram_alert rejects non-ScannerAlert objects."""
    with pytest.raises(ValidationError, match="Expected ScannerAlert instance"):
        format_telegram_alert("not-an-alert")  # type: ignore[arg-type]


@pytest.mark.parametrize("invalid_len", [0, -10, True, "500"])
def test_format_telegram_alert_invalid_max_length(invalid_len: Any) -> None:
    """Verify format_telegram_alert rejects non-positive or non-integer max_length."""
    alert = make_test_alert()
    with pytest.raises(ValidationError, match="max_length must be a positive integer"):
        format_telegram_alert(alert, max_length=invalid_len)


# ==============================================================================
# 4. Module Isolation & Security Verification Tests
# ==============================================================================

def test_import_has_no_network_requests() -> None:
    """Verify importing telegram_notifier performs zero network requests."""
    import subprocess
    import sys

    # Execute import in an isolated subprocess to verify zero network requests
    # without mutating in-process module dictionaries or exception class identities.
    code = (
        "import sys, unittest.mock\n"
        "with unittest.mock.patch('requests.Session.send') as mock_send, \\\n"
        "     unittest.mock.patch('requests.Session.get') as mock_get, \\\n"
        "     unittest.mock.patch('requests.Session.post') as mock_post:\n"
        "    import src.telegram_notifier\n"
        "    assert not mock_send.called, 'Unexpected send call during import'\n"
        "    assert not mock_get.called, 'Unexpected get call during import'\n"
        "    assert not mock_post.called, 'Unexpected post call during import'\n"
    )
    res = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
    assert res.returncode == 0, f"Import had unexpected network calls: {res.stderr}"



def test_no_real_secrets_in_module() -> None:
    """Verify default TelegramConfig contains no hardcoded tokens or chat IDs."""
    cfg = TelegramConfig()
    assert cfg.bot_token is None
    assert cfg.chat_id is None


def test_telegram_public_exports_and_all() -> None:
    """Verify package public exports and __all__ declarations in src for telegram."""
    import src

    expected = [
        "TELEGRAM_MAX_MESSAGE_LENGTH",
        "TelegramConfig",
        "load_telegram_config",
        "format_telegram_alert",
        "TelegramError",
        "TelegramConfigurationError",
        "TelegramDeliveryError",
        "TelegramNetworkError",
        "TelegramAuthError",
        "TelegramRateLimitError",
        "TelegramServerError",
        "TelegramAPIError",
        "TelegramClient",
    ]
    for sym in expected:
        assert hasattr(src, sym), f"src is missing public export {sym}"
        assert sym in src.__all__, f"{sym} missing from src.__all__"


def test_no_circular_imports_with_telegram() -> None:
    """Verify importing all modules produces no circular dependency errors."""
    import subprocess
    import sys

    cmd = [
        sys.executable,
        "-c",
        "import src; import src.telegram_notifier; print('OK')",
    ]
    res = subprocess.run(cmd, capture_output=True, text=True, check=True)
    assert "OK" in res.stdout


# ==============================================================================
# 5. TelegramClient Unit and Integration Tests (Mocked Transport Only)
# ==============================================================================

def make_mock_response(
    status_code: int = 200,
    json_data: Any = None,
    text: str = "",
    is_redirect: bool = False,
) -> requests.Response:
    """Create a mock requests.Response for isolated testing."""
    resp = requests.Response()
    resp.status_code = status_code
    if is_redirect:
        resp.status_code = status_code if 300 <= status_code < 400 else 302
    if json_data is not None:
        resp._content = json.dumps(json_data).encode("utf-8")
        resp.headers["content-type"] = "application/json"
    else:
        resp._content = text.encode("utf-8")
    return resp


def test_telegram_client_init_defaults(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify TelegramClient initializes with default config and default HTTPS endpoint."""
    monkeypatch.delenv("TELEGRAM_ENABLED", raising=False)
    client = TelegramClient()
    assert client.is_enabled is False
    assert client.config.enabled is False
    assert client._base_url == "https://api.telegram.org"
    client.close()


def test_telegram_client_custom_config() -> None:
    """Verify TelegramClient stores provided valid config."""
    cfg = TelegramConfig(enabled=True, bot_token="token123", chat_id="chat456")
    client = TelegramClient(config=cfg)
    assert client.is_enabled is True
    assert client.config.bot_token == "token123"
    assert client.config.chat_id == "chat456"
    client.close()


def test_telegram_client_rejects_invalid_config_type() -> None:
    """Verify TelegramClient rejects non-TelegramConfig objects."""
    with pytest.raises(TelegramConfigurationError, match="config must be an instance of TelegramConfig"):
        TelegramClient(config="not-a-config")  # type: ignore[arg-type]


@pytest.mark.parametrize("insecure_url", ["http://api.telegram.org", "ftp://api.telegram.org", "file:///tmp"])
def test_telegram_client_rejects_non_https_base_url(insecure_url: str) -> None:
    """Verify TelegramClient strictly requires HTTPS base_url to protect credentials."""
    with pytest.raises(TelegramConfigurationError, match="base_url must use HTTPS protocol"):
        TelegramClient(base_url=insecure_url)


def test_telegram_client_repr_masks_token() -> None:
    """Verify repr(TelegramClient) never reveals bot token."""
    cfg = TelegramConfig(enabled=True, bot_token="super-secret-token", chat_id="99999")
    client = TelegramClient(config=cfg)
    rep = repr(client)
    assert "super-secret-token" not in rep
    assert "'[REDACTED]'" in rep
    assert "99999" in rep
    client.close()


def test_telegram_client_context_manager() -> None:
    """Verify TelegramClient functions as a context manager and closes internal session."""
    with TelegramClient() as client:
        assert isinstance(client, TelegramClient)


def test_telegram_client_injected_session_not_closed() -> None:
    """Verify injected session is not closed when TelegramClient.close() is called."""
    mock_session = MagicMock(spec=requests.Session)
    client = TelegramClient(session=mock_session)
    client.close()
    mock_session.close.assert_not_called()


# --- Request Construction & Payload Tests ---

def test_send_message_request_construction() -> None:
    """Verify send_message issues a POST to the exact Telegram API endpoint with correct payload."""
    cfg = TelegramConfig(
        enabled=True,
        bot_token="123456:ABC-DEF1234ghIkl-zyx57W2v1u123ew11",
        chat_id="-1001234567890",
        timeout_seconds=7.5,
    )
    mock_session = MagicMock(spec=requests.Session)
    mock_session.post.return_value = make_mock_response(
        status_code=200,
        json_data={"ok": True, "result": {"message_id": 42, "text": "Valid test alert"}},
    )

    client = TelegramClient(config=cfg, session=mock_session)
    result = client.send_message("Valid test alert")

    # Assert response returned
    assert result == {"ok": True, "result": {"message_id": 42, "text": "Valid test alert"}}

    # Assert session.post was called exactly once
    assert mock_session.post.call_count == 1
    call_args, call_kwargs = mock_session.post.call_args

    # Check URL
    expected_url = "https://api.telegram.org/bot123456:ABC-DEF1234ghIkl-zyx57W2v1u123ew11/sendMessage"
    assert call_args[0] == expected_url

    # Check JSON payload: strictly chat_id and text, NO parse_mode
    payload = call_kwargs["json"]
    assert payload == {
        "chat_id": "-1001234567890",
        "text": "Valid test alert",
    }
    assert "parse_mode" not in payload

    # Check request options
    assert call_kwargs["timeout"] == 7.5
    assert call_kwargs["allow_redirects"] is False


def test_send_alert_convenience_method() -> None:
    """Verify send_alert formats ScannerAlert into plain-text and delivers it."""
    cfg = TelegramConfig(enabled=True, bot_token="test-token", chat_id="12345")
    mock_session = MagicMock(spec=requests.Session)
    mock_session.post.return_value = make_mock_response(
        status_code=200,
        json_data={"ok": True, "result": {"message_id": 101}},
    )

    client = TelegramClient(config=cfg, session=mock_session)
    alert = make_test_alert(symbol="BTCUSDT", signal=SIGNAL_BUY)
    result = client.send_alert(alert)

    assert result == {"ok": True, "result": {"message_id": 101}}
    assert mock_session.post.call_count == 1
    sent_text = mock_session.post.call_args[1]["json"]["text"]
    assert "CRYPTO SIGNAL ALERT: [BUY] BTCUSDT (5m)" in sent_text


# --- Disabled State Safety Tests ---

def test_send_message_when_disabled_is_noop() -> None:
    """Verify send_message returns None and makes zero network requests when disabled."""
    cfg = TelegramConfig(enabled=False)
    mock_session = MagicMock(spec=requests.Session)

    client = TelegramClient(config=cfg, session=mock_session)
    result = client.send_message("Any valid alert text")

    assert result is None
    mock_session.post.assert_not_called()


def test_send_alert_when_disabled_is_noop() -> None:
    """Verify send_alert returns None and makes zero network requests when disabled."""
    cfg = TelegramConfig(enabled=False)
    mock_session = MagicMock(spec=requests.Session)

    client = TelegramClient(config=cfg, session=mock_session)
    alert = make_test_alert()
    result = client.send_alert(alert)

    assert result is None
    mock_session.post.assert_not_called()


@pytest.mark.parametrize("invalid_text", ["", "   \t\n  ", 123, None, True])
def test_send_message_validates_text_even_when_disabled(invalid_text: Any) -> None:
    """Verify send_message rejects invalid or empty text even when disabled, without transport call."""
    cfg = TelegramConfig(enabled=False)
    mock_session = MagicMock(spec=requests.Session)

    client = TelegramClient(config=cfg, session=mock_session)
    with pytest.raises(ValidationError):
        client.send_message(invalid_text)

    mock_session.post.assert_not_called()


def test_send_message_oversized_text_rejected_when_disabled() -> None:
    """Verify oversized text is rejected even when disabled."""
    cfg = TelegramConfig(enabled=False, max_message_length=500)
    mock_session = MagicMock(spec=requests.Session)

    client = TelegramClient(config=cfg, session=mock_session)
    with pytest.raises(ValidationError, match="exceeds configured maximum length"):
        client.send_message("A" * 501)

    mock_session.post.assert_not_called()


# --- Input Message Validation Tests ---

@pytest.mark.parametrize("empty_text", ["", "   ", "\n\t "])
def test_send_message_rejects_empty_or_whitespace_text(empty_text: str) -> None:
    """Verify send_message rejects empty or whitespace-only messages."""
    cfg = TelegramConfig(enabled=True, bot_token="token", chat_id="123")
    mock_session = MagicMock(spec=requests.Session)
    client = TelegramClient(config=cfg, session=mock_session)

    with pytest.raises(ValidationError, match="Message text cannot be empty or whitespace"):
        client.send_message(empty_text)

    mock_session.post.assert_not_called()


@pytest.mark.parametrize("non_string", [None, 12345, False, True, ["alert"], {"text": "hi"}])
def test_send_message_rejects_non_string_text(non_string: Any) -> None:
    """Verify send_message rejects non-string message types."""
    cfg = TelegramConfig(enabled=True, bot_token="token", chat_id="123")
    mock_session = MagicMock(spec=requests.Session)
    client = TelegramClient(config=cfg, session=mock_session)

    with pytest.raises(ValidationError, match="Message text must be a string"):
        client.send_message(non_string)

    mock_session.post.assert_not_called()


def test_send_message_rejects_oversized_text() -> None:
    """Verify send_message rejects text exceeding max_message_length."""
    cfg = TelegramConfig(enabled=True, bot_token="token", chat_id="123", max_message_length=200)
    mock_session = MagicMock(spec=requests.Session)
    client = TelegramClient(config=cfg, session=mock_session)

    with pytest.raises(ValidationError, match="exceeds configured maximum length"):
        client.send_message("X" * 201)

    mock_session.post.assert_not_called()


# --- Token Redaction & Confidentiality Tests ---

def test_token_redacted_in_timeout_exception() -> None:
    """Verify bot token is scrubbed when request times out."""
    secret = "secret-token-to-scrub-999"
    cfg = TelegramConfig(enabled=True, bot_token=secret, chat_id="123")
    mock_session = MagicMock(spec=requests.Session)
    mock_session.post.side_effect = requests.exceptions.Timeout(
        f"HTTPSConnectionPool: Read timed out connecting to https://api.telegram.org/bot{secret}/sendMessage"
    )

    client = TelegramClient(config=cfg, session=mock_session)
    with pytest.raises(TelegramNetworkError) as exc_info:
        client.send_message("Hello")

    exc_str = str(exc_info.value)
    assert secret not in exc_str
    assert "[REDACTED]" in exc_str
    # Verify chained exception suppression
    assert exc_info.value.__cause__ is None


def test_token_redacted_in_connection_error_exception() -> None:
    """Verify bot token is scrubbed when connection error occurs."""
    secret = "super-private-token-xyz"
    cfg = TelegramConfig(enabled=True, bot_token=secret, chat_id="123")
    mock_session = MagicMock(spec=requests.Session)
    mock_session.post.side_effect = requests.exceptions.ConnectionError(
        f"Failed to resolve host for https://api.telegram.org/bot{secret}/sendMessage"
    )

    client = TelegramClient(config=cfg, session=mock_session)
    with pytest.raises(TelegramNetworkError) as exc_info:
        client.send_message("Hello")

    exc_str = str(exc_info.value)
    assert secret not in exc_str
    assert "[REDACTED]" in exc_str
    assert exc_info.value.__cause__ is None


def test_token_redacted_in_general_request_exception() -> None:
    """Verify bot token is scrubbed for generic RequestException."""
    secret = "classified-token-abc"
    cfg = TelegramConfig(enabled=True, bot_token=secret, chat_id="123")
    mock_session = MagicMock(spec=requests.Session)
    mock_session.post.side_effect = requests.exceptions.RequestException(
        f"Protocol error at https://api.telegram.org/bot{secret}/sendMessage"
    )

    client = TelegramClient(config=cfg, session=mock_session)
    with pytest.raises(TelegramNetworkError) as exc_info:
        client.send_message("Hello")

    exc_str = str(exc_info.value)
    assert secret not in exc_str
    assert "[REDACTED]" in exc_str


def test_token_redacted_in_api_error_description() -> None:
    """Verify bot token is redacted even if Telegram includes it in response description."""
    secret = "token-leaked-by-api-123"
    cfg = TelegramConfig(enabled=True, bot_token=secret, chat_id="123")
    mock_session = MagicMock(spec=requests.Session)
    mock_session.post.return_value = make_mock_response(
        status_code=400,
        json_data={
            "ok": False,
            "error_code": 400,
            "description": f"Bad Request: invalid token {secret} format",
        },
    )

    client = TelegramClient(config=cfg, session=mock_session)
    with pytest.raises(TelegramAPIError) as exc_info:
        client.send_message("Hello")

    exc_str = str(exc_info.value)
    assert secret not in exc_str
    assert "[REDACTED]" in exc_str


# --- Redirect Safety Tests ---

@pytest.mark.parametrize("status_code", [301, 302, 307, 308])
def test_redirect_response_raises_delivery_error(status_code: int) -> None:
    """Verify HTTP redirect responses raise TelegramDeliveryError to prevent token exposure."""
    cfg = TelegramConfig(enabled=True, bot_token="token", chat_id="123")
    mock_session = MagicMock(spec=requests.Session)
    mock_session.post.return_value = make_mock_response(
        status_code=status_code,
        is_redirect=True,
        text="Redirecting",
    )

    client = TelegramClient(config=cfg, session=mock_session)
    with pytest.raises(TelegramDeliveryError, match="Redirects are prohibited"):
        client.send_message("Hello")


# --- Telegram API Error Response Handling Tests ---

def test_http_400_bad_request_raises_api_error() -> None:
    """Verify HTTP 400 raises TelegramAPIError with error code and description."""
    cfg = TelegramConfig(enabled=True, bot_token="token", chat_id="123")
    mock_session = MagicMock(spec=requests.Session)
    mock_session.post.return_value = make_mock_response(
        status_code=400,
        json_data={"ok": False, "error_code": 400, "description": "Bad Request: chat not found"},
    )

    client = TelegramClient(config=cfg, session=mock_session)
    with pytest.raises(TelegramAPIError) as exc_info:
        client.send_message("Hello")

    exc = exc_info.value
    assert exc.status_code == 400
    assert exc.error_code == 400
    assert "chat not found" in str(exc)


def test_http_401_unauthorized_raises_auth_error() -> None:
    """Verify HTTP 401 raises TelegramAuthError."""
    cfg = TelegramConfig(enabled=True, bot_token="token", chat_id="123")
    mock_session = MagicMock(spec=requests.Session)
    mock_session.post.return_value = make_mock_response(
        status_code=401,
        json_data={"ok": False, "error_code": 401, "description": "Unauthorized"},
    )

    client = TelegramClient(config=cfg, session=mock_session)
    with pytest.raises(TelegramAuthError) as exc_info:
        client.send_message("Hello")

    assert exc_info.value.status_code == 401
    assert exc_info.value.error_code == 401


def test_http_403_forbidden_raises_auth_error() -> None:
    """Verify HTTP 403 (bot blocked by user) raises TelegramAuthError."""
    cfg = TelegramConfig(enabled=True, bot_token="token", chat_id="123")
    mock_session = MagicMock(spec=requests.Session)
    mock_session.post.return_value = make_mock_response(
        status_code=403,
        json_data={"ok": False, "error_code": 403, "description": "Forbidden: bot was blocked by the user"},
    )

    client = TelegramClient(config=cfg, session=mock_session)
    with pytest.raises(TelegramAuthError) as exc_info:
        client.send_message("Hello")

    assert exc_info.value.status_code == 403
    assert exc_info.value.error_code == 403


def test_http_429_rate_limit_with_retry_after() -> None:
    """Verify HTTP 429 raises TelegramRateLimitError and parses retry_after parameter."""
    cfg = TelegramConfig(enabled=True, bot_token="token", chat_id="123")
    mock_session = MagicMock(spec=requests.Session)
    mock_session.post.return_value = make_mock_response(
        status_code=429,
        json_data={
            "ok": False,
            "error_code": 429,
            "description": "Too Many Requests: retry after 15",
            "parameters": {"retry_after": 15},
        },
    )

    client = TelegramClient(config=cfg, session=mock_session)
    with pytest.raises(TelegramRateLimitError) as exc_info:
        client.send_message("Hello")

    exc = exc_info.value
    assert exc.status_code == 429
    assert exc.error_code == 429
    assert exc.retry_after == 15
    assert "retry after 15s" in str(exc)


def test_http_429_rate_limit_without_retry_after() -> None:
    """Verify HTTP 429 raises TelegramRateLimitError when parameters.retry_after is omitted."""
    cfg = TelegramConfig(enabled=True, bot_token="token", chat_id="123")
    mock_session = MagicMock(spec=requests.Session)
    mock_session.post.return_value = make_mock_response(
        status_code=429,
        json_data={"ok": False, "error_code": 429, "description": "Too Many Requests"},
    )

    client = TelegramClient(config=cfg, session=mock_session)
    with pytest.raises(TelegramRateLimitError) as exc_info:
        client.send_message("Hello")

    assert exc_info.value.retry_after is None


def test_http_500_server_error_raises_server_error() -> None:
    """Verify HTTP 500 raises TelegramServerError."""
    cfg = TelegramConfig(enabled=True, bot_token="token", chat_id="123")
    mock_session = MagicMock(spec=requests.Session)
    mock_session.post.return_value = make_mock_response(
        status_code=500,
        json_data={"ok": False, "error_code": 500, "description": "Internal Server Error"},
    )

    client = TelegramClient(config=cfg, session=mock_session)
    with pytest.raises(TelegramServerError) as exc_info:
        client.send_message("Hello")

    assert exc_info.value.status_code == 500


def test_http_502_bad_gateway_html_body_raises_server_error() -> None:
    """Verify HTTP 502 with non-JSON HTML body raises TelegramServerError."""
    cfg = TelegramConfig(enabled=True, bot_token="token", chat_id="123")
    mock_session = MagicMock(spec=requests.Session)
    mock_session.post.return_value = make_mock_response(
        status_code=502,
        text="<html><title>502 Bad Gateway</title><body>502 Bad Gateway</body></html>",
    )

    client = TelegramClient(config=cfg, session=mock_session)
    with pytest.raises(TelegramServerError) as exc_info:
        client.send_message("Hello")

    assert exc_info.value.status_code == 502


def test_http_200_with_ok_false_raises_api_error() -> None:
    """Verify HTTP 200 with ok: False is treated as an API failure."""
    cfg = TelegramConfig(enabled=True, bot_token="token", chat_id="123")
    mock_session = MagicMock(spec=requests.Session)
    mock_session.post.return_value = make_mock_response(
        status_code=200,
        json_data={"ok": False, "error_code": 400, "description": "Bad Request: message text is empty"},
    )

    client = TelegramClient(config=cfg, session=mock_session)
    with pytest.raises(TelegramAPIError) as exc_info:
        client.send_message("Hello")

    assert exc_info.value.status_code == 200
    assert exc_info.value.error_code == 400


def test_invalid_json_with_http_200_raises_api_error() -> None:
    """Verify invalid JSON on HTTP 200 raises TelegramAPIError."""
    cfg = TelegramConfig(enabled=True, bot_token="token", chat_id="123")
    mock_session = MagicMock(spec=requests.Session)
    mock_session.post.return_value = make_mock_response(
        status_code=200,
        text="This is not JSON at all",
    )

    client = TelegramClient(config=cfg, session=mock_session)
    with pytest.raises(TelegramAPIError, match="Invalid JSON response"):
        client.send_message("Hello")


def test_malformed_json_shape_list_raises_api_error() -> None:
    """Verify non-dict JSON response raises TelegramAPIError."""
    cfg = TelegramConfig(enabled=True, bot_token="token", chat_id="123")
    mock_session = MagicMock(spec=requests.Session)
    mock_session.post.return_value = make_mock_response(
        status_code=200,
        json_data=[1, 2, 3],
    )

    client = TelegramClient(config=cfg, session=mock_session)
    with pytest.raises(TelegramAPIError, match="Malformed Telegram response shape"):
        client.send_message("Hello")


def test_missing_ok_field_raises_api_error() -> None:
    """Verify JSON missing 'ok' field raises TelegramAPIError."""
    cfg = TelegramConfig(enabled=True, bot_token="token", chat_id="123")
    mock_session = MagicMock(spec=requests.Session)
    mock_session.post.return_value = make_mock_response(
        status_code=200,
        json_data={"result": {"message_id": 1}},
    )

    client = TelegramClient(config=cfg, session=mock_session)
    with pytest.raises(TelegramAPIError):
        client.send_message("Hello")


def test_malformed_ok_field_type_raises_api_error() -> None:
    """Verify non-boolean 'ok' field raises TelegramAPIError."""
    cfg = TelegramConfig(enabled=True, bot_token="token", chat_id="123")
    mock_session = MagicMock(spec=requests.Session)
    mock_session.post.return_value = make_mock_response(
        status_code=200,
        json_data={"ok": "true", "result": 1},
    )

    client = TelegramClient(config=cfg, session=mock_session)
    with pytest.raises(TelegramAPIError):
        client.send_message("Hello")


# --- Success Path Tests ---

def test_successful_response_without_result_payload() -> None:
    """Verify successful delivery without optional result field."""
    cfg = TelegramConfig(enabled=True, bot_token="token", chat_id="123")
    mock_session = MagicMock(spec=requests.Session)
    mock_session.post.return_value = make_mock_response(
        status_code=200,
        json_data={"ok": True},
    )

    client = TelegramClient(config=cfg, session=mock_session)
    res = client.send_message("Success test")
    assert res == {"ok": True}


# --- Exception Hierarchy Tests ---

def test_exception_hierarchy_relationships() -> None:
    """Verify inheritance structure of custom Telegram exceptions."""
    assert issubclass(TelegramConfigurationError, TelegramError)
    assert issubclass(TelegramConfigurationError, ValidationError)

    assert issubclass(TelegramDeliveryError, TelegramError)
    assert issubclass(TelegramNetworkError, TelegramDeliveryError)
    assert issubclass(TelegramAuthError, TelegramDeliveryError)
    assert issubclass(TelegramRateLimitError, TelegramDeliveryError)
    assert issubclass(TelegramServerError, TelegramDeliveryError)
    assert issubclass(TelegramAPIError, TelegramDeliveryError)


# --- Sanitization Helper Unit Tests ---

def test_sanitize_text_helper() -> None:
    """Verify _sanitize_text redacts token strings and URL paths."""
    assert _sanitize_text("") == ""
    assert _sanitize_text("clean text") == "clean text"
    assert (
        _sanitize_text("Token secret123 in message", "secret123")
        == "Token [REDACTED] in message"
    )
    assert (
        _sanitize_text("https://api.telegram.org/bot12345:XYZ/sendMessage")
        == "https://api.telegram.org/bot[REDACTED]/sendMessage"
    )


# ==============================================================================
# 6. Telegram Delivery Reliability, Retry Policy & Rate Limit Tests (Step 4)
# ==============================================================================

class RecordingSleeper:
    """Mock sleeper that records sleep durations without real time waiting."""

    def __init__(self) -> None:
        self.delays: list[float] = []

    def __call__(self, seconds: float) -> None:
        self.delays.append(seconds)


# --- 6A. Policy Configuration Tests ---

def test_retry_config_defaults() -> None:
    """Verify TelegramRetryConfig defaults and immutability."""
    cfg = TelegramRetryConfig()
    assert cfg.max_attempts == 3
    assert cfg.base_delay_seconds == 1.0
    assert cfg.max_delay_seconds == 8.0
    assert cfg.max_retry_after_seconds == 60.0

    # Frozen dataclass check
    with pytest.raises(Exception):
        cfg.max_attempts = 5  # type: ignore[misc]


def test_retry_config_single_attempt() -> None:
    """Verify max_attempts=1 is valid for single-attempt delivery."""
    cfg = TelegramRetryConfig(max_attempts=1)
    assert cfg.max_attempts == 1


@pytest.mark.parametrize("invalid_attempts", [0, -1, -10, True, False, "3", 3.5, None])
def test_retry_config_rejects_invalid_max_attempts(invalid_attempts: Any) -> None:
    """Verify non-positive, non-integer, or boolean max_attempts are rejected."""
    with pytest.raises(ValidationError, match="max_attempts must be"):
        TelegramRetryConfig(max_attempts=invalid_attempts)


@pytest.mark.parametrize("invalid_delay", [-0.1, -5.0, float("nan"), float("inf"), float("-inf"), True, False, "1.0", None])
def test_retry_config_rejects_invalid_base_delay(invalid_delay: Any) -> None:
    """Verify negative, infinite, NaN, non-numeric, or boolean base_delay_seconds are rejected."""
    with pytest.raises(ValidationError, match="base_delay_seconds"):
        TelegramRetryConfig(base_delay_seconds=invalid_delay)


@pytest.mark.parametrize("invalid_delay", [-0.1, -10.0, float("nan"), float("inf"), float("-inf"), True, False, "8.0", None])
def test_retry_config_rejects_invalid_max_delay(invalid_delay: Any) -> None:
    """Verify negative, infinite, NaN, non-numeric, or boolean max_delay_seconds are rejected."""
    with pytest.raises(ValidationError, match="max_delay_seconds"):
        TelegramRetryConfig(max_delay_seconds=invalid_delay)


def test_retry_config_rejects_max_delay_less_than_base_delay() -> None:
    """Verify max_delay_seconds cannot be less than base_delay_seconds."""
    with pytest.raises(ValidationError, match="cannot be less than base_delay_seconds"):
        TelegramRetryConfig(base_delay_seconds=10.0, max_delay_seconds=5.0)


@pytest.mark.parametrize("invalid_retry_after", [-1.0, float("nan"), float("inf"), float("-inf"), True, False, "60.0", None])
def test_retry_config_rejects_invalid_max_retry_after(invalid_retry_after: Any) -> None:
    """Verify negative, infinite, NaN, non-numeric, or boolean max_retry_after_seconds are rejected."""
    with pytest.raises(ValidationError, match="max_retry_after_seconds"):
        TelegramRetryConfig(max_retry_after_seconds=invalid_retry_after)


def test_retry_config_repr() -> None:
    """Verify TelegramRetryConfig has a readable string representation."""
    cfg = TelegramRetryConfig(max_attempts=4, base_delay_seconds=0.5, max_delay_seconds=4.0, max_retry_after_seconds=30.0)
    rep = repr(cfg)
    assert "TelegramRetryConfig" in rep
    assert "max_attempts=4" in rep
    assert "base_delay_seconds=0.5" in rep
    assert "max_delay_seconds=4.0" in rep
    assert "max_retry_after_seconds=30.0" in rep


def test_load_telegram_retry_config_defaults() -> None:
    """Verify load_telegram_retry_config loads defaults when environment is empty."""
    cfg = load_telegram_retry_config(env={})
    assert cfg.max_attempts == 3
    assert cfg.base_delay_seconds == 1.0
    assert cfg.max_delay_seconds == 8.0
    assert cfg.max_retry_after_seconds == 60.0


def test_load_telegram_retry_config_custom_values() -> None:
    """Verify load_telegram_retry_config parses valid environment overrides."""
    env = {
        "TELEGRAM_MAX_ATTEMPTS": "5",
        "TELEGRAM_BASE_DELAY_SECONDS": "0.5",
        "TELEGRAM_MAX_DELAY_SECONDS": "16.0",
        "TELEGRAM_MAX_RETRY_AFTER_SECONDS": "90.0",
    }
    cfg = load_telegram_retry_config(env=env)
    assert cfg.max_attempts == 5
    assert cfg.base_delay_seconds == 0.5
    assert cfg.max_delay_seconds == 16.0
    assert cfg.max_retry_after_seconds == 90.0


@pytest.mark.parametrize(
    ("key", "val"),
    [
        ("TELEGRAM_MAX_ATTEMPTS", "not-an-int"),
        ("TELEGRAM_BASE_DELAY_SECONDS", "not-a-float"),
        ("TELEGRAM_MAX_DELAY_SECONDS", "invalid"),
        ("TELEGRAM_MAX_RETRY_AFTER_SECONDS", "bad"),
    ],
)
def test_load_telegram_retry_config_invalid_env(key: str, val: str) -> None:
    """Verify non-numeric environment variables raise ValidationError."""
    with pytest.raises(ValidationError):
        load_telegram_retry_config(env={key: val})


def test_telegram_config_accepts_retry_config() -> None:
    """Verify TelegramConfig stores and validates retry_config."""
    retry_cfg = TelegramRetryConfig(max_attempts=5)
    cfg = TelegramConfig(enabled=False, retry_config=retry_cfg)
    assert cfg.retry_config is retry_cfg
    assert "retry_config=" in repr(cfg)


def test_telegram_config_rejects_invalid_retry_config_type() -> None:
    """Verify TelegramConfig rejects non-TelegramRetryConfig instances."""
    with pytest.raises(ValidationError, match="retry_config must be an instance of TelegramRetryConfig"):
        TelegramConfig(enabled=False, retry_config="invalid-retry-config")  # type: ignore[arg-type]


def test_load_telegram_config_includes_retry_config() -> None:
    """Verify load_telegram_config loads retry_config from environment."""
    env = {
        "TELEGRAM_ENABLED": "false",
        "TELEGRAM_MAX_ATTEMPTS": "4",
        "TELEGRAM_BASE_DELAY_SECONDS": "2.0",
    }
    cfg = load_telegram_config(env=env)
    assert cfg.retry_config is not None
    assert cfg.retry_config.max_attempts == 4
    assert cfg.retry_config.base_delay_seconds == 2.0


def test_retry_policy_init_validation() -> None:
    """Verify TelegramRetryPolicy validates parameters."""
    with pytest.raises(ValidationError, match="config must be an instance of TelegramRetryConfig"):
        TelegramRetryPolicy(config="invalid-config")  # type: ignore[arg-type]

    with pytest.raises(ValidationError, match="sleep_fn must be a callable"):
        TelegramRetryPolicy(sleep_fn="not-callable")  # type: ignore[arg-type]


def test_retry_policy_repr() -> None:
    """Verify repr(TelegramRetryPolicy) contains config representation."""
    policy = TelegramRetryPolicy()
    assert "TelegramRetryPolicy(config=" in repr(policy)


def test_telegram_client_rejects_invalid_retry_policy() -> None:
    """Verify TelegramClient rejects non-TelegramRetryPolicy instance."""
    with pytest.raises(TelegramConfigurationError, match="retry_policy must be an instance"):
        TelegramClient(retry_policy="not-a-policy")  # type: ignore[arg-type]


def test_telegram_client_rejects_invalid_retry_config() -> None:
    """Verify TelegramClient rejects non-TelegramRetryConfig instance."""
    with pytest.raises(TelegramConfigurationError, match="retry_config must be an instance"):
        TelegramClient(retry_config="not-a-config")  # type: ignore[arg-type]


# --- 6B. Failure Classification Tests ---

def test_failure_classification_retryable_errors() -> None:
    """Verify transient errors are classified as retryable."""
    policy = TelegramRetryPolicy()

    assert policy.is_retryable(TelegramNetworkError("Timeout")) is True
    assert policy.is_retryable(TelegramServerError("502 Bad Gateway")) is True
    assert policy.is_retryable(TelegramServerError("503 Service Unavailable")) is True
    assert policy.is_retryable(TelegramRateLimitError("429 Too Many Requests")) is True
    assert policy.is_retryable(TelegramRateLimitError("429", retry_after=10)) is True


def test_failure_classification_non_retryable_errors() -> None:
    """Verify non-transient and client errors are classified as non-retryable."""
    policy = TelegramRetryPolicy()

    assert policy.is_retryable(TelegramAuthError("401 Unauthorized")) is False
    assert policy.is_retryable(TelegramAuthError("403 Forbidden")) is False
    assert policy.is_retryable(TelegramAPIError("400 Bad Request")) is False
    assert policy.is_retryable(TelegramAPIError("Malformed response")) is False
    assert policy.is_retryable(TelegramConfigurationError("Invalid config")) is False
    assert policy.is_retryable(ValidationError("Invalid text")) is False
    assert policy.is_retryable(ValueError("Unexpected value")) is False
    assert policy.is_retryable(RuntimeError("Bug in application")) is False


def test_failure_classification_excessive_retry_after_refused() -> None:
    """Verify HTTP 429 with retry_after exceeding max_retry_after_seconds is NOT retryable."""
    policy = TelegramRetryPolicy(config=TelegramRetryConfig(max_retry_after_seconds=60.0))

    # 60s is allowed
    assert policy.is_retryable(TelegramRateLimitError("429", retry_after=60)) is True
    # 61s exceeds limit -> refuse retry immediately
    assert policy.is_retryable(TelegramRateLimitError("429", retry_after=61)) is False
    assert policy.is_retryable(TelegramRateLimitError("429", retry_after=120)) is False


def test_failure_classification_malformed_retry_after_falls_back_to_retryable() -> None:
    """Verify HTTP 429 with malformed retry_after metadata remains retryable via backoff."""
    policy = TelegramRetryPolicy()

    # None, negative, or non-finite retry_after should be retryable via backoff fallback
    assert policy.is_retryable(TelegramRateLimitError("429", retry_after=None)) is True
    err_neg = TelegramRateLimitError("429")
    err_neg.retry_after = -5  # type: ignore[assignment]
    assert policy.is_retryable(err_neg) is True

    err_inf = TelegramRateLimitError("429")
    err_inf.retry_after = float("inf")  # type: ignore[assignment]
    assert policy.is_retryable(err_inf) is True


# --- 6C. Exponential Backoff Formula & Delay Math Tests ---

def test_exponential_backoff_sequence() -> None:
    """Verify standard exponential backoff delay sequence and capping."""
    policy = TelegramRetryPolicy(
        config=TelegramRetryConfig(
            base_delay_seconds=1.0,
            max_delay_seconds=8.0,
        )
    )

    # 1.0 * 2^0 = 1.0
    assert policy.calculate_delay(0) == 1.0
    # 1.0 * 2^1 = 2.0
    assert policy.calculate_delay(1) == 2.0
    # 1.0 * 2^2 = 4.0
    assert policy.calculate_delay(2) == 4.0
    # 1.0 * 2^3 = 8.0 (at cap)
    assert policy.calculate_delay(3) == 8.0
    # 1.0 * 2^4 = 16.0 -> capped at 8.0
    assert policy.calculate_delay(4) == 8.0
    assert policy.calculate_delay(10) == 8.0


def test_exponential_backoff_custom_bounds() -> None:
    """Verify exponential backoff with custom base and max delay."""
    policy = TelegramRetryPolicy(
        config=TelegramRetryConfig(
            base_delay_seconds=0.5,
            max_delay_seconds=3.0,
        )
    )

    assert policy.calculate_delay(0) == 0.5
    assert policy.calculate_delay(1) == 1.0
    assert policy.calculate_delay(2) == 2.0
    assert policy.calculate_delay(3) == 3.0  # capped at 3.0
    assert policy.calculate_delay(5) == 3.0


def test_exponential_backoff_avoids_overflow() -> None:
    """Verify very large retry_index does not raise OverflowError."""
    policy = TelegramRetryPolicy()
    delay = policy.calculate_delay(1000)
    assert delay == policy.config.max_delay_seconds


def test_exponential_backoff_negative_index_safe() -> None:
    """Verify negative retry_index is safely clamped to 0."""
    policy = TelegramRetryPolicy()
    assert policy.calculate_delay(-1) == policy.config.base_delay_seconds


# --- 6D. Telegram HTTP 429 Rate Limiting Tests ---

def test_rate_limit_valid_retry_after_used_as_delay() -> None:
    """Verify valid retry_after is preferred over standard exponential delay."""
    policy = TelegramRetryPolicy()
    err = TelegramRateLimitError("Too Many Requests", retry_after=5)

    # Normal exponential delay would be 1.0s, but retry_after=5 should be used
    delay = policy.calculate_delay(0, exc=err)
    assert delay == 5.0


def test_rate_limit_retry_after_larger_than_backoff_respected() -> None:
    """Verify retry_after within limit is respected even if much larger than backoff."""
    policy = TelegramRetryPolicy(config=TelegramRetryConfig(max_retry_after_seconds=60.0))
    err = TelegramRateLimitError("Too Many Requests", retry_after=45)

    delay = policy.calculate_delay(0, exc=err)
    assert delay == 45.0


def test_rate_limit_missing_retry_after_uses_backoff() -> None:
    """Verify HTTP 429 without retry_after falls back to exponential backoff."""
    policy = TelegramRetryPolicy()
    err = TelegramRateLimitError("Too Many Requests", retry_after=None)

    assert policy.calculate_delay(0, exc=err) == 1.0
    assert policy.calculate_delay(1, exc=err) == 2.0


def test_rate_limit_negative_or_nan_retry_after_falls_back_safely() -> None:
    """Verify malformed retry_after does not produce invalid or negative delays."""
    policy = TelegramRetryPolicy()

    err_neg = TelegramRateLimitError("429")
    err_neg.retry_after = -10  # type: ignore[assignment]
    assert policy.calculate_delay(0, exc=err_neg) == 1.0

    err_nan = TelegramRateLimitError("429")
    err_nan.retry_after = float("nan")  # type: ignore[assignment]
    assert policy.calculate_delay(0, exc=err_nan) == 1.0


# --- 6E. TelegramRetryPolicy.execute Unit Tests ---

def test_retry_policy_execute_success_first_attempt() -> None:
    """Verify execute succeeds on first attempt without sleeping."""
    sleeper = RecordingSleeper()
    policy = TelegramRetryPolicy(sleep_fn=sleeper)

    calls = 0

    def op() -> str:
        nonlocal calls
        calls += 1
        return "SUCCESS"

    result = policy.execute(op)
    assert result == "SUCCESS"
    assert calls == 1
    assert sleeper.delays == []


def test_retry_policy_execute_success_after_retry() -> None:
    """Verify execute retries transient failure and succeeds."""
    sleeper = RecordingSleeper()
    policy = TelegramRetryPolicy(sleep_fn=sleeper)

    calls = 0

    def op() -> str:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise TelegramNetworkError("Temporary timeout")
        return "SUCCESS"

    result = policy.execute(op)
    assert result == "SUCCESS"
    assert calls == 2
    assert sleeper.delays == [1.0]


def test_retry_policy_execute_non_retryable_raises_immediately() -> None:
    """Verify execute raises non-retryable errors immediately without sleeping."""
    sleeper = RecordingSleeper()
    policy = TelegramRetryPolicy(sleep_fn=sleeper)

    calls = 0

    def op() -> None:
        nonlocal calls
        calls += 1
        raise TelegramAuthError("401 Unauthorized")

    with pytest.raises(TelegramAuthError, match="401 Unauthorized"):
        policy.execute(op)

    assert calls == 1
    assert sleeper.delays == []


def test_retry_policy_execute_excessive_retry_after_raises_immediately() -> None:
    """Verify execute raises TelegramRateLimitError immediately when retry_after exceeds limit."""
    sleeper = RecordingSleeper()
    policy = TelegramRetryPolicy(
        config=TelegramRetryConfig(max_retry_after_seconds=30.0),
        sleep_fn=sleeper,
    )

    calls = 0

    def op() -> None:
        nonlocal calls
        calls += 1
        raise TelegramRateLimitError("Rate limit exceeded", retry_after=120)

    with pytest.raises(TelegramRateLimitError, match="Rate limit exceeded"):
        policy.execute(op)

    assert calls == 1
    assert sleeper.delays == []


def test_retry_policy_execute_exhausted_attempts_raises_last_error() -> None:
    """Verify execute raises original error after exhausting max_attempts."""
    sleeper = RecordingSleeper()
    policy = TelegramRetryPolicy(
        config=TelegramRetryConfig(max_attempts=3, base_delay_seconds=1.0),
        sleep_fn=sleeper,
    )

    calls = 0

    def op() -> None:
        nonlocal calls
        calls += 1
        raise TelegramServerError(f"500 Server Error #{calls}")

    with pytest.raises(TelegramServerError, match="500 Server Error #3"):
        policy.execute(op)

    assert calls == 3
    # Sleeps between attempts 1->2 and 2->3, never after attempt 3
    assert sleeper.delays == [1.0, 2.0]


# --- 6F. TelegramClient Delivery Integration Tests with Retry Policy ---

def test_client_send_message_success_first_attempt() -> None:
    """Verify TelegramClient makes exactly 1 request and 0 sleeps on clean success."""
    cfg = TelegramConfig(enabled=True, bot_token="token", chat_id="123")
    mock_session = MagicMock(spec=requests.Session)
    mock_session.post.return_value = make_mock_response(status_code=200, json_data={"ok": True})
    sleeper = RecordingSleeper()

    client = TelegramClient(config=cfg, session=mock_session, sleep_fn=sleeper)
    res = client.send_message("Test message")

    assert res == {"ok": True}
    assert mock_session.post.call_count == 1
    assert sleeper.delays == []


def test_client_send_message_network_retry_then_success() -> None:
    """Verify TelegramClient retries on network error and returns success."""
    cfg = TelegramConfig(enabled=True, bot_token="token", chat_id="123")
    mock_session = MagicMock(spec=requests.Session)
    mock_session.post.side_effect = [
        requests.exceptions.Timeout("HTTPSConnectionPool: Read timed out"),
        make_mock_response(status_code=200, json_data={"ok": True, "result": {"message_id": 99}}),
    ]
    sleeper = RecordingSleeper()

    client = TelegramClient(config=cfg, session=mock_session, sleep_fn=sleeper)
    res = client.send_message("Retried message")

    assert res == {"ok": True, "result": {"message_id": 99}}
    assert mock_session.post.call_count == 2
    assert sleeper.delays == [1.0]

    # Verify identical request payload was sent on both calls
    call1_payload = mock_session.post.call_args_list[0][1]["json"]
    call2_payload = mock_session.post.call_args_list[1][1]["json"]
    assert call1_payload == call2_payload == {"chat_id": "123", "text": "Retried message"}


def test_client_send_message_server_error_retry_then_success() -> None:
    """Verify TelegramClient retries on HTTP 502/503 and returns success."""
    cfg = TelegramConfig(enabled=True, bot_token="token", chat_id="123")
    mock_session = MagicMock(spec=requests.Session)
    mock_session.post.side_effect = [
        make_mock_response(status_code=502, text="Bad Gateway"),
        make_mock_response(status_code=200, json_data={"ok": True}),
    ]
    sleeper = RecordingSleeper()

    client = TelegramClient(config=cfg, session=mock_session, sleep_fn=sleeper)
    res = client.send_message("502 retry message")

    assert res == {"ok": True}
    assert mock_session.post.call_count == 2
    assert sleeper.delays == [1.0]


def test_client_send_message_rate_limit_with_retry_after() -> None:
    """Verify TelegramClient respects valid HTTP 429 retry_after duration."""
    cfg = TelegramConfig(enabled=True, bot_token="token", chat_id="123")
    mock_session = MagicMock(spec=requests.Session)
    mock_session.post.side_effect = [
        make_mock_response(
            status_code=429,
            json_data={
                "ok": False,
                "error_code": 429,
                "description": "Too Many Requests",
                "parameters": {"retry_after": 7},
            },
        ),
        make_mock_response(status_code=200, json_data={"ok": True}),
    ]
    sleeper = RecordingSleeper()

    client = TelegramClient(config=cfg, session=mock_session, sleep_fn=sleeper)
    res = client.send_message("Rate limited message")

    assert res == {"ok": True}
    assert mock_session.post.call_count == 2
    assert sleeper.delays == [7.0]


def test_client_send_message_rate_limit_exceeding_max_wait_refused() -> None:
    """Verify TelegramClient refuses retry when HTTP 429 retry_after exceeds configured ceiling."""
    retry_cfg = TelegramRetryConfig(max_retry_after_seconds=30.0)
    cfg = TelegramConfig(enabled=True, bot_token="token", chat_id="123", retry_config=retry_cfg)
    mock_session = MagicMock(spec=requests.Session)
    mock_session.post.return_value = make_mock_response(
        status_code=429,
        json_data={
            "ok": False,
            "error_code": 429,
            "description": "Too Many Requests",
            "parameters": {"retry_after": 120},
        },
    )
    sleeper = RecordingSleeper()

    client = TelegramClient(config=cfg, session=mock_session, sleep_fn=sleeper)

    with pytest.raises(TelegramRateLimitError) as exc_info:
        client.send_message("Rate limited message")

    assert exc_info.value.retry_after == 120
    # Exactly 1 request made, never retried early, 0 sleeps
    assert mock_session.post.call_count == 1
    assert sleeper.delays == []


def test_client_send_message_non_retryable_http_400_not_retried() -> None:
    """Verify HTTP 400 Bad Request is not retried."""
    cfg = TelegramConfig(enabled=True, bot_token="token", chat_id="123")
    mock_session = MagicMock(spec=requests.Session)
    mock_session.post.return_value = make_mock_response(
        status_code=400,
        json_data={"ok": False, "error_code": 400, "description": "Bad Request: chat not found"},
    )
    sleeper = RecordingSleeper()

    client = TelegramClient(config=cfg, session=mock_session, sleep_fn=sleeper)

    with pytest.raises(TelegramAPIError, match="Bad Request"):
        client.send_message("Bad message")

    assert mock_session.post.call_count == 1
    assert sleeper.delays == []


def test_client_send_message_non_retryable_http_401_auth_error_not_retried() -> None:
    """Verify HTTP 401 Unauthorized is not retried."""
    cfg = TelegramConfig(enabled=True, bot_token="token", chat_id="123")
    mock_session = MagicMock(spec=requests.Session)
    mock_session.post.return_value = make_mock_response(
        status_code=401,
        json_data={"ok": False, "error_code": 401, "description": "Unauthorized"},
    )
    sleeper = RecordingSleeper()

    client = TelegramClient(config=cfg, session=mock_session, sleep_fn=sleeper)

    with pytest.raises(TelegramAuthError, match="authentication failure"):
        client.send_message("Auth message")

    assert mock_session.post.call_count == 1
    assert sleeper.delays == []


def test_client_send_message_non_retryable_http_403_forbidden_not_retried() -> None:
    """Verify HTTP 403 Forbidden is not retried."""
    cfg = TelegramConfig(enabled=True, bot_token="token", chat_id="123")
    mock_session = MagicMock(spec=requests.Session)
    mock_session.post.return_value = make_mock_response(
        status_code=403,
        json_data={"ok": False, "error_code": 403, "description": "Forbidden: bot was blocked by the user"},
    )
    sleeper = RecordingSleeper()

    client = TelegramClient(config=cfg, session=mock_session, sleep_fn=sleeper)

    with pytest.raises(TelegramAuthError, match="authentication failure"):
        client.send_message("Forbidden message")

    assert mock_session.post.call_count == 1
    assert sleeper.delays == []


def test_client_send_message_exhausts_retries_on_continuous_500() -> None:
    """Verify client exhausts retries on repeated 500 errors and raises TelegramServerError."""
    cfg = TelegramConfig(enabled=True, bot_token="token", chat_id="123")
    mock_session = MagicMock(spec=requests.Session)
    mock_session.post.return_value = make_mock_response(
        status_code=500,
        json_data={"ok": False, "error_code": 500, "description": "Internal Server Error"},
    )
    sleeper = RecordingSleeper()

    client = TelegramClient(config=cfg, session=mock_session, sleep_fn=sleeper)

    with pytest.raises(TelegramServerError, match="Internal Server Error"):
        client.send_message("Crash message")

    # 3 total attempts
    assert mock_session.post.call_count == 3
    # Sleeps: 1.0s, 2.0s
    assert sleeper.delays == [1.0, 2.0]


def test_client_send_alert_preserves_alert_id_across_retries() -> None:
    """Verify send_alert passes alert_id through retry policy and formats message consistently."""
    cfg = TelegramConfig(enabled=True, bot_token="token", chat_id="123")
    mock_session = MagicMock(spec=requests.Session)
    mock_session.post.side_effect = [
        requests.exceptions.ConnectionError("Connection reset"),
        make_mock_response(status_code=200, json_data={"ok": True}),
    ]
    sleeper = RecordingSleeper()

    client = TelegramClient(config=cfg, session=mock_session, sleep_fn=sleeper)
    alert = make_test_alert(symbol="ETHUSDT", signal=SIGNAL_BUY)

    result = client.send_alert(alert)
    assert result == {"ok": True}
    assert mock_session.post.call_count == 2
    assert sleeper.delays == [1.0]

    # Verify formatted text on both attempts is identical and contains alert ID
    payload_1 = mock_session.post.call_args_list[0][1]["json"]["text"]
    payload_2 = mock_session.post.call_args_list[1][1]["json"]["text"]
    assert payload_1 == payload_2
    assert alert.alert_id in payload_1


def test_client_disabled_state_with_retry_policy_makes_zero_requests() -> None:
    """Verify disabled client with retry policy makes 0 requests and 0 sleeps."""
    cfg = TelegramConfig(enabled=False)
    mock_session = MagicMock(spec=requests.Session)
    sleeper = RecordingSleeper()

    client = TelegramClient(config=cfg, session=mock_session, sleep_fn=sleeper)
    result = client.send_message("Ignored message")

    assert result is None
    assert mock_session.post.call_count == 0
    assert sleeper.delays == []


# --- 6G. Observability & Safe Logging Tests ---

def test_retry_logging_safe_metadata_and_token_redaction(caplog: pytest.LogCaptureFixture) -> None:
    """Verify retry logging includes safe metadata and never reveals the secret bot token."""
    secret_token = "secret-bot-token-for-logging-check-9988"
    cfg = TelegramConfig(
        enabled=True,
        bot_token=secret_token,
        chat_id="12345",
    )
    mock_session = MagicMock(spec=requests.Session)
    mock_session.post.side_effect = [
        requests.exceptions.Timeout(f"Timeout at https://api.telegram.org/bot{secret_token}/sendMessage"),
        make_mock_response(status_code=200, json_data={"ok": True}),
    ]
    sleeper = RecordingSleeper()

    client = TelegramClient(config=cfg, session=mock_session, sleep_fn=sleeper)

    with caplog.at_level("INFO"):
        res = client.send_message("Test logging")

    assert res == {"ok": True}
    assert mock_session.post.call_count == 2

    # Check logged records
    log_text = caplog.text
    assert secret_token not in log_text
    assert "Telegram delivery attempt 1/3 failed with TelegramNetworkError" in log_text
    assert "Retrying in 1.00s" in log_text


def test_retry_logging_on_exhaustion_does_not_leak_tokens(caplog: pytest.LogCaptureFixture) -> None:
    """Verify final failure log masks secrets."""
    secret_token = "ultra-secret-token-fail-7777"
    cfg = TelegramConfig(
        enabled=True,
        bot_token=secret_token,
        chat_id="12345",
    )
    mock_session = MagicMock(spec=requests.Session)
    mock_session.post.side_effect = requests.exceptions.ConnectionError(
        f"Failed to connect to https://api.telegram.org/bot{secret_token}/sendMessage"
    )
    sleeper = RecordingSleeper()

    client = TelegramClient(config=cfg, session=mock_session, sleep_fn=sleeper)

    with caplog.at_level("WARNING"):
        with pytest.raises(TelegramNetworkError):
            client.send_message("Fail logging")

    log_text = caplog.text
    assert secret_token not in log_text
    assert "Telegram delivery attempts exhausted (3/3)" in log_text
    assert "[REDACTED]" in log_text


# ==============================================================================
# Tests for get_updates & get_webhook_info (Milestone 16B)
# ==============================================================================

def test_get_updates_validation_bounds() -> None:
    """Verify get_updates validates offset, limit, and timeout."""
    cfg = TelegramConfig(enabled=True, bot_token="token123", chat_id="123")
    client = TelegramClient(config=cfg, session=MagicMock(spec=requests.Session))

    with pytest.raises(ValidationError, match="offset"):
        client.get_updates(offset=-1)

    with pytest.raises(ValidationError, match="offset"):
        client.get_updates(offset=True)  # type: ignore[arg-type]

    with pytest.raises(ValidationError, match="limit"):
        client.get_updates(limit=0)

    with pytest.raises(ValidationError, match="limit"):
        client.get_updates(limit=101)

    with pytest.raises(ValidationError, match="timeout_seconds"):
        client.get_updates(timeout_seconds=-1)

    with pytest.raises(ValidationError, match="timeout_seconds"):
        client.get_updates(timeout_seconds=51)


def test_get_updates_disabled_returns_empty() -> None:
    """Verify get_updates returns empty list when Telegram is disabled."""
    cfg = TelegramConfig(enabled=False)
    client = TelegramClient(config=cfg, session=MagicMock(spec=requests.Session))
    res = client.get_updates()
    assert res == []


def test_get_updates_missing_token_raises_configuration_error() -> None:
    """Verify get_updates raises TelegramConfigurationError when token is missing."""
    cfg = TelegramConfig(enabled=False)
    object.__setattr__(cfg, "enabled", True)
    object.__setattr__(cfg, "bot_token", None)
    client = TelegramClient(config=cfg, session=MagicMock(spec=requests.Session))
    with pytest.raises(TelegramConfigurationError, match="TELEGRAM_BOT_TOKEN is required"):
        client.get_updates()


def test_get_updates_success_payload() -> None:
    """Verify get_updates issues correct POST request and returns updates list."""
    cfg = TelegramConfig(enabled=True, bot_token="my-token", chat_id="123")
    mock_session = MagicMock(spec=requests.Session)
    mock_resp = MagicMock(spec=requests.Response)
    mock_resp.status_code = 200
    mock_resp.is_redirect = False
    mock_resp.json.return_value = {
        "ok": True,
        "result": [
            {"update_id": 1, "message": {"text": "/status"}},
            {"update_id": 2, "message": {"text": "/help"}},
        ],
    }
    mock_session.post.return_value = mock_resp

    client = TelegramClient(config=cfg, session=mock_session)
    updates = client.get_updates(offset=1, limit=50, timeout_seconds=20)
    assert len(updates) == 2
    assert updates[0]["update_id"] == 1

    call_args = mock_session.post.call_args
    assert call_args[0][0] == "https://api.telegram.org/botmy-token/getUpdates"
    payload = call_args[1]["json"]
    assert payload["offset"] == 1
    assert payload["limit"] == 50
    assert payload["timeout"] == 20
    assert call_args[1]["allow_redirects"] is False


def test_get_webhook_info_success() -> None:
    """Verify get_webhook_info queries endpoint and returns dictionary."""
    cfg = TelegramConfig(enabled=True, bot_token="my-token", chat_id="123")
    mock_session = MagicMock(spec=requests.Session)
    mock_resp = MagicMock(spec=requests.Response)
    mock_resp.status_code = 200
    mock_resp.is_redirect = False
    mock_resp.json.return_value = {
        "ok": True,
        "result": {"url": "https://example.com/tg", "pending_update_count": 0},
    }
    mock_session.get.return_value = mock_resp

    client = TelegramClient(config=cfg, session=mock_session)
    info = client.get_webhook_info()
    assert info == {"url": "https://example.com/tg", "pending_update_count": 0}
