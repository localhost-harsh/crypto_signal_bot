"""Tests for centralized structured logging and secret redaction.

Verifies:
- Console formatter structure and timestamping
- JSON log record schema (ISO-8601 timestamp, level, logger, message, context, exception)
- Secret redaction across messages, arguments, extra context, exceptions, and URLs
- Idempotent handler configuration without handler duplication
- Validation errors on invalid log levels or formats
- Preservation of pytest caplog capture handlers
- Zero import-time logging side effects
"""

from __future__ import annotations

import io
import json
import logging
import os
import sys
from datetime import datetime
from typing import Any

import pytest

from src.config import AppConfig
from src.logging_config import (
    APP_LOG_HANDLER_NAME,
    ConsoleFormatter,
    JsonFormatter,
    RedactingFilter,
    configure_logging,
    reset_logging,
    sanitize_log_text,
)


@pytest.fixture(autouse=True)
def clean_logging_state():
    """Ensure logging state is clean before and after each test."""
    reset_logging()
    yield
    reset_logging()


def test_sanitize_log_text_redacts_tokens_and_urls():
    """Verify that sanitize_log_text redacts Telegram bot tokens and API URLs."""
    token = "123456789:ABCdefGHIjklMNOpqrsTUVwxyz_123456"
    url = f"https://api.telegram.org/bot{token}/sendMessage"

    # URL sanitization
    sanitized_url = sanitize_log_text(url)
    assert token not in sanitized_url
    assert "/bot[REDACTED]/" in sanitized_url

    # Message containing explicit token
    msg = f"Connecting to Telegram with token {token} now"
    sanitized_msg = sanitize_log_text(msg, token=token)
    assert token not in sanitized_msg
    assert "Connecting to Telegram with token [REDACTED] now" in sanitized_msg

    # Message matching regex pattern even without explicit token argument
    pattern_msg = "Discovered token 987654321:abcdefghijklmnopqrstuvwxyz_12345678 in log"
    sanitized_pattern = sanitize_log_text(pattern_msg)
    assert "987654321:" not in sanitized_pattern
    assert "[REDACTED]" in sanitized_pattern


def test_console_formatter_output_and_redaction():
    """Verify ConsoleFormatter produces readable output and redacts sensitive tokens."""
    token = "123456789:ABCdefGHIjklMNOpqrsTUVwxyz_123456"
    formatter = ConsoleFormatter(token=token)

    record = logging.LogRecord(
        name="test_logger",
        level=logging.INFO,
        pathname=__file__,
        lineno=10,
        msg="Bot initialized with %s",
        args=(token,),
        exc_info=None,
    )

    formatted = formatter.format(record)
    assert token not in formatted
    assert "[REDACTED]" in formatted
    assert "[INFO]" in formatted
    assert "test_logger:" in formatted


def test_json_formatter_schema_and_timestamp():
    """Verify JsonFormatter outputs valid JSON matching the required schema."""
    formatter = JsonFormatter()
    record = logging.LogRecord(
        name="crypto_signal_bot.scanner",
        level=logging.WARNING,
        pathname=__file__,
        lineno=42,
        msg="Market alert triggered for symbol %s",
        args=("BTCUSDT",),
        exc_info=None,
    )

    output = formatter.format(record)
    data = json.loads(output)

    assert data["level"] == "WARNING"
    assert data["logger"] == "crypto_signal_bot.scanner"
    assert data["message"] == "Market alert triggered for symbol BTCUSDT"
    assert "timestamp" in data

    # Verify timestamp parses as valid ISO-8601
    parsed_dt = datetime.fromisoformat(data["timestamp"])
    assert parsed_dt.tzinfo is not None  # Must be timezone-aware (UTC)


def test_json_formatter_context_and_exception_handling():
    """Verify JsonFormatter captures safe contextual fields and formatted exceptions."""
    formatter = JsonFormatter()
    token = "123456789:ABCdefGHIjklMNOpqrsTUVwxyz_123456"

    try:
        raise RuntimeError(f"Connection failed to endpoint with token {token}")
    except RuntimeError:
        exc_info = sys.exc_info()

    record = logging.LogRecord(
        name="crypto_signal_bot.network",
        level=logging.ERROR,
        pathname=__file__,
        lineno=55,
        msg="Network dispatch error",
        args=(),
        exc_info=exc_info,
    )
    # Attach extra context fields
    record.symbol = "ETHUSDT"
    record.attempt = 3
    record.secret_note = f"Token used: {token}"

    output = formatter.format(record)
    data = json.loads(output)

    assert data["level"] == "ERROR"
    assert data["message"] == "Network dispatch error"
    assert "context" in data
    assert data["context"]["symbol"] == "ETHUSDT"
    assert data["context"]["attempt"] == 3
    assert token not in data["context"]["secret_note"]
    assert "[REDACTED]" in data["context"]["secret_note"]

    # Verify exception is captured and redacted
    assert "exception" in data
    assert token not in data["exception"]
    assert "[REDACTED]" in data["exception"]
    assert "RuntimeError" in data["exception"]


def test_redacting_filter_sanitizes_args_and_dict():
    """Verify RedactingFilter cleans record message and formatting arguments in-place."""
    token = "123456789:ABCdefGHIjklMNOpqrsTUVwxyz_123456"
    filt = RedactingFilter(token=token)

    # Tuple args
    rec1 = logging.LogRecord(
        name="test",
        level=logging.INFO,
        pathname=__file__,
        lineno=1,
        msg="Endpoint: %s, token: %s",
        args=("https://api.binance.com", token),
        exc_info=None,
    )
    assert filt.filter(rec1) is True
    assert token not in rec1.args[1]
    assert rec1.args[1] == "[REDACTED]"

    # Dict args (standard logging passes mapping as a single-element tuple)
    rec2 = logging.LogRecord(
        name="test",
        level=logging.INFO,
        pathname=__file__,
        lineno=2,
        msg="Auth details: %(token)s",
        args=({"token": token},),
        exc_info=None,
    )
    assert filt.filter(rec2) is True
    assert token not in rec2.args["token"]
    assert rec2.args["token"] == "[REDACTED]"


def test_configure_logging_console_output():
    """Verify configure_logging properly outputs console formatted records to target stream."""
    stream = io.StringIO()
    config = AppConfig(log_level="INFO", log_format="console")

    handler = configure_logging(config=config, stream=stream)
    assert handler is not None

    test_logger = logging.getLogger("test.console.output")
    test_logger.info("Hello console logging")

    output = stream.getvalue()
    assert "[INFO]" in output
    assert "test.console.output:" in output
    assert "Hello console logging" in output


def test_configure_logging_json_output():
    """Verify configure_logging properly outputs JSON formatted records to target stream."""
    stream = io.StringIO()
    config = AppConfig(log_level="DEBUG", log_format="json")

    handler = configure_logging(config=config, stream=stream)
    assert handler is not None

    test_logger = logging.getLogger("test.json.output")
    test_logger.debug("Structured event message")

    output = stream.getvalue().strip()
    data = json.loads(output)
    assert data["level"] == "DEBUG"
    assert data["logger"] == "test.json.output"
    assert data["message"] == "Structured event message"


def test_configure_logging_idempotent_no_duplicate_handlers():
    """Calling configure_logging multiple times replaces the handler rather than creating duplicates."""
    stream1 = io.StringIO()
    stream2 = io.StringIO()

    cfg1 = AppConfig(log_level="INFO", log_format="console")
    cfg2 = AppConfig(log_level="WARNING", log_format="json")

    configure_logging(config=cfg1, stream=stream1)
    root = logging.getLogger()
    app_handlers_1 = [h for h in root.handlers if getattr(h, "_crypto_signal_bot_handler", False)]
    assert len(app_handlers_1) == 1

    # Second call should replace the handler
    configure_logging(config=cfg2, stream=stream2)
    app_handlers_2 = [h for h in root.handlers if getattr(h, "_crypto_signal_bot_handler", False)]
    assert len(app_handlers_2) == 1
    assert app_handlers_2[0].level == logging.WARNING

    # Emit message: should only appear in stream2, not stream1
    test_logger = logging.getLogger("test.idempotency")
    test_logger.warning("Warning message")

    assert "Warning message" not in stream1.getvalue()
    assert "Warning message" in stream2.getvalue()


def test_configure_logging_invalid_config_raises_error():
    """Invalid log level or log format raises ValueError."""
    with pytest.raises(ValueError, match="Invalid LOG_LEVEL"):
        configure_logging({"log_level": "INVALID_LEVEL", "log_format": "console"})

    with pytest.raises(ValueError, match="Invalid LOG_FORMAT"):
        configure_logging({"log_level": "INFO", "log_format": "xml"})

    with pytest.raises(ValueError, match="Unsupported config type"):
        configure_logging(config=12345)  # type: ignore[arg-type]


def test_configure_logging_preserves_pytest_caplog(caplog):
    """configure_logging leaves existing non-application handlers (e.g. pytest caplog) intact."""
    stream = io.StringIO()
    cfg = AppConfig(log_level="INFO", log_format="console")

    with caplog.at_level(logging.INFO):
        configure_logging(config=cfg, stream=stream)

        logger = logging.getLogger("test.caplog.preservation")
        logger.info("Message for both caplog and stream")

        # Must appear in the custom stream
        assert "Message for both caplog and stream" in stream.getvalue()

        # Must ALSO be captured by pytest's caplog
        assert "Message for both caplog and stream" in caplog.text


def test_token_redacted_when_token_in_environment(monkeypatch):
    """When TELEGRAM_BOT_TOKEN is set in the environment, emitted logs automatically redact it."""
    fake_token = "111222333:XYZabc1234567890abcdefghijklmnopqr"
    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", fake_token)

    stream = io.StringIO()
    cfg = AppConfig(log_level="INFO", log_format="json")
    configure_logging(config=cfg, stream=stream)

    logger = logging.getLogger("test.env.redaction")
    logger.info(f"Connecting to bot with token {fake_token}")

    data = json.loads(stream.getvalue().strip())
    assert fake_token not in data["message"]
    assert "[REDACTED]" in data["message"]


def test_zero_import_time_side_effects():
    """Importing logging_config or scanner_runner must not attach handlers to root logger."""
    import subprocess

    cmd = [
        sys.executable,
        "-c",
        "import src.logging_config, src.scanner_runner; import logging; "
        "app_handlers = [h for h in logging.getLogger().handlers if getattr(h, '_crypto_signal_bot_handler', False)]; "
        "assert len(app_handlers) == 0",
    ]
    res = subprocess.run(cmd, capture_output=True, text=True)
    assert res.returncode == 0, f"Import had side effects: {res.stderr}"


def test_configure_logging_with_default_none_config():
    """Calling configure_logging() without arguments uses AppConfig defaults cleanly."""
    stream = io.StringIO()
    handler = configure_logging(config=None, stream=stream)
    assert handler is not None

    root = logging.getLogger()
    app_handlers = [h for h in root.handlers if getattr(h, "_crypto_signal_bot_handler", False)]
    assert len(app_handlers) == 1
    assert app_handlers[0].level == logging.INFO


def test_url_token_redacted_in_live_logging():
    """Verify that a full Telegram URL logged through a standard logger is redacted."""
    stream = io.StringIO()
    cfg = AppConfig(log_level="INFO", log_format="console")
    configure_logging(config=cfg, stream=stream)

    token = "123456789:ABCdefGHIjklMNOpqrsTUVwxyz_123456"
    logger = logging.getLogger("test.url.redaction")
    logger.info(f"POST https://api.telegram.org/bot{token}/sendMessage succeeded")

    output = stream.getvalue()
    assert token not in output
    assert "https://api.telegram.org/bot[REDACTED]/sendMessage" in output


def test_json_formatter_context_various_data_types():
    """Verify JsonFormatter handles numeric, boolean, None, and complex extra fields."""
    formatter = JsonFormatter()
    record = logging.LogRecord(
        name="test.types",
        level=logging.INFO,
        pathname=__file__,
        lineno=10,
        msg="Status update",
        args=(),
        exc_info=None,
    )
    record.int_val = 100
    record.float_val = 3.14
    record.bool_val = True
    record.none_val = None
    record.list_val = ["a", "b"]

    output = formatter.format(record)
    data = json.loads(output)

    assert data["context"]["int_val"] == 100
    assert data["context"]["float_val"] == 3.14
    assert data["context"]["bool_val"] is True
    assert data["context"]["none_val"] is None
    assert data["context"]["list_val"] == "['a', 'b']"
