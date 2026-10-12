"""Centralized structured logging and secret redaction module.

Provides production-ready console and JSON logging formatters, secret-redacting
log filters, and an idempotent configure_logging() entry point that honors
AppConfig log level and log format settings.
"""

from __future__ import annotations

import json
import logging
import os
import re
import sys
from collections.abc import Mapping
from datetime import datetime, timezone
from typing import Any, TextIO

from src.config import VALID_LOG_FORMATS, VALID_LOG_LEVELS, AppConfig
from src.telegram_notifier import _sanitize_text

# Name tag assigned to application-managed StreamHandlers
APP_LOG_HANDLER_NAME: str = "crypto_signal_bot_handler"

# Standard Telegram bot token pattern: 8 to 12 digits followed by colon and 30 to 50 characters
TELEGRAM_BOT_TOKEN_PATTERN: re.Pattern[str] = re.compile(
    r"\b\d{8,12}:[A-Za-z0-9_-]{30,50}\b"
)


def sanitize_log_text(text: str, token: str | None = None) -> str:
    """Sanitize log text by redacting Telegram bot tokens and token-bearing URL paths.

    Adapts and reuses the sanitization logic from src.telegram_notifier._sanitize_text,
    and additionally redacts any active TELEGRAM_BOT_TOKEN environment variable as well
    as regex-matching Telegram bot token signatures.

    Args:
        text: Input string to sanitize.
        token: Optional specific bot token to redact.

    Returns:
        Sanitized string with sensitive tokens replaced by '[REDACTED]'.
    """
    if not text:
        return ""

    # 1. Base sanitization via src.telegram_notifier._sanitize_text (handles /bot<token>/ and explicit token)
    sanitized = _sanitize_text(text, token=token)

    # 2. Check environment variable TELEGRAM_BOT_TOKEN
    env_token = os.getenv("TELEGRAM_BOT_TOKEN")
    if env_token and env_token.strip():
        sanitized = sanitized.replace(env_token.strip(), "[REDACTED]")

    # 3. Regex token signature redaction
    sanitized = TELEGRAM_BOT_TOKEN_PATTERN.sub("[REDACTED]", sanitized)

    return sanitized


class RedactingFilter(logging.Filter):
    """Logging filter that sanitizes record messages and arguments to prevent secret leakage."""

    def __init__(self, token: str | None = None) -> None:
        super().__init__()
        self.token = token

    def filter(self, record: logging.LogRecord) -> bool:
        """Sanitize record message and formatting arguments in-place."""
        if isinstance(record.msg, str):
            record.msg = sanitize_log_text(record.msg, token=self.token)

        if record.args:
            if isinstance(record.args, Mapping):
                record.args = {
                    k: sanitize_log_text(str(v), token=self.token)
                    if isinstance(v, (str, bytes))
                    else v
                    for k, v in record.args.items()
                }
            elif isinstance(record.args, (list, tuple)):
                sanitized_args = []
                for a in record.args:
                    if isinstance(a, Mapping):
                        sanitized_args.append({
                            k: sanitize_log_text(str(v), token=self.token)
                            if isinstance(v, (str, bytes))
                            else v
                            for k, v in a.items()
                        })
                    elif isinstance(a, (str, bytes)):
                        sanitized_args.append(sanitize_log_text(str(a), token=self.token))
                    else:
                        sanitized_args.append(a)
                record.args = tuple(sanitized_args)

        return True


class ConsoleFormatter(logging.Formatter):
    """Human-readable console log formatter with credential redaction."""

    DEFAULT_FMT: str = "%(asctime)s [%(levelname)s] %(name)s: %(message)s"
    DEFAULT_DATEFMT: str = "%Y-%m-%d %H:%M:%S"

    def __init__(
        self,
        fmt: str | None = None,
        datefmt: str | None = None,
        token: str | None = None,
    ) -> None:
        super().__init__(fmt=fmt or self.DEFAULT_FMT, datefmt=datefmt or self.DEFAULT_DATEFMT)
        self.token = token

    def format(self, record: logging.LogRecord) -> str:
        s = super().format(record)
        return sanitize_log_text(s, token=self.token)

    def formatException(self, ei: Any) -> str:
        s = super().formatException(ei)
        return sanitize_log_text(s, token=self.token)


class JsonFormatter(logging.Formatter):
    """Structured JSON log formatter with ISO-8601 timestamps and credential redaction."""

    def __init__(self, token: str | None = None) -> None:
        super().__init__()
        self.token = token

    def format(self, record: logging.LogRecord) -> str:
        # ISO-8601 UTC timestamp with millisecond precision
        dt = datetime.fromtimestamp(record.created, tz=timezone.utc)
        iso_timestamp = dt.isoformat(timespec="milliseconds")

        # Format and sanitize message
        message = record.getMessage()
        message = sanitize_log_text(message, token=self.token)

        payload: dict[str, Any] = {
            "timestamp": iso_timestamp,
            "level": record.levelname,
            "logger": record.name,
            "message": message,
        }

        # Safe contextual fields from extra
        standard_attrs = {
            "name", "msg", "args", "levelname", "levelno", "pathname",
            "filename", "module", "exc_info", "exc_text", "stack_info",
            "lineno", "funcName", "created", "msecs", "relativeCreated",
            "thread", "threadName", "processName", "process", "message",
            "asctime",
        }
        context: dict[str, Any] = {}
        for key, value in record.__dict__.items():
            if key not in standard_attrs and not key.startswith("_"):
                if isinstance(value, (str, bytes)):
                    context[key] = sanitize_log_text(str(value), token=self.token)
                elif isinstance(value, (int, float, bool)) or value is None:
                    context[key] = value
                else:
                    context[key] = sanitize_log_text(str(value), token=self.token)

        if context:
            payload["context"] = context

        # Exception formatting
        if record.exc_info:
            exc_text = self.formatException(record.exc_info)
            payload["exception"] = sanitize_log_text(exc_text, token=self.token)
        elif record.exc_text:
            payload["exception"] = sanitize_log_text(record.exc_text, token=self.token)

        if record.stack_info:
            payload["stack_info"] = sanitize_log_text(record.stack_info, token=self.token)

        try:
            return json.dumps(payload, default=str, ensure_ascii=False)
        except Exception:
            fallback = {
                "timestamp": iso_timestamp,
                "level": record.levelname,
                "logger": record.name,
                "message": sanitize_log_text(str(record.msg), token=self.token),
            }
            return json.dumps(fallback, default=str)

    def formatException(self, ei: Any) -> str:
        s = super().formatException(ei)
        return sanitize_log_text(s, token=self.token)


def configure_logging(
    config: AppConfig | Mapping[str, Any] | None = None,
    stream: TextIO | None = None,
) -> logging.Handler:
    """Configure application-wide structured logging.

    Idempotently configures a StreamHandler on the root logger, formatting records
    according to config.log_format ('console' or 'json') and setting level to
    config.log_level. Redacts sensitive credentials (e.g., Telegram bot tokens).

    Args:
        config: Optional AppConfig instance or dictionary mapping. If None, loaded via load_config().
        stream: Optional output stream (defaults to sys.stdout).

    Returns:
        The configured logging.Handler instance.

    Raises:
        ValueError: If config contains an invalid LOG_LEVEL or LOG_FORMAT.
    """
    if config is None:
        from src.config import load_config
        resolved_config = load_config()
        level_str = resolved_config.log_level
        format_str = resolved_config.log_format
    elif isinstance(config, AppConfig):
        config.validate()
        level_str = config.log_level
        format_str = config.log_format
    elif isinstance(config, Mapping):
        level_str = str(config.get("log_level", "INFO")).strip().upper()
        format_str = str(config.get("log_format", "console")).strip().lower()
        if level_str not in VALID_LOG_LEVELS:
            raise ValueError(f"Invalid LOG_LEVEL: '{level_str}'. Must be one of {VALID_LOG_LEVELS}.")
        if format_str not in VALID_LOG_FORMATS:
            raise ValueError(f"Invalid LOG_FORMAT: '{format_str}'. Must be one of {VALID_LOG_FORMATS}.")
    else:
        raise ValueError(f"Unsupported config type: {type(config).__name__}")

    numeric_level = getattr(logging, level_str, logging.INFO)
    target_stream = stream if stream is not None else sys.stdout

    # Create and configure handler
    handler = logging.StreamHandler(target_stream)
    handler.name = APP_LOG_HANDLER_NAME
    setattr(handler, "_crypto_signal_bot_handler", True)
    handler.setLevel(numeric_level)

    if format_str == "json":
        formatter: logging.Formatter = JsonFormatter()
    else:
        formatter = ConsoleFormatter()

    handler.setFormatter(formatter)
    handler.addFilter(RedactingFilter())

    root_logger = logging.getLogger()

    # Idempotent replacement: remove existing crypto_signal_bot handlers only,
    # leaving test-runner capture handlers (e.g., pytest caplog) untouched.
    for existing_handler in list(root_logger.handlers):
        if (
            existing_handler.name == APP_LOG_HANDLER_NAME
            or getattr(existing_handler, "_crypto_signal_bot_handler", False)
        ):
            root_logger.removeHandler(existing_handler)
            try:
                existing_handler.close()
            except Exception:
                pass

    root_logger.setLevel(numeric_level)
    root_logger.addHandler(handler)

    return handler


def reset_logging() -> None:
    """Remove application logging handlers without affecting test capture handlers."""
    root_logger = logging.getLogger()
    for existing_handler in list(root_logger.handlers):
        if (
            existing_handler.name == APP_LOG_HANDLER_NAME
            or getattr(existing_handler, "_crypto_signal_bot_handler", False)
        ):
            root_logger.removeHandler(existing_handler)
            try:
                existing_handler.close()
            except Exception:
                pass
