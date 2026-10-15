"""Telegram Notification Foundation Module.

Provides secure configuration, environment-variable ingestion, and safe plain-text
message formatting for cryptocurrency scanner alerts.

This foundation module defines configuration structures and pure formatting functions
without making any external network requests or hardcoding bot credentials.
"""

from __future__ import annotations

import logging
import math
import os
import re
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable, Mapping, TypeVar

import requests

from src.formatting import format_price
from src.market_data import ValidationError
from src.scanner import ScannerAlert

logger = logging.getLogger(__name__)

T = TypeVar("T")

# Standard maximum character length for Telegram messages
TELEGRAM_MAX_MESSAGE_LENGTH: int = 4096

_TRUTHY_VALUES: frozenset[str] = frozenset({"1", "true", "yes", "on"})
_FALSY_VALUES: frozenset[str] = frozenset({"0", "false", "no", "off", ""})


# ==============================================================================
# Telegram Exceptions Hierarchy
# ==============================================================================

class TelegramError(Exception):
    """Base exception for all Telegram notification errors."""


class TelegramConfigurationError(TelegramError, ValidationError):
    """Raised when Telegram configuration is invalid or missing required credentials."""


class TelegramDeliveryError(TelegramError):
    """Base exception for failures during Telegram message delivery."""

    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = None,
        error_code: int | None = None,
        description: str | None = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.error_code = error_code
        self.description = description


class TelegramNetworkError(TelegramDeliveryError):
    """Raised when network connectivity fails or requests time out."""


class TelegramTimeoutError(TelegramNetworkError):
    """Raised when Telegram request times out (connect or read)."""


class TelegramConnectionResetError(TelegramNetworkError):
    """Raised when Telegram connection is reset, dropped, or fails to connect."""


class TelegramAuthError(TelegramDeliveryError):
    """Raised when Telegram authentication fails (HTTP 401 or 403)."""


class TelegramRateLimitError(TelegramDeliveryError):
    """Raised when Telegram API rate limit is exceeded (HTTP 429)."""

    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = 429,
        error_code: int | None = 429,
        description: str | None = None,
        retry_after: int | None = None,
    ) -> None:
        super().__init__(
            message,
            status_code=status_code,
            error_code=error_code,
            description=description,
        )
        self.retry_after = retry_after


class TelegramServerError(TelegramDeliveryError):
    """Raised when Telegram servers return a 5xx response."""


class TelegramAPIError(TelegramDeliveryError):
    """Raised when Telegram API returns an error (ok=False) or malformed response."""


class TelegramWebhookConflictError(TelegramDeliveryError):
    """Raised when an active Telegram webhook conflicts with long-polling or webhook check fails."""


class TelegramCircuitBreakerOpenError(TelegramDeliveryError):
    """Raised when Telegram delivery is skipped because the circuit breaker is open."""

    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = None,
        remaining_cooldown_seconds: float = 0.0,
    ) -> None:
        super().__init__(message, status_code=status_code)
        self.remaining_cooldown_seconds = float(remaining_cooldown_seconds)


CIRCUIT_CLOSED: str = "CLOSED"
CIRCUIT_OPEN: str = "OPEN"
CIRCUIT_HALF_OPEN: str = "HALF_OPEN"


def _format_utc_timestamp(epoch_seconds: float | None) -> str | None:
    """Format Unix epoch timestamp into ISO 8601 UTC string with 'Z' suffix."""
    if epoch_seconds is None:
        return None
    try:
        dt = datetime.fromtimestamp(epoch_seconds, tz=timezone.utc)
        return dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    except (ValueError, OSError, OverflowError):
        return None


# ==============================================================================
# Telegram Circuit Breaker Configuration & Implementation
# ==============================================================================

@dataclass(frozen=True)
class TelegramCircuitBreakerConfig:
    """Configuration for Telegram delivery circuit breaker."""

    failure_threshold: int = 3
    cooldown_seconds: float = 60.0

    def __post_init__(self) -> None:
        """Validate failure threshold and cooldown period bounds."""
        if (
            isinstance(self.failure_threshold, bool)
            or not isinstance(self.failure_threshold, int)
            or self.failure_threshold < 1
        ):
            raise ValidationError(
                f"failure_threshold must be an integer >= 1, got {self.failure_threshold!r}."
            )
        if (
            isinstance(self.cooldown_seconds, bool)
            or not isinstance(self.cooldown_seconds, (int, float))
            or not math.isfinite(self.cooldown_seconds)
            or self.cooldown_seconds <= 0.0
        ):
            raise ValidationError(
                f"cooldown_seconds must be a positive finite number, got {self.cooldown_seconds!r}."
            )
        object.__setattr__(self, "cooldown_seconds", float(self.cooldown_seconds))

    def to_dict(self) -> dict[str, Any]:
        """Convert configuration to dictionary."""
        return {
            "failure_threshold": self.failure_threshold,
            "cooldown_seconds": self.cooldown_seconds,
        }


def load_telegram_circuit_breaker_config(
    env: Mapping[str, str] | None = None,
) -> TelegramCircuitBreakerConfig:
    """Load and validate TelegramCircuitBreakerConfig from environment variables.

    Reads:
    - TELEGRAM_CIRCUIT_BREAKER_FAILURE_THRESHOLD: Optional integer (default: 3).
    - TELEGRAM_CIRCUIT_BREAKER_COOLDOWN_SECONDS: Optional float (default: 60.0).

    Args:
        env: Optional environment mapping. Defaults to os.environ.

    Returns:
        Validated TelegramCircuitBreakerConfig instance.

    Raises:
        ValidationError: If any configured value is invalid or out of bounds.
    """
    source_env = env if env is not None else os.environ

    raw_threshold = source_env.get("TELEGRAM_CIRCUIT_BREAKER_FAILURE_THRESHOLD")
    failure_threshold = 3
    if raw_threshold is not None:
        try:
            failure_threshold = int(raw_threshold.strip())
        except ValueError:
            raise ValidationError(
                f"Invalid TELEGRAM_CIRCUIT_BREAKER_FAILURE_THRESHOLD: {raw_threshold!r}; expected integer."
            )

    raw_cooldown = source_env.get("TELEGRAM_CIRCUIT_BREAKER_COOLDOWN_SECONDS")
    cooldown_seconds = 60.0
    if raw_cooldown is not None:
        try:
            cooldown_seconds = float(raw_cooldown.strip())
        except ValueError:
            raise ValidationError(
                f"Invalid TELEGRAM_CIRCUIT_BREAKER_COOLDOWN_SECONDS: {raw_cooldown!r}; expected numeric seconds."
            )

    return TelegramCircuitBreakerConfig(
        failure_threshold=failure_threshold,
        cooldown_seconds=cooldown_seconds,
    )


class TelegramCircuitBreaker:
    """In-memory circuit breaker protecting the scanner during repeated notification failures.

    Transitions:
    - CLOSED: Normal operation. All delivery attempts pass through.
    - OPEN: Consecutive failures reached threshold. Network requests are skipped immediately
            to protect scanner loop and prevent log flooding.
    - HALF_OPEN: Cooldown period elapsed. A single controlled probe request is permitted.
                 If probe succeeds, circuit closes and consecutive failures reset to 0.
                 If probe fails, circuit reopens and a fresh cooldown begins.
    """

    def __init__(
        self,
        config: TelegramCircuitBreakerConfig | None = None,
        *,
        clock_fn: Callable[[], float] | None = None,
    ) -> None:
        """Initialize circuit breaker with validated configuration and injected clock.

        Args:
            config: Optional TelegramCircuitBreakerConfig. Defaults to default config.
            clock_fn: Optional callable returning current Unix timestamp in seconds.
        """
        if config is not None:
            if not isinstance(config, TelegramCircuitBreakerConfig):
                raise ValidationError(
                    f"config must be an instance of TelegramCircuitBreakerConfig, got {type(config).__name__}."
                )
            self._config = config
        else:
            self._config = TelegramCircuitBreakerConfig()

        self._clock_fn = clock_fn if clock_fn is not None else time.time
        self._state: str = CIRCUIT_CLOSED
        self._consecutive_failures: int = 0
        self._opened_at: float | None = None
        self._last_failure_time: float | None = None
        self._last_success_time: float | None = None
        self._probe_in_progress: bool = False
        self._open_skip_count: int = 0

    @property
    def config(self) -> TelegramCircuitBreakerConfig:
        """Configured circuit breaker settings."""
        return self._config

    @property
    def state(self) -> str:
        """Current circuit breaker state string (CLOSED, OPEN, or HALF_OPEN)."""
        if self._state == CIRCUIT_OPEN:
            now = self._clock_fn()
            if self._opened_at is not None and (now - self._opened_at) >= self._config.cooldown_seconds:
                return CIRCUIT_HALF_OPEN
        return self._state

    @property
    def consecutive_failures(self) -> int:
        """Number of consecutive delivery failures recorded."""
        return self._consecutive_failures

    @property
    def failure_threshold(self) -> int:
        """Consecutive failure threshold before opening circuit."""
        return self._config.failure_threshold

    @property
    def cooldown_seconds(self) -> float:
        """Configured cooldown period in seconds."""
        return self._config.cooldown_seconds

    @property
    def opened_at(self) -> float | None:
        """Timestamp when the circuit last opened, or None if not open."""
        return self._opened_at

    @property
    def last_failure_time(self) -> float | None:
        """Timestamp of most recent delivery failure, or None."""
        return self._last_failure_time

    @property
    def last_success_time(self) -> float | None:
        """Timestamp of most recent delivery success, or None."""
        return self._last_success_time

    @property
    def open_skip_count(self) -> int:
        """Count of delivery attempts skipped while circuit was OPEN."""
        return self._open_skip_count

    def before_request(self) -> bool:
        """Evaluate circuit breaker state before executing a delivery attempt.

        Returns:
            True if delivery attempt is permitted.

        Raises:
            TelegramCircuitBreakerOpenError: If circuit is OPEN or HALF_OPEN with probe in progress.
        """
        now = self._clock_fn()
        if self._state == CIRCUIT_OPEN:
            if self._opened_at is not None and (now - self._opened_at) >= self._config.cooldown_seconds:
                logger.info(
                    "Telegram circuit breaker cooldown (%.1fs) elapsed; transitioning to HALF_OPEN for probe.",
                    self._config.cooldown_seconds,
                )
                self._state = CIRCUIT_HALF_OPEN
                self._probe_in_progress = True
                return True
            else:
                remaining = 0.0
                if self._opened_at is not None:
                    remaining = max(0.0, self._config.cooldown_seconds - (now - self._opened_at))
                self._open_skip_count += 1
                logger.debug(
                    "Telegram circuit breaker is OPEN; skipping delivery attempt (cooldown remaining: %.1fs, skips: %d).",
                    remaining,
                    self._open_skip_count,
                )
                raise TelegramCircuitBreakerOpenError(
                    f"Telegram circuit breaker is OPEN; skipping delivery attempt (cooldown remaining: {remaining:.1f}s).",
                    remaining_cooldown_seconds=remaining,
                )

        if self._state == CIRCUIT_HALF_OPEN:
            if self._probe_in_progress:
                raise TelegramCircuitBreakerOpenError(
                    "Telegram circuit breaker is HALF_OPEN and probe is already in progress.",
                    remaining_cooldown_seconds=0.0,
                )
            self._probe_in_progress = True
            return True

        return True

    def record_success(self) -> None:
        """Record successful message delivery, resetting failures and closing circuit."""
        now = self._clock_fn()
        self._last_success_time = now
        self._consecutive_failures = 0
        self._opened_at = None
        self._probe_in_progress = False
        self._open_skip_count = 0
        if self._state != CIRCUIT_CLOSED:
            logger.info("Telegram circuit breaker probe succeeded; circuit CLOSED and consecutive failures reset.")
            self._state = CIRCUIT_CLOSED

    def record_failure(self, exc: Exception | None = None) -> None:
        """Record a delivery failure, potentially opening or reopening circuit.

        Args:
            exc: Optional exception associated with the failure.
        """
        now = self._clock_fn()
        self._last_failure_time = now
        self._consecutive_failures += 1

        if self._state == CIRCUIT_HALF_OPEN:
            self._state = CIRCUIT_OPEN
            self._opened_at = now
            self._probe_in_progress = False
            logger.warning(
                "Telegram circuit breaker probe failed (%s); reopening circuit for %.1fs cooldown.",
                exc or "Unknown error",
                self._config.cooldown_seconds,
            )
        elif self._state == CIRCUIT_CLOSED:
            if self._consecutive_failures >= self._config.failure_threshold:
                self._state = CIRCUIT_OPEN
                self._opened_at = now
                logger.warning(
                    "Telegram circuit breaker OPENED after %d consecutive delivery failures; "
                    "skipping deliveries for %.1fs cooldown.",
                    self._consecutive_failures,
                    self._config.cooldown_seconds,
                )

    def reset(self) -> None:
        """Manually reset circuit breaker to closed state with zero consecutive failures."""
        self._state = CIRCUIT_CLOSED
        self._consecutive_failures = 0
        self._opened_at = None
        self._probe_in_progress = False
        self._open_skip_count = 0

    def to_dict(self) -> dict[str, Any]:
        """Convert current circuit breaker status to dictionary."""
        now = self._clock_fn()
        remaining = 0.0
        if self._opened_at is not None and self._state == CIRCUIT_OPEN:
            remaining = max(0.0, self._config.cooldown_seconds - (now - self._opened_at))

        return {
            "state": self.state,
            "consecutive_failures": self._consecutive_failures,
            "failure_threshold": self._config.failure_threshold,
            "cooldown_seconds": self._config.cooldown_seconds,
            "opened_at": _format_utc_timestamp(self._opened_at),
            "last_failure_time": _format_utc_timestamp(self._last_failure_time),
            "last_success_time": _format_utc_timestamp(self._last_success_time),
            "open_skip_count": self._open_skip_count,
            "remaining_cooldown_seconds": remaining,
        }


# ==============================================================================
# Sanitization Helper
# ==============================================================================

def _sanitize_text(text: str, token: str | None = None) -> str:
    """Sanitize text by redacting bot tokens and token-bearing URL paths.

    Args:
        text: Input string (error message, URL, or response text).
        token: Optional bot token string to redact.

    Returns:
        Redacted string with tokens replaced by '[REDACTED]'.
    """
    if not text:
        return ""
    sanitized = text
    if token and token.strip():
        sanitized = sanitized.replace(token.strip(), "[REDACTED]")
    # Redact /bot<token>/ path segments matching standard Telegram token format
    sanitized = re.sub(r"/bot[^/\s]+/", "/bot[REDACTED]/", sanitized)
    return sanitized


# ==============================================================================
# Telegram Retry Configuration
# ==============================================================================

@dataclass(frozen=True)
class TelegramRetryConfig:
    """Immutable configuration container for Telegram delivery retry policy.

    Attributes:
        max_attempts: Total maximum delivery attempts (initial attempt + retries). Must be int >= 1.
        base_delay_seconds: Base delay in seconds for initial backoff. Must be finite float >= 0.0.
        max_delay_seconds: Maximum backoff delay cap. Must be finite float >= base_delay_seconds.
        max_retry_after_seconds: Maximum permitted wait for HTTP 429 retry_after. Must be finite float >= 0.0.
    """

    max_attempts: int = 3
    base_delay_seconds: float = 1.0
    max_delay_seconds: float = 8.0
    max_retry_after_seconds: float = 60.0

    def __post_init__(self) -> None:
        """Validate retry configuration bounds strictly."""
        # 1. max_attempts: positive int, reject bool
        if isinstance(self.max_attempts, bool) or not isinstance(self.max_attempts, int):
            raise ValidationError(
                f"max_attempts must be a positive integer, got {type(self.max_attempts).__name__} ({self.max_attempts!r})."
            )
        if self.max_attempts <= 0:
            raise ValidationError(
                f"max_attempts must be strictly positive (at least 1), got {self.max_attempts}."
            )

        # 2. base_delay_seconds: finite non-negative float, reject bool
        if (
            isinstance(self.base_delay_seconds, bool)
            or not isinstance(self.base_delay_seconds, (int, float))
            or not math.isfinite(self.base_delay_seconds)
        ):
            raise ValidationError(
                f"base_delay_seconds must be a finite numeric value, got {self.base_delay_seconds!r}."
            )
        if self.base_delay_seconds < 0.0:
            raise ValidationError(
                f"base_delay_seconds cannot be negative, got {self.base_delay_seconds}."
            )
        object.__setattr__(self, "base_delay_seconds", float(self.base_delay_seconds))

        # 3. max_delay_seconds: finite non-negative float, >= base_delay_seconds, reject bool
        if (
            isinstance(self.max_delay_seconds, bool)
            or not isinstance(self.max_delay_seconds, (int, float))
            or not math.isfinite(self.max_delay_seconds)
        ):
            raise ValidationError(
                f"max_delay_seconds must be a finite numeric value, got {self.max_delay_seconds!r}."
            )
        if self.max_delay_seconds < self.base_delay_seconds:
            raise ValidationError(
                f"max_delay_seconds ({self.max_delay_seconds}) cannot be less than base_delay_seconds ({self.base_delay_seconds})."
            )
        object.__setattr__(self, "max_delay_seconds", float(self.max_delay_seconds))

        # 4. max_retry_after_seconds: finite non-negative float, reject bool
        if (
            isinstance(self.max_retry_after_seconds, bool)
            or not isinstance(self.max_retry_after_seconds, (int, float))
            or not math.isfinite(self.max_retry_after_seconds)
        ):
            raise ValidationError(
                f"max_retry_after_seconds must be a finite numeric value, got {self.max_retry_after_seconds!r}."
            )
        if self.max_retry_after_seconds < 0.0:
            raise ValidationError(
                f"max_retry_after_seconds cannot be negative, got {self.max_retry_after_seconds}."
            )
        object.__setattr__(self, "max_retry_after_seconds", float(self.max_retry_after_seconds))

    def __repr__(self) -> str:
        """String representation of TelegramRetryConfig."""
        return (
            f"TelegramRetryConfig(max_attempts={self.max_attempts}, "
            f"base_delay_seconds={self.base_delay_seconds}, "
            f"max_delay_seconds={self.max_delay_seconds}, "
            f"max_retry_after_seconds={self.max_retry_after_seconds})"
        )

    def to_dict(self) -> dict[str, Any]:
        """Convert retry configuration to dictionary."""
        return {
            "max_attempts": self.max_attempts,
            "base_delay_seconds": self.base_delay_seconds,
            "max_delay_seconds": self.max_delay_seconds,
            "max_retry_after_seconds": self.max_retry_after_seconds,
        }


def load_telegram_retry_config(
    env: Mapping[str, str] | None = None,
) -> TelegramRetryConfig:
    """Load and validate TelegramRetryConfig from environment variables.

    Reads:
    - TELEGRAM_MAX_ATTEMPTS: Optional integer (default: 3).
    - TELEGRAM_BASE_DELAY_SECONDS: Optional float (default: 1.0).
    - TELEGRAM_MAX_DELAY_SECONDS: Optional float (default: 8.0).
    - TELEGRAM_MAX_RETRY_AFTER_SECONDS: Optional float (default: 60.0).

    Args:
        env: Optional environment mapping. Defaults to os.environ.

    Returns:
        Validated TelegramRetryConfig instance.

    Raises:
        ValidationError: If any configured value is non-numeric or fails validation bounds.
    """
    source_env = env if env is not None else os.environ

    raw_attempts = source_env.get("TELEGRAM_MAX_ATTEMPTS")
    max_attempts = 3
    if raw_attempts is not None:
        try:
            max_attempts = int(raw_attempts.strip())
        except ValueError:
            raise ValidationError(
                f"Invalid TELEGRAM_MAX_ATTEMPTS: {raw_attempts!r}; expected integer."
            )

    raw_base_delay = source_env.get("TELEGRAM_BASE_DELAY_SECONDS")
    base_delay = 1.0
    if raw_base_delay is not None:
        try:
            base_delay = float(raw_base_delay.strip())
        except ValueError:
            raise ValidationError(
                f"Invalid TELEGRAM_BASE_DELAY_SECONDS: {raw_base_delay!r}; expected numeric seconds."
            )

    raw_max_delay = source_env.get("TELEGRAM_MAX_DELAY_SECONDS")
    max_delay = 8.0
    if raw_max_delay is not None:
        try:
            max_delay = float(raw_max_delay.strip())
        except ValueError:
            raise ValidationError(
                f"Invalid TELEGRAM_MAX_DELAY_SECONDS: {raw_max_delay!r}; expected numeric seconds."
            )

    raw_max_retry_after = source_env.get("TELEGRAM_MAX_RETRY_AFTER_SECONDS")
    max_retry_after = 60.0
    if raw_max_retry_after is not None:
        try:
            max_retry_after = float(raw_max_retry_after.strip())
        except ValueError:
            raise ValidationError(
                f"Invalid TELEGRAM_MAX_RETRY_AFTER_SECONDS: {raw_max_retry_after!r}; expected numeric seconds."
            )

    return TelegramRetryConfig(
        max_attempts=max_attempts,
        base_delay_seconds=base_delay,
        max_delay_seconds=max_delay,
        max_retry_after_seconds=max_retry_after,
    )


# ==============================================================================
# Telegram Notification Configuration
# ==============================================================================

@dataclass(frozen=True)
class TelegramConfig:
    """Immutable configuration container for Telegram notifications.

    Safety & Confidentiality:
    - Disabled by default.
    - Missing credentials are valid when notifications are disabled.
    - When enabled, missing credentials raise a ValidationError without exposing secrets.
    - The bot token is excluded from default representation and string formatting.
    """

    enabled: bool = False
    bot_token: str | None = field(default=None, repr=False)
    chat_id: str | None = None
    timeout_seconds: float = 10.0
    max_message_length: int = TELEGRAM_MAX_MESSAGE_LENGTH
    retry_config: TelegramRetryConfig | None = None
    circuit_breaker_config: TelegramCircuitBreakerConfig | None = None
    listener_enabled: bool = False

    def __post_init__(self) -> None:
        """Validate Telegram configuration safety rules."""
        # 1. Enabled flag validation
        if not isinstance(self.enabled, bool):
            raise ValidationError(
                f"enabled must be a boolean, got {type(self.enabled).__name__} ({self.enabled!r})."
            )

        # 2. Timeout seconds validation: positive finite float
        if (
            isinstance(self.timeout_seconds, bool)
            or not isinstance(self.timeout_seconds, (int, float))
            or not math.isfinite(self.timeout_seconds)
            or self.timeout_seconds <= 0.0
        ):
            raise ValidationError(
                f"timeout_seconds must be a positive finite number, got {self.timeout_seconds!r}."
            )
        object.__setattr__(self, "timeout_seconds", float(self.timeout_seconds))

        # 3. Max message length validation: positive int within Telegram limits
        if (
            isinstance(self.max_message_length, bool)
            or not isinstance(self.max_message_length, int)
            or not (100 <= self.max_message_length <= TELEGRAM_MAX_MESSAGE_LENGTH)
        ):
            raise ValidationError(
                f"max_message_length must be an integer between 100 and {TELEGRAM_MAX_MESSAGE_LENGTH}, "
                f"got {self.max_message_length!r}."
            )

        # 4. Retry configuration validation
        if self.retry_config is not None and not isinstance(self.retry_config, TelegramRetryConfig):
            raise ValidationError(
                f"retry_config must be an instance of TelegramRetryConfig, got {type(self.retry_config).__name__}."
            )

        # 5. Circuit breaker configuration validation
        if self.circuit_breaker_config is not None and not isinstance(
            self.circuit_breaker_config, TelegramCircuitBreakerConfig
        ):
            raise ValidationError(
                f"circuit_breaker_config must be an instance of TelegramCircuitBreakerConfig, "
                f"got {type(self.circuit_breaker_config).__name__}."
            )

        # 6. Inbound listener validation
        if not isinstance(self.listener_enabled, bool):
            raise ValidationError(
                f"listener_enabled must be a boolean, got {type(self.listener_enabled).__name__} ({self.listener_enabled!r})."
            )
        if self.listener_enabled and not self.enabled:
            raise ValidationError(
                "TELEGRAM_LISTENER_ENABLED requires TELEGRAM_ENABLED=true and valid credentials."
            )

        # 7. Credential normalization & safety validation
        if not self.enabled:
            # When disabled, credentials may be None or strings; validate types safely
            if self.bot_token is not None:
                if not isinstance(self.bot_token, str):
                    raise ValidationError("bot_token must be a string or None.")
                object.__setattr__(self, "bot_token", self.bot_token.strip())

            if self.chat_id is not None:
                if isinstance(self.chat_id, bool) or not isinstance(self.chat_id, (str, int)):
                    raise ValidationError("chat_id must be a string, integer, or None.")
                object.__setattr__(self, "chat_id", str(self.chat_id).strip())
        else:
            # When enabled, bot_token and chat_id are strictly required
            if self.bot_token is None:
                raise ValidationError(
                    "TELEGRAM_BOT_TOKEN is required when Telegram notifications are enabled."
                )
            if not isinstance(self.bot_token, str) or not self.bot_token.strip():
                raise ValidationError(
                    "TELEGRAM_BOT_TOKEN cannot be empty or whitespace when Telegram notifications are enabled."
                )
            object.__setattr__(self, "bot_token", self.bot_token.strip())

            if self.chat_id is None:
                raise ValidationError(
                    "TELEGRAM_CHAT_ID is required when Telegram notifications are enabled."
                )
            if isinstance(self.chat_id, bool) or not isinstance(self.chat_id, (str, int)):
                raise ValidationError(
                    "TELEGRAM_CHAT_ID must be a string or integer."
                )
            normalized_chat_id = str(self.chat_id).strip()
            if not normalized_chat_id:
                raise ValidationError(
                    "TELEGRAM_CHAT_ID cannot be empty or whitespace when Telegram notifications are enabled."
                )
            object.__setattr__(self, "chat_id", normalized_chat_id)

    def __repr__(self) -> str:
        """Safe string representation masking the bot token."""
        token_display = "'[REDACTED]'" if self.bot_token is not None else "None"
        return (
            f"TelegramConfig(enabled={self.enabled}, bot_token={token_display}, "
            f"chat_id={self.chat_id!r}, timeout_seconds={self.timeout_seconds}, "
            f"max_message_length={self.max_message_length}, retry_config={self.retry_config!r}, "
            f"circuit_breaker_config={self.circuit_breaker_config!r}, "
            f"listener_enabled={self.listener_enabled})"
        )

    def to_dict(self) -> dict[str, Any]:
        """Convert configuration to dictionary, preserving raw values."""
        return {
            "enabled": self.enabled,
            "bot_token": self.bot_token,
            "chat_id": self.chat_id,
            "timeout_seconds": self.timeout_seconds,
            "max_message_length": self.max_message_length,
            "retry_config": self.retry_config.to_dict() if self.retry_config is not None else None,
            "circuit_breaker_config": self.circuit_breaker_config.to_dict() if self.circuit_breaker_config is not None else None,
            "listener_enabled": self.listener_enabled,
        }

    def to_safe_dict(self) -> dict[str, Any]:
        """Convert configuration to dictionary with bot token redacted."""
        data = self.to_dict()
        if data.get("bot_token") is not None:
            data["bot_token"] = "[REDACTED]"
        return data


def load_telegram_config(
    env: Mapping[str, str] | None = None,
) -> TelegramConfig:
    """Load and validate TelegramConfig from environment variables.

    Reads:
    - TELEGRAM_ENABLED: Optional boolean string ('true', 'false', '1', '0'). Default: False.
    - TELEGRAM_BOT_TOKEN: Optional bot token string. Required if enabled is True.
    - TELEGRAM_CHAT_ID: Optional chat ID string. Required if enabled is True.
    - TELEGRAM_TIMEOUT_SECONDS: Optional timeout override in seconds. Default: 10.0.
    - TELEGRAM_MAX_ATTEMPTS: Optional integer retry attempts. Default: 3.
    - TELEGRAM_BASE_DELAY_SECONDS: Optional float base delay. Default: 1.0.
    - TELEGRAM_MAX_DELAY_SECONDS: Optional float max delay. Default: 8.0.
    - TELEGRAM_MAX_RETRY_AFTER_SECONDS: Optional float max retry-after. Default: 60.0.
    - TELEGRAM_CIRCUIT_BREAKER_FAILURE_THRESHOLD: Optional integer threshold. Default: 3.
    - TELEGRAM_CIRCUIT_BREAKER_COOLDOWN_SECONDS: Optional float cooldown. Default: 60.0.
    - TELEGRAM_LISTENER_ENABLED: Optional boolean string ('true', 'false', '1', '0'). Default: False.

    Args:
        env: Optional environment mapping. Defaults to os.environ.

    Returns:
        Validated TelegramConfig instance.

    Raises:
        ValidationError: If enabled flag is invalid or required credentials are missing.
    """
    source_env = env if env is not None else os.environ

    raw_enabled = source_env.get("TELEGRAM_ENABLED")
    if raw_enabled is not None:
        normalized_enabled = raw_enabled.strip().lower()
        if normalized_enabled in _TRUTHY_VALUES:
            enabled = True
        elif normalized_enabled in _FALSY_VALUES:
            enabled = False
        else:
            raise ValidationError(
                f"Invalid boolean value for TELEGRAM_ENABLED: {raw_enabled!r}. "
                "Expected 'true', 'false', '1', '0', 'yes', 'no', 'on', or 'off'."
            )
    else:
        enabled = False

    raw_token = source_env.get("TELEGRAM_BOT_TOKEN")
    bot_token = raw_token.strip() if raw_token is not None else None

    raw_chat = source_env.get("TELEGRAM_CHAT_ID")
    chat_id = raw_chat.strip() if raw_chat is not None else None

    raw_timeout = source_env.get("TELEGRAM_TIMEOUT_SECONDS")
    timeout_seconds = 10.0
    if raw_timeout is not None:
        try:
            timeout_seconds = float(raw_timeout.strip())
        except ValueError:
            raise ValidationError(
                f"Invalid TELEGRAM_TIMEOUT_SECONDS: {raw_timeout!r}; expected numeric seconds."
            )

    raw_listener = source_env.get("TELEGRAM_LISTENER_ENABLED")
    if raw_listener is not None:
        normalized_listener = raw_listener.strip().lower()
        if normalized_listener in _TRUTHY_VALUES:
            listener_enabled = True
        elif normalized_listener in _FALSY_VALUES:
            listener_enabled = False
        else:
            raise ValidationError(
                f"Invalid boolean value for TELEGRAM_LISTENER_ENABLED: {raw_listener!r}. "
                "Expected 'true', 'false', '1', '0', 'yes', 'no', 'on', or 'off'."
            )
    else:
        listener_enabled = False

    retry_cfg = load_telegram_retry_config(env=source_env)
    cb_cfg = load_telegram_circuit_breaker_config(env=source_env)

    return TelegramConfig(
        enabled=enabled,
        bot_token=bot_token,
        chat_id=chat_id,
        timeout_seconds=timeout_seconds,
        retry_config=retry_cfg,
        circuit_breaker_config=cb_cfg,
        listener_enabled=listener_enabled,
    )


# ==============================================================================
# Telegram Message Formatting
# ==============================================================================

def format_telegram_alert(
    alert: ScannerAlert,
    *,
    max_length: int = TELEGRAM_MAX_MESSAGE_LENGTH,
) -> str:
    """Format a ScannerAlert into a clean, human-readable plain-text Telegram message.

    Renders symbol, timeframe, signal direction, latest close price, trend regime,
    readable UTC close time, alert ID, rationale, and indicators within Telegram's
    message size limits.

    Plain text is used to ensure message integrity without risk of Telegram markdown
    or HTML parsing errors.

    Args:
        alert: Validated ScannerAlert instance.
        max_length: Maximum allowed message length in characters (default: 4096).

    Returns:
        Formatted plain-text notification string.

    Raises:
        ValidationError: If alert is invalid or max_length is not a positive integer.
    """
    if not isinstance(alert, ScannerAlert):
        raise ValidationError(
            f"Expected ScannerAlert instance for alert, got {type(alert).__name__}."
        )

    if (
        isinstance(max_length, bool)
        or not isinstance(max_length, int)
        or max_length <= 0
    ):
        raise ValidationError(
            f"max_length must be a positive integer, got {max_length!r}."
        )

    utc_dt = datetime.fromtimestamp(alert.candle_close_time / 1000.0, tz=timezone.utc)
    utc_str = utc_dt.strftime("%Y-%m-%d %H:%M:%S UTC")

    lines = [
        f"CRYPTO SIGNAL ALERT: [{alert.signal}] {alert.symbol} ({alert.timeframe})",
        "",
        f"Symbol:             {alert.symbol}",
        f"Timeframe:          {alert.timeframe}",
        f"Signal:             {alert.signal}",
        f"Latest Close:       {alert.latest_close:,.2f}",
        f"Trend Regime:       {alert.trend_regime}",
        f"Candle Close (UTC): {utc_str}",
        f"Alert ID:           {alert.alert_id}",
        f"Rationale:          {alert.rationale}",
    ]

    if alert.indicators:
        lines.append("")
        lines.append("Indicators:")
        for k, v in sorted(alert.indicators.items()):
            if isinstance(v, float):
                val_str = f"{v:,.4f}" if abs(v) < 10.0 else f"{v:,.2f}"
            elif v is None:
                val_str = "None"
            else:
                val_str = str(v)
            lines.append(f"  - {k}: {val_str}")

    message = "\n".join(lines)

    if len(message) > max_length:
        ellipsis_suffix = "..."
        cutoff = max(0, max_length - len(ellipsis_suffix))
        message = message[:cutoff] + ellipsis_suffix

    return message


def format_trade_setup_alert(
    setup: Any,
    *,
    max_length: int = TELEGRAM_MAX_MESSAGE_LENGTH,
) -> str:
    """Format a TradeSetup into a clean, human-readable plain-text Telegram message.

    Renders symbol, timeframe, direction, status, entry price/zone, protective stop loss,
    take-profit targets, risk/reward ratio, confidence, invalidation rules, UTC close time,
    setup ID, rationale, and indicators.

    Fields that are unavailable from the underlying strategy (such as fixed take-profit
    targets, protective stop losses, or probabilistic confidence) are explicitly rendered
    as 'Unavailable' rather than fabricating artificial numbers.

    Args:
        setup: Validated TradeSetup instance.
        max_length: Maximum allowed message length in characters (default: 4096).

    Returns:
        Formatted plain-text notification string.

    Raises:
        ValidationError: If setup is invalid or max_length is not a positive integer.
    """
    from src.scanner import ScannerAlert
    from src.trade_setup import TradeSetup, create_trade_setup_from_alert

    if isinstance(setup, ScannerAlert):
        target_setup = create_trade_setup_from_alert(setup)
    elif isinstance(setup, TradeSetup):
        target_setup = setup
    else:
        raise ValidationError(
            f"Expected TradeSetup or ScannerAlert instance for setup, got {type(setup).__name__}."
        )

    if (
        isinstance(max_length, bool)
        or not isinstance(max_length, int)
        or max_length <= 0
    ):
        raise ValidationError(
            f"max_length must be a positive integer, got {max_length!r}."
        )

    utc_dt = datetime.fromtimestamp(target_setup.timestamp_ms / 1000.0, tz=timezone.utc)
    utc_str = utc_dt.strftime("%Y-%m-%d %H:%M:%S UTC")

    # Format Entry
    if target_setup.entry_zone is not None:
        entry_str = f"{format_price(target_setup.entry_zone[0])} – {format_price(target_setup.entry_zone[1])}"
    elif target_setup.entry_price is not None:
        entry_str = format_price(target_setup.entry_price)
    else:
        entry_str = "Unavailable"

    # Format Stop Loss
    if target_setup.stop_loss is not None:
        sl_str = format_price(target_setup.stop_loss)
    else:
        sl_str = "Unavailable (strategy uses dynamic indicator exits)"

    # Format Risk Distance
    if target_setup.risk_distance is not None:
        risk_dist_str = format_price(target_setup.risk_distance)
    else:
        risk_dist_str = "Unavailable"

    # Format Take Profits with per-target R:R if calculable
    if target_setup.take_profit_1 is not None:
        rr1_val = (
            target_setup.indicators.get("rr_tp1")
            if "rr_tp1" in target_setup.indicators
            else (
                round(abs(target_setup.take_profit_1 - target_setup.entry_price) / target_setup.risk_distance, 2)
                if (target_setup.entry_price is not None and target_setup.risk_distance and target_setup.risk_distance > 0)
                else None
            )
        )
        rr1_suffix = f" (1:{rr1_val:.2f} R:R)" if rr1_val is not None else ""
        tp1_str = f"{format_price(target_setup.take_profit_1)}{rr1_suffix}"
    else:
        tp1_str = "Unavailable"

    if target_setup.take_profit_2 is not None:
        rr2_val = (
            target_setup.indicators.get("rr_tp2")
            if "rr_tp2" in target_setup.indicators
            else (
                round(abs(target_setup.take_profit_2 - target_setup.entry_price) / target_setup.risk_distance, 2)
                if (target_setup.entry_price is not None and target_setup.risk_distance and target_setup.risk_distance > 0)
                else None
            )
        )
        rr2_suffix = f" (1:{rr2_val:.2f} R:R)" if rr2_val is not None else ""
        tp2_str = f"{format_price(target_setup.take_profit_2)}{rr2_suffix}"
    else:
        tp2_str = "Unavailable"

    if target_setup.take_profit_3 is not None:
        rr3_val = (
            target_setup.indicators.get("rr_tp3")
            if "rr_tp3" in target_setup.indicators
            else (
                round(abs(target_setup.take_profit_3 - target_setup.entry_price) / target_setup.risk_distance, 2)
                if (target_setup.entry_price is not None and target_setup.risk_distance and target_setup.risk_distance > 0)
                else None
            )
        )
        rr3_suffix = f" (1:{rr3_val:.2f} R:R)" if rr3_val is not None else ""
        tp3_str = f"{format_price(target_setup.take_profit_3)}{rr3_suffix}"
    else:
        tp3_str = "Unavailable"

    # Format Risk / Reward
    rr_str = f"1:{target_setup.risk_reward_ratio:.2f}" if target_setup.risk_reward_ratio is not None else "Unavailable"

    # Format Confidence
    conf_str = f"{target_setup.confidence * 100.0:.1f}%" if target_setup.confidence is not None else "Unavailable"

    # Format Invalidation
    inval_str = target_setup.invalidation_condition or "None specified"

    lines = [
        f"CRYPTO TRADE SETUP: [{target_setup.direction}] {target_setup.symbol} ({target_setup.timeframe})",
        "",
        f"Status:             {target_setup.status}",
        f"Symbol:             {target_setup.symbol}",
        f"Timeframe:          {target_setup.timeframe}",
        f"Direction:          {target_setup.direction}",
        f"Entry Reference:    {entry_str}",
        f"Stop Loss:          {sl_str}",
        f"Take Profit 1:      {tp1_str}",
        f"Take Profit 2:      {tp2_str}",
        f"Take Profit 3:      {tp3_str}",
        f"Risk/Reward:        {rr_str}",
        f"Risk Distance:      {risk_dist_str}",
        f"Confidence:         {conf_str}",
        f"Invalidation:       {inval_str}",
        f"Candle Close (UTC): {utc_str}",
        f"Setup ID:           {target_setup.setup_id}",
        f"Rationale:          {target_setup.rationale}",
    ]

    mf_info = target_setup.indicators.get("multi_factor") if target_setup.indicators else None
    if isinstance(mf_info, dict):
        lines.append("")
        lines.append("Multi-Factor Confluence:")
        if "final_decision" in mf_info:
            lines.append(f"  • Final Decision:   [{mf_info['final_decision']}]")
        if "evidence_score" in mf_info:
            lines.append(f"  • Evidence Score:   {mf_info['evidence_score']:.1f}/100")
        if "mtf" in mf_info:
            lines.append(f"  • Technical (MTF):  {mf_info['mtf']}")
        if "volume" in mf_info:
            lines.append(f"  • Volume Dynamics:  {mf_info['volume']}")
        if "market_context" in mf_info:
            lines.append(f"  • Market Context:   {mf_info['market_context']}")
        if "news" in mf_info:
            lines.append(f"  • News Sentiment:   {mf_info['news']}")
        if mf_info.get("conflicts"):
            lines.append(f"  • Conflicts:        {', '.join(mf_info['conflicts'])}")
        if mf_info.get("approval_reason"):
            lines.append(f"  • Approval Reason:  {mf_info['approval_reason']}")

    if target_setup.indicators:
        regular_indicators = {k: v for k, v in target_setup.indicators.items() if k != "multi_factor"}
        if regular_indicators:
            lines.append("")
            lines.append("Indicators:")
            for k, v in sorted(regular_indicators.items()):
                if isinstance(v, float):
                    val_str = f"{v:,.4f}" if abs(v) < 10.0 else f"{v:,.2f}"
                elif v is None:
                    val_str = "None"
                else:
                    val_str = str(v)
                lines.append(f"  - {k}: {val_str}")

    lines.append("")
    lines.append("Note: Prices are reference estimates only. No real orders are placed.")

    message = "\n".join(lines)

    if len(message) > max_length:
        ellipsis_suffix = "..."
        cutoff = max(0, max_length - len(ellipsis_suffix))
        message = message[:cutoff] + ellipsis_suffix

    return message



# ==============================================================================
# Telegram Retry Policy
# ==============================================================================

class TelegramRetryPolicy:
    """Bounded exponential backoff and rate-limit aware retry policy for Telegram delivery."""

    def __init__(
        self,
        config: TelegramRetryConfig | None = None,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        if config is not None and not isinstance(config, TelegramRetryConfig):
            raise ValidationError(
                f"config must be an instance of TelegramRetryConfig, got {type(config).__name__}."
            )
        self._config = config if config is not None else TelegramRetryConfig()
        if not callable(sleep_fn):
            raise ValidationError("sleep_fn must be a callable.")
        self._sleep_fn = sleep_fn

    @property
    def config(self) -> TelegramRetryConfig:
        """Active retry configuration."""
        return self._config

    @property
    def sleep_fn(self) -> Callable[[float], None]:
        """Injected sleeper callable."""
        return self._sleep_fn

    def is_retryable(self, exc: Exception) -> bool:
        """Determine whether an exception is eligible for retry under this policy.

        Normally retryable:
        - TelegramNetworkError: connection timeouts and network errors.
        - TelegramServerError: HTTP 5xx responses.
        - TelegramRateLimitError: HTTP 429, unless retry_after exceeds max_retry_after_seconds.

        Normally not retryable:
        - TelegramAuthError: HTTP 401, 403.
        - TelegramAPIError: HTTP 400, malformed responses, client errors.
        - TelegramConfigurationError: missing credentials, invalid endpoints.
        - ValidationError: invalid alert/message formatting.
        - Any unexpected non-Telegram exceptions.

        Args:
            exc: Exception raised during a delivery attempt.

        Returns:
            True if the error is considered transient and eligible for retry.
        """
        if isinstance(exc, (TelegramNetworkError, TelegramServerError)):
            return True

        if isinstance(exc, TelegramRateLimitError):
            retry_after = getattr(exc, "retry_after", None)
            if retry_after is not None:
                # Validate retry_after: if invalid/negative/infinite, fallback to backoff
                if (
                    isinstance(retry_after, bool)
                    or not isinstance(retry_after, (int, float))
                    or not math.isfinite(retry_after)
                    or retry_after < 0
                ):
                    return True
                # If retry_after exceeds configured maximum allowed wait, refuse retry!
                if retry_after > self._config.max_retry_after_seconds:
                    return False
            return True

        return False

    def calculate_delay(self, retry_index: int, exc: Exception | None = None) -> float:
        """Calculate the backoff delay in seconds for the given failure attempt.

        Formula:
        - For HTTP 429 with valid retry_after <= max_retry_after_seconds: returns float(retry_after).
        - Otherwise: min(base_delay_seconds * 2 ** retry_index, max_delay_seconds).

        Args:
            retry_index: 0-indexed count of prior failures (0 after 1st failure).
            exc: Optional exception triggering this retry.

        Returns:
            Non-negative finite float delay in seconds.
        """
        idx = max(0, int(retry_index)) if not isinstance(retry_index, bool) else 0

        if isinstance(exc, TelegramRateLimitError):
            retry_after = getattr(exc, "retry_after", None)
            if (
                retry_after is not None
                and not isinstance(retry_after, bool)
                and isinstance(retry_after, (int, float))
                and math.isfinite(retry_after)
                and 0 <= retry_after <= self._config.max_retry_after_seconds
            ):
                return float(retry_after)

        # Clamped power to prevent math overflow for large attempt counts
        clamped_idx = min(idx, 30)
        exp_factor = 2.0 ** clamped_idx
        delay = self._config.base_delay_seconds * exp_factor
        return min(delay, self._config.max_delay_seconds)

    def execute(
        self,
        operation: Callable[[], T],
        *,
        alert_id: str | None = None,
    ) -> T:
        """Execute operation with bounded retries and exponential backoff.

        Args:
            operation: Delivery callable taking zero arguments.
            alert_id: Optional alert ID for safe, token-free contextual logging.

        Returns:
            Result of operation on successful delivery.

        Raises:
            Exception: Original typed exception when error is non-retryable
                       or when all retry attempts are exhausted.
        """
        attempt = 1
        max_attempts = self._config.max_attempts
        alert_tag = f"alert {alert_id}" if alert_id else "message"

        while True:
            try:
                return operation()
            except Exception as exc:
                # 1. Non-retryable failure: stop immediately without sleeping
                if not self.is_retryable(exc):
                    if (
                        isinstance(exc, TelegramRateLimitError)
                        and getattr(exc, "retry_after", None) is not None
                        and not isinstance(exc.retry_after, bool)
                        and isinstance(exc.retry_after, (int, float))
                        and math.isfinite(exc.retry_after)
                        and exc.retry_after > self._config.max_retry_after_seconds
                    ):
                        logger.warning(
                            "Telegram rate limit retry_after (%.1fs) exceeds maximum permitted wait (%.1fs) for %s; refusing retry: %s",
                            float(exc.retry_after),
                            self._config.max_retry_after_seconds,
                            alert_tag,
                            exc,
                        )
                    else:
                        logger.warning(
                            "Non-retryable failure on attempt %d/%d for %s: %s",
                            attempt,
                            max_attempts,
                            alert_tag,
                            exc,
                        )
                    raise

                # 2. Attempts budget exhausted: stop without sleeping
                if attempt >= max_attempts:
                    logger.warning(
                        "Telegram delivery attempts exhausted (%d/%d) for %s; final failure: %s",
                        attempt,
                        max_attempts,
                        alert_tag,
                        exc,
                    )
                    raise

                # 3. Calculate delay, log safe metadata, sleep, and increment attempt
                delay = self.calculate_delay(attempt - 1, exc)
                logger.info(
                    "Telegram delivery attempt %d/%d failed with %s for %s. Retrying in %.2fs: %s",
                    attempt,
                    max_attempts,
                    type(exc).__name__,
                    alert_tag,
                    delay,
                    exc,
                )
                self._sleep_fn(delay)
                attempt += 1

    def __repr__(self) -> str:
        """String representation of TelegramRetryPolicy."""
        return f"TelegramRetryPolicy(config={self._config!r})"


# ==============================================================================
# Telegram Delivery Client
# ==============================================================================

class TelegramClient:
    """Synchronous Telegram Bot API client for delivering plain-text alerts.

    Security & Reliability:
    - Uses HTTPS only for Telegram API communication.
    - Never logs, prints, or exposes the bot token in exceptions or URLs.
    - Omits parse_mode to ensure clean plain-text delivery without formatting vulnerabilities.
    - Disables automatic HTTP redirects to prevent leaking token-bearing URLs.
    - Supports dependency injection for requests.Session for isolated mock testing.
    - Operates as a safe no-op when notifications are disabled, validating messages without network calls.
    - Integrates bounded retries and exponential backoff via TelegramRetryPolicy.
    """

    def __init__(
        self,
        config: TelegramConfig | None = None,
        session: requests.Session | None = None,
        base_url: str = "https://api.telegram.org",
        retry_policy: TelegramRetryPolicy | None = None,
        sleep_fn: Callable[[float], None] | None = None,
        retry_config: TelegramRetryConfig | None = None,
        circuit_breaker: TelegramCircuitBreaker | None = None,
        circuit_breaker_config: TelegramCircuitBreakerConfig | None = None,
        clock_fn: Callable[[], float] | None = None,
    ) -> None:
        """Initialize Telegram client.

        Args:
            config: Optional TelegramConfig instance. Defaults to load_telegram_config().
            session: Optional requests.Session instance for transport injection.
            base_url: Telegram API base URL. Must start with 'https://'.
            retry_policy: Optional TelegramRetryPolicy instance for delivery retries.
            sleep_fn: Optional sleep callable override for retry backoff.
            retry_config: Optional TelegramRetryConfig instance to construct retry policy.
            circuit_breaker: Optional TelegramCircuitBreaker instance.
            circuit_breaker_config: Optional TelegramCircuitBreakerConfig instance.
            clock_fn: Optional injectable clock for circuit breaker cooldown calculations.

        Raises:
            TelegramConfigurationError: If base_url does not use HTTPS or config is invalid.
        """
        if not isinstance(base_url, str) or not base_url.lower().startswith("https://"):
            raise TelegramConfigurationError(
                f"base_url must use HTTPS protocol to protect credentials; got {base_url!r}."
            )
        self._base_url = base_url.rstrip("/")

        if config is not None:
            if not isinstance(config, TelegramConfig) and type(config).__name__ != "TelegramConfig":
                raise TelegramConfigurationError(
                    f"config must be an instance of TelegramConfig, got {type(config).__name__}."
                )
            self._config = config
        else:
            self._config = load_telegram_config()

        self._injected_session = session is not None
        self._session = session or requests.Session()

        if retry_policy is not None:
            if not isinstance(retry_policy, TelegramRetryPolicy):
                raise TelegramConfigurationError(
                    f"retry_policy must be an instance of TelegramRetryPolicy, got {type(retry_policy).__name__}."
                )
            self._retry_policy: TelegramRetryPolicy | None = retry_policy
        elif retry_config is not None:
            if not isinstance(retry_config, TelegramRetryConfig):
                raise TelegramConfigurationError(
                    f"retry_config must be an instance of TelegramRetryConfig, got {type(retry_config).__name__}."
                )
            sleeper = sleep_fn if sleep_fn is not None else time.sleep
            self._retry_policy = TelegramRetryPolicy(
                config=retry_config,
                sleep_fn=sleeper,
            )
        elif self._config.retry_config is not None:
            sleeper = sleep_fn if sleep_fn is not None else time.sleep
            self._retry_policy = TelegramRetryPolicy(
                config=self._config.retry_config,
                sleep_fn=sleeper,
            )
        elif sleep_fn is not None:
            self._retry_policy = TelegramRetryPolicy(sleep_fn=sleep_fn)
        else:
            self._retry_policy = None

        if circuit_breaker is not None:
            if not isinstance(circuit_breaker, TelegramCircuitBreaker) and type(circuit_breaker).__name__ not in ("TelegramCircuitBreaker", "MagicMock", "Mock"):
                raise TelegramConfigurationError(
                    f"circuit_breaker must be an instance of TelegramCircuitBreaker, got {type(circuit_breaker).__name__}."
                )
            self._circuit_breaker: TelegramCircuitBreaker | None = circuit_breaker
        elif circuit_breaker_config is not None:
            if not isinstance(circuit_breaker_config, TelegramCircuitBreakerConfig):
                raise TelegramConfigurationError(
                    f"circuit_breaker_config must be an instance of TelegramCircuitBreakerConfig, got {type(circuit_breaker_config).__name__}."
                )
            self._circuit_breaker = TelegramCircuitBreaker(config=circuit_breaker_config, clock_fn=clock_fn)
        elif self._config.circuit_breaker_config is not None:
            self._circuit_breaker = TelegramCircuitBreaker(config=self._config.circuit_breaker_config, clock_fn=clock_fn)
        else:
            self._circuit_breaker = TelegramCircuitBreaker(clock_fn=clock_fn)

    @property
    def config(self) -> TelegramConfig:
        """Return the immutable TelegramConfig instance."""
        return self._config

    @property
    def is_enabled(self) -> bool:
        """Return True if Telegram notifications are enabled."""
        return self._config.enabled

    @property
    def retry_policy(self) -> TelegramRetryPolicy | None:
        """Configured TelegramRetryPolicy instance, or None if retries are unmanaged."""
        return self._retry_policy

    @property
    def circuit_breaker(self) -> TelegramCircuitBreaker | None:
        """Configured TelegramCircuitBreaker instance."""
        return self._circuit_breaker

    def _send_message_single(self, text: str) -> dict[str, Any] | None:
        """Execute a single delivery attempt to the configured Telegram chat.

        Args:
            text: Non-empty plain-text message string within configured max length.

        Returns:
            Parsed JSON response dictionary from Telegram API on successful delivery,
            or None if Telegram notifications are disabled in configuration.

        Raises:
            ValidationError: If text is empty, not a string, or exceeds max_message_length.
            TelegramConfigurationError: If enabled is True but required credentials are missing.
            TelegramAuthError: If authentication fails (HTTP 401, 403).
            TelegramRateLimitError: If rate limit is hit (HTTP 429).
            TelegramServerError: If Telegram server encounters an error (HTTP 5xx).
            TelegramNetworkError: If network connectivity fails or request times out.
            TelegramAPIError: If Telegram API rejects request or response is malformed.
            TelegramDeliveryError: On other delivery failures or unexpected redirects.
        """
        # 1. Message validation (fails before any transport invocation or enabled check)
        if isinstance(text, bool) or not isinstance(text, str):
            raise ValidationError(
                f"Message text must be a string, got {type(text).__name__}."
            )
        if not text.strip():
            raise ValidationError("Message text cannot be empty or whitespace.")

        if len(text) > self._config.max_message_length:
            raise ValidationError(
                f"Message length ({len(text)}) exceeds configured maximum length "
                f"({self._config.max_message_length})."
            )

        # 2. Disabled check: return None safely without invoking network transport
        if not self._config.enabled:
            return None

        # 3. Credential validation for enabled state
        if not self._config.bot_token or not self._config.chat_id:
            raise TelegramConfigurationError(
                "Telegram notifications are enabled but bot_token or chat_id is missing."
            )

        # 4. Construct request: HTTPS endpoint & payload without parse_mode
        url = f"{self._base_url}/bot{self._config.bot_token}/sendMessage"
        payload = {
            "chat_id": self._config.chat_id,
            "text": text,
        }

        # 5. Dispatch HTTP request with safety guardrails
        try:
            response = self._session.post(
                url,
                json=payload,
                timeout=self._config.timeout_seconds,
                allow_redirects=False,
            )
        except requests.exceptions.Timeout as exc:
            sanitized = _sanitize_text(str(exc), self._config.bot_token)
            raise TelegramNetworkError(
                f"Request timed out while delivering Telegram message: {sanitized}"
            ) from None
        except requests.exceptions.ConnectionError as exc:
            sanitized = _sanitize_text(str(exc), self._config.bot_token)
            raise TelegramNetworkError(
                f"Connection error while delivering Telegram message: {sanitized}"
            ) from None
        except requests.exceptions.RequestException as exc:
            sanitized = _sanitize_text(str(exc), self._config.bot_token)
            raise TelegramNetworkError(
                f"Network failure while delivering Telegram message: {sanitized}"
            ) from None

        # 6. Parse and validate response
        return self._handle_response(response)

    def send_message(self, text: str) -> dict[str, Any] | None:
        """Send a plain-text message with circuit breaker check and bounded retries.

        Args:
            text: Non-empty plain-text message string within configured max length.

        Returns:
            Parsed JSON response dictionary from Telegram API on successful delivery,
            or None if Telegram notifications are disabled in configuration.

        Raises:
            ValidationError: If text is empty, not a string, or exceeds max_message_length.
            TelegramCircuitBreakerOpenError: If circuit breaker is OPEN.
            TelegramDeliveryError: On delivery failure after all retries are exhausted.
        """
        # Validate message format before checking enabled or breaker
        if isinstance(text, bool) or not isinstance(text, str):
            raise ValidationError(
                f"Message text must be a string, got {type(text).__name__}."
            )
        if not text.strip():
            raise ValidationError("Message text cannot be empty or whitespace.")

        if len(text) > self._config.max_message_length:
            raise ValidationError(
                f"Message length ({len(text)}) exceeds configured maximum length "
                f"({self._config.max_message_length})."
            )

        if not self._config.enabled:
            return None

        if self._circuit_breaker is not None:
            self._circuit_breaker.before_request()

        try:
            if self._retry_policy is not None:
                result = self._retry_policy.execute(
                    lambda: self._send_message_single(text),
                    alert_id=None,
                )
            else:
                result = self._send_message_single(text)
        except TelegramCircuitBreakerOpenError:
            raise
        except Exception as exc:
            if self._circuit_breaker is not None:
                self._circuit_breaker.record_failure(exc)
            raise

        if self._circuit_breaker is not None:
            self._circuit_breaker.record_success()

        return result

    def send_alert(
        self,
        alert: ScannerAlert,
        *,
        use_canonical_format: bool = False,
    ) -> dict[str, Any] | None:
        """Format and deliver a ScannerAlert as a plain-text Telegram message.

        Checks circuit breaker before network dispatch and applies bounded retries.

        Args:
            alert: Validated ScannerAlert instance.
            use_canonical_format: If True, formats using format_trade_setup_alert (canonical TradeSetup schema).
                If False, formats using legacy format_telegram_alert. Defaults to False.

        Returns:
            Parsed Telegram response dict on success, or None if notifications are disabled.

        Raises:
            ValidationError: If alert is invalid or formatting fails.
            TelegramCircuitBreakerOpenError: If circuit breaker is OPEN.
            TelegramDeliveryError: On final delivery failure after all retries are exhausted.
        """
        if use_canonical_format:
            message_text = format_trade_setup_alert(alert, max_length=self._config.max_message_length)
        else:
            message_text = format_telegram_alert(alert, max_length=self._config.max_message_length)

        if not self._config.enabled:
            return None

        if self._circuit_breaker is not None:
            self._circuit_breaker.before_request()

        try:
            if self._retry_policy is not None:
                result = self._retry_policy.execute(
                    lambda: self._send_message_single(message_text),
                    alert_id=alert.alert_id,
                )
            else:
                result = self._send_message_single(message_text)
        except TelegramCircuitBreakerOpenError:
            raise
        except Exception as exc:
            if self._circuit_breaker is not None:
                self._circuit_breaker.record_failure(exc)
            raise

        if self._circuit_breaker is not None:
            self._circuit_breaker.record_success()

        return result

    def send_trade_setup(self, setup: Any) -> dict[str, Any] | None:
        """Format and deliver a TradeSetup as a plain-text Telegram message.

        Checks circuit breaker before network dispatch and applies bounded retries.

        Args:
            setup: Validated TradeSetup or ScannerAlert instance.

        Returns:
            Parsed Telegram response dict on success, or None if notifications are disabled.

        Raises:
            ValidationError: If setup is invalid or formatting fails.
            TelegramCircuitBreakerOpenError: If circuit breaker is OPEN.
            TelegramDeliveryError: On final delivery failure after all retries are exhausted.
        """
        message_text = format_trade_setup_alert(setup, max_length=self._config.max_message_length)
        if not self._config.enabled:
            return None

        if self._circuit_breaker is not None:
            self._circuit_breaker.before_request()

        alert_id = getattr(setup, "setup_id", None) or getattr(setup, "alert_id", None)

        try:
            if self._retry_policy is not None:
                result = self._retry_policy.execute(
                    lambda: self._send_message_single(message_text),
                    alert_id=alert_id,
                )
            else:
                result = self._send_message_single(message_text)
        except TelegramCircuitBreakerOpenError:
            raise
        except Exception as exc:
            if self._circuit_breaker is not None:
                self._circuit_breaker.record_failure(exc)
            raise

        if self._circuit_breaker is not None:
            self._circuit_breaker.record_success()

        return result

    def get_updates(
        self,
        *,
        offset: int | None = None,
        limit: int = 100,
        timeout_seconds: int = 10,
        allowed_updates: Sequence[str] | None = None,
    ) -> list[dict[str, Any]]:
        """Retrieve incoming Telegram updates via long polling.

        Args:
            offset: Identifier of the first update to be returned.
                Must be greater by one than the highest among the identifiers of previously
                received updates to acknowledge previous updates.
            limit: Number of updates to be retrieved (1-100, default: 100).
            timeout_seconds: Timeout in seconds for long polling (0-50, default: 10).
            allowed_updates: Optional sequence of update types to receive.

        Returns:
            List of update dictionaries, or empty list if Telegram is disabled.

        Raises:
            ValidationError: If offset, limit, or timeout_seconds violate validation bounds.
            TelegramConfigurationError: If enabled is True but required credentials are missing.
            TelegramAuthError: If authentication fails (HTTP 401, 403).
            TelegramRateLimitError: If rate limit is exceeded (HTTP 429).
            TelegramNetworkError: If network connectivity fails or requests time out.
            TelegramAPIError: If Telegram API returns an error response.
        """
        if offset is not None:
            if isinstance(offset, bool) or not isinstance(offset, int) or offset < 0:
                raise ValidationError(f"offset must be a non-negative integer or None, got {offset!r}.")

        if isinstance(limit, bool) or not isinstance(limit, int) or not (1 <= limit <= 100):
            raise ValidationError(f"limit must be an integer between 1 and 100, got {limit!r}.")

        if isinstance(timeout_seconds, bool) or not isinstance(timeout_seconds, int) or not (0 <= timeout_seconds <= 50):
            raise ValidationError(f"timeout_seconds must be an integer between 0 and 50, got {timeout_seconds!r}.")

        if not self._config.enabled:
            return []

        if not self._config.bot_token:
            raise TelegramConfigurationError(
                "TELEGRAM_BOT_TOKEN is required when Telegram notifications are enabled."
            )

        url = f"{self._base_url}/bot{self._config.bot_token}/getUpdates"
        payload: dict[str, Any] = {
            "limit": limit,
            "timeout": timeout_seconds,
        }
        if offset is not None:
            payload["offset"] = offset
        if allowed_updates is not None:
            payload["allowed_updates"] = list(allowed_updates)

        # Allow bounded connection timeout and explicit read timeout for long-polling
        connect_timeout = min(5.0, self._config.timeout_seconds)
        read_timeout = max(self._config.timeout_seconds, float(timeout_seconds) + 5.0)

        try:
            response = self._session.post(
                url,
                json=payload,
                timeout=(connect_timeout, read_timeout),
                allow_redirects=False,
            )
        except requests.exceptions.ReadTimeout as exc:
            sanitized = _sanitize_text(str(exc), self._config.bot_token)
            raise TelegramTimeoutError(
                f"Read timed out while polling Telegram updates: {sanitized}"
            ) from None
        except requests.exceptions.ConnectTimeout as exc:
            sanitized = _sanitize_text(str(exc), self._config.bot_token)
            raise TelegramTimeoutError(
                f"Connection timed out while polling Telegram updates: {sanitized}"
            ) from None
        except requests.exceptions.ConnectionError as exc:
            sanitized = _sanitize_text(str(exc), self._config.bot_token)
            raise TelegramConnectionResetError(
                f"Connection reset or dropped while polling Telegram updates: {sanitized}"
            ) from None
        except requests.exceptions.Timeout as exc:
            sanitized = _sanitize_text(str(exc), self._config.bot_token)
            raise TelegramTimeoutError(
                f"Request timed out while polling Telegram updates: {sanitized}"
            ) from None
        except requests.exceptions.RequestException as exc:
            sanitized = _sanitize_text(str(exc), self._config.bot_token)
            raise TelegramNetworkError(
                f"Network failure while polling Telegram updates: {sanitized}"
            ) from None

        data = self._handle_response(response)
        raw_result = data.get("result", [])
        if not isinstance(raw_result, list):
            raise TelegramAPIError(
                f"Expected list for updates result, got {type(raw_result).__name__}."
            )
        return raw_result

    def get_webhook_info(self) -> dict[str, Any] | None:
        """Query getWebhookInfo to check current webhook status.

        Returns:
            Dictionary containing webhook info, or None if Telegram is disabled.

        Raises:
            TelegramConfigurationError: If enabled is True but bot_token is missing.
            TelegramDeliveryError: On communication failure.
        """
        if not self._config.enabled:
            return None

        if not self._config.bot_token:
            raise TelegramConfigurationError(
                "TELEGRAM_BOT_TOKEN is required when Telegram notifications are enabled."
            )

        url = f"{self._base_url}/bot{self._config.bot_token}/getWebhookInfo"
        try:
            response = self._session.get(
                url,
                timeout=self._config.timeout_seconds,
                allow_redirects=False,
            )
        except requests.exceptions.Timeout as exc:
            sanitized = _sanitize_text(str(exc), self._config.bot_token)
            raise TelegramNetworkError(
                f"Request timed out while querying webhook info: {sanitized}"
            ) from None
        except requests.exceptions.ConnectionError as exc:
            sanitized = _sanitize_text(str(exc), self._config.bot_token)
            raise TelegramNetworkError(
                f"Connection error while querying webhook info: {sanitized}"
            ) from None
        except requests.exceptions.RequestException as exc:
            sanitized = _sanitize_text(str(exc), self._config.bot_token)
            raise TelegramNetworkError(
                f"Network failure while querying webhook info: {sanitized}"
            ) from None

        data = self._handle_response(response)
        result = data.get("result", {})
        if isinstance(result, dict):
            return result
        return {}

    def _handle_response(self, response: requests.Response) -> dict[str, Any]:
        """Inspect HTTP response status and Telegram JSON envelope.

        Args:
            response: requests.Response object.

        Returns:
            Parsed JSON dict with 'ok': True.

        Raises:
            TelegramDeliveryError: If redirect is attempted or response indicates failure.
        """
        # Redirect detection: prevent credential leakage to another endpoint
        if response.is_redirect or 300 <= response.status_code < 400:
            raise TelegramDeliveryError(
                f"Telegram API returned unexpected redirect (HTTP {response.status_code}). "
                "Redirects are prohibited to prevent credential exposure.",
                status_code=response.status_code,
            )

        # Parse JSON payload
        try:
            data = response.json()
        except (ValueError, requests.exceptions.JSONDecodeError):
            sanitized_body = _sanitize_text(response.text[:200], self._config.bot_token) if response.text else ""
            if response.status_code >= 500:
                raise TelegramServerError(
                    f"Telegram server error (HTTP {response.status_code}) with non-JSON response: {sanitized_body}",
                    status_code=response.status_code,
                )
            raise TelegramAPIError(
                f"Invalid JSON response received from Telegram API (HTTP {response.status_code}): {sanitized_body}",
                status_code=response.status_code,
            )

        if not isinstance(data, dict):
            raise TelegramAPIError(
                f"Malformed Telegram response shape: expected JSON object, got {type(data).__name__}.",
                status_code=response.status_code,
            )

        ok = data.get("ok")
        if ok is not True:
            # Telegram rejected the request
            raw_code = data.get("error_code")
            error_code = raw_code if isinstance(raw_code, int) else response.status_code
            description = _sanitize_text(
                str(data.get("description", "Telegram API request failed")),
                self._config.bot_token,
            )
            params = data.get("parameters") if isinstance(data.get("parameters"), dict) else {}
            retry_after = params.get("retry_after") if isinstance(params.get("retry_after"), (int, float)) else None

            status = response.status_code
            if status in (401, 403) or error_code in (401, 403):
                raise TelegramAuthError(
                    f"Telegram authentication failure (HTTP {status}, error {error_code}): {description}",
                    status_code=status,
                    error_code=error_code,
                    description=description,
                )
            if status == 429 or error_code == 429:
                msg = f"Telegram rate limit exceeded (HTTP {status}, error {error_code}): {description}"
                if retry_after is not None:
                    msg += f" (retry after {retry_after}s)"
                raise TelegramRateLimitError(
                    msg,
                    status_code=status,
                    error_code=error_code,
                    description=description,
                    retry_after=int(retry_after) if retry_after is not None else None,
                )
            if status >= 500 or (error_code and error_code >= 500):
                raise TelegramServerError(
                    f"Telegram server error (HTTP {status}, error {error_code}): {description}",
                    status_code=status,
                    error_code=error_code,
                    description=description,
                )
            raise TelegramAPIError(
                f"Telegram API request failed (HTTP {status}, error {error_code}): {description}",
                status_code=status,
                error_code=error_code,
                description=description,
            )

        # Even if ok is True, check for unexpected 4xx/5xx HTTP codes
        if response.status_code >= 400:
            if response.status_code >= 500:
                raise TelegramServerError(
                    f"Telegram server error (HTTP {response.status_code}).",
                    status_code=response.status_code,
                )
            raise TelegramAPIError(
                f"Telegram request failed with HTTP {response.status_code}.",
                status_code=response.status_code,
            )

        return data

    def close(self) -> None:
        """Close the underlying HTTP session if owned internally."""
        if not self._injected_session and self._session is not None:
            self._session.close()

    def __enter__(self) -> TelegramClient:
        """Enter context manager."""
        return self

    def __exit__(self, *args: Any) -> None:
        """Exit context manager, closing internal session."""
        self.close()

    def __repr__(self) -> str:
        """Masked string representation of TelegramClient."""
        cfg = getattr(self, "_config", None)
        base = getattr(self, "_base_url", "https://api.telegram.org")
        policy = getattr(self, "_retry_policy", None)
        breaker = getattr(self, "_circuit_breaker", None)
        return (
            f"TelegramClient(config={cfg!r}, base_url={base!r}, "
            f"retry_policy={policy!r}, circuit_breaker={breaker!r})"
        )
