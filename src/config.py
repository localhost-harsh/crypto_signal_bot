"""Application configuration module.

Loads environment settings and provides validated defaults for the
Crypto Signal Bot foundation.
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from dotenv import load_dotenv

# Root directory of the repository
ROOT_DIR = Path(__file__).resolve().parent.parent

# Load local .env if present
load_dotenv(ROOT_DIR / ".env")

# Forbidden private exchange credentials that must NEVER be present
FORBIDDEN_CREDENTIAL_KEYS: tuple[str, ...] = (
    "BINANCE_API_KEY",
    "BINANCE_API_SECRET",
)

# Supported log levels validated against standard Python logging levels
VALID_LOG_LEVELS: tuple[str, ...] = (
    "DEBUG",
    "INFO",
    "WARNING",
    "ERROR",
    "CRITICAL",
)

# Supported log formats
VALID_LOG_FORMATS: tuple[str, ...] = (
    "console",
    "json",
)

# Supported market data operational modes
VALID_MARKET_DATA_MODES: tuple[str, ...] = (
    "REST_ONLY",
    "WS_SHADOW",
    "WS_PRIMARY_WITH_REST_FALLBACK",
)


def check_forbidden_credentials(env: Mapping[str, str] | None = None) -> None:
    """Check environment variables for forbidden private exchange credentials.

    The bot operates strictly on public market data and paper trading.
    Private exchange API keys and secrets are prohibited to prevent
    accidental credential exposure or unauthorized trading capabilities.

    Args:
        env: Optional mapping of environment variables. If None, os.environ is used.

    Raises:
        ValueError: If any forbidden private exchange credential is present and non-empty.
    """
    source_env = env if env is not None else os.environ
    for key in FORBIDDEN_CREDENTIAL_KEYS:
        val = source_env.get(key)
        if val is not None and val.strip():
            raise ValueError(
                f"Safety Violation: Forbidden private credential '{key}' detected in environment. "
                "The bot operates exclusively on public market data and simulated paper trading; "
                "private exchange credentials are strictly prohibited."
            )


@dataclass(frozen=True)
class AppConfig:
    """Immutable application configuration settings."""

    app_env: str = field(
        default_factory=lambda: os.getenv("APP_ENV", "development").strip().lower()
    )
    log_level: str = field(
        default_factory=lambda: os.getenv("LOG_LEVEL", "INFO").strip().upper()
    )
    log_format: str = field(
        default_factory=lambda: os.getenv("LOG_FORMAT", "console").strip().lower()
    )
    binance_public_base_url: str = field(
        default_factory=lambda: os.getenv(
            "BINANCE_PUBLIC_BASE_URL", "https://api.binance.com"
        ).strip().rstrip("/")
    )
    binance_request_timeout_seconds: float = field(
        default_factory=lambda: float(
            os.getenv("BINANCE_REQUEST_TIMEOUT_SECONDS", "10.0")
        )
    )
    default_symbols: tuple[str, ...] = field(
        default_factory=lambda: tuple(
            sym.strip().upper()
            for sym in os.getenv("DEFAULT_SYMBOLS", "BTCUSDT,ETHUSDT").split(",")
            if sym.strip()
        )
    )
    default_interval: str = field(
        default_factory=lambda: os.getenv("DEFAULT_INTERVAL", "1h").strip()
    )
    default_candle_limit: int = field(
        default_factory=lambda: int(os.getenv("DEFAULT_CANDLE_LIMIT", "100"))
    )
    paper_trading_enabled: bool = field(
        default_factory=lambda: os.getenv("PAPER_TRADING_ENABLED", "true")
        .strip()
        .lower()
        in ("1", "true", "yes", "on")
    )
    initial_paper_balance: float = field(
        default_factory=lambda: float(os.getenv("INITIAL_PAPER_BALANCE", "10000.0"))
    )
    base_currency: str = field(
        default_factory=lambda: os.getenv("BASE_CURRENCY", "USDT").strip().upper()
    )
    market_data_cache_enabled: bool = field(
        default_factory=lambda: os.getenv("MARKET_DATA_CACHE_ENABLED", "true")
        .strip()
        .lower()
        in ("1", "true", "yes", "on")
    )
    market_data_cache_ttl_seconds: float = field(
        default_factory=lambda: float(
            os.getenv("MARKET_DATA_CACHE_TTL_SECONDS", "60.0")
        )
    )
    market_data_cache_max_entries: int = field(
        default_factory=lambda: int(
            os.getenv("MARKET_DATA_CACHE_MAX_ENTRIES", "100")
        )
    )
    market_data_freshness_max_age_seconds: float = field(
        default_factory=lambda: float(
            os.getenv("MARKET_DATA_FRESHNESS_MAX_AGE_SECONDS", "300.0")
        )
    )
    scanner_state_file_path: str | None = field(
        default_factory=lambda: os.getenv("SCANNER_STATE_FILE_PATH", "").strip() or None
    )
    market_discovery_enabled: bool = field(
        default_factory=lambda: os.getenv("MARKET_DISCOVERY_ENABLED", "true")
        .strip()
        .lower()
        in ("1", "true", "yes", "on")
    )
    discovery_selection_mode: str = field(
        default_factory=lambda: os.getenv("DISCOVERY_SELECTION_MODE", "random").strip().lower()
    )
    discovery_selection_count: int = field(
        default_factory=lambda: int(os.getenv("DISCOVERY_SELECTION_COUNT", "1"))
    )
    discovery_quote_asset: str = field(
        default_factory=lambda: os.getenv("DISCOVERY_QUOTE_ASSET", "USDT").strip().upper()
    )
    discovery_min_24h_volume: float = field(
        default_factory=lambda: float(os.getenv("DISCOVERY_MIN_24H_VOLUME", "100000.0"))
    )
    discovery_refresh_interval_seconds: float = field(
        default_factory=lambda: float(os.getenv("DISCOVERY_REFRESH_INTERVAL_SECONDS", "3600.0"))
    )
    discovery_batch_size: int = field(
        default_factory=lambda: int(os.getenv("DISCOVERY_BATCH_SIZE", "50"))
    )
    discovery_exclude_leveraged: bool = field(
        default_factory=lambda: os.getenv("DISCOVERY_EXCLUDE_LEVERAGED", "true")
        .strip()
        .lower()
        in ("1", "true", "yes", "on")
    )
    discovery_exclude_stablecoins: bool = field(
        default_factory=lambda: os.getenv("DISCOVERY_EXCLUDE_STABLECOINS", "true")
        .strip()
        .lower()
        in ("1", "true", "yes", "on")
    )
    scan_interval_seconds: float = field(
        default_factory=lambda: float(os.getenv("SCAN_INTERVAL_SECONDS", "300.0"))
    )
    alert_throttle_limit: int = field(
        default_factory=lambda: int(os.getenv("ALERT_THROTTLE_LIMIT", "15"))
    )
    trade_plan_stop_loss_multiplier: float = field(
        default_factory=lambda: float(os.getenv("TRADE_PLAN_STOP_LOSS_MULTIPLIER", "1.5"))
    )
    trade_plan_tp1_multiplier: float = field(
        default_factory=lambda: float(os.getenv("TRADE_PLAN_TP1_MULTIPLIER", "1.0"))
    )
    trade_plan_tp2_multiplier: float = field(
        default_factory=lambda: float(os.getenv("TRADE_PLAN_TP2_MULTIPLIER", "2.0"))
    )
    trade_plan_tp3_multiplier: float = field(
        default_factory=lambda: float(os.getenv("TRADE_PLAN_TP3_MULTIPLIER", "3.0"))
    )
    market_data_mode: str = field(
        default_factory=lambda: os.getenv("MARKET_DATA_MODE", "WS_PRIMARY_WITH_REST_FALLBACK").strip().upper()
    )
    websocket_enabled: bool = field(
        default_factory=lambda: os.getenv("WEBSOCKET_ENABLED", "true")
        .strip()
        .lower()
        in ("1", "true", "yes", "on")
    )
    ws_max_buffer_capacity: int = field(
        default_factory=lambda: int(os.getenv("WS_MAX_BUFFER_CAPACITY", "500"))
    )
    ws_queue_maxsize: int = field(
        default_factory=lambda: int(os.getenv("WS_QUEUE_MAXSIZE", "1000"))
    )
    ws_max_reconnect_attempts: int = field(
        default_factory=lambda: int(os.getenv("WS_MAX_RECONNECT_ATTEMPTS", "10"))
    )
    ws_heartbeat_interval_seconds: float = field(
        default_factory=lambda: float(os.getenv("WS_HEARTBEAT_INTERVAL_SECONDS", "30.0"))
    )
    ws_idle_timeout_seconds: float = field(
        default_factory=lambda: float(os.getenv("WS_IDLE_TIMEOUT_SECONDS", "60.0"))
    )
    ws_rest_recovery_timeout_seconds: float = field(
        default_factory=lambda: float(os.getenv("WS_REST_RECOVERY_TIMEOUT_SECONDS", "10.0"))
    )
    ws_rest_recovery_max_candles: int = field(
        default_factory=lambda: int(os.getenv("WS_REST_RECOVERY_MAX_CANDLES", "1000"))
    )

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> AppConfig:
        """Instantiate AppConfig from a provided environment mapping or os.environ."""
        source_env = env if env is not None else os.environ
        return cls(
            app_env=source_env.get("APP_ENV", "development").strip().lower(),
            log_level=source_env.get("LOG_LEVEL", "INFO").strip().upper(),
            log_format=source_env.get("LOG_FORMAT", "console").strip().lower(),
            binance_public_base_url=source_env.get(
                "BINANCE_PUBLIC_BASE_URL", "https://api.binance.com"
            ).strip().rstrip("/"),
            binance_request_timeout_seconds=float(
                source_env.get("BINANCE_REQUEST_TIMEOUT_SECONDS", "10.0")
            ),
            default_symbols=tuple(
                sym.strip().upper()
                for sym in source_env.get("DEFAULT_SYMBOLS", "BTCUSDT,ETHUSDT").split(",")
                if sym.strip()
            ),
            default_interval=source_env.get("DEFAULT_INTERVAL", "1h").strip(),
            default_candle_limit=int(source_env.get("DEFAULT_CANDLE_LIMIT", "100")),
            paper_trading_enabled=source_env.get("PAPER_TRADING_ENABLED", "true")
            .strip()
            .lower()
            in ("1", "true", "yes", "on"),
            initial_paper_balance=float(
                source_env.get("INITIAL_PAPER_BALANCE", "10000.0")
            ),
            base_currency=source_env.get("BASE_CURRENCY", "USDT").strip().upper(),
            market_data_cache_enabled=source_env.get("MARKET_DATA_CACHE_ENABLED", "true")
            .strip()
            .lower()
            in ("1", "true", "yes", "on"),
            market_data_cache_ttl_seconds=float(
                source_env.get("MARKET_DATA_CACHE_TTL_SECONDS", "60.0")
            ),
            market_data_cache_max_entries=int(
                source_env.get("MARKET_DATA_CACHE_MAX_ENTRIES", "100")
            ),
            market_data_freshness_max_age_seconds=float(
                source_env.get("MARKET_DATA_FRESHNESS_MAX_AGE_SECONDS", "300.0")
            ),
            scanner_state_file_path=(
                source_env.get("SCANNER_STATE_FILE_PATH", "").strip() or None
            ),
            market_discovery_enabled=source_env.get("MARKET_DISCOVERY_ENABLED", "true")
            .strip()
            .lower()
            in ("1", "true", "yes", "on"),
            discovery_selection_mode=source_env.get("DISCOVERY_SELECTION_MODE", "random").strip().lower(),
            discovery_selection_count=int(source_env.get("DISCOVERY_SELECTION_COUNT", "1")),
            discovery_quote_asset=source_env.get("DISCOVERY_QUOTE_ASSET", "USDT").strip().upper(),
            discovery_min_24h_volume=float(source_env.get("DISCOVERY_MIN_24H_VOLUME", "100000.0")),
            discovery_refresh_interval_seconds=float(
                source_env.get("DISCOVERY_REFRESH_INTERVAL_SECONDS", "3600.0")
            ),
            discovery_batch_size=int(source_env.get("DISCOVERY_BATCH_SIZE", "50")),
            discovery_exclude_leveraged=source_env.get("DISCOVERY_EXCLUDE_LEVERAGED", "true")
            .strip()
            .lower()
            in ("1", "true", "yes", "on"),
            discovery_exclude_stablecoins=source_env.get("DISCOVERY_EXCLUDE_STABLECOINS", "true")
            .strip()
            .lower()
            in ("1", "true", "yes", "on"),
            scan_interval_seconds=float(source_env.get("SCAN_INTERVAL_SECONDS", "300.0")),
            alert_throttle_limit=int(source_env.get("ALERT_THROTTLE_LIMIT", "15")),
            trade_plan_stop_loss_multiplier=float(source_env.get("TRADE_PLAN_STOP_LOSS_MULTIPLIER", "1.5")),
            trade_plan_tp1_multiplier=float(source_env.get("TRADE_PLAN_TP1_MULTIPLIER", "1.0")),
            trade_plan_tp2_multiplier=float(source_env.get("TRADE_PLAN_TP2_MULTIPLIER", "2.0")),
            trade_plan_tp3_multiplier=float(source_env.get("TRADE_PLAN_TP3_MULTIPLIER", "3.0")),
            market_data_mode=source_env.get("MARKET_DATA_MODE", "WS_PRIMARY_WITH_REST_FALLBACK").strip().upper(),
            websocket_enabled=source_env.get("WEBSOCKET_ENABLED", "true")
            .strip()
            .lower()
            in ("1", "true", "yes", "on"),
            ws_max_buffer_capacity=int(source_env.get("WS_MAX_BUFFER_CAPACITY", "500")),
            ws_queue_maxsize=int(source_env.get("WS_QUEUE_MAXSIZE", "1000")),
            ws_max_reconnect_attempts=int(source_env.get("WS_MAX_RECONNECT_ATTEMPTS", "10")),
            ws_heartbeat_interval_seconds=float(source_env.get("WS_HEARTBEAT_INTERVAL_SECONDS", "30.0")),
            ws_idle_timeout_seconds=float(source_env.get("WS_IDLE_TIMEOUT_SECONDS", "60.0")),
            ws_rest_recovery_timeout_seconds=float(source_env.get("WS_REST_RECOVERY_TIMEOUT_SECONDS", "10.0")),
            ws_rest_recovery_max_candles=int(source_env.get("WS_REST_RECOVERY_MAX_CANDLES", "1000")),
        )

    def validate(self, env: Mapping[str, str] | None = None) -> None:
        """Validate safety constraints and configuration parameters."""
        check_forbidden_credentials(env=env)
        if self.log_level not in VALID_LOG_LEVELS:
            raise ValueError(
                f"Invalid LOG_LEVEL: '{self.log_level}'. Must be one of {VALID_LOG_LEVELS}."
            )
        if self.log_format not in VALID_LOG_FORMATS:
            raise ValueError(
                f"Invalid LOG_FORMAT: '{self.log_format}'. Must be one of {VALID_LOG_FORMATS}."
            )
        if not self.binance_public_base_url.startswith(("http://", "https://")):
            raise ValueError(
                f"Invalid BINANCE_PUBLIC_BASE_URL: '{self.binance_public_base_url}'. Must be HTTP/HTTPS."
            )
        if self.binance_request_timeout_seconds <= 0:
            raise ValueError("BINANCE_REQUEST_TIMEOUT_SECONDS must be greater than zero.")
        if not self.default_symbols:
            raise ValueError("DEFAULT_SYMBOLS must contain at least one valid crypto symbol.")
        if not self.default_interval:
            raise ValueError("DEFAULT_INTERVAL must not be empty.")
        if not (1 <= self.default_candle_limit <= 1000):
            raise ValueError("DEFAULT_CANDLE_LIMIT must be between 1 and 1000.")
        if self.market_data_cache_ttl_seconds <= 0:
            raise ValueError("MARKET_DATA_CACHE_TTL_SECONDS must be greater than zero.")
        if self.market_data_cache_max_entries <= 0:
            raise ValueError("MARKET_DATA_CACHE_MAX_ENTRIES must be greater than zero.")
        if self.market_data_freshness_max_age_seconds <= 0:
            raise ValueError("MARKET_DATA_FRESHNESS_MAX_AGE_SECONDS must be greater than zero.")
        if self.initial_paper_balance <= 0:
            raise ValueError("INITIAL_PAPER_BALANCE must be greater than zero.")
        if not self.paper_trading_enabled:
            raise ValueError(
                "Safety Violation: PAPER_TRADING_ENABLED must be True. Live trading is strictly prohibited."
            )
        if self.scanner_state_file_path is not None:
            if not isinstance(self.scanner_state_file_path, str) or not self.scanner_state_file_path.strip():
                raise ValueError("SCANNER_STATE_FILE_PATH must be a non-empty string if configured.")
        if self.discovery_min_24h_volume < 0:
            raise ValueError("DISCOVERY_MIN_24H_VOLUME must be non-negative.")
        if self.discovery_refresh_interval_seconds <= 0:
            raise ValueError("DISCOVERY_REFRESH_INTERVAL_SECONDS must be greater than zero.")
        if self.discovery_batch_size <= 0:
            raise ValueError("DISCOVERY_BATCH_SIZE must be greater than zero.")
        if self.scan_interval_seconds <= 0:
            raise ValueError("SCAN_INTERVAL_SECONDS must be greater than zero.")
        if self.alert_throttle_limit <= 0:
            raise ValueError("ALERT_THROTTLE_LIMIT must be greater than zero.")
        if self.trade_plan_stop_loss_multiplier <= 0:
            raise ValueError("TRADE_PLAN_STOP_LOSS_MULTIPLIER must be greater than zero.")
        if self.trade_plan_tp1_multiplier <= 0:
            raise ValueError("TRADE_PLAN_TP1_MULTIPLIER must be greater than zero.")
        if self.trade_plan_tp2_multiplier <= self.trade_plan_tp1_multiplier:
            raise ValueError("TRADE_PLAN_TP2_MULTIPLIER must be strictly greater than TRADE_PLAN_TP1_MULTIPLIER.")
        if self.trade_plan_tp3_multiplier <= self.trade_plan_tp2_multiplier:
            raise ValueError("TRADE_PLAN_TP3_MULTIPLIER must be strictly greater than TRADE_PLAN_TP2_MULTIPLIER.")
        if self.market_data_mode not in VALID_MARKET_DATA_MODES:
            raise ValueError(
                f"Invalid MARKET_DATA_MODE: '{self.market_data_mode}'. Must be one of {VALID_MARKET_DATA_MODES}."
            )
        if self.market_data_mode == "WS_PRIMARY_WITH_REST_FALLBACK" and not self.websocket_enabled:
            raise ValueError(
                "Safety Violation: WEBSOCKET_ENABLED must be True when MARKET_DATA_MODE is 'WS_PRIMARY_WITH_REST_FALLBACK'."
            )
        if self.ws_max_buffer_capacity <= 0:
            raise ValueError("WS_MAX_BUFFER_CAPACITY must be greater than zero.")
        if self.ws_queue_maxsize <= 0:
            raise ValueError("WS_QUEUE_MAXSIZE must be greater than zero.")
        if self.ws_max_reconnect_attempts <= 0:
            raise ValueError("WS_MAX_RECONNECT_ATTEMPTS must be greater than zero.")
        if self.ws_heartbeat_interval_seconds <= 0:
            raise ValueError("WS_HEARTBEAT_INTERVAL_SECONDS must be greater than zero.")
        if self.ws_idle_timeout_seconds <= 0:
            raise ValueError("WS_IDLE_TIMEOUT_SECONDS must be greater than zero.")
        if self.ws_rest_recovery_timeout_seconds <= 0:
            raise ValueError("WS_REST_RECOVERY_TIMEOUT_SECONDS must be greater than zero.")
        if self.ws_rest_recovery_max_candles <= 0:
            raise ValueError("WS_REST_RECOVERY_MAX_CANDLES must be greater than zero.")

    def to_dict(self) -> dict[str, Any]:
        """Convert configuration settings to a dictionary."""
        return {
            "app_env": self.app_env,
            "log_level": self.log_level,
            "log_format": self.log_format,
            "binance_public_base_url": self.binance_public_base_url,
            "binance_request_timeout_seconds": self.binance_request_timeout_seconds,
            "default_symbols": list(self.default_symbols),
            "default_interval": self.default_interval,
            "default_candle_limit": self.default_candle_limit,
            "paper_trading_enabled": self.paper_trading_enabled,
            "initial_paper_balance": self.initial_paper_balance,
            "base_currency": self.base_currency,
            "market_data_cache_enabled": self.market_data_cache_enabled,
            "market_data_cache_ttl_seconds": self.market_data_cache_ttl_seconds,
            "market_data_cache_max_entries": self.market_data_cache_max_entries,
            "market_data_freshness_max_age_seconds": self.market_data_freshness_max_age_seconds,
            "scanner_state_file_path": self.scanner_state_file_path,
            "market_discovery_enabled": self.market_discovery_enabled,
            "discovery_quote_asset": self.discovery_quote_asset,
            "discovery_min_24h_volume": self.discovery_min_24h_volume,
            "discovery_refresh_interval_seconds": self.discovery_refresh_interval_seconds,
            "discovery_batch_size": self.discovery_batch_size,
            "discovery_exclude_leveraged": self.discovery_exclude_leveraged,
            "discovery_exclude_stablecoins": self.discovery_exclude_stablecoins,
            "scan_interval_seconds": self.scan_interval_seconds,
            "alert_throttle_limit": self.alert_throttle_limit,
            "trade_plan_stop_loss_multiplier": self.trade_plan_stop_loss_multiplier,
            "trade_plan_tp1_multiplier": self.trade_plan_tp1_multiplier,
            "trade_plan_tp2_multiplier": self.trade_plan_tp2_multiplier,
            "trade_plan_tp3_multiplier": self.trade_plan_tp3_multiplier,
            "market_data_mode": self.market_data_mode,
            "websocket_enabled": self.websocket_enabled,
            "ws_max_buffer_capacity": self.ws_max_buffer_capacity,
            "ws_queue_maxsize": self.ws_queue_maxsize,
            "ws_max_reconnect_attempts": self.ws_max_reconnect_attempts,
            "ws_heartbeat_interval_seconds": self.ws_heartbeat_interval_seconds,
            "ws_idle_timeout_seconds": self.ws_idle_timeout_seconds,
            "ws_rest_recovery_timeout_seconds": self.ws_rest_recovery_timeout_seconds,
            "ws_rest_recovery_max_candles": self.ws_rest_recovery_max_candles,
        }

    def to_safe_dict(self) -> dict[str, Any]:
        """Convert configuration settings to a dictionary safe for serialization and logging."""
        return self.to_dict()


def load_config(env: Mapping[str, str] | None = None) -> AppConfig:
    """Instantiate and validate application configuration.

    Args:
        env: Optional environment mapping. If omitted, os.environ is used.

    Returns:
        Validated AppConfig instance.

    Raises:
        ValueError: If configuration values or safety guardrails are violated.
    """
    config = AppConfig.from_env(env=env)
    config.validate(env=env)
    return config
