"""Application configuration module.

Loads environment settings and provides validated defaults for the
Crypto Signal Bot foundation.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path
from dotenv import load_dotenv

# Root directory of the repository
ROOT_DIR = Path(__file__).resolve().parent.parent

# Load local .env if present
load_dotenv(ROOT_DIR / ".env")


@dataclass(frozen=True)
class AppConfig:
    """Immutable application configuration settings."""

    app_env: str = field(
        default_factory=lambda: os.getenv("APP_ENV", "development").strip().lower()
    )
    log_level: str = field(
        default_factory=lambda: os.getenv("LOG_LEVEL", "INFO").strip().upper()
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

    def validate(self) -> None:
        """Validate safety constraints and configuration parameters."""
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


def load_config() -> AppConfig:
    """Instantiate and validate application configuration."""
    config = AppConfig()
    config.validate()
    return config
