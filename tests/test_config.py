"""Tests for project configuration and safety defaults."""

from pathlib import Path
import pytest
from src.config import (
    FORBIDDEN_CREDENTIAL_KEYS,
    VALID_LOG_FORMATS,
    VALID_LOG_LEVELS,
    AppConfig,
    check_forbidden_credentials,
    load_config,
    ROOT_DIR,
)
from src.telegram_notifier import TelegramConfig, TelegramRetryConfig


def test_default_config_loads_safely():
    """Verify that default configuration adheres to paper-trading boundaries."""
    config = AppConfig()
    config.validate()

    assert config.paper_trading_enabled is True
    assert config.initial_paper_balance == 10000.0
    assert config.base_currency == "USDT"
    assert config.binance_public_base_url == "https://api.binance.com"
    assert config.binance_request_timeout_seconds == 10.0
    assert "BTCUSDT" in config.default_symbols
    assert "ETHUSDT" in config.default_symbols
    assert config.default_interval == "1h"
    assert config.default_candle_limit == 100
    assert config.market_data_cache_enabled is True
    assert config.market_data_cache_ttl_seconds == 60.0
    assert config.market_data_cache_max_entries == 100
    assert config.market_data_freshness_max_age_seconds == 300.0


def test_custom_environment_overrides(monkeypatch):
    """Verify that custom environment variables override defaults correctly."""
    monkeypatch.setenv("APP_ENV", "production-sim")
    monkeypatch.setenv("LOG_LEVEL", "DEBUG")
    monkeypatch.setenv("BINANCE_PUBLIC_BASE_URL", "https://api1.binance.com")
    monkeypatch.setenv("BINANCE_REQUEST_TIMEOUT_SECONDS", "5.5")
    monkeypatch.setenv("DEFAULT_SYMBOLS", "SOLUSDT,ADAUSDT")
    monkeypatch.setenv("INITIAL_PAPER_BALANCE", "50000.5")
    monkeypatch.setenv("DEFAULT_INTERVAL", "4h")
    monkeypatch.setenv("DEFAULT_CANDLE_LIMIT", "250")
    monkeypatch.setenv("MARKET_DATA_CACHE_ENABLED", "false")
    monkeypatch.setenv("MARKET_DATA_CACHE_TTL_SECONDS", "120.0")
    monkeypatch.setenv("MARKET_DATA_CACHE_MAX_ENTRIES", "500")
    monkeypatch.setenv("MARKET_DATA_FRESHNESS_MAX_AGE_SECONDS", "600.0")

    config = load_config()

    assert config.app_env == "production-sim"
    assert config.log_level == "DEBUG"
    assert config.binance_public_base_url == "https://api1.binance.com"
    assert config.binance_request_timeout_seconds == 5.5
    assert config.default_symbols == ("SOLUSDT", "ADAUSDT")
    assert config.initial_paper_balance == 50000.5
    assert config.default_interval == "4h"
    assert config.default_candle_limit == 250
    assert config.market_data_cache_enabled is False
    assert config.market_data_cache_ttl_seconds == 120.0
    assert config.market_data_cache_max_entries == 500
    assert config.market_data_freshness_max_age_seconds == 600.0



def test_safety_guardrail_prevents_disabling_paper_trading(monkeypatch):
    """Enforce that attempting to disable paper trading triggers a safety violation."""
    monkeypatch.setenv("PAPER_TRADING_ENABLED", "false")

    with pytest.raises(ValueError, match="Safety Violation: PAPER_TRADING_ENABLED must be True"):
        load_config()


def test_invalid_balance_raises_error(monkeypatch):
    """Ensure negative balance fails validation."""
    monkeypatch.setenv("INITIAL_PAPER_BALANCE", "-100.0")

    with pytest.raises(ValueError, match="INITIAL_PAPER_BALANCE must be greater than zero"):
        load_config()


def test_zero_balance_raises_error(monkeypatch):
    """Ensure zero initial balance fails validation."""
    monkeypatch.setenv("INITIAL_PAPER_BALANCE", "0.0")

    with pytest.raises(ValueError, match="INITIAL_PAPER_BALANCE must be greater than zero"):
        load_config()


def test_non_numeric_balance_raises_error(monkeypatch):
    """Ensure non-numeric string balance fails conversion."""
    monkeypatch.setenv("INITIAL_PAPER_BALANCE", "invalid_amount")

    with pytest.raises(ValueError):
        load_config()


def test_invalid_timeout_raises_error(monkeypatch):
    """Ensure non-positive timeout fails validation."""
    monkeypatch.setenv("BINANCE_REQUEST_TIMEOUT_SECONDS", "-5.0")

    with pytest.raises(ValueError, match="BINANCE_REQUEST_TIMEOUT_SECONDS must be greater than zero"):
        load_config()


@pytest.mark.parametrize("invalid_limit", ["0", "-10", "1001", "5000"])
def test_invalid_candle_limit_raises_error(monkeypatch, invalid_limit):
    """Ensure out-of-range candle limits fail validation."""
    monkeypatch.setenv("DEFAULT_CANDLE_LIMIT", invalid_limit)

    with pytest.raises(ValueError, match="DEFAULT_CANDLE_LIMIT must be between 1 and 1000"):
        load_config()


def test_invalid_cache_settings_raise_error(monkeypatch):
    """Ensure non-positive cache TTL or capacity fails validation."""
    monkeypatch.setenv("MARKET_DATA_CACHE_TTL_SECONDS", "-1.0")
    with pytest.raises(ValueError, match="MARKET_DATA_CACHE_TTL_SECONDS must be greater than zero"):
        load_config()

    monkeypatch.setenv("MARKET_DATA_CACHE_TTL_SECONDS", "60.0")
    monkeypatch.setenv("MARKET_DATA_CACHE_MAX_ENTRIES", "0")
    with pytest.raises(ValueError, match="MARKET_DATA_CACHE_MAX_ENTRIES must be greater than zero"):
        load_config()


def test_invalid_freshness_settings_raise_error(monkeypatch):
    """Ensure non-positive freshness threshold fails validation."""
    monkeypatch.setenv("MARKET_DATA_FRESHNESS_MAX_AGE_SECONDS", "0")
    with pytest.raises(ValueError, match="MARKET_DATA_FRESHNESS_MAX_AGE_SECONDS must be greater than zero"):
        load_config()


def test_config_boundary_positive_values(monkeypatch):
    """Valid positive boundary values succeed validation."""
    monkeypatch.setenv("MARKET_DATA_CACHE_TTL_SECONDS", "0.001")
    monkeypatch.setenv("MARKET_DATA_CACHE_MAX_ENTRIES", "1")
    monkeypatch.setenv("MARKET_DATA_FRESHNESS_MAX_AGE_SECONDS", "0.001")
    monkeypatch.setenv("DEFAULT_CANDLE_LIMIT", "1")

    cfg = load_config()
    assert cfg.market_data_cache_ttl_seconds == 0.001
    assert cfg.market_data_cache_max_entries == 1
    assert cfg.market_data_freshness_max_age_seconds == 0.001
    assert cfg.default_candle_limit == 1

    monkeypatch.setenv("DEFAULT_CANDLE_LIMIT", "1000")
    cfg_max = load_config()
    assert cfg_max.default_candle_limit == 1000


def test_env_example_matches_config_keys():
    """Verify that .env.example contains the expected configuration keys and no secrets."""
    env_example_path = ROOT_DIR / ".env.example"
    assert env_example_path.exists(), ".env.example must exist"

    content = env_example_path.read_text(encoding="utf-8")

    expected_keys = [
        "APP_ENV",
        "LOG_LEVEL",
        "LOG_FORMAT",
        "BINANCE_PUBLIC_BASE_URL",
        "BINANCE_REQUEST_TIMEOUT_SECONDS",
        "DEFAULT_SYMBOLS",
        "DEFAULT_INTERVAL",
        "DEFAULT_CANDLE_LIMIT",
        "MARKET_DATA_CACHE_ENABLED",
        "MARKET_DATA_CACHE_TTL_SECONDS",
        "MARKET_DATA_CACHE_MAX_ENTRIES",
        "MARKET_DATA_FRESHNESS_MAX_AGE_SECONDS",
        "PAPER_TRADING_ENABLED",
        "INITIAL_PAPER_BALANCE",
        "BASE_CURRENCY",
    ]

    for key in expected_keys:
        assert f"{key}=" in content, f".env.example is missing key {key}"

    # Ensure no actual secret patterns exist in .env.example
    forbidden_tokens = ["api_secret=", "private_key=", "password=", "secret_key="]
    for token in forbidden_tokens:
        assert token not in content.lower(), f"Potential secret leak detected in .env.example: {token}"


def test_forbidden_binance_api_key_raises_error(monkeypatch):
    """Ensure startup safety check blocks BINANCE_API_KEY in environment."""
    monkeypatch.setenv("BINANCE_API_KEY", "prohibited_binance_key_123")
    with pytest.raises(
        ValueError,
        match="Safety Violation: Forbidden private credential 'BINANCE_API_KEY'",
    ):
        load_config()


def test_forbidden_binance_api_secret_raises_error(monkeypatch):
    """Ensure startup safety check blocks BINANCE_API_SECRET in environment."""
    monkeypatch.setenv("BINANCE_API_SECRET", "prohibited_binance_secret_456")
    with pytest.raises(
        ValueError,
        match="Safety Violation: Forbidden private credential 'BINANCE_API_SECRET'",
    ):
        load_config()


def test_forbidden_credentials_with_explicit_env_mapping():
    """Ensure forbidden credentials check operates on custom env mappings without mutating os.environ."""
    # check_forbidden_credentials with prohibited keys
    with pytest.raises(
        ValueError,
        match="Safety Violation: Forbidden private credential 'BINANCE_API_KEY'",
    ):
        check_forbidden_credentials({"BINANCE_API_KEY": "some_key"})

    with pytest.raises(
        ValueError,
        match="Safety Violation: Forbidden private credential 'BINANCE_API_SECRET'",
    ):
        check_forbidden_credentials({"BINANCE_API_SECRET": "some_secret"})

    # load_config with custom env mapping
    with pytest.raises(
        ValueError,
        match="Safety Violation: Forbidden private credential 'BINANCE_API_KEY'",
    ):
        load_config(env={"BINANCE_API_KEY": "some_key"})


def test_forbidden_credentials_empty_or_whitespace_ignored(monkeypatch):
    """Empty or whitespace-only forbidden credential entries are treated as unset."""
    monkeypatch.setenv("BINANCE_API_KEY", "")
    monkeypatch.setenv("BINANCE_API_SECRET", "   ")
    # Must succeed without error
    cfg = load_config()
    assert cfg.paper_trading_enabled is True

    # Test explicit env mapping as well
    check_forbidden_credentials({"BINANCE_API_KEY": "", "BINANCE_API_SECRET": "   "})


@pytest.mark.parametrize("log_level", ["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"])
def test_valid_log_levels_accepted(monkeypatch, log_level):
    """Standard Python logging levels are accepted and normalized."""
    monkeypatch.setenv("LOG_LEVEL", log_level.lower())
    cfg = load_config()
    assert cfg.log_level == log_level


@pytest.mark.parametrize("invalid_level", ["TRACE", "VERBOSE", "FATAL", "OFF", ""])
def test_invalid_log_levels_rejected(monkeypatch, invalid_level):
    """Invalid log levels fail validation."""
    monkeypatch.setenv("LOG_LEVEL", invalid_level)
    with pytest.raises(ValueError, match="Invalid LOG_LEVEL"):
        load_config()


@pytest.mark.parametrize("log_format", ["console", "json"])
def test_valid_log_formats_accepted(monkeypatch, log_format):
    """Supported log formats (console, json) are accepted."""
    monkeypatch.setenv("LOG_FORMAT", log_format.upper())
    cfg = load_config()
    assert cfg.log_format == log_format


@pytest.mark.parametrize("invalid_format", ["yaml", "xml", "text", "binary", ""])
def test_invalid_log_formats_rejected(monkeypatch, invalid_format):
    """Unsupported log formats fail validation."""
    monkeypatch.setenv("LOG_FORMAT", invalid_format)
    with pytest.raises(ValueError, match="Invalid LOG_FORMAT"):
        load_config()


def test_app_config_to_dict_and_to_safe_dict():
    """Verify AppConfig to_dict and to_safe_dict return accurate configuration dictionaries."""
    cfg = AppConfig()
    d = cfg.to_dict()
    sd = cfg.to_safe_dict()

    assert isinstance(d, dict)
    assert isinstance(sd, dict)
    assert d == sd
    assert d["app_env"] == "development"
    assert d["log_level"] == "INFO"
    assert d["log_format"] == "console"
    assert d["paper_trading_enabled"] is True
    assert d["default_symbols"] == ["BTCUSDT", "ETHUSDT"]


def test_app_config_from_env_mapping():
    """Verify AppConfig.from_env instantiates correctly from custom dictionary without os.environ."""
    custom_env = {
        "APP_ENV": "staging",
        "LOG_LEVEL": "warning",
        "LOG_FORMAT": "json",
        "DEFAULT_SYMBOLS": "BNBUSDT",
        "INITIAL_PAPER_BALANCE": "25000",
    }
    cfg = AppConfig.from_env(custom_env)
    assert cfg.app_env == "staging"
    assert cfg.log_level == "WARNING"
    assert cfg.log_format == "json"
    assert cfg.default_symbols == ("BNBUSDT",)
    assert cfg.initial_paper_balance == 25000.0


def test_telegram_config_to_safe_dict_redaction():
    """Verify TelegramConfig to_safe_dict redacts bot_token while preserving other attributes."""
    retry_cfg = TelegramRetryConfig(max_attempts=4, base_delay_seconds=2.0)
    telegram_cfg = TelegramConfig(
        enabled=True,
        bot_token="123456789:ABCdefGHIjklMNOpqrsTUVwxyz_123456",
        chat_id="987654321",
        timeout_seconds=15.0,
        retry_config=retry_cfg,
    )

    raw_dict = telegram_cfg.to_dict()
    assert raw_dict["bot_token"] == "123456789:ABCdefGHIjklMNOpqrsTUVwxyz_123456"
    assert raw_dict["chat_id"] == "987654321"
    assert raw_dict["retry_config"]["max_attempts"] == 4

    safe_dict = telegram_cfg.to_safe_dict()
    assert safe_dict["bot_token"] == "[REDACTED]"
    assert safe_dict["chat_id"] == "987654321"
    assert safe_dict["timeout_seconds"] == 15.0
    assert safe_dict["retry_config"]["max_attempts"] == 4

    # Confirm bot token is not present in safe_dict
    assert "123456789:ABCdefGHIjklMNOpqrsTUVwxyz_123456" not in str(safe_dict)

    # Confirm repr also masks bot_token
    assert "123456789:ABCdefGHIjklMNOpqrsTUVwxyz_123456" not in repr(telegram_cfg)
    assert "[REDACTED]" in repr(telegram_cfg)


def test_app_config_scanner_state_file_path(monkeypatch):
    """Verify AppConfig parses and validates SCANNER_STATE_FILE_PATH."""
    # 1. Default is None
    cfg_default = AppConfig()
    assert cfg_default.scanner_state_file_path is None
    assert cfg_default.to_dict()["scanner_state_file_path"] is None

    # 2. Configured from environment
    monkeypatch.setenv("SCANNER_STATE_FILE_PATH", "data/custom_state.json")
    cfg = load_config()
    assert cfg.scanner_state_file_path == "data/custom_state.json"
    assert cfg.to_dict()["scanner_state_file_path"] == "data/custom_state.json"

    # 3. Custom env mapping
    cfg_custom = AppConfig.from_env({"SCANNER_STATE_FILE_PATH": "state.json"})
    assert cfg_custom.scanner_state_file_path == "state.json"


def test_market_data_mode_defaults_and_validation(monkeypatch):
    """Verify market_data_mode defaults to WS_PRIMARY_WITH_REST_FALLBACK and validates correctly."""
    # 1. Defaults (WS_PRIMARY_WITH_REST_FALLBACK)
    cfg = AppConfig()
    cfg.validate()
    assert cfg.market_data_mode == "WS_PRIMARY_WITH_REST_FALLBACK"
    assert cfg.websocket_enabled is True
    assert cfg.ws_max_buffer_capacity == 500
    assert cfg.ws_queue_maxsize == 1000

    # 2. Explicit REST_ONLY rollback configuration
    monkeypatch.setenv("MARKET_DATA_MODE", "REST_ONLY")
    monkeypatch.setenv("WEBSOCKET_ENABLED", "false")
    cfg_rest = load_config()
    assert cfg_rest.market_data_mode == "REST_ONLY"
    assert cfg_rest.websocket_enabled is False

    # 3. Invalid mode
    monkeypatch.setenv("MARKET_DATA_MODE", "INVALID_MODE")
    with pytest.raises(ValueError, match="Invalid MARKET_DATA_MODE"):
        load_config()

    # 4. WS_PRIMARY requires WEBSOCKET_ENABLED=True
    monkeypatch.setenv("MARKET_DATA_MODE", "WS_PRIMARY_WITH_REST_FALLBACK")
    monkeypatch.setenv("WEBSOCKET_ENABLED", "false")
    with pytest.raises(ValueError, match="WEBSOCKET_ENABLED must be True"):
        load_config()

    # 5. Valid WS_PRIMARY configuration
    monkeypatch.setenv("WEBSOCKET_ENABLED", "true")
    cfg_ws = load_config()
    assert cfg_ws.market_data_mode == "WS_PRIMARY_WITH_REST_FALLBACK"
    assert cfg_ws.websocket_enabled is True

    # 6. Invalid numeric limit
    monkeypatch.setenv("WS_MAX_BUFFER_CAPACITY", "0")
    with pytest.raises(ValueError, match="WS_MAX_BUFFER_CAPACITY must be greater than zero"):
        load_config()
