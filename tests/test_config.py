"""Tests for project configuration and safety defaults."""

from pathlib import Path
import pytest
from src.config import AppConfig, load_config, ROOT_DIR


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

    config = load_config()

    assert config.app_env == "production-sim"
    assert config.log_level == "DEBUG"
    assert config.binance_public_base_url == "https://api1.binance.com"
    assert config.binance_request_timeout_seconds == 5.5
    assert config.default_symbols == ("SOLUSDT", "ADAUSDT")
    assert config.initial_paper_balance == 50000.5
    assert config.default_interval == "4h"
    assert config.default_candle_limit == 250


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


def test_env_example_matches_config_keys():
    """Verify that .env.example contains the expected configuration keys and no secrets."""
    env_example_path = ROOT_DIR / ".env.example"
    assert env_example_path.exists(), ".env.example must exist"

    content = env_example_path.read_text(encoding="utf-8")

    expected_keys = [
        "APP_ENV",
        "LOG_LEVEL",
        "BINANCE_PUBLIC_BASE_URL",
        "BINANCE_REQUEST_TIMEOUT_SECONDS",
        "DEFAULT_SYMBOLS",
        "DEFAULT_INTERVAL",
        "DEFAULT_CANDLE_LIMIT",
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
