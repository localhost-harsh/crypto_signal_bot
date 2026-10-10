"""Unit tests for Binance public market data ingestion module."""

from unittest.mock import MagicMock, patch
import pytest
import requests

from src.config import AppConfig
from src.market_data import (
    BinanceMarketDataClient,
    MarketDataError,
    NetworkError,
    RateLimitError,
    SymbolNotFoundError,
    TickerPrice,
    ValidationError,
    fetch_ticker_price,
    parse_multiple_tickers_response,
    parse_ticker_response,
    validate_symbol,
)


# ==============================================================================
# Symbol Validation Tests
# ==============================================================================

def test_validate_symbol_valid():
    """Valid symbols should normalize to uppercase."""
    assert validate_symbol("BTCUSDT") == "BTCUSDT"
    assert validate_symbol("btcusdt") == "BTCUSDT"
    assert validate_symbol("  ethusdt  ") == "ETHUSDT"
    assert validate_symbol("1000PEPEUSDT") == "1000PEPEUSDT"


@pytest.mark.parametrize(
    "invalid_symbol",
    [
        "",
        "   ",
        "BTC/USDT",
        "BTC-USDT",
        "BTC USDT",
        "A",
        "A" * 25,
        123,
        None,
        ["BTCUSDT"],
        "BTC$USDT",
    ],
)
def test_validate_symbol_invalid(invalid_symbol):
    """Invalid symbols must raise ValidationError."""
    with pytest.raises(ValidationError):
        validate_symbol(invalid_symbol)


# ==============================================================================
# Response Parsing & Price Validation Tests (Pure Logic)
# ==============================================================================

def test_parse_ticker_response_success():
    """Correct Binance JSON response returns valid TickerPrice."""
    payload = {"symbol": "BTCUSDT", "price": "67245.50000000"}
    ticker = parse_ticker_response(payload, "BTCUSDT")
    assert ticker == TickerPrice(symbol="BTCUSDT", price=67245.5)


def test_parse_ticker_response_case_insensitive_matching():
    """Symbol comparison should be case-insensitive."""
    payload = {"symbol": "btcusdt", "price": "67000.00"}
    ticker = parse_ticker_response(payload, "BTCUSDT")
    assert ticker.symbol == "BTCUSDT"
    assert ticker.price == 67000.0


@pytest.mark.parametrize(
    "malformed_payload",
    [
        None,
        [],
        "string-payload",
        {"symbol": "BTCUSDT"},
        {"price": "67000.00"},
        {},
    ],
)
def test_parse_ticker_response_missing_or_malformed_fields(malformed_payload):
    """Missing required keys or non-dict structures must raise ValidationError."""
    with pytest.raises(ValidationError):
        parse_ticker_response(malformed_payload, "BTCUSDT")


def test_parse_ticker_response_symbol_mismatch():
    """Mismatched symbol in response must raise ValidationError."""
    payload = {"symbol": "ETHUSDT", "price": "3500.00"}
    with pytest.raises(ValidationError, match="Symbol mismatch"):
        parse_ticker_response(payload, "BTCUSDT")


@pytest.mark.parametrize(
    "non_numeric_price",
    [
        "invalid_price",
        "",
        "   ",
        "12.34.56",
        None,
        [],
    ],
)
def test_parse_ticker_response_non_numeric_price(non_numeric_price):
    """Non-numeric price values must raise ValidationError."""
    payload = {"symbol": "BTCUSDT", "price": non_numeric_price}
    with pytest.raises(ValidationError, match="Non-numeric price"):
        parse_ticker_response(payload, "BTCUSDT")


@pytest.mark.parametrize("zero_or_negative", ["0", "0.0", "0.00000000", "-1.0", "-100.50"])
def test_parse_ticker_response_zero_or_negative_price(zero_or_negative):
    """Zero or negative price values must raise ValidationError."""
    payload = {"symbol": "BTCUSDT", "price": zero_or_negative}
    with pytest.raises(ValidationError, match="Non-positive price"):
        parse_ticker_response(payload, "BTCUSDT")


@pytest.mark.parametrize("non_finite_price", ["NaN", "nan", "Infinity", "-Infinity", "inf", "-inf"])
def test_parse_ticker_response_non_finite_price(non_finite_price):
    """NaN and infinite prices must raise ValidationError."""
    payload = {"symbol": "BTCUSDT", "price": non_finite_price}
    with pytest.raises(ValidationError, match="Non-finite price"):
        parse_ticker_response(payload, "BTCUSDT")


# ==============================================================================
# Client Single Ticker Retrieval Tests (Mocked HTTP)
# ==============================================================================

def test_client_get_ticker_price_success():
    """Client successfully queries Binance and returns TickerPrice."""
    mock_response = MagicMock(spec=requests.Response)
    mock_response.status_code = 200
    mock_response.json.return_value = {"symbol": "BTCUSDT", "price": "68500.25"}

    mock_session = MagicMock(spec=requests.Session)
    mock_session.get.return_value = mock_response

    client = BinanceMarketDataClient(session=mock_session)
    result = client.get_ticker_price("BTCUSDT")

    assert result == TickerPrice(symbol="BTCUSDT", price=68500.25)
    mock_session.get.assert_called_once_with(
        "https://api.binance.com/api/v3/ticker/price",
        params={"symbol": "BTCUSDT"},
        timeout=10.0,
    )


def test_client_symbol_not_found_binance_400():
    """Binance code -1121 error raises SymbolNotFoundError."""
    mock_response = MagicMock(spec=requests.Response)
    mock_response.status_code = 400
    mock_response.json.return_value = {"code": -1121, "msg": "Invalid symbol."}
    mock_response.text = '{"code": -1121, "msg": "Invalid symbol."}'

    mock_session = MagicMock(spec=requests.Session)
    mock_session.get.return_value = mock_response

    client = BinanceMarketDataClient(session=mock_session)
    with pytest.raises(SymbolNotFoundError, match="not found on Binance"):
        client.get_ticker_price("NONEXISTENTUSDT")


def test_client_symbol_not_found_404():
    """HTTP 404 response raises SymbolNotFoundError."""
    mock_response = MagicMock(spec=requests.Response)
    mock_response.status_code = 404
    mock_response.text = "Not Found"

    mock_session = MagicMock(spec=requests.Session)
    mock_session.get.return_value = mock_response

    client = BinanceMarketDataClient(session=mock_session)
    with pytest.raises(SymbolNotFoundError, match="404"):
        client.get_ticker_price("BTCUSDT")


@pytest.mark.parametrize("status_code", [429, 418])
def test_client_rate_limiting(status_code):
    """HTTP 429 and 418 raise RateLimitError."""
    mock_response = MagicMock(spec=requests.Response)
    mock_response.status_code = status_code
    mock_response.text = "Way too many requests"

    mock_session = MagicMock(spec=requests.Session)
    mock_session.get.return_value = mock_response

    client = BinanceMarketDataClient(session=mock_session)
    with pytest.raises(RateLimitError, match=f"HTTP {status_code}"):
        client.get_ticker_price("BTCUSDT")


def test_client_server_error_500():
    """HTTP 500 raises MarketDataError."""
    mock_response = MagicMock(spec=requests.Response)
    mock_response.status_code = 500
    mock_response.text = "Internal Server Error"

    mock_session = MagicMock(spec=requests.Session)
    mock_session.get.return_value = mock_response

    client = BinanceMarketDataClient(session=mock_session)
    with pytest.raises(MarketDataError, match="HTTP 500"):
        client.get_ticker_price("BTCUSDT")


def test_client_request_timeout():
    """Connection timeout raises NetworkError."""
    mock_session = MagicMock(spec=requests.Session)
    mock_session.get.side_effect = requests.exceptions.Timeout("Read timeout")

    client = BinanceMarketDataClient(session=mock_session)
    with pytest.raises(NetworkError, match="timed out"):
        client.get_ticker_price("BTCUSDT")


def test_client_connection_error():
    """Connection drop raises NetworkError."""
    mock_session = MagicMock(spec=requests.Session)
    mock_session.get.side_effect = requests.exceptions.ConnectionError("Failed to connect")

    client = BinanceMarketDataClient(session=mock_session)
    with pytest.raises(NetworkError, match="Connection error"):
        client.get_ticker_price("BTCUSDT")


def test_client_malformed_json_response():
    """Invalid JSON response raises ValidationError."""
    mock_response = MagicMock(spec=requests.Response)
    mock_response.status_code = 200
    mock_response.json.side_effect = ValueError("Invalid JSON string")
    mock_response.text = "<html>502 Bad Gateway</html>"

    mock_session = MagicMock(spec=requests.Session)
    mock_session.get.return_value = mock_response

    client = BinanceMarketDataClient(session=mock_session)
    with pytest.raises(ValidationError, match="Malformed JSON"):
        client.get_ticker_price("BTCUSDT")


# ==============================================================================
# Multiple Symbols Retrieval Tests
# ==============================================================================

def test_client_get_ticker_prices_multiple_valid_symbols():
    """Fetching multiple symbols parses each into TickerPrice dictionary."""
    mock_response = MagicMock(spec=requests.Response)
    mock_response.status_code = 200
    mock_response.json.return_value = [
        {"symbol": "BTCUSDT", "price": "67000.0"},
        {"symbol": "ETHUSDT", "price": "3500.5"},
    ]

    mock_session = MagicMock(spec=requests.Session)
    mock_session.get.return_value = mock_response

    client = BinanceMarketDataClient(session=mock_session)
    prices = client.get_ticker_prices(["BTCUSDT", "ethusdt"])

    assert len(prices) == 2
    assert prices["BTCUSDT"] == TickerPrice(symbol="BTCUSDT", price=67000.0)
    assert prices["ETHUSDT"] == TickerPrice(symbol="ETHUSDT", price=3500.5)


def test_client_get_ticker_prices_empty_list():
    """Empty symbol list raises ValidationError."""
    client = BinanceMarketDataClient()
    with pytest.raises(ValidationError, match="cannot be empty"):
        client.get_ticker_prices([])


def test_client_get_ticker_prices_missing_requested_symbol():
    """Missing requested symbol in multiple ticker response raises SymbolNotFoundError."""
    mock_response = MagicMock(spec=requests.Response)
    mock_response.status_code = 200
    mock_response.json.return_value = [{"symbol": "BTCUSDT", "price": "67000.0"}]

    mock_session = MagicMock(spec=requests.Session)
    mock_session.get.return_value = mock_response

    client = BinanceMarketDataClient(session=mock_session)
    with pytest.raises(SymbolNotFoundError, match="requested symbols were not found"):
        client.get_ticker_prices(["BTCUSDT", "ETHUSDT"])


def test_parse_multiple_tickers_response_non_list():
    """Non-list response raises ValidationError."""
    with pytest.raises(ValidationError, match="expected JSON list"):
        parse_multiple_tickers_response({"symbol": "BTCUSDT"}, ["BTCUSDT"])


# ==============================================================================
# Configuration Integration & Convenience Function Tests
# ==============================================================================

def test_client_configuration_override():
    """Client adheres to custom base URL and timeout parameters."""
    custom_config = AppConfig(
        binance_public_base_url="https://api1.binance.com",
        binance_request_timeout_seconds=3.5,
    )

    mock_response = MagicMock(spec=requests.Response)
    mock_response.status_code = 200
    mock_response.json.return_value = {"symbol": "SOLUSDT", "price": "145.20"}

    mock_session = MagicMock(spec=requests.Session)
    mock_session.get.return_value = mock_response

    client = BinanceMarketDataClient(config=custom_config, session=mock_session)
    res = client.get_ticker_price("SOLUSDT")

    assert res.price == 145.20
    mock_session.get.assert_called_once_with(
        "https://api1.binance.com/api/v3/ticker/price",
        params={"symbol": "SOLUSDT"},
        timeout=3.5,
    )


def test_fetch_ticker_price_convenience_function():
    """Convenience function successfully delegates to BinanceMarketDataClient."""
    with patch.object(
        BinanceMarketDataClient,
        "get_ticker_price",
        return_value=TickerPrice(symbol="BTCUSDT", price=67000.0),
    ) as mock_get:
        result = fetch_ticker_price("BTCUSDT")
        assert result == TickerPrice(symbol="BTCUSDT", price=67000.0)
        mock_get.assert_called_once_with("BTCUSDT")
