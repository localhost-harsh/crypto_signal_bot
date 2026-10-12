"""Unit tests for Binance public market data ingestion module."""

from unittest.mock import MagicMock, patch
import pytest
import requests

from src.config import AppConfig
from src.market_data import (
    BinanceMarketDataClient,
    MarketDataError,
    MarketDataRetryConfig,
    MarketDataRetryPolicy,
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


# ==============================================================================
# Retry Policy & Resilience Tests
# ==============================================================================

def test_market_data_retry_config_validation():
    """Verify MarketDataRetryConfig bounds validation."""
    cfg = MarketDataRetryConfig(
        max_attempts=4,
        base_delay_seconds=0.2,
        max_delay_seconds=2.0,
        max_retry_after_seconds=15.0,
        max_cumulative_delay_seconds=8.0,
    )
    assert cfg.max_attempts == 4
    assert cfg.base_delay_seconds == 0.2
    assert cfg.to_dict()["max_attempts"] == 4

    # Invalid max_attempts
    with pytest.raises(ValidationError, match="max_attempts"):
        MarketDataRetryConfig(max_attempts=0)
    with pytest.raises(ValidationError, match="max_attempts"):
        MarketDataRetryConfig(max_attempts=True)  # type: ignore[arg-type]

    # Invalid delays
    with pytest.raises(ValidationError, match="base_delay_seconds"):
        MarketDataRetryConfig(base_delay_seconds=-1.0)
    with pytest.raises(ValidationError, match="max_delay_seconds"):
        MarketDataRetryConfig(base_delay_seconds=2.0, max_delay_seconds=1.0)
    with pytest.raises(ValidationError, match="max_retry_after_seconds"):
        MarketDataRetryConfig(max_retry_after_seconds=-5.0)
    with pytest.raises(ValidationError, match="max_cumulative_delay_seconds"):
        MarketDataRetryConfig(max_cumulative_delay_seconds=-1.0)


@pytest.mark.parametrize("status_code", [500, 502, 503, 504])
def test_retry_policy_transient_http_server_errors_recover(status_code):
    """Transient 5xx errors retry and return successfully when subsequent attempt passes."""
    mock_fail = MagicMock(spec=requests.Response)
    mock_fail.status_code = status_code
    mock_fail.text = f"Error {status_code}"

    mock_ok = MagicMock(spec=requests.Response)
    mock_ok.status_code = 200
    mock_ok.json.return_value = {"symbol": "BTCUSDT", "price": "65000.0"}

    mock_session = MagicMock(spec=requests.Session)
    mock_session.get.side_effect = [mock_fail, mock_ok]

    delays: list[float] = []
    retry_policy = MarketDataRetryPolicy(
        config=MarketDataRetryConfig(max_attempts=3, base_delay_seconds=0.1),
        sleep_fn=delays.append,
    )
    client = BinanceMarketDataClient(session=mock_session, retry_policy=retry_policy)

    result = client.get_ticker_price("BTCUSDT")
    assert result.price == 65000.0
    assert mock_session.get.call_count == 2
    assert delays == [0.1]


def test_retry_policy_timeout_recovers():
    """Request timeout recovers on next attempt."""
    mock_ok = MagicMock(spec=requests.Response)
    mock_ok.status_code = 200
    mock_ok.json.return_value = {"symbol": "BTCUSDT", "price": "65000.0"}

    mock_session = MagicMock(spec=requests.Session)
    mock_session.get.side_effect = [requests.exceptions.Timeout("Read timeout"), mock_ok]

    delays: list[float] = []
    retry_policy = MarketDataRetryPolicy(
        config=MarketDataRetryConfig(max_attempts=3, base_delay_seconds=0.2),
        sleep_fn=delays.append,
    )
    client = BinanceMarketDataClient(session=mock_session, retry_policy=retry_policy)

    result = client.get_ticker_price("BTCUSDT")
    assert result.price == 65000.0
    assert mock_session.get.call_count == 2
    assert delays == [0.2]


def test_retry_policy_connection_error_exhaustion():
    """Connection error exhausts max_attempts and raises NetworkError."""
    mock_session = MagicMock(spec=requests.Session)
    mock_session.get.side_effect = requests.exceptions.ConnectionError("Connection dropped")

    delays: list[float] = []
    retry_policy = MarketDataRetryPolicy(
        config=MarketDataRetryConfig(max_attempts=3, base_delay_seconds=0.1, max_delay_seconds=1.0),
        sleep_fn=delays.append,
    )
    client = BinanceMarketDataClient(session=mock_session, retry_policy=retry_policy)

    with pytest.raises(NetworkError, match="Connection error.*after 3 attempts"):
        client.get_ticker_price("BTCUSDT")

    assert mock_session.get.call_count == 3
    assert delays == [0.1, 0.2]


def test_retry_policy_rate_limit_with_valid_retry_after():
    """HTTP 429 with valid Retry-After respects server delay and recovers."""
    mock_429 = MagicMock(spec=requests.Response)
    mock_429.status_code = 429
    mock_429.headers = {"Retry-After": "2.5"}
    mock_429.text = "Too Many Requests"

    mock_ok = MagicMock(spec=requests.Response)
    mock_ok.status_code = 200
    mock_ok.json.return_value = {"symbol": "BTCUSDT", "price": "65000.0"}

    mock_session = MagicMock(spec=requests.Session)
    mock_session.get.side_effect = [mock_429, mock_ok]

    delays: list[float] = []
    retry_policy = MarketDataRetryPolicy(
        config=MarketDataRetryConfig(max_attempts=3, max_retry_after_seconds=10.0),
        sleep_fn=delays.append,
    )
    client = BinanceMarketDataClient(session=mock_session, retry_policy=retry_policy)

    result = client.get_ticker_price("BTCUSDT")
    assert result.price == 65000.0
    assert mock_session.get.call_count == 2
    assert delays == [2.5]


def test_retry_policy_rate_limit_with_excessive_retry_after_fails_fast():
    """HTTP 429 with Retry-After exceeding max_retry_after_seconds aborts immediately without sleep."""
    mock_429 = MagicMock(spec=requests.Response)
    mock_429.status_code = 429
    mock_429.headers = {"Retry-After": "120"}
    mock_429.text = "IP Banned for 2 minutes"

    mock_session = MagicMock(spec=requests.Session)
    mock_session.get.return_value = mock_429

    delays: list[float] = []
    retry_policy = MarketDataRetryPolicy(
        config=MarketDataRetryConfig(max_attempts=3, max_retry_after_seconds=30.0),
        sleep_fn=delays.append,
    )
    client = BinanceMarketDataClient(session=mock_session, retry_policy=retry_policy)

    with pytest.raises(RateLimitError, match="Retry-After.*exceeds maximum permitted wait"):
        client.get_ticker_price("BTCUSDT")

    # Must fail fast on attempt 1 without sleeping
    assert mock_session.get.call_count == 1
    assert delays == []


def test_retry_policy_rate_limit_without_retry_after_exponential_backoff():
    """HTTP 429 without Retry-After uses exponential backoff and exhausts to RateLimitError."""
    mock_429 = MagicMock(spec=requests.Response)
    mock_429.status_code = 429
    mock_429.headers = {}
    mock_429.text = "Rate limit hit"

    mock_session = MagicMock(spec=requests.Session)
    mock_session.get.return_value = mock_429

    delays: list[float] = []
    retry_policy = MarketDataRetryPolicy(
        config=MarketDataRetryConfig(max_attempts=3, base_delay_seconds=0.25, max_delay_seconds=2.0),
        sleep_fn=delays.append,
    )
    client = BinanceMarketDataClient(session=mock_session, retry_policy=retry_policy)

    with pytest.raises(RateLimitError, match="HTTP 429.*after 3 attempts"):
        client.get_ticker_price("BTCUSDT")

    assert mock_session.get.call_count == 3
    assert delays == [0.25, 0.5]


@pytest.mark.parametrize("status_code", [400, 404])
def test_retry_policy_permanent_client_errors_fail_fast(status_code):
    """HTTP 400 and 404 are permanent errors that never retry or sleep."""
    mock_resp = MagicMock(spec=requests.Response)
    mock_resp.status_code = status_code
    mock_resp.text = f"Client error {status_code}"
    mock_resp.json.return_value = {"code": -1121, "msg": "Invalid symbol"}

    mock_session = MagicMock(spec=requests.Session)
    mock_session.get.return_value = mock_resp

    delays: list[float] = []
    retry_policy = MarketDataRetryPolicy(
        config=MarketDataRetryConfig(max_attempts=3),
        sleep_fn=delays.append,
    )
    client = BinanceMarketDataClient(session=mock_session, retry_policy=retry_policy)

    expected_err = SymbolNotFoundError if (status_code == 404 or status_code == 400) else MarketDataError
    with pytest.raises(expected_err):
        client.get_ticker_price("INVALID")

    assert mock_session.get.call_count == 1
    assert delays == []


def test_retry_policy_bounded_cumulative_delay():
    """Retries abort when cumulative delay budget is reached."""
    mock_503 = MagicMock(spec=requests.Response)
    mock_503.status_code = 503
    mock_503.text = "Service Unavailable"

    mock_session = MagicMock(spec=requests.Session)
    mock_session.get.return_value = mock_503

    delays: list[float] = []
    retry_policy = MarketDataRetryPolicy(
        config=MarketDataRetryConfig(
            max_attempts=5,
            base_delay_seconds=0.2,
            max_delay_seconds=5.0,
            max_cumulative_delay_seconds=0.3,
        ),
        sleep_fn=delays.append,
    )
    client = BinanceMarketDataClient(session=mock_session, retry_policy=retry_policy)

    with pytest.raises(MarketDataError, match="Cumulative retry delay budget.*exhausted"):
        client.get_ticker_price("BTCUSDT")

    assert sum(delays) <= 0.3
    assert mock_session.get.call_count <= 3
