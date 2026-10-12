"""Unit tests for Binance Spot candlestick (OHLCV) market data ingestion module."""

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
    ValidationError,
)
from src.candlestick import (
    Candle,
    CandlestickClient,
    SUPPORTED_TIMEFRAMES,
    fetch_candles,
    fetch_multi_timeframe_candles,
    parse_candle,
    parse_candles_response,
    validate_candle_limit,
    validate_timeframe,
)


# Sample standard raw Binance kline record
SAMPLE_RAW_KLINE = [
    1700000000000,       # 0: Open time (ms)
    "65000.50",          # 1: Open
    "65500.00",          # 2: High
    "64800.00",          # 3: Low
    "65200.00",          # 4: Close
    "123.456",           # 5: Volume
    1700003599999,       # 6: Close time (ms)
    "8049539.12",        # 7: Quote asset volume
    1500,                # 8: Number of trades
    "60.123",            # 9: Taker buy base asset volume
    "3920000.00",        # 10: Taker buy quote asset volume
    "0",                 # 11: Unused field
]


# ==============================================================================
# Timeframe & Limit Validation Tests
# ==============================================================================

@pytest.mark.parametrize("tf", SUPPORTED_TIMEFRAMES)
def test_validate_timeframe_supported(tf):
    """All supported Binance timeframes validate and preserve exact case."""
    assert validate_timeframe(tf) == tf
    assert validate_timeframe(f"  {tf}  ") == tf


@pytest.mark.parametrize(
    "invalid_tf",
    [
        "2m",
        "10m",
        "5h",
        "3h",
        "7h",
        "2d",
        "foo",
        "",
        "   ",
        None,
        123,
        ["1h"],
    ],
)
def test_validate_timeframe_invalid(invalid_tf):
    """Unsupported or invalid timeframe inputs must raise ValidationError."""
    with pytest.raises(ValidationError):
        validate_timeframe(invalid_tf)


@pytest.mark.parametrize("valid_limit", [1, 50, 100, 500, 1000])
def test_validate_candle_limit_valid(valid_limit):
    """Valid limits between 1 and 1000 return integer limit."""
    assert validate_candle_limit(valid_limit) == valid_limit


@pytest.mark.parametrize(
    "invalid_limit",
    [
        0,
        -1,
        -100,
        1001,
        5000,
        "100",
        None,
        True,   # Booleans must not pass as int
        False,
        10.5,
    ],
)
def test_validate_candle_limit_invalid(invalid_limit):
    """Limits <= 0, > 1000, or non-int must raise ValidationError."""
    with pytest.raises(ValidationError):
        validate_candle_limit(invalid_limit)


# ==============================================================================
# Single Candle Parsing & Pure Logic Tests
# ==============================================================================

def test_parse_candle_success():
    """Correct Binance kline array creates validated Candle with proper properties."""
    candle = parse_candle(
        SAMPLE_RAW_KLINE,
        symbol="BTCUSDT",
        timeframe="1h",
        now_ms=1700004000000,  # now is after close_time
    )

    assert candle.symbol == "BTCUSDT"
    assert candle.timeframe == "1h"
    assert candle.open_time == 1700000000000
    assert candle.open_price == 65000.50
    assert candle.high_price == 65500.00
    assert candle.low_price == 64800.00
    assert candle.close_price == 65200.00
    assert candle.volume == 123.456
    assert candle.close_time == 1700003599999
    assert candle.is_closed is True
    assert candle.is_forming is False

    # Verify shorthand property aliases
    assert candle.open == candle.open_price
    assert candle.high == candle.high_price
    assert candle.low == candle.low_price
    assert candle.close == candle.close_price

    # Verify to_dict output
    as_dict = candle.to_dict()
    assert as_dict["symbol"] == "BTCUSDT"
    assert as_dict["open_price"] == 65000.50
    assert as_dict["is_closed"] is True


def test_parse_candle_doji_zero_spread():
    """Doji candle where open == high == low == close is valid."""
    raw = [1700000000000, "100.0", "100.0", "100.0", "100.0", "0.0", 1700003599999]
    candle = parse_candle(raw, "ETHUSDT", "1h", now_ms=1700004000000)
    assert candle.open_price == 100.0
    assert candle.high_price == 100.0
    assert candle.low_price == 100.0
    assert candle.close_price == 100.0
    assert candle.volume == 0.0


@pytest.mark.parametrize(
    "malformed_record",
    [
        None,
        "string-record",
        {"open": 100},
        [],
        [1700000000000, "100.0", "105.0", "95.0", "102.0", "10.0"],  # only 6 items
    ],
)
def test_parse_candle_malformed_record_structure(malformed_record):
    """Records that are not lists/tuples or have fewer than 7 elements raise ValidationError."""
    with pytest.raises(ValidationError):
        parse_candle(malformed_record, "BTCUSDT", "1h")


# ==============================================================================
# Timestamp Validation Tests
# ==============================================================================

@pytest.mark.parametrize(
    "invalid_open_time",
    [
        0,
        -1000,
        "not_a_time",
        None,
        True,
        1700000000000.5,
    ],
)
def test_parse_candle_invalid_open_time(invalid_open_time):
    """Invalid, zero, negative, or non-integer open_time raises ValidationError."""
    raw = list(SAMPLE_RAW_KLINE)
    raw[0] = invalid_open_time
    with pytest.raises(ValidationError, match="open_time"):
        parse_candle(raw, "BTCUSDT", "1h")


@pytest.mark.parametrize(
    "invalid_close_time",
    [
        0,
        -1000,
        "invalid",
        None,
        False,
        1700003599999.25,
    ],
)
def test_parse_candle_invalid_close_time(invalid_close_time):
    """Invalid, zero, negative, or non-integer close_time raises ValidationError."""
    raw = list(SAMPLE_RAW_KLINE)
    raw[6] = invalid_close_time
    with pytest.raises(ValidationError, match="close_time"):
        parse_candle(raw, "BTCUSDT", "1h")


def test_parse_candle_close_time_before_open_time():
    """Candle with close_time earlier than open_time raises ValidationError."""
    raw = list(SAMPLE_RAW_KLINE)
    raw[0] = 1700005000000
    raw[6] = 1700001000000  # earlier than open
    with pytest.raises(ValidationError, match="cannot be earlier than open_time"):
        parse_candle(raw, "BTCUSDT", "1h")


# ==============================================================================
# Price & Volume Validation Tests
# ==============================================================================

@pytest.mark.parametrize(
    "field_idx,field_name",
    [(1, "open_price"), (2, "high_price"), (3, "low_price"), (4, "close_price")],
)
@pytest.mark.parametrize(
    "bad_price",
    [
        "non-numeric",
        "",
        None,
        [],
        True,
        "NaN",
        "nan",
        "Infinity",
        "-Infinity",
        "inf",
        "-inf",
        0,
        "0.000",
        -1.0,
        "-50.25",
    ],
)
def test_parse_candle_invalid_prices(field_idx, field_name, bad_price):
    """Non-numeric, non-finite, zero, or negative prices raise ValidationError."""
    raw = list(SAMPLE_RAW_KLINE)
    raw[field_idx] = bad_price
    with pytest.raises(ValidationError):
        parse_candle(raw, "BTCUSDT", "1h")


@pytest.mark.parametrize(
    "bad_vol",
    [
        "non-numeric",
        "",
        None,
        True,
        "NaN",
        "Infinity",
        "-0.001",
        -10.0,
        "-100.5",
    ],
)
def test_parse_candle_invalid_volume(bad_vol):
    """Negative, non-numeric, or non-finite volume raises ValidationError."""
    raw = list(SAMPLE_RAW_KLINE)
    raw[5] = bad_vol
    with pytest.raises(ValidationError):
        parse_candle(raw, "BTCUSDT", "1h")


# ==============================================================================
# OHLC Consistency Tests
# ==============================================================================

def test_parse_candle_high_lower_than_open():
    """High price lower than open price raises ValidationError."""
    raw = [1700000000000, "100.0", "95.0", "90.0", "98.0", "1.0", 1700003599999]
    with pytest.raises(ValidationError, match="high .* cannot be lower than open"):
        parse_candle(raw, "BTCUSDT", "1h")


def test_parse_candle_high_lower_than_close():
    """High price lower than close price raises ValidationError."""
    raw = [1700000000000, "100.0", "102.0", "98.0", "105.0", "1.0", 1700003599999]
    with pytest.raises(ValidationError, match="high .* cannot be lower than close"):
        parse_candle(raw, "BTCUSDT", "1h")


def test_parse_candle_high_lower_than_low():
    """High price lower than low price raises ValidationError."""
    raw = [1700000000000, "100.0", "90.0", "95.0", "92.0", "1.0", 1700003599999]
    with pytest.raises(ValidationError, match="high .* cannot be lower than"):
        parse_candle(raw, "BTCUSDT", "1h")


def test_parse_candle_low_higher_than_open():
    """Low price higher than open price raises ValidationError."""
    raw = [1700000000000, "100.0", "110.0", "105.0", "108.0", "1.0", 1700003599999]
    with pytest.raises(ValidationError, match="low .* cannot be higher than open"):
        parse_candle(raw, "BTCUSDT", "1h")


def test_parse_candle_low_higher_than_close():
    """Low price higher than close price raises ValidationError."""
    raw = [1700000000000, "100.0", "110.0", "95.0", "90.0", "1.0", 1700003599999]
    with pytest.raises(ValidationError, match="low .* cannot be higher than close"):
        parse_candle(raw, "BTCUSDT", "1h")


# ==============================================================================
# Completed vs Forming Candle Tests
# ==============================================================================

def test_distinguish_completed_vs_forming_candle():
    """Correctly evaluates is_closed and is_forming based on reference timestamp."""
    # Candle closes at 1700003599999
    # Case 1: reference time is after close_time -> candle is completed
    closed_candle = parse_candle(
        SAMPLE_RAW_KLINE,
        "BTCUSDT",
        "1h",
        now_ms=1700003600000,
    )
    assert closed_candle.is_closed is True
    assert closed_candle.is_forming is False

    # Case 2: reference time is exactly close_time -> candle is completed
    exact_candle = parse_candle(
        SAMPLE_RAW_KLINE,
        "BTCUSDT",
        "1h",
        now_ms=1700003599999,
    )
    assert exact_candle.is_closed is True
    assert exact_candle.is_forming is False

    # Case 3: reference time is midway before close_time -> candle is forming
    forming_candle = parse_candle(
        SAMPLE_RAW_KLINE,
        "BTCUSDT",
        "1h",
        now_ms=1700001000000,
    )
    assert forming_candle.is_closed is False
    assert forming_candle.is_forming is True


# ==============================================================================
# Response Parsing & Sequence Tests
# ==============================================================================

def test_parse_candles_response_empty_list():
    """Empty response from exchange safely returns empty list."""
    assert parse_candles_response([], "BTCUSDT", "1h") == []


@pytest.mark.parametrize("non_list", [None, {}, "string", 123])
def test_parse_candles_response_non_list(non_list):
    """Non-list response raises ValidationError."""
    with pytest.raises(ValidationError, match="expected JSON list"):
        parse_candles_response(non_list, "BTCUSDT", "1h")


def test_parse_candles_response_chronological_success():
    """Multiple candles in proper chronological order parse successfully."""
    candle_1 = [1700000000000, "100.0", "105.0", "99.0", "102.0", "10.0", 1700003599999]
    candle_2 = [1700003600000, "102.0", "108.0", "101.0", "107.0", "15.0", 1700007199999]

    results = parse_candles_response([candle_1, candle_2], "BTCUSDT", "1h", now_ms=1700010000000)
    assert len(results) == 2
    assert results[0].open_time == 1700000000000
    assert results[1].open_time == 1700003600000


def test_parse_candles_response_duplicate_timestamp():
    """Payload with duplicate open timestamps raises ValidationError."""
    candle_1 = [1700000000000, "100.0", "105.0", "99.0", "102.0", "10.0", 1700003599999]
    candle_2 = [1700000000000, "102.0", "108.0", "101.0", "107.0", "15.0", 1700003599999]

    with pytest.raises(ValidationError, match="Duplicate candle timestamp detected"):
        parse_candles_response([candle_1, candle_2], "BTCUSDT", "1h")


def test_parse_candles_response_out_of_order():
    """Payload with out-of-order candles raises ValidationError."""
    candle_1 = [1700003600000, "102.0", "108.0", "101.0", "107.0", "15.0", 1700007199999]
    candle_2 = [1700000000000, "100.0", "105.0", "99.0", "102.0", "10.0", 1700003599999]

    with pytest.raises(ValidationError, match="not in chronological order"):
        parse_candles_response([candle_1, candle_2], "BTCUSDT", "1h")


# ==============================================================================
# Client Single Candle Retrieval Tests (Mocked HTTP)
# ==============================================================================

def test_client_get_candles_success():
    """CandlestickClient successfully retrieves and parses candles."""
    mock_response = MagicMock(spec=requests.Response)
    mock_response.status_code = 200
    mock_response.json.return_value = [SAMPLE_RAW_KLINE]

    mock_session = MagicMock(spec=requests.Session)
    mock_session.get.return_value = mock_response

    client = CandlestickClient(session=mock_session)
    candles = client.get_candles(
        symbol="BTCUSDT",
        timeframe="1h",
        limit=50,
        now_ms=1700004000000,
    )

    assert len(candles) == 1
    assert candles[0].symbol == "BTCUSDT"
    assert candles[0].timeframe == "1h"
    assert candles[0].open_price == 65000.50

    mock_session.get.assert_called_once_with(
        "https://api.binance.com/api/v3/klines",
        params={"symbol": "BTCUSDT", "interval": "1h", "limit": 50},
        timeout=10.0,
    )


def test_client_get_candles_default_parameters():
    """get_candles uses default_interval and default_candle_limit when omitted."""
    mock_response = MagicMock(spec=requests.Response)
    mock_response.status_code = 200
    mock_response.json.return_value = []

    mock_session = MagicMock(spec=requests.Session)
    mock_session.get.return_value = mock_response

    client = CandlestickClient(session=mock_session)
    candles = client.get_candles("ETHUSDT")

    assert candles == []
    mock_session.get.assert_called_once_with(
        "https://api.binance.com/api/v3/klines",
        params={"symbol": "ETHUSDT", "interval": "1h", "limit": 100},
        timeout=10.0,
    )


def test_client_get_candles_closed_only_filtering():
    """closed_only=True omits incomplete forming candles."""
    candle_1 = [1700000000000, "100.0", "105.0", "99.0", "102.0", "10.0", 1700003599999]  # closed
    candle_2 = [1700003600000, "102.0", "108.0", "101.0", "107.0", "15.0", 1700007199999]  # still forming

    mock_response = MagicMock(spec=requests.Response)
    mock_response.status_code = 200
    mock_response.json.return_value = [candle_1, candle_2]

    mock_session = MagicMock(spec=requests.Session)
    mock_session.get.return_value = mock_response

    client = CandlestickClient(session=mock_session)

    # 1. Without filtering: returns both candles
    all_candles = client.get_candles(
        "BTCUSDT",
        timeframe="1h",
        now_ms=1700005000000,  # between candle_1 close and candle_2 close
        closed_only=False,
    )
    assert len(all_candles) == 2
    assert all_candles[0].is_closed is True
    assert all_candles[1].is_closed is False

    # 2. With closed_only=True: returns ONLY confirmed closed candle
    confirmed_candles = client.get_candles(
        "BTCUSDT",
        timeframe="1h",
        now_ms=1700005000000,
        closed_only=True,
    )
    assert len(confirmed_candles) == 1
    assert confirmed_candles[0].open_time == 1700000000000
    assert confirmed_candles[0].is_closed is True


def test_binance_market_data_client_has_get_candles():
    """Existing BinanceMarketDataClient instance has access to get_candles."""
    mock_response = MagicMock(spec=requests.Response)
    mock_response.status_code = 200
    mock_response.json.return_value = [SAMPLE_RAW_KLINE]

    mock_session = MagicMock(spec=requests.Session)
    mock_session.get.return_value = mock_response

    client = BinanceMarketDataClient(session=mock_session)
    candles = client.get_candles("SOLUSDT", timeframe="15m", limit=10, now_ms=1700004000000)

    assert len(candles) == 1
    assert candles[0].symbol == "SOLUSDT"
    assert candles[0].timeframe == "15m"


# ==============================================================================
# Multi-Timeframe Retrieval Tests
# ==============================================================================

def test_client_get_multi_timeframe_candles_success():
    """Retrieves candles across multiple timeframes without duplicating fetching logic."""
    mock_response = MagicMock(spec=requests.Response)
    mock_response.status_code = 200
    mock_response.json.return_value = [SAMPLE_RAW_KLINE]

    mock_session = MagicMock(spec=requests.Session)
    mock_session.get.return_value = mock_response

    client = CandlestickClient(session=mock_session)
    results = client.get_multi_timeframe_candles(
        symbol="BTCUSDT",
        timeframes=["1m", "15m", "1h"],
        limit=20,
        now_ms=1700004000000,
    )

    assert set(results.keys()) == {"1m", "15m", "1h"}
    assert len(results["1m"]) == 1
    assert results["1m"][0].timeframe == "1m"
    assert len(results["15m"]) == 1
    assert results["15m"][0].timeframe == "15m"
    assert len(results["1h"]) == 1
    assert results["1h"][0].timeframe == "1h"
    assert mock_session.get.call_count == 3


def test_client_get_multi_timeframe_candles_empty_sequence():
    """Empty timeframes sequence raises ValidationError."""
    client = CandlestickClient()
    with pytest.raises(ValidationError, match="cannot be empty"):
        client.get_multi_timeframe_candles("BTCUSDT", [])


def test_client_get_multi_symbol_candles_success():
    """Retrieves candles across multiple symbols."""
    mock_response = MagicMock(spec=requests.Response)
    mock_response.status_code = 200
    mock_response.json.return_value = [SAMPLE_RAW_KLINE]

    mock_session = MagicMock(spec=requests.Session)
    mock_session.get.return_value = mock_response

    client = CandlestickClient(session=mock_session)
    results = client.get_multi_symbol_candles(
        symbols=["BTCUSDT", "ETHUSDT"],
        timeframe="1h",
        limit=10,
        now_ms=1700004000000,
    )

    assert set(results.keys()) == {"BTCUSDT", "ETHUSDT"}
    assert len(results["BTCUSDT"]) == 1
    assert len(results["ETHUSDT"]) == 1
    assert mock_session.get.call_count == 2


def test_client_get_multi_symbol_candles_empty_sequence():
    """Empty symbols sequence raises ValidationError."""
    client = CandlestickClient()
    with pytest.raises(ValidationError, match="cannot be empty"):
        client.get_multi_symbol_candles([], timeframe="1h")


# ==============================================================================
# Error Handling & Network Resilience Tests
# ==============================================================================

def test_client_request_timeout():
    """Connection timeout raises NetworkError."""
    mock_session = MagicMock(spec=requests.Session)
    mock_session.get.side_effect = requests.exceptions.Timeout("Read timeout")

    client = CandlestickClient(session=mock_session)
    with pytest.raises(NetworkError, match="timed out"):
        client.get_candles("BTCUSDT")


def test_client_connection_error():
    """Connection failure raises NetworkError."""
    mock_session = MagicMock(spec=requests.Session)
    mock_session.get.side_effect = requests.exceptions.ConnectionError("Failed connection")

    client = CandlestickClient(session=mock_session)
    with pytest.raises(NetworkError, match="Connection error"):
        client.get_candles("BTCUSDT")


@pytest.mark.parametrize("status_code", [429, 418])
def test_client_rate_limiting(status_code):
    """HTTP 429 and 418 raise RateLimitError."""
    mock_response = MagicMock(spec=requests.Response)
    mock_response.status_code = status_code
    mock_response.text = "Rate limit hit"

    mock_session = MagicMock(spec=requests.Session)
    mock_session.get.return_value = mock_response

    client = CandlestickClient(session=mock_session)
    with pytest.raises(RateLimitError, match=f"HTTP {status_code}"):
        client.get_candles("BTCUSDT")


def test_client_symbol_not_found_code_1121():
    """Binance code -1121 on klines raises SymbolNotFoundError."""
    mock_response = MagicMock(spec=requests.Response)
    mock_response.status_code = 400
    mock_response.json.return_value = {"code": -1121, "msg": "Invalid symbol."}
    mock_response.text = '{"code": -1121, "msg": "Invalid symbol."}'

    mock_session = MagicMock(spec=requests.Session)
    mock_session.get.return_value = mock_response

    client = CandlestickClient(session=mock_session)
    with pytest.raises(SymbolNotFoundError, match="not found on Binance"):
        client.get_candles("UNKNOWNUSDT")


def test_client_symbol_not_found_404():
    """HTTP 404 response raises SymbolNotFoundError."""
    mock_response = MagicMock(spec=requests.Response)
    mock_response.status_code = 404
    mock_response.text = "Not Found"

    mock_session = MagicMock(spec=requests.Session)
    mock_session.get.return_value = mock_response

    client = CandlestickClient(session=mock_session)
    with pytest.raises(SymbolNotFoundError, match="404"):
        client.get_candles("BTCUSDT")


def test_client_server_error_500():
    """HTTP 500 raises MarketDataError."""
    mock_response = MagicMock(spec=requests.Response)
    mock_response.status_code = 500
    mock_response.text = "Internal Server Error"

    mock_session = MagicMock(spec=requests.Session)
    mock_session.get.return_value = mock_response

    client = CandlestickClient(session=mock_session)
    with pytest.raises(MarketDataError, match="HTTP 500"):
        client.get_candles("BTCUSDT")


def test_client_malformed_json_response():
    """Malformed JSON response raises ValidationError."""
    mock_response = MagicMock(spec=requests.Response)
    mock_response.status_code = 200
    mock_response.json.side_effect = ValueError("Invalid JSON")
    mock_response.text = "<html>502 Bad Gateway</html>"

    mock_session = MagicMock(spec=requests.Session)
    mock_session.get.return_value = mock_response

    client = CandlestickClient(session=mock_session)
    with pytest.raises(ValidationError, match="Malformed JSON"):
        client.get_candles("BTCUSDT")


# ==============================================================================
# Convenience Functions & Configuration Override Tests
# ==============================================================================

def test_fetch_candles_convenience_function():
    """fetch_candles delegates properly to client."""
    with patch.object(CandlestickClient, "get_candles", return_value=[]) as mock_get:
        res = fetch_candles("BTCUSDT", timeframe="4h", limit=50)
        assert res == []
        mock_get.assert_called_once_with(
            symbol="BTCUSDT",
            timeframe="4h",
            limit=50,
            now_ms=None,
            closed_only=False,
        )


def test_fetch_multi_timeframe_candles_convenience_function():
    """fetch_multi_timeframe_candles delegates properly to client."""
    with patch.object(
        CandlestickClient, "get_multi_timeframe_candles", return_value={}
    ) as mock_get_multi:
        res = fetch_multi_timeframe_candles("BTCUSDT", timeframes=["1h", "1d"])
        assert res == {}
        mock_get_multi.assert_called_once_with(
            symbol="BTCUSDT",
            timeframes=["1h", "1d"],
            limit=None,
            now_ms=None,
            closed_only=False,
        )


def test_candlestick_client_custom_config():
    """CandlestickClient adheres to custom config parameters."""
    custom_cfg = AppConfig(
        binance_public_base_url="https://api1.binance.com",
        binance_request_timeout_seconds=4.2,
        default_interval="4h",
        default_candle_limit=200,
    )

    mock_response = MagicMock(spec=requests.Response)
    mock_response.status_code = 200
    mock_response.json.return_value = []

    mock_session = MagicMock(spec=requests.Session)
    mock_session.get.return_value = mock_response

    client = CandlestickClient(config=custom_cfg, session=mock_session)
    client.get_candles("ADAUSDT")

    mock_session.get.assert_called_once_with(
        "https://api1.binance.com/api/v3/klines",
        params={"symbol": "ADAUSDT", "interval": "4h", "limit": 200},
        timeout=4.2,
    )


def test_candlestick_client_retry_policy_recovers_from_500():
    """CandlestickClient recovers from a transient HTTP 500 on get_candles."""
    mock_fail = MagicMock(spec=requests.Response)
    mock_fail.status_code = 500
    mock_fail.text = "Internal Server Error"

    mock_ok = MagicMock(spec=requests.Response)
    mock_ok.status_code = 200
    mock_ok.json.return_value = [SAMPLE_RAW_KLINE]

    mock_session = MagicMock(spec=requests.Session)
    mock_session.get.side_effect = [mock_fail, mock_ok]

    delays: list[float] = []
    policy = MarketDataRetryPolicy(
        config=MarketDataRetryConfig(max_attempts=3, base_delay_seconds=0.1),
        sleep_fn=delays.append,
    )
    client = CandlestickClient(session=mock_session, retry_policy=policy)

    candles = client.get_candles("BTCUSDT", "1h")
    assert len(candles) == 1
    assert candles[0].close_price == 65200.0
    assert mock_session.get.call_count == 2
    assert delays == [0.1]


def test_candlestick_client_retry_policy_exhaustion():
    """CandlestickClient raises MarketDataError once retry attempts are exhausted."""
    mock_503 = MagicMock(spec=requests.Response)
    mock_503.status_code = 503
    mock_503.text = "Service Unavailable"

    mock_session = MagicMock(spec=requests.Session)
    mock_session.get.return_value = mock_503

    delays: list[float] = []
    policy = MarketDataRetryPolicy(
        config=MarketDataRetryConfig(max_attempts=3, base_delay_seconds=0.1),
        sleep_fn=delays.append,
    )
    client = CandlestickClient(session=mock_session, retry_policy=policy)

    with pytest.raises(MarketDataError, match="HTTP 503.*after 3 attempts"):
        client.get_candles("BTCUSDT", "1h")

    assert mock_session.get.call_count == 3
    assert delays == [0.1, 0.2]


def test_candlestick_client_multi_timeframe_single_layer_retry():
    """get_multi_timeframe_candles retries each timeframe individually without nested multiplication."""
    # 1h succeeds on 2nd attempt; 4h succeeds on 1st attempt
    mock_1h_fail = MagicMock(spec=requests.Response)
    mock_1h_fail.status_code = 502
    mock_1h_fail.text = "Bad Gateway"

    mock_1h_ok = MagicMock(spec=requests.Response)
    mock_1h_ok.status_code = 200
    mock_1h_ok.json.return_value = [SAMPLE_RAW_KLINE]

    mock_4h_ok = MagicMock(spec=requests.Response)
    mock_4h_ok.status_code = 200
    mock_4h_ok.json.return_value = [SAMPLE_RAW_KLINE]

    mock_session = MagicMock(spec=requests.Session)
    mock_session.get.side_effect = [mock_1h_fail, mock_1h_ok, mock_4h_ok]

    delays: list[float] = []
    policy = MarketDataRetryPolicy(
        config=MarketDataRetryConfig(max_attempts=3, base_delay_seconds=0.1),
        sleep_fn=delays.append,
    )
    client = CandlestickClient(session=mock_session, retry_policy=policy)

    res = client.get_multi_timeframe_candles("BTCUSDT", ["1h", "4h"])
    assert len(res["1h"]) == 1
    assert len(res["4h"]) == 1
    # Total requests: exactly 2 for 1h (1 fail + 1 ok) + 1 for 4h = 3 total, exactly 1 sleep
    assert mock_session.get.call_count == 3
    assert delays == [0.1]
