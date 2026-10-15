"""Unit tests for Binance Spot standalone public WebSocket client module.

Validates:
1. Subscription creation, interval validation, stream name formatting, and URL generation.
2. Configuration validation, timeout constraints, and zero-credential enforcement.
3. Defensive JSON decoding and message envelope parsing (direct and combined streams).
4. Strict OHLC invariant validation, timestamp validation, and boolean 'x' enforcement.
5. In-memory mocked connector connection, message receiving, and clean closure lifecycle.
6. Local loopback WebSocket server end-to-end integration without network dependency.
7. Verification that the client produces zero side effects on scanner, SQLite, or Telegram.
"""

from __future__ import annotations

import asyncio
import json
import math
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock
import pytest
import websockets
from websockets.exceptions import ConnectionClosed

from src.candlestick import Candle
from src.websocket_client import (
    DEFAULT_BINANCE_COMBINED_BASE_URL,
    DEFAULT_BINANCE_WS_BASE_URL,
    SUPPORTED_KLINE_INTERVALS,
    BinanceWebSocketClient,
    CandleEligibilityResult,
    CandleEligibilityStatus,
    ClosedCandleFilter,
    ClosedCandleValidator,
    StreamSubscription,
    WebSocketConfig,
    WebSocketConnectionError,
    WebSocketKlineEvent,
    WebSocketMessageError,
    WebSocketValidationError,
    build_combined_stream_url,
    build_stream_name,
    build_subscribe_message,
    build_unsubscribe_message,
    convert_kline_event_to_candle,
    kline_event_to_canonical_candle,
    normalize_subscription,
    parse_kline_event,
)


# ==============================================================================
# Sample Fixtures
# ==============================================================================

SAMPLE_DIRECT_KLINE = {
    "e": "kline",
    "E": 1672515782136,
    "s": "BTCUSDT",
    "k": {
        "t": 1672515780000,
        "T": 1672515839999,
        "s": "BTCUSDT",
        "i": "1m",
        "f": 100,
        "L": 200,
        "o": "16500.00",
        "c": "16550.00",
        "h": "16600.00",
        "l": "16450.00",
        "v": "100.5",
        "n": 50,
        "x": False,
        "q": "1660000.00",
        "V": "60.0",
        "Q": "990000.00",
        "B": "0",
    },
}

SAMPLE_COMBINED_KLINE = {
    "stream": "btcusdt@kline_1m",
    "data": SAMPLE_DIRECT_KLINE,
}


# ==============================================================================
# 1. Stream Subscription & URL Generation Tests
# ==============================================================================

def test_stream_subscription_valid_intervals():
    """Verify subscription normalizes symbol and formats stream name correctly."""
    intervals_to_test = ("1m", "5m", "15m", "1h", "4h", "1d")
    for interval in intervals_to_test:
        sub = StreamSubscription(symbol="btcusdt", interval=interval)
        assert sub.symbol == "BTCUSDT"
        assert sub.interval == interval
        assert sub.stream_name == f"btcusdt@kline_{interval}"


def test_normalize_subscription_from_tuple_or_object():
    """Verify normalize_subscription handles both objects and tuples."""
    sub1 = normalize_subscription(("ETHUSDT", "5m"))
    assert sub1.symbol == "ETHUSDT"
    assert sub1.interval == "5m"

    sub2 = normalize_subscription(StreamSubscription("solusdt", "15m"))
    assert sub2.symbol == "SOLUSDT"
    assert sub2.interval == "15m"


@pytest.mark.parametrize("invalid_sub", [None, 123, "BTCUSDT", ("BTCUSDT",), ("A", "B", "C")])
def test_normalize_subscription_invalid(invalid_sub):
    """Verify normalize_subscription rejects invalid types."""
    with pytest.raises(WebSocketValidationError):
        normalize_subscription(invalid_sub)


@pytest.mark.parametrize("invalid_symbol", ["", "   ", "BTC/USDT", "BTC-USDT", "A" * 25, 123, None])
def test_stream_subscription_invalid_symbol(invalid_symbol):
    """Verify invalid symbols raise WebSocketValidationError."""
    with pytest.raises(WebSocketValidationError):
        StreamSubscription(symbol=invalid_symbol, interval="1h")


@pytest.mark.parametrize("invalid_interval", ["", "2m", "10m", "invalid", None, 60])
def test_stream_subscription_invalid_interval(invalid_interval):
    """Verify unsupported kline intervals raise WebSocketValidationError."""
    with pytest.raises(WebSocketValidationError):
        StreamSubscription(symbol="BTCUSDT", interval=invalid_interval)


def test_build_stream_name():
    """Verify standalone build_stream_name utility."""
    assert build_stream_name("BTCUSDT", "1h") == "btcusdt@kline_1h"
    assert build_stream_name("ethusdt", "5m") == "ethusdt@kline_5m"


def test_build_combined_stream_url_success():
    """Verify combined stream URL construction with multiple streams."""
    streams = ["btcusdt@kline_1h", "ethusdt@kline_5m"]
    url = build_combined_stream_url(DEFAULT_BINANCE_COMBINED_BASE_URL, streams)
    expected = f"{DEFAULT_BINANCE_COMBINED_BASE_URL}?streams=btcusdt@kline_1h/ethusdt@kline_5m"
    assert url == expected


def test_build_combined_stream_url_empty_raises():
    """Verify empty streams sequence raises WebSocketValidationError."""
    with pytest.raises(WebSocketValidationError, match="empty streams list"):
        build_combined_stream_url(DEFAULT_BINANCE_COMBINED_BASE_URL, [])


def test_build_subscribe_and_unsubscribe_messages():
    """Verify payload generation for SUBSCRIBE and UNSUBSCRIBE control messages."""
    streams = ["btcusdt@kline_1m", "ethusdt@kline_1m"]
    sub_msg = build_subscribe_message(streams, request_id=42)
    parsed_sub = json.loads(sub_msg)
    assert parsed_sub["method"] == "SUBSCRIBE"
    assert parsed_sub["params"] == streams
    assert parsed_sub["id"] == 42

    unsub_msg = build_unsubscribe_message(streams, request_id=43)
    parsed_unsub = json.loads(unsub_msg)
    assert parsed_unsub["method"] == "UNSUBSCRIBE"
    assert parsed_unsub["params"] == streams
    assert parsed_unsub["id"] == 43


@pytest.mark.parametrize("invalid_streams", [[], (), None])
def test_build_subscribe_unsubscribe_empty_raises(invalid_streams):
    """Verify empty streams for control messages raise WebSocketValidationError."""
    with pytest.raises(WebSocketValidationError):
        build_subscribe_message(invalid_streams)
    with pytest.raises(WebSocketValidationError):
        build_unsubscribe_message(invalid_streams)


# ==============================================================================
# 2. WebSocketConfig Validation Tests
# ==============================================================================

def test_websocket_config_defaults():
    """Verify default endpoints and positive timeout defaults."""
    cfg = WebSocketConfig()
    assert cfg.base_url == DEFAULT_BINANCE_WS_BASE_URL
    assert cfg.combined_base_url == DEFAULT_BINANCE_COMBINED_BASE_URL
    assert cfg.endpoint_url is None
    assert cfg.open_timeout_seconds > 0.0
    assert cfg.ping_interval_seconds > 0.0
    assert cfg.ping_timeout_seconds > 0.0
    assert cfg.close_timeout_seconds > 0.0


def test_websocket_config_custom_endpoint():
    """Verify custom local endpoint URL is accepted."""
    cfg = WebSocketConfig(endpoint_url="ws://127.0.0.1:8765/ws")
    assert cfg.endpoint_url == "ws://127.0.0.1:8765/ws"


@pytest.mark.parametrize("invalid_url", [
    "http://stream.binance.com",
    "https://stream.binance.com",
    "ftp://stream.binance.com",
    "stream.binance.com",
    "",
    "   ",
])
def test_websocket_config_invalid_scheme(invalid_url):
    """Verify non-ws/wss URLs raise WebSocketValidationError."""
    with pytest.raises(WebSocketValidationError):
        WebSocketConfig(base_url=invalid_url)


def test_websocket_config_embedded_credentials_forbidden():
    """Verify embedded credentials in URL trigger security violation."""
    with pytest.raises(WebSocketValidationError, match="Security Violation"):
        WebSocketConfig(base_url="wss://user:pass@stream.binance.com:9443/ws")


@pytest.mark.parametrize("invalid_timeout", [0, -1, -5.0, math.nan, math.inf, True, False, "10"])
def test_websocket_config_invalid_timeouts(invalid_timeout):
    """Verify negative, zero, non-finite, and boolean timeouts raise ValidationError."""
    with pytest.raises(WebSocketValidationError):
        WebSocketConfig(open_timeout_seconds=invalid_timeout)
    with pytest.raises(WebSocketValidationError):
        WebSocketConfig(ping_interval_seconds=invalid_timeout)
    with pytest.raises(WebSocketValidationError):
        WebSocketConfig(ping_timeout_seconds=invalid_timeout)
    with pytest.raises(WebSocketValidationError):
        WebSocketConfig(close_timeout_seconds=invalid_timeout)


# ==============================================================================
# 3. Message Parsing & Invariant Validation Tests
# ==============================================================================

def test_parse_direct_kline_message_success():
    """Verify successful parsing of direct Binance kline payload."""
    raw = json.dumps(SAMPLE_DIRECT_KLINE)
    event = parse_kline_event(raw)
    assert event is not None
    assert event.event_type == "kline"
    assert event.event_time == 1672515782136
    assert event.symbol == "BTCUSDT"
    assert event.interval == "1m"
    assert event.open_time == 1672515780000
    assert event.close_time == 1672515839999
    assert event.open == 16500.00
    assert event.close == 16550.00
    assert event.high == 16600.00
    assert event.low == 16450.00
    assert event.volume == 100.5
    assert event.is_closed is False
    assert event.first_trade_id == 100
    assert event.last_trade_id == 200
    assert event.quote_volume == 1660000.00
    assert event.trade_count == 50
    assert event.taker_buy_base_volume == 60.0
    assert event.taker_buy_quote_volume == 990000.00
    assert event.stream_name is None


def test_parse_combined_stream_kline_message_success():
    """Verify successful parsing of combined stream envelope and unboxing."""
    raw = json.dumps(SAMPLE_COMBINED_KLINE)
    event = parse_kline_event(raw)
    assert event is not None
    assert event.symbol == "BTCUSDT"
    assert event.stream_name == "btcusdt@kline_1m"
    assert event.is_closed is False


def test_parse_closed_kline_flag():
    """Verify is_closed flag evaluates to True when x is True."""
    payload = json.loads(json.dumps(SAMPLE_DIRECT_KLINE))
    payload["k"]["x"] = True
    event = parse_kline_event(payload)
    assert event is not None
    assert event.is_closed is True


def test_parse_subscription_ack_returns_none():
    """Verify subscription ACK message returns None without error."""
    ack_msg = json.dumps({"result": None, "id": 1})
    event = parse_kline_event(ack_msg)
    assert event is None


def test_parse_binance_error_message_raises():
    """Verify exchange error payloads raise WebSocketMessageError."""
    err_msg = json.dumps({"error": {"code": 2, "msg": "Invalid request parameter"}, "id": 1})
    with pytest.raises(WebSocketMessageError, match="Binance WebSocket error response"):
        parse_kline_event(err_msg)


@pytest.mark.parametrize("malformed_json", [
    "not-json",
    "{missing_quotes: 1}",
    "[{broken",
    "",
])
def test_parse_malformed_json_raises(malformed_json):
    """Verify malformed JSON raises WebSocketMessageError."""
    with pytest.raises(WebSocketMessageError, match="Malformed JSON"):
        parse_kline_event(malformed_json)


@pytest.mark.parametrize("non_dict_payload", [
    "[1, 2, 3]",
    '"just_a_string"',
    "12345",
    "true",
])
def test_parse_non_dict_payload_raises(non_dict_payload):
    """Verify non-dict JSON payloads raise WebSocketMessageError."""
    with pytest.raises(WebSocketMessageError, match="Expected JSON object"):
        parse_kline_event(non_dict_payload)


def test_parse_unexpected_event_type_raises():
    """Verify non-kline events (e.g. 24hrTicker) raise WebSocketMessageError."""
    payload = {"e": "24hrTicker", "E": 123456789, "s": "BTCUSDT"}
    with pytest.raises(WebSocketMessageError, match="Unsupported event type: '24hrTicker'"):
        parse_kline_event(payload)


def test_parse_missing_event_type_raises():
    """Verify missing event type field 'e' raises WebSocketMessageError."""
    payload = {"E": 123456789, "s": "BTCUSDT"}
    with pytest.raises(WebSocketMessageError, match="Missing required event type field 'e'"):
        parse_kline_event(payload)


@pytest.mark.parametrize("missing_field", ["E", "s", "k"])
def test_parse_missing_top_level_fields_raises(missing_field):
    """Verify missing top level required fields raise WebSocketMessageError."""
    payload = json.loads(json.dumps(SAMPLE_DIRECT_KLINE))
    del payload[missing_field]
    with pytest.raises(WebSocketMessageError, match=f"Missing required.*{missing_field}"):
        parse_kline_event(payload)


@pytest.mark.parametrize("missing_k_field", ["t", "T", "s", "i", "o", "c", "h", "l", "v", "x"])
def test_parse_missing_inner_kline_fields_raises(missing_k_field):
    """Verify missing inner kline fields raise WebSocketMessageError."""
    payload = json.loads(json.dumps(SAMPLE_DIRECT_KLINE))
    del payload["k"][missing_k_field]
    with pytest.raises(WebSocketMessageError, match="Missing required fields in kline block"):
        parse_kline_event(payload)


def test_parse_symbol_mismatch_raises():
    """Verify mismatch between top-level and inner symbol raises WebSocketValidationError."""
    payload = json.loads(json.dumps(SAMPLE_DIRECT_KLINE))
    payload["s"] = "BTCUSDT"
    payload["k"]["s"] = "ETHUSDT"
    with pytest.raises(WebSocketValidationError, match="Symbol mismatch"):
        parse_kline_event(payload)


def test_parse_timestamp_inversion_raises():
    """Verify close_time earlier than open_time raises WebSocketValidationError."""
    payload = json.loads(json.dumps(SAMPLE_DIRECT_KLINE))
    payload["k"]["t"] = 2000000
    payload["k"]["T"] = 1000000
    with pytest.raises(WebSocketValidationError, match="close_time.*cannot be earlier than open_time"):
        parse_kline_event(payload)


@pytest.mark.parametrize("ohlc_mutation,expected_err", [
    ({"h": "16400.00", "o": "16500.00"}, "high.*cannot be lower than open"),
    ({"o": "16000.00", "h": "16400.00", "c": "16550.00"}, "high.*cannot be lower than close"),
    ({"o": "16000.00", "c": "16000.00", "h": "16200.00", "l": "16300.00"}, "high.*cannot be lower than low"),
    ({"l": "16550.00", "o": "16500.00"}, "low.*cannot be higher than open"),
    ({"h": "16800.00", "o": "16700.00", "l": "16600.00", "c": "16550.00"}, "low.*cannot be higher than close"),
])
def test_parse_ohlc_invariants_raises(ohlc_mutation, expected_err):
    """Verify OHLC invariant breaches raise WebSocketValidationError."""
    payload = json.loads(json.dumps(SAMPLE_DIRECT_KLINE))
    for k, v in ohlc_mutation.items():
        payload["k"][k] = v
    with pytest.raises(WebSocketValidationError, match=expected_err):
        parse_kline_event(payload)


@pytest.mark.parametrize("invalid_x", ["true", "false", 1, 0, None, [True]])
def test_parse_non_bool_is_closed_raises(invalid_x):
    """Verify non-boolean 'x' values raise WebSocketValidationError."""
    payload = json.loads(json.dumps(SAMPLE_DIRECT_KLINE))
    payload["k"]["x"] = invalid_x
    with pytest.raises(WebSocketValidationError, match="Invalid is_closed flag 'x'"):
        parse_kline_event(payload)


@pytest.mark.parametrize("invalid_price", ["not-a-number", "-100.0", "0.0", "inf", "nan"])
def test_parse_invalid_prices_raises(invalid_price):
    """Verify non-numeric, negative, zero, and non-finite prices raise ValidationError."""
    payload = json.loads(json.dumps(SAMPLE_DIRECT_KLINE))
    payload["k"]["c"] = invalid_price
    with pytest.raises((WebSocketValidationError, WebSocketMessageError)):
        parse_kline_event(payload)


def test_parse_negative_volume_raises():
    """Verify negative volume raises WebSocketValidationError."""
    payload = json.loads(json.dumps(SAMPLE_DIRECT_KLINE))
    payload["k"]["v"] = "-0.5"
    with pytest.raises(WebSocketValidationError, match="Negative value for volume"):
        parse_kline_event(payload)


# ==============================================================================
# Helper for Running Async Tests Without pytest-asyncio
# ==============================================================================

def async_test(coro_fn):
    """Decorator to run async test coroutines synchronously via asyncio.run."""
    import functools
    @functools.wraps(coro_fn)
    def wrapper(*args, **kwargs):
        return asyncio.run(coro_fn(*args, **kwargs))
    return wrapper


# ==============================================================================
# 4. Client Lifecycle & In-Memory Mock Tests
# ==============================================================================

@async_test
async def test_client_init_and_url_generation():
    """Verify client constructor normalizes subscriptions and generates combined URL."""
    client = BinanceWebSocketClient([("BTCUSDT", "1h"), ("ETHUSDT", "5m")])
    assert len(client.subscriptions) == 2
    assert "btcusdt@kline_1h" in client.stream_names
    assert "ethusdt@kline_5m" in client.stream_names
    url = client.get_connection_url()
    assert url == f"{DEFAULT_BINANCE_COMBINED_BASE_URL}?streams=btcusdt@kline_1h/ethusdt@kline_5m"


def test_client_init_empty_subscriptions_raises():
    """Verify client raises WebSocketValidationError when given empty subscriptions."""
    with pytest.raises(WebSocketValidationError, match="Subscriptions sequence cannot be empty"):
        BinanceWebSocketClient([])


def test_client_init_duplicate_subscriptions_raises():
    """Verify client raises WebSocketValidationError on duplicate subscriptions."""
    with pytest.raises(WebSocketValidationError, match="Duplicate stream subscription detected"):
        BinanceWebSocketClient([("BTCUSDT", "1h"), ("btcusdt", "1h")])


@async_test
async def test_client_connection_lifecycle_mock_connector():
    """Verify client connect, receive, and close lifecycle with an injected mock connector."""
    mock_ws = AsyncMock()
    mock_ws.recv = AsyncMock(side_effect=[
        json.dumps(SAMPLE_COMBINED_KLINE),
        json.dumps({"result": None, "id": 1}),
        ConnectionClosed(None, None),
    ])
    mock_ws.close = AsyncMock()

    mock_connector = AsyncMock(return_value=mock_ws)

    client = BinanceWebSocketClient(
        [("BTCUSDT", "1m")],
        connector=mock_connector,
    )

    assert not client.is_connected
    await client.connect()
    assert client.is_connected
    mock_connector.assert_called_once()

    # First message: valid kline event
    event = await client.receive_event()
    assert isinstance(event, WebSocketKlineEvent)
    assert event.symbol == "BTCUSDT"

    # Second message: control ACK returns None
    ack = await client.receive_event()
    assert ack is None

    # Third message: connection closure raises WebSocketConnectionError
    with pytest.raises(WebSocketConnectionError, match="WebSocket closed by peer"):
        await client.receive_event()

    assert not client.is_connected

    # Clean close
    await client.close()
    mock_ws.close.assert_called()


@async_test
async def test_client_async_context_manager():
    """Verify client functions cleanly as an asynchronous context manager."""
    mock_ws = AsyncMock()
    mock_ws.recv = AsyncMock(return_value=json.dumps(SAMPLE_DIRECT_KLINE))
    mock_ws.close = AsyncMock()
    mock_connector = AsyncMock(return_value=mock_ws)

    async with BinanceWebSocketClient([("BTCUSDT", "1m")], connector=mock_connector) as client:
        assert client.is_connected
        event = await client.receive_event()
        assert event is not None
        assert event.symbol == "BTCUSDT"

    assert not client.is_connected
    mock_ws.close.assert_called_once()


@async_test
async def test_client_receive_when_not_connected_raises():
    """Verify attempting to receive before connect raises WebSocketConnectionError."""
    client = BinanceWebSocketClient([("BTCUSDT", "1m")])
    with pytest.raises(WebSocketConnectionError, match="not connected"):
        await client.receive_raw()
    with pytest.raises(WebSocketConnectionError, match="not connected"):
        await client.receive_event()


@async_test
async def test_client_dynamic_subscribe_and_unsubscribe():
    """Verify client sends dynamic SUBSCRIBE and UNSUBSCRIBE control frames."""
    mock_ws = AsyncMock()
    mock_ws.send = AsyncMock()
    mock_ws.close = AsyncMock()
    mock_connector = AsyncMock(return_value=mock_ws)

    async with BinanceWebSocketClient([("BTCUSDT", "1m")], connector=mock_connector) as client:
        await client.subscribe([("ETHUSDT", "5m")])
        mock_ws.send.assert_called_once()
        sent_sub_msg = json.loads(mock_ws.send.call_args[0][0])
        assert sent_sub_msg["method"] == "SUBSCRIBE"
        assert "ethusdt@kline_5m" in sent_sub_msg["params"]
        assert "ethusdt@kline_5m" in client.stream_names

        # Unsubscribe
        mock_ws.send.reset_mock()
        await client.unsubscribe([("ETHUSDT", "5m")])
        mock_ws.send.assert_called_once()
        sent_unsub_msg = json.loads(mock_ws.send.call_args[0][0])
        assert sent_unsub_msg["method"] == "UNSUBSCRIBE"
        assert "ethusdt@kline_5m" in sent_unsub_msg["params"]
        assert "ethusdt@kline_5m" not in client.stream_names


@async_test
async def test_client_listen_generator():
    """Verify listen() async generator yields events and terminates on disconnect."""
    mock_ws = AsyncMock()
    mock_ws.recv = AsyncMock(side_effect=[
        json.dumps(SAMPLE_COMBINED_KLINE),
        json.dumps(SAMPLE_COMBINED_KLINE),
        ConnectionClosed(None, None),
    ])
    mock_ws.close = AsyncMock()
    mock_connector = AsyncMock(return_value=mock_ws)

    client = BinanceWebSocketClient([("BTCUSDT", "1m")], connector=mock_connector)
    await client.connect()

    events: list[WebSocketKlineEvent] = []
    async for ev in client.listen():
        events.append(ev)

    assert len(events) == 2
    assert all(isinstance(e, WebSocketKlineEvent) for e in events)
    assert not client.is_connected


# ==============================================================================
# 5. Local Loopback WebSocket Server Test (End-to-End Mock)
# ==============================================================================

@async_test
async def test_client_local_loopback_server_e2e():
    """Run an isolated local WebSocket server on 127.0.0.1 to verify actual socket communication."""
    events_to_send = [
        json.dumps(SAMPLE_COMBINED_KLINE),
        json.dumps({"result": None, "id": 1}),
        json.dumps(SAMPLE_COMBINED_KLINE),
    ]

    async def server_handler(ws):
        for msg in events_to_send:
            await ws.send(msg)
            await asyncio.sleep(0.01)
        # Keep open briefly then close
        await asyncio.sleep(0.05)
        await ws.close()

    async with websockets.serve(server_handler, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        cfg = WebSocketConfig(endpoint_url=f"ws://127.0.0.1:{port}")

        async with BinanceWebSocketClient([("BTCUSDT", "1m")], config=cfg) as client:
            assert client.is_connected
            # First event
            ev1 = await client.receive_event()
            assert ev1 is not None
            assert ev1.symbol == "BTCUSDT"

            # Control ACK
            ev2 = await client.receive_event()
            assert ev2 is None

            # Third event
            ev3 = await client.receive_event()
            assert ev3 is not None
            assert ev3.symbol == "BTCUSDT"


# ==============================================================================
# 6. Safety & Zero Side Effects Verification
# ==============================================================================

def test_client_has_no_scanner_or_db_side_effects():
    """Verify that importing and creating BinanceWebSocketClient causes zero database or scanner side effects."""
    db_file = Path("forward_tracking.db")
    db_mtime_before = db_file.stat().st_mtime if db_file.exists() else None

    # Instantiate client
    client = BinanceWebSocketClient([("BTCUSDT", "1h")])
    assert client is not None

    # Check DB was not modified
    if db_file.exists():
        assert db_file.stat().st_mtime == db_mtime_before

    # Verify no lock file created
    lock_file = Path("forward_tracking.db.lock")
    assert not lock_file.exists()


# ==============================================================================
# 7. WS-3: Canonical Candle Conversion Unit Tests
# ==============================================================================

def make_test_kline_event(
    symbol: str = "BTCUSDT",
    interval: str = "1h",
    open_time: int = 1728996400000,
    close_time: int = 1728999999999,
    event_time: int = 1729000000123,
    open_price: float = 65000.12345678,
    high_price: float = 66000.87654321,
    low_price: float = 64500.24681357,
    close_price: float = 65500.98765432,
    volume: float = 120.55555555,
    is_closed: bool = True,
) -> WebSocketKlineEvent:
    """Helper factory for valid WebSocketKlineEvent instances."""
    return WebSocketKlineEvent(
        event_type="kline",
        event_time=event_time,
        symbol=symbol,
        interval=interval,
        open_time=open_time,
        close_time=close_time,
        open_price=open_price,
        high_price=high_price,
        low_price=low_price,
        close_price=close_price,
        volume=volume,
        is_closed=is_closed,
        first_trade_id=1,
        last_trade_id=100,
        quote_volume=volume * close_price,
        trade_count=100,
        taker_buy_base_volume=volume * 0.5,
        taker_buy_quote_volume=volume * close_price * 0.5,
    )


def test_convert_forming_kline_returns_none():
    """Forming kline (is_closed=False) must return None, never a canonical Candle."""
    forming_event = make_test_kline_event(is_closed=False)
    assert convert_kline_event_to_candle(forming_event) is None
    assert kline_event_to_canonical_candle(forming_event) is None
    assert forming_event.to_canonical_candle() is None


def test_convert_closed_kline_maps_all_fields_correctly():
    """Confirmed closed kline maps cleanly to canonical Candle representation."""
    event = make_test_kline_event(
        symbol="BTCUSDT",
        interval="1h",
        open_time=1728996400000,
        close_time=1728999999999,
        open_price=65000.25,
        high_price=66200.50,
        low_price=64800.10,
        close_price=65900.75,
        volume=142.85,
        is_closed=True,
    )

    candle = convert_kline_event_to_candle(event)
    assert candle is not None
    assert isinstance(candle, Candle)
    assert candle.symbol == "BTCUSDT"
    assert candle.timeframe == "1h"
    assert candle.open_time == 1728996400000
    assert candle.close_time == 1728999999999
    assert candle.open_price == 65000.25
    assert candle.high_price == 66200.50
    assert candle.low_price == 64800.10
    assert candle.close_price == 65900.75
    assert candle.volume == 142.85
    assert candle.is_closed is True
    assert candle.is_forming is False

    # Verify canonical Candle aliases
    assert candle.open == candle.open_price
    assert candle.high == candle.high_price
    assert candle.low == candle.low_price
    assert candle.close == candle.close_price


def test_convert_preserves_timestamp_units_and_close_time_semantics():
    """Close time must preserve inclusive kline close timestamp (k.T), never event receipt time."""
    event = make_test_kline_event(
        open_time=1728996400000,
        close_time=1728999999999,
        event_time=1729000000888,  # Receipt time differs from candle close time
    )
    candle = convert_kline_event_to_candle(event)
    assert candle is not None
    assert candle.close_time == 1728999999999
    assert candle.close_time != event.event_time
    assert candle.open_time == 1728996400000
    # Inclusive 1h duration: close_time - open_time + 1 == 3,600,000 ms
    assert candle.close_time - candle.open_time + 1 == 3_600_000


def test_convert_preserves_float_precision_without_rounding():
    """OHLCV floats must be preserved without loss of precision or display formatting."""
    precise_open = 65432.123456789
    precise_high = 66543.987654321
    precise_low = 64321.112233445
    precise_close = 65999.887766554
    precise_vol = 987.654321098

    event = make_test_kline_event(
        open_price=precise_open,
        high_price=precise_high,
        low_price=precise_low,
        close_price=precise_close,
        volume=precise_vol,
        is_closed=True,
    )
    candle = convert_kline_event_to_candle(event)
    assert candle is not None
    assert candle.open_price == precise_open
    assert candle.high_price == precise_high
    assert candle.low_price == precise_low
    assert candle.close_price == precise_close
    assert candle.volume == precise_vol


def test_convert_expected_symbol_and_interval_filtering():
    """Enforce expected symbol and interval validation when specified."""
    event = make_test_kline_event(symbol="BTCUSDT", interval="1h")

    # Matching expectations pass
    assert convert_kline_event_to_candle(event, expected_symbol="BTCUSDT", expected_interval="1h") is not None
    assert convert_kline_event_to_candle(event, expected_symbol="btcusdt", expected_interval="1h") is not None

    # Mismatched symbol raises WebSocketValidationError
    with pytest.raises(WebSocketValidationError, match="Symbol mismatch"):
        convert_kline_event_to_candle(event, expected_symbol="ETHUSDT")

    # Mismatched interval raises WebSocketValidationError
    with pytest.raises(WebSocketValidationError, match="Interval mismatch"):
        convert_kline_event_to_candle(event, expected_interval="15m")


def test_convert_invalid_type_raises():
    """Passing a non-WebSocketKlineEvent object must raise WebSocketValidationError."""
    with pytest.raises(WebSocketValidationError, match="Expected WebSocketKlineEvent"):
        convert_kline_event_to_candle({"symbol": "BTCUSDT"})  # type: ignore[arg-type]


def test_convert_invalid_timestamps_raises():
    """Invalid timestamps must raise WebSocketMessageError."""
    # Negative open_time
    ev1 = make_test_kline_event(open_time=-1)
    with pytest.raises(WebSocketMessageError, match="Invalid open_time"):
        convert_kline_event_to_candle(ev1)

    # Negative close_time
    ev2 = make_test_kline_event(close_time=-10)
    with pytest.raises(WebSocketMessageError, match="Invalid close_time"):
        convert_kline_event_to_candle(ev2)

    # Inverted timestamps: close_time < open_time
    ev3 = make_test_kline_event(open_time=2000, close_time=1000)
    with pytest.raises(WebSocketMessageError, match="close_time.*cannot be earlier than open_time"):
        convert_kline_event_to_candle(ev3)


def test_convert_invalid_numeric_values_and_invariants_raises():
    """Invalid numeric values, NaN, infinity, and OHLC invariant violations must raise."""
    # NaN price
    ev_nan = make_test_kline_event(open_price=float("nan"))
    with pytest.raises(WebSocketMessageError, match="Invalid open_price"):
        convert_kline_event_to_candle(ev_nan)

    # Infinite price
    ev_inf = make_test_kline_event(close_price=float("inf"))
    with pytest.raises(WebSocketMessageError, match="Invalid close_price"):
        convert_kline_event_to_candle(ev_inf)

    # Negative price
    ev_neg = make_test_kline_event(low_price=-100.0)
    with pytest.raises(WebSocketMessageError, match="Invalid low_price"):
        convert_kline_event_to_candle(ev_neg)

    # Negative volume
    ev_vol = make_test_kline_event(volume=-0.01)
    with pytest.raises(WebSocketMessageError, match="Invalid volume"):
        convert_kline_event_to_candle(ev_vol)

    # OHLC Invariants: high < open
    ev_h_o = make_test_kline_event(open_price=65000.0, high_price=64000.0, low_price=63000.0, close_price=64500.0)
    with pytest.raises(WebSocketMessageError, match="high.*cannot be lower than open"):
        convert_kline_event_to_candle(ev_h_o)

    # OHLC Invariants: high < close
    ev_h_c = make_test_kline_event(open_price=64000.0, high_price=65000.0, low_price=63000.0, close_price=65500.0)
    with pytest.raises(WebSocketMessageError, match="high.*cannot be lower than close"):
        convert_kline_event_to_candle(ev_h_c)

    # OHLC Invariants: low > open
    ev_l_o = make_test_kline_event(open_price=64000.0, high_price=66000.0, low_price=64500.0, close_price=65000.0)
    with pytest.raises(WebSocketMessageError, match="low.*cannot be higher than open"):
        convert_kline_event_to_candle(ev_l_o)

    # OHLC Invariants: low > close
    ev_l_c = make_test_kline_event(open_price=65000.0, high_price=66000.0, low_price=64500.0, close_price=64000.0)
    with pytest.raises(WebSocketMessageError, match="low.*cannot be higher than close"):
        convert_kline_event_to_candle(ev_l_c)


# ==============================================================================
# 8. WS-3: Closed Candle Validator & Gating Unit Tests
# ==============================================================================

def test_validator_forming_kline_not_emitted():
    """Forming klines must be classified as FORMING and not emitted as eligible candles."""
    validator = ClosedCandleValidator()
    event = make_test_kline_event(is_closed=False)

    res = validator.process_event(event)
    assert res.status == CandleEligibilityStatus.FORMING
    assert res.is_forming is True
    assert res.is_eligible is False
    assert res.candle is None

    assert validator.filter_event(event) is None
    assert validator.get_watermark("BTCUSDT", "1h") == (None, None)
    assert validator.history_size("BTCUSDT", "1h") == 0


def test_validator_first_closed_candle_eligible():
    """Initial observed closed candle for a stream must be classified as ELIGIBLE."""
    validator = ClosedCandleValidator()
    event = make_test_kline_event(open_time=1728996400000, close_time=1728999999999, is_closed=True)

    res = validator.process_event(event)
    assert res.status == CandleEligibilityStatus.ELIGIBLE
    assert res.is_eligible is True
    assert res.candle is not None
    assert isinstance(res.candle, Candle)

    assert validator.get_watermark("BTCUSDT", "1h") == (1728996400000, 1728999999999)
    assert validator.history_size("BTCUSDT", "1h") == 1


def test_validator_duplicate_detection_does_not_reemit():
    """Exact duplicate closed candle events must be detected and not emitted as eligible."""
    validator = ClosedCandleValidator()
    event = make_test_kline_event(open_time=1728996400000, is_closed=True)

    # First arrival: ELIGIBLE
    res1 = validator.process_event(event)
    assert res1.status == CandleEligibilityStatus.ELIGIBLE
    assert res1.is_eligible is True

    # Check is_duplicate helper
    assert validator.is_duplicate(event) is True

    # Second arrival (retransmission): DUPLICATE
    res2 = validator.process_event(event)
    assert res2.status == CandleEligibilityStatus.DUPLICATE
    assert res2.is_duplicate is True
    assert res2.is_eligible is False
    assert validator.filter_event(event) is None

    # Third arrival: still DUPLICATE
    res3 = validator.process_event(event)
    assert res3.is_duplicate is True

    # History size remains 1
    assert validator.history_size("BTCUSDT", "1h") == 1


def test_validator_conflicting_payload_detection():
    """Same candle open_time with conflicting prices must be detected as CONFLICTING."""
    validator = ClosedCandleValidator()
    ev1 = make_test_kline_event(open_time=1000, close_price=65000.0)
    ev2 = make_test_kline_event(open_time=1000, close_price=66000.0)  # Divergent price

    # First event accepted
    res1 = validator.process_event(ev1)
    assert res1.is_eligible is True

    # Conflicting event rejected
    res2 = validator.process_event(ev2)
    assert res2.status == CandleEligibilityStatus.CONFLICTING
    assert res2.is_conflict is True
    assert res2.is_eligible is False

    # Stored payload remains original
    assert validator.is_duplicate(ev1) is True
    assert validator.is_duplicate(ev2) is False

    # If raise_on_conflict=True, raises WebSocketMessageError
    strict_val = ClosedCandleValidator(raise_on_conflict=True)
    strict_val.process_event(ev1)
    with pytest.raises(WebSocketMessageError, match="Conflicting candle payload"):
        strict_val.process_event(ev2)


def test_validator_out_of_order_classification():
    """Event arriving with open_time earlier than latest seen must be classified OUT_OF_ORDER."""
    validator = ClosedCandleValidator()
    ev_latest = make_test_kline_event(open_time=1729000000000, close_time=1729003599999)
    ev_older = make_test_kline_event(open_time=1728996400000, close_time=1728999999999)

    # Process latest candle first
    assert validator.process_event(ev_latest).is_eligible is True
    assert validator.get_watermark("BTCUSDT", "1h") == (1729000000000, 1729003599999)

    # Process older candle
    res_older = validator.process_event(ev_older)
    assert res_older.status == CandleEligibilityStatus.OUT_OF_ORDER
    assert res_older.is_out_of_order is True
    assert res_older.is_eligible is False

    # Watermark must not regress
    assert validator.get_watermark("BTCUSDT", "1h") == (1729000000000, 1729003599999)


def test_validator_rapid_arrival_consecutive_candles_not_dropped():
    """Legitimate consecutive candles arriving back-to-back must not be dropped."""
    validator = ClosedCandleValidator()
    # Candle 1: 1m candle at 00:00
    ev1 = make_test_kline_event(interval="1m", open_time=1728996000000, close_time=1728996059999)
    # Candle 2: 1m candle at 00:01 (arrives with 0 delay)
    ev2 = make_test_kline_event(interval="1m", open_time=1728996060000, close_time=1728996119999)

    res1 = validator.process_event(ev1)
    res2 = validator.process_event(ev2)

    assert res1.is_eligible is True
    assert res2.is_eligible is True
    assert validator.history_size("BTCUSDT", "1m") == 2
    assert validator.get_watermark("BTCUSDT", "1m") == (1728996060000, 1728996119999)


def test_validator_duplicate_does_not_suppress_subsequent_candle():
    """Duplicate handling of candle A must not suppress distinct subsequent candle B."""
    validator = ClosedCandleValidator()
    ev1 = make_test_kline_event(open_time=1000, close_time=1059, interval="1m")
    ev2 = make_test_kline_event(open_time=1000 + 60000, close_time=1059 + 60000, interval="1m")

    # 1. Process Candle 1
    assert validator.process_event(ev1).is_eligible is True
    # 2. Process Duplicate of Candle 1
    assert validator.process_event(ev1).is_duplicate is True
    # 3. Process Candle 2: Must be eligible and NOT suppressed
    res2 = validator.process_event(ev2)
    assert res2.status == CandleEligibilityStatus.ELIGIBLE
    assert res2.is_eligible is True


def test_validator_gap_detection_allow_gaps_false():
    """Gap in timeframe progression must be classified GAP_DETECTED and blocked by default."""
    validator = ClosedCandleValidator(allow_gaps=False)
    # 1h candle at 12:00
    ev1 = make_test_kline_event(interval="1h", open_time=1729000000000, close_time=1729003599999)
    # 1h candle at 15:00 (skipped 13:00 and 14:00, gap of 2 candles)
    ev_gap = make_test_kline_event(interval="1h", open_time=1729010800000, close_time=1729014399999)

    assert validator.process_event(ev1).is_eligible is True

    res_gap = validator.process_event(ev_gap)
    assert res_gap.status == CandleEligibilityStatus.GAP_DETECTED
    assert res_gap.is_gap is True
    assert res_gap.is_eligible is False
    assert res_gap.gap_count == 2
    assert "Gap of 2 missing candle(s)" in res_gap.reason

    # Watermark did not advance
    assert validator.get_watermark("BTCUSDT", "1h") == (1729000000000, 1729003599999)


def test_validator_gap_detection_allow_gaps_true():
    """When allow_gaps=True, candle is emitted as eligible while reporting the gap."""
    validator = ClosedCandleValidator(allow_gaps=True)
    ev1 = make_test_kline_event(interval="1h", open_time=1729000000000, close_time=1729003599999)
    ev_gap = make_test_kline_event(interval="1h", open_time=1729010800000, close_time=1729014399999)

    assert validator.process_event(ev1).is_eligible is True

    res_gap = validator.process_event(ev_gap)
    assert res_gap.status == CandleEligibilityStatus.GAP_DETECTED
    assert res_gap.is_gap is True
    assert res_gap.is_eligible is True
    assert res_gap.gap_count == 2

    # Watermark advanced because gap was allowed
    assert validator.get_watermark("BTCUSDT", "1h") == (1729010800000, 1729014399999)


def test_validator_expected_symbol_and_interval_constraint():
    """Validator configured with expected symbol/interval rejects mismatches."""
    val = ClosedCandleValidator(expected_symbol="BTCUSDT", expected_interval="1h")

    # Mismatched symbol
    ev_eth = make_test_kline_event(symbol="ETHUSDT", interval="1h")
    res_eth = val.process_event(ev_eth)
    assert res_eth.status == CandleEligibilityStatus.INVALID
    assert "Symbol mismatch" in res_eth.reason

    # Mismatched interval
    ev_15m = make_test_kline_event(symbol="BTCUSDT", interval="15m")
    res_15m = val.process_event(ev_15m)
    assert res_15m.status == CandleEligibilityStatus.INVALID
    assert "Interval mismatch" in res_15m.reason

    # If raise_on_invalid=True, raises WebSocketValidationError
    strict_val = ClosedCandleValidator(expected_symbol="BTCUSDT", raise_on_invalid=True)
    with pytest.raises(WebSocketValidationError, match="Symbol mismatch"):
        strict_val.process_event(ev_eth)


def test_validator_allowed_subscriptions_filter():
    """Allowed subscriptions filter restricts processing to specified (symbol, interval) pairs."""
    allowed = [("BTCUSDT", "1h"), ("ETHUSDT", "15m")]
    val = ClosedCandleValidator(allowed_subscriptions=allowed)

    # Allowed stream
    assert val.process_event(make_test_kline_event(symbol="BTCUSDT", interval="1h")).is_eligible is True
    assert val.process_event(make_test_kline_event(symbol="ETHUSDT", interval="15m")).is_eligible is True

    # Disallowed stream
    res_disallowed = val.process_event(make_test_kline_event(symbol="SOLUSDT", interval="1h"))
    assert res_disallowed.status == CandleEligibilityStatus.INVALID
    assert "Subscription mismatch" in res_disallowed.reason


def test_validator_multi_stream_state_isolation():
    """Validator maintains independent state and watermarks per stream."""
    val = ClosedCandleValidator()
    ev_btc = make_test_kline_event(symbol="BTCUSDT", interval="1h", open_time=1000, close_time=1059)
    ev_eth = make_test_kline_event(symbol="ETHUSDT", interval="1h", open_time=2000, close_time=2059)

    val.process_event(ev_btc)
    val.process_event(ev_eth)

    assert set(val.tracked_streams()) == {("BTCUSDT", "1h"), ("ETHUSDT", "1h")}
    assert val.get_watermark("BTCUSDT", "1h") == (1000, 1059)
    assert val.get_watermark("ETHUSDT", "1h") == (2000, 2059)

    # Resetting only BTCUSDT preserves ETHUSDT
    val.reset("BTCUSDT", "1h")
    assert val.get_watermark("BTCUSDT", "1h") == (None, None)
    assert val.get_watermark("ETHUSDT", "1h") == (2000, 2059)


def test_validator_bounded_history_fifo_eviction():
    """History buffer must strictly enforce FIFO eviction when exceeding max_history_per_stream."""
    val = ClosedCandleValidator(max_history_per_stream=3, allow_gaps=True)
    # Feed 5 consecutive candles
    for i in range(5):
        t_open = 1000 + i * 3600000
        t_close = t_open + 3599999
        val.process_event(make_test_kline_event(open_time=t_open, close_time=t_close))

    # Retained history size cannot exceed capacity 3
    assert val.history_size("BTCUSDT", "1h") == 3

    # Total reset clears all streams
    val.reset()
    assert val.history_size("BTCUSDT", "1h") == 0
    assert val.tracked_streams() == []


def test_validator_init_validation():
    """Validation of constructor arguments for ClosedCandleValidator."""
    with pytest.raises(WebSocketValidationError, match="max_history_per_stream must be strictly positive"):
        ClosedCandleValidator(max_history_per_stream=0)

    with pytest.raises(WebSocketValidationError, match="max_history_per_stream must be an integer"):
        ClosedCandleValidator(max_history_per_stream=True)  # type: ignore[arg-type]

    val = ClosedCandleValidator()
    with pytest.raises(WebSocketValidationError, match="Both symbol and interval must be specified"):
        val.reset(symbol="BTCUSDT")


# ==============================================================================
# 9. WS-3: Client Integration with Validator
# ==============================================================================

@async_test
async def test_client_receive_candle_and_listen_candles():
    """Verify BinanceWebSocketClient.receive_candle and listen_candles integration."""
    kline_forming = {
        "e": "kline",
        "E": 1729000000000,
        "s": "BTCUSDT",
        "k": {
            "t": 1728996400000,
            "T": 1728999999999,
            "s": "BTCUSDT",
            "i": "1h",
            "o": "65000.00",
            "c": "65500.00",
            "h": "66000.00",
            "l": "64800.00",
            "v": "100.0",
            "x": False,  # Forming
        },
    }
    kline_closed_1 = {
        "e": "kline",
        "E": 1729000000000,
        "s": "BTCUSDT",
        "k": {
            "t": 1728996400000,
            "T": 1728999999999,
            "s": "BTCUSDT",
            "i": "1h",
            "o": "65000.00",
            "c": "65500.00",
            "h": "66000.00",
            "l": "64800.00",
            "v": "100.0",
            "x": True,  # Closed candle 1
        },
    }
    kline_closed_2 = {
        "e": "kline",
        "E": 1729003600000,
        "s": "BTCUSDT",
        "k": {
            "t": 1729000000000,
            "T": 1729003599999,
            "s": "BTCUSDT",
            "i": "1h",
            "o": "65500.00",
            "c": "66000.00",
            "h": "66500.00",
            "l": "65200.00",
            "v": "150.0",
            "x": True,  # Closed candle 2
        },
    }

    # Test receive_candle:
    # 1. Forming returns None
    # 2. Closed 1 returns Candle
    # 3. Duplicate of closed 1 returns None
    mock_ws = AsyncMock()
    mock_ws.recv = AsyncMock(
        side_effect=[
            json.dumps(kline_forming),
            json.dumps(kline_closed_1),
            json.dumps(kline_closed_1),  # Duplicate
            json.dumps(kline_closed_2),
            ConnectionClosed(None, None),
        ]
    )
    mock_ws.close = AsyncMock()
    mock_connector = AsyncMock(return_value=mock_ws)

    client = BinanceWebSocketClient([("BTCUSDT", "1h")], connector=mock_connector)
    await client.connect()

    c1 = await client.receive_candle()
    assert c1 is None  # Forming

    c2 = await client.receive_candle()
    assert c2 is not None  # First closed candle
    assert isinstance(c2, Candle)
    assert c2.open_time == 1728996400000

    c3 = await client.receive_candle()
    assert c3 is None  # Duplicate suppressed

    c4 = await client.receive_candle()
    assert c4 is not None  # Second closed candle
    assert c4.open_time == 1729000000000

    await client.close()

    # Test listen_candles yields only the 2 eligible closed candles
    mock_ws2 = AsyncMock()
    mock_ws2.recv = AsyncMock(
        side_effect=[
            json.dumps(kline_forming),
            json.dumps(kline_closed_1),
            json.dumps(kline_closed_1),
            json.dumps(kline_closed_2),
            ConnectionClosed(None, None),
        ]
    )
    mock_ws2.close = AsyncMock()
    mock_connector2 = AsyncMock(return_value=mock_ws2)

    client2 = BinanceWebSocketClient([("BTCUSDT", "1h")], connector=mock_connector2)
    await client2.connect()

    candles: list[Candle] = []
    async for candle in client2.listen_candles():
        candles.append(candle)

    assert len(candles) == 2
    assert candles[0].open_time == 1728996400000
    assert candles[1].open_time == 1729000000000
    await client2.close()


def test_validator_has_no_db_or_file_side_effects():
    """Verify ClosedCandleValidator creates zero files and does not modify forward_tracking.db."""
    db_file = Path("forward_tracking.db")
    db_mtime_before = db_file.stat().st_mtime if db_file.exists() else None

    validator = ClosedCandleValidator()
    event = make_test_kline_event(is_closed=True)
    res = validator.process_event(event)
    assert res.is_eligible is True

    if db_file.exists():
        assert db_file.stat().st_mtime == db_mtime_before

    assert not Path("forward_tracking.db.lock").exists()
