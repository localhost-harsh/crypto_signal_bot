"""Binance Spot Public WebSocket Client Module.

Provides an unauthenticated, asynchronous WebSocket client for Binance Spot
kline market data streams with strict validation, zero-credential safety,
and complete isolation from the production scanner and database.
"""

from __future__ import annotations

import asyncio
from collections import OrderedDict
from collections.abc import AsyncIterator, Mapping, Sequence
from dataclasses import dataclass, field
from enum import Enum
import inspect
import json
import logging
import math
from types import MappingProxyType
from typing import Any, Callable
from urllib.parse import urlparse
import websockets
from websockets.exceptions import ConnectionClosed

from src.candlestick import Candle, SUPPORTED_TIMEFRAMES, TIMEFRAME_TO_MS, validate_timeframe
from src.config import check_forbidden_credentials
from src.market_data import ValidationError, validate_symbol

logger = logging.getLogger(__name__)

# Official Binance Spot WebSocket endpoints
DEFAULT_BINANCE_WS_BASE_URL = "wss://stream.binance.com:9443/ws"
DEFAULT_BINANCE_COMBINED_BASE_URL = "wss://stream.binance.com:9443/stream"

# Documented valid Spot kline intervals (compatible with canonical candlestick module)
SUPPORTED_KLINE_INTERVALS: tuple[str, ...] = SUPPORTED_TIMEFRAMES


# ==============================================================================
# Domain Exceptions
# ==============================================================================

class WebSocketError(Exception):
    """Base exception for all WebSocket client operations."""


class WebSocketValidationError(WebSocketError, ValidationError):
    """Raised when symbols, intervals, endpoints, or subscriptions fail validation."""


class WebSocketConnectionError(WebSocketError):
    """Raised when connection cannot be established or drops unexpectedly."""


class WebSocketMessageError(WebSocketValidationError):
    """Raised when an incoming message is malformed, unrecognized, or invalid."""


# ==============================================================================
# Configuration & Subscription Data Structures
# ==============================================================================

@dataclass(frozen=True)
class WebSocketConfig:
    """Immutable configuration container for Binance Spot WebSocket client.

    Attributes:
        base_url: Base WebSocket URL for direct stream endpoints.
        combined_base_url: Base WebSocket URL for combined stream endpoints.
        endpoint_url: Optional explicit endpoint URL override (useful for test servers).
        open_timeout_seconds: Timeout in seconds for connection opening handshake.
        ping_interval_seconds: Interval in seconds between automatic ping frames.
        ping_timeout_seconds: Timeout in seconds waiting for pong response.
        close_timeout_seconds: Timeout in seconds for graceful close handshake.
    """

    base_url: str = DEFAULT_BINANCE_WS_BASE_URL
    combined_base_url: str = DEFAULT_BINANCE_COMBINED_BASE_URL
    endpoint_url: str | None = None
    open_timeout_seconds: float = 10.0
    ping_interval_seconds: float = 20.0
    ping_timeout_seconds: float = 10.0
    close_timeout_seconds: float = 5.0

    def __post_init__(self) -> None:
        """Strictly validate URLs, timeouts, and enforce zero-credential security."""
        # Check environment for forbidden exchange keys as a defense-in-depth guarantee
        check_forbidden_credentials()

        # Validate URL schemes and reject embedded credentials
        for label, url in (
            ("base_url", self.base_url),
            ("combined_base_url", self.combined_base_url),
            ("endpoint_url", self.endpoint_url),
        ):
            if url is not None:
                if not isinstance(url, str) or not url.strip():
                    raise WebSocketValidationError(f"{label} must be a non-empty string.")
                parsed = urlparse(url.strip())
                if parsed.scheme not in ("wss", "ws"):
                    raise WebSocketValidationError(
                        f"Invalid scheme '{parsed.scheme}' for {label}: '{url}'. Must be 'wss' or 'ws'."
                    )
                if not parsed.netloc:
                    raise WebSocketValidationError(f"Invalid host for {label}: '{url}'.")
                if parsed.username or parsed.password:
                    raise WebSocketValidationError(
                        f"Security Violation: Credentials embedded in {label} are strictly forbidden: '{url}'."
                    )

        # Validate timeout parameters (must be positive finite floats, reject bool)
        for label, val in (
            ("open_timeout_seconds", self.open_timeout_seconds),
            ("ping_interval_seconds", self.ping_interval_seconds),
            ("ping_timeout_seconds", self.ping_timeout_seconds),
            ("close_timeout_seconds", self.close_timeout_seconds),
        ):
            if (
                isinstance(val, bool)
                or not isinstance(val, (int, float))
                or not math.isfinite(val)
                or val <= 0.0
            ):
                raise WebSocketValidationError(
                    f"{label} must be a strictly positive finite number, got {val!r}."
                )


@dataclass(frozen=True)
class StreamSubscription:
    """Immutable representation of a Binance Spot kline stream subscription.

    Attributes:
        symbol: Cryptocurrency trading pair symbol (e.g. 'BTCUSDT').
        interval: Candlestick interval (e.g. '1h', '5m').
    """

    symbol: str
    interval: str

    def __post_init__(self) -> None:
        """Validate and normalize symbol and interval."""
        try:
            norm_sym = validate_symbol(self.symbol)
        except ValidationError as exc:
            raise WebSocketValidationError(str(exc)) from exc

        try:
            norm_interval = validate_timeframe(self.interval)
        except ValidationError as exc:
            raise WebSocketValidationError(str(exc)) from exc

        if norm_interval not in SUPPORTED_KLINE_INTERVALS:
            raise WebSocketValidationError(
                f"Unsupported kline interval '{self.interval}'. Supported intervals are: {SUPPORTED_KLINE_INTERVALS}."
            )

        object.__setattr__(self, "symbol", norm_sym)
        object.__setattr__(self, "interval", norm_interval)

    @property
    def stream_name(self) -> str:
        """Binance stream identifier: <symbol>@kline_<interval> with lowercase symbol."""
        return f"{self.symbol.lower()}@kline_{self.interval}"


# ==============================================================================
# Parsed Event Data Structure
# ==============================================================================

@dataclass(frozen=True)
class WebSocketKlineEvent:
    """Immutable parsed and validated Binance Spot WebSocket kline event container."""

    event_type: str
    event_time: int
    symbol: str
    interval: str
    open_time: int
    close_time: int
    open_price: float
    high_price: float
    low_price: float
    close_price: float
    volume: float
    is_closed: bool
    first_trade_id: int = 0
    last_trade_id: int = 0
    quote_volume: float = 0.0
    trade_count: int = 0
    taker_buy_base_volume: float = 0.0
    taker_buy_quote_volume: float = 0.0
    stream_name: str | None = None
    raw_payload: MappingProxyType[str, Any] = field(
        default_factory=lambda: MappingProxyType({})
    )

    @property
    def open(self) -> float:
        """Shorthand alias for open_price."""
        return self.open_price

    @property
    def high(self) -> float:
        """Shorthand alias for high_price."""
        return self.high_price

    @property
    def low(self) -> float:
        """Shorthand alias for low_price."""
        return self.low_price

    @property
    def close(self) -> float:
        """Shorthand alias for close_price."""
        return self.close_price

    def to_dict(self) -> dict[str, Any]:
        """Convert event to standard dictionary."""
        return {
            "event_type": self.event_type,
            "event_time": self.event_time,
            "symbol": self.symbol,
            "interval": self.interval,
            "open_time": self.open_time,
            "close_time": self.close_time,
            "open_price": self.open_price,
            "high_price": self.high_price,
            "low_price": self.low_price,
            "close_price": self.close_price,
            "volume": self.volume,
            "is_closed": self.is_closed,
            "first_trade_id": self.first_trade_id,
            "last_trade_id": self.last_trade_id,
            "quote_volume": self.quote_volume,
            "trade_count": self.trade_count,
            "taker_buy_base_volume": self.taker_buy_base_volume,
            "taker_buy_quote_volume": self.taker_buy_quote_volume,
            "stream_name": self.stream_name,
        }

    def to_canonical_candle(
        self,
        expected_symbol: str | None = None,
        expected_interval: str | None = None,
    ) -> Candle | None:
        """Convert this kline event to a canonical Candle model, or None if forming."""
        return convert_kline_event_to_candle(
            self,
            expected_symbol=expected_symbol,
            expected_interval=expected_interval,
        )



# ==============================================================================
# Helper Functions: URL & Message Building
# ==============================================================================

def normalize_subscription(sub: StreamSubscription | tuple[str, str]) -> StreamSubscription:
    """Normalize input into a validated StreamSubscription."""
    if isinstance(sub, StreamSubscription):
        return sub
    if isinstance(sub, (tuple, list)) and len(sub) == 2:
        return StreamSubscription(symbol=sub[0], interval=sub[1])
    raise WebSocketValidationError(
        f"Invalid subscription specification: expected StreamSubscription or (symbol, interval) tuple, got {type(sub).__name__} ({sub!r})."
    )


def build_stream_name(symbol: str, interval: str) -> str:
    """Build a validated Binance stream name for a symbol and interval.

    Args:
        symbol: Cryptocurrency ticker symbol (e.g. 'BTCUSDT').
        interval: Kline interval (e.g. '1h').

    Returns:
        Formatted stream name, e.g. 'btcusdt@kline_1h'.
    """
    sub = StreamSubscription(symbol=symbol, interval=interval)
    return sub.stream_name


def build_combined_stream_url(combined_base_url: str, streams: Sequence[str]) -> str:
    """Build a Binance combined stream URL from a sequence of stream names.

    Args:
        combined_base_url: Base combined stream URL (e.g. 'wss://stream.binance.com:9443/stream').
        streams: Sequence of formatted stream names.

    Returns:
        Full combined stream connection URL.
    """
    if not streams:
        raise WebSocketValidationError("Cannot build combined stream URL with empty streams list.")

    clean_base = combined_base_url.rstrip("/")
    stream_params = "/".join(s.strip() for s in streams if s.strip())
    if not stream_params:
        raise WebSocketValidationError("All provided stream names were empty.")

    return f"{clean_base}?streams={stream_params}"


def build_subscribe_message(streams: Sequence[str], request_id: int = 1) -> str:
    """Build a JSON payload for dynamic stream subscription.

    Args:
        streams: Sequence of Binance stream names to subscribe to.
        request_id: Integer tracking ID for the request.

    Returns:
        Serialized JSON string for SUBSCRIBE message.
    """
    if not streams:
        raise WebSocketValidationError("Cannot build subscribe message with empty streams list.")

    if isinstance(request_id, bool) or not isinstance(request_id, int) or request_id <= 0:
        raise WebSocketValidationError(f"request_id must be a positive integer, got {request_id!r}.")

    payload = {
        "method": "SUBSCRIBE",
        "params": list(streams),
        "id": request_id,
    }
    return json.dumps(payload, separators=(",", ":"))


def build_unsubscribe_message(streams: Sequence[str], request_id: int = 1) -> str:
    """Build a JSON payload for dynamic stream unsubscription.

    Args:
        streams: Sequence of Binance stream names to unsubscribe from.
        request_id: Integer tracking ID for the request.

    Returns:
        Serialized JSON string for UNSUBSCRIBE message.
    """
    if not streams:
        raise WebSocketValidationError("Cannot build unsubscribe message with empty streams list.")

    if isinstance(request_id, bool) or not isinstance(request_id, int) or request_id <= 0:
        raise WebSocketValidationError(f"request_id must be a positive integer, got {request_id!r}.")

    payload = {
        "method": "UNSUBSCRIBE",
        "params": list(streams),
        "id": request_id,
    }
    return json.dumps(payload, separators=(",", ":"))


# ==============================================================================
# Message Parsing & Validation
# ==============================================================================

def _parse_timestamp(raw_val: Any, field_name: str) -> int:
    """Parse integer epoch timestamp strictly."""
    if isinstance(raw_val, bool):
        raise WebSocketValidationError(f"Invalid timestamp for {field_name}: boolean received.")
    try:
        val = int(raw_val)
    except (ValueError, TypeError) as exc:
        raise WebSocketValidationError(f"Invalid timestamp for {field_name}: {raw_val!r}.") from exc
    if val <= 0:
        raise WebSocketValidationError(f"Non-positive timestamp for {field_name}: {val}.")
    return val


def _parse_numeric(raw_val: Any, field_name: str, allow_zero: bool = False) -> float:
    """Parse numeric float value strictly with finite and sign checks."""
    if isinstance(raw_val, bool):
        raise WebSocketValidationError(f"Invalid numeric value for {field_name}: boolean received.")
    try:
        val = float(raw_val)
    except (ValueError, TypeError) as exc:
        raise WebSocketValidationError(f"Non-numeric value for {field_name}: {raw_val!r}.") from exc
    if not math.isfinite(val):
        raise WebSocketValidationError(f"Non-finite value for {field_name}: {raw_val!r}.")
    if allow_zero:
        if val < 0.0:
            raise WebSocketValidationError(f"Negative value for {field_name}: {val}.")
    else:
        if val <= 0.0:
            raise WebSocketValidationError(f"Non-positive value for {field_name}: {val}.")
    return val


def parse_kline_event(message: str | bytes | dict[str, Any]) -> WebSocketKlineEvent | None:
    """Defensively validate and parse an incoming WebSocket message into a WebSocketKlineEvent.

    Supports both direct kline payload format and combined stream envelope format.
    Safely ignores control ACKs (`{"result": null, "id": ...}`).

    Args:
        message: Raw JSON string, bytes, or decoded dictionary from WebSocket.

    Returns:
        Validated immutable WebSocketKlineEvent, or None if message is a non-kline control ACK.

    Raises:
        WebSocketMessageError: If message is malformed JSON, contains exchange error,
                               has an unexpected event type, or is missing required envelope fields.
        WebSocketValidationError: If parsed fields violate OHLC invariants, timestamps,
                                  or data boundaries.
    """
    # 1. Decode JSON if raw string or bytes
    if isinstance(message, (str, bytes)):
        try:
            payload = json.loads(message)
        except Exception as exc:
            raise WebSocketMessageError(f"Malformed JSON received from WebSocket: {exc}") from exc
    elif isinstance(message, dict):
        payload = message
    else:
        raise WebSocketMessageError(f"Expected string, bytes, or dict, got {type(message).__name__}.")

    if not isinstance(payload, dict):
        raise WebSocketMessageError(f"Expected JSON object message, got {type(payload).__name__}.")

    # 2. Check for Binance exchange error payload
    if "error" in payload:
        err = payload["error"]
        msg = err.get("msg", str(err)) if isinstance(err, dict) else str(err)
        raise WebSocketMessageError(f"Binance WebSocket error response: {msg}")

    # 3. Check for subscription control ACK (e.g. {"result": null, "id": 1})
    if "result" in payload and "id" in payload:
        return None

    # 4. Handle combined stream envelope ({"stream": "...", "data": {...}})
    stream_name: str | None = None
    if "stream" in payload and "data" in payload:
        stream_name = str(payload["stream"]).strip()
        data_block = payload["data"]
        if not isinstance(data_block, dict):
            raise WebSocketMessageError(
                f"Malformed combined stream envelope: 'data' field must be an object, got {type(data_block).__name__}."
            )
        data = data_block
    else:
        data = payload

    # 5. Validate event type
    event_type = data.get("e")
    if event_type is None:
        raise WebSocketMessageError(f"Missing required event type field 'e' in message: {data!r}.")
    if event_type != "kline":
        raise WebSocketMessageError(f"Unsupported event type: '{event_type}', expected 'kline'.")

    # 6. Validate top-level required fields
    if "E" not in data:
        raise WebSocketMessageError("Missing required event time field 'E'.")
    if "s" not in data:
        raise WebSocketMessageError("Missing required symbol field 's'.")
    if "k" not in data:
        raise WebSocketMessageError("Missing required kline container field 'k'.")

    kline_block = data["k"]
    if not isinstance(kline_block, dict):
        raise WebSocketMessageError(
            f"Malformed kline block: 'k' must be a dictionary, got {type(kline_block).__name__}."
        )

    # 7. Validate required fields within 'k'
    required_k_fields = ("t", "T", "s", "i", "o", "c", "h", "l", "v", "x")
    missing_fields = [f for f in required_k_fields if f not in kline_block]
    if missing_fields:
        raise WebSocketMessageError(f"Missing required fields in kline block 'k': {missing_fields}.")

    event_time = _parse_timestamp(data["E"], "event_time (E)")
    open_time = _parse_timestamp(kline_block["t"], "open_time (t)")
    close_time = _parse_timestamp(kline_block["T"], "close_time (T)")

    if close_time < open_time:
        raise WebSocketValidationError(
            f"Invalid timestamps: close_time ({close_time}) cannot be earlier than open_time ({open_time})."
        )

    # Symbol normalization and matching
    raw_symbol = str(data["s"]).strip()
    norm_symbol = validate_symbol(raw_symbol)
    k_symbol = validate_symbol(str(kline_block["s"]).strip())
    if norm_symbol != k_symbol:
        raise WebSocketValidationError(
            f"Symbol mismatch: event symbol '{norm_symbol}' does not match kline symbol '{k_symbol}'."
        )

    # Interval validation
    interval = validate_timeframe(str(kline_block["i"]).strip())
    if interval not in SUPPORTED_KLINE_INTERVALS:
        raise WebSocketValidationError(f"Unsupported interval '{interval}' in kline event.")

    # Price parsing & validation
    open_price = _parse_numeric(kline_block["o"], "open_price (o)")
    close_price = _parse_numeric(kline_block["c"], "close_price (c)")
    high_price = _parse_numeric(kline_block["h"], "high_price (h)")
    low_price = _parse_numeric(kline_block["l"], "low_price (l)")
    volume = _parse_numeric(kline_block["v"], "volume (v)", allow_zero=True)

    # OHLC Invariant Verification
    if high_price < open_price:
        raise WebSocketValidationError(
            f"OHLC inconsistency: high ({high_price}) cannot be lower than open ({open_price})."
        )
    if high_price < close_price:
        raise WebSocketValidationError(
            f"OHLC inconsistency: high ({high_price}) cannot be lower than close ({close_price})."
        )
    if high_price < low_price:
        raise WebSocketValidationError(
            f"OHLC inconsistency: high ({high_price}) cannot be lower than low ({low_price})."
        )
    if low_price > open_price:
        raise WebSocketValidationError(
            f"OHLC inconsistency: low ({low_price}) cannot be higher than open ({open_price})."
        )
    if low_price > close_price:
        raise WebSocketValidationError(
            f"OHLC inconsistency: low ({low_price}) cannot be higher than close ({close_price})."
        )

    # Completed candle flag (x must be strictly bool)
    raw_x = kline_block["x"]
    if not isinstance(raw_x, bool):
        raise WebSocketValidationError(
            f"Invalid is_closed flag 'x': expected boolean, got {type(raw_x).__name__} ({raw_x!r})."
        )
    is_closed = raw_x

    # Optional metadata fields
    first_trade_id = int(kline_block.get("f", 0))
    last_trade_id = int(kline_block.get("L", 0))
    quote_volume = _parse_numeric(kline_block.get("q", 0.0), "quote_volume (q)", allow_zero=True)
    trade_count = int(kline_block.get("n", 0))
    taker_buy_base = _parse_numeric(kline_block.get("V", 0.0), "taker_buy_base (V)", allow_zero=True)
    taker_buy_quote = _parse_numeric(kline_block.get("Q", 0.0), "taker_buy_quote (Q)", allow_zero=True)

    return WebSocketKlineEvent(
        event_type="kline",
        event_time=event_time,
        symbol=norm_symbol,
        interval=interval,
        open_time=open_time,
        close_time=close_time,
        open_price=open_price,
        high_price=high_price,
        low_price=low_price,
        close_price=close_price,
        volume=volume,
        is_closed=is_closed,
        first_trade_id=first_trade_id,
        last_trade_id=last_trade_id,
        quote_volume=quote_volume,
        trade_count=trade_count,
        taker_buy_base_volume=taker_buy_base,
        taker_buy_quote_volume=taker_buy_quote,
        stream_name=stream_name,
        raw_payload=MappingProxyType(dict(data)),
    )


# ==============================================================================
# Canonical Candle Conversion & Final Kline Gating
# ==============================================================================

def convert_kline_event_to_candle(
    event: WebSocketKlineEvent,
    expected_symbol: str | None = None,
    expected_interval: str | None = None,
) -> Candle | None:
    """Convert a validated Binance Spot WebSocket kline event into a canonical Candle model.

    Safety & Validation Rules:
    - If the kline is forming (event.is_closed is False), returns None.
      Wall-clock time is NEVER used to infer candle finality.
    - If the kline is confirmed final (event.is_closed is True), converts into an
      immutable canonical Candle instance with is_closed=True.
    - Candle close_time preserves Binance inclusive kline end timestamp in epoch milliseconds (k.T).
      Event receipt time (event.event_time) is NEVER used as candle close_time.
    - Float OHLCV values are preserved in full precision without display-format rounding.
    - Validates symbol and timeframe against canonical rules.
    - Enforces positive epoch timestamps, finite prices, and strict OHLC price invariants:
        high >= max(open, close, low)
        low <= min(open, close, high)
        volume >= 0.0
    - If expected_symbol or expected_interval are provided, enforces strict matching.

    Args:
        event: Validated WebSocketKlineEvent instance.
        expected_symbol: Optional expected trading pair (e.g. 'BTCUSDT').
        expected_interval: Optional expected timeframe (e.g. '1h').

    Returns:
        Canonical Candle instance if the event is a valid closed kline, or None if forming.

    Raises:
        WebSocketValidationError: If event is not a WebSocketKlineEvent, symbol or
            interval mismatches expected values, or domain validation fails.
        WebSocketMessageError: If timestamp, price, or OHLC invariants are violated.
    """
    if not isinstance(event, WebSocketKlineEvent):
        raise WebSocketValidationError(
            f"Expected WebSocketKlineEvent instance, got {type(event).__name__} ({event!r})."
        )

    # 1. Enforce symbol matching if configured
    norm_event_sym = validate_symbol(event.symbol)
    if expected_symbol is not None:
        norm_expected_sym = validate_symbol(expected_symbol)
        if norm_event_sym != norm_expected_sym:
            raise WebSocketValidationError(
                f"Symbol mismatch: event has symbol '{norm_event_sym}', expected '{norm_expected_sym}'."
            )

    # 2. Enforce interval matching if configured
    norm_event_interval = validate_timeframe(event.interval)
    if expected_interval is not None:
        norm_expected_interval = validate_timeframe(expected_interval)
        if norm_event_interval != norm_expected_interval:
            raise WebSocketValidationError(
                f"Interval mismatch: event has interval '{norm_event_interval}', expected '{norm_expected_interval}'."
            )

    # 3. Forming kline check: return None if forming (k.x is False)
    if not isinstance(event.is_closed, bool):
        raise WebSocketMessageError(
            f"Invalid is_closed attribute: expected boolean True/False, got {type(event.is_closed).__name__} ({event.is_closed!r})."
        )
    if not event.is_closed:
        return None

    # 4. Strict timestamp validation
    if (
        isinstance(event.open_time, bool)
        or not isinstance(event.open_time, int)
        or event.open_time <= 0
    ):
        raise WebSocketMessageError(f"Invalid open_time: {event.open_time!r}.")

    if (
        isinstance(event.close_time, bool)
        or not isinstance(event.close_time, int)
        or event.close_time <= 0
    ):
        raise WebSocketMessageError(f"Invalid close_time: {event.close_time!r}.")

    if event.close_time < event.open_time:
        raise WebSocketMessageError(
            f"Invalid timestamps: close_time ({event.close_time}) cannot be earlier than open_time ({event.open_time})."
        )

    # 5. Price and Volume validation
    for price_name, val in (
        ("open_price", event.open_price),
        ("high_price", event.high_price),
        ("low_price", event.low_price),
        ("close_price", event.close_price),
    ):
        if (
            isinstance(val, bool)
            or not isinstance(val, (int, float))
            or not math.isfinite(val)
            or val <= 0.0
        ):
            raise WebSocketMessageError(f"Invalid {price_name} for '{norm_event_sym}': {val!r}.")

    if (
        isinstance(event.volume, bool)
        or not isinstance(event.volume, (int, float))
        or not math.isfinite(event.volume)
        or event.volume < 0.0
    ):
        raise WebSocketMessageError(f"Invalid volume for '{norm_event_sym}': {event.volume!r}.")

    # 6. OHLC Invariant Verification
    if event.high_price < event.open_price:
        raise WebSocketMessageError(
            f"OHLC inconsistency for '{norm_event_sym}': high ({event.high_price}) cannot be lower than open ({event.open_price})."
        )
    if event.high_price < event.close_price:
        raise WebSocketMessageError(
            f"OHLC inconsistency for '{norm_event_sym}': high ({event.high_price}) cannot be lower than close ({event.close_price})."
        )
    if event.high_price < event.low_price:
        raise WebSocketMessageError(
            f"OHLC inconsistency for '{norm_event_sym}': high ({event.high_price}) cannot be lower than low ({event.low_price})."
        )
    if event.low_price > event.open_price:
        raise WebSocketMessageError(
            f"OHLC inconsistency for '{norm_event_sym}': low ({event.low_price}) cannot be higher than open ({event.open_price})."
        )
    if event.low_price > event.close_price:
        raise WebSocketMessageError(
            f"OHLC inconsistency for '{norm_event_sym}': low ({event.low_price}) cannot be higher than close ({event.close_price})."
        )

    return Candle(
        symbol=norm_event_sym,
        timeframe=norm_event_interval,
        open_time=event.open_time,
        open_price=float(event.open_price),
        high_price=float(event.high_price),
        low_price=float(event.low_price),
        close_price=float(event.close_price),
        volume=float(event.volume),
        close_time=event.close_time,
        is_closed=True,
    )


# Function alias for ergonomic flexibility
kline_event_to_canonical_candle = convert_kline_event_to_candle


class CandleEligibilityStatus(str, Enum):
    """Enumeration of event eligibility and classification outcomes."""

    ELIGIBLE = "ELIGIBLE"
    FORMING = "FORMING"
    DUPLICATE = "DUPLICATE"
    CONFLICTING = "CONFLICTING"
    OUT_OF_ORDER = "OUT_OF_ORDER"
    GAP_DETECTED = "GAP_DETECTED"
    INVALID = "INVALID"


@dataclass(frozen=True)
class CandleEligibilityResult:
    """Immutable result container for closed candle event evaluation.

    Attributes:
        status: Classification status of the evaluated event.
        candle: Canonical Candle instance if closed and eligible/valid, or None.
        event: Evaluated WebSocketKlineEvent instance if valid.
        gap_count: Number of skipped intermediate candles if GAP_DETECTED.
        reason: Human-readable diagnostic description of the evaluation outcome.
        is_eligible: True if the candle is eligible for downstream consumption.
    """

    status: CandleEligibilityStatus
    candle: Candle | None = None
    event: WebSocketKlineEvent | None = None
    gap_count: int = 0
    reason: str = ""
    is_eligible: bool = False

    @property
    def is_duplicate(self) -> bool:
        """True if the event was an exact duplicate of a recorded closed candle."""
        return self.status == CandleEligibilityStatus.DUPLICATE

    @property
    def is_forming(self) -> bool:
        """True if the event represents an unclosed forming kline."""
        return self.status == CandleEligibilityStatus.FORMING

    @property
    def is_conflict(self) -> bool:
        """True if the event had conflicting payload data for the same open_time."""
        return self.status == CandleEligibilityStatus.CONFLICTING

    @property
    def is_out_of_order(self) -> bool:
        """True if the event arrived out of chronological order."""
        return self.status == CandleEligibilityStatus.OUT_OF_ORDER

    @property
    def is_gap(self) -> bool:
        """True if missing intermediate candles were detected."""
        return self.status == CandleEligibilityStatus.GAP_DETECTED

    @property
    def is_invalid(self) -> bool:
        """True if the event failed validation or schema checks."""
        return self.status == CandleEligibilityStatus.INVALID


class _StreamState:
    """Bounded in-memory tracking state for a single (symbol, interval) stream."""

    def __init__(self, symbol: str, interval: str, max_history: int) -> None:
        self.symbol: str = symbol
        self.interval: str = interval
        self.max_history: int = max_history
        self.latest_open_time: int | None = None
        self.latest_close_time: int | None = None
        # Maps open_time -> (close_time, open_price, high_price, low_price, close_price, volume)
        self.recent_candles: OrderedDict[int, tuple[int, float, float, float, float, float]] = OrderedDict()

    def record(self, candle: Candle) -> None:
        sig = (
            candle.close_time,
            candle.open_price,
            candle.high_price,
            candle.low_price,
            candle.close_price,
            candle.volume,
        )
        self.recent_candles[candle.open_time] = sig
        if len(self.recent_candles) > self.max_history:
            self.recent_candles.popitem(last=False)
        if self.latest_open_time is None or candle.open_time > self.latest_open_time:
            self.latest_open_time = candle.open_time
            self.latest_close_time = candle.close_time

    def clear(self) -> None:
        self.latest_open_time = None
        self.latest_close_time = None
        self.recent_candles.clear()


class ClosedCandleValidator:
    """In-memory event eligibility, deduplication, and ordering validator for closed kline streams.

    Key Safety Boundaries:
    - Bounded In-Memory State: Tracks recent closed candle signatures per (symbol, interval) stream.
    - Zero Persistence: This is NOT the persistent SQLite forward-tracking cursor. It never writes to
      forward_tracking.db or any state file, and never advances persistent trade markers.
    - Exact Deduplication: Drops retransmitted / identical closed candle events without emitting duplicates.
    - Conflict Detection: Detects if a subsequent event for the same candle open_time provides conflicting OHLCV.
    - Chronological Ordering: Detects and rejects out-of-order final events (events older than latest seen).
    - Rapid Arrival Safe: Uses logical candle open_time boundaries, not wall-clock debouncing, ensuring
      legitimate consecutive candles arriving in close succession are NEVER dropped.
    - Gap Detection: Detects missing intervals and reports them without inventing synthetic backfill.
    """

    def __init__(
        self,
        *,
        max_history_per_stream: int = 1000,
        expected_symbol: str | None = None,
        expected_interval: str | None = None,
        allowed_subscriptions: Sequence[StreamSubscription | tuple[str, str]] | None = None,
        allow_gaps: bool = False,
        raise_on_conflict: bool = False,
        raise_on_invalid: bool = False,
    ) -> None:
        """Initialize ClosedCandleValidator with bounded retention and optional validation filters.

        Args:
            max_history_per_stream: Maximum number of closed candle signatures to retain per stream.
            expected_symbol: Optional strict expected trading pair symbol.
            expected_interval: Optional strict expected timeframe.
            allowed_subscriptions: Optional sequence of allowed (symbol, interval) subscriptions.
            allow_gaps: If False (safe default), candles arriving after a gap are classified as
                GAP_DETECTED with is_eligible=False. If True, emits them with is_eligible=True while
                reporting the gap.
            raise_on_conflict: If True, raises WebSocketMessageError on conflicting payloads for same open_time.
            raise_on_invalid: If True, raises WebSocketValidationError on invalid events or mismatches.

        Raises:
            WebSocketValidationError: If max_history_per_stream is non-integer or <= 0.
        """
        if isinstance(max_history_per_stream, bool) or not isinstance(max_history_per_stream, int):
            raise WebSocketValidationError(
                f"max_history_per_stream must be an integer, got {type(max_history_per_stream).__name__}."
            )
        if max_history_per_stream <= 0:
            raise WebSocketValidationError(
                f"max_history_per_stream must be strictly positive, got {max_history_per_stream}."
            )

        self._max_history: int = max_history_per_stream
        self._expected_symbol: str | None = validate_symbol(expected_symbol) if expected_symbol else None
        self._expected_interval: str | None = validate_timeframe(expected_interval) if expected_interval else None
        self._allow_gaps: bool = bool(allow_gaps)
        self._raise_on_conflict: bool = bool(raise_on_conflict)
        self._raise_on_invalid: bool = bool(raise_on_invalid)

        self._allowed_subscriptions: frozenset[tuple[str, str]] | None = None
        if allowed_subscriptions is not None:
            norm_subs = set()
            for s in allowed_subscriptions:
                sub = normalize_subscription(s)
                norm_subs.add((sub.symbol, sub.interval))
            self._allowed_subscriptions = frozenset(norm_subs)

        self._streams: dict[tuple[str, str], _StreamState] = {}

    @property
    def max_history_per_stream(self) -> int:
        """Maximum retention capacity per stream."""
        return self._max_history

    @property
    def allow_gaps(self) -> bool:
        """Whether gap candles are marked eligible."""
        return self._allow_gaps

    def process_candle(
        self,
        candle: Candle,
        event: WebSocketKlineEvent | None = None,
    ) -> CandleEligibilityResult:
        """Evaluate a canonical Candle instance for closed-candle eligibility, ordering, and watermark tracking.

        Args:
            candle: Canonical Candle instance to evaluate.
            event: Optional underlying WebSocketKlineEvent instance if originated from WebSocket.

        Returns:
            CandleEligibilityResult with evaluation outcome and diagnostics.
        """
        if not isinstance(candle, Candle):
            err_msg = f"Expected Candle instance, got {type(candle).__name__}."
            if self._raise_on_invalid:
                raise WebSocketValidationError(err_msg)
            return CandleEligibilityResult(
                status=CandleEligibilityStatus.INVALID,
                reason=err_msg,
                is_eligible=False,
            )

        # 1. Enforce expected symbol
        if self._expected_symbol is not None and candle.symbol != self._expected_symbol:
            err_msg = f"Symbol mismatch: candle has symbol '{candle.symbol}', expected '{self._expected_symbol}'."
            if self._raise_on_invalid:
                raise WebSocketValidationError(err_msg)
            return CandleEligibilityResult(
                status=CandleEligibilityStatus.INVALID,
                candle=candle,
                event=event,
                reason=err_msg,
                is_eligible=False,
            )

        # 2. Enforce expected interval
        if self._expected_interval is not None and candle.timeframe != self._expected_interval:
            err_msg = f"Interval mismatch: candle has interval '{candle.timeframe}', expected '{self._expected_interval}'."
            if self._raise_on_invalid:
                raise WebSocketValidationError(err_msg)
            return CandleEligibilityResult(
                status=CandleEligibilityStatus.INVALID,
                candle=candle,
                event=event,
                reason=err_msg,
                is_eligible=False,
            )

        # 3. Enforce allowed subscriptions filter if set
        if self._allowed_subscriptions is not None:
            if (candle.symbol, candle.timeframe) not in self._allowed_subscriptions:
                err_msg = f"Subscription mismatch: stream '{(candle.symbol, candle.timeframe)}' not in allowed subscriptions."
                if self._raise_on_invalid:
                    raise WebSocketValidationError(err_msg)
                return CandleEligibilityResult(
                    status=CandleEligibilityStatus.INVALID,
                    candle=candle,
                    event=event,
                    reason=err_msg,
                    is_eligible=False,
                )

        # 4. Check forming candle
        if not candle.is_closed:
            return CandleEligibilityResult(
                status=CandleEligibilityStatus.FORMING,
                candle=candle,
                event=event,
                reason=f"Forming candle for {candle.symbol} {candle.timeframe} (is_closed=False).",
                is_eligible=False,
            )

        # 5. Retrieve or create stream state
        stream_key = (candle.symbol, candle.timeframe)
        if stream_key not in self._streams:
            self._streams[stream_key] = _StreamState(
                candle.symbol, candle.timeframe, self._max_history
            )
        state = self._streams[stream_key]

        incoming_sig = (
            candle.close_time,
            candle.open_price,
            candle.high_price,
            candle.low_price,
            candle.close_price,
            candle.volume,
        )

        # 6. Check duplicate or conflict for same open_time
        if candle.open_time in state.recent_candles:
            stored_sig = state.recent_candles[candle.open_time]
            is_match = (stored_sig[0] == incoming_sig[0]) and all(
                math.isclose(s_val, i_val, rel_tol=1e-9, abs_tol=1e-9)
                for s_val, i_val in zip(stored_sig[1:], incoming_sig[1:])
            )
            if is_match:
                return CandleEligibilityResult(
                    status=CandleEligibilityStatus.DUPLICATE,
                    candle=candle,
                    event=event,
                    reason=f"Exact duplicate closed candle for {candle.symbol} {candle.timeframe} at open_time {candle.open_time}.",
                    is_eligible=False,
                )
            else:
                conflict_reason = (
                    f"Conflicting candle payload for {candle.symbol} {candle.timeframe} at open_time {candle.open_time}: "
                    f"stored={stored_sig}, incoming={incoming_sig}."
                )
                if self._raise_on_conflict:
                    raise WebSocketMessageError(conflict_reason)
                return CandleEligibilityResult(
                    status=CandleEligibilityStatus.CONFLICTING,
                    candle=candle,
                    event=event,
                    reason=conflict_reason,
                    is_eligible=False,
                )

        # 7. Check out-of-order event
        if state.latest_open_time is not None and candle.open_time < state.latest_open_time:
            return CandleEligibilityResult(
                status=CandleEligibilityStatus.OUT_OF_ORDER,
                candle=candle,
                event=event,
                reason=(
                    f"Out-of-order closed candle for {candle.symbol} {candle.timeframe}: "
                    f"open_time {candle.open_time} is earlier than latest seen {state.latest_open_time}."
                ),
                is_eligible=False,
            )

        # 8. Check gap detection
        gap_count = 0
        if state.latest_open_time is not None and candle.timeframe in TIMEFRAME_TO_MS:
            step_ms = TIMEFRAME_TO_MS[candle.timeframe]
            expected_open_time = state.latest_open_time + step_ms
            if candle.open_time > expected_open_time:
                gap_ms = candle.open_time - expected_open_time
                gap_count = max(1, gap_ms // step_ms)
                if not self._allow_gaps:
                    return CandleEligibilityResult(
                        status=CandleEligibilityStatus.GAP_DETECTED,
                        candle=candle,
                        event=event,
                        gap_count=gap_count,
                        reason=(
                            f"Gap of {gap_count} missing candle(s) detected for {candle.symbol} {candle.timeframe}: "
                            f"expected open_time {expected_open_time}, received {candle.open_time}."
                        ),
                        is_eligible=False,
                    )

        # 9. Candle is eligible (consecutive, initial, or gap allowed)
        state.record(candle)
        if gap_count > 0:
            return CandleEligibilityResult(
                status=CandleEligibilityStatus.GAP_DETECTED,
                candle=candle,
                event=event,
                gap_count=gap_count,
                reason=f"Eligible closed candle following gap of {gap_count} skipped candle(s).",
                is_eligible=True,
            )

        return CandleEligibilityResult(
            status=CandleEligibilityStatus.ELIGIBLE,
            candle=candle,
            event=event,
            reason="Eligible closed candle.",
            is_eligible=True,
        )

    def process_event(self, event: WebSocketKlineEvent) -> CandleEligibilityResult:
        """Evaluate an incoming kline event for closed-candle eligibility.

        Performs:
        1. Type and schema verification.
        2. Expected symbol, interval, and subscription constraint checks.
        3. Forming event detection (k.x is False returns FORMING).
        4. Canonical Candle conversion with strict price and timestamp validation.
        5. Delegates to process_candle for state tracking, deduplication, and ordering.

        Args:
            event: WebSocketKlineEvent to evaluate.

        Returns:
            CandleEligibilityResult with status, candle instance (if eligible/valid), and diagnostic details.
        """
        if not isinstance(event, WebSocketKlineEvent):
            err_msg = f"Expected WebSocketKlineEvent instance, got {type(event).__name__}."
            if self._raise_on_invalid:
                raise WebSocketValidationError(err_msg)
            return CandleEligibilityResult(
                status=CandleEligibilityStatus.INVALID,
                reason=err_msg,
                is_eligible=False,
            )

        # 1. Enforce expected symbol
        if self._expected_symbol is not None and event.symbol != self._expected_symbol:
            err_msg = f"Symbol mismatch: event has symbol '{event.symbol}', expected '{self._expected_symbol}'."
            if self._raise_on_invalid:
                raise WebSocketValidationError(err_msg)
            return CandleEligibilityResult(
                status=CandleEligibilityStatus.INVALID,
                event=event,
                reason=err_msg,
                is_eligible=False,
            )

        # 2. Enforce expected interval
        if self._expected_interval is not None and event.interval != self._expected_interval:
            err_msg = f"Interval mismatch: event has interval '{event.interval}', expected '{self._expected_interval}'."
            if self._raise_on_invalid:
                raise WebSocketValidationError(err_msg)
            return CandleEligibilityResult(
                status=CandleEligibilityStatus.INVALID,
                event=event,
                reason=err_msg,
                is_eligible=False,
            )

        # 3. Enforce allowed subscriptions filter if set
        if self._allowed_subscriptions is not None:
            if (event.symbol, event.interval) not in self._allowed_subscriptions:
                err_msg = f"Subscription mismatch: stream '{(event.symbol, event.interval)}' not in allowed subscriptions."
                if self._raise_on_invalid:
                    raise WebSocketValidationError(err_msg)
                return CandleEligibilityResult(
                    status=CandleEligibilityStatus.INVALID,
                    event=event,
                    reason=err_msg,
                    is_eligible=False,
                )

        # 4. Check forming event
        if not event.is_closed:
            return CandleEligibilityResult(
                status=CandleEligibilityStatus.FORMING,
                event=event,
                reason=f"Forming kline for {event.symbol} {event.interval} (is_closed=False).",
                is_eligible=False,
            )

        # 5. Convert to canonical Candle
        try:
            candle = convert_kline_event_to_candle(event)
        except (WebSocketValidationError, WebSocketMessageError, ValidationError) as exc:
            if self._raise_on_invalid:
                raise
            return CandleEligibilityResult(
                status=CandleEligibilityStatus.INVALID,
                event=event,
                reason=str(exc),
                is_eligible=False,
            )

        if candle is None:
            return CandleEligibilityResult(
                status=CandleEligibilityStatus.FORMING,
                event=event,
                reason=f"Forming kline for {event.symbol} {event.interval}.",
                is_eligible=False,
            )

        return self.process_candle(candle, event=event)

    def process_candles(self, candles: Sequence[Candle]) -> list[CandleEligibilityResult]:
        """Sequentially process a series of canonical candles, returning each eligibility result."""
        return [self.process_candle(c) for c in candles]

    def process_candles_atomic(
        self, candles: Sequence[Candle]
    ) -> tuple[bool, list[CandleEligibilityResult]]:
        """Atomically process a batch of canonical candles.

        If ALL candles are eligible (or identical duplicates), changes are committed.
        If ANY candle is rejected (invalid, conflicting, gap, out-of-order), all state
        modifications made during this batch are cleanly rolled back to the pre-batch state,
        ensuring the validator watermark is never partially advanced.

        Returns:
            Tuple of (is_successful, list of CandleEligibilityResult).
        """
        if not candles:
            return (True, [])

        # Snapshot affected stream states
        stream_keys = {(c.symbol, c.timeframe) for c in candles if isinstance(c, Candle)}
        snapshots: dict[tuple[str, str], dict[str, Any] | None] = {}
        for k in stream_keys:
            if k in self._streams:
                st = self._streams[k]
                snapshots[k] = {
                    "latest_open_time": st.latest_open_time,
                    "latest_close_time": st.latest_close_time,
                    "recent_candles": OrderedDict(st.recent_candles),
                }
            else:
                snapshots[k] = None

        def _rollback() -> None:
            for k, snap in snapshots.items():
                if snap is None:
                    self._streams.pop(k, None)
                else:
                    st = self._streams[k]
                    st.latest_open_time = snap["latest_open_time"]
                    st.latest_close_time = snap["latest_close_time"]
                    st.recent_candles = snap["recent_candles"]

        results: list[CandleEligibilityResult] = []
        all_passed = True
        try:
            for c in candles:
                res = self.process_candle(c)
                results.append(res)
                if not res.is_eligible and not res.is_duplicate:
                    all_passed = False
                    break
        except BaseException:
            _rollback()
            raise

        if not all_passed:
            _rollback()

        return (all_passed, results)

    def filter_event(self, event: WebSocketKlineEvent) -> Candle | None:
        """Process event and return canonical Candle if eligible, otherwise None."""
        res = self.process_event(event)
        return res.candle if res.is_eligible else None

    def is_duplicate(self, event: WebSocketKlineEvent) -> bool:
        """Check if an event is an exact duplicate of a recorded closed candle without modifying state."""
        stream_key = (event.symbol, event.interval)
        if stream_key not in self._streams:
            return False
        state = self._streams[stream_key]
        if event.open_time not in state.recent_candles:
            return False
        stored = state.recent_candles[event.open_time]
        incoming = (
            event.close_time,
            event.open_price,
            event.high_price,
            event.low_price,
            event.close_price,
            event.volume,
        )
        return stored[0] == incoming[0] and all(
            math.isclose(a, b, rel_tol=1e-9, abs_tol=1e-9)
            for a, b in zip(stored[1:], incoming[1:])
        )

    def reset(self, symbol: str | None = None, interval: str | None = None) -> None:
        """Reset in-memory tracking state for a single stream or all streams.

        Args:
            symbol: Optional symbol to reset. Must be provided together with interval.
            interval: Optional interval to reset. Must be provided together with symbol.

        Raises:
            WebSocketValidationError: If only one of symbol or interval is provided.
        """
        if symbol is not None and interval is not None:
            norm_sym = validate_symbol(symbol)
            norm_tf = validate_timeframe(interval)
            stream_key = (norm_sym, norm_tf)
            if stream_key in self._streams:
                self._streams[stream_key].clear()
                del self._streams[stream_key]
        elif symbol is None and interval is None:
            for st in self._streams.values():
                st.clear()
            self._streams.clear()
        else:
            raise WebSocketValidationError(
                "Both symbol and interval must be specified, or neither to reset all streams."
            )

    def get_watermark(self, symbol: str, interval: str) -> tuple[int | None, int | None]:
        """Return (latest_open_time, latest_close_time) for a tracked stream, or (None, None)."""
        norm_sym = validate_symbol(symbol)
        norm_tf = validate_timeframe(interval)
        state = self._streams.get((norm_sym, norm_tf))
        if state is None:
            return (None, None)
        return (state.latest_open_time, state.latest_close_time)

    def get_latest_open_time(self, symbol: str, interval: str) -> int | None:
        """Return the latest recorded open timestamp for a tracked stream, or None."""
        return self.get_watermark(symbol, interval)[0]

    def history_size(self, symbol: str, interval: str) -> int:
        """Return the number of tracked closed candle signatures for a stream."""
        norm_sym = validate_symbol(symbol)
        norm_tf = validate_timeframe(interval)
        state = self._streams.get((norm_sym, norm_tf))
        return len(state.recent_candles) if state is not None else 0

    def tracked_streams(self) -> list[tuple[str, str]]:
        """Return list of all currently tracked (symbol, timeframe) stream tuples."""
        return list(self._streams.keys())


# Class alias for nomenclature flexibility
ClosedCandleFilter = ClosedCandleValidator


# ==============================================================================
# Standalone Binance Spot WebSocket Client
# ==============================================================================

class BinanceWebSocketClient:
    """Standalone, unauthenticated Binance Spot public WebSocket client.

    Provides an asynchronous interface for connecting to Binance Spot WebSocket
    kline streams, subscribing to validated trading pairs and intervals, and
    safely parsing messages without application-level side effects.
    """

    def __init__(
        self,
        subscriptions: Sequence[StreamSubscription | tuple[str, str]],
        *,
        config: WebSocketConfig | None = None,
        connector: Callable[..., Any] | None = None,
    ) -> None:
        """Initialize WebSocket client with validated subscriptions and configuration.

        Args:
            subscriptions: Sequence of StreamSubscription instances or (symbol, interval) tuples.
            config: Optional WebSocketConfig instance. Defaults to WebSocketConfig().
            connector: Optional callable or async context manager factory for dependency injection.
                       Defaults to websockets.connect.

        Raises:
            WebSocketValidationError: If subscriptions are empty, contain duplicates, or fail validation.
        """
        if not subscriptions:
            raise WebSocketValidationError("Subscriptions sequence cannot be empty.")

        self._config = config or WebSocketConfig()
        self._connector = connector or websockets.connect

        # Normalize and validate subscriptions
        norm_subs: list[StreamSubscription] = []
        seen_streams: set[str] = set()
        for s in subscriptions:
            sub_obj = normalize_subscription(s)
            if sub_obj.stream_name in seen_streams:
                raise WebSocketValidationError(
                    f"Duplicate stream subscription detected: '{sub_obj.stream_name}'."
                )
            seen_streams.add(sub_obj.stream_name)
            norm_subs.append(sub_obj)

        self._subscriptions: dict[str, StreamSubscription] = {s.stream_name: s for s in norm_subs}
        self._validator = ClosedCandleValidator(
            allowed_subscriptions=norm_subs,
        )
        self._connection: Any | None = None
        self._is_connected = False
        self._request_id = 0
        self._transport_frames_received = 0

    @property
    def validator(self) -> ClosedCandleValidator:
        """Internal ClosedCandleValidator instance configured for active subscriptions."""
        return self._validator

    @property
    def config(self) -> WebSocketConfig:
        """Active configuration."""
        return self._config

    @property
    def is_connected(self) -> bool:
        """Return True if WebSocket connection is currently active."""
        return self._is_connected

    @property
    def transport_frames_received(self) -> int:
        """Total raw frames received across the connection lifetime."""
        return self._transport_frames_received

    @property
    def subscriptions(self) -> tuple[StreamSubscription, ...]:
        """Currently configured subscriptions."""
        return tuple(self._subscriptions.values())

    @property
    def stream_names(self) -> tuple[str, ...]:
        """Currently active stream names."""
        return tuple(self._subscriptions.keys())

    def get_connection_url(self) -> str:
        """Construct the appropriate connection URL for active subscriptions.

        If `config.endpoint_url` is explicitly provided, it is returned directly.
        Otherwise, a combined stream URL is constructed using `config.combined_base_url`.
        """
        if self._config.endpoint_url is not None:
            return self._config.endpoint_url
        return build_combined_stream_url(self._config.combined_base_url, self.stream_names)

    async def connect(self) -> None:
        """Establish the WebSocket connection.

        Raises:
            WebSocketConnectionError: If connection fails or times out.
        """
        if self._is_connected:
            return

        url = self.get_connection_url()
        logger.info("Connecting to Binance Spot WebSocket at %s...", url)

        try:
            # Try passing timeout keywords; fall back to plain url for custom/mock connectors
            try:
                conn_res = self._connector(
                    url,
                    open_timeout=self._config.open_timeout_seconds,
                    ping_interval=self._config.ping_interval_seconds,
                    ping_timeout=self._config.ping_timeout_seconds,
                    close_timeout=self._config.close_timeout_seconds,
                )
            except TypeError:
                conn_res = self._connector(url)

            if inspect.isawaitable(conn_res):
                self._connection = await conn_res
            else:
                self._connection = conn_res

            self._is_connected = True
            logger.info("WebSocket connected successfully to %s.", url)
        except Exception as exc:
            self._is_connected = False
            self._connection = None
            logger.warning("Failed to connect to WebSocket at %s: %s", url, exc)
            raise WebSocketConnectionError(f"Failed to connect to '{url}': {exc}") from exc

    async def close(self) -> None:
        """Close the active WebSocket connection cleanly."""
        if not self._is_connected and self._connection is None:
            return

        self._is_connected = False
        conn = self._connection
        self._connection = None

        if conn is not None and hasattr(conn, "close"):
            try:
                res = conn.close()
                if inspect.isawaitable(res):
                    await res
                logger.info("WebSocket connection closed cleanly.")
            except Exception as exc:
                logger.debug("Error during WebSocket close: %s", exc)

    async def receive_raw(self) -> str | bytes:
        """Receive the next raw frame from the WebSocket.

        Returns:
            Raw frame message string or bytes.

        Raises:
            WebSocketConnectionError: If socket is closed or connection drops.
        """
        if not self._is_connected or self._connection is None:
            raise WebSocketConnectionError("Cannot receive: WebSocket is not connected.")

        try:
            msg = await self._connection.recv()
            self._transport_frames_received += 1
            return msg
        except ConnectionClosed as exc:
            self._is_connected = False
            raise WebSocketConnectionError(f"WebSocket closed by peer: {exc}") from exc
        except Exception as exc:
            self._is_connected = False
            raise WebSocketConnectionError(f"Error receiving from WebSocket: {exc}") from exc

    async def receive_event(self) -> WebSocketKlineEvent | None:
        """Receive and parse the next message from the WebSocket.

        Returns:
            Validated WebSocketKlineEvent, or None if the message is a control ACK / non-kline.

        Raises:
            WebSocketConnectionError: On socket disconnect.
            WebSocketMessageError: On malformed or corrupted JSON payloads.
            WebSocketValidationError: On boundary or OHLC invariant violations.
        """
        raw_msg = await self.receive_raw()
        return parse_kline_event(raw_msg)

    async def listen(self) -> AsyncIterator[WebSocketKlineEvent]:
        """Asynchronously yield incoming validated kline events until disconnected or closed."""
        while self._is_connected:
            try:
                event = await self.receive_event()
                if event is not None:
                    yield event
            except WebSocketConnectionError:
                break

    async def receive_candle(
        self,
        validator: ClosedCandleValidator | None = None,
    ) -> Candle | None:
        """Receive the next incoming event and return a canonical Candle if eligible.

        Args:
            validator: Optional ClosedCandleValidator instance. Defaults to self.validator.

        Returns:
            Validated canonical Candle if the event was closed and eligible, or None.
        """
        event = await self.receive_event()
        if event is None:
            return None
        active_validator = validator or self._validator
        res = active_validator.process_event(event)
        return res.candle if res.is_eligible else None

    async def listen_candles(
        self,
        validator: ClosedCandleValidator | None = None,
    ) -> AsyncIterator[Candle]:
        """Asynchronously yield validated canonical closed candles, dropping forming and duplicates.

        Args:
            validator: Optional ClosedCandleValidator instance. Defaults to self.validator.

        Yields:
            Validated canonical Candle instances.
        """
        active_validator = validator or self._validator
        async for event in self.listen():
            res = active_validator.process_event(event)
            if res.is_eligible and res.candle is not None:
                yield res.candle

    async def subscribe(self, subscriptions: Sequence[StreamSubscription | tuple[str, str]]) -> None:
        """Dynamically subscribe to additional kline streams over the active connection.

        Args:
            subscriptions: Sequence of new subscriptions to add.

        Raises:
            WebSocketConnectionError: If socket is not connected.
            WebSocketValidationError: If subscriptions are invalid or empty.
        """
        if not self._is_connected or self._connection is None:
            raise WebSocketConnectionError("Cannot subscribe: WebSocket is not connected.")

        norm_subs = [normalize_subscription(s) for s in subscriptions]
        if not norm_subs:
            raise WebSocketValidationError("Cannot subscribe with empty subscriptions list.")

        new_names = [s.stream_name for s in norm_subs if s.stream_name not in self._subscriptions]
        if not new_names:
            return

        self._request_id += 1
        msg = build_subscribe_message(new_names, request_id=self._request_id)
        await self._connection.send(msg)

        for s in norm_subs:
            self._subscriptions[s.stream_name] = s
        logger.info("Sent dynamic subscription for streams: %s", new_names)

    async def unsubscribe(self, subscriptions: Sequence[StreamSubscription | tuple[str, str]]) -> None:
        """Dynamically unsubscribe from active kline streams over the active connection.

        Args:
            subscriptions: Sequence of subscriptions to remove.

        Raises:
            WebSocketConnectionError: If socket is not connected.
            WebSocketValidationError: If subscriptions are invalid or empty.
        """
        if not self._is_connected or self._connection is None:
            raise WebSocketConnectionError("Cannot unsubscribe: WebSocket is not connected.")

        norm_subs = [normalize_subscription(s) for s in subscriptions]
        if not norm_subs:
            raise WebSocketValidationError("Cannot unsubscribe with empty subscriptions list.")

        active_names = [s.stream_name for s in norm_subs if s.stream_name in self._subscriptions]
        if not active_names:
            return

        self._request_id += 1
        msg = build_unsubscribe_message(active_names, request_id=self._request_id)
        await self._connection.send(msg)

        for s in norm_subs:
            self._subscriptions.pop(s.stream_name, None)
        logger.info("Sent dynamic unsubscription for streams: %s", active_names)

    async def __aenter__(self) -> BinanceWebSocketClient:
        """Enter async context manager, establishing connection."""
        await self.connect()
        return self

    async def __aexit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        """Exit async context manager, closing connection cleanly."""
        await self.close()


# ---------------------------------------------------------------------------
# WS-4 REST Backfill & Chronological Gap Recovery Exports
# ---------------------------------------------------------------------------
from src.websocket_recovery import (  # noqa: E402
    GapRecoveryResult,
    GapRecoveryStatus,
    WebSocketGapRecovery,
    GapRecoveryManager,
    RestBackfillRecovery,
)

# ---------------------------------------------------------------------------
# WS-5 Reconnection Lifecycle & Supervisor Lazy Exports (PEP 562)
# ---------------------------------------------------------------------------
_SUPERVISOR_EXPORTS = {
    "SupervisorClosedError",
    "SupervisorConfig",
    "SupervisorQueueOverflowError",
    "SupervisorReconnectExhaustedError",
    "SupervisorRunningError",
    "SupervisorState",
    "WebSocketSupervisor",
    "WebSocketSupervisorError",
}

# ---------------------------------------------------------------------------
# WS-6 Shadow Mode Comparison Lazy Exports (PEP 562)
# ---------------------------------------------------------------------------
_SHADOW_EXPORTS = {
    "CandleSource",
    "MismatchField",
    "ShadowComparator",
    "ShadowComparatorConfig",
    "ShadowComparisonRecord",
    "ShadowComparisonStatus",
    "ShadowMetrics",
    "ShadowModeRunner",
    "ShadowRunnerConfig",
}

# ---------------------------------------------------------------------------
# WS-7 Candidate Shadow Integration Lazy Exports (PEP 562)
# ---------------------------------------------------------------------------
_CANDIDATE_SHADOW_EXPORTS = {
    "CandidateComparisonRecord",
    "CandidateComparisonStatus",
    "CandidateEvaluation",
    "CandidateShadowComparator",
    "CandidateShadowConfig",
    "CandidateShadowDisabledError",
    "CandidateShadowError",
    "CandidateShadowMetrics",
    "CandidateShadowRunner",
    "CandidateSource",
}


def __getattr__(name: str) -> Any:
    if name in _SUPERVISOR_EXPORTS:
        import src.websocket_supervisor as sup_mod
        return getattr(sup_mod, name)
    if name in _SHADOW_EXPORTS:
        import src.websocket_shadow as shadow_mod
        return getattr(shadow_mod, name)
    if name in _CANDIDATE_SHADOW_EXPORTS:
        import src.websocket_shadow_integration as cand_shadow_mod
        return getattr(cand_shadow_mod, name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
