"""Binance Spot Candlestick (OHLCV) Market Data Ingestion Module.

Retrieves and validates historical and streaming candlestick data from Binance's
official public Spot REST API (/api/v3/klines) with strict safety boundaries,
validation, and paper-trading guardrails.
"""

from __future__ import annotations

import math
import time
from dataclasses import dataclass
from typing import Any, Sequence
import requests

from src.config import AppConfig
from src.market_data import (
    BinanceMarketDataClient,
    MarketDataError,
    NetworkError,
    RateLimitError,
    SymbolNotFoundError,
    ValidationError,
    validate_symbol,
)

# Standard Binance spot kline (candlestick) endpoint
KLINES_ENDPOINT = "/api/v3/klines"

# Official supported Spot intervals on Binance
SUPPORTED_TIMEFRAMES: tuple[str, ...] = (
    "1s",
    "1m",
    "3m",
    "5m",
    "15m",
    "30m",
    "1h",
    "2h",
    "4h",
    "6h",
    "8h",
    "12h",
    "1d",
    "3d",
    "1w",
    "1M",
)

MIN_CANDLE_LIMIT = 1
MAX_CANDLE_LIMIT = 1000


# ==============================================================================
# Data Structures
# ==============================================================================

@dataclass(frozen=True)
class Candle:
    """Immutable cryptocurrency candlestick (OHLCV) container."""

    symbol: str
    timeframe: str
    open_time: int
    open_price: float
    high_price: float
    low_price: float
    close_price: float
    volume: float
    close_time: int
    is_closed: bool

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

    @property
    def is_forming(self) -> bool:
        """Return True if candle is currently active/forming (not confirmed closed)."""
        return not self.is_closed

    def to_dict(self) -> dict[str, Any]:
        """Convert candle representation to a standard dictionary."""
        return {
            "symbol": self.symbol,
            "timeframe": self.timeframe,
            "open_time": self.open_time,
            "open_price": self.open_price,
            "high_price": self.high_price,
            "low_price": self.low_price,
            "close_price": self.close_price,
            "volume": self.volume,
            "close_time": self.close_time,
            "is_closed": self.is_closed,
        }


# ==============================================================================
# Validation & Parsing Functions (Pure logic, separated from I/O)
# ==============================================================================

def validate_timeframe(timeframe: Any) -> str:
    """Validate and normalize a candlestick timeframe (interval).

    Args:
        timeframe: Raw timeframe input (e.g. '1h', '1m', '1d').

    Returns:
        Validated timeframe string matching Binance interval specifications.

    Raises:
        ValidationError: If timeframe is not a valid supported interval string.
    """
    if not isinstance(timeframe, str):
        raise ValidationError(
            f"Timeframe must be a string, got {type(timeframe).__name__}."
        )
    normalized = timeframe.strip()
    if not normalized:
        raise ValidationError("Timeframe string cannot be empty.")
    if normalized not in SUPPORTED_TIMEFRAMES:
        raise ValidationError(
            f"Unsupported timeframe '{timeframe}'. Supported intervals are: {', '.join(SUPPORTED_TIMEFRAMES)}."
        )
    return normalized


def validate_candle_limit(limit: Any) -> int:
    """Validate requested candle limit.

    Args:
        limit: Requested candle count (integer).

    Returns:
        Validated integer between 1 and 1000.

    Raises:
        ValidationError: If limit is not an int or is outside [1, 1000].
    """
    if isinstance(limit, bool) or not isinstance(limit, int):
        raise ValidationError(
            f"Candle limit must be an integer, got {type(limit).__name__}."
        )
    if limit < MIN_CANDLE_LIMIT or limit > MAX_CANDLE_LIMIT:
        raise ValidationError(
            f"Candle limit must be between {MIN_CANDLE_LIMIT} and {MAX_CANDLE_LIMIT}, got {limit}."
        )
    return limit


def _parse_timestamp(raw_val: Any, field_name: str) -> int:
    """Validate and parse a millisecond epoch timestamp."""
    if isinstance(raw_val, bool):
        raise ValidationError(f"Invalid {field_name}: boolean value received.")
    try:
        if isinstance(raw_val, float):
            if not raw_val.is_integer():
                raise ValidationError(f"Invalid non-integer {field_name}: {raw_val}.")
        ts = int(raw_val)
    except (ValueError, TypeError) as exc:
        raise ValidationError(f"Invalid {field_name}: {raw_val!r}.") from exc
    if ts <= 0:
        raise ValidationError(f"Invalid non-positive {field_name}: {ts}.")
    return ts


def _parse_price(raw_val: Any, field_name: str, symbol: str) -> float:
    """Validate and parse a candle price value."""
    if isinstance(raw_val, bool):
        raise ValidationError(
            f"Invalid {field_name} for '{symbol}': boolean value received."
        )
    try:
        val = float(raw_val)
    except (ValueError, TypeError) as exc:
        raise ValidationError(
            f"Non-numeric {field_name} received for '{symbol}': {raw_val!r}."
        ) from exc
    if not math.isfinite(val):
        raise ValidationError(
            f"Non-finite {field_name} received for '{symbol}': {raw_val!r}."
        )
    if val <= 0.0:
        raise ValidationError(
            f"Non-positive {field_name} received for '{symbol}': {val}."
        )
    return val


def _parse_volume(raw_val: Any, symbol: str) -> float:
    """Validate and parse candle volume."""
    if isinstance(raw_val, bool):
        raise ValidationError(
            f"Invalid volume for '{symbol}': boolean value received."
        )
    try:
        val = float(raw_val)
    except (ValueError, TypeError) as exc:
        raise ValidationError(
            f"Non-numeric volume received for '{symbol}': {raw_val!r}."
        ) from exc
    if not math.isfinite(val):
        raise ValidationError(
            f"Non-finite volume received for '{symbol}': {raw_val!r}."
        )
    if val < 0.0:
        raise ValidationError(
            f"Negative volume received for '{symbol}': {val}."
        )
    return val


def parse_candle(
    raw_candle: Any,
    symbol: str,
    timeframe: str,
    now_ms: int | None = None,
) -> Candle:
    """Validate and parse a single raw Binance kline array into a Candle object.

    Args:
        raw_candle: Sequence containing Binance kline fields:
                    [open_time, open, high, low, close, volume, close_time, ...].
        symbol: Associated crypto ticker symbol.
        timeframe: Associated interval timeframe.
        now_ms: Optional reference epoch ms for evaluating is_closed. Defaults to current wall time.

    Returns:
        Validated Candle instance.

    Raises:
        ValidationError: On missing fields, non-numeric values, invalid OHLC relationships,
                         negative volume, or invalid timestamps.
    """
    if not isinstance(raw_candle, (list, tuple)):
        raise ValidationError(
            f"Malformed candle record for '{symbol}': expected list or tuple, got {type(raw_candle).__name__}."
        )
    if len(raw_candle) < 7:
        raise ValidationError(
            f"Malformed candle record for '{symbol}': expected at least 7 fields, got {len(raw_candle)}."
        )

    valid_sym = validate_symbol(symbol)
    valid_tf = validate_timeframe(timeframe)

    open_time = _parse_timestamp(raw_candle[0], "open_time")
    close_time = _parse_timestamp(raw_candle[6], "close_time")

    if close_time < open_time:
        raise ValidationError(
            f"Invalid candle timestamps for '{valid_sym}': close_time ({close_time}) cannot be earlier than open_time ({open_time})."
        )

    open_price = _parse_price(raw_candle[1], "open_price", valid_sym)
    high_price = _parse_price(raw_candle[2], "high_price", valid_sym)
    low_price = _parse_price(raw_candle[3], "low_price", valid_sym)
    close_price = _parse_price(raw_candle[4], "close_price", valid_sym)
    volume = _parse_volume(raw_candle[5], valid_sym)

    # OHLC Consistency Checks
    if high_price < open_price:
        raise ValidationError(
            f"OHLC inconsistency for '{valid_sym}': high ({high_price}) cannot be lower than open ({open_price})."
        )
    if high_price < close_price:
        raise ValidationError(
            f"OHLC inconsistency for '{valid_sym}': high ({high_price}) cannot be lower than close ({close_price})."
        )
    if high_price < low_price:
        raise ValidationError(
            f"OHLC inconsistency for '{valid_sym}': high ({high_price}) cannot be lower than low ({low_price})."
        )
    if low_price > open_price:
        raise ValidationError(
            f"OHLC inconsistency for '{valid_sym}': low ({low_price}) cannot be higher than open ({open_price})."
        )
    if low_price > close_price:
        raise ValidationError(
            f"OHLC inconsistency for '{valid_sym}': low ({low_price}) cannot be higher than close ({close_price})."
        )

    # Distinguish completed vs currently forming candle
    if now_ms is None:
        ref_time = int(time.time() * 1000)
    else:
        if isinstance(now_ms, bool) or not isinstance(now_ms, (int, float)) or now_ms <= 0:
            raise ValidationError(f"Invalid reference timestamp now_ms: {now_ms!r}.")
        ref_time = int(now_ms)

    is_closed = bool(close_time <= ref_time)

    return Candle(
        symbol=valid_sym,
        timeframe=valid_tf,
        open_time=open_time,
        open_price=open_price,
        high_price=high_price,
        low_price=low_price,
        close_price=close_price,
        volume=volume,
        close_time=close_time,
        is_closed=is_closed,
    )


def parse_candles_response(
    data: Any,
    symbol: str,
    timeframe: str,
    now_ms: int | None = None,
) -> list[Candle]:
    """Validate and parse a full JSON kline list response from Binance.

    Args:
        data: Parsed JSON payload returned by Binance /api/v3/klines.
        symbol: Associated trading pair symbol.
        timeframe: Requested interval.
        now_ms: Optional reference epoch ms for evaluating is_closed.

    Returns:
        List of validated Candle objects in chronological order.

    Raises:
        ValidationError: If response is not a list, contains malformed candles,
                         duplicate timestamps, or out-of-order candles.
    """
    if not isinstance(data, list):
        raise ValidationError(
            f"Malformed candles response for '{symbol}': expected JSON list, got {type(data).__name__}."
        )

    if not data:
        return []

    valid_sym = validate_symbol(symbol)
    valid_tf = validate_timeframe(timeframe)

    candles: list[Candle] = []
    for item in data:
        candle = parse_candle(item, symbol=valid_sym, timeframe=valid_tf, now_ms=now_ms)
        candles.append(candle)

    # Chronological ordering and duplicate timestamp validation
    for i in range(len(candles) - 1):
        curr_c = candles[i]
        next_c = candles[i + 1]
        if next_c.open_time == curr_c.open_time:
            raise ValidationError(
                f"Duplicate candle timestamp detected for '{valid_sym}' at open_time {curr_c.open_time}."
            )
        if next_c.open_time < curr_c.open_time:
            raise ValidationError(
                f"Candles not in chronological order for '{valid_sym}': "
                f"candle at index {i} has open_time {curr_c.open_time}, "
                f"but subsequent candle at index {i + 1} has earlier open_time {next_c.open_time}."
            )

    return candles


# ==============================================================================
# Candlestick Client
# ==============================================================================

class CandlestickClient(BinanceMarketDataClient):
    """Client for retrieving and validating Binance Spot candlestick (OHLCV) data."""

    def __init__(
        self,
        config: AppConfig | None = None,
        session: requests.Session | None = None,
        cache: Any = None,
    ) -> None:
        """Initialize candlestick client with optional custom configuration, session, and cache."""
        super().__init__(config=config, session=session)
        if cache is not None:
            self._cache = cache
        elif self.config.market_data_cache_enabled:
            from src.cache import MarketDataCache
            self._cache = MarketDataCache(
                ttl_seconds=self.config.market_data_cache_ttl_seconds,
                max_entries=self.config.market_data_cache_max_entries,
            )
        else:
            self._cache = None

    @property
    def cache(self) -> Any:
        """Access underlying market data cache instance, if enabled."""
        return self._cache

    def clear_cache(self) -> None:
        """Clear cached market data entries."""
        if self._cache is not None:
            self._cache.clear()

    def get_candles(
        self,
        symbol: str,
        timeframe: str | None = None,
        limit: int | None = None,
        *,
        now_ms: int | None = None,
        closed_only: bool = False,
        use_cache: bool = True,
        force_refresh: bool = False,
    ) -> list[Candle]:
        """Fetch and validate candlestick data for a single trading pair and timeframe.

        Args:
            symbol: Trading pair ticker symbol (e.g. 'BTCUSDT').
            timeframe: Candlestick interval (e.g. '1h', '15m'). Defaults to config.default_interval.
            limit: Number of candles (1 to 1000). Defaults to config.default_candle_limit.
            now_ms: Optional reference timestamp (epoch ms) for evaluating is_closed.
            closed_only: If True, returns only confirmed closed candles, omitting any active candle.
            use_cache: If True and caching is enabled, attempts to read and write to cache.
            force_refresh: If True, bypasses reading from cache, fetching fresh data from exchange.

        Returns:
            List of validated Candle objects in chronological order.

        Raises:
            ValidationError: On invalid symbol, timeframe, limit, or malformed exchange data.
            SymbolNotFoundError: If symbol does not exist on Binance.
            RateLimitError: If rate limit is hit (429/418).
            NetworkError: On connection failure or timeout.
            MarketDataError: On unexpected HTTP failures.
        """
        valid_symbol = validate_symbol(symbol)
        tf = timeframe if timeframe is not None else self.config.default_interval
        valid_tf = validate_timeframe(tf)
        lim = limit if limit is not None else self.config.default_candle_limit
        valid_limit = validate_candle_limit(lim)

        from src.cache import MarketDataCache
        cache_key = MarketDataCache.build_key(
            symbol=valid_symbol,
            timeframe=valid_tf,
            limit=valid_limit,
            closed_only=closed_only,
        )

        # 1. Attempt cache lookup if enabled, not force-refreshing, and not using simulated now_ms
        cache = getattr(self, "_cache", None)
        if use_cache and cache is not None and not force_refresh and now_ms is None:
            cached_candles = cache.get(cache_key)
            if cached_candles is not None:
                return cached_candles

        url = f"{self.config.binance_public_base_url}{KLINES_ENDPOINT}"
        params = {
            "symbol": valid_symbol,
            "interval": valid_tf,
            "limit": valid_limit,
        }

        try:
            response = self._session.get(
                url,
                params=params,
                timeout=self.config.binance_request_timeout_seconds,
            )
        except requests.exceptions.Timeout as exc:
            raise NetworkError(
                f"Request timed out while fetching candles for '{valid_symbol}' ({valid_tf}): {exc}"
            ) from exc
        except requests.exceptions.ConnectionError as exc:
            raise NetworkError(
                f"Connection error while fetching candles for '{valid_symbol}' ({valid_tf}): {exc}"
            ) from exc
        except requests.exceptions.RequestException as exc:
            raise NetworkError(
                f"Network error while fetching candles for '{valid_symbol}' ({valid_tf}): {exc}"
            ) from exc

        self._handle_http_status(response, f"{valid_symbol} ({valid_tf})")

        try:
            payload = response.json()
        except (ValueError, requests.exceptions.JSONDecodeError) as exc:
            raise ValidationError(
                f"Malformed JSON received for '{valid_symbol}' candles: {response.text}"
            ) from exc

        candles = parse_candles_response(
            payload,
            symbol=valid_symbol,
            timeframe=valid_tf,
            now_ms=now_ms,
        )

        if closed_only:
            candles = [c for c in candles if c.is_closed]

        # 2. Store in cache only after complete validation and filtering succeed
        if use_cache and cache is not None and now_ms is None:
            cache.set(cache_key, candles)

        return candles

    def get_multi_timeframe_candles(
        self,
        symbol: str,
        timeframes: Sequence[str],
        limit: int | None = None,
        *,
        now_ms: int | None = None,
        closed_only: bool = False,
        use_cache: bool = True,
        force_refresh: bool = False,
    ) -> dict[str, list[Candle]]:
        """Fetch and validate candlestick data across multiple timeframes without duplicating logic.

        Args:
            symbol: Trading pair ticker symbol (e.g. 'BTCUSDT').
            timeframes: Sequence of timeframe strings (e.g. ['1m', '15m', '1h']).
            limit: Optional candle limit per timeframe.
            now_ms: Optional reference timestamp (epoch ms) for evaluating is_closed.
            closed_only: If True, returns only confirmed closed candles.
            use_cache: If True, uses cached data if available.
            force_refresh: If True, forces fresh fetch from exchange.

        Returns:
            Dictionary mapping normalized timeframe string to list of Candle objects.
        """
        if not timeframes:
            raise ValidationError("Timeframes sequence cannot be empty.")

        results: dict[str, list[Candle]] = {}
        for tf in timeframes:
            valid_tf = validate_timeframe(tf)
            results[valid_tf] = self.get_candles(
                symbol=symbol,
                timeframe=valid_tf,
                limit=limit,
                now_ms=now_ms,
                closed_only=closed_only,
                use_cache=use_cache,
                force_refresh=force_refresh,
            )
        return results

    def get_multi_symbol_candles(
        self,
        symbols: Sequence[str],
        timeframe: str | None = None,
        limit: int | None = None,
        *,
        now_ms: int | None = None,
        closed_only: bool = False,
        use_cache: bool = True,
        force_refresh: bool = False,
    ) -> dict[str, list[Candle]]:
        """Fetch and validate candlestick data across multiple symbols.

        Args:
            symbols: Sequence of trading pair symbols (e.g. ['BTCUSDT', 'ETHUSDT']).
            timeframe: Optional candle interval. Defaults to config.default_interval.
            limit: Optional candle limit. Defaults to config.default_candle_limit.
            now_ms: Optional reference timestamp (epoch ms).
            closed_only: If True, returns only confirmed closed candles.
            use_cache: If True, uses cached data if available.
            force_refresh: If True, forces fresh fetch from exchange.

        Returns:
            Dictionary mapping normalized symbol string to list of Candle objects.
        """
        if not symbols:
            raise ValidationError("Symbols sequence cannot be empty.")

        results: dict[str, list[Candle]] = {}
        for sym in symbols:
            valid_sym = validate_symbol(sym)
            results[valid_sym] = self.get_candles(
                symbol=valid_sym,
                timeframe=timeframe,
                limit=limit,
                now_ms=now_ms,
                closed_only=closed_only,
                use_cache=use_cache,
                force_refresh=force_refresh,
            )
        return results


# Bind candlestick methods onto BinanceMarketDataClient for unified API access
BinanceMarketDataClient.get_candles = CandlestickClient.get_candles  # type: ignore[assignment]
BinanceMarketDataClient.get_multi_timeframe_candles = CandlestickClient.get_multi_timeframe_candles  # type: ignore[assignment]
BinanceMarketDataClient.get_multi_symbol_candles = CandlestickClient.get_multi_symbol_candles  # type: ignore[assignment]


# ==============================================================================
# Public Convenience Functions
# ==============================================================================

def fetch_candles(
    symbol: str,
    timeframe: str | None = None,
    limit: int | None = None,
    client: BinanceMarketDataClient | None = None,
    config: AppConfig | None = None,
    *,
    now_ms: int | None = None,
    closed_only: bool = False,
    **kwargs: Any,
) -> list[Candle]:
    """Fetch candles for a single trading pair using default or provided client."""
    active_client = client or CandlestickClient(config=config)
    return active_client.get_candles(
        symbol=symbol,
        timeframe=timeframe,
        limit=limit,
        now_ms=now_ms,
        closed_only=closed_only,
        **kwargs,
    )


def fetch_multi_timeframe_candles(
    symbol: str,
    timeframes: Sequence[str],
    limit: int | None = None,
    client: BinanceMarketDataClient | None = None,
    config: AppConfig | None = None,
    *,
    now_ms: int | None = None,
    closed_only: bool = False,
    **kwargs: Any,
) -> dict[str, list[Candle]]:
    """Fetch candles across multiple timeframes for a trading pair."""
    active_client = client or CandlestickClient(config=config)
    return active_client.get_multi_timeframe_candles(
        symbol=symbol,
        timeframes=timeframes,
        limit=limit,
        now_ms=now_ms,
        closed_only=closed_only,
        **kwargs,
    )
