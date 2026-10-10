"""Binance Public Market Data Ingestion Module.

Retrieves cryptocurrency spot prices via Binance's official public REST API
with strict validation, robust error handling, and paper-trading guardrails.
"""

from __future__ import annotations

import json
import math
import re
from dataclasses import dataclass
from typing import Any, Sequence
import requests

from src.config import AppConfig, load_config

# Standard Binance spot ticker price endpoint
TICKER_PRICE_ENDPOINT = "/api/v3/ticker/price"

# Symbol format validator: 2-20 uppercase alphanumeric characters
SYMBOL_REGEX = re.compile(r"^[A-Z0-9]{2,20}$")


# ==============================================================================
# Domain Exceptions
# ==============================================================================

class MarketDataError(Exception):
    """Base exception for all market data ingestion errors."""


class NetworkError(MarketDataError):
    """Raised when network connectivity fails or requests time out."""


class RateLimitError(MarketDataError):
    """Raised when the exchange rate limit is exceeded (HTTP 429 or 418)."""


class SymbolNotFoundError(MarketDataError):
    """Raised when the requested symbol does not exist on the exchange."""


class ValidationError(MarketDataError):
    """Raised when symbols, payloads, or prices fail data validation."""


class StaleDataError(MarketDataError):
    """Raised when market data exceeds the permitted staleness threshold."""


# ==============================================================================
# Data Structures
# ==============================================================================

@dataclass(frozen=True)
class TickerPrice:
    """Immutable cryptocurrency spot price container."""

    symbol: str
    price: float


# ==============================================================================
# Validation & Parsing Functions (Pure logic, separated from I/O)
# ==============================================================================

def validate_symbol(symbol: Any) -> str:
    """Validate and normalize a cryptocurrency trading pair symbol.

    Args:
        symbol: Raw symbol input (e.g. 'BTCUSDT' or 'btcusdt').

    Returns:
        Normalized uppercase alphanumeric symbol string.

    Raises:
        ValidationError: If symbol is not a valid alphanumeric ticker.
    """
    if not isinstance(symbol, str):
        raise ValidationError(
            f"Symbol must be a string, got {type(symbol).__name__}."
        )
    normalized = symbol.strip().upper()
    if not normalized or not SYMBOL_REGEX.match(normalized):
        raise ValidationError(
            f"Invalid symbol '{symbol}'. Symbol must be 2-20 alphanumeric characters (e.g., 'BTCUSDT')."
        )
    return normalized


def parse_ticker_response(data: Any, expected_symbol: str) -> TickerPrice:
    """Validate and parse a single ticker price JSON response from Binance.

    Args:
        data: Parsed JSON payload returned by Binance /api/v3/ticker/price.
        expected_symbol: The symbol requested by the caller.

    Returns:
        Validated TickerPrice instance.

    Raises:
        ValidationError: If response is missing fields, has mismatched symbol,
                         or contains non-numeric, non-finite, zero, or negative price.
    """
    if not isinstance(data, dict):
        raise ValidationError(
            f"Malformed response for '{expected_symbol}': expected JSON object, got {type(data).__name__}."
        )

    if "symbol" not in data or "price" not in data:
        raise ValidationError(
            f"Malformed response for '{expected_symbol}': missing required 'symbol' or 'price' field."
        )

    received_symbol = str(data["symbol"]).strip().upper()
    expected_normalized = expected_symbol.strip().upper()
    if received_symbol != expected_normalized:
        raise ValidationError(
            f"Symbol mismatch in response: expected '{expected_normalized}', received '{received_symbol}'."
        )

    raw_price = data["price"]
    try:
        price_val = float(raw_price)
    except (ValueError, TypeError) as exc:
        raise ValidationError(
            f"Non-numeric price received for '{expected_normalized}': {raw_price!r}."
        ) from exc

    if not math.isfinite(price_val):
        raise ValidationError(
            f"Non-finite price received for '{expected_normalized}': {raw_price!r}."
        )

    if price_val <= 0.0:
        raise ValidationError(
            f"Non-positive price received for '{expected_normalized}': {price_val}."
        )

    return TickerPrice(symbol=expected_normalized, price=price_val)


def parse_multiple_tickers_response(
    data: Any, expected_symbols: Sequence[str]
) -> dict[str, TickerPrice]:
    """Validate and parse multiple ticker price records from Binance.

    Args:
        data: Parsed JSON list returned by Binance /api/v3/ticker/price.
        expected_symbols: Sequence of symbols requested.

    Returns:
        Mapping of symbol to validated TickerPrice instances.

    Raises:
        ValidationError: If data is not a list or records fail validation.
    """
    if not isinstance(data, list):
        raise ValidationError(
            f"Malformed multiple-ticker response: expected JSON list, got {type(data).__name__}."
        )

    results: dict[str, TickerPrice] = {}
    expected_set = {validate_symbol(s) for s in expected_symbols}

    for item in data:
        if not isinstance(item, dict):
            raise ValidationError(
                f"Malformed item in multiple-ticker response: {item!r}."
            )
        raw_sym = item.get("symbol")
        if not raw_sym:
            continue
        norm_sym = str(raw_sym).strip().upper()
        if norm_sym in expected_set:
            results[norm_sym] = parse_ticker_response(item, norm_sym)

    missing = expected_set - set(results.keys())
    if missing:
        raise SymbolNotFoundError(
            f"One or more requested symbols were not found in response: {sorted(missing)}."
        )

    return results


# ==============================================================================
# Binance Client
# ==============================================================================

class BinanceMarketDataClient:
    """Public REST client for Binance Spot market data."""

    def __init__(
        self,
        config: AppConfig | None = None,
        session: requests.Session | None = None,
    ) -> None:
        """Initialize market data client.

        Args:
            config: Optional AppConfig instance. If None, loaded via load_config().
            session: Optional requests.Session for dependency injection / pooling.
        """
        self.config = config or load_config()
        self._session = session or requests.Session()
        self._cache: Any = None

    def clear_cache(self) -> None:
        """Clear cached market data entries, if cache is present."""
        if self._cache is not None:
            self._cache.clear()


    def get_ticker_price(self, symbol: str) -> TickerPrice:
        """Fetch current spot price for a single trading pair.

        Args:
            symbol: Trading pair ticker symbol (e.g. 'BTCUSDT').

        Returns:
            Validated TickerPrice with current market price.

        Raises:
            ValidationError: If symbol is invalid or response is malformed.
            SymbolNotFoundError: If symbol is not listed on Binance.
            RateLimitError: If exchange rate limits are hit (429/418).
            NetworkError: If connection fails or times out.
            MarketDataError: On unexpected HTTP or API failures.
        """
        valid_symbol = validate_symbol(symbol)
        url = f"{self.config.binance_public_base_url}{TICKER_PRICE_ENDPOINT}"

        try:
            response = self._session.get(
                url,
                params={"symbol": valid_symbol},
                timeout=self.config.binance_request_timeout_seconds,
            )
        except requests.exceptions.Timeout as exc:
            raise NetworkError(
                f"Request timed out while fetching price for '{valid_symbol}': {exc}"
            ) from exc
        except requests.exceptions.ConnectionError as exc:
            raise NetworkError(
                f"Connection error while fetching price for '{valid_symbol}': {exc}"
            ) from exc
        except requests.exceptions.RequestException as exc:
            raise NetworkError(
                f"Network error while fetching price for '{valid_symbol}': {exc}"
            ) from exc

        self._handle_http_status(response, valid_symbol)

        try:
            payload = response.json()
        except (ValueError, requests.exceptions.JSONDecodeError) as exc:
            raise ValidationError(
                f"Malformed JSON received for '{valid_symbol}': {response.text}"
            ) from exc

        return parse_ticker_response(payload, valid_symbol)

    def get_ticker_prices(self, symbols: Sequence[str]) -> dict[str, TickerPrice]:
        """Fetch current spot prices for multiple trading pairs.

        Args:
            symbols: Sequence of trading pair symbols (e.g. ['BTCUSDT', 'ETHUSDT']).

        Returns:
            Dictionary mapping symbol name to TickerPrice.
        """
        if not symbols:
            raise ValidationError("Symbols list cannot be empty.")

        normalized_symbols = [validate_symbol(s) for s in symbols]
        url = f"{self.config.binance_public_base_url}{TICKER_PRICE_ENDPOINT}"

        # Binance supports symbols=["BTCUSDT","ETHUSDT"]
        symbols_param = json.dumps(normalized_symbols, separators=(",", ":"))

        try:
            response = self._session.get(
                url,
                params={"symbols": symbols_param},
                timeout=self.config.binance_request_timeout_seconds,
            )
        except requests.exceptions.Timeout as exc:
            raise NetworkError(
                f"Request timed out while fetching prices for {normalized_symbols}: {exc}"
            ) from exc
        except requests.exceptions.ConnectionError as exc:
            raise NetworkError(
                f"Connection error while fetching prices for {normalized_symbols}: {exc}"
            ) from exc
        except requests.exceptions.RequestException as exc:
            raise NetworkError(
                f"Network error while fetching prices for {normalized_symbols}: {exc}"
            ) from exc

        self._handle_http_status(response, str(normalized_symbols))

        try:
            payload = response.json()
        except (ValueError, requests.exceptions.JSONDecodeError) as exc:
            raise ValidationError(
                f"Malformed JSON received for multiple symbols: {response.text}"
            ) from exc

        return parse_multiple_tickers_response(payload, normalized_symbols)

    def _handle_http_status(self, response: requests.Response, identifier: str) -> None:
        """Inspect HTTP response status code and raise appropriate domain exceptions."""
        status = response.status_code
        if status == 200:
            return

        if status in (429, 418):
            raise RateLimitError(
                f"Binance rate limit exceeded (HTTP {status}) for {identifier}: {response.text}"
            )

        if status == 400:
            try:
                err_data = response.json()
                if isinstance(err_data, dict) and err_data.get("code") == -1121:
                    raise SymbolNotFoundError(
                        f"Symbol {identifier} not found on Binance: {err_data.get('msg')}"
                    )
            except (ValueError, requests.exceptions.JSONDecodeError):
                pass
            raise MarketDataError(
                f"Binance rejected request (HTTP 400) for {identifier}: {response.text}"
            )

        if status == 404:
            raise SymbolNotFoundError(
                f"Endpoint or symbol not found (HTTP 404) for {identifier}: {response.text}"
            )

        raise MarketDataError(
            f"Binance HTTP {status} error for {identifier}: {response.text}"
        )


# ==============================================================================
# Public Convenience Function
# ==============================================================================

def fetch_ticker_price(symbol: str, config: AppConfig | None = None) -> TickerPrice:
    """Convenience function to fetch current price for a symbol using default or provided config."""
    client = BinanceMarketDataClient(config=config)
    return client.get_ticker_price(symbol)
