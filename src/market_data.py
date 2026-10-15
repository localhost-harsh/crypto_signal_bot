"""Binance Public Market Data Ingestion Module.

Retrieves cryptocurrency spot prices via Binance's official public REST API
with strict validation, robust error handling, and paper-trading guardrails.
"""

from __future__ import annotations

import email.utils
import json
import logging
import math
import os
import re
import time
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Callable, Sequence
import requests

from src.config import AppConfig, load_config

logger = logging.getLogger(__name__)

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
# Retry Configuration & Policy
# ==============================================================================

@dataclass(frozen=True)
class MarketDataRetryConfig:
    """Immutable configuration container for Binance market data request retry policy.

    Attributes:
        max_attempts: Total maximum request attempts (initial attempt + retries). Must be int >= 1.
        base_delay_seconds: Base delay in seconds for exponential backoff. Must be finite float >= 0.0.
        max_delay_seconds: Maximum backoff delay cap. Must be finite float >= base_delay_seconds.
        max_retry_after_seconds: Maximum permitted wait for HTTP 429/418 Retry-After header. Must be finite float >= 0.0.
        max_cumulative_delay_seconds: Maximum permitted cumulative wait across all retries. Must be finite float >= 0.0.
    """

    max_attempts: int = 3
    base_delay_seconds: float = 0.1
    max_delay_seconds: float = 1.0
    max_retry_after_seconds: float = 30.0
    max_cumulative_delay_seconds: float = 5.0

    def __post_init__(self) -> None:
        """Validate retry configuration bounds strictly."""
        # 1. max_attempts: positive int, reject bool
        if isinstance(self.max_attempts, bool) or not isinstance(self.max_attempts, int):
            raise ValidationError(
                f"max_attempts must be a positive integer, got {type(self.max_attempts).__name__} ({self.max_attempts!r})."
            )
        if self.max_attempts <= 0:
            raise ValidationError(
                f"max_attempts must be strictly positive (at least 1), got {self.max_attempts}."
            )

        # 2. base_delay_seconds: finite non-negative float, reject bool
        if (
            isinstance(self.base_delay_seconds, bool)
            or not isinstance(self.base_delay_seconds, (int, float))
            or not math.isfinite(self.base_delay_seconds)
        ):
            raise ValidationError(
                f"base_delay_seconds must be a finite numeric value, got {self.base_delay_seconds!r}."
            )
        if self.base_delay_seconds < 0.0:
            raise ValidationError(
                f"base_delay_seconds cannot be negative, got {self.base_delay_seconds}."
            )
        object.__setattr__(self, "base_delay_seconds", float(self.base_delay_seconds))

        # 3. max_delay_seconds: finite non-negative float, >= base_delay_seconds, reject bool
        if (
            isinstance(self.max_delay_seconds, bool)
            or not isinstance(self.max_delay_seconds, (int, float))
            or not math.isfinite(self.max_delay_seconds)
        ):
            raise ValidationError(
                f"max_delay_seconds must be a finite numeric value, got {self.max_delay_seconds!r}."
            )
        if self.max_delay_seconds < self.base_delay_seconds:
            raise ValidationError(
                f"max_delay_seconds ({self.max_delay_seconds}) cannot be less than base_delay_seconds ({self.base_delay_seconds})."
            )
        object.__setattr__(self, "max_delay_seconds", float(self.max_delay_seconds))

        # 4. max_retry_after_seconds: finite non-negative float, reject bool
        if (
            isinstance(self.max_retry_after_seconds, bool)
            or not isinstance(self.max_retry_after_seconds, (int, float))
            or not math.isfinite(self.max_retry_after_seconds)
        ):
            raise ValidationError(
                f"max_retry_after_seconds must be a finite numeric value, got {self.max_retry_after_seconds!r}."
            )
        if self.max_retry_after_seconds < 0.0:
            raise ValidationError(
                f"max_retry_after_seconds cannot be negative, got {self.max_retry_after_seconds}."
            )
        object.__setattr__(self, "max_retry_after_seconds", float(self.max_retry_after_seconds))

        # 5. max_cumulative_delay_seconds: finite non-negative float, reject bool
        if (
            isinstance(self.max_cumulative_delay_seconds, bool)
            or not isinstance(self.max_cumulative_delay_seconds, (int, float))
            or not math.isfinite(self.max_cumulative_delay_seconds)
        ):
            raise ValidationError(
                f"max_cumulative_delay_seconds must be a finite numeric value, got {self.max_cumulative_delay_seconds!r}."
            )
        if self.max_cumulative_delay_seconds < 0.0:
            raise ValidationError(
                f"max_cumulative_delay_seconds cannot be negative, got {self.max_cumulative_delay_seconds}."
            )
        object.__setattr__(self, "max_cumulative_delay_seconds", float(self.max_cumulative_delay_seconds))

    def to_dict(self) -> dict[str, Any]:
        """Convert retry configuration to dictionary."""
        return {
            "max_attempts": self.max_attempts,
            "base_delay_seconds": self.base_delay_seconds,
            "max_delay_seconds": self.max_delay_seconds,
            "max_retry_after_seconds": self.max_retry_after_seconds,
            "max_cumulative_delay_seconds": self.max_cumulative_delay_seconds,
        }


class MarketDataRetryPolicy:
    """Bounded exponential backoff and rate-limit aware retry policy for public Binance requests."""

    RETRYABLE_STATUS_CODES: frozenset[int] = frozenset({418, 429, 500, 502, 503, 504})
    PERMANENT_STATUS_CODES: frozenset[int] = frozenset({400, 404})

    def __init__(
        self,
        config: MarketDataRetryConfig | None = None,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        if config is not None and not isinstance(config, MarketDataRetryConfig):
            raise ValidationError(
                f"config must be an instance of MarketDataRetryConfig, got {type(config).__name__}."
            )
        self._config = config if config is not None else MarketDataRetryConfig()
        if not callable(sleep_fn):
            raise ValidationError("sleep_fn must be a callable.")
        self._sleep_fn = sleep_fn

    @property
    def config(self) -> MarketDataRetryConfig:
        """Active retry configuration."""
        return self._config

    @property
    def sleep_fn(self) -> Callable[[float], None]:
        """Injected sleeper callable."""
        return self._sleep_fn

    def parse_retry_after(self, response: requests.Response) -> float | None:
        """Parse Retry-After header from response if present.

        Supports integer/float seconds as well as RFC 2822 / 850 HTTP-date formats.

        Args:
            response: HTTP response object.

        Returns:
            Float seconds to wait, or None if missing or unparseable.
        """
        headers = getattr(response, "headers", None)
        if headers is None or not hasattr(headers, "get"):
            return None
        raw = headers.get("Retry-After")
        if not raw or not isinstance(raw, str) or not raw.strip():
            return None
        raw_clean = raw.strip()

        # Try parsing as direct numeric seconds
        try:
            val = float(raw_clean)
            if math.isfinite(val) and val >= 0.0:
                return val
            return None
        except ValueError:
            pass

        # Try parsing as HTTP-date
        try:
            parsed_date = email.utils.parsedate_to_datetime(raw_clean)
            now_utc = datetime.now(timezone.utc)
            delta = (parsed_date - now_utc).total_seconds()
            return max(0.0, float(delta)) if math.isfinite(delta) else None
        except Exception:
            return None

    def calculate_delay(
        self,
        retry_index: int,
        response: requests.Response | None = None,
    ) -> float:
        """Calculate backoff delay in seconds for a retry attempt.

        Args:
            retry_index: 0-indexed count of prior failures (0 after 1st failure).
            response: Optional HTTP response that caused the retry.

        Returns:
            Non-negative float delay in seconds clamped to max_delay_seconds.
        """
        idx = max(0, int(retry_index)) if not isinstance(retry_index, bool) else 0

        if response is not None and response.status_code in (429, 418):
            retry_after = self.parse_retry_after(response)
            if (
                retry_after is not None
                and not isinstance(retry_after, bool)
                and isinstance(retry_after, (int, float))
                and math.isfinite(retry_after)
                and 0.0 <= retry_after <= self._config.max_retry_after_seconds
            ):
                return float(retry_after)

        clamped_idx = min(idx, 30)
        delay = self._config.base_delay_seconds * (2.0 ** clamped_idx)
        return min(delay, self._config.max_delay_seconds)

    def execute(
        self,
        operation: Callable[[], requests.Response],
        *,
        identifier: str = "request",
    ) -> requests.Response:
        """Execute a read-only public market data request with bounded retries.

        Args:
            operation: Delivery callable taking zero arguments and returning a requests.Response.
            identifier: Optional context string (e.g., symbol or endpoint) for diagnostic logging.

        Returns:
            Successful requests.Response (HTTP 200).

        Raises:
            NetworkError: When connection drops or timeouts exhaust retries.
            RateLimitError: When rate limits exhaust retries or Retry-After exceeds bounds.
            SymbolNotFoundError: On HTTP 404 or Binance code -1121 (fails fast).
            MarketDataError: On server errors once retries exhaust, or HTTP 400.
        """
        attempt = 1
        max_attempts = self._config.max_attempts
        cumulative_delay = 0.0

        while True:
            response: requests.Response | None = None
            try:
                response = operation()
            except requests.exceptions.Timeout as exc:
                if attempt >= max_attempts:
                    logger.warning(
                        "Market data request timeout exhausted (%d/%d) for %s.",
                        attempt, max_attempts, identifier,
                    )
                    raise NetworkError(
                        f"Request timed out while fetching market data for '{identifier}' after {attempt} attempts: {exc}"
                    ) from exc
                delay = self.calculate_delay(attempt - 1)
                delay, cumulative_delay = self._apply_cumulative_cap(delay, cumulative_delay, identifier, exc)
                logger.info(
                    "Request timeout on attempt %d/%d for %s. Retrying in %.2fs: %s",
                    attempt, max_attempts, identifier, delay, exc,
                )
                self._sleep_fn(delay)
                attempt += 1
                continue
            except requests.exceptions.ConnectionError as exc:
                if attempt >= max_attempts:
                    logger.warning(
                        "Market data connection error exhausted (%d/%d) for %s.",
                        attempt, max_attempts, identifier,
                    )
                    raise NetworkError(
                        f"Connection error while fetching market data for '{identifier}' after {attempt} attempts: {exc}"
                    ) from exc
                delay = self.calculate_delay(attempt - 1)
                delay, cumulative_delay = self._apply_cumulative_cap(delay, cumulative_delay, identifier, exc)
                logger.info(
                    "Connection error on attempt %d/%d for %s. Retrying in %.2fs: %s",
                    attempt, max_attempts, identifier, delay, exc,
                )
                self._sleep_fn(delay)
                attempt += 1
                continue
            except requests.exceptions.RequestException as exc:
                if attempt >= max_attempts:
                    logger.warning(
                        "Market data network error exhausted (%d/%d) for %s.",
                        attempt, max_attempts, identifier,
                    )
                    raise NetworkError(
                        f"Network error while fetching market data for '{identifier}' after {attempt} attempts: {exc}"
                    ) from exc
                delay = self.calculate_delay(attempt - 1)
                delay, cumulative_delay = self._apply_cumulative_cap(delay, cumulative_delay, identifier, exc)
                logger.info(
                    "Network error on attempt %d/%d for %s. Retrying in %.2fs: %s",
                    attempt, max_attempts, identifier, delay, exc,
                )
                self._sleep_fn(delay)
                attempt += 1
                continue

            status = response.status_code

            # 1. Success: return response
            if status == 200:
                return response

            # 2. Rate limit (429 or 418)
            if status in (429, 418):
                retry_after = self.parse_retry_after(response)
                if (
                    retry_after is not None
                    and retry_after > self._config.max_retry_after_seconds
                ):
                    logger.warning(
                        "Binance rate limit Retry-After (%.1fs) exceeds maximum permitted wait (%.1fs) for %s; refusing retry.",
                        retry_after, self._config.max_retry_after_seconds, identifier,
                    )
                    raise RateLimitError(
                        f"Binance rate limit Retry-After ({retry_after:.1f}s) exceeds maximum permitted wait ({self._config.max_retry_after_seconds:.1f}s) for {identifier}."
                    )

                if attempt >= max_attempts:
                    logger.warning(
                        "Binance rate limit attempts exhausted (%d/%d) for %s.",
                        attempt, max_attempts, identifier,
                    )
                    raise RateLimitError(
                        f"Binance rate limit exceeded (HTTP {status}) for {identifier} after {attempt} attempts: {response.text[:200]}"
                    )

                delay = self.calculate_delay(attempt - 1, response)
                delay, cumulative_delay = self._apply_cumulative_cap(delay, cumulative_delay, identifier, status)
                logger.info(
                    "Transient rate limit (HTTP %d) on attempt %d/%d for %s. Retrying in %.2fs",
                    status, attempt, max_attempts, identifier, delay,
                )
                self._sleep_fn(delay)
                attempt += 1
                continue

            # 3. Transient server error (500, 502, 503, 504)
            if status in (500, 502, 503, 504):
                if attempt >= max_attempts:
                    logger.warning(
                        "Binance server error attempts exhausted (%d/%d) for %s.",
                        attempt, max_attempts, identifier,
                    )
                    raise MarketDataError(
                        f"Binance HTTP {status} error for {identifier} after {attempt} attempts: {response.text[:200]}"
                    )

                delay = self.calculate_delay(attempt - 1, response)
                delay, cumulative_delay = self._apply_cumulative_cap(delay, cumulative_delay, identifier, status)
                logger.info(
                    "Transient server error (HTTP %d) on attempt %d/%d for %s. Retrying in %.2fs",
                    status, attempt, max_attempts, identifier, delay,
                )
                self._sleep_fn(delay)
                attempt += 1
                continue

            # 4. Permanent errors (400, 404, etc.) - fail fast without retry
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
                    f"Binance rejected request (HTTP 400) for {identifier}: {response.text[:200]}"
                )

            if status == 404:
                raise SymbolNotFoundError(
                    f"Endpoint or symbol not found (HTTP 404) for {identifier}: {response.text[:200]}"
                )

            raise MarketDataError(
                f"Binance HTTP {status} error for {identifier}: {response.text[:200]}"
            )

    def _apply_cumulative_cap(
        self,
        delay: float,
        current_cumulative: float,
        identifier: str,
        reason: Any,
    ) -> tuple[float, float]:
        """Ensure delay does not breach max_cumulative_delay_seconds."""
        if current_cumulative + delay > self._config.max_cumulative_delay_seconds:
            remaining = max(0.0, self._config.max_cumulative_delay_seconds - current_cumulative)
            if remaining <= 0.0:
                logger.warning(
                    "Cumulative retry delay budget (%.1fs) exhausted for %s (reason: %s); aborting retries.",
                    self._config.max_cumulative_delay_seconds, identifier, reason,
                )
                if isinstance(reason, int) and reason in (429, 418):
                    raise RateLimitError(
                        f"Cumulative retry delay budget ({self._config.max_cumulative_delay_seconds:.1f}s) exhausted for {identifier}."
                    )
                elif isinstance(reason, Exception):
                    raise NetworkError(
                        f"Cumulative retry delay budget ({self._config.max_cumulative_delay_seconds:.1f}s) exhausted for {identifier}: {reason}"
                    ) from reason
                else:
                    raise MarketDataError(
                        f"Cumulative retry delay budget ({self._config.max_cumulative_delay_seconds:.1f}s) exhausted for {identifier}."
                    )
            delay = remaining
        return delay, current_cumulative + delay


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
        retry_policy: MarketDataRetryPolicy | None = None,
    ) -> None:
        """Initialize market data client.

        Args:
            config: Optional AppConfig instance. If None, loaded via load_config().
            session: Optional requests.Session for dependency injection / pooling.
            retry_policy: Optional MarketDataRetryPolicy for bounded transient error retries.
        """
        self.config = config or load_config()
        self._injected_session = session is not None
        self._session = session or requests.Session()
        self._retry_policy = retry_policy or MarketDataRetryPolicy()
        self._cache: Any = None

    def close(self) -> None:
        """Close the underlying HTTP session if owned internally."""
        if not getattr(self, "_injected_session", False) and getattr(self, "_session", None) is not None:
            self._session.close()

    def __enter__(self) -> BinanceMarketDataClient:
        """Enter context manager."""
        return self

    def __exit__(self, *args: Any) -> None:
        """Exit context manager, closing internal session."""
        self.close()

    @property
    def retry_policy(self) -> MarketDataRetryPolicy:
        """Active retry policy for market data requests."""
        return self._retry_policy

    def clear_cache(self) -> None:
        """Clear cached market data entries, if cache is present."""
        if self._cache is not None:
            self._cache.clear()

    def _get_with_retry(
        self,
        url: str,
        params: dict[str, Any] | None,
        identifier: str,
    ) -> requests.Response:
        """Execute a read-only GET request with bounded retries and exponential backoff."""
        return self._retry_policy.execute(
            lambda: self._session.get(
                url,
                params=params,
                timeout=self.config.binance_request_timeout_seconds,
            ),
            identifier=identifier,
        )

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

        response = self._get_with_retry(
            url=url,
            params={"symbol": valid_symbol},
            identifier=valid_symbol,
        )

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

        response = self._get_with_retry(
            url=url,
            params={"symbols": symbols_param},
            identifier=str(normalized_symbols),
        )

        try:
            payload = response.json()
        except (ValueError, requests.exceptions.JSONDecodeError) as exc:
            raise ValidationError(
                f"Malformed JSON received for multiple symbols: {response.text}"
            ) from exc

        return parse_multiple_tickers_response(payload, normalized_symbols)

    def get_exchange_info(self, permissions: str = "SPOT") -> dict[str, Any]:
        """Fetch exchange trading rules and symbol information from Binance public API."""
        url = f"{self.config.binance_public_base_url}/api/v3/exchangeInfo"
        params = {"permissions": permissions} if permissions else None
        response = self._get_with_retry(
            url=url,
            params=params,
            identifier="exchangeInfo",
        )
        try:
            return response.json()
        except (ValueError, requests.exceptions.JSONDecodeError) as exc:
            raise ValidationError(
                f"Malformed JSON received for exchangeInfo: {response.text[:200]}"
            ) from exc

    def get_24h_ticker(self, symbol: str | None = None) -> list[dict[str, Any]] | dict[str, Any]:
        """Fetch 24-hour rolling window price change statistics from Binance public API."""
        url = f"{self.config.binance_public_base_url}/api/v3/ticker/24hr"
        params = {"symbol": validate_symbol(symbol)} if symbol else None
        response = self._get_with_retry(
            url=url,
            params=params,
            identifier=f"ticker_24hr_{symbol}" if symbol else "ticker_24hr",
        )
        try:
            return response.json()
        except (ValueError, requests.exceptions.JSONDecodeError) as exc:
            raise ValidationError(
                f"Malformed JSON received for ticker/24hr: {response.text[:200]}"
            ) from exc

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

def fetch_ticker_price(
    symbol: str,
    config: AppConfig | None = None,
    retry_policy: MarketDataRetryPolicy | None = None,
) -> TickerPrice:
    """Convenience function to fetch current price for a symbol using default or provided config."""
    client = BinanceMarketDataClient(config=config, retry_policy=retry_policy)
    return client.get_ticker_price(symbol)
