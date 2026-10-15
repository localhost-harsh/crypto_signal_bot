"""Full-Market Automatic Cryptocurrency Discovery Module.

Discovers, validates, filters, and ranks eligible cryptocurrency trading pairs
dynamically from Binance Spot public market metadata without hardcoded symbol lists.

Guarantees:
- Read-only public exchange endpoints (/api/v3/exchangeInfo and /api/v3/ticker/24hr).
- Zero private credentials, zero order placement, zero live trading endpoints.
- Exclusion of delisted, halted, leveraged-token, and illiquid markets.
- In-memory metadata caching with configurable TTL.
- Resumable circular batch partitioning for fair, rate-limit-safe scanning.
- Robust symbol disambiguation and resolution for on-demand queries.
"""

from __future__ import annotations

import logging
import math
import random
import re
import threading
import time
from dataclasses import dataclass, field
from typing import Any, Callable, Sequence
import requests

from src.config import AppConfig, load_config
from src.market_data import (
    BinanceMarketDataClient,
    MarketDataError,
    NetworkError,
    RateLimitError,
    ValidationError,
    validate_symbol,
)

logger = logging.getLogger(__name__)

# Standard Binance public endpoints for market metadata
EXCHANGE_INFO_ENDPOINT = "/api/v3/exchangeInfo"
TICKER_24HR_ENDPOINT = "/api/v3/ticker/24hr"

# Default leveraged token token suffixes / patterns
DEFAULT_LEVERAGED_PATTERN = re.compile(r"(UP|DOWN|BULL|BEAR|[2-5][LS])$")

# Standard major fiat and stablecoin base assets
DEFAULT_STABLECOIN_BASES: tuple[str, ...] = (
    "USDC",
    "FDUSD",
    "TUSD",
    "BUSD",
    "EUR",
    "DAI",
    "AEUR",
    "USDP",
    "PAX",
    "EURI",
    "USDS",
)


# ==============================================================================
# Configuration Data Structures
# ==============================================================================

@dataclass(frozen=True)
class MarketDiscoveryConfig:
    """Immutable configuration container for dynamic market discovery operations.

    Attributes:
        quote_asset: Base quote currency to discover (default: 'USDT').
        min_24h_quote_volume: Minimum 24-hour volume in quote asset required (default: 100,000.0).
        exclude_leveraged_tokens: Whether to filter out leveraged tokens like BTCUP, ETHDOWN (default: True).
        exclude_stablecoins: Whether to filter out stablecoin-to-stablecoin pairs like USDCUSDT (default: True).
        cache_ttl_seconds: Duration in seconds to reuse cached exchange metadata (default: 3600.0 / 1 hour).
        batch_size: Number of symbols per fair scanning rotation batch (default: 50).
        stablecoin_bases: Tuple of uppercase base asset names considered stablecoins/fiat.
    """

    quote_asset: str = "USDT"
    min_24h_quote_volume: float = 100_000.0
    exclude_leveraged_tokens: bool = True
    exclude_stablecoins: bool = True
    cache_ttl_seconds: float = 3600.0
    batch_size: int = 50
    stablecoin_bases: tuple[str, ...] = DEFAULT_STABLECOIN_BASES
    min_24h_volume: float | None = None
    refresh_interval_seconds: float | None = None
    exclude_leveraged: bool | None = None

    def __post_init__(self) -> None:
        """Validate discovery configuration bounds strictly."""
        if not isinstance(self.quote_asset, str) or not self.quote_asset.strip():
            raise ValidationError("quote_asset cannot be empty.")
        norm_quote = self.quote_asset.strip().upper()
        object.__setattr__(self, "quote_asset", norm_quote)

        # Handle aliases
        effective_min_vol = self.min_24h_volume if self.min_24h_volume is not None else self.min_24h_quote_volume
        effective_refresh = self.refresh_interval_seconds if self.refresh_interval_seconds is not None else self.cache_ttl_seconds
        effective_exclude_lev = self.exclude_leveraged if self.exclude_leveraged is not None else self.exclude_leveraged_tokens

        object.__setattr__(self, "min_24h_volume", float(effective_min_vol) if effective_min_vol is not None else None)
        object.__setattr__(self, "refresh_interval_seconds", float(effective_refresh) if effective_refresh is not None else None)
        object.__setattr__(self, "exclude_leveraged", bool(effective_exclude_lev) if effective_exclude_lev is not None else None)

        if (
            isinstance(effective_min_vol, bool)
            or not isinstance(effective_min_vol, (int, float))
            or not math.isfinite(effective_min_vol)
            or effective_min_vol < 0.0
        ):
            raise ValidationError(
                f"min_24h_volume must be non-negative, got {effective_min_vol!r}."
            )
        object.__setattr__(self, "min_24h_quote_volume", float(effective_min_vol))

        if (
            isinstance(effective_refresh, bool)
            or not isinstance(effective_refresh, (int, float))
            or not math.isfinite(effective_refresh)
            or effective_refresh <= 0.0
        ):
            raise ValidationError(
                f"refresh_interval_seconds must be positive, got {effective_refresh!r}."
            )
        object.__setattr__(self, "cache_ttl_seconds", float(effective_refresh))

        if (
            isinstance(self.batch_size, bool)
            or not isinstance(self.batch_size, int)
            or self.batch_size <= 0
        ):
            raise ValidationError(
                f"batch_size must be a positive integer, got {self.batch_size!r}."
            )


@dataclass(frozen=True)
class MarketMetadata:
    """Immutable metadata record for a single trading pair on the exchange."""

    symbol: str
    base_asset: str
    quote_asset: str
    status: str
    is_spot_trading_allowed: bool
    volume_24h_quote: float = 0.0
    last_price: float = 0.0
    is_eligible: bool = False
    exclusion_reason: str | None = None
    quote_volume_24h: float | None = None
    tick_size: float | None = None
    price_precision: int | None = None

    def __post_init__(self) -> None:
        """Synchronize volume_24h_quote and quote_volume_24h alias."""
        if self.quote_volume_24h is not None and self.volume_24h_quote == 0.0:
            object.__setattr__(self, "volume_24h_quote", float(self.quote_volume_24h))
        elif self.quote_volume_24h is None:
            object.__setattr__(self, "quote_volume_24h", float(self.volume_24h_quote))

    @property
    def is_trading(self) -> bool:
        """Return True if symbol trading status is active."""
        return self.status.strip().upper() == "TRADING"


@dataclass(frozen=True)
class MarketDiscoveryResult:
    """Immutable container summarizing a full-market discovery scan."""

    quote_asset: str
    discovered_count: int
    eligible_count: int
    excluded_counts: dict[str, int]
    eligible_symbols: tuple[str, ...]
    all_markets: dict[str, MarketMetadata]
    timestamp_ms: int
    duration_seconds: float

    @property
    def total_discovered(self) -> int:
        """Total discovered markets for configured quote asset."""
        return self.discovered_count

    @property
    def eligible_markets(self) -> tuple[MarketMetadata, ...]:
        """Sequence of eligible MarketMetadata records."""
        return tuple(m for m in self.all_markets.values() if m.is_eligible)

    @property
    def excluded_markets(self) -> tuple[tuple[MarketMetadata, str], ...]:
        """Sequence of (MarketMetadata, reason) tuples for excluded markets."""
        return tuple(
            (m, m.exclusion_reason or "excluded")
            for m in self.all_markets.values()
            if not m.is_eligible
        )

    @property
    def timestamp(self) -> int:
        """Timestamp of discovery scan in epoch ms."""
        return self.timestamp_ms

    @property
    def exclusion_reasons(self) -> dict[str, int]:
        """Dictionary of exclusion reasons and count of excluded markets."""
        return dict(self.excluded_counts)

    def get_market(self, symbol: str) -> MarketMetadata | None:
        """Retrieve market record for symbol, or None if undiscovered."""
        return self.all_markets.get(symbol.strip().upper())


# ==============================================================================
# Dynamic Market Discovery Service
# ==============================================================================

class MarketDiscoveryService:
    """Thread-safe service for discovering, caching, and batching eligible markets."""

    def __init__(
        self,
        config: MarketDiscoveryConfig | None = None,
        client: BinanceMarketDataClient | None = None,
        *,
        market_data_client: BinanceMarketDataClient | None = None,
        clock_fn: Callable[[], float] = time.time,
    ) -> None:
        """Initialize discovery service with optional custom config and client."""
        self._config = config or MarketDiscoveryConfig()
        self._client = client or market_data_client or BinanceMarketDataClient()
        self._clock_fn = clock_fn

        self._lock = threading.Lock()
        self._cached_result: MarketDiscoveryResult | None = None
        self._last_refresh_time: float = 0.0
        self._all_exchange_symbols: dict[str, MarketMetadata] = {}

        # Fair rotating batch state
        self._batch_cursor: int = 0

    @property
    def config(self) -> MarketDiscoveryConfig:
        """Discovery configuration container."""
        return self._config

    @property
    def client(self) -> BinanceMarketDataClient:
        """Underlying market data client."""
        return self._client

    def is_cache_valid(self) -> bool:
        """Return True if cached discovery metadata exists and is within TTL."""
        with self._lock:
            if self._cached_result is None:
                return False
            elapsed = self._clock_fn() - self._last_refresh_time
            return elapsed < self._config.cache_ttl_seconds

    def discover_markets(self, force_refresh: bool = False) -> MarketDiscoveryResult:
        """Fetch and evaluate public market metadata from exchange with caching.

        Args:
            force_refresh: If True, bypasses cache and fetches fresh exchange metadata.

        Returns:
            MarketDiscoveryResult container with eligible and excluded markets.

        Raises:
            MarketDataError: On transport/exchange failures.
        """
        with self._lock:
            if not force_refresh and self._cached_result is not None:
                elapsed = self._clock_fn() - self._last_refresh_time
                if elapsed < self._config.cache_ttl_seconds:
                    return self._cached_result

        start_time = self._clock_fn()
        target_quote = self._config.quote_asset

        # 1. Fetch exchangeInfo
        if hasattr(self._client, "get_exchange_info") and callable(getattr(self._client, "get_exchange_info")):
            info_data = self._client.get_exchange_info(permissions="SPOT")
        else:
            base_url = self._client.config.binance_public_base_url
            info_url = f"{base_url}{EXCHANGE_INFO_ENDPOINT}"
            info_resp = self._client._get_with_retry(
                url=info_url,
                params={"permissions": "SPOT"},
                identifier="exchangeInfo",
            )
            try:
                info_data = info_resp.json()
            except Exception as exc:
                raise ValidationError(f"Failed to parse exchangeInfo JSON: {exc}") from exc

        symbols_raw = info_data.get("symbols", [])
        if not isinstance(symbols_raw, list):
            raise ValidationError("Malformed exchangeInfo response: symbols must be a list.")

        # 2. Fetch 24hr ticker volumes
        if hasattr(self._client, "get_24h_ticker") and callable(getattr(self._client, "get_24h_ticker")):
            ticker_data = self._client.get_24h_ticker()
        else:
            base_url = self._client.config.binance_public_base_url
            ticker_url = f"{base_url}{TICKER_24HR_ENDPOINT}"
            ticker_resp = self._client._get_with_retry(
                url=ticker_url,
                params=None,
                identifier="ticker_24hr",
            )
            try:
                ticker_data = ticker_resp.json()
            except Exception as exc:
                raise ValidationError(f"Failed to parse ticker/24hr JSON: {exc}") from exc

        if not isinstance(ticker_data, list):
            raise ValidationError("Malformed ticker/24hr response: expected list.")

        # Map 24hr volume & last price by symbol
        volumes_map: dict[str, float] = {}
        prices_map: dict[str, float] = {}
        for t in ticker_data:
            if isinstance(t, dict):
                s_name = str(t.get("symbol", "")).strip().upper()
                if s_name:
                    try:
                        volumes_map[s_name] = float(t.get("quoteVolume", 0.0))
                    except (ValueError, TypeError):
                        volumes_map[s_name] = 0.0
                    try:
                        prices_map[s_name] = float(t.get("lastPrice", 0.0))
                    except (ValueError, TypeError):
                        prices_map[s_name] = 0.0

        # 3. Filter and categorize markets
        discovered_count = 0
        eligible_pairs: list[tuple[str, float]] = []
        excluded_counts: dict[str, int] = {
            "status_not_trading": 0,
            "spot_not_allowed": 0,
            "leveraged_token": 0,
            "stablecoin_pair": 0,
            "low_liquidity": 0,
        }
        all_markets: dict[str, MarketMetadata] = {}
        all_exchange_symbols: dict[str, MarketMetadata] = {}

        for sym_info in symbols_raw:
            if not isinstance(sym_info, dict):
                continue

            raw_sym = str(sym_info.get("symbol", "")).strip().upper()
            base_asset = str(sym_info.get("baseAsset", "")).strip().upper()
            quote_asset = str(sym_info.get("quoteAsset", "")).strip().upper()
            status = str(sym_info.get("status", "")).strip().upper()
            spot_allowed = bool(sym_info.get("isSpotTradingAllowed", True))

            vol_24h = volumes_map.get(raw_sym, 0.0)
            last_px = prices_map.get(raw_sym, 0.0)

            # Extract price filter / tick size and precision
            tick_size: float | None = None
            for flt in sym_info.get("filters", []):
                if isinstance(flt, dict) and flt.get("filterType") == "PRICE_FILTER":
                    try:
                        ts_val = float(flt.get("tickSize", 0.0))
                        if ts_val > 0.0:
                            tick_size = ts_val
                    except (ValueError, TypeError):
                        pass
                    break

            price_precision: int | None = None
            try:
                if "quotePrecision" in sym_info:
                    price_precision = int(sym_info["quotePrecision"])
                elif "quoteAssetPrecision" in sym_info:
                    price_precision = int(sym_info["quoteAssetPrecision"])
            except (ValueError, TypeError):
                pass

            # Record in general exchange symbols
            ex_meta = MarketMetadata(
                symbol=raw_sym,
                base_asset=base_asset,
                quote_asset=quote_asset,
                status=status,
                is_spot_trading_allowed=spot_allowed,
                volume_24h_quote=vol_24h,
                last_price=last_px,
                is_eligible=(status == "TRADING" and spot_allowed),
                tick_size=tick_size,
                price_precision=price_precision,
            )
            all_exchange_symbols[raw_sym] = ex_meta

            if quote_asset != target_quote:
                continue

            discovered_count += 1

            # Filtering checks
            is_eligible = True
            reason: str | None = None

            if status != "TRADING":
                is_eligible = False
                reason = "status_not_trading"
                excluded_counts["status_not_trading"] += 1
            elif not spot_allowed:
                is_eligible = False
                reason = "spot_not_allowed"
                excluded_counts["spot_not_allowed"] += 1
            elif self._config.exclude_leveraged_tokens and DEFAULT_LEVERAGED_PATTERN.search(base_asset):
                is_eligible = False
                reason = "leveraged_token"
                excluded_counts["leveraged_token"] += 1
            elif self._config.exclude_stablecoins and base_asset in self._config.stablecoin_bases:
                is_eligible = False
                reason = "stablecoin_pair"
                excluded_counts["stablecoin_pair"] += 1
            elif vol_24h < self._config.min_24h_quote_volume:
                is_eligible = False
                reason = "low_liquidity"
                excluded_counts["low_liquidity"] += 1

            meta = MarketMetadata(
                symbol=raw_sym,
                base_asset=base_asset,
                quote_asset=quote_asset,
                status=status,
                is_spot_trading_allowed=spot_allowed,
                volume_24h_quote=vol_24h,
                last_price=last_px,
                is_eligible=is_eligible,
                exclusion_reason=reason,
                tick_size=tick_size,
                price_precision=price_precision,
            )
            all_markets[raw_sym] = meta

            if is_eligible:
                eligible_pairs.append((raw_sym, vol_24h))

        # Rank eligible pairs by 24h volume descending (liquidity priority)
        eligible_pairs.sort(key=lambda x: x[1], reverse=True)
        ranked_symbols = tuple(p[0] for p in eligible_pairs)

        duration = self._clock_fn() - start_time
        now_ms = int(self._clock_fn() * 1000)

        result = MarketDiscoveryResult(
            quote_asset=target_quote,
            discovered_count=discovered_count,
            eligible_count=len(ranked_symbols),
            excluded_counts=excluded_counts,
            eligible_symbols=ranked_symbols,
            all_markets=all_markets,
            timestamp_ms=now_ms,
            duration_seconds=duration,
        )

        with self._lock:
            self._cached_result = result
            self._all_exchange_symbols = all_exchange_symbols
            self._last_refresh_time = self._clock_fn()
            # If batch cursor is out of bounds, reset to 0
            if self._batch_cursor >= len(ranked_symbols):
                self._batch_cursor = 0

        logger.info(
            "Market discovery refreshed in %.2fs: %d %s pairs discovered, %d eligible, %d excluded.",
            duration,
            discovered_count,
            target_quote,
            len(ranked_symbols),
            discovered_count - len(ranked_symbols),
        )
        return result

    def get_market_metadata(self, symbol: str) -> MarketMetadata | None:
        """Retrieve market record for symbol, or None if undiscovered."""
        res = self.discover_markets(force_refresh=False)
        clean = symbol.strip().upper()
        if clean in res.all_markets:
            return res.all_markets[clean]
        with self._lock:
            return self._all_exchange_symbols.get(clean)

    def get_summary(self) -> dict[str, Any]:
        """Return discovery summary dictionary."""
        res = self.discover_markets(force_refresh=False)
        return {
            "quote_asset": res.quote_asset,
            "total_markets": res.discovered_count,
            "eligible_markets": res.eligible_count,
            "excluded_markets": len(res.excluded_markets),
            "exclusion_reasons": res.exclusion_reasons,
            "duration_seconds": res.duration_seconds,
            "timestamp_ms": res.timestamp_ms,
        }

    def get_eligible_symbols(self, force_refresh: bool = False) -> tuple[str, ...]:
        """Return sequence of all currently eligible trading symbols."""
        res = self.discover_markets(force_refresh=force_refresh)
        return res.eligible_symbols

    def get_random_symbols(
        self,
        count: int = 1,
        force_refresh: bool = False,
        *,
        rng: Any | None = None,
    ) -> tuple[str, ...]:
        """Randomly select eligible symbols from the entire discovered market.

        Args:
            count: Number of unique symbols to select (default: 1).
            force_refresh: Whether to force bypass discovery cache.
            rng: Optional random.Random instance for deterministic testing.

        Returns:
            Tuple of randomly selected eligible symbol strings.

        Raises:
            ValidationError: If count is not a positive integer.
            MarketDataError: If discovery fails.
        """
        if isinstance(count, bool) or not isinstance(count, int) or count <= 0:
            raise ValidationError(f"selection count must be a positive integer, got {count!r}.")

        res = self.discover_markets(force_refresh=force_refresh)
        symbols = res.eligible_symbols
        if not symbols:
            return ()

        effective_count = min(count, len(symbols))
        chooser = rng if rng is not None else random
        selected = chooser.sample(symbols, effective_count)
        return tuple(selected)

    def get_next_batch(self, batch_size: int | None = None) -> tuple[str, ...]:
        """Get the next slice of eligible symbols in circular rotating order.

        Ensures every eligible coin is scanned sequentially across cycles without starvation.

        Args:
            batch_size: Optional batch size override; defaults to config.batch_size.

        Returns:
            Tuple of symbols for the current scanning batch.
        """
        res = self.discover_markets(force_refresh=False)
        symbols = res.eligible_symbols
        if not symbols:
            return ()

        effective_batch = batch_size or self._config.batch_size
        total = len(symbols)

        with self._lock:
            if effective_batch >= total:
                self._batch_cursor = 0
                return tuple(symbols[:total])

            batch_indices = [(self._batch_cursor + i) % total for i in range(effective_batch)]
            batch = tuple(symbols[i] for i in batch_indices)
            self._batch_cursor = (self._batch_cursor + effective_batch) % total
            return batch

    def reset_batch_cursor(self) -> None:
        """Reset fair batch rotation cursor back to 0."""
        with self._lock:
            self._batch_cursor = 0

    @property
    def batch_cursor(self) -> int:
        """Current 0-indexed position in the eligible symbols list."""
        with self._lock:
            return self._batch_cursor

    def resolve_symbol(
        self, user_input: str
    ) -> tuple[str | None, tuple[str, ...]]:
        """Resolve a user-provided coin or ticker input to an exchange symbol.

        Handles:
        - Exact pairs: 'BTCUSDT' -> 'BTCUSDT'
        - Base asset names: 'BTC' -> 'BTCUSDT' (if quote_asset is USDT)
        - Non-USDT exact pairs: 'SOLBTC' -> 'SOLBTC'
        - Ambiguous coin disambiguation: ('SOL' -> 'SOLUSDT', etc.)
        - Delisted / inactive reporting.

        Args:
            user_input: User-supplied ticker or coin string (e.g. 'BTC', 'pepe', 'ETHUSDT').

        Returns:
            Tuple of (resolved_symbol, candidate_matches).
        """
        if not isinstance(user_input, str) or not user_input.strip():
            return (None, ())

        clean = user_input.strip().upper()
        res = self.discover_markets(force_refresh=False)
        quote = self._config.quote_asset

        # 1. Direct match in discovered target-quote markets
        if clean in res.all_markets:
            return (clean, (clean,))

        # 2. Check if clean is a base asset for target-quote (e.g. 'BTC' -> 'BTCUSDT')
        synthetic_pair = f"{clean}{quote}"
        if synthetic_pair in res.all_markets:
            return (synthetic_pair, (synthetic_pair,))

        # 3. Direct match across all exchange symbols (e.g. 'SOLBTC' when quote is USDT)
        with self._lock:
            all_syms = self._all_exchange_symbols

        if clean in all_syms:
            return (clean, (clean,))

        # 4. Search by baseAsset across all symbols
        matches: list[str] = []
        for m in res.all_markets.values():
            if m.base_asset == clean:
                matches.append(m.symbol)

        if not matches:
            for m in all_syms.values():
                if m.base_asset == clean:
                    matches.append(m.symbol)

        if matches:
            if len(matches) == 1:
                return (matches[0], tuple(matches))
            else:
                target_matches = [s for s in matches if s.endswith(quote)]
                if len(target_matches) == 1:
                    return (target_matches[0], tuple(sorted(matches)))
                return (None, tuple(sorted(matches)))

        return (None, ())
