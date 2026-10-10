"""In-Memory Market Data Caching Module.

Provides lightweight, memory-bounded, and TTL-expiring caching
for validated cryptocurrency market data and candlesticks.
"""

from __future__ import annotations

import time
from collections import OrderedDict
from dataclasses import dataclass
from typing import Any, Callable, Generic, Sequence, TypeVar

from src.candlestick import Candle
from src.market_data import ValidationError, validate_symbol

T = TypeVar("T")


# ==============================================================================
# Cache Key & Entry Data Structures
# ==============================================================================

@dataclass(frozen=True)
class MarketDataCacheKey:
    """Immutable cache key capturing all request parameters."""

    symbol: str
    timeframe: str
    limit: int
    closed_only: bool = False
    start_time: int | None = None
    end_time: int | None = None

    def __post_init__(self) -> None:
        """Validate key components."""
        # Ensure symbol is uppercase normalized
        object.__setattr__(self, "symbol", self.symbol.strip().upper())
        object.__setattr__(self, "timeframe", self.timeframe.strip())


@dataclass(frozen=True)
class CacheEntry(Generic[T]):
    """Internal cache entry wrapper storing data and timestamp."""

    value: T
    created_at: float
    expires_at: float

    def is_expired(self, current_time: float) -> bool:
        """Return True if entry has surpassed its expiration timestamp."""
        return current_time >= self.expires_at


# ==============================================================================
# In-Memory Cache
# ==============================================================================

class MarketDataCache:
    """Bounded, LRU-evicting in-memory cache with per-item TTL expiration.

    Guarantees:
    - Never modifies or leaks references: stores immutable tuples and returns new lists.
    - Bounded size: uses Least Recently Used (LRU) eviction when capacity is reached.
    - Deterministic time: supports injectable clock for rock-solid testability.
    """

    def __init__(
        self,
        ttl_seconds: float = 60.0,
        max_entries: int = 100,
        clock: Callable[[], float] | None = None,
    ) -> None:
        """Initialize market data cache.

        Args:
            ttl_seconds: Time-to-live for cached items in seconds.
            max_entries: Maximum number of entries allowed before LRU eviction.
            clock: Injectable time function returning epoch seconds (defaults to time.time).
        """
        if ttl_seconds <= 0:
            raise ValidationError(
                f"Cache TTL must be greater than zero, got {ttl_seconds}."
            )
        if max_entries <= 0:
            raise ValidationError(
                f"Cache max_entries must be greater than zero, got {max_entries}."
            )

        self._ttl_seconds = float(ttl_seconds)
        self._max_entries = int(max_entries)
        self._clock = clock or time.time

        # OrderedDict preserves insertion/access order for O(1) LRU eviction
        self._store: OrderedDict[MarketDataCacheKey, CacheEntry[tuple[Candle, ...]]] = OrderedDict()

        # Telemetry counters
        self._hits: int = 0
        self._misses: int = 0
        self._evictions: int = 0

    @property
    def ttl_seconds(self) -> float:
        """Configured TTL in seconds."""
        return self._ttl_seconds

    @property
    def max_entries(self) -> int:
        """Configured maximum capacity limit."""
        return self._max_entries

    @property
    def hits(self) -> int:
        """Total cache hit count."""
        return self._hits

    @property
    def misses(self) -> int:
        """Total cache miss count."""
        return self._misses

    @property
    def evictions(self) -> int:
        """Total LRU eviction count."""
        return self._evictions

    def __len__(self) -> int:
        """Return number of items currently stored."""
        return len(self._store)

    @staticmethod
    def build_key(
        symbol: str,
        timeframe: str,
        limit: int,
        closed_only: bool = False,
        start_time: int | None = None,
        end_time: int | None = None,
    ) -> MarketDataCacheKey:
        """Build a validated, normalized cache key for candle requests."""
        norm_sym = validate_symbol(symbol)
        norm_tf = timeframe.strip()
        return MarketDataCacheKey(
            symbol=norm_sym,
            timeframe=norm_tf,
            limit=limit,
            closed_only=closed_only,
            start_time=start_time,
            end_time=end_time,
        )

    def get(self, key: MarketDataCacheKey) -> list[Candle] | None:
        """Retrieve cached candles for key if present and not expired.

        Returns a fresh list to protect internal cache state from caller mutations.
        Returns None on cache miss or TTL expiration.
        """
        now = self._clock()

        if key not in self._store:
            self._misses += 1
            return None

        entry = self._store[key]

        if entry.is_expired(now):
            # Expired: remove and count as miss
            del self._store[key]
            self._misses += 1
            return None

        # Cache hit: record hit and mark as most recently used
        self._hits += 1
        self._store.move_to_end(key)

        # Defensive copy: return a new list so caller cannot mutate stored tuple
        return list(entry.value)

    def set(
        self,
        key: MarketDataCacheKey,
        candles: Sequence[Candle],
        ttl_seconds: float | None = None,
    ) -> None:
        """Store candles under key with specified or default TTL.

        Stores an immutable tuple of candles to prevent external mutation.
        Evicts oldest entry if capacity is exceeded.
        """
        now = self._clock()
        ttl = float(ttl_seconds if ttl_seconds is not None else self._ttl_seconds)
        if ttl <= 0:
            raise ValidationError(f"Item TTL must be greater than zero, got {ttl}.")

        # Store as immutable tuple (defensive storage)
        immutable_candles: tuple[Candle, ...] = tuple(candles)

        entry = CacheEntry(
            value=immutable_candles,
            created_at=now,
            expires_at=now + ttl,
        )

        if key in self._store:
            self._store.move_to_end(key)
        else:
            # Check capacity before inserting new key
            if len(self._store) >= self._max_entries:
                # Evict least recently used (first item in OrderedDict)
                self._store.popitem(last=False)
                self._evictions += 1

        self._store[key] = entry

    def remove(self, key: MarketDataCacheKey) -> bool:
        """Explicitly remove an entry from cache. Returns True if removed."""
        if key in self._store:
            del self._store[key]
            return True
        return False

    def clear(self) -> None:
        """Clear all entries and reset store."""
        self._store.clear()

    def purge_expired(self) -> int:
        """Purge all expired entries from cache. Returns count of purged items."""
        now = self._clock()
        expired_keys = [
            k for k, entry in self._store.items() if entry.is_expired(now)
        ]
        for k in expired_keys:
            del self._store[k]
        return len(expired_keys)
