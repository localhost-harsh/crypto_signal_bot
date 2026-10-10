"""Unit tests for market data in-memory cache module."""

from unittest.mock import MagicMock, patch
import pytest
import requests

from src.cache import CacheEntry, MarketDataCache, MarketDataCacheKey
from src.candlestick import Candle, CandlestickClient
from src.market_data import (
    NetworkError,
    RateLimitError,
    ValidationError,
)


def _create_dummy_candle(
    symbol: str = "BTCUSDT",
    timeframe: str = "1h",
    open_time: int = 1700000000000,
    close_time: int = 1700003599999,
    price: float = 65000.0,
    is_closed: bool = True,
) -> Candle:
    """Helper to instantiate test Candle objects."""
    return Candle(
        symbol=symbol,
        timeframe=timeframe,
        open_time=open_time,
        open_price=price,
        high_price=price + 100.0,
        low_price=price - 100.0,
        close_price=price + 50.0,
        volume=10.0,
        close_time=close_time,
        is_closed=is_closed,
    )


# ==============================================================================
# Cache Key Tests
# ==============================================================================

def test_cache_key_normalization_and_equality():
    """Cache keys normalize symbol casing and compare by value."""
    k1 = MarketDataCacheKey(symbol="btcusdt", timeframe=" 1h ", limit=50)
    k2 = MarketDataCacheKey(symbol="BTCUSDT", timeframe="1h", limit=50)

    assert k1.symbol == "BTCUSDT"
    assert k1.timeframe == "1h"
    assert k1 == k2
    assert hash(k1) == hash(k2)


def test_cache_key_separation_by_parameters():
    """Different parameters produce distinct cache keys."""
    base_key = MarketDataCache.build_key("BTCUSDT", "1h", 100)
    diff_sym = MarketDataCache.build_key("ETHUSDT", "1h", 100)
    diff_tf = MarketDataCache.build_key("BTCUSDT", "15m", 100)
    diff_limit = MarketDataCache.build_key("BTCUSDT", "1h", 50)
    diff_closed = MarketDataCache.build_key("BTCUSDT", "1h", 100, closed_only=True)
    diff_start = MarketDataCache.build_key("BTCUSDT", "1h", 100, start_time=1000)

    keys = {base_key, diff_sym, diff_tf, diff_limit, diff_closed, diff_start}
    assert len(keys) == 6


# ==============================================================================
# Basic Cache Operations & Controlled Clock Tests
# ==============================================================================

def test_cache_hit_and_miss_with_clock_injection():
    """Tests basic get/set, cache hit/miss counting, and deterministic TTL expiration."""
    current_time = 1000.0

    def fake_clock() -> float:
        return current_time

    cache = MarketDataCache(ttl_seconds=60.0, max_entries=10, clock=fake_clock)
    key = MarketDataCache.build_key("BTCUSDT", "1h", 10)
    candles = [_create_dummy_candle()]

    # 1. Initial lookup -> miss
    assert cache.get(key) is None
    assert cache.misses == 1
    assert cache.hits == 0

    # 2. Store item -> lookup before TTL -> hit
    cache.set(key, candles)
    assert len(cache) == 1

    current_time = 1030.0  # 30 seconds elapsed (within 60s TTL)
    hit_result = cache.get(key)
    assert hit_result is not None
    assert len(hit_result) == 1
    assert hit_result[0].symbol == "BTCUSDT"
    assert cache.hits == 1
    assert cache.misses == 1

    # 3. Advance past TTL -> miss and expired entry removed
    current_time = 1061.0  # 61 seconds elapsed (past 60s TTL)
    expired_result = cache.get(key)
    assert expired_result is None
    assert cache.misses == 2
    assert len(cache) == 0


def test_cache_purge_expired():
    """purge_expired removes all expired entries based on clock."""
    current_time = 100.0
    cache = MarketDataCache(ttl_seconds=10.0, clock=lambda: current_time)

    k1 = MarketDataCache.build_key("BTCUSDT", "1h", 10)
    k2 = MarketDataCache.build_key("ETHUSDT", "1h", 10)

    cache.set(k1, [_create_dummy_candle(symbol="BTCUSDT")], ttl_seconds=5.0)
    cache.set(k2, [_create_dummy_candle(symbol="ETHUSDT")], ttl_seconds=20.0)

    assert len(cache) == 2

    # Advance time by 8s: k1 expired, k2 still valid
    current_time = 108.0
    purged = cache.purge_expired()
    assert purged == 1
    assert len(cache) == 1
    assert cache.get(k2) is not None


def test_cache_clear_and_remove():
    """clear() empties cache, remove() deletes specific key."""
    cache = MarketDataCache(ttl_seconds=60.0)
    k1 = MarketDataCache.build_key("BTCUSDT", "1h", 10)
    k2 = MarketDataCache.build_key("ETHUSDT", "1h", 10)

    cache.set(k1, [_create_dummy_candle("BTCUSDT")])
    cache.set(k2, [_create_dummy_candle("ETHUSDT")])
    assert len(cache) == 2

    assert cache.remove(k1) is True
    assert cache.remove(k1) is False
    assert len(cache) == 1

    cache.clear()
    assert len(cache) == 0


# ==============================================================================
# Caller Mutation Isolation Tests
# ==============================================================================

def test_cache_isolation_from_caller_mutation():
    """Modifying the returned list or original input list must NOT affect cached data."""
    cache = MarketDataCache(ttl_seconds=60.0)
    key = MarketDataCache.build_key("BTCUSDT", "1h", 10)

    original_list = [_create_dummy_candle(price=100.0)]
    cache.set(key, original_list)

    # 1. Mutate original input list after set
    original_list.append(_create_dummy_candle(price=200.0))
    cached_first = cache.get(key)
    assert cached_first is not None
    assert len(cached_first) == 1  # Unaffected by mutation of original_list

    # 2. Mutate returned list from get
    cached_first.clear()
    assert len(cached_first) == 0

    # 3. Retrieve again: must still contain the original candle
    cached_second = cache.get(key)
    assert cached_second is not None
    assert len(cached_second) == 1
    assert cached_second[0].open_price == 100.0


# ==============================================================================
# LRU Eviction & Capacity Limit Tests
# ==============================================================================

def test_cache_lru_capacity_eviction():
    """When max_entries is exceeded, least recently used item is evicted."""
    current_time = 1000.0
    cache = MarketDataCache(ttl_seconds=60.0, max_entries=3, clock=lambda: current_time)

    k1 = MarketDataCache.build_key("BTCUSDT", "1h", 10)
    k2 = MarketDataCache.build_key("ETHUSDT", "1h", 10)
    k3 = MarketDataCache.build_key("SOLUSDT", "1h", 10)
    k4 = MarketDataCache.build_key("ADAUSDT", "1h", 10)

    cache.set(k1, [_create_dummy_candle("BTCUSDT")])
    cache.set(k2, [_create_dummy_candle("ETHUSDT")])
    cache.set(k3, [_create_dummy_candle("SOLUSDT")])
    assert len(cache) == 3

    # Access k1 to make it recently used: order is now k2 (oldest), k3, k1 (newest)
    assert cache.get(k1) is not None

    # Insert k4: capacity (3) is exceeded, k2 (oldest) must be evicted
    cache.set(k4, [_create_dummy_candle("ADAUSDT")])

    assert len(cache) == 3
    assert cache.evictions == 1
    assert cache.get(k2) is None  # Evicted!
    assert cache.get(k1) is not None
    assert cache.get(k3) is not None
    assert cache.get(k4) is not None


@pytest.mark.parametrize("invalid_param", [0, -1, -50.0])
def test_cache_invalid_parameters_raise_error(invalid_param):
    """TTL or max_entries <= 0 raise ValidationError."""
    with pytest.raises(ValidationError):
        MarketDataCache(ttl_seconds=invalid_param)

    with pytest.raises(ValidationError):
        MarketDataCache(max_entries=int(invalid_param))


# ==============================================================================
# Client Integration & Failure Resilience Tests
# ==============================================================================

def test_candlestick_client_cache_hit():
    """Subsequent requests hit cache and do not invoke HTTP session."""
    mock_response = MagicMock(spec=requests.Response)
    mock_response.status_code = 200
    mock_response.json.return_value = [
        [1700000000000, "100.0", "105.0", "95.0", "102.0", "10.0", 1700003599999]
    ]

    mock_session = MagicMock(spec=requests.Session)
    mock_session.get.return_value = mock_response

    client = CandlestickClient(session=mock_session)
    assert client.cache is not None

    # First call: hits network
    res1 = client.get_candles("BTCUSDT", "1h", limit=10, use_cache=True)
    assert len(res1) == 1
    assert mock_session.get.call_count == 1
    assert client.cache.hits == 0

    # Second call: hits cache, no additional HTTP call
    res2 = client.get_candles("BTCUSDT", "1h", limit=10, use_cache=True)
    assert len(res2) == 1
    assert mock_session.get.call_count == 1
    assert client.cache.hits == 1

    # Third call with force_refresh=True: bypasses cache and hits network
    res3 = client.get_candles("BTCUSDT", "1h", limit=10, force_refresh=True)
    assert len(res3) == 1
    assert mock_session.get.call_count == 2


def test_failed_requests_and_invalid_data_are_not_cached():
    """Network errors, HTTP errors, and validation errors are never cached."""
    mock_session = MagicMock(spec=requests.Session)
    mock_session.get.side_effect = requests.exceptions.Timeout("Read timeout")

    client = CandlestickClient(session=mock_session)
    assert client.cache is not None
    assert len(client.cache) == 0

    with pytest.raises(NetworkError):
        client.get_candles("BTCUSDT", "1h")

    # Cache must remain empty
    assert len(client.cache) == 0

    # Test malformed payload
    mock_session.get.side_effect = None
    mock_bad_resp = MagicMock(spec=requests.Response)
    mock_bad_resp.status_code = 200
    mock_bad_resp.json.return_value = "not-a-list"
    mock_session.get.return_value = mock_bad_resp

    with pytest.raises(ValidationError):
        client.get_candles("BTCUSDT", "1h")

    assert len(client.cache) == 0


# ==============================================================================
# Edge-Case Audit Tests
# ==============================================================================

def test_use_cache_false_bypasses_lookup_and_storage():
    """use_cache=False must bypass cache lookup and never populate or mutate the cache."""
    mock_response = MagicMock(spec=requests.Response)
    mock_response.status_code = 200
    mock_response.json.return_value = [
        [1700000000000, "100.0", "105.0", "95.0", "102.0", "10.0", 1700003599999]
    ]

    mock_session = MagicMock(spec=requests.Session)
    mock_session.get.return_value = mock_response

    client = CandlestickClient(session=mock_session)
    assert client.cache is not None

    # 1. Fetch with use_cache=False: network is called, but cache is NOT populated
    candles = client.get_candles("BTCUSDT", "1h", limit=10, use_cache=False)
    assert len(candles) == 1
    assert mock_session.get.call_count == 1
    assert len(client.cache) == 0  # Not stored!

    # 2. Pre-populate cache with an artificial entry (price 999.0)
    key = MarketDataCache.build_key("BTCUSDT", "1h", 10)
    client.cache.set(key, [_create_dummy_candle(price=999.0)])
    assert len(client.cache) == 1

    # 3. Fetch with use_cache=False: network is called again, ignoring the cached 999.0
    fresh_candles = client.get_candles("BTCUSDT", "1h", limit=10, use_cache=False)
    assert len(fresh_candles) == 1
    assert fresh_candles[0].open_price == 100.0
    assert mock_session.get.call_count == 2

    # 4. The cached entry must NOT be overwritten or altered by the use_cache=False call
    cached_entry = client.cache.get(key)
    assert cached_entry is not None
    assert cached_entry[0].open_price == 999.0


def test_force_refresh_replaces_cache_on_success_and_preserves_on_failure():
    """force_refresh=True updates cache on success, but preserves cached data if refresh fails."""
    # Step 1: Successful initial request (price 100.0)
    mock_resp_1 = MagicMock(spec=requests.Response)
    mock_resp_1.status_code = 200
    mock_resp_1.json.return_value = [
        [1700000000000, "100.0", "105.0", "95.0", "102.0", "10.0", 1700003599999]
    ]

    mock_session = MagicMock(spec=requests.Session)
    mock_session.get.return_value = mock_resp_1

    client = CandlestickClient(session=mock_session)
    candles_1 = client.get_candles("BTCUSDT", "1h", limit=10)
    assert candles_1[0].open_price == 100.0
    assert len(client.cache) == 1

    # Step 2: Successful force_refresh (price 250.0) replaces cache
    mock_resp_2 = MagicMock(spec=requests.Response)
    mock_resp_2.status_code = 200
    mock_resp_2.json.return_value = [
        [1700000000000, "250.0", "255.0", "245.0", "252.0", "20.0", 1700003599999]
    ]
    mock_session.get.return_value = mock_resp_2

    candles_2 = client.get_candles("BTCUSDT", "1h", limit=10, force_refresh=True)
    assert candles_2[0].open_price == 250.0
    key = MarketDataCache.build_key("BTCUSDT", "1h", 10)
    assert client.cache.get(key)[0].open_price == 250.0

    # Step 3: Failed force_refresh (network timeout) must NOT destroy or overwrite cache
    mock_session.get.side_effect = requests.exceptions.Timeout("Connection timed out")
    with pytest.raises(NetworkError):
        client.get_candles("BTCUSDT", "1h", limit=10, force_refresh=True)

    # Cached entry with price 250.0 must remain intact
    cached_after_fail = client.cache.get(key)
    assert cached_after_fail is not None
    assert cached_after_fail[0].open_price == 250.0

    # Step 4: Malformed response during force_refresh must also preserve existing cache
    mock_session.get.side_effect = None
    mock_bad_resp = MagicMock(spec=requests.Response)
    mock_bad_resp.status_code = 200
    mock_bad_resp.json.return_value = {"error": "bad payload"}
    mock_session.get.return_value = mock_bad_resp

    with pytest.raises(ValidationError):
        client.get_candles("BTCUSDT", "1h", limit=10, force_refresh=True)

    # Cache is STILL intact
    assert client.cache.get(key)[0].open_price == 250.0


def test_cache_key_isolation_across_all_dimensions():
    """Cache keys never mix symbols, timeframes, limits, closed-only flags, or time ranges."""
    cache = MarketDataCache(ttl_seconds=60.0)

    # Define 8 variants varying exactly one parameter
    variants = [
        MarketDataCache.build_key("BTCUSDT", "1h", 100, closed_only=False),
        MarketDataCache.build_key("BTCUSDT", "1h", 100, closed_only=True),
        MarketDataCache.build_key("BTCUSDT", "15m", 100, closed_only=False),
        MarketDataCache.build_key("BTCUSDT", "1h", 50, closed_only=False),
        MarketDataCache.build_key("ETHUSDT", "1h", 100, closed_only=False),
        MarketDataCache.build_key("BTCUSDT", "1h", 100, closed_only=False, start_time=1000, end_time=2000),
        MarketDataCache.build_key("BTCUSDT", "1h", 100, closed_only=False, start_time=1000, end_time=3000),
        MarketDataCache.build_key("BTCUSDT", "1h", 100, closed_only=False, start_time=2000, end_time=3000),
    ]

    # All keys must be unique and have distinct values
    assert len(set(variants)) == len(variants)

    # Storing distinct values under each key
    for idx, key in enumerate(variants):
        cache.set(key, [_create_dummy_candle(price=float(idx * 10))])

    assert len(cache) == len(variants)

    # Verify each key returns its exact unique candle
    for idx, key in enumerate(variants):
        stored = cache.get(key)
        assert stored is not None
        assert stored[0].open_price == float(idx * 10)


def test_cache_exact_ttl_boundary_behavior():
    """Entries are fresh immediately before TTL, and expired at/after exact boundary."""
    current_time = 1000.0
    cache = MarketDataCache(ttl_seconds=60.0, clock=lambda: current_time)
    key = MarketDataCache.build_key("BTCUSDT", "1h", 10)

    cache.set(key, [_create_dummy_candle()])
    # Entry expires at 1000.0 + 60.0 = 1060.0

    # 1. Immediately before expiration boundary (1059.999s): fresh
    current_time = 1059.999
    assert cache.get(key) is not None
    assert cache.hits == 1

    # 2. Exactly at expiration boundary (1060.000s): expired!
    current_time = 1060.000
    assert cache.get(key) is None
    assert cache.misses == 1
    assert len(cache) == 0

    # 3. After expiration boundary (1060.001s): expired!
    current_time = 1060.001
    assert cache.get(key) is None
    assert cache.misses == 2


def test_disabled_cache_preserves_standard_client_behavior():
    """When market_data_cache_enabled=False, client operates uncached transparently."""
    from src.config import AppConfig

    cfg = AppConfig(market_data_cache_enabled=False)
    mock_resp = MagicMock(spec=requests.Response)
    mock_resp.status_code = 200
    mock_resp.json.return_value = [
        [1700000000000, "100.0", "105.0", "95.0", "102.0", "10.0", 1700003599999]
    ]
    mock_session = MagicMock(spec=requests.Session)
    mock_session.get.return_value = mock_resp

    client = CandlestickClient(config=cfg, session=mock_session)
    assert client.cache is None

    # Normal fetch works
    candles = client.get_candles("BTCUSDT", "1h")
    assert len(candles) == 1
    assert mock_session.get.call_count == 1

    # Second fetch calls network again (no caching)
    candles2 = client.get_candles("BTCUSDT", "1h")
    assert len(candles2) == 1
    assert mock_session.get.call_count == 2

    # clear_cache is safe no-op
    client.clear_cache()
