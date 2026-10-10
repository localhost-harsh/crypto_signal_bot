"""Crypto Signal Bot - Application Package.

A paper-trading and cryptocurrency market analysis framework.
"""

__version__ = "0.1.0"

from src.cache import MarketDataCache, MarketDataCacheKey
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
from src.config import AppConfig, load_config
from src.freshness import (
    FreshnessReport,
    assert_candle_freshness,
    check_candle_freshness,
    check_candles_freshness,
    timeframe_to_milliseconds,
)
from src.market_data import (
    BinanceMarketDataClient,
    MarketDataError,
    NetworkError,
    RateLimitError,
    StaleDataError,
    SymbolNotFoundError,
    TickerPrice,
    ValidationError,
    fetch_ticker_price,
    validate_symbol,
)
from src.synchronization import (
    AlignedTimeframeBar,
    align_by_common_timestamps,
    synchronize_timeframes,
)

__all__ = [
    "AppConfig",
    "load_config",
    "BinanceMarketDataClient",
    "CandlestickClient",
    "Candle",
    "SUPPORTED_TIMEFRAMES",
    "TickerPrice",
    "fetch_ticker_price",
    "fetch_candles",
    "fetch_multi_timeframe_candles",
    "parse_candle",
    "parse_candles_response",
    "validate_symbol",
    "validate_timeframe",
    "validate_candle_limit",
    "MarketDataCache",
    "MarketDataCacheKey",
    "AlignedTimeframeBar",
    "synchronize_timeframes",
    "align_by_common_timestamps",
    "FreshnessReport",
    "check_candle_freshness",
    "check_candles_freshness",
    "assert_candle_freshness",
    "timeframe_to_milliseconds",
    "MarketDataError",
    "NetworkError",
    "RateLimitError",
    "StaleDataError",
    "SymbolNotFoundError",
    "ValidationError",
]

