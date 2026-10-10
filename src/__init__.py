"""Crypto Signal Bot - Application Package.

A paper-trading and cryptocurrency market analysis framework.
"""

__version__ = "0.1.0"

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
from src.market_data import (
    BinanceMarketDataClient,
    MarketDataError,
    NetworkError,
    RateLimitError,
    SymbolNotFoundError,
    TickerPrice,
    ValidationError,
    fetch_ticker_price,
    validate_symbol,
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
    "MarketDataError",
    "NetworkError",
    "RateLimitError",
    "SymbolNotFoundError",
    "ValidationError",
]

