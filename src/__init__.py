"""Crypto Signal Bot - Application Package.

A paper-trading and cryptocurrency market analysis framework.
"""

__version__ = "0.1.0"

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
)

__all__ = [
    "AppConfig",
    "load_config",
    "BinanceMarketDataClient",
    "TickerPrice",
    "fetch_ticker_price",
    "MarketDataError",
    "NetworkError",
    "RateLimitError",
    "SymbolNotFoundError",
    "ValidationError",
]
