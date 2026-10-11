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
from src.indicators import (
    MACDValue,
    calculate_atr,
    calculate_ema,
    calculate_macd,
    calculate_rsi,
    calculate_sma,
    extract_close_prices,
    validate_candle_series,
    validate_indicator_period,
    validate_macd_periods,
    validate_price_series,
)
from src.analysis import (
    REGIME_BEARISH,
    REGIME_BULLISH,
    REGIME_NEUTRAL,
    MarketAnalysisSnapshot,
    MarketAnalyzer,
)
from src.signals import (
    SIGNAL_BUY,
    SIGNAL_HOLD,
    SIGNAL_SELL,
    SUPPORTED_SIGNALS,
    SignalEngine,
    TradingSignal,
)
from src.backtest import (
    BacktestConfig,
    BacktestEngine,
    BacktestResult,
    HypotheticalTrade,
)
from src.scanner import (
    AlertDeduplicator,
    MarketScanner,
    ScannerAlert,
    ScannerConfig,
)
from src.scanner_runner import (
    ScannerRunner,
    create_scanner_config_from_app_config,
    create_scanner_runner,
    format_alert,
    run_scanner,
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
    "calculate_sma",
    "calculate_ema",
    "calculate_rsi",
    "calculate_atr",
    "calculate_macd",
    "MACDValue",
    "extract_close_prices",
    "validate_candle_series",
    "validate_indicator_period",
    "validate_macd_periods",
    "validate_price_series",
    "MarketAnalyzer",
    "MarketAnalysisSnapshot",
    "REGIME_BULLISH",
    "REGIME_BEARISH",
    "REGIME_NEUTRAL",
    "SIGNAL_BUY",
    "SIGNAL_SELL",
    "SIGNAL_HOLD",
    "SUPPORTED_SIGNALS",
    "TradingSignal",
    "SignalEngine",
    "BacktestConfig",
    "HypotheticalTrade",
    "BacktestResult",
    "BacktestEngine",
    "ScannerConfig",
    "ScannerAlert",
    "AlertDeduplicator",
    "MarketScanner",
    "ScannerRunner",
    "format_alert",
    "create_scanner_config_from_app_config",
    "create_scanner_runner",
    "run_scanner",
]
