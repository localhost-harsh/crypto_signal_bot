"""Crypto Signal Bot - Application Package.

A paper-trading and cryptocurrency market analysis framework.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

__version__ = "0.1.0"

if TYPE_CHECKING:
    from src.scanner_runner import (
        ScannerRunner,
        SignalShutdownContext,
        create_scanner_config_from_app_config,
        create_scanner_runner,
        format_alert,
        run_scanner,
    )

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
from src.config import (
    FORBIDDEN_CREDENTIAL_KEYS,
    VALID_LOG_FORMATS,
    VALID_LOG_LEVELS,
    AppConfig,
    check_forbidden_credentials,
    load_config,
)
from src.logging_config import (
    ConsoleFormatter,
    JsonFormatter,
    RedactingFilter,
    configure_logging,
    reset_logging,
    sanitize_log_text,
)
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
    MarketDataRetryConfig,
    MarketDataRetryPolicy,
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
from src.risk_metrics import (
    RiskMetrics,
    calculate_risk_metrics,
    calculate_risk_metrics_from_backtest,
)
from src.signal_evaluation import (
    DEFAULT_HORIZONS,
    HorizonEvaluation,
    HorizonSummary,
    SignalEvaluation,
    SignalQualitySummary,
    aggregate_signal_evaluations,
    evaluate_signal,
    evaluate_signals,
    validate_evaluation_horizons,
)
from src.performance_report import (
    PerformanceReport,
    build_performance_report,
    format_performance_report,
    format_performance_report_json,
)
from src.historical_signal_analysis import (
    DEFAULT_MIN_SAMPLE_SIZE,
    HistoricalSignalAnalysisResult,
    HistoricalSignalPerformanceGroup,
    analyze_historical_signal_performance,
    format_historical_signal_analysis,
    format_historical_signal_analysis_json,
)
from src.strategy_robustness import (
    DEFAULT_MIN_ROBUSTNESS_TRADES,
    RobustnessMetricDiff,
    RobustnessScenarioConfig,
    RobustnessScenarioResult,
    StrategyRobustnessReport,
    create_standard_robustness_scenarios,
    format_strategy_robustness_report,
    format_strategy_robustness_report_json,
    run_strategy_robustness_analysis,
)
from src.walk_forward import (
    DEFAULT_IS_SPLIT_RATIO,
    DEFAULT_MIN_WALK_FORWARD_TRADES,
    OutOfSampleSplitResult,
    SplitWindow,
    WalkForwardFoldConfig,
    WalkForwardFoldResult,
    WalkForwardReport,
    evaluate_out_of_sample_split,
    format_walk_forward_report,
    format_walk_forward_report_json,
    generate_walk_forward_windows,
    run_walk_forward_analysis,
    split_candles_chronologically,
)
from src.monte_carlo import (
    DEFAULT_CONFIDENCE_LEVELS,
    DEFAULT_DRAWDOWN_THRESHOLDS,
    DEFAULT_MIN_MONTE_CARLO_TRADES,
    DEFAULT_MONTE_CARLO_SEED,
    DEFAULT_MONTE_CARLO_SIMULATIONS,
    DrawdownBreachProbability,
    MonteCarloQuantiles,
    MonteCarloSimulationConfig,
    MonteCarloSimulationResult,
    format_monte_carlo_report,
    format_monte_carlo_report_json,
    run_monte_carlo_simulation,
)
from src.scanner import (
    AlertDeduplicator,
    MarketScanner,
    ScannerAlert,
    ScannerConfig,
)
_SCANNER_RUNNER_EXPORTS: frozenset[str] = frozenset({
    "ScannerRunner",
    "SignalShutdownContext",
    "create_scanner_config_from_app_config",
    "create_scanner_runner",
    "format_alert",
    "run_scanner",
})


def __getattr__(name: str) -> Any:
    """PEP 562 dynamic attribute lookup for deferred scanner runner exports.

    Prevents premature eager import of src.scanner_runner when executing
    the module as CLI entrypoint (python -m src.scanner_runner), eliminating
    the Python runpy RuntimeWarning while preserving full backwards compatibility
    and public exports.
    """
    if name in _SCANNER_RUNNER_EXPORTS:
        from src import scanner_runner as _sr

        val = getattr(_sr, name)
        globals()[name] = val
        return val
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def __dir__() -> list[str]:
    """PEP 562 dynamic directory listing including deferred public exports."""
    return sorted(list(globals().keys()) + list(_SCANNER_RUNNER_EXPORTS))
from src.health import (
    HealthMonitor,
    HealthSnapshot,
)
from src.telegram_notifier import (
    CIRCUIT_CLOSED,
    CIRCUIT_HALF_OPEN,
    CIRCUIT_OPEN,
    TELEGRAM_MAX_MESSAGE_LENGTH,
    TelegramAPIError,
    TelegramAuthError,
    TelegramCircuitBreaker,
    TelegramCircuitBreakerConfig,
    TelegramCircuitBreakerOpenError,
    TelegramClient,
    TelegramConfig,
    TelegramConfigurationError,
    TelegramDeliveryError,
    TelegramError,
    TelegramNetworkError,
    TelegramRateLimitError,
    TelegramRetryConfig,
    TelegramRetryPolicy,
    TelegramServerError,
    format_telegram_alert,
    format_trade_setup_alert,
    load_telegram_circuit_breaker_config,
    load_telegram_config,
    load_telegram_retry_config,
)
from src.trade_setup import (
    TradeSetup,
    create_trade_setup_from_alert,
)
from src.telegram_commands import (
    TelegramCommandContext,
    TelegramCommandHandler,
)
from src.paper_portfolio import (
    CorruptedStateError,
    PaperPortfolioManager,
    PaperPosition,
    PaperRiskConfig,
    PaperTradeRecord,
    PortfolioLockError,
    PortfolioStateError,
    StateFileLock,
    TradeRejectionRecord,
)
from src.paper_reporting import (
    ClosedTradesSummary,
    OpenPositionReport,
    PaperPortfolioReport,
    ReportExportError,
    format_paper_portfolio_json,
    format_paper_portfolio_markdown_report,
    generate_paper_portfolio_report,
    save_paper_portfolio_report,
)

__all__ = [
    "AppConfig",
    "load_config",
    "FORBIDDEN_CREDENTIAL_KEYS",
    "VALID_LOG_LEVELS",
    "VALID_LOG_FORMATS",
    "check_forbidden_credentials",
    "configure_logging",
    "reset_logging",
    "sanitize_log_text",
    "ConsoleFormatter",
    "JsonFormatter",
    "RedactingFilter",
    "BinanceMarketDataClient",
    "MarketDataRetryConfig",
    "MarketDataRetryPolicy",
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
    "RiskMetrics",
    "calculate_risk_metrics",
    "calculate_risk_metrics_from_backtest",
    "DEFAULT_HORIZONS",
    "HorizonEvaluation",
    "SignalEvaluation",
    "HorizonSummary",
    "SignalQualitySummary",
    "validate_evaluation_horizons",
    "evaluate_signal",
    "evaluate_signals",
    "aggregate_signal_evaluations",
    "PerformanceReport",
    "build_performance_report",
    "format_performance_report",
    "format_performance_report_json",
    "DEFAULT_MIN_SAMPLE_SIZE",
    "HistoricalSignalPerformanceGroup",
    "HistoricalSignalAnalysisResult",
    "analyze_historical_signal_performance",
    "format_historical_signal_analysis",
    "format_historical_signal_analysis_json",
    "DEFAULT_MIN_ROBUSTNESS_TRADES",
    "RobustnessScenarioConfig",
    "RobustnessMetricDiff",
    "RobustnessScenarioResult",
    "StrategyRobustnessReport",
    "create_standard_robustness_scenarios",
    "run_strategy_robustness_analysis",
    "format_strategy_robustness_report",
    "format_strategy_robustness_report_json",
    "DEFAULT_IS_SPLIT_RATIO",
    "DEFAULT_MIN_WALK_FORWARD_TRADES",
    "SplitWindow",
    "OutOfSampleSplitResult",
    "WalkForwardFoldConfig",
    "WalkForwardFoldResult",
    "WalkForwardReport",
    "split_candles_chronologically",
    "evaluate_out_of_sample_split",
    "generate_walk_forward_windows",
    "run_walk_forward_analysis",
    "format_walk_forward_report",
    "format_walk_forward_report_json",
    "DEFAULT_MONTE_CARLO_SIMULATIONS",
    "DEFAULT_MONTE_CARLO_SEED",
    "DEFAULT_MIN_MONTE_CARLO_TRADES",
    "DEFAULT_DRAWDOWN_THRESHOLDS",
    "DEFAULT_CONFIDENCE_LEVELS",
    "MonteCarloQuantiles",
    "DrawdownBreachProbability",
    "MonteCarloSimulationConfig",
    "MonteCarloSimulationResult",
    "run_monte_carlo_simulation",
    "format_monte_carlo_report",
    "format_monte_carlo_report_json",
    "ScannerConfig",
    "ScannerAlert",
    "AlertDeduplicator",
    "MarketScanner",
    "ScannerRunner",
    "SignalShutdownContext",
    "format_alert",
    "create_scanner_runner",
    "create_scanner_config_from_app_config",
    "run_scanner",
    "TELEGRAM_MAX_MESSAGE_LENGTH",
    "TelegramConfig",
    "load_telegram_config",
    "TelegramRetryConfig",
    "load_telegram_retry_config",
    "TelegramRetryPolicy",
    "format_telegram_alert",
    "TelegramError",
    "TelegramConfigurationError",
    "TelegramDeliveryError",
    "TelegramNetworkError",
    "TelegramAuthError",
    "TelegramRateLimitError",
    "TelegramServerError",
    "HealthMonitor",
    "HealthSnapshot",
    "CIRCUIT_CLOSED",
    "CIRCUIT_OPEN",
    "CIRCUIT_HALF_OPEN",
    "TelegramCircuitBreakerConfig",
    "load_telegram_circuit_breaker_config",
    "TelegramCircuitBreaker",
    "TelegramCircuitBreakerOpenError",
    "TelegramAPIError",
    "TelegramClient",
    "PaperRiskConfig",
    "PaperPosition",
    "PaperTradeRecord",
    "TradeRejectionRecord",
    "PaperPortfolioManager",
    "PortfolioStateError",
    "CorruptedStateError",
    "PortfolioLockError",
    "StateFileLock",
    "OpenPositionReport",
    "ClosedTradesSummary",
    "PaperPortfolioReport",
    "ReportExportError",
    "generate_paper_portfolio_report",
    "format_paper_portfolio_markdown_report",
    "format_paper_portfolio_json",
    "save_paper_portfolio_report",
    "TradeSetup",
    "create_trade_setup_from_alert",
    "format_trade_setup_alert",
    "TelegramCommandContext",
    "TelegramCommandHandler",
]
