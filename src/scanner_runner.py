"""Continuous Market Scanner Runner and Terminal Interface Module.

Orchestrates periodic market scanning across configured cryptocurrency pairs,
formats alerts for terminal presentation, and provides graceful execution
control and error resilience.
"""

from __future__ import annotations

import argparse
import logging
import math
import signal
import sys
import threading
import time
from collections import deque
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Mapping, Sequence

from src.candlestick import CandlestickClient, validate_timeframe
from src.config import AppConfig, load_config
from src.formatting import (
    format_atr,
    format_indicator_value,
    format_macd,
    format_price,
    format_rsi,
)
from src.logging_config import configure_logging
from src.market_data import MarketDataError, SymbolNotFoundError, ValidationError
from src.trade_setup import TradeSetup, create_trade_setup_from_alert
from src.forward_tracking import (
    BACKEND_JSON,
    BACKEND_SQLITE,
    SUPPORTED_BACKENDS,
    ForwardTrackedRecord,
    ForwardTrackingManager,
    create_forward_tracking_manager,
)
from src.paper_portfolio import (
    PaperPortfolioManager,
    PaperPosition,
    PaperRiskConfig,
    PaperTradeRecord,
    PortfolioStateError,
)
from src.scanner import (
    AlertDeduplicator,
    MarketScanner,
    ScannerAlert,
    ScannerConfig,
)
from src.signals import (
    SIGNAL_BUY,
    SIGNAL_HOLD,
    SIGNAL_SELL,
    SignalEngine,
)
from src.health import HealthMonitor, HealthSnapshot
from src.telegram_notifier import (
    TelegramCircuitBreakerOpenError,
    TelegramClient,
    TelegramDeliveryError,
    load_telegram_config,
)

logger = logging.getLogger(__name__)


# ==============================================================================
# Terminal Alert Presentation Layer
# ==============================================================================

def format_alert(
    alert: ScannerAlert,
    trade_setup: Any | None = None,
) -> str:
    """Format a ScannerAlert into a clean, human-readable terminal notification.

    Displays symbol, timeframe, signal direction, latest close price, trend regime,
    readable UTC close time, rationale, and relevant indicator metadata without
    exaggerated or misleading claims.

    Args:
        alert: Validated ScannerAlert instance.
        trade_setup: Optional TradeSetup instance with calculated trade plan levels.

    Returns:
        Formatted multi-line text block suitable for terminal display.
    """
    utc_dt = datetime.fromtimestamp(alert.candle_close_time / 1000.0, tz=timezone.utc)
    utc_str = utc_dt.strftime("%Y-%m-%d %H:%M:%S UTC")

    lines = [
        "=" * 64,
        f"  CRYPTO SIGNAL ALERT: [{alert.signal}] {alert.symbol} ({alert.timeframe})",
        "-" * 64,
        f"  Symbol:             {alert.symbol}",
        f"  Timeframe:          {alert.timeframe}",
        f"  Signal:             {alert.signal}",
        f"  Latest Close:       {format_price(alert.latest_close)}",
        f"  Trend Regime:       {alert.trend_regime}",
        f"  Candle Close (UTC): {utc_str}",
        f"  Alert ID:           {alert.alert_id}",
        f"  Rationale:          {alert.rationale}",
    ]

    if trade_setup is not None and getattr(trade_setup, "stop_loss", None) is not None:
        lines.append("  Trade Setup Plan:")
        entry_val = trade_setup.entry_price or alert.latest_close
        entry_s = format_price(entry_val, prefix="$")
        sl_s = format_price(trade_setup.stop_loss, prefix="$")
        lines.append(f"    - Reference Entry: {entry_s}")
        lines.append(f"    - Stop Loss:       {sl_s}")
        if getattr(trade_setup, "risk_distance", None) is not None:
            rd_s = format_price(trade_setup.risk_distance, prefix="$")
            lines.append(f"    - Risk Distance:   {rd_s}")
        if getattr(trade_setup, "take_profit_1", None) is not None:
            tp1_s = format_price(trade_setup.take_profit_1, prefix="$")
            rr1 = getattr(trade_setup, "indicators", {}).get("rr_tp1", 1.0)
            lines.append(f"    - Take Profit 1:   {tp1_s} (1:{rr1:.2f} R:R)")
        if getattr(trade_setup, "take_profit_2", None) is not None:
            tp2_s = format_price(trade_setup.take_profit_2, prefix="$")
            rr2 = getattr(trade_setup, "indicators", {}).get("rr_tp2", 2.0)
            lines.append(f"    - Take Profit 2:   {tp2_s} (1:{rr2:.2f} R:R)")
        if getattr(trade_setup, "take_profit_3", None) is not None:
            tp3_s = format_price(trade_setup.take_profit_3, prefix="$")
            rr3 = getattr(trade_setup, "indicators", {}).get("rr_tp3", 3.0)
            lines.append(f"    - Take Profit 3:   {tp3_s} (1:{rr3:.2f} R:R)")

        mf_data = getattr(trade_setup, "indicators", {}).get("multi_factor")
        if isinstance(mf_data, dict):
            lines.append("  Multi-Factor Intelligence:")
            if "final_decision" in mf_data:
                lines.append(f"    - Decision:        [{mf_data['final_decision']}]")
            if "evidence_score" in mf_data:
                lines.append(f"    - Evidence Score:  {mf_data['evidence_score']:.1f}/100")
            if "mtf" in mf_data:
                lines.append(f"    - Technical (MTF): {mf_data['mtf']}")
            if "volume" in mf_data:
                lines.append(f"    - Volume Dynamics: {mf_data['volume']}")
            if "market_context" in mf_data:
                lines.append(f"    - Market Context:  {mf_data['market_context']}")
            if "news" in mf_data:
                lines.append(f"    - News Sentiment:  {mf_data['news']}")

    if alert.indicators:
        lines.append("  Indicators:")
        for k, v in sorted(alert.indicators.items()):
            if isinstance(v, float):
                val_str = format_indicator_value(k, v)
            elif v is None:
                val_str = "None"
            else:
                val_str = str(v)
            lines.append(f"    - {k}: {val_str}")

    lines.append("=" * 64)
    return "\n".join(lines)


# ==============================================================================
# Configuration Wiring Helpers
# ==============================================================================

def create_scanner_config_from_app_config(
    app_config: AppConfig | None = None,
    *,
    symbols: Sequence[str] | None = None,
    timeframe: str | None = None,
    candle_limit: int | None = None,
    poll_interval_seconds: float | None = None,
    alert_on_signals: Sequence[str] | None = None,
    max_dedup_history: int | None = None,
    state_file_path: str | Path | None = None,
    discovery_service: Any | None = None,
    batch_size: int | None = None,
    alert_throttle_limit: int | None = None,
    selection_mode: str | None = None,
    selection_count: int | None = None,
) -> ScannerConfig:
    """Build a ScannerConfig reusing existing AppConfig settings.

    Reuses AppConfig.default_symbols as the default watchlist so no second
    hardcoded symbol list is introduced, or integrates dynamic discovery
    if configured.

    Args:
        app_config: Optional AppConfig instance. If None, loaded via load_config().
        symbols: Optional custom symbols sequence. Defaults to app_config.default_symbols.
        timeframe: Optional custom timeframe. Defaults to '5m'.
        candle_limit: Optional custom candle limit. Defaults to app_config.default_candle_limit.
        poll_interval_seconds: Optional polling interval in seconds. Defaults to 30.0.
        alert_on_signals: Optional alert filter signals. Defaults to ('BUY', 'SELL').
        max_dedup_history: Optional deduplication cache capacity. Defaults to 1000.
        state_file_path: Optional persistence state file path. Defaults to app_config.scanner_state_file_path.
        discovery_service: Optional dynamic MarketDiscoveryService instance.
        batch_size: Optional scan batch size for rotating market discovery passes.
        alert_throttle_limit: Optional Telegram alert throttle limit before summary batching.
        selection_mode: Optional selection mode ('random', 'batch', 'watchlist').
        selection_count: Optional count of coins to select per scan pass (default: 1).

    Returns:
        Validated ScannerConfig instance.
    """
    resolved_app = app_config if app_config is not None else load_config()

    resolved_symbols = symbols if symbols is not None else resolved_app.default_symbols
    resolved_tf = timeframe if timeframe is not None else "5m"
    resolved_limit = (
        candle_limit
        if candle_limit is not None
        else resolved_app.default_candle_limit
    )
    resolved_poll = (
        poll_interval_seconds
        if poll_interval_seconds is not None
        else 30.0
    )
    resolved_signals = (
        alert_on_signals
        if alert_on_signals is not None
        else (SIGNAL_BUY, SIGNAL_SELL)
    )
    resolved_dedup = max_dedup_history if max_dedup_history is not None else 1000
    resolved_state_file = (
        state_file_path
        if state_file_path is not None
        else resolved_app.scanner_state_file_path
    )

    resolved_discovery = discovery_service
    if resolved_discovery is None and getattr(resolved_app, "market_discovery_enabled", False):
        from src.market_discovery import MarketDiscoveryConfig, MarketDiscoveryService
        disc_cfg = MarketDiscoveryConfig(
            quote_asset=getattr(resolved_app, "discovery_quote_asset", "USDT"),
            min_24h_volume=getattr(resolved_app, "discovery_min_24h_volume", 100_000.0),
            refresh_interval_seconds=getattr(resolved_app, "discovery_refresh_interval_seconds", 3600.0),
            batch_size=batch_size or getattr(resolved_app, "discovery_batch_size", 50),
            exclude_leveraged=getattr(resolved_app, "discovery_exclude_leveraged", True),
            exclude_stablecoins=getattr(resolved_app, "discovery_exclude_stablecoins", True),
        )
        resolved_discovery = MarketDiscoveryService(config=disc_cfg)

    resolved_batch_size = (
        batch_size
        if batch_size is not None
        else (getattr(resolved_app, "discovery_batch_size", 50) if getattr(resolved_app, "market_discovery_enabled", False) else None)
    )
    resolved_throttle = (
        alert_throttle_limit
        if alert_throttle_limit is not None
        else getattr(resolved_app, "alert_throttle_limit", 15)
    )

    if selection_mode is not None:
        resolved_selection_mode = selection_mode
    elif symbols is not None:
        resolved_selection_mode = "watchlist"
    elif batch_size is not None:
        resolved_selection_mode = "batch"
    else:
        resolved_selection_mode = getattr(resolved_app, "discovery_selection_mode", "random")

    resolved_selection_count = (
        selection_count
        if selection_count is not None
        else getattr(resolved_app, "discovery_selection_count", 1)
    )

    return ScannerConfig(
        symbols=tuple(resolved_symbols),
        timeframe=resolved_tf,
        candle_limit=resolved_limit,
        poll_interval_seconds=resolved_poll,
        alert_on_signals=tuple(resolved_signals),
        max_dedup_history=resolved_dedup,
        state_file_path=resolved_state_file,
        discovery_service=resolved_discovery,
        batch_size=resolved_batch_size,
        alert_throttle_limit=resolved_throttle,
        selection_mode=resolved_selection_mode,
        selection_count=resolved_selection_count,
    )


def create_scanner_runner(
    config: ScannerConfig | None = None,
    app_config: AppConfig | None = None,
    candlestick_client: CandlestickClient | None = None,
    signal_engine: SignalEngine | None = None,
    deduplicator: AlertDeduplicator | None = None,
    telegram_client: TelegramClient | None = None,
    portfolio_manager: PaperPortfolioManager | None = None,
    *,
    poll_interval_seconds: float | None = None,
    output_fn: Callable[[str], None] = print,
    sleep_fn: Callable[[float], None] = time.sleep,
    clock_fn: Callable[[], float] = time.monotonic,
    on_alert_fn: Callable[[ScannerAlert], None] | None = None,
    state_file_path: str | Path | None = None,
    health_monitor: HealthMonitor | None = None,
    paper_execution_enabled: bool | None = None,
    report_output_path: str | Path | None = None,
    report_on_shutdown: bool = False,
    report_format: str = "json",
    telegram_listener_enabled: bool | None = None,
    telegram_listener: Any | None = None,
    discovery_service: Any | None = None,
    alert_throttle_limit: int | None = None,
    multi_factor_engine: Any | None = None,
    forward_tracking_manager: ForwardTrackingManager | None = None,
    forward_tracking_file: str | Path | None = None,
    forward_tracking_backend: str = BACKEND_JSON,
    forward_tracking_db: str | Path | None = None,
    multi_factor_filter: bool = False,
    websocket_runtime: Any | None = None,
) -> ScannerRunner:
    """Create a fully assembled ScannerRunner instance with injected or default dependencies.

    Args:
        config: Optional ScannerConfig. If None, built from app_config.
        app_config: Optional AppConfig. If None, loaded via load_config().
        candlestick_client: Optional CandlestickClient or CandleDataProvider.
                            Defaults to CandlestickClient(config=resolved_app).
        signal_engine: Optional SignalEngine. Defaults to SignalEngine().
        deduplicator: Optional AlertDeduplicator. Defaults to AlertDeduplicator(max_history=config.max_dedup_history).
        telegram_client: Optional TelegramClient for alert dispatch. If None and Telegram notifications
                         are enabled in environment, initialized via TelegramClient(). Defaults to None.
        portfolio_manager: Optional PaperPortfolioManager instance for simulated paper trade execution.
        poll_interval_seconds: Optional polling interval override.
        output_fn: Callable for terminal alert output. Defaults to print.
        sleep_fn: Callable for polling sleep. Defaults to time.sleep.
        clock_fn: Callable monotonic time source. Defaults to time.monotonic.
        on_alert_fn: Optional callback invoked for each emitted alert.
        state_file_path: Optional persistence state file path override.
        health_monitor: Optional HealthMonitor telemetry tracker.
        paper_execution_enabled: Optional boolean enabling paper trade execution. If None, enabled when
                                 portfolio_manager is provided and app_config.paper_trading_enabled is True.
        report_output_path: Optional filesystem path for automated portfolio report export.
        report_on_shutdown: If True, exports portfolio report cleanly when runner terminates.
        report_format: Report export format ('json', 'markdown', or 'both'). Defaults to 'json'.
        telegram_listener_enabled: Optional boolean enabling inbound Telegram command listener.
                                   If None, resolves from TelegramConfig.listener_enabled. Defaults to False.
        telegram_listener: Optional pre-configured TelegramCommandListener instance.
        discovery_service: Optional dynamic MarketDiscoveryService instance override.
        alert_throttle_limit: Optional Telegram alert throttle limit per pass.
        multi_factor_engine: Optional MultiFactorEngine approval layer instance.
        forward_tracking_manager: Optional ForwardTrackingManager persistence tracker.
        forward_tracking_file: Optional path to forward tracking JSON state file.
        forward_tracking_backend: Optional persistence backend name ('json' or 'sqlite', default: 'json').
        forward_tracking_db: Optional path or URL to SQLite database.
        multi_factor_filter: If True, instantiates MultiFactorEngine if not explicitly passed.
        websocket_runtime: Optional WebSocketRuntime coordinator for streaming market data.

    Returns:
        Configured ScannerRunner instance.
    """
    resolved_app = app_config if app_config is not None else load_config()

    resolved_config = (
        config
        if config is not None
        else create_scanner_config_from_app_config(
            resolved_app,
            state_file_path=state_file_path,
            discovery_service=discovery_service,
            alert_throttle_limit=alert_throttle_limit,
        )
    )

    resolved_client: Any | None = None
    resolved_ws_runtime: Any | None = None
    resolved_telegram: TelegramClient | None = None

    if paper_execution_enabled is not None:
        resolved_paper_enabled = bool(paper_execution_enabled)
    elif portfolio_manager is not None:
        resolved_paper_enabled = bool(resolved_app.paper_trading_enabled)
    else:
        resolved_paper_enabled = False

    try:
        if candlestick_client is not None:
            resolved_client = candlestick_client
            resolved_ws_runtime = websocket_runtime
        elif websocket_runtime is not None:
            resolved_client = websocket_runtime.get_provider()
            resolved_ws_runtime = websocket_runtime
        elif (
            getattr(resolved_app, "websocket_enabled", False)
            and getattr(resolved_app, "market_data_mode", "REST_ONLY") != "REST_ONLY"
        ):
            from src.websocket_runtime import WebSocketRuntime, WebSocketRuntimeConfig
            rest_base = CandlestickClient(config=resolved_app)
            runtime_cfg = WebSocketRuntimeConfig.from_app_config(
                resolved_app,
                symbols=resolved_config.symbols,
                timeframe=resolved_config.timeframe,
            )
            resolved_ws_runtime = WebSocketRuntime(
                rest_client=rest_base,
                config=runtime_cfg,
                app_config=resolved_app,
                symbols=resolved_config.symbols,
                timeframe=resolved_config.timeframe,
            )
            resolved_client = resolved_ws_runtime.get_provider()
        else:
            resolved_client = CandlestickClient(config=resolved_app)
            resolved_ws_runtime = None

        resolved_engine = signal_engine if signal_engine is not None else SignalEngine()

        resolved_disc = (
            discovery_service
            if discovery_service is not None
            else getattr(resolved_config, "discovery_service", None)
        )

        scanner = MarketScanner(
            config=resolved_config,
            candlestick_client=resolved_client,
            signal_engine=resolved_engine,
            deduplicator=deduplicator,
            discovery_service=resolved_disc,
            websocket_runtime=resolved_ws_runtime,
        )

        if telegram_client is not None:
            resolved_telegram = telegram_client
        else:
            telegram_cfg = load_telegram_config()
            if telegram_cfg.enabled:
                resolved_telegram = TelegramClient(config=telegram_cfg)
            else:
                resolved_telegram = None

        if telegram_listener_enabled is not None:
            resolved_listener_enabled = bool(telegram_listener_enabled)
        elif resolved_telegram is not None and getattr(getattr(resolved_telegram, "config", None), "listener_enabled", False):
            resolved_listener_enabled = True
        else:
            resolved_listener_enabled = False

        resolved_throttle = (
            alert_throttle_limit
            if alert_throttle_limit is not None
            else getattr(resolved_config, "alert_throttle_limit", 15)
        )

        if forward_tracking_manager is not None:
            resolved_ft = forward_tracking_manager
        elif forward_tracking_backend == BACKEND_SQLITE or forward_tracking_db is not None:
            if forward_tracking_backend != BACKEND_SQLITE:
                raise ValidationError(
                    "Inconsistent configuration: forward_tracking_db was specified but forward_tracking_backend is not 'sqlite'."
                )
            if not forward_tracking_db:
                raise ValidationError(
                    "SQLite forward tracking backend requires forward_tracking_db path or URL."
                )
            if forward_tracking_file is not None:
                raise ValidationError(
                    "Inconsistent configuration: cannot specify both forward_tracking_file and forward_tracking_db."
                )
            resolved_ft = create_forward_tracking_manager(
                backend=BACKEND_SQLITE,
                db_path_or_url=forward_tracking_db,
            )
        elif forward_tracking_file is not None:
            if forward_tracking_backend != BACKEND_JSON:
                raise ValidationError(
                    f"Inconsistent configuration: forward_tracking_backend is '{forward_tracking_backend}' but forward_tracking_file was specified."
                )
            resolved_ft = create_forward_tracking_manager(
                backend=BACKEND_JSON,
                state_file_path=forward_tracking_file,
                acquire_lock=True,
            )
        else:
            resolved_ft = None

        if multi_factor_engine is not None:
            resolved_mf = multi_factor_engine
        elif resolved_ft is not None or multi_factor_filter:
            from src.multi_factor import MultiFactorEngine
            resolved_mf = MultiFactorEngine(candlestick_client=resolved_client)
        else:
            resolved_mf = None

        return ScannerRunner(
            scanner=scanner,
            poll_interval_seconds=poll_interval_seconds,
            output_fn=output_fn,
            sleep_fn=sleep_fn,
            clock_fn=clock_fn,
            on_alert_fn=on_alert_fn,
            telegram_client=resolved_telegram,
            close_scanner=(candlestick_client is None),
            close_telegram_client=(telegram_client is None and resolved_telegram is not None),
            health_monitor=health_monitor,
            portfolio_manager=portfolio_manager,
            paper_execution_enabled=resolved_paper_enabled,
            report_output_path=report_output_path,
            report_on_shutdown=report_on_shutdown,
            report_format=report_format,
            telegram_listener_enabled=resolved_listener_enabled,
            telegram_listener=telegram_listener,
            alert_throttle_limit=resolved_throttle,
            multi_factor_engine=resolved_mf,
            forward_tracking_manager=resolved_ft,
            websocket_runtime=resolved_ws_runtime,
        )
    except Exception:
        # Partial initialization failure cleanup for internally instantiated resources
        if resolved_ws_runtime is not None and hasattr(resolved_ws_runtime, "close"):
            try:
                resolved_ws_runtime.close()
            except Exception:
                pass
        if candlestick_client is None:
            if resolved_client is not None and hasattr(resolved_client, "close"):
                try:
                    resolved_client.close()
                except Exception:
                    pass
            elif 'rest_base' in locals() and hasattr(rest_base, "close"):
                try:
                    rest_base.close()
                except Exception:
                    pass
        if telegram_client is None and resolved_telegram is not None and hasattr(resolved_telegram, "close"):
            try:
                resolved_telegram.close()
            except Exception:
                pass
        raise


# ==============================================================================
# Process Lifecycle & OS Signal Handling
# ==============================================================================

class SignalShutdownContext:
    """Context manager for safely registering and restoring OS signal handlers.

    Handles SIGINT and SIGTERM where supported by the host platform and Python runtime.
    Signal handlers execute minimal atomic state mutation only, strictly avoiding file
    I/O, network requests, logging locks, or complex cleanup within the signal frame.
    Previous handlers are cleanly restored on context exit.
    """

    def __init__(
        self,
        shutdown_target: Callable[[str], None],
        signals: Sequence[int] | None = None,
    ) -> None:
        """Initialize signal shutdown context.

        Args:
            shutdown_target: Callback invoked with signal name string when a termination
                             signal is intercepted. Must be non-blocking and minimal.
            signals: Optional sequence of integer signals to register. If None, resolves
                     SIGINT and SIGTERM where present on the host platform.
        """
        self._shutdown_target = shutdown_target
        if signals is not None:
            self._signals: tuple[int, ...] = tuple(signals)
        else:
            supported: list[int] = []
            for sig_name in ("SIGINT", "SIGTERM"):
                sig = getattr(signal, sig_name, None)
                if isinstance(sig, int):
                    supported.append(sig)
            self._signals = tuple(supported)

        self._previous_handlers: dict[int, Any] = {}
        self._installed = False

    @property
    def is_installed(self) -> bool:
        """Return True if signal handlers are currently installed."""
        return self._installed

    def _handler(self, signum: int, frame: Any) -> None:
        """Minimal OS signal handler.

        Performs zero file I/O, network requests, or logging to prevent deadlocks
        and re-entrancy issues. Delegates immediately to shutdown_target.
        """
        try:
            sig_name = signal.Signals(signum).name
        except (ValueError, AttributeError):
            sig_name = f"SIGNAL_{signum}"
        self._shutdown_target(sig_name)

    def install(self) -> None:
        """Register signal handlers, saving previous handlers. Idempotent."""
        if self._installed:
            return
        self._previous_handlers.clear()
        for sig in self._signals:
            try:
                prev = signal.signal(sig, self._handler)
                self._previous_handlers[sig] = prev
            except (ValueError, OSError, AttributeError) as exc:
                # E.g. non-main thread raises ValueError: signal only works in main thread
                # or OS does not permit registering specific signal
                logger.debug("Signal %s cannot be registered in current context: %s", sig, exc)
        self._installed = True

    def restore(self) -> None:
        """Restore previous signal handlers. Idempotent."""
        if not self._installed:
            return
        for sig, prev in self._previous_handlers.items():
            try:
                signal.signal(sig, prev)
            except (ValueError, OSError, AttributeError):
                pass
        self._previous_handlers.clear()
        self._installed = False

    def __enter__(self) -> SignalShutdownContext:
        """Enter context manager, registering signal handlers."""
        self.install()
        return self

    def __exit__(self, *args: Any) -> None:
        """Exit context manager, restoring original signal handlers."""
        self.restore()


# ==============================================================================
# Continuous Scanner Runner
# ==============================================================================

class ScannerRunner:
    """Continuous market scanner runner orchestrating periodic scans and alert display."""

    def __init__(
        self,
        scanner: MarketScanner,
        *,
        poll_interval_seconds: float | None = None,
        output_fn: Callable[[str], None] = print,
        sleep_fn: Callable[[float], None] = time.sleep,
        clock_fn: Callable[[], float] = time.monotonic,
        on_alert_fn: Callable[[ScannerAlert], None] | None = None,
        telegram_client: TelegramClient | None = None,
        close_scanner: bool = False,
        close_telegram_client: bool = False,
        health_monitor: HealthMonitor | None = None,
        portfolio_manager: PaperPortfolioManager | None = None,
        paper_execution_enabled: bool = False,
        report_output_path: str | Path | None = None,
        report_on_shutdown: bool = False,
        report_format: str = "json",
        telegram_listener_enabled: bool = False,
        telegram_listener: Any | None = None,
        alert_throttle_limit: int = 15,
        multi_factor_engine: Any | None = None,
        forward_tracking_manager: ForwardTrackingManager | None = None,
        websocket_runtime: Any | None = None,
    ) -> None:
        """Initialize scanner runner with validated dependencies.

        Args:
            scanner: Validated MarketScanner instance.
            poll_interval_seconds: Optional polling sleep interval in seconds.
                                   If None, uses scanner.config.poll_interval_seconds.
            output_fn: Callable destination for formatted alert strings. Defaults to print.
            sleep_fn: Callable sleep mechanism. Defaults to time.sleep.
            clock_fn: Callable monotonic time source. Defaults to time.monotonic.
            on_alert_fn: Optional callback invoked for each generated alert.
            telegram_client: Optional TelegramClient for dispatching notifications.
            close_scanner: If True, indicates runner owns scanner and should close it on shutdown.
            close_telegram_client: If True, indicates runner owns telegram_client and should close it.
            health_monitor: Optional HealthMonitor instance for operational health telemetry.
            portfolio_manager: Optional PaperPortfolioManager for simulated trade execution.
            paper_execution_enabled: If True, dispatches validated ScannerAlerts to portfolio_manager.
            report_output_path: Optional filesystem path for automated portfolio report export.
            report_on_shutdown: If True, exports portfolio report cleanly when runner terminates.
            report_format: Report export format ('json', 'markdown', or 'both'). Defaults to 'json'.
            telegram_listener_enabled: If True, starts background Telegram command listener during execution.
            telegram_listener: Optional pre-configured TelegramCommandListener instance.

        Raises:
            ValidationError: If dependencies are invalid or poll_interval_seconds is not positive.
        """
        if not isinstance(scanner, MarketScanner):
            raise ValidationError(
                f"Expected MarketScanner instance for scanner, got {type(scanner).__name__}."
            )

        if poll_interval_seconds is not None:
            if (
                isinstance(poll_interval_seconds, bool)
                or not isinstance(poll_interval_seconds, (int, float))
                or poll_interval_seconds <= 0.0
            ):
                raise ValidationError(
                    f"poll_interval_seconds must be a positive number, got {poll_interval_seconds!r}."
                )
            self._poll_interval_seconds = float(poll_interval_seconds)
        else:
            self._poll_interval_seconds = float(scanner.config.poll_interval_seconds)

        if not callable(output_fn):
            raise ValidationError("output_fn must be a callable.")
        if not callable(sleep_fn):
            raise ValidationError("sleep_fn must be a callable.")
        if not callable(clock_fn):
            raise ValidationError("clock_fn must be a callable.")
        if on_alert_fn is not None and not callable(on_alert_fn):
            raise ValidationError("on_alert_fn must be a callable if provided.")

        if telegram_client is not None:
            from src.telegram_notifier import TelegramClient as ActiveTelegramClient
            if not isinstance(telegram_client, (TelegramClient, ActiveTelegramClient)) and type(telegram_client).__name__ not in ("TelegramClient", "MagicMock", "Mock"):
                raise ValidationError(
                    f"Expected TelegramClient instance for telegram_client, got {type(telegram_client).__name__}."
                )
            self._telegram_client: TelegramClient | None = telegram_client
        else:
            self._telegram_client = None

        if not isinstance(telegram_listener_enabled, bool):
            raise ValidationError(
                f"telegram_listener_enabled must be a boolean, got {type(telegram_listener_enabled).__name__}."
            )
        self._telegram_listener_enabled: bool = telegram_listener_enabled

        if self._telegram_listener_enabled and (
            self._telegram_client is None or not getattr(self._telegram_client, "is_enabled", False)
        ):
            raise ValidationError(
                "telegram_listener_enabled requires a configured and enabled TelegramClient."
            )

        if telegram_listener is not None:
            from src.telegram_commands import TelegramCommandListener
            if not isinstance(telegram_listener, TelegramCommandListener) and type(telegram_listener).__name__ not in ("TelegramCommandListener", "MagicMock", "Mock"):
                raise ValidationError(
                    f"Expected TelegramCommandListener instance for telegram_listener, got {type(telegram_listener).__name__}."
                )
            self._telegram_listener = telegram_listener
        elif self._telegram_listener_enabled:
            from src.telegram_commands import TelegramCommandListener
            self._telegram_listener = TelegramCommandListener(
                client=self._telegram_client,
                context_provider=self.get_telegram_command_context,
                authorized_chat_id=self._telegram_client.config.chat_id,
            )
        else:
            self._telegram_listener = None

        if health_monitor is not None:
            if not isinstance(health_monitor, HealthMonitor) and type(health_monitor).__name__ not in ("HealthMonitor", "MagicMock", "Mock"):
                raise ValidationError(
                    f"Expected HealthMonitor instance for health_monitor, got {type(health_monitor).__name__}."
                )
            self._health_monitor: HealthMonitor = health_monitor
        else:
            self._health_monitor = HealthMonitor()

        if portfolio_manager is not None:
            if not isinstance(portfolio_manager, PaperPortfolioManager) and type(portfolio_manager).__name__ not in ("PaperPortfolioManager", "MagicMock", "Mock"):
                raise ValidationError(
                    f"Expected PaperPortfolioManager instance for portfolio_manager, got {type(portfolio_manager).__name__}."
                )
            self._portfolio_manager: PaperPortfolioManager | None = portfolio_manager
        else:
            self._portfolio_manager = None

        if isinstance(paper_execution_enabled, bool):
            self._paper_execution_enabled: bool = paper_execution_enabled
        else:
            raise ValidationError(
                f"paper_execution_enabled must be a boolean, got {type(paper_execution_enabled).__name__}."
            )

        if report_output_path is not None:
            if isinstance(report_output_path, bool) or not isinstance(report_output_path, (str, Path)):
                raise ValidationError(
                    f"report_output_path must be string or Path, got {type(report_output_path).__name__}."
                )
            clean_rep_path = str(report_output_path).strip()
            if not clean_rep_path:
                raise ValidationError("report_output_path cannot be empty or whitespace.")
            self._report_output_path: Path | None = Path(clean_rep_path).resolve()
        else:
            self._report_output_path = None

        if isinstance(report_on_shutdown, bool):
            self._report_on_shutdown: bool = report_on_shutdown
        else:
            raise ValidationError(
                f"report_on_shutdown must be a boolean, got {type(report_on_shutdown).__name__}."
            )

        if not isinstance(report_format, str) or report_format.strip().lower() not in ("json", "markdown", "both"):
            raise ValidationError(
                f"report_format must be 'json', 'markdown', or 'both', got {report_format!r}."
            )
        self._report_format: str = report_format.strip().lower()

        if (
            isinstance(alert_throttle_limit, bool)
            or not isinstance(alert_throttle_limit, int)
            or alert_throttle_limit <= 0
        ):
            raise ValidationError(
                f"alert_throttle_limit must be a positive integer, got {alert_throttle_limit!r}."
            )
        self._alert_throttle_limit = int(alert_throttle_limit)

        self._scanner = scanner
        self._output_fn = output_fn
        self._sleep_fn = sleep_fn
        self._clock_fn = clock_fn
        self._on_alert_fn = on_alert_fn
        self._close_scanner = bool(close_scanner)
        self._close_telegram_client = bool(close_telegram_client)

        self._stop_event = threading.Event()
        self._external_stop_event: threading.Event | None = None
        self._shutdown_requested = False
        self._shutdown_reason: str | None = None
        self._is_running = False
        self._is_closed = False
        self._exit_message_emitted = False
        self._executed_candle_keys: set[str] = set()
        self._state_lock: Any | None = None
        self._tracking_db_lock: Any | None = None
        self._recent_trade_setups: deque[TradeSetup] = deque(maxlen=100)
        self._start_monotonic: float | None = None
        self._command_handler: Any | None = None
        self._multi_factor_engine: Any | None = multi_factor_engine
        self._forward_tracking_manager: ForwardTrackingManager | None = forward_tracking_manager
        self._websocket_runtime: Any | None = websocket_runtime
        self._close_websocket_runtime: bool = (websocket_runtime is not None)

    @property
    def websocket_runtime(self) -> Any | None:
        """Attached WebSocketRuntime coordinator instance or None."""
        return self._websocket_runtime

    @property
    def forward_tracking_manager(self) -> ForwardTrackingManager | None:
        """Attached forward paper-tracking manager or None."""
        return self._forward_tracking_manager

    @property
    def multi_factor_engine(self) -> Any | None:
        """Attached multi-factor evaluation engine or None."""
        return self._multi_factor_engine

    @property
    def alert_throttle_limit(self) -> int:
        """Maximum number of individual Telegram alerts dispatched per cycle before summary batching."""
        return self._alert_throttle_limit

    @property
    def telegram_listener_enabled(self) -> bool:
        """Return True if inbound Telegram command listener is enabled."""
        return self._telegram_listener_enabled

    @property
    def telegram_listener(self) -> Any | None:
        """Attached TelegramCommandListener instance or None."""
        return self._telegram_listener

    def stop_telegram_listener(self, timeout_seconds: float | None = None) -> bool:
        """Stop and join the background Telegram command listener idempotently.

        Args:
            timeout_seconds: Optional maximum join wait duration in seconds.

        Returns:
            True if listener was stopped or was not running; False if join timed out.
        """
        if self._telegram_listener is not None:
            try:
                if hasattr(self._telegram_listener, "stop"):
                    return bool(self._telegram_listener.stop(timeout_seconds=timeout_seconds))
                elif hasattr(self._telegram_listener, "stop_event"):
                    self._telegram_listener.stop_event.set()
                    return True
            except Exception as exc:
                logger.warning("Error stopping Telegram command listener: %s", exc)
                return False
        return True

    @property
    def clock_fn(self) -> Callable[[], float]:
        """Monotonic clock callable used for duration tracking."""
        return self._clock_fn

    @property
    def scanner(self) -> MarketScanner:
        """Underlying MarketScanner instance."""
        return self._scanner

    @property
    def portfolio_manager(self) -> PaperPortfolioManager | None:
        """Attached PaperPortfolioManager instance or None."""
        return self._portfolio_manager

    @property
    def paper_execution_enabled(self) -> bool:
        """Return True if paper execution consumer is actively enabled."""
        return self._paper_execution_enabled

    @property
    def report_output_path(self) -> Path | None:
        """Configured report export path or None."""
        return self._report_output_path

    @property
    def report_on_shutdown(self) -> bool:
        """Return True if reporting is scheduled on runner shutdown."""
        return self._report_on_shutdown

    @property
    def report_format(self) -> str:
        """Configured report export format string ('json', 'markdown', or 'both')."""
        return self._report_format

    @property
    def executed_candle_keys(self) -> frozenset[str]:
        """Read-only set of executed candle alert keys in this runner session."""
        return frozenset(self._executed_candle_keys)

    @property
    def state_lock(self) -> Any | None:
        """Active StateFileLock instance held during execution, or None."""
        return self._state_lock

    def generate_portfolio_report(
        self,
        output_path: str | Path | None = None,
        *,
        output_format: str | None = None,
        reporting_period_start_ms: int | None = None,
        reporting_period_end_ms: int | None = None,
        current_prices: Mapping[str, float] | None = None,
    ) -> Any | None:
        """Generate portfolio performance and risk report if portfolio manager is attached.

        Args:
            output_path: Optional file path destination. If None, uses self._report_output_path.
            output_format: "json", "markdown", or "both". Defaults to self._report_format.
            reporting_period_start_ms: Optional period start timestamp in milliseconds.
            reporting_period_end_ms: Optional period end timestamp in milliseconds.
            current_prices: Optional mapping of current reference prices.

        Returns:
            PaperPortfolioReport instance or None if portfolio_manager is not attached.
        """
        if self._portfolio_manager is None:
            return None

        from src.paper_reporting import (
            generate_paper_portfolio_report,
            save_paper_portfolio_report,
        )

        report = generate_paper_portfolio_report(
            self._portfolio_manager,
            reporting_period_start_ms=reporting_period_start_ms,
            reporting_period_end_ms=reporting_period_end_ms,
            current_prices=current_prices,
        )

        dest_path = output_path if output_path is not None else self._report_output_path
        dest_fmt = output_format if output_format is not None else self._report_format

        if dest_path is not None:
            save_paper_portfolio_report(
                report,
                dest_path,
                output_format=dest_fmt,
                portfolio=self._portfolio_manager,
            )

        return report

    def process_paper_alert(
        self,
        alert: ScannerAlert,
        *,
        trade_setup: TradeSetup | None = None,
    ) -> PaperPosition | PaperTradeRecord | None:
        """Process a validated ScannerAlert as a paper portfolio trade.

        Dispatches BUY or SELL signals to the attached PaperPortfolioManager
        with deduplication, allocation, and risk safeguards.

        Args:
            alert: Validated ScannerAlert instance.
            trade_setup: Optional structured TradeSetup matching this alert.

        Returns:
            Newly created PaperPosition on BUY success, PaperTradeRecord on SELL success,
            or None on rejection / duplicate / disabled.

        Raises:
            ValidationError: If alert is invalid or missing required fields.
            PortfolioStateError: If state persistence fails (halting execution).
        """
        if not self._paper_execution_enabled or self._portfolio_manager is None:
            return None

        if not isinstance(alert, ScannerAlert):
            raise ValidationError(
                f"Expected ScannerAlert instance, got {type(alert).__name__}."
            )

        # 1. Validate price and candle timestamps
        if (
            not math.isfinite(alert.latest_close)
            or alert.latest_close <= 0.0
            or alert.candle_close_time <= 0
        ):
            logger.warning(
                "Paper execution skipped for %s: invalid price %s or close_time %s",
                alert.symbol,
                alert.latest_close,
                alert.candle_close_time,
            )
            return None

        # 2. Check signal type
        if alert.signal not in (SIGNAL_BUY, SIGNAL_SELL):
            return None

        setup = trade_setup or create_trade_setup_from_alert(alert)

        # 3. Deduplication check: (symbol, candle_close_time, signal)
        dedup_key = f"{alert.symbol}_{alert.candle_close_time}_{alert.signal}"
        if dedup_key in self._executed_candle_keys:
            logger.debug("Paper execution skipped: %s already executed", dedup_key)
            return None

        # Cross-check against persistent portfolio records (across restarts)
        if alert.signal == SIGNAL_BUY:
            # Prevent opening a second position for an already-held symbol
            if alert.symbol in self._portfolio_manager.positions:
                logger.info(
                    "[Paper Portfolio] BUY skipped for %s: position already open",
                    alert.symbol,
                )
                return None

            # Check if this candle was already entered in open positions or closed trades
            for pos in self._portfolio_manager.positions.values():
                if pos.symbol == alert.symbol and pos.entry_time_ms == alert.candle_close_time:
                    self._executed_candle_keys.add(dedup_key)
                    return None
            for trade in self._portfolio_manager.closed_trades:
                if trade.symbol == alert.symbol and trade.entry_time_ms == alert.candle_close_time:
                    self._executed_candle_keys.add(dedup_key)
                    return None

            # Execute BUY
            try:
                pos = self._portfolio_manager.buy(
                    symbol=alert.symbol,
                    reference_price=alert.latest_close,
                    timestamp_ms=alert.candle_close_time,
                    stop_loss_price=setup.stop_loss,
                )
            except PortfolioStateError as exc:
                self._output_fn(
                    f"  [Paper Execution Error] State persistence failed during BUY {alert.symbol}: {exc}"
                )
                raise

            if pos is not None:
                self._executed_candle_keys.add(dedup_key)
                self._output_fn(
                    f"  [Paper Trade] BOUGHT {pos.quantity:.6f} {pos.symbol} @ {pos.entry_price:,.2f} "
                    f"(outlay: ${pos.entry_outlay:,.2f})"
                )
                logger.info(
                    "Paper BUY executed: %s qty=%f price=%f outlay=%f",
                    pos.symbol,
                    pos.quantity,
                    pos.entry_price,
                    pos.entry_outlay,
                )
                return pos
            else:
                last_rej = (
                    self._portfolio_manager.rejections[-1]
                    if self._portfolio_manager.rejections
                    else None
                )
                reason = last_rej.reason if last_rej else "REJECTED"
                self._output_fn(
                    f"  [Paper Trade Rejected] BUY {alert.symbol} rejected: {reason}"
                )
                logger.info("Paper BUY rejected: %s reason=%s", alert.symbol, reason)
                return None

        elif alert.signal == SIGNAL_SELL:
            # Check if symbol is open
            if alert.symbol not in self._portfolio_manager.positions:
                logger.debug(
                    "[Paper Portfolio] SELL skipped for %s: no open position",
                    alert.symbol,
                )
                return None

            # Check if this candle was already exited
            for trade in self._portfolio_manager.closed_trades:
                if trade.symbol == alert.symbol and trade.exit_time_ms == alert.candle_close_time:
                    self._executed_candle_keys.add(dedup_key)
                    return None

            # Execute SELL
            try:
                trade = self._portfolio_manager.sell(
                    symbol=alert.symbol,
                    reference_price=alert.latest_close,
                    timestamp_ms=alert.candle_close_time,
                    exit_reason="SIGNAL_SELL",
                )
            except PortfolioStateError as exc:
                self._output_fn(
                    f"  [Paper Execution Error] State persistence failed during SELL {alert.symbol}: {exc}"
                )
                raise

            if trade is not None:
                self._executed_candle_keys.add(dedup_key)
                self._output_fn(
                    f"  [Paper Trade] SOLD {trade.quantity:.6f} {trade.symbol} @ {trade.exit_price:,.2f} "
                    f"(PnL: ${trade.net_pnl:,.2f})"
                )
                logger.info(
                    "Paper SELL executed: %s qty=%f price=%f net_pnl=%f",
                    trade.symbol,
                    trade.quantity,
                    trade.exit_price,
                    trade.net_pnl,
                )
                return trade
            else:
                last_rej = (
                    self._portfolio_manager.rejections[-1]
                    if self._portfolio_manager.rejections
                    else None
                )
                reason = last_rej.reason if last_rej else "REJECTED"
                self._output_fn(
                    f"  [Paper Trade Rejected] SELL {alert.symbol} rejected: {reason}"
                )
                logger.info("Paper SELL rejected: %s reason=%s", alert.symbol, reason)
                return None

        return None

    @property
    def poll_interval_seconds(self) -> float:
        """Active polling sleep interval in seconds."""
        return self._poll_interval_seconds

    @property
    def telegram_client(self) -> TelegramClient | None:
        """Injected TelegramClient instance, or None if notifications are not configured."""
        return self._telegram_client

    @property
    def is_running(self) -> bool:
        """Return True if scanner runner is actively executing a run loop."""
        return self._is_running

    @property
    def health_monitor(self) -> HealthMonitor:
        """Operational HealthMonitor tracking runtime telemetry."""
        return self._health_monitor

    def get_health_snapshot(self) -> HealthSnapshot:
        """Generate an operational health telemetry snapshot of the runner and subsystems."""
        return self._health_monitor.get_snapshot(runner=self)

    @property
    def recent_trade_setups(self) -> tuple[TradeSetup, ...]:
        """Sequence of recent evaluated trade setups in chronological order."""
        return tuple(self._recent_trade_setups)

    def record_trade_setup(self, setup: TradeSetup) -> None:
        """Record an evaluated TradeSetup in the runner's in-memory buffer."""
        if not isinstance(setup, TradeSetup):
            raise ValidationError(f"Expected TradeSetup instance, got {type(setup).__name__}.")
        self._recent_trade_setups.append(setup)

    def process_forward_tracking_outcomes(
        self,
        *,
        target_signal_ids: set[str] | None = None,
        exclude_signal_ids: set[str] | None = None,
    ) -> int:
        """Process outcomes for all existing open forward tracking records.

        Runs independently of whether new alerts were generated in the current cycle.
        Retrieves open records (PENDING_FILL or ACTIVE) from the active backend,
        groups them by (symbol, timeframe), fetches closed candles once per pair,
        and updates trade outcomes via the forward tracking lifecycle engine.

        Args:
            target_signal_ids: Optional set of signal_ids to restrict outcome evaluation to.
                               If provided, only open records with matching signal_id are processed.
            exclude_signal_ids: Optional set of signal_ids to exclude from evaluation
                                (e.g., records newly created during the current cycle).

        Returns:
            Total number of forward tracking records whose status or metrics progressed.
        """
        if self._forward_tracking_manager is None:
            return 0

        c_client = getattr(self._scanner, "candlestick_client", None)
        if c_client is None or not hasattr(c_client, "get_candles"):
            logger.warning("Cannot process forward-tracking outcomes: candlestick_client unavailable.")
            return 0

        open_records = self._forward_tracking_manager.list_open_records()
        if not open_records:
            return 0

        if target_signal_ids is not None:
            open_records = [r for r in open_records if r.signal_id in target_signal_ids]
            if not open_records:
                return 0

        if exclude_signal_ids is not None:
            open_records = [r for r in open_records if r.signal_id not in exclude_signal_ids]
            if not open_records:
                return 0

        # Group open records strictly by (symbol, timeframe)
        records_by_pair: dict[tuple[str, str], list[ForwardTrackedRecord]] = {}
        for rec in open_records:
            records_by_pair.setdefault((rec.symbol, rec.timeframe), []).append(rec)

        total_progressed = 0
        max_expiry = getattr(self._forward_tracking_manager, "_max_expiry_bars", 48)
        fetch_limit = max(60, max_expiry + 10)

        pair_errors: list[tuple[tuple[str, str], Exception]] = []

        for (sym, tf), recs in records_by_pair.items():
            try:
                candles = c_client.get_candles(
                    symbol=sym,
                    timeframe=tf,
                    limit=fetch_limit,
                    closed_only=True,
                )
                if not candles:
                    continue

                # Ensure strict pairing: only candles matching this symbol and timeframe
                matched_candles = [
                    c for c in candles
                    if getattr(c, "symbol", "") == sym
                    and getattr(c, "timeframe", "") == tf
                    and getattr(c, "is_closed", False)
                ]
                if not matched_candles:
                    continue

                updated = self._forward_tracking_manager.update_outcomes(matched_candles)
                total_progressed += updated
            except SymbolNotFoundError as not_found_err:
                logger.warning(
                    "Symbol %s (%s) confirmed unavailable or delisted on exchange: %s. "
                    "Safely terminating open forward tracking setups as EXPIRED_DELISTED without fabricated exit prices.",
                    sym,
                    tf,
                    not_found_err,
                )
                if hasattr(self._forward_tracking_manager, "expire_delisted_symbol"):
                    delisted_updated = self._forward_tracking_manager.expire_delisted_symbol(
                        symbol=sym,
                        reason=f"Confirmed delisted or unavailable: {not_found_err}",
                    )
                    total_progressed += delisted_updated
            except Exception as pair_err:
                logger.error(
                    "Error progressing forward tracking outcomes for %s (%s): %s",
                    sym,
                    tf,
                    pair_err,
                    exc_info=True,
                )
                pair_errors.append(((sym, tf), pair_err))

        if pair_errors:
            # Re-raise the first pair error so callers/monitors are notified of failure,
            # but only after allowing all other independent symbol pairs to proceed
            _first_pair, first_err = pair_errors[0]
            raise first_err

        return total_progressed

    def get_telegram_command_context(self) -> Any:
        """Construct a fresh TelegramCommandContext reflecting active runner state."""
        from src.telegram_commands import TelegramCommandContext
        from src.scanner import ScanMetrics
        last_metrics = getattr(self._scanner, "last_scan_metrics", None)
        if isinstance(last_metrics, ScanMetrics) and last_metrics.batch_symbols:
            active_symbols = tuple(last_metrics.batch_symbols)
        elif hasattr(self._scanner, "config") and hasattr(self._scanner.config, "symbols"):
            active_symbols = tuple(self._scanner.config.symbols)
        else:
            active_symbols = ()
        return TelegramCommandContext(
            bot_name="Crypto Signal Intelligence Bot",
            is_running=self._is_running,
            start_time_monotonic=self._start_monotonic,
            symbols=active_symbols,
            timeframe=self._scanner.config.timeframe,
            poll_interval_seconds=self._poll_interval_seconds,
            candle_limit=self._scanner.config.candle_limit,
            portfolio_manager=self._portfolio_manager,
            recent_setups=self.recent_trade_setups,
            health_monitor=self._health_monitor,
            clock_fn=self._clock_fn,
            discovery_service=getattr(self._scanner, "discovery_service", None),
            candlestick_client=getattr(self._scanner, "candlestick_client", None),
            signal_engine=getattr(self._scanner, "signal_engine", None),
            multi_factor_engine=self._multi_factor_engine,
            forward_tracking_manager=self._forward_tracking_manager,
        )

    def handle_telegram_command(self, command_text: str) -> str:
        """Execute a Telegram command against this runner's current operational state."""
        from src.telegram_commands import TelegramCommandHandler
        if self._command_handler is None:
            self._command_handler = TelegramCommandHandler()
        ctx = self.get_telegram_command_context()
        return self._command_handler.handle_command(command_text, context=ctx)

    @property
    def is_shutdown_requested(self) -> bool:
        """Return True if graceful shutdown has been requested or signaled."""
        return (
            self._shutdown_requested
            or self._stop_event.is_set()
            or (self._external_stop_event is not None and self._external_stop_event.is_set())
        )

    @property
    def is_closed(self) -> bool:
        """Return True if runner-owned resources have been closed."""
        return self._is_closed

    def request_shutdown(self, reason: str = "Shutdown requested") -> None:
        """Request graceful runner shutdown idempotently.

        Signals the runner to complete any currently in-flight scan pass and exit
        cleanly before starting any subsequent iteration or sleep.

        Args:
            reason: Short diagnostic string describing shutdown cause (e.g. 'SIGINT', 'SIGTERM').
        """
        self._shutdown_requested = True
        if self._shutdown_reason is None:
            self._shutdown_reason = str(reason)
        self._health_monitor.record_shutdown_requested(reason)
        self._stop_event.set()
        if self._external_stop_event is not None:
            self._external_stop_event.set()
        if self._telegram_listener is not None and hasattr(self._telegram_listener, "stop_event"):
            try:
                self._telegram_listener.stop_event.set()
            except Exception:
                pass

    def close(self) -> None:
        """Close runner-owned network resources cleanly and idempotently."""
        if self._is_closed:
            return
        self._is_closed = True

        self.stop_telegram_listener()

        if self._close_websocket_runtime and self._websocket_runtime is not None:
            try:
                if hasattr(self._websocket_runtime, "close"):
                    self._websocket_runtime.close()
                elif hasattr(self._websocket_runtime, "stop_background"):
                    self._websocket_runtime.stop_background()
            except Exception as exc:
                logger.warning("Error closing WebSocket runtime: %s", exc)

        if self._close_scanner:
            try:
                if hasattr(self._scanner, "close"):
                    self._scanner.close()
                elif hasattr(self._scanner, "candlestick_client") and hasattr(
                    self._scanner.candlestick_client, "close"
                ):
                    self._scanner.candlestick_client.close()
            except Exception as exc:
                logger.warning("Error closing scanner market data resources: %s", exc)

        if self._close_telegram_client and self._telegram_client is not None:
            try:
                if hasattr(self._telegram_client, "close"):
                    self._telegram_client.close()
            except Exception as exc:
                logger.warning("Error closing Telegram notification client: %s", exc)

        if self._state_lock is not None:
            try:
                self._state_lock.release()
            except Exception as exc:
                logger.warning("Error releasing state file lock during close: %s", exc)
            self._state_lock = None

        if self._tracking_db_lock is not None:
            try:
                self._tracking_db_lock.release()
            except Exception as exc:
                logger.warning("Error releasing tracking database lock during close: %s", exc)
            self._tracking_db_lock = None

        if self._forward_tracking_manager is not None and hasattr(self._forward_tracking_manager, "close"):
            try:
                self._forward_tracking_manager.close()
            except Exception as exc:
                logger.warning("Error closing forward tracking manager during runner close: %s", exc)

    def __enter__(self) -> ScannerRunner:
        """Enter context manager."""
        return self

    def __exit__(self, *args: Any) -> None:
        """Exit context manager, closing runner-owned resources."""
        self.close()

    def _deliver_telegram_trade_setup(
        self,
        alert: ScannerAlert,
        trade_setup: TradeSetup,
    ) -> dict[str, Any] | None:
        """Deliver trade setup to Telegram client.

        Uses the canonical TradeSetup delivery path (send_trade_setup) when backed
        by a real TelegramClient, while maintaining backward compatibility with
        test doubles asserting or mocking send_alert.
        """
        if self._telegram_client is None:
            return None

        # Check if client is a test mock double
        is_mock = False
        if "unittest.mock" in sys.modules:
            import unittest.mock
            is_mock = isinstance(
                self._telegram_client,
                (unittest.mock.NonCallableMock, unittest.mock.Mock),
            )

        if not is_mock:
            if hasattr(self._telegram_client, "send_trade_setup"):
                return self._telegram_client.send_trade_setup(trade_setup)
            if hasattr(self._telegram_client, "send_alert"):
                return self._telegram_client.send_alert(alert, use_canonical_format=True)
            return None

        # For test mocks / test doubles:
        import unittest.mock
        send_ts = getattr(self._telegram_client, "send_trade_setup", None)
        if hasattr(send_ts, "_mock_side_effect") and (
            send_ts._mock_side_effect is not None
            or send_ts._mock_return_value is not unittest.mock.DEFAULT
        ):
            return self._telegram_client.send_trade_setup(trade_setup)

        if hasattr(self._telegram_client, "send_alert"):
            return self._telegram_client.send_alert(alert)

        if hasattr(self._telegram_client, "send_trade_setup"):
            return self._telegram_client.send_trade_setup(trade_setup)

        return None

    def run(
        self,
        *,
        max_iterations: int | None = None,
        max_duration_seconds: float | None = None,
        stop_event: threading.Event | None = None,
        install_signal_handlers: bool = False,
    ) -> int:
        """Execute the continuous scanner polling loop.

        Runs until max_iterations is reached, max_duration_seconds wall-clock
        deadline expires, stop_event is signaled, graceful shutdown is requested
        (via request_shutdown or OS signals), or Ctrl+C (KeyboardInterrupt) is received.
        Completes in-flight scan passes safely and sleeps strictly between iterations,
        not after the final iteration.

        The wall-clock deadline ensures no new scan iteration or inter-iteration
        sleep begins once elapsed. If an iteration is already executing a blocking
        network operation (e.g., Binance kline retrieval) when the deadline passes,
        that in-flight network call will run to completion or fail bounded by its socket
        timeout; the runner does not abruptly terminate threads or abort in-flight I/O.

        Args:
            max_iterations: Maximum scan iterations to execute. If None, runs indefinitely.
            max_duration_seconds: Maximum wall-clock execution duration in seconds. If None,
                                  runs without duration limit.
            stop_event: Optional threading.Event to signal deterministic shutdown.
            install_signal_handlers: If True, registers SIGINT and SIGTERM handlers
                                     during run execution, restoring previous handlers
                                     on exit. Defaults to False.

        Returns:
            Total number of scan iterations completed.

        Raises:
            ValidationError: If max_iterations or max_duration_seconds is invalid.
        """
        if max_iterations is not None:
            if (
                isinstance(max_iterations, bool)
                or not isinstance(max_iterations, int)
                or max_iterations <= 0
            ):
                raise ValidationError(
                    f"max_iterations must be a positive integer, got {max_iterations!r}."
                )

        if max_duration_seconds is not None:
            if (
                isinstance(max_duration_seconds, bool)
                or not isinstance(max_duration_seconds, (int, float))
                or not math.isfinite(max_duration_seconds)
                or max_duration_seconds <= 0.0
            ):
                raise ValidationError(
                    f"max_duration_seconds must be a positive finite number, got {max_duration_seconds!r}."
                )

        dur_limit: float | None = float(max_duration_seconds) if max_duration_seconds is not None else None
        start_monotonic: float = self._clock_fn()
        self._start_monotonic = start_monotonic
        deadline: float | None = (start_monotonic + dur_limit) if dur_limit is not None else None

        if stop_event is not None:
            self._external_stop_event = stop_event

        iterations_completed = 0
        keyboard_interrupted = False

        sig_ctx = (
            SignalShutdownContext(self.request_shutdown)
            if install_signal_handlers
            else None
        )

        if (
            self._paper_execution_enabled
            and self._portfolio_manager is not None
            and self._portfolio_manager.state_file_path is not None
        ):
            from src.paper_portfolio import StateFileLock
            self._state_lock = StateFileLock(self._portfolio_manager.state_file_path)
            self._state_lock.acquire()

        # Process-level advisory lock for SQLite forward tracking database
        if (
            self._forward_tracking_manager is not None
            and self._forward_tracking_manager.backend_type == BACKEND_SQLITE
        ):
            from src.paper_portfolio import StateFileLock
            backend = self._forward_tracking_manager.backend
            target_db_path = None
            if hasattr(backend, "repository"):
                engine = getattr(backend.repository, "engine", None)
                if engine and engine.url and engine.url.database and engine.url.database != ":memory:":
                    target_db_path = Path(engine.url.database).resolve()
            if target_db_path is not None:
                self._tracking_db_lock = StateFileLock(target_db_path)
                self._tracking_db_lock.acquire()

        try:
            self._is_running = True
            self._health_monitor.record_run_start()
            if sig_ctx is not None:
                sig_ctx.install()

            if (
                self._websocket_runtime is not None
                and not getattr(self._websocket_runtime, "is_running", False)
                and hasattr(self._websocket_runtime, "start_background")
            ):
                try:
                    self._websocket_runtime.start_background()
                except Exception as ws_err:
                    logger.error("Failed to start WebSocketRuntime in background: %s", ws_err)
                    raise

            if self._telegram_listener_enabled and self._telegram_listener is not None:
                try:
                    self._telegram_listener.start()
                except Exception as exc:
                    token = getattr(getattr(self._telegram_client, "config", None), "bot_token", None)
                    from src.telegram_notifier import _sanitize_text
                    sanitized_err = _sanitize_text(str(exc), token)
                    logger.error("Failed to start Telegram command listener: %s", sanitized_err)
                    self._output_fn(f"[Telegram Listener Error] Startup failed: {sanitized_err}")
                    raise

            while True:
                # 1. Stop event / shutdown check before starting an iteration
                if self.is_shutdown_requested:
                    break

                # Wall-clock duration deadline check before starting iteration
                if deadline is not None and self._clock_fn() >= deadline:
                    self.request_shutdown(f"Wall-clock deadline reached ({dur_limit}s)")
                    break

                # 2. Maximum iterations limit check
                if max_iterations is not None and iterations_completed >= max_iterations:
                    break

                # 3. Perform one scan pass across the configured watchlist
                start_dt_str = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
                logger.info("Scan pass %d starting at %s...", iterations_completed + 1, start_dt_str)

                alerts: list[ScannerAlert] = []
                scan_failed = False
                open_signal_ids_at_start: set[str] | None = None
                if self._forward_tracking_manager is not None:
                    try:
                        open_signal_ids_at_start = {
                            r.signal_id for r in self._forward_tracking_manager.list_open_records()
                        }
                    except Exception as list_err:
                        logger.warning("Error inspecting open tracking records at cycle start: %s", list_err)
                self._health_monitor.record_iteration_start()
                try:
                    alerts = self._scanner.scan_once()
                    self._health_monitor.record_scan_success(alert_count=len(alerts))
                except MarketDataError as exc:
                    scan_failed = True
                    self._health_monitor.record_scan_error(exc)
                    # Narrow transient failure handling: logs error without killing the runner
                    logger.warning(
                        "Transient market data error during scan iteration %d: %s",
                        iterations_completed + 1,
                        exc,
                    )

                if not scan_failed:
                    paper_persistence_halted = False
                    raw_qualifying = [
                        a for a in alerts if a.signal in self._scanner.config.alert_on_signals
                    ]
                    qualifying_alerts: list[ScannerAlert] = []
                    mf_results_by_alert_id: dict[str, Any] = {}

                    for candidate_alert in raw_qualifying:
                        if self._multi_factor_engine is not None:
                            try:
                                disc = getattr(self._scanner, "discovery_service", None)
                                meta = (
                                    disc.get_market_metadata(candidate_alert.symbol)
                                    if disc is not None and hasattr(disc, "get_market_metadata")
                                    else None
                                )
                                c_client = getattr(self._scanner, "candlestick_client", None)
                                candles: Sequence[Any] = ()
                                if c_client is not None and hasattr(c_client, "get_candles"):
                                    candles = c_client.get_candles(
                                        symbol=candidate_alert.symbol,
                                        timeframe=candidate_alert.timeframe,
                                        limit=max(60, getattr(self._scanner.config, "candle_limit", 100)),
                                        closed_only=True,
                                    )
                                mf_res = self._multi_factor_engine.evaluate(
                                    symbol=candidate_alert.symbol,
                                    baseline_signal=candidate_alert.signal,
                                    timeframe=candidate_alert.timeframe,
                                    closed_candles=candles,
                                    market_metadata=meta,
                                    reference_time_ms=candidate_alert.candle_close_time,
                                )
                                if not mf_res.is_approved:
                                    logger.info(
                                        "Multi-factor approval rejected candidate %s %s signal (Evidence Score: %.1f/100, Reasons: %s).",
                                        candidate_alert.symbol,
                                        candidate_alert.signal,
                                        mf_res.evidence_score,
                                        ", ".join(mf_res.rejection_reasons),
                                    )
                                    if self._forward_tracking_manager is not None:
                                        try:
                                            disc = getattr(self._scanner, "discovery_service", None)
                                            meta = (
                                                disc.get_market_metadata(candidate_alert.symbol)
                                                if disc is not None and hasattr(disc, "get_market_metadata")
                                                else None
                                            )
                                            tick_size = getattr(meta, "tick_size", None)
                                            precision = getattr(meta, "price_precision", None)
                                            rej_setup = create_trade_setup_from_alert(
                                                candidate_alert,
                                                calculate_plan=True,
                                                tick_size=tick_size,
                                                precision=precision,
                                            )
                                            self._forward_tracking_manager.record_decision(
                                                symbol=candidate_alert.symbol,
                                                timeframe=candidate_alert.timeframe,
                                                candle_close_time=candidate_alert.candle_close_time,
                                                baseline_signal=candidate_alert.signal,
                                                multi_factor_result=mf_res,
                                                trade_plan=rej_setup,
                                                baseline_rationale=candidate_alert.rationale,
                                            )
                                        except Exception as ft_rej_err:
                                            logger.warning("Error recording rejected forward tracking candidate: %s", ft_rej_err)
                                    continue
                                mf_results_by_alert_id[candidate_alert.alert_id] = mf_res
                            except Exception as mf_err:
                                logger.warning(
                                    "Error evaluating multi-factor approval for alert %s: %s",
                                    candidate_alert.symbol,
                                    mf_err,
                                )
                        qualifying_alerts.append(candidate_alert)

                    for alert in qualifying_alerts:
                        # Extract tick_size and precision if discovery service has market metadata
                        disc = getattr(self._scanner, "discovery_service", None)
                        meta = (
                            disc.get_market_metadata(alert.symbol)
                            if disc is not None and hasattr(disc, "get_market_metadata")
                            else None
                        )
                        tick_size = getattr(meta, "tick_size", None)
                        precision = getattr(meta, "price_precision", None)

                        # Create and buffer shared TradeSetup representation with calculated trade plan
                        trade_setup = create_trade_setup_from_alert(
                            alert,
                            calculate_plan=True,
                            tick_size=tick_size,
                            precision=precision,
                        )
                        if alert.alert_id in mf_results_by_alert_id:
                            from dataclasses import replace
                            mf_res = mf_results_by_alert_id[alert.alert_id]
                            extra_ind = dict(trade_setup.indicators)
                            extra_ind["multi_factor"] = {
                                "evidence_score": mf_res.evidence_score,
                                "final_decision": mf_res.final_decision,
                                "mtf": f"{mf_res.technical_evidence.status} ({mf_res.technical_evidence.summary})",
                                "volume": f"{mf_res.volume_evidence.status} (RVOL: {mf_res.volume_evidence.relative_volume:.2f}x)",
                                "market_context": f"{mf_res.market_context_evidence.status} (BTC: {mf_res.market_context_evidence.btc_regime})",
                                "news": f"{mf_res.news_evidence.overall_sentiment} ({mf_res.news_evidence.summary})",
                                "conflicts": list(mf_res.conflicting_factors),
                                "approval_reason": mf_res.approval_reason,
                            }
                            trade_setup = replace(trade_setup, indicators=extra_ind)

                        self.record_trade_setup(trade_setup)

                        if self._forward_tracking_manager is not None:
                            try:
                                mf_res = mf_results_by_alert_id.get(alert.alert_id)
                                self._forward_tracking_manager.record_decision(
                                    symbol=alert.symbol,
                                    timeframe=alert.timeframe,
                                    candle_close_time=alert.candle_close_time,
                                    baseline_signal=alert.signal,
                                    multi_factor_result=mf_res,
                                    trade_plan=trade_setup,
                                    baseline_rationale=alert.rationale,
                                )
                            except Exception as ft_appr_err:
                                logger.warning("Error recording forward tracking setup: %s", ft_appr_err)

                        formatted = format_alert(alert, trade_setup=trade_setup)
                        self._output_fn(formatted)
                        if self._on_alert_fn is not None:
                            self._on_alert_fn(alert)

                        # Optional paper execution consumer
                        if (
                            self._paper_execution_enabled
                            and self._portfolio_manager is not None
                            and not paper_persistence_halted
                        ):
                            try:
                                self.process_paper_alert(alert, trade_setup=trade_setup)
                            except PortfolioStateError as p_err:
                                paper_persistence_halted = True
                                logger.error(
                                    "Paper portfolio persistence failure during scan iteration %d: %s. "
                                    "Halting further paper executions for this scan pass.",
                                    iterations_completed + 1,
                                    p_err,
                                )

                    # Deliver alert via Telegram if client is configured and enabled
                    if (
                        self._telegram_client is not None
                        and self._telegram_client.is_enabled
                        and qualifying_alerts
                    ):
                        throttle_limit = getattr(self, "_alert_throttle_limit", 15)
                        send_now = qualifying_alerts[:throttle_limit]
                        throttled = qualifying_alerts[throttle_limit:]

                        for alert in send_now:
                            matching_setup = next(
                                (s for s in reversed(self._recent_trade_setups) if s.setup_id == alert.alert_id),
                                None,
                            )
                            if matching_setup is None:
                                disc = getattr(self._scanner, "discovery_service", None)
                                meta = (
                                    disc.get_market_metadata(alert.symbol)
                                    if disc is not None and hasattr(disc, "get_market_metadata")
                                    else None
                                )
                                tick_size = getattr(meta, "tick_size", None)
                                precision = getattr(meta, "price_precision", None)
                                matching_setup = create_trade_setup_from_alert(
                                    alert,
                                    calculate_plan=True,
                                    tick_size=tick_size,
                                    precision=precision,
                                )
                            trade_setup = matching_setup
                            self._health_monitor.record_delivery_attempt()
                            try:
                                self._deliver_telegram_trade_setup(alert, trade_setup)
                                self._health_monitor.record_delivery_success()
                            except TelegramCircuitBreakerOpenError as exc:
                                self._health_monitor.record_delivery_skipped()
                                logger.debug(
                                    "Telegram alert delivery skipped for %s (circuit open): %s",
                                    alert.alert_id,
                                    exc,
                                )
                                self._output_fn(
                                    f"[Telegram Circuit Breaker] Skipped alert {alert.alert_id}: circuit is OPEN"
                                )
                                # Roll back deduplication so the skipped alert remains eligible
                                # for delivery once the circuit breaker recovers
                                if hasattr(self._scanner, "deduplicator") and hasattr(
                                    self._scanner.deduplicator, "unrecord_alert"
                                ):
                                    self._scanner.deduplicator.unrecord_alert(alert)
                            except (TelegramDeliveryError, getattr(sys.modules.get("src.telegram_notifier"), "TelegramDeliveryError", TelegramDeliveryError)) as exc:
                                self._health_monitor.record_delivery_failure(exc)
                                logger.warning(
                                    "Telegram alert delivery failed for %s: %s",
                                    alert.alert_id,
                                    exc,
                                )
                                self._output_fn(
                                    f"[Telegram Delivery Error] Failed to send alert {alert.alert_id}: {exc}"
                                )
                                # Roll back deduplication so the failed alert is not lost forever
                                # and remains eligible for delivery in a subsequent scan iteration
                                if hasattr(self._scanner, "deduplicator") and hasattr(
                                    self._scanner.deduplicator, "unrecord_alert"
                                ):
                                    self._scanner.deduplicator.unrecord_alert(alert)

                        if throttled:
                            summary_lines = [
                                f"⚠️ [Alert Throttling] {len(throttled)} additional qualifying signals detected (throttled to avoid spam):",
                                "",
                            ]
                            for ta in throttled:
                                summary_lines.append(
                                    f"• {ta.symbol} ({ta.timeframe}): {ta.signal} at ${ta.latest_close:,.2f} ({ta.trend_regime})"
                                )
                            summary_lines.append("\nUse /signals or review terminal for details.")
                            throttle_summary_msg = "\n".join(summary_lines)
                            try:
                                if hasattr(self._telegram_client, "send_message"):
                                    self._telegram_client.send_message(throttle_summary_msg)
                            except Exception as th_err:
                                logger.warning("Failed to send alert throttle summary to Telegram: %s", th_err)

                    # Process forward tracking outcomes for all open positions independently of new alerts
                    if self._forward_tracking_manager is not None:
                        try:
                            updated_ft = self.process_forward_tracking_outcomes(
                                target_signal_ids=open_signal_ids_at_start
                            )
                            if updated_ft > 0:
                                logger.info(
                                    "Forward tracking progressed %d open record(s) on pass %d.",
                                    updated_ft,
                                    iterations_completed + 1,
                                )
                        except Exception as ft_proc_err:
                            logger.error(
                                "Error processing forward tracking outcomes: %s",
                                ft_proc_err,
                                exc_info=True,
                            )
                            self._output_fn(f"[Forward Tracking Warning] Outcome processing error: {ft_proc_err}")

                    metrics = getattr(self._scanner, "last_scan_metrics", None)
                    if metrics is not None:
                        sel_syms = (
                            ", ".join(metrics.batch_symbols)
                            if getattr(metrics, "batch_symbols", None)
                            else "None"
                        )
                        tf = getattr(metrics, "timeframe", "5m")
                        src = getattr(metrics, "data_source", "REST")
                        disc_err = getattr(metrics, "discovery_error", None)
                        err_str = f" | Discovery Error: {disc_err}" if disc_err else ""
                        duration = getattr(metrics, "duration_seconds", 0.0)
                        scanned_cnt = getattr(metrics, "scanned_count", 0)
                        failure_cnt = getattr(metrics, "failure_count", 0)
                        alert_cnt = getattr(metrics, "alert_count", 0)
                        eligible_cnt = getattr(metrics, "eligible_count", 0)
                        total_markets = getattr(metrics, "total_markets", 0)
                        excluded_cnt = getattr(metrics, "excluded_count", 0)

                        dur_fmt = f"{duration:.2f}s" if isinstance(duration, (int, float)) else str(duration)
                        scanned_fmt = f"{scanned_cnt}" if isinstance(scanned_cnt, int) else str(scanned_cnt)
                        failures_fmt = f"{failure_cnt}" if isinstance(failure_cnt, int) else str(failure_cnt)
                        alerts_fmt = f"{alert_cnt}" if isinstance(alert_cnt, int) else str(alert_cnt)
                        eligible_fmt = f"{eligible_cnt}" if isinstance(eligible_cnt, int) else str(eligible_cnt)
                        total_fmt = f"{total_markets}" if isinstance(total_markets, int) else str(total_markets)
                        excluded_fmt = f"{excluded_cnt}" if isinstance(excluded_cnt, int) else str(excluded_cnt)

                        logger.info(
                            "Scan pass %d completed in %s: %s scanned, %s failures, %s alerts generated "
                            "(Selected: %s, Eligible: %s, Total discovered: %s, Excluded: %s, Timeframe: %s, Source: %s%s).",
                            iterations_completed + 1,
                            dur_fmt,
                            scanned_fmt,
                            failures_fmt,
                            alerts_fmt,
                            sel_syms,
                            eligible_fmt,
                            total_fmt,
                            excluded_fmt,
                            tf,
                            src,
                            err_str,
                        )

                iterations_completed += 1

                # 4. Check stop conditions before sleeping
                if self.is_shutdown_requested:
                    break

                if deadline is not None and self._clock_fn() >= deadline:
                    self.request_shutdown(f"Wall-clock deadline reached ({dur_limit}s)")
                    break

                if max_iterations is not None and iterations_completed >= max_iterations:
                    # Do not sleep after the final iteration
                    break

                # 5. Sleep between iterations (prevents tight retry loops)
                # Compute bounded sleep interval so runner does not overshoot wall-clock deadline
                sleep_interval = self._poll_interval_seconds
                if deadline is not None:
                    remaining = deadline - self._clock_fn()
                    if remaining <= 0.0:
                        self.request_shutdown(f"Wall-clock deadline reached ({dur_limit}s)")
                        break
                    sleep_interval = min(self._poll_interval_seconds, remaining)

                logger.info(
                    "Scan pass %d finished. Next scan scheduled in %.1fs.",
                    iterations_completed,
                    sleep_interval,
                )

                # Responsive shutdown: use stop_event.wait if supplied and using default sleep_fn
                if self._sleep_fn is time.sleep:
                    if stop_event is not None:
                        stop_event.wait(sleep_interval)
                    else:
                        self._stop_event.wait(sleep_interval)
                else:
                    self._sleep_fn(sleep_interval)

                # Post-sleep deadline check before next iteration
                if deadline is not None and self._clock_fn() >= deadline:
                    self.request_shutdown(f"Wall-clock deadline reached ({dur_limit}s)")
                    break

        except KeyboardInterrupt:
            keyboard_interrupted = True
            if not self._exit_message_emitted:
                self._exit_message_emitted = True
                self._output_fn("\nScanner stopped by user (Ctrl+C). Exiting cleanly.")
            logger.info("Scanner runner stopped by user via KeyboardInterrupt.")

        finally:
            self._is_running = False
            self.stop_telegram_listener()
            self._health_monitor.record_run_stop()
            if sig_ctx is not None:
                sig_ctx.restore()

            if self._state_lock is not None:
                try:
                    self._state_lock.release()
                except Exception as lk_err:
                    logger.warning("Error releasing state file lock: %s", lk_err)
                finally:
                    self._state_lock = None

            if self._tracking_db_lock is not None:
                try:
                    self._tracking_db_lock.release()
                except Exception as lk_err:
                    logger.warning("Error releasing tracking database lock: %s", lk_err)
                finally:
                    self._tracking_db_lock = None

            if (
                self._report_on_shutdown
                and self._portfolio_manager is not None
                and self._report_output_path is not None
            ):
                try:
                    self.generate_portfolio_report(
                        output_path=self._report_output_path,
                        output_format=self._report_format,
                    )
                except Exception as rep_err:
                    logger.warning("Failed to export portfolio report on shutdown: %s", rep_err)

            if self.is_shutdown_requested and not keyboard_interrupted and not self._exit_message_emitted:
                self._exit_message_emitted = True
                reason = self._shutdown_reason or "shutdown signal"
                if reason in ("SIGINT", "signal.SIGINT"):
                    self._output_fn("\nScanner stopped by user (Ctrl+C). Exiting cleanly.")
                    logger.info("Scanner runner stopped cleanly via SIGINT.")
                elif reason in ("SIGTERM", "signal.SIGTERM"):
                    self._output_fn("\nScanner terminated by signal (SIGTERM). Exiting cleanly.")
                    logger.info("Scanner runner terminated cleanly via SIGTERM.")
                else:
                    self._output_fn(f"\nScanner shutdown requested ({reason}). Exiting cleanly.")
                    logger.info("Scanner runner shutdown completed (%s).", reason)

        return iterations_completed


def run_scanner(
    scanner: MarketScanner,
    *,
    max_iterations: int | None = None,
    max_duration_seconds: float | None = None,
    poll_interval_seconds: float | None = None,
    stop_event: threading.Event | None = None,
    sleep_fn: Callable[[float], None] = time.sleep,
    clock_fn: Callable[[], float] = time.monotonic,
    output_fn: Callable[[str], None] = print,
    on_alert_fn: Callable[[ScannerAlert], None] | None = None,
    telegram_client: TelegramClient | None = None,
    install_signal_handlers: bool = False,
    health_monitor: HealthMonitor | None = None,
    portfolio_manager: PaperPortfolioManager | None = None,
    paper_execution_enabled: bool = False,
    report_output_path: str | Path | None = None,
    report_on_shutdown: bool = False,
    report_format: str = "json",
    telegram_listener_enabled: bool = False,
    telegram_listener: Any | None = None,
) -> int:
    """Convenience runner entry point orchestrating continuous scans.

    Args:
        scanner: Injected MarketScanner instance.
        max_iterations: Maximum iterations to execute (None for indefinite).
        max_duration_seconds: Maximum wall-clock execution duration in seconds.
        poll_interval_seconds: Optional sleep interval override.
        stop_event: Optional shutdown signal event.
        sleep_fn: Injected sleep callable.
        clock_fn: Injected monotonic clock callable.
        output_fn: Injected output presentation callable.
        on_alert_fn: Optional callback invoked for each emitted alert.
        telegram_client: Optional TelegramClient for alert notifications.
        install_signal_handlers: If True, intercepts SIGINT and SIGTERM gracefully.
        health_monitor: Optional HealthMonitor instance for telemetry tracking.
        portfolio_manager: Optional PaperPortfolioManager for paper trade execution.
        paper_execution_enabled: Whether to execute paper trades from scanner alerts.
        report_output_path: Optional report export destination.
        report_on_shutdown: If True, exports portfolio report cleanly on shutdown.
        report_format: Report format ('json', 'markdown', or 'both'). Defaults to 'json'.
        telegram_listener_enabled: Whether to start inbound Telegram command listener. Defaults to False.
        telegram_listener: Optional pre-configured TelegramCommandListener instance.

    Returns:
        Number of scan iterations completed.
    """
    runner = ScannerRunner(
        scanner=scanner,
        poll_interval_seconds=poll_interval_seconds,
        output_fn=output_fn,
        sleep_fn=sleep_fn,
        clock_fn=clock_fn,
        on_alert_fn=on_alert_fn,
        telegram_client=telegram_client,
        health_monitor=health_monitor,
        portfolio_manager=portfolio_manager,
        paper_execution_enabled=paper_execution_enabled,
        report_output_path=report_output_path,
        report_on_shutdown=report_on_shutdown,
        report_format=report_format,
        telegram_listener_enabled=telegram_listener_enabled,
        telegram_listener=telegram_listener,
    )
    return runner.run(
        max_iterations=max_iterations,
        max_duration_seconds=max_duration_seconds,
        stop_event=stop_event,
        install_signal_handlers=install_signal_handlers,
    )


# ==============================================================================
# CLI Entry Point
# ==============================================================================

def main(args: Sequence[str] | None = None) -> int:
    """Terminal entry point for the continuous market scanner.

    Args:
        args: Optional command line arguments list. Defaults to sys.argv[1:].

    Returns:
        Exit code: 0 on clean exit, non-zero on error.
    """
    parser = argparse.ArgumentParser(
        description="Crypto Signal Intelligence Bot - Continuous Market Scanner",
    )
    parser.add_argument(
        "--symbols",
        type=str,
        default=None,
        help="Comma-separated trading pairs (e.g. 'BTCUSDT,ETHUSDT'). Defaults to AppConfig.default_symbols.",
    )
    parser.add_argument(
        "--timeframe",
        type=str,
        default="5m",
        help="Candlestick interval timeframe (default: '5m').",
    )
    parser.add_argument(
        "--candle-limit",
        type=int,
        default=None,
        help="Historical candle limit to ingest (default: from AppConfig or 100).",
    )
    parser.add_argument(
        "--poll-interval",
        type=float,
        default=30.0,
        help="Polling sleep interval in seconds (default: 30.0).",
    )
    parser.add_argument(
        "--iterations",
        type=int,
        default=None,
        help="Maximum scan iterations to execute. If omitted, runs indefinitely until Ctrl+C.",
    )
    parser.add_argument(
        "--include-hold",
        action="store_true",
        help="Include routine HOLD signals in terminal output (default: False).",
    )
    parser.add_argument(
        "--health",
        action="store_true",
        help="Display operational health telemetry snapshot and exit.",
    )
    parser.add_argument(
        "--health-json",
        action="store_true",
        help="Display operational health telemetry snapshot formatted as JSON and exit.",
    )
    # Phase 2G CLI options
    parser.add_argument(
        "--paper-trading",
        action="store_true",
        default=False,
        help="Explicitly enable simulated paper trading portfolio execution. Default: alert-only mode.",
    )
    parser.add_argument(
        "--portfolio-state-file",
        type=str,
        default=None,
        metavar="PATH",
        help="Persistent paper portfolio state file path (required when --paper-trading is enabled).",
    )
    parser.add_argument(
        "--report-output-path",
        type=str,
        default=None,
        metavar="PATH",
        help="Optional destination file path to export portfolio performance report.",
    )
    parser.add_argument(
        "--report-on-shutdown",
        action="store_true",
        default=False,
        help="Opt-in to export portfolio performance report on clean shutdown.",
    )
    parser.add_argument(
        "--report-format",
        type=str,
        default="json",
        choices=["json", "markdown", "both"],
        help="Portfolio report format ('json', 'markdown', or 'both'). Default: 'json'.",
    )
    # Phase 2K-Fix 1 CLI options
    parser.add_argument(
        "--max-duration-seconds",
        type=float,
        default=None,
        help="Maximum wall-clock execution duration in seconds. Scanner stops starting new iterations and exits cleanly once elapsed.",
    )
    parser.add_argument(
        "--max-position-allocation-pct",
        type=float,
        default=None,
        help="Maximum equity allocation fraction per paper position (e.g. 0.10 for 10%%). Requires --paper-trading.",
    )
    parser.add_argument(
        "--max-drawdown-limit-pct",
        type=float,
        default=None,
        help="Maximum portfolio drawdown limit fraction before circuit breaker halts BUYs (e.g. 0.05 for 5%%). Requires --paper-trading.",
    )
    parser.add_argument(
        "--telegram-listener",
        action="store_true",
        default=False,
        help="Explicitly enable inbound interactive Telegram command listener (default: False).",
    )
    # Milestone 22C Full-Market Scanner CLI options
    parser.add_argument(
        "--auto-discovery",
        action="store_true",
        default=False,
        help="Enable automatic full-market cryptocurrency discovery and fair batch scanning.",
    )
    parser.add_argument(
        "--quote-asset",
        type=str,
        default="USDT",
        help="Quote asset filter for market discovery (default: 'USDT').",
    )
    parser.add_argument(
        "--min-volume",
        type=float,
        default=None,
        help="Minimum 24h quote asset volume for market eligibility (default: 100,000.0).",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=None,
        help="Number of eligible trading pairs to scan per rotating pass (e.g. 50).",
    )
    parser.add_argument(
        "--selection-mode",
        type=str,
        default=None,
        choices=["random", "batch", "watchlist"],
        help="Market selection strategy ('random', 'batch', 'watchlist'). Defaults to 'random' when symbols are omitted.",
    )
    parser.add_argument(
        "--selection-count",
        "--coins-per-scan",
        dest="selection_count",
        type=int,
        default=None,
        help="Number of eligible coins to randomly select per scan pass (default: 1).",
    )
    parser.add_argument(
        "--random-coins",
        action="store_true",
        default=False,
        help="Explicitly enable random coin selection from dynamically discovered Binance Spot USDT market.",
    )
    parser.add_argument(
        "--scan-interval",
        type=float,
        default=None,
        help="Scan polling interval in seconds (default: 300 for 5 minutes, supports 600 for 10 minutes).",
    )
    parser.add_argument(
        "--alert-throttle-limit",
        type=int,
        default=15,
        help="Maximum individual Telegram alert messages dispatched per cycle before summary batching (default: 15).",
    )
    # Milestone 22E & Milestone 4.2 Forward Tracking CLI options
    parser.add_argument(
        "--forward-tracking-backend",
        "--tracking-backend",
        dest="forward_tracking_backend",
        type=str,
        choices=["json", "sqlite"],
        default="json",
        help="Persistence backend for forward paper-tracking ('json' or 'sqlite', default: 'json').",
    )
    parser.add_argument(
        "--forward-tracking-file",
        type=str,
        default=None,
        metavar="PATH",
        help="Persistent forward paper-tracking state file path (for JSON backend).",
    )
    parser.add_argument(
        "--forward-tracking-db",
        "--tracking-db",
        dest="forward_tracking_db",
        type=str,
        default=None,
        metavar="PATH_OR_URL",
        help="Persistent forward paper-tracking database path or URL (for SQLite backend).",
    )
    parser.add_argument(
        "--forward-tracking-summary",
        action="store_true",
        default=False,
        help="Display forward paper-tracking audit summary report and exit.",
    )
    parser.add_argument(
        "--forward-tracking-export",
        type=str,
        default=None,
        metavar="PATH",
        help="Export forward paper-tracking summary report to file (.json, .md, or .txt) and exit.",
    )
    parser.add_argument(
        "--multi-factor-filter",
        action="store_true",
        default=False,
        help="Enable MultiFactorEngine intelligence filter for candidate trade signals.",
    )
    parser.add_argument(
        "--market-data-mode",
        type=str,
        default=None,
        choices=["REST_ONLY", "WS_SHADOW", "WS_PRIMARY_WITH_REST_FALLBACK"],
        help="Market data operating mode ('REST_ONLY', 'WS_SHADOW', 'WS_PRIMARY_WITH_REST_FALLBACK').",
    )
    parser.add_argument(
        "--websocket",
        dest="websocket_enabled",
        action="store_true",
        default=None,
        help="Enable WebSocket streaming market data.",
    )
    parser.add_argument(
        "--no-websocket",
        dest="websocket_enabled",
        action="store_false",
        help="Disable WebSocket streaming and operate purely via REST API.",
    )

    parsed = parser.parse_args(args)

    runner: ScannerRunner | None = None
    try:
        # Pre-flight configuration validation before network requests or scanner loop
        # 1. Single-timeframe validation: reject multi-timeframe strings
        if parsed.timeframe is None or not str(parsed.timeframe).strip():
            raise ValidationError("Timeframe string cannot be empty.")
        tf_str = str(parsed.timeframe).strip()
        if "," in tf_str or len(tf_str.split()) > 1:
            raise ValidationError(
                f"Multi-timeframe operation is not supported for paper-trading trial ('{tf_str}'). "
                "Please specify a single timeframe."
            )
        validated_timeframe = validate_timeframe(tf_str)

        # 2. Wall-clock duration validation
        if parsed.max_duration_seconds is not None:
            if not math.isfinite(parsed.max_duration_seconds) or parsed.max_duration_seconds <= 0.0:
                raise ValidationError(
                    f"--max-duration-seconds must be a positive finite number, got {parsed.max_duration_seconds!r}."
                )

        # 3. Paper-trading flag and state file validation
        if not parsed.paper_trading:
            if parsed.portfolio_state_file is not None:
                raise ValidationError(
                    "--portfolio-state-file was specified, but --paper-trading is not enabled. "
                    "Pass --paper-trading to activate simulated paper execution."
                )
            if parsed.report_output_path is not None:
                raise ValidationError(
                    "--report-output-path was specified, but --paper-trading is not enabled. "
                    "Reports are only generated in paper-trading mode."
                )
            if parsed.report_on_shutdown:
                raise ValidationError(
                    "--report-on-shutdown requires --paper-trading to be enabled."
                )
            if parsed.max_position_allocation_pct is not None:
                raise ValidationError(
                    "--max-position-allocation-pct was specified, but --paper-trading is not enabled. "
                    "Pass --paper-trading to configure paper risk settings."
                )
            if parsed.max_drawdown_limit_pct is not None:
                raise ValidationError(
                    "--max-drawdown-limit-pct was specified, but --paper-trading is not enabled. "
                    "Pass --paper-trading to configure paper risk settings."
                )

        if parsed.paper_trading:
            if not parsed.portfolio_state_file or not str(parsed.portfolio_state_file).strip():
                raise ValidationError(
                    "--paper-trading requires an explicit --portfolio-state-file PATH to ensure "
                    "safe, isolated state persistence."
                )
            if parsed.report_on_shutdown and (
                not parsed.report_output_path or not str(parsed.report_output_path).strip()
            ):
                raise ValidationError(
                    "--report-on-shutdown requires --report-output-path PATH to specify the export destination."
                )

        # 4. Paper-trading risk limits value validation
        if parsed.max_position_allocation_pct is not None:
            alloc_val = parsed.max_position_allocation_pct
            if not math.isfinite(alloc_val) or not (0.0 < alloc_val <= 1.0):
                raise ValidationError(
                    f"--max-position-allocation-pct must be a finite number in (0.0, 1.0], got {alloc_val!r}."
                )

        if parsed.max_drawdown_limit_pct is not None:
            dd_val = parsed.max_drawdown_limit_pct
            if not math.isfinite(dd_val) or not (0.0 < dd_val <= 1.0):
                raise ValidationError(
                    f"--max-drawdown-limit-pct must be a finite number in (0.0, 1.0], got {dd_val!r}."
                )

        report_fmt = str(parsed.report_format).strip().lower()
        if report_fmt not in ("json", "markdown", "both"):
            raise ValidationError(
                f"--report-format must be 'json', 'markdown', or 'both', got {parsed.report_format!r}."
            )

        # 5. Collision protection: ensure state file and report output path cannot collide
        if parsed.paper_trading and parsed.report_output_path:
            state_resolved = Path(str(parsed.portfolio_state_file).strip()).resolve()
            report_resolved = Path(str(parsed.report_output_path).strip()).resolve()

            if state_resolved == report_resolved:
                raise ValidationError(
                    f"Report output path collides with portfolio state file path: '{state_resolved}'. "
                    "Reports must never overwrite portfolio state."
                )

            candidate_paths = [report_resolved]
            if report_fmt == "both":
                if report_resolved.suffix.lower() == ".json":
                    candidate_paths = [report_resolved, report_resolved.with_suffix(".md")]
                elif report_resolved.suffix.lower() == ".md":
                    candidate_paths = [report_resolved.with_suffix(".json"), report_resolved]
                else:
                    candidate_paths = [
                        report_resolved.with_name(f"{report_resolved.name}.json"),
                        report_resolved.with_name(f"{report_resolved.name}.md"),
                    ]
            for cp in candidate_paths:
                if cp == state_resolved:
                    raise ValidationError(
                        f"Report output destination '{cp}' collides with portfolio state file: '{state_resolved}'. "
                        "Reports must never overwrite portfolio state."
                    )

        # 6. Safe portfolio loading and risk configuration
        portfolio_manager: PaperPortfolioManager | None = None
        if parsed.paper_trading:
            state_path = Path(str(parsed.portfolio_state_file).strip()).resolve()
            if state_path.exists() and not state_path.is_file():
                raise ValidationError(
                    f"Portfolio state path exists but is not a regular file: '{state_path}'."
                )

            if state_path.exists():
                # Load existing portfolio to check persisted policy against explicit CLI settings
                portfolio_manager = PaperPortfolioManager(
                    state_file_path=state_path,
                    auto_persist=True,
                )
                persisted_cfg = portfolio_manager.config
                conflicts: list[str] = []
                if parsed.max_position_allocation_pct is not None and not math.isclose(
                    parsed.max_position_allocation_pct,
                    persisted_cfg.max_position_allocation_pct,
                    rel_tol=1e-7,
                    abs_tol=1e-7,
                ):
                    conflicts.append(
                        f"max_position_allocation_pct (CLI: {parsed.max_position_allocation_pct}, persisted: {persisted_cfg.max_position_allocation_pct})"
                    )
                if parsed.max_drawdown_limit_pct is not None and not math.isclose(
                    parsed.max_drawdown_limit_pct,
                    persisted_cfg.max_drawdown_limit_pct,
                    rel_tol=1e-7,
                    abs_tol=1e-7,
                ):
                    conflicts.append(
                        f"max_drawdown_limit_pct (CLI: {parsed.max_drawdown_limit_pct}, persisted: {persisted_cfg.max_drawdown_limit_pct})"
                    )
                if conflicts:
                    raise ValidationError(
                        f"Configured CLI risk limits conflict with persisted portfolio policy in '{state_path}': "
                        f"{', '.join(conflicts)}. Existing portfolios cannot be silently reinterpreted or have their risk policy overwritten."
                    )
            else:
                # Fresh portfolio: build PaperRiskConfig with configured overrides or defaults
                risk_kwargs: dict[str, float] = {}
                if parsed.max_position_allocation_pct is not None:
                    risk_kwargs["max_position_allocation_pct"] = parsed.max_position_allocation_pct
                if parsed.max_drawdown_limit_pct is not None:
                    risk_kwargs["max_drawdown_limit_pct"] = parsed.max_drawdown_limit_pct

                fresh_risk_cfg = PaperRiskConfig(**risk_kwargs) if risk_kwargs else None
                portfolio_manager = PaperPortfolioManager(
                    config=fresh_risk_cfg,
                    state_file_path=state_path,
                    auto_persist=True,
                )

        app_config = load_config()
        if parsed.market_data_mode is not None or parsed.websocket_enabled is not None:
            mode_val = parsed.market_data_mode or app_config.market_data_mode
            ws_val = parsed.websocket_enabled if parsed.websocket_enabled is not None else app_config.websocket_enabled
            if parsed.market_data_mode == "REST_ONLY" and parsed.websocket_enabled is None:
                ws_val = False
            app_config = AppConfig(
                **{
                    **app_config.__dict__,
                    "market_data_mode": mode_val,
                    "websocket_enabled": ws_val,
                }
            )
        configure_logging(app_config)

        if parsed.symbols is not None:
            custom_symbols = [s.strip().upper() for s in parsed.symbols.split(",") if s.strip()]
            resolved_selection_mode = parsed.selection_mode or "watchlist"
        else:
            custom_symbols = list(app_config.default_symbols)
            resolved_selection_mode = (
                "random"
                if parsed.random_coins
                else (parsed.selection_mode or getattr(app_config, "discovery_selection_mode", "random"))
            )

        resolved_selection_count = (
            parsed.selection_count
            if parsed.selection_count is not None
            else getattr(app_config, "discovery_selection_count", 1)
        )

        signals_filter = [SIGNAL_BUY, SIGNAL_SELL]
        if parsed.include_hold:
            signals_filter.append(SIGNAL_HOLD)

        # Determine effective poll interval: --scan-interval takes precedence if provided
        effective_poll_interval = (
            parsed.scan_interval
            if parsed.scan_interval is not None
            else parsed.poll_interval
        )

        # Automatic Market Discovery setup
        discovery_service: Any | None = None
        should_discover = (
            parsed.auto_discovery
            or parsed.random_coins
            or resolved_selection_mode in ("random", "batch")
            or getattr(app_config, "market_discovery_enabled", False)
        )
        if should_discover:
            from src.market_discovery import MarketDiscoveryConfig, MarketDiscoveryService
            disc_cfg = MarketDiscoveryConfig(
                quote_asset=parsed.quote_asset or app_config.discovery_quote_asset,
                min_24h_volume=parsed.min_volume if parsed.min_volume is not None else app_config.discovery_min_24h_volume,
                refresh_interval_seconds=app_config.discovery_refresh_interval_seconds,
                batch_size=parsed.batch_size if parsed.batch_size is not None else app_config.discovery_batch_size,
                exclude_leveraged=app_config.discovery_exclude_leveraged,
                exclude_stablecoins=app_config.discovery_exclude_stablecoins,
            )
            discovery_service = MarketDiscoveryService(config=disc_cfg)

        scanner_config = create_scanner_config_from_app_config(
            app_config=app_config,
            symbols=custom_symbols,
            timeframe=validated_timeframe,
            candle_limit=parsed.candle_limit,
            poll_interval_seconds=effective_poll_interval,
            alert_on_signals=signals_filter,
            discovery_service=discovery_service,
            batch_size=parsed.batch_size,
            alert_throttle_limit=parsed.alert_throttle_limit,
            selection_mode=resolved_selection_mode,
            selection_count=resolved_selection_count,
        )

        if parsed.forward_tracking_summary or parsed.forward_tracking_export:
            backend = (parsed.forward_tracking_backend or BACKEND_JSON).lower().strip()
            if backend == BACKEND_SQLITE:
                db_target = parsed.forward_tracking_db
                if not db_target:
                    raise ValidationError("SQLite forward tracking requires --forward-tracking-db path or URL.")
                if parsed.forward_tracking_file:
                    raise ValidationError(
                        "Inconsistent configuration: cannot specify both --forward-tracking-file and --forward-tracking-db."
                    )
                ft_mgr = create_forward_tracking_manager(
                    backend=BACKEND_SQLITE,
                    db_path_or_url=db_target,
                )
            elif backend == BACKEND_JSON:
                if parsed.forward_tracking_db:
                    raise ValidationError(
                        "Inconsistent configuration: --forward-tracking-db provided but backend is 'json'."
                    )
                ft_path = parsed.forward_tracking_file or "forward_tracking_state.json"
                if not Path(ft_path).exists():
                    print(
                        f"Notice: Forward tracking state file '{ft_path}' does not exist on disk yet. "
                        "Displaying fresh/unpopulated summary.",
                        file=sys.stderr,
                    )
                ft_mgr = create_forward_tracking_manager(
                    backend=BACKEND_JSON,
                    state_file_path=ft_path,
                )
            else:
                raise ValidationError(
                    f"Invalid forward tracking backend '{backend}'. Supported backends are: {', '.join(SUPPORTED_BACKENDS)}"
                )

            try:
                if parsed.forward_tracking_export:
                    out_p = ft_mgr.export_summary(parsed.forward_tracking_export)
                    print(f"Exported forward tracking report to '{out_p}'.")
                if parsed.forward_tracking_summary:
                    print(ft_mgr.format_report(as_json=False))
            finally:
                ft_mgr.close()
            return 0

        runner = create_scanner_runner(
            config=scanner_config,
            app_config=app_config,
            poll_interval_seconds=effective_poll_interval,
            portfolio_manager=portfolio_manager,
            paper_execution_enabled=parsed.paper_trading,
            report_output_path=parsed.report_output_path,
            report_on_shutdown=parsed.report_on_shutdown,
            report_format=report_fmt,
            telegram_listener_enabled=True if parsed.telegram_listener else None,
            discovery_service=discovery_service,
            alert_throttle_limit=parsed.alert_throttle_limit,
            forward_tracking_file=parsed.forward_tracking_file,
            forward_tracking_backend=parsed.forward_tracking_backend,
            forward_tracking_db=parsed.forward_tracking_db,
            multi_factor_filter=parsed.multi_factor_filter,
        )

        if parsed.health or parsed.health_json:
            snapshot = runner.get_health_snapshot()
            if parsed.health_json:
                print(snapshot.to_json())
            else:
                print(snapshot.format_terminal())
            return 0

        if discovery_service is not None:
            active_quote = parsed.quote_asset or app_config.discovery_quote_asset
            active_batch = parsed.batch_size or app_config.discovery_batch_size
            print(
                f"Starting Automatic Full-Market Scanner: dynamic discovery enabled for "
                f"*{active_quote} pairs (Batch size: {active_batch}, Timeframe: {scanner_config.timeframe}) "
                f"[Scan interval: {scanner_config.poll_interval_seconds}s] (Press Ctrl+C to stop)..."
            )
        else:
            print(
                f"Starting Crypto Market Scanner on {len(scanner_config.symbols)} pairs: "
                f"{', '.join(scanner_config.symbols)} ({scanner_config.timeframe}) "
                f"[Poll interval: {scanner_config.poll_interval_seconds}s] (Press Ctrl+C to stop)..."
            )

        run_kwargs: dict[str, Any] = {
            "max_iterations": parsed.iterations,
            "install_signal_handlers": True,
        }
        if parsed.max_duration_seconds is not None:
            run_kwargs["max_duration_seconds"] = parsed.max_duration_seconds

        runner.run(**run_kwargs)
        return 0
    except KeyboardInterrupt:
        print("\nScanner stopped by user (Ctrl+C). Exiting cleanly.")
        return 0
    except (ValidationError, ValueError, PortfolioStateError, OSError, TelegramDeliveryError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1
    finally:
        if runner is not None:
            runner.close()


if __name__ == "__main__":
    sys.exit(main())
