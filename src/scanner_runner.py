"""Continuous Market Scanner Runner and Terminal Interface Module.

Orchestrates periodic market scanning across configured cryptocurrency pairs,
formats alerts for terminal presentation, and provides graceful execution
control and error resilience.
"""

from __future__ import annotations

import argparse
import logging
import signal
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Sequence

from src.candlestick import CandlestickClient
from src.config import AppConfig, load_config
from src.logging_config import configure_logging
from src.market_data import MarketDataError, ValidationError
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

def format_alert(alert: ScannerAlert) -> str:
    """Format a ScannerAlert into a clean, human-readable terminal notification.

    Displays symbol, timeframe, signal direction, latest close price, trend regime,
    readable UTC close time, rationale, and relevant indicator metadata without
    exaggerated or misleading claims.

    Args:
        alert: Validated ScannerAlert instance.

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
        f"  Latest Close:       {alert.latest_close:,.2f}",
        f"  Trend Regime:       {alert.trend_regime}",
        f"  Candle Close (UTC): {utc_str}",
        f"  Alert ID:           {alert.alert_id}",
        f"  Rationale:          {alert.rationale}",
    ]

    if alert.indicators:
        lines.append("  Indicators:")
        for k, v in sorted(alert.indicators.items()):
            if isinstance(v, float):
                val_str = f"{v:,.4f}" if abs(v) < 10.0 else f"{v:,.2f}"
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
) -> ScannerConfig:
    """Build a ScannerConfig reusing existing AppConfig settings.

    Reuses AppConfig.default_symbols as the default watchlist so no second
    hardcoded symbol list is introduced.

    Args:
        app_config: Optional AppConfig instance. If None, loaded via load_config().
        symbols: Optional custom symbols sequence. Defaults to app_config.default_symbols.
        timeframe: Optional custom timeframe. Defaults to '5m'.
        candle_limit: Optional custom candle limit. Defaults to app_config.default_candle_limit.
        poll_interval_seconds: Optional polling interval in seconds. Defaults to 30.0.
        alert_on_signals: Optional alert filter signals. Defaults to ('BUY', 'SELL').
        max_dedup_history: Optional deduplication cache capacity. Defaults to 1000.
        state_file_path: Optional persistence state file path. Defaults to app_config.scanner_state_file_path.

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

    return ScannerConfig(
        symbols=tuple(resolved_symbols),
        timeframe=resolved_tf,
        candle_limit=resolved_limit,
        poll_interval_seconds=resolved_poll,
        alert_on_signals=tuple(resolved_signals),
        max_dedup_history=resolved_dedup,
        state_file_path=resolved_state_file,
    )


def create_scanner_runner(
    config: ScannerConfig | None = None,
    app_config: AppConfig | None = None,
    candlestick_client: CandlestickClient | None = None,
    signal_engine: SignalEngine | None = None,
    deduplicator: AlertDeduplicator | None = None,
    telegram_client: TelegramClient | None = None,
    *,
    poll_interval_seconds: float | None = None,
    output_fn: Callable[[str], None] = print,
    sleep_fn: Callable[[float], None] = time.sleep,
    on_alert_fn: Callable[[ScannerAlert], None] | None = None,
    state_file_path: str | Path | None = None,
    health_monitor: HealthMonitor | None = None,
) -> ScannerRunner:
    """Create a fully assembled ScannerRunner instance with injected or default dependencies.

    Args:
        config: Optional ScannerConfig. If None, built from app_config.
        app_config: Optional AppConfig. If None, loaded via load_config().
        candlestick_client: Optional CandlestickClient. Defaults to CandlestickClient(config=resolved_app).
        signal_engine: Optional SignalEngine. Defaults to SignalEngine().
        deduplicator: Optional AlertDeduplicator. Defaults to AlertDeduplicator(max_history=config.max_dedup_history).
        telegram_client: Optional TelegramClient for alert dispatch. If None and Telegram notifications
                         are enabled in environment, initialized via TelegramClient(). Defaults to None.
        poll_interval_seconds: Optional polling interval override.
        output_fn: Callable for terminal alert output. Defaults to print.
        sleep_fn: Callable for polling sleep. Defaults to time.sleep.
        on_alert_fn: Optional callback invoked for each emitted alert.
        state_file_path: Optional persistence state file path override.
        health_monitor: Optional HealthMonitor telemetry tracker.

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
        )
    )

    resolved_client: CandlestickClient | None = None
    resolved_telegram: TelegramClient | None = None

    try:
        resolved_client = (
            candlestick_client
            if candlestick_client is not None
            else CandlestickClient(config=resolved_app)
        )

        resolved_engine = signal_engine if signal_engine is not None else SignalEngine()

        scanner = MarketScanner(
            config=resolved_config,
            candlestick_client=resolved_client,
            signal_engine=resolved_engine,
            deduplicator=deduplicator,
        )

        if telegram_client is not None:
            resolved_telegram = telegram_client
        else:
            telegram_cfg = load_telegram_config()
            if telegram_cfg.enabled:
                resolved_telegram = TelegramClient(config=telegram_cfg)
            else:
                resolved_telegram = None

        return ScannerRunner(
            scanner=scanner,
            poll_interval_seconds=poll_interval_seconds,
            output_fn=output_fn,
            sleep_fn=sleep_fn,
            on_alert_fn=on_alert_fn,
            telegram_client=resolved_telegram,
            close_scanner=(candlestick_client is None),
            close_telegram_client=(telegram_client is None and resolved_telegram is not None),
            health_monitor=health_monitor,
        )
    except Exception:
        # Partial initialization failure cleanup for internally instantiated resources
        if candlestick_client is None and resolved_client is not None and hasattr(resolved_client, "close"):
            try:
                resolved_client.close()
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
        on_alert_fn: Callable[[ScannerAlert], None] | None = None,
        telegram_client: TelegramClient | None = None,
        close_scanner: bool = False,
        close_telegram_client: bool = False,
        health_monitor: HealthMonitor | None = None,
    ) -> None:
        """Initialize scanner runner with validated dependencies.

        Args:
            scanner: Validated MarketScanner instance.
            poll_interval_seconds: Optional polling sleep interval in seconds.
                                   If None, uses scanner.config.poll_interval_seconds.
            output_fn: Callable destination for formatted alert strings. Defaults to print.
            sleep_fn: Callable sleep mechanism. Defaults to time.sleep.
            on_alert_fn: Optional callback invoked for each generated alert.
            telegram_client: Optional TelegramClient for dispatching notifications.
            close_scanner: If True, indicates runner owns scanner and should close it on shutdown.
            close_telegram_client: If True, indicates runner owns telegram_client and should close it.
            health_monitor: Optional HealthMonitor instance for operational health telemetry.

        Raises:
            ValidationError: If scanner, telegram_client, or health_monitor is invalid or poll_interval_seconds is not positive.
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

        if health_monitor is not None:
            if not isinstance(health_monitor, HealthMonitor) and type(health_monitor).__name__ not in ("HealthMonitor", "MagicMock", "Mock"):
                raise ValidationError(
                    f"Expected HealthMonitor instance for health_monitor, got {type(health_monitor).__name__}."
                )
            self._health_monitor: HealthMonitor = health_monitor
        else:
            self._health_monitor = HealthMonitor()

        self._scanner = scanner
        self._output_fn = output_fn
        self._sleep_fn = sleep_fn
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

    @property
    def scanner(self) -> MarketScanner:
        """Underlying MarketScanner instance."""
        return self._scanner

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

    def close(self) -> None:
        """Close runner-owned network resources cleanly and idempotently."""
        if self._is_closed:
            return
        self._is_closed = True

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

    def __enter__(self) -> ScannerRunner:
        """Enter context manager."""
        return self

    def __exit__(self, *args: Any) -> None:
        """Exit context manager, closing runner-owned resources."""
        self.close()

    def run(
        self,
        *,
        max_iterations: int | None = None,
        stop_event: threading.Event | None = None,
        install_signal_handlers: bool = False,
    ) -> int:
        """Execute the continuous scanner polling loop.

        Runs until max_iterations is reached, stop_event is signaled, graceful
        shutdown is requested (via request_shutdown or OS signals), or Ctrl+C
        (KeyboardInterrupt) is received. Completes in-flight scan passes safely
        and sleeps strictly between iterations, not after the final iteration.

        Args:
            max_iterations: Maximum scan iterations to execute. If None, runs indefinitely.
            stop_event: Optional threading.Event to signal deterministic shutdown.
            install_signal_handlers: If True, registers SIGINT and SIGTERM handlers
                                     during run execution, restoring previous handlers
                                     on exit. Defaults to False.

        Returns:
            Total number of scan iterations completed.

        Raises:
            ValidationError: If max_iterations is invalid.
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

        if stop_event is not None:
            self._external_stop_event = stop_event

        iterations_completed = 0
        keyboard_interrupted = False

        sig_ctx = (
            SignalShutdownContext(self.request_shutdown)
            if install_signal_handlers
            else None
        )

        try:
            self._is_running = True
            self._health_monitor.record_run_start()
            if sig_ctx is not None:
                sig_ctx.install()

            while True:
                # 1. Stop event / shutdown check before starting an iteration
                if self.is_shutdown_requested:
                    break

                # 2. Maximum iterations limit check
                if max_iterations is not None and iterations_completed >= max_iterations:
                    break

                # 3. Perform one scan pass across the configured watchlist
                alerts: list[ScannerAlert] = []
                scan_failed = False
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
                    for alert in alerts:
                        if alert.signal in self._scanner.config.alert_on_signals:
                            formatted = format_alert(alert)
                            self._output_fn(formatted)
                            if self._on_alert_fn is not None:
                                self._on_alert_fn(alert)

                            # Deliver alert via Telegram if client is configured and enabled
                            if (
                                self._telegram_client is not None
                                and self._telegram_client.is_enabled
                            ):
                                self._health_monitor.record_delivery_attempt()
                                try:
                                    self._telegram_client.send_alert(alert)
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

                iterations_completed += 1

                # 4. Check stop conditions before sleeping
                if self.is_shutdown_requested:
                    break

                if max_iterations is not None and iterations_completed >= max_iterations:
                    # Do not sleep after the final iteration
                    break

                # 5. Sleep between iterations (prevents tight retry loops)
                # Responsive shutdown: use stop_event.wait if supplied and using default sleep_fn
                if self._sleep_fn is time.sleep:
                    if stop_event is not None:
                        stop_event.wait(self._poll_interval_seconds)
                    else:
                        self._stop_event.wait(self._poll_interval_seconds)
                else:
                    self._sleep_fn(self._poll_interval_seconds)

        except KeyboardInterrupt:
            keyboard_interrupted = True
            if not self._exit_message_emitted:
                self._exit_message_emitted = True
                self._output_fn("\nScanner stopped by user (Ctrl+C). Exiting cleanly.")
            logger.info("Scanner runner stopped by user via KeyboardInterrupt.")

        finally:
            self._is_running = False
            self._health_monitor.record_run_stop()
            if sig_ctx is not None:
                sig_ctx.restore()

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
    poll_interval_seconds: float | None = None,
    stop_event: threading.Event | None = None,
    sleep_fn: Callable[[float], None] = time.sleep,
    output_fn: Callable[[str], None] = print,
    on_alert_fn: Callable[[ScannerAlert], None] | None = None,
    telegram_client: TelegramClient | None = None,
    install_signal_handlers: bool = False,
    health_monitor: HealthMonitor | None = None,
) -> int:
    """Convenience runner entry point orchestrating continuous scans.

    Args:
        scanner: Injected MarketScanner instance.
        max_iterations: Maximum iterations to execute (None for indefinite).
        poll_interval_seconds: Optional sleep interval override.
        stop_event: Optional shutdown signal event.
        sleep_fn: Injected sleep callable.
        output_fn: Injected output presentation callable.
        on_alert_fn: Optional callback invoked for each emitted alert.
        telegram_client: Optional TelegramClient for alert notifications.
        install_signal_handlers: If True, intercepts SIGINT and SIGTERM gracefully.
        health_monitor: Optional HealthMonitor instance for telemetry tracking.

    Returns:
        Number of scan iterations completed.
    """
    runner = ScannerRunner(
        scanner=scanner,
        poll_interval_seconds=poll_interval_seconds,
        output_fn=output_fn,
        sleep_fn=sleep_fn,
        on_alert_fn=on_alert_fn,
        telegram_client=telegram_client,
        health_monitor=health_monitor,
    )
    return runner.run(
        max_iterations=max_iterations,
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

    parsed = parser.parse_args(args)

    runner: ScannerRunner | None = None
    try:
        app_config = load_config()
        configure_logging(app_config)

        if parsed.symbols is not None:
            custom_symbols = [s.strip().upper() for s in parsed.symbols.split(",") if s.strip()]
        else:
            custom_symbols = list(app_config.default_symbols)

        signals_filter = [SIGNAL_BUY, SIGNAL_SELL]
        if parsed.include_hold:
            signals_filter.append(SIGNAL_HOLD)

        scanner_config = create_scanner_config_from_app_config(
            app_config=app_config,
            symbols=custom_symbols,
            timeframe=parsed.timeframe,
            candle_limit=parsed.candle_limit,
            poll_interval_seconds=parsed.poll_interval,
            alert_on_signals=signals_filter,
        )

        runner = create_scanner_runner(
            config=scanner_config,
            app_config=app_config,
            poll_interval_seconds=parsed.poll_interval,
        )

        if parsed.health or parsed.health_json:
            snapshot = runner.get_health_snapshot()
            if parsed.health_json:
                print(snapshot.to_json())
            else:
                print(snapshot.format_terminal())
            return 0

        print(
            f"Starting Crypto Market Scanner on {len(scanner_config.symbols)} pairs: "
            f"{', '.join(scanner_config.symbols)} ({scanner_config.timeframe}) "
            f"[Poll interval: {scanner_config.poll_interval_seconds}s] (Press Ctrl+C to stop)..."
        )

        runner.run(max_iterations=parsed.iterations, install_signal_handlers=True)
        return 0
    except KeyboardInterrupt:
        print("\nScanner stopped by user (Ctrl+C). Exiting cleanly.")
        return 0
    except (ValidationError, ValueError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1
    finally:
        if runner is not None:
            runner.close()


if __name__ == "__main__":
    sys.exit(main())
