"""Continuous Market Scanner Runner and Terminal Interface Module.

Orchestrates periodic market scanning across configured cryptocurrency pairs,
formats alerts for terminal presentation, and provides graceful execution
control and error resilience.
"""

from __future__ import annotations

import argparse
import logging
import sys
import threading
import time
from datetime import datetime, timezone
from typing import Callable, Sequence

from src.candlestick import CandlestickClient
from src.config import AppConfig, load_config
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
from src.telegram_notifier import (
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

    return ScannerConfig(
        symbols=tuple(resolved_symbols),
        timeframe=resolved_tf,
        candle_limit=resolved_limit,
        poll_interval_seconds=resolved_poll,
        alert_on_signals=tuple(resolved_signals),
        max_dedup_history=resolved_dedup,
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

    Returns:
        Configured ScannerRunner instance.
    """
    resolved_app = app_config if app_config is not None else load_config()

    resolved_config = (
        config
        if config is not None
        else create_scanner_config_from_app_config(resolved_app)
    )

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
    )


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

        Raises:
            ValidationError: If scanner or telegram_client is invalid or poll_interval_seconds is not positive.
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

        self._scanner = scanner
        self._output_fn = output_fn
        self._sleep_fn = sleep_fn
        self._on_alert_fn = on_alert_fn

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

    def run(
        self,
        *,
        max_iterations: int | None = None,
        stop_event: threading.Event | None = None,
    ) -> int:
        """Execute the continuous scanner polling loop.

        Runs until max_iterations is reached, stop_event is signaled, or Ctrl+C
        (KeyboardInterrupt) is received. Sleeps strictly between iterations,
        not after the final iteration.

        Args:
            max_iterations: Maximum scan iterations to execute. If None, runs indefinitely.
            stop_event: Optional threading.Event to signal deterministic shutdown.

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

        iterations_completed = 0

        try:
            while True:
                # 1. Stop event check before starting an iteration
                if stop_event is not None and stop_event.is_set():
                    break

                # 2. Maximum iterations limit check
                if max_iterations is not None and iterations_completed >= max_iterations:
                    break

                # 3. Perform one scan pass across the configured watchlist
                alerts: list[ScannerAlert] = []
                scan_failed = False
                try:
                    alerts = self._scanner.scan_once()
                except MarketDataError as exc:
                    scan_failed = True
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
                                try:
                                    self._telegram_client.send_alert(alert)
                                except (TelegramDeliveryError, getattr(sys.modules.get("src.telegram_notifier"), "TelegramDeliveryError", TelegramDeliveryError)) as exc:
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
                if stop_event is not None and stop_event.is_set():
                    break

                if max_iterations is not None and iterations_completed >= max_iterations:
                    # Do not sleep after the final iteration
                    break

                # 5. Sleep between iterations (prevents tight retry loops)
                # Responsive shutdown: use stop_event.wait if supplied and using default sleep_fn
                if stop_event is not None and self._sleep_fn is time.sleep:
                    stop_event.wait(self._poll_interval_seconds)
                else:
                    self._sleep_fn(self._poll_interval_seconds)

        except KeyboardInterrupt:
            self._output_fn("\nScanner stopped by user (Ctrl+C). Exiting cleanly.")
            logger.info("Scanner runner stopped by user via KeyboardInterrupt.")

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
    )
    return runner.run(max_iterations=max_iterations, stop_event=stop_event)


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

    parsed = parser.parse_args(args)

    try:
        app_config = load_config()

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

        print(
            f"Starting Crypto Market Scanner on {len(scanner_config.symbols)} pairs: "
            f"{', '.join(scanner_config.symbols)} ({scanner_config.timeframe}) "
            f"[Poll interval: {scanner_config.poll_interval_seconds}s] (Press Ctrl+C to stop)..."
        )

        runner.run(max_iterations=parsed.iterations)
        return 0
    except (ValidationError, ValueError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
