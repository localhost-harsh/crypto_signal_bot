"""Operational Health Telemetry Module.

Provides deterministic, lightweight health monitoring and status snapshot models
for the crypto signal scanner, runner, and notification subsystems without
introducing external monitoring dependencies or secret leak risks.
"""

from __future__ import annotations

import json
import logging
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from typing import Any, Callable

from src.logging_config import sanitize_log_text

logger = logging.getLogger(__name__)


def _format_utc_timestamp(epoch_seconds: float | None) -> str | None:
    """Format Unix epoch timestamp into ISO 8601 UTC string with 'Z' suffix."""
    if epoch_seconds is None:
        return None
    try:
        dt = datetime.fromtimestamp(epoch_seconds, tz=timezone.utc)
        return dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    except (ValueError, OSError, OverflowError):
        return None


@dataclass(frozen=True)
class HealthSnapshot:
    """Immutable operational health telemetry snapshot.

    Captures current runtime state, scanner iterations, market data fetch recency,
    Telegram delivery health, circuit breaker state, configuration validity,
    and deduplication persistence status using safe UTC timestamps and sanitized text.
    """

    scanner_status: str
    is_running: bool
    is_closed: bool
    shutdown_requested: bool
    shutdown_reason: str | None
    iterations_attempted: int
    iterations_completed: int
    last_scan_outcome: str | None
    last_scan_time: str | None
    last_scan_error: str | None
    last_scan_alert_count: int | None
    last_successful_market_data_time: str | None
    telegram_enabled: bool
    last_successful_delivery_time: str | None
    delivery_attempts: int
    delivery_successes: int
    delivery_failures: int
    consecutive_delivery_failures: int
    circuit_breaker_state: str | None
    circuit_breaker: dict[str, Any] | None
    config_valid: bool
    config_summary: dict[str, Any]
    deduplication_persistence_status: str
    deduplication_entries_count: int
    last_persistence_error: str | None
    uptime_seconds: float | None
    snapshot_time: str

    def to_dict(self) -> dict[str, Any]:
        """Convert snapshot into a JSON-serializable dictionary."""
        return asdict(self)

    def to_json(self, indent: int = 2) -> str:
        """Serialize health snapshot into a formatted JSON string."""
        return json.dumps(self.to_dict(), indent=indent, default=str)

    def format_terminal(self) -> str:
        """Format health snapshot into clean, human-readable terminal blocks."""
        lines = [
            "=" * 64,
            "  CRYPTO SIGNAL BOT — OPERATIONAL HEALTH STATUS",
            "=" * 64,
            f"  Snapshot Time (UTC):       {self.snapshot_time}",
            f"  Scanner Status:            {self.scanner_status.upper()}",
            f"  Is Running:                {self.is_running}",
            f"  Shutdown Requested:        {self.shutdown_requested} ({self.shutdown_reason or 'None'})",
            f"  Uptime (seconds):          {f'{self.uptime_seconds:.1f}s' if self.uptime_seconds is not None else 'N/A'}",
            "-" * 64,
            "  Scanner & Market Data:",
            f"    - Iterations Attempted:  {self.iterations_attempted}",
            f"    - Iterations Completed:  {self.iterations_completed}",
            f"    - Last Scan Outcome:     {self.last_scan_outcome or 'None'}",
            f"    - Last Scan Time (UTC):  {self.last_scan_time or 'None'}",
            f"    - Last Scan Alert Count: {self.last_scan_alert_count if self.last_scan_alert_count is not None else 'None'}",
            f"    - Last Scan Error:       {self.last_scan_error or 'None'}",
            f"    - Last Market Data Fetch:{self.last_successful_market_data_time or 'None'}",
            "-" * 64,
            "  Telegram Alert Delivery:",
            f"    - Enabled:               {self.telegram_enabled}",
            f"    - Total Attempts:        {self.delivery_attempts}",
            f"    - Total Successes:       {self.delivery_successes}",
            f"    - Total Failures:        {self.delivery_failures}",
            f"    - Consecutive Failures:  {self.consecutive_delivery_failures}",
            f"    - Last Success (UTC):    {self.last_successful_delivery_time or 'None'}",
            f"    - Circuit Breaker State: {self.circuit_breaker_state or 'DISABLED/UNCONFIGURED'}",
            "-" * 64,
            "  Deduplication Persistence:",
            f"    - Persistence Status:    {self.deduplication_persistence_status.upper()}",
            f"    - Cached Entries:        {self.deduplication_entries_count}",
            f"    - Last Persistence Error:{self.last_persistence_error or 'None'}",
            "-" * 64,
            "  Configuration Validity:",
            f"    - Configuration Valid:   {self.config_valid}",
            "=" * 64,
        ]
        return "\n".join(lines)


class HealthMonitor:
    """Operational health monitor collecting and exposing runtime telemetry.

    Operates defensively: internal calculation failures are caught and logged at
    debug level without ever raising or terminating scanner execution.
    """

    def __init__(
        self,
        clock_fn: Callable[[], float] | None = None,
    ) -> None:
        """Initialize health monitor with optional injected clock."""
        self._clock_fn = clock_fn if clock_fn is not None else datetime.now(timezone.utc).timestamp
        self._started_at: float | None = None
        self._stopped_at: float | None = None
        self._iterations_attempted: int = 0
        self._iterations_completed: int = 0
        self._last_scan_outcome: str | None = None
        self._last_scan_time: float | None = None
        self._last_scan_error: str | None = None
        self._last_scan_alert_count: int | None = None
        self._last_successful_market_data_time: float | None = None
        self._last_successful_delivery_time: float | None = None
        self._delivery_attempts: int = 0
        self._delivery_successes: int = 0
        self._delivery_failures: int = 0
        self._consecutive_delivery_failures: int = 0
        self._delivery_skips: int = 0
        self._shutdown_requested: bool = False
        self._shutdown_reason: str | None = None

    def record_shutdown_requested(self, reason: str | None = None) -> None:
        """Record that graceful shutdown has been requested."""
        try:
            self._shutdown_requested = True
            if self._shutdown_reason is None and reason is not None:
                self._shutdown_reason = sanitize_log_text(str(reason))
        except Exception as exc:
            logger.debug("HealthMonitor.record_shutdown_requested error: %s", exc)

    def record_run_start(self) -> None:
        """Record scanner entering execution loop."""
        try:
            if self._started_at is None:
                self._started_at = self._clock_fn()
            self._stopped_at = None
        except Exception as exc:
            logger.debug("HealthMonitor.record_run_start error: %s", exc)

    def record_run_stop(self) -> None:
        """Record scanner exiting execution loop."""
        try:
            self._stopped_at = self._clock_fn()
        except Exception as exc:
            logger.debug("HealthMonitor.record_run_stop error: %s", exc)

    def record_iteration_start(self) -> None:
        """Record start of a new scan iteration."""
        try:
            self._iterations_attempted += 1
        except Exception as exc:
            logger.debug("HealthMonitor.record_iteration_start error: %s", exc)

    def record_scan_success(self, alert_count: int, market_data_time: float | None = None) -> None:
        """Record successful completion of a scan pass."""
        try:
            now = self._clock_fn()
            self._iterations_completed += 1
            self._last_scan_time = now
            self._last_scan_outcome = "SUCCESS" if alert_count > 0 else "EMPTY"
            self._last_scan_error = None
            self._last_scan_alert_count = alert_count
            if market_data_time is not None:
                self._last_successful_market_data_time = market_data_time
            else:
                self._last_successful_market_data_time = now
        except Exception as exc:
            logger.debug("HealthMonitor.record_scan_success error: %s", exc)

    def record_scan_error(self, exc: Exception) -> None:
        """Record scan pass transient failure."""
        try:
            now = self._clock_fn()
            self._last_scan_time = now
            self._last_scan_outcome = "ERROR"
            self._last_scan_error = sanitize_log_text(str(exc))[:200]
            self._last_scan_alert_count = None
        except Exception as exc_inner:
            logger.debug("HealthMonitor.record_scan_error error: %s", exc_inner)

    def record_delivery_attempt(self) -> None:
        """Record a Telegram alert dispatch attempt."""
        try:
            self._delivery_attempts += 1
        except Exception as exc:
            logger.debug("HealthMonitor.record_delivery_attempt error: %s", exc)

    def record_delivery_success(self) -> None:
        """Record a successful Telegram alert delivery."""
        try:
            self._delivery_successes += 1
            self._consecutive_delivery_failures = 0
            self._last_successful_delivery_time = self._clock_fn()
        except Exception as exc:
            logger.debug("HealthMonitor.record_delivery_success error: %s", exc)

    def record_delivery_failure(self, exc: Exception | None = None) -> None:
        """Record a Telegram delivery failure."""
        try:
            self._delivery_failures += 1
            self._consecutive_delivery_failures += 1
        except Exception as exc_inner:
            logger.debug("HealthMonitor.record_delivery_failure error: %s", exc_inner)

    def record_delivery_skipped(self) -> None:
        """Record a delivery skipped by circuit breaker."""
        try:
            self._delivery_skips += 1
        except Exception as exc:
            logger.debug("HealthMonitor.record_delivery_skipped error: %s", exc)

    def get_snapshot(
        self,
        runner: Any | None = None,
    ) -> HealthSnapshot:
        """Generate an immutable health snapshot from current telemetry state.

        Args:
            runner: Optional ScannerRunner instance providing live subsystem references.

        Returns:
            Validated HealthSnapshot instance.
        """
        now = self._clock_fn()
        snapshot_time_str = _format_utc_timestamp(now) or datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

        # 1. Scanner Running & Shutdown Status
        is_running = False
        is_closed = False
        shutdown_requested = self._shutdown_requested
        shutdown_reason = self._shutdown_reason

        if runner is not None:
            try:
                is_running = bool(getattr(runner, "is_running", False))
                is_closed = bool(getattr(runner, "is_closed", False))
                if getattr(runner, "is_shutdown_requested", False):
                    shutdown_requested = True
                raw_reason = getattr(runner, "_shutdown_reason", None)
                if raw_reason:
                    shutdown_reason = sanitize_log_text(str(raw_reason))
            except Exception as exc:
                logger.debug("Error reading runner status in health monitor: %s", exc)
        else:
            if self._started_at is not None and self._stopped_at is None:
                is_running = True
            elif self._stopped_at is not None:
                is_closed = True

        if is_closed:
            scanner_status = "stopped"
        elif shutdown_requested:
            scanner_status = "shutting_down"
        elif is_running:
            scanner_status = "running"
        else:
            scanner_status = "idle"

        # 2. Uptime calculation
        uptime: float | None = None
        if self._started_at is not None:
            end_time = self._stopped_at if self._stopped_at is not None else now
            uptime = max(0.0, end_time - self._started_at)

        # 3. Market Data Recency
        last_mkt_time: str | None = None
        if runner is not None and hasattr(runner, "scanner"):
            try:
                scanner_mkt_ts = getattr(runner.scanner, "last_successful_market_data_time", None)
                if scanner_mkt_ts is not None:
                    last_mkt_time = _format_utc_timestamp(scanner_mkt_ts / 1000.0)
            except Exception as exc:
                logger.debug("Error reading scanner market data timestamp: %s", exc)

        if last_mkt_time is None and self._last_successful_market_data_time is not None:
            last_mkt_time = _format_utc_timestamp(self._last_successful_market_data_time)

        # 4. Telegram & Circuit Breaker Telemetry
        telegram_enabled = False
        circuit_breaker_state: str | None = None
        circuit_breaker_dict: dict[str, Any] | None = None

        if runner is not None and getattr(runner, "telegram_client", None) is not None:
            tg_client = runner.telegram_client
            try:
                telegram_enabled = bool(tg_client.is_enabled)
                if hasattr(tg_client, "circuit_breaker") and tg_client.circuit_breaker is not None:
                    cb = tg_client.circuit_breaker
                    circuit_breaker_state = getattr(cb, "state", None)
                    if hasattr(cb, "to_dict"):
                        circuit_breaker_dict = cb.to_dict()
            except Exception as exc:
                logger.debug("Error reading telegram client circuit breaker: %s", exc)

        # 5. Configuration Summary & Validity
        config_valid = True
        config_summary: dict[str, Any] = {}
        if runner is not None and hasattr(runner, "scanner") and hasattr(runner.scanner, "config"):
            cfg = runner.scanner.config
            try:
                config_summary = {
                    "symbols": list(cfg.symbols),
                    "timeframe": cfg.timeframe,
                    "candle_limit": cfg.candle_limit,
                    "poll_interval_seconds": cfg.poll_interval_seconds,
                    "alert_on_signals": list(cfg.alert_on_signals),
                    "max_dedup_history": cfg.max_dedup_history,
                    "state_file_path": str(cfg.state_file_path) if cfg.state_file_path else None,
                    "telegram_enabled": telegram_enabled,
                }
            except Exception as exc:
                logger.debug("Error summarizing runner config: %s", exc)
                config_valid = False

        # 6. Deduplication Persistence Telemetry
        dedup_status = "in_memory"
        dedup_count = 0
        last_persistence_err: str | None = None

        if runner is not None and hasattr(runner, "scanner") and hasattr(runner.scanner, "deduplicator"):
            dedup = runner.scanner.deduplicator
            try:
                dedup_count = getattr(dedup, "size", 0)
                state_file = getattr(dedup, "state_file_path", None)
                raw_persist_err = getattr(dedup, "last_persistence_error", None)
                last_persistence_err = sanitize_log_text(str(raw_persist_err)) if raw_persist_err else None

                if state_file is None:
                    dedup_status = "in_memory"
                elif last_persistence_err is not None:
                    dedup_status = "error"
                else:
                    dedup_status = "healthy"
            except Exception as exc:
                logger.debug("Error reading deduplicator status: %s", exc)

        return HealthSnapshot(
            scanner_status=scanner_status,
            is_running=is_running,
            is_closed=is_closed,
            shutdown_requested=shutdown_requested,
            shutdown_reason=shutdown_reason,
            iterations_attempted=self._iterations_attempted,
            iterations_completed=self._iterations_completed,
            last_scan_outcome=self._last_scan_outcome,
            last_scan_time=_format_utc_timestamp(self._last_scan_time),
            last_scan_error=self._last_scan_error,
            last_scan_alert_count=self._last_scan_alert_count,
            last_successful_market_data_time=last_mkt_time,
            telegram_enabled=telegram_enabled,
            last_successful_delivery_time=_format_utc_timestamp(self._last_successful_delivery_time),
            delivery_attempts=self._delivery_attempts,
            delivery_successes=self._delivery_successes,
            delivery_failures=self._delivery_failures,
            consecutive_delivery_failures=self._consecutive_delivery_failures,
            circuit_breaker_state=circuit_breaker_state,
            circuit_breaker=circuit_breaker_dict,
            config_valid=config_valid,
            config_summary=config_summary,
            deduplication_persistence_status=dedup_status,
            deduplication_entries_count=dedup_count,
            last_persistence_error=last_persistence_err,
            uptime_seconds=uptime,
            snapshot_time=snapshot_time_str,
        )
