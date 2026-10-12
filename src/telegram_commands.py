"""Telegram Bot Command Router and Dispatcher Module.

Provides command parsing, validation, context inspection, and safe plain-text
response formatting for personal Telegram bot interactions.

Supported commands:
- /start: Welcome message, operational mode, and command directory.
- /help: Detailed documentation for all commands and safety rules.
- /status: Operational health snapshot, scanner state, and paper portfolio metrics.
- /signals: Most recent trade setups and recommendations (with optional symbol filter).
- /watchlist: Monitored cryptocurrency trading pairs and scanner settings.
"""

from __future__ import annotations

import logging
import math
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable, Mapping, Sequence

from src.market_data import ValidationError, validate_symbol
from src.paper_portfolio import PaperPortfolioManager
from src.trade_setup import TradeSetup

logger = logging.getLogger(__name__)


# ==============================================================================
# Command Execution Context
# ==============================================================================

@dataclass
class TelegramCommandContext:
    """Runtime context providing system state and data to Telegram command handlers.

    Holds references to the scanner runner, portfolio manager, telemetry, and
    recent trade setups to ensure read-only command responses reflect real system state.
    """

    bot_name: str = "Crypto Signal Intelligence Bot"
    is_running: bool = False
    start_time_monotonic: float | None = None
    symbols: tuple[str, ...] = ("BTCUSDT",)
    timeframe: str = "5m"
    poll_interval_seconds: float = 30.0
    candle_limit: int = 100
    portfolio_manager: PaperPortfolioManager | None = None
    recent_setups: Sequence[TradeSetup] = field(default_factory=tuple)
    health_monitor: Any | None = None
    clock_fn: Any = None

    def get_uptime_seconds(self) -> float:
        """Calculate runner uptime in seconds if running."""
        if not self.is_running or self.start_time_monotonic is None:
            return 0.0
        now = self.clock_fn() if callable(self.clock_fn) else None
        if now is None:
            import time
            now = time.monotonic()
        return max(0.0, float(now) - float(self.start_time_monotonic))


# ==============================================================================
# Telegram Command Handler
# ==============================================================================

class TelegramCommandHandler:
    """Robust command parser and dispatcher for personal Telegram bot interactions.

    Enforces:
    - Pure-text deterministic responses without HTML or Markdown parsing risks.
    - Safe exception handling without leaking stack traces or internal secrets.
    - Safe parsing of command arguments and case-insensitive command tokens.
    """

    COMMAND_START = "/start"
    COMMAND_HELP = "/help"
    COMMAND_STATUS = "/status"
    COMMAND_SIGNALS = "/signals"
    COMMAND_WATCHLIST = "/watchlist"

    SUPPORTED_COMMANDS: frozenset[str] = frozenset({
        COMMAND_START,
        COMMAND_HELP,
        COMMAND_STATUS,
        COMMAND_SIGNALS,
        COMMAND_WATCHLIST,
    })

    def __init__(self, context: TelegramCommandContext | None = None) -> None:
        """Initialize handler with optional default runtime context."""
        self._context = context or TelegramCommandContext()

    @property
    def context(self) -> TelegramCommandContext:
        """Return active command context."""
        return self._context

    def update_context(self, context: TelegramCommandContext) -> None:
        """Update active command context."""
        if not isinstance(context, TelegramCommandContext):
            raise ValidationError(
                f"Expected TelegramCommandContext, got {type(context).__name__}."
            )
        self._context = context

    def handle_command(
        self,
        raw_text: str,
        *,
        context: TelegramCommandContext | None = None,
    ) -> str:
        """Parse and execute a Telegram command string, returning a formatted response.

        Args:
            raw_text: Raw incoming text string (e.g. '/status', '/signals BTCUSDT').
            context: Optional context override for this invocation.

        Returns:
            Plain-text response string ready for Telegram delivery.
        """
        ctx = context or self._context

        if not isinstance(raw_text, str) or not raw_text.strip():
            return "Please provide a command. Type /help to view available commands."

        cleaned = raw_text.strip()
        tokens = cleaned.split()
        if not tokens:
            return "Please provide a command. Type /help to view available commands."

        cmd_raw = tokens[0]
        # Normalize command token: lowercased, strip optional @bot_username suffix
        cmd_clean = cmd_raw.split("@")[0].lower()
        args = tokens[1:]

        try:
            if cmd_clean == self.COMMAND_START:
                return self._handle_start(args, ctx)
            elif cmd_clean == self.COMMAND_HELP:
                return self._handle_help(args, ctx)
            elif cmd_clean == self.COMMAND_STATUS:
                return self._handle_status(args, ctx)
            elif cmd_clean == self.COMMAND_SIGNALS:
                return self._handle_signals(args, ctx)
            elif cmd_clean == self.COMMAND_WATCHLIST:
                return self._handle_watchlist(args, ctx)
            else:
                return f"Unknown command '{cmd_raw}'. Type /help to view available commands."
        except Exception as exc:
            logger.error("Error executing Telegram command '%s': %s", cmd_raw, exc, exc_info=True)
            return f"An error occurred while executing command {cmd_raw}. Please try again later."

    # --------------------------------------------------------------------------
    # Individual Command Implementations
    # --------------------------------------------------------------------------

    def _handle_start(self, args: list[str], ctx: TelegramCommandContext) -> str:
        """Handle /start command."""
        return (
            f"Welcome to {ctx.bot_name}!\n\n"
            "This bot provides deterministic cryptocurrency technical analysis signals "
            "and paper-trading portfolio management.\n\n"
            "Safety & Operational Notice:\n"
            "• Mode: Simulated Paper Trading Only\n"
            "• Real Orders: Disabled (No private API keys or live trades)\n\n"
            "Available Commands:\n"
            "  /help       - Detailed commands overview and usage instructions\n"
            "  /status     - Current operational telemetry and portfolio status\n"
            "  /signals    - Recent technical trade setups and recommendations\n"
            "  /watchlist  - Monitored trading pairs and scanner configuration\n"
        )

    def _handle_help(self, args: list[str], ctx: TelegramCommandContext) -> str:
        """Handle /help command."""
        return (
            f"{ctx.bot_name} — Command Reference\n\n"
            "Commands:\n"
            "  /start      - Show welcome message and operational safety rules\n"
            "  /help       - Show this command reference guide\n"
            "  /status     - Operational health, scanner state, and paper portfolio metrics\n"
            "  /signals    - Recent technical trade setups (optional: /signals <SYMBOL>)\n"
            "  /watchlist  - Monitored pairs, timeframe, and polling settings\n\n"
            "Safety Notice:\n"
            "All recommendations and portfolio metrics operate in simulated paper-trading mode only. "
            "Past simulated performance does not guarantee future results."
        )

    def _handle_status(self, args: list[str], ctx: TelegramCommandContext) -> str:
        """Handle /status command."""
        lines = [f"{ctx.bot_name} — System Status", ""]

        # 1. Scanner Runtime Status
        state_str = "RUNNING" if ctx.is_running else "IDLE / STOPPED"
        uptime_sec = ctx.get_uptime_seconds()
        uptime_str = f"{uptime_sec:,.0f}s" if uptime_sec > 0 else "N/A"
        pairs_str = ", ".join(ctx.symbols) if ctx.symbols else "None"

        lines.extend([
            "Scanner:",
            f"  State:         {state_str}",
            f"  Watchlist:     {pairs_str} ({ctx.timeframe})",
            f"  Poll Interval: {ctx.poll_interval_seconds:.1f}s",
            f"  Uptime:        {uptime_str}",
            "",
        ])

        # 2. Paper Portfolio Status
        if ctx.portfolio_manager is not None:
            pm = ctx.portfolio_manager
            init_cash = pm.initial_cash
            avail_cash = pm.cash
            equity = pm.get_equity()
            pos_count = len(pm.positions)
            max_pos = pm.config.max_open_positions
            pnl = equity - init_cash
            pnl_pct = (pnl / init_cash * 100.0) if init_cash > 0 else 0.0
            drawdown_pct = pm.get_drawdown_pct()
            max_dd_limit = pm.config.max_drawdown_limit_pct * 100.0
            cb_state = "TRIGGERED (Halted)" if pm.circuit_breaker_active else "NORMAL (Active)"

            lines.extend([
                "Paper Portfolio:",
                f"  Initial Cash:   ${init_cash:,.2f}",
                f"  Available Cash: ${avail_cash:,.2f}",
                f"  Current Equity: ${equity:,.2f}",
                f"  Open Positions: {pos_count} / {max_pos}",
                f"  Total PnL:      ${pnl:,.2f} ({pnl_pct:+.2f}%)",
                f"  Drawdown:       {drawdown_pct:.2f}% (Limit: {max_dd_limit:.2f}%)",
                f"  Circuit Breaker:{cb_state}",
                "",
            ])
        else:
            lines.extend([
                "Paper Portfolio:",
                "  Status:         Not attached (Alert-only mode)",
                "",
            ])

        # 3. Operational Telemetry
        if ctx.health_monitor is not None and hasattr(ctx.health_monitor, "get_snapshot"):
            snap = ctx.health_monitor.get_snapshot()
            lines.extend([
                "Operational Telemetry:",
                f"  Scan Passes:    {getattr(snap, 'iterations_completed', 0)}",
                f"  Delivery Tries: {getattr(snap, 'delivery_attempts', 0)}",
                f"  Delivery Errors:{getattr(snap, 'consecutive_delivery_failures', 0)}",
            ])
        else:
            lines.extend([
                "Operational Telemetry:",
                "  Status:         Telemetry unavailable",
            ])

        return "\n".join(lines)

    def _handle_signals(self, args: list[str], ctx: TelegramCommandContext) -> str:
        """Handle /signals command with optional symbol filtering."""
        symbol_filter: str | None = None
        if args:
            try:
                symbol_filter = validate_symbol(args[0])
            except ValidationError:
                return f"Invalid symbol '{args[0]}'. Example: /signals BTCUSDT"

        setups = ctx.recent_setups
        if symbol_filter is not None:
            setups = [s for s in setups if s.symbol == symbol_filter]

        if not setups:
            filter_note = f" for {symbol_filter}" if symbol_filter else ""
            return (
                f"{ctx.bot_name} — Signals\n\n"
                f"No active trade setups recorded{filter_note}.\n"
                "The scanner continuously evaluates closed candlesticks against "
                "multi-indicator confluence rules (SMA, RSI, MACD, ATR)."
            )

        # Import formatter lazily to prevent circular dependencies
        from src.telegram_notifier import format_trade_setup_alert

        lines = [f"{ctx.bot_name} — Latest Signals ({len(setups)} available):", ""]
        # Show at most the 3 most recent setups to prevent message overflow
        for s in setups[-3:]:
            lines.append(format_trade_setup_alert(s))
            lines.append("-" * 30)

        return "\n".join(lines).strip("- \n")

    def _handle_watchlist(self, args: list[str], ctx: TelegramCommandContext) -> str:
        """Handle /watchlist command."""
        lines = [
            f"{ctx.bot_name} — Watchlist",
            "",
            "Monitored Trading Pairs:",
        ]

        if ctx.symbols:
            for s in ctx.symbols:
                lines.append(f"  • {s} ({ctx.timeframe})")
        else:
            lines.append("  (None configured)")

        lines.extend([
            "",
            "Scanner Parameters:",
            f"  Candle Limit:  {ctx.candle_limit}",
            f"  Poll Interval: {ctx.poll_interval_seconds:.1f}s",
            "  Execution:     Simulated Paper Trading",
        ])

        return "\n".join(lines)


# ==============================================================================
# Telegram Inbound Command Listener (Poller)
# ==============================================================================

class TelegramCommandListener:
    """Dedicated inbound Telegram command listener and polling dispatcher.

    Safety & Reliability Guarantees:
    - Strict authorization: Discards and ignores updates from any chat_id other than authorized_chat_id.
    - Zero leaks: Never logs incoming message text or IDs from unauthorized users.
    - Monotonic offset: Advances offset monotonically to update_id + 1, ensuring in-memory exactly-once
      dispatch across polling cycles within the process lifetime.
    - Cooperative shutdown: Respects stop_event and terminates background thread promptly without hanging.
    - Rate limit & backoff: Handles network failures and Telegram API errors with bounded exponential backoff.
    - Defensively validates update structures; silently ignores malformed payloads or non-command text.
    """

    def __init__(
        self,
        client: Any,
        *,
        command_handler: TelegramCommandHandler | None = None,
        context_provider: Callable[[], TelegramCommandContext] | None = None,
        authorized_chat_id: str | int | None = None,
        poll_timeout_seconds: int = 10,
        poll_interval_seconds: float = 1.0,
        sleep_fn: Callable[[float], None] = time.sleep,
        clock_fn: Callable[[], float] = time.monotonic,
    ) -> None:
        from src.telegram_notifier import TelegramClient
        if not isinstance(client, TelegramClient) and type(client).__name__ not in ("TelegramClient", "MagicMock", "Mock"):
            raise ValidationError(
                f"client must be an instance of TelegramClient, got {type(client).__name__}."
            )

        if isinstance(poll_timeout_seconds, bool) or not isinstance(poll_timeout_seconds, int) or not (0 <= poll_timeout_seconds <= 50):
            raise ValidationError(
                f"poll_timeout_seconds must be an integer between 0 and 50, got {poll_timeout_seconds!r}."
            )

        if (
            isinstance(poll_interval_seconds, bool)
            or not isinstance(poll_interval_seconds, (int, float))
            or not math.isfinite(poll_interval_seconds)
            or poll_interval_seconds < 0.0
        ):
            raise ValidationError(
                f"poll_interval_seconds must be a non-negative finite number, got {poll_interval_seconds!r}."
            )

        self._client = client
        self._command_handler = command_handler or TelegramCommandHandler()
        self._context_provider = context_provider

        # Resolve authorized chat ID: explicit parameter takes priority, else falls back to client's chat_id
        if authorized_chat_id is not None:
            norm_chat = str(authorized_chat_id).strip()
            self._authorized_chat_id: str | None = norm_chat if norm_chat else None
        elif client.config.chat_id is not None:
            norm_chat = str(client.config.chat_id).strip()
            self._authorized_chat_id = norm_chat if norm_chat else None
        else:
            self._authorized_chat_id = None

        self._poll_timeout_seconds = poll_timeout_seconds
        self._poll_interval_seconds = float(poll_interval_seconds)
        self._sleep_fn = sleep_fn
        self._clock_fn = clock_fn

        # Internal operational state
        self._current_offset: int | None = None
        self._last_processed_update_id: int | None = None
        self._processed_update_ids: set[int] = set()
        self._is_running: bool = False
        self._stop_event: threading.Event = threading.Event()
        self._thread: threading.Thread | None = None
        self._consecutive_errors: int = 0
        self._commands_processed: int = 0
        self._unauthorized_count: int = 0
        self._malformed_count: int = 0
        self._webhook_checked: bool = False

    @property
    def client(self) -> Any:
        """Return the underlying TelegramClient."""
        return self._client

    @property
    def command_handler(self) -> TelegramCommandHandler:
        """Return the bound command handler."""
        return self._command_handler

    @property
    def authorized_chat_id(self) -> str | None:
        """Return the authorized chat ID, or None if unconfigured."""
        return self._authorized_chat_id

    @property
    def current_offset(self) -> int | None:
        """Return the current in-memory Telegram update offset."""
        return self._current_offset

    @property
    def last_processed_update_id(self) -> int | None:
        """Return the highest update_id successfully ingested."""
        return self._last_processed_update_id

    @property
    def is_running(self) -> bool:
        """Return True if background listener thread is running."""
        return self._is_running

    @property
    def commands_processed_count(self) -> int:
        """Return total count of authorized commands processed."""
        return self._commands_processed

    @property
    def unauthorized_attempts_count(self) -> int:
        """Return total count of unauthorized messages safely discarded."""
        return self._unauthorized_count

    @property
    def malformed_updates_count(self) -> int:
        """Return total count of malformed updates safely skipped."""
        return self._malformed_count

    @property
    def stop_event(self) -> threading.Event:
        """Return the threading stop event."""
        return self._stop_event

    def verify_webhook_safety(self) -> dict[str, Any] | None:
        """Verify that no active Telegram webhook is configured before long-polling.

        Returns:
            Webhook info dictionary, or None if client is disabled.

        Raises:
            TelegramWebhookConflictError: If an active webhook URL is detected,
                                           or if the webhook check fails.
        """
        if not self._client.is_enabled:
            return None

        from src.telegram_notifier import TelegramWebhookConflictError, _sanitize_text

        try:
            info = self._client.get_webhook_info()
        except Exception as exc:
            token = getattr(getattr(self._client, "config", None), "bot_token", None)
            sanitized = _sanitize_text(str(exc), token)
            logger.error("Failed to inspect Telegram webhook status: %s", sanitized)
            raise TelegramWebhookConflictError(
                f"Cannot verify Telegram webhook status: {sanitized}"
            ) from exc

        if not isinstance(info, dict):
            raise TelegramWebhookConflictError(
                f"Malformed webhook info response: expected dict, got {type(info).__name__}."
            )

        url = info.get("url")
        if url:
            token = getattr(getattr(self._client, "config", None), "bot_token", None)
            sanitized_url = _sanitize_text(str(url), token)
            logger.warning(
                "Active Telegram webhook detected at '%s'. "
                "Telegram long-polling (getUpdates) conflicts with active webhooks. "
                "Startup aborted to prevent conflict.",
                sanitized_url,
            )
            raise TelegramWebhookConflictError(
                f"Active Telegram webhook detected at '{sanitized_url}'. "
                "Remove the webhook externally before starting the poller."
            )

        self._webhook_checked = True
        return info

    def check_webhook_status(self) -> dict[str, Any] | None:
        """Query webhook status to detect conflicts with long-polling.

        Returns:
            Webhook info dictionary, or None if client is disabled or unavailable.
        """
        try:
            info = self._client.get_webhook_info()
            if isinstance(info, dict) and info.get("url"):
                from src.telegram_notifier import _sanitize_text
                token = getattr(getattr(self._client, "config", None), "bot_token", None)
                sanitized_url = _sanitize_text(str(info["url"]), token)
                logger.warning(
                    "Active Telegram webhook detected at '%s'. "
                    "Telegram long-polling (getUpdates) will conflict and fail while a webhook is active. "
                    "Remove the webhook externally before starting the poller.",
                    sanitized_url,
                )
            return info
        except Exception as exc:
            from src.telegram_notifier import _sanitize_text
            token = getattr(getattr(self._client, "config", None), "bot_token", None)
            sanitized = _sanitize_text(str(exc), token)
            logger.warning("Webhook check detected conflict or error: %s", sanitized)
            return None

    def poll_once(self) -> int:
        """Execute a single polling cycle against the Telegram Bot API.

        Retrieves updates, validates structure, rejects unauthorized senders,
        dispatches valid commands, and advances the update offset monotonically.

        Returns:
            Number of commands successfully processed in this cycle.
        """
        if self._stop_event.is_set() or not self._client.is_enabled:
            return 0

        if not self._webhook_checked:
            try:
                self.verify_webhook_safety()
            except Exception:
                # Webhook conflict or verification failure: abort cycle before getUpdates
                return 0

        from src.telegram_notifier import _sanitize_text

        try:
            updates = self._client.get_updates(
                offset=self._current_offset,
                timeout_seconds=self._poll_timeout_seconds,
            )
            self._consecutive_errors = 0
        except Exception as exc:
            self._consecutive_errors += 1
            backoff = min(10.0, 0.5 * (2 ** min(self._consecutive_errors, 5)))
            token = getattr(getattr(self._client, "config", None), "bot_token", None)
            sanitized = _sanitize_text(str(exc), token)
            logger.warning(
                "Telegram polling cycle failed (%s); backing off for %.1fs.",
                sanitized,
                backoff,
            )
            self._sleep_fn(backoff)
            return 0

        if not updates:
            return 0

        # Sort valid updates with integer update_ids ascending to preserve ordering
        def _get_sort_key(u: Any) -> int:
            if isinstance(u, dict):
                uid = u.get("update_id")
                if isinstance(uid, int) and not isinstance(uid, bool):
                    return uid
            return -1

        ordered_updates = sorted(updates, key=_get_sort_key)
        commands_dispatched = 0

        for raw_update in ordered_updates:
            if self._stop_event.is_set():
                break

            # 1. Defensively validate update envelope
            if not isinstance(raw_update, dict):
                self._malformed_count += 1
                continue

            raw_update_id = raw_update.get("update_id")
            if (
                isinstance(raw_update_id, bool)
                or not isinstance(raw_update_id, int)
                or raw_update_id < 0
            ):
                self._malformed_count += 1
                continue

            # 2. Duplicate and stale update protection
            if raw_update_id in self._processed_update_ids:
                logger.debug("Skipping duplicate Telegram update_id %d", raw_update_id)
                continue

            if (
                self._last_processed_update_id is not None
                and raw_update_id <= self._last_processed_update_id
            ):
                logger.debug("Skipping stale Telegram update_id %d", raw_update_id)
                continue

            # Mark update as consumed: update tracking and advance offset monotonically
            self._processed_update_ids.add(raw_update_id)
            if len(self._processed_update_ids) > 10_000:
                oldest_ids = sorted(self._processed_update_ids)[:5_000]
                self._processed_update_ids.difference_update(oldest_ids)

            if (
                self._last_processed_update_id is None
                or raw_update_id > self._last_processed_update_id
            ):
                self._last_processed_update_id = raw_update_id

            next_offset = raw_update_id + 1
            if self._current_offset is None or next_offset > self._current_offset:
                self._current_offset = next_offset

            # 3. Per-update exception resilience block
            try:
                # Extract message payload
                message = raw_update.get("message")
                if not isinstance(message, dict):
                    # Safely ignore non-message updates (e.g. edited_message, inline_query)
                    continue

                # Extract sender chat ID
                chat = message.get("chat")
                if not isinstance(chat, dict):
                    continue

                raw_chat_id = chat.get("id")
                if raw_chat_id is None:
                    continue

                sender_chat_id = str(raw_chat_id).strip()

                # Strict Authorization Gate
                if not self._authorized_chat_id or sender_chat_id != self._authorized_chat_id:
                    self._unauthorized_count += 1
                    # Confidentiality: Do NOT log the unauthorized user's chat ID or text
                    logger.warning(
                        "Rejected inbound Telegram message: sender is not authorized."
                    )
                    continue

                # Extract command text
                raw_text = message.get("text")
                if not isinstance(raw_text, str) or not raw_text.strip().startswith("/"):
                    # Non-command text from authorized user; ignore safely without error
                    continue

                # Resolve execution context with individual resilience
                ctx = None
                if self._context_provider is not None:
                    try:
                        ctx = self._context_provider()
                    except Exception as ctx_exc:
                        token = getattr(getattr(self._client, "config", None), "bot_token", None)
                        sanitized_ctx = _sanitize_text(str(ctx_exc), token)
                        logger.warning(
                            "Error resolving Telegram command context: %s",
                            sanitized_ctx,
                        )
                        ctx = None

                # Dispatch command to TelegramCommandHandler
                reply_text = self._command_handler.handle_command(raw_text, context=ctx)

                # Deliver response via TelegramClient.send_message
                if reply_text:
                    try:
                        self._client.send_message(reply_text)
                        self._commands_processed += 1
                        commands_dispatched += 1
                    except Exception as exc:
                        token = getattr(getattr(self._client, "config", None), "bot_token", None)
                        sanitized_send = _sanitize_text(str(exc), token)
                        logger.warning(
                            "Failed to deliver Telegram command reply: %s",
                            sanitized_send,
                        )
            except Exception as update_exc:
                token = getattr(getattr(self._client, "config", None), "bot_token", None)
                sanitized_upd = _sanitize_text(str(update_exc), token)
                logger.warning(
                    "Unexpected error processing Telegram update: %s",
                    sanitized_upd,
                )

        return commands_dispatched

    def start(self) -> None:
        """Start the command listener in a background daemon thread.

        Raises:
            TelegramWebhookConflictError: If an active webhook is detected or check fails.
        """
        if self._is_running:
            return

        # Preflight fail-safe: verify webhook status before thread creation or polling
        if not self._webhook_checked:
            self.verify_webhook_safety()

        self._is_running = True
        self._stop_event.clear()
        self._thread = threading.Thread(
            target=self._run_loop,
            name="TelegramCommandListener",
            daemon=True,
        )
        self._thread.start()

    def stop(self, timeout_seconds: float | None = None) -> bool:
        """Signal cooperative shutdown and join listener thread.

        Args:
            timeout_seconds: Maximum seconds to wait for thread join. If None,
                             defaults to bounded timeout (poll_timeout_seconds + 6.0s)
                             matching the underlying socket timeout boundary.

        Returns:
            True if the background thread terminated within the timeout bound;
            False if join timed out.
        """
        if not self._is_running:
            return True
        self._is_running = False
        self._stop_event.set()

        join_timeout = (
            float(timeout_seconds)
            if timeout_seconds is not None
            else max(5.0, float(self._poll_timeout_seconds) + 6.0)
        )

        terminated = True
        if self._thread is not None and self._thread.is_alive():
            self._thread.join(timeout=join_timeout)
            terminated = not self._thread.is_alive()
            if not terminated:
                logger.warning(
                    "TelegramCommandListener thread did not terminate within %.1fs join timeout.",
                    join_timeout,
                )

        if terminated:
            self._thread = None
        return terminated

    def _run_loop(self) -> None:
        """Internal polling loop running on background thread."""
        while not self._stop_event.is_set():
            try:
                self.poll_once()
            except Exception as loop_exc:
                from src.telegram_notifier import _sanitize_text
                token = getattr(getattr(self._client, "config", None), "bot_token", None)
                sanitized = _sanitize_text(str(loop_exc), token)
                logger.error("Unexpected error in Telegram polling loop: %s", sanitized)
                if not self._stop_event.is_set():
                    backoff = min(5.0, self._poll_interval_seconds if self._poll_interval_seconds > 0 else 1.0)
                    self._stop_event.wait(backoff)

            if not self._stop_event.is_set() and self._poll_interval_seconds > 0:
                if self._sleep_fn is time.sleep:
                    self._stop_event.wait(self._poll_interval_seconds)
                else:
                    self._sleep_fn(self._poll_interval_seconds)
        self._is_running = False
