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
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Mapping, Sequence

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
