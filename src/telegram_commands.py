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

from src.formatting import format_price
from src.market_data import ValidationError, validate_symbol
from src.paper_portfolio import PaperPortfolioManager
from src.signals import SIGNAL_BUY, SIGNAL_HOLD, SIGNAL_SELL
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
    discovery_service: Any | None = None
    candlestick_client: Any | None = None
    signal_engine: Any | None = None
    multi_factor_engine: Any | None = None
    forward_tracking_manager: Any | None = None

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
    COMMAND_SIGNAL = "/signal"
    COMMAND_TRACKING = "/tracking"
    COMMAND_FORWARD_TRACKING = "/forward_tracking"

    SUPPORTED_COMMANDS: frozenset[str] = frozenset({
        COMMAND_START,
        COMMAND_HELP,
        COMMAND_STATUS,
        COMMAND_SIGNALS,
        COMMAND_WATCHLIST,
        COMMAND_SIGNAL,
        COMMAND_TRACKING,
        COMMAND_FORWARD_TRACKING,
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
            elif cmd_clean == self.COMMAND_SIGNAL:
                return self._handle_signal(args, ctx)
            elif cmd_clean in (self.COMMAND_TRACKING, self.COMMAND_FORWARD_TRACKING):
                return self._handle_tracking(args, ctx)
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
            "  /signal     - On-demand signal for any coin (e.g. /signal BTC or /signal ETH 15m)\n"
            "  /tracking   - Forward-tracking audit and paper outcome calibration summary\n"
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
            "  /signal     - On-demand signal for any coin (e.g. /signal BTC or /signal PEPE 15m)\n"
            "  /tracking   - Forward-tracking audit and paper outcome calibration summary\n"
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
                "",
            ])
        else:
            lines.extend([
                "Operational Telemetry:",
                "  Status:         Telemetry unavailable",
                "",
            ])

        # 4. Forward Tracking Telemetry
        ft = getattr(ctx, "forward_tracking_manager", None)
        if ft is not None:
            sum_rec = ft.get_summary()
            wr_str = f"{sum_rec.win_rate_pct:.1f}%" if sum_rec.win_rate_pct is not None else "N/A"
            lines.extend([
                "Forward Tracking:",
                f"  Evaluated:      {sum_rec.total_records} (Approved: {sum_rec.approved_count}, Rejected: {sum_rec.rejected_count})",
                f"  Active:         {sum_rec.active_count} (Pending: {sum_rec.pending_fill_count})",
                f"  Completed:      {sum_rec.completed_trades} (Win Rate: {wr_str}, PnL: ${sum_rec.net_pnl:+.2f})",
            ])
        else:
            lines.extend([
                "Forward Tracking:",
                "  Status:         Not attached (Use --forward-tracking-file)",
            ])

        return "\n".join(lines)

    def _handle_tracking(self, args: list[str], ctx: TelegramCommandContext) -> str:
        """Handle /tracking and /forward_tracking command."""
        ft = getattr(ctx, "forward_tracking_manager", None)
        if ft is None:
            return (
                "Forward Paper-Tracking is not configured in the active runner.\n\n"
                "To enable persistent forward tracking, launch scanner with:\n"
                "  --forward-tracking-file PATH\n\n"
                "All baseline signals, multi-factor approval decisions, and progressive "
                "outcomes will be tracked and auditable."
            )
        return ft.format_report(as_json=False)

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

    def _handle_signal(self, args: list[str], ctx: TelegramCommandContext) -> str:
        """Handle /signal command to calculate on-demand signal for any supported coin."""
        if not args:
            return (
                f"{ctx.bot_name} — On-Demand Signal\n\n"
                "Usage: /signal <COIN> [timeframe=5m|15m|1h|4h]\n\n"
                "Examples:\n"
                "  /signal BTC\n"
                "  /signal PEPE\n"
                "  /signal DOGE timeframe=15m\n"
                "  /signal WIFUSDT 1h"
            )

        coin_token: str | None = None
        target_tf: str | None = None

        for token in args:
            token_clean = token.strip()
            token_lower = token_clean.lower()
            if token_lower.startswith("timeframe="):
                target_tf = token_clean.split("=", 1)[1].strip().lower()
            elif token_lower.startswith("tf="):
                target_tf = token_clean.split("=", 1)[1].strip().lower()
            elif token_lower in ("1m", "3m", "5m", "15m", "30m", "1h", "2h", "4h", "6h", "8h", "12h", "1d"):
                target_tf = token_lower
            else:
                if coin_token is None:
                    coin_token = token_clean

        if not coin_token:
            return "Please specify a cryptocurrency coin symbol. Example: /signal BTC"

        if target_tf is None:
            target_tf = ctx.timeframe if ctx.timeframe else "5m"

        allowed_tfs = ("5m", "15m", "1h", "4h")
        if target_tf not in allowed_tfs:
            return f"Timeframe '{target_tf}' is not supported for on-demand signals. Supported timeframes: {', '.join(allowed_tfs)}."

        # Symbol resolution
        resolved_symbol: str | None = None
        if ctx.discovery_service is not None and hasattr(ctx.discovery_service, "resolve_symbol"):
            matched_sym, candidate_matches = ctx.discovery_service.resolve_symbol(coin_token)
            if matched_sym is not None:
                resolved_symbol = matched_sym
            elif len(candidate_matches) > 1:
                return (
                    f"Multiple trading pairs matched '{coin_token}': {', '.join(candidate_matches)}. "
                    f"Please specify the exact pair, e.g. /signal {candidate_matches[0]}"
                )
            elif len(candidate_matches) == 1:
                resolved_symbol = candidate_matches[0]
            else:
                return f"Coin '{coin_token}' was not found in exchange market metadata. Please check the symbol and try again."

            if hasattr(ctx.discovery_service, "get_market_metadata"):
                meta = ctx.discovery_service.get_market_metadata(resolved_symbol)
                if meta is not None and not meta.is_trading:
                    return f"Market {resolved_symbol} is currently inactive or non-trading on the exchange (status: {meta.status}). A reliable signal cannot currently be calculated."
        else:
            clean_c = coin_token.strip().upper()
            if not clean_c.endswith("USDT") and len(clean_c) <= 6:
                clean_c += "USDT"
            try:
                resolved_symbol = validate_symbol(clean_c)
            except ValidationError:
                return f"Invalid coin symbol '{coin_token}'."

        candlestick_client = ctx.candlestick_client
        if candlestick_client is None:
            from src.candlestick import CandlestickClient
            candlestick_client = CandlestickClient()

        signal_engine = ctx.signal_engine
        if signal_engine is None:
            from src.signals import SignalEngine
            signal_engine = SignalEngine(timeframe_aware_freshness=True)

        raw_min = getattr(signal_engine, "min_required_history", 30)
        min_history = raw_min if isinstance(raw_min, int) and not isinstance(raw_min, bool) else 30
        fetch_limit = max(ctx.candle_limit, min_history + 10)

        from src.candlestick import Candle
        from src.market_data import MarketDataError, StaleDataError
        try:
            raw_candles = candlestick_client.get_candles(
                symbol=resolved_symbol,
                timeframe=target_tf,
                limit=fetch_limit,
                closed_only=True,
            )
        except MarketDataError as exc:
            logger.warning("Market data error fetching on-demand candles for %s: %s", resolved_symbol, exc)
            return f"Market data error fetching candles for {resolved_symbol} ({target_tf}): {exc}. A reliable signal cannot currently be calculated."
        except Exception as exc:
            logger.warning("Unexpected error fetching on-demand candles for %s: %s", resolved_symbol, exc)
            return f"Market data unavailable for {resolved_symbol} ({target_tf}). A reliable signal cannot currently be calculated."

        closed_candles = [c for c in raw_candles if isinstance(c, Candle) and c.is_closed]
        if len(closed_candles) < min_history:
            return (
                f"Insufficient historical data for {resolved_symbol} ({target_tf}): "
                f"insufficient closed candles (received {len(closed_candles)}, minimum required is {min_history}). "
                "A reliable signal cannot currently be calculated."
            )

        try:
            trading_signal = signal_engine.generate_signal(closed_candles)
        except (StaleDataError, ValidationError) as exc:
            logger.warning("Signal validation error for %s: %s", resolved_symbol, exc)
            return f"Data freshness or validation error for {resolved_symbol} ({target_tf}): {exc}. A reliable signal cannot currently be calculated."
        except Exception as exc:
            logger.warning("Signal calculation error for %s: %s", resolved_symbol, exc)
            return f"Unable to calculate reliable signal for {resolved_symbol} ({target_tf}): {exc}."

        latest_candle = closed_candles[-1]
        utc_dt = datetime.fromtimestamp(latest_candle.close_time / 1000.0, tz=timezone.utc)
        utc_str = utc_dt.strftime("%Y-%m-%d %H:%M:%S UTC")
        latest_close = float(trading_signal.indicators.get("latest_close", latest_candle.close_price))
        trend_regime = str(trading_signal.indicators.get("trend_regime", "NEUTRAL"))

        price_str = f"${latest_close:,.2f}" if latest_close >= 1.0 else f"${latest_close:,.6f}"

        # Multi-Factor Confluence Analysis
        mf_engine = ctx.multi_factor_engine
        if mf_engine is None:
            from src.multi_factor import MultiFactorEngine
            mf_engine = MultiFactorEngine(candlestick_client=candlestick_client)

        meta = None
        if ctx.discovery_service is not None and hasattr(ctx.discovery_service, "get_market_metadata"):
            meta = ctx.discovery_service.get_market_metadata(resolved_symbol)

        try:
            mf_result = mf_engine.evaluate(
                symbol=resolved_symbol,
                baseline_signal=trading_signal,
                timeframe=target_tf,
                closed_candles=closed_candles,
                market_metadata=meta,
                reference_time_ms=latest_candle.close_time,
            )
        except Exception as mf_exc:
            logger.warning("Error evaluating multi-factor engine for %s: %s", resolved_symbol, mf_exc)
            mf_result = None

        final_decision = (
            mf_result.final_decision
            if mf_result is not None
            else (trading_signal.signal if trading_signal.signal in (SIGNAL_BUY, SIGNAL_SELL) else "NO_TRADE")
        )
        is_approved = mf_result.is_approved if mf_result is not None else (trading_signal.signal in (SIGNAL_BUY, SIGNAL_SELL))

        lines = [
            f"{ctx.bot_name} — On-Demand Signal",
            "",
            f"  Symbol:             {resolved_symbol}",
            f"  Timeframe:          {target_tf}",
            f"  Signal:             [{trading_signal.signal}]",
            f"  Final Decision:     [{final_decision}]",
        ]
        if mf_result is not None:
            lines.append(f"  Evidence Score:     {mf_result.evidence_score:.1f}/100 (Evidence metric, not probability)")

        lines.extend([
            f"  Latest Close:       {price_str}",
            f"  Trend Regime:       {trend_regime}",
            f"  Candle Close (UTC): {utc_str}",
            "",
            "Reason / Rationale:",
            f"  {trading_signal.rationale}",
        ])

        if trading_signal.indicators:
            lines.extend(["", "Key Indicators:"])
            for k in ("rsi", "sma_fast", "sma_slow", "macd", "macd_signal", "macd_hist", "atr"):
                if k in trading_signal.indicators:
                    v = trading_signal.indicators[k]
                    val_str = f"{v:,.4f}" if isinstance(v, float) and abs(v) < 10.0 else (f"{v:,.2f}" if isinstance(v, (int, float)) else str(v))
                    lines.append(f"  • {k.upper()}: {val_str}")

        # Multi-Factor Evidence Details
        if mf_result is not None:
            lines.extend([
                "",
                "Multi-Factor Confluence:",
                f"  • Technical (MTF):  {mf_result.technical_evidence.status} ({mf_result.technical_evidence.summary})",
                f"  • Volume Dynamics:  {mf_result.volume_evidence.status} (RVOL: {mf_result.volume_evidence.relative_volume:.2f}x; {mf_result.volume_evidence.summary})",
                f"  • Market Context:   {mf_result.market_context_evidence.status} (BTC: {mf_result.market_context_evidence.btc_regime}; {mf_result.market_context_evidence.summary})",
            ])
            news_line = f"  • News Sentiment:   {mf_result.news_evidence.overall_sentiment}"
            if mf_result.news_evidence.article_count > 0 and mf_result.news_evidence.articles:
                top_art = mf_result.news_evidence.articles[0]
                age_min = max(0, int((latest_candle.close_time - top_art.published_time_ms) / 60_000))
                news_line += f" ({top_art.source}, {age_min}m ago: \"{top_art.headline[:40]}...\")"
            else:
                news_line += f" ({mf_result.news_evidence.summary})"
            lines.append(news_line)

            if mf_result.conflicting_factors:
                lines.append(f"  • Conflicts:        {', '.join(mf_result.conflicting_factors)}")

            if mf_result.rejection_reasons:
                lines.extend(["", "Decision Rationale (NO TRADE):"])
                for rej in mf_result.rejection_reasons:
                    lines.append(f"  • {rej}")
            elif mf_result.approval_reason:
                lines.extend(["", "Decision Rationale (APPROVED):", f"  • {mf_result.approval_reason}"])

        # Trade Plan Calculation & Display
        if is_approved and trading_signal.signal in (SIGNAL_BUY, SIGNAL_SELL):
            raw_atr = trading_signal.indicators.get("atr")
            if (
                raw_atr is None
                or isinstance(raw_atr, bool)
                or not isinstance(raw_atr, (int, float))
                or not math.isfinite(raw_atr)
                or raw_atr <= 0.0
            ):
                lines.extend([
                    "",
                    "Trade Setup Plan:",
                    "  Status:             ATR unavailable (cannot calculate safe risk-defined trade levels)",
                ])
            else:
                tick_size = getattr(meta, "tick_size", None)
                precision = getattr(meta, "price_precision", None)

                from src.trade_plan import TradePlanCalculator
                calc = TradePlanCalculator()
                try:
                    plan = calc.calculate_trade_plan(
                        signal=trading_signal.signal,
                        entry_reference=latest_close,
                        atr=float(raw_atr),
                        symbol=resolved_symbol,
                        timeframe=target_tf,
                        candle_close_time=latest_candle.close_time,
                        tick_size=tick_size,
                        precision=precision,
                    )
                    entry_fmt = format_price(plan.entry_reference, prefix="$")
                    sl_fmt = format_price(plan.stop_loss, prefix="$")
                    risk_fmt = format_price(plan.risk_distance, prefix="$")
                    tp1_fmt = format_price(plan.take_profit_1, prefix="$")
                    tp2_fmt = format_price(plan.take_profit_2, prefix="$")
                    tp3_fmt = format_price(plan.take_profit_3, prefix="$")

                    lines.extend([
                        "",
                        "Trade Setup Plan:",
                        f"  Reference Entry:    {entry_fmt}",
                        f"  Stop Loss:          {sl_fmt}",
                        f"  Risk Distance:      {risk_fmt}",
                        f"  Take Profit 1 (1R): {tp1_fmt} (1:{plan.reward_risk_ratio_1:.2f} R:R)",
                        f"  Take Profit 2 (2R): {tp2_fmt} (1:{plan.reward_risk_ratio_2:.2f} R:R)",
                        f"  Take Profit 3 (3R): {tp3_fmt} (1:{plan.reward_risk_ratio_3:.2f} R:R)",
                    ])
                except ValidationError as exc:
                    lines.extend([
                        "",
                        "Trade Setup Plan:",
                        f"  Status:             Invalid price precision or ordering ({exc})",
                    ])
        elif trading_signal.signal in (SIGNAL_BUY, SIGNAL_SELL) and not is_approved:
            lines.extend([
                "",
                "Trade Setup Plan:",
                f"  Status:             NO TRADE ({final_decision}). Multi-factor filters rejected candidate setup. Trade levels are not applicable.",
            ])
        elif trading_signal.signal == SIGNAL_HOLD:
            lines.extend([
                "",
                "Trade Setup Plan:",
                "  Status:             No trade setup (Signal is HOLD). Trade levels are not applicable.",
            ])

        lines.extend([
            "",
            "Note: Prices are reference estimates only. No real orders are placed.",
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
    def consecutive_errors_count(self) -> int:
        """Return the current count of consecutive polling errors."""
        return self._consecutive_errors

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

        from src.telegram_notifier import (
            TelegramConnectionResetError,
            TelegramRateLimitError,
            TelegramServerError,
            TelegramTimeoutError,
            _sanitize_text,
        )

        try:
            updates = self._client.get_updates(
                offset=self._current_offset,
                timeout_seconds=self._poll_timeout_seconds,
            )
            self._consecutive_errors = 0
        except TelegramTimeoutError as exc:
            # Bounded read/polling timeout: expected during normal long-polling when no updates arrive
            token = getattr(getattr(self._client, "config", None), "bot_token", None)
            sanitized = _sanitize_text(str(exc), token)
            logger.debug(
                "Telegram long-polling request timed out with no updates (%s).",
                sanitized,
            )
            return 0
        except TelegramConnectionResetError as exc:
            self._consecutive_errors += 1
            backoff = min(10.0, 0.5 * (2 ** min(self._consecutive_errors, 5)))
            token = getattr(getattr(self._client, "config", None), "bot_token", None)
            sanitized = _sanitize_text(str(exc), token)
            logger.warning(
                "Telegram connection dropped or reset (%s); reconnecting after %.1fs.",
                sanitized,
                backoff,
            )
            if not self._stop_event.is_set():
                if self._sleep_fn is time.sleep:
                    self._stop_event.wait(backoff)
                else:
                    self._sleep_fn(backoff)
            return 0
        except TelegramServerError as exc:
            self._consecutive_errors += 1
            backoff = min(15.0, 1.0 * (2 ** min(self._consecutive_errors, 4)))
            token = getattr(getattr(self._client, "config", None), "bot_token", None)
            sanitized = _sanitize_text(str(exc), token)
            logger.warning(
                "Telegram server error (%s); backing off for %.1fs.",
                sanitized,
                backoff,
            )
            if not self._stop_event.is_set():
                if self._sleep_fn is time.sleep:
                    self._stop_event.wait(backoff)
                else:
                    self._sleep_fn(backoff)
            return 0
        except TelegramRateLimitError as exc:
            self._consecutive_errors += 1
            retry_after = getattr(exc, "retry_after", None)
            backoff = (
                float(retry_after)
                if retry_after is not None and retry_after > 0
                else min(30.0, 2.0 * (2 ** min(self._consecutive_errors, 4)))
            )
            token = getattr(getattr(self._client, "config", None), "bot_token", None)
            sanitized = _sanitize_text(str(exc), token)
            logger.warning(
                "Telegram rate limit exceeded (%s); backing off for %.1fs.",
                sanitized,
                backoff,
            )
            if not self._stop_event.is_set():
                if self._sleep_fn is time.sleep:
                    self._stop_event.wait(backoff)
                else:
                    self._sleep_fn(backoff)
            return 0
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
            if not self._stop_event.is_set():
                if self._sleep_fn is time.sleep:
                    self._stop_event.wait(backoff)
                else:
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
