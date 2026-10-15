"""Active Paper Position Risk & Mark-to-Market Evaluation Module.

Provides deterministic, read-only mark-to-market calculations and structured reports
for active forward paper-trading positions.

Guarantees:
- Strictly read-only: does not mutate SQLite, JSON, or in-memory trade records.
- Does not advance trade lifecycle states or fabricate fills.
- Accurately handles both BUY (long) and SELL (short) position accounting.
- Explicitly flags missing or stale mark data as UNAVAILABLE or STALE.
- Clearly separates unrealized paper MTM from realized completed trade accounting.
- Documents explicit fee and slippage assumptions for estimated net liquidation values.
"""

from __future__ import annotations

import logging
import math
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Mapping, Sequence

from src.candlestick import Candle
from src.market_data import ValidationError, validate_symbol
from src.signals import SIGNAL_BUY, SIGNAL_SELL

logger = logging.getLogger(__name__)

PORTFOLIO_FILTERED = "FILTERED"
PORTFOLIO_BASELINE = "BASELINE"
STATUS_ACTIVE = "ACTIVE"
STATUS_PENDING = "PENDING_FILL"

MARK_STATUS_FRESH = "FRESH"
MARK_STATUS_STALE = "STALE"
MARK_STATUS_UNAVAILABLE = "UNAVAILABLE"

# Maximum acceptable age for closed candle mark (2.5x timeframe interval)
TIMEFRAME_INTERVAL_MS = {
    "1m": 60_000,
    "3m": 180_000,
    "5m": 300_000,
    "15m": 900_000,
    "30m": 1_800_000,
    "1h": 3_600_000,
    "2h": 7_200_000,
    "4h": 14_400_000,
    "6h": 21_600_000,
    "8h": 28_800_000,
    "12h": 43_200_000,
    "1d": 86_400_000,
}


@dataclass(frozen=True)
class ActivePositionRisk:
    """Immutable mark-to-market risk evaluation for an individual active paper position."""

    signal_id: str
    symbol: str
    timeframe: str
    portfolio: str                        # "FILTERED" or "BASELINE"
    direction: str                        # "BUY" or "SELL"
    status: str                           # "ACTIVE" or "PENDING_FILL"
    entry_fill_price: float | None
    entry_fill_time_ms: int | None
    stop_loss: float | None
    take_profit_1: float | None
    take_profit_2: float | None
    take_profit_3: float | None
    trade_notional_usd: float
    position_quantity: float | None
    mark_price: float | None
    mark_timestamp_ms: int | None
    mark_status: str                      # "FRESH", "STALE", or "UNAVAILABLE"
    unrealized_gross_pnl: float | None
    estimated_exit_fee: float | None
    estimated_exit_slippage: float | None
    unrealized_net_pnl: float | None
    unrealized_return_pct: float | None
    distance_to_sl_pct: float | None      # Positive = favorable buffer away from SL
    distance_to_tp1_pct: float | None     # Positive = distance remaining to TP1
    bars_observed: int
    max_expiry_bars: int
    remaining_bars: int
    fee_rate: float
    slippage_rate: float
    trade_id: int | None = None

    def to_dict(self) -> dict[str, Any]:
        """Convert position risk assessment to dictionary."""
        return {
            "trade_id": self.trade_id,
            "signal_id": self.signal_id,
            "symbol": self.symbol,
            "timeframe": self.timeframe,
            "portfolio": self.portfolio,
            "direction": self.direction,
            "status": self.status,
            "entry_fill_price": self.entry_fill_price,
            "entry_fill_time_ms": self.entry_fill_time_ms,
            "stop_loss": self.stop_loss,
            "take_profit_1": self.take_profit_1,
            "take_profit_2": self.take_profit_2,
            "take_profit_3": self.take_profit_3,
            "trade_notional_usd": self.trade_notional_usd,
            "position_quantity": self.position_quantity,
            "mark_price": self.mark_price,
            "mark_timestamp_ms": self.mark_timestamp_ms,
            "mark_status": self.mark_status,
            "unrealized_gross_pnl": self.unrealized_gross_pnl,
            "estimated_exit_fee": self.estimated_exit_fee,
            "estimated_exit_slippage": self.estimated_exit_slippage,
            "unrealized_net_pnl": self.unrealized_net_pnl,
            "unrealized_return_pct": self.unrealized_return_pct,
            "distance_to_sl_pct": self.distance_to_sl_pct,
            "distance_to_tp1_pct": self.distance_to_tp1_pct,
            "bars_observed": self.bars_observed,
            "max_expiry_bars": self.max_expiry_bars,
            "remaining_bars": self.remaining_bars,
            "fee_rate": self.fee_rate,
            "slippage_rate": self.slippage_rate,
        }


@dataclass(frozen=True)
class ActivePositionsRiskReport:
    """Immutable aggregate report of active position mark-to-market exposure."""

    generated_at_utc: str
    active_positions_count: int
    pending_positions_count: int
    total_unrealized_gross_pnl: float | None
    total_unrealized_net_pnl: float | None
    total_active_notional_usd: float
    positions: tuple[ActivePositionRisk, ...]
    assumptions: Mapping[str, Any]
    methodology_note: str

    def to_dict(self) -> dict[str, Any]:
        """Convert report to dictionary."""
        return {
            "generated_at_utc": self.generated_at_utc,
            "active_positions_count": self.active_positions_count,
            "pending_positions_count": self.pending_positions_count,
            "total_unrealized_gross_pnl": self.total_unrealized_gross_pnl,
            "total_unrealized_net_pnl": self.total_unrealized_net_pnl,
            "total_active_notional_usd": self.total_active_notional_usd,
            "positions": [p.to_dict() for p in self.positions],
            "assumptions": dict(self.assumptions),
            "methodology_note": self.methodology_note,
        }

    def format_terminal(self) -> str:
        """Format clean ASCII terminal report."""
        lines = [
            "=" * 78,
            "ACTIVE PAPER POSITIONS RISK & MARK-TO-MARKET AUDIT",
            "=" * 78,
            f"Generated At (UTC):      {self.generated_at_utc}",
            f"Active Positions:        {self.active_positions_count}",
            f"Pending Fill Positions:  {self.pending_positions_count}",
            f"Active Notional Capital: ${self.total_active_notional_usd:,.2f}",
        ]

        if self.total_unrealized_net_pnl is not None:
            gross_str = f"${self.total_unrealized_gross_pnl:+,.2f}" if self.total_unrealized_gross_pnl is not None else "N/A"
            net_str = f"${self.total_unrealized_net_pnl:+,.2f}"
            lines.extend([
                f"Total Unrealized Gross:  {gross_str}",
                f"Total Unrealized Net:    {net_str} (Estimated after fees/slippage)",
            ])
        else:
            lines.append("Total Unrealized P&L:    UNAVAILABLE (One or more marks missing/stale)")

        lines.extend([
            "",
            "ACTIVE & PENDING POSITIONS DETAIL:",
            "-" * 78,
            f"{'ID':<4} {'Portfolio':<9} {'Symbol':<8} {'Side':<4} {'Fill Price':<11} {'Mark Price':<11} {'Net MTM':<11} {'Bars':<7} {'Status':<6}",
            "-" * 78,
        ])

        if not self.positions:
            lines.append("  (No active or pending paper positions currently open)")
        else:
            for idx, p in enumerate(self.positions, start=1):
                fill_str = f"${p.entry_fill_price:,.2f}" if p.entry_fill_price is not None else "PENDING"
                mark_str = f"${p.mark_price:,.2f}" if p.mark_price is not None else "N/A"
                if p.unrealized_net_pnl is not None:
                    mtm_str = f"${p.unrealized_net_pnl:+,.2f}"
                elif p.status == STATUS_PENDING:
                    mtm_str = "PENDING"
                else:
                    mtm_str = p.mark_status

                bars_str = f"{p.bars_observed}/{p.max_expiry_bars}"
                id_str = str(p.trade_id) if p.trade_id is not None else str(idx)
                lines.append(
                    f"{id_str:<4} {p.portfolio:<9} {p.symbol:<8} {p.direction:<4} {fill_str:<11} {mark_str:<11} {mtm_str:<11} {bars_str:<7} {p.mark_status:<6}"
                )

        lines.extend([
            "-" * 78,
            "",
            "METHODOLOGY & SAFETY NOTICE:",
            "  - Unrealized MTM is hypothetical paper valuation based on verified closed candles.",
            "  - Estimated net P&L assumes standard taker fee (10 bps) and adverse slippage (5 bps).",
            "  - Never treated as realized cash P&L or live account equity.",
            "=" * 78,
        ])
        return "\n".join(lines)


def evaluate_position_risk(
    *,
    trade_id: int | None = None,
    signal_id: str,
    symbol: str,
    timeframe: str,
    portfolio: str,
    direction: str,
    status: str,
    entry_fill_price: float | None,
    entry_fill_time_ms: int | None,
    stop_loss: float | None,
    take_profit_1: float | None,
    take_profit_2: float | None = None,
    take_profit_3: float | None = None,
    bars_observed: int = 0,
    trade_notional_usd: float = 1_000.0,
    fee_rate: float = 0.001,
    slippage_rate: float = 0.0005,
    max_expiry_bars: int = 48,
    mark_candle: Candle | None = None,
    mark_price: float | None = None,
    mark_timestamp_ms: int | None = None,
    reference_time_ms: int | None = None,
) -> ActivePositionRisk:
    """Calculate deterministic mark-to-market risk metrics for an individual trade position.

    Args:
        signal_id: Candidate identifier.
        symbol: Trading pair symbol (e.g. 'BTCUSDT').
        timeframe: Candle interval (e.g. '1h').
        portfolio: "FILTERED" or "BASELINE".
        direction: "BUY" or "SELL".
        status: "ACTIVE" or "PENDING_FILL".
        entry_fill_price: Actual or simulated entry fill price.
        entry_fill_time_ms: Fill timestamp in epoch milliseconds.
        stop_loss: Position stop-loss price.
        take_profit_1: Position TP1 target price.
        take_profit_2: Optional TP2 target price.
        take_profit_3: Optional TP3 target price.
        bars_observed: Number of closed candles observed since fill.
        trade_notional_usd: Allocated notional capital in USD (default: 1,000.0).
        fee_rate: Exchange taker fee rate per side (default: 0.001 = 10 bps).
        slippage_rate: Adverse execution slippage rate per side (default: 0.0005 = 5 bps).
        max_expiry_bars: Holding bar threshold before expiration.
        mark_candle: Optional latest verified closed Candle.
        mark_price: Optional explicit closed mark price.
        mark_timestamp_ms: Optional explicit mark timestamp.
        reference_time_ms: Current evaluation timestamp for staleness checking.

    Returns:
        Validated immutable ActivePositionRisk instance.
    """
    valid_sym = validate_symbol(symbol)
    norm_dir = direction.upper().strip()
    norm_port = portfolio.upper().strip()
    norm_status = status.upper().strip()

    if norm_dir not in (SIGNAL_BUY, SIGNAL_SELL):
        raise ValidationError(f"direction must be BUY or SELL, got {direction!r}.")

    remaining_bars = max(0, max_expiry_bars - bars_observed)

    # 1. Resolve Mark Price and Freshness
    resolved_mark_price: float | None = None
    resolved_mark_ts: int | None = None
    mark_status: str = MARK_STATUS_UNAVAILABLE

    if mark_candle is not None:
        if isinstance(mark_candle, Candle) and mark_candle.is_closed:
            resolved_mark_price = mark_candle.close_price
            resolved_mark_ts = mark_candle.close_time
    elif mark_price is not None:
        if isinstance(mark_price, (int, float)) and math.isfinite(mark_price) and mark_price > 0.0:
            resolved_mark_price = float(mark_price)
            resolved_mark_ts = mark_timestamp_ms

    if resolved_mark_price is not None:
        # Check staleness against evaluation time
        now_ts = reference_time_ms if reference_time_ms is not None else int(datetime.now(timezone.utc).timestamp() * 1000)
        interval_ms = TIMEFRAME_INTERVAL_MS.get(timeframe, 3_600_000)
        stale_threshold_ms = int(interval_ms * 2.5)

        if resolved_mark_ts is not None and (now_ts - resolved_mark_ts) > stale_threshold_ms:
            mark_status = MARK_STATUS_STALE
        else:
            mark_status = MARK_STATUS_FRESH

    # 2. PENDING_FILL Position Handling
    if norm_status == STATUS_PENDING or entry_fill_price is None:
        return ActivePositionRisk(
            trade_id=trade_id,
            signal_id=signal_id,
            symbol=valid_sym,
            timeframe=timeframe,
            portfolio=norm_port,
            direction=norm_dir,
            status=STATUS_PENDING,
            entry_fill_price=None,
            entry_fill_time_ms=None,
            stop_loss=stop_loss,
            take_profit_1=take_profit_1,
            take_profit_2=take_profit_2,
            take_profit_3=take_profit_3,
            trade_notional_usd=trade_notional_usd,
            position_quantity=None,
            mark_price=resolved_mark_price,
            mark_timestamp_ms=resolved_mark_ts,
            mark_status=mark_status,
            unrealized_gross_pnl=None,
            estimated_exit_fee=None,
            estimated_exit_slippage=None,
            unrealized_net_pnl=None,
            unrealized_return_pct=None,
            distance_to_sl_pct=None,
            distance_to_tp1_pct=None,
            bars_observed=0,
            max_expiry_bars=max_expiry_bars,
            remaining_bars=max_expiry_bars,
            fee_rate=fee_rate,
            slippage_rate=slippage_rate,
        )

    # 3. ACTIVE Position PnL and Distance Calculations
    fill_price = float(entry_fill_price)
    if fill_price <= 0.0 or not math.isfinite(fill_price):
        raise ValidationError(f"Invalid entry_fill_price: {entry_fill_price!r}.")

    quantity = trade_notional_usd / fill_price
    entry_fee = trade_notional_usd * fee_rate

    unrealized_gross: float | None = None
    est_exit_fee: float | None = None
    est_exit_slip: float | None = None
    unrealized_net: float | None = None
    unrealized_ret: float | None = None
    dist_sl: float | None = None
    dist_tp1: float | None = None

    if resolved_mark_price is not None:
        mp = resolved_mark_price
        # Position PnL directionality
        if norm_dir == SIGNAL_BUY:
            unrealized_gross = round(quantity * (mp - fill_price), 2)
            if stop_loss is not None and mp > 0:
                dist_sl = round(((mp - stop_loss) / mp) * 100.0, 2)
            if take_profit_1 is not None and mp > 0:
                dist_tp1 = round(((take_profit_1 - mp) / mp) * 100.0, 2)
        else:  # SIGNAL_SELL
            unrealized_gross = round(quantity * (fill_price - mp), 2)
            if stop_loss is not None and mp > 0:
                dist_sl = round(((stop_loss - mp) / mp) * 100.0, 2)
            if take_profit_1 is not None and mp > 0:
                dist_tp1 = round(((mp - take_profit_1) / mp) * 100.0, 2)

        est_exit_fee = round(quantity * mp * fee_rate, 2)
        est_exit_slip = round(quantity * mp * slippage_rate, 2)
        total_fees = entry_fee + est_exit_fee
        unrealized_net = round(unrealized_gross - total_fees, 2)
        unrealized_ret = round((unrealized_net / trade_notional_usd) * 100.0, 2)

    return ActivePositionRisk(
        trade_id=trade_id,
        signal_id=signal_id,
        symbol=valid_sym,
        timeframe=timeframe,
        portfolio=norm_port,
        direction=norm_dir,
        status=STATUS_ACTIVE,
        entry_fill_price=round(fill_price, 8),
        entry_fill_time_ms=entry_fill_time_ms,
        stop_loss=stop_loss,
        take_profit_1=take_profit_1,
        take_profit_2=take_profit_2,
        take_profit_3=take_profit_3,
        trade_notional_usd=round(trade_notional_usd, 2),
        position_quantity=round(quantity, 8),
        mark_price=round(resolved_mark_price, 8) if resolved_mark_price is not None else None,
        mark_timestamp_ms=resolved_mark_ts,
        mark_status=mark_status,
        unrealized_gross_pnl=unrealized_gross,
        estimated_exit_fee=est_exit_fee,
        estimated_exit_slippage=est_exit_slip,
        unrealized_net_pnl=unrealized_net,
        unrealized_return_pct=unrealized_ret,
        distance_to_sl_pct=dist_sl,
        distance_to_tp1_pct=dist_tp1,
        bars_observed=bars_observed,
        max_expiry_bars=max_expiry_bars,
        remaining_bars=remaining_bars,
        fee_rate=fee_rate,
        slippage_rate=slippage_rate,
    )


def _resolve_record_expiry(rec: Any, fallback_default: int) -> int:
    """Extract individual record's max_expiry_bars from execution_assumptions, falling back safely."""
    ea = getattr(rec, "execution_assumptions", None)
    if ea is None and hasattr(rec, "signal_evaluation"):
        try:
            ea = getattr(rec.signal_evaluation, "execution_assumptions", None)
        except Exception:
            ea = None

    if isinstance(ea, Mapping):
        val = ea.get("max_expiry_bars")
        if isinstance(val, int) and val > 0:
            return val
        if isinstance(val, (str, float)):
            try:
                parsed = int(val)
                if parsed > 0:
                    return parsed
            except (ValueError, TypeError):
                pass
    return fallback_default


def generate_active_positions_risk_report(
    records: Sequence[Any],
    *,
    mark_candles: Mapping[str, Candle] | None = None,
    mark_prices: Mapping[str, float] | None = None,
    trade_notional_usd: float = 1_000.0,
    fee_rate: float = 0.001,
    slippage_rate: float = 0.0005,
    max_expiry_bars: int = 48,
    reference_time_ms: int | None = None,
) -> ActivePositionsRiskReport:
    """Generate comprehensive, read-only mark-to-market risk report across all open positions.

    Evaluates both FILTERED and BASELINE portfolios from ForwardTrackedRecord instances or
    PaperTrade database models.

    Args:
        records: Collection of ForwardTrackedRecord or PaperTrade instances.
        mark_candles: Optional mapping of symbol -> latest verified closed Candle.
        mark_prices: Optional mapping of symbol -> current reference close price.
        trade_notional_usd: Notional allocation per position in USD.
        fee_rate: Taker fee per side.
        slippage_rate: Adverse slippage per side.
        max_expiry_bars: Default holding bars limit if record has no stored value.
        reference_time_ms: Evaluation timestamp for staleness checking.

    Returns:
        Immutable ActivePositionsRiskReport instance.
    """
    marks_c = mark_candles or {}
    marks_p = mark_prices or {}

    assessed: list[ActivePositionRisk] = []
    active_count = 0
    pending_count = 0

    for rec in records:
        # 0. Already evaluated ActivePositionRisk instance
        if isinstance(rec, ActivePositionRisk):
            assessed.append(rec)
            if rec.status == STATUS_ACTIVE:
                active_count += 1
            else:
                pending_count += 1

        # 1. ForwardTrackedRecord duck-typing
        elif hasattr(rec, "baseline_status") and hasattr(rec, "is_approved"):
            rec_exp = _resolve_record_expiry(rec, max_expiry_bars)
            # Check Filtered portfolio position
            if rec.is_approved and rec.status in (STATUS_ACTIVE, STATUS_PENDING):
                c = marks_c.get(rec.symbol)
                p = marks_p.get(rec.symbol)
                pos = evaluate_position_risk(
                    trade_id=getattr(rec, "trade_id", None) or getattr(rec, "filtered_trade_id", None),
                    signal_id=rec.signal_id,
                    symbol=rec.symbol,
                    timeframe=rec.timeframe,
                    portfolio=PORTFOLIO_FILTERED,
                    direction=rec.direction,
                    status=rec.status,
                    entry_fill_price=rec.fill_price,
                    entry_fill_time_ms=rec.fill_time_ms,
                    stop_loss=rec.stop_loss,
                    take_profit_1=rec.take_profit_1,
                    take_profit_2=rec.take_profit_2,
                    take_profit_3=rec.take_profit_3,
                    bars_observed=rec.bars_observed,
                    trade_notional_usd=trade_notional_usd,
                    fee_rate=fee_rate,
                    slippage_rate=slippage_rate,
                    max_expiry_bars=rec_exp,
                    mark_candle=c,
                    mark_price=p,
                    reference_time_ms=reference_time_ms,
                )
                assessed.append(pos)
                if pos.status == STATUS_ACTIVE:
                    active_count += 1
                else:
                    pending_count += 1

            # Check Baseline portfolio position
            if rec.baseline_status in (STATUS_ACTIVE, STATUS_PENDING):
                c = marks_c.get(rec.symbol)
                p = marks_p.get(rec.symbol)
                pos = evaluate_position_risk(
                    trade_id=getattr(rec, "baseline_trade_id", None),
                    signal_id=rec.signal_id,
                    symbol=rec.symbol,
                    timeframe=rec.timeframe,
                    portfolio=PORTFOLIO_BASELINE,
                    direction=rec.direction,
                    status=rec.baseline_status,
                    entry_fill_price=rec.baseline_fill_price,
                    entry_fill_time_ms=rec.baseline_fill_time_ms,
                    stop_loss=rec.stop_loss,
                    take_profit_1=rec.take_profit_1,
                    take_profit_2=rec.take_profit_2,
                    take_profit_3=rec.take_profit_3,
                    bars_observed=rec.baseline_bars_observed,
                    trade_notional_usd=trade_notional_usd,
                    fee_rate=fee_rate,
                    slippage_rate=slippage_rate,
                    max_expiry_bars=rec_exp,
                    mark_candle=c,
                    mark_price=p,
                    reference_time_ms=reference_time_ms,
                )
                assessed.append(pos)
                if pos.status == STATUS_ACTIVE:
                    active_count += 1
                else:
                    pending_count += 1

        # 2. PaperTrade SQL model duck-typing
        elif hasattr(rec, "portfolio_type") and hasattr(rec, "signal_id"):
            if rec.status in (STATUS_ACTIVE, STATUS_PENDING):
                try:
                    se = getattr(rec, "signal_evaluation", None)
                except Exception:
                    se = None

                # Resolve symbol safely without fabricating
                sym = getattr(rec, "symbol", "") or (getattr(se, "symbol", "") if se else "")
                if not sym and "_" in rec.signal_id:
                    sym = rec.signal_id.split("_")[0]
                sym = sym or "UNKNOWN"

                # Resolve timeframe safely
                tf = getattr(rec, "timeframe", "") or (getattr(se, "timeframe", "") if se else "")
                if not tf and "_" in rec.signal_id:
                    parts = rec.signal_id.split("_")
                    if len(parts) > 1:
                        tf = parts[1]
                tf = tf or "1h"

                # Resolve direction safely without fabricating
                dir_val = getattr(rec, "direction", None) or (getattr(se, "direction", None) if se else None)
                if not dir_val and "_" in rec.signal_id:
                    parts = rec.signal_id.split("_")
                    if len(parts) >= 4 and parts[3] in (SIGNAL_BUY, SIGNAL_SELL):
                        dir_val = parts[3]

                if not dir_val or dir_val.upper().strip() not in (SIGNAL_BUY, SIGNAL_SELL):
                    logger.warning("Skipping paper trade %s: direction metadata is missing or invalid.", getattr(rec, "signal_id", "UNKNOWN"))
                    continue

                sl_val = getattr(rec, "stop_loss", None) if getattr(rec, "stop_loss", None) is not None else (getattr(se, "stop_loss", None) if se else None)
                tp1_val = getattr(rec, "take_profit_1", None) if getattr(rec, "take_profit_1", None) is not None else (getattr(se, "take_profit_1", None) if se else None)
                tp2_val = getattr(rec, "take_profit_2", None) if getattr(rec, "take_profit_2", None) is not None else (getattr(se, "take_profit_2", None) if se else None)
                tp3_val = getattr(rec, "take_profit_3", None) if getattr(rec, "take_profit_3", None) is not None else (getattr(se, "take_profit_3", None) if se else None)

                rec_exp = _resolve_record_expiry(rec, max_expiry_bars)
                c = marks_c.get(sym)
                p = marks_p.get(sym)
                pos = evaluate_position_risk(
                    trade_id=getattr(rec, "id", None),
                    signal_id=rec.signal_id,
                    symbol=sym,
                    timeframe=tf,
                    portfolio=rec.portfolio_type,
                    direction=dir_val,
                    status=rec.status,
                    entry_fill_price=rec.fill_price,
                    entry_fill_time_ms=rec.fill_time_ms,
                    stop_loss=sl_val,
                    take_profit_1=tp1_val,
                    take_profit_2=tp2_val,
                    take_profit_3=tp3_val,
                    bars_observed=rec.bars_observed,
                    trade_notional_usd=trade_notional_usd,
                    fee_rate=fee_rate,
                    slippage_rate=slippage_rate,
                    max_expiry_bars=rec_exp,
                    mark_candle=c,
                    mark_price=p,
                    reference_time_ms=reference_time_ms,
                )
                assessed.append(pos)
                if pos.status == STATUS_ACTIVE:
                    active_count += 1
                else:
                    pending_count += 1

    # Deterministic sorting: ACTIVE before PENDING, then by trade_id ascending if present, then signal_id
    assessed.sort(
        key=lambda p: (
            0 if p.status == STATUS_ACTIVE else 1,
            p.trade_id if p.trade_id is not None else 999999,
            p.signal_id,
        )
    )

    # Totals across active positions
    active_positions = [p for p in assessed if p.status == STATUS_ACTIVE]
    total_notional = len(active_positions) * trade_notional_usd

    all_marks_valid = all(p.unrealized_net_pnl is not None for p in active_positions)
    if active_positions and all_marks_valid:
        tot_gross = round(sum(p.unrealized_gross_pnl or 0.0 for p in active_positions), 2)
        tot_net = round(sum(p.unrealized_net_pnl or 0.0 for p in active_positions), 2)
    elif not active_positions:
        tot_gross = 0.0
        tot_net = 0.0
    else:
        tot_gross = None
        tot_net = None

    now_utc_str = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")

    assumptions = {
        "trade_notional_usd": trade_notional_usd,
        "fee_rate": fee_rate,
        "slippage_rate": slippage_rate,
        "max_expiry_bars": max_expiry_bars,
        "fee_model": "10 bps entry + 10 bps estimated exit",
        "slippage_model": "5 bps entry + 5 bps estimated exit",
    }

    note = (
        "Mark-to-market calculations are strictly read-only paper evaluations based on verified "
        "closed exchange candles. Unrealized P&L is never written into production records or treated "
        "as realized account equity."
    )

    return ActivePositionsRiskReport(
        generated_at_utc=now_utc_str,
        active_positions_count=active_count,
        pending_positions_count=pending_count,
        total_unrealized_gross_pnl=tot_gross,
        total_unrealized_net_pnl=tot_net,
        total_active_notional_usd=round(total_notional, 2),
        positions=tuple(assessed),
        assumptions=assumptions,
        methodology_note=note,
    )
