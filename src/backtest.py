"""Backtesting Engine Module.

Deterministic, in-memory historical backtesting engine evaluating
SignalEngine strategies against historical candlestick data for spot long-only portfolios.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from types import MappingProxyType
from typing import Any, Sequence

from src.analysis import MarketAnalyzer
from src.candlestick import Candle
from src.indicators import validate_candle_series
from src.market_data import ValidationError
from src.signals import (
    SIGNAL_BUY,
    SIGNAL_HOLD,
    SIGNAL_SELL,
    SUPPORTED_SIGNALS,
    SignalEngine,
    TradingSignal,
)


# ==============================================================================
# Configuration
# ==============================================================================

@dataclass(frozen=True)
class BacktestConfig:
    """Configuration parameters for historical backtesting simulation."""

    initial_capital: float = 10_000.0
    fee_rate: float = 0.001
    slippage_rate: float = 0.0005
    trade_allocation: float = 1.0

    def __post_init__(self) -> None:
        """Validate backtest configuration parameters strictly."""
        # Initial capital validation: positive and finite
        if isinstance(self.initial_capital, bool) or not isinstance(self.initial_capital, (int, float)):
            raise ValidationError(
                f"initial_capital must be numeric float, got {type(self.initial_capital).__name__} ({self.initial_capital!r})."
            )
        f_cap = float(self.initial_capital)
        if not math.isfinite(f_cap) or f_cap <= 0.0:
            raise ValidationError(f"initial_capital must be positive and finite, got {self.initial_capital!r}.")
        object.__setattr__(self, "initial_capital", f_cap)

        # Fee rate validation: finite and nonnegative
        if isinstance(self.fee_rate, bool) or not isinstance(self.fee_rate, (int, float)):
            raise ValidationError(
                f"fee_rate must be numeric float, got {type(self.fee_rate).__name__} ({self.fee_rate!r})."
            )
        f_fee = float(self.fee_rate)
        if not math.isfinite(f_fee) or f_fee < 0.0:
            raise ValidationError(f"fee_rate must be finite and nonnegative, got {self.fee_rate!r}.")
        object.__setattr__(self, "fee_rate", f_fee)

        # Slippage rate validation: finite and nonnegative
        if isinstance(self.slippage_rate, bool) or not isinstance(self.slippage_rate, (int, float)):
            raise ValidationError(
                f"slippage_rate must be numeric float, got {type(self.slippage_rate).__name__} ({self.slippage_rate!r})."
            )
        f_slip = float(self.slippage_rate)
        if not math.isfinite(f_slip) or f_slip < 0.0:
            raise ValidationError(f"slippage_rate must be finite and nonnegative, got {self.slippage_rate!r}.")
        object.__setattr__(self, "slippage_rate", f_slip)

        # Trade allocation validation: finite, > 0.0 and <= 1.0
        if isinstance(self.trade_allocation, bool) or not isinstance(self.trade_allocation, (int, float)):
            raise ValidationError(
                f"trade_allocation must be numeric float, got {type(self.trade_allocation).__name__} ({self.trade_allocation!r})."
            )
        f_alloc = float(self.trade_allocation)
        if not math.isfinite(f_alloc) or f_alloc <= 0.0 or f_alloc > 1.0:
            raise ValidationError(
                f"trade_allocation must satisfy 0.0 < trade_allocation <= 1.0, got {self.trade_allocation!r}."
            )
        object.__setattr__(self, "trade_allocation", f_alloc)


# ==============================================================================
# Hypothetical Trade Record
# ==============================================================================

@dataclass(frozen=True)
class HypotheticalTrade:
    """Immutable record of an executed hypothetical backtest trade."""

    trade_id: int
    symbol: str
    entry_bar_index: int
    exit_bar_index: int
    entry_time: int
    exit_time: int
    entry_price: float
    exit_price: float
    quantity: float
    gross_pnl: float
    net_pnl: float
    return_pct: float
    fees_paid: float
    slippage_cost: float
    exit_reason: str

    def __post_init__(self) -> None:
        """Validate trade record fields and enforce immutability."""
        if isinstance(self.trade_id, bool) or not isinstance(self.trade_id, int) or self.trade_id <= 0:
            raise ValidationError(f"trade_id must be positive int, got {self.trade_id!r}.")
        if not isinstance(self.symbol, str) or not self.symbol:
            raise ValidationError(f"symbol must be non-empty str, got {self.symbol!r}.")
        if isinstance(self.entry_bar_index, bool) or not isinstance(self.entry_bar_index, int) or self.entry_bar_index < 0:
            raise ValidationError(f"entry_bar_index must be non-negative int, got {self.entry_bar_index!r}.")
        if (
            isinstance(self.exit_bar_index, bool)
            or not isinstance(self.exit_bar_index, int)
            or self.exit_bar_index < self.entry_bar_index
        ):
            raise ValidationError(
                f"exit_bar_index ({self.exit_bar_index!r}) must be >= entry_bar_index ({self.entry_bar_index!r})."
            )
        if isinstance(self.entry_time, bool) or not isinstance(self.entry_time, int) or self.entry_time <= 0:
            raise ValidationError(f"entry_time must be positive int, got {self.entry_time!r}.")
        if isinstance(self.exit_time, bool) or not isinstance(self.exit_time, int) or self.exit_time < self.entry_time:
            raise ValidationError(f"exit_time ({self.exit_time!r}) must be >= entry_time ({self.entry_time!r}).")

        for name, val in (
            ("entry_price", self.entry_price),
            ("exit_price", self.exit_price),
            ("quantity", self.quantity),
        ):
            if isinstance(val, bool) or not isinstance(val, (int, float)) or not math.isfinite(val) or val <= 0.0:
                raise ValidationError(f"{name} must be positive finite float, got {val!r}.")
            object.__setattr__(self, name, float(val))

        for name, val in (
            ("gross_pnl", self.gross_pnl),
            ("net_pnl", self.net_pnl),
            ("return_pct", self.return_pct),
        ):
            if isinstance(val, bool) or not isinstance(val, (int, float)) or not math.isfinite(val):
                raise ValidationError(f"{name} must be finite float, got {val!r}.")
            object.__setattr__(self, name, float(val))

        for name, val in (
            ("fees_paid", self.fees_paid),
            ("slippage_cost", self.slippage_cost),
        ):
            if isinstance(val, bool) or not isinstance(val, (int, float)) or not math.isfinite(val) or val < 0.0:
                raise ValidationError(f"{name} must be non-negative finite float, got {val!r}.")
            object.__setattr__(self, name, float(val))

        if not isinstance(self.exit_reason, str) or not self.exit_reason:
            raise ValidationError(f"exit_reason must be non-empty str, got {self.exit_reason!r}.")


# ==============================================================================
# Backtest Result
# ==============================================================================

@dataclass(frozen=True)
class BacktestResult:
    """Immutable results and performance metrics of a historical backtest run."""

    symbol: str
    timeframe: str
    start_time: int
    end_time: int
    total_bars: int
    evaluated_bars: int
    warmup_bars: int
    signal_counts: MappingProxyType[str, int]
    total_completed_trades: int
    winning_trades: int
    losing_trades: int
    win_rate: float | None
    profit_factor: float | None
    initial_capital: float
    final_capital: float
    total_net_pnl: float
    total_return_pct: float
    max_drawdown_pct: float
    benchmark_return_pct: float | None
    benchmark_start_price: float | None
    benchmark_end_price: float | None
    benchmark_start_time: int | None
    benchmark_end_time: int | None
    total_fees: float
    total_slippage_cost: float
    trades: tuple[HypotheticalTrade, ...]
    equity_curve: tuple[float, ...]

    def __post_init__(self) -> None:
        """Enforce immutability and defensive copying."""
        object.__setattr__(self, "signal_counts", MappingProxyType(dict(self.signal_counts)))
        object.__setattr__(self, "trades", tuple(self.trades))
        object.__setattr__(self, "equity_curve", tuple(self.equity_curve))

        if not isinstance(self.symbol, str) or not self.symbol:
            raise ValidationError(f"symbol must be non-empty str, got {self.symbol!r}.")
        if not isinstance(self.timeframe, str) or not self.timeframe:
            raise ValidationError(f"timeframe must be non-empty str, got {self.timeframe!r}.")
        if isinstance(self.start_time, bool) or not isinstance(self.start_time, int) or self.start_time <= 0:
            raise ValidationError(f"start_time must be positive int, got {self.start_time!r}.")
        if isinstance(self.end_time, bool) or not isinstance(self.end_time, int) or self.end_time < self.start_time:
            raise ValidationError(f"end_time ({self.end_time!r}) must be >= start_time ({self.start_time!r}).")

        for name, val in (
            ("total_bars", self.total_bars),
            ("evaluated_bars", self.evaluated_bars),
            ("warmup_bars", self.warmup_bars),
            ("total_completed_trades", self.total_completed_trades),
            ("winning_trades", self.winning_trades),
            ("losing_trades", self.losing_trades),
        ):
            if isinstance(val, bool) or not isinstance(val, int) or val < 0:
                raise ValidationError(f"{name} must be non-negative int, got {val!r}.")

        if self.win_rate is not None:
            if isinstance(self.win_rate, bool) or not isinstance(self.win_rate, (int, float)) or not math.isfinite(self.win_rate):
                raise ValidationError(f"win_rate must be finite float or None, got {self.win_rate!r}.")
            if not (0.0 <= self.win_rate <= 100.0):
                raise ValidationError(f"win_rate must be between 0.0 and 100.0, got {self.win_rate}.")

        if self.profit_factor is not None:
            if (
                isinstance(self.profit_factor, bool)
                or not isinstance(self.profit_factor, (int, float))
                or not math.isfinite(self.profit_factor)
            ):
                raise ValidationError(f"profit_factor must be finite float or None, got {self.profit_factor!r}.")
            if self.profit_factor < 0.0:
                raise ValidationError(f"profit_factor must be non-negative, got {self.profit_factor}.")

        if self.benchmark_return_pct is not None:
            if (
                isinstance(self.benchmark_return_pct, bool)
                or not isinstance(self.benchmark_return_pct, (int, float))
                or not math.isfinite(self.benchmark_return_pct)
            ):
                raise ValidationError(f"benchmark_return_pct must be finite float or None, got {self.benchmark_return_pct!r}.")

        for name, val in (
            ("initial_capital", self.initial_capital),
            ("final_capital", self.final_capital),
            ("total_net_pnl", self.total_net_pnl),
            ("total_return_pct", self.total_return_pct),
            ("max_drawdown_pct", self.max_drawdown_pct),
            ("total_fees", self.total_fees),
            ("total_slippage_cost", self.total_slippage_cost),
        ):
            if isinstance(val, bool) or not isinstance(val, (int, float)) or not math.isfinite(val):
                raise ValidationError(f"{name} must be finite float, got {val!r}.")

        if self.max_drawdown_pct < 0.0:
            raise ValidationError(f"max_drawdown_pct must be non-negative, got {self.max_drawdown_pct}.")

    @property
    def buy_signals(self) -> int:
        """Count of BUY recommendations generated during backtest."""
        return self.signal_counts.get(SIGNAL_BUY, 0)

    @property
    def sell_signals(self) -> int:
        """Count of SELL recommendations generated during backtest."""
        return self.signal_counts.get(SIGNAL_SELL, 0)

    @property
    def hold_signals(self) -> int:
        """Count of HOLD recommendations generated during backtest."""
        return self.signal_counts.get(SIGNAL_HOLD, 0)


# ==============================================================================
# Backtest Engine
# ==============================================================================

class BacktestEngine:
    """Historical backtesting engine evaluating SignalEngine recommendations."""

    def __init__(
        self,
        signal_engine: SignalEngine | None = None,
        config: BacktestConfig | None = None,
    ) -> None:
        """Initialize backtesting engine with strategy engine and configuration.

        Args:
            signal_engine: Optional SignalEngine instance. Defaults to SignalEngine().
            config: Optional BacktestConfig instance. Defaults to BacktestConfig().

        Raises:
            ValidationError: If signal_engine or config is of invalid type.
        """
        if signal_engine is not None:
            if not isinstance(signal_engine, SignalEngine):
                raise ValidationError(
                    f"Expected SignalEngine instance for signal_engine, got {type(signal_engine).__name__}."
                )
            self.signal_engine = signal_engine
        else:
            self.signal_engine = SignalEngine()

        if config is not None:
            if not isinstance(config, BacktestConfig):
                raise ValidationError(
                    f"Expected BacktestConfig instance for config, got {type(config).__name__}."
                )
            self.config = config
        else:
            self.config = BacktestConfig()

    def run(
        self,
        candles: Sequence[Candle],
        *,
        precomputed_signals: Sequence[TradingSignal] | None = None,
        use_fast_path: bool = True,
    ) -> BacktestResult:
        """Execute historical backtest on the provided sequence of candles.

        Args:
            candles: Chronological sequence of validated closed Candle instances.
            precomputed_signals: Optional precomputed sequence of TradingSignal instances
                matching len(candles). If provided, signals are indexed directly in O(1).
            use_fast_path: If True and standard SignalEngine/MarketAnalyzer are used,
                calculates signals once across candles in O(N) rather than re-evaluating
                prefixes in O(N^2).

        Returns:
            Immutable BacktestResult with detailed trade records and metrics.

        Raises:
            ValidationError: On empty series, insufficient warmup bars, unclosed candles,
                mismatched symbols/timeframes, or malformed OHLC data.
        """
        if not candles:
            raise ValidationError("Candle sequence cannot be empty for backtesting.")

        # Validate candle series (OHLC consistency, chronology, non-overlapping)
        validate_candle_series(candles)

        first_candle = candles[0]
        symbol = first_candle.symbol
        timeframe = first_candle.timeframe

        for i, c in enumerate(candles):
            if c.symbol != symbol:
                raise ValidationError(
                    f"Inconsistent symbol at index {i}: expected {symbol!r}, got {c.symbol!r}."
                )
            if c.timeframe != timeframe:
                raise ValidationError(
                    f"Inconsistent timeframe at index {i}: expected {timeframe!r}, got {c.timeframe!r}."
                )
            if not c.is_closed:
                raise ValidationError(f"Candle at index {i} is not closed.")

        total_bars = len(candles)
        warmup_bars = self.signal_engine.min_required_history

        if total_bars < warmup_bars:
            raise ValidationError(
                f"Insufficient candles for backtest: provided {total_bars}, "
                f"required at least {warmup_bars} warmup bars."
            )

        start_time = candles[0].open_time
        end_time = candles[-1].close_time

        # Determine whether to use vectorized fast-path signals
        signals_series: Sequence[TradingSignal] | None = None
        if precomputed_signals is not None:
            if len(precomputed_signals) != total_bars:
                raise ValidationError(
                    f"precomputed_signals length ({len(precomputed_signals)}) must match total_bars ({total_bars})."
                )
            signals_series = precomputed_signals
        elif (
            use_fast_path
            and type(self.signal_engine) is SignalEngine
            and type(self.signal_engine.analyzer) is MarketAnalyzer
        ):
            signals_series = self.signal_engine.generate_signals_series(candles)

        # Portfolio simulation state
        available_cash = self.config.initial_capital
        position_qty = 0.0
        position_entry_price = 0.0
        position_entry_outlay = 0.0
        position_entry_fee = 0.0
        position_entry_time = 0
        position_entry_bar_idx = 0
        position_entry_open_unadjusted = 0.0

        completed_trades: list[HypotheticalTrade] = []
        trade_counter = 0

        signal_counts: dict[str, int] = {
            SIGNAL_BUY: 0,
            SIGNAL_SELL: 0,
            SIGNAL_HOLD: 0,
        }

        equity_curve: list[float] = []
        pending_signal: str | None = None

        # Evaluated bars: from index warmup_bars - 1 to total_bars - 1
        evaluated_bars = total_bars - warmup_bars + 1

        for k in range(warmup_bars - 1, total_bars):
            # 1. Next-bar Open execution of pending signal from bar k - 1
            if pending_signal is not None:
                current_candle = candles[k]
                open_unadjusted = current_candle.open_price

                if pending_signal == SIGNAL_BUY and position_qty == 0.0:
                    # CASH + BUY -> Enter long position at bar k open
                    entry_fill = open_unadjusted * (1.0 + self.config.slippage_rate)
                    allocation_amount = available_cash * self.config.trade_allocation
                    quantity = allocation_amount / (entry_fill * (1.0 + self.config.fee_rate))
                    entry_fee = quantity * entry_fill * self.config.fee_rate
                    entry_outlay = quantity * entry_fill + entry_fee

                    available_cash = max(0.0, available_cash - entry_outlay)
                    position_qty = quantity
                    position_entry_price = entry_fill
                    position_entry_outlay = entry_outlay
                    position_entry_fee = entry_fee
                    position_entry_time = current_candle.open_time
                    position_entry_bar_idx = k
                    position_entry_open_unadjusted = open_unadjusted

                elif pending_signal == SIGNAL_SELL and position_qty > 0.0:
                    # LONG + SELL -> Exit long position at bar k open
                    exit_fill = open_unadjusted * (1.0 - self.config.slippage_rate)
                    exit_fee = position_qty * exit_fill * self.config.fee_rate
                    gross_pnl = position_qty * (exit_fill - position_entry_price)
                    net_pnl = gross_pnl - position_entry_fee - exit_fee
                    net_exit_proceeds = position_qty * exit_fill - exit_fee

                    available_cash += net_exit_proceeds

                    return_pct = (
                        (net_pnl / position_entry_outlay) * 100.0
                        if position_entry_outlay > 0.0
                        else 0.0
                    )
                    fees_paid = position_entry_fee + exit_fee
                    entry_slip = position_qty * position_entry_open_unadjusted * self.config.slippage_rate
                    exit_slip = position_qty * open_unadjusted * self.config.slippage_rate
                    slippage_cost = entry_slip + exit_slip

                    trade_counter += 1
                    completed_trades.append(
                        HypotheticalTrade(
                            trade_id=trade_counter,
                            symbol=symbol,
                            entry_bar_index=position_entry_bar_idx,
                            exit_bar_index=k,
                            entry_time=position_entry_time,
                            exit_time=current_candle.open_time,
                            entry_price=position_entry_price,
                            exit_price=exit_fill,
                            quantity=position_qty,
                            gross_pnl=gross_pnl,
                            net_pnl=net_pnl,
                            return_pct=return_pct,
                            fees_paid=fees_paid,
                            slippage_cost=slippage_cost,
                            exit_reason="SIGNAL_SELL",
                        )
                    )

                    position_qty = 0.0
                    position_entry_price = 0.0
                    position_entry_outlay = 0.0
                    position_entry_fee = 0.0
                    position_entry_time = 0
                    position_entry_bar_idx = 0
                    position_entry_open_unadjusted = 0.0

                # LONG + BUY: Continue holding (no pyramiding)
                # CASH + SELL / CASH + HOLD / LONG + HOLD: Do nothing
                pending_signal = None

            # 2. Evaluate signal at close of bar k
            if signals_series is not None:
                signal_obj = signals_series[k]
            else:
                prefix = candles[: k + 1]
                signal_obj = self.signal_engine.generate_signal(
                    prefix, reference_time_ms=candles[k].close_time
                )
            signal_counts[signal_obj.signal] = signal_counts.get(signal_obj.signal, 0) + 1
            pending_signal = signal_obj.signal

            # 3. Mark-to-market equity curve at close of bar k
            if position_qty > 0.0:
                est_liq_price = candles[k].close_price * (1.0 - self.config.slippage_rate)
                net_liq_value = position_qty * est_liq_price * (1.0 - self.config.fee_rate)
                bar_equity = available_cash + net_liq_value
            else:
                bar_equity = available_cash
            equity_curve.append(bar_equity)

        # 4. End of dataset: liquidate any open position at final candle's close
        if position_qty > 0.0:
            final_candle = candles[-1]
            close_unadjusted = final_candle.close_price
            exit_fill = close_unadjusted * (1.0 - self.config.slippage_rate)
            exit_fee = position_qty * exit_fill * self.config.fee_rate
            gross_pnl = position_qty * (exit_fill - position_entry_price)
            net_pnl = gross_pnl - position_entry_fee - exit_fee
            net_exit_proceeds = position_qty * exit_fill - exit_fee

            available_cash += net_exit_proceeds

            return_pct = (
                (net_pnl / position_entry_outlay) * 100.0
                if position_entry_outlay > 0.0
                else 0.0
            )
            fees_paid = position_entry_fee + exit_fee
            entry_slip = position_qty * position_entry_open_unadjusted * self.config.slippage_rate
            exit_slip = position_qty * close_unadjusted * self.config.slippage_rate
            slippage_cost = entry_slip + exit_slip

            trade_counter += 1
            completed_trades.append(
                HypotheticalTrade(
                    trade_id=trade_counter,
                    symbol=symbol,
                    entry_bar_index=position_entry_bar_idx,
                    exit_bar_index=total_bars - 1,
                    entry_time=position_entry_time,
                    exit_time=final_candle.close_time,
                    entry_price=position_entry_price,
                    exit_price=exit_fill,
                    quantity=position_qty,
                    gross_pnl=gross_pnl,
                    net_pnl=net_pnl,
                    return_pct=return_pct,
                    fees_paid=fees_paid,
                    slippage_cost=slippage_cost,
                    exit_reason="END_OF_DATASET",
                )
            )
            position_qty = 0.0

        final_capital = available_cash

        # 5. Drawdown calculation
        peak = self.config.initial_capital
        max_drawdown_pct = 0.0
        for eq in equity_curve:
            if eq > peak:
                peak = eq
            elif peak > 0.0:
                dd = ((peak - eq) / peak) * 100.0
                if dd > max_drawdown_pct:
                    max_drawdown_pct = dd

        # 6. Trade metrics
        total_completed_trades = len(completed_trades)
        winning_trades = sum(1 for t in completed_trades if t.net_pnl > 0.0)
        losing_trades = sum(1 for t in completed_trades if t.net_pnl < 0.0)

        win_rate: float | None = None
        if total_completed_trades > 0:
            win_rate = (winning_trades / total_completed_trades) * 100.0

        total_positive_pnl = sum(t.net_pnl for t in completed_trades if t.net_pnl > 0.0)
        total_negative_pnl = abs(sum(t.net_pnl for t in completed_trades if t.net_pnl < 0.0))

        profit_factor: float | None = None
        if total_completed_trades > 0 and losing_trades > 0:
            profit_factor = total_positive_pnl / total_negative_pnl

        total_net_pnl = final_capital - self.config.initial_capital
        total_return_pct = (total_net_pnl / self.config.initial_capital) * 100.0

        total_fees = sum(t.fees_paid for t in completed_trades)
        total_slippage_cost = sum(t.slippage_cost for t in completed_trades)

        # 7. Buy-and-Hold Benchmark
        if total_bars > warmup_bars:
            benchmark_start_price = candles[warmup_bars].open_price
            benchmark_start_time = candles[warmup_bars].open_time
            benchmark_end_price = candles[-1].close_price
            benchmark_end_time = candles[-1].close_time
            benchmark_return_pct = (
                (benchmark_end_price - benchmark_start_price) / benchmark_start_price
            ) * 100.0
        else:
            benchmark_start_price = None
            benchmark_start_time = None
            benchmark_end_price = None
            benchmark_end_time = None
            benchmark_return_pct = None

        return BacktestResult(
            symbol=symbol,
            timeframe=timeframe,
            start_time=start_time,
            end_time=end_time,
            total_bars=total_bars,
            evaluated_bars=evaluated_bars,
            warmup_bars=warmup_bars,
            signal_counts=MappingProxyType(signal_counts),
            total_completed_trades=total_completed_trades,
            winning_trades=winning_trades,
            losing_trades=losing_trades,
            win_rate=win_rate,
            profit_factor=profit_factor,
            initial_capital=self.config.initial_capital,
            final_capital=final_capital,
            total_net_pnl=total_net_pnl,
            total_return_pct=total_return_pct,
            max_drawdown_pct=max_drawdown_pct,
            benchmark_return_pct=benchmark_return_pct,
            benchmark_start_price=benchmark_start_price,
            benchmark_end_price=benchmark_end_price,
            benchmark_start_time=benchmark_start_time,
            benchmark_end_time=benchmark_end_time,
            total_fees=total_fees,
            total_slippage_cost=total_slippage_cost,
            trades=tuple(completed_trades),
            equity_curve=tuple(equity_curve),
        )

    def run_reference(self, candles: Sequence[Candle]) -> BacktestResult:
        """Execute historical backtest using reference prefix slicing (O(N^2)).

        Provided for validation, equivalence testing, and benchmark comparisons.
        """
        return self.run(candles, use_fast_path=False)
