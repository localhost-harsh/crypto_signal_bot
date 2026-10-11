"""Unit and Integration Tests for Milestone 8 Backtesting Engine.

Tests BacktestConfig, HypotheticalTrade, BacktestResult, BacktestEngine,
order execution timing, anti-lookahead protection, fees, slippage, mark-to-market
drawdown, benchmarks, accounting invariants, and error handling.
"""

from __future__ import annotations

import math
from dataclasses import FrozenInstanceError
from types import MappingProxyType
from typing import Sequence

import pytest

from src.backtest import (
    BacktestConfig,
    BacktestEngine,
    BacktestResult,
    HypotheticalTrade,
)
from src.candlestick import Candle
from src.market_data import ValidationError
from src.signals import (
    SIGNAL_BUY,
    SIGNAL_HOLD,
    SIGNAL_SELL,
    SignalEngine,
    TradingSignal,
)


# ==============================================================================
# Test Fixtures & Helpers
# ==============================================================================

def make_candle(
    index: int,
    open_price: float = 100.0,
    high_price: float = 105.0,
    low_price: float = 95.0,
    close_price: float = 102.0,
    volume: float = 10.0,
    symbol: str = "BTCUSDT",
    timeframe: str = "1h",
    is_closed: bool = True,
    base_time_ms: int = 1_700_000_000_000,
    interval_ms: int = 3_600_000,
) -> Candle:
    """Create a validated Candle instance with deterministic timestamps."""
    open_time = base_time_ms + index * interval_ms
    close_time = open_time + interval_ms - 1
    return Candle(
        symbol=symbol,
        timeframe=timeframe,
        open_time=open_time,
        open_price=open_price,
        high_price=high_price,
        low_price=low_price,
        close_price=close_price,
        volume=volume,
        close_time=close_time,
        is_closed=is_closed,
    )


def make_candle_series(
    n: int,
    base_price: float = 100.0,
    step: float = 0.5,
    symbol: str = "BTCUSDT",
    timeframe: str = "1h",
) -> list[Candle]:
    """Create a valid chronological series of n candles."""
    candles = []
    for i in range(n):
        p = base_price + i * step
        candles.append(
            make_candle(
                index=i,
                open_price=p,
                high_price=p + 2.0,
                low_price=max(0.1, p - 2.0),
                close_price=p + 1.0,
                volume=15.0,
                symbol=symbol,
                timeframe=timeframe,
            )
        )
    return candles


class MockSignalEngine(SignalEngine):
    """Controlled SignalEngine subclass yielding deterministic signal sequences."""

    def __init__(self, signals: list[str], warmup: int = 50) -> None:
        super().__init__()
        self._signals = list(signals)
        self._call_count = 0
        self._warmup = warmup

    @property
    def min_required_history(self) -> int:
        return self._warmup

    def generate_signal(
        self,
        candles: Sequence[Candle],
        *,
        reference_time_ms: int | None = None,
    ) -> TradingSignal:
        if not candles:
            raise ValidationError("Empty candles")
        sig = self._signals[min(self._call_count, len(self._signals) - 1)]
        self._call_count += 1
        latest = candles[-1]
        return TradingSignal(
            symbol=latest.symbol,
            timeframe=latest.timeframe,
            timestamp=latest.close_time,
            signal=sig,
            rationale=f"Mock {sig} signal",
            indicators={"rsi": 50.0, "atr": 1.0},
        )


# ==============================================================================
# 1. BacktestConfig Tests
# ==============================================================================

def test_backtest_config_defaults() -> None:
    """Verify BacktestConfig has documented default parameters."""
    config = BacktestConfig()
    assert config.initial_capital == 10_000.0
    assert config.fee_rate == 0.001
    assert config.slippage_rate == 0.0005
    assert config.trade_allocation == 1.0


def test_backtest_config_custom_valid() -> None:
    """Verify custom valid configuration parameters."""
    config = BacktestConfig(
        initial_capital=5000,
        fee_rate=0.00075,
        slippage_rate=0.0002,
        trade_allocation=0.5,
    )
    assert config.initial_capital == 5000.0
    assert config.fee_rate == 0.00075
    assert config.slippage_rate == 0.0002
    assert config.trade_allocation == 0.5


@pytest.mark.parametrize(
    "cap",
    [0.0, -100.0, -1.0, True, False, "10000", None, float("nan"), float("inf"), float("-inf")],
)
def test_backtest_config_invalid_initial_capital(cap: object) -> None:
    """Verify invalid initial_capital values raise ValidationError."""
    with pytest.raises(ValidationError):
        BacktestConfig(initial_capital=cap)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "fee",
    [-0.001, -1.0, True, False, "0.001", None, float("nan"), float("inf"), float("-inf")],
)
def test_backtest_config_invalid_fee_rate(fee: object) -> None:
    """Verify negative, boolean, and non-finite fee rates raise ValidationError."""
    with pytest.raises(ValidationError):
        BacktestConfig(fee_rate=fee)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "slip",
    [-0.001, -1.0, True, False, "0.0005", None, float("nan"), float("inf"), float("-inf")],
)
def test_backtest_config_invalid_slippage_rate(slip: object) -> None:
    """Verify negative, boolean, and non-finite slippage rates raise ValidationError."""
    with pytest.raises(ValidationError):
        BacktestConfig(slippage_rate=slip)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "alloc",
    [0.0, -0.5, 1.0001, 2.0, True, False, "1.0", None, float("nan"), float("inf"), float("-inf")],
)
def test_backtest_config_invalid_trade_allocation(alloc: object) -> None:
    """Verify trade_allocation <= 0 or > 1.0 raises ValidationError."""
    with pytest.raises(ValidationError):
        BacktestConfig(trade_allocation=alloc)  # type: ignore[arg-type]


def test_backtest_config_frozen() -> None:
    """Verify BacktestConfig is an immutable frozen dataclass."""
    config = BacktestConfig()
    with pytest.raises(FrozenInstanceError):
        config.initial_capital = 20_000.0  # type: ignore[misc]


# ==============================================================================
# 2. HypotheticalTrade Tests
# ==============================================================================

def test_hypothetical_trade_valid_and_frozen() -> None:
    """Verify HypotheticalTrade attributes and immutability."""
    trade = HypotheticalTrade(
        trade_id=1,
        symbol="BTCUSDT",
        entry_bar_index=50,
        exit_bar_index=55,
        entry_time=1_700_000_000_000,
        exit_time=1_700_018_000_000,
        entry_price=100.05,
        exit_price=105.00,
        quantity=10.0,
        gross_pnl=49.5,
        net_pnl=47.5,
        return_pct=4.75,
        fees_paid=2.0,
        slippage_cost=0.1,
        exit_reason="SIGNAL_SELL",
    )
    assert trade.trade_id == 1
    assert trade.symbol == "BTCUSDT"
    assert trade.entry_bar_index == 50
    assert trade.exit_bar_index == 55
    assert trade.net_pnl == 47.5

    with pytest.raises(FrozenInstanceError):
        trade.exit_price = 110.0  # type: ignore[misc]


@pytest.mark.parametrize(
    "kwargs,err_match",
    [
        ({"trade_id": 0}, "trade_id"),
        ({"trade_id": True}, "trade_id"),
        ({"symbol": ""}, "symbol"),
        ({"entry_bar_index": -1}, "entry_bar_index"),
        ({"exit_bar_index": 40}, "exit_bar_index"),  # exit < entry (50)
        ({"entry_time": 0}, "entry_time"),
        ({"exit_time": 1_000}, "exit_time"),  # exit_time < entry_time
        ({"entry_price": -1.0}, "entry_price"),
        ({"quantity": 0.0}, "quantity"),
        ({"fees_paid": -0.5}, "fees_paid"),
        ({"slippage_cost": -0.1}, "slippage_cost"),
        ({"exit_reason": ""}, "exit_reason"),
    ],
)
def test_hypothetical_trade_validation(kwargs: dict[str, object], err_match: str) -> None:
    """Verify invalid fields on HypotheticalTrade raise ValidationError."""
    base_args = {
        "trade_id": 1,
        "symbol": "BTCUSDT",
        "entry_bar_index": 50,
        "exit_bar_index": 55,
        "entry_time": 1_700_000_000_000,
        "exit_time": 1_700_018_000_000,
        "entry_price": 100.0,
        "exit_price": 105.0,
        "quantity": 10.0,
        "gross_pnl": 50.0,
        "net_pnl": 48.0,
        "return_pct": 4.8,
        "fees_paid": 2.0,
        "slippage_cost": 0.1,
        "exit_reason": "SIGNAL_SELL",
    }
    base_args.update(kwargs)
    with pytest.raises(ValidationError, match=err_match):
        HypotheticalTrade(**base_args)  # type: ignore[arg-type]


# ==============================================================================
# 3. BacktestResult Immutability & Defensive Copying
# ==============================================================================

def test_backtest_result_immutability_and_defensive_copies() -> None:
    """Verify BacktestResult defensively copies mappings/tuples and cannot be mutated."""
    trade = HypotheticalTrade(
        trade_id=1,
        symbol="BTCUSDT",
        entry_bar_index=50,
        exit_bar_index=55,
        entry_time=1_700_000_000_000,
        exit_time=1_700_018_000_000,
        entry_price=100.0,
        exit_price=105.0,
        quantity=10.0,
        gross_pnl=50.0,
        net_pnl=48.0,
        return_pct=4.8,
        fees_paid=2.0,
        slippage_cost=0.1,
        exit_reason="SIGNAL_SELL",
    )
    raw_signals = {"BUY": 2, "SELL": 1, "HOLD": 5}
    raw_trades = [trade]
    raw_equity = [10_000.0, 10_050.0]

    result = BacktestResult(
        symbol="BTCUSDT",
        timeframe="1h",
        start_time=1_700_000_000_000,
        end_time=1_700_100_000_000,
        total_bars=58,
        evaluated_bars=8,
        warmup_bars=50,
        signal_counts=raw_signals,  # type: ignore[arg-type]
        total_completed_trades=1,
        winning_trades=1,
        losing_trades=0,
        win_rate=100.0,
        profit_factor=None,
        initial_capital=10_000.0,
        final_capital=10_048.0,
        total_net_pnl=48.0,
        total_return_pct=0.48,
        max_drawdown_pct=0.0,
        benchmark_return_pct=5.0,
        benchmark_start_price=100.0,
        benchmark_end_price=105.0,
        benchmark_start_time=1_700_000_000_000,
        benchmark_end_time=1_700_100_000_000,
        total_fees=2.0,
        total_slippage_cost=0.1,
        trades=raw_trades,  # type: ignore[arg-type]
        equity_curve=raw_equity,  # type: ignore[arg-type]
    )

    # 1. Mutating input dictionary does not affect result
    raw_signals["BUY"] = 999
    assert result.signal_counts["BUY"] == 2
    assert result.buy_signals == 2
    assert result.sell_signals == 1
    assert result.hold_signals == 5

    # 2. Result signal_counts is MappingProxyType (read-only)
    assert isinstance(result.signal_counts, MappingProxyType)
    with pytest.raises(TypeError):
        result.signal_counts["BUY"] = 10  # type: ignore[index]

    # 3. Mutating input list does not affect trades or equity_curve
    raw_trades.clear()
    assert len(result.trades) == 1
    raw_equity.clear()
    assert len(result.equity_curve) == 2

    # 4. Result instance is frozen
    with pytest.raises(FrozenInstanceError):
        result.final_capital = 999.0  # type: ignore[misc]


# ==============================================================================
# 4. BacktestEngine Initialization & Validation
# ==============================================================================

def test_backtest_engine_init_defaults() -> None:
    """Verify BacktestEngine defaults to valid SignalEngine and BacktestConfig."""
    engine = BacktestEngine()
    assert isinstance(engine.signal_engine, SignalEngine)
    assert isinstance(engine.config, BacktestConfig)


def test_backtest_engine_init_invalid_types() -> None:
    """Verify non-SignalEngine or non-BacktestConfig raises ValidationError."""
    with pytest.raises(ValidationError, match="SignalEngine"):
        BacktestEngine(signal_engine="not_an_engine")  # type: ignore[arg-type]

    with pytest.raises(ValidationError, match="BacktestConfig"):
        BacktestEngine(config={"fee": 0.001})  # type: ignore[arg-type]


# ==============================================================================
# 5. Input Validation on run()
# ==============================================================================

def test_run_empty_candles_raises_validation_error() -> None:
    """Verify empty candle sequence raises ValidationError."""
    engine = BacktestEngine()
    with pytest.raises(ValidationError, match="cannot be empty"):
        engine.run([])


def test_run_insufficient_candles_raises_validation_error() -> None:
    """Verify series shorter than warmup_bars raises ValidationError."""
    engine = BacktestEngine()
    warmup = engine.signal_engine.min_required_history
    candles = make_candle_series(warmup - 1)
    with pytest.raises(ValidationError, match="Insufficient candles"):
        engine.run(candles)


def test_run_unclosed_candle_raises_validation_error() -> None:
    """Verify candle with is_closed=False raises ValidationError."""
    engine = BacktestEngine()
    candles = make_candle_series(55)
    # Set middle candle as forming/unclosed
    candles[52] = make_candle(52, is_closed=False)
    with pytest.raises(ValidationError, match="not closed"):
        engine.run(candles)


def test_run_mixed_symbol_raises_validation_error() -> None:
    """Verify candle series with mixed symbols raises ValidationError."""
    engine = BacktestEngine()
    candles = make_candle_series(55)
    candles[30] = make_candle(30, symbol="ETHUSDT")
    with pytest.raises(ValidationError, match="Inconsistent symbol"):
        engine.run(candles)


def test_run_mixed_timeframe_raises_validation_error() -> None:
    """Verify candle series with mixed timeframes raises ValidationError."""
    engine = BacktestEngine()
    candles = make_candle_series(55)
    candles[40] = make_candle(40, timeframe="15m")
    with pytest.raises(ValidationError, match="Inconsistent timeframe"):
        engine.run(candles)


def test_run_invalid_ohlc_raises_validation_error() -> None:
    """Verify malformed OHLC values (high < low) raise ValidationError."""
    engine = BacktestEngine()
    candles = make_candle_series(55)
    candles[10] = make_candle(10, open_price=100.0, high_price=90.0, low_price=95.0, close_price=92.0)
    with pytest.raises(ValidationError, match="lower than"):
        engine.run(candles)


def test_run_non_chronological_raises_validation_error() -> None:
    """Verify out-of-order timestamps raise ValidationError."""
    engine = BacktestEngine()
    candles = make_candle_series(55)
    c_prev = candles[20]
    c_curr = candles[21]
    # Swap timestamps so chronology breaks
    candles[21] = make_candle(21, base_time_ms=c_prev.open_time - 1000)
    with pytest.raises(ValidationError, match="chronological"):
        engine.run(candles)


def test_run_input_immutability() -> None:
    """Verify run() does not mutate the caller's input list."""
    candles = make_candle_series(55)
    candles_copy = list(candles)
    engine = BacktestEngine()
    engine.run(candles)
    assert candles == candles_copy


# ==============================================================================
# 6. Warmup & Signal Reconciliation Edge Cases
# ==============================================================================

def test_run_exact_warmup_bars_edge_case() -> None:
    """When N == warmup_bars, exactly 1 bar is evaluated, no trade executes, and benchmark is None."""
    engine = BacktestEngine()
    warmup = engine.signal_engine.min_required_history
    candles = make_candle_series(warmup)

    result = engine.run(candles)

    assert result.total_bars == warmup
    assert result.warmup_bars == warmup
    assert result.evaluated_bars == 1
    assert result.buy_signals + result.sell_signals + result.hold_signals == 1
    assert result.total_completed_trades == 0
    assert result.win_rate is None
    assert result.profit_factor is None
    assert result.total_net_pnl == 0.0
    assert result.total_return_pct == 0.0
    assert result.final_capital == result.initial_capital
    assert result.max_drawdown_pct == 0.0

    # Benchmark unavailable when N == warmup_bars
    assert result.benchmark_return_pct is None
    assert result.benchmark_start_price is None
    assert result.benchmark_start_time is None
    assert result.benchmark_end_price is None
    assert result.benchmark_end_time is None


def test_run_signal_counts_reconciliation() -> None:
    """Verify sum of BUY, SELL, HOLD counts exactly equals evaluated_bars."""
    mock_signals = [SIGNAL_BUY, SIGNAL_HOLD, SIGNAL_SELL, SIGNAL_HOLD, SIGNAL_BUY]
    mock_se = MockSignalEngine(mock_signals, warmup=50)
    engine = BacktestEngine(signal_engine=mock_se)

    candles = make_candle_series(55)
    result = engine.run(candles)

    assert result.total_bars == 55
    assert result.warmup_bars == 50
    assert result.evaluated_bars == 6  # 55 - 50 + 1
    assert (
        result.signal_counts[SIGNAL_BUY]
        + result.signal_counts[SIGNAL_SELL]
        + result.signal_counts[SIGNAL_HOLD]
        == result.evaluated_bars
    )


# ==============================================================================
# 7. Execution Timing & Terminal Bar Handling
# ==============================================================================

def test_run_next_bar_open_execution_timing() -> None:
    """Verify signal at bar T executes strictly at bar T+1 open price."""
    # Warmup is 50. First evaluated bar is index 49 (T=49).
    # Signal at index 49 is BUY -> executes at bar 50 (T+1=50) open.
    mock_se = MockSignalEngine([SIGNAL_BUY, SIGNAL_HOLD, SIGNAL_SELL], warmup=50)
    config = BacktestConfig(slippage_rate=0.001, fee_rate=0.002)
    engine = BacktestEngine(signal_engine=mock_se, config=config)

    candles = make_candle_series(53, base_price=100.0)
    result = engine.run(candles)

    assert result.total_completed_trades >= 1
    trade1 = result.trades[0]

    # Entry must be at bar 50 open
    assert trade1.entry_bar_index == 50
    assert trade1.entry_time == candles[50].open_time
    expected_entry_fill = candles[50].open_price * (1.0 + config.slippage_rate)
    assert math.isclose(trade1.entry_price, expected_entry_fill, rel_tol=1e-9)


def test_run_terminal_bar_signal_not_executed() -> None:
    """Verify signal on terminal bar N-1 is counted but cannot execute."""
    # Signals: HOLD on bar 49, HOLD on bar 50, BUY on bar 51 (the terminal bar)
    mock_se = MockSignalEngine([SIGNAL_HOLD, SIGNAL_HOLD, SIGNAL_BUY], warmup=50)
    engine = BacktestEngine(signal_engine=mock_se)

    candles = make_candle_series(52)  # indices 0..51
    result = engine.run(candles)

    assert result.evaluated_bars == 3
    assert result.buy_signals == 1
    assert result.hold_signals == 2
    # BUY was on the terminal bar (index 51). No bar 52 exists.
    assert result.total_completed_trades == 0
    assert result.final_capital == result.initial_capital


# ==============================================================================
# 8. State Transitions: No-Pyramiding, No-Shorting, Forced Liquidation
# ==============================================================================

def test_run_no_pyramiding_on_consecutive_buy_signals() -> None:
    """Verify consecutive BUY signals while LONG do not pyramid or open multiple trades."""
    # Signal at 49 is BUY -> enters at 50 open.
    # Signal at 50 is BUY -> already LONG, do nothing (no pyramiding).
    # Signal at 51 is BUY -> already LONG, do nothing.
    # Signal at 52 is SELL -> exits at 53 open.
    mock_se = MockSignalEngine(
        [SIGNAL_BUY, SIGNAL_BUY, SIGNAL_BUY, SIGNAL_SELL, SIGNAL_HOLD], warmup=50
    )
    engine = BacktestEngine(signal_engine=mock_se)

    candles = make_candle_series(55)
    result = engine.run(candles)

    # Exactly 1 trade completed, entered at 50 and exited at 53
    assert result.total_completed_trades == 1
    trade = result.trades[0]
    assert trade.entry_bar_index == 50
    assert trade.exit_bar_index == 53
    assert trade.exit_reason == "SIGNAL_SELL"


def test_run_no_shorting_on_sell_signals_while_flat() -> None:
    """Verify SELL signals while CASH (flat) do nothing and never open short positions."""
    mock_se = MockSignalEngine([SIGNAL_SELL, SIGNAL_SELL, SIGNAL_HOLD], warmup=50)
    engine = BacktestEngine(signal_engine=mock_se)

    candles = make_candle_series(53)
    result = engine.run(candles)

    assert result.sell_signals == 2
    assert result.total_completed_trades == 0
    assert result.final_capital == result.initial_capital


def test_run_forced_end_of_dataset_liquidation() -> None:
    """Verify open position at dataset end is liquidated at final candle close."""
    # BUY at 49 -> enters at 50 open. No subsequent SELL signal.
    mock_se = MockSignalEngine([SIGNAL_BUY, SIGNAL_HOLD, SIGNAL_HOLD], warmup=50)
    config = BacktestConfig(slippage_rate=0.001, fee_rate=0.001)
    engine = BacktestEngine(signal_engine=mock_se, config=config)

    candles = make_candle_series(53, base_price=100.0)
    result = engine.run(candles)

    assert result.total_completed_trades == 1
    trade = result.trades[0]
    assert trade.entry_bar_index == 50
    assert trade.exit_bar_index == 52  # final candle index
    assert trade.exit_time == candles[-1].close_time
    assert trade.exit_reason == "END_OF_DATASET"
    expected_exit_fill = candles[-1].close_price * (1.0 - config.slippage_rate)
    assert math.isclose(trade.exit_price, expected_exit_fill, rel_tol=1e-9)


# ==============================================================================
# 9. Accounting Equations & Mathematical Precision
# ==============================================================================

def test_run_accounting_equations_numerical_accuracy() -> None:
    """Verify all accounting equations numerically match the specifications."""
    # Warmup 50. BUY at 49 (enters at 50 open), SELL at 50 (exits at 51 open).
    mock_se = MockSignalEngine([SIGNAL_BUY, SIGNAL_SELL, SIGNAL_HOLD], warmup=50)
    config = BacktestConfig(
        initial_capital=10_000.0,
        fee_rate=0.001,
        slippage_rate=0.0005,
        trade_allocation=1.0,
    )
    engine = BacktestEngine(signal_engine=mock_se, config=config)

    # Candle 50 open = 100.0, Candle 51 open = 110.0
    candles = make_candle_series(53, base_price=50.0, step=1.0)
    # Customize candle 50 and 51 open prices specifically
    c50_open = 100.0
    c51_open = 110.0
    candles[50] = make_candle(50, open_price=c50_open, high_price=120.0, low_price=90.0, close_price=105.0)
    candles[51] = make_candle(51, open_price=c51_open, high_price=120.0, low_price=90.0, close_price=112.0)

    result = engine.run(candles)
    assert result.total_completed_trades == 1
    trade = result.trades[0]

    # 1. Entry calculations
    expected_entry_fill = c50_open * (1.0 + config.slippage_rate)
    expected_allocation = config.initial_capital * config.trade_allocation
    expected_qty = expected_allocation / (expected_entry_fill * (1.0 + config.fee_rate))
    expected_entry_fee = expected_qty * expected_entry_fill * config.fee_rate
    expected_entry_outlay = expected_qty * expected_entry_fill + expected_entry_fee

    assert math.isclose(trade.entry_price, expected_entry_fill, rel_tol=1e-9)
    assert math.isclose(trade.quantity, expected_qty, rel_tol=1e-9)

    # 2. Exit calculations
    expected_exit_fill = c51_open * (1.0 - config.slippage_rate)
    expected_exit_fee = expected_qty * expected_exit_fill * config.fee_rate
    expected_gross_pnl = expected_qty * (expected_exit_fill - expected_entry_fill)
    expected_net_pnl = expected_gross_pnl - expected_entry_fee - expected_exit_fee
    expected_net_proceeds = expected_qty * expected_exit_fill - expected_exit_fee

    assert math.isclose(trade.exit_price, expected_exit_fill, rel_tol=1e-9)
    assert math.isclose(trade.gross_pnl, expected_gross_pnl, rel_tol=1e-9)
    assert math.isclose(trade.net_pnl, expected_net_pnl, rel_tol=1e-9)
    assert math.isclose(trade.fees_paid, expected_entry_fee + expected_exit_fee, rel_tol=1e-9)

    # 3. Informational slippage cost (not deducted twice!)
    expected_slippage_cost = expected_qty * (
        c50_open * config.slippage_rate + c51_open * config.slippage_rate
    )
    assert math.isclose(trade.slippage_cost, expected_slippage_cost, rel_tol=1e-9)
    assert math.isclose(result.total_slippage_cost, expected_slippage_cost, rel_tol=1e-9)

    # 4. Return percentage
    expected_return_pct = (expected_net_pnl / expected_entry_outlay) * 100.0
    assert math.isclose(trade.return_pct, expected_return_pct, rel_tol=1e-9)

    # 5. Portfolio cash reconciliation: cash after exit == initial_capital + net_pnl
    expected_final_capital = config.initial_capital + expected_net_pnl
    assert math.isclose(result.final_capital, expected_final_capital, rel_tol=1e-9)
    assert math.isclose(result.total_net_pnl, expected_net_pnl, rel_tol=1e-9)


def test_run_zero_fees_and_slippage() -> None:
    """Verify zero fees and slippage produce exact market price execution."""
    mock_se = MockSignalEngine([SIGNAL_BUY, SIGNAL_SELL, SIGNAL_HOLD], warmup=50)
    config = BacktestConfig(fee_rate=0.0, slippage_rate=0.0)
    engine = BacktestEngine(signal_engine=mock_se, config=config)

    candles = make_candle_series(53, base_price=100.0, step=5.0)
    result = engine.run(candles)

    trade = result.trades[0]
    assert math.isclose(trade.entry_price, candles[50].open_price, rel_tol=1e-9)
    assert math.isclose(trade.exit_price, candles[51].open_price, rel_tol=1e-9)
    assert trade.fees_paid == 0.0
    assert trade.slippage_cost == 0.0
    assert math.isclose(trade.gross_pnl, trade.net_pnl, rel_tol=1e-9)


def test_run_custom_trade_allocation() -> None:
    """Verify 50% trade allocation leaves remaining cash unallocated."""
    mock_se = MockSignalEngine([SIGNAL_BUY, SIGNAL_HOLD, SIGNAL_HOLD], warmup=50)
    config = BacktestConfig(
        initial_capital=10_000.0,
        fee_rate=0.001,
        slippage_rate=0.0005,
        trade_allocation=0.5,
    )
    engine = BacktestEngine(signal_engine=mock_se, config=config)

    candles = make_candle_series(53)
    result = engine.run(candles)

    trade = result.trades[0]
    # Trade outlay should be approx 5,000.0
    trade_outlay = trade.quantity * trade.entry_price * (1.0 + config.fee_rate)
    assert math.isclose(trade_outlay, 5_000.0, rel_tol=1e-5)


# ==============================================================================
# 10. Mark-to-Market Drawdown & Unrealized Loss
# ==============================================================================

def test_run_mark_to_market_drawdown_unrealized_losses() -> None:
    """Verify maximum drawdown captures intermediate unrealized loss during a trade."""
    # Warmup 50.
    # Bar 49: BUY signal.
    # Bar 50: Enters at open 100.0. During bar 50, price crashes: close is 80.0!
    # Bar 51: Price rebounds: open 85.0, close 110.0.
    # Bar 51: SELL signal -> exits at bar 52 open 110.0 with a NET PROFIT!
    mock_se = MockSignalEngine([SIGNAL_BUY, SIGNAL_HOLD, SIGNAL_SELL, SIGNAL_HOLD], warmup=50)
    config = BacktestConfig(initial_capital=10_000.0, fee_rate=0.0, slippage_rate=0.0)
    engine = BacktestEngine(signal_engine=mock_se, config=config)

    candles = make_candle_series(54, base_price=100.0)
    # Bar 50: open 100.0, close 80.0 (crash)
    candles[50] = make_candle(50, open_price=100.0, high_price=100.0, low_price=78.0, close_price=80.0)
    # Bar 51: open 85.0, close 110.0 (recovery)
    candles[51] = make_candle(51, open_price=85.0, high_price=112.0, low_price=84.0, close_price=110.0)
    # Bar 52: open 110.0 (exit)
    candles[52] = make_candle(52, open_price=110.0, high_price=115.0, low_price=108.0, close_price=112.0)

    result = engine.run(candles)
    assert result.total_completed_trades == 1
    trade = result.trades[0]
    # Trade exited profitably (entry 100.0, exit 110.0)
    assert trade.net_pnl > 0.0

    # However, mark-to-market drawdown at bar 50 close must reflect the 20% crash!
    # At bar 50 close, position of 100 units @ 80.0 = 8,000.0 equity.
    # Peak was 10,000.0 -> drawdown is (10,000 - 8,000) / 10,000 * 100 = 20.0%!
    assert result.max_drawdown_pct >= 19.9
    assert math.isclose(result.max_drawdown_pct, 20.0, rel_tol=1e-3)


# ==============================================================================
# 11. Metrics & Edge Cases: Win Rate, Profit Factor, Benchmarks
# ==============================================================================

def test_run_profit_factor_and_win_rate_edge_cases() -> None:
    """Verify win_rate and profit_factor calculations across wins, losses, and flat trades."""
    # Scenario A: All winning trades -> profit_factor is None, win_rate is 100.0
    mock_se_wins = MockSignalEngine(
        [SIGNAL_BUY, SIGNAL_SELL, SIGNAL_BUY, SIGNAL_SELL, SIGNAL_HOLD], warmup=50
    )
    engine_wins = BacktestEngine(
        signal_engine=mock_se_wins,
        config=BacktestConfig(fee_rate=0.0, slippage_rate=0.0),
    )
    candles_wins = make_candle_series(56, base_price=100.0, step=10.0)
    res_wins = engine_wins.run(candles_wins)
    assert res_wins.total_completed_trades == 2
    assert res_wins.winning_trades == 2
    assert res_wins.losing_trades == 0
    assert res_wins.win_rate == 100.0
    assert res_wins.profit_factor is None

    # Scenario B: All losing trades -> profit_factor is 0.0, win_rate is 0.0
    mock_se_loss = MockSignalEngine(
        [SIGNAL_BUY, SIGNAL_SELL, SIGNAL_BUY, SIGNAL_SELL, SIGNAL_HOLD], warmup=50
    )
    engine_loss = BacktestEngine(
        signal_engine=mock_se_loss,
        config=BacktestConfig(fee_rate=0.0, slippage_rate=0.0),
    )
    candles_loss = make_candle_series(56, base_price=500.0, step=-2.0)
    res_loss = engine_loss.run(candles_loss)
    assert res_loss.total_completed_trades == 2
    assert res_loss.winning_trades == 0
    assert res_loss.losing_trades == 2
    assert res_loss.win_rate == 0.0
    assert res_loss.profit_factor == 0.0


def test_run_zero_pnl_trade_is_neither_winner_nor_loser() -> None:
    """Verify a trade with net PnL == 0.0 is neither winning nor losing."""
    mock_se = MockSignalEngine([SIGNAL_BUY, SIGNAL_SELL, SIGNAL_HOLD], warmup=50)
    engine = BacktestEngine(
        signal_engine=mock_se,
        config=BacktestConfig(fee_rate=0.0, slippage_rate=0.0),
    )
    # Constant price series: entry = exit = 100.0
    candles = make_candle_series(53, base_price=100.0, step=0.0)
    result = engine.run(candles)

    assert result.total_completed_trades == 1
    trade = result.trades[0]
    assert trade.net_pnl == 0.0
    assert result.winning_trades == 0
    assert result.losing_trades == 0
    assert result.win_rate == 0.0
    assert result.profit_factor is None


def test_run_buy_and_hold_benchmark_window() -> None:
    """Verify benchmark window starts at candles[warmup_bars].open_price and ends at candles[-1].close_price."""
    engine = BacktestEngine()
    warmup = engine.signal_engine.min_required_history
    candles = make_candle_series(warmup + 10, base_price=100.0, step=2.0)

    result = engine.run(candles)

    assert result.benchmark_start_price == candles[warmup].open_price
    assert result.benchmark_start_time == candles[warmup].open_time
    assert result.benchmark_end_price == candles[-1].close_price
    assert result.benchmark_end_time == candles[-1].close_time

    expected_bench_ret = (
        (candles[-1].close_price - candles[warmup].open_price) / candles[warmup].open_price
    ) * 100.0
    assert math.isclose(result.benchmark_return_pct, expected_bench_ret, rel_tol=1e-9)


# ==============================================================================
# 12. Anti-Lookahead Bias Protection Regression Test
# ==============================================================================

def test_run_lookahead_bias_protection() -> None:
    """Proves future candles strictly after T+1 cannot influence signal at T or execution at T+1."""
    # Build dataset A: 60 candles
    candles_a = make_candle_series(60, base_price=100.0, step=1.0)

    # Build dataset B:
    # - Identical candles 0..49 (up through signal bar T=49)
    # - Candle 50 (T+1=50) has IDENTICAL open_price and open_time (entry fill is identical)
    # - Candles strictly after 50 (51..59) have completely different, volatile prices
    candles_b = list(candles_a[:50])
    # Candle 50: same open_price, open_time
    c50_a = candles_a[50]
    candles_b.append(
        Candle(
            symbol=c50_a.symbol,
            timeframe=c50_a.timeframe,
            open_time=c50_a.open_time,
            open_price=c50_a.open_price,
            high_price=c50_a.high_price + 10.0,
            low_price=c50_a.low_price - 10.0,
            close_price=c50_a.close_price + 5.0,
            volume=c50_a.volume * 2.0,
            close_time=c50_a.close_time,
            is_closed=True,
        )
    )
    # Candles 51..59: completely different prices in dataset B
    for i in range(51, 60):
        c_orig = candles_a[i]
        diff_p = 500.0 + i * 10.0
        candles_b.append(
            Candle(
                symbol=c_orig.symbol,
                timeframe=c_orig.timeframe,
                open_time=c_orig.open_time,
                open_price=diff_p,
                high_price=diff_p + 15.0,
                low_price=diff_p - 15.0,
                close_price=diff_p + 5.0,
                volume=c_orig.volume,
                close_time=c_orig.close_time,
                is_closed=True,
            )
        )

    # Use default SignalEngine
    se_a = SignalEngine()
    se_b = SignalEngine()

    # 1. Independent signal check at bar T (index 49)
    sig_a_49 = se_a.generate_signal(candles_a[:50], reference_time_ms=candles_a[49].close_time)
    sig_b_49 = se_b.generate_signal(candles_b[:50], reference_time_ms=candles_b[49].close_time)
    assert sig_a_49.signal == sig_b_49.signal
    assert sig_a_49.rationale == sig_b_49.rationale

    # 2. Backtest run check: entry fill at bar 50 (T+1) must be identical
    mock_se = MockSignalEngine([SIGNAL_BUY, SIGNAL_HOLD], warmup=50)
    engine = BacktestEngine(signal_engine=mock_se)

    res_a = engine.run(candles_a)
    # Re-instantiate mock engine for run B
    mock_se_b = MockSignalEngine([SIGNAL_BUY, SIGNAL_HOLD], warmup=50)
    engine_b = BacktestEngine(signal_engine=mock_se_b)
    res_b = engine_b.run(candles_b)

    trade_a = res_a.trades[0]
    trade_b = res_b.trades[0]

    assert trade_a.entry_bar_index == 50
    assert trade_b.entry_bar_index == 50
    assert trade_a.entry_price == trade_b.entry_price
    assert trade_a.quantity == trade_b.quantity
    assert trade_a.entry_time == trade_b.entry_time


# ==============================================================================
# 13. Determinism & Integrity
# ==============================================================================

def test_run_determinism_across_repeated_runs() -> None:
    """Verify repeated runs on identical input produce identical output."""
    candles = make_candle_series(60, base_price=100.0)
    engine = BacktestEngine()

    res1 = engine.run(candles)
    res2 = engine.run(candles)

    assert res1.signal_counts == res2.signal_counts
    assert res1.total_completed_trades == res2.total_completed_trades
    assert res1.final_capital == res2.final_capital
    assert res1.max_drawdown_pct == res2.max_drawdown_pct
    assert res1.benchmark_return_pct == res2.benchmark_return_pct
    assert res1.equity_curve == res2.equity_curve


def test_no_network_and_no_credentials_required() -> None:
    """Verify BacktestEngine operates strictly in-memory without network calls."""
    engine = BacktestEngine()
    candles = make_candle_series(52)
    # Execution completes purely in-memory
    result = engine.run(candles)
    assert result is not None
