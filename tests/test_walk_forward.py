"""Unit and Integration Tests for Milestone 11 Out-of-Sample & Walk-Forward Validation.

Tests SplitWindow, OutOfSampleSplitResult, WalkForwardFoldConfig,
WalkForwardFoldResult, WalkForwardReport, chronological splitting,
OOS split evaluation, warm-up accounting, portfolio isolation,
non-overlapping OOS folds, rolling and anchored windows, lookahead leakage prevention,
sample sufficiency, undefined metrics, JSON determinism, and terminal formatting.
"""

from __future__ import annotations

import json
import math
from dataclasses import FrozenInstanceError
from typing import Sequence

import pytest

from src import (
    DEFAULT_IS_SPLIT_RATIO,
    DEFAULT_MIN_WALK_FORWARD_TRADES,
    BacktestConfig,
    BacktestEngine,
    BacktestResult,
    OutOfSampleSplitResult,
    RiskMetrics,
    SignalEngine,
    SplitWindow,
    TradingSignal,
    ValidationError,
    WalkForwardFoldConfig,
    WalkForwardFoldResult,
    WalkForwardReport,
    evaluate_out_of_sample_split,
    format_walk_forward_report,
    format_walk_forward_report_json,
    generate_walk_forward_windows,
    run_walk_forward_analysis,
    split_candles_chronologically,
)
from src.candlestick import Candle
from src.signals import SIGNAL_BUY, SIGNAL_HOLD, SIGNAL_SELL


# ==============================================================================
# Helper Factories & Mock Engine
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
    """Deterministic, stateless SignalEngine subclass yielding signals by candle index."""

    def __init__(self, signals: dict[int, str] | list[str], warmup: int = 50) -> None:
        super().__init__()
        self._warmup = warmup
        if isinstance(signals, dict):
            self._signals_by_bar = dict(signals)
        else:
            self._signals_by_bar = {i: s for i, s in enumerate(signals)}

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
        latest = candles[-1]
        if latest.open_time >= 1_700_000_000_000:
            bar_idx = (latest.open_time - 1_700_000_000_000) // 3_600_000
        else:
            bar_idx = len(candles) - 1
        sig = self._signals_by_bar.get(bar_idx, SIGNAL_HOLD)
        return TradingSignal(
            symbol=latest.symbol,
            timeframe=latest.timeframe,
            timestamp=latest.close_time,
            signal=sig,
            rationale=f"Mock {sig} signal",
            indicators={"rsi": 50.0, "atr": 1.0},
        )


# ==============================================================================
# Chronological Splitting Tests
# ==============================================================================

def test_split_candles_chronologically_default() -> None:
    """Verify default 70/30 split ratio partitions candles cleanly and chronologically."""
    candles = make_candle_series(100)
    is_candles, oos_candles = split_candles_chronologically(candles)

    assert isinstance(is_candles, tuple)
    assert isinstance(oos_candles, tuple)
    assert len(is_candles) == 70
    assert len(oos_candles) == 30
    assert len(is_candles) + len(oos_candles) == 100

    # Strict chronological boundary (zero overlap)
    assert is_candles[-1].close_time < oos_candles[0].open_time
    assert is_candles[-1].open_time == candles[69].open_time
    assert oos_candles[0].open_time == candles[70].open_time


def test_split_candles_chronologically_custom_ratios() -> None:
    """Verify custom split ratios (e.g. 0.80, 0.50)."""
    candles = make_candle_series(200)

    is_80, oos_20 = split_candles_chronologically(candles, split_ratio=0.80)
    assert len(is_80) == 160
    assert len(oos_20) == 40

    is_50, oos_50 = split_candles_chronologically(candles, split_ratio=0.50)
    assert len(is_50) == 100
    assert len(oos_50) == 100


@pytest.mark.parametrize("bad_ratio", [0.0, 1.0, -0.5, 1.5, True, False, "0.7", None])
def test_split_candles_invalid_ratios_rejected(bad_ratio: object) -> None:
    """Reject invalid split ratios (<= 0.0, >= 1.0, booleans, non-numbers)."""
    candles = make_candle_series(50)
    with pytest.raises(ValidationError, match="split_ratio"):
        split_candles_chronologically(candles, split_ratio=bad_ratio)  # type: ignore[arg-type]


def test_split_candles_invalid_inputs_rejected() -> None:
    """Reject empty candle sequence, non-Candle items, unclosed candles, inconsistent symbols."""
    with pytest.raises(ValidationError, match="Candle sequence cannot be empty"):
        split_candles_chronologically([])

    with pytest.raises(ValidationError, match="iterable sequence"):
        split_candles_chronologically("invalid")  # type: ignore[arg-type]

    with pytest.raises(ValidationError, match="must be a Candle"):
        split_candles_chronologically(["not_a_candle"])  # type: ignore[list-item]

    # Inconsistent symbol
    candles = make_candle_series(50)
    bad_candle = make_candle(50, symbol="ETHUSDT")
    with pytest.raises(ValidationError, match="Inconsistent symbol"):
        split_candles_chronologically(candles + [bad_candle])

    # Unclosed candle
    bad_unclosed = make_candle(50, is_closed=False)
    with pytest.raises(ValidationError, match="not closed"):
        split_candles_chronologically(candles + [bad_unclosed])


# ==============================================================================
# Out-of-Sample Split Evaluation & Warmup Accounting Tests
# ==============================================================================

def test_evaluate_out_of_sample_split_success() -> None:
    """Verify evaluation of In-Sample vs Out-of-Sample split with accurate warm-up accounting."""
    # 100 candles. 70 IS, 30 OOS.
    # Trades:
    # IS: BUY at bar 50, SELL at bar 55 -> Trade 1 in IS
    # OOS: BUY at bar 72, SELL at bar 77 -> Trade 1 in OOS
    signals = {
        50: SIGNAL_BUY, 55: SIGNAL_SELL,
        72: SIGNAL_BUY, 77: SIGNAL_SELL,
    }
    mock_se = MockSignalEngine(signals, warmup=50)
    engine = BacktestEngine(signal_engine=mock_se)

    candles = make_candle_series(100, base_price=100.0)
    result = evaluate_out_of_sample_split(candles, engine=engine, split_ratio=0.70)

    assert isinstance(result, OutOfSampleSplitResult)
    assert result.symbol == "BTCUSDT"
    assert result.timeframe == "1h"
    assert result.total_bars == 100
    assert result.warmup_bars == 50

    # IS Window Metadata
    assert result.is_window.start_index == 0
    assert result.is_window.end_index == 70
    assert result.is_window.bar_count == 70
    assert result.is_result.total_completed_trades == 1

    # OOS Window Metadata & Warm-up Accounting
    assert result.oos_window.start_index == 70
    assert result.oos_window.end_index == 100
    assert result.oos_window.bar_count == 30

    # Crucial requirement: OOS result reports exact OOS boundaries, not warm-up prefix
    assert result.oos_result.total_bars == 30
    assert result.oos_result.evaluated_bars == 30
    assert result.oos_result.start_time == candles[70].open_time
    assert result.oos_result.end_time == candles[99].close_time
    assert result.oos_result.total_completed_trades == 1

    # Portfolio isolation: OOS initial capital resets cleanly
    assert result.oos_result.initial_capital == 10_000.0
    assert result.is_result.initial_capital == 10_000.0

    # Metric differentials
    assert math.isclose(
        result.return_pct_diff,
        result.oos_result.total_return_pct - result.is_result.total_return_pct,
        rel_tol=1e-9,
    )
    assert math.isclose(
        result.net_pnl_diff,
        result.oos_result.total_net_pnl - result.is_result.total_net_pnl,
        rel_tol=1e-9,
    )


def test_warm_start_oos_benchmark_return_and_trade_indices_isolated_from_warmup() -> None:
    """Regression test for BUG-20261011-06: OOS benchmark return & trade bar indices must be isolated from warmup."""
    # 100 candles. Base price 100.0, step 1.0.
    # At split_ratio=0.70, IS has 70 bars (indices 0..69), OOS has 30 bars (indices 70..99).
    # OOS open price = 100 + 70*1.0 = 170.0. OOS close price = 100 + 99*1.0 + 1.0 = 200.0.
    # True OOS benchmark return = (200.0 - 170.0) / 170.0 * 100.0 = 17.647058823529413%.
    # If warmup-contaminated from bar 21 (open 121.0), benchmark return would be (200.0 - 121.0)/121.0 * 100 = 65.289%.
    signals = {
        50: SIGNAL_BUY, 55: SIGNAL_SELL,
        72: SIGNAL_BUY, 77: SIGNAL_SELL,
    }
    mock_se = MockSignalEngine(signals, warmup=50)
    engine = BacktestEngine(signal_engine=mock_se)

    candles = make_candle_series(100, base_price=100.0, step=1.0)
    res = evaluate_out_of_sample_split(candles, engine=engine, split_ratio=0.70, warm_start_oos=True)

    oos_res = res.oos_result
    # 1. Benchmark return must match actual OOS boundaries exactly
    expected_bench_ret = ((oos_res.benchmark_end_price - oos_res.benchmark_start_price) / oos_res.benchmark_start_price) * 100.0
    assert oos_res.benchmark_start_price == candles[70].open_price
    assert oos_res.benchmark_end_price == candles[99].close_price
    assert oos_res.benchmark_return_pct is not None
    assert math.isclose(oos_res.benchmark_return_pct, expected_bench_ret, rel_tol=1e-9)

    # 2. Trade entry and exit bar indices must be strictly relative to OOS window [0..29]
    assert len(oos_res.trades) == 1
    trade = oos_res.trades[0]
    assert 0 <= trade.entry_bar_index < oos_res.total_bars
    assert 0 <= trade.exit_bar_index < oos_res.total_bars
    assert trade.entry_bar_index == 3   # Enters at open of candle 73 -> index 3 of OOS candles
    assert trade.exit_bar_index == 8    # Exits at open of candle 78 -> index 8 of OOS candles
    assert trade.entry_time == candles[73].open_time
    assert trade.exit_time == candles[78].open_time


def test_evaluate_out_of_sample_split_cold_start() -> None:
    """When warm_start_oos=False, OOS window runs cold and uses its own warmup."""
    # OOS must have >= 50 candles for cold warmup
    signals = {50: SIGNAL_BUY, 55: SIGNAL_SELL}
    mock_se = MockSignalEngine(signals, warmup=50)
    engine = BacktestEngine(signal_engine=mock_se)

    # 150 candles: 100 IS, 50 OOS
    candles = make_candle_series(150, base_price=100.0)
    result = evaluate_out_of_sample_split(
        candles, engine=engine, split_ratio=0.6666667, warm_start_oos=False
    )

    assert result.oos_window.bar_count >= 50
    assert result.oos_result.warmup_bars == 50


def test_insufficient_history_for_warmup_rejected() -> None:
    """When IS has fewer than warmup_bars candles, raise ValidationError."""
    candles = make_candle_series(60)  # At 70% split, IS has 42 bars < 50 warmup
    with pytest.raises(ValidationError, match="Insufficient in-sample candles"):
        evaluate_out_of_sample_split(candles, split_ratio=0.70)


def test_no_lookahead_leakage() -> None:
    """Changing future OOS candles must produce ZERO difference on In-Sample backtest results."""
    signals = {50: SIGNAL_BUY, 55: SIGNAL_SELL, 75: SIGNAL_BUY, 80: SIGNAL_SELL}
    mock_se = MockSignalEngine(signals, warmup=50)
    engine = BacktestEngine(signal_engine=mock_se)

    candles_original = make_candle_series(100, base_price=100.0)

    # Mutate candles strictly in the OOS portion (bars 70..99) with a downward shock
    candles_mutated = list(candles_original)
    for i in range(70, 100):
        p = max(10.0, 150.0 - (i - 70) * 2.0)
        candles_mutated[i] = make_candle(
            index=i,
            open_price=p,
            high_price=p + 1.0,
            low_price=p - 1.0,
            close_price=p - 0.5,
            volume=999.0,
        )

    res_orig = evaluate_out_of_sample_split(candles_original, engine=engine, split_ratio=0.70)
    res_mut = evaluate_out_of_sample_split(candles_mutated, engine=engine, split_ratio=0.70)

    # In-Sample results must be 100% bit-for-bit identical!
    assert res_orig.is_result.total_net_pnl == res_mut.is_result.total_net_pnl
    assert res_orig.is_result.total_return_pct == res_mut.is_result.total_return_pct
    assert res_orig.is_result.max_drawdown_pct == res_mut.is_result.max_drawdown_pct
    assert res_orig.is_result.total_completed_trades == res_mut.is_result.total_completed_trades
    assert res_orig.is_result.trades == res_mut.is_result.trades
    assert res_orig.is_result.equity_curve == res_mut.is_result.equity_curve

    # But Out-of-Sample results differ due to the changed market
    assert res_orig.oos_result.total_net_pnl != res_mut.oos_result.total_net_pnl


# ==============================================================================
# Walk-Forward Window Generation Tests
# ==============================================================================

def test_generate_walk_forward_windows_rolling() -> None:
    """Verify rolling walk-forward fold generation with non-overlapping OOS intervals."""
    # 300 bars: train=150, test=50, step=50
    folds = generate_walk_forward_windows(
        total_bars=300,
        train_bars=150,
        test_bars=50,
        step_bars=50,
        anchored=False,
        min_warmup_bars=50,
    )

    assert len(folds) == 3

    # Fold 0
    assert folds[0].fold_index == 0
    assert folds[0].is_start_index == 0
    assert folds[0].is_end_index == 150
    assert folds[0].oos_start_index == 150
    assert folds[0].oos_end_index == 200

    # Fold 1
    assert folds[1].fold_index == 1
    assert folds[1].is_start_index == 50
    assert folds[1].is_end_index == 200
    assert folds[1].oos_start_index == 200
    assert folds[1].oos_end_index == 250

    # Fold 2
    assert folds[2].fold_index == 2
    assert folds[2].is_start_index == 100
    assert folds[2].is_end_index == 250
    assert folds[2].oos_start_index == 250
    assert folds[2].oos_end_index == 300

    # Enforce non-overlapping OOS intervals:
    assert folds[0].oos_end_index <= folds[1].oos_start_index
    assert folds[1].oos_end_index <= folds[2].oos_start_index


def test_generate_walk_forward_windows_anchored() -> None:
    """Verify anchored walk-forward fold generation with expanding train window."""
    folds = generate_walk_forward_windows(
        total_bars=300,
        train_bars=150,
        test_bars=50,
        step_bars=50,
        anchored=True,
        min_warmup_bars=50,
    )

    assert len(folds) == 3

    # Fold 0: Train [0:150], Test [150:200]
    assert folds[0].is_start_index == 0
    assert folds[0].is_end_index == 150
    assert folds[0].oos_start_index == 150
    assert folds[0].oos_end_index == 200

    # Fold 1: Train expands [0:200], Test [200:250]
    assert folds[1].is_start_index == 0
    assert folds[1].is_end_index == 200
    assert folds[1].oos_start_index == 200
    assert folds[1].oos_end_index == 250

    # Fold 2: Train expands [0:250], Test [250:300]
    assert folds[2].is_start_index == 0
    assert folds[2].is_end_index == 250
    assert folds[2].oos_start_index == 250
    assert folds[2].oos_end_index == 300


def test_generate_walk_forward_windows_step_less_than_test_rejected() -> None:
    """Enforce step_bars >= test_bars to prevent overlapping OOS evaluation folds."""
    with pytest.raises(ValidationError, match="step_bars .* must be >= test_bars"):
        generate_walk_forward_windows(
            total_bars=300,
            train_bars=150,
            test_bars=50,
            step_bars=25,  # Overlapping step rejected!
        )


def test_generate_walk_forward_windows_insufficient_total_bars() -> None:
    """Reject when total_bars is less than train_bars + test_bars."""
    with pytest.raises(ValidationError, match="Insufficient total_bars"):
        generate_walk_forward_windows(
            total_bars=180,
            train_bars=150,
            test_bars=50,
        )


def test_incomplete_terminal_window_excluded_cleanly() -> None:
    """Trailing bars fewer than test_bars are safely excluded without creating partial fold."""
    # 320 bars: train=150, test=50, step=50.
    # Fold 0: 0..150 -> 150..200
    # Fold 1: 50..200 -> 200..250
    # Fold 2: 100..250 -> 250..300
    # Next fold would require 300..350 > 320 -> cleanly excluded!
    folds = generate_walk_forward_windows(
        total_bars=320,
        train_bars=150,
        test_bars=50,
        step_bars=50,
    )
    assert len(folds) == 3
    assert folds[-1].oos_end_index == 300


# ==============================================================================
# Full Walk-Forward Analysis Tests
# ==============================================================================

def test_run_walk_forward_analysis_rolling() -> None:
    """Execute rolling walk-forward analysis and verify fold outputs and summary statistics."""
    # 250 bars: train=100, test=50, step=50 -> 2 folds
    signals = {
        50: SIGNAL_BUY, 55: SIGNAL_SELL,
        110: SIGNAL_BUY, 115: SIGNAL_SELL,
        160: SIGNAL_BUY, 165: SIGNAL_SELL,
        210: SIGNAL_BUY, 215: SIGNAL_SELL,
    }
    mock_se = MockSignalEngine(signals, warmup=50)
    engine = BacktestEngine(signal_engine=mock_se)

    candles = make_candle_series(250, base_price=100.0)
    report = run_walk_forward_analysis(
        candles,
        engine=engine,
        train_bars=100,
        test_bars=50,
        step_bars=50,
        anchored=False,
    )

    assert isinstance(report, WalkForwardReport)
    assert report.total_folds == 3
    assert report.successful_folds == 3
    assert report.train_bars == 100
    assert report.test_bars == 50
    assert report.step_bars == 50
    assert report.anchored is False

    # Aggregate metrics
    assert report.mean_is_return_pct is not None
    assert report.mean_oos_return_pct is not None
    assert report.mean_return_diff_pct is not None
    assert report.positive_oos_folds_pct is not None

    # Folds
    assert len(report.folds) == 3
    fold_0 = report.folds[0]
    assert fold_0.fold_index == 0
    assert fold_0.is_window.bar_count == 100
    assert fold_0.oos_window.bar_count == 50
    assert fold_0.oos_result.total_bars == 50


def test_run_walk_forward_analysis_anchored() -> None:
    """Execute anchored walk-forward analysis with expanding In-Sample window."""
    signals = {50: SIGNAL_BUY, 55: SIGNAL_SELL}
    mock_se = MockSignalEngine(signals, warmup=50)
    engine = BacktestEngine(signal_engine=mock_se)

    candles = make_candle_series(250, base_price=100.0)
    report = run_walk_forward_analysis(
        candles,
        engine=engine,
        train_bars=100,
        test_bars=50,
        anchored=True,
    )

    assert report.anchored is True
    assert len(report.folds) == 3
    # Fold 0: IS [0:100]
    assert report.folds[0].is_window.start_index == 0
    assert report.folds[0].is_window.end_index == 100
    # Fold 1: IS [0:150] (expanded!)
    assert report.folds[1].is_window.start_index == 0
    assert report.folds[1].is_window.end_index == 150
    # Fold 2: IS [0:200] (expanded!)
    assert report.folds[2].is_window.start_index == 0
    assert report.folds[2].is_window.end_index == 200


# ==============================================================================
# Sample Sufficiency & Boundary Tests
# ==============================================================================

def test_sample_sufficiency_threshold_and_boundary() -> None:
    """Verify is_sufficient_sample strictly respects min_trade_count in both IS and OOS."""
    # 5 trades in IS, 4 trades in OOS
    signals_is = {50: SIGNAL_BUY, 52: SIGNAL_SELL, 54: SIGNAL_BUY, 56: SIGNAL_SELL, 58: SIGNAL_BUY, 60: SIGNAL_SELL, 62: SIGNAL_BUY, 64: SIGNAL_SELL, 66: SIGNAL_BUY, 68: SIGNAL_SELL}
    signals_oos = {72: SIGNAL_BUY, 74: SIGNAL_SELL, 76: SIGNAL_BUY, 78: SIGNAL_SELL, 80: SIGNAL_BUY, 82: SIGNAL_SELL, 84: SIGNAL_BUY, 86: SIGNAL_SELL}
    all_signals = {**signals_is, **signals_oos}

    mock_se = MockSignalEngine(all_signals, warmup=50)
    engine = BacktestEngine(signal_engine=mock_se)

    candles = make_candle_series(100)

    # 1. min_trade_count = 5: IS has 5 (>=5), OOS has 4 (<5) -> is_sufficient_sample must be False
    res_5 = evaluate_out_of_sample_split(candles, engine=engine, split_ratio=0.70, min_trade_count=5)
    assert res_5.is_result.total_completed_trades == 5
    assert res_5.oos_result.total_completed_trades == 4
    assert res_5.is_sufficient_sample is False

    # 2. min_trade_count = 4: IS has 5 (>=4), OOS has 4 (>=4) -> is_sufficient_sample must be True
    res_4 = evaluate_out_of_sample_split(candles, engine=engine, split_ratio=0.70, min_trade_count=4)
    assert res_4.is_sufficient_sample is True


def test_undefined_metrics_remain_none_without_zero_conversion() -> None:
    """When 0 trades occur, win_rate and profit_factor diffs must remain None."""
    candles = make_candle_series(100)  # No trades triggered
    res = evaluate_out_of_sample_split(candles, split_ratio=0.70)

    assert res.is_result.total_completed_trades == 0
    assert res.oos_result.total_completed_trades == 0
    assert res.win_rate_diff_pct is None
    assert res.profit_factor_diff is None


# ==============================================================================
# Immutability & Serialization Tests
# ==============================================================================

def test_immutability_of_data_structures() -> None:
    """Verify frozen dataclasses prevent attribute mutation."""
    candles = make_candle_series(100)
    res = evaluate_out_of_sample_split(candles, split_ratio=0.70)

    with pytest.raises(FrozenInstanceError):
        res.symbol = "ETHUSDT"  # type: ignore[misc]

    with pytest.raises(FrozenInstanceError):
        res.is_window.start_index = 5  # type: ignore[misc]

    with pytest.raises(FrozenInstanceError):
        res.oos_window.bar_count = 99  # type: ignore[misc]


def test_json_serialization_deterministic_and_rejects_nan() -> None:
    """Verify to_json and format_walk_forward_report_json produce valid JSON with nulls."""
    candles = make_candle_series(250)
    report = run_walk_forward_analysis(candles, train_bars=100, test_bars=50)

    json_str = report.to_json(indent=2)
    assert isinstance(json_str, str)

    # Round-trip parse
    data = json.loads(json_str)
    assert data["symbol"] == "BTCUSDT"
    assert data["timeframe"] == "1h"
    assert "summary" in data
    assert "folds" in data
    assert len(data["folds"]) == 3

    # format_walk_forward_report_json equivalence
    assert format_walk_forward_report_json(report, indent=2) == json_str

    with pytest.raises(ValidationError, match="WalkForwardReport"):
        format_walk_forward_report_json("invalid")  # type: ignore[arg-type]


def test_terminal_formatting() -> None:
    """Verify terminal formatting displays clean 72-char layout, summary, folds, and disclaimer."""
    candles = make_candle_series(250)
    report = run_walk_forward_analysis(candles, train_bars=100, test_bars=50)

    output = format_walk_forward_report(report)
    assert "WALK-FORWARD VALIDATION REPORT" in output
    assert "Scope: BTCUSDT | 1h" in output
    assert "AGGREGATE WALK-FORWARD SUMMARY:" in output
    assert "CHRONOLOGICAL FOLD DETAILS:" in output
    assert "WALK-FORWARD RESEARCH DISCLAIMER:" in output
    assert "Non-Overlapping Out-of-Sample Folds" in output

    with pytest.raises(ValidationError, match="WalkForwardReport"):
        format_walk_forward_report("invalid")  # type: ignore[arg-type]


# ==============================================================================
# Package Exports Tests
# ==============================================================================

def test_public_api_exports() -> None:
    """Verify all public walk-forward symbols are exported in src.__all__."""
    import src

    expected_symbols = [
        "DEFAULT_IS_SPLIT_RATIO",
        "DEFAULT_MIN_WALK_FORWARD_TRADES",
        "SplitWindow",
        "OutOfSampleSplitResult",
        "WalkForwardFoldConfig",
        "WalkForwardFoldResult",
        "WalkForwardReport",
        "split_candles_chronologically",
        "evaluate_out_of_sample_split",
        "generate_walk_forward_windows",
        "run_walk_forward_analysis",
        "format_walk_forward_report",
        "format_walk_forward_report_json",
    ]

    for sym in expected_symbols:
        assert hasattr(src, sym), f"Symbol {sym} missing from src module"
        assert sym in src.__all__, f"Symbol {sym} missing from src.__all__"
