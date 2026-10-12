"""Equivalence, Lookahead-Immunity, and Regression Tests for Backtest Optimization.

Verifies that the O(N) vectorized indicator and signal pipeline achieves exact
mathematical and operational equivalence with the reference prefix-slicing (O(N^2))
implementation across all regimes, warmup boundaries, trade executions, and robustness scenarios,
with guaranteed immunity to look-ahead bias.
"""

from __future__ import annotations

import json
import math
from pathlib import Path
from typing import Sequence

import pytest

from src.analysis import (
    REGIME_BEARISH,
    REGIME_BULLISH,
    REGIME_NEUTRAL,
    MarketAnalysisSnapshot,
    MarketAnalyzer,
)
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
from src.strategy_robustness import create_standard_robustness_scenarios


# ==============================================================================
# Helper Fixtures & Builders
# ==============================================================================

def make_synthetic_candles(
    count: int = 120,
    *,
    base_price: float = 100.0,
    pattern: str = "cycle",
    symbol: str = "BTCUSDT",
    timeframe: str = "4h",
    interval_ms: int = 14_400_000,
) -> list[Candle]:
    """Generate synthetic closed candles with configurable deterministic price dynamics."""
    candles: list[Candle] = []
    price = base_price
    start_time = 1_700_000_000_000

    for i in range(count):
        open_time = start_time + i * interval_ms
        close_time = open_time + interval_ms - 1

        if pattern == "rising":
            delta = 1.0 + (i % 3) * 0.5
        elif pattern == "falling":
            delta = -1.0 - (i % 3) * 0.5
        elif pattern == "sideways":
            delta = 0.5 if i % 2 == 0 else -0.5
        elif pattern == "volatile":
            delta = 5.0 if i % 4 in (0, 1) else -5.0
        elif pattern == "cycle":
            # Oscillating sinusoidal-like pattern to generate multiple BUY/SELL transitions
            delta = 2.5 * math.sin(i / 6.0) + (0.5 if i % 3 == 0 else -0.2)
        else:
            delta = 0.0

        open_p = max(1.0, price)
        close_p = max(1.0, open_p + delta)
        high_p = max(open_p, close_p) + 0.5
        low_p = max(0.5, min(open_p, close_p) - 0.5)

        candles.append(
            Candle(
                symbol=symbol,
                timeframe=timeframe,
                open_time=open_time,
                close_time=close_time,
                open_price=open_p,
                high_price=high_p,
                low_price=low_p,
                close_price=close_p,
                volume=100.0 + i,
                is_closed=True,
            )
        )
        price = close_p

    return candles


def assert_snapshots_equal(
    s1: MarketAnalysisSnapshot, s2: MarketAnalysisSnapshot, tol: float = 1e-12
) -> None:
    """Assert strict equality between two MarketAnalysisSnapshot objects."""
    assert s1.symbol == s2.symbol
    assert s1.timeframe == s2.timeframe
    assert s1.timestamp == s2.timestamp
    assert math.isclose(s1.latest_close, s2.latest_close, rel_tol=tol, abs_tol=tol)
    assert s1.trend_regime == s2.trend_regime
    assert s1.summary == s2.summary

    # SMAs
    assert set(s1.sma.keys()) == set(s2.sma.keys())
    for p in s1.sma:
        v1, v2 = s1.sma[p], s2.sma[p]
        if v1 is None or v2 is None:
            assert v1 is v2
        else:
            assert math.isclose(v1, v2, rel_tol=tol, abs_tol=tol)

    # EMAs
    assert set(s1.ema.keys()) == set(s2.ema.keys())
    for p in s1.ema:
        v1, v2 = s1.ema[p], s2.ema[p]
        if v1 is None or v2 is None:
            assert v1 is v2
        else:
            assert math.isclose(v1, v2, rel_tol=tol, abs_tol=tol)

    # RSI
    if s1.rsi is None or s2.rsi is None:
        assert s1.rsi is s2.rsi
    else:
        assert math.isclose(s1.rsi, s2.rsi, rel_tol=tol, abs_tol=tol)

    # ATR
    if s1.atr is None or s2.atr is None:
        assert s1.atr is s2.atr
    else:
        assert math.isclose(s1.atr, s2.atr, rel_tol=tol, abs_tol=tol)

    # MACD
    if s1.macd is None or s2.macd is None:
        assert s1.macd is s2.macd
    else:
        for attr in ("macd", "signal", "histogram"):
            v1 = getattr(s1.macd, attr)
            v2 = getattr(s2.macd, attr)
            if v1 is None or v2 is None:
                assert v1 is v2
            else:
                assert math.isclose(v1, v2, rel_tol=tol, abs_tol=tol)


def assert_signals_equal(
    sig1: TradingSignal, sig2: TradingSignal, tol: float = 1e-12
) -> None:
    """Assert strict equality between two TradingSignal objects."""
    assert sig1.symbol == sig2.symbol
    assert sig1.timeframe == sig2.timeframe
    assert sig1.timestamp == sig2.timestamp
    assert sig1.signal == sig2.signal
    assert sig1.rationale == sig2.rationale
    assert set(sig1.indicators.keys()) == set(sig2.indicators.keys())
    for k in sig1.indicators:
        v1, v2 = sig1.indicators[k], sig2.indicators[k]
        if isinstance(v1, float) and isinstance(v2, float):
            assert math.isclose(v1, v2, rel_tol=tol, abs_tol=tol)
        else:
            assert v1 == v2


def assert_backtest_results_equal(
    r1: BacktestResult, r2: BacktestResult, tol: float = 1e-10
) -> None:
    """Assert strict numerical and structural equality between two BacktestResult objects."""
    assert r1.symbol == r2.symbol
    assert r1.timeframe == r2.timeframe
    assert r1.start_time == r2.start_time
    assert r1.end_time == r2.end_time
    assert r1.total_bars == r2.total_bars
    assert r1.evaluated_bars == r2.evaluated_bars
    assert r1.warmup_bars == r2.warmup_bars
    assert dict(r1.signal_counts) == dict(r2.signal_counts)
    assert r1.total_completed_trades == r2.total_completed_trades
    assert r1.winning_trades == r2.winning_trades
    assert r1.losing_trades == r2.losing_trades

    # Rates & Metrics
    for name in ("win_rate", "profit_factor", "benchmark_return_pct"):
        v1, v2 = getattr(r1, name), getattr(r2, name)
        if v1 is None or v2 is None:
            assert v1 is v2, f"{name} mismatch: {v1} vs {v2}"
        else:
            assert math.isclose(v1, v2, rel_tol=tol, abs_tol=tol), f"{name} mismatch: {v1} vs {v2}"

    for name in (
        "initial_capital",
        "final_capital",
        "total_net_pnl",
        "total_return_pct",
        "max_drawdown_pct",
        "total_fees",
        "total_slippage_cost",
    ):
        v1, v2 = getattr(r1, name), getattr(r2, name)
        assert math.isclose(v1, v2, rel_tol=tol, abs_tol=tol), f"{name} mismatch: {v1} vs {v2}"

    # Benchmark prices
    assert r1.benchmark_start_price == r2.benchmark_start_price
    assert r1.benchmark_end_price == r2.benchmark_end_price
    assert r1.benchmark_start_time == r2.benchmark_start_time
    assert r1.benchmark_end_time == r2.benchmark_end_time

    # Trades
    assert len(r1.trades) == len(r2.trades), f"Trade count mismatch: {len(r1.trades)} vs {len(r2.trades)}"
    for t1, t2 in zip(r1.trades, r2.trades, strict=True):
        assert t1.trade_id == t2.trade_id
        assert t1.symbol == t2.symbol
        assert t1.entry_bar_index == t2.entry_bar_index
        assert t1.exit_bar_index == t2.exit_bar_index
        assert t1.entry_time == t2.entry_time
        assert t1.exit_time == t2.exit_time
        assert math.isclose(t1.entry_price, t2.entry_price, rel_tol=tol, abs_tol=tol)
        assert math.isclose(t1.exit_price, t2.exit_price, rel_tol=tol, abs_tol=tol)
        assert math.isclose(t1.quantity, t2.quantity, rel_tol=tol, abs_tol=tol)
        assert math.isclose(t1.gross_pnl, t2.gross_pnl, rel_tol=tol, abs_tol=tol)
        assert math.isclose(t1.net_pnl, t2.net_pnl, rel_tol=tol, abs_tol=tol)
        assert math.isclose(t1.return_pct, t2.return_pct, rel_tol=tol, abs_tol=tol)
        assert math.isclose(t1.fees_paid, t2.fees_paid, rel_tol=tol, abs_tol=tol)
        assert math.isclose(t1.slippage_cost, t2.slippage_cost, rel_tol=tol, abs_tol=tol)
        assert t1.exit_reason == t2.exit_reason

    # Equity curve
    assert len(r1.equity_curve) == len(r2.equity_curve)
    for eq1, eq2 in zip(r1.equity_curve, r2.equity_curve, strict=True):
        assert math.isclose(eq1, eq2, rel_tol=tol, abs_tol=tol)


# ==============================================================================
# 1. MarketAnalyzer Vectorized Equivalence
# ==============================================================================

@pytest.mark.parametrize("pattern", ["rising", "falling", "sideways", "volatile", "cycle"])
def test_market_analyzer_analyze_series_exact_equivalence(pattern: str) -> None:
    """Verify analyze_series(candles)[k] is strictly identical to analyze(candles[:k+1])."""
    candles = make_synthetic_candles(count=80, pattern=pattern)
    analyzer = MarketAnalyzer()

    # O(N) vectorized calculation
    series_snapshots = analyzer.analyze_series(candles)
    assert len(series_snapshots) == len(candles)

    # Reference prefix evaluations
    for k in range(len(candles)):
        prefix = candles[: k + 1]
        ref_snapshot = analyzer.analyze(prefix)
        opt_snapshot = series_snapshots[k]
        assert_snapshots_equal(opt_snapshot, ref_snapshot)


# ==============================================================================
# 2. SignalEngine Vectorized Equivalence
# ==============================================================================

@pytest.mark.parametrize("pattern", ["rising", "falling", "sideways", "volatile", "cycle"])
def test_signal_engine_series_exact_equivalence(pattern: str) -> None:
    """Verify generate_signals_series(candles)[k] is strictly identical to generate_signal(prefix)."""
    candles = make_synthetic_candles(count=80, pattern=pattern)
    engine = SignalEngine()

    opt_signals = engine.generate_signals_series(candles)
    assert len(opt_signals) == len(candles)

    for k in range(len(candles)):
        prefix = candles[: k + 1]
        ref_signal = engine.generate_signal(prefix, reference_time_ms=candles[k].close_time)
        opt_signal = opt_signals[k]
        assert_signals_equal(opt_signal, ref_signal)


# ==============================================================================
# 3. BacktestEngine Fast Path vs Reference Path Equivalence
# ==============================================================================

@pytest.mark.parametrize("pattern", ["rising", "falling", "sideways", "volatile", "cycle"])
def test_backtest_engine_run_vs_run_reference_equivalence(pattern: str) -> None:
    """Verify BacktestEngine.run matches BacktestEngine.run_reference exactly across patterns."""
    candles = make_synthetic_candles(count=100, pattern=pattern)
    engine = BacktestEngine()

    result_fast = engine.run(candles, use_fast_path=True)
    result_ref = engine.run_reference(candles)

    assert_backtest_results_equal(result_fast, result_ref)


def test_backtest_engine_precomputed_signals_injection() -> None:
    """Verify explicitly injected precomputed_signals produces identical results."""
    candles = make_synthetic_candles(count=90, pattern="cycle")
    engine = BacktestEngine()

    # Precompute signals externally
    precomputed = engine.signal_engine.generate_signals_series(candles)

    result_injected = engine.run(candles, precomputed_signals=precomputed)
    result_default = engine.run(candles)
    result_ref = engine.run_reference(candles)

    assert_backtest_results_equal(result_injected, result_default)
    assert_backtest_results_equal(result_injected, result_ref)


def test_backtest_engine_precomputed_signals_length_mismatch() -> None:
    """Verify precomputed_signals length mismatch raises ValidationError."""
    candles = make_synthetic_candles(count=60)
    engine = BacktestEngine()

    short_signals = engine.signal_engine.generate_signals_series(candles[:55])
    with pytest.raises(ValidationError, match="precomputed_signals length .* must match total_bars"):
        engine.run(candles, precomputed_signals=short_signals)


# ==============================================================================
# 4. Warm-up Boundaries and Edge Cases
# ==============================================================================

def test_warmup_boundary_exact_minimum_bars() -> None:
    """Verify backtest on exactly warmup_bars count yields identical single evaluated bar."""
    engine = BacktestEngine()
    warmup = engine.signal_engine.min_required_history
    candles = make_synthetic_candles(count=warmup, pattern="cycle")

    result_fast = engine.run(candles)
    result_ref = engine.run_reference(candles)

    assert result_fast.total_bars == warmup
    assert result_fast.warmup_bars == warmup
    assert result_fast.evaluated_bars == 1
    assert_backtest_results_equal(result_fast, result_ref)


def test_warmup_boundary_insufficient_bars_rejection() -> None:
    """Verify both paths reject candle series shorter than warmup_bars."""
    engine = BacktestEngine()
    warmup = engine.signal_engine.min_required_history
    candles = make_synthetic_candles(count=warmup - 1)

    with pytest.raises(ValidationError, match="Insufficient candles for backtest"):
        engine.run(candles)

    with pytest.raises(ValidationError, match="Insufficient candles for backtest"):
        engine.run_reference(candles)


# ==============================================================================
# 5. Look-Ahead Immunity Proof
# ==============================================================================

def test_lookahead_immunity_future_candles_cannot_affect_past_signals() -> None:
    """Prove that future candles appended at t > k have zero effect on signals at 0..k."""
    base_candles = make_synthetic_candles(count=70, pattern="cycle")
    engine = SignalEngine()

    # Generate signals on base series
    base_signals = engine.generate_signals_series(base_candles)

    # 1. Append 30 rising candles
    rising_tail = make_synthetic_candles(
        count=30,
        base_price=base_candles[-1].close_price,
        pattern="rising",
        interval_ms=14_400_000,
    )
    # Adjust open/close timestamps so they strictly succeed base_candles
    adjusted_rising = []
    t_start = base_candles[-1].close_time + 1
    for i, c in enumerate(rising_tail):
        o_t = t_start + i * 14_400_000
        c_t = o_t + 14_400_000 - 1
        adjusted_rising.append(
            Candle(
                symbol=c.symbol,
                timeframe=c.timeframe,
                open_time=o_t,
                close_time=c_t,
                open_price=c.open_price,
                high_price=c.high_price,
                low_price=c.low_price,
                close_price=c.close_price,
                volume=c.volume,
                is_closed=True,
            )
        )
    extended_rising = base_candles + adjusted_rising
    signals_with_rising = engine.generate_signals_series(extended_rising)

    # 2. Append 30 crashing candles
    crash_tail = make_synthetic_candles(
        count=30,
        base_price=base_candles[-1].close_price,
        pattern="falling",
        interval_ms=14_400_000,
    )
    adjusted_crash = []
    for i, c in enumerate(crash_tail):
        o_t = t_start + i * 14_400_000
        c_t = o_t + 14_400_000 - 1
        adjusted_crash.append(
            Candle(
                symbol=c.symbol,
                timeframe=c.timeframe,
                open_time=o_t,
                close_time=c_t,
                open_price=c.open_price,
                high_price=c.high_price,
                low_price=c.low_price,
                close_price=c.close_price,
                volume=c.volume,
                is_closed=True,
            )
        )
    extended_crash = base_candles + adjusted_crash
    signals_with_crash = engine.generate_signals_series(extended_crash)

    # Verify every signal for indices 0..69 is 100% strictly identical
    for k in range(len(base_candles)):
        assert_signals_equal(base_signals[k], signals_with_rising[k])
        assert_signals_equal(base_signals[k], signals_with_crash[k])


# ==============================================================================
# 6. Robustness Scenarios Equivalence
# ==============================================================================

def test_robustness_scenarios_fast_vs_reference_equivalence() -> None:
    """Verify that all standard robustness scenario configs evaluate identically on both engines."""
    candles = make_synthetic_candles(count=90, pattern="cycle")
    baseline_engine = BacktestEngine()
    scenarios = create_standard_robustness_scenarios(
        baseline_backtest_config=baseline_engine.config,
        baseline_signal_engine=baseline_engine.signal_engine,
    )

    for scen in scenarios:
        scen_engine = BacktestEngine(config=scen.backtest_config, signal_engine=scen.signal_engine)

        res_fast = scen_engine.run(candles, use_fast_path=True)
        res_ref = scen_engine.run_reference(candles)

        assert_backtest_results_equal(
            res_fast,
            res_ref,
        )


# ==============================================================================
# 7. Real Cached BTCUSDT 4h Slice Equivalence (if available)
# ==============================================================================

def test_cached_btcusdt_slice_equivalence() -> None:
    """Verify exact equivalence on real market data from cached BTCUSDT 4h dataset if present."""
    cache_path = Path("scratch/data/BTCUSDT_4h_dataset.json")
    if not cache_path.exists():
        # Also check artifact directory
        cache_path = Path("C:/Users/HARSH/.gemini/antigravity-ide/brain/e67ab6fb-409c-4a24-91a0-54a638b4c806/scratch/data/BTCUSDT_4h_dataset.json")

    if not cache_path.exists():
        pytest.skip("BTCUSDT 4h cache dataset not found on disk; skipping cached test.")

    with cache_path.open("r", encoding="utf-8") as f:
        data = json.load(f)

    # Load 250 candles from the cache for high-speed deterministic validation
    raw_candles = data.get("candles", [])[:250]
    if len(raw_candles) < 100:
        pytest.skip("Insufficient candles in cached dataset.")

    candles = [
        Candle(
            symbol=c["symbol"],
            timeframe=c["timeframe"],
            open_time=c["open_time"],
            close_time=c["close_time"],
            open_price=float(c["open_price"]),
            high_price=float(c["high_price"]),
            low_price=float(c["low_price"]),
            close_price=float(c["close_price"]),
            volume=float(c["volume"]),
            is_closed=bool(c["is_closed"]),
        )
        for c in raw_candles
    ]

    engine = BacktestEngine()
    res_fast = engine.run(candles, use_fast_path=True)
    res_ref = engine.run_reference(candles)

    assert_backtest_results_equal(res_fast, res_ref)
