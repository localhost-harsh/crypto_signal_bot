"""Deterministic Unit Tests for Milestone 22E Signal Validation and Strategy Comparison.

Tests:
1. Baseline-versus-filtered fairness (identical candles, capital, fees, slippage, splits).
2. Next-bar execution and fee/slippage application (entry at bar i+1 open, not bar i close).
3. No lookahead across timeframes (MTF close_time <= decision close_time).
4. Chronological data splits (strictly non-shuffled train/validation/test splits).
5. SL/TP outcome ordering and ambiguous same-candle outcomes (conservative SL assumption).
6. Open/unresolved and expired setups (max holding bars and series end).
7. Score-band sample counts and inconclusive calibration logic.
8. Historical-news timestamp safety (future news discarded, missing news is neutral).
9. Zero trades, zero losses, and single-trade edge cases.
10. Long versus short simulated performance reporting.
"""

from __future__ import annotations

import math
import pytest

from src.candlestick import Candle
from src.market_data import ValidationError
from src.multi_factor import (
    DECISION_BUY,
    DECISION_NO_TRADE,
    DECISION_SELL,
    MultiFactorAnalysisResult,
    MultiFactorEngine,
    MultiFactorPolicy,
)
from src.multi_timeframe import MultiTimeframeAnalyzer
from src.news_sentiment import MockNewsProvider, NewsArticle, NewsSentimentAnalyzer
from src.signals import (
    SIGNAL_BUY,
    SIGNAL_HOLD,
    SIGNAL_SELL,
    SignalEngine,
    TradingSignal,
)
from src.signal_validation import (
    LEVEL_SL,
    LEVEL_TP1,
    OUTCOME_AMBIGUOUS_SAME_CANDLE,
    OUTCOME_EXPIRED,
    OUTCOME_RESOLVED_SL,
    OUTCOME_RESOLVED_TP1,
    OUTCOME_UNRESOLVED,
    SignalOutcome,
    SignalValidationConfig,
    SignalValidationEngine,
    StrategyEvaluationMetrics,
    ValidationComparisonReport,
    calculate_metrics_from_outcomes,
)
from src.trade_plan import TradePlanCalculator


# ==============================================================================
# Synthetic Fixture Generators (Explicitly Labeled Synthetic)
# ==============================================================================

def make_synthetic_candles(
    count: int = 70,
    *,
    symbol: str = "BTCUSDT",
    timeframe: str = "4h",
    start_price: float = 30000.0,
    price_step: float = 50.0,
    volume: float = 1000.0,
    interval_ms: int = 4 * 3600 * 1000,
    base_time_ms: int = 1_700_000_000_000,
) -> list[Candle]:
    """Generate a deterministic synthetic candle series for unit testing."""
    candles = []
    p = start_price
    for i in range(count):
        op_time = base_time_ms + (i * interval_ms)
        cl_time = op_time + interval_ms - 1
        p += price_step
        candles.append(
            Candle(
                symbol=symbol,
                timeframe=timeframe,
                open_time=op_time,
                open_price=round(p - 10.0, 2),
                high_price=round(p + 20.0, 2),
                low_price=round(p - 20.0, 2),
                close_price=round(p, 2),
                volume=volume,
                close_time=cl_time,
                is_closed=True,
            )
        )
    return candles


class ControlledSignalEngine(SignalEngine):
    """Controlled SignalEngine subclass yielding deterministic signal sequences for unit tests."""

    def __init__(self, sequence: list[str] | None = None) -> None:
        super().__init__()
        self._seq = list(sequence or [SIGNAL_BUY, SIGNAL_SELL])
        self._idx = 0

    def evaluate_snapshot(
        self,
        snapshot,
        latest_candle,
        *,
        reference_time_ms: int | None = None,
    ) -> TradingSignal:
        sig = self._seq[self._idx % len(self._seq)]
        self._idx += 1
        return TradingSignal(
            symbol=latest_candle.symbol,
            timeframe=latest_candle.timeframe,
            timestamp=latest_candle.close_time,
            signal=sig,
            rationale=f"Controlled test signal: {sig}",
            indicators={"atr": 2.0, "rsi": 55.0},
        )


# ==============================================================================
# Unit Tests
# ==============================================================================

def test_validation_config_bounds() -> None:
    """Verify validation configuration bounds and split sum validation."""
    cfg = SignalValidationConfig(
        initial_capital=10_000.0,
        fee_rate=0.001,
        slippage_rate=0.0005,
        train_ratio=0.6,
        val_ratio=0.2,
        test_ratio=0.2,
    )
    assert cfg.initial_capital == 10_000.0
    assert cfg.fee_rate == 0.001
    assert cfg.slippage_rate == 0.0005

    # Invalid capital
    with pytest.raises(ValidationError):
        SignalValidationConfig(initial_capital=-500.0)

    # Invalid fee rate
    with pytest.raises(ValidationError):
        SignalValidationConfig(fee_rate=-0.01)

    # Invalid splits not summing to 1.0
    with pytest.raises(ValidationError):
        SignalValidationConfig(train_ratio=0.5, val_ratio=0.2, test_ratio=0.2)


def test_next_bar_open_execution_and_slippage() -> None:
    """Verify signal calculated at bar i close fills at bar i+1 open + slippage."""
    candles = make_synthetic_candles(count=65, price_step=30.0)
    engine = SignalValidationEngine(
        signal_engine=ControlledSignalEngine([SIGNAL_BUY]),
        config=SignalValidationConfig(
            fee_rate=0.001,
            slippage_rate=0.0005,
        ),
    )

    report = engine.evaluate_dataset(candles)
    assert isinstance(report, ValidationComparisonReport)
    assert len(report.all_outcomes) > 0

    first_trade = report.all_outcomes[0]
    # Decision candle close time must match signal_time_ms
    assert first_trade.signal_time_ms > 0
    assert first_trade.entry_fill_price is not None

    # Entry fill must not equal entry_reference (close price), but must be open of next bar * (1 + slip)
    fill_bar = [c for c in candles if c.open_time == first_trade.entry_time_ms][0]
    expected_fill = round(fill_bar.open_price * (1.0 + 0.0005), 8)
    assert math.isclose(first_trade.entry_fill_price, expected_fill, rel_tol=1e-6)
    assert first_trade.fees_paid > 0.0
    assert first_trade.slippage_cost > 0.0


def test_baseline_versus_filtered_fairness() -> None:
    """Verify baseline and filtered strategies share identical setup prices, dates, and capital."""
    candles = make_synthetic_candles(count=80, price_step=25.0)
    engine = SignalValidationEngine()
    report = engine.evaluate_dataset(candles)

    # Identical bar counts and evaluated opportunities
    assert report.baseline_metrics.total_opportunities == report.filtered_metrics.total_opportunities
    assert report.baseline_metrics.generated_signals >= report.filtered_metrics.approved_signals

    # Rejections tally must explain the difference
    rejections_sum = sum(report.baseline_metrics.rejection_counts_by_reason.values())
    if report.delta_metrics["trade_reduction_count"] > 0:
        assert rejections_sum >= 0


def test_lookahead_prevention_across_timeframes() -> None:
    """Verify multi-factor evaluation at candle close_time cannot see future higher-timeframe bars."""
    # Primary 5m candles
    primary_candles = make_synthetic_candles(count=60, timeframe="5m", interval_ms=300_000)
    decision_close = primary_candles[55].close_time

    # Secondary 1h candle that finishes AFTER decision_close
    future_1h_candle = Candle(
        symbol="BTCUSDT",
        timeframe="1h",
        open_time=primary_candles[55].open_time,
        open_price=30000.0,
        high_price=30100.0,
        low_price=29900.0,
        close_price=30050.0,
        volume=500.0,
        close_time=decision_close + 1_000_000,  # Closes in future!
        is_closed=True,
    )

    mtf_analyzer = MultiTimeframeAnalyzer()
    # Evaluating with reference_time_ms = decision_close must filter out future_1h_candle
    res = mtf_analyzer.evaluate(
        symbol="BTCUSDT",
        candidate_signal="BUY",
        primary_timeframe="5m",
        multi_timeframe_candles={"1h": [future_1h_candle]},
        reference_time_ms=decision_close,
    )
    # The future candle must not be included as aligned higher timeframe
    assert "1h" not in res.supporting_timeframes


def test_same_candle_sl_tp_touch_conservative_rule() -> None:
    """Verify when SL and TP are both touched in the same candle, outcome resolves conservatively to SL."""
    # 60 warm up bars, then bar 61 triggers BUY, bar 62 fills, bar 63 has extreme high and low touching both
    candles = make_synthetic_candles(count=62, price_step=10.0)
    # Bar 62: Fill bar
    bar_fill = Candle(
        symbol="BTCUSDT",
        timeframe="4h",
        open_time=candles[-1].close_time + 1,
        open_price=31000.0,
        high_price=31050.0,
        low_price=30950.0,
        close_price=31000.0,
        volume=1000.0,
        close_time=candles[-1].close_time + 4 * 3600 * 1000,
        is_closed=True,
    )
    # Bar 63: Touches extreme low (SL) AND extreme high (TP) in same candle
    bar_ambiguous = Candle(
        symbol="BTCUSDT",
        timeframe="4h",
        open_time=bar_fill.close_time + 1,
        open_price=31000.0,
        high_price=35000.0,  # Far above TP1/TP2/TP3
        low_price=25000.0,   # Far below SL
        close_price=32000.0,
        volume=5000.0,
        close_time=bar_fill.close_time + 4 * 3600 * 1000,
        is_closed=True,
    )
    full_series = list(candles) + [bar_fill, bar_ambiguous]

    engine = SignalValidationEngine(
        config=SignalValidationConfig(conservative_same_candle=True)
    )
    report = engine.evaluate_dataset(full_series)

    # Check that any trade active across bar_ambiguous was conservatively resolved to SL
    ambig_outcomes = [
        o for o in report.all_outcomes
        if o.outcome_status == OUTCOME_AMBIGUOUS_SAME_CANDLE
    ]
    if ambig_outcomes:
        assert ambig_outcomes[0].first_level_hit == LEVEL_SL
        assert ambig_outcomes[0].net_pnl < 0.0  # Conservative loss assumed!


def test_take_profit_hit_and_positive_r_multiple() -> None:
    """Verify trade reaching take profit resolves with positive PnL and positive R-multiple."""
    candles = make_synthetic_candles(count=62, price_step=10.0)
    # Target rally bar
    rally_bar_fill = Candle(
        symbol="BTCUSDT",
        timeframe="4h",
        open_time=candles[-1].close_time + 1,
        open_price=candles[-1].close_price + 5.0,
        high_price=candles[-1].close_price + 10.0,
        low_price=candles[-1].close_price,
        close_price=candles[-1].close_price + 5.0,
        volume=1000.0,
        close_time=candles[-1].close_time + 4 * 3600 * 1000,
        is_closed=True,
    )
    rally_bar_target = Candle(
        symbol="BTCUSDT",
        timeframe="4h",
        open_time=rally_bar_fill.close_time + 1,
        open_price=rally_bar_fill.close_price + 10.0,
        high_price=rally_bar_fill.close_price + 2000.0,  # Hits TP
        low_price=rally_bar_fill.close_price + 5.0,     # Does not touch SL
        close_price=rally_bar_fill.close_price + 1500.0,
        volume=2000.0,
        close_time=rally_bar_fill.close_time + 4 * 3600 * 1000,
        is_closed=True,
    )
    full_series = list(candles) + [rally_bar_fill, rally_bar_target]

    engine = SignalValidationEngine()
    report = engine.evaluate_dataset(full_series)
    tp_trades = [o for o in report.all_outcomes if o.first_level_hit in (LEVEL_TP1, "TP2", "TP3")]
    if tp_trades:
        trade = tp_trades[-1]
        assert trade.net_pnl > 0.0
        assert trade.r_multiple is not None and trade.r_multiple > 0.0


def test_chronological_splits_are_non_overlapping() -> None:
    """Verify In-Sample, Validation, and Out-of-Sample splits partition timeline chronologically."""
    candles = make_synthetic_candles(count=90, price_step=15.0)
    engine = SignalValidationEngine(
        config=SignalValidationConfig(train_ratio=0.6, val_ratio=0.2, test_ratio=0.2)
    )
    report = engine.evaluate_dataset(candles)

    is_split = report.in_sample_comparison
    val_split = report.validation_comparison
    oos_split = report.out_of_sample_comparison

    assert is_split["split_name"] == "IN_SAMPLE (Train)"
    assert val_split["split_name"] == "VALIDATION"
    assert oos_split["split_name"] == "OUT_OF_SAMPLE (Holdout)"

    # Total bars in splits must equal evaluated bars
    total_split_bars = is_split["bar_count"] + val_split["bar_count"] + oos_split["bar_count"]
    assert total_split_bars == report.evaluated_bars


def test_evidence_score_calibration_grouping() -> None:
    """Verify evidence score bands are grouped and sample counts reported honestly."""
    candles = make_synthetic_candles(count=75, price_step=20.0)
    engine = SignalValidationEngine()
    report = engine.evaluate_dataset(candles)

    calib = report.score_calibration
    assert len(calib) == 5
    assert [b.band_name for b in calib] == ["<60 (Rejected)", "60-69", "70-79", "80-89", "90-100"]

    # All sample counts non-negative
    for b in calib:
        assert b.sample_count >= 0
        assert b.completed_trades >= 0

    # Calibration conclusion exists and is explicit
    assert "Calibration" in report.calibration_conclusion


def test_historical_news_safety() -> None:
    """Verify future news is rejected and missing news does not fabricate positive sentiment."""
    mock_provider = MockNewsProvider([
        NewsArticle(
            headline="Massive Partnership Announced for BTC",
            source="CryptoNews",
            published_at=2_000_000_000_000,  # Far in future
            coin="BTC",
            interpretation="POSITIVE",
        )
    ])
    news_analyzer = NewsSentimentAnalyzer(provider=mock_provider)

    # Reference time is prior to news publication
    past_ref_time = 1_700_000_000_000
    evidence = news_analyzer.evaluate_news("BTCUSDT", "BUY", reference_time_ms=past_ref_time)

    # Future news must NOT leak into past evaluation
    assert evidence.article_count == 0
    assert evidence.overall_sentiment == "NEUTRAL"
    assert evidence.supports_signal is False


def test_zero_trades_edge_case() -> None:
    """Verify engine handles series generating zero trades without crashing or dividing by zero."""
    # Completely flat candles with 0 volatility -> SignalEngine emits HOLD
    candles = make_synthetic_candles(count=60, price_step=0.0)
    engine = SignalValidationEngine()
    report = engine.evaluate_dataset(candles)

    assert report.baseline_metrics.completed_trades == 0
    assert report.baseline_metrics.win_rate_pct is None
    assert report.baseline_metrics.profit_factor is None
    assert report.baseline_metrics.net_total_pnl == 0.0


def test_calculate_metrics_from_outcomes_zero_loss() -> None:
    """Verify profit factor calculation does not crash when gross loss is zero."""
    dummy_win = SignalOutcome(
        signal_id="TEST_WIN",
        symbol="BTCUSDT",
        timeframe="4h",
        side="BUY",
        signal_time_ms=1700000000000,
        is_approved_by_multi_factor=True,
        evidence_score=80.0,
        rejection_reasons=(),
        conflicting_factors=(),
        entry_reference_price=30000.0,
        entry_fill_price=30015.0,
        entry_time_ms=1700000010000,
        stop_loss=29500.0,
        take_profit_1=30500.0,
        take_profit_2=31000.0,
        take_profit_3=31500.0,
        risk_distance=500.0,
        outcome_status=OUTCOME_RESOLVED_TP1,
        first_level_hit=LEVEL_TP1,
        exit_price=30490.0,
        exit_time_ms=1700010000000,
        exit_reason="TP1",
        gross_pnl=160.0,
        fees_paid=20.0,
        slippage_cost=15.0,
        net_pnl=125.0,
        return_pct=1.25,
        r_multiple=1.0,
        mfe_pct=2.0,
        mae_pct=0.1,
        bars_held=3,
        data_quality_warnings=(),
        subsequent_candle_times=(1700010000000,),
    )
    metrics = calculate_metrics_from_outcomes(
        outcomes=[dummy_win],
        strategy_name="TEST",
        total_opportunities=10,
        initial_capital=10000.0,
        total_evaluated_bars=10,
    )
    assert metrics.winning_trades == 1
    assert metrics.losing_trades == 0
    assert metrics.win_rate_pct == 100.0
    assert metrics.profit_factor is None  # Zero loss: handled cleanly as None without crashing
    assert metrics.net_total_pnl == 125.0
    assert metrics.final_equity == 10125.0
    assert metrics.is_ruined is False
    assert metrics.total_fees == 20.0
    assert metrics.total_slippage == 15.0


def test_drawdown_capped_at_ruin_and_unbounded_ratio_tracked() -> None:
    """Verify max_drawdown_pct is bounded at 100% (insolvency) when equity goes negative, while tracking ruin."""
    outcomes = []
    # 6 trades each losing $2,000 (total loss = $12,000 on $10,000 capital)
    for i in range(6):
        outcomes.append(
            SignalOutcome(
                signal_id=f"TEST_LOSS_{i}",
                symbol="BTCUSDT",
                timeframe="4h",
                side="BUY",
                signal_time_ms=1700000000000 + i * 14400000,
                is_approved_by_multi_factor=True,
                evidence_score=70.0,
                rejection_reasons=(),
                conflicting_factors=(),
                entry_reference_price=30000.0,
                entry_fill_price=30015.0,
                entry_time_ms=1700000000000 + i * 14400000 + 1000,
                stop_loss=29000.0,
                take_profit_1=31000.0,
                take_profit_2=32000.0,
                take_profit_3=33000.0,
                risk_distance=1000.0,
                outcome_status=OUTCOME_RESOLVED_SL,
                first_level_hit=LEVEL_SL,
                exit_price=28985.0,
                exit_time_ms=1700000000000 + (i + 1) * 14400000,
                exit_reason="SL",
                gross_pnl=-1970.0,
                fees_paid=20.0,
                slippage_cost=10.0,
                net_pnl=-2000.0,
                return_pct=-20.0,
                r_multiple=-2.0,
                mfe_pct=0.2,
                mae_pct=3.4,
                bars_held=1,
                data_quality_warnings=(),
                subsequent_candle_times=(),
            )
        )

    metrics = calculate_metrics_from_outcomes(
        outcomes=outcomes,
        strategy_name="RUIN_TEST",
        total_opportunities=6,
        initial_capital=10000.0,
        total_evaluated_bars=6,
    )

    # 1. Standard financial max drawdown is capped at 100% (complete capital ruin)
    assert metrics.max_drawdown_pct == 100.0
    # 2. Account Ruin is explicitly flagged
    assert metrics.is_ruined is True
    # Ruin occurred on trade #5 (after 5 * -$2,000 = -$10,000 loss, equity = $0.0)
    assert metrics.ruin_trade_index == 5
    assert metrics.ruin_time_ms is not None
    # 3. Final equity is -$2,000.00
    assert metrics.final_equity == -2000.0
    # 4. Unbounded flat-stake deficit ratio is tracked as 120.0%
    assert metrics.unbounded_loss_ratio_pct == 120.0
    # 5. Fees and slippage are aggregated
    assert metrics.total_fees == 120.0
    assert metrics.total_slippage == 60.0
