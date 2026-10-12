"""Unit and Integration Tests for Milestone 11 Signal Quality Evaluation Foundation.

Tests horizon validation, evaluate_signal, evaluate_signals, aggregate_signal_evaluations,
no-lookahead guarantees, BUY/SELL/HOLD directional interpretations, excursions,
incomplete horizons, immutability, and error handling.
"""

from __future__ import annotations

import math
from dataclasses import FrozenInstanceError
from types import MappingProxyType

import pytest

from src.candlestick import Candle
from src.market_data import ValidationError
from src.signal_evaluation import (
    DEFAULT_HORIZONS,
    HorizonEvaluation,
    HorizonSummary,
    SignalEvaluation,
    SignalQualitySummary,
    aggregate_signal_evaluations,
    evaluate_signal,
    evaluate_signals,
    validate_evaluation_horizons,
)
from src.signals import (
    SIGNAL_BUY,
    SIGNAL_HOLD,
    SIGNAL_SELL,
    TradingSignal,
)


# ==============================================================================
# Helper Factories
# ==============================================================================

def make_test_candle(
    index: int,
    open_price: float = 100.0,
    high_price: float = 105.0,
    low_price: float = 95.0,
    close_price: float = 100.0,
    volume: float = 10.0,
    symbol: str = "BTCUSDT",
    timeframe: str = "1h",
    duration_ms: int = 3_600_000,
    is_closed: bool = True,
) -> Candle:
    """Create a validated test candle with strictly non-overlapping timestamps."""
    open_time = index * duration_ms
    close_time = open_time + duration_ms - 1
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


def make_test_signal(
    signal_type: str = SIGNAL_BUY,
    index: int = 0,
    symbol: str = "BTCUSDT",
    timeframe: str = "1h",
    duration_ms: int = 3_600_000,
    rationale: str = "Test signal rationale",
) -> TradingSignal:
    """Create a TradingSignal matching a specific test candle index close time."""
    close_time = index * duration_ms + duration_ms - 1
    return TradingSignal(
        symbol=symbol,
        timeframe=timeframe,
        timestamp=close_time,
        signal=signal_type,
        rationale=rationale,
        indicators=MappingProxyType({"rsi": 55.0, "atr": 2.0}),
    )


# ==============================================================================
# Horizon Validation Tests
# ==============================================================================

def test_validate_horizons_default_and_custom() -> None:
    """Valid positive integer horizons normalize into a sorted tuple."""
    assert validate_evaluation_horizons([5, 1, 3]) == (1, 3, 5)
    assert validate_evaluation_horizons((10, 2, 5)) == (2, 5, 10)
    assert validate_evaluation_horizons(DEFAULT_HORIZONS) == (1, 3, 5, 10)


def test_validate_horizons_rejects_duplicates() -> None:
    """Duplicate horizons raise ValidationError."""
    with pytest.raises(ValidationError, match="Duplicate horizon"):
        validate_evaluation_horizons([1, 3, 3, 5])


def test_validate_horizons_rejects_empty() -> None:
    """Empty horizons raise ValidationError."""
    with pytest.raises(ValidationError, match="cannot be empty"):
        validate_evaluation_horizons([])


def test_validate_horizons_rejects_booleans_and_non_ints() -> None:
    """Booleans, floats, and strings raise ValidationError."""
    with pytest.raises(ValidationError, match="positive int"):
        validate_evaluation_horizons([1, True, 5])
    with pytest.raises(ValidationError, match="positive int"):
        validate_evaluation_horizons([1, 2.5, 5])
    with pytest.raises(ValidationError, match="must be an iterable"):
        validate_evaluation_horizons("1,2,3")


def test_validate_horizons_rejects_non_positive() -> None:
    """Zero and negative horizon values raise ValidationError."""
    with pytest.raises(ValidationError, match="must be >= 1"):
        validate_evaluation_horizons([0, 1, 5])
    with pytest.raises(ValidationError, match="must be >= 1"):
        validate_evaluation_horizons([-2, 1, 5])


# ==============================================================================
# Core Signal Evaluation Tests (BUY, SELL, Excursions)
# ==============================================================================

def test_buy_signal_positive_forward_return() -> None:
    """BUY signal followed by price increase produces positive return and positive MFE."""
    # Index 0 (signal candle): close=100.0, high=102.0, low=98.0
    # Index 1: close=105.0, high=107.0, low=99.0
    # Index 2: close=110.0, high=112.0, low=104.0
    candles = [
        make_test_candle(0, open_price=100.0, high_price=102.0, low_price=98.0, close_price=100.0),
        make_test_candle(1, open_price=100.0, high_price=107.0, low_price=99.0, close_price=105.0),
        make_test_candle(2, open_price=105.0, high_price=112.0, low_price=104.0, close_price=110.0),
    ]
    sig = make_test_signal(signal_type=SIGNAL_BUY, index=0)

    evaluation = evaluate_signal(sig, candles, horizons=[1, 2])
    assert evaluation.signal_bar_index == 0
    assert evaluation.reference_price == 100.0
    assert evaluation.reference_time_ms == candles[0].close_time
    assert evaluation.total_subsequent_candles == 2

    # Horizon 1 (index 1)
    h1 = evaluation.horizons[1]
    assert h1.is_complete is True
    assert h1.observed_candles_count == 1
    assert h1.price_return_pct == pytest.approx(5.0)  # (105 - 100) / 100 * 100
    assert h1.favorable_excursion_pct == pytest.approx(7.0)  # max high 107 -> +7.0%
    assert h1.adverse_excursion_pct == pytest.approx(-1.0)  # min low 99 -> -1.0%
    assert h1.max_high_pct == pytest.approx(7.0)
    assert h1.max_low_pct == pytest.approx(-1.0)

    # Horizon 2 (indices 1 and 2)
    h2 = evaluation.horizons[2]
    assert h2.is_complete is True
    assert h2.observed_candles_count == 2
    assert h2.price_return_pct == pytest.approx(10.0)  # (110 - 100) / 100 * 100
    assert h2.favorable_excursion_pct == pytest.approx(12.0)  # max high 112 -> +12.0%
    assert h2.adverse_excursion_pct == pytest.approx(-1.0)  # min low across (1, 2) is 99 -> -1.0%


def test_buy_signal_negative_forward_return() -> None:
    """BUY signal followed by price decline produces negative return and adverse excursion."""
    candles = [
        make_test_candle(0, open_price=100.0, high_price=101.0, low_price=99.0, close_price=100.0),
        make_test_candle(1, open_price=100.0, high_price=101.0, low_price=94.0, close_price=95.0),
    ]
    sig = make_test_signal(signal_type=SIGNAL_BUY, index=0)

    evaluation = evaluate_signal(sig, candles, horizons=[1])
    h1 = evaluation.horizons[1]
    assert h1.is_complete is True
    assert h1.price_return_pct == pytest.approx(-5.0)  # (95 - 100) / 100 * 100
    assert h1.favorable_excursion_pct == pytest.approx(1.0)  # high 101 -> +1.0%
    assert h1.adverse_excursion_pct == pytest.approx(-6.0)  # low 94 -> -6.0%


def test_sell_signal_directional_interpretation() -> None:
    """SELL signal (exit) interprets post-exit price drop as favorable and price rise as adverse."""
    # Scenario: after exit at 100.0, price drops to low of 88.0 and ends at 90.0, with high of 102.0
    candles = [
        make_test_candle(0, open_price=100.0, high_price=102.0, low_price=98.0, close_price=100.0),
        make_test_candle(1, open_price=100.0, high_price=102.0, low_price=88.0, close_price=90.0),
    ]
    sig = make_test_signal(signal_type=SIGNAL_SELL, index=0)

    evaluation = evaluate_signal(sig, candles, horizons=[1])
    h1 = evaluation.horizons[1]
    assert h1.is_complete is True
    # Raw market price return is -10.0%
    assert h1.price_return_pct == pytest.approx(-10.0)
    # Favorable excursion: price dropped to 88.0, so exit avoided a 12.0% loss -> +12.0% favorable
    assert h1.favorable_excursion_pct == pytest.approx(12.0)
    # Adverse excursion: price briefly reached 102.0 (+2.0% above exit), representing a 2.0% missed upside -> -2.0% adverse
    assert h1.adverse_excursion_pct == pytest.approx(-2.0)
    # Raw high and low excursions
    assert h1.max_high_pct == pytest.approx(2.0)
    assert h1.max_low_pct == pytest.approx(-12.0)


def test_hold_signal_evaluation() -> None:
    """HOLD signal records market price return and raw excursions without directional favorability."""
    candles = [
        make_test_candle(0, close_price=100.0),
        make_test_candle(1, high_price=105.0, low_price=95.0, close_price=102.0),
    ]
    sig = make_test_signal(signal_type=SIGNAL_HOLD, index=0)

    evaluation = evaluate_signal(sig, candles, horizons=[1])
    h1 = evaluation.horizons[1]
    assert h1.is_complete is True
    assert h1.price_return_pct == pytest.approx(2.0)
    assert h1.max_high_pct == pytest.approx(5.0)
    assert h1.max_low_pct == pytest.approx(-5.0)
    # HOLD has no directional commitment: favorable and adverse excursions are None
    assert h1.favorable_excursion_pct is None
    assert h1.adverse_excursion_pct is None


# ==============================================================================
# Signal Candle Exclusion & Boundary Tests
# ==============================================================================

def test_signal_candle_strictly_excluded_from_excursions() -> None:
    """Signal candle's extreme high/low must NEVER bleed into future horizon excursions."""
    # Signal candle at index 0 has an extreme spike to 150.0 and dip to 50.0
    # Subsequent candle at index 1 only moves between 99.0 and 101.0
    candles = [
        make_test_candle(0, open_price=100.0, high_price=150.0, low_price=50.0, close_price=100.0),
        make_test_candle(1, open_price=100.0, high_price=101.0, low_price=99.0, close_price=100.5),
    ]
    sig = make_test_signal(signal_type=SIGNAL_BUY, index=0)

    evaluation = evaluate_signal(sig, candles, horizons=[1])
    h1 = evaluation.horizons[1]
    # MFE must be 1.0% (from candle 1's high 101.0), NOT 50.0% (from candle 0's high 150.0)
    assert h1.favorable_excursion_pct == pytest.approx(1.0)
    # MAE must be -1.0% (from candle 1's low 99.0), NOT -50.0% (from candle 0's low 50.0)
    assert h1.adverse_excursion_pct == pytest.approx(-1.0)


def test_multiple_horizons_with_partial_completion() -> None:
    """When some horizons have enough future candles and others do not, incomplete horizons record None."""
    # 3 total candles: index 0 (signal), index 1, index 2 -> 2 future candles available
    candles = [
        make_test_candle(0, close_price=100.0),
        make_test_candle(1, close_price=102.0),
        make_test_candle(2, close_price=104.0),
    ]
    sig = make_test_signal(signal_type=SIGNAL_BUY, index=0)

    evaluation = evaluate_signal(sig, candles, horizons=[1, 2, 3, 5])
    # Horizon 1: Complete (needs 1, has 2)
    assert evaluation.horizons[1].is_complete is True
    assert evaluation.horizons[1].observed_candles_count == 1
    assert evaluation.horizons[1].price_return_pct == pytest.approx(2.0)

    # Horizon 2: Complete (needs 2, has 2)
    assert evaluation.horizons[2].is_complete is True
    assert evaluation.horizons[2].observed_candles_count == 2
    assert evaluation.horizons[2].price_return_pct == pytest.approx(4.0)

    # Horizon 3: Incomplete (needs 3, has only 2)
    assert evaluation.horizons[3].is_complete is False
    assert evaluation.horizons[3].observed_candles_count == 2
    assert evaluation.horizons[3].price_return_pct is None
    assert evaluation.horizons[3].favorable_excursion_pct is None
    assert evaluation.horizons[3].adverse_excursion_pct is None

    # Horizon 5: Incomplete (needs 5, has only 2)
    assert evaluation.horizons[5].is_complete is False
    assert evaluation.horizons[5].observed_candles_count == 2
    assert evaluation.horizons[5].price_return_pct is None


def test_insufficient_future_candles_at_end_of_series() -> None:
    """Signal at the very end of candle series has zero future candles and all horizons incomplete."""
    candles = [
        make_test_candle(0, close_price=100.0),
        make_test_candle(1, close_price=105.0),
    ]
    # Signal on the final candle (index 1)
    sig = make_test_signal(signal_type=SIGNAL_BUY, index=1)

    evaluation = evaluate_signal(sig, candles, horizons=[1, 3])
    assert evaluation.signal_bar_index == 1
    assert evaluation.total_subsequent_candles == 0
    assert evaluation.horizons[1].is_complete is False
    assert evaluation.horizons[1].observed_candles_count == 0
    assert evaluation.horizons[1].price_return_pct is None
    assert evaluation.horizons[3].is_complete is False
    assert evaluation.horizons[3].observed_candles_count == 0


# ==============================================================================
# Strict Lookahead Protection Regression Tests
# ==============================================================================

def test_no_lookahead_mutating_future_after_horizon_has_zero_effect() -> None:
    """Changing candles strictly AFTER horizon h does not alter horizon h's result."""
    # 4 future candles: index 1, 2, 3 (horizon 3), and index 4 (outside horizon 3)
    base_candles = [
        make_test_candle(0, open_price=100.0, high_price=105.0, low_price=95.0, close_price=100.0),
        make_test_candle(1, open_price=100.0, high_price=105.0, low_price=98.0, close_price=102.0),
        make_test_candle(2, open_price=102.0, high_price=106.0, low_price=99.0, close_price=104.0),
        make_test_candle(3, open_price=104.0, high_price=108.0, low_price=101.0, close_price=105.0),
    ]
    sig = make_test_signal(signal_type=SIGNAL_BUY, index=0)

    # Series A: Candle 4 has normal movement
    candles_a = base_candles + [
        make_test_candle(4, open_price=105.0, high_price=110.0, low_price=102.0, close_price=106.0)
    ]
    eval_a = evaluate_signal(sig, candles_a, horizons=[3])

    # Series B: Candle 4 has an extreme massive crash/spike
    candles_b = base_candles + [
        make_test_candle(4, open_price=105.0, high_price=500.0, low_price=10.0, close_price=20.0)
    ]
    eval_b = evaluate_signal(sig, candles_b, horizons=[3])

    # Horizon 3 results must be mathematically IDENTICAL between series A and B
    h3_a = eval_a.horizons[3]
    h3_b = eval_b.horizons[3]
    assert h3_a.is_complete is True
    assert h3_b.is_complete is True
    assert h3_a.price_return_pct == h3_b.price_return_pct
    assert h3_a.favorable_excursion_pct == h3_b.favorable_excursion_pct
    assert h3_a.adverse_excursion_pct == h3_b.adverse_excursion_pct
    assert h3_a.max_high_pct == h3_b.max_high_pct
    assert h3_a.max_low_pct == h3_b.max_low_pct


def test_no_future_candle_used_when_horizon_is_incomplete() -> None:
    """When a horizon is incomplete, subsequent candles are NOT partially consumed into return/excursion."""
    candles = [
        make_test_candle(0, close_price=100.0),
        make_test_candle(1, high_price=200.0, low_price=50.0, close_price=150.0),
    ]
    sig = make_test_signal(signal_type=SIGNAL_BUY, index=0)

    # Horizon 3 requires 3 future candles, but only 1 exists
    eval_res = evaluate_signal(sig, candles, horizons=[3])
    h3 = eval_res.horizons[3]
    assert h3.is_complete is False
    assert h3.observed_candles_count == 1
    # Must be strictly None, not partial or zero
    assert h3.price_return_pct is None
    assert h3.favorable_excursion_pct is None
    assert h3.adverse_excursion_pct is None
    assert h3.max_high_pct is None
    assert h3.max_low_pct is None


# ==============================================================================
# Validation & Error Handling Tests
# ==============================================================================

def test_validation_signal_not_in_candle_series() -> None:
    """Signal timestamp not present in candle series raises ValidationError."""
    candles = [make_test_candle(0), make_test_candle(1)]
    sig = make_test_signal(index=99)  # timestamp far in future
    with pytest.raises(ValidationError, match="Signal timestamp .* not found in candle series"):
        evaluate_signal(sig, candles)


def test_validation_symbol_or_timeframe_mismatch() -> None:
    """Symbol or timeframe mismatch between signal and matching candle raises ValidationError."""
    candles = [make_test_candle(0, symbol="BTCUSDT", timeframe="1h")]
    sig_wrong_sym = make_test_signal(index=0, symbol="ETHUSDT", timeframe="1h")
    with pytest.raises(ValidationError, match="Symbol mismatch"):
        evaluate_signal(sig_wrong_sym, candles)

    sig_wrong_tf = make_test_signal(index=0, symbol="BTCUSDT", timeframe="15m")
    with pytest.raises(ValidationError, match="Timeframe mismatch"):
        evaluate_signal(sig_wrong_tf, candles)


def test_validation_unclosed_signal_candle() -> None:
    """Signal candle that is not closed raises ValidationError."""
    candles = [make_test_candle(0, is_closed=False)]
    sig = make_test_signal(index=0)
    with pytest.raises(ValidationError, match="must be closed"):
        evaluate_signal(sig, candles)


def test_validation_empty_or_non_iterable_candles() -> None:
    """Empty or non-iterable candles raises ValidationError."""
    sig = make_test_signal(index=0)
    with pytest.raises(ValidationError, match="cannot be empty"):
        evaluate_signal(sig, [])
    with pytest.raises(ValidationError, match="must be an iterable"):
        evaluate_signal(sig, "invalid")  # type: ignore[arg-type]


def test_validation_candles_non_candle_element() -> None:
    """Non-Candle element in candle series raises ValidationError."""
    sig = make_test_signal(index=0)
    with pytest.raises(ValidationError, match="must be a Candle instance"):
        evaluate_signal(sig, ["not_a_candle"])  # type: ignore[list-item]


def test_validation_invalid_signal_type() -> None:
    """Non-TradingSignal argument raises ValidationError."""
    candles = [make_test_candle(0)]
    with pytest.raises(ValidationError, match="signal must be TradingSignal instance"):
        evaluate_signal("not_a_signal", candles)  # type: ignore[arg-type]


def test_validation_evaluate_signals_out_of_order() -> None:
    """evaluate_signals rejects non-chronological signal sequences without reordering."""
    candles = [make_test_candle(0), make_test_candle(1), make_test_candle(2)]
    sig0 = make_test_signal(index=0)
    sig1 = make_test_signal(index=1)
    # Passed out of chronological order: sig1 followed by sig0
    with pytest.raises(ValidationError, match="signals must be in non-decreasing chronological order"):
        evaluate_signals([sig1, sig0], candles)


# ==============================================================================
# Immutability & Dataclass Tests
# ==============================================================================

def test_evaluation_immutability() -> None:
    """HorizonEvaluation and SignalEvaluation are frozen dataclasses."""
    candles = [make_test_candle(0), make_test_candle(1)]
    sig = make_test_signal(index=0)
    evaluation = evaluate_signal(sig, candles, horizons=[1])

    with pytest.raises(FrozenInstanceError):
        evaluation.reference_price = 200.0  # type: ignore[misc]

    h1 = evaluation.horizons[1]
    with pytest.raises(FrozenInstanceError):
        h1.price_return_pct = 50.0  # type: ignore[misc]


def test_evaluation_to_dict() -> None:
    """to_dict returns a complete dictionary structure for serialization."""
    candles = [make_test_candle(0, close_price=100.0), make_test_candle(1, close_price=105.0)]
    sig = make_test_signal(index=0)
    evaluation = evaluate_signal(sig, candles, horizons=[1])

    d = evaluation.to_dict()
    assert isinstance(d, dict)
    assert d["symbol"] == "BTCUSDT"
    assert d["signal"] == "BUY"
    assert d["reference_price"] == 100.0
    assert 1 in d["horizons"]
    assert d["horizons"][1]["is_complete"] is True
    assert d["horizons"][1]["price_return_pct"] == pytest.approx(5.0)


# ==============================================================================
# Aggregation Tests
# ==============================================================================

def test_aggregate_signal_evaluations_counts_and_separation() -> None:
    """aggregate_signal_evaluations groups by signal type and horizon, separating incomplete outcomes."""
    # Create 5 candles
    candles = [
        make_test_candle(0, close_price=100.0),
        make_test_candle(1, close_price=102.0),
        make_test_candle(2, close_price=104.0),
        make_test_candle(3, close_price=101.0),
        make_test_candle(4, close_price=98.0),
    ]

    # Signal 1 at index 0 (BUY): 4 future candles available -> h=1 complete (+2%), h=3 complete (+1%)
    sig1 = make_test_signal(signal_type=SIGNAL_BUY, index=0)
    # Signal 2 at index 2 (BUY): 2 future candles available -> h=1 complete (-2.88%), h=3 incomplete (needs 3, has 2)
    sig2 = make_test_signal(signal_type=SIGNAL_BUY, index=2)
    # Signal 3 at index 3 (SELL): 1 future candle available -> h=1 complete (-2.97%), h=3 incomplete
    sig3 = make_test_signal(signal_type=SIGNAL_SELL, index=3)

    evals = evaluate_signals([sig1, sig2, sig3], candles, horizons=[1, 3])
    summary = aggregate_signal_evaluations(evals)

    assert summary.total_signals_evaluated == 3
    assert summary.horizons == (1, 3)

    # Check BUY at horizon 1: both sig1 and sig2 completed h=1
    buy_h1 = summary.get_summary(SIGNAL_BUY, 1)
    assert buy_h1 is not None
    assert buy_h1.total_evaluations == 2
    assert buy_h1.completed_evaluations == 2
    assert buy_h1.incomplete_evaluations == 0
    assert buy_h1.mean_price_return_pct is not None

    # Check BUY at horizon 3: sig1 completed, sig2 was incomplete
    buy_h3 = summary.get_summary(SIGNAL_BUY, 3)
    assert buy_h3 is not None
    assert buy_h3.total_evaluations == 2
    assert buy_h3.completed_evaluations == 1
    assert buy_h3.incomplete_evaluations == 1
    # Only completed evaluation (sig1) contributes to mean return
    assert buy_h3.mean_price_return_pct == pytest.approx(1.0)
    assert buy_h3.positive_return_ratio == 1.0
    assert buy_h3.negative_return_ratio == 0.0

    # Check SELL at horizon 1: sig3 completed h=1
    sell_h1 = summary.get_summary(SIGNAL_SELL, 1)
    assert sell_h1 is not None
    assert sell_h1.total_evaluations == 1
    assert sell_h1.completed_evaluations == 1
    assert sell_h1.incomplete_evaluations == 0

    # Check SELL at horizon 3: sig3 was incomplete
    sell_h3 = summary.get_summary(SIGNAL_SELL, 3)
    assert sell_h3 is not None
    assert sell_h3.total_evaluations == 1
    assert sell_h3.completed_evaluations == 0
    assert sell_h3.incomplete_evaluations == 1
    # Completed metrics must be None when completed_evaluations is 0 (not 0.0)
    assert sell_h3.mean_price_return_pct is None
    assert sell_h3.positive_return_ratio is None
    assert sell_h3.negative_return_ratio is None


def test_aggregate_signal_evaluations_empty() -> None:
    """Empty evaluations list returns clean neutral SignalQualitySummary."""
    summary = aggregate_signal_evaluations([])
    assert summary.total_signals_evaluated == 0
    assert summary.horizons == ()
    assert len(summary.summaries) == 0
