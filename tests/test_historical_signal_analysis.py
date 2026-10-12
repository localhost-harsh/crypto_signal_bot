"""Unit and Integration Tests for Milestone 11 Historical Signal Performance Analysis.

Tests HistoricalSignalPerformanceGroup, HistoricalSignalAnalysisResult,
analyze_historical_signal_performance, descriptive statistics (mean, median,
positive/negative outcome percentages), sample sufficiency validation,
cohort grouping, HOLD and SELL semantics, JSON serialization, and terminal formatting.
"""

from __future__ import annotations

import json
import math
from dataclasses import FrozenInstanceError
from types import MappingProxyType
from typing import Any

import pytest

from src import (
    DEFAULT_MIN_SAMPLE_SIZE,
    Candle,
    HistoricalSignalAnalysisResult,
    HistoricalSignalPerformanceGroup,
    HorizonEvaluation,
    SignalEvaluation,
    TradingSignal,
    ValidationError,
    analyze_historical_signal_performance,
    evaluate_signal,
    evaluate_signals,
    format_historical_signal_analysis,
    format_historical_signal_analysis_json,
)


# ==============================================================================
# Helper Factories
# ==============================================================================

def make_test_candle(
    symbol: str = "BTCUSDT",
    timeframe: str = "1h",
    open_time: int = 1_000,
    close_time: int = 1_999,
    open_price: float = 100.0,
    high_price: float = 105.0,
    low_price: float = 95.0,
    close_price: float = 100.0,
    volume: float = 10.0,
    is_closed: bool = True,
) -> Candle:
    """Helper factory for valid Candle instances."""
    return Candle(
        symbol=symbol,
        timeframe=timeframe,
        open_time=open_time,
        close_time=close_time,
        open_price=open_price,
        high_price=high_price,
        low_price=low_price,
        close_price=close_price,
        volume=volume,
        is_closed=is_closed,
    )


def make_test_signal(
    signal: str = "BUY",
    symbol: str = "BTCUSDT",
    timeframe: str = "1h",
    timestamp: int = 1_999,
    rationale: str = "Test signal",
) -> TradingSignal:
    """Helper factory for valid TradingSignal instances."""
    return TradingSignal(
        signal=signal,
        symbol=symbol,
        timeframe=timeframe,
        timestamp=timestamp,
        rationale=rationale,
        indicators=MappingProxyType({}),
    )


def make_test_evaluation(
    signal: TradingSignal | None = None,
    horizon_bars: int = 1,
    is_complete: bool = True,
    price_return_pct: float | None = 2.0,
    favorable_excursion_pct: float | None = 3.0,
    adverse_excursion_pct: float | None = -1.0,
) -> SignalEvaluation:
    """Helper factory for synthetic SignalEvaluation instances."""
    if signal is None:
        signal = make_test_signal()

    if is_complete:
        h_eval = HorizonEvaluation(
            horizon_bars=horizon_bars,
            is_complete=True,
            observed_candles_count=horizon_bars,
            price_return_pct=price_return_pct,
            favorable_excursion_pct=favorable_excursion_pct,
            adverse_excursion_pct=adverse_excursion_pct,
            max_high_pct=favorable_excursion_pct or 0.0,
            max_low_pct=adverse_excursion_pct or 0.0,
        )
    else:
        h_eval = HorizonEvaluation(
            horizon_bars=horizon_bars,
            is_complete=False,
            observed_candles_count=0,
            price_return_pct=None,
            favorable_excursion_pct=None,
            adverse_excursion_pct=None,
            max_high_pct=None,
            max_low_pct=None,
        )

    return SignalEvaluation(
        signal=signal,
        signal_bar_index=0,
        reference_price=100.0,
        reference_time_ms=signal.timestamp,
        total_subsequent_candles=horizon_bars if is_complete else 0,
        horizons=MappingProxyType({horizon_bars: h_eval}),
    )


# ==============================================================================
# 1. Descriptive Statistics & Hand-Calculated Mathematical Integrity
# ==============================================================================

def test_descriptive_statistics_odd_sample_hand_calculated() -> None:
    """Verify exact hand-calculated mean, median, positive %, and negative % for odd sample count."""
    # 5 evaluations with returns: [2.0, -1.0, 4.0, 0.0, 5.0]
    # Hand calculations:
    # Sorted returns: [-1.0, 0.0, 2.0, 4.0, 5.0]
    # Mean: (2.0 - 1.0 + 4.0 + 0.0 + 5.0) / 5 = 10.0 / 5 = 2.0%
    # Median: 2.0%
    # Positive (> 0): 3 / 5 = 60.0%
    # Negative (< 0): 1 / 5 = 20.0%
    # Zero (== 0): 1 / 5 = 20.0%
    returns = [2.0, -1.0, 4.0, 0.0, 5.0]
    evals = [
        make_test_evaluation(
            signal=make_test_signal(timestamp=1_000 + i * 1_000),
            horizon_bars=1,
            is_complete=True,
            price_return_pct=ret,
            favorable_excursion_pct=max(0.0, ret),
            adverse_excursion_pct=min(0.0, ret),
        )
        for i, ret in enumerate(returns)
    ]

    result = analyze_historical_signal_performance(evals, min_sample_size=5)
    assert result.total_evaluations_analyzed == 5
    assert len(result.groups) == 1

    group = result.groups[0]
    assert group.symbol == "BTCUSDT"
    assert group.timeframe == "1h"
    assert group.signal_type == "BUY"
    assert group.horizon_bars == 1
    assert group.total_evaluations == 5
    assert group.completed_evaluations == 5
    assert group.incomplete_evaluations == 0
    assert group.mean_return_pct == pytest.approx(2.0, abs=1e-6)
    assert group.median_return_pct == pytest.approx(2.0, abs=1e-6)
    assert group.positive_return_pct == pytest.approx(60.0, abs=1e-6)
    assert group.negative_return_pct == pytest.approx(20.0, abs=1e-6)
    assert group.is_sufficient_sample is True


def test_descriptive_statistics_even_sample_hand_calculated() -> None:
    """Verify exact hand-calculated median for even sample count."""
    # 4 evaluations with returns: [1.0, 3.0, 5.0, 7.0]
    # Mean: 16.0 / 4 = 4.0%
    # Median: (3.0 + 5.0) / 2 = 4.0%
    returns = [1.0, 3.0, 5.0, 7.0]
    evals = [
        make_test_evaluation(
            signal=make_test_signal(timestamp=1_000 + i * 1_000),
            horizon_bars=2,
            is_complete=True,
            price_return_pct=ret,
        )
        for i, ret in enumerate(returns)
    ]

    result = analyze_historical_signal_performance(evals, min_sample_size=3)
    group = result.groups[0]
    assert group.mean_return_pct == pytest.approx(4.0, abs=1e-6)
    assert group.median_return_pct == pytest.approx(4.0, abs=1e-6)
    assert group.positive_return_pct == pytest.approx(100.0, abs=1e-6)
    assert group.negative_return_pct == pytest.approx(0.0, abs=1e-6)
    assert group.is_sufficient_sample is True


# ==============================================================================
# 2. Strict Grouping & Cohort Separation
# ==============================================================================

def test_strict_cohort_separation_by_symbol_timeframe_signal_horizon() -> None:
    """Cohorts must never mix different symbols, timeframes, signals, or horizons."""
    # 1 BTCUSDT 1h BUY (horizon 1, 3)
    # 1 BTCUSDT 1h SELL (horizon 1, 3)
    # 1 ETHUSDT 15m BUY (horizon 1)
    sig_btc_buy = make_test_signal(symbol="BTCUSDT", timeframe="1h", signal="BUY", timestamp=1_000)
    sig_btc_sell = make_test_signal(symbol="BTCUSDT", timeframe="1h", signal="SELL", timestamp=2_000)
    sig_eth_buy = make_test_signal(symbol="ETHUSDT", timeframe="15m", signal="BUY", timestamp=3_000)

    # Multi-horizon evaluations
    h1 = HorizonEvaluation(1, True, 1, 2.0, 3.0, -1.0, 3.0, -1.0)
    h3 = HorizonEvaluation(3, True, 3, 4.0, 5.0, -2.0, 5.0, -2.0)
    ev_btc_buy = SignalEvaluation(
        sig_btc_buy, 0, 100.0, 1_000, 3, MappingProxyType({1: h1, 3: h3})
    )
    ev_btc_sell = SignalEvaluation(
        sig_btc_sell, 0, 100.0, 2_000, 3, MappingProxyType({1: h1, 3: h3})
    )
    ev_eth_buy = SignalEvaluation(
        sig_eth_buy, 0, 2_000.0, 3_000, 1, MappingProxyType({1: h1})
    )

    result = analyze_historical_signal_performance(
        [ev_btc_buy, ev_btc_sell, ev_eth_buy], min_sample_size=1
    )

    # Expected distinct cohorts:
    # 1. (BTCUSDT, 1h, BUY, 1)
    # 2. (BTCUSDT, 1h, BUY, 3)
    # 3. (BTCUSDT, 1h, SELL, 1)
    # 4. (BTCUSDT, 1h, SELL, 3)
    # 5. (ETHUSDT, 15m, BUY, 1)
    assert len(result.groups) == 5

    # Check deterministic ordering
    expected_order = [
        ("BTCUSDT", "1h", "BUY", 1),
        ("BTCUSDT", "1h", "BUY", 3),
        ("BTCUSDT", "1h", "SELL", 1),
        ("BTCUSDT", "1h", "SELL", 3),
        ("ETHUSDT", "15m", "BUY", 1),
    ]
    actual_order = [
        (g.symbol, g.timeframe, g.signal_type, g.horizon_bars) for g in result.groups
    ]
    assert actual_order == expected_order

    # Retrieve specific cohort via get_group
    group = result.get_group("BTCUSDT", "1h", "SELL", 3)
    assert group is not None
    assert group.signal_type == "SELL"
    assert group.horizon_bars == 3


# ==============================================================================
# 3. Sample Size Sufficiency & Warnings
# ==============================================================================

def test_sample_size_below_threshold_flags_insufficient() -> None:
    """When completed evaluations < min_sample_size, group is flagged insufficient."""
    evals = [
        make_test_evaluation(
            signal=make_test_signal(timestamp=1_000 + i * 1_000),
            price_return_pct=1.0,
        )
        for i in range(3)
    ]

    result = analyze_historical_signal_performance(evals, min_sample_size=5)
    group = result.groups[0]
    assert group.completed_evaluations == 3
    assert group.min_sample_size == 5
    assert group.is_sufficient_sample is False
    # Descriptive statistics remain calculable
    assert group.mean_return_pct == 1.0


def test_sample_size_exact_boundary() -> None:
    """When completed evaluations == min_sample_size, group is flagged sufficient."""
    evals = [
        make_test_evaluation(
            signal=make_test_signal(timestamp=1_000 + i * 1_000),
            price_return_pct=2.0,
        )
        for i in range(5)
    ]

    result = analyze_historical_signal_performance(evals, min_sample_size=5)
    group = result.groups[0]
    assert group.completed_evaluations == 5
    assert group.is_sufficient_sample is True


# ==============================================================================
# 4. Completed vs Incomplete Outcome Separation
# ==============================================================================

def test_incomplete_evaluations_strictly_isolated() -> None:
    """Incomplete evaluations are never counted as zero-return outcomes."""
    # 2 completed evaluations with +10.0% and +20.0%
    # 2 incomplete evaluations with None
    ev1 = make_test_evaluation(signal=make_test_signal(timestamp=1_000), is_complete=True, price_return_pct=10.0)
    ev2 = make_test_evaluation(signal=make_test_signal(timestamp=2_000), is_complete=True, price_return_pct=20.0)
    ev3 = make_test_evaluation(signal=make_test_signal(timestamp=3_000), is_complete=False)
    ev4 = make_test_evaluation(signal=make_test_signal(timestamp=4_000), is_complete=False)

    result = analyze_historical_signal_performance([ev1, ev2, ev3, ev4], min_sample_size=2)
    group = result.groups[0]

    assert group.total_evaluations == 4
    assert group.completed_evaluations == 2
    assert group.incomplete_evaluations == 2
    # Mean must be strictly (10 + 20) / 2 = 15.0%, NOT (10 + 20 + 0 + 0) / 4 = 7.5%
    assert group.mean_return_pct == pytest.approx(15.0, abs=1e-6)
    assert group.positive_return_pct == pytest.approx(100.0, abs=1e-6)


def test_all_incomplete_cohort_reports_none() -> None:
    """Cohort with zero completed evaluations reports None for all statistics without crashing."""
    ev1 = make_test_evaluation(signal=make_test_signal(timestamp=1_000), is_complete=False)
    ev2 = make_test_evaluation(signal=make_test_signal(timestamp=2_000), is_complete=False)

    result = analyze_historical_signal_performance([ev1, ev2], min_sample_size=2)
    group = result.groups[0]

    assert group.total_evaluations == 2
    assert group.completed_evaluations == 0
    assert group.incomplete_evaluations == 2
    assert group.mean_return_pct is None
    assert group.median_return_pct is None
    assert group.positive_return_pct is None
    assert group.negative_return_pct is None
    assert group.mean_favorable_excursion_pct is None
    assert group.mean_adverse_excursion_pct is None
    assert group.is_sufficient_sample is False


# ==============================================================================
# 5. HOLD and SELL Semantics
# ==============================================================================

def test_hold_signal_semantics_preserves_none_excursions() -> None:
    """HOLD signal evaluations preserve price return while keeping excursions None."""
    sig = make_test_signal(signal="HOLD")
    h_eval = HorizonEvaluation(
        horizon_bars=1,
        is_complete=True,
        observed_candles_count=1,
        price_return_pct=1.5,
        favorable_excursion_pct=None,
        adverse_excursion_pct=None,
        max_high_pct=2.0,
        max_low_pct=-1.0,
    )
    ev = SignalEvaluation(sig, 0, 100.0, sig.timestamp, 1, MappingProxyType({1: h_eval}))

    result = analyze_historical_signal_performance([ev], min_sample_size=1)
    group = result.groups[0]

    assert group.signal_type == "HOLD"
    assert group.mean_return_pct == 1.5
    assert group.mean_favorable_excursion_pct is None
    assert group.mean_adverse_excursion_pct is None


def test_sell_signal_semantics_interpreted_as_exit() -> None:
    """SELL signal evaluations record drawdown avoided (MFE) and missed upside (MAE)."""
    sig = make_test_signal(signal="SELL")
    # For SELL: favorable is drawdown avoided (+2.5%), adverse is missed upside (-1.0%)
    h_eval = HorizonEvaluation(
        horizon_bars=1,
        is_complete=True,
        observed_candles_count=1,
        price_return_pct=-2.5,
        favorable_excursion_pct=2.5,
        adverse_excursion_pct=-1.0,
        max_high_pct=1.0,
        max_low_pct=-2.5,
    )
    ev = SignalEvaluation(sig, 0, 100.0, sig.timestamp, 1, MappingProxyType({1: h_eval}))

    result = analyze_historical_signal_performance([ev], min_sample_size=1)
    group = result.groups[0]

    assert group.signal_type == "SELL"
    assert group.mean_favorable_excursion_pct == 2.5
    assert group.mean_adverse_excursion_pct == -1.0


# ==============================================================================
# 6. JSON Serialization Tests
# ==============================================================================

def test_json_serialization_validity_and_roundtrip() -> None:
    """format_historical_signal_analysis_json outputs valid JSON matching to_dict."""
    ev = make_test_evaluation(price_return_pct=3.0)
    result = analyze_historical_signal_performance([ev], min_sample_size=1)

    json_str = format_historical_signal_analysis_json(result, indent=2)
    assert isinstance(json_str, str)

    parsed = json.loads(json_str)
    assert parsed["total_evaluations_analyzed"] == 1
    assert parsed["min_sample_size"] == 1
    assert parsed["total_groups"] == 1
    assert len(parsed["groups"]) == 1
    assert parsed["groups"][0]["symbol"] == "BTCUSDT"
    assert parsed["groups"][0]["mean_return_pct"] == 3.0

    # to_json convenience method produces identical output
    assert result.to_json(indent=2) == json_str


def test_json_serialization_unavailable_values_as_null() -> None:
    """Unavailable metrics serialize to JSON null."""
    ev = make_test_evaluation(is_complete=False)
    result = analyze_historical_signal_performance([ev], min_sample_size=1)

    json_str = format_historical_signal_analysis_json(result)
    parsed = json.loads(json_str)

    g_dict = parsed["groups"][0]
    assert g_dict["mean_return_pct"] is None
    assert g_dict["median_return_pct"] is None
    assert g_dict["positive_return_pct"] is None
    assert g_dict["mean_favorable_excursion_pct"] is None


def test_json_serialization_rejects_invalid_type() -> None:
    """format_historical_signal_analysis_json rejects non-result input."""
    with pytest.raises(ValidationError, match="result must be HistoricalSignalAnalysisResult"):
        format_historical_signal_analysis_json("not_a_result")  # type: ignore


# ==============================================================================
# 7. Terminal Formatting Tests
# ==============================================================================

def test_terminal_formatting_structure() -> None:
    """format_historical_signal_analysis produces readable text blocks."""
    ev_buy = make_test_evaluation(price_return_pct=2.5)
    result = analyze_historical_signal_performance([ev_buy], min_sample_size=1)

    output = format_historical_signal_analysis(result)
    assert "HISTORICAL SIGNAL PERFORMANCE ANALYSIS" in output
    assert "Total Evaluations:  1" in output
    assert "[BTCUSDT | 1h | BUY | Horizon 1b]" in output
    assert "Sample Status:      Sufficient Data (1 >= 1)" in output
    assert "Mean Return:        +2.50%" in output
    assert "MFE (peak upside)" in output
    assert "=" * 64 in output


def test_terminal_formatting_insufficient_sample_warning() -> None:
    """Terminal formatting clearly marks cohorts with insufficient data."""
    ev = make_test_evaluation(price_return_pct=1.0)
    result = analyze_historical_signal_performance([ev], min_sample_size=5)

    output = format_historical_signal_analysis(result)
    assert "INSUFFICIENT DATA (1 < 5)" in output


def test_terminal_formatting_sell_and_hold_labels() -> None:
    """Terminal formatting renders appropriate directional excursion labels."""
    ev_sell = make_test_evaluation(
        signal=make_test_signal(signal="SELL", timestamp=1_000),
        favorable_excursion_pct=1.5,
        adverse_excursion_pct=-0.5,
    )
    result = analyze_historical_signal_performance([ev_sell], min_sample_size=1)
    output = format_historical_signal_analysis(result)

    assert "MFE (drawdown avoided)" in output
    assert "MAE (missed upside)" in output


def test_terminal_formatting_rejects_invalid_type() -> None:
    """format_historical_signal_analysis rejects non-result input."""
    with pytest.raises(ValidationError, match="result must be HistoricalSignalAnalysisResult"):
        format_historical_signal_analysis("not_a_result")  # type: ignore


# ==============================================================================
# 8. Input Validation & Immutability
# ==============================================================================

def test_analyze_rejects_empty_evaluations() -> None:
    """Empty evaluations sequence raises ValidationError."""
    with pytest.raises(ValidationError, match="evaluations sequence cannot be empty"):
        analyze_historical_signal_performance([])


def test_analyze_rejects_invalid_evaluations_type() -> None:
    """Non-iterable or invalid items in evaluations raise ValidationError."""
    with pytest.raises(ValidationError, match="evaluations must be an iterable sequence"):
        analyze_historical_signal_performance("invalid")  # type: ignore

    with pytest.raises(ValidationError, match="evaluations element at index 0 must be SignalEvaluation"):
        analyze_historical_signal_performance(["invalid"])  # type: ignore


def test_analyze_rejects_invalid_min_sample_size() -> None:
    """Invalid min_sample_size values raise ValidationError."""
    ev = make_test_evaluation()
    with pytest.raises(ValidationError, match="min_sample_size must be positive int"):
        analyze_historical_signal_performance([ev], min_sample_size=0)

    with pytest.raises(ValidationError, match="min_sample_size must be positive int"):
        analyze_historical_signal_performance([ev], min_sample_size=-2)

    with pytest.raises(ValidationError, match="min_sample_size must be positive int"):
        analyze_historical_signal_performance([ev], min_sample_size=True)  # type: ignore


def test_immutability_of_analysis_result() -> None:
    """Analysis result and groups cannot be mutated."""
    ev = make_test_evaluation()
    result = analyze_historical_signal_performance([ev])

    with pytest.raises(FrozenInstanceError):
        result.total_evaluations_analyzed = 99  # type: ignore

    group = result.groups[0]
    with pytest.raises(FrozenInstanceError):
        group.mean_return_pct = 99.0  # type: ignore


def test_group_post_init_validation() -> None:
    """HistoricalSignalPerformanceGroup post-init rejects invalid invariants."""
    valid_args: dict[str, Any] = {
        "symbol": "BTCUSDT",
        "timeframe": "1h",
        "signal_type": "BUY",
        "horizon_bars": 1,
        "total_evaluations": 2,
        "completed_evaluations": 2,
        "incomplete_evaluations": 0,
        "mean_return_pct": 2.0,
        "median_return_pct": 2.0,
        "positive_return_pct": 100.0,
        "negative_return_pct": 0.0,
        "mean_favorable_excursion_pct": 3.0,
        "mean_adverse_excursion_pct": -1.0,
        "min_sample_size": 2,
        "is_sufficient_sample": True,
    }

    # Sum of completed + incomplete mismatch
    with pytest.raises(ValidationError, match="total_evaluations .* must equal completed"):
        HistoricalSignalPerformanceGroup(**dict(valid_args, total_evaluations=5))

    # Invalid signal_type
    with pytest.raises(ValidationError, match="signal_type must be one of"):
        HistoricalSignalPerformanceGroup(**dict(valid_args, signal_type="INVALID"))

    # Non-finite float
    with pytest.raises(ValidationError, match="mean_return_pct must be finite float"):
        HistoricalSignalPerformanceGroup(**dict(valid_args, mean_return_pct=float("nan")))

    # Zero completed evaluations with non-None stats
    with pytest.raises(ValidationError, match="Zero completed evaluations requires .* to be None"):
        HistoricalSignalPerformanceGroup(
            **dict(
                valid_args,
                completed_evaluations=0,
                incomplete_evaluations=2,
                is_sufficient_sample=False,
            )
        )


# ==============================================================================
# 9. Top-Level Package Export Verification
# ==============================================================================

def test_package_exports() -> None:
    """Verify historical signal analysis symbols are exported from src package."""
    import src

    assert hasattr(src, "DEFAULT_MIN_SAMPLE_SIZE")
    assert hasattr(src, "HistoricalSignalPerformanceGroup")
    assert hasattr(src, "HistoricalSignalAnalysisResult")
    assert hasattr(src, "analyze_historical_signal_performance")
    assert hasattr(src, "format_historical_signal_analysis")
    assert hasattr(src, "format_historical_signal_analysis_json")

    assert "DEFAULT_MIN_SAMPLE_SIZE" in src.__all__
    assert "HistoricalSignalPerformanceGroup" in src.__all__
    assert "HistoricalSignalAnalysisResult" in src.__all__
    assert "analyze_historical_signal_performance" in src.__all__
    assert "format_historical_signal_analysis" in src.__all__
    assert "format_historical_signal_analysis_json" in src.__all__


# ==============================================================================
# 10. Additional Edge Cases, Duplicates, and Formatting Tests
# ==============================================================================

def test_duplicate_evaluation_records_preserved_and_processed() -> None:
    """Repeated or duplicate evaluations are processed without silent deletion."""
    ev1 = make_test_evaluation(signal=make_test_signal(timestamp=1_000), price_return_pct=2.0)
    # Repeated evaluation with identical properties
    ev2 = make_test_evaluation(signal=make_test_signal(timestamp=1_000), price_return_pct=2.0)

    result = analyze_historical_signal_performance([ev1, ev2], min_sample_size=2)
    assert result.total_evaluations_analyzed == 2
    group = result.groups[0]
    assert group.total_evaluations == 2
    assert group.completed_evaluations == 2
    assert group.mean_return_pct == 2.0
    assert group.median_return_pct == 2.0


def test_single_sample_median_equals_mean() -> None:
    """Single completed sample yields identical mean and median."""
    ev = make_test_evaluation(price_return_pct=5.5)
    result = analyze_historical_signal_performance([ev], min_sample_size=1)
    group = result.groups[0]
    assert group.mean_return_pct == 5.5
    assert group.median_return_pct == 5.5


def test_get_group_not_found_returns_none() -> None:
    """get_group returns None when no matching cohort exists."""
    ev = make_test_evaluation()
    result = analyze_historical_signal_performance([ev])
    assert result.get_group("UNKNOWN", "1h", "BUY", 1) is None
    assert result.get_group("BTCUSDT", "15m", "BUY", 1) is None


def test_terminal_formatting_empty_groups() -> None:
    """format_historical_signal_analysis handles container with zero groups."""
    result = HistoricalSignalAnalysisResult(
        total_evaluations_analyzed=0,
        min_sample_size=5,
        groups=(),
    )
    output = format_historical_signal_analysis(result)
    assert "(No analysis groups recorded)" in output
    assert "Cohorts Analyzed:   0" in output


def test_format_json_custom_indent() -> None:
    """format_historical_signal_analysis_json respects custom indentation."""
    ev = make_test_evaluation(price_return_pct=2.0)
    result = analyze_historical_signal_performance([ev], min_sample_size=1)

    j0 = format_historical_signal_analysis_json(result, indent=0)
    assert "\n" in j0
    parsed0 = json.loads(j0)
    assert parsed0["total_evaluations_analyzed"] == 1

    j4 = format_historical_signal_analysis_json(result, indent=4)
    assert "    " in j4
    parsed4 = json.loads(j4)
    assert parsed4["total_evaluations_analyzed"] == 1


def test_group_additional_invariants_validation() -> None:
    """Additional invariant tests for bounds, types, and negative values."""
    valid_args: dict[str, Any] = {
        "symbol": "BTCUSDT",
        "timeframe": "1h",
        "signal_type": "BUY",
        "horizon_bars": 1,
        "total_evaluations": 1,
        "completed_evaluations": 1,
        "incomplete_evaluations": 0,
        "mean_return_pct": 2.0,
        "median_return_pct": 2.0,
        "positive_return_pct": 100.0,
        "negative_return_pct": 0.0,
        "mean_favorable_excursion_pct": 3.0,
        "mean_adverse_excursion_pct": -1.0,
        "min_sample_size": 1,
        "is_sufficient_sample": True,
    }

    # Empty symbol rejected
    with pytest.raises(ValidationError, match="symbol must be non-empty str"):
        HistoricalSignalPerformanceGroup(**dict(valid_args, symbol=""))

    # Empty timeframe rejected
    with pytest.raises(ValidationError, match="timeframe must be non-empty str"):
        HistoricalSignalPerformanceGroup(**dict(valid_args, timeframe=""))

    # Horizon bars < 1 rejected
    with pytest.raises(ValidationError, match="horizon_bars must be positive int"):
        HistoricalSignalPerformanceGroup(**dict(valid_args, horizon_bars=0))

    # Negative completed evaluations rejected
    with pytest.raises(ValidationError, match="completed_evaluations must be non-negative int"):
        HistoricalSignalPerformanceGroup(**dict(valid_args, completed_evaluations=-1))

    # Positive return pct > 100.0 rejected
    with pytest.raises(ValidationError, match="positive_return_pct must be in"):
        HistoricalSignalPerformanceGroup(**dict(valid_args, positive_return_pct=105.0))

    # Negative return pct < 0.0 rejected
    with pytest.raises(ValidationError, match="negative_return_pct must be in"):
        HistoricalSignalPerformanceGroup(**dict(valid_args, negative_return_pct=-5.0))

    # is_sufficient_sample mismatched rejected
    with pytest.raises(ValidationError, match="is_sufficient_sample must be bool matching"):
        HistoricalSignalPerformanceGroup(**dict(valid_args, is_sufficient_sample=False))
