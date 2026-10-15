"""Tests for Milestone 4.16 Reporting Hardening and Forward-Collection Readiness.

Verifies:
1. Inclusion of simulation settings and execution assumptions in exports.
2. Accurate small-sample warnings (N < 30 INCONCLUSIVE, N < 10 INSUFFICIENT SAMPLE).
3. Underlying numerical metrics are never altered or hidden by warnings.
4. Detection and reporting of settings discrepancies across historical records.
5. Terminal, Markdown, and JSON serialization integrity.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from src.candlestick import Candle
from src.forward_tracking import (
    BACKEND_JSON,
    BACKEND_SQLITE,
    ForwardTrackedRecord,
    ForwardTrackingManager,
    ForwardTrackingSummary,
    create_forward_tracking_manager,
)
from src.multi_factor import MultiFactorAnalysisResult
from src.trade_plan import TradePlan


def _make_dummy_mf_result(is_approved: bool = True, score: float = 85.0) -> MultiFactorAnalysisResult:
    """Helper creating a valid MultiFactorAnalysisResult mock."""
    from src.market_context import MarketContextEvidence
    from src.multi_timeframe import TechnicalEvidence
    from src.news_sentiment import NewsEvidence
    from src.volume_analysis import VolumeEvidence

    t_ev = TechnicalEvidence(
        symbol="BTCUSDT",
        primary_timeframe="1h",
        timeframe_analyses={},
        alignment_score=1.0,
        is_aligned=True,
        supporting_timeframes=("4h", "1h"),
        conflicting_timeframes=(),
        unavailable_timeframes=(),
        breakout_detected=False,
        status="ALIGNED",
        summary="Technical evidence aligned",
    )
    v_ev = VolumeEvidence(
        symbol="BTCUSDT",
        timeframe="1h",
        current_volume=150.0,
        baseline_volume=100.0,
        relative_volume=1.5,
        is_volume_expansion=True,
        is_breakout_supported=True,
        is_volume_deficient=False,
        is_climax_volume=False,
        volume_trend="INCREASING",
        liquidity_24h_quote=1_000_000.0,
        status="CONFIRMED",
        summary="Volume expansion confirmed",
    )
    c_ev = MarketContextEvidence(
        candidate_symbol="BTCUSDT",
        btc_symbol="BTCUSDT",
        btc_regime="SELF_BENCHMARK",
        btc_rsi=None,
        btc_macd_hist=None,
        btc_close=None,
        supports_signal=True,
        is_conflicting=False,
        is_self_reference=True,
        relative_strength_vs_btc=0.0,
        status="SELF_REFERENCE",
        summary="Self reference",
    )
    n_ev = NewsEvidence(
        symbol="BTCUSDT",
        articles=(),
        overall_sentiment="NEUTRAL",
        supports_signal=True,
        conflicts_with_signal=False,
        provider_status="DISABLED",
        most_recent_pub_time=None,
        summary="News neutral",
    )

    return MultiFactorAnalysisResult(
        symbol="BTCUSDT",
        timeframe="1h",
        baseline_signal="BUY",
        final_decision="BUY" if is_approved else "NO_TRADE",
        is_approved=is_approved,
        evidence_score=score,
        approval_reason="Approved confluence" if is_approved else "",
        rejection_reasons=() if is_approved else ("Deficient confluence",),
        conflicting_factors=() if is_approved else ("multi_timeframe",),
        technical_evidence=t_ev,
        volume_evidence=v_ev,
        market_context_evidence=c_ev,
        news_evidence=n_ev,
        timestamp_ms=1_700_000_000_000,
        provenance={"engine": "test"},
    )


def _make_dummy_plan(entry: float = 50000.0, sl: float = 49000.0, tp1: float = 51000.0) -> TradePlan:
    """Helper creating a minimal valid TradePlan."""
    return TradePlan(
        symbol="BTCUSDT",
        timeframe="1h",
        direction="BUY",
        entry_reference=entry,
        stop_loss=sl,
        take_profit_1=tp1,
        take_profit_2=tp1 + 1000.0,
        take_profit_3=tp1 + 2000.0,
        risk_distance=entry - sl,
        reward_risk_ratio_1=1.0,
        reward_risk_ratio_2=2.0,
        reward_risk_ratio_3=3.0,
        candle_close_time=1_700_000_000_000,
        atr=666.67,
        stop_loss_multiplier=1.5,
        tp1_multiplier=1.0,
        tp2_multiplier=2.0,
        tp3_multiplier=3.0,
    )


class TestReportingHardeningMetadata:
    """Test reproducibility metadata and simulation settings in exports."""

    def test_summary_includes_simulation_settings(self, tmp_path: Path) -> None:
        """Verify summary includes effective simulation settings."""
        db_file = tmp_path / "metadata_test.db"
        mgr = create_forward_tracking_manager(
            backend=BACKEND_SQLITE,
            db_path_or_url=db_file,
            fee_rate=0.001,
            slippage_rate=0.0005,
            trade_notional_usd=1000.0,
            initial_capital=10000.0,
            max_expiry_bars=48,
        )
        try:
            summary = mgr.get_summary()
            assert isinstance(summary, ForwardTrackingSummary)
            sim = summary.simulation_settings
            assert sim["fee_rate"] == 0.001
            assert sim["slippage_rate"] == 0.0005
            assert sim["trade_notional_usd"] == 1000.0
            assert sim["initial_capital"] == 10000.0
            assert sim["max_expiry_bars"] == 48
            assert sim["fill_model"] == "NEXT_BAR_OPEN"
            assert "database_settings" in sim
            assert sim["database_settings"]["max_expiry_bars"] == 48
        finally:
            mgr.close()

    def test_json_export_serialization_contains_metadata(self, tmp_path: Path) -> None:
        """Verify that format_report(as_json=True) and to_dict() serialize metadata correctly."""
        db_file = tmp_path / "json_export_test.db"
        mgr = create_forward_tracking_manager(
            backend=BACKEND_SQLITE,
            db_path_or_url=db_file,
        )
        try:
            rep_json = mgr.format_report(as_json=True)
            data = json.loads(rep_json)
            assert "simulation_settings" in data
            assert "record_assumptions_summary" in data
            assert "small_sample_warnings" in data
            assert data["simulation_settings"]["fill_model"] == "NEXT_BAR_OPEN"
            assert data["small_sample_warnings"]["threshold_inconclusive"] == 30
            assert data["small_sample_warnings"]["threshold_cohort_insufficient"] == 10
        finally:
            mgr.close()


class TestSmallSampleWarnings:
    """Test automatic small-sample warnings and cohort sample classifications."""

    def test_zero_completed_trades_classified_as_inconclusive(self, tmp_path: Path) -> None:
        """Verify 0 completed trades triggers INCONCLUSIVE and INSUFFICIENT SAMPLE."""
        db_file = tmp_path / "zero_sample.db"
        mgr = create_forward_tracking_manager(
            backend=BACKEND_SQLITE,
            db_path_or_url=db_file,
        )
        try:
            summary = mgr.get_summary()
            warn = summary.small_sample_warnings
            assert warn["is_inconclusive"] is True
            assert warn["filtered_status"] == "INCONCLUSIVE"
            assert warn["baseline_status"] == "INCONCLUSIVE"
            assert summary.filtered_portfolio["sample_status"] == "INSUFFICIENT SAMPLE"
            assert summary.baseline_portfolio["sample_status"] == "INSUFFICIENT SAMPLE"

            # Check terminal formatting contains warning
            term = mgr.format_report(as_json=False)
            assert "[!] SAMPLE SIZE WARNING: INCONCLUSIVE" in term
            assert "Sample Status" in term

            # Check Markdown formatting contains alert
            md = mgr.format_report(as_markdown=True)
            assert "[!WARNING]" in md
            assert "INCONCLUSIVE ($N < 30$ Completed Trades)" in md
        finally:
            mgr.close()

    def test_underlying_metrics_not_altered_by_warning(self, tmp_path: Path) -> None:
        """Verify that underlying metrics (P&L, win rate, fees) remain exact numbers."""
        db_file = tmp_path / "metrics_preservation.db"
        mgr = create_forward_tracking_manager(
            backend=BACKEND_SQLITE,
            db_path_or_url=db_file,
        )
        try:
            plan = _make_dummy_plan(entry=50000.0, sl=49000.0, tp1=51000.0)
            mf = _make_dummy_mf_result(is_approved=True)

            mgr.record_decision(
                symbol="BTCUSDT",
                timeframe="1h",
                candle_close_time=1_700_000_000_000,
                baseline_signal="BUY",
                multi_factor_result=mf,
                trade_plan=plan,
            )

            # Bar 1: Fills at open
            # Bar 2: Hits TP1
            c1 = Candle(
                symbol="BTCUSDT", timeframe="1h", open_time=1_700_000_000_000,
                open_price=50000.0, high_price=50200.0, low_price=49900.0, close_price=50100.0,
                volume=100.0, close_time=1_700_003_599_999, is_closed=True,
            )
            c2 = Candle(
                symbol="BTCUSDT", timeframe="1h", open_time=1_700_003_600_000,
                open_price=50100.0, high_price=51500.0, low_price=50000.0, close_price=51200.0,
                volume=120.0, close_time=1_700_007_199_999, is_closed=True,
            )
            mgr.update_outcomes([c1, c2])

            summary = mgr.get_summary()
            fp = summary.filtered_portfolio
            assert fp["completed_trades"] == 1
            assert fp["win_rate_pct"] == 100.0
            assert fp["net_pnl"] > 0.0
            assert fp["sample_status"] == "INSUFFICIENT SAMPLE"
            assert fp["is_inconclusive"] is True
            assert fp["is_insufficient"] is True

            # Terminal report must include exact numerical P&L AND the sample status
            term = mgr.format_report(as_json=False)
            assert "100.0%" in term
            assert "INSUFFICIENT SAMPLE" in term
            assert "Net Simulated P&L" in term
        finally:
            mgr.close()


class TestSettingsDiscrepancyDetection:
    """Test detection and transparent reporting of mixed historical settings."""

    def test_settings_mismatch_detected_when_records_differ(self, tmp_path: Path) -> None:
        """Verify has_settings_mismatch flag when records have distinct max_expiry_bars."""
        db_file = tmp_path / "mismatch_test.db"
        mgr = create_forward_tracking_manager(
            backend=BACKEND_SQLITE,
            db_path_or_url=db_file,
            max_expiry_bars=48,
        )
        try:
            plan = _make_dummy_plan()
            mf = _make_dummy_mf_result()

            # Record 1 with assumption max_expiry_bars = 50
            rec1 = mgr.record_decision(
                symbol="BTCUSDT",
                timeframe="1h",
                candle_close_time=1_700_000_000_000,
                baseline_signal="BUY",
                multi_factor_result=mf,
                trade_plan=plan,
                execution_assumptions={"max_expiry_bars": 50, "fee_rate": 0.001, "slippage_rate": 0.0005},
            )

            # Record 2 with assumption max_expiry_bars = 48
            rec2 = mgr.record_decision(
                symbol="ETHUSDT",
                timeframe="1h",
                candle_close_time=1_700_000_000_000,
                baseline_signal="BUY",
                multi_factor_result=mf,
                trade_plan=plan,
                execution_assumptions={"max_expiry_bars": 48, "fee_rate": 0.001, "slippage_rate": 0.0005},
            )

            summary = mgr.get_summary()
            audit = summary.record_assumptions_summary
            assert audit["has_settings_mismatch"] is True
            assert audit["distinct_max_expiry_bars"] == [48, 50]
            assert audit["active_settings_max_expiry_bars"] == 48

            # Report must mention mismatch note
            term = mgr.format_report(as_json=False)
            assert "multiple max_expiry_bars values" in term
            assert "[48, 50]" in term

            md = mgr.format_report(as_markdown=True)
            assert "Record Assumptions Divergence" in md
            assert "[48, 50]" in md
        finally:
            mgr.close()

    def test_settings_consistent_when_all_records_match(self, tmp_path: Path) -> None:
        """Verify has_settings_mismatch is False when all records match active settings."""
        db_file = tmp_path / "consistent_test.db"
        mgr = create_forward_tracking_manager(
            backend=BACKEND_SQLITE,
            db_path_or_url=db_file,
            max_expiry_bars=48,
        )
        try:
            plan = _make_dummy_plan()
            mf = _make_dummy_mf_result()

            mgr.record_decision(
                symbol="BTCUSDT",
                timeframe="1h",
                candle_close_time=1_700_000_000_000,
                baseline_signal="BUY",
                multi_factor_result=mf,
                trade_plan=plan,
                execution_assumptions={"max_expiry_bars": 48, "fee_rate": 0.001, "slippage_rate": 0.0005},
            )

            summary = mgr.get_summary()
            audit = summary.record_assumptions_summary
            assert audit["has_settings_mismatch"] is False
            assert audit["distinct_max_expiry_bars"] == [48]
        finally:
            mgr.close()


class TestWarningThresholdBoundaries:
    """Test boundary conditions for 10 and 30 completed trades."""

    def test_cohort_classification_boundaries(self) -> None:
        """Verify 0, 9, 10, 29, 30 completed trades boundary classifications."""
        from src.forward_tracking import _calculate_cohort_metrics, TRACKING_STATUS_RESOLVED

        def _make_dummy_records(n_completed: int) -> list[ForwardTrackedRecord]:
            recs = []
            for i in range(n_completed):
                r = ForwardTrackedRecord(
                    signal_id=f"TEST_1h_{i}_BUY",
                    symbol="BTCUSDT",
                    timeframe="1h",
                    direction="BUY",
                    candle_close_time=1_700_000_000_000 + i * 3600_000,
                    baseline_signal="BUY",
                    baseline_rationale="",
                    is_approved=True,
                    evidence_score=85.0,
                    approval_reason="Approved",
                    rejection_reasons=[],
                    conflicting_factors=[],
                    technical_summary="",
                    volume_summary="",
                    market_context_summary="",
                    news_summary="",
                    entry_reference=50000.0,
                    stop_loss=49000.0,
                    take_profit_1=51000.0,
                    take_profit_2=52000.0,
                    take_profit_3=53000.0,
                    risk_distance=1000.0,
                    status=TRACKING_STATUS_RESOLVED,
                    outcome="TP1_HIT",
                    fill_price=50000.0,
                    exit_price=51000.0,
                    net_pnl=18.0,
                    r_multiple=1.0,
                    bars_observed=2,
                )
                recs.append(r)
            return recs

        # N = 0
        m0 = _calculate_cohort_metrics(_make_dummy_records(0), is_filtered=True)
        assert m0["completed_trades"] == 0
        assert m0["sample_status"] == "INSUFFICIENT SAMPLE"
        assert m0["is_inconclusive"] is True
        assert m0["is_insufficient"] is True

        # N = 9 (just below 10)
        m9 = _calculate_cohort_metrics(_make_dummy_records(9), is_filtered=True)
        assert m9["completed_trades"] == 9
        assert m9["sample_status"] == "INSUFFICIENT SAMPLE"
        assert m9["is_inconclusive"] is True
        assert m9["is_insufficient"] is True

        # N = 10 (at 10 threshold)
        m10 = _calculate_cohort_metrics(_make_dummy_records(10), is_filtered=True)
        assert m10["completed_trades"] == 10
        assert m10["sample_status"] == "INCONCLUSIVE"
        assert m10["is_inconclusive"] is True
        assert m10["is_insufficient"] is False

        # N = 29 (just below 30)
        m29 = _calculate_cohort_metrics(_make_dummy_records(29), is_filtered=True)
        assert m29["completed_trades"] == 29
        assert m29["sample_status"] == "INCONCLUSIVE"
        assert m29["is_inconclusive"] is True
        assert m29["is_insufficient"] is False

        # N = 30 (sufficient sample threshold)
        m30 = _calculate_cohort_metrics(_make_dummy_records(30), is_filtered=True)
        assert m30["completed_trades"] == 30
        assert m30["sample_status"] == "SUFFICIENT"
        assert m30["is_inconclusive"] is False
        assert m30["is_insufficient"] is False


class TestExportFileIntegrity:
    """Verify that export_summary creates valid files with metadata."""

    def test_export_summary_writes_metadata_to_file(self, tmp_path: Path) -> None:
        """Verify export_summary creates .json and .md files with metadata intact."""
        db_file = tmp_path / "export_test.db"
        mgr = create_forward_tracking_manager(
            backend=BACKEND_SQLITE,
            db_path_or_url=db_file,
            max_expiry_bars=48,
        )
        try:
            # Export to JSON
            json_out = tmp_path / "exported_summary.json"
            p_json = mgr.export_summary(json_out, fmt="json")
            assert p_json.exists()
            content = json.loads(p_json.read_text(encoding="utf-8"))
            assert "simulation_settings" in content
            assert content["simulation_settings"]["max_expiry_bars"] == 48
            assert "small_sample_warnings" in content

            # Export to Markdown
            md_out = tmp_path / "exported_summary.md"
            p_md = mgr.export_summary(md_out, fmt="markdown")
            assert p_md.exists()
            md_content = p_md.read_text(encoding="utf-8")
            assert "## Simulation Settings & Execution Assumptions" in md_content
            assert "[!WARNING]" in md_content
        finally:
            mgr.close()
