"""Deterministic Unit Tests for Milestone 22E Forward Paper-Tracking Engine.

Tests:
1. Recording eligible baseline signals and multi-factor decisions (approved & rejected).
2. Idempotent writes and duplicate-signal prevention across restarts.
3. Next-bar open fill execution and progressive outcome evaluation on future candles.
4. SL/TP outcome hit detection, MFE/MAE tracking, and conservative same-candle resolution.
5. Expired and unresolved setups.
6. Atomic file persistence and safe recovery from malformed or missing state files.
7. Summary aggregation, score band calibration distribution, and terminal report formatting.
8. Telegram command integration (/tracking, /forward_tracking, and /status).
9. ScannerRunner CLI integration (--forward-tracking-summary).
"""

from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import MagicMock
import pytest

from src.candlestick import Candle
from src.forward_tracking import (
    BACKEND_JSON,
    BACKEND_SQLITE,
    TRACKING_OUTCOME_AMBIGUOUS,
    TRACKING_OUTCOME_DELISTED,
    TRACKING_OUTCOME_EXPIRED,
    TRACKING_OUTCOME_REJECTED,
    TRACKING_OUTCOME_SL,
    TRACKING_OUTCOME_TP1,
    TRACKING_STATUS_ACTIVE,
    TRACKING_STATUS_EXPIRED,
    TRACKING_STATUS_PENDING,
    TRACKING_STATUS_REJECTED,
    TRACKING_STATUS_RESOLVED,
    ForwardTrackedRecord,
    ForwardTrackingManager,
    ForwardTrackingSummary,
)
from src.market_data import ValidationError
from src.multi_factor import MultiFactorAnalysisResult
from src.multi_timeframe import TechnicalEvidence
from src.market_context import MarketContextEvidence
from src.volume_analysis import VolumeEvidence
from src.news_sentiment import NewsEvidence
from src.signals import SIGNAL_BUY, SIGNAL_SELL, TradingSignal
from src.telegram_commands import TelegramCommandContext, TelegramCommandHandler
from src.trade_plan import TradePlan, TradePlanCalculator


# ==============================================================================
# Deterministic Fixture Helpers
# ==============================================================================

def make_dummy_mf_result(
    is_approved: bool = True,
    score: float = 75.0,
    rejection_reasons: tuple[str, ...] = (),
    conflicting_factors: tuple[str, ...] = (),
) -> MultiFactorAnalysisResult:
    """Create a validated MultiFactorAnalysisResult fixture."""
    t_ev = TechnicalEvidence(
        symbol="BTCUSDT",
        primary_timeframe="5m",
        timeframe_analyses={},
        alignment_score=0.8,
        is_aligned=True,
        supporting_timeframes=("15m", "1h"),
        conflicting_timeframes=(),
        unavailable_timeframes=(),
        breakout_detected=False,
        status="ALIGNED",
        summary="MTF Aligned",
    )
    v_ev = VolumeEvidence(
        symbol="BTCUSDT",
        timeframe="5m",
        current_volume=150.0,
        baseline_volume=100.0,
        relative_volume=1.5,
        is_volume_expansion=True,
        is_breakout_supported=True,
        is_volume_deficient=False,
        is_climax_volume=False,
        volume_trend="INCREASING",
        liquidity_24h_quote=50_000_000.0,
        status="CONFIRMED",
        summary="Volume expansion",
    )
    c_ev = MarketContextEvidence(
        candidate_symbol="BTCUSDT",
        btc_symbol="BTCUSDT",
        btc_regime="SELF_BENCHMARK",
        btc_rsi=55.0,
        btc_macd_hist=0.5,
        btc_close=50000.0,
        supports_signal=True,
        is_conflicting=False,
        is_self_reference=True,
        relative_strength_vs_btc=0.0,
        status="SELF_REFERENCE",
        summary="Self-reference BTC",
    )
    n_ev = NewsEvidence(
        symbol="BTCUSDT",
        articles=(),
        overall_sentiment="NEUTRAL",
        supports_signal=False,
        conflicts_with_signal=False,
        provider_status="EMPTY",
        most_recent_pub_time=None,
        summary="No breaking news",
    )
    return MultiFactorAnalysisResult(
        symbol="BTCUSDT",
        timeframe="5m",
        baseline_signal="BUY",
        final_decision="BUY" if is_approved else "NO_TRADE",
        is_approved=is_approved,
        evidence_score=score,
        approval_reason="Approved with strong confluence" if is_approved else "",
        rejection_reasons=rejection_reasons,
        conflicting_factors=conflicting_factors,
        technical_evidence=t_ev,
        volume_evidence=v_ev,
        market_context_evidence=c_ev,
        news_evidence=n_ev,
        timestamp_ms=1_700_000_000_000,
        provenance={"engine": "MultiFactorEngine"},
    )


# ==============================================================================
# Unit Tests
# ==============================================================================

def test_record_approved_and_rejected_decisions(tmp_path: Path) -> None:
    """Verify recording of both approved and rejected candidates with reasons."""
    state_file = tmp_path / "tracking.json"
    mgr = ForwardTrackingManager(state_file_path=state_file)

    # 1. Approved setup
    tp_calc = TradePlanCalculator()
    plan = tp_calc.calculate_trade_plan(
        signal="BUY",
        entry_reference=50000.0,
        atr=500.0,
        symbol="BTCUSDT",
        timeframe="5m",
        candle_close_time=1_700_000_000_000,
    )
    appr_res = make_dummy_mf_result(is_approved=True, score=85.0)

    rec_appr = mgr.record_decision(
        symbol="BTCUSDT",
        timeframe="5m",
        candle_close_time=1_700_000_000_000,
        baseline_signal="BUY",
        multi_factor_result=appr_res,
        trade_plan=plan,
        baseline_rationale="Bullish breakout",
    )
    assert rec_appr.is_approved is True
    assert rec_appr.status == TRACKING_STATUS_PENDING
    assert rec_appr.stop_loss == plan.stop_loss
    assert rec_appr.take_profit_1 == plan.take_profit_1

    # 2. Rejected candidate
    rej_res = make_dummy_mf_result(
        is_approved=False,
        score=45.0,
        rejection_reasons=("Volume is deficient",),
        conflicting_factors=("volume_deficient",),
    )
    rec_rej = mgr.record_decision(
        symbol="BTCUSDT",
        timeframe="5m",
        candle_close_time=1_700_000_300_000,
        baseline_signal="BUY",
        multi_factor_result=rej_res,
        trade_plan=None,
        baseline_rationale="Weak volume attempt",
    )
    assert rec_rej.is_approved is False
    assert rec_rej.status == TRACKING_STATUS_REJECTED
    assert rec_rej.outcome == TRACKING_OUTCOME_REJECTED
    assert "volume_deficient" in rec_rej.conflicting_factors


def test_idempotent_writes_and_duplicate_prevention(tmp_path: Path) -> None:
    """Verify duplicate record writes for same signal do not reset active tracking state."""
    state_file = tmp_path / "tracking.json"
    mgr = ForwardTrackingManager(state_file_path=state_file)

    appr_res = make_dummy_mf_result(is_approved=True, score=80.0)
    rec1 = mgr.record_decision(
        symbol="BTCUSDT",
        timeframe="5m",
        candle_close_time=1_700_000_000_000,
        baseline_signal="BUY",
        multi_factor_result=appr_res,
    )
    # Manually transition to ACTIVE to simulate mid-trade state
    rec1.status = TRACKING_STATUS_ACTIVE
    rec1.fill_price = 50010.0

    # Second call with same identifier (e.g. process restart or repeat scanner iteration)
    rec2 = mgr.record_decision(
        symbol="BTCUSDT",
        timeframe="5m",
        candle_close_time=1_700_000_000_000,
        baseline_signal="BUY",
        multi_factor_result=appr_res,
    )
    # Must preserve existing active status and fill price, never resetting to PENDING
    assert rec2.status == TRACKING_STATUS_ACTIVE
    assert rec2.fill_price == 50010.0
    assert len(mgr.records) == 1


def test_outcome_progression_fill_and_tp_hit(tmp_path: Path) -> None:
    """Verify progressive fill on next bar open and resolution when TP1 is reached."""
    state_file = tmp_path / "tracking.json"
    mgr = ForwardTrackingManager(
        state_file_path=state_file,
        slippage_rate=0.001,
        fee_rate=0.001,
    )

    tp_calc = TradePlanCalculator()
    plan = tp_calc.calculate_trade_plan(
        signal="BUY",
        entry_reference=50000.0,
        atr=500.0,
        symbol="BTCUSDT",
        timeframe="5m",
        candle_close_time=1_700_000_000_000,
    )
    appr_res = make_dummy_mf_result(is_approved=True, score=80.0)

    rec = mgr.record_decision(
        symbol="BTCUSDT",
        timeframe="5m",
        candle_close_time=1_700_000_000_000,
        baseline_signal="BUY",
        multi_factor_result=appr_res,
        trade_plan=plan,
    )
    assert rec.status == TRACKING_STATUS_PENDING

    # Candle 1: Next bar opens at 50,000 -> triggers fill
    candle_fill = Candle(
        symbol="BTCUSDT",
        timeframe="5m",
        open_time=1_700_000_000_000,
        open_price=50000.0,
        high_price=50100.0,
        low_price=49950.0,
        close_price=50050.0,
        volume=100.0,
        close_time=1_700_000_299_999,
        is_closed=True,
    )
    mgr.update_outcomes([candle_fill])
    assert rec.status == TRACKING_STATUS_ACTIVE
    expected_fill = round(50000.0 * 1.001, 8)
    assert rec.fill_price == expected_fill

    # Candle 2: Price surges and hits TP1 (50,750)
    candle_tp = Candle(
        symbol="BTCUSDT",
        timeframe="5m",
        open_time=1_700_000_300_000,
        open_price=50100.0,
        high_price=51000.0,  # Exceeds TP1 (50,750)
        low_price=50050.0,
        close_price=50800.0,
        volume=200.0,
        close_time=1_700_000_599_999,
        is_closed=True,
    )
    mgr.update_outcomes([candle_tp])
    assert rec.status == TRACKING_STATUS_RESOLVED
    assert rec.outcome == TRACKING_OUTCOME_TP1
    assert rec.net_pnl is not None and rec.net_pnl > 0.0
    assert rec.r_multiple is not None and rec.r_multiple > 0.0


def test_outcome_progression_sl_hit(tmp_path: Path) -> None:
    """Verify progressive fill and resolution when Stop Loss is hit."""
    state_file = tmp_path / "tracking.json"
    mgr = ForwardTrackingManager(state_file_path=state_file)

    tp_calc = TradePlanCalculator()
    plan = tp_calc.calculate_trade_plan(
        signal="BUY",
        entry_reference=50000.0,
        atr=500.0,
        symbol="BTCUSDT",
        timeframe="5m",
        candle_close_time=1_700_000_000_000,
    )
    mgr.record_decision(
        symbol="BTCUSDT",
        timeframe="5m",
        candle_close_time=1_700_000_000_000,
        baseline_signal="BUY",
        multi_factor_result=make_dummy_mf_result(is_approved=True),
        trade_plan=plan,
    )

    # Next bar fills
    c_fill = Candle(
        symbol="BTCUSDT",
        timeframe="5m",
        open_time=1_700_000_000_000,
        open_price=50000.0,
        high_price=50020.0,
        low_price=49980.0,
        close_price=50000.0,
        volume=100.0,
        close_time=1_700_000_299_999,
        is_closed=True,
    )
    # Next bar plunges below SL (49,250)
    c_sl = Candle(
        symbol="BTCUSDT",
        timeframe="5m",
        open_time=1_700_000_300_000,
        open_price=49900.0,
        high_price=49900.0,
        low_price=49000.0,  # Below SL
        close_price=49100.0,
        volume=300.0,
        close_time=1_700_000_599_999,
        is_closed=True,
    )
    mgr.update_outcomes([c_fill, c_sl])

    rec = list(mgr.records.values())[0]
    assert rec.status == TRACKING_STATUS_RESOLVED
    assert rec.outcome == TRACKING_OUTCOME_SL
    assert rec.net_pnl is not None and rec.net_pnl < 0.0
    assert rec.r_multiple is not None and rec.r_multiple < 0.0


def test_conservative_same_candle_touch_resolution(tmp_path: Path) -> None:
    """Verify ambiguous same-candle SL and TP touch resolves conservatively to SL."""
    state_file = tmp_path / "tracking.json"
    mgr = ForwardTrackingManager(
        state_file_path=state_file,
        conservative_same_candle=True,
    )
    tp_calc = TradePlanCalculator()
    plan = tp_calc.calculate_trade_plan(
        signal="BUY",
        entry_reference=50000.0,
        atr=500.0,
        symbol="BTCUSDT",
        timeframe="5m",
        candle_close_time=1_700_000_000_000,
    )
    mgr.record_decision(
        symbol="BTCUSDT",
        timeframe="5m",
        candle_close_time=1_700_000_000_000,
        baseline_signal="BUY",
        multi_factor_result=make_dummy_mf_result(is_approved=True),
        trade_plan=plan,
    )

    c_fill = Candle(
        symbol="BTCUSDT",
        timeframe="5m",
        open_time=1_700_000_000_000,
        open_price=50000.0,
        high_price=50050.0,
        low_price=49950.0,
        close_price=50000.0,
        volume=100.0,
        close_time=1_700_000_299_999,
        is_closed=True,
    )
    # Candle touches extreme low (SL 49,250) and extreme high (TP1 50,750)
    c_ambig = Candle(
        symbol="BTCUSDT",
        timeframe="5m",
        open_time=1_700_000_300_000,
        open_price=50000.0,
        high_price=52000.0,
        low_price=48000.0,
        close_price=50000.0,
        volume=500.0,
        close_time=1_700_000_599_999,
        is_closed=True,
    )
    mgr.update_outcomes([c_fill, c_ambig])

    rec = list(mgr.records.values())[0]
    assert rec.status == TRACKING_STATUS_RESOLVED
    assert rec.outcome == TRACKING_OUTCOME_AMBIGUOUS
    assert rec.net_pnl is not None and rec.net_pnl < 0.0


def test_expired_max_bars_outcome(tmp_path: Path) -> None:
    """Verify position that stays within SL/TP bounds expires after max bars."""
    state_file = tmp_path / "tracking.json"
    mgr = ForwardTrackingManager(
        state_file_path=state_file,
        max_expiry_bars=3,
    )
    plan = TradePlanCalculator().calculate_trade_plan(
        signal="BUY",
        entry_reference=50000.0,
        atr=500.0,
        symbol="BTCUSDT",
        timeframe="5m",
        candle_close_time=1_700_000_000_000,
    )
    mgr.record_decision(
        symbol="BTCUSDT",
        timeframe="5m",
        candle_close_time=1_700_000_000_000,
        baseline_signal="BUY",
        multi_factor_result=make_dummy_mf_result(is_approved=True),
        trade_plan=plan,
    )

    candles = []
    base_t = 1_700_000_000_000
    for i in range(4):
        t = base_t + i * 300_000
        candles.append(
            Candle(
                symbol="BTCUSDT",
                timeframe="5m",
                open_time=t,
                open_price=50000.0,
                high_price=50100.0,
                low_price=49900.0,
                close_price=50010.0,
                volume=50.0,
                close_time=t + 299_999,
                is_closed=True,
            )
        )
    mgr.update_outcomes(candles)

    rec = list(mgr.records.values())[0]
    assert rec.status == TRACKING_STATUS_EXPIRED
    assert rec.outcome == TRACKING_OUTCOME_EXPIRED


def test_atomic_persistence_and_safe_recovery(tmp_path: Path) -> None:
    """Verify state file is written atomically and reloaded on restart."""
    state_file = tmp_path / "audit_state.json"
    mgr1 = ForwardTrackingManager(state_file_path=state_file)

    mgr1.record_decision(
        symbol="BTCUSDT",
        timeframe="5m",
        candle_close_time=1_700_000_000_000,
        baseline_signal="BUY",
        multi_factor_result=make_dummy_mf_result(is_approved=True, score=88.0),
    )
    assert state_file.exists()

    # Re-instantiate manager simulating bot restart
    mgr2 = ForwardTrackingManager(state_file_path=state_file)
    assert len(mgr2.records) == 1
    rec = list(mgr2.records.values())[0]
    assert rec.evidence_score == 88.0
    assert rec.is_approved is True


def test_corrupted_state_file_handling(tmp_path: Path) -> None:
    """Verify malformed JSON in state file does not crash manager."""
    state_file = tmp_path / "corrupt_state.json"
    state_file.write_text("{malformed json", encoding="utf-8")

    mgr = ForwardTrackingManager(state_file_path=state_file)
    assert len(mgr.records) == 0


def test_summary_and_terminal_report_format(tmp_path: Path) -> None:
    """Verify summary and terminal report formatting."""
    state_file = tmp_path / "report_test.json"
    mgr = ForwardTrackingManager(state_file_path=state_file)

    mgr.record_decision(
        symbol="BTCUSDT",
        timeframe="5m",
        candle_close_time=1_700_000_000_000,
        baseline_signal="BUY",
        multi_factor_result=make_dummy_mf_result(is_approved=True, score=72.0),
    )
    summary = mgr.get_summary()
    assert isinstance(summary, ForwardTrackingSummary)
    assert summary.total_records == 1
    assert summary.approved_count == 1
    assert summary.rejected_count == 0

    text_rep = mgr.format_report(as_json=False)
    assert "FORWARD PAPER-TRACKING & SIGNAL AUDIT REPORT" in text_rep
    assert "Total Evaluated Signals: 1" in text_rep

    json_rep = mgr.format_report(as_json=True)
    parsed = json.loads(json_rep)
    assert parsed["total_records"] == 1


def test_telegram_tracking_command_integration(tmp_path: Path) -> None:
    """Verify /tracking and /forward_tracking Telegram commands."""
    state_file = tmp_path / "tg_test.json"
    mgr = ForwardTrackingManager(state_file_path=state_file)
    mgr.record_decision(
        symbol="BTCUSDT",
        timeframe="5m",
        candle_close_time=1_700_000_000_000,
        baseline_signal="BUY",
        multi_factor_result=make_dummy_mf_result(is_approved=True, score=91.0),
    )

    ctx = TelegramCommandContext(forward_tracking_manager=mgr)
    handler = TelegramCommandHandler(ctx)

    resp = handler.handle_command("/tracking")
    assert "FORWARD PAPER-TRACKING & SIGNAL AUDIT REPORT" in resp

    resp_alias = handler.handle_command("/forward_tracking")
    assert "FORWARD PAPER-TRACKING & SIGNAL AUDIT REPORT" in resp_alias

    status_resp = handler.handle_command("/status")
    assert "Forward Tracking:" in status_resp
    assert "Evaluated:      1" in status_resp


def test_cli_forward_tracking_summary(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    """Verify scanner_runner --forward-tracking-summary outputs report and exits."""
    from src.scanner_runner import main

    state_file = tmp_path / "cli_tracking.json"
    mgr = ForwardTrackingManager(state_file_path=state_file)
    mgr.record_decision(
        symbol="ETHUSDT",
        timeframe="5m",
        candle_close_time=1_700_000_000_000,
        baseline_signal="BUY",
        multi_factor_result=make_dummy_mf_result(is_approved=True, score=65.0),
    )

    exit_code = main(["--forward-tracking-summary", "--forward-tracking-file", str(state_file)])
    assert exit_code == 0
    captured = capsys.readouterr()
    assert "FORWARD PAPER-TRACKING & SIGNAL AUDIT REPORT" in captured.out
    assert "Total Evaluated Signals: 1" in captured.out


def test_dual_portfolio_baseline_vs_filtered_tracking(tmp_path: Path) -> None:
    """Verify side-by-side Baseline vs Filtered portfolios with identical execution mechanics."""
    state_file = tmp_path / "dual_portfolio.json"
    mgr = ForwardTrackingManager(state_file_path=state_file)
    tp_calc = TradePlanCalculator()

    # Candidate 1: Approved BUY -> Hits TP1
    plan1 = tp_calc.calculate_trade_plan(
        signal="BUY",
        entry_reference=50000.0,
        atr=500.0,
        symbol="BTCUSDT",
        timeframe="5m",
        candle_close_time=1_700_000_000_000,
    )
    appr_res = make_dummy_mf_result(is_approved=True, score=85.0)
    mgr.record_decision(
        symbol="BTCUSDT",
        timeframe="5m",
        candle_close_time=1_700_000_000_000,
        baseline_signal="BUY",
        multi_factor_result=appr_res,
        trade_plan=plan1,
    )

    # Candidate 2: Rejected BUY -> Hits SL (Deficient volume filter)
    plan2 = tp_calc.calculate_trade_plan(
        signal="BUY",
        entry_reference=2000.0,
        atr=20.0,
        symbol="ETHUSDT",
        timeframe="5m",
        candle_close_time=1_700_000_000_000,
    )
    rej_res = make_dummy_mf_result(
        is_approved=False,
        score=40.0,
        rejection_reasons=("Volume is deficient",),
        conflicting_factors=("volume_deficient",),
    )
    mgr.record_decision(
        symbol="ETHUSDT",
        timeframe="5m",
        candle_close_time=1_700_000_000_000,
        baseline_signal="BUY",
        multi_factor_result=rej_res,
        trade_plan=plan2,
    )

    # Subsequent candles:
    # 1. Fill candle
    c_btc_fill = Candle(
        symbol="BTCUSDT",
        timeframe="5m",
        open_time=1_700_000_000_000,
        open_price=50000.0,
        high_price=50050.0,
        low_price=49950.0,
        close_price=50000.0,
        volume=100.0,
        close_time=1_700_000_299_999,
        is_closed=True,
    )
    c_eth_fill = Candle(
        symbol="ETHUSDT",
        timeframe="5m",
        open_time=1_700_000_000_000,
        open_price=2000.0,
        high_price=2002.0,
        low_price=1998.0,
        close_price=2000.0,
        volume=100.0,
        close_time=1_700_000_299_999,
        is_closed=True,
    )
    # 2. Outcome candle: BTC surges to TP1 (50,750), ETH plunges below SL (1,970)
    c_btc_tp = Candle(
        symbol="BTCUSDT",
        timeframe="5m",
        open_time=1_700_000_300_000,
        open_price=50100.0,
        high_price=51000.0,
        low_price=50050.0,
        close_price=50800.0,
        volume=200.0,
        close_time=1_700_000_599_999,
        is_closed=True,
    )
    c_eth_sl = Candle(
        symbol="ETHUSDT",
        timeframe="5m",
        open_time=1_700_000_300_000,
        open_price=1995.0,
        high_price=1995.0,
        low_price=1950.0,
        close_price=1960.0,
        volume=300.0,
        close_time=1_700_000_599_999,
        is_closed=True,
    )

    mgr.update_outcomes([c_btc_fill, c_eth_fill, c_btc_tp, c_eth_sl])

    summary = mgr.get_summary()

    # 1. Total Evaluated Candidates
    assert summary.total_records == 2
    assert summary.approved_count == 1
    assert summary.rejected_count == 1

    # 2. Baseline Portfolio: Took both trades (1 Win, 1 Loss)
    bp = summary.baseline_portfolio
    assert bp["total_opportunities"] == 2
    assert bp["executed_trades"] == 2
    assert bp["completed_trades"] == 2
    assert bp["winning_trades"] == 1
    assert bp["losing_trades"] == 1
    assert bp["win_rate_pct"] == 50.0
    assert bp["total_fees"] > 0.0
    assert bp["total_slippage"] > 0.0

    # 3. Filtered Portfolio: Took ONLY the approved trade (1 Win, 0 Losses)
    fp = summary.filtered_portfolio
    assert fp["total_opportunities"] == 2
    assert fp["executed_trades"] == 1
    assert fp["completed_trades"] == 1
    assert fp["winning_trades"] == 1
    assert fp["losing_trades"] == 0
    assert fp["win_rate_pct"] == 100.0
    assert fp["net_pnl"] > bp["net_pnl"]  # Filtered outperformed Baseline by avoiding loss!

    # 4. Rejected Audit: Confirms the rejected candidate hit SL counterfactually
    rp = summary.rejected_audit
    assert rp["total_opportunities"] == 1
    assert rp["completed_trades"] == 1
    assert rp["losing_trades"] == 1
    assert rp["net_pnl"] < 0.0


def test_component_breakdowns_reporting(tmp_path: Path) -> None:
    """Verify breakdown metrics by volume condition, BTC context, news, and score bands."""
    state_file = tmp_path / "breakdowns.json"
    mgr = ForwardTrackingManager(state_file_path=state_file)

    mf_res = make_dummy_mf_result(is_approved=True, score=77.0)
    mgr.record_decision(
        symbol="BTCUSDT",
        timeframe="5m",
        candle_close_time=1_700_000_000_000,
        baseline_signal="BUY",
        multi_factor_result=mf_res,
    )

    summary = mgr.get_summary()

    # Score band breakdown
    assert "70-79" in summary.breakdown_by_score_band
    assert summary.breakdown_by_score_band["70-79"]["candidate_count"] == 1

    # Volume breakdown
    assert "VOLUME_EXPANSION" in summary.breakdown_by_volume
    assert summary.breakdown_by_volume["VOLUME_EXPANSION"]["sample_count"] == 1

    # Market context breakdown
    assert "SELF_REFERENCE" in summary.breakdown_by_market_context
    assert summary.breakdown_by_market_context["SELF_REFERENCE"]["sample_count"] == 1

    # News breakdown
    assert "UNAVAILABLE" in summary.breakdown_by_news
    assert summary.breakdown_by_news["UNAVAILABLE"]["sample_count"] == 1

    # Symbol & timeframe breakdown
    assert "BTCUSDT_5m" in summary.breakdown_by_symbol_tf
    assert summary.breakdown_by_symbol_tf["BTCUSDT_5m"]["candidate_count"] == 1


def test_summary_export_to_files(tmp_path: Path) -> None:
    """Verify exporting forward tracking summary to json, markdown, and text formats."""
    state_file = tmp_path / "export_test.json"
    mgr = ForwardTrackingManager(state_file_path=state_file)
    mgr.record_decision(
        symbol="BTCUSDT",
        timeframe="5m",
        candle_close_time=1_700_000_000_000,
        baseline_signal="BUY",
        multi_factor_result=make_dummy_mf_result(is_approved=True, score=82.0),
    )

    # 1. Export JSON
    json_path = tmp_path / "summary.json"
    mgr.export_summary(json_path)
    assert json_path.exists()
    parsed_json = json.loads(json_path.read_text(encoding="utf-8"))
    assert parsed_json["total_records"] == 1
    assert "baseline_portfolio" in parsed_json

    # 2. Export Markdown
    md_path = tmp_path / "summary.md"
    mgr.export_summary(md_path)
    assert md_path.exists()
    md_content = md_path.read_text(encoding="utf-8")
    assert "# Forward Paper-Tracking and Strategy Stability Report" in md_content
    assert "| Baseline Paper Portfolio |" in md_content

    # 3. Export Text
    txt_path = tmp_path / "summary.txt"
    mgr.export_summary(txt_path)
    assert txt_path.exists()
    txt_content = txt_path.read_text(encoding="utf-8")
    assert "FORWARD PAPER-TRACKING & SIGNAL AUDIT REPORT" in txt_content


def test_cli_forward_tracking_export(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    """Verify scanner_runner --forward-tracking-export generates export file and exits cleanly."""
    from src.scanner_runner import main

    state_file = tmp_path / "cli_state.json"
    export_file = tmp_path / "exported_report.json"
    mgr = ForwardTrackingManager(state_file_path=state_file)
    mgr.record_decision(
        symbol="BTCUSDT",
        timeframe="5m",
        candle_close_time=1_700_000_000_000,
        baseline_signal="BUY",
        multi_factor_result=make_dummy_mf_result(is_approved=True, score=88.0),
    )

    exit_code = main([
        "--forward-tracking-file", str(state_file),
        "--forward-tracking-export", str(export_file),
    ])
    assert exit_code == 0
    assert export_file.exists()
    captured = capsys.readouterr()
    assert f"Exported forward tracking report to '{export_file}'." in captured.out


def test_single_instance_lock_prevention(tmp_path: Path) -> None:
    """Verify StateFileLock prevents duplicate scanner instances from concurrently writing."""
    from src.paper_portfolio import PortfolioLockError

    state_file = tmp_path / "locked_tracking.json"

    # Instance 1 acquires lock
    mgr1 = ForwardTrackingManager(state_file_path=state_file, acquire_lock=True)
    assert mgr1._lock is not None and mgr1._lock.is_locked

    # Instance 2 attempts to acquire lock on same file -> must fail with PortfolioLockError
    with pytest.raises(PortfolioLockError):
        ForwardTrackingManager(state_file_path=state_file, acquire_lock=True)

    # Release instance 1
    mgr1.close()
    assert not (mgr1._lock and mgr1._lock.is_locked)

    # Instance 2 can now acquire lock cleanly
    mgr2 = ForwardTrackingManager(state_file_path=state_file, acquire_lock=True)
    assert mgr2._lock is not None and mgr2._lock.is_locked
    mgr2.close()


def test_record_decision_without_multi_factor_result_fallback(tmp_path: Path) -> None:
    """Verify record_decision cleanly records baseline candidate when multi_factor_result is None."""
    state_file = tmp_path / "baseline_fallback_tracking.json"
    mgr = ForwardTrackingManager(state_file_path=state_file)

    class DummyPlan:
        entry_price = 2511.48
        stop_loss = 2480.0
        take_profit_1 = 2550.0
        take_profit_2 = 2580.0
        take_profit_3 = 2600.0
        risk_distance = 31.48

    rec = mgr.record_decision(
        symbol="ETHUSDT",
        timeframe="5m",
        candle_close_time=1791899399999,
        baseline_signal="BUY",
        multi_factor_result=None,
        trade_plan=DummyPlan(),
        baseline_rationale="SMA crossover",
    )

    assert rec.signal_id == "ETHUSDT_5m_1791899399999_BUY"
    assert rec.symbol == "ETHUSDT"
    assert rec.timeframe == "5m"
    assert not rec.is_approved
    assert rec.final_decision == "UNFILTERED_BASELINE"
    assert rec.status == "REJECTED"
    assert rec.baseline_status == "PENDING_FILL"
    assert rec.entry_reference == 2511.48
    assert rec.stop_loss == 2480.0

    # Ensure saved to disk
    assert state_file.exists()
    reloaded = ForwardTrackingManager(state_file_path=state_file)
    assert "ETHUSDT_5m_1791899399999_BUY" in reloaded.records
    assert reloaded.get_summary().total_records == 1
    assert reloaded.get_summary().baseline_portfolio["total_opportunities"] == 1


def test_scanner_runner_forward_tracking_records_setup_when_multi_factor_none(tmp_path: Path) -> None:
    """Verify ScannerRunner records baseline candidate in forward tracking when multi_factor_engine is None."""
    from unittest.mock import MagicMock
    from src.scanner_runner import ScannerRunner
    from src.scanner import MarketScanner, ScannerAlert, ScannerConfig, AlertDeduplicator
    from src.candlestick import CandlestickClient
    from src.signals import SignalEngine

    state_file = tmp_path / "runner_tracking.json"
    mgr = ForwardTrackingManager(state_file_path=state_file)

    class DummyScanner(MarketScanner):
        def __init__(self, alert: ScannerAlert) -> None:
            cfg = ScannerConfig(symbols=("ETHUSDT",), timeframe="5m")
            super().__init__(
                config=cfg,
                candlestick_client=CandlestickClient(),
                signal_engine=SignalEngine(),
                deduplicator=AlertDeduplicator(),
            )
            self._alert = alert

        def scan_once(self, *, reference_time_ms: int | None = None) -> list[ScannerAlert]:
            return [self._alert]

    test_alert = ScannerAlert(
        symbol="ETHUSDT",
        timeframe="5m",
        signal="BUY",
        candle_close_time=1791899399999,
        latest_close=2511.48,
        alert_id="ETHUSDT_5m_1791899399999",
        rationale="Baseline SMA crossover",
        trend_regime="BULLISH",
        indicators={"latest_close": 2511.48, "atr": 20.0},
        generated_at=1791899399999,
    )
    mock_scanner = DummyScanner(test_alert)

    runner = ScannerRunner(
        scanner=mock_scanner,
        output_fn=lambda _: None,
        forward_tracking_manager=mgr,
        multi_factor_engine=None,
    )

    runner.run(max_iterations=1)

    assert "ETHUSDT_5m_1791899399999_BUY" in mgr.records
    rec = mgr.records["ETHUSDT_5m_1791899399999_BUY"]
    assert rec.entry_reference == 2511.48
    assert rec.baseline_status in ("PENDING_FILL", "ACTIVE")
    assert mgr.get_summary().total_records == 1


def test_create_scanner_runner_auto_resolves_multi_factor_when_forward_tracking_enabled(tmp_path: Path) -> None:
    """Verify create_scanner_runner instantiates MultiFactorEngine when forward tracking is enabled."""
    from src.scanner_runner import create_scanner_runner
    from src.multi_factor import MultiFactorEngine

    state_file = tmp_path / "autoresolve_tracking.json"
    runner = create_scanner_runner(
        forward_tracking_file=state_file,
    )

    assert runner._forward_tracking_manager is not None
    assert runner._multi_factor_engine is not None
    assert isinstance(runner._multi_factor_engine, MultiFactorEngine)
    runner.close()


def test_idempotent_candle_progression_duplicate_batch_reproduction(tmp_path: Path) -> None:
    """Verify that reprocessing the exact same candle series never increments bars_observed again."""
    state_file = tmp_path / "tracking_idempotency.json"
    mgr = ForwardTrackingManager(state_file_path=state_file, max_expiry_bars=48)

    plan = TradePlanCalculator().calculate_trade_plan(
        signal="BUY",
        entry_reference=50000.0,
        atr=500.0,
        symbol="BTCUSDT",
        timeframe="1h",
        candle_close_time=1_700_000_000_000,
    )
    mgr.record_decision(
        symbol="BTCUSDT",
        timeframe="1h",
        candle_close_time=1_700_000_000_000,
        baseline_signal="BUY",
        multi_factor_result=make_dummy_mf_result(is_approved=True),
        trade_plan=plan,
    )

    # Candle 1: fills the order at 1700000000000 and observes bar 1
    c1 = Candle(
        symbol="BTCUSDT",
        timeframe="1h",
        open_time=1_700_000_000_000,
        open_price=50000.0,
        high_price=50100.0,
        low_price=49900.0,
        close_price=50050.0,
        volume=100.0,
        close_time=1_700_003_599_999,
        is_closed=True,
    )
    # Candle 2: neutral bar within SL/TP bounds
    c2 = Candle(
        symbol="BTCUSDT",
        timeframe="1h",
        open_time=1_700_003_600_000,
        open_price=50050.0,
        high_price=50200.0,
        low_price=49950.0,
        close_price=50100.0,
        volume=120.0,
        close_time=1_700_007_199_999,
        is_closed=True,
    )

    # First pass: processes c1 and c2
    updated = mgr.update_outcomes([c1, c2])
    assert updated == 1
    rec = list(mgr.records.values())[0]
    assert rec.status == TRACKING_STATUS_ACTIVE
    assert rec.bars_observed == 2
    assert rec.last_observed_candle_close_ms == 1_700_007_199_999
    assert rec.baseline_bars_observed == 2

    # Second pass: reprocess exact same candles [c1, c2]
    updated_again = mgr.update_outcomes([c1, c2])
    assert updated_again == 0, "Duplicate candle batch must not update records"
    rec_after = list(mgr.records.values())[0]
    assert rec_after.bars_observed == 2, "Duplicate candles must not increment bars_observed"
    assert rec_after.last_observed_candle_close_ms == 1_700_007_199_999


def test_idempotent_candle_progression_overlapping_batches(tmp_path: Path) -> None:
    """Verify overlapping batches [c1, c2] then [c2, c3] only process unseen candle c3."""
    state_file = tmp_path / "tracking_overlap.json"
    mgr = ForwardTrackingManager(state_file_path=state_file, max_expiry_bars=48)

    plan = TradePlanCalculator().calculate_trade_plan(
        signal="BUY",
        entry_reference=50000.0,
        atr=500.0,
        symbol="BTCUSDT",
        timeframe="1h",
        candle_close_time=1_700_000_000_000,
    )
    mgr.record_decision(
        symbol="BTCUSDT",
        timeframe="1h",
        candle_close_time=1_700_000_000_000,
        baseline_signal="BUY",
        multi_factor_result=make_dummy_mf_result(is_approved=True),
        trade_plan=plan,
    )

    c1 = Candle("BTCUSDT", "1h", 1_700_000_000_000, 50000.0, 50100.0, 49900.0, 50050.0, 100.0, 1_700_003_599_999, True)
    c2 = Candle("BTCUSDT", "1h", 1_700_003_600_000, 50050.0, 50200.0, 49950.0, 50100.0, 120.0, 1_700_007_199_999, True)
    c3 = Candle("BTCUSDT", "1h", 1_700_007_200_000, 50100.0, 50300.0, 50000.0, 50250.0, 110.0, 1_700_010_799_999, True)

    mgr.update_outcomes([c1, c2])
    rec = list(mgr.records.values())[0]
    assert rec.bars_observed == 2

    # Overlapping batch containing c2 and c3
    updated = mgr.update_outcomes([c2, c3])
    assert updated == 1
    assert rec.bars_observed == 3
    assert rec.last_observed_candle_close_ms == c3.close_time


def test_idempotent_candle_progression_out_of_order(tmp_path: Path) -> None:
    """Verify out-of-order candles [c2, c1] are sorted and processed chronologically."""
    state_file = tmp_path / "tracking_ooo.json"
    mgr = ForwardTrackingManager(state_file_path=state_file, max_expiry_bars=48)

    plan = TradePlanCalculator().calculate_trade_plan(
        signal="BUY",
        entry_reference=50000.0,
        atr=500.0,
        symbol="BTCUSDT",
        timeframe="1h",
        candle_close_time=1_700_000_000_000,
    )
    mgr.record_decision(
        symbol="BTCUSDT",
        timeframe="1h",
        candle_close_time=1_700_000_000_000,
        baseline_signal="BUY",
        multi_factor_result=make_dummy_mf_result(is_approved=True),
        trade_plan=plan,
    )

    c1 = Candle("BTCUSDT", "1h", 1_700_000_000_000, 50000.0, 50100.0, 49900.0, 50050.0, 100.0, 1_700_003_599_999, True)
    c2 = Candle("BTCUSDT", "1h", 1_700_003_600_000, 50050.0, 50200.0, 49950.0, 50100.0, 120.0, 1_700_007_199_999, True)

    # Pass in reverse order: [c2, c1]
    updated = mgr.update_outcomes([c2, c1])
    assert updated == 1
    rec = list(mgr.records.values())[0]
    assert rec.bars_observed == 2
    assert rec.last_observed_candle_close_ms == c2.close_time


def test_idempotent_progression_sqlite_restart_persistence(tmp_path: Path) -> None:
    """Verify last_observed_candle_close_ms is persisted across SQLite close and reopen."""
    db_file = tmp_path / "tracking_test.db"
    mgr = ForwardTrackingManager(
        backend=BACKEND_SQLITE,
        db_path_or_url=db_file,
        max_expiry_bars=48,
    )
    plan = TradePlanCalculator().calculate_trade_plan(
        signal="BUY",
        entry_reference=50000.0,
        atr=500.0,
        symbol="BTCUSDT",
        timeframe="1h",
        candle_close_time=1_700_000_000_000,
    )
    mgr.record_decision(
        symbol="BTCUSDT",
        timeframe="1h",
        candle_close_time=1_700_000_000_000,
        baseline_signal="BUY",
        multi_factor_result=make_dummy_mf_result(is_approved=True),
        trade_plan=plan,
    )

    c1 = Candle("BTCUSDT", "1h", 1_700_000_000_000, 50000.0, 50100.0, 49900.0, 50050.0, 100.0, 1_700_003_599_999, True)
    c2 = Candle("BTCUSDT", "1h", 1_700_003_600_000, 50050.0, 50200.0, 49950.0, 50100.0, 120.0, 1_700_007_199_999, True)
    mgr.update_outcomes([c1, c2])
    mgr.close()

    # Reopen fresh manager against same SQLite DB
    mgr2 = ForwardTrackingManager(
        backend=BACKEND_SQLITE,
        db_path_or_url=db_file,
        max_expiry_bars=48,
    )
    recs = list(mgr2.records.values())
    assert len(recs) == 1
    assert recs[0].bars_observed == 2
    assert recs[0].last_observed_candle_close_ms == c2.close_time

    # Reprocess [c1, c2] again after restart: MUST BE 0 UPDATES
    reprocess_count = mgr2.update_outcomes([c1, c2])
    assert reprocess_count == 0
    assert mgr2.records[recs[0].signal_id].bars_observed == 2
    mgr2.close()


def test_historical_record_marker_compatibility_derivation() -> None:
    """Verify historical record lacking last_observed_candle_close_ms derives it safely."""
    # Active record with 2 bars observed in 1h timeframe
    rec = ForwardTrackedRecord(
        signal_id="BTCUSDT_1h_1700000000000_BUY",
        symbol="BTCUSDT",
        timeframe="1h",
        direction="BUY",
        candle_close_time=1_700_000_000_000,
        baseline_signal="BUY",
        baseline_rationale="",
        is_approved=True,
        evidence_score=80.0,
        approval_reason="",
        rejection_reasons=[],
        conflicting_factors=[],
        technical_summary="",
        volume_summary="",
        market_context_summary="",
        news_summary="",
        entry_reference=50000.0,
        stop_loss=49000.0,
        take_profit_1=52000.0,
        take_profit_2=53000.0,
        take_profit_3=54000.0,
        risk_distance=1000.0,
        status=TRACKING_STATUS_ACTIVE,
        fill_price=50000.0,
        fill_time_ms=1_700_000_000_000,
        bars_observed=2,
    )
    # Expected derived: fill_time_ms + 2 * 3600000 - 1 = 1700007199999
    expected_ms = 1_700_000_000_000 + (2 * 3_600_000) - 1
    assert rec.last_observed_candle_close_ms == expected_ms
    assert rec.baseline_last_observed_candle_close_ms == expected_ms


def test_expire_delisted_symbol_safely(tmp_path: Path) -> None:
    """Verify permanent symbol delisting transitions records safely without fabricated exit prices."""
    state_file = tmp_path / "tracking_delist.json"
    mgr = ForwardTrackingManager(state_file_path=state_file, max_expiry_bars=48)

    # 1. Approved setup that becomes active
    plan1 = TradePlanCalculator().calculate_trade_plan(
        signal="BUY",
        entry_reference=100.0,
        atr=5.0,
        symbol="DELISTUSDT",
        timeframe="1h",
        candle_close_time=1_700_000_000_000,
    )
    mgr.record_decision(
        symbol="DELISTUSDT",
        timeframe="1h",
        candle_close_time=1_700_000_000_000,
        baseline_signal="BUY",
        multi_factor_result=make_dummy_mf_result(is_approved=True),
        trade_plan=plan1,
    )
    c_fill = Candle("DELISTUSDT", "1h", 1_700_000_000_000, 100.0, 101.0, 99.0, 100.5, 50.0, 1_700_003_599_999, True)
    mgr.update_outcomes([c_fill])

    # 2. Setup that remains pending (no candle after decision)
    plan2 = TradePlanCalculator().calculate_trade_plan(
        signal="BUY",
        entry_reference=200.0,
        atr=10.0,
        symbol="DELISTUSDT",
        timeframe="1h",
        candle_close_time=1_700_003_600_000,
    )
    mgr.record_decision(
        symbol="DELISTUSDT",
        timeframe="1h",
        candle_close_time=1_700_003_600_000,
        baseline_signal="BUY",
        multi_factor_result=make_dummy_mf_result(is_approved=False),
        trade_plan=plan2,
    )

    # Confirm initial states
    recs = list(mgr.records.values())
    active_rec = next(r for r in recs if r.status == TRACKING_STATUS_ACTIVE)
    pending_rec = next(r for r in recs if r.baseline_status == TRACKING_STATUS_PENDING)

    # Expire delisted symbol
    delisted_count = mgr.expire_delisted_symbol("DELISTUSDT", reason="Binance delisting notice")
    assert delisted_count == 2

    # Verify active position: expired, NO exit price, net pnl equals entry fee loss
    assert active_rec.status == TRACKING_STATUS_EXPIRED
    assert active_rec.outcome == TRACKING_OUTCOME_DELISTED
    assert active_rec.exit_price is None, "Delisted active trade must not have fabricated exit price"
    assert active_rec.gross_pnl is None
    assert active_rec.net_pnl is not None and active_rec.net_pnl < 0.0
    assert active_rec.net_pnl == -active_rec.fees_paid

    # Verify pending position: expired, NO fees, 0 pnl
    assert pending_rec.baseline_status == TRACKING_STATUS_EXPIRED
    assert pending_rec.baseline_outcome == TRACKING_OUTCOME_DELISTED
    assert pending_rec.baseline_fill_price is None
    assert pending_rec.baseline_net_pnl == 0.0

    # Ensure terminal records cannot be processed again by update_outcomes
    more_candles = [
        Candle("DELISTUSDT", "1h", 1_700_003_600_000, 100.5, 105.0, 95.0, 102.0, 80.0, 1_700_007_199_999, True),
    ]
    reprocessed = mgr.update_outcomes(more_candles)
    assert reprocessed == 0
    assert active_rec.status == TRACKING_STATUS_EXPIRED


def test_max_expiry_bars_new_default_and_historical_preservation(tmp_path: Path) -> None:
    """Verify new records default to 48 bars while historical records retain 50 bars and respect it during expiry."""
    state_file = tmp_path / "tracking_expiry.json"
    mgr = ForwardTrackingManager(state_file_path=state_file)
    assert mgr._max_expiry_bars == 48

    tp_calc = TradePlanCalculator()

    # 1. New record without overrides: defaults to 48
    plan48 = tp_calc.calculate_trade_plan(
        signal="BUY",
        entry_reference=100.0,
        atr=5.0,
        symbol="BTCUSDT",
        timeframe="1h",
        candle_close_time=1_700_000_000_000,
    )
    rec_new = mgr.record_decision(
        symbol="BTCUSDT",
        timeframe="1h",
        candle_close_time=1_700_000_000_000,
        baseline_signal="BUY",
        multi_factor_result=make_dummy_mf_result(is_approved=True),
        trade_plan=plan48,
    )
    assert rec_new.execution_assumptions["max_expiry_bars"] == 48

    # 2. Historical record with stored 50-bar assumption: must retain 50
    plan50 = tp_calc.calculate_trade_plan(
        signal="BUY",
        entry_reference=200.0,
        atr=10.0,
        symbol="ETHUSDT",
        timeframe="1h",
        candle_close_time=1_700_000_000_000,
    )
    rec_hist = mgr.record_decision(
        symbol="ETHUSDT",
        timeframe="1h",
        candle_close_time=1_700_000_000_000,
        baseline_signal="BUY",
        multi_factor_result=make_dummy_mf_result(is_approved=True),
        trade_plan=plan50,
        execution_assumptions={
            "fee_rate": 0.001,
            "slippage_rate": 0.0005,
            "trade_notional_usd": 1000.0,
            "initial_capital": 10000.0,
            "max_expiry_bars": 50,
            "conservative_same_candle": True,
            "fill_model": "NEXT_BAR_OPEN",
        },
    )
    assert rec_hist.execution_assumptions["max_expiry_bars"] == 50

    # Fill both records on candle 1
    c1 = Candle("BTCUSDT", "1h", 1_700_000_000_000, 100.0, 101.0, 99.0, 100.2, 50.0, 1_700_003_599_999, True)
    c1_eth = Candle("ETHUSDT", "1h", 1_700_000_000_000, 200.0, 202.0, 198.0, 200.5, 50.0, 1_700_003_599_999, True)
    mgr.update_outcomes([c1, c1_eth])
    assert rec_new.status == TRACKING_STATUS_ACTIVE
    assert rec_hist.status == TRACKING_STATUS_ACTIVE

    # Generate 47 more non-triggering candles (total 48 observed bars for each)
    candles_47_btc = []
    candles_47_eth = []
    for i in range(1, 48):
        t_open = 1_700_000_000_000 + i * 3600_000
        t_close = t_open + 3600_000 - 1
        candles_47_btc.append(Candle("BTCUSDT", "1h", t_open, 100.0, 101.0, 99.0, 100.0, 10.0, t_close, True))
        candles_47_eth.append(Candle("ETHUSDT", "1h", t_open, 200.0, 201.0, 199.0, 200.0, 10.0, t_close, True))

    mgr.update_outcomes(candles_47_btc + candles_47_eth)
    assert rec_new.bars_observed == 48
    assert rec_hist.bars_observed == 48

    # At 48 bars, rec_new (48-bar default) MUST expire, while rec_hist (50-bar assumption) MUST REMAIN ACTIVE!
    assert rec_new.status == TRACKING_STATUS_EXPIRED
    assert rec_new.outcome == TRACKING_OUTCOME_EXPIRED
    assert rec_hist.status == TRACKING_STATUS_ACTIVE, "Historical 50-bar record must not expire at 48 bars"

    # Progress 2 more candles for ETH: reaching 50 bars
    candles_2_eth = []
    for i in range(48, 50):
        t_open = 1_700_000_000_000 + i * 3600_000
        t_close = t_open + 3600_000 - 1
        candles_2_eth.append(Candle("ETHUSDT", "1h", t_open, 200.0, 201.0, 199.0, 200.0, 10.0, t_close, True))

    mgr.update_outcomes(candles_2_eth)
    assert rec_hist.bars_observed == 50
    assert rec_hist.status == TRACKING_STATUS_EXPIRED
    assert rec_hist.outcome == TRACKING_OUTCOME_EXPIRED
