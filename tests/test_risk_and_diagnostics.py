"""Tests for Active Paper Position Risk & Signal Scoring Diagnostics Modules.

Verifies:
- BUY and SELL position mark-to-market calculations with fee and slippage modeling.
- Distance to Stop-Loss and Take-Profit calculations for both directions.
- Staleness and unavailable mark price detection without inventing data.
- Handling of PENDING_FILL positions (no PnL, pending fill status).
- Signal scoring diagnostics decomposition and overlapping rejection reason tallying.
- Separation of unrealized paper MTM from completed realized trade accounting.
"""

from __future__ import annotations

import time
import pytest

from src.candlestick import Candle
from src.market_data import ValidationError
from src.position_risk import (
    MARK_STATUS_FRESH,
    MARK_STATUS_STALE,
    MARK_STATUS_UNAVAILABLE,
    PORTFOLIO_BASELINE,
    PORTFOLIO_FILTERED,
    STATUS_ACTIVE,
    STATUS_PENDING,
    evaluate_position_risk,
    generate_active_positions_risk_report,
)
from src.scoring_diagnostics import (
    decompose_evidence_score,
    generate_scoring_diagnostics_report,
)
from src.forward_tracking import ForwardTrackedRecord, create_forward_tracking_manager


def _make_closed_candle(
    symbol: str = "ETHUSDT",
    close_price: float = 2500.0,
    close_time: int = 1_700_000_000_000,
    timeframe: str = "1h",
) -> Candle:
    return Candle(
        symbol=symbol,
        timeframe=timeframe,
        open_time=close_time - 3_600_000,
        open_price=close_price - 10.0,
        high_price=close_price + 20.0,
        low_price=close_price - 20.0,
        close_price=close_price,
        volume=100.0,
        close_time=close_time,
        is_closed=True,
    )


class TestActivePositionRiskEvaluation:
    """Verify mark-to-market risk math and directional handling."""

    def test_buy_position_favorable_mark(self) -> None:
        """BUY position: mark > fill -> positive unrealized gross & net."""
        fill = 2000.0
        mark = 2100.0
        notional = 1000.0
        pos = evaluate_position_risk(
            signal_id="ETHUSDT_1h_1_BUY",
            symbol="ETHUSDT",
            timeframe="1h",
            portfolio=PORTFOLIO_FILTERED,
            direction="BUY",
            status=STATUS_ACTIVE,
            entry_fill_price=fill,
            entry_fill_time_ms=1000,
            stop_loss=1900.0,
            take_profit_1=2200.0,
            trade_notional_usd=notional,
            mark_price=mark,
            mark_timestamp_ms=2000,
            reference_time_ms=2000,
            fee_rate=0.001,
            slippage_rate=0.0005,
        )
        assert pos.direction == "BUY"
        assert pos.status == STATUS_ACTIVE
        assert pos.mark_status == MARK_STATUS_FRESH
        # Q = 1000 / 2000 = 0.5 ETH
        # Gross PnL = 0.5 * (2100 - 2000) = +$50.00
        assert pos.unrealized_gross_pnl == 50.0
        # Entry fee = 1000 * 0.001 = $1.00; Exit fee = 0.5 * 2100 * 0.001 = $1.05
        # Total fees = $2.05 -> Net PnL = 50.00 - 2.05 = +$47.95
        assert pos.unrealized_net_pnl == 47.95
        # Distance to SL: (2100 - 1900) / 2100 = 200 / 2100 = +9.52%
        assert pos.distance_to_sl_pct == 9.52
        # Distance to TP1: (2200 - 2100) / 2100 = 100 / 2100 = +4.76%
        assert pos.distance_to_tp1_pct == 4.76

    def test_sell_position_favorable_mark(self) -> None:
        """SELL position: mark < fill -> positive unrealized gross & net."""
        fill = 2500.0
        mark = 2400.0
        notional = 1000.0
        pos = evaluate_position_risk(
            signal_id="ETHUSDT_1h_2_SELL",
            symbol="ETHUSDT",
            timeframe="1h",
            portfolio=PORTFOLIO_BASELINE,
            direction="SELL",
            status=STATUS_ACTIVE,
            entry_fill_price=fill,
            entry_fill_time_ms=1000,
            stop_loss=2600.0,
            take_profit_1=2300.0,
            trade_notional_usd=notional,
            mark_price=mark,
            mark_timestamp_ms=2000,
            reference_time_ms=2000,
            fee_rate=0.001,
            slippage_rate=0.0005,
        )
        assert pos.direction == "SELL"
        # Q = 1000 / 2500 = 0.4 ETH
        # Gross PnL = 0.4 * (2500 - 2400) = +$40.00
        assert pos.unrealized_gross_pnl == 40.0
        # Entry fee = $1.00; Exit fee = 0.4 * 2400 * 0.001 = $0.96 -> Net = 40.00 - 1.96 = +$38.04
        assert pos.unrealized_net_pnl == 38.04
        # Distance to SL: (2600 - 2400) / 2400 = 200 / 2400 = +8.33%
        assert pos.distance_to_sl_pct == 8.33
        # Distance to TP1: (2400 - 2300) / 2400 = 100 / 2400 = +4.17%
        assert pos.distance_to_tp1_pct == 4.17

    def test_sell_position_adverse_mark(self) -> None:
        """SELL position: mark > fill -> negative unrealized gross & net."""
        fill = 2500.0
        mark = 2550.0
        notional = 1000.0
        pos = evaluate_position_risk(
            signal_id="ETHUSDT_1h_3_SELL",
            symbol="ETHUSDT",
            timeframe="1h",
            portfolio=PORTFOLIO_FILTERED,
            direction="SELL",
            status=STATUS_ACTIVE,
            entry_fill_price=fill,
            entry_fill_time_ms=1000,
            stop_loss=2600.0,
            take_profit_1=2300.0,
            trade_notional_usd=notional,
            mark_price=mark,
            mark_timestamp_ms=2000,
            reference_time_ms=2000,
        )
        # Q = 0.4 ETH; Gross PnL = 0.4 * (2500 - 2550) = -$20.00
        assert pos.unrealized_gross_pnl == -20.0
        assert pos.unrealized_net_pnl is not None
        assert pos.unrealized_net_pnl < -20.0

    def test_pending_fill_position(self) -> None:
        """PENDING_FILL position reports status PENDING_FILL and None for unrealized PnL."""
        pos = evaluate_position_risk(
            signal_id="ETHUSDT_1h_4_BUY",
            symbol="ETHUSDT",
            timeframe="1h",
            portfolio=PORTFOLIO_FILTERED,
            direction="BUY",
            status=STATUS_PENDING,
            entry_fill_price=None,
            entry_fill_time_ms=None,
            stop_loss=2400.0,
            take_profit_1=2600.0,
            mark_price=2500.0,
        )
        assert pos.status == STATUS_PENDING
        assert pos.unrealized_gross_pnl is None
        assert pos.unrealized_net_pnl is None
        assert pos.entry_fill_price is None

    def test_missing_mark_price(self) -> None:
        """When mark price is unavailable, mark_status is UNAVAILABLE and PnL is None."""
        pos = evaluate_position_risk(
            signal_id="SOLUSDT_1h_5_SELL",
            symbol="SOLUSDT",
            timeframe="1h",
            portfolio=PORTFOLIO_BASELINE,
            direction="SELL",
            status=STATUS_ACTIVE,
            entry_fill_price=100.0,
            entry_fill_time_ms=1000,
            stop_loss=110.0,
            take_profit_1=90.0,
            mark_price=None,
            mark_candle=None,
        )
        assert pos.mark_status == MARK_STATUS_UNAVAILABLE
        assert pos.unrealized_gross_pnl is None
        assert pos.unrealized_net_pnl is None

    def test_stale_mark_price_detected(self) -> None:
        """Closed candle older than 2.5 intervals is flagged as STALE."""
        candle_time = 1_000_000_000
        # 1h interval = 3,600,000 ms. 2.5 intervals = 9,000,000 ms.
        eval_time = candle_time + 10_000_000  # > 2.5 hours later
        c = _make_closed_candle(close_price=2500.0, close_time=candle_time, timeframe="1h")

        pos = evaluate_position_risk(
            signal_id="ETHUSDT_1h_6_BUY",
            symbol="ETHUSDT",
            timeframe="1h",
            portfolio=PORTFOLIO_FILTERED,
            direction="BUY",
            status=STATUS_ACTIVE,
            entry_fill_price=2450.0,
            entry_fill_time_ms=candle_time - 3_600_000,
            stop_loss=2400.0,
            take_profit_1=2600.0,
            mark_candle=c,
            reference_time_ms=eval_time,
        )
        assert pos.mark_status == MARK_STATUS_STALE

    def test_invalid_direction_raises(self) -> None:
        with pytest.raises(ValidationError, match="direction must be BUY or SELL"):
            evaluate_position_risk(
                signal_id="test",
                symbol="BTCUSDT",
                timeframe="1h",
                portfolio=PORTFOLIO_BASELINE,
                direction="HOLD",
                status=STATUS_ACTIVE,
                entry_fill_price=50000.0,
                entry_fill_time_ms=1000,
                stop_loss=48000.0,
                take_profit_1=52000.0,
            )


class TestActivePositionsRiskReport:
    """Verify aggregate report formatting and calculation."""

    def test_report_generation_and_formatting(self) -> None:
        c_eth = _make_closed_candle("ETHUSDT", close_price=2504.75, close_time=1791979199999)
        c_sol = _make_closed_candle("SOLUSDT", close_price=107.17, close_time=1791979199999)

        # Mock duck-typed ForwardTrackedRecord
        class MockRecord:
            def __init__(self, **kwargs):
                self.__dict__.update(kwargs)

        r1 = MockRecord(
            signal_id="ETHUSDT_1h_1791971999999_SELL",
            symbol="ETHUSDT",
            timeframe="1h",
            direction="SELL",
            is_approved=True,
            status="ACTIVE",
            fill_price=2495.80,
            fill_time_ms=1791972000000,
            stop_loss=2550.0,
            take_profit_1=2400.0,
            take_profit_2=None,
            take_profit_3=None,
            bars_observed=1,
            baseline_status="ACTIVE",
            baseline_fill_price=2495.80,
            baseline_fill_time_ms=1791972000000,
            baseline_bars_observed=1,
        )
        r2 = MockRecord(
            signal_id="SOLUSDT_1h_1791971999999_SELL",
            symbol="SOLUSDT",
            timeframe="1h",
            direction="SELL",
            is_approved=False,
            status="REJECTED",
            fill_price=None,
            fill_time_ms=None,
            stop_loss=115.0,
            take_profit_1=95.0,
            take_profit_2=None,
            take_profit_3=None,
            bars_observed=0,
            baseline_status="ACTIVE",
            baseline_fill_price=106.58,
            baseline_fill_time_ms=1791972000000,
            baseline_bars_observed=1,
        )

        rep = generate_active_positions_risk_report(
            [r1, r2],
            mark_candles={"ETHUSDT": c_eth, "SOLUSDT": c_sol},
            reference_time_ms=1791979199999,
        )

        # r1 produces 1 Filtered + 1 Baseline active pos; r2 produces 1 Baseline active pos (Filtered rejected)
        assert rep.active_positions_count == 3
        assert rep.pending_positions_count == 0
        assert rep.total_active_notional_usd == 3000.0
        assert rep.total_unrealized_gross_pnl is not None
        assert rep.total_unrealized_net_pnl is not None

        term = rep.format_terminal()
        assert "ACTIVE PAPER POSITIONS RISK & MARK-TO-MARKET AUDIT" in term
        assert "FILTERED" in term
        assert "BASELINE" in term
        assert "ETHUSDT" in term
        assert "SOLUSDT" in term


class TestSignalQualityDiagnostics:
    """Verify signal decomposition, reason tallying, and report generation."""

    def test_decompose_approved_candidate(self) -> None:
        data = {
            "signal_id": "BTCUSDT_1h_100_BUY",
            "symbol": "BTCUSDT",
            "timeframe": "1h",
            "direction": "BUY",
            "candle_close_time": 1_700_000_000_000,
            "evidence_score": 75.0,
            "is_approved": True,
            "approval_reason": "Approved BUY with 75.0/100",
            "rejection_reasons": [],
            "conflicting_factors": [],
            "mtf_component": "ALIGNED",
            "volume_component": "VOLUME_EXPANSION",
            "volume_rvol": 1.45,
            "btc_context_component": "SELF_REFERENCE",
            "news_component": "NEUTRAL",
            "missing_data_status": {},
        }
        diag = decompose_evidence_score(data, score_threshold=60.0)
        assert diag.is_approved is True
        assert diag.base_setup_points == 25.0
        assert diag.volume_points == 25.0
        assert diag.btc_context_points == 15.0
        assert diag.news_points == 5.0
        # 25 + 25 + 15 + 5 = 70 -> residual MTF points = 5.0
        assert diag.mtf_points == 5.0
        assert len(diag.rejection_reasons) == 0

    def test_decompose_rejected_candidate_multiple_reasons(self) -> None:
        data = {
            "signal_id": "ETHUSDT_1h_200_SELL",
            "symbol": "ETHUSDT",
            "timeframe": "1h",
            "direction": "SELL",
            "candle_close_time": 1_700_000_000_000,
            "evidence_score": 45.0,
            "is_approved": False,
            "approval_reason": "",
            "rejection_reasons": [
                "Higher timeframe technical trend conflicts with SELL",
                "Volume is deficient (0.40x baseline)",
                "Composite evidence score (45.0/100) is below required policy threshold",
            ],
            "conflicting_factors": ["multi_timeframe", "volume_deficient"],
            "mtf_component": "CONFLICTING",
            "volume_component": "DEFICIENT",
            "volume_rvol": 0.40,
            "btc_context_component": "NEUTRAL",
            "news_component": "UNAVAILABLE",
            "missing_data_status": {"missing_news": True},
        }
        diag = decompose_evidence_score(data, score_threshold=60.0)
        assert diag.is_approved is False
        assert len(diag.rejection_reasons) == 3
        assert len(diag.conflicting_factors) == 2
        assert diag.volume_points == 0.0

    def test_scoring_diagnostics_report_summary(self) -> None:
        recs = [
            {
                "signal_id": "BTCUSDT_1h_1_BUY",
                "symbol": "BTCUSDT",
                "timeframe": "1h",
                "candle_close_time": 1000,
                "evidence_score": 70.0,
                "is_approved": True,
                "approval_reason": "Approved",
                "rejection_reasons": [],
                "conflicting_factors": [],
                "mtf_component": "ALIGNED",
                "volume_component": "NEUTRAL",
                "btc_context_component": "SELF_REFERENCE",
                "news_component": "NEUTRAL",
            },
            {
                "signal_id": "ETHUSDT_1h_2_SELL",
                "symbol": "ETHUSDT",
                "timeframe": "1h",
                "candle_close_time": 2000,
                "evidence_score": 48.0,
                "is_approved": False,
                "approval_reason": "",
                "rejection_reasons": ["Volume is deficient"],
                "conflicting_factors": ["volume_deficient"],
                "mtf_component": "ALIGNED",
                "volume_component": "DEFICIENT",
                "btc_context_component": "NEUTRAL",
                "news_component": "NEUTRAL",
            },
        ]
        rep = generate_scoring_diagnostics_report(recs, score_threshold=60.0)
        assert rep.total_candidates == 2
        assert rep.approved_count == 1
        assert rep.rejected_count == 1
        assert rep.approval_rate_pct == 50.0
        assert rep.small_sample_warning is not None
        assert "Volume is deficient" in rep.rejection_reasons_tally

        term = rep.format_terminal()
        assert "SIGNAL QUALITY & SCORING DIAGNOSTICS AUDIT" in term
        assert "AVERAGE SCORE CONTRIBUTIONS" in term


class TestMilestone445Regression:
    """Regression test suite for Milestone 4.45 risk report bug fixes."""

    def test_real_trade_id_reporting_and_formatting(self) -> None:
        """Verify real trade ID is preserved in ActivePositionRisk and formatted in terminal output."""
        pos = evaluate_position_risk(
            trade_id=42,
            signal_id="ETHUSDT_1h_100_SELL",
            symbol="ETHUSDT",
            timeframe="1h",
            portfolio=PORTFOLIO_FILTERED,
            direction="SELL",
            status=STATUS_ACTIVE,
            entry_fill_price=2500.0,
            entry_fill_time_ms=1000,
            stop_loss=2550.0,
            take_profit_1=2450.0,
            trade_notional_usd=1000.0,
            mark_price=2480.0,
            max_expiry_bars=48,
            bars_observed=3,
        )
        assert pos.trade_id == 42
        d = pos.to_dict()
        assert d["trade_id"] == 42
        assert pos.max_expiry_bars == 48
        assert pos.remaining_bars == 45

        rep = generate_active_positions_risk_report([pos])
        term = rep.format_terminal()
        assert "42   FILTERED  ETHUSDT  SELL" in term
        assert "3/48" in term

    def test_expiry_assumptions_individual_record_preference(self) -> None:
        """Verify that stored execution_assumptions take precedence over manager default."""
        class MockRecord:
            def __init__(self, **kwargs):
                self.__dict__.update(kwargs)

        # 48-bar record (e.g. 1h timeframe forward tracking)
        r48 = MockRecord(
            signal_id="ETHUSDT_1h_48_SELL",
            symbol="ETHUSDT",
            timeframe="1h",
            direction="SELL",
            is_approved=True,
            status=STATUS_ACTIVE,
            fill_price=2500.0,
            fill_time_ms=1000,
            stop_loss=2550.0,
            take_profit_1=2450.0,
            take_profit_2=None,
            take_profit_3=None,
            bars_observed=5,
            execution_assumptions={"max_expiry_bars": 48},
            baseline_status="RESOLVED",
            trade_id=19,
        )
        # 50-bar record (e.g. historical 5m record)
        r50 = MockRecord(
            signal_id="ETHUSDT_5m_50_BUY",
            symbol="ETHUSDT",
            timeframe="5m",
            direction="BUY",
            is_approved=True,
            status=STATUS_ACTIVE,
            fill_price=2500.0,
            fill_time_ms=1000,
            stop_loss=2450.0,
            take_profit_1=2550.0,
            take_profit_2=None,
            take_profit_3=None,
            bars_observed=2,
            execution_assumptions={"max_expiry_bars": 50},
            baseline_status="RESOLVED",
            trade_id=20,
        )

        rep = generate_active_positions_risk_report([r48, r50], max_expiry_bars=99)
        assert len(rep.positions) == 2
        p48 = next(p for p in rep.positions if p.signal_id == "ETHUSDT_1h_48_SELL")
        p50 = next(p for p in rep.positions if p.signal_id == "ETHUSDT_5m_50_BUY")

        assert p48.max_expiry_bars == 48
        assert p48.remaining_bars == 43  # 48 - 5
        assert p48.trade_id == 19

        assert p50.max_expiry_bars == 50
        assert p50.remaining_bars == 48  # 50 - 2
        assert p50.trade_id == 20

    def test_expiry_assumptions_fallback_to_default(self) -> None:
        """When execution_assumptions is missing or lacks max_expiry_bars, fallback cleanly."""
        class MockRecord:
            def __init__(self, **kwargs):
                self.__dict__.update(kwargs)

        r_no_ea = MockRecord(
            signal_id="SOLUSDT_1h_no_ea_SELL",
            symbol="SOLUSDT",
            timeframe="1h",
            direction="SELL",
            is_approved=True,
            status=STATUS_PENDING,
            fill_price=None,
            fill_time_ms=None,
            stop_loss=110.0,
            take_profit_1=90.0,
            take_profit_2=None,
            take_profit_3=None,
            bars_observed=0,
            execution_assumptions={},
            baseline_status="RESOLVED",
        )
        rep = generate_active_positions_risk_report([r_no_ea], max_expiry_bars=50)
        assert len(rep.positions) == 1
        pos = rep.positions[0]
        assert pos.max_expiry_bars == 50
        assert pos.remaining_bars == 50
        assert pos.status == STATUS_PENDING

    def test_sqlalchemy_papertrade_model_ducktyping(self, tmp_path) -> None:
        """Verify SQLAlchemy PaperTrade duck-typing reads metadata from parent signal_evaluation."""
        from src.database import create_db_engine, create_session_factory, Base
        from src.database_models import SignalEvaluation, PaperTrade

        db_path = tmp_path / "test_risk_report.db"
        engine = create_db_engine(f"sqlite:///{db_path}")
        Base.metadata.create_all(bind=engine)
        Session = create_session_factory(engine)

        with Session() as session:
            se = SignalEvaluation(
                signal_id="ETHUSDT_1h_999_SELL",
                symbol="ETHUSDT",
                timeframe="1h",
                direction="SELL",
                candle_close_time=1791982800000,
                created_at_utc="2026-10-14T13:00:00Z",
                updated_at_utc="2026-10-14T13:00:00Z",
                baseline_signal="SELL",
                baseline_rationale="Bearish breakdown",
                is_approved=True,
                final_decision="APPROVED",
                evidence_score=85.0,
                approval_reason="Strong confluence",
                rejection_reasons=[],
                conflicting_factors=[],
                technical_summary="Bearish trend",
                volume_summary="Expansion",
                market_context_summary="Aligned",
                news_summary="Neutral",
                mtf_component="ALIGNED",
                volume_component="VOLUME_EXPANSION",
                btc_context_component="ALIGNED",
                news_component="NEUTRAL",
                missing_data_status={},
                execution_assumptions={"max_expiry_bars": 48},
                entry_reference=2500.0,
                stop_loss=2550.0,
                take_profit_1=2425.0,
                risk_distance=50.0,
            )
            session.add(se)
            session.flush()

            pt = PaperTrade(
                signal_id=se.signal_id,
                portfolio_type="FILTERED",
                status="ACTIVE",
                outcome="",
                fill_price=2498.0,
                fill_time_ms=1791982800000,
                bars_observed=2,
            )
            session.add(pt)
            session.commit()

            # Eagerly load trade with parent signal_evaluation
            from sqlalchemy.orm import joinedload
            from sqlalchemy import select
            loaded_trade = session.scalar(
                select(PaperTrade)
                .options(joinedload(PaperTrade.signal_evaluation))
                .where(PaperTrade.id == pt.id)
            )
            session.expunge_all()

        # Run report generation on loaded PaperTrade model
        rep = generate_active_positions_risk_report([loaded_trade], mark_prices={"ETHUSDT": 2450.0})
        assert len(rep.positions) == 1
        pos = rep.positions[0]
        assert pos.trade_id == loaded_trade.id
        assert pos.symbol == "ETHUSDT"
        assert pos.direction == "SELL"
        assert pos.entry_fill_price == 2498.0
        assert pos.stop_loss == 2550.0
        assert pos.take_profit_1 == 2425.0
        assert pos.max_expiry_bars == 48
        assert pos.remaining_bars == 46  # 48 - 2
        assert pos.unrealized_gross_pnl is not None
        assert pos.unrealized_gross_pnl > 0  # 2498 fill - 2450 mark > 0

    def test_papertrade_missing_direction_skips_safely(self) -> None:
        """PaperTrade with missing or unresolvable direction is skipped safely without fabricating data."""
        class MockBrokenTrade:
            def __init__(self):
                self.signal_id = "MALFORMED_SIGNAL"
                self.portfolio_type = "FILTERED"
                self.status = "ACTIVE"
                self.fill_price = 100.0
                self.fill_time_ms = 1000
                self.bars_observed = 1
                # No direction, no signal_evaluation

        rep = generate_active_positions_risk_report([MockBrokenTrade()])
        assert len(rep.positions) == 0
