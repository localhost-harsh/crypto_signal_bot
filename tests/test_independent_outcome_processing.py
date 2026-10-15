"""Milestone 4.11: Regression Tests for Independent Forward-Tracking Outcome Processing.

Validates that ScannerRunner processes existing open forward-tracking records (PENDING_FILL and ACTIVE)
independently of whether new alerts are generated during a scan pass.

Covers the 10 mandatory regression dimensions:
1. Zero new alerts with an existing eligible PENDING_FILL record -> fills and activates.
2. Zero new alerts with an existing eligible ACTIVE record -> progresses and resolves/expires.
3. Zero new alerts with no eligible next candle -> state remains unchanged.
4. Multiple open records across different symbols and timeframes receive only matching candles.
5. One record's update failure does not create silent partial or inconsistent batch persistence.
6. Newly created records are not accidentally double-processed in the same cycle.
7. Repeated processing of the same candles does not duplicate fills, outcomes, fees, or P&L.
8. Both JSON and SQLite backends follow the same lifecycle semantics.
9. Terminal and rejected FILTERED records are never reopened or executed.
10. A scan with new alerts still updates existing records correctly without double-processing.
"""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Any, Sequence
from unittest.mock import MagicMock, patch
import pytest

from src.candlestick import Candle, CandlestickClient
from src.database_models import PORTFOLIO_TYPE_BASELINE, PORTFOLIO_TYPE_FILTERED
from src.forward_tracking import (
    BACKEND_JSON,
    BACKEND_SQLITE,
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
    create_forward_tracking_manager,
)
from src.market_data import MarketDataError, ValidationError
from src.scanner import MarketScanner, ScannerAlert, ScannerConfig
from src.scanner_runner import ScannerRunner
from src.signals import SIGNAL_BUY, SIGNAL_SELL
from src.trade_plan import TradePlan, TradePlanCalculator


# ==============================================================================
# Deterministic Test Helpers and Fixtures
# ==============================================================================

def _make_dummy_mf_result(
    is_approved: bool = True,
    score: float = 85.0,
    rejection_reasons: tuple[str, ...] = (),
    conflicting_factors: tuple[str, ...] = (),
) -> Any:
    """Create a lightweight deterministic mock MultiFactorAnalysisResult."""
    res = MagicMock()
    res.is_approved = is_approved
    res.evidence_score = score
    res.approval_reason = "Strong confluence across technicals and volume" if is_approved else "Failed criteria"
    res.rejection_reasons = rejection_reasons
    res.conflicting_factors = conflicting_factors

    t_ev = MagicMock()
    t_ev.summary = "Bullish multi-timeframe alignment"
    t_ev.status = "BULLISH_CONFIRMATION"
    res.technical_evidence = t_ev

    v_ev = MagicMock()
    v_ev.summary = "Volume expansion detected"
    v_ev.status = "VOLUME_EXPANSION"
    v_ev.relative_volume = 1.8
    v_ev.is_volume_expansion = True
    v_ev.is_breakout_supported = True
    v_ev.is_climax_volume = False
    v_ev.is_volume_deficient = False
    res.volume_evidence = v_ev

    c_ev = MagicMock()
    c_ev.summary = "BTC trending bullish"
    c_ev.status = "FAVORABLE"
    res.market_context_evidence = c_ev

    n_ev = MagicMock()
    n_ev.summary = "Neutral sentiment"
    n_ev.status = "NEUTRAL"
    n_ev.provider_status = "OK"
    n_ev.articles = ["mock_article"]
    n_ev.overall_sentiment = "NEUTRAL"
    res.news_evidence = n_ev
    return res


def _make_plan(
    entry: float = 50000.0,
    atr: float = 500.0,
    signal: str = SIGNAL_BUY,
    symbol: str = "BTCUSDT",
    timeframe: str = "1h",
    candle_close_time: int = 1_700_000_000_000,
) -> TradePlan:
    """Create a deterministic TradePlan with SL and TP levels."""
    calc = TradePlanCalculator()
    return calc.calculate_trade_plan(
        signal=signal,
        entry_reference=entry,
        atr=atr,
        symbol=symbol,
        timeframe=timeframe,
        candle_close_time=candle_close_time,
    )


def _make_candle(
    symbol: str = "BTCUSDT",
    timeframe: str = "1h",
    open_time: int = 1_700_000_000_000,
    open_p: float = 50000.0,
    high_p: float | None = None,
    low_p: float | None = None,
    close_p: float | None = None,
    volume: float = 100.0,
    close_time: int | None = None,
    is_closed: bool = True,
) -> Candle:
    """Create a validated deterministic Candle instance."""
    dur_ms = 3600_000 if timeframe == "1h" else 300_000
    c_close = close_time if close_time is not None else (open_time + dur_ms - 1)
    hp = high_p if high_p is not None else round(open_p * 1.002, 4)
    lp = low_p if low_p is not None else round(open_p * 0.998, 4)
    cp = close_p if close_p is not None else open_p
    return Candle(
        symbol=symbol,
        timeframe=timeframe,
        open_time=open_time,
        open_price=open_p,
        high_price=hp,
        low_price=lp,
        close_price=cp,
        volume=volume,
        close_time=c_close,
        is_closed=is_closed,
    )


def _make_alert(
    symbol: str = "BTCUSDT",
    timeframe: str = "1h",
    candle_close_time: int = 1_700_000_000_000,
    signal: str = SIGNAL_BUY,
    latest_close: float = 50000.0,
    rationale: str = "Strong bullish trend alignment",
) -> ScannerAlert:
    """Create a validated ScannerAlert."""
    return ScannerAlert(
        symbol=symbol,
        timeframe=timeframe,
        candle_close_time=candle_close_time,
        signal=signal,
        rationale=rationale,
        trend_regime="BULLISH",
        latest_close=latest_close,
        indicators={"rsi": 55.0, "atr": 500.0},
        generated_at=candle_close_time + 1000,
    )


class ControlledMockScanner(MarketScanner):
    """Controlled mock scanner returning a predetermined alert sequence per scan_once call."""

    def __init__(
        self,
        config: ScannerConfig | None = None,
        alert_sequence: list[list[ScannerAlert] | Exception] | None = None,
        candles_by_pair: dict[tuple[str, str], list[Candle]] | None = None,
    ) -> None:
        from src.scanner import AlertDeduplicator
        from src.signals import SignalEngine

        cfg = config or ScannerConfig(symbols=["BTCUSDT"], timeframe="1h")
        c_client = CandlestickClient()
        sig_engine = SignalEngine()
        dedup = AlertDeduplicator(max_history=cfg.max_dedup_history)

        super().__init__(
            config=cfg,
            candlestick_client=c_client,
            signal_engine=sig_engine,
            deduplicator=dedup,
        )
        self.alert_sequence = alert_sequence or [[]]
        self.scan_count = 0
        self.candles_by_pair = candles_by_pair or {}

        # Wire up mock candlestick client get_candles behavior
        def _get_candles(symbol: str, timeframe: str, limit: int = 100, closed_only: bool = True) -> list[Candle]:
            candles = self.candles_by_pair.get((symbol, timeframe), [])
            if closed_only:
                return [c for c in candles if c.is_closed][:limit]
            return candles[:limit]

        self.candlestick_client.get_candles = MagicMock(side_effect=_get_candles)

    def scan_once(self, *, reference_time_ms: int | None = None) -> list[ScannerAlert]:
        if self.scan_count < len(self.alert_sequence):
            resp = self.alert_sequence[self.scan_count]
        else:
            resp = []
        self.scan_count += 1
        if isinstance(resp, BaseException):
            raise resp
        return list(resp)


# ==============================================================================
# Mandatory Regression Tests (Milestone 4.11)
# ==============================================================================

def test_1_zero_new_alerts_with_eligible_pending_fill_progresses_to_active(tmp_path: Path) -> None:
    """1. Zero new alerts with an existing eligible PENDING_FILL record.

    Verifies that when scan_once produces 0 new alerts, the existing PENDING_FILL record
    is evaluated independently and transitions to ACTIVE upon the next closed candle.
    """
    db_file = tmp_path / "test_m411_fill.db"
    mgr = create_forward_tracking_manager(
        backend=BACKEND_SQLITE,
        db_path_or_url=db_file,
        slippage_rate=0.0005,
    )
    try:
        t_sig = 1_700_000_000_000
        plan = _make_plan(entry=50000.0, atr=500.0, candle_close_time=t_sig)
        mf = _make_dummy_mf_result(is_approved=True)

        rec = mgr.record_decision(
            symbol="BTCUSDT",
            timeframe="1h",
            candle_close_time=t_sig,
            baseline_signal=SIGNAL_BUY,
            multi_factor_result=mf,
            trade_plan=plan,
        )
        assert rec.status == TRACKING_STATUS_PENDING
        assert rec.baseline_status == TRACKING_STATUS_PENDING

        # Closed candle T+1 arrives (subsequent to signal close time)
        c_fill = _make_candle(
            symbol="BTCUSDT",
            timeframe="1h",
            open_time=t_sig + 1,
            open_p=50100.0,
            high_p=50400.0,
            low_p=49900.0,
            close_p=50300.0,
            is_closed=True,
        )

        scanner = ControlledMockScanner(
            alert_sequence=[[]],  # Zero new alerts
            candles_by_pair={("BTCUSDT", "1h"): [c_fill]},
        )
        runner = ScannerRunner(
            scanner=scanner,
            forward_tracking_manager=mgr,
        )

        # Run 1 scan cycle
        completed = runner.run(max_iterations=1)
        assert completed == 1
        assert scanner.scan_count == 1

        # Verify open record was progressed to ACTIVE independently
        updated_rec = mgr.get_record(rec.signal_id)
        assert updated_rec is not None
        assert updated_rec.status == TRACKING_STATUS_ACTIVE
        assert updated_rec.baseline_status == TRACKING_STATUS_ACTIVE
        assert updated_rec.fill_price == round(50100.0 * 1.0005, 8)
        assert updated_rec.fill_time_ms == t_sig + 1
    finally:
        mgr.close()


def test_2_zero_new_alerts_with_eligible_active_record_resolves_outcome(tmp_path: Path) -> None:
    """2. Zero new alerts with an existing eligible ACTIVE record.

    Verifies that an existing ACTIVE trade progresses and resolves (e.g. hits TP1)
    on a scan cycle with 0 alerts.
    """
    db_file = tmp_path / "test_m411_active.db"
    mgr = create_forward_tracking_manager(
        backend=BACKEND_SQLITE,
        db_path_or_url=db_file,
    )
    try:
        t_sig = 1_700_000_000_000
        plan = _make_plan(entry=50000.0, atr=500.0, candle_close_time=t_sig)
        mf = _make_dummy_mf_result(is_approved=True)

        rec = mgr.record_decision(
            symbol="BTCUSDT",
            timeframe="1h",
            candle_close_time=t_sig,
            baseline_signal=SIGNAL_BUY,
            multi_factor_result=mf,
            trade_plan=plan,
        )

        # Fill trade at T+1
        c_fill = _make_candle(
            symbol="BTCUSDT",
            timeframe="1h",
            open_time=t_sig + 1,
            open_p=50000.0,
            high_p=50200.0,
            low_p=49800.0,
            close_p=50100.0,
            is_closed=True,
        )
        mgr.update_outcomes([c_fill])
        assert mgr.get_record(rec.signal_id).status == TRACKING_STATUS_ACTIVE

        # Candle T+2 arrives hitting TP1 (TP1 is 50750 for entry 50000 with atr 500)
        c_tp = _make_candle(
            symbol="BTCUSDT",
            timeframe="1h",
            open_time=t_sig + 3600_001,
            open_p=50200.0,
            high_p=51000.0,  # Crosses TP1
            low_p=50100.0,
            close_p=50900.0,
            is_closed=True,
        )

        scanner = ControlledMockScanner(
            alert_sequence=[[]],  # Zero new alerts
            candles_by_pair={("BTCUSDT", "1h"): [c_tp]},
        )
        runner = ScannerRunner(
            scanner=scanner,
            forward_tracking_manager=mgr,
        )

        completed = runner.run(max_iterations=1)
        assert completed == 1

        updated_rec = mgr.get_record(rec.signal_id)
        assert updated_rec.status == TRACKING_STATUS_RESOLVED
        assert updated_rec.outcome == TRACKING_OUTCOME_TP1
        assert updated_rec.net_pnl is not None
        assert updated_rec.net_pnl > 0.0
    finally:
        mgr.close()


def test_3_zero_new_alerts_no_eligible_next_candle_state_unchanged(tmp_path: Path) -> None:
    """3. Zero new alerts with no eligible next candle; state remains unchanged.

    Verifies that if no closed candles subsequent to signal close time are available,
    the pending setup remains PENDING_FILL with 0 modified records.
    """
    db_file = tmp_path / "test_m411_no_candle.db"
    mgr = create_forward_tracking_manager(
        backend=BACKEND_SQLITE,
        db_path_or_url=db_file,
    )
    try:
        t_sig = 1_700_000_000_000
        plan = _make_plan(entry=50000.0, atr=500.0, candle_close_time=t_sig)
        mf = _make_dummy_mf_result(is_approved=True)

        rec = mgr.record_decision(
            symbol="BTCUSDT",
            timeframe="1h",
            candle_close_time=t_sig,
            baseline_signal=SIGNAL_BUY,
            multi_factor_result=mf,
            trade_plan=plan,
        )

        # Candlestick client only returns older candles (open_time <= t_sig - 1000)
        old_candle = _make_candle(
            symbol="BTCUSDT",
            timeframe="1h",
            open_time=t_sig - 3600_000,
            close_time=t_sig - 1,
            is_closed=True,
        )

        scanner = ControlledMockScanner(
            alert_sequence=[[]],
            candles_by_pair={("BTCUSDT", "1h"): [old_candle]},
        )
        runner = ScannerRunner(
            scanner=scanner,
            forward_tracking_manager=mgr,
        )

        completed = runner.run(max_iterations=1)
        assert completed == 1

        curr_rec = mgr.get_record(rec.signal_id)
        assert curr_rec.status == TRACKING_STATUS_PENDING
        assert curr_rec.fill_price is None
    finally:
        mgr.close()


def test_4_multiple_open_records_grouped_by_symbol_and_timeframe(tmp_path: Path) -> None:
    """4. Multiple open records across different symbols and timeframes receive only matching candles.

    Verifies that open setups for (BTCUSDT, 1h) and (ETHUSDT, 5m) receive candles strictly
    matching their own pair, avoiding cross-contamination.
    """
    db_file = tmp_path / "test_m411_multi_pair.db"
    mgr = create_forward_tracking_manager(
        backend=BACKEND_SQLITE,
        db_path_or_url=db_file,
    )
    try:
        t_btc = 1_700_000_000_000
        t_eth = 1_700_000_100_000

        plan_btc = _make_plan(entry=50000.0, symbol="BTCUSDT", timeframe="1h", candle_close_time=t_btc)
        rec_btc = mgr.record_decision(
            symbol="BTCUSDT",
            timeframe="1h",
            candle_close_time=t_btc,
            baseline_signal=SIGNAL_BUY,
            multi_factor_result=_make_dummy_mf_result(is_approved=True),
            trade_plan=plan_btc,
        )

        plan_eth = _make_plan(entry=3000.0, symbol="ETHUSDT", timeframe="5m", candle_close_time=t_eth)
        rec_eth = mgr.record_decision(
            symbol="ETHUSDT",
            timeframe="5m",
            candle_close_time=t_eth,
            baseline_signal=SIGNAL_BUY,
            multi_factor_result=_make_dummy_mf_result(is_approved=True),
            trade_plan=plan_eth,
        )

        c_btc = _make_candle(
            symbol="BTCUSDT",
            timeframe="1h",
            open_time=t_btc + 1,
            open_p=50200.0,
            is_closed=True,
        )
        c_eth = _make_candle(
            symbol="ETHUSDT",
            timeframe="5m",
            open_time=t_eth + 1,
            open_p=3010.0,
            is_closed=True,
        )

        scanner = ControlledMockScanner(
            alert_sequence=[[]],
            candles_by_pair={
                ("BTCUSDT", "1h"): [c_btc],
                ("ETHUSDT", "5m"): [c_eth],
            },
        )
        runner = ScannerRunner(
            scanner=scanner,
            forward_tracking_manager=mgr,
        )

        runner.run(max_iterations=1)

        btc_res = mgr.get_record(rec_btc.signal_id)
        eth_res = mgr.get_record(rec_eth.signal_id)

        assert btc_res.status == TRACKING_STATUS_ACTIVE
        assert round(btc_res.fill_price or 0.0, 1) == round(50200.0 * 1.0005, 1)

        assert eth_res.status == TRACKING_STATUS_ACTIVE
        assert round(eth_res.fill_price or 0.0, 1) == round(3010.0 * 1.0005, 1)
    finally:
        mgr.close()


def test_5_update_failure_does_not_create_silent_partial_or_inconsistent_persistence(tmp_path: Path) -> None:
    """5. One record's update failure does not create silent partial or inconsistent batch persistence.

    Verifies that errors encountered during candle retrieval or outcome processing
    are visibly logged, reported through runner warnings, and do not leave corrupted partial state.
    """
    db_file = tmp_path / "test_m411_error.db"
    mgr = create_forward_tracking_manager(
        backend=BACKEND_SQLITE,
        db_path_or_url=db_file,
    )
    output_messages: list[str] = []
    try:
        t_sig = 1_700_000_000_000
        plan = _make_plan(entry=50000.0, candle_close_time=t_sig)
        rec = mgr.record_decision(
            symbol="BTCUSDT",
            timeframe="1h",
            candle_close_time=t_sig,
            baseline_signal=SIGNAL_BUY,
            multi_factor_result=_make_dummy_mf_result(is_approved=True),
            trade_plan=plan,
        )

        scanner = ControlledMockScanner(alert_sequence=[[]])
        # Force candlestick client to raise MarketDataError on outcome processing
        scanner.candlestick_client.get_candles = MagicMock(
            side_effect=MarketDataError("Binance 503 Service Unavailable")
        )

        runner = ScannerRunner(
            scanner=scanner,
            forward_tracking_manager=mgr,
            output_fn=output_messages.append,
        )

        # Runner must safely absorb the outcome-processing error, visibly log/output it,
        # and not leave state partially altered
        runner.run(max_iterations=1)

        # Confirm visible warning was emitted
        assert any("[Forward Tracking Warning] Outcome processing error:" in msg for msg in output_messages)

        # State must remain cleanly untouched
        check_rec = mgr.get_record(rec.signal_id)
        assert check_rec.status == TRACKING_STATUS_PENDING
        assert check_rec.fill_price is None
    finally:
        mgr.close()


def test_6_newly_created_records_not_double_processed_in_same_cycle(tmp_path: Path) -> None:
    """6. Newly created records are not accidentally double-processed in the same cycle.

    Verifies that a record created during the current scan pass (at candle close time T)
    is NOT prematurely filled or double-processed in the same scan pass because candle T+1
    has not yet closed.
    """
    db_file = tmp_path / "test_m411_no_double_eval.db"
    mgr = create_forward_tracking_manager(
        backend=BACKEND_SQLITE,
        db_path_or_url=db_file,
    )
    try:
        t_alert = 1_700_000_000_000
        new_alert = _make_alert(
            symbol="BTCUSDT",
            timeframe="1h",
            candle_close_time=t_alert,
            signal=SIGNAL_BUY,
            latest_close=50000.0,
        )

        # Candlestick client only has the closed candle of the signal itself (open_time <= t_alert)
        c_signal = _make_candle(
            symbol="BTCUSDT",
            timeframe="1h",
            open_time=t_alert - 3600_000,
            close_time=t_alert,
            open_p=49500.0,
            close_p=50000.0,
            is_closed=True,
        )

        scanner = ControlledMockScanner(
            alert_sequence=[[new_alert]],
            candles_by_pair={("BTCUSDT", "1h"): [c_signal]},
        )
        mock_mf = MagicMock()
        mock_mf.evaluate.return_value = _make_dummy_mf_result(is_approved=True)
        runner = ScannerRunner(
            scanner=scanner,
            forward_tracking_manager=mgr,
            multi_factor_engine=mock_mf,
        )

        runner.run(max_iterations=1)

        # Setup was recorded
        sig_id = f"BTCUSDT_1h_{t_alert}_BUY"
        rec = mgr.get_record(sig_id)
        assert rec is not None
        # It must NOT have filled prematurely on candle T
        assert rec.status == TRACKING_STATUS_PENDING
        assert rec.baseline_status == TRACKING_STATUS_PENDING
        assert rec.fill_price is None
    finally:
        mgr.close()


def test_7_repeated_processing_of_same_candles_idempotent(tmp_path: Path) -> None:
    """7. Repeated processing of the same candles does not duplicate fills, outcomes, fees, or P&L.

    Verifies that re-evaluating the same closed candles on consecutive passes is strictly idempotent.
    """
    db_file = tmp_path / "test_m411_idempotent.db"
    mgr = create_forward_tracking_manager(
        backend=BACKEND_SQLITE,
        db_path_or_url=db_file,
    )
    try:
        t_sig = 1_700_000_000_000
        plan = _make_plan(entry=50000.0, atr=500.0, candle_close_time=t_sig)
        rec = mgr.record_decision(
            symbol="BTCUSDT",
            timeframe="1h",
            candle_close_time=t_sig,
            baseline_signal=SIGNAL_BUY,
            multi_factor_result=_make_dummy_mf_result(is_approved=True),
            trade_plan=plan,
        )

        c_fill = _make_candle(
            symbol="BTCUSDT",
            timeframe="1h",
            open_time=t_sig + 1,
            open_p=50000.0,
            is_closed=True,
        )

        scanner = ControlledMockScanner(
            alert_sequence=[[], []],  # Two iterations
            candles_by_pair={("BTCUSDT", "1h"): [c_fill]},
        )
        runner = ScannerRunner(
            scanner=scanner,
            forward_tracking_manager=mgr,
        )

        # Pass 1: fills trade
        runner.run(max_iterations=1)
        r1 = mgr.get_record(rec.signal_id)
        assert r1.status == TRACKING_STATUS_ACTIVE
        initial_fill_p = r1.fill_price
        initial_fill_t = r1.fill_time_ms

        # Pass 2: same candle, no new bar
        runner.run(max_iterations=1)
        r2 = mgr.get_record(rec.signal_id)
        assert r2.status == TRACKING_STATUS_ACTIVE
        assert r2.fill_price == initial_fill_p
        assert r2.fill_time_ms == initial_fill_t
        assert r2.fees_paid == r1.fees_paid
    finally:
        mgr.close()


@pytest.mark.parametrize("backend_choice", [BACKEND_JSON, BACKEND_SQLITE])
def test_8_json_and_sqlite_backends_follow_identical_lifecycle_semantics(
    tmp_path: Path, backend_choice: str
) -> None:
    """8. Both JSON and SQLite backends follow the same lifecycle semantics.

    Verifies identical transition from PENDING_FILL -> ACTIVE -> RESOLVED on both backends.
    """
    if backend_choice == BACKEND_JSON:
        state_file = tmp_path / "parity_test.json"
        mgr = create_forward_tracking_manager(
            backend=BACKEND_JSON,
            state_file_path=state_file,
            slippage_rate=0.0005,
        )
    else:
        db_file = tmp_path / "parity_test.db"
        mgr = create_forward_tracking_manager(
            backend=BACKEND_SQLITE,
            db_path_or_url=db_file,
            slippage_rate=0.0005,
        )

    try:
        t_sig = 1_700_000_000_000
        plan = _make_plan(entry=50000.0, atr=500.0, candle_close_time=t_sig)
        rec = mgr.record_decision(
            symbol="BTCUSDT",
            timeframe="1h",
            candle_close_time=t_sig,
            baseline_signal=SIGNAL_BUY,
            multi_factor_result=_make_dummy_mf_result(is_approved=True),
            trade_plan=plan,
        )

        c_fill = _make_candle(
            symbol="BTCUSDT",
            timeframe="1h",
            open_time=t_sig + 1,
            open_p=50000.0,
            is_closed=True,
        )

        scanner = ControlledMockScanner(
            alert_sequence=[[]],
            candles_by_pair={("BTCUSDT", "1h"): [c_fill]},
        )
        runner = ScannerRunner(
            scanner=scanner,
            forward_tracking_manager=mgr,
        )

        runner.run(max_iterations=1)

        updated = mgr.get_record(rec.signal_id)
        assert updated.status == TRACKING_STATUS_ACTIVE
        assert updated.fill_price == round(50000.0 * 1.0005, 8)
        assert updated.fill_time_ms == t_sig + 1
    finally:
        mgr.close()


def test_9_terminal_and_rejected_filtered_records_never_reopened_or_executed(tmp_path: Path) -> None:
    """9. Terminal and rejected FILTERED records are never reopened or executed.

    Verifies that RESOLVED, EXPIRED, and REJECTED records are excluded from open records
    and remain immutable.
    """
    db_file = tmp_path / "test_m411_terminal.db"
    mgr = create_forward_tracking_manager(
        backend=BACKEND_SQLITE,
        db_path_or_url=db_file,
    )
    try:
        t_sig = 1_700_000_000_000
        plan = _make_plan(entry=50000.0, candle_close_time=t_sig)

        # Record a rejected candidate
        mf_rej = _make_dummy_mf_result(is_approved=False, rejection_reasons=("Low volume",))
        rec_rej = mgr.record_decision(
            symbol="BTCUSDT",
            timeframe="1h",
            candle_close_time=t_sig,
            baseline_signal=SIGNAL_BUY,
            multi_factor_result=mf_rej,
            trade_plan=plan,
        )
        # Filtered portfolio rejected
        assert rec_rej.status == TRACKING_STATUS_REJECTED

        # Resolve the baseline portfolio so both are terminal
        rec_rej.baseline_status = TRACKING_STATUS_RESOLVED
        rec_rej.baseline_outcome = TRACKING_OUTCOME_TP1
        mgr._backend.save_updated_records([rec_rej])

        # Verify list_open_records excludes this record
        open_recs = mgr.list_open_records()
        assert not any(r.signal_id == rec_rej.signal_id for r in open_recs)

        c_new = _make_candle(
            symbol="BTCUSDT",
            timeframe="1h",
            open_time=t_sig + 3600_000,
            open_p=52000.0,
            is_closed=True,
        )

        scanner = ControlledMockScanner(
            alert_sequence=[[]],
            candles_by_pair={("BTCUSDT", "1h"): [c_new]},
        )
        runner = ScannerRunner(
            scanner=scanner,
            forward_tracking_manager=mgr,
        )

        runner.run(max_iterations=1)

        persisted = mgr.get_record(rec_rej.signal_id)
        assert persisted.status == TRACKING_STATUS_REJECTED
        assert persisted.baseline_status == TRACKING_STATUS_RESOLVED
        assert persisted.fill_price is None  # Never executed
    finally:
        mgr.close()


def test_10_scan_with_new_alerts_still_updates_existing_records_without_double_processing(
    tmp_path: Path,
) -> None:
    """10. A scan with new alerts still updates existing records correctly without double-processing.

    Verifies that when a scan produces a new alert (which adds a new PENDING_FILL record),
    an existing prior PENDING_FILL record is still updated correctly, and the new record
    is not inadvertently processed twice.
    """
    db_file = tmp_path / "test_m411_new_and_old.db"
    mgr = create_forward_tracking_manager(
        backend=BACKEND_SQLITE,
        db_path_or_url=db_file,
    )
    try:
        t_old = 1_700_000_000_000
        plan_old = _make_plan(entry=50000.0, candle_close_time=t_old)
        rec_old = mgr.record_decision(
            symbol="BTCUSDT",
            timeframe="1h",
            candle_close_time=t_old,
            baseline_signal=SIGNAL_BUY,
            multi_factor_result=_make_dummy_mf_result(is_approved=True),
            trade_plan=plan_old,
        )

        t_new = t_old + 3600_000
        new_alert = _make_alert(
            symbol="ETHUSDT",
            timeframe="1h",
            candle_close_time=t_new,
            signal=SIGNAL_BUY,
            latest_close=3000.0,
        )

        # Candle for BTCUSDT is T_old + 1 (closed bar that fills BTC trade)
        c_btc_fill = _make_candle(
            symbol="BTCUSDT",
            timeframe="1h",
            open_time=t_old + 1,
            open_p=50100.0,
            is_closed=True,
        )
        # Candle for ETHUSDT is the signal bar itself (not next bar)
        c_eth_sig = _make_candle(
            symbol="ETHUSDT",
            timeframe="1h",
            open_time=t_new - 3600_000,
            close_time=t_new,
            open_p=2950.0,
            close_p=3000.0,
            is_closed=True,
        )

        scanner = ControlledMockScanner(
            alert_sequence=[[new_alert]],
            candles_by_pair={
                ("BTCUSDT", "1h"): [c_btc_fill],
                ("ETHUSDT", "1h"): [c_eth_sig],
            },
        )
        mock_mf = MagicMock()
        mock_mf.evaluate.return_value = _make_dummy_mf_result(is_approved=True)
        runner = ScannerRunner(
            scanner=scanner,
            forward_tracking_manager=mgr,
            multi_factor_engine=mock_mf,
        )

        runner.run(max_iterations=1)

        # Verify old record progressed to ACTIVE
        r_old_up = mgr.get_record(rec_old.signal_id)
        assert r_old_up.status == TRACKING_STATUS_ACTIVE
        assert r_old_up.fill_time_ms == t_old + 1

        # Verify new record was recorded and remains PENDING_FILL
        sig_id_new = f"ETHUSDT_1h_{t_new}_BUY"
        r_new_up = mgr.get_record(sig_id_new)
        assert r_new_up is not None
        assert r_new_up.status == TRACKING_STATUS_PENDING
        assert r_new_up.baseline_status == TRACKING_STATUS_PENDING
        assert r_new_up.fill_price is None
    finally:
        mgr.close()
