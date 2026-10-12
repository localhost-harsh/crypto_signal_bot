"""Tests for Paper Portfolio Performance Reporting and Risk Summaries (Phase 2E).

Validates deterministic JSON and Markdown report generation, accounting accuracy,
frictions (fees/slippage) tracking without double-counting, edge case handling,
drawdown and circuit breaker audit, period filtering, atomic safe export,
state file collision protection, non-mutating reporting invariants, and
ScannerRunner opt-in integration.
"""

from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from src.market_data import ValidationError
from src.paper_portfolio import (
    PaperPortfolioManager,
    PaperRiskConfig,
    PortfolioStateError,
)
from src.paper_reporting import (
    ClosedTradesSummary,
    OpenPositionReport,
    PaperPortfolioReport,
    ReportExportError,
    format_paper_portfolio_json,
    format_paper_portfolio_markdown_report,
    format_utc_display,
    format_utc_timestamp,
    generate_paper_portfolio_report,
    save_paper_portfolio_report,
)
from src.scanner import MarketScanner, ScannerConfig
from src.scanner_runner import ScannerRunner


# ==============================================================================
# Deterministic Test Fixtures
# ==============================================================================

@pytest.fixture
def risk_config() -> PaperRiskConfig:
    """Standard validated risk configuration."""
    return PaperRiskConfig(
        initial_cash=10_000.0,
        max_position_allocation_pct=0.20,
        fee_rate=0.001,         # 0.1%
        slippage_rate=0.0005,   # 0.05%
        min_trade_allocation_usd=10.0,
        max_open_positions=5,
        max_portfolio_exposure_pct=1.0,
        max_drawdown_limit_pct=0.15,
    )


@pytest.fixture
def empty_portfolio(risk_config: PaperRiskConfig) -> PaperPortfolioManager:
    """In-memory portfolio with no trades or positions."""
    return PaperPortfolioManager(config=risk_config)


@pytest.fixture
def sample_portfolio(risk_config: PaperRiskConfig) -> PaperPortfolioManager:
    """Portfolio populated with winning, losing, and open positions."""
    pm = PaperPortfolioManager(config=risk_config)

    # 1. Winning trade: BTC bought at 50,000, sold at 55,000
    pm.buy("BTCUSDT", reference_price=50_000.0, timestamp_ms=1_700_000_000_000)
    pm.sell("BTCUSDT", reference_price=55_000.0, timestamp_ms=1_700_010_000_000, exit_reason="SIGNAL_SELL")

    # 2. Losing trade: ETH bought at 3,000, sold at 2,700
    pm.buy("ETHUSDT", reference_price=3_000.0, timestamp_ms=1_700_020_000_000)
    pm.sell("ETHUSDT", reference_price=2_700.0, timestamp_ms=1_700_030_000_000, exit_reason="STOP_LOSS")

    # 3. Active open position: SOL bought at 100
    pm.buy("SOLUSDT", reference_price=100.0, timestamp_ms=1_700_040_000_000)

    return pm


# ==============================================================================
# Unit & Integration Tests: Empty Portfolio
# ==============================================================================

def test_empty_portfolio_report_metrics(empty_portfolio: PaperPortfolioManager) -> None:
    """Verify clean initial reporting state for an empty portfolio."""
    fixed_time = datetime(2026, 10, 12, 12, 0, 0, tzinfo=timezone.utc)
    report = generate_paper_portfolio_report(empty_portfolio, generated_at=fixed_time)

    assert isinstance(report, PaperPortfolioReport)
    assert report.generated_at_utc == "2026-10-12T12:00:00Z"
    assert report.initial_capital == 10_000.0
    assert report.available_cash == 10_000.0
    assert report.current_equity == 10_000.0
    assert report.net_liquidation_value == 0.0
    assert report.total_realized_pnl == 0.0
    assert report.total_unrealized_pnl == 0.0
    assert report.total_net_pnl == 0.0
    assert report.total_return_pct == 0.0
    assert report.high_water_mark == 10_000.0
    assert report.current_drawdown_pct == 0.0
    assert not report.circuit_breaker_active
    assert report.exposure_pct == 0.0
    assert report.open_position_count == 0
    assert len(report.open_positions) == 0

    # Lifetime trades edge cases
    lt = report.lifetime_trades
    assert lt.total_trades == 0
    assert lt.winning_trades == 0
    assert lt.losing_trades == 0
    assert lt.breakeven_trades == 0
    assert lt.win_rate_pct is None  # Undefined, not 0.0
    assert lt.profit_factor is None  # Undefined, not 0.0
    assert lt.gross_profit == 0.0
    assert lt.gross_loss == 0.0
    assert lt.net_pnl == 0.0
    assert lt.total_fees == 0.0
    assert lt.total_slippage == 0.0

    # Disclaimer and limitations
    assert "simulated paper-trading results" in report.disclaimer.lower()
    assert "historical daily equity snapshots" in report.data_limitations.lower()


def test_empty_portfolio_json_and_markdown(empty_portfolio: PaperPortfolioManager) -> None:
    """Ensure JSON is strictly parseable and Markdown contains readable defaults."""
    report = generate_paper_portfolio_report(empty_portfolio)

    json_str = format_paper_portfolio_json(report)
    parsed = json.loads(json_str)

    assert parsed["capital_and_equity"]["initial_capital"] == 10_000.0
    assert parsed["closed_trades"]["lifetime"]["win_rate_pct"] is None
    assert parsed["closed_trades"]["lifetime"]["profit_factor"] is None
    assert parsed["open_positions"] == []

    md_str = format_paper_portfolio_markdown_report(report)
    assert "# Crypto Signal Bot — Paper Portfolio Daily Report" in md_str
    assert "*No open positions.*" in md_str
    assert "| **Win Rate** | N/A |" in md_str
    assert "| **Profit Factor** | N/A |" in md_str
    assert "Simulated Paper-Trading Notice" in md_str


# ==============================================================================
# Unit & Integration Tests: Accounting & Positions
# ==============================================================================

def test_known_state_portfolio_accounting(sample_portfolio: PaperPortfolioManager) -> None:
    """Verify precise math for winning, losing, and active open positions without double-counting."""
    # Current mark price for open SOL position
    current_prices = {"SOLUSDT": 110.0}
    report = generate_paper_portfolio_report(sample_portfolio, current_prices=current_prices)

    # 1. Closed Trades Breakdown
    lt = report.lifetime_trades
    assert lt.total_trades == 2
    assert lt.winning_trades == 1
    assert lt.losing_trades == 1
    assert lt.breakeven_trades == 0
    assert lt.win_rate_pct == 50.0

    # Winning trade net PnL > 0, Losing trade net PnL < 0
    assert lt.gross_profit > 0.0
    assert lt.gross_loss > 0.0
    expected_pf = lt.gross_profit / lt.gross_loss
    assert report.lifetime_trades.profit_factor == pytest.approx(expected_pf, abs=1e-6)
    assert report.lifetime_trades.net_pnl == pytest.approx(sample_portfolio.realized_pnl, abs=1e-6)

    # 2. Open Position Accounting
    assert report.open_position_count == 1
    pos_rep = report.open_positions[0]
    assert pos_rep.symbol == "SOLUSDT"
    assert pos_rep.current_price == 110.0
    assert pos_rep.entry_price > 100.0  # Includes modeled entry slippage
    assert pos_rep.estimated_liquidation_value > 0.0
    assert pos_rep.unrealized_pnl > 0.0  # Gained from 100 to 110

    # 3. Capital Invariants (Zero Double Counting)
    expected_realized = sample_portfolio.realized_pnl
    expected_unrealized = sample_portfolio.get_unrealized_pnl(current_prices)
    assert report.total_realized_pnl == pytest.approx(expected_realized, abs=1e-6)
    assert report.total_unrealized_pnl == pytest.approx(expected_unrealized, abs=1e-6)
    assert report.total_net_pnl == pytest.approx(expected_realized + expected_unrealized, abs=1e-6)
    assert report.current_equity == pytest.approx(sample_portfolio.get_equity(current_prices), abs=1e-6)

    # 4. Friction Consistency
    assert report.total_fees_paid == pytest.approx(sample_portfolio.total_fees_paid, abs=1e-6)
    assert report.total_slippage_cost == pytest.approx(sample_portfolio.total_slippage_cost, abs=1e-6)


def test_markdown_and_json_consistency(sample_portfolio: PaperPortfolioManager) -> None:
    """Verify that Markdown rendering displays values consistent with JSON output."""
    current_prices = {"SOLUSDT": 105.0}
    report = generate_paper_portfolio_report(sample_portfolio, current_prices=current_prices)

    json_str = format_paper_portfolio_json(report)
    parsed = json.loads(json_str)

    md_str = format_paper_portfolio_markdown_report(report)

    # Verify key figures appear in Markdown
    assert f"${parsed['capital_and_equity']['initial_capital']:,.2f}" in md_str
    assert f"{parsed['closed_trades']['lifetime']['win_rate_pct']:.2f}%" in md_str
    assert f"{parsed['closed_trades']['lifetime']['profit_factor']:.2f}" in md_str
    assert "SOLUSDT" in md_str
    assert "50.00%" in md_str


# ==============================================================================
# Unit & Integration Tests: Edge Cases
# ==============================================================================

def test_profit_factor_undefined_only_winning_trades(risk_config: PaperRiskConfig) -> None:
    """Profit factor must be None (not 0.0 or infinity) when there are zero losses."""
    pm = PaperPortfolioManager(config=risk_config)
    pm.buy("BTCUSDT", reference_price=50_000.0, timestamp_ms=1_700_000_000_000)
    pm.sell("BTCUSDT", reference_price=52_000.0, timestamp_ms=1_700_010_000_000)
    pm.buy("ETHUSDT", reference_price=3_000.0, timestamp_ms=1_700_020_000_000)
    pm.sell("ETHUSDT", reference_price=3_100.0, timestamp_ms=1_700_030_000_000)

    report = generate_paper_portfolio_report(pm)
    lt = report.lifetime_trades

    assert lt.total_trades == 2
    assert lt.winning_trades == 2
    assert lt.losing_trades == 0
    assert lt.gross_loss == 0.0
    assert lt.win_rate_pct == 100.0
    assert lt.profit_factor is None  # Crucial: None, not 0.0

    # JSON representation must be null
    parsed = json.loads(format_paper_portfolio_json(report))
    assert parsed["closed_trades"]["lifetime"]["profit_factor"] is None

    # Markdown representation must be N/A
    md_str = format_paper_portfolio_markdown_report(report)
    assert "| **Profit Factor** | N/A |" in md_str


def test_profit_factor_zero_only_losing_trades(risk_config: PaperRiskConfig) -> None:
    """Profit factor is 0.0 when gross profit is 0.0 and gross loss > 0.0."""
    pm = PaperPortfolioManager(config=risk_config)
    pm.buy("BTCUSDT", reference_price=50_000.0, timestamp_ms=1_700_000_000_000)
    pm.sell("BTCUSDT", reference_price=45_000.0, timestamp_ms=1_700_010_000_000)

    report = generate_paper_portfolio_report(pm)
    lt = report.lifetime_trades

    assert lt.total_trades == 1
    assert lt.winning_trades == 0
    assert lt.losing_trades == 1
    assert lt.win_rate_pct == 0.0
    assert lt.profit_factor == 0.0  # 0.0 / gross_loss = 0.0


# ==============================================================================
# Unit & Integration Tests: Risk, Drawdown & Circuit Breaker
# ==============================================================================

def test_drawdown_and_circuit_breaker_active_reporting(risk_config: PaperRiskConfig) -> None:
    """Verify circuit breaker alert, timestamps, and diagnostic warnings when triggered."""
    pm = PaperPortfolioManager(config=risk_config)
    # Buy a large position
    pm.buy("BTCUSDT", reference_price=50_000.0, timestamp_ms=1_700_000_000_000)

    # Price drops dramatically, triggering drawdown circuit breaker (>= 15%)
    trigger_ts = 1_700_050_000_000
    pm.update_market_price("BTCUSDT", price=10_000.0, timestamp_ms=trigger_ts)

    assert pm.circuit_breaker_active

    report = generate_paper_portfolio_report(pm)
    assert report.circuit_breaker_active
    assert report.circuit_breaker_triggered_at_ms == trigger_ts
    assert report.circuit_breaker_triggered_at_utc == format_utc_timestamp(trigger_ts)
    assert report.current_drawdown_pct >= 15.0
    assert len(report.warnings) > 0
    assert any("CIRCUIT BREAKER ACTIVE" in w for w in report.warnings)

    md_str = format_paper_portfolio_markdown_report(report)
    assert "🚨 ACTIVE (HALTED)" in md_str


# ==============================================================================
# Unit & Integration Tests: Period Filtering
# ==============================================================================

def test_reporting_period_filtering(risk_config: PaperRiskConfig) -> None:
    """Verify trades are properly segregated into requested period vs lifetime."""
    pm = PaperPortfolioManager(config=risk_config)

    # Trade 1: Day 1 (exit at 100_000)
    pm.buy("BTCUSDT", reference_price=50_000.0, timestamp_ms=10_000)
    pm.sell("BTCUSDT", reference_price=55_000.0, timestamp_ms=100_000)

    # Trade 2: Day 2 (exit at 200_000)
    pm.buy("ETHUSDT", reference_price=3_000.0, timestamp_ms=110_000)
    pm.sell("ETHUSDT", reference_price=2_700.0, timestamp_ms=200_000)

    # Trade 3: Day 3 (exit at 300_000)
    pm.buy("SOLUSDT", reference_price=100.0, timestamp_ms=210_000)
    pm.sell("SOLUSDT", reference_price=120.0, timestamp_ms=300_000)

    # Filter for Day 2 only: [150_000, 250_000]
    report = generate_paper_portfolio_report(
        pm,
        reporting_period_start_ms=150_000,
        reporting_period_end_ms=250_000,
    )

    assert report.is_period_filtered
    assert report.reporting_period_start_ms == 150_000
    assert report.reporting_period_end_ms == 250_000

    # Lifetime has all 3 trades
    assert report.lifetime_trades.total_trades == 3

    # Period has only Trade 2 (ETH)
    assert report.period_trades is not None
    assert report.period_trades.total_trades == 1
    assert report.period_trades.losing_trades == 1
    assert report.period_trades.winning_trades == 0
    assert report.period_trades.net_pnl < 0.0

    md_str = format_paper_portfolio_markdown_report(report)
    assert "Reporting Period Performance" in md_str
    assert "Lifetime Performance" in md_str


def test_period_filter_validation_errors(empty_portfolio: PaperPortfolioManager) -> None:
    """Ensure invalid period boundaries raise ValidationError."""
    with pytest.raises(ValidationError, match="reporting_period_start_ms must be a positive int"):
        generate_paper_portfolio_report(empty_portfolio, reporting_period_start_ms=-10)

    with pytest.raises(ValidationError, match="reporting_period_end_ms must be a positive int"):
        generate_paper_portfolio_report(empty_portfolio, reporting_period_end_ms=-5)

    with pytest.raises(ValidationError, match="cannot be earlier than"):
        generate_paper_portfolio_report(
            empty_portfolio,
            reporting_period_start_ms=200,
            reporting_period_end_ms=100,
        )


# ==============================================================================
# Unit & Integration Tests: Non-Mutating Invariant
# ==============================================================================

def test_report_does_not_mutate_portfolio_state(sample_portfolio: PaperPortfolioManager) -> None:
    """Report generation must strictly be side-effect free and never mutate portfolio state."""
    initial_cash = sample_portfolio.cash
    initial_positions = dict(sample_portfolio.positions)
    initial_trades = list(sample_portfolio.closed_trades)
    initial_rejections = list(sample_portfolio.rejections)
    initial_hwm = sample_portfolio.high_water_mark

    # Generate reports with both higher and lower marks
    _ = generate_paper_portfolio_report(sample_portfolio, current_prices={"SOLUSDT": 500.0})
    _ = generate_paper_portfolio_report(sample_portfolio, current_prices={"SOLUSDT": 10.0})

    assert sample_portfolio.cash == initial_cash
    assert sample_portfolio.positions == initial_positions
    assert sample_portfolio.closed_trades == tuple(initial_trades)
    assert sample_portfolio.rejections == tuple(initial_rejections)
    assert sample_portfolio.high_water_mark == initial_hwm


# ==============================================================================
# Unit & Integration Tests: Atomic Persistence & State Collision Safety
# ==============================================================================

def test_save_report_json_and_markdown(sample_portfolio: PaperPortfolioManager, tmp_path: Path) -> None:
    """Ensure safe atomic export of JSON, Markdown, and both formats."""
    report = generate_paper_portfolio_report(sample_portfolio)

    # 1. Save JSON
    json_path = tmp_path / "reports" / "report.json"
    res_path = save_paper_portfolio_report(report, json_path, output_format="json")
    assert res_path == json_path
    assert json_path.exists()
    loaded = json.loads(json_path.read_text(encoding="utf-8"))
    assert loaded["capital_and_equity"]["initial_capital"] == 10_000.0

    # 2. Save Markdown
    md_path = tmp_path / "reports" / "summary.md"
    res_md = save_paper_portfolio_report(report, md_path, output_format="markdown")
    assert res_md == md_path
    assert md_path.exists()
    assert "# Crypto Signal Bot — Paper Portfolio Daily Report" in md_path.read_text(encoding="utf-8")

    # 3. Save Both
    both_base = tmp_path / "reports" / "daily_digest"
    p_json, p_md = save_paper_portfolio_report(report, both_base, output_format="both")
    assert p_json.exists()
    assert p_md.exists()
    assert p_json.suffix == ".json"
    assert p_md.suffix == ".md"


def test_save_report_collision_with_state_file_rejected(
    risk_config: PaperRiskConfig, tmp_path: Path
) -> None:
    """Target output path must never overwrite the active portfolio state file."""
    state_file = tmp_path / "portfolio_state.json"
    pm = PaperPortfolioManager(config=risk_config, state_file_path=state_file, auto_persist=True)

    report = generate_paper_portfolio_report(pm)

    # Attempting to save report to state_file must raise ValidationError
    with pytest.raises(ValidationError, match="collides with the active portfolio state file"):
        save_paper_portfolio_report(report, state_file, portfolio=pm)

    # Verify state file content was not overwritten with report data
    saved_state = json.loads(state_file.read_text(encoding="utf-8"))
    assert "version" in saved_state
    assert saved_state["version"] == 1


def test_save_report_write_failure_leaves_portfolio_intact(
    sample_portfolio: PaperPortfolioManager, tmp_path: Path
) -> None:
    """Export failure must raise ReportExportError without mutating portfolio."""
    report = generate_paper_portfolio_report(sample_portfolio)

    with patch("os.replace", side_effect=OSError("Disk write I/O error")):
        with pytest.raises(ReportExportError, match="Failed to atomically write report file"):
            save_paper_portfolio_report(report, tmp_path / "err_report.json")

    assert sample_portfolio.initial_cash == 10_000.0


# ==============================================================================
# Unit & Integration Tests: ScannerRunner Integration
# ==============================================================================

def test_scanner_runner_report_generation_integration(
    sample_portfolio: PaperPortfolioManager, tmp_path: Path
) -> None:
    """Verify minimal opt-in report generation via ScannerRunner."""
    mock_scanner = MagicMock(spec=MarketScanner)
    mock_scanner.config = ScannerConfig(symbols=("BTCUSDT",), poll_interval_seconds=1.0)

    report_path = tmp_path / "runner_report.json"

    runner = ScannerRunner(
        scanner=mock_scanner,
        portfolio_manager=sample_portfolio,
        report_output_path=report_path,
        report_on_shutdown=True,
        report_format="json",
    )

    # 1. Manual invocation
    report = runner.generate_portfolio_report()
    assert isinstance(report, PaperPortfolioReport)
    assert report_path.exists()
    assert json.loads(report_path.read_text(encoding="utf-8"))["capital_and_equity"]["initial_capital"] == 10_000.0

    # 2. Runner without portfolio returns None
    runner_no_pm = ScannerRunner(scanner=mock_scanner, portfolio_manager=None)
    assert runner_no_pm.generate_portfolio_report() is None


def test_scanner_runner_shutdown_report_execution(
    sample_portfolio: PaperPortfolioManager, tmp_path: Path
) -> None:
    """Verify clean automated report export when runner terminates with report_on_shutdown=True."""
    mock_scanner = MagicMock(spec=MarketScanner)
    mock_scanner.config = ScannerConfig(symbols=("BTCUSDT",), poll_interval_seconds=0.01)
    mock_scanner.scan_once.return_value = []

    report_path = tmp_path / "shutdown_report.md"

    runner = ScannerRunner(
        scanner=mock_scanner,
        portfolio_manager=sample_portfolio,
        report_output_path=report_path,
        report_on_shutdown=True,
        report_format="markdown",
        sleep_fn=lambda _: None,
    )

    # Run for 1 iteration
    iterations = runner.run(max_iterations=1)
    assert iterations == 1
    assert report_path.exists()
    content = report_path.read_text(encoding="utf-8")
    assert "# Crypto Signal Bot — Paper Portfolio Daily Report" in content


# ==============================================================================
# Unit & Integration Tests: Additional Edge Cases & Invariants
# ==============================================================================

def test_breakeven_trade_handling(risk_config: PaperRiskConfig) -> None:
    """Verify breakeven trades (net_pnl == 0.0) are accurately counted."""
    pm = PaperPortfolioManager(config=risk_config)
    # Buy BTC
    pm.buy("BTCUSDT", reference_price=50_000.0, timestamp_ms=1000)
    # Sell at a price where net_pnl is exactly 0.0
    pos = pm.positions["BTCUSDT"]
    # net_pnl = exit_proceeds - entry_outlay = quantity * exit_price * (1 - fee_rate) - entry_outlay
    # We can craft a trade record manually or test _calculate_closed_trades_summary directly
    from src.paper_portfolio import PaperTradeRecord
    from src.paper_reporting import _calculate_closed_trades_summary

    breakeven_trade = PaperTradeRecord(
        trade_id=1,
        symbol="BTCUSDT",
        entry_time_ms=1000,
        exit_time_ms=2000,
        entry_price=50000.0,
        exit_price=50000.0,
        entry_unadjusted_price=50000.0,
        exit_unadjusted_price=50000.0,
        quantity=0.1,
        entry_fee=5.0,
        exit_fee=5.0,
        total_fees=10.0,
        slippage_cost=2.5,
        entry_outlay=5005.0,
        exit_proceeds=5005.0,
        gross_pnl=10.0,
        net_pnl=0.0,
        return_pct=0.0,
        exit_reason="SIGNAL_SELL",
    )

    summary = _calculate_closed_trades_summary([breakeven_trade])
    assert summary.total_trades == 1
    assert summary.breakeven_trades == 1
    assert summary.winning_trades == 0
    assert summary.losing_trades == 0
    assert summary.win_rate_pct == 0.0
    assert summary.net_pnl == 0.0
    assert summary.profit_factor is None


def test_open_position_stop_loss_reporting(risk_config: PaperRiskConfig) -> None:
    """Verify stop loss price is reported for open positions."""
    pm = PaperPortfolioManager(config=risk_config)
    pm.buy("BTCUSDT", reference_price=50_000.0, timestamp_ms=1000, stop_loss_price=45_000.0)

    report = generate_paper_portfolio_report(pm)
    assert len(report.open_positions) == 1
    assert report.open_positions[0].stop_loss_price == 45_000.0

    md_str = format_paper_portfolio_markdown_report(report)
    assert "$45,000.00" in md_str


def test_invalid_inputs_and_utility_edge_cases(empty_portfolio: PaperPortfolioManager) -> None:
    """Verify robust rejection of malformed or invalid inputs."""
    # 1. Invalid portfolio type
    with pytest.raises(ValidationError, match="portfolio must be a PaperPortfolioManager"):
        generate_paper_portfolio_report("not_a_portfolio")  # type: ignore

    # 2. Invalid generated_at
    with pytest.raises(ValidationError, match="generated_at must be a datetime"):
        generate_paper_portfolio_report(empty_portfolio, generated_at="yesterday")  # type: ignore

    # 3. Invalid output_path
    report = generate_paper_portfolio_report(empty_portfolio)
    with pytest.raises(ValidationError, match="output_path must be string or Path"):
        save_paper_portfolio_report(report, 12345)  # type: ignore

    with pytest.raises(ValidationError, match="output_path cannot be empty"):
        save_paper_portfolio_report(report, "   ")

    # 4. Invalid output_format
    with pytest.raises(ValidationError, match="output_format must be 'json', 'markdown', or 'both'"):
        save_paper_portfolio_report(report, "some_path.json", output_format="xml")

    # 5. Invalid report type for formatting
    with pytest.raises(ValidationError, match="report must be PaperPortfolioReport or dict"):
        format_paper_portfolio_markdown_report(["not_a_report"])  # type: ignore

    with pytest.raises(ValidationError, match="report must be PaperPortfolioReport or dict"):
        format_paper_portfolio_json(12345)  # type: ignore

    # 6. Dict access on PaperPortfolioReport
    assert report["capital_and_equity"]["initial_capital"] == 10_000.0

    # 7. Utilities with None
    assert format_utc_timestamp(None) is None
    assert format_utc_display(None) == "N/A"
