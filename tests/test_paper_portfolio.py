"""Unit tests for the Paper Portfolio Core, State Persistence & Drawdown Circuit Breaker (Phases 2A, 2B, 2C).

Tests cover:
- Initial portfolio state and configuration validation.
- Position sizing and allocation limits.
- Buy and sell accounting, fee and slippage modeling.
- Realized and unrealized PnL conservation invariants.
- Mark-to-market equity and gross exposure calculations.
- Duplicate-position, insufficient-cash, and max-position rejections.
- Partial exit rejection and no partial state mutation on failed operations.
- Protective stop-loss monitoring and liquidation.
- Deterministic reset and portfolio summary reporting.
- Phase 2B: In-memory dictionary and JSON serialization round-trips.
- Phase 2B: Atomic filesystem persistence and crash recovery.
- Phase 2B: Restart-and-restore continuity across multiple trade cycles.
- Phase 2B: Corrupted JSON, empty file, schema violation, and accounting tampering quarantine.
- Phase 2B: Staging file cleanup on failure and filesystem error handling.
- Phase 2C: Drawdown calculation at zero, below threshold, exactly at threshold, and above threshold.
- Phase 2C: Drawdown changes from open-position mark-to-market valuation.
- Phase 2C: BUY rejection after breaker activation with auditable metadata.
- Phase 2C: Permitting valid SELLs and protective exits while circuit breaker is active.
- Phase 2C: High-water mark and active breaker surviving save/restart/reload.
- Phase 2C: Restart not clearing the breaker.
- Phase 2C: Invalid or missing valuation data failing safely.
- Phase 2C: Explicit reset semantics and rejection of invalid reset attempts.
- Phase 2C: State rollback on persistence failure during circuit breaker operations.
- Phase 2C: Backward compatibility with Phase 2B snapshots and rejection of unsupported versions.
"""

from __future__ import annotations

import json
import math
from pathlib import Path
from unittest.mock import patch
import pytest

from src.market_data import ValidationError
from src.paper_portfolio import (
    DEFAULT_FEE_RATE,
    DEFAULT_INITIAL_CASH,
    DEFAULT_MAX_ALLOCATION_PCT,
    DEFAULT_MAX_DRAWDOWN_LIMIT_PCT,
    DEFAULT_SLIPPAGE_RATE,
    CorruptedStateError,
    PaperPortfolioManager,
    PaperPosition,
    PaperRiskConfig,
    PaperTradeRecord,
    PortfolioStateError,
    TradeRejectionRecord,
)


# ==============================================================================
# Configuration & Invariant Validation Tests
# ==============================================================================

def test_paper_risk_config_defaults() -> None:
    """Verify default risk configuration parameters match expected standards."""
    cfg = PaperRiskConfig()
    assert cfg.initial_cash == DEFAULT_INITIAL_CASH
    assert cfg.fee_rate == DEFAULT_FEE_RATE
    assert cfg.slippage_rate == DEFAULT_SLIPPAGE_RATE
    assert cfg.max_position_allocation_pct == DEFAULT_MAX_ALLOCATION_PCT
    assert cfg.min_trade_allocation_usd == 10.0
    assert cfg.max_open_positions == 5
    assert cfg.max_portfolio_exposure_pct == 1.0
    assert cfg.max_drawdown_limit_pct == DEFAULT_MAX_DRAWDOWN_LIMIT_PCT

    d = cfg.to_dict()
    assert d["initial_cash"] == 10_000.0
    assert d["fee_rate"] == 0.001
    assert d["max_drawdown_limit_pct"] == 0.15


def test_paper_risk_config_invalid_parameters() -> None:
    """Verify PaperRiskConfig rejects invalid numeric and logical values."""
    with pytest.raises(ValidationError, match="initial_cash must be positive and finite"):
        PaperRiskConfig(initial_cash=-100.0)

    with pytest.raises(ValidationError, match="initial_cash must be positive and finite"):
        PaperRiskConfig(initial_cash=0.0)

    with pytest.raises(ValidationError, match="max_position_allocation_pct must be in"):
        PaperRiskConfig(max_position_allocation_pct=0.0)

    with pytest.raises(ValidationError, match="max_position_allocation_pct must be in"):
        PaperRiskConfig(max_position_allocation_pct=1.5)

    with pytest.raises(ValidationError, match="fee_rate must be finite and non-negative"):
        PaperRiskConfig(fee_rate=-0.001)

    with pytest.raises(ValidationError, match="slippage_rate must be finite and non-negative"):
        PaperRiskConfig(slippage_rate=-0.0005)

    with pytest.raises(ValidationError, match="min_trade_allocation_usd must be positive"):
        PaperRiskConfig(min_trade_allocation_usd=0.0)

    with pytest.raises(ValidationError, match="max_open_positions must be integer >= 1"):
        PaperRiskConfig(max_open_positions=0)

    with pytest.raises(ValidationError, match="max_portfolio_exposure_pct must be in"):
        PaperRiskConfig(max_portfolio_exposure_pct=0.0)

    with pytest.raises(ValidationError, match="max_drawdown_limit_pct must be in"):
        PaperRiskConfig(max_drawdown_limit_pct=0.0)

    with pytest.raises(ValidationError, match="max_drawdown_limit_pct must be in"):
        PaperRiskConfig(max_drawdown_limit_pct=1.5)


# ==============================================================================
# Initial Portfolio State Tests
# ==============================================================================

def test_initial_portfolio_state() -> None:
    """Verify initial portfolio manager state is clean and uncommitted."""
    pm = PaperPortfolioManager()
    assert pm.initial_cash == 10_000.0
    assert pm.cash == 10_000.0
    assert pm.high_water_mark == 10_000.0
    assert pm.circuit_breaker_active is False
    assert pm.circuit_breaker_triggered_at_ms is None
    assert pm.circuit_breaker_reason is None
    assert pm.max_drawdown_limit_pct == 0.15
    assert pm.open_position_count == 0
    assert len(pm.positions) == 0
    assert len(pm.closed_trades) == 0
    assert len(pm.rejections) == 0
    assert pm.realized_pnl == 0.0
    assert pm.total_fees_paid == 0.0
    assert pm.total_slippage_cost == 0.0
    assert pm.get_equity() == 10_000.0
    assert pm.get_unrealized_pnl() == 0.0
    assert pm.get_drawdown_pct() == 0.0
    assert pm.get_exposure() == 0.0


# ==============================================================================
# Buy & Sell Accounting Tests
# ==============================================================================

def test_buy_accounting_with_slippage_and_fee() -> None:
    """Verify BUY operation executes with exact slippage, fee, and cash deduction."""
    cfg = PaperRiskConfig(
        initial_cash=10_000.0,
        max_position_allocation_pct=0.20,
        fee_rate=0.001,       # 0.1%
        slippage_rate=0.0005, # 0.05%
    )
    pm = PaperPortfolioManager(cfg)

    # Buy at reference price $50,000.0
    ref_price = 50_000.0
    entry_time = 1700000000000
    pos = pm.buy("BTCUSDT", ref_price, entry_time)

    assert pos is not None
    assert pos.symbol == "BTCUSDT"

    # Expected fill price: 50,000 * 1.0005 = 50,025.0
    expected_fill = ref_price * 1.0005
    assert math.isclose(pos.entry_price, expected_fill)
    assert pos.entry_unadjusted_price == ref_price

    # Sizing: 20% of 10,000 = $2,000 target outlay
    # quantity = 2000 / (50025 * (1 + 0.001))
    expected_qty = 2_000.0 / (expected_fill * 1.001)
    assert math.isclose(pos.quantity, expected_qty, rel_tol=1e-9)

    expected_fee = expected_qty * expected_fill * 0.001
    assert math.isclose(pos.entry_fee, expected_fee, rel_tol=1e-9)

    expected_outlay = expected_qty * expected_fill + expected_fee
    assert math.isclose(expected_outlay, 2_000.0, rel_tol=1e-9)
    assert math.isclose(pos.entry_outlay, 2_000.0, rel_tol=1e-9)

    # Cash check: exactly 10,000 - 2,000 = 8,000
    assert math.isclose(pm.cash, 8_000.0, rel_tol=1e-9)
    assert pm.open_position_count == 1
    assert "BTCUSDT" in pm.positions


def test_sell_accounting_and_realized_pnl() -> None:
    """Verify SELL operation executes with exit slippage, fee, and exact PnL accounting."""
    cfg = PaperRiskConfig(
        initial_cash=10_000.0,
        max_position_allocation_pct=0.20,
        fee_rate=0.001,
        slippage_rate=0.0005,
    )
    pm = PaperPortfolioManager(cfg)

    entry_ref = 50_000.0
    t0 = 1700000000000
    pos = pm.buy("BTCUSDT", entry_ref, t0)
    assert pos is not None
    qty = pos.quantity
    entry_outlay = pos.entry_outlay

    # Exit at higher price: $60,000.0 (Gain)
    exit_ref = 60_000.0
    t1 = 1700003600000
    trade = pm.sell("BTCUSDT", exit_ref, t1, exit_reason="SIGNAL_SELL")

    assert trade is not None
    assert trade.symbol == "BTCUSDT"
    assert trade.entry_time_ms == t0
    assert trade.exit_time_ms == t1
    assert trade.exit_reason == "SIGNAL_SELL"

    # Expected exit fill: 60,000 * (1 - 0.0005) = 59,970.0
    expected_exit_fill = exit_ref * (1.0 - 0.0005)
    assert math.isclose(trade.exit_price, expected_exit_fill)

    # Proceeds: qty * exit_fill * (1 - 0.001)
    gross_proceeds = qty * expected_exit_fill
    exit_fee = gross_proceeds * 0.001
    net_proceeds = gross_proceeds - exit_fee
    assert math.isclose(trade.exit_proceeds, net_proceeds, rel_tol=1e-9)

    # Net PnL = net_proceeds - entry_outlay
    expected_net_pnl = net_proceeds - entry_outlay
    assert math.isclose(trade.net_pnl, expected_net_pnl, rel_tol=1e-9)

    # Cash check: 8,000 + net_proceeds
    expected_cash = 8_000.0 + net_proceeds
    assert math.isclose(pm.cash, expected_cash, rel_tol=1e-9)

    # Invariants after trade close
    assert pm.open_position_count == 0
    assert len(pm.closed_trades) == 1
    assert math.isclose(pm.realized_pnl, expected_net_pnl, rel_tol=1e-9)
    assert pm.get_unrealized_pnl() == 0.0
    assert math.isclose(pm.get_equity(), expected_cash, rel_tol=1e-9)


# ==============================================================================
# Conservation of Equity & Non-Double-Counting Invariant
# ==============================================================================

def test_conservation_of_equity_invariant() -> None:
    """Verify exact conservation: Equity == Initial_Cash + Realized_PnL + Unrealized_PnL."""
    pm = PaperPortfolioManager()
    init_cash = pm.initial_cash

    # 1. Enter BTCUSDT
    pm.buy("BTCUSDT", 50_000.0, 1000)

    # 2. Check mark-to-market at several intermediate prices
    for mark_price in (48_000.0, 50_000.0, 52_500.0, 55_000.0):
        equity = pm.get_equity({"BTCUSDT": mark_price})
        unrealized = pm.get_unrealized_pnl({"BTCUSDT": mark_price})
        realized = pm.realized_pnl

        # Mathematical Conservation Law:
        assert math.isclose(equity, init_cash + realized + unrealized, rel_tol=1e-9)
        assert math.isclose(
            equity,
            pm.cash + pm.positions["BTCUSDT"].liquidation_value(mark_price, pm.config.fee_rate, pm.config.slippage_rate),
        )

    # 3. Close the trade at 53_000.0
    pm.sell("BTCUSDT", 53_000.0, 2000)
    assert pm.open_position_count == 0
    assert math.isclose(pm.get_equity(), init_cash + pm.realized_pnl, rel_tol=1e-9)
    assert math.isclose(pm.get_equity(), pm.cash, rel_tol=1e-9)


# ==============================================================================
# Position Sizing & Allocation Limits Tests
# ==============================================================================

def test_custom_allocation_percentage_capped_by_max() -> None:
    """Verify custom allocation_pct is respected but strictly capped by max_position_allocation_pct."""
    cfg = PaperRiskConfig(initial_cash=10_000.0, max_position_allocation_pct=0.20)
    pm = PaperPortfolioManager(cfg)

    # Requested 10% (under 20% cap) -> allocates 10% ($1,000)
    pos1 = pm.buy("BTCUSDT", 50_000.0, 1000, allocation_pct=0.10)
    assert pos1 is not None
    assert math.isclose(pos1.entry_outlay, 1_000.0, rel_tol=1e-9)

    # Requested 50% (exceeds 20% cap) -> capped to 20% of remaining equity
    eq_before = pm.get_equity()
    pos2 = pm.buy("ETHUSDT", 3_000.0, 1001, allocation_pct=0.50)
    assert pos2 is not None
    expected_cap = eq_before * 0.20
    assert math.isclose(pos2.entry_outlay, expected_cap, rel_tol=1e-9)


def test_explicit_quantity_exceeding_allocation_is_rejected() -> None:
    """Verify explicit quantity exceeding max allocation percentage is rejected."""
    cfg = PaperRiskConfig(initial_cash=10_000.0, max_position_allocation_pct=0.20)
    pm = PaperPortfolioManager(cfg)

    # Try to buy 1.0 BTC at $50,000 (costs ~$50,000, exceeds 20% of 10,000 = $2,000)
    pos = pm.buy("BTCUSDT", 50_000.0, 1000, quantity=1.0)
    assert pos is None
    assert len(pm.rejections) == 1
    assert pm.rejections[0].reason in ("INSUFFICIENT_CASH", "MAX_ALLOCATION_EXCEEDED")
    assert pm.open_position_count == 0
    assert pm.cash == 10_000.0  # Zero state mutation!


# ==============================================================================
# Rejection & Safety Guardrail Tests
# ==============================================================================

def test_duplicate_position_rejection() -> None:
    """Verify duplicate BUY on already open symbol is rejected with zero mutation."""
    pm = PaperPortfolioManager()
    pos = pm.buy("BTCUSDT", 50_000.0, 1000)
    assert pos is not None
    cash_after_buy = pm.cash

    # Attempt second BUY on BTCUSDT
    pos_dup = pm.buy("BTCUSDT", 51_000.0, 2000)
    assert pos_dup is None
    assert pm.cash == cash_after_buy
    assert pm.open_position_count == 1
    assert len(pm.rejections) == 1
    assert pm.rejections[0].reason == "DUPLICATE_POSITION"
    assert pm.rejections[0].symbol == "BTCUSDT"


def test_insufficient_cash_rejection() -> None:
    """Verify trade is rejected when cash is below min_trade_allocation_usd."""
    cfg = PaperRiskConfig(initial_cash=15.0, min_trade_allocation_usd=20.0)
    pm = PaperPortfolioManager(cfg)

    pos = pm.buy("BTCUSDT", 50_000.0, 1000)
    assert pos is None
    assert pm.cash == 15.0
    assert len(pm.rejections) == 1
    assert pm.rejections[0].reason == "INSUFFICIENT_CASH"


def test_max_open_positions_limit() -> None:
    """Verify BUY is rejected when max_open_positions limit is reached."""
    cfg = PaperRiskConfig(initial_cash=10_000.0, max_open_positions=2)
    pm = PaperPortfolioManager(cfg)

    assert pm.buy("BTCUSDT", 50_000.0, 1000) is not None
    assert pm.buy("ETHUSDT", 3_000.0, 1001) is not None
    assert pm.open_position_count == 2

    # 3rd position should be rejected
    pos3 = pm.buy("SOLUSDT", 100.0, 1002)
    assert pos3 is None
    assert pm.open_position_count == 2
    assert len(pm.rejections) == 1
    assert pm.rejections[0].reason == "MAX_POSITIONS_REACHED"


def test_max_portfolio_exposure_limit() -> None:
    """Verify BUY is rejected when total gross market exposure exceeds limit."""
    cfg = PaperRiskConfig(
        initial_cash=10_000.0,
        max_position_allocation_pct=0.50,
        max_portfolio_exposure_pct=0.30, # 30% max exposure
    )
    pm = PaperPortfolioManager(cfg)

    # Buy with explicit quantity allocating ~$2,500 (25% exposure)
    pos1 = pm.buy("BTCUSDT", 50_000.0, 1000, quantity=0.05)
    assert pos1 is not None

    # Second buy allocating another $1,000 pushes exposure to 35% (> 30% limit)
    pos2 = pm.buy("ETHUSDT", 3_000.0, 1001, quantity=0.35)
    assert pos2 is None
    assert len(pm.rejections) == 1
    assert pm.rejections[0].reason == "MAX_EXPOSURE_EXCEEDED"


def test_partial_exit_rejection() -> None:
    """Verify partial sell quantity is explicitly rejected and position remains intact."""
    pm = PaperPortfolioManager()
    pos = pm.buy("BTCUSDT", 50_000.0, 1000)
    assert pos is not None
    full_qty = pos.quantity

    # Attempt partial sell
    partial_qty = full_qty / 2.0
    trade = pm.sell("BTCUSDT", 55_000.0, 2000, quantity=partial_qty)

    assert trade is None
    assert pm.open_position_count == 1
    assert pm.positions["BTCUSDT"].quantity == full_qty
    assert len(pm.rejections) == 1
    assert pm.rejections[0].reason == "PARTIAL_EXIT_NOT_SUPPORTED"


def test_sell_without_open_position_rejected() -> None:
    """Verify selling an untracked symbol is rejected with NO_OPEN_POSITION."""
    pm = PaperPortfolioManager()
    trade = pm.sell("SOLUSDT", 150.0, 1000)
    assert trade is None
    assert len(pm.rejections) == 1
    assert pm.rejections[0].reason == "NO_OPEN_POSITION"
    assert pm.cash == 10_000.0


def test_invalid_prices_and_chronology_rejected() -> None:
    """Verify negative prices, non-finite values, and retrograde timestamps are rejected."""
    pm = PaperPortfolioManager()

    # Negative buy price
    assert pm.buy("BTCUSDT", -500.0, 1000) is None
    assert pm.rejections[-1].reason == "INVALID_PRICE"

    # Zero buy price
    assert pm.buy("BTCUSDT", 0.0, 1000) is None
    assert pm.rejections[-1].reason == "INVALID_PRICE"

    # NaN buy price
    assert pm.buy("BTCUSDT", float("nan"), 1000) is None
    assert pm.rejections[-1].reason == "INVALID_PRICE"

    # Open position for timestamp check
    pm.buy("BTCUSDT", 50_000.0, 2000)

    # Sell with timestamp earlier than entry
    assert pm.sell("BTCUSDT", 55_000.0, 1000) is None
    assert pm.rejections[-1].reason == "INVALID_TIMESTAMP"
    assert pm.open_position_count == 1  # Not closed!


# ==============================================================================
# Stop-Loss Monitoring Tests
# ==============================================================================

def test_stop_loss_monitoring_and_liquidation() -> None:
    """Verify protective stop-loss triggers liquidation on price breach."""
    pm = PaperPortfolioManager()

    # Buy at $50,000 with stop loss at $45,000
    pos = pm.buy("BTCUSDT", 50_000.0, 1000, stop_loss_price=45_000.0)
    assert pos is not None
    assert pos.stop_loss_price == 45_000.0

    # Price drops to $46,000 (above stop loss) -> no trigger
    assert pm.check_stop_loss("BTCUSDT", 46_000.0, 1001) is None
    assert pm.open_position_count == 1

    # Price drops to $44,900 (breaches stop loss) -> triggered liquidation
    trade = pm.check_stop_loss("BTCUSDT", 44_900.0, 1002)
    assert trade is not None
    assert trade.exit_reason == "STOP_LOSS"
    assert pm.open_position_count == 0
    assert len(pm.closed_trades) == 1
    assert trade.net_pnl < 0.0  # Realized loss safely locked in


# ==============================================================================
# Reset & Summary Performance Tests
# ==============================================================================

def test_portfolio_summary_and_reset() -> None:
    """Verify portfolio summary metrics and deterministic reset."""
    pm = PaperPortfolioManager()

    # Trade 1: Win
    pm.buy("BTCUSDT", 50_000.0, 1000)
    pm.sell("BTCUSDT", 55_000.0, 2000)

    # Trade 2: Loss
    pm.buy("ETHUSDT", 3_000.0, 3000)
    pm.sell("ETHUSDT", 2_700.0, 4000)

    summary = pm.summary()
    assert summary["closed_trade_count"] == 2
    assert summary["winning_trades"] == 1
    assert summary["losing_trades"] == 1
    assert summary["win_rate_pct"] == 50.0
    assert summary["profit_factor"] is not None
    assert summary["total_fees_paid"] > 0.0
    assert summary["total_slippage_cost"] > 0.0
    assert summary["high_water_mark"] >= 10_000.0
    assert "circuit_breaker_active" in summary

    # Reset
    pm.reset()
    assert pm.cash == 10_000.0
    assert pm.high_water_mark == 10_000.0
    assert pm.circuit_breaker_active is False
    assert pm.open_position_count == 0
    assert len(pm.closed_trades) == 0
    assert len(pm.rejections) == 0
    assert pm.realized_pnl == 0.0


# ==============================================================================
# Phase 2B: State Persistence, Serialization & Crash Recovery Tests
# ==============================================================================

def test_round_trip_dict_and_json_serialization() -> None:
    """Verify in-memory dictionary and JSON round-trip preserves state and invariants."""
    pm = PaperPortfolioManager()

    # Execute trade 1
    pm.buy("BTCUSDT", 50_000.0, 1000)
    pm.sell("BTCUSDT", 54_000.0, 2000)

    # Open position 2
    pm.buy("ETHUSDT", 3_000.0, 3000, stop_loss_price=2_700.0)

    # Record a rejection
    pm.buy("ETHUSDT", 3_100.0, 3500)  # Duplicate position rejection

    # Serialize
    state_dict = pm.to_dict()
    state_json = pm.to_json()

    # Restore from dict
    restored1 = PaperPortfolioManager.from_dict(state_dict)
    assert math.isclose(restored1.cash, pm.cash, rel_tol=1e-9)
    assert math.isclose(restored1.get_equity(), pm.get_equity(), rel_tol=1e-9)
    assert restored1.open_position_count == 1
    assert "ETHUSDT" in restored1.positions
    assert restored1.positions["ETHUSDT"].stop_loss_price == 2_700.0
    assert len(restored1.closed_trades) == 1
    assert len(restored1.rejections) == 1
    assert restored1.rejections[0].reason == "DUPLICATE_POSITION"
    assert restored1.high_water_mark == pm.high_water_mark
    assert restored1.circuit_breaker_active == pm.circuit_breaker_active

    # Restore from JSON string
    restored2 = PaperPortfolioManager.from_json(state_json)
    assert math.isclose(restored2.cash, pm.cash, rel_tol=1e-9)
    assert math.isclose(restored2.get_equity(), pm.get_equity(), rel_tol=1e-9)
    assert restored2.open_position_count == 1


def test_atomic_save_and_load_from_file(tmp_path: Path) -> None:
    """Verify atomic state file writing and load_from_file restoration."""
    state_file = tmp_path / "paper_portfolio_state.json"
    pm = PaperPortfolioManager(state_file_path=state_file, auto_persist=True)

    # Execute actions
    pm.buy("BTCUSDT", 50_000.0, 1000)
    pm.update_market_price("BTCUSDT", 52_000.0)

    assert state_file.exists()

    # Restore in completely new instance
    restored = PaperPortfolioManager.load_from_file(state_file)
    assert math.isclose(restored.cash, pm.cash, rel_tol=1e-9)
    assert restored.open_position_count == 1
    assert "BTCUSDT" in restored.positions
    assert math.isclose(restored.positions["BTCUSDT"].entry_price, pm.positions["BTCUSDT"].entry_price)
    assert math.isclose(restored.get_equity(), pm.get_equity(), rel_tol=1e-9)
    assert math.isclose(restored.high_water_mark, pm.high_water_mark, rel_tol=1e-9)


def test_restart_continuity_across_trade_cycles(tmp_path: Path) -> None:
    """Verify that an open position bought before crash can be closed after restoration."""
    state_file = tmp_path / "paper_portfolio_state.json"

    # Step 1: Process A runs, buys BTCUSDT, and shuts down
    pm1 = PaperPortfolioManager(state_file_path=state_file, auto_persist=True)
    pos1 = pm1.buy("BTCUSDT", 50_000.0, 1000)
    assert pos1 is not None
    cash_after_buy = pm1.cash

    # Simulate Process A exit; Process B starts up reading same state file
    pm2 = PaperPortfolioManager(state_file_path=state_file, auto_persist=True)
    assert math.isclose(pm2.cash, cash_after_buy, rel_tol=1e-9)
    assert "BTCUSDT" in pm2.positions

    # Process B executes SELL at $55,000
    trade = pm2.sell("BTCUSDT", 55_000.0, 2000, exit_reason="SIGNAL_SELL")
    assert trade is not None
    assert trade.trade_id == 1
    assert trade.net_pnl > 0.0
    assert pm2.open_position_count == 0
    assert len(pm2.closed_trades) == 1

    # Simulate Process B exit; Process C starts up and verifies finalized closed state
    pm3 = PaperPortfolioManager(state_file_path=state_file, auto_persist=True)
    assert pm3.open_position_count == 0
    assert len(pm3.closed_trades) == 1
    assert math.isclose(pm3.cash, pm2.cash, rel_tol=1e-9)
    assert math.isclose(pm3.realized_pnl, trade.net_pnl, rel_tol=1e-9)
    assert pm3.closed_trades[0].trade_id == 1


def test_missing_state_file_initialization(tmp_path: Path) -> None:
    """Verify that specifying a non-existent state file initializes fresh and persists initial state."""
    state_file = tmp_path / "non_existent_state.json"
    assert not state_file.exists()

    pm = PaperPortfolioManager(state_file_path=state_file, auto_persist=True)
    assert pm.cash == 10_000.0
    assert pm.open_position_count == 0
    assert state_file.exists()  # Persisted initial clean state


def test_load_from_missing_file_raises_not_found(tmp_path: Path) -> None:
    """Verify that calling load_from_file on a non-existent path raises FileNotFoundError."""
    missing_file = tmp_path / "does_not_exist.json"
    with pytest.raises(FileNotFoundError, match="Paper portfolio state file not found"):
        PaperPortfolioManager.load_from_file(missing_file)


def test_corrupted_json_quarantined_and_raises(tmp_path: Path) -> None:
    """Verify malformed JSON raises CorruptedStateError and is preserved in a quarantine file."""
    state_file = tmp_path / "corrupted_state.json"
    state_file.write_text("{\"version\": 1, \"cash\": 10000.0, UNTERMINATED_JSON...", encoding="utf-8")

    with pytest.raises(CorruptedStateError, match="Corrupted JSON in state file"):
        PaperPortfolioManager.load_from_file(state_file)

    # Original file was quarantined (renamed)
    assert not state_file.exists()
    bak_files = list(tmp_path.glob("corrupted_state.corrupted.*.bak"))
    assert len(bak_files) == 1
    assert "UNTERMINATED_JSON" in bak_files[0].read_text(encoding="utf-8")


def test_empty_state_file_quarantined_and_raises(tmp_path: Path) -> None:
    """Verify empty state file raises CorruptedStateError and is quarantined."""
    state_file = tmp_path / "empty_state.json"
    state_file.write_text("   \n  ", encoding="utf-8")

    with pytest.raises(CorruptedStateError, match="Empty state file encountered"):
        PaperPortfolioManager.load_from_file(state_file)

    assert not state_file.exists()
    bak_files = list(tmp_path.glob("empty_state.corrupted.*.bak"))
    assert len(bak_files) == 1


def test_invalid_schema_quarantined_and_raises(tmp_path: Path) -> None:
    """Verify schema violation (missing config/version) is quarantined and raises CorruptedStateError."""
    state_file = tmp_path / "bad_schema.json"
    state_file.write_text(json.dumps({"version": 999, "cash": 5000.0}), encoding="utf-8")

    with pytest.raises(CorruptedStateError, match="Unsupported state version"):
        PaperPortfolioManager.load_from_file(state_file)

    assert not state_file.exists()
    bak_files = list(tmp_path.glob("bad_schema.corrupted.*.bak"))
    assert len(bak_files) == 1


def test_tampered_cash_accounting_invariant_quarantined(tmp_path: Path) -> None:
    """Verify that tampering with cash balance violates accounting conservation and is quarantined."""
    state_file = tmp_path / "tampered_cash.json"
    pm = PaperPortfolioManager()
    pm.buy("BTCUSDT", 50_000.0, 1000)

    tampered_dict = pm.to_dict()
    # Injected arbitrary extra cash without corresponding trade!
    tampered_dict["cash"] = tampered_dict["cash"] + 5_000.0

    state_file.write_text(json.dumps(tampered_dict), encoding="utf-8")

    with pytest.raises(CorruptedStateError, match="Accounting conservation invariant violated"):
        PaperPortfolioManager.load_from_file(state_file)

    assert not state_file.exists()
    bak_files = list(tmp_path.glob("tampered_cash.corrupted.*.bak"))
    assert len(bak_files) == 1


def test_duplicate_symbol_in_positions_quarantined(tmp_path: Path) -> None:
    """Verify that state file with duplicate position symbols is quarantined and rejected."""
    state_file = tmp_path / "duplicate_positions.json"
    pm = PaperPortfolioManager()
    pos = pm.buy("BTCUSDT", 50_000.0, 1000)
    assert pos is not None

    d = pm.to_dict()
    # Duplicate the position entry in the positions list
    d["positions"].append(pos.to_dict())

    state_file.write_text(json.dumps(d), encoding="utf-8")

    with pytest.raises(CorruptedStateError, match="Duplicate position symbol 'BTCUSDT' detected"):
        PaperPortfolioManager.load_from_file(state_file)

    assert not state_file.exists()
    bak_files = list(tmp_path.glob("duplicate_positions.corrupted.*.bak"))
    assert len(bak_files) == 1


def test_init_with_corrupted_file_never_silently_resets(tmp_path: Path) -> None:
    """Verify initializing PaperPortfolioManager on corrupted file raises CorruptedStateError rather than silent reset."""
    state_file = tmp_path / "corrupt_on_init.json"
    state_file.write_text("{\"corrupted\": true}", encoding="utf-8")

    with pytest.raises(CorruptedStateError):
        PaperPortfolioManager(state_file_path=state_file)

    # Verified: never silently reset to 10,000 cash; file was quarantined!
    bak_files = list(tmp_path.glob("corrupt_on_init.corrupted.*.bak"))
    assert len(bak_files) == 1


def test_atomic_write_error_cleans_up_tmp_file(tmp_path: Path) -> None:
    """Verify that an interrupted write cleans up any staging .tmp files and raises PortfolioStateError."""
    state_file = tmp_path / "test_state.json"
    pm = PaperPortfolioManager()

    # Simulate filesystem crash during os.replace
    with patch("os.replace", side_effect=OSError("Disk write I/O failure")):
        with pytest.raises(PortfolioStateError, match="Failed to atomically write state file"):
            pm.save_state(state_file)

    # Verify no stray .tmp files left in directory
    tmp_files = list(tmp_path.glob("*.tmp"))
    assert len(tmp_files) == 0


def test_filesystem_permission_error_raises_portfolio_state_error(tmp_path: Path) -> None:
    """Verify write failure raises PortfolioStateError and updates last_persistence_error."""
    state_file = tmp_path / "readonly_state.json"
    pm = PaperPortfolioManager()

    with patch("tempfile.NamedTemporaryFile", side_effect=PermissionError("Permission denied")):
        with pytest.raises(PortfolioStateError, match="Permission denied"):
            pm.save_state(state_file)

    assert pm.last_persistence_error is not None
    assert "Permission denied" in pm.last_persistence_error


# ==============================================================================
# Phase 2C: Drawdown Calculation & Circuit Breaker Tests
# ==============================================================================

def test_drawdown_calculation_zero_below_at_and_above_threshold() -> None:
    """Verify drawdown calculation at 0%, below 15%, exactly at 15%, and above 15%."""
    # 100% allocation config to test full equity movement cleanly
    cfg = PaperRiskConfig(
        initial_cash=10_000.0,
        max_position_allocation_pct=1.0,
        max_drawdown_limit_pct=0.15, # 15.0% threshold
        fee_rate=0.0,
        slippage_rate=0.0,
    )
    pm = PaperPortfolioManager(cfg)

    # 1. At start: zero drawdown
    assert pm.high_water_mark == 10_000.0
    assert pm.get_drawdown_pct() == 0.0
    assert pm.circuit_breaker_active is False

    # 2. Buy BTC at 50,000 (invests $10,000, 0.2 BTC)
    pos = pm.buy("BTCUSDT", 50_000.0, 1000)
    assert pos is not None
    assert pm.get_drawdown_pct() == 0.0

    # 3. Market drops to $45,000 (Equity = $9,000, 10% DD < 15% threshold)
    pm.update_market_price("BTCUSDT", 45_000.0)
    assert math.isclose(pm.get_equity(), 9_000.0)
    assert math.isclose(pm.get_drawdown_pct(), 10.0)
    assert pm.circuit_breaker_active is False

    # 4. Market drops to exactly $42,500 (Equity = $8,500, exactly 15.0% DD == threshold)
    pm.update_market_price("BTCUSDT", 42_500.0)
    assert math.isclose(pm.get_equity(), 8_500.0)
    assert math.isclose(pm.get_drawdown_pct(), 15.0)
    assert pm.circuit_breaker_active is True
    assert pm.circuit_breaker_reason is not None
    assert "15.00%" in pm.circuit_breaker_reason

    # 5. Market drops to $40,000 (Equity = $8,000, 20.0% DD > threshold)
    pm.update_market_price("BTCUSDT", 40_000.0)
    assert math.isclose(pm.get_drawdown_pct(), 20.0)
    assert pm.circuit_breaker_active is True


def test_buy_rejection_after_circuit_breaker_activation() -> None:
    """Verify new BUY entries are rejected with CIRCUIT_BREAKER_ACTIVE when breaker is tripped."""
    cfg = PaperRiskConfig(
        initial_cash=10_000.0,
        max_position_allocation_pct=0.50,
        max_drawdown_limit_pct=0.15,
        fee_rate=0.0,
        slippage_rate=0.0,
    )
    pm = PaperPortfolioManager(cfg)

    # Buy BTC at $50,000 ($5,000 outlay, leaves $5,000 cash)
    pm.buy("BTCUSDT", 50_000.0, 1000)
    cash_before = pm.cash

    # BTC plunges to $15,000 (BTC position drops from $5,000 to $1,500)
    # Total Equity = $5,000 cash + $1,500 = $6,500 (35% DD from $10,000 HWM)
    pm.update_market_price("BTCUSDT", 15_000.0)
    assert pm.circuit_breaker_active is True

    # Attempt new BUY on ETHUSDT
    buy_res = pm.buy("ETHUSDT", 2_000.0, 2000)
    assert buy_res is None
    assert pm.cash == cash_before  # Cash untouched!
    assert "ETHUSDT" not in pm.positions

    # Rejection recorded with detailed audit metadata
    assert len(pm.rejections) == 1
    rej = pm.rejections[0]
    assert rej.reason == "CIRCUIT_BREAKER_ACTIVE"
    assert rej.symbol == "ETHUSDT"
    assert rej.details["drawdown_pct"] >= 15.0
    assert rej.details["threshold_pct"] == 15.0


def test_valid_sells_and_protective_exits_permitted_while_breaker_active() -> None:
    """Verify SELLs and protective stop-loss exits execute freely while circuit breaker is active."""
    cfg = PaperRiskConfig(
        initial_cash=10_000.0,
        max_position_allocation_pct=1.0,
        max_drawdown_limit_pct=0.15,
        fee_rate=0.001,
        slippage_rate=0.0005,
    )
    pm = PaperPortfolioManager(cfg)

    # Buy BTC at $50,000 with protective stop-loss at $40,000
    pos = pm.buy("BTCUSDT", 50_000.0, 1000, stop_loss_price=40_000.0)
    assert pos is not None

    # Price drops to $42,000 (Breaches 15% DD, trips circuit breaker)
    pm.update_market_price("BTCUSDT", 42_000.0)
    assert pm.circuit_breaker_active is True

    # 1. Manual / Signal SELL must succeed even though breaker is active!
    # Let's test stop-loss exit triggering at $39,900
    trade = pm.check_stop_loss("BTCUSDT", 39_900.0, 2000)
    assert trade is not None
    assert trade.exit_reason == "STOP_LOSS"
    assert pm.open_position_count == 0
    assert pm.cash > 0.0  # Proceeds safely liquidated into cash
    assert pm.circuit_breaker_active is True  # Breaker remains active!


def test_high_water_mark_and_breaker_survive_save_restart_reload(tmp_path: Path) -> None:
    """Verify HWM and active circuit breaker are durably persisted and restored across restart."""
    state_file = tmp_path / "cb_state.json"

    # Process 1: Experiences bull run to $15,000 HWM, then crash to $12,000 (20% DD), trips breaker
    pm1 = PaperPortfolioManager(
        config=PaperRiskConfig(initial_cash=10_000.0, max_drawdown_limit_pct=0.15),
        state_file_path=state_file,
        auto_persist=True,
    )
    pm1.buy("BTCUSDT", 50_000.0, 1000)
    # Price rises to $80,000 -> establishes higher HWM
    pm1.update_market_price("BTCUSDT", 80_000.0)
    hwm_peak = pm1.high_water_mark
    assert hwm_peak > 10_000.0

    # Price crashes to $20,000 -> trips circuit breaker
    pm1.update_market_price("BTCUSDT", 20_000.0)
    assert pm1.circuit_breaker_active is True
    triggered_ts = pm1.circuit_breaker_triggered_at_ms

    # Process 2: Restarts from disk
    pm2 = PaperPortfolioManager.load_from_file(state_file)
    assert pm2.circuit_breaker_active is True
    assert pm2.circuit_breaker_triggered_at_ms == triggered_ts
    assert math.isclose(pm2.high_water_mark, hwm_peak)

    # Process 2: Rebound to $85,000 does NOT clear the breaker automatically
    pm2.update_market_price("BTCUSDT", 85_000.0)
    assert pm2.circuit_breaker_active is True  # Still locked!


def test_invalid_or_missing_valuation_data_fails_safely() -> None:
    """Verify invalid, negative, NaN, or missing valuation data fails safely without crashing."""
    pm = PaperPortfolioManager()
    pm.buy("BTCUSDT", 50_000.0, 1000)

    # 1. Missing valuation map
    assert pm.get_drawdown_pct(None) >= 0.0
    assert pm.get_equity(None) > 0.0

    # 2. Non-mapping object passed
    assert pm.get_drawdown_pct([1, 2, 3]) >= 0.0  # type: ignore

    # 3. Invalid / NaN price in map
    assert pm.get_drawdown_pct({"BTCUSDT": float("nan")}) >= 0.0
    assert pm.get_drawdown_pct({"BTCUSDT": -50.0}) >= 0.0
    assert pm.get_drawdown_pct({"BTCUSDT": 0.0}) >= 0.0


def test_explicit_reset_semantics_and_invalid_reset_attempts(tmp_path: Path) -> None:
    """Verify circuit breaker reset semantics, input validation, and invalid reset rejections."""
    state_file = tmp_path / "reset_test.json"
    cfg = PaperRiskConfig(initial_cash=10_000.0, max_position_allocation_pct=1.0, max_drawdown_limit_pct=0.15)
    pm = PaperPortfolioManager(cfg, state_file_path=state_file, auto_persist=True)

    # 1. Reset when NOT active raises PortfolioStateError
    with pytest.raises(PortfolioStateError, match="Circuit breaker is not currently active"):
        pm.reset_circuit_breaker(1000, rationale="Invalid reset attempt")

    # 2. Trip breaker
    pm.buy("BTCUSDT", 50_000.0, 1000)
    pm.update_market_price("BTCUSDT", 40_000.0)  # 20% DD > 15%
    assert pm.circuit_breaker_active is True

    # 3. Invalid inputs
    with pytest.raises(ValidationError, match="timestamp_ms must be positive int"):
        pm.reset_circuit_breaker(-1, rationale="Test")

    with pytest.raises(ValidationError, match="rationale must be a non-empty string"):
        pm.reset_circuit_breaker(2000, rationale="   ")

    # 4. Attempt reset without resetting HWM while drawdown still exceeds threshold
    with pytest.raises(ValidationError, match="Cannot reset circuit breaker: current drawdown"):
        pm.reset_circuit_breaker(2000, rationale="Premature reset", reset_high_water_mark=False)

    # 5. Valid reset with reset_high_water_mark=True
    current_eq = pm.get_equity()
    pm.reset_circuit_breaker(2000, rationale="Risk committee authorized restart", reset_high_water_mark=True)
    assert pm.circuit_breaker_active is False
    assert math.isclose(pm.high_water_mark, current_eq)
    assert pm.get_drawdown_pct() == 0.0

    # Breaker state persists as False
    restored = PaperPortfolioManager.load_from_file(state_file)
    assert restored.circuit_breaker_active is False


def test_persistence_failure_during_risk_state_changes_rolls_back(tmp_path: Path) -> None:
    """Verify state rolls back in memory if persistence fails during a circuit breaker reset."""
    state_file = tmp_path / "rollback_test.json"
    cfg = PaperRiskConfig(initial_cash=10_000.0, max_position_allocation_pct=1.0, max_drawdown_limit_pct=0.15)
    pm = PaperPortfolioManager(cfg, state_file_path=state_file, auto_persist=True)

    pm.buy("BTCUSDT", 50_000.0, 1000)
    pm.update_market_price("BTCUSDT", 40_000.0)
    assert pm.circuit_breaker_active is True
    old_hwm = pm.high_water_mark

    # Mock save_state to fail during reset
    with patch.object(pm, "save_state", side_effect=PortfolioStateError("Disk full")):
        with pytest.raises(PortfolioStateError, match="Disk full"):
            pm.reset_circuit_breaker(2000, rationale="Testing rollback", reset_high_water_mark=True)

    # Memory state rolled back! Circuit breaker remains active!
    assert pm.circuit_breaker_active is True
    assert pm.high_water_mark == old_hwm


def test_backward_compatibility_with_phase_2b_snapshot() -> None:
    """Verify loading Phase 2B snapshot without HWM/circuit_breaker fields succeeds seamlessly."""
    raw_2b_dict = {
        "version": 1,
        "saved_at_utc": "2026-10-12T10:00:00Z",
        "saved_at_ms": 1700000000000,
        "config": {
            "initial_cash": 10000.0,
            "max_position_allocation_pct": 0.2,
            "fee_rate": 0.001,
            "slippage_rate": 0.0005,
            "min_trade_allocation_usd": 10.0,
            "max_open_positions": 5,
            "max_portfolio_exposure_pct": 1.0,
        },
        "initial_cash": 10000.0,
        "cash": 10000.0,
        "trade_counter": 0,
        "last_mark_prices": {},
        "positions": [],
        "closed_trades": [],
        "rejections": [],
    }
    pm = PaperPortfolioManager.from_dict(raw_2b_dict)
    assert pm.cash == 10000.0
    assert pm.high_water_mark == 10000.0
    assert pm.circuit_breaker_active is False
    assert pm.max_drawdown_limit_pct == 0.15


def test_fees_and_slippage_not_double_counted_in_drawdown_and_equity() -> None:
    """Verify open positions liquidation costs and realized PnL are accounted consistently without double-counting fees."""
    cfg = PaperRiskConfig(
        initial_cash=10_000.0,
        max_position_allocation_pct=0.5,
        fee_rate=0.001,       # 0.1%
        slippage_rate=0.0005,  # 0.05%
    )
    pm = PaperPortfolioManager(cfg)

    # Buy BTC at $50,000
    pos = pm.buy("BTCUSDT", 50_000.0, 1000)
    assert pos is not None

    # Before selling, calculate equity and drawdown at current price $50,000
    equity_pre_sell = pm.get_equity({"BTCUSDT": 50_000.0})
    dd_pre_sell = pm.get_drawdown_pct({"BTCUSDT": 50_000.0})

    # Execute SELL at exactly $50,000
    trade = pm.sell("BTCUSDT", 50_000.0, 2000)
    assert trade is not None

    # Post-sell equity is purely cash
    equity_post_sell = pm.get_equity()
    dd_post_sell = pm.get_drawdown_pct()

    # Invariant: pre-sell liquidation value was already net of exit fees & slippage.
    # Therefore, post-sell cash equity must equal pre-sell marked equity within floating point precision!
    assert math.isclose(equity_pre_sell, equity_post_sell, rel_tol=1e-9)
    assert math.isclose(dd_pre_sell, dd_post_sell, rel_tol=1e-9)

    # Total fees paid equals entry fee + exit fee, matching trade.total_fees
    assert math.isclose(pm.total_fees_paid, trade.total_fees, rel_tol=1e-9)
    assert math.isclose(pm.total_slippage_cost, trade.slippage_cost, rel_tol=1e-9)


def test_drawdown_changes_from_open_position_mark_to_market_valuation() -> None:
    """Verify drawdown percentage smoothly tracks fluctuating open-position mark-to-market prices."""
    cfg = PaperRiskConfig(
        initial_cash=10_000.0,
        max_position_allocation_pct=1.0,
        max_drawdown_limit_pct=0.20,
        fee_rate=0.0,
        slippage_rate=0.0,
    )
    pm = PaperPortfolioManager(cfg)

    # Full allocation into BTC at $50,000 (0.2 BTC)
    pm.buy("BTCUSDT", 50_000.0, 1000)
    assert pm.get_drawdown_pct() == 0.0

    # 1. Price appreciates to $60,000 -> Equity becomes $12,000, new HWM
    pm.update_market_price("BTCUSDT", 60_000.0)
    assert math.isclose(pm.high_water_mark, 12_000.0)
    assert pm.get_drawdown_pct() == 0.0

    # 2. Price retraces to $54,000 -> Equity is $10,800. DD = (12,000 - 10,800) / 12,000 = 10%
    pm.update_market_price("BTCUSDT", 54_000.0)
    assert math.isclose(pm.get_drawdown_pct(), 10.0)
    assert pm.circuit_breaker_active is False

    # 3. Price drops to $48,000 -> Equity is $9,600. DD = (12,000 - 9,600) / 12,000 = 20% (reaches threshold)
    pm.update_market_price("BTCUSDT", 48_000.0)
    assert math.isclose(pm.get_drawdown_pct(), 20.0)
    assert pm.circuit_breaker_active is True

    # 4. Price rebounds to $54,000 -> Drawdown drops back to 10%, but circuit breaker remains locked
    pm.update_market_price("BTCUSDT", 54_000.0)
    assert math.isclose(pm.get_drawdown_pct(), 10.0)
    assert pm.circuit_breaker_active is True  # Latched!


def test_persistence_failure_during_circuit_breaker_activation_rolls_back(tmp_path: Path) -> None:
    """Verify in-memory circuit breaker activation rolls back if atomic save_state fails."""
    state_file = tmp_path / "activation_rollback.json"
    cfg = PaperRiskConfig(initial_cash=10_000.0, max_position_allocation_pct=1.0, max_drawdown_limit_pct=0.15)
    pm = PaperPortfolioManager(cfg, state_file_path=state_file, auto_persist=True)

    pm.buy("BTCUSDT", 50_000.0, 1000)

    # Price would trip the breaker, but save_state raises an error
    with patch.object(pm, "save_state", side_effect=PortfolioStateError("Disk write fault")):
        with pytest.raises(PortfolioStateError, match="Disk write fault"):
            pm.check_drawdown_circuit_breaker({"BTCUSDT": 40_000.0}, timestamp_ms=2000)

    # In-memory circuit breaker activation rolled back
    assert pm.circuit_breaker_active is False
    assert pm.circuit_breaker_triggered_at_ms is None
    assert pm.circuit_breaker_reason is None


def test_restart_does_not_clear_circuit_breaker_even_if_rebounded(tmp_path: Path) -> None:
    """Verify process restart maintains active circuit breaker even after prices rebound."""
    state_file = tmp_path / "rebound_restart.json"
    cfg = PaperRiskConfig(initial_cash=10_000.0, max_position_allocation_pct=1.0, max_drawdown_limit_pct=0.15)

    # Process 1 trips breaker
    pm1 = PaperPortfolioManager(cfg, state_file_path=state_file, auto_persist=True)
    pm1.buy("BTCUSDT", 50_000.0, 1000)
    pm1.update_market_price("BTCUSDT", 40_000.0)  # 20% DD -> trips breaker
    assert pm1.circuit_breaker_active is True

    # Process 2 restarts and prices rebound above initial entry
    pm2 = PaperPortfolioManager(state_file_path=state_file, auto_persist=True)
    assert pm2.circuit_breaker_active is True

    # Market rises to 60,000 (all time high)
    pm2.update_market_price("BTCUSDT", 60_000.0)
    # Breaker must still remain active
    assert pm2.circuit_breaker_active is True

    # BUY still rejected
    assert pm2.buy("ETHUSDT", 3000.0, 2000) is None
    assert pm2.rejections[-1].reason == "CIRCUIT_BREAKER_ACTIVE"


def test_unsupported_state_schema_version_rejected_and_quarantined(tmp_path: Path) -> None:
    """Verify saved state with unsupported schema version (e.g. version 2 or 0) is quarantined and raises CorruptedStateError."""
    state_file = tmp_path / "future_version_state.json"
    state_file.write_text(json.dumps({"version": 2, "cash": 10000.0}), encoding="utf-8")

    with pytest.raises(CorruptedStateError, match="Unsupported state version"):
        PaperPortfolioManager.load_from_file(state_file)

    assert not state_file.exists()
    bak_files = list(tmp_path.glob("future_version_state.corrupted.*.bak"))
    assert len(bak_files) == 1


def test_phase_2b_migration_reconstructs_hwm_from_closed_trades_and_trips_breaker_if_breached() -> None:
    """Verify migrating snapshot without HWM reconstructs peak from closed trades and activates breaker if breached."""
    # Portfolio history: started with $10,000, trade 1 won +$5,000 (equity reached $15,000 peak),
    # trade 2 lost -$3,000 (equity fell to $12,000).
    # Drawdown from peak $15,000 is (15,000 - 12,000) / 15,000 = 20.0% > 15.0% threshold.
    t1 = PaperTradeRecord(
        trade_id=1,
        symbol="BTCUSDT",
        entry_time_ms=1000,
        exit_time_ms=2000,
        entry_price=50000.0,
        exit_price=75000.0,
        entry_unadjusted_price=50000.0,
        exit_unadjusted_price=75000.0,
        quantity=0.2,
        entry_fee=0.0,
        exit_fee=0.0,
        total_fees=0.0,
        slippage_cost=0.0,
        entry_outlay=10000.0,
        exit_proceeds=15000.0,
        gross_pnl=5000.0,
        net_pnl=5000.0,
        return_pct=50.0,
        exit_reason="SIGNAL_SELL",
    )
    t2 = PaperTradeRecord(
        trade_id=2,
        symbol="ETHUSDT",
        entry_time_ms=3000,
        exit_time_ms=4000,
        entry_price=3000.0,
        exit_price=2400.0,
        entry_unadjusted_price=3000.0,
        exit_unadjusted_price=2400.0,
        quantity=5.0,
        entry_fee=0.0,
        exit_fee=0.0,
        total_fees=0.0,
        slippage_cost=0.0,
        entry_outlay=15000.0,
        exit_proceeds=12000.0,
        gross_pnl=-3000.0,
        net_pnl=-3000.0,
        return_pct=-20.0,
        exit_reason="SIGNAL_SELL",
    )
    # Accounting invariant: cash = initial_cash (10000) + realized_pnl (+2000) = 12000.0
    snap = {
        "version": 1,
        "saved_at_utc": "2026-10-12T10:00:00Z",
        "saved_at_ms": 1700000000000,
        "config": {
            "initial_cash": 10000.0,
            "max_position_allocation_pct": 1.0,
            "fee_rate": 0.0,
            "slippage_rate": 0.0,
            "min_trade_allocation_usd": 10.0,
            "max_open_positions": 5,
            "max_portfolio_exposure_pct": 1.0,
            "max_drawdown_limit_pct": 0.15,
        },
        "initial_cash": 10000.0,
        "cash": 12000.0,
        "trade_counter": 2,
        "last_mark_prices": {},
        "positions": [],
        "closed_trades": [t1.to_dict(), t2.to_dict()],
        "rejections": [],
        # high_water_mark and circuit_breaker_active omitted (Phase 2B format)
    }

    pm = PaperPortfolioManager.from_dict(snap)
    # Reconstructed high_water_mark must be $15,000, NOT $10,000 or $12,000!
    assert math.isclose(pm.high_water_mark, 15000.0)
    assert math.isclose(pm.get_drawdown_pct(), 20.0)
    # Because 20% >= 15% threshold, breaker was safely activated upon migration!
    assert pm.circuit_breaker_active is True
    assert pm.circuit_breaker_reason is not None

    # New BUY entries are blocked!
    buy_res = pm.buy("SOLUSDT", 100.0, 5000)
    assert buy_res is None
    assert pm.rejections[-1].reason == "CIRCUIT_BREAKER_ACTIVE"
