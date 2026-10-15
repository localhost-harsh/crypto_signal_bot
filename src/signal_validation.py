"""Signal Validation, Strategy Comparison, and Calibration Evaluation Module.

Provides deterministic, lookahead-free evaluation comparing baseline strategy signals
against Milestone 22D Multi-Factor Intelligence Engine approved signals using identical
execution assumptions, ATR-based risk management (SL, TP1, TP2, TP3), and chronological splits.
"""

from __future__ import annotations

import bisect
import logging
import math
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Any, Mapping, Sequence

from src.analysis import MarketAnalyzer
from src.candlestick import Candle, validate_timeframe
from src.indicators import validate_candle_series
from src.market_data import ValidationError, validate_symbol
from src.multi_factor import (
    DECISION_BUY,
    DECISION_NO_TRADE,
    DECISION_SELL,
    MultiFactorAnalysisResult,
    MultiFactorEngine,
    MultiFactorPolicy,
)
from src.signals import (
    SIGNAL_BUY,
    SIGNAL_HOLD,
    SIGNAL_SELL,
    SUPPORTED_SIGNALS,
    SignalEngine,
    TradingSignal,
)
from src.trade_plan import TradePlan, TradePlanCalculator, TradePlanConfig

logger = logging.getLogger(__name__)

OUTCOME_RESOLVED_SL = "RESOLVED_SL"
OUTCOME_RESOLVED_TP1 = "RESOLVED_TP1"
OUTCOME_RESOLVED_TP2 = "RESOLVED_TP2"
OUTCOME_RESOLVED_TP3 = "RESOLVED_TP3"
OUTCOME_AMBIGUOUS_SAME_CANDLE = "AMBIGUOUS_SAME_CANDLE"
OUTCOME_UNRESOLVED = "UNRESOLVED"
OUTCOME_EXPIRED = "EXPIRED"
OUTCOME_NO_FILL = "NO_FILL"

LEVEL_SL = "SL"
LEVEL_TP1 = "TP1"
LEVEL_TP2 = "TP2"
LEVEL_TP3 = "TP3"
LEVEL_NEITHER = "NEITHER"
LEVEL_AMBIGUOUS = "AMBIGUOUS"

DEFAULT_SCORE_BANDS: tuple[tuple[float, float, str], ...] = (
    (0.0, 59.9, "<60 (Rejected)"),
    (60.0, 69.9, "60-69"),
    (70.0, 79.9, "70-79"),
    (80.0, 89.9, "80-89"),
    (90.0, 100.0, "90-100"),
)


# ==============================================================================
# Domain Configuration
# ==============================================================================

@dataclass(frozen=True)
class SignalValidationConfig:
    """Configuration parameters for deterministic strategy comparison."""

    initial_capital: float = 10_000.0
    fee_rate: float = 0.001          # 0.10% exchange fee per side
    slippage_rate: float = 0.0005    # 0.05% slippage per side
    trade_allocation: float = 1.0    # Fraction of cash allocated per trade
    max_holding_bars: int = 50       # Maximum bars before position expiration
    train_ratio: float = 0.60        # In-sample fraction
    val_ratio: float = 0.20          # Validation fraction
    test_ratio: float = 0.20         # Out-of-sample holdout fraction
    conservative_same_candle: bool = True  # If True, same-candle SL & TP touch resolves to SL

    def __post_init__(self) -> None:
        """Validate configuration bounds strictly."""
        if isinstance(self.initial_capital, bool) or not isinstance(self.initial_capital, (int, float)):
            raise ValidationError(f"initial_capital must be numeric float, got {self.initial_capital!r}.")
        f_cap = float(self.initial_capital)
        if not math.isfinite(f_cap) or f_cap <= 0.0:
            raise ValidationError(f"initial_capital must be positive and finite, got {self.initial_capital!r}.")
        object.__setattr__(self, "initial_capital", f_cap)

        for name, val in (("fee_rate", self.fee_rate), ("slippage_rate", self.slippage_rate)):
            if isinstance(val, bool) or not isinstance(val, (int, float)):
                raise ValidationError(f"{name} must be numeric float, got {val!r}.")
            f_val = float(val)
            if not math.isfinite(f_val) or f_val < 0.0:
                raise ValidationError(f"{name} must be finite and non-negative, got {val!r}.")
            object.__setattr__(self, name, f_val)

        if isinstance(self.trade_allocation, bool) or not isinstance(self.trade_allocation, (int, float)):
            raise ValidationError(f"trade_allocation must be numeric float, got {self.trade_allocation!r}.")
        f_alloc = float(self.trade_allocation)
        if not math.isfinite(f_alloc) or not (0.0 < f_alloc <= 1.0):
            raise ValidationError(f"trade_allocation must satisfy 0.0 < trade_allocation <= 1.0, got {self.trade_allocation!r}.")
        object.__setattr__(self, "trade_allocation", f_alloc)

        if isinstance(self.max_holding_bars, bool) or not isinstance(self.max_holding_bars, int) or self.max_holding_bars < 1:
            raise ValidationError(f"max_holding_bars must be positive int >= 1, got {self.max_holding_bars!r}.")

        # Split ratios validation
        for r_name, r_val in (("train_ratio", self.train_ratio), ("val_ratio", self.val_ratio), ("test_ratio", self.test_ratio)):
            if isinstance(r_val, bool) or not isinstance(r_val, (int, float)) or not math.isfinite(r_val) or r_val < 0.0:
                raise ValidationError(f"{r_name} must be non-negative finite float, got {r_val!r}.")
        total_splits = round(self.train_ratio + self.val_ratio + self.test_ratio, 6)
        if not math.isclose(total_splits, 1.0, abs_tol=1e-5):
            raise ValidationError(f"Split ratios must sum to 1.0, got {total_splits}.")


# ==============================================================================
# Domain Models
# ==============================================================================

@dataclass(frozen=True)
class SignalOutcome:
    """Immutable record of an individual signal and its simulated trade outcome."""

    signal_id: str
    symbol: str
    timeframe: str
    side: str                            # "BUY" or "SELL"
    signal_time_ms: int                  # Decision candle close_time
    is_approved_by_multi_factor: bool
    evidence_score: float
    rejection_reasons: tuple[str, ...]
    conflicting_factors: tuple[str, ...]
    entry_reference_price: float         # Decision candle close price
    entry_fill_price: float | None       # Next-bar open price adjusted for slippage
    entry_time_ms: int | None            # Next-bar open_time
    stop_loss: float
    take_profit_1: float
    take_profit_2: float
    take_profit_3: float
    risk_distance: float
    outcome_status: str                  # RESOLVED_SL, RESOLVED_TP1, etc.
    first_level_hit: str                 # "SL", "TP1", "TP2", "TP3", "NEITHER", "AMBIGUOUS"
    exit_price: float | None
    exit_time_ms: int | None
    exit_reason: str
    gross_pnl: float
    fees_paid: float
    slippage_cost: float
    net_pnl: float
    return_pct: float
    r_multiple: float | None
    mfe_pct: float | None                # Maximum Favorable Excursion (%)
    mae_pct: float | None                # Maximum Adverse Excursion (%)
    bars_held: int
    data_quality_warnings: tuple[str, ...]
    subsequent_candle_times: tuple[int, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        """Serialize outcome record to dictionary."""
        return {
            "signal_id": self.signal_id,
            "symbol": self.symbol,
            "timeframe": self.timeframe,
            "side": self.side,
            "signal_time_ms": self.signal_time_ms,
            "is_approved_by_multi_factor": self.is_approved_by_multi_factor,
            "evidence_score": self.evidence_score,
            "rejection_reasons": list(self.rejection_reasons),
            "conflicting_factors": list(self.conflicting_factors),
            "entry_reference_price": self.entry_reference_price,
            "entry_fill_price": self.entry_fill_price,
            "entry_time_ms": self.entry_time_ms,
            "stop_loss": self.stop_loss,
            "take_profit_1": self.take_profit_1,
            "take_profit_2": self.take_profit_2,
            "take_profit_3": self.take_profit_3,
            "risk_distance": self.risk_distance,
            "outcome_status": self.outcome_status,
            "first_level_hit": self.first_level_hit,
            "exit_price": self.exit_price,
            "exit_time_ms": self.exit_time_ms,
            "exit_reason": self.exit_reason,
            "gross_pnl": self.gross_pnl,
            "fees_paid": self.fees_paid,
            "slippage_cost": self.slippage_cost,
            "net_pnl": self.net_pnl,
            "return_pct": self.return_pct,
            "r_multiple": self.r_multiple,
            "mfe_pct": self.mfe_pct,
            "mae_pct": self.mae_pct,
            "bars_held": self.bars_held,
            "data_quality_warnings": list(self.data_quality_warnings),
            "subsequent_candle_times": list(self.subsequent_candle_times),
        }


@dataclass(frozen=True)
class StrategyEvaluationMetrics:
    """Immutable aggregate risk-adjusted metrics for a strategy cohort."""

    strategy_name: str
    total_opportunities: int
    generated_signals: int
    approved_signals: int
    completed_trades: int
    unresolved_trades: int
    winning_trades: int
    losing_trades: int
    breakeven_trades: int
    win_rate_pct: float | None
    profit_factor: float | None
    net_total_pnl: float
    net_total_return_pct: float
    gross_profit: float
    gross_loss: float
    max_drawdown_pct: float
    avg_win_pnl: float | None
    avg_loss_pnl: float | None
    avg_trade_pnl: float | None
    expectancy_per_trade: float | None
    avg_r_multiple: float | None
    exposure_time_pct: float
    rejection_counts_by_reason: Mapping[str, int]
    long_metrics: Mapping[str, Any]
    short_metrics: Mapping[str, Any]
    uncertainty: Mapping[str, Any]
    initial_equity: float = 10_000.0
    final_equity: float = 10_000.0
    peak_equity: float = 10_000.0
    peak_time_ms: int | None = None
    trough_equity: float = 10_000.0
    trough_time_ms: int | None = None
    total_fees: float = 0.0
    total_slippage: float = 0.0
    is_ruined: bool = False
    ruin_time_ms: int | None = None
    ruin_trade_index: int | None = None
    unbounded_loss_ratio_pct: float | None = None

    def to_dict(self) -> dict[str, Any]:
        """Serialize metrics to dictionary."""
        return {
            "strategy_name": self.strategy_name,
            "total_opportunities": self.total_opportunities,
            "generated_signals": self.generated_signals,
            "approved_signals": self.approved_signals,
            "completed_trades": self.completed_trades,
            "unresolved_trades": self.unresolved_trades,
            "winning_trades": self.winning_trades,
            "losing_trades": self.losing_trades,
            "breakeven_trades": self.breakeven_trades,
            "win_rate_pct": self.win_rate_pct,
            "profit_factor": self.profit_factor,
            "net_total_pnl": self.net_total_pnl,
            "net_total_return_pct": self.net_total_return_pct,
            "gross_profit": self.gross_profit,
            "gross_loss": self.gross_loss,
            "max_drawdown_pct": self.max_drawdown_pct,
            "avg_win_pnl": self.avg_win_pnl,
            "avg_loss_pnl": self.avg_loss_pnl,
            "avg_trade_pnl": self.avg_trade_pnl,
            "expectancy_per_trade": self.expectancy_per_trade,
            "avg_r_multiple": self.avg_r_multiple,
            "exposure_time_pct": self.exposure_time_pct,
            "rejection_counts_by_reason": dict(self.rejection_counts_by_reason),
            "long_metrics": dict(self.long_metrics),
            "short_metrics": dict(self.short_metrics),
            "uncertainty": dict(self.uncertainty),
            "initial_equity": self.initial_equity,
            "final_equity": self.final_equity,
            "peak_equity": self.peak_equity,
            "peak_time_ms": self.peak_time_ms,
            "trough_equity": self.trough_equity,
            "trough_time_ms": self.trough_time_ms,
            "total_fees": self.total_fees,
            "total_slippage": self.total_slippage,
            "is_ruined": self.is_ruined,
            "ruin_time_ms": self.ruin_time_ms,
            "ruin_trade_index": self.ruin_trade_index,
            "unbounded_loss_ratio_pct": self.unbounded_loss_ratio_pct,
        }


@dataclass(frozen=True)
class ScoreBandCalibrationSummary:
    """Calibration statistics for a specific evidence score band."""

    band_name: str
    min_score: float
    max_score: float
    sample_count: int
    completed_trades: int
    win_rate_pct: float | None
    net_pnl: float
    avg_r_multiple: float | None
    expectancy_per_trade: float | None
    is_sufficient_sample: bool

    def to_dict(self) -> dict[str, Any]:
        """Serialize band summary to dictionary."""
        return {
            "band_name": self.band_name,
            "min_score": self.min_score,
            "max_score": self.max_score,
            "sample_count": self.sample_count,
            "completed_trades": self.completed_trades,
            "win_rate_pct": self.win_rate_pct,
            "net_pnl": self.net_pnl,
            "avg_r_multiple": self.avg_r_multiple,
            "expectancy_per_trade": self.expectancy_per_trade,
            "is_sufficient_sample": self.is_sufficient_sample,
        }


@dataclass(frozen=True)
class ValidationComparisonReport:
    """Immutable comprehensive evaluation report comparing baseline vs multi-factor strategy."""

    symbol: str
    timeframe: str
    start_time_ms: int
    end_time_ms: int
    total_bars: int
    evaluated_bars: int
    baseline_metrics: StrategyEvaluationMetrics
    filtered_metrics: StrategyEvaluationMetrics
    delta_metrics: Mapping[str, Any]
    score_calibration: tuple[ScoreBandCalibrationSummary, ...]
    calibration_conclusion: str
    in_sample_comparison: Mapping[str, Any]
    validation_comparison: Mapping[str, Any]
    out_of_sample_comparison: Mapping[str, Any]
    historical_news_note: str
    all_outcomes: tuple[SignalOutcome, ...]

    def to_dict(self) -> dict[str, Any]:
        """Serialize complete report to dictionary."""
        return {
            "symbol": self.symbol,
            "timeframe": self.timeframe,
            "start_time_ms": self.start_time_ms,
            "end_time_ms": self.end_time_ms,
            "total_bars": self.total_bars,
            "evaluated_bars": self.evaluated_bars,
            "baseline_metrics": self.baseline_metrics.to_dict(),
            "filtered_metrics": self.filtered_metrics.to_dict(),
            "delta_metrics": dict(self.delta_metrics),
            "score_calibration": [b.to_dict() for b in self.score_calibration],
            "calibration_conclusion": self.calibration_conclusion,
            "in_sample_comparison": dict(self.in_sample_comparison),
            "validation_comparison": dict(self.validation_comparison),
            "out_of_sample_comparison": dict(self.out_of_sample_comparison),
            "historical_news_note": self.historical_news_note,
            "total_outcomes_count": len(self.all_outcomes),
        }


# ==============================================================================
# Helper Calculation Functions
# ==============================================================================

def calculate_metrics_from_outcomes(
    outcomes: Sequence[SignalOutcome],
    strategy_name: str,
    total_opportunities: int,
    initial_capital: float,
    total_evaluated_bars: int,
    rejection_counts: Mapping[str, int] | None = None,
) -> StrategyEvaluationMetrics:
    """Calculate deterministic risk-adjusted performance metrics from trade outcomes.

    Zero trades, zero losses, and missing samples are handled safely without crashing.
    """
    generated_count = len(outcomes)
    approved_count = sum(1 for o in outcomes if o.is_approved_by_multi_factor)

    completed = [o for o in outcomes if o.outcome_status in (
        OUTCOME_RESOLVED_SL,
        OUTCOME_RESOLVED_TP1,
        OUTCOME_RESOLVED_TP2,
        OUTCOME_RESOLVED_TP3,
        OUTCOME_AMBIGUOUS_SAME_CANDLE,
        OUTCOME_EXPIRED,
    )]
    unresolved_count = sum(1 for o in outcomes if o.outcome_status in (OUTCOME_UNRESOLVED, OUTCOME_NO_FILL))

    completed_count = len(completed)

    winning = [o for o in completed if o.net_pnl > 0.0]
    losing = [o for o in completed if o.net_pnl < 0.0]
    breakeven = [o for o in completed if math.isclose(o.net_pnl, 0.0, abs_tol=1e-8)]

    winning_count = len(winning)
    losing_count = len(losing)
    breakeven_count = len(breakeven)

    win_rate_pct = (winning_count / completed_count * 100.0) if completed_count > 0 else None

    gross_profit = sum(o.net_pnl for o in winning)
    gross_loss = abs(sum(o.net_pnl for o in losing))
    net_total_pnl = sum(o.net_pnl for o in completed)
    net_total_return_pct = (net_total_pnl / initial_capital * 100.0) if initial_capital > 0.0 else 0.0

    if gross_loss > 0.0:
        profit_factor = gross_profit / gross_loss
    elif gross_profit > 0.0:
        profit_factor = None  # Zero loss with profit: undefined/infinite, represented as None
    else:
        profit_factor = None

    avg_win_pnl = (gross_profit / winning_count) if winning_count > 0 else None
    avg_loss_pnl = (-gross_loss / losing_count) if losing_count > 0 else None
    avg_trade_pnl = (net_total_pnl / completed_count) if completed_count > 0 else None

    # Expectancy per trade: (P(win) * avg_win) + (P(loss) * avg_loss)
    if completed_count > 0 and avg_win_pnl is not None and avg_loss_pnl is not None:
        p_win = winning_count / completed_count
        p_loss = losing_count / completed_count
        expectancy_per_trade = (p_win * avg_win_pnl) + (p_loss * avg_loss_pnl)
    elif completed_count > 0 and avg_win_pnl is not None:
        expectancy_per_trade = avg_win_pnl
    elif completed_count > 0 and avg_loss_pnl is not None:
        expectancy_per_trade = avg_loss_pnl
    else:
        expectancy_per_trade = None

    # Average R-multiple
    r_mults = [o.r_multiple for o in completed if o.r_multiple is not None]
    avg_r_multiple = (sum(r_mults) / len(r_mults)) if r_mults else None

    total_fees = sum(o.fees_paid for o in completed)
    total_slippage = sum(o.slippage_cost for o in completed)

    # Maximum Drawdown calculation over cumulative PnL
    cum_equity = initial_capital
    peak = initial_capital
    peak_time_ms = completed[0].entry_time_ms if completed else None
    trough = initial_capital
    trough_time_ms = completed[0].entry_time_ms if completed else None

    max_dd_pct = 0.0
    unbounded_loss_ratio = 0.0
    is_ruined = False
    ruin_time_ms = None
    ruin_trade_index = None

    for idx_t, o in enumerate(completed):
        cum_equity += o.net_pnl
        t_ms = o.exit_time_ms or o.entry_time_ms

        if cum_equity > peak:
            peak = cum_equity
            peak_time_ms = t_ms

        if cum_equity < trough:
            trough = cum_equity
            trough_time_ms = t_ms

        if peak > 0.0:
            # Standard financial portfolio drawdown is capped at 100.0% (total ruin)
            bounded_eq = max(0.0, cum_equity)
            dd_bounded = ((peak - bounded_eq) / peak) * 100.0
            if dd_bounded > max_dd_pct:
                max_dd_pct = dd_bounded

            # Unbounded flat-stake deficit ratio
            dd_unbounded = ((peak - cum_equity) / peak) * 100.0
            if dd_unbounded > unbounded_loss_ratio:
                unbounded_loss_ratio = dd_unbounded

        if cum_equity <= 0.0 and not is_ruined:
            is_ruined = True
            ruin_time_ms = t_ms
            ruin_trade_index = idx_t + 1

    # Exposure: Total bars held divided by total evaluated bars
    total_bars_held = sum(o.bars_held for o in completed)
    exposure_time_pct = (total_bars_held / total_evaluated_bars * 100.0) if total_evaluated_bars > 0 else 0.0

    # Uncertainty estimates
    if completed_count >= 5 and win_rate_pct is not None:
        p = win_rate_pct / 100.0
        se = math.sqrt(p * (1.0 - p) / completed_count) * 100.0
        ci_lower = max(0.0, win_rate_pct - 1.96 * se)
        ci_upper = min(100.0, win_rate_pct + 1.96 * se)
        uncertainty = {
            "win_rate_standard_error": round(se, 2),
            "win_rate_ci_95": (round(ci_lower, 1), round(ci_upper, 1)),
            "is_small_sample": completed_count < 30,
            "sample_warning": "Sample size < 30; conclusions should be treated with extreme caution." if completed_count < 30 else "Sample size >= 30.",
        }
    else:
        uncertainty = {
            "win_rate_standard_error": None,
            "win_rate_ci_95": None,
            "is_small_sample": True,
            "sample_warning": f"Insufficient sample size ({completed_count} completed trades). Results are inconclusive.",
        }

    # Side breakdown: Long (BUY) vs Short (SELL)
    def _side_stats(side_str: str) -> dict[str, Any]:
        side_comp = [o for o in completed if o.side == side_str]
        s_count = len(side_comp)
        s_win = sum(1 for o in side_comp if o.net_pnl > 0.0)
        s_loss = sum(1 for o in side_comp if o.net_pnl < 0.0)
        s_wr = (s_win / s_count * 100.0) if s_count > 0 else None
        s_pnl = sum(o.net_pnl for o in side_comp)
        s_r = [o.r_multiple for o in side_comp if o.r_multiple is not None]
        s_avg_r = (sum(s_r) / len(s_r)) if s_r else None
        return {
            "side": side_str,
            "note": "Simulated short exposure" if side_str == SIGNAL_SELL else "Simulated spot/long exposure",
            "trades": s_count,
            "winning": s_win,
            "losing": s_loss,
            "win_rate_pct": s_wr,
            "net_pnl": round(s_pnl, 2),
            "avg_r_multiple": round(s_avg_r, 2) if s_avg_r is not None else None,
        }

    long_stats = _side_stats(SIGNAL_BUY)
    short_stats = _side_stats(SIGNAL_SELL)

    return StrategyEvaluationMetrics(
        strategy_name=strategy_name,
        total_opportunities=total_opportunities,
        generated_signals=generated_count,
        approved_signals=approved_count,
        completed_trades=completed_count,
        unresolved_trades=unresolved_count,
        winning_trades=winning_count,
        losing_trades=losing_count,
        breakeven_trades=breakeven_count,
        win_rate_pct=round(win_rate_pct, 2) if win_rate_pct is not None else None,
        profit_factor=round(profit_factor, 2) if profit_factor is not None else None,
        net_total_pnl=round(net_total_pnl, 2),
        net_total_return_pct=round(net_total_return_pct, 2),
        gross_profit=round(gross_profit, 2),
        gross_loss=round(gross_loss, 2),
        max_drawdown_pct=round(max_dd_pct, 2),
        avg_win_pnl=round(avg_win_pnl, 2) if avg_win_pnl is not None else None,
        avg_loss_pnl=round(avg_loss_pnl, 2) if avg_loss_pnl is not None else None,
        avg_trade_pnl=round(avg_trade_pnl, 2) if avg_trade_pnl is not None else None,
        expectancy_per_trade=round(expectancy_per_trade, 2) if expectancy_per_trade is not None else None,
        avg_r_multiple=round(avg_r_multiple, 2) if avg_r_multiple is not None else None,
        exposure_time_pct=round(exposure_time_pct, 2),
        rejection_counts_by_reason=dict(rejection_counts or {}),
        long_metrics=long_stats,
        short_metrics=short_stats,
        uncertainty=uncertainty,
        initial_equity=round(initial_capital, 2),
        final_equity=round(cum_equity, 2),
        peak_equity=round(peak, 2),
        peak_time_ms=peak_time_ms,
        trough_equity=round(trough, 2),
        trough_time_ms=trough_time_ms,
        total_fees=round(total_fees, 2),
        total_slippage=round(total_slippage, 2),
        is_ruined=is_ruined,
        ruin_time_ms=ruin_time_ms,
        ruin_trade_index=ruin_trade_index,
        unbounded_loss_ratio_pct=round(unbounded_loss_ratio, 2) if unbounded_loss_ratio > 100.0 else None,
    )


# ==============================================================================
# Signal Validation Engine
# ==============================================================================

class SignalValidationEngine:
    """Historical signal validation and performance comparison engine.

    Enforces strictly closed candles, zero lookahead across multi-timeframes,
    next-bar open execution with realistic slippage and fees, and fair baseline
    versus multi-factor filtered strategy evaluation.
    """

    def __init__(
        self,
        *,
        signal_engine: SignalEngine | None = None,
        multi_factor_engine: MultiFactorEngine | None = None,
        trade_plan_calculator: TradePlanCalculator | None = None,
        config: SignalValidationConfig | None = None,
    ) -> None:
        """Initialize engine with validated components."""
        self._signal_engine = signal_engine or SignalEngine()
        self._multi_factor_engine = multi_factor_engine or MultiFactorEngine()
        self._trade_plan_calc = trade_plan_calculator or TradePlanCalculator()
        self._config = config or SignalValidationConfig()

    @property
    def config(self) -> SignalValidationConfig:
        """Active configuration."""
        return self._config

    def evaluate_dataset(
        self,
        candles: Sequence[Candle],
        *,
        multi_timeframe_candles: Mapping[str, Sequence[Candle]] | None = None,
        btc_candles: Sequence[Candle] | None = None,
    ) -> ValidationComparisonReport:
        """Evaluate baseline versus multi-factor strategy over historical candles.

        Args:
            candles: Chronological sequence of validated closed Candle instances.
            multi_timeframe_candles: Optional pre-fetched higher timeframe candle series.
            btc_candles: Optional pre-fetched benchmark BTC candle series.

        Returns:
            Validated immutable ValidationComparisonReport container.

        Raises:
            ValidationError: On invalid, empty, or unclosed candle sequence.
        """
        if not candles:
            raise ValidationError("Candle sequence cannot be empty for signal validation.")

        validate_candle_series(candles)

        first_candle = candles[0]
        symbol = first_candle.symbol
        timeframe = first_candle.timeframe

        for i, c in enumerate(candles):
            if c.symbol != symbol:
                raise ValidationError(f"Inconsistent symbol at index {i}: expected {symbol!r}, got {c.symbol!r}.")
            if c.timeframe != timeframe:
                raise ValidationError(f"Inconsistent timeframe at index {i}: expected {timeframe!r}, got {c.timeframe!r}.")
            if not c.is_closed:
                raise ValidationError(f"Candle at index {i} is not closed.")

        total_bars = len(candles)
        warmup_bars = self._signal_engine.min_required_history

        if total_bars < warmup_bars + 2:
            raise ValidationError(
                f"Insufficient candles for validation: provided {total_bars}, "
                f"requires at least {warmup_bars + 2} bars."
            )

        start_time_ms = candles[0].open_time
        end_time_ms = candles[-1].close_time
        evaluated_bars = total_bars - warmup_bars + 1

        # Precompute snapshots across candles in O(N)
        snapshots = self._signal_engine.analyzer.analyze_series(candles)

        # Precompute close times for lookahead-free bisect slicing
        mtf_close_times: dict[str, list[int]] = {}
        if multi_timeframe_candles:
            for tf_k, tf_c_list in multi_timeframe_candles.items():
                mtf_close_times[tf_k] = [c.close_time for c in tf_c_list]

        btc_close_times: list[int] = []
        if btc_candles:
            btc_close_times = [c.close_time for c in btc_candles]

        # 1. Generate all baseline signals and multi-factor evaluations chronologically
        baseline_outcomes: list[SignalOutcome] = []
        filtered_outcomes: list[SignalOutcome] = []
        rejection_reason_counts: dict[str, int] = {
            "multi_timeframe": 0,
            "volume_deficient": 0,
            "volume_climax": 0,
            "btc_context": 0,
            "news_sentiment": 0,
            "score_threshold": 0,
        }

        # Track active positions to prevent unrealistic overlapping signals on the same symbol
        active_baseline_until_idx = -1
        active_filtered_until_idx = -1

        for idx in range(warmup_bars - 1, total_bars):
            cur_candle = candles[idx]
            cur_snapshot = snapshots[idx]

            # Generate baseline signal at cur_candle.close_time
            base_sig = self._signal_engine.evaluate_snapshot(
                cur_snapshot,
                cur_candle,
                reference_time_ms=cur_candle.close_time,
            )

            if base_sig.signal not in (SIGNAL_BUY, SIGNAL_SELL):
                continue

            # Eligible baseline signal opportunity!
            signal_time_ms = cur_candle.close_time
            atr_val = cur_snapshot.atr or (cur_candle.high_price - cur_candle.low_price)
            if atr_val <= 0.0 or not math.isfinite(atr_val):
                atr_val = max(1e-6, cur_candle.close_price * 0.01)

            # Trade plan calculation
            trade_plan = self._trade_plan_calc.calculate_trade_plan(
                signal=base_sig.signal,
                entry_reference=cur_candle.close_price,
                atr=atr_val,
                symbol=symbol,
                timeframe=timeframe,
                candle_close_time=signal_time_ms,
            )

            # Fast, lookahead-free candle slicing (guaranteed close_time <= signal_time_ms)
            prefix_candles = candles[max(0, idx - 150) : idx + 1]

            sliced_mtf: dict[str, Sequence[Candle]] = {timeframe: prefix_candles}
            if multi_timeframe_candles:
                for tf_k, tf_c_list in multi_timeframe_candles.items():
                    c_times = mtf_close_times[tf_k]
                    hit = bisect.bisect_right(c_times, signal_time_ms)
                    if hit > 0:
                        sliced_mtf[tf_k] = tf_c_list[max(0, hit - 150) : hit]

            sliced_btc: Sequence[Candle] | None = None
            if btc_candles:
                hit = bisect.bisect_right(btc_close_times, signal_time_ms)
                if hit > 0:
                    sliced_btc = btc_candles[max(0, hit - 150) : hit]

            # Evaluate Milestone 22D Multi-Factor Intelligence Engine
            # Strictly bounded to cur_candle.close_time (ZERO lookahead)
            mf_res = self._multi_factor_engine.evaluate(
                symbol=symbol,
                baseline_signal=base_sig,
                timeframe=timeframe,
                closed_candles=prefix_candles,
                multi_timeframe_candles=sliced_mtf,
                btc_candles=sliced_btc,
                reference_time_ms=signal_time_ms,
            )

            # Record rejection reasons
            if not mf_res.is_approved:
                for conflict in mf_res.conflicting_factors:
                    if conflict in rejection_reason_counts:
                        rejection_reason_counts[conflict] += 1
                if any("below required policy threshold" in r for r in mf_res.rejection_reasons):
                    rejection_reason_counts["score_threshold"] += 1

            # Simulate outcome across subsequent candles
            # Candidate fill bar is idx + 1
            outcome = self._simulate_outcome(
                signal_idx=idx,
                signal=base_sig.signal,
                trade_plan=trade_plan,
                candles=candles,
                mf_result=mf_res,
            )

            # Record outcome for baseline
            # Single-position discipline: skip if an existing trade was still active
            if idx >= active_baseline_until_idx:
                baseline_outcomes.append(outcome)
                active_baseline_until_idx = idx + outcome.bars_held

            # Record outcome for filtered (only if approved)
            if mf_res.is_approved:
                if idx >= active_filtered_until_idx:
                    filtered_outcomes.append(outcome)
                    active_filtered_until_idx = idx + outcome.bars_held

        # 2. Compute aggregate metrics for Baseline and Filtered
        base_metrics = calculate_metrics_from_outcomes(
            baseline_outcomes,
            strategy_name="BASELINE",
            total_opportunities=evaluated_bars,
            initial_capital=self._config.initial_capital,
            total_evaluated_bars=evaluated_bars,
            rejection_counts=rejection_reason_counts,
        )

        filt_metrics = calculate_metrics_from_outcomes(
            filtered_outcomes,
            strategy_name="FILTERED_MULTI_FACTOR",
            total_opportunities=evaluated_bars,
            initial_capital=self._config.initial_capital,
            total_evaluated_bars=evaluated_bars,
            rejection_counts=rejection_reason_counts,
        )

        # Delta metrics (Filtered vs Baseline)
        delta_win_rate = (filt_metrics.win_rate_pct - base_metrics.win_rate_pct) if (filt_metrics.win_rate_pct is not None and base_metrics.win_rate_pct is not None) else None
        delta_pnl = filt_metrics.net_total_pnl - base_metrics.net_total_pnl
        delta_drawdown = filt_metrics.max_drawdown_pct - base_metrics.max_drawdown_pct
        delta_expectancy = (filt_metrics.expectancy_per_trade - base_metrics.expectancy_per_trade) if (filt_metrics.expectancy_per_trade is not None and base_metrics.expectancy_per_trade is not None) else None

        delta_metrics = {
            "delta_win_rate_pct": round(delta_win_rate, 2) if delta_win_rate is not None else None,
            "delta_net_pnl": round(delta_pnl, 2),
            "delta_max_drawdown_pct": round(delta_drawdown, 2),
            "delta_expectancy_per_trade": round(delta_expectancy, 2) if delta_expectancy is not None else None,
            "trade_reduction_count": base_metrics.completed_trades - filt_metrics.completed_trades,
            "trade_reduction_pct": round((1.0 - (filt_metrics.completed_trades / base_metrics.completed_trades)) * 100.0, 1) if base_metrics.completed_trades > 0 else 0.0,
        }

        # 3. Evidence Score Calibration Analysis
        score_band_summaries = self._evaluate_score_calibration(baseline_outcomes)
        calibration_conclusion = self._derive_calibration_conclusion(score_band_summaries)

        # 4. Chronological Splits (In-Sample, Validation, Out-of-Sample)
        in_sample_res, val_res, oos_res = self._evaluate_chronological_splits(
            baseline_outcomes,
            filtered_outcomes,
            candles=candles,
            warmup_bars=warmup_bars,
        )

        news_limitation_statement = (
            "Historical backtests use strictly contemporaneous technical and volume indicators. "
            "Public RSS/news feeds do not maintain point-in-time archives for arbitrary historical "
            "candle timestamps; therefore, news sentiment is honestly recorded as UNAVAILABLE (neutral "
            "policy contribution) in past backtests to prevent future news leakage or survivorship bias."
        )

        return ValidationComparisonReport(
            symbol=symbol,
            timeframe=timeframe,
            start_time_ms=start_time_ms,
            end_time_ms=end_time_ms,
            total_bars=total_bars,
            evaluated_bars=evaluated_bars,
            baseline_metrics=base_metrics,
            filtered_metrics=filt_metrics,
            delta_metrics=delta_metrics,
            score_calibration=score_band_summaries,
            calibration_conclusion=calibration_conclusion,
            in_sample_comparison=in_sample_res,
            validation_comparison=val_res,
            out_of_sample_comparison=oos_res,
            historical_news_note=news_limitation_statement,
            all_outcomes=tuple(baseline_outcomes),
        )

    def _simulate_outcome(
        self,
        signal_idx: int,
        signal: str,
        trade_plan: TradePlan,
        candles: Sequence[Candle],
        mf_result: MultiFactorAnalysisResult,
    ) -> SignalOutcome:
        """Simulate execution fill and forward outcome strictly on subsequent candles."""
        signal_candle = candles[signal_idx]
        total_bars = len(candles)
        signal_id = f"{signal_candle.symbol}_{signal_candle.timeframe}_{signal_candle.close_time}_{signal}"

        warnings: list[str] = []

        # Signal evaluated on closed bar signal_idx.
        # Next eligible bar for execution is signal_idx + 1.
        if signal_idx + 1 >= total_bars:
            # Signal generated at the very edge of series; cannot fill
            return SignalOutcome(
                signal_id=signal_id,
                symbol=signal_candle.symbol,
                timeframe=signal_candle.timeframe,
                side=signal,
                signal_time_ms=signal_candle.close_time,
                is_approved_by_multi_factor=mf_result.is_approved,
                evidence_score=mf_result.evidence_score,
                rejection_reasons=mf_result.rejection_reasons,
                conflicting_factors=mf_result.conflicting_factors,
                entry_reference_price=trade_plan.entry_reference,
                entry_fill_price=None,
                entry_time_ms=None,
                stop_loss=trade_plan.stop_loss,
                take_profit_1=trade_plan.take_profit_1,
                take_profit_2=trade_plan.take_profit_2,
                take_profit_3=trade_plan.take_profit_3,
                risk_distance=trade_plan.risk_distance,
                outcome_status=OUTCOME_NO_FILL,
                first_level_hit=LEVEL_NEITHER,
                exit_price=None,
                exit_time_ms=None,
                exit_reason="END_OF_DATA_SERIES_BEFORE_FILL",
                gross_pnl=0.0,
                fees_paid=0.0,
                slippage_cost=0.0,
                net_pnl=0.0,
                return_pct=0.0,
                r_multiple=None,
                mfe_pct=None,
                mae_pct=None,
                bars_held=0,
                data_quality_warnings=("Candle series terminated before next-bar open fill could execute.",),
                subsequent_candle_times=(),
            )

        fill_bar = candles[signal_idx + 1]
        entry_open = fill_bar.open_price

        # Realistic fill modeling: Next bar open + slippage
        if signal == SIGNAL_BUY:
            entry_fill = entry_open * (1.0 + self._config.slippage_rate)
        else:  # SIGNAL_SELL
            entry_fill = entry_open * (1.0 - self._config.slippage_rate)

        entry_time_ms = fill_bar.open_time

        # Position sizing: 1 trade unit or capital allocation
        trade_capital = self._config.initial_capital * self._config.trade_allocation
        quantity = trade_capital / entry_fill
        entry_fee = trade_capital * self._config.fee_rate
        entry_slip = quantity * entry_open * self._config.slippage_rate

        # Evaluate outcome across bars starting from fill_bar (index signal_idx + 1)
        subsequent_times: list[int] = []
        max_bars = min(total_bars, signal_idx + 1 + self._config.max_holding_bars)

        resolved = False
        outcome_status = OUTCOME_UNRESOLVED
        first_level = LEVEL_NEITHER
        exit_price = None
        exit_time_ms = None
        exit_reason = ""
        bars_held = 0

        max_favorable = 0.0
        max_adverse = 0.0

        for k in range(signal_idx + 1, max_bars):
            sub_candle = candles[k]
            subsequent_times.append(sub_candle.close_time)
            bars_held += 1

            # Excursion tracking
            if signal == SIGNAL_BUY:
                fav = (sub_candle.high_price - entry_fill) / entry_fill * 100.0
                adv = (entry_fill - sub_candle.low_price) / entry_fill * 100.0
            else:
                fav = (entry_fill - sub_candle.low_price) / entry_fill * 100.0
                adv = (sub_candle.high_price - entry_fill) / entry_fill * 100.0

            max_favorable = max(max_favorable, fav)
            max_adverse = max(max_adverse, adv)

            # Check levels
            if signal == SIGNAL_BUY:
                sl_hit = sub_candle.low_price <= trade_plan.stop_loss
                tp1_hit = sub_candle.high_price >= trade_plan.take_profit_1
                tp2_hit = sub_candle.high_price >= trade_plan.take_profit_2
                tp3_hit = sub_candle.high_price >= trade_plan.take_profit_3
            else:  # SIGNAL_SELL
                sl_hit = sub_candle.high_price >= trade_plan.stop_loss
                tp1_hit = sub_candle.low_price <= trade_plan.take_profit_1
                tp2_hit = sub_candle.low_price <= trade_plan.take_profit_2
                tp3_hit = sub_candle.low_price <= trade_plan.take_profit_3

            # Conservative Same-Candle Resolution Rule:
            # If both SL and any TP level are touched on the same candle, order cannot be determined from OHLC.
            # Conservative assumption: assume SL was hit first! Never assume favorable level was hit first.
            if sl_hit and (tp1_hit or tp2_hit or tp3_hit):
                warnings.append(
                    f"Bar {k} touched both SL and TP in the same candle; conservatively resolved to SL."
                )
                if self._config.conservative_same_candle:
                    outcome_status = OUTCOME_AMBIGUOUS_SAME_CANDLE
                    first_level = LEVEL_SL
                    raw_exit = trade_plan.stop_loss
                    exit_price = raw_exit * (1.0 - self._config.slippage_rate if signal == SIGNAL_BUY else 1.0 + self._config.slippage_rate)
                    exit_time_ms = sub_candle.close_time
                    exit_reason = "SAME_CANDLE_SL_TP_TOUCH_CONSERVATIVE_SL"
                    resolved = True
                    break

            if sl_hit:
                outcome_status = OUTCOME_RESOLVED_SL
                first_level = LEVEL_SL
                raw_exit = trade_plan.stop_loss
                exit_price = raw_exit * (1.0 - self._config.slippage_rate if signal == SIGNAL_BUY else 1.0 + self._config.slippage_rate)
                exit_time_ms = sub_candle.close_time
                exit_reason = "STOP_LOSS_HIT"
                resolved = True
                break

            if tp1_hit:
                # Target 1 achieved! Check if higher targets reached in same candle
                if tp3_hit:
                    outcome_status = OUTCOME_RESOLVED_TP3
                    first_level = LEVEL_TP3
                    raw_exit = trade_plan.take_profit_3
                elif tp2_hit:
                    outcome_status = OUTCOME_RESOLVED_TP2
                    first_level = LEVEL_TP2
                    raw_exit = trade_plan.take_profit_2
                else:
                    outcome_status = OUTCOME_RESOLVED_TP1
                    first_level = LEVEL_TP1
                    raw_exit = trade_plan.take_profit_1

                exit_price = raw_exit * (1.0 - self._config.slippage_rate if signal == SIGNAL_BUY else 1.0 + self._config.slippage_rate)
                exit_time_ms = sub_candle.close_time
                exit_reason = f"TAKE_PROFIT_{first_level}_HIT"
                resolved = True
                break

        # Max holding period expired without resolution
        if not resolved and bars_held >= self._config.max_holding_bars:
            last_sub = candles[min(total_bars - 1, signal_idx + 1 + bars_held - 1)]
            outcome_status = OUTCOME_EXPIRED
            first_level = LEVEL_NEITHER
            raw_exit = last_sub.close_price
            exit_price = raw_exit * (1.0 - self._config.slippage_rate if signal == SIGNAL_BUY else 1.0 + self._config.slippage_rate)
            exit_time_ms = last_sub.close_time
            exit_reason = f"EXPIRED_MAX_BARS_HOLDING ({self._config.max_holding_bars})"
            resolved = True

        # Unresolved at the very end of available history
        if not resolved:
            outcome_status = OUTCOME_UNRESOLVED
            first_level = LEVEL_NEITHER
            last_sub = candles[-1]
            raw_exit = last_sub.close_price
            exit_price = raw_exit
            exit_time_ms = last_sub.close_time
            exit_reason = "POSITION_UNRESOLVED_AT_SERIES_END"

        # Calculate PnL and R-multiple
        if exit_price is not None:
            if signal == SIGNAL_BUY:
                gross_pnl = quantity * (exit_price - entry_fill)
            else:  # SIGNAL_SELL
                gross_pnl = quantity * (entry_fill - exit_price)

            exit_notional = quantity * exit_price
            exit_fee = exit_notional * self._config.fee_rate
            exit_slip = exit_notional * self._config.slippage_rate

            fees_paid = entry_fee + exit_fee
            slippage_cost = entry_slip + exit_slip
            net_pnl = gross_pnl - fees_paid
            return_pct = (net_pnl / trade_capital) * 100.0 if trade_capital > 0.0 else 0.0

            # Initial risk: quantity * risk_distance
            initial_risk_dollars = quantity * trade_plan.risk_distance
            r_multiple = (net_pnl / initial_risk_dollars) if initial_risk_dollars > 0.0 else None
        else:
            gross_pnl = 0.0
            fees_paid = entry_fee
            slippage_cost = entry_slip
            net_pnl = -entry_fee
            return_pct = 0.0
            r_multiple = None

        return SignalOutcome(
            signal_id=signal_id,
            symbol=signal_candle.symbol,
            timeframe=signal_candle.timeframe,
            side=signal,
            signal_time_ms=signal_candle.close_time,
            is_approved_by_multi_factor=mf_result.is_approved,
            evidence_score=mf_result.evidence_score,
            rejection_reasons=mf_result.rejection_reasons,
            conflicting_factors=mf_result.conflicting_factors,
            entry_reference_price=trade_plan.entry_reference,
            entry_fill_price=round(entry_fill, 8),
            entry_time_ms=entry_time_ms,
            stop_loss=trade_plan.stop_loss,
            take_profit_1=trade_plan.take_profit_1,
            take_profit_2=trade_plan.take_profit_2,
            take_profit_3=trade_plan.take_profit_3,
            risk_distance=trade_plan.risk_distance,
            outcome_status=outcome_status,
            first_level_hit=first_level,
            exit_price=round(exit_price, 8) if exit_price is not None else None,
            exit_time_ms=exit_time_ms,
            exit_reason=exit_reason,
            gross_pnl=round(gross_pnl, 2),
            fees_paid=round(fees_paid, 2),
            slippage_cost=round(slippage_cost, 2),
            net_pnl=round(net_pnl, 2),
            return_pct=round(return_pct, 2),
            r_multiple=round(r_multiple, 2) if r_multiple is not None else None,
            mfe_pct=round(max_favorable, 2),
            mae_pct=round(max_adverse, 2),
            bars_held=bars_held,
            data_quality_warnings=tuple(warnings),
            subsequent_candle_times=tuple(subsequent_times),
        )

    def _evaluate_score_calibration(
        self,
        outcomes: Sequence[SignalOutcome],
    ) -> tuple[ScoreBandCalibrationSummary, ...]:
        """Group historical signals into score bands and compare empirical outcomes."""
        summaries: list[ScoreBandCalibrationSummary] = []

        for min_sc, max_sc, band_lbl in DEFAULT_SCORE_BANDS:
            band_outcomes = [
                o for o in outcomes
                if min_sc <= o.evidence_score <= max_sc
            ]
            completed = [
                o for o in band_outcomes
                if o.outcome_status in (
                    OUTCOME_RESOLVED_SL,
                    OUTCOME_RESOLVED_TP1,
                    OUTCOME_RESOLVED_TP2,
                    OUTCOME_RESOLVED_TP3,
                    OUTCOME_AMBIGUOUS_SAME_CANDLE,
                    OUTCOME_EXPIRED,
                )
            ]
            sample_count = len(band_outcomes)
            comp_count = len(completed)

            winning = sum(1 for o in completed if o.net_pnl > 0.0)
            win_rate = (winning / comp_count * 100.0) if comp_count > 0 else None
            net_pnl = sum(o.net_pnl for o in completed)

            r_mults = [o.r_multiple for o in completed if o.r_multiple is not None]
            avg_r = (sum(r_mults) / len(r_mults)) if r_mults else None

            # Expectancy
            if comp_count > 0:
                wins = [o.net_pnl for o in completed if o.net_pnl > 0.0]
                losses = [o.net_pnl for o in completed if o.net_pnl < 0.0]
                avg_w = (sum(wins) / len(wins)) if wins else 0.0
                avg_l = (sum(losses) / len(losses)) if losses else 0.0
                p_w = len(wins) / comp_count
                p_l = len(losses) / comp_count
                exp = (p_w * avg_w) + (p_l * avg_l)
            else:
                exp = None

            is_sufficient = comp_count >= 10

            summaries.append(
                ScoreBandCalibrationSummary(
                    band_name=band_lbl,
                    min_score=min_sc,
                    max_score=max_sc,
                    sample_count=sample_count,
                    completed_trades=comp_count,
                    win_rate_pct=round(win_rate, 2) if win_rate is not None else None,
                    net_pnl=round(net_pnl, 2),
                    avg_r_multiple=round(avg_r, 2) if avg_r is not None else None,
                    expectancy_per_trade=round(exp, 2) if exp is not None else None,
                    is_sufficient_sample=is_sufficient,
                )
            )

        return tuple(summaries)

    def _derive_calibration_conclusion(
        self,
        summaries: Sequence[ScoreBandCalibrationSummary],
    ) -> str:
        """Derive objective calibration conclusion without inventing probabilities."""
        approved_bands = [s for s in summaries if s.min_score >= 60.0 and s.completed_trades > 0]

        if not approved_bands or any(not s.is_sufficient_sample for s in approved_bands):
            insufficient_names = [s.band_name for s in approved_bands if not s.is_sufficient_sample]
            return (
                f"Calibration is INCONCLUSIVE: Sample size is insufficient in approved score bands "
                f"({', '.join(insufficient_names) if insufficient_names else 'zero approved trades'}). "
                "The evidence score cannot be mapped to a win probability without larger empirical samples."
            )

        # Check monotonicity across bands with trades
        valid_bands = [s for s in approved_bands if s.win_rate_pct is not None]
        if len(valid_bands) < 2:
            return (
                "Calibration is INCONCLUSIVE: Only 1 score band has sufficient sample data; "
                "monotonicity across multiple score levels cannot be verified."
            )

        win_rates = [s.win_rate_pct for s in valid_bands if s.win_rate_pct is not None]
        is_monotonic = all(win_rates[i] <= win_rates[i + 1] for i in range(len(win_rates) - 1))

        if is_monotonic:
            return (
                "Calibration indicates POSITIVE MONOTONICITY: Observed win rates consistently increase "
                "with higher evidence score bands across available sample cohorts. However, scores remain "
                "an evidence confluence metric and do not represent guaranteed probabilities."
            )
        else:
            return (
                "Calibration is MIXED / NON-MONOTONIC: Higher evidence score bands did not consistently yield "
                "higher empirical win rates or expectancy. Evidence scores reflect multi-factor confluence, "
                "not calibrated win probability."
            )

    def _evaluate_chronological_splits(
        self,
        baseline_outcomes: Sequence[SignalOutcome],
        filtered_outcomes: Sequence[SignalOutcome],
        candles: Sequence[Candle],
        warmup_bars: int,
    ) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]]:
        """Evaluate baseline versus filtered across strictly chronological splits."""
        total_bars = len(candles)
        eval_bars = total_bars - warmup_bars + 1

        train_end_idx = warmup_bars - 1 + int(eval_bars * self._config.train_ratio)
        val_end_idx = train_end_idx + int(eval_bars * self._config.val_ratio)

        train_end_time = candles[train_end_idx].close_time if train_end_idx < total_bars else candles[-1].close_time
        val_end_time = candles[val_end_idx].close_time if val_end_idx < total_bars else candles[-1].close_time

        def _split_comparison(
            split_name: str,
            base_split: list[SignalOutcome],
            filt_split: list[SignalOutcome],
            bar_count: int,
        ) -> dict[str, Any]:
            base_m = calculate_metrics_from_outcomes(
                base_split,
                strategy_name="BASELINE",
                total_opportunities=bar_count,
                initial_capital=self._config.initial_capital,
                total_evaluated_bars=bar_count,
            )
            filt_m = calculate_metrics_from_outcomes(
                filt_split,
                strategy_name="FILTERED_MULTI_FACTOR",
                total_opportunities=bar_count,
                initial_capital=self._config.initial_capital,
                total_evaluated_bars=bar_count,
            )
            return {
                "split_name": split_name,
                "bar_count": bar_count,
                "baseline": base_m.to_dict(),
                "filtered": filt_m.to_dict(),
            }

        is_base = [o for o in baseline_outcomes if o.signal_time_ms <= train_end_time]
        val_base = [o for o in baseline_outcomes if train_end_time < o.signal_time_ms <= val_end_time]
        oos_base = [o for o in baseline_outcomes if o.signal_time_ms > val_end_time]

        is_filt = [o for o in filtered_outcomes if o.signal_time_ms <= train_end_time]
        val_filt = [o for o in filtered_outcomes if train_end_time < o.signal_time_ms <= val_end_time]
        oos_filt = [o for o in filtered_outcomes if o.signal_time_ms > val_end_time]

        is_bars = int(eval_bars * self._config.train_ratio)
        val_bars = int(eval_bars * self._config.val_ratio)
        oos_bars = eval_bars - is_bars - val_bars

        is_res = _split_comparison("IN_SAMPLE (Train)", is_base, is_filt, is_bars)
        val_res = _split_comparison("VALIDATION", val_base, val_filt, val_bars)
        oos_res = _split_comparison("OUT_OF_SAMPLE (Holdout)", oos_base, oos_filt, oos_bars)

        return is_res, val_res, oos_res
