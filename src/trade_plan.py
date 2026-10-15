"""Shared Trade-Plan Calculation and Validation Module.

Defines the core mathematical trade-plan calculator and domain models that derive
protective stop-loss, multi-target take-profit levels, risk distance, and reward-to-risk
ratios from valid closed candlestick data and Average True Range (ATR).

Mathematical Risk Model Baseline:
- entry_reference: close price of the latest fully closed signal candle.
- risk_distance: ATR multiplied by a configurable stop-loss multiplier (default: 1.5).
- reward-to-risk targets: 1R (1.0x risk), 2R (2.0x risk), and 3R (3.0x risk).

For BUY:
- Entry = closed-candle close
- Stop Loss (SL) = Entry - risk_distance
- Take Profit 1 (TP1) = Entry + 1R
- Take Profit 2 (TP2) = Entry + 2R
- Take Profit 3 (TP3) = Entry + 3R

For SELL:
- Entry = closed-candle close
- Stop Loss (SL) = Entry + risk_distance
- Take Profit 1 (TP1) = Entry - 1R
- Take Profit 2 (TP2) = Entry - 2R
- Take Profit 3 (TP3) = Entry - 3R

Strict Validation Constraints:
- Signals must be strictly BUY or SELL. HOLD signals never receive trade plans.
- Entry and ATR must be strictly positive, finite numbers.
- Calculated prices must be strictly positive and finite.
- Required price ordering:
    BUY:  0 < SL < Entry < TP1 < TP2 < TP3
    SELL: 0 < TP3 < TP2 < TP1 < Entry < SL
- Precision and tick-size rounding are applied with post-rounding ordering revalidation.
  If rounding collapses price levels or violates ordering, the plan is rejected.
- Prices are labeled reference estimates; no execution or return guarantees are made.
"""

from __future__ import annotations

import logging
import math
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Any, Mapping

from src.candlestick import validate_timeframe
from src.market_data import ValidationError, validate_symbol
from src.signals import SIGNAL_BUY, SIGNAL_HOLD, SIGNAL_SELL, SUPPORTED_SIGNALS

logger = logging.getLogger(__name__)


# ==============================================================================
# Precision & Tick-Size Rounding Utilities
# ==============================================================================

def round_price(
    price: float,
    tick_size: float | None = None,
    precision: int | None = None,
) -> float:
    """Round a price according to exchange tick-size or precision constraints.

    Args:
        price: Raw positive finite price.
        tick_size: Optional minimum price increment (e.g. 0.01, 0.0001).
        precision: Optional decimal places count.

    Returns:
        Rounded price as float.
    """
    if (
        isinstance(price, bool)
        or not isinstance(price, (int, float))
        or not math.isfinite(price)
    ):
        raise ValidationError(f"Price must be a finite float, got {price!r}.")

    if tick_size is not None:
        if (
            isinstance(tick_size, bool)
            or not isinstance(tick_size, (int, float))
            or not math.isfinite(tick_size)
            or tick_size <= 0.0
        ):
            raise ValidationError(
                f"tick_size must be a strictly positive finite float, got {tick_size!r}."
            )
        f_tick = float(tick_size)
        steps = round(price / f_tick)
        rounded = steps * f_tick
        import decimal
        try:
            d = decimal.Decimal(str(tick_size))
            decimals = min(8, max(0, -d.as_tuple().exponent))
        except Exception:
            decimals = min(8, max(0, int(math.ceil(-math.log10(f_tick)))))
        return round(rounded, decimals)

    if precision is not None:
        if (
            isinstance(precision, bool)
            or not isinstance(precision, int)
            or precision < 0
        ):
            raise ValidationError(
                f"precision must be a non-negative integer, got {precision!r}."
            )
        return round(price, min(8, precision))

    # Adaptive standard precision based on price magnitude
    if price >= 10.0:
        return round(price, 2)
    elif price >= 1.0:
        return round(price, 4)
    elif price > 0.0:
        dec = min(8, max(4, int(math.ceil(-math.log10(price))) + 3))
        return round(price, dec)
    return round(price, 8)


# ==============================================================================
# Configuration Data Structures
# ==============================================================================

@dataclass(frozen=True)
class TradePlanConfig:
    """Immutable configuration container for trade-plan calculation.

    Starting Risk Model Multipliers:
    - stop_loss_multiplier: Multiplier applied to ATR to determine risk distance (default: 1.5).
    - tp1_multiplier: Multiplier of risk distance for Take Profit 1 (default: 1.0 = 1R).
    - tp2_multiplier: Multiplier of risk distance for Take Profit 2 (default: 2.0 = 2R).
    - tp3_multiplier: Multiplier of risk distance for Take Profit 3 (default: 3.0 = 3R).

    Note: These baseline values serve as a structured starting risk-model configuration,
    not a proven profitable trading strategy.
    """

    stop_loss_multiplier: float = 1.5
    tp1_multiplier: float = 1.0
    tp2_multiplier: float = 2.0
    tp3_multiplier: float = 3.0

    def __post_init__(self) -> None:
        """Validate multiplier bounds strictly."""
        for name, val in (
            ("stop_loss_multiplier", self.stop_loss_multiplier),
            ("tp1_multiplier", self.tp1_multiplier),
            ("tp2_multiplier", self.tp2_multiplier),
            ("tp3_multiplier", self.tp3_multiplier),
        ):
            if (
                isinstance(val, bool)
                or not isinstance(val, (int, float))
                or not math.isfinite(val)
                or val <= 0.0
            ):
                raise ValidationError(
                    f"{name} must be a strictly positive finite float, got {val!r}."
                )

        if not (self.tp1_multiplier < self.tp2_multiplier < self.tp3_multiplier):
            raise ValidationError(
                f"Target multipliers must be strictly increasing: "
                f"tp1 ({self.tp1_multiplier}) < tp2 ({self.tp2_multiplier}) < tp3 ({self.tp3_multiplier})."
            )


# ==============================================================================
# Trade Plan Domain Model
# ==============================================================================

@dataclass(frozen=True)
class TradePlan:
    """Immutable calculated trade plan container."""

    symbol: str
    timeframe: str
    direction: str                              # SIGNAL_BUY or SIGNAL_SELL
    entry_reference: float                      # Latest fully closed candle close price
    stop_loss: float                            # Protective stop loss price
    take_profit_1: float                        # 1R target
    take_profit_2: float                        # 2R target
    take_profit_3: float                        # 3R target
    risk_distance: float                        # ATR * stop_loss_multiplier
    reward_risk_ratio_1: float                  # abs(TP1 - Entry) / abs(Entry - SL)
    reward_risk_ratio_2: float                  # abs(TP2 - Entry) / abs(Entry - SL)
    reward_risk_ratio_3: float                  # abs(TP3 - Entry) / abs(Entry - SL)
    candle_close_time: int                      # Epoch ms of closed signal candle
    atr: float                                  # ATR value used for calculation
    stop_loss_multiplier: float                 # Configured SL multiplier
    tp1_multiplier: float                       # Configured TP1 multiplier
    tp2_multiplier: float                       # Configured TP2 multiplier
    tp3_multiplier: float                       # Configured TP3 multiplier
    tick_size: float | None = None
    precision: int | None = None

    def __post_init__(self) -> None:
        """Validate trade plan invariants."""
        norm_sym = validate_symbol(self.symbol)
        norm_tf = validate_timeframe(self.timeframe)
        object.__setattr__(self, "symbol", norm_sym)
        object.__setattr__(self, "timeframe", norm_tf)

        if self.direction not in (SIGNAL_BUY, SIGNAL_SELL):
            raise ValidationError(
                f"Trade plan direction must be BUY or SELL, got {self.direction!r}."
            )

        # Validate positive timestamps
        if (
            isinstance(self.candle_close_time, bool)
            or not isinstance(self.candle_close_time, int)
            or self.candle_close_time <= 0
        ):
            raise ValidationError(
                f"candle_close_time must be a positive integer, got {self.candle_close_time!r}."
            )

        # Validate positive finite prices
        for name, p in (
            ("entry_reference", self.entry_reference),
            ("stop_loss", self.stop_loss),
            ("take_profit_1", self.take_profit_1),
            ("take_profit_2", self.take_profit_2),
            ("take_profit_3", self.take_profit_3),
            ("risk_distance", self.risk_distance),
            ("atr", self.atr),
        ):
            if (
                isinstance(p, bool)
                or not isinstance(p, (int, float))
                or not math.isfinite(p)
                or p <= 0.0
            ):
                raise ValidationError(
                    f"{name} must be a strictly positive finite float, got {p!r}."
                )

        # Validate price ordering
        if self.direction == SIGNAL_BUY:
            if not (
                self.stop_loss
                < self.entry_reference
                < self.take_profit_1
                < self.take_profit_2
                < self.take_profit_3
            ):
                raise ValidationError(
                    f"BUY trade plan ordering violated: "
                    f"SL ({self.stop_loss}) < Entry ({self.entry_reference}) < "
                    f"TP1 ({self.take_profit_1}) < TP2 ({self.take_profit_2}) < "
                    f"TP3 ({self.take_profit_3}) must hold strictly."
                )
        elif self.direction == SIGNAL_SELL:
            if not (
                self.take_profit_3
                < self.take_profit_2
                < self.take_profit_1
                < self.entry_reference
                < self.stop_loss
            ):
                raise ValidationError(
                    f"SELL trade plan ordering violated: "
                    f"TP3 ({self.take_profit_3}) < TP2 ({self.take_profit_2}) < "
                    f"TP1 ({self.take_profit_1}) < Entry ({self.entry_reference}) < "
                    f"SL ({self.stop_loss}) must hold strictly."
                )

    def to_trade_setup(
        self,
        *,
        rationale: str = "",
        confidence: float | None = None,
        invalidation_condition: str | None = None,
        indicators: Mapping[str, Any] | None = None,
        setup_id: str = "",
    ) -> Any:
        """Convert this TradePlan into a canonical TradeSetup instance."""
        from src.trade_setup import TradeSetup

        ind_dict = dict(indicators) if indicators is not None else {}
        ind_dict["atr"] = self.atr
        ind_dict["risk_distance"] = self.risk_distance
        ind_dict["rr_tp1"] = self.reward_risk_ratio_1
        ind_dict["rr_tp2"] = self.reward_risk_ratio_2
        ind_dict["rr_tp3"] = self.reward_risk_ratio_3

        if invalidation_condition is None:
            if self.direction == SIGNAL_BUY:
                invalidation_condition = (
                    f"Candle close below protective stop loss ({self.stop_loss:,.2f}) "
                    "or reversal to BEARISH"
                )
            else:
                invalidation_condition = (
                    f"Candle close above protective stop loss ({self.stop_loss:,.2f}) "
                    "or reversal to BULLISH"
                )

        return TradeSetup(
            symbol=self.symbol,
            timeframe=self.timeframe,
            direction=self.direction,
            timestamp_ms=self.candle_close_time,
            entry_price=self.entry_reference,
            stop_loss=self.stop_loss,
            take_profit_1=self.take_profit_1,
            take_profit_2=self.take_profit_2,
            take_profit_3=self.take_profit_3,
            risk_reward_ratio=self.reward_risk_ratio_1,
            risk_distance=self.risk_distance,
            rationale=rationale,
            confidence=confidence,
            invalidation_condition=invalidation_condition,
            indicators=MappingProxyType(ind_dict),
            setup_id=setup_id,
        )

    def to_dict(self) -> dict[str, Any]:
        """Serialize TradePlan to dictionary representation."""
        return {
            "symbol": self.symbol,
            "timeframe": self.timeframe,
            "direction": self.direction,
            "entry_reference": self.entry_reference,
            "stop_loss": self.stop_loss,
            "take_profit_1": self.take_profit_1,
            "take_profit_2": self.take_profit_2,
            "take_profit_3": self.take_profit_3,
            "risk_distance": self.risk_distance,
            "reward_risk_ratio_1": self.reward_risk_ratio_1,
            "reward_risk_ratio_2": self.reward_risk_ratio_2,
            "reward_risk_ratio_3": self.reward_risk_ratio_3,
            "candle_close_time": self.candle_close_time,
            "atr": self.atr,
            "stop_loss_multiplier": self.stop_loss_multiplier,
            "tp1_multiplier": self.tp1_multiplier,
            "tp2_multiplier": self.tp2_multiplier,
            "tp3_multiplier": self.tp3_multiplier,
            "tick_size": self.tick_size,
            "precision": self.precision,
        }


# ==============================================================================
# Shared Trade-Plan Calculator
# ==============================================================================

class TradePlanCalculator:
    """Reusable, validated mathematical trade-plan calculator.

    Derives exact protective stop-loss, 1R/2R/3R take-profit targets, and risk/reward
    metrics from genuine closed candles and ATR market data.
    """

    def __init__(self, config: TradePlanConfig | None = None) -> None:
        """Initialize calculator with validated configuration settings."""
        if config is not None:
            if not isinstance(config, TradePlanConfig):
                raise ValidationError(
                    f"Expected TradePlanConfig instance, got {type(config).__name__}."
                )
            self._config = config
        else:
            self._config = TradePlanConfig()

    @property
    def config(self) -> TradePlanConfig:
        """Active configuration container."""
        return self._config

    def calculate_trade_plan(
        self,
        signal: str,
        entry_reference: float,
        atr: float,
        symbol: str,
        timeframe: str,
        candle_close_time: int,
        *,
        tick_size: float | None = None,
        precision: int | None = None,
    ) -> TradePlan:
        """Calculate and validate a complete trade plan for a BUY or SELL signal.

        Args:
            signal: Direction identifier (must be 'BUY' or 'SELL').
            entry_reference: Close price of the latest fully closed candle.
            atr: Validated Average True Range (ATR) value from closed candle history.
            symbol: Normalized ticker symbol (e.g. 'BTCUSDT').
            timeframe: Candle interval (e.g. '5m', '15m', '1h', '4h').
            candle_close_time: Close epoch millisecond timestamp of the evaluated candle.
            tick_size: Optional exchange minimum price increment.
            precision: Optional exchange price precision decimals.

        Returns:
            Validated immutable TradePlan instance.

        Raises:
            ValidationError: If input is invalid, signal is HOLD, ATR is missing/non-positive,
                or post-rounding price ordering fails.
        """
        # 1. Signal Direction Guardrail
        if not isinstance(signal, str) or signal not in (SIGNAL_BUY, SIGNAL_SELL):
            raise ValidationError(
                f"Trade plan can only be calculated for BUY or SELL signals, got {signal!r}. "
                "HOLD signals do not produce trade levels."
            )

        # 2. Input Price & ATR Validation
        if (
            isinstance(entry_reference, bool)
            or not isinstance(entry_reference, (int, float))
            or not math.isfinite(entry_reference)
            or entry_reference <= 0.0
        ):
            raise ValidationError(
                f"entry_reference must be a strictly positive finite float, got {entry_reference!r}."
            )

        if (
            isinstance(atr, bool)
            or not isinstance(atr, (int, float))
            or not math.isfinite(atr)
            or atr <= 0.0
        ):
            raise ValidationError(
                f"ATR must be a strictly positive finite float, got {atr!r}."
            )

        f_entry = float(entry_reference)
        f_atr = float(atr)

        # 3. Calculate Raw Risk Distance & Targets
        risk_dist_raw = f_atr * self._config.stop_loss_multiplier
        if not math.isfinite(risk_dist_raw) or risk_dist_raw <= 0.0:
            raise ValidationError(
                f"Calculated risk distance must be strictly positive and finite, got {risk_dist_raw!r}."
            )

        if signal == SIGNAL_BUY:
            sl_raw = f_entry - risk_dist_raw
            tp1_raw = f_entry + (risk_dist_raw * self._config.tp1_multiplier)
            tp2_raw = f_entry + (risk_dist_raw * self._config.tp2_multiplier)
            tp3_raw = f_entry + (risk_dist_raw * self._config.tp3_multiplier)
        else:  # SIGNAL_SELL
            sl_raw = f_entry + risk_dist_raw
            tp1_raw = f_entry - (risk_dist_raw * self._config.tp1_multiplier)
            tp2_raw = f_entry - (risk_dist_raw * self._config.tp2_multiplier)
            tp3_raw = f_entry - (risk_dist_raw * self._config.tp3_multiplier)

        # 4. Pre-Rounding Sanity Checks
        for name, val in (
            ("stop_loss", sl_raw),
            ("take_profit_1", tp1_raw),
            ("take_profit_2", tp2_raw),
            ("take_profit_3", tp3_raw),
        ):
            if not math.isfinite(val) or val <= 0.0:
                raise ValidationError(
                    f"Calculated {name} ({val:.4f}) is non-positive or non-finite. "
                    "Market conditions or high volatility prevent calculating a safe trade plan."
                )

        if signal == SIGNAL_BUY:
            if not (sl_raw < f_entry < tp1_raw < tp2_raw < tp3_raw):
                raise ValidationError(
                    f"Pre-rounding price ordering violated for BUY: "
                    f"SL ({sl_raw}) < Entry ({f_entry}) < TP1 ({tp1_raw}) < TP2 ({tp2_raw}) < TP3 ({tp3_raw})."
                )
        else:
            if not (tp3_raw < tp2_raw < tp1_raw < f_entry < sl_raw):
                raise ValidationError(
                    f"Pre-rounding price ordering violated for SELL: "
                    f"TP3 ({tp3_raw}) < TP2 ({tp2_raw}) < TP1 ({tp1_raw}) < Entry ({f_entry}) < SL ({sl_raw})."
                )

        # 5. Precision & Tick-Size Rounding
        rounded_entry = round_price(f_entry, tick_size=tick_size, precision=precision)
        rounded_sl = round_price(sl_raw, tick_size=tick_size, precision=precision)
        rounded_tp1 = round_price(tp1_raw, tick_size=tick_size, precision=precision)
        rounded_tp2 = round_price(tp2_raw, tick_size=tick_size, precision=precision)
        rounded_tp3 = round_price(tp3_raw, tick_size=tick_size, precision=precision)
        rounded_risk_dist = round_price(risk_dist_raw, tick_size=tick_size, precision=precision)

        # 6. Post-Rounding Invariant Revalidation
        for name, r_val in (
            ("stop_loss", rounded_sl),
            ("entry_reference", rounded_entry),
            ("take_profit_1", rounded_tp1),
            ("take_profit_2", rounded_tp2),
            ("take_profit_3", rounded_tp3),
        ):
            if not math.isfinite(r_val) or r_val <= 0.0:
                raise ValidationError(
                    f"Post-rounding {name} price ({r_val}) is non-positive. "
                    "Trade plan rejected to prevent sending an invalid order plan."
                )

        if signal == SIGNAL_BUY:
            if not (rounded_sl < rounded_entry < rounded_tp1 < rounded_tp2 < rounded_tp3):
                raise ValidationError(
                    f"Price ordering violated after rounding to tick size {tick_size!r} / precision {precision!r}: "
                    f"SL ({rounded_sl}) < Entry ({rounded_entry}) < TP1 ({rounded_tp1}) < "
                    f"TP2 ({rounded_tp2}) < TP3 ({rounded_tp3}) must hold strictly. "
                    "Valid trade plan cannot be produced at permitted price precision."
                )
        else:  # SIGNAL_SELL
            if not (rounded_tp3 < rounded_tp2 < rounded_tp1 < rounded_entry < rounded_sl):
                raise ValidationError(
                    f"Price ordering violated after rounding to tick size {tick_size!r} / precision {precision!r}: "
                    f"TP3 ({rounded_tp3}) < TP2 ({rounded_tp2}) < TP1 ({rounded_tp1}) < "
                    f"Entry ({rounded_entry}) < SL ({rounded_sl}) must hold strictly. "
                    "Valid trade plan cannot be produced at permitted price precision."
                )

        # 7. Explicit Reward-to-Risk Calculations
        actual_risk = abs(rounded_entry - rounded_sl)
        if actual_risk <= 0.0:
            raise ValidationError(
                "Post-rounding risk distance collapsed to zero. "
                "Valid trade plan cannot be produced at permitted price precision."
            )

        rr1 = round(abs(rounded_tp1 - rounded_entry) / actual_risk, 2)
        rr2 = round(abs(rounded_tp2 - rounded_entry) / actual_risk, 2)
        rr3 = round(abs(rounded_tp3 - rounded_entry) / actual_risk, 2)

        return TradePlan(
            symbol=symbol,
            timeframe=timeframe,
            direction=signal,
            entry_reference=rounded_entry,
            stop_loss=rounded_sl,
            take_profit_1=rounded_tp1,
            take_profit_2=rounded_tp2,
            take_profit_3=rounded_tp3,
            risk_distance=rounded_risk_dist,
            reward_risk_ratio_1=rr1,
            reward_risk_ratio_2=rr2,
            reward_risk_ratio_3=rr3,
            candle_close_time=candle_close_time,
            atr=round_price(f_atr, tick_size=tick_size, precision=precision),
            stop_loss_multiplier=self._config.stop_loss_multiplier,
            tp1_multiplier=self._config.tp1_multiplier,
            tp2_multiplier=self._config.tp2_multiplier,
            tp3_multiplier=self._config.tp3_multiplier,
            tick_size=tick_size,
            precision=precision,
        )
