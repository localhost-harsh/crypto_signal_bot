"""Shared Structured Trade Setup Domain Module.

Defines the canonical TradeSetup data structure representing trade recommendations
derived from market scanner alerts and technical strategy evaluations.
Shared across signal generation, paper trading execution, and Telegram notifications.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Any, Mapping

from src.candlestick import validate_timeframe
from src.market_data import ValidationError, validate_symbol
from src.scanner import ScannerAlert
from src.signals import SIGNAL_BUY, SIGNAL_HOLD, SIGNAL_SELL, SUPPORTED_SIGNALS


# Valid trade setup lifecycle states
STATUS_ACTIVE = "ACTIVE"
STATUS_TRIGGERED = "TRIGGERED"
STATUS_CLOSED = "CLOSED"
STATUS_INVALIDATED = "INVALIDATED"
STATUS_EXPIRED = "EXPIRED"

SUPPORTED_SETUP_STATUSES = frozenset({
    STATUS_ACTIVE,
    STATUS_TRIGGERED,
    STATUS_CLOSED,
    STATUS_INVALIDATED,
    STATUS_EXPIRED,
})


@dataclass(frozen=True)
class TradeSetup:
    """Immutable, structured trade setup representation.

    Provides a shared specification for trade recommendations across the scanner,
    paper portfolio execution, and Telegram notification dispatch.

    Fields that cannot be reliably derived from the current strategy (such as fixed
    take-profit targets, protective stop losses, or probabilistic confidence) default
    to None, clearly representing their unavailability rather than fabricating values.
    """

    symbol: str
    timeframe: str
    direction: str                                       # BUY, SELL, or HOLD
    timestamp_ms: int                                    # Evaluated candle close epoch ms
    entry_price: float | None = None                     # Execution/close reference price
    entry_zone: tuple[float, float] | None = None        # Optional (min_entry, max_entry)
    stop_loss: float | None = None                       # Protective stop loss price
    take_profit_1: float | None = None                   # Target 1 price
    take_profit_2: float | None = None                   # Target 2 price
    take_profit_3: float | None = None                   # Target 3 price
    risk_reward_ratio: float | None = None               # abs(TP1 - entry) / abs(entry - SL)
    rationale: str = ""                                  # Strategy explanation
    confidence: float | None = None                      # Optional score in [0.0, 1.0]
    invalidation_condition: str | None = None            # Setup invalidation rules
    expiry_time_ms: int | None = None                    # Epoch ms expiration
    status: str = STATUS_ACTIVE                          # ACTIVE, TRIGGERED, CLOSED, etc.
    indicators: MappingProxyType[str, Any] = field(
        default_factory=lambda: MappingProxyType({})
    )
    setup_id: str = field(default="")
    risk_distance: float | None = None

    def __post_init__(self) -> None:
        """Strictly validate trade setup invariants."""
        # 1. Symbol validation
        norm_symbol = validate_symbol(self.symbol)
        object.__setattr__(self, "symbol", norm_symbol)

        # 2. Timeframe validation
        norm_tf = validate_timeframe(self.timeframe)
        object.__setattr__(self, "timeframe", norm_tf)

        # 3. Direction validation
        if not isinstance(self.direction, str) or self.direction not in SUPPORTED_SIGNALS:
            raise ValidationError(
                f"Invalid trade setup direction {self.direction!r}; expected one of {SUPPORTED_SIGNALS}."
            )

        # 4. Timestamp validation
        if (
            isinstance(self.timestamp_ms, bool)
            or not isinstance(self.timestamp_ms, int)
            or self.timestamp_ms <= 0
        ):
            raise ValidationError(
                f"timestamp_ms must be a positive integer, got {self.timestamp_ms!r}."
            )

        # 5. Price fields validation
        for field_name, price_val in (
            ("entry_price", self.entry_price),
            ("stop_loss", self.stop_loss),
            ("take_profit_1", self.take_profit_1),
            ("take_profit_2", self.take_profit_2),
            ("take_profit_3", self.take_profit_3),
        ):
            if price_val is not None:
                if (
                    isinstance(price_val, bool)
                    or not isinstance(price_val, (int, float))
                    or not math.isfinite(price_val)
                    or price_val <= 0.0
                ):
                    raise ValidationError(
                        f"{field_name} must be a positive finite number, got {price_val!r}."
                    )
                object.__setattr__(self, field_name, float(price_val))

        # 6. Entry zone validation
        if self.entry_zone is not None:
            if (
                not isinstance(self.entry_zone, (tuple, list))
                or len(self.entry_zone) != 2
            ):
                raise ValidationError(
                    f"entry_zone must be a tuple of two positive numbers (min, max), got {self.entry_zone!r}."
                )
            z_min, z_max = self.entry_zone
            if (
                isinstance(z_min, bool)
                or not isinstance(z_min, (int, float))
                or not math.isfinite(z_min)
                or z_min <= 0.0
                or isinstance(z_max, bool)
                or not isinstance(z_max, (int, float))
                or not math.isfinite(z_max)
                or z_max <= 0.0
            ):
                raise ValidationError(
                    f"entry_zone values must be positive finite numbers, got {self.entry_zone!r}."
                )
            if z_min > z_max:
                raise ValidationError(
                    f"entry_zone min ({z_min}) cannot exceed max ({z_max})."
                )
            object.__setattr__(self, "entry_zone", (float(z_min), float(z_max)))

        # 7. Directional price relationships (when both entry and stop_loss / TP1 are set)
        if self.entry_price is not None and self.stop_loss is not None:
            if self.direction == SIGNAL_BUY and self.stop_loss >= self.entry_price:
                raise ValidationError(
                    f"For BUY setups, stop_loss ({self.stop_loss}) must be below entry_price ({self.entry_price})."
                )
            if self.direction == SIGNAL_SELL and self.stop_loss <= self.entry_price:
                raise ValidationError(
                    f"For SELL setups, stop_loss ({self.stop_loss}) must be above entry_price ({self.entry_price})."
                )

        if self.entry_price is not None and self.take_profit_1 is not None:
            if self.direction == SIGNAL_BUY and self.take_profit_1 <= self.entry_price:
                raise ValidationError(
                    f"For BUY setups, take_profit_1 ({self.take_profit_1}) must be above entry_price ({self.entry_price})."
                )
            if self.direction == SIGNAL_SELL and self.take_profit_1 >= self.entry_price:
                raise ValidationError(
                    f"For SELL setups, take_profit_1 ({self.take_profit_1}) must be below entry_price ({self.entry_price})."
                )

        # Monotonic ordering between take-profit targets when defined
        if self.take_profit_1 is not None and self.take_profit_2 is not None:
            if self.direction == SIGNAL_BUY and self.take_profit_2 <= self.take_profit_1:
                raise ValidationError(
                    f"For BUY setups, take_profit_2 ({self.take_profit_2}) must be strictly above take_profit_1 ({self.take_profit_1})."
                )
            if self.direction == SIGNAL_SELL and self.take_profit_2 >= self.take_profit_1:
                raise ValidationError(
                    f"For SELL setups, take_profit_2 ({self.take_profit_2}) must be strictly below take_profit_1 ({self.take_profit_1})."
                )

        if self.take_profit_2 is not None and self.take_profit_3 is not None:
            if self.direction == SIGNAL_BUY and self.take_profit_3 <= self.take_profit_2:
                raise ValidationError(
                    f"For BUY setups, take_profit_3 ({self.take_profit_3}) must be strictly above take_profit_2 ({self.take_profit_2})."
                )
            if self.direction == SIGNAL_SELL and self.take_profit_3 >= self.take_profit_2:
                raise ValidationError(
                    f"For SELL setups, take_profit_3 ({self.take_profit_3}) must be strictly below take_profit_2 ({self.take_profit_2})."
                )

        # 8. Risk / reward ratio and risk_distance validation
        if self.risk_distance is not None:
            if (
                isinstance(self.risk_distance, bool)
                or not isinstance(self.risk_distance, (int, float))
                or not math.isfinite(self.risk_distance)
                or self.risk_distance <= 0.0
            ):
                raise ValidationError(
                    f"risk_distance must be a positive finite number, got {self.risk_distance!r}."
                )
            object.__setattr__(self, "risk_distance", float(self.risk_distance))
        elif self.entry_price is not None and self.stop_loss is not None:
            object.__setattr__(
                self, "risk_distance", round(abs(self.entry_price - self.stop_loss), 8)
            )

        if self.risk_reward_ratio is not None:
            if (
                isinstance(self.risk_reward_ratio, bool)
                or not isinstance(self.risk_reward_ratio, (int, float))
                or not math.isfinite(self.risk_reward_ratio)
                or self.risk_reward_ratio <= 0.0
            ):
                raise ValidationError(
                    f"risk_reward_ratio must be a positive finite number, got {self.risk_reward_ratio!r}."
                )
            object.__setattr__(self, "risk_reward_ratio", float(self.risk_reward_ratio))
        elif self.entry_price is not None and self.stop_loss is not None and self.take_profit_1 is not None:
            # Auto-compute R:R if entry, SL, and TP1 are all explicitly defined
            risk = abs(self.entry_price - self.stop_loss)
            reward = abs(self.take_profit_1 - self.entry_price)
            if risk > 0.0:
                object.__setattr__(self, "risk_reward_ratio", round(reward / risk, 2))

        # 9. Confidence validation
        if self.confidence is not None:
            if (
                isinstance(self.confidence, bool)
                or not isinstance(self.confidence, (int, float))
                or not math.isfinite(self.confidence)
                or not (0.0 <= self.confidence <= 1.0)
            ):
                raise ValidationError(
                    f"confidence must be a float between 0.0 and 1.0, got {self.confidence!r}."
                )
            object.__setattr__(self, "confidence", float(self.confidence))

        # 10. Status validation
        if not isinstance(self.status, str) or self.status not in SUPPORTED_SETUP_STATUSES:
            raise ValidationError(
                f"Invalid setup status {self.status!r}; expected one of {SUPPORTED_SETUP_STATUSES}."
            )

        # 11. Expiry validation
        if self.expiry_time_ms is not None:
            if (
                isinstance(self.expiry_time_ms, bool)
                or not isinstance(self.expiry_time_ms, int)
                or self.expiry_time_ms <= 0
            ):
                raise ValidationError(
                    f"expiry_time_ms must be a positive integer, got {self.expiry_time_ms!r}."
                )

        # 12. Indicators mapping validation
        if isinstance(self.indicators, Mapping):
            raw_dict = dict(self.indicators)
        else:
            raw_dict = {}
        object.__setattr__(self, "indicators", MappingProxyType(raw_dict))

        # 13. Setup ID generation
        computed_id = (
            self.setup_id.strip()
            if self.setup_id
            else f"{norm_symbol}_{norm_tf}_{self.timestamp_ms}_{self.direction}"
        )
        object.__setattr__(self, "setup_id", computed_id)

    def to_dict(self) -> dict[str, Any]:
        """Serialize TradeSetup to dictionary representation."""
        return {
            "setup_id": self.setup_id,
            "symbol": self.symbol,
            "timeframe": self.timeframe,
            "direction": self.direction,
            "timestamp_ms": self.timestamp_ms,
            "entry_price": self.entry_price,
            "entry_zone": list(self.entry_zone) if self.entry_zone else None,
            "stop_loss": self.stop_loss,
            "take_profit_1": self.take_profit_1,
            "take_profit_2": self.take_profit_2,
            "take_profit_3": self.take_profit_3,
            "risk_reward_ratio": self.risk_reward_ratio,
            "risk_distance": self.risk_distance,
            "rationale": self.rationale,
            "confidence": self.confidence,
            "invalidation_condition": self.invalidation_condition,
            "expiry_time_ms": self.expiry_time_ms,
            "status": self.status,
            "indicators": dict(self.indicators),
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> TradeSetup:
        """Reconstruct TradeSetup from a dictionary representation."""
        if not isinstance(data, dict):
            raise ValidationError(f"Expected dict for TradeSetup, got {type(data).__name__}.")

        zone = data.get("entry_zone")
        entry_zone_tuple = tuple(zone) if isinstance(zone, (list, tuple)) and len(zone) == 2 else None

        return cls(
            setup_id=str(data.get("setup_id", "")),
            symbol=data["symbol"],
            timeframe=data["timeframe"],
            direction=data["direction"],
            timestamp_ms=data["timestamp_ms"],
            entry_price=data.get("entry_price"),
            entry_zone=entry_zone_tuple,
            stop_loss=data.get("stop_loss"),
            take_profit_1=data.get("take_profit_1"),
            take_profit_2=data.get("take_profit_2"),
            take_profit_3=data.get("take_profit_3"),
            risk_reward_ratio=data.get("risk_reward_ratio"),
            risk_distance=data.get("risk_distance"),
            rationale=str(data.get("rationale", "")),
            confidence=data.get("confidence"),
            invalidation_condition=data.get("invalidation_condition"),
            expiry_time_ms=data.get("expiry_time_ms"),
            status=str(data.get("status", STATUS_ACTIVE)),
            indicators=MappingProxyType(dict(data.get("indicators", {}))),
        )


def create_trade_setup_from_alert(
    alert: ScannerAlert,
    *,
    stop_loss: float | None = None,
    take_profit_1: float | None = None,
    take_profit_2: float | None = None,
    take_profit_3: float | None = None,
    risk_reward_ratio: float | None = None,
    risk_distance: float | None = None,
    confidence: float | None = None,
    invalidation_condition: str | None = None,
    expiry_time_ms: int | None = None,
    calculate_plan: bool = False,
    plan_calculator: Any | None = None,
    tick_size: float | None = None,
    precision: int | None = None,
) -> TradeSetup:
    """Create a canonical TradeSetup from an evaluated ScannerAlert.

    Accurately maps the alert's direction, latest close price, timeframe,
    rationale, and indicator metadata into a structured trade setup.

    When `calculate_plan=True` and targets are not explicitly provided, calculates
    mathematical reference stop-loss and take-profit targets using the shared
    TradePlanCalculator based on closed-candle ATR.

    Args:
        alert: Validated ScannerAlert instance.
        stop_loss: Optional stop loss price.
        take_profit_1: Optional TP1 target.
        take_profit_2: Optional TP2 target.
        take_profit_3: Optional TP3 target.
        risk_reward_ratio: Optional R:R ratio.
        risk_distance: Optional risk distance.
        confidence: Optional confidence score [0.0, 1.0].
        invalidation_condition: Optional custom invalidation condition.
        expiry_time_ms: Optional expiration epoch ms.
        calculate_plan: If True, derives trade plan from ATR if targets not set.
        plan_calculator: Optional TradePlanCalculator instance.
        tick_size: Optional tick size for price rounding.
        precision: Optional decimal places for price rounding.

    Returns:
        Immutable TradeSetup instance.

    Raises:
        ValidationError: If alert is invalid.
    """
    if not isinstance(alert, ScannerAlert):
        raise ValidationError(
            f"Expected ScannerAlert instance, got {type(alert).__name__}."
        )

    final_indicators: Mapping[str, Any] = alert.indicators

    # Calculate trade plan if requested and targets not explicitly provided
    if calculate_plan and stop_loss is None and alert.signal in (SIGNAL_BUY, SIGNAL_SELL):
        raw_atr = alert.indicators.get("atr")
        if (
            raw_atr is not None
            and not isinstance(raw_atr, bool)
            and isinstance(raw_atr, (int, float))
            and math.isfinite(raw_atr)
            and raw_atr > 0.0
        ):
            from src.trade_plan import TradePlanCalculator
            calc = plan_calculator if plan_calculator is not None else TradePlanCalculator()
            try:
                plan = calc.calculate_trade_plan(
                    signal=alert.signal,
                    entry_reference=alert.latest_close,
                    atr=float(raw_atr),
                    symbol=alert.symbol,
                    timeframe=alert.timeframe,
                    candle_close_time=alert.candle_close_time,
                    tick_size=tick_size,
                    precision=precision,
                )
                stop_loss = plan.stop_loss
                take_profit_1 = plan.take_profit_1
                take_profit_2 = plan.take_profit_2
                take_profit_3 = plan.take_profit_3
                risk_reward_ratio = plan.reward_risk_ratio_1
                risk_distance = plan.risk_distance

                merged_ind = dict(alert.indicators)
                merged_ind["risk_distance"] = plan.risk_distance
                merged_ind["rr_tp1"] = plan.reward_risk_ratio_1
                merged_ind["rr_tp2"] = plan.reward_risk_ratio_2
                merged_ind["rr_tp3"] = plan.reward_risk_ratio_3
                final_indicators = MappingProxyType(merged_ind)
            except ValidationError as exc:
                logger.warning(
                    "Trade plan calculation failed for alert %s: %s",
                    alert.alert_id,
                    exc,
                )

    # Derive standard invalidation condition based on signal regime if not specified
    if invalidation_condition is None:
        if alert.signal == SIGNAL_BUY:
            if stop_loss is not None:
                invalidation_condition = f"Candle close below protective stop loss ({stop_loss:,.2f}) or reversal to BEARISH"
            else:
                invalidation_condition = "Candle close below trend regime support or reversal to BEARISH"
        elif alert.signal == SIGNAL_SELL:
            if stop_loss is not None:
                invalidation_condition = f"Candle close above protective stop loss ({stop_loss:,.2f}) or reversal to BULLISH"
            else:
                invalidation_condition = "Candle close above trend regime resistance or reversal to BULLISH"
        else:
            invalidation_condition = "Market conditions change from neutral"

    return TradeSetup(
        symbol=alert.symbol,
        timeframe=alert.timeframe,
        direction=alert.signal,
        timestamp_ms=alert.candle_close_time,
        entry_price=alert.latest_close,
        stop_loss=stop_loss,
        take_profit_1=take_profit_1,
        take_profit_2=take_profit_2,
        take_profit_3=take_profit_3,
        risk_reward_ratio=risk_reward_ratio,
        risk_distance=risk_distance,
        rationale=alert.rationale,
        confidence=confidence,
        invalidation_condition=invalidation_condition,
        expiry_time_ms=expiry_time_ms,
        status=STATUS_ACTIVE,
        indicators=final_indicators,
        setup_id=alert.alert_id,
    )


def calculate_trade_setup_from_alert(
    alert: ScannerAlert,
    *,
    plan_calculator: Any | None = None,
    tick_size: float | None = None,
    precision: int | None = None,
    confidence: float | None = None,
    invalidation_condition: str | None = None,
) -> TradeSetup:
    """Calculate a canonical TradeSetup from an evaluated ScannerAlert with active trade plan."""
    return create_trade_setup_from_alert(
        alert,
        calculate_plan=True,
        plan_calculator=plan_calculator,
        tick_size=tick_size,
        precision=precision,
        confidence=confidence,
        invalidation_condition=invalidation_condition,
    )
