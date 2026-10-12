"""Simulated Paper-Trading Portfolio, Risk Management, and State Persistence Module.

Provides self-contained simulated portfolio accounting, position sizing,
fill modeling (slippage and fees), mark-to-market equity tracking, explicit
trade rejection auditing, persistent high-water mark, configurable portfolio
drawdown circuit breaker, and atomic crash-resilient JSON state persistence
for the crypto signal bot.
"""

from __future__ import annotations

import json
import logging
import math
import os
import tempfile
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from types import MappingProxyType
from typing import Any, Mapping, Sequence

from src.market_data import ValidationError, validate_symbol

logger = logging.getLogger(__name__)

# Default risk and simulation parameters aligned with BacktestConfig
DEFAULT_INITIAL_CASH: float = 10_000.0
DEFAULT_FEE_RATE: float = 0.001          # 0.1% spot fee
DEFAULT_SLIPPAGE_RATE: float = 0.0005    # 0.05% slippage
DEFAULT_MAX_ALLOCATION_PCT: float = 0.20 # 20% max equity per position
DEFAULT_MIN_ALLOCATION_USD: float = 10.0 # Minimum order size to prevent dust
DEFAULT_MAX_OPEN_POSITIONS: int = 5      # Maximum simultaneous open positions
DEFAULT_MAX_PORTFOLIO_EXPOSURE_PCT: float = 1.0 # 100% max portfolio exposure
DEFAULT_MAX_DRAWDOWN_LIMIT_PCT: float = 0.15    # 15% max portfolio drawdown threshold


# ==============================================================================
# Domain Exceptions
# ==============================================================================

class PortfolioStateError(Exception):
    """Base exception for paper portfolio state persistence and restoration errors."""


class CorruptedStateError(PortfolioStateError, ValidationError):
    """Raised when an existing state file is malformed, corrupted, or violates schema."""


class PortfolioLockError(PortfolioStateError):
    """Raised when another running process holds an exclusive lock on the portfolio state file."""


# ==============================================================================
# Domain Configuration
# ==============================================================================

@dataclass(frozen=True)
class PaperRiskConfig:
    """Immutable risk and simulation parameters for the paper portfolio."""

    initial_cash: float = DEFAULT_INITIAL_CASH
    max_position_allocation_pct: float = DEFAULT_MAX_ALLOCATION_PCT
    fee_rate: float = DEFAULT_FEE_RATE
    slippage_rate: float = DEFAULT_SLIPPAGE_RATE
    min_trade_allocation_usd: float = DEFAULT_MIN_ALLOCATION_USD
    max_open_positions: int = DEFAULT_MAX_OPEN_POSITIONS
    max_portfolio_exposure_pct: float = DEFAULT_MAX_PORTFOLIO_EXPOSURE_PCT
    max_drawdown_limit_pct: float = DEFAULT_MAX_DRAWDOWN_LIMIT_PCT

    def __post_init__(self) -> None:
        """Validate risk configuration invariants strictly."""
        # initial_cash
        if isinstance(self.initial_cash, bool) or not isinstance(self.initial_cash, (int, float)):
            raise ValidationError(
                f"initial_cash must be numeric float, got {type(self.initial_cash).__name__}."
            )
        f_cash = float(self.initial_cash)
        if not math.isfinite(f_cash) or f_cash <= 0.0:
            raise ValidationError(f"initial_cash must be positive and finite, got {self.initial_cash!r}.")
        object.__setattr__(self, "initial_cash", f_cash)

        # max_position_allocation_pct
        if isinstance(self.max_position_allocation_pct, bool) or not isinstance(
            self.max_position_allocation_pct, (int, float)
        ):
            raise ValidationError(
                f"max_position_allocation_pct must be numeric float, got {type(self.max_position_allocation_pct).__name__}."
            )
        f_alloc = float(self.max_position_allocation_pct)
        if not math.isfinite(f_alloc) or not (0.0 < f_alloc <= 1.0):
            raise ValidationError(
                f"max_position_allocation_pct must be in (0.0, 1.0], got {self.max_position_allocation_pct!r}."
            )
        object.__setattr__(self, "max_position_allocation_pct", f_alloc)

        # fee_rate
        if isinstance(self.fee_rate, bool) or not isinstance(self.fee_rate, (int, float)):
            raise ValidationError(f"fee_rate must be numeric float, got {type(self.fee_rate).__name__}.")
        f_fee = float(self.fee_rate)
        if not math.isfinite(f_fee) or f_fee < 0.0:
            raise ValidationError(f"fee_rate must be finite and non-negative, got {self.fee_rate!r}.")
        object.__setattr__(self, "fee_rate", f_fee)

        # slippage_rate
        if isinstance(self.slippage_rate, bool) or not isinstance(self.slippage_rate, (int, float)):
            raise ValidationError(
                f"slippage_rate must be numeric float, got {type(self.slippage_rate).__name__}."
            )
        f_slip = float(self.slippage_rate)
        if not math.isfinite(f_slip) or f_slip < 0.0:
            raise ValidationError(f"slippage_rate must be finite and non-negative, got {self.slippage_rate!r}.")
        object.__setattr__(self, "slippage_rate", f_slip)

        # min_trade_allocation_usd
        if isinstance(self.min_trade_allocation_usd, bool) or not isinstance(
            self.min_trade_allocation_usd, (int, float)
        ):
            raise ValidationError(
                f"min_trade_allocation_usd must be numeric float, got {type(self.min_trade_allocation_usd).__name__}."
            )
        f_min = float(self.min_trade_allocation_usd)
        if not math.isfinite(f_min) or f_min <= 0.0:
            raise ValidationError(
                f"min_trade_allocation_usd must be positive and finite, got {self.min_trade_allocation_usd!r}."
            )
        object.__setattr__(self, "min_trade_allocation_usd", f_min)

        # max_open_positions
        if (
            isinstance(self.max_open_positions, bool)
            or not isinstance(self.max_open_positions, int)
            or self.max_open_positions < 1
        ):
            raise ValidationError(
                f"max_open_positions must be integer >= 1, got {self.max_open_positions!r}."
            )

        # max_portfolio_exposure_pct
        if isinstance(self.max_portfolio_exposure_pct, bool) or not isinstance(
            self.max_portfolio_exposure_pct, (int, float)
        ):
            raise ValidationError(
                f"max_portfolio_exposure_pct must be numeric float, got {type(self.max_portfolio_exposure_pct).__name__}."
            )
        f_exp = float(self.max_portfolio_exposure_pct)
        if not math.isfinite(f_exp) or not (0.0 < f_exp <= 1.0):
            raise ValidationError(
                f"max_portfolio_exposure_pct must be in (0.0, 1.0], got {self.max_portfolio_exposure_pct!r}."
            )
        object.__setattr__(self, "max_portfolio_exposure_pct", f_exp)

        # max_drawdown_limit_pct
        if isinstance(self.max_drawdown_limit_pct, bool) or not isinstance(
            self.max_drawdown_limit_pct, (int, float)
        ):
            raise ValidationError(
                f"max_drawdown_limit_pct must be numeric float, got {type(self.max_drawdown_limit_pct).__name__}."
            )
        f_dd = float(self.max_drawdown_limit_pct)
        if not math.isfinite(f_dd) or not (0.0 < f_dd <= 1.0):
            raise ValidationError(
                f"max_drawdown_limit_pct must be in (0.0, 1.0], got {self.max_drawdown_limit_pct!r}."
            )
        object.__setattr__(self, "max_drawdown_limit_pct", f_dd)

    def to_dict(self) -> dict[str, Any]:
        """Convert configuration to dictionary representation."""
        return {
            "initial_cash": self.initial_cash,
            "max_position_allocation_pct": self.max_position_allocation_pct,
            "fee_rate": self.fee_rate,
            "slippage_rate": self.slippage_rate,
            "min_trade_allocation_usd": self.min_trade_allocation_usd,
            "max_open_positions": self.max_open_positions,
            "max_portfolio_exposure_pct": self.max_portfolio_exposure_pct,
            "max_drawdown_limit_pct": self.max_drawdown_limit_pct,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> PaperRiskConfig:
        """Reconstruct and validate configuration from dictionary."""
        if not isinstance(data, dict):
            raise ValidationError(f"config data must be a dict, got {type(data).__name__}.")
        return cls(
            initial_cash=data.get("initial_cash", DEFAULT_INITIAL_CASH),
            max_position_allocation_pct=data.get("max_position_allocation_pct", DEFAULT_MAX_ALLOCATION_PCT),
            fee_rate=data.get("fee_rate", DEFAULT_FEE_RATE),
            slippage_rate=data.get("slippage_rate", DEFAULT_SLIPPAGE_RATE),
            min_trade_allocation_usd=data.get("min_trade_allocation_usd", DEFAULT_MIN_ALLOCATION_USD),
            max_open_positions=data.get("max_open_positions", DEFAULT_MAX_OPEN_POSITIONS),
            max_portfolio_exposure_pct=data.get("max_portfolio_exposure_pct", DEFAULT_MAX_PORTFOLIO_EXPOSURE_PCT),
            max_drawdown_limit_pct=data.get("max_drawdown_limit_pct", DEFAULT_MAX_DRAWDOWN_LIMIT_PCT),
        )


# ==============================================================================
# Domain Entities
# ==============================================================================

@dataclass(frozen=True)
class PaperPosition:
    """Immutable representation of an active open simulated position."""

    symbol: str
    quantity: float
    entry_price: float              # Effective fill price = reference_price * (1 + slippage)
    entry_unadjusted_price: float   # Unadjusted reference price
    entry_time_ms: int              # UTC epoch timestamp in milliseconds
    entry_fee: float                # Fee paid upon entry = quantity * entry_price * fee_rate
    entry_outlay: float             # Total cash spent = quantity * entry_price + entry_fee
    entry_slippage_cost: float      # Slippage cost = quantity * entry_unadjusted_price * slippage_rate
    stop_loss_price: float | None = None

    def __post_init__(self) -> None:
        """Validate position invariants strictly."""
        norm_sym = validate_symbol(self.symbol)
        object.__setattr__(self, "symbol", norm_sym)

        for name, val in (
            ("quantity", self.quantity),
            ("entry_price", self.entry_price),
            ("entry_unadjusted_price", self.entry_unadjusted_price),
            ("entry_outlay", self.entry_outlay),
        ):
            if isinstance(val, bool) or not isinstance(val, (int, float)) or not math.isfinite(val) or val <= 0.0:
                raise ValidationError(f"{name} must be positive finite float, got {val!r}.")
            object.__setattr__(self, name, float(val))

        for name, val in (
            ("entry_fee", self.entry_fee),
            ("entry_slippage_cost", self.entry_slippage_cost),
        ):
            if isinstance(val, bool) or not isinstance(val, (int, float)) or not math.isfinite(val) or val < 0.0:
                raise ValidationError(f"{name} must be non-negative finite float, got {val!r}.")
            object.__setattr__(self, name, float(val))

        if isinstance(self.entry_time_ms, bool) or not isinstance(self.entry_time_ms, int) or self.entry_time_ms <= 0:
            raise ValidationError(f"entry_time_ms must be positive int, got {self.entry_time_ms!r}.")

        if self.stop_loss_price is not None:
            if (
                isinstance(self.stop_loss_price, bool)
                or not isinstance(self.stop_loss_price, (int, float))
                or not math.isfinite(self.stop_loss_price)
                or self.stop_loss_price <= 0.0
            ):
                raise ValidationError(
                    f"stop_loss_price must be positive finite float or None, got {self.stop_loss_price!r}."
                )
            object.__setattr__(self, "stop_loss_price", float(self.stop_loss_price))

    def liquidation_value(self, current_price: float, fee_rate: float, slippage_rate: float) -> float:
        """Calculate net estimated liquidation value if closed at current_price.

        Net Proceeds = quantity * (current_price * (1 - slippage_rate)) * (1 - fee_rate).
        """
        if not math.isfinite(current_price) or current_price <= 0.0:
            return 0.0
        est_fill = current_price * (1.0 - slippage_rate)
        est_fee = self.quantity * est_fill * fee_rate
        return max(0.0, self.quantity * est_fill - est_fee)

    def unrealized_pnl(self, current_price: float, fee_rate: float, slippage_rate: float) -> float:
        """Calculate net unrealized PnL = liquidation_value - entry_outlay."""
        return self.liquidation_value(current_price, fee_rate, slippage_rate) - self.entry_outlay

    def gross_market_value(self, current_price: float) -> float:
        """Calculate gross unadjusted market value = quantity * current_price."""
        if not math.isfinite(current_price) or current_price <= 0.0:
            return 0.0
        return self.quantity * current_price

    def to_dict(self) -> dict[str, Any]:
        """Convert position to dictionary representation."""
        return {
            "symbol": self.symbol,
            "quantity": self.quantity,
            "entry_price": self.entry_price,
            "entry_unadjusted_price": self.entry_unadjusted_price,
            "entry_time_ms": self.entry_time_ms,
            "entry_fee": self.entry_fee,
            "entry_outlay": self.entry_outlay,
            "entry_slippage_cost": self.entry_slippage_cost,
            "stop_loss_price": self.stop_loss_price,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> PaperPosition:
        """Reconstruct PaperPosition from dictionary representation."""
        if not isinstance(data, dict):
            raise ValidationError(f"position data must be a dict, got {type(data).__name__}.")
        return cls(
            symbol=data["symbol"],
            quantity=data["quantity"],
            entry_price=data["entry_price"],
            entry_unadjusted_price=data["entry_unadjusted_price"],
            entry_time_ms=data["entry_time_ms"],
            entry_fee=data["entry_fee"],
            entry_outlay=data["entry_outlay"],
            entry_slippage_cost=data["entry_slippage_cost"],
            stop_loss_price=data.get("stop_loss_price"),
        )


@dataclass(frozen=True)
class PaperTradeRecord:
    """Immutable record of an executed and closed simulated trade."""

    trade_id: int
    symbol: str
    entry_time_ms: int
    exit_time_ms: int
    entry_price: float              # Effective entry fill
    exit_price: float               # Effective exit fill = reference_price * (1 - slippage)
    entry_unadjusted_price: float
    exit_unadjusted_price: float
    quantity: float
    entry_fee: float
    exit_fee: float
    total_fees: float
    slippage_cost: float
    entry_outlay: float
    exit_proceeds: float            # Net proceeds returned to cash = quantity * exit_price - exit_fee
    gross_pnl: float                # quantity * (exit_price - entry_price)
    net_pnl: float                  # exit_proceeds - entry_outlay == gross_pnl - entry_fee - exit_fee
    return_pct: float               # (net_pnl / entry_outlay) * 100.0
    exit_reason: str                # e.g. "SIGNAL_SELL", "STOP_LOSS", "MANUAL"

    def __post_init__(self) -> None:
        """Validate trade record fields strictly."""
        if isinstance(self.trade_id, bool) or not isinstance(self.trade_id, int) or self.trade_id <= 0:
            raise ValidationError(f"trade_id must be positive int, got {self.trade_id!r}.")
        norm_sym = validate_symbol(self.symbol)
        object.__setattr__(self, "symbol", norm_sym)

        if isinstance(self.entry_time_ms, bool) or not isinstance(self.entry_time_ms, int) or self.entry_time_ms <= 0:
            raise ValidationError(f"entry_time_ms must be positive int, got {self.entry_time_ms!r}.")
        if (
            isinstance(self.exit_time_ms, bool)
            or not isinstance(self.exit_time_ms, int)
            or self.exit_time_ms < self.entry_time_ms
        ):
            raise ValidationError(
                f"exit_time_ms ({self.exit_time_ms!r}) must be >= entry_time_ms ({self.entry_time_ms!r})."
            )

        for name, val in (
            ("entry_price", self.entry_price),
            ("exit_price", self.exit_price),
            ("entry_unadjusted_price", self.entry_unadjusted_price),
            ("exit_unadjusted_price", self.exit_unadjusted_price),
            ("quantity", self.quantity),
            ("entry_outlay", self.entry_outlay),
            ("exit_proceeds", self.exit_proceeds),
        ):
            if isinstance(val, bool) or not isinstance(val, (int, float)) or not math.isfinite(val) or val <= 0.0:
                raise ValidationError(f"{name} must be positive finite float, got {val!r}.")
            object.__setattr__(self, name, float(val))

        for name, val in (
            ("entry_fee", self.entry_fee),
            ("exit_fee", self.exit_fee),
            ("total_fees", self.total_fees),
            ("slippage_cost", self.slippage_cost),
        ):
            if isinstance(val, bool) or not isinstance(val, (int, float)) or not math.isfinite(val) or val < 0.0:
                raise ValidationError(f"{name} must be non-negative finite float, got {val!r}.")
            object.__setattr__(self, name, float(val))

        for name, val in (
            ("gross_pnl", self.gross_pnl),
            ("net_pnl", self.net_pnl),
            ("return_pct", self.return_pct),
        ):
            if isinstance(val, bool) or not isinstance(val, (int, float)) or not math.isfinite(val):
                raise ValidationError(f"{name} must be finite float, got {val!r}.")
            object.__setattr__(self, name, float(val))

        if not isinstance(self.exit_reason, str) or not self.exit_reason.strip():
            raise ValidationError(f"exit_reason must be non-empty string, got {self.exit_reason!r}.")

    def to_dict(self) -> dict[str, Any]:
        """Convert trade record to dictionary."""
        return {
            "trade_id": self.trade_id,
            "symbol": self.symbol,
            "entry_time_ms": self.entry_time_ms,
            "exit_time_ms": self.exit_time_ms,
            "entry_price": self.entry_price,
            "exit_price": self.exit_price,
            "entry_unadjusted_price": self.entry_unadjusted_price,
            "exit_unadjusted_price": self.exit_unadjusted_price,
            "quantity": self.quantity,
            "entry_fee": self.entry_fee,
            "exit_fee": self.exit_fee,
            "total_fees": self.total_fees,
            "slippage_cost": self.slippage_cost,
            "entry_outlay": self.entry_outlay,
            "exit_proceeds": self.exit_proceeds,
            "gross_pnl": self.gross_pnl,
            "net_pnl": self.net_pnl,
            "return_pct": self.return_pct,
            "exit_reason": self.exit_reason,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> PaperTradeRecord:
        """Reconstruct PaperTradeRecord from dictionary representation."""
        if not isinstance(data, dict):
            raise ValidationError(f"trade record data must be a dict, got {type(data).__name__}.")
        return cls(
            trade_id=data["trade_id"],
            symbol=data["symbol"],
            entry_time_ms=data["entry_time_ms"],
            exit_time_ms=data["exit_time_ms"],
            entry_price=data["entry_price"],
            exit_price=data["exit_price"],
            entry_unadjusted_price=data["entry_unadjusted_price"],
            exit_unadjusted_price=data["exit_unadjusted_price"],
            quantity=data["quantity"],
            entry_fee=data["entry_fee"],
            exit_fee=data["exit_fee"],
            total_fees=data["total_fees"],
            slippage_cost=data["slippage_cost"],
            entry_outlay=data["entry_outlay"],
            exit_proceeds=data["exit_proceeds"],
            gross_pnl=data["gross_pnl"],
            net_pnl=data["net_pnl"],
            return_pct=data["return_pct"],
            exit_reason=data["exit_reason"],
        )


@dataclass(frozen=True)
class TradeRejectionRecord:
    """Immutable record of an attempted trade rejected by risk or validation controls."""

    timestamp_ms: int
    symbol: str
    action: str                     # "BUY" or "SELL"
    reason: str                     # e.g. "INSUFFICIENT_CASH", "DUPLICATE_POSITION", "CIRCUIT_BREAKER_ACTIVE", etc.
    details: dict[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        """Validate rejection record invariants."""
        if isinstance(self.timestamp_ms, bool) or not isinstance(self.timestamp_ms, int) or self.timestamp_ms <= 0:
            raise ValidationError(f"timestamp_ms must be positive int, got {self.timestamp_ms!r}.")
        norm_sym = validate_symbol(self.symbol)
        object.__setattr__(self, "symbol", norm_sym)

        if self.action not in ("BUY", "SELL"):
            raise ValidationError(f"action must be 'BUY' or 'SELL', got {self.action!r}.")
        if not isinstance(self.reason, str) or not self.reason.strip():
            raise ValidationError(f"reason must be non-empty string, got {self.reason!r}.")

    def to_dict(self) -> dict[str, Any]:
        """Convert rejection record to dictionary."""
        return {
            "timestamp_ms": self.timestamp_ms,
            "symbol": self.symbol,
            "action": self.action,
            "reason": self.reason,
            "details": dict(self.details),
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> TradeRejectionRecord:
        """Reconstruct TradeRejectionRecord from dictionary representation."""
        if not isinstance(data, dict):
            raise ValidationError(f"rejection record data must be a dict, got {type(data).__name__}.")
        return cls(
            timestamp_ms=data["timestamp_ms"],
            symbol=data["symbol"],
            action=data["action"],
            reason=data["reason"],
            details=data.get("details", {}),
        )


# ==============================================================================
# Atomic Persistence & Quarantine Helpers
# ==============================================================================

def _atomic_write_json(target_path: Path, data: dict[str, Any]) -> None:
    """Atomically write data dictionary to target_path using tempfile and os.replace."""
    target_dir = target_path.parent
    target_dir.mkdir(parents=True, exist_ok=True)
    encoded = json.dumps(data, indent=2)

    tmp_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=target_dir,
            prefix=f"{target_path.stem}_tmp_",
            suffix=".tmp",
            delete=False,
        ) as tmp_file:
            tmp_path = Path(tmp_file.name)
            tmp_file.write(encoded)
            tmp_file.flush()
            os.fsync(tmp_file.fileno())

        os.replace(tmp_path, target_path)
    except Exception as exc:
        if tmp_path is not None and tmp_path.exists():
            try:
                tmp_path.unlink()
            except Exception:
                pass
        raise PortfolioStateError(f"Failed to atomically write state file '{target_path}': {exc}") from exc


def _quarantine_file(file_path: Path) -> Path | None:
    """Move corrupted state file to a safe, unique timestamped backup destination."""
    if not file_path.exists():
        return None
    timestamp_str = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S_%f")
    quarantine_path = file_path.with_name(f"{file_path.stem}.corrupted.{timestamp_str}.bak")
    try:
        os.replace(file_path, quarantine_path)
        logger.warning(
            "Corrupted paper portfolio state file '%s' preserved and quarantined to '%s'.",
            file_path,
            quarantine_path,
        )
        return quarantine_path
    except Exception as exc:
        logger.warning(
            "Failed to quarantine corrupted state file '%s' to '%s': %s.",
            file_path,
            quarantine_path,
            exc,
        )
        return None


# ==============================================================================
# Single-Writer Protection (State File Lock)
# ==============================================================================

class StateFileLock:
    """Cross-platform advisory file lock protecting portfolio state files from concurrent processes.

    Uses OS kernel-level byte-range locks (msvcrt.locking on Windows, fcntl.flock on POSIX)
    applied to a dedicated sibling .lock file. Automatically released by the OS on process termination.
    """

    def __init__(self, state_file_path: Path | str) -> None:
        """Initialize StateFileLock for a given portfolio state file path."""
        self._state_file_path = Path(state_file_path).resolve()
        self._lock_path = self._state_file_path.with_name(f"{self._state_file_path.name}.lock")
        self._file: Any = None
        self._locked = False

    @property
    def state_file_path(self) -> Path:
        """Filesystem path of the guarded state file."""
        return self._state_file_path

    @property
    def lock_path(self) -> Path:
        """Filesystem path of the associated .lock file."""
        return self._lock_path

    @property
    def is_locked(self) -> bool:
        """Return True if the lock is actively held by this instance."""
        return self._locked

    def acquire(self) -> None:
        """Acquire an exclusive, non-blocking lock on the portfolio state file.

        Raises:
            PortfolioLockError: If the lock is held by another process or cannot be opened.
        """
        if self._locked:
            return
        self._lock_path.parent.mkdir(parents=True, exist_ok=True)
        try:
            self._file = open(self._lock_path, "a+", encoding="utf-8")
        except Exception as exc:
            raise PortfolioLockError(f"Could not open lockfile '{self._lock_path}': {exc}") from exc

        try:
            if os.name == "nt":
                import msvcrt
                self._file.seek(0)
                msvcrt.locking(self._file.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(self._file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except (OSError, IOError) as exc:
            try:
                self._file.close()
            except Exception:
                pass
            self._file = None
            raise PortfolioLockError(
                f"State file '{self._state_file_path}' is already locked by another running process "
                f"(lockfile '{self._lock_path}'). Concurrent paper-trading processes against the same "
                "state file are prohibited to prevent state corruption."
            ) from exc

        try:
            self._file.seek(0)
            self._file.truncate(0)
            self._file.write(f"pid={os.getpid()}\nlocked_at={datetime.now(timezone.utc).isoformat()}\n")
            self._file.flush()
        except Exception:
            pass

        self._locked = True

    def release(self) -> None:
        """Release the lock cleanly and remove the lockfile if practical."""
        if not self._locked or self._file is None:
            return
        try:
            if os.name == "nt":
                import msvcrt
                self._file.seek(0)
                msvcrt.locking(self._file.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                import fcntl
                fcntl.flock(self._file.fileno(), fcntl.LOCK_UN)
        except Exception:
            pass

        try:
            self._file.close()
        except Exception:
            pass
        self._file = None
        self._locked = False

        try:
            if self._lock_path.exists():
                self._lock_path.unlink()
        except Exception:
            pass

    def __enter__(self) -> StateFileLock:
        """Acquire lock on context manager entry."""
        self.acquire()
        return self

    def __exit__(self, *args: Any) -> None:
        """Release lock on context manager exit."""
        self.release()


# ==============================================================================
# Portfolio Manager Engine
# ==============================================================================

class PaperPortfolioManager:
    """In-memory and optionally persistent simulated paper-trading portfolio manager.

    Maintains cash balance, open position inventory, trade history, rejection audit
    logs, equity high-water mark, drawdown circuit breaker, and atomic state recovery
    with strict validation and conservative accounting.
    """

    def __init__(
        self,
        config: PaperRiskConfig | None = None,
        state_file_path: str | Path | None = None,
        auto_persist: bool = True,
    ) -> None:
        """Initialize paper portfolio manager with validated configuration and persistence.

        Args:
            config: Optional PaperRiskConfig instance. If None, uses defaults.
            state_file_path: Optional filesystem path for atomic JSON state persistence.
            auto_persist: If True and state_file_path is provided, mutations automatically persist.

        Raises:
            ValidationError: If config or state_file_path is invalid.
            CorruptedStateError: If existing state file is corrupted or violates schema.
        """
        if config is not None:
            if not isinstance(config, PaperRiskConfig):
                raise ValidationError(
                    f"config must be a PaperRiskConfig instance, got {type(config).__name__}."
                )
            self._config = config
        else:
            self._config = PaperRiskConfig()

        if state_file_path is not None:
            if isinstance(state_file_path, bool) or not isinstance(state_file_path, (str, Path)):
                raise ValidationError(
                    f"state_file_path must be string or Path, got {type(state_file_path).__name__}."
                )
            path_str = str(state_file_path).strip()
            if not path_str:
                raise ValidationError("state_file_path cannot be empty or whitespace.")
            self._state_file_path: Path | None = Path(path_str).resolve()
        else:
            self._state_file_path = None

        self._auto_persist: bool = bool(auto_persist)
        self._last_persistence_error: str | None = None

        self._initial_cash: float = self._config.initial_cash
        self._cash: float = self._initial_cash
        self._positions: dict[str, PaperPosition] = {}
        self._last_mark_prices: dict[str, float] = {}
        self._closed_trades: list[PaperTradeRecord] = []
        self._rejections: list[TradeRejectionRecord] = []
        self._trade_counter: int = 0

        # High-Water Mark & Circuit Breaker state
        self._high_water_mark: float = self._initial_cash
        self._circuit_breaker_active: bool = False
        self._circuit_breaker_triggered_at_ms: int | None = None
        self._circuit_breaker_reason: str | None = None

        # Load existing state if state file is configured and present
        if self._state_file_path is not None:
            if self._state_file_path.exists():
                self._load_from_state_file(self._state_file_path)
            elif self._auto_persist:
                # Save initial clean state so file exists immediately on disk
                self.save_state()

    # --------------------------------------------------------------------------
    # Public State Properties
    # --------------------------------------------------------------------------

    @property
    def config(self) -> PaperRiskConfig:
        """Active immutable portfolio risk configuration."""
        return self._config

    @property
    def state_file_path(self) -> Path | None:
        """Active state file path, or None if purely in-memory."""
        return self._state_file_path

    @property
    def auto_persist(self) -> bool:
        """Return True if mutations automatically persist to disk."""
        return self._auto_persist

    @property
    def last_persistence_error(self) -> str | None:
        """Most recent persistence error string, or None if healthy."""
        return self._last_persistence_error

    @property
    def initial_cash(self) -> float:
        """Initial cash balance allocated to the portfolio."""
        return self._initial_cash

    @property
    def cash(self) -> float:
        """Current available unallocated cash balance."""
        return self._cash

    @property
    def high_water_mark(self) -> float:
        """Peak historical portfolio equity high-water mark."""
        return self._high_water_mark

    @property
    def circuit_breaker_active(self) -> bool:
        """Return True if portfolio drawdown circuit breaker is actively engaged."""
        return self._circuit_breaker_active

    @property
    def circuit_breaker_triggered_at_ms(self) -> int | None:
        """UTC timestamp in ms when circuit breaker was activated, or None."""
        return self._circuit_breaker_triggered_at_ms

    @property
    def circuit_breaker_reason(self) -> str | None:
        """Diagnostic rationale for circuit breaker activation, or None."""
        return self._circuit_breaker_reason

    @property
    def max_drawdown_limit_pct(self) -> float:
        """Configured portfolio drawdown limit threshold percentage (e.g. 0.15 = 15%)."""
        return self._config.max_drawdown_limit_pct

    @property
    def positions(self) -> Mapping[str, PaperPosition]:
        """Read-only view of currently active open positions."""
        return MappingProxyType(dict(self._positions))

    @property
    def open_position_count(self) -> int:
        """Count of active open positions."""
        return len(self._positions)

    @property
    def closed_trades(self) -> Sequence[PaperTradeRecord]:
        """Sequence of completed and closed simulated trades in chronological order."""
        return tuple(self._closed_trades)

    @property
    def rejections(self) -> Sequence[TradeRejectionRecord]:
        """Sequence of trade rejections and reason logs."""
        return tuple(self._rejections)

    @property
    def realized_pnl(self) -> float:
        """Total cumulative realized net PnL across all closed trades."""
        return sum(t.net_pnl for t in self._closed_trades)

    @property
    def total_fees_paid(self) -> float:
        """Total fees paid across closed trades and currently open positions."""
        closed_fees = sum(t.total_fees for t in self._closed_trades)
        open_fees = sum(p.entry_fee for p in self._positions.values())
        return closed_fees + open_fees

    @property
    def total_slippage_cost(self) -> float:
        """Total modeled slippage cost across closed trades and open positions."""
        closed_slip = sum(t.slippage_cost for t in self._closed_trades)
        open_slip = sum(p.entry_slippage_cost for p in self._positions.values())
        return closed_slip + open_slip

    # --------------------------------------------------------------------------
    # Mark-to-Market Valuation & Drawdown
    # --------------------------------------------------------------------------

    def get_equity(self, current_prices: Mapping[str, float] | None = None) -> float:
        """Calculate total mark-to-market portfolio equity and update high-water mark.

        Equity = cash + sum(liquidation_value of open positions net of exit fees & slippage).

        Args:
            current_prices: Optional mapping of symbol -> current reference price.
                            Falls back to last mark price or position entry price if omitted.

        Returns:
            Current portfolio equity as a float.
        """
        prices = current_prices if isinstance(current_prices, Mapping) else {}
        liq_total = 0.0
        for sym, pos in self._positions.items():
            ref_price = prices.get(sym)
            if (
                ref_price is None
                or isinstance(ref_price, bool)
                or not isinstance(ref_price, (int, float))
                or not math.isfinite(ref_price)
                or ref_price <= 0.0
            ):
                ref_price = self._last_mark_prices.get(sym, pos.entry_unadjusted_price)
            liq_total += pos.liquidation_value(
                float(ref_price), self._config.fee_rate, self._config.slippage_rate
            )
        equity = self._cash + liq_total
        if equity > self._high_water_mark:
            self._high_water_mark = equity
        return equity

    def get_unrealized_pnl(self, current_prices: Mapping[str, float] | None = None) -> float:
        """Calculate total net unrealized PnL across all open positions."""
        prices = current_prices if isinstance(current_prices, Mapping) else {}
        unrealized = 0.0
        for sym, pos in self._positions.items():
            ref_price = prices.get(sym)
            if (
                ref_price is None
                or isinstance(ref_price, bool)
                or not isinstance(ref_price, (int, float))
                or not math.isfinite(ref_price)
                or ref_price <= 0.0
            ):
                ref_price = self._last_mark_prices.get(sym, pos.entry_unadjusted_price)
            unrealized += pos.unrealized_pnl(
                float(ref_price), self._config.fee_rate, self._config.slippage_rate
            )
        return unrealized

    def get_drawdown_pct(self, current_prices: Mapping[str, float] | None = None) -> float:
        """Calculate current peak-to-trough mark-to-market drawdown percentage.

        Drawdown % = ((high_water_mark - current_equity) / high_water_mark) * 100.0.

        Args:
            current_prices: Optional mapping of symbol -> current reference price.

        Returns:
            Non-negative float drawdown percentage in [0.0, 100.0].
        """
        equity = self.get_equity(current_prices)
        if self._high_water_mark <= 0.0:
            return 0.0
        dd = ((self._high_water_mark - equity) / self._high_water_mark) * 100.0
        return max(0.0, float(dd))

    def get_exposure(self, current_prices: Mapping[str, float] | None = None) -> float:
        """Calculate current portfolio exposure ratio in [0.0, 1.0].

        Exposure = (gross market value of open positions) / equity.
        """
        equity = self.get_equity(current_prices)
        if equity <= 0.0:
            return 0.0
        prices = current_prices if isinstance(current_prices, Mapping) else {}
        gross_value = 0.0
        for sym, pos in self._positions.items():
            ref_price = prices.get(sym)
            if (
                ref_price is None
                or isinstance(ref_price, bool)
                or not isinstance(ref_price, (int, float))
                or not math.isfinite(ref_price)
                or ref_price <= 0.0
            ):
                ref_price = self._last_mark_prices.get(sym, pos.entry_unadjusted_price)
            gross_value += pos.gross_market_value(float(ref_price))
        return min(1.0, max(0.0, gross_value / equity))

    def update_market_price(
        self, symbol: str, price: float, timestamp_ms: int | None = None
    ) -> None:
        """Record latest observed market price and evaluate high-water mark & circuit breaker.

        Args:
            symbol: Ticker symbol string.
            price: Latest observed reference price.
            timestamp_ms: Optional epoch timestamp in milliseconds.

        Raises:
            ValidationError: If symbol or price is invalid.
        """
        norm_sym = validate_symbol(symbol)
        if isinstance(price, bool) or not isinstance(price, (int, float)) or not math.isfinite(price) or price <= 0.0:
            raise ValidationError(f"price must be positive finite float, got {price!r}.")
        self._last_mark_prices[norm_sym] = float(price)

        # Update equity and evaluate circuit breaker
        self.check_drawdown_circuit_breaker(timestamp_ms=timestamp_ms)

        if self._state_file_path is not None and self._auto_persist:
            self.save_state()

    # --------------------------------------------------------------------------
    # Circuit Breaker Operations
    # --------------------------------------------------------------------------

    def check_drawdown_circuit_breaker(
        self,
        current_prices: Mapping[str, float] | None = None,
        timestamp_ms: int | None = None,
    ) -> bool:
        """Evaluate mark-to-market drawdown and activate circuit breaker if threshold is met or breached.

        Args:
            current_prices: Optional mapping of symbol -> current reference price.
            timestamp_ms: Optional epoch timestamp in milliseconds when evaluation occurred.

        Returns:
            True if circuit breaker is currently active (already active or newly tripped), False otherwise.

        Raises:
            PortfolioStateError: If state persistence fails during a circuit breaker state transition (with state rollback).
        """
        if self._circuit_breaker_active:
            return True

        dd_pct = self.get_drawdown_pct(current_prices)
        threshold_pct = self._config.max_drawdown_limit_pct * 100.0

        if dd_pct >= threshold_pct - 1e-9:
            # Trip circuit breaker
            ts = (
                int(timestamp_ms)
                if (isinstance(timestamp_ms, int) and not isinstance(timestamp_ms, bool) and timestamp_ms > 0)
                else int(time.time() * 1000)
            )
            reason = (
                f"Portfolio drawdown {dd_pct:.2f}% reached or breached maximum drawdown limit {threshold_pct:.2f}%."
            )

            prev_active = self._circuit_breaker_active
            prev_ts = self._circuit_breaker_triggered_at_ms
            prev_reason = self._circuit_breaker_reason

            try:
                self._circuit_breaker_active = True
                self._circuit_breaker_triggered_at_ms = ts
                self._circuit_breaker_reason = reason

                if self._state_file_path is not None and self._auto_persist:
                    self.save_state()

                logger.warning("Portfolio drawdown circuit breaker ACTIVATED at %d: %s", ts, reason)
                return True
            except Exception as exc:
                # Rollback memory state upon persistence failure
                self._circuit_breaker_active = prev_active
                self._circuit_breaker_triggered_at_ms = prev_ts
                self._circuit_breaker_reason = prev_reason
                if not isinstance(exc, PortfolioStateError):
                    raise PortfolioStateError(f"Failed to persist circuit breaker activation: {exc}") from exc
                raise

        return False

    def reset_circuit_breaker(
        self,
        timestamp_ms: int,
        *,
        rationale: str,
        reset_high_water_mark: bool = False,
    ) -> None:
        """Explicitly deactivate the portfolio drawdown circuit breaker.

        Reset must be explicitly commanded with a valid timestamp and rationale.
        Reset does not occur automatically on startup or merely because drawdown improves.

        Args:
            timestamp_ms: Positive integer timestamp of the reset event.
            rationale: Non-empty explanation for resetting the breaker.
            reset_high_water_mark: If True, resets high_water_mark to current equity.
                                   If False, high_water_mark is preserved, and current drawdown
                                   must be strictly below the threshold.

        Raises:
            ValidationError: If inputs are invalid or current drawdown still breaches threshold without reset_high_water_mark.
            PortfolioStateError: If circuit breaker is not currently active, or if persistence fails (with state rollback).
        """
        if not self._circuit_breaker_active:
            raise PortfolioStateError("Circuit breaker is not currently active; cannot reset.")

        if isinstance(timestamp_ms, bool) or not isinstance(timestamp_ms, int) or timestamp_ms <= 0:
            raise ValidationError(f"timestamp_ms must be positive int, got {timestamp_ms!r}.")

        if not isinstance(rationale, str) or not rationale.strip():
            raise ValidationError("rationale must be a non-empty string explaining the circuit breaker reset.")

        current_equity = self.get_equity()

        if not reset_high_water_mark:
            dd_pct = self.get_drawdown_pct()
            threshold_pct = self._config.max_drawdown_limit_pct * 100.0
            if dd_pct >= threshold_pct - 1e-9:
                raise ValidationError(
                    f"Cannot reset circuit breaker: current drawdown ({dd_pct:.2f}%) still meets or exceeds "
                    f"threshold ({threshold_pct:.2f}%) while reset_high_water_mark is False."
                )

        prev_active = self._circuit_breaker_active
        prev_ts = self._circuit_breaker_triggered_at_ms
        prev_reason = self._circuit_breaker_reason
        prev_hwm = self._high_water_mark

        try:
            self._circuit_breaker_active = False
            self._circuit_breaker_triggered_at_ms = None
            self._circuit_breaker_reason = None
            if reset_high_water_mark:
                self._high_water_mark = current_equity

            if self._state_file_path is not None and self._auto_persist:
                self.save_state()

            logger.info(
                "Circuit breaker successfully reset at %d (reset_hwm=%s). Rationale: %s",
                timestamp_ms,
                reset_high_water_mark,
                rationale.strip(),
            )
        except Exception as exc:
            self._circuit_breaker_active = prev_active
            self._circuit_breaker_triggered_at_ms = prev_ts
            self._circuit_breaker_reason = prev_reason
            self._high_water_mark = prev_hwm
            if not isinstance(exc, PortfolioStateError):
                raise PortfolioStateError(f"Failed to persist circuit breaker reset: {exc}") from exc
            raise

    # --------------------------------------------------------------------------
    # Trading Operations
    # --------------------------------------------------------------------------

    def buy(
        self,
        symbol: str,
        reference_price: float,
        timestamp_ms: int,
        *,
        quantity: float | None = None,
        allocation_pct: float | None = None,
        stop_loss_price: float | None = None,
    ) -> PaperPosition | None:
        """Simulate entry into a long position.

        Validates all constraints, models buy slippage and entry fee, and allocates cash.
        If validation or risk constraints fail, records an explicit rejection and leaves
        portfolio state unmodified. Rejects BUY entries when circuit breaker is active.

        Args:
            symbol: Ticker symbol string (e.g. 'BTCUSDT').
            reference_price: Unadjusted current market reference price.
            timestamp_ms: UTC timestamp in milliseconds.
            quantity: Optional explicit base asset quantity. If None, sizes automatically
                      via allocation_pct or config.max_position_allocation_pct.
            allocation_pct: Optional custom allocation percentage of equity in (0.0, 1.0].
            stop_loss_price: Optional protective stop-loss price (< reference_price).

        Returns:
            Newly created PaperPosition instance on success, or None on rejection.
        """
        # 1. Symbol validation
        try:
            norm_sym = validate_symbol(symbol)
        except ValidationError as exc:
            self._record_rejection(
                timestamp_ms=timestamp_ms if (isinstance(timestamp_ms, int) and timestamp_ms > 0) else 1,
                symbol="BTCUSDT",
                action="BUY",
                reason="INVALID_SYMBOL",
                details={"raw_symbol": str(symbol), "error": str(exc)},
            )
            return None

        # 2. Timestamp validation
        if isinstance(timestamp_ms, bool) or not isinstance(timestamp_ms, int) or timestamp_ms <= 0:
            self._record_rejection(
                timestamp_ms=1,
                symbol=norm_sym,
                action="BUY",
                reason="INVALID_TIMESTAMP",
                details={"timestamp_ms": timestamp_ms},
            )
            return None

        # 3. Price validation
        if (
            isinstance(reference_price, bool)
            or not isinstance(reference_price, (int, float))
            or not math.isfinite(reference_price)
            or reference_price <= 0.0
        ):
            self._record_rejection(
                timestamp_ms=timestamp_ms,
                symbol=norm_sym,
                action="BUY",
                reason="INVALID_PRICE",
                details={"reference_price": reference_price},
            )
            return None
        f_ref_price = float(reference_price)

        # 4. Circuit Breaker Check
        self.check_drawdown_circuit_breaker({norm_sym: f_ref_price}, timestamp_ms=timestamp_ms)
        if self._circuit_breaker_active:
            self._record_rejection(
                timestamp_ms=timestamp_ms,
                symbol=norm_sym,
                action="BUY",
                reason="CIRCUIT_BREAKER_ACTIVE",
                details={
                    "drawdown_pct": self.get_drawdown_pct({norm_sym: f_ref_price}),
                    "threshold_pct": self._config.max_drawdown_limit_pct * 100.0,
                    "high_water_mark": self._high_water_mark,
                    "equity": self.get_equity({norm_sym: f_ref_price}),
                    "circuit_breaker_triggered_at_ms": self._circuit_breaker_triggered_at_ms,
                    "circuit_breaker_reason": self._circuit_breaker_reason,
                },
            )
            return None

        # 5. Stop-loss validation
        f_stop: float | None = None
        if stop_loss_price is not None:
            if (
                isinstance(stop_loss_price, bool)
                or not isinstance(stop_loss_price, (int, float))
                or not math.isfinite(stop_loss_price)
                or stop_loss_price <= 0.0
                or stop_loss_price >= f_ref_price
            ):
                self._record_rejection(
                    timestamp_ms=timestamp_ms,
                    symbol=norm_sym,
                    action="BUY",
                    reason="INVALID_STOP_LOSS",
                    details={"stop_loss_price": stop_loss_price, "reference_price": f_ref_price},
                )
                return None
            f_stop = float(stop_loss_price)

        # 6. Duplicate position prevention
        if norm_sym in self._positions:
            self._record_rejection(
                timestamp_ms=timestamp_ms,
                symbol=norm_sym,
                action="BUY",
                reason="DUPLICATE_POSITION",
                details={"existing_position": self._positions[norm_sym].to_dict()},
            )
            return None

        # 7. Max simultaneous open positions limit
        if len(self._positions) >= self._config.max_open_positions:
            self._record_rejection(
                timestamp_ms=timestamp_ms,
                symbol=norm_sym,
                action="BUY",
                reason="MAX_POSITIONS_REACHED",
                details={
                    "current_open_positions": len(self._positions),
                    "max_allowed": self._config.max_open_positions,
                },
            )
            return None

        # 8. Sizing & Outlay Calculation
        current_equity = self.get_equity({norm_sym: f_ref_price})
        if current_equity <= 0.0:
            self._record_rejection(
                timestamp_ms=timestamp_ms,
                symbol=norm_sym,
                action="BUY",
                reason="INSUFFICIENT_CASH",
                details={"current_equity": current_equity, "available_cash": self._cash},
            )
            return None

        entry_fill = f_ref_price * (1.0 + self._config.slippage_rate)

        if quantity is not None:
            # Explicit quantity provided
            if (
                isinstance(quantity, bool)
                or not isinstance(quantity, (int, float))
                or not math.isfinite(quantity)
                or quantity <= 0.0
            ):
                self._record_rejection(
                    timestamp_ms=timestamp_ms,
                    symbol=norm_sym,
                    action="BUY",
                    reason="INVALID_QUANTITY",
                    details={"quantity": quantity},
                )
                return None
            f_qty = float(quantity)
            entry_fee = f_qty * entry_fill * self._config.fee_rate
            entry_outlay = f_qty * entry_fill + entry_fee

            if entry_outlay > self._cash:
                self._record_rejection(
                    timestamp_ms=timestamp_ms,
                    symbol=norm_sym,
                    action="BUY",
                    reason="INSUFFICIENT_CASH",
                    details={"required_outlay": entry_outlay, "available_cash": self._cash},
                )
                return None

            max_allowed_spend = current_equity * self._config.max_position_allocation_pct
            if entry_outlay > max_allowed_spend + 1e-6:
                self._record_rejection(
                    timestamp_ms=timestamp_ms,
                    symbol=norm_sym,
                    action="BUY",
                    reason="MAX_ALLOCATION_EXCEEDED",
                    details={"entry_outlay": entry_outlay, "max_allowed_spend": max_allowed_spend},
                )
                return None
        else:
            # Automatic sizing via allocation percentage
            effective_alloc = self._config.max_position_allocation_pct
            if allocation_pct is not None:
                if (
                    isinstance(allocation_pct, bool)
                    or not isinstance(allocation_pct, (int, float))
                    or not math.isfinite(allocation_pct)
                    or not (0.0 < allocation_pct <= 1.0)
                ):
                    self._record_rejection(
                        timestamp_ms=timestamp_ms,
                        symbol=norm_sym,
                        action="BUY",
                        reason="INVALID_ALLOCATION",
                        details={"allocation_pct": allocation_pct},
                    )
                    return None
                effective_alloc = min(float(allocation_pct), self._config.max_position_allocation_pct)

            target_spend = min(self._cash, current_equity * effective_alloc)
            if target_spend < self._config.min_trade_allocation_usd or self._cash < self._config.min_trade_allocation_usd:
                self._record_rejection(
                    timestamp_ms=timestamp_ms,
                    symbol=norm_sym,
                    action="BUY",
                    reason="INSUFFICIENT_CASH",
                    details={
                        "target_spend": target_spend,
                        "available_cash": self._cash,
                        "min_required_usd": self._config.min_trade_allocation_usd,
                    },
                )
                return None

            f_qty = target_spend / (entry_fill * (1.0 + self._config.fee_rate))
            entry_fee = f_qty * entry_fill * self._config.fee_rate
            entry_outlay = f_qty * entry_fill + entry_fee

        # 9. Portfolio exposure limit check
        current_gross_market_value = sum(
            p.gross_market_value(self._last_mark_prices.get(s, p.entry_unadjusted_price))
            for s, p in self._positions.items()
        )
        new_gross_market_value = current_gross_market_value + (f_qty * f_ref_price)
        max_exposure_value = current_equity * self._config.max_portfolio_exposure_pct
        if new_gross_market_value > max_exposure_value + 1e-6:
            self._record_rejection(
                timestamp_ms=timestamp_ms,
                symbol=norm_sym,
                action="BUY",
                reason="MAX_EXPOSURE_EXCEEDED",
                details={
                    "new_gross_market_value": new_gross_market_value,
                    "max_exposure_value": max_exposure_value,
                },
            )
            return None

        # 10. Commit trade execution atomically
        prev_cash = self._cash
        self._cash = max(0.0, self._cash - entry_outlay)
        entry_slip_cost = f_qty * f_ref_price * self._config.slippage_rate
        position = PaperPosition(
            symbol=norm_sym,
            quantity=f_qty,
            entry_price=entry_fill,
            entry_unadjusted_price=f_ref_price,
            entry_time_ms=timestamp_ms,
            entry_fee=entry_fee,
            entry_outlay=entry_outlay,
            entry_slippage_cost=entry_slip_cost,
            stop_loss_price=f_stop,
        )
        self._positions[norm_sym] = position
        self._last_mark_prices[norm_sym] = f_ref_price

        # Auto-persist if configured with rollback on failure
        if self._state_file_path is not None and self._auto_persist:
            try:
                self.save_state()
            except Exception as exc:
                self._cash = prev_cash
                del self._positions[norm_sym]
                self._last_persistence_error = str(exc)
                if not isinstance(exc, PortfolioStateError):
                    raise PortfolioStateError(f"Failed to atomically persist BUY position: {exc}") from exc
                raise

        return position

    def sell(
        self,
        symbol: str,
        reference_price: float,
        timestamp_ms: int,
        *,
        quantity: float | None = None,
        exit_reason: str = "SIGNAL_SELL",
    ) -> PaperTradeRecord | None:
        """Simulate closing an open position.

        Validates existence, models sell slippage and exit fee, credits proceeds to cash,
        and records a completed PaperTradeRecord. Permitted even while circuit breaker is active.

        Args:
            symbol: Ticker symbol string.
            reference_price: Unadjusted current market reference price.
            timestamp_ms: UTC timestamp in milliseconds.
            quantity: Optional quantity to exit. Must equal position quantity (partial exits rejected).
            exit_reason: Reason description for audit trail (e.g. 'SIGNAL_SELL', 'STOP_LOSS').

        Returns:
            PaperTradeRecord instance on success, or None on rejection.
        """
        # 1. Symbol validation
        try:
            norm_sym = validate_symbol(symbol)
        except ValidationError as exc:
            self._record_rejection(
                timestamp_ms=timestamp_ms if (isinstance(timestamp_ms, int) and timestamp_ms > 0) else 1,
                symbol="BTCUSDT",
                action="SELL",
                reason="INVALID_SYMBOL",
                details={"raw_symbol": str(symbol), "error": str(exc)},
            )
            return None

        # 2. Timestamp validation
        if isinstance(timestamp_ms, bool) or not isinstance(timestamp_ms, int) or timestamp_ms <= 0:
            self._record_rejection(
                timestamp_ms=1,
                symbol=norm_sym,
                action="SELL",
                reason="INVALID_TIMESTAMP",
                details={"timestamp_ms": timestamp_ms},
            )
            return None

        # 3. Price validation
        if (
            isinstance(reference_price, bool)
            or not isinstance(reference_price, (int, float))
            or not math.isfinite(reference_price)
            or reference_price <= 0.0
        ):
            self._record_rejection(
                timestamp_ms=timestamp_ms,
                symbol=norm_sym,
                action="SELL",
                reason="INVALID_PRICE",
                details={"reference_price": reference_price},
            )
            return None
        f_ref_price = float(reference_price)

        # 4. Open position existence check
        pos = self._positions.get(norm_sym)
        if pos is None:
            self._record_rejection(
                timestamp_ms=timestamp_ms,
                symbol=norm_sym,
                action="SELL",
                reason="NO_OPEN_POSITION",
                details={"symbol": norm_sym},
            )
            return None

        # 5. Timestamp chronology check
        if timestamp_ms < pos.entry_time_ms:
            self._record_rejection(
                timestamp_ms=timestamp_ms,
                symbol=norm_sym,
                action="SELL",
                reason="INVALID_TIMESTAMP",
                details={"exit_time_ms": timestamp_ms, "entry_time_ms": pos.entry_time_ms},
            )
            return None

        # 6. Partial exit rejection
        if quantity is not None:
            if (
                isinstance(quantity, bool)
                or not isinstance(quantity, (int, float))
                or not math.isfinite(quantity)
                or quantity <= 0.0
                or abs(float(quantity) - pos.quantity) > 1e-9
            ):
                self._record_rejection(
                    timestamp_ms=timestamp_ms,
                    symbol=norm_sym,
                    action="SELL",
                    reason="PARTIAL_EXIT_NOT_SUPPORTED",
                    details={"requested_quantity": quantity, "position_quantity": pos.quantity},
                )
                return None

        # 7. Execution Calculation
        exit_fill = f_ref_price * (1.0 - self._config.slippage_rate)
        gross_exit_proceeds = pos.quantity * exit_fill
        exit_fee = gross_exit_proceeds * self._config.fee_rate
        net_exit_proceeds = gross_exit_proceeds - exit_fee

        gross_pnl = pos.quantity * (exit_fill - pos.entry_price)
        net_pnl = gross_pnl - pos.entry_fee - exit_fee
        return_pct = (net_pnl / pos.entry_outlay) * 100.0 if pos.entry_outlay > 0.0 else 0.0

        entry_slip = pos.entry_slippage_cost
        exit_slip = pos.quantity * f_ref_price * self._config.slippage_rate
        total_slip = entry_slip + exit_slip
        total_fees = pos.entry_fee + exit_fee

        # 8. Commit trade closure atomically
        self._trade_counter += 1
        record = PaperTradeRecord(
            trade_id=self._trade_counter,
            symbol=norm_sym,
            entry_time_ms=pos.entry_time_ms,
            exit_time_ms=timestamp_ms,
            entry_price=pos.entry_price,
            exit_price=exit_fill,
            entry_unadjusted_price=pos.entry_unadjusted_price,
            exit_unadjusted_price=f_ref_price,
            quantity=pos.quantity,
            entry_fee=pos.entry_fee,
            exit_fee=exit_fee,
            total_fees=total_fees,
            slippage_cost=total_slip,
            entry_outlay=pos.entry_outlay,
            exit_proceeds=net_exit_proceeds,
            gross_pnl=gross_pnl,
            net_pnl=net_pnl,
            return_pct=return_pct,
            exit_reason=str(exit_reason).strip() or "SIGNAL_SELL",
        )

        prev_cash = self._cash
        prev_pos = self._positions[norm_sym]
        prev_marks = dict(self._last_mark_prices)
        prev_hwm = self._high_water_mark
        prev_cb = self._circuit_breaker_active
        prev_cb_ts = self._circuit_breaker_triggered_at_ms
        prev_cb_reason = self._circuit_breaker_reason

        self._cash += net_exit_proceeds
        del self._positions[norm_sym]
        self._last_mark_prices[norm_sym] = f_ref_price
        self._closed_trades.append(record)

        # Update high-water mark or check breaker
        equity_after = self.get_equity()
        if equity_after > self._high_water_mark:
            self._high_water_mark = equity_after
        else:
            self.check_drawdown_circuit_breaker(timestamp_ms=timestamp_ms)

        # Auto-persist if configured with rollback on failure
        if self._state_file_path is not None and self._auto_persist:
            try:
                self.save_state()
            except Exception as exc:
                self._cash = prev_cash
                self._positions[norm_sym] = prev_pos
                self._last_mark_prices = prev_marks
                self._closed_trades.pop()
                self._high_water_mark = prev_hwm
                self._circuit_breaker_active = prev_cb
                self._circuit_breaker_triggered_at_ms = prev_cb_ts
                self._circuit_breaker_reason = prev_cb_reason
                self._last_persistence_error = str(exc)
                if not isinstance(exc, PortfolioStateError):
                    raise PortfolioStateError(f"Failed to atomically persist SELL trade: {exc}") from exc
                raise

        return record

    def check_stop_loss(
        self, symbol: str, current_price: float, timestamp_ms: int
    ) -> PaperTradeRecord | None:
        """Check if an open position breached its protective stop loss and liquidate if so.

        Permitted even while circuit breaker is active.

        Args:
            symbol: Ticker symbol string.
            current_price: Latest observed market reference price.
            timestamp_ms: UTC timestamp in milliseconds.

        Returns:
            Executed PaperTradeRecord if stop loss was triggered, else None.
        """
        try:
            norm_sym = validate_symbol(symbol)
        except ValidationError:
            return None

        pos = self._positions.get(norm_sym)
        if pos is None or pos.stop_loss_price is None:
            return None

        if math.isfinite(current_price) and current_price <= pos.stop_loss_price:
            return self.sell(
                symbol=norm_sym,
                reference_price=current_price,
                timestamp_ms=timestamp_ms,
                exit_reason="STOP_LOSS",
            )
        return None

    # --------------------------------------------------------------------------
    # Audit & Diagnostics
    # --------------------------------------------------------------------------

    def _record_rejection(
        self, timestamp_ms: int, symbol: str, action: str, reason: str, details: dict[str, Any]
    ) -> None:
        """Record a structured trade rejection event."""
        norm_sym = symbol
        try:
            norm_sym = validate_symbol(symbol)
        except ValidationError:
            norm_sym = "BTCUSDT"

        rec = TradeRejectionRecord(
            timestamp_ms=max(1, timestamp_ms),
            symbol=norm_sym,
            action=action,
            reason=reason,
            details=details,
        )
        self._rejections.append(rec)

        if self._state_file_path is not None and self._auto_persist:
            try:
                self.save_state()
            except Exception as exc:
                logger.warning("Failed to auto-persist trade rejection: %s", exc)

    def reset(self) -> None:
        """Reset the portfolio manager back to initial clean state."""
        self._cash = self._initial_cash
        self._positions.clear()
        self._last_mark_prices.clear()
        self._closed_trades.clear()
        self._rejections.clear()
        self._trade_counter = 0
        self._high_water_mark = self._initial_cash
        self._circuit_breaker_active = False
        self._circuit_breaker_triggered_at_ms = None
        self._circuit_breaker_reason = None

        if self._state_file_path is not None and self._auto_persist:
            self.save_state()

    def summary(self, current_prices: Mapping[str, float] | None = None) -> dict[str, Any]:
        """Generate a comprehensive summary of portfolio health, performance, and risk."""
        equity = self.get_equity(current_prices)
        realized = self.realized_pnl
        unrealized = self.get_unrealized_pnl(current_prices)
        total_pnl = realized + unrealized
        total_return_pct = (total_pnl / self._initial_cash) * 100.0 if self._initial_cash > 0.0 else 0.0

        winning_trades = sum(1 for t in self._closed_trades if t.net_pnl > 0.0)
        losing_trades = sum(1 for t in self._closed_trades if t.net_pnl < 0.0)
        total_closed = len(self._closed_trades)

        win_rate_pct = (winning_trades / total_closed * 100.0) if total_closed > 0 else None

        gross_profit = sum(t.net_pnl for t in self._closed_trades if t.net_pnl > 0.0)
        gross_loss = abs(sum(t.net_pnl for t in self._closed_trades if t.net_pnl < 0.0))
        profit_factor = (gross_profit / gross_loss) if gross_loss > 0.0 else None

        return {
            "initial_cash": self._initial_cash,
            "cash": self._cash,
            "equity": equity,
            "high_water_mark": self._high_water_mark,
            "current_drawdown_pct": self.get_drawdown_pct(current_prices),
            "circuit_breaker_active": self._circuit_breaker_active,
            "circuit_breaker_triggered_at_ms": self._circuit_breaker_triggered_at_ms,
            "circuit_breaker_reason": self._circuit_breaker_reason,
            "realized_pnl": realized,
            "unrealized_pnl": unrealized,
            "total_pnl": total_pnl,
            "total_return_pct": total_return_pct,
            "open_position_count": len(self._positions),
            "closed_trade_count": total_closed,
            "winning_trades": winning_trades,
            "losing_trades": losing_trades,
            "win_rate_pct": win_rate_pct,
            "profit_factor": profit_factor,
            "rejection_count": len(self._rejections),
            "total_fees_paid": self.total_fees_paid,
            "total_slippage_cost": self.total_slippage_cost,
            "exposure_ratio": self.get_exposure(current_prices),
        }

    # --------------------------------------------------------------------------
    # Serialization & State Restoration
    # --------------------------------------------------------------------------

    def to_dict(self) -> dict[str, Any]:
        """Serialize complete portfolio state into a dictionary."""
        now_dt = datetime.now(timezone.utc)
        return {
            "version": 1,
            "saved_at_utc": now_dt.isoformat(),
            "saved_at_ms": int(now_dt.timestamp() * 1000),
            "config": self._config.to_dict(),
            "initial_cash": self._initial_cash,
            "cash": self._cash,
            "high_water_mark": self._high_water_mark,
            "circuit_breaker_active": self._circuit_breaker_active,
            "circuit_breaker_triggered_at_ms": self._circuit_breaker_triggered_at_ms,
            "circuit_breaker_reason": self._circuit_breaker_reason,
            "trade_counter": self._trade_counter,
            "last_mark_prices": dict(self._last_mark_prices),
            "positions": [pos.to_dict() for pos in self._positions.values()],
            "closed_trades": [trade.to_dict() for trade in self._closed_trades],
            "rejections": [rej.to_dict() for rej in self._rejections],
        }

    def to_json(self, indent: int = 2) -> str:
        """Serialize complete portfolio state into a formatted JSON string."""
        return json.dumps(self.to_dict(), indent=indent)

    def save_state(self, path: str | Path | None = None) -> Path:
        """Atomically persist portfolio state to disk.

        Args:
            path: Optional destination path. If None, uses self.state_file_path.

        Returns:
            Path of the saved state file.

        Raises:
            PortfolioStateError: If path is not configured or write fails.
        """
        dest_path = Path(path).resolve() if path is not None else self._state_file_path
        if dest_path is None:
            raise PortfolioStateError("Cannot save state: No state_file_path configured.")

        try:
            _atomic_write_json(dest_path, self.to_dict())
            self._last_persistence_error = None
            return dest_path
        except Exception as exc:
            self._last_persistence_error = str(exc)
            raise

    @classmethod
    def from_dict(
        cls,
        data: dict[str, Any],
        state_file_path: str | Path | None = None,
        auto_persist: bool = True,
    ) -> PaperPortfolioManager:
        """Reconstruct and validate a PaperPortfolioManager from serialized dictionary.

        Enforces strict schema validation, type integrity, and mathematical conservation.

        Args:
            data: Parsed state dictionary.
            state_file_path: Optional state file path for future persistence.
            auto_persist: Whether mutations auto-persist to disk.

        Returns:
            Fully restored PaperPortfolioManager instance.

        Raises:
            CorruptedStateError: If schema, data, or accounting invariants are violated.
        """
        if not isinstance(data, dict):
            raise CorruptedStateError(f"Root state must be a JSON object, got {type(data).__name__}.")

        version = data.get("version")
        if version != 1:
            raise CorruptedStateError(f"Unsupported state version: {version!r} (expected 1).")

        config_data = data.get("config")
        if not isinstance(config_data, dict):
            raise CorruptedStateError("Missing or invalid 'config' object in state.")

        try:
            cfg = PaperRiskConfig.from_dict(config_data)
        except Exception as exc:
            raise CorruptedStateError(f"Invalid risk configuration in state: {exc}") from exc

        # Initial cash
        raw_init_cash = data.get("initial_cash")
        if (
            isinstance(raw_init_cash, bool)
            or not isinstance(raw_init_cash, (int, float))
            or not math.isfinite(raw_init_cash)
            or raw_init_cash <= 0.0
        ):
            raise CorruptedStateError(f"Invalid 'initial_cash' in state: {raw_init_cash!r}.")
        initial_cash = float(raw_init_cash)

        # Current cash
        raw_cash = data.get("cash")
        if (
            isinstance(raw_cash, bool)
            or not isinstance(raw_cash, (int, float))
            or not math.isfinite(raw_cash)
            or raw_cash < 0.0
        ):
            raise CorruptedStateError(f"Invalid 'cash' in state: {raw_cash!r}.")
        cash = float(raw_cash)

        # Trade counter
        raw_counter = data.get("trade_counter")
        if (
            isinstance(raw_counter, bool)
            or not isinstance(raw_counter, int)
            or raw_counter < 0
        ):
            raise CorruptedStateError(f"Invalid 'trade_counter' in state: {raw_counter!r}.")
        trade_counter = raw_counter

        # Last mark prices
        raw_marks = data.get("last_mark_prices", {})
        if not isinstance(raw_marks, dict):
            raise CorruptedStateError(f"Invalid 'last_mark_prices' in state: {type(raw_marks).__name__}.")
        last_marks: dict[str, float] = {}
        for sym, pr in raw_marks.items():
            try:
                norm_sym = validate_symbol(sym)
            except ValidationError as exc:
                raise CorruptedStateError(f"Invalid symbol '{sym}' in last_mark_prices: {exc}") from exc
            if isinstance(pr, bool) or not isinstance(pr, (int, float)) or not math.isfinite(pr) or pr <= 0.0:
                raise CorruptedStateError(f"Invalid mark price for '{sym}': {pr!r}.")
            last_marks[norm_sym] = float(pr)

        # Positions
        raw_positions = data.get("positions")
        if not isinstance(raw_positions, list):
            raise CorruptedStateError(f"'positions' must be a list, got {type(raw_positions).__name__}.")
        positions: dict[str, PaperPosition] = {}
        for idx, p_dict in enumerate(raw_positions):
            try:
                pos = PaperPosition.from_dict(p_dict)
            except Exception as exc:
                raise CorruptedStateError(f"Invalid position entry at index {idx}: {exc}") from exc
            if pos.symbol in positions:
                raise CorruptedStateError(f"Duplicate position symbol '{pos.symbol}' detected in state.")
            positions[pos.symbol] = pos

        if len(positions) > cfg.max_open_positions:
            raise CorruptedStateError(
                f"Position count ({len(positions)}) exceeds configured max_open_positions ({cfg.max_open_positions})."
            )

        # Closed trades
        raw_trades = data.get("closed_trades")
        if not isinstance(raw_trades, list):
            raise CorruptedStateError(f"'closed_trades' must be a list, got {type(raw_trades).__name__}.")
        closed_trades: list[PaperTradeRecord] = []
        seen_trade_ids: set[int] = set()
        for idx, t_dict in enumerate(raw_trades):
            try:
                tr = PaperTradeRecord.from_dict(t_dict)
            except Exception as exc:
                raise CorruptedStateError(f"Invalid closed trade entry at index {idx}: {exc}") from exc
            if tr.trade_id in seen_trade_ids:
                raise CorruptedStateError(f"Duplicate trade_id {tr.trade_id} detected in closed trades.")
            seen_trade_ids.add(tr.trade_id)
            closed_trades.append(tr)

        if trade_counter < len(closed_trades):
            raise CorruptedStateError(
                f"trade_counter ({trade_counter}) is less than total closed trades ({len(closed_trades)})."
            )

        # Rejections
        raw_rejections = data.get("rejections", [])
        if not isinstance(raw_rejections, list):
            raise CorruptedStateError(f"'rejections' must be a list, got {type(raw_rejections).__name__}.")
        rejections: list[TradeRejectionRecord] = []
        for idx, r_dict in enumerate(raw_rejections):
            try:
                rej = TradeRejectionRecord.from_dict(r_dict)
            except Exception as exc:
                raise CorruptedStateError(f"Invalid rejection entry at index {idx}: {exc}") from exc
            rejections.append(rej)

        # High-water mark validation & backward compatibility
        raw_hwm = data.get("high_water_mark")
        if raw_hwm is not None:
            if (
                isinstance(raw_hwm, bool)
                or not isinstance(raw_hwm, (int, float))
                or not math.isfinite(raw_hwm)
                or raw_hwm <= 0.0
            ):
                raise CorruptedStateError(f"Invalid 'high_water_mark' in state: {raw_hwm!r}.")
            high_water_mark = float(raw_hwm)
        else:
            # Reconstruct true historical equity peak across closed trades to prevent drawdown distortion
            running_realized = initial_cash
            peak_realized = initial_cash
            for t in closed_trades:
                running_realized += t.net_pnl
                if running_realized > peak_realized:
                    peak_realized = running_realized

            current_invested = cash + sum(p.entry_outlay for p in positions.values())
            high_water_mark = max(initial_cash, peak_realized, current_invested)

        # Circuit breaker fields
        cb_active_raw = data.get("circuit_breaker_active")
        if cb_active_raw is not None:
            if not isinstance(cb_active_raw, bool):
                raise CorruptedStateError(f"'circuit_breaker_active' must be bool, got {type(cb_active_raw).__name__}.")
            cb_active = cb_active_raw
        else:
            # Reconstruct circuit breaker state: if current drawdown against historical peak exceeds threshold, activate
            current_invested = cash + sum(p.entry_outlay for p in positions.values())
            if high_water_mark > 0.0:
                dd_pct = max(0.0, ((high_water_mark - current_invested) / high_water_mark) * 100.0)
                threshold_pct = cfg.max_drawdown_limit_pct * 100.0
                cb_active = bool(dd_pct >= threshold_pct - 1e-9)
            else:
                cb_active = False

        cb_ts = data.get("circuit_breaker_triggered_at_ms")
        if cb_ts is not None and (isinstance(cb_ts, bool) or not isinstance(cb_ts, int) or cb_ts <= 0):
            raise CorruptedStateError(f"Invalid 'circuit_breaker_triggered_at_ms': {cb_ts!r}.")

        cb_reason = data.get("circuit_breaker_reason")
        if cb_reason is not None and (not isinstance(cb_reason, str) or not cb_reason.strip()):
            raise CorruptedStateError(f"Invalid 'circuit_breaker_reason': {cb_reason!r}.")
        elif cb_active and cb_reason is None:
            cb_reason = "Historical drawdown reached or breached limit upon state migration."

        # Mathematical Accounting Conservation Invariant Check
        open_outlay = sum(p.entry_outlay for p in positions.values())
        realized_pnl = sum(t.net_pnl for t in closed_trades)
        expected_cash = initial_cash + realized_pnl - open_outlay
        if not math.isclose(cash, expected_cash, abs_tol=1e-4, rel_tol=1e-4):
            raise CorruptedStateError(
                f"Accounting conservation invariant violated: cash ({cash:.4f}) does not match "
                f"initial_cash ({initial_cash:.4f}) + realized_pnl ({realized_pnl:.4f}) - open_outlay ({open_outlay:.4f}) = {expected_cash:.4f}."
            )

        # Build restored manager without triggering duplicate auto-persist write
        manager = cls.__new__(cls)
        manager._config = cfg
        manager._initial_cash = initial_cash
        manager._cash = cash
        manager._trade_counter = trade_counter
        manager._last_mark_prices = last_marks
        manager._positions = positions
        manager._closed_trades = closed_trades
        manager._rejections = rejections
        manager._high_water_mark = high_water_mark
        manager._circuit_breaker_active = cb_active
        manager._circuit_breaker_triggered_at_ms = cb_ts
        manager._circuit_breaker_reason = cb_reason
        manager._state_file_path = Path(state_file_path).resolve() if state_file_path is not None else None
        manager._auto_persist = auto_persist
        manager._last_persistence_error = None
        return manager

    @classmethod
    def from_json(
        cls,
        json_str: str,
        state_file_path: str | Path | None = None,
        auto_persist: bool = True,
    ) -> PaperPortfolioManager:
        """Reconstruct PaperPortfolioManager from JSON string."""
        if not isinstance(json_str, str) or not json_str.strip():
            raise CorruptedStateError("json_str cannot be empty.")
        try:
            data = json.loads(json_str)
        except Exception as exc:
            raise CorruptedStateError(f"Malformed JSON: {exc}") from exc
        return cls.from_dict(data, state_file_path=state_file_path, auto_persist=auto_persist)

    @classmethod
    def load_from_file(cls, path: str | Path, auto_persist: bool = True) -> PaperPortfolioManager:
        """Load and restore a PaperPortfolioManager from an existing state file on disk.

        Safely validates schema and accounting invariants. If corruption is encountered,
        the file is quarantined to a timestamped backup destination and CorruptedStateError
        is raised without silently resetting the portfolio.

        Args:
            path: Path to the state file.
            auto_persist: Whether future mutations auto-persist to this file.

        Returns:
            Restored PaperPortfolioManager instance.

        Raises:
            FileNotFoundError: If the state file does not exist.
            CorruptedStateError: If the state file is invalid or corrupted (quarantines file).
            PortfolioStateError: If path is not a file or cannot be read.
        """
        p = Path(path).resolve()
        if not p.exists():
            raise FileNotFoundError(f"Paper portfolio state file not found: '{p}'")
        if not p.is_file():
            raise PortfolioStateError(f"Paper portfolio state path is not a regular file: '{p}'")

        try:
            with open(p, "r", encoding="utf-8") as f:
                raw_text = f.read()
        except Exception as exc:
            raise PortfolioStateError(f"Could not read state file '{p}': {exc}") from exc

        if not raw_text.strip():
            quarantine_path = _quarantine_file(p)
            raise CorruptedStateError(
                f"Empty state file encountered at '{p}'. Quarantined to '{quarantine_path}'."
            )

        try:
            data = json.loads(raw_text)
        except Exception as exc:
            quarantine_path = _quarantine_file(p)
            raise CorruptedStateError(
                f"Corrupted JSON in state file '{p}': {exc}. Quarantined to '{quarantine_path}'."
            ) from exc

        try:
            manager = cls.from_dict(data, state_file_path=p, auto_persist=auto_persist)
            return manager
        except CorruptedStateError:
            _quarantine_file(p)
            raise
        except Exception as exc:
            quarantine_path = _quarantine_file(p)
            raise CorruptedStateError(
                f"Validation failed for state file '{p}': {exc}. Quarantined to '{quarantine_path}'."
            ) from exc

    def _load_from_state_file(self, path: Path) -> None:
        """Internal helper to load state in-place from existing file, quarantining if corrupt."""
        restored = self.load_from_file(path, auto_persist=self._auto_persist)
        self._config = restored._config
        self._initial_cash = restored._initial_cash
        self._cash = restored._cash
        self._trade_counter = restored._trade_counter
        self._last_mark_prices = restored._last_mark_prices
        self._positions = restored._positions
        self._closed_trades = restored._closed_trades
        self._rejections = restored._rejections
        self._high_water_mark = restored._high_water_mark
        self._circuit_breaker_active = restored._circuit_breaker_active
        self._circuit_breaker_triggered_at_ms = restored._circuit_breaker_triggered_at_ms
        self._circuit_breaker_reason = restored._circuit_breaker_reason
        self._last_persistence_error = None
