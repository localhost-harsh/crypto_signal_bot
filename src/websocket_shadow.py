"""Binance Spot Shadow-Mode Comparison Pipeline (WS-6).

Provides an isolated, in-memory shadow comparison system that evaluates closed
candles produced by the WebSocket pipeline against the official REST market-data pipeline.

Core Capabilities:
1. Candle Identity & Alignment: Aligns candles strictly on (symbol, interval, open_time).
2. Numerical & Structural Comparison: Compares OHLCV, close_time, and is_closed flags with
   explicit, documented floating-point tolerances.
3. Explicit Status Classification: MATCH, MISMATCH, MISSING_REST, MISSING_WEBSOCKET, PENDING,
   DUPLICATE, and INVALID.
4. Bounded In-Memory Buffers: Strict memory caps on pending buffers and comparison history
   with deterministic FIFO eviction.
5. Latency & Discrepancy Diagnostics: Measures counterpart arrival deltas and field-by-field
   discrepancies (absolute and percentage differences).
6. Non-Invasive Data Collection: Bounded, configurable runner that operates strictly
   on public data with zero persistence, zero strategy modification, and zero live trading.
"""

from __future__ import annotations

import asyncio
from collections import OrderedDict, deque
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from enum import Enum
import logging
import math
import time
from typing import Any

from src.candlestick import (
    TIMEFRAME_TO_MS,
    Candle,
    CandlestickClient,
    validate_symbol,
    validate_timeframe,
)
from src.config import AppConfig
from src.websocket_client import WebSocketValidationError
from src.websocket_supervisor import SupervisorClosedError, SupervisorState, WebSocketSupervisor

logger = logging.getLogger(__name__)


# ==============================================================================
# Enumerations and Classifications
# ==============================================================================

class ShadowComparisonStatus(str, Enum):
    """Classification outcomes for shadow candle comparison."""

    MATCH = "MATCH"                        # Both sources agree within configured tolerances
    MISMATCH = "MISMATCH"                  # Both sources arrived for same key, but fields disagree
    MISSING_REST = "MISSING_REST"          # WS candle observed, but REST failed to arrive before timeout
    MISSING_WEBSOCKET = "MISSING_WEBSOCKET"# REST candle observed, but WS failed to arrive before timeout
    PENDING = "PENDING"                    # One counterpart observed; waiting within timeout window
    DUPLICATE = "DUPLICATE"                # Repeated observation for an already-received candle
    INVALID = "INVALID"                    # Candle failed structural, OHLC, or timestamp validation


class CandleSource(str, Enum):
    """Source stream identifier for an ingested candle."""

    REST = "REST"
    WEBSOCKET = "WEBSOCKET"


# ==============================================================================
# Data Structures
# ==============================================================================

@dataclass(frozen=True)
class MismatchField:
    """Detailed diagnostic description of a single mismatched field.

    Attributes:
        field_name: Name of the attribute (e.g. 'open_price', 'close_price', 'volume').
        rest_value: Value from the REST pipeline.
        ws_value: Value from the WebSocket pipeline.
        abs_diff: Absolute difference (|rest - ws|) if numeric, else None.
        pct_diff: Percentage difference relative to rest_value if numeric, else None.
    """

    field_name: str
    rest_value: Any
    ws_value: Any
    abs_diff: float | None = None
    pct_diff: float | None = None


@dataclass(frozen=True)
class ShadowComparisonRecord:
    """Immutable audit record representing the comparison outcome for a single candle key.

    Attributes:
        candle_key: Unique tuple identity (symbol, timeframe, open_time).
        symbol: Cryptocurrency ticker symbol.
        timeframe: Candlestick interval.
        open_time: Candle start timestamp in epoch milliseconds.
        status: Evaluated ShadowComparisonStatus.
        rest_candle: Associated REST Candle instance, if received.
        ws_candle: Associated WebSocket Candle instance, if received.
        rest_received_time: Monotonic clock timestamp when REST candle was ingested.
        ws_received_time: Monotonic clock timestamp when WebSocket candle was ingested.
        latency_ms: Counterpart arrival latency in ms (ws_received - rest_received).
        mismatch_fields: Tuple of MismatchField instances if status == MISMATCH.
        is_exact: True if all fields matched bitwise/identically without tolerance delta.
        evaluated_time: Monotonic clock timestamp when record was finalized.
        reason: Diagnostic description or error explanation.
    """

    candle_key: tuple[str, str, int]
    symbol: str
    timeframe: str
    open_time: int
    status: ShadowComparisonStatus
    rest_candle: Candle | None = None
    ws_candle: Candle | None = None
    rest_received_time: float | None = None
    ws_received_time: float | None = None
    latency_ms: float | None = None
    mismatch_fields: tuple[MismatchField, ...] = field(default_factory=tuple)
    is_exact: bool = False
    evaluated_time: float = field(default_factory=time.monotonic)
    reason: str = ""

    def to_dict(self) -> dict[str, Any]:
        """Convert record to a serializable dictionary for structured reporting."""
        return {
            "candle_key": f"{self.symbol}_{self.timeframe}_{self.open_time}",
            "symbol": self.symbol,
            "timeframe": self.timeframe,
            "open_time": self.open_time,
            "status": self.status.value,
            "is_exact": self.is_exact,
            "latency_ms": round(self.latency_ms, 3) if self.latency_ms is not None else None,
            "rest_received_time": self.rest_received_time,
            "ws_received_time": self.ws_received_time,
            "mismatch_count": len(self.mismatch_fields),
            "mismatches": [
                {
                    "field": m.field_name,
                    "rest": m.rest_value,
                    "ws": m.ws_value,
                    "abs_diff": m.abs_diff,
                    "pct_diff": m.pct_diff,
                }
                for m in self.mismatch_fields
            ],
            "reason": self.reason,
        }


# ==============================================================================
# Metrics Container
# ==============================================================================

@dataclass
class ShadowMetrics:
    """Bounded aggregate metrics for shadow mode comparison."""

    total_rest_ingested: int = 0
    total_ws_ingested: int = 0
    matched_count: int = 0
    exact_match_count: int = 0
    mismatch_count: int = 0
    missing_rest_count: int = 0
    missing_ws_count: int = 0
    duplicate_rest_count: int = 0
    duplicate_ws_count: int = 0
    invalid_rest_count: int = 0
    invalid_ws_count: int = 0
    evicted_pending_count: int = 0

    mismatches_by_field: dict[str, int] = field(
        default_factory=lambda: {
            "open_price": 0,
            "high_price": 0,
            "low_price": 0,
            "close_price": 0,
            "volume": 0,
            "close_time": 0,
            "is_closed": 0,
        }
    )

    # Latency tracking (in milliseconds, ws_received - rest_received)
    _latencies_ms: list[float] = field(default_factory=list, repr=False)
    min_latency_ms: float | None = None
    max_latency_ms: float | None = None
    avg_latency_ms: float | None = None

    def record_latency(self, latency_ms: float) -> None:
        """Record counterpart arrival delta in milliseconds."""
        self._latencies_ms.append(latency_ms)
        if len(self._latencies_ms) > 1000:
            self._latencies_ms = self._latencies_ms[-1000:]
        if self.min_latency_ms is None or latency_ms < self.min_latency_ms:
            self.min_latency_ms = latency_ms
        if self.max_latency_ms is None or latency_ms > self.max_latency_ms:
            self.max_latency_ms = latency_ms
        self.avg_latency_ms = sum(self._latencies_ms) / len(self._latencies_ms)

    @property
    def total_compared(self) -> int:
        """Total number of candle keys resolved to MATCH or MISMATCH."""
        return self.matched_count + self.mismatch_count

    @property
    def match_rate_pct(self) -> float:
        """Percentage of compared candles that resulted in a MATCH."""
        if self.total_compared == 0:
            return 100.0
        return (self.matched_count / self.total_compared) * 100.0

    @property
    def exact_match_rate_pct(self) -> float:
        """Percentage of compared candles that were bitwise exact matches."""
        if self.total_compared == 0:
            return 100.0
        return (self.exact_match_count / self.total_compared) * 100.0

    def to_dict(self) -> dict[str, Any]:
        """Convert metrics to a structured dictionary."""
        return {
            "total_rest_ingested": self.total_rest_ingested,
            "total_ws_ingested": self.total_ws_ingested,
            "total_compared": self.total_compared,
            "matched_count": self.matched_count,
            "exact_match_count": self.exact_match_count,
            "match_rate_pct": round(self.match_rate_pct, 2),
            "exact_match_rate_pct": round(self.exact_match_rate_pct, 2),
            "mismatch_count": self.mismatch_count,
            "mismatches_by_field": dict(self.mismatches_by_field),
            "missing_rest_count": self.missing_rest_count,
            "missing_ws_count": self.missing_ws_count,
            "duplicate_rest_count": self.duplicate_rest_count,
            "duplicate_ws_count": self.duplicate_ws_count,
            "invalid_rest_count": self.invalid_rest_count,
            "invalid_ws_count": self.invalid_ws_count,
            "evicted_pending_count": self.evicted_pending_count,
            "min_latency_ms": round(self.min_latency_ms, 2) if self.min_latency_ms is not None else None,
            "max_latency_ms": round(self.max_latency_ms, 2) if self.max_latency_ms is not None else None,
            "avg_latency_ms": round(self.avg_latency_ms, 2) if self.avg_latency_ms is not None else None,
        }

    def format_summary(self) -> str:
        """Format an ASCII report summary of shadow comparison metrics."""
        lines = [
            "==================================================================",
            "                   SHADOW COMPARISON SUMMARY                      ",
            "==================================================================",
            f" Total REST Candles Ingested   : {self.total_rest_ingested}",
            f" Total WS Candles Ingested     : {self.total_ws_ingested}",
            f" Total Resolved Comparisons    : {self.total_compared}",
            f" Matched Candles               : {self.matched_count} ({self.match_rate_pct:.2f}%)",
            f" Exact Bitwise Matches         : {self.exact_match_count} ({self.exact_match_rate_pct:.2f}%)",
            f" Mismatched Candles            : {self.mismatch_count}",
            f" Missing in REST (Timeout)     : {self.missing_rest_count}",
            f" Missing in WS (Timeout)       : {self.missing_ws_count}",
            f" Pending Evictions (Overflow)  : {self.evicted_pending_count}",
            f" Duplicates (REST / WS)        : {self.duplicate_rest_count} / {self.duplicate_ws_count}",
            f" Invalid (REST / WS)           : {self.invalid_rest_count} / {self.invalid_ws_count}",
            "------------------------------------------------------------------",
            " Mismatches by Field:",
        ]
        for fld, cnt in self.mismatches_by_field.items():
            lines.append(f"   - {fld:20s}: {cnt}")
        lines.append("------------------------------------------------------------------")
        lines.append(" Arrival Latency (WS - REST):")
        if self.avg_latency_ms is not None:
            lines.append(f"   - Min Latency (ms)          : {self.min_latency_ms:.2f} ms")
            lines.append(f"   - Max Latency (ms)          : {self.max_latency_ms:.2f} ms")
            lines.append(f"   - Avg Latency (ms)          : {self.avg_latency_ms:.2f} ms")
        else:
            lines.append("   - Latency Data              : N/A (no counterparts compared)")
        lines.append("==================================================================")
        return "\n".join(lines)


# ==============================================================================
# Configuration
# ==============================================================================

@dataclass(frozen=True)
class ShadowComparatorConfig:
    """Configuration settings for isolated shadow candle comparator.

    Attributes:
        pending_timeout_seconds: Duration in seconds to wait for counterpart before classifying
            as MISSING_REST or MISSING_WEBSOCKET.
        price_rel_tol: Relative tolerance for floating-point price comparison (open, high, low, close).
        price_abs_tol: Absolute tolerance for floating-point price comparison.
        volume_rel_tol: Relative tolerance for floating-point volume comparison.
        volume_abs_tol: Absolute tolerance for floating-point volume comparison.
        max_pending_candles: Maximum number of unpaired pending candles retained in memory before eviction.
        max_history_records: Maximum number of completed comparison records retained in memory.
        allow_unclosed: If False (strict default), rejecting any candle where is_closed=False.
    """

    pending_timeout_seconds: float = 60.0
    price_rel_tol: float = 1e-9
    price_abs_tol: float = 1e-9
    volume_rel_tol: float = 1e-7
    volume_abs_tol: float = 1e-7
    max_pending_candles: int = 1000
    max_history_records: int = 5000
    allow_unclosed: bool = False

    def __post_init__(self) -> None:
        """Validate configuration parameters."""
        if (
            isinstance(self.pending_timeout_seconds, bool)
            or not isinstance(self.pending_timeout_seconds, (int, float))
            or self.pending_timeout_seconds <= 0
        ):
            raise WebSocketValidationError(
                f"pending_timeout_seconds must be a positive number, got {self.pending_timeout_seconds!r}."
            )
        if (
            isinstance(self.max_pending_candles, bool)
            or not isinstance(self.max_pending_candles, int)
            or self.max_pending_candles <= 0
        ):
            raise WebSocketValidationError(
                f"max_pending_candles must be a positive integer, got {self.max_pending_candles!r}."
            )
        if (
            isinstance(self.max_history_records, bool)
            or not isinstance(self.max_history_records, int)
            or self.max_history_records <= 0
        ):
            raise WebSocketValidationError(
                f"max_history_records must be a positive integer, got {self.max_history_records!r}."
            )


# ==============================================================================
# Isolated Shadow Comparator
# ==============================================================================

class ShadowComparator:
    """Isolated, in-memory candle comparison engine between REST and WebSocket pipelines.

    Guarantees:
    - Pure in-memory state; zero side effects on production scanner, SQLite, or Telegram.
    - Deterministic alignment by (symbol, interval, open_time).
    - Explicit tolerance-based comparison with field-level mismatch diagnostics.
    - Bounded history and pending queues with deterministic FIFO eviction.
    - Injectable clock (time_fn) for deterministic zero-wait unit testing.
    """

    def __init__(
        self,
        config: ShadowComparatorConfig | None = None,
        time_fn: Callable[[], float] | None = None,
    ) -> None:
        """Initialize shadow comparator.

        Args:
            config: Optional ShadowComparatorConfig. Defaults to standard configuration.
            time_fn: Injectable monotonic clock function. Defaults to time.monotonic.
        """
        self._config = config or ShadowComparatorConfig()
        self._time_fn = time_fn or time.monotonic

        # Pending counterpart buffers: key -> (Candle, received_time)
        self._pending_rest: OrderedDict[tuple[str, str, int], tuple[Candle, float]] = OrderedDict()
        self._pending_ws: OrderedDict[tuple[str, str, int], tuple[Candle, float]] = OrderedDict()

        # Bounded deduplication sets: source_key -> received_time
        self._seen_rest: OrderedDict[tuple[str, str, int], float] = OrderedDict()
        self._seen_ws: OrderedDict[tuple[str, str, int], float] = OrderedDict()

        # Bounded comparison history
        self._history: deque[ShadowComparisonRecord] = deque(maxlen=self._config.max_history_records)

        # Aggregate metrics
        self._metrics = ShadowMetrics()

    # --------------------------------------------------------------------------
    # Properties
    # --------------------------------------------------------------------------

    @property
    def config(self) -> ShadowComparatorConfig:
        """Configured comparator parameters."""
        return self._config

    @property
    def metrics(self) -> ShadowMetrics:
        """Current aggregate comparison metrics."""
        return self._metrics

    @property
    def pending_rest_count(self) -> int:
        """Number of REST candles currently waiting for WebSocket counterparts."""
        return len(self._pending_rest)

    @property
    def pending_ws_count(self) -> int:
        """Number of WebSocket candles currently waiting for REST counterparts."""
        return len(self._pending_ws)

    @property
    def total_pending(self) -> int:
        """Total number of unpaired pending candles across both pipelines."""
        return len(self._pending_rest) + len(self._pending_ws)

    # --------------------------------------------------------------------------
    # Validation Helpers
    # --------------------------------------------------------------------------

    def _validate_candle(self, candle: Candle, source: CandleSource) -> str | None:
        """Check structural and price integrity of an incoming candle.

        Returns:
            Error message string if invalid, or None if valid.
        """
        if not isinstance(candle, Candle):
            return f"Expected Candle instance, got {type(candle).__name__}."

        if not self._config.allow_unclosed and not candle.is_closed:
            return f"{source.value} candle is not confirmed closed (is_closed=False)."

        if (
            isinstance(candle.open_time, bool)
            or not isinstance(candle.open_time, int)
            or candle.open_time <= 0
        ):
            return f"Invalid open_time: {candle.open_time!r}."

        if (
            isinstance(candle.close_time, bool)
            or not isinstance(candle.close_time, int)
            or candle.close_time <= 0
        ):
            return f"Invalid close_time: {candle.close_time!r}."

        if candle.close_time < candle.open_time:
            return f"close_time ({candle.close_time}) cannot be earlier than open_time ({candle.open_time})."

        for price_name, val in (
            ("open_price", candle.open_price),
            ("high_price", candle.high_price),
            ("low_price", candle.low_price),
            ("close_price", candle.close_price),
        ):
            if (
                isinstance(val, bool)
                or not isinstance(val, (int, float))
                or not math.isfinite(val)
                or val <= 0.0
            ):
                return f"Invalid {price_name}: {val!r}."

        if (
            isinstance(candle.volume, bool)
            or not isinstance(candle.volume, (int, float))
            or not math.isfinite(candle.volume)
            or candle.volume < 0.0
        ):
            return f"Invalid volume: {candle.volume!r}."

        # OHLC Invariants
        if candle.high_price < candle.open_price:
            return f"high ({candle.high_price}) cannot be lower than open ({candle.open_price})."
        if candle.high_price < candle.close_price:
            return f"high ({candle.high_price}) cannot be lower than close ({candle.close_price})."
        if candle.high_price < candle.low_price:
            return f"high ({candle.high_price}) cannot be lower than low ({candle.low_price})."
        if candle.low_price > candle.open_price:
            return f"low ({candle.low_price}) cannot be higher than open ({candle.open_price})."
        if candle.low_price > candle.close_price:
            return f"low ({candle.low_price}) cannot be higher than close ({candle.close_price})."

        return None

    def _track_seen_and_deduplicate(
        self,
        key: tuple[str, str, int],
        source: CandleSource,
        now: float,
    ) -> bool:
        """Record seen key and return True if key is a duplicate for this source."""
        seen_map = self._seen_rest if source == CandleSource.REST else self._seen_ws
        if key in seen_map:
            return True

        seen_map[key] = now
        # Bound deduplication tracking to prevent indefinite memory growth
        if len(seen_map) > self._config.max_history_records:
            seen_map.popitem(last=False)
        return False

    # --------------------------------------------------------------------------
    # Core Comparison Logic
    # --------------------------------------------------------------------------

    def _compare_candles(
        self,
        rest_candle: Candle,
        ws_candle: Candle,
        rest_recv: float,
        ws_recv: float,
        key: tuple[str, str, int],
    ) -> ShadowComparisonRecord:
        """Perform field-by-field tolerance comparison between REST and WebSocket candles."""
        mismatches: list[MismatchField] = []
        is_exact = True

        # 1. Price fields
        for field_name in ("open_price", "high_price", "low_price", "close_price"):
            r_val = float(getattr(rest_candle, field_name))
            w_val = float(getattr(ws_candle, field_name))
            abs_d = abs(r_val - w_val)
            pct_d = (abs_d / r_val * 100.0) if r_val != 0.0 else 0.0

            if r_val != w_val:
                is_exact = False

            if not math.isclose(
                r_val,
                w_val,
                rel_tol=self._config.price_rel_tol,
                abs_tol=self._config.price_abs_tol,
            ):
                mismatches.append(
                    MismatchField(
                        field_name=field_name,
                        rest_value=r_val,
                        ws_value=w_val,
                        abs_diff=abs_d,
                        pct_diff=pct_d,
                    )
                )

        # 2. Volume field
        r_vol = float(rest_candle.volume)
        w_vol = float(ws_candle.volume)
        abs_vol_d = abs(r_vol - w_vol)
        pct_vol_d = (abs_vol_d / r_vol * 100.0) if r_vol != 0.0 else 0.0

        if r_vol != w_vol:
            is_exact = False

        if not math.isclose(
            r_vol,
            w_vol,
            rel_tol=self._config.volume_rel_tol,
            abs_tol=self._config.volume_abs_tol,
        ):
            mismatches.append(
                MismatchField(
                    field_name="volume",
                    rest_value=r_vol,
                    ws_value=w_vol,
                    abs_diff=abs_vol_d,
                    pct_diff=pct_vol_d,
                )
            )

        # 3. Timestamp & Closed status fields
        if rest_candle.close_time != ws_candle.close_time:
            is_exact = False
            mismatches.append(
                MismatchField(
                    field_name="close_time",
                    rest_value=rest_candle.close_time,
                    ws_value=ws_candle.close_time,
                    abs_diff=float(abs(rest_candle.close_time - ws_candle.close_time)),
                    pct_diff=None,
                )
            )

        if rest_candle.is_closed != ws_candle.is_closed:
            is_exact = False
            mismatches.append(
                MismatchField(
                    field_name="is_closed",
                    rest_value=rest_candle.is_closed,
                    ws_value=ws_candle.is_closed,
                    abs_diff=None,
                    pct_diff=None,
                )
            )

        # Arrival latency (ws_received - rest_received) in milliseconds
        latency_ms = (ws_recv - rest_recv) * 1000.0
        self._metrics.record_latency(latency_ms)

        now = self._time_fn()
        symbol, timeframe, open_time = key

        if mismatches:
            self._metrics.mismatch_count += 1
            for m in mismatches:
                if m.field_name in self._metrics.mismatches_by_field:
                    self._metrics.mismatches_by_field[m.field_name] += 1

            record = ShadowComparisonRecord(
                candle_key=key,
                symbol=symbol,
                timeframe=timeframe,
                open_time=open_time,
                status=ShadowComparisonStatus.MISMATCH,
                rest_candle=rest_candle,
                ws_candle=ws_candle,
                rest_received_time=rest_recv,
                ws_received_time=ws_recv,
                latency_ms=latency_ms,
                mismatch_fields=tuple(mismatches),
                is_exact=False,
                evaluated_time=now,
                reason=f"Discrepancy detected across {len(mismatches)} field(s): {', '.join(m.field_name for m in mismatches)}.",
            )
        else:
            self._metrics.matched_count += 1
            if is_exact:
                self._metrics.exact_match_count += 1

            record = ShadowComparisonRecord(
                candle_key=key,
                symbol=symbol,
                timeframe=timeframe,
                open_time=open_time,
                status=ShadowComparisonStatus.MATCH,
                rest_candle=rest_candle,
                ws_candle=ws_candle,
                rest_received_time=rest_recv,
                ws_received_time=ws_recv,
                latency_ms=latency_ms,
                mismatch_fields=(),
                is_exact=is_exact,
                evaluated_time=now,
                reason="Candle fields agree within configured tolerances.",
            )

        self._history.append(record)
        return record

    def _evict_oldest_pending(self, source: CandleSource) -> ShadowComparisonRecord:
        """Evict oldest unpartnered pending candle when queue capacity is reached."""
        now = self._time_fn()
        self._metrics.evicted_pending_count += 1

        if source == CandleSource.REST:
            key, (candle, recv_time) = self._pending_rest.popitem(last=False)
            self._metrics.missing_ws_count += 1
            record = ShadowComparisonRecord(
                candle_key=key,
                symbol=candle.symbol,
                timeframe=candle.timeframe,
                open_time=candle.open_time,
                status=ShadowComparisonStatus.MISSING_WEBSOCKET,
                rest_candle=candle,
                ws_candle=None,
                rest_received_time=recv_time,
                ws_received_time=None,
                evaluated_time=now,
                reason="Evicted from pending REST buffer due to capacity overflow before WS counterpart arrived.",
            )
        else:
            key, (candle, recv_time) = self._pending_ws.popitem(last=False)
            self._metrics.missing_rest_count += 1
            record = ShadowComparisonRecord(
                candle_key=key,
                symbol=candle.symbol,
                timeframe=candle.timeframe,
                open_time=candle.open_time,
                status=ShadowComparisonStatus.MISSING_REST,
                rest_candle=None,
                ws_candle=candle,
                rest_received_time=None,
                ws_received_time=recv_time,
                evaluated_time=now,
                reason="Evicted from pending WS buffer due to capacity overflow before REST counterpart arrived.",
            )

        self._history.append(record)
        return record

    # --------------------------------------------------------------------------
    # Public Ingestion API
    # --------------------------------------------------------------------------

    def ingest_rest_candle(
        self, candle: Candle, received_time: float | None = None
    ) -> ShadowComparisonRecord:
        """Ingest a closed candle from the REST market-data pipeline.

        Args:
            candle: Validated Candle instance from REST.
            received_time: Optional monotonic timestamp of receipt. Defaults to time_fn().

        Returns:
            ShadowComparisonRecord reflecting MATCH, MISMATCH, PENDING, DUPLICATE, or INVALID.
        """
        now = received_time if received_time is not None else self._time_fn()
        self._metrics.total_rest_ingested += 1

        # 1. Structural Validation
        err = self._validate_candle(candle, CandleSource.REST)
        if err is not None:
            self._metrics.invalid_rest_count += 1
            record = ShadowComparisonRecord(
                candle_key=(candle.symbol if hasattr(candle, "symbol") else "", candle.timeframe if hasattr(candle, "timeframe") else "", getattr(candle, "open_time", 0)),
                symbol=getattr(candle, "symbol", ""),
                timeframe=getattr(candle, "timeframe", ""),
                open_time=getattr(candle, "open_time", 0),
                status=ShadowComparisonStatus.INVALID,
                rest_candle=candle if isinstance(candle, Candle) else None,
                rest_received_time=now,
                evaluated_time=now,
                reason=f"REST validation failed: {err}",
            )
            self._history.append(record)
            return record

        key = (candle.symbol, candle.timeframe, candle.open_time)

        # 2. Deduplication check
        if self._track_seen_and_deduplicate(key, CandleSource.REST, now):
            self._metrics.duplicate_rest_count += 1
            record = ShadowComparisonRecord(
                candle_key=key,
                symbol=candle.symbol,
                timeframe=candle.timeframe,
                open_time=candle.open_time,
                status=ShadowComparisonStatus.DUPLICATE,
                rest_candle=candle,
                rest_received_time=now,
                evaluated_time=now,
                reason=f"Duplicate REST candle received for {candle.symbol} {candle.timeframe} at open_time {candle.open_time}.",
            )
            self._history.append(record)
            return record

        # 3. Check if WebSocket counterpart is already waiting
        if key in self._pending_ws:
            ws_candle, ws_recv = self._pending_ws.pop(key)
            return self._compare_candles(
                rest_candle=candle,
                ws_candle=ws_candle,
                rest_recv=now,
                ws_recv=ws_recv,
                key=key,
            )

        # 4. Check pending buffer capacity before staging
        if len(self._pending_rest) >= self._config.max_pending_candles:
            self._evict_oldest_pending(CandleSource.REST)

        # 5. Stage in pending buffer waiting for WS counterpart
        self._pending_rest[key] = (candle, now)
        return ShadowComparisonRecord(
            candle_key=key,
            symbol=candle.symbol,
            timeframe=candle.timeframe,
            open_time=candle.open_time,
            status=ShadowComparisonStatus.PENDING,
            rest_candle=candle,
            rest_received_time=now,
            evaluated_time=now,
            reason="Awaiting WebSocket counterpart arrival.",
        )

    def ingest_ws_candle(
        self, candle: Candle, received_time: float | None = None
    ) -> ShadowComparisonRecord:
        """Ingest a closed candle from the WebSocket supervisor pipeline.

        Args:
            candle: Validated Candle instance from WebSocket.
            received_time: Optional monotonic timestamp of receipt. Defaults to time_fn().

        Returns:
            ShadowComparisonRecord reflecting MATCH, MISMATCH, PENDING, DUPLICATE, or INVALID.
        """
        now = received_time if received_time is not None else self._time_fn()
        self._metrics.total_ws_ingested += 1

        # 1. Structural Validation
        err = self._validate_candle(candle, CandleSource.WEBSOCKET)
        if err is not None:
            self._metrics.invalid_ws_count += 1
            record = ShadowComparisonRecord(
                candle_key=(candle.symbol if hasattr(candle, "symbol") else "", candle.timeframe if hasattr(candle, "timeframe") else "", getattr(candle, "open_time", 0)),
                symbol=getattr(candle, "symbol", ""),
                timeframe=getattr(candle, "timeframe", ""),
                open_time=getattr(candle, "open_time", 0),
                status=ShadowComparisonStatus.INVALID,
                ws_candle=candle if isinstance(candle, Candle) else None,
                ws_received_time=now,
                evaluated_time=now,
                reason=f"WebSocket validation failed: {err}",
            )
            self._history.append(record)
            return record

        key = (candle.symbol, candle.timeframe, candle.open_time)

        # 2. Deduplication check
        if self._track_seen_and_deduplicate(key, CandleSource.WEBSOCKET, now):
            self._metrics.duplicate_ws_count += 1
            record = ShadowComparisonRecord(
                candle_key=key,
                symbol=candle.symbol,
                timeframe=candle.timeframe,
                open_time=candle.open_time,
                status=ShadowComparisonStatus.DUPLICATE,
                ws_candle=candle,
                ws_received_time=now,
                evaluated_time=now,
                reason=f"Duplicate WebSocket candle received for {candle.symbol} {candle.timeframe} at open_time {candle.open_time}.",
            )
            self._history.append(record)
            return record

        # 3. Check if REST counterpart is already waiting
        if key in self._pending_rest:
            rest_candle, rest_recv = self._pending_rest.pop(key)
            return self._compare_candles(
                rest_candle=rest_candle,
                ws_candle=candle,
                rest_recv=rest_recv,
                ws_recv=now,
                key=key,
            )

        # 4. Check pending buffer capacity before staging
        if len(self._pending_ws) >= self._config.max_pending_candles:
            self._evict_oldest_pending(CandleSource.WEBSOCKET)

        # 5. Stage in pending buffer waiting for REST counterpart
        self._pending_ws[key] = (candle, now)
        return ShadowComparisonRecord(
            candle_key=key,
            symbol=candle.symbol,
            timeframe=candle.timeframe,
            open_time=candle.open_time,
            status=ShadowComparisonStatus.PENDING,
            ws_candle=candle,
            ws_received_time=now,
            evaluated_time=now,
            reason="Awaiting REST counterpart arrival.",
        )

    # --------------------------------------------------------------------------
    # Pending Reconciliation & Timeout Expiration
    # --------------------------------------------------------------------------

    def reconcile_pending(self, current_time: float | None = None) -> list[ShadowComparisonRecord]:
        """Scan pending buffers and transition expired candles to MISSING_REST or MISSING_WEBSOCKET.

        Args:
            current_time: Optional reference monotonic timestamp. Defaults to time_fn().

        Returns:
            List of newly finalized ShadowComparisonRecord instances.
        """
        now = current_time if current_time is not None else self._time_fn()
        finalized: list[ShadowComparisonRecord] = []
        timeout = self._config.pending_timeout_seconds

        # 1. Check expired REST candles waiting for WS
        expired_rest_keys = [
            k for k, (_, recv_time) in self._pending_rest.items() if (now - recv_time) >= timeout
        ]
        for key in expired_rest_keys:
            candle, recv_time = self._pending_rest.pop(key)
            self._metrics.missing_ws_count += 1
            record = ShadowComparisonRecord(
                candle_key=key,
                symbol=candle.symbol,
                timeframe=candle.timeframe,
                open_time=candle.open_time,
                status=ShadowComparisonStatus.MISSING_WEBSOCKET,
                rest_candle=candle,
                ws_candle=None,
                rest_received_time=recv_time,
                ws_received_time=None,
                evaluated_time=now,
                reason=f"WebSocket counterpart failed to arrive within {timeout:.1f}s pending timeout window.",
            )
            self._history.append(record)
            finalized.append(record)

        # 2. Check expired WS candles waiting for REST
        expired_ws_keys = [
            k for k, (_, recv_time) in self._pending_ws.items() if (now - recv_time) >= timeout
        ]
        for key in expired_ws_keys:
            candle, recv_time = self._pending_ws.pop(key)
            self._metrics.missing_rest_count += 1
            record = ShadowComparisonRecord(
                candle_key=key,
                symbol=candle.symbol,
                timeframe=candle.timeframe,
                open_time=candle.open_time,
                status=ShadowComparisonStatus.MISSING_REST,
                rest_candle=None,
                ws_candle=candle,
                rest_received_time=None,
                ws_received_time=recv_time,
                evaluated_time=now,
                reason=f"REST counterpart failed to arrive within {timeout:.1f}s pending timeout window.",
            )
            self._history.append(record)
            finalized.append(record)

        return finalized

    # --------------------------------------------------------------------------
    # Queries & State Management
    # --------------------------------------------------------------------------

    def get_history(self, limit: int | None = None) -> list[ShadowComparisonRecord]:
        """Return a copy of resolved comparison records in chronological evaluation order."""
        if limit is None or limit >= len(self._history):
            return list(self._history)
        return list(self._history)[-limit:]

    def reset(self) -> None:
        """Reset all in-memory pending buffers, deduplication records, and metrics."""
        self._pending_rest.clear()
        self._pending_ws.clear()
        self._seen_rest.clear()
        self._seen_ws.clear()
        self._history.clear()
        self._metrics = ShadowMetrics()


# ==============================================================================
# Safe Shadow Mode Runner (Task 3)
# ==============================================================================

@dataclass(frozen=True)
class ShadowRunnerConfig:
    """Execution bounds and configuration for shadow comparison runner.

    Attributes:
        poll_interval_seconds: Polling interval between REST requests in seconds.
        max_candles: Maximum total resolved comparisons before auto-stopping. None for duration-only.
        max_duration_seconds: Maximum wall-clock execution duration before auto-stopping.
        pending_drain_timeout_seconds: Duration to wait during shutdown to let pending counterparts resolve.
    """

    poll_interval_seconds: float = 2.0
    max_candles: int | None = 10
    max_duration_seconds: float | None = 60.0
    pending_drain_timeout_seconds: float = 2.0

    def __post_init__(self) -> None:
        """Validate runner parameters."""
        if (
            isinstance(self.poll_interval_seconds, bool)
            or not isinstance(self.poll_interval_seconds, (int, float))
            or self.poll_interval_seconds <= 0
        ):
            raise WebSocketValidationError(
                f"poll_interval_seconds must be a positive number, got {self.poll_interval_seconds!r}."
            )
        if self.max_candles is not None:
            if (
                isinstance(self.max_candles, bool)
                or not isinstance(self.max_candles, int)
                or self.max_candles <= 0
            ):
                raise WebSocketValidationError(
                    f"max_candles must be a positive integer, got {self.max_candles!r}."
                )
        if self.max_duration_seconds is not None:
            if (
                isinstance(self.max_duration_seconds, bool)
                or not isinstance(self.max_duration_seconds, (int, float))
                or self.max_duration_seconds <= 0
            ):
                raise WebSocketValidationError(
                    f"max_duration_seconds must be a positive number, got {self.max_duration_seconds!r}."
                )


class ShadowModeRunner:
    """Safe, non-invasive orchestrator running REST and WebSocket feeds into ShadowComparator.

    Safety & Boundary Rules:
    - Never modifies trading strategy, indicators, or risk thresholds.
    - Operates strictly on unauthenticated public endpoints or injected mocks/fakes.
    - Strictly bounded in both candle count and wall-clock duration.
    - Zero persistence: does NOT touch SQLite forward_tracking.db or send Telegram alerts.
    - Clean shutdown: closes WebSocket connection, cancels poller tasks, and drains pending buffers.
    """

    def __init__(
        self,
        symbols: Sequence[str] | None = None,
        timeframe: str | None = None,
        ws_supervisor: WebSocketSupervisor | None = None,
        rest_client: CandlestickClient | None = None,
        comparator: ShadowComparator | None = None,
        config: ShadowRunnerConfig | None = None,
        sleep_fn: Callable[[float], Any] | None = None,
        time_fn: Callable[[], float] | None = None,
    ) -> None:
        """Initialize shadow runner.

        Args:
            symbols: List of trading pair symbols (e.g. ['BTCUSDT']). Defaults to AppConfig.default_symbols.
            timeframe: Candlestick timeframe (e.g. '1h'). Defaults to AppConfig.default_interval.
            ws_supervisor: Attached or injected WebSocketSupervisor.
            rest_client: Attached or injected CandlestickClient (or mock).
            comparator: Attached ShadowComparator instance.
            config: Optional ShadowRunnerConfig settings.
            sleep_fn: Injected async sleep function (defaults to asyncio.sleep).
            time_fn: Injected monotonic clock function (defaults to time.monotonic).
        """
        app_cfg = AppConfig()
        raw_symbols = symbols if symbols is not None else app_cfg.default_symbols
        if not raw_symbols:
            raise WebSocketValidationError("ShadowModeRunner requires at least one symbol.")

        self._symbols = tuple(validate_symbol(s) for s in raw_symbols)
        tf = timeframe if timeframe is not None else app_cfg.default_interval
        self._timeframe = validate_timeframe(tf)

        self._config = config or ShadowRunnerConfig()
        self._comparator = comparator or ShadowComparator()
        self._sleep_fn = sleep_fn or asyncio.sleep
        self._time_fn = time_fn or time.monotonic

        # Dependencies
        self._rest_client = rest_client
        self._ws_supervisor = ws_supervisor or WebSocketSupervisor(
            subscriptions=[(s, self._timeframe) for s in self._symbols]
        )

        # Lifecycle tracking
        self._is_running = False
        self._stop_event = asyncio.Event()
        self._rest_task: asyncio.Task[None] | None = None
        self._ws_task: asyncio.Task[None] | None = None
        self._reconcile_task: asyncio.Task[None] | None = None

        # Track latest REST candle open_time seen per symbol to avoid redundant ingestion
        self._latest_rest_open_times: dict[str, int] = {s: 0 for s in self._symbols}

    # --------------------------------------------------------------------------
    # Properties
    # --------------------------------------------------------------------------

    @property
    def is_running(self) -> bool:
        """True if runner background tasks are actively polling and ingesting."""
        return self._is_running

    @property
    def comparator(self) -> ShadowComparator:
        """Attached ShadowComparator instance."""
        return self._comparator

    @property
    def metrics(self) -> ShadowMetrics:
        """Live comparison metrics."""
        return self._comparator.metrics

    @property
    def supervisor(self) -> WebSocketSupervisor:
        """Attached WebSocketSupervisor instance."""
        return self._ws_supervisor

    # --------------------------------------------------------------------------
    # Background Feeds
    # --------------------------------------------------------------------------

    async def _poll_rest_feed(self) -> None:
        """Periodically poll REST client for newly closed candles across configured symbols."""
        while self._is_running and not self._stop_event.is_set():
            for symbol in self._symbols:
                try:
                    # Run synchronous REST call in thread pool to prevent blocking event loop
                    candles = await self._fetch_rest_candles(symbol, self._timeframe)
                    for c in candles:
                        if c.is_closed and c.open_time > self._latest_rest_open_times[symbol]:
                            self._latest_rest_open_times[symbol] = c.open_time
                            self._comparator.ingest_rest_candle(c)

                except Exception as exc:
                    logger.warning("Error polling REST candles for %s %s: %s", symbol, self._timeframe, exc)

            try:
                await self._sleep_fn(self._config.poll_interval_seconds)
            except asyncio.CancelledError:
                break

    async def _fetch_rest_candles(self, symbol: str, timeframe: str) -> list[Candle]:
        """Fetch closed candles using CandlestickClient or callable mock."""
        client = self._rest_client
        if client is None:
            # Instantiate on demand if None
            client = CandlestickClient()

        if hasattr(client, "get_candles"):
            # Check if get_candles is async or sync
            fn = client.get_candles
            if asyncio.iscoroutinefunction(fn):
                return await fn(symbol=symbol, timeframe=timeframe, limit=5, closed_only=True)
            return await asyncio.to_thread(fn, symbol=symbol, timeframe=timeframe, limit=5, closed_only=True)

        if callable(client):
            if asyncio.iscoroutinefunction(client):
                res = await client(symbol=symbol, timeframe=timeframe)
            else:
                res = await asyncio.to_thread(client, symbol=symbol, timeframe=timeframe)
            return list(res) if isinstance(res, (list, tuple)) else []

        return []

    async def _listen_ws_feed(self) -> None:
        """Consume closed candles from WebSocketSupervisor queue and feed to comparator."""
        while self._is_running and not self._stop_event.is_set():
            try:
                candle = await self._ws_supervisor.get_candle(timeout=0.5)
                self._comparator.ingest_ws_candle(candle)
            except (asyncio.TimeoutError, TimeoutError):
                continue
            except (SupervisorClosedError, asyncio.CancelledError):
                break
            except Exception as exc:
                logger.warning("Error consuming WebSocket candle in shadow runner: %s", exc)

    async def _periodic_reconcile(self) -> None:
        """Periodically evaluate pending buffer timeouts."""
        while self._is_running and not self._stop_event.is_set():
            try:
                self._comparator.reconcile_pending()
                await self._sleep_fn(1.0)
            except asyncio.CancelledError:
                break

    # --------------------------------------------------------------------------
    # Lifecycle Control
    # --------------------------------------------------------------------------

    async def start(self) -> None:
        """Start the shadow comparison pipeline and background worker tasks."""
        if self._is_running:
            return

        self._is_running = True
        self._stop_event.clear()

        # Start WebSocket supervisor if not already running
        if not self._ws_supervisor.is_running:
            await self._ws_supervisor.start()

        self._rest_task = asyncio.create_task(self._poll_rest_feed(), name="ShadowRunner-REST")
        self._ws_task = asyncio.create_task(self._listen_ws_feed(), name="ShadowRunner-WS")
        self._reconcile_task = asyncio.create_task(self._periodic_reconcile(), name="ShadowRunner-Reconcile")

        # Yield to let tasks initialize
        await asyncio.sleep(0)
        logger.info(
            "ShadowModeRunner started for symbols %s on interval %s.",
            self._symbols,
            self._timeframe,
        )

    async def stop(self) -> None:
        """Gracefully stop runner, cancel background tasks, and drain pending queues."""
        if not self._is_running:
            return

        logger.info("Stopping ShadowModeRunner...")
        self._is_running = False
        self._stop_event.set()

        # Cancel background tasks
        for task in (self._rest_task, self._ws_task, self._reconcile_task):
            if task is not None and not task.done():
                task.cancel()
                try:
                    await task
                except (asyncio.CancelledError, Exception):
                    pass

        # Stop WebSocket supervisor
        try:
            await self._ws_supervisor.stop()
        except Exception as exc:
            logger.warning("Error stopping WebSocket supervisor in shadow runner: %s", exc)

        # Final pending drain & reconciliation
        self._comparator.reconcile_pending()

        logger.info("ShadowModeRunner stopped cleanly.")

    async def run_until_complete(self) -> ShadowMetrics:
        """Run shadow comparison loop until configured limits (max_candles or duration) are reached.

        Returns:
            Final ShadowMetrics summary container.
        """
        await self.start()
        start_time = self._time_fn()

        try:
            while self._is_running and not self._stop_event.is_set():
                elapsed = self._time_fn() - start_time

                # Check duration limit
                if (
                    self._config.max_duration_seconds is not None
                    and elapsed >= self._config.max_duration_seconds
                ):
                    logger.info("ShadowModeRunner reached max duration (%.2fs). Stopping.", elapsed)
                    break

                # Check candle count limit
                if (
                    self._config.max_candles is not None
                    and self._comparator.metrics.total_compared >= self._config.max_candles
                ):
                    logger.info(
                        "ShadowModeRunner reached max candle count (%d). Stopping.",
                        self._config.max_candles,
                    )
                    break

                await self._sleep_fn(0.1)

        finally:
            await self.stop()

        return self._comparator.metrics

    async def __aenter__(self) -> ShadowModeRunner:
        """Async context manager entry."""
        await self.start()
        return self

    async def __aexit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        """Async context manager exit."""
        await self.stop()
