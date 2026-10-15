"""Candidate Scanner WebSocket Shadow Integration Module (WS-7).

Provides a strictly isolated, opt-in boundary enabling the candidate-scanning workflow
to receive WebSocket-derived closed candles for observational shadow evaluation
against the authoritative REST pipeline.

Guarantees & Safety Constraints:
1. Disabled by Default: Requires explicit `enabled=True` configuration opt-in.
2. REST Authoritative: WebSocket observations are strictly observational; WebSocket events
   NEVER trigger trades, modify portfolio state, send Telegram alerts, or alter forward_tracking.db.
3. Candidate Alignment & Evaluation: Evaluates candidate recommendations (BUY, SELL, HOLD)
   under aligned candle inputs and separates data discrepancies from candidate discrepancies.
4. Comprehensive Status Taxonomy: MATCH, CANDIDATE_MISMATCH, DATA_MISMATCH, MISSING_REST,
   MISSING_WEBSOCKET, INVALID_INPUT, PENDING, DUPLICATE, and NOT_COMPARABLE.
5. Strict Resource Bounds: Bounded history and pending evaluation buffers with deterministic
   FIFO capacity eviction.
6. Zero Production Scanner Contamination: Operates independently without importing `scanner_runner.py`
   or starting live background scanners.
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
    Candle,
    CandlestickClient,
    validate_symbol,
    validate_timeframe,
)
from src.config import AppConfig
from src.signals import (
    SIGNAL_BUY,
    SIGNAL_HOLD,
    SIGNAL_SELL,
    SUPPORTED_SIGNALS,
    SignalEngine,
    TradingSignal,
)
from src.websocket_client import WebSocketValidationError
from src.websocket_shadow import MismatchField
from src.websocket_supervisor import SupervisorClosedError, WebSocketSupervisor

logger = logging.getLogger(__name__)


# ==============================================================================
# Exceptions
# ==============================================================================

class CandidateShadowError(Exception):
    """Base exception for candidate shadow integration operations."""


class CandidateShadowDisabledError(CandidateShadowError):
    """Raised when attempting to execute candidate shadow operations while disabled."""


# ==============================================================================
# Enumerations
# ==============================================================================

class CandidateComparisonStatus(str, Enum):
    """Classification outcomes for candidate signal shadow comparisons."""

    MATCH = "MATCH"                                  # Both sides produced identical signal direction with matching inputs
    CANDIDATE_MISMATCH = "CANDIDATE_MISMATCH"        # Inputs aligned and valid, but generated conflicting candidate signals
    DATA_MISMATCH = "DATA_MISMATCH"                  # Underlying candles or inputs differed beyond configured tolerance
    MISSING_REST = "MISSING_REST"                    # WebSocket candidate produced, but REST counterpart failed to arrive
    MISSING_WEBSOCKET = "MISSING_WEBSOCKET"          # REST candidate produced, but WebSocket counterpart failed to arrive
    INVALID_INPUT = "INVALID_INPUT"                  # Ingested candle failed structural, OHLC, or closed-state validation
    PENDING = "PENDING"                              # One counterpart evaluated; waiting within timeout window
    DUPLICATE = "DUPLICATE"                          # Repeated observation of an already-evaluated candle close time
    NOT_COMPARABLE = "NOT_COMPARABLE"                # Insufficient history or asymmetric data preventing valid comparison


class CandidateSource(str, Enum):
    """Origin pipeline for a candidate evaluation."""

    REST = "REST"
    WEBSOCKET = "WEBSOCKET"


# ==============================================================================
# Data Structures
# ==============================================================================

@dataclass(frozen=True)
class CandidateEvaluation:
    """Immutable representation of a candidate recommendation generated from a market feed.

    Attributes:
        source: CandidateSource (REST or WEBSOCKET).
        symbol: Trading pair symbol (e.g. 'BTCUSDT').
        timeframe: Candle interval (e.g. '1h').
        candle: The specific closed Candle that triggered this candidate evaluation.
        signal: Generated recommendation (BUY, SELL, or HOLD).
        rationale: Deterministic strategy explanation from SignalEngine.
        indicators: Read-only snapshot of indicator values at evaluation time.
        history_len: Number of candles available in the rolling history at evaluation time.
        received_time: Monotonic clock timestamp when the triggering candle was ingested.
    """

    source: CandidateSource
    symbol: str
    timeframe: str
    candle: Candle
    signal: str
    rationale: str
    indicators: dict[str, Any]
    history_len: int
    received_time: float = field(default_factory=time.monotonic)

    def __post_init__(self) -> None:
        """Validate candidate fields."""
        if self.signal not in SUPPORTED_SIGNALS:
            raise ValueError(f"Invalid candidate signal {self.signal!r}; expected one of {SUPPORTED_SIGNALS}.")


@dataclass(frozen=True)
class CandidateComparisonRecord:
    """Immutable audit record representing the outcome of comparing REST vs WebSocket candidates.

    Attributes:
        key: Unique identity tuple (symbol, timeframe, open_time).
        symbol: Trading pair symbol.
        timeframe: Candlestick interval.
        open_time: Candle start epoch ms.
        close_time: Candle close epoch ms.
        status: CandidateComparisonStatus classification.
        rest_candidate: Associated CandidateEvaluation from REST pipeline, if available.
        ws_candidate: Associated CandidateEvaluation from WebSocket pipeline, if available.
        rest_signal: REST signal direction (BUY, SELL, HOLD), or None.
        ws_signal: WebSocket signal direction (BUY, SELL, HOLD), or None.
        signals_match: True if both candidates generated identical signal direction.
        data_matched: True if underlying input candles agreed within numerical tolerance.
        latency_ms: Counterpart arrival latency in ms (ws_received - rest_received).
        mismatch_fields: Discrepant candle fields if data differed.
        mismatched_indicators: List of indicator names where values differed.
        evaluated_time: Monotonic clock timestamp when record was finalized.
        reason: Diagnostic explanation of the outcome.
    """

    key: tuple[str, str, int]
    symbol: str
    timeframe: str
    open_time: int
    close_time: int
    status: CandidateComparisonStatus
    rest_candidate: CandidateEvaluation | None = None
    ws_candidate: CandidateEvaluation | None = None
    rest_signal: str | None = None
    ws_signal: str | None = None
    signals_match: bool = False
    data_matched: bool = False
    latency_ms: float | None = None
    mismatch_fields: tuple[MismatchField, ...] = field(default_factory=tuple)
    mismatched_indicators: tuple[str, ...] = field(default_factory=tuple)
    evaluated_time: float = field(default_factory=time.monotonic)
    reason: str = ""

    def to_dict(self) -> dict[str, Any]:
        """Convert comparison record to dictionary."""
        return {
            "key": f"{self.symbol}_{self.timeframe}_{self.open_time}",
            "symbol": self.symbol,
            "timeframe": self.timeframe,
            "open_time": self.open_time,
            "close_time": self.close_time,
            "status": self.status.value,
            "rest_signal": self.rest_signal,
            "ws_signal": self.ws_signal,
            "signals_match": self.signals_match,
            "data_matched": self.data_matched,
            "latency_ms": round(self.latency_ms, 2) if self.latency_ms is not None else None,
            "mismatch_fields": [m.field_name for m in self.mismatch_fields],
            "mismatched_indicators": list(self.mismatched_indicators),
            "reason": self.reason,
        }


# ==============================================================================
# Metrics Container
# ==============================================================================

@dataclass
class CandidateShadowMetrics:
    """Bounded aggregate metrics for candidate shadow comparisons."""

    total_rest_evaluated: int = 0
    total_ws_evaluated: int = 0
    total_comparisons_resolved: int = 0
    match_count: int = 0
    candidate_mismatch_count: int = 0
    data_mismatch_count: int = 0
    missing_rest_count: int = 0
    missing_ws_count: int = 0
    not_comparable_count: int = 0
    invalid_input_count: int = 0
    duplicate_count: int = 0
    evicted_pending_count: int = 0

    # Latency tracking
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
    def candidate_concordance_pct(self) -> float:
        """Percentage of comparable candidates that produced matching signal directions."""
        comparable_count = self.match_count + self.candidate_mismatch_count
        if comparable_count == 0:
            return 100.0
        return (self.match_count / comparable_count) * 100.0

    def to_dict(self) -> dict[str, Any]:
        """Convert metrics to dictionary."""
        return {
            "total_rest_evaluated": self.total_rest_evaluated,
            "total_ws_evaluated": self.total_ws_evaluated,
            "total_comparisons_resolved": self.total_comparisons_resolved,
            "match_count": self.match_count,
            "candidate_mismatch_count": self.candidate_mismatch_count,
            "data_mismatch_count": self.data_mismatch_count,
            "candidate_concordance_pct": round(self.candidate_concordance_pct, 2),
            "missing_rest_count": self.missing_rest_count,
            "missing_ws_count": self.missing_ws_count,
            "not_comparable_count": self.not_comparable_count,
            "invalid_input_count": self.invalid_input_count,
            "duplicate_count": self.duplicate_count,
            "evicted_pending_count": self.evicted_pending_count,
            "min_latency_ms": round(self.min_latency_ms, 2) if self.min_latency_ms is not None else None,
            "max_latency_ms": round(self.max_latency_ms, 2) if self.max_latency_ms is not None else None,
            "avg_latency_ms": round(self.avg_latency_ms, 2) if self.avg_latency_ms is not None else None,
        }

    def format_summary(self) -> str:
        """Format an ASCII report summary of candidate shadow metrics."""
        comparable_count = self.match_count + self.candidate_mismatch_count
        lines = [
            "==================================================================",
            "             CANDIDATE SHADOW INTEGRATION SUMMARY                 ",
            "==================================================================",
            f" Total REST Candidates Evaluated : {self.total_rest_evaluated}",
            f" Total WS Candidates Evaluated   : {self.total_ws_evaluated}",
            f" Total Comparisons Resolved      : {self.total_comparisons_resolved}",
            "------------------------------------------------------------------",
            f" Exact Candidate Matches (MATCH) : {self.match_count}",
            f" Candidate Direction Mismatches  : {self.candidate_mismatch_count}",
            f" Comparable Concordance Rate     : {self.candidate_concordance_pct:.2f}% ({self.match_count}/{comparable_count})",
            f" Input Data Mismatches           : {self.data_mismatch_count}",
            f" Not Comparable (Asymmetric/Len) : {self.not_comparable_count}",
            f" Missing in REST (Timeout)       : {self.missing_rest_count}",
            f" Missing in WS (Timeout)         : {self.missing_ws_count}",
            f" Pending Evictions (Overflow)    : {self.evicted_pending_count}",
            f" Duplicates Suppressed           : {self.duplicate_count}",
            f" Invalid Inputs Rejected         : {self.invalid_input_count}",
            "------------------------------------------------------------------",
            " Arrival Latency (WS - REST):",
        ]
        if self.avg_latency_ms is not None:
            lines.append(f"   - Min Latency (ms)            : {self.min_latency_ms:.2f} ms")
            lines.append(f"   - Max Latency (ms)            : {self.max_latency_ms:.2f} ms")
            lines.append(f"   - Avg Latency (ms)            : {self.avg_latency_ms:.2f} ms")
        else:
            lines.append("   - Latency Data                : N/A (no counterparts compared)")
        lines.append("==================================================================")
        return "\n".join(lines)


# ==============================================================================
# Configuration
# ==============================================================================

@dataclass(frozen=True)
class CandidateShadowConfig:
    """Configuration container for candidate shadow integration.

    Attributes:
        enabled: Explicit opt-in flag. Strictly False (disabled) by default.
        symbols: Trading pairs to evaluate.
        timeframe: Candle interval for evaluations.
        candle_history_limit: Number of rolling historical candles to retain for indicator calculations.
        min_required_history: Minimum candles required before generating a valid candidate comparison.
        pending_timeout_seconds: Duration in seconds to wait for counterpart before classifying as MISSING_*.
        price_rel_tol: Relative tolerance for underlying candle prices.
        price_abs_tol: Absolute tolerance for underlying candle prices.
        volume_rel_tol: Relative tolerance for underlying candle volume.
        volume_abs_tol: Absolute tolerance for underlying candle volume.
        max_pending_evaluations: Maximum unpartnered pending evaluations in memory.
        max_history_records: Maximum completed audit records in memory.
        poll_interval_seconds: Polling interval between REST requests in seconds.
        max_evaluations: Bounded count of comparisons before auto-stopping in runner.
        max_duration_seconds: Bounded duration before auto-stopping in runner.
    """

    enabled: bool = False
    symbols: tuple[str, ...] = ("BTCUSDT", "ETHUSDT")
    timeframe: str = "1h"
    candle_history_limit: int = 100
    min_required_history: int = 30
    pending_timeout_seconds: float = 60.0
    price_rel_tol: float = 1e-9
    price_abs_tol: float = 1e-9
    volume_rel_tol: float = 1e-7
    volume_abs_tol: float = 1e-7
    max_pending_evaluations: int = 1000
    max_history_records: int = 5000
    poll_interval_seconds: float = 2.0
    max_evaluations: int | None = 10
    max_duration_seconds: float | None = 60.0

    def __post_init__(self) -> None:
        """Validate configuration settings."""
        if not isinstance(self.enabled, bool):
            raise WebSocketValidationError(f"enabled must be a boolean, got {type(self.enabled).__name__}.")
        if self.candle_history_limit <= 0:
            raise WebSocketValidationError("candle_history_limit must be a positive integer.")
        if self.min_required_history <= 0:
            raise WebSocketValidationError("min_required_history must be a positive integer.")
        if self.pending_timeout_seconds <= 0:
            raise WebSocketValidationError("pending_timeout_seconds must be a positive number.")
        if self.max_pending_evaluations <= 0:
            raise WebSocketValidationError("max_pending_evaluations must be a positive integer.")
        if self.max_history_records <= 0:
            raise WebSocketValidationError("max_history_records must be a positive integer.")


# ==============================================================================
# Isolated Candidate Shadow Comparator
# ==============================================================================

class CandidateShadowComparator:
    """In-memory candidate signal comparison engine between REST and WebSocket pipelines.

    Guarantees:
    - Pure in-memory state; zero side effects on production scanner, SQLite, or Telegram.
    - Deterministic alignment by (symbol, interval, open_time).
    - Separation of underlying data discrepancies from candidate signal discrepancies.
    - Explicit tolerance-based candle verification before candidate comparison.
    - Bounded history and pending queues with deterministic FIFO eviction.
    - Injectable clock (time_fn) for deterministic zero-wait unit testing.
    """

    def __init__(
        self,
        config: CandidateShadowConfig | None = None,
        time_fn: Callable[[], float] | None = None,
    ) -> None:
        """Initialize candidate shadow comparator.

        Args:
            config: Optional CandidateShadowConfig settings.
            time_fn: Injectable monotonic clock function. Defaults to time.monotonic.
        """
        self._config = config or CandidateShadowConfig()
        self._time_fn = time_fn or time.monotonic

        # Pending evaluation buffers: key -> CandidateEvaluation
        self._pending_rest: OrderedDict[tuple[str, str, int], CandidateEvaluation] = OrderedDict()
        self._pending_ws: OrderedDict[tuple[str, str, int], CandidateEvaluation] = OrderedDict()

        # Bounded deduplication sets: (source, symbol, timeframe, open_time) -> received_time
        self._seen_evaluations: OrderedDict[tuple[CandidateSource, str, str, int], float] = OrderedDict()

        # Bounded audit history
        self._history: deque[CandidateComparisonRecord] = deque(maxlen=self._config.max_history_records)

        # Aggregate metrics
        self._metrics = CandidateShadowMetrics()

    # --------------------------------------------------------------------------
    # Properties
    # --------------------------------------------------------------------------

    @property
    def config(self) -> CandidateShadowConfig:
        """Configured comparator parameters."""
        return self._config

    @property
    def metrics(self) -> CandidateShadowMetrics:
        """Live comparison metrics."""
        return self._metrics

    @property
    def pending_rest_count(self) -> int:
        """Number of REST candidates waiting for WebSocket counterparts."""
        return len(self._pending_rest)

    @property
    def pending_ws_count(self) -> int:
        """Number of WebSocket candidates waiting for REST counterparts."""
        return len(self._pending_ws)

    # --------------------------------------------------------------------------
    # Validation & Candle Data Comparison
    # --------------------------------------------------------------------------

    def _validate_candidate(self, candidate: CandidateEvaluation) -> str | None:
        """Validate candidate and underlying candle structural integrity."""
        if not isinstance(candidate, CandidateEvaluation):
            return f"Expected CandidateEvaluation instance, got {type(candidate).__name__}."

        c = candidate.candle
        if not isinstance(c, Candle):
            return f"Candidate contains invalid candle type: {type(c).__name__}."

        if not c.is_closed:
            return "Candle is not confirmed closed (is_closed=False)."

        if c.open_time <= 0 or c.close_time <= 0 or c.close_time < c.open_time:
            return f"Invalid candle timestamps: open={c.open_time}, close={c.close_time}."

        for price_name in ("open_price", "high_price", "low_price", "close_price"):
            val = getattr(c, price_name)
            if not isinstance(val, (int, float)) or not math.isfinite(val) or val <= 0.0:
                return f"Invalid {price_name}: {val!r}."

        if not isinstance(c.volume, (int, float)) or not math.isfinite(c.volume) or c.volume < 0.0:
            return f"Invalid volume: {c.volume!r}."

        return None

    def _compare_underlying_candles(
        self, rest_c: Candle, ws_c: Candle
    ) -> tuple[bool, list[MismatchField]]:
        """Verify that underlying candles agree within configured tolerances."""
        mismatches: list[MismatchField] = []

        for fld in ("open_price", "high_price", "low_price", "close_price"):
            r_val = float(getattr(rest_c, fld))
            w_val = float(getattr(ws_c, fld))
            if not math.isclose(r_val, w_val, rel_tol=self._config.price_rel_tol, abs_tol=self._config.price_abs_tol):
                mismatches.append(
                    MismatchField(
                        field_name=fld,
                        rest_value=r_val,
                        ws_value=w_val,
                        abs_diff=abs(r_val - w_val),
                    )
                )

        r_vol = float(rest_c.volume)
        w_vol = float(ws_c.volume)
        if not math.isclose(r_vol, w_vol, rel_tol=self._config.volume_rel_tol, abs_tol=self._config.volume_abs_tol):
            mismatches.append(
                MismatchField(
                    field_name="volume",
                    rest_value=r_vol,
                    ws_value=w_vol,
                    abs_diff=abs(r_vol - w_vol),
                )
            )

        if rest_c.close_time != ws_c.close_time:
            mismatches.append(
                MismatchField(
                    field_name="close_time",
                    rest_value=rest_c.close_time,
                    ws_value=ws_c.close_time,
                )
            )

        return (len(mismatches) == 0, mismatches)

    def _compare_indicators(
        self, rest_ind: dict[str, Any], ws_ind: dict[str, Any]
    ) -> list[str]:
        """Identify any indicator names where values differ significantly."""
        mismatches: list[str] = []
        all_keys = set(rest_ind.keys()) | set(ws_ind.keys())
        for k in all_keys:
            r_val = rest_ind.get(k)
            w_val = ws_ind.get(k)
            if isinstance(r_val, (int, float)) and isinstance(w_val, (int, float)):
                if not math.isclose(float(r_val), float(w_val), rel_tol=1e-5, abs_tol=1e-5):
                    mismatches.append(k)
            elif r_val != w_val:
                mismatches.append(k)
        return mismatches

    def _evict_oldest_pending(self, source: CandidateSource) -> CandidateComparisonRecord:
        """Evict oldest unpartnered candidate when pending capacity is reached."""
        now = self._time_fn()
        self._metrics.evicted_pending_count += 1
        self._metrics.total_comparisons_resolved += 1

        if source == CandidateSource.REST:
            key, cand = self._pending_rest.popitem(last=False)
            self._metrics.missing_ws_count += 1
            record = CandidateComparisonRecord(
                key=key,
                symbol=cand.symbol,
                timeframe=cand.timeframe,
                open_time=cand.candle.open_time,
                close_time=cand.candle.close_time,
                status=CandidateComparisonStatus.MISSING_WEBSOCKET,
                rest_candidate=cand,
                ws_candidate=None,
                rest_signal=cand.signal,
                ws_signal=None,
                evaluated_time=now,
                reason="Evicted from pending REST candidate buffer due to capacity overflow before WS arrived.",
            )
        else:
            key, cand = self._pending_ws.popitem(last=False)
            self._metrics.missing_rest_count += 1
            record = CandidateComparisonRecord(
                key=key,
                symbol=cand.symbol,
                timeframe=cand.timeframe,
                open_time=cand.candle.open_time,
                close_time=cand.candle.close_time,
                status=CandidateComparisonStatus.MISSING_REST,
                rest_candidate=None,
                ws_candidate=cand,
                rest_signal=None,
                ws_signal=cand.signal,
                evaluated_time=now,
                reason="Evicted from pending WS candidate buffer due to capacity overflow before REST arrived.",
            )

        self._history.append(record)
        return record

    # --------------------------------------------------------------------------
    # Candidate Comparison Logic
    # --------------------------------------------------------------------------

    def _resolve_comparison(
        self,
        rest_cand: CandidateEvaluation,
        ws_cand: CandidateEvaluation,
        key: tuple[str, str, int],
    ) -> CandidateComparisonRecord:
        """Evaluate aligned REST and WebSocket candidates."""
        now = self._time_fn()
        self._metrics.total_comparisons_resolved += 1

        # Arrival latency (ws - rest) in ms
        lat_ms = (ws_cand.received_time - rest_cand.received_time) * 1000.0
        self._metrics.record_latency(lat_ms)

        # 1. Underlying data consistency check
        data_ok, data_mismatches = self._compare_underlying_candles(
            rest_cand.candle, ws_cand.candle
        )

        if not data_ok:
            self._metrics.data_mismatch_count += 1
            record = CandidateComparisonRecord(
                key=key,
                symbol=rest_cand.symbol,
                timeframe=rest_cand.timeframe,
                open_time=rest_cand.candle.open_time,
                close_time=rest_cand.candle.close_time,
                status=CandidateComparisonStatus.DATA_MISMATCH,
                rest_candidate=rest_cand,
                ws_candidate=ws_cand,
                rest_signal=rest_cand.signal,
                ws_signal=ws_cand.signal,
                signals_match=(rest_cand.signal == ws_cand.signal),
                data_matched=False,
                latency_ms=lat_ms,
                mismatch_fields=tuple(data_mismatches),
                evaluated_time=now,
                reason=f"Underlying candle data differed beyond tolerance across {len(data_mismatches)} field(s).",
            )
            self._history.append(record)
            return record

        # 2. Input completeness / comparability check
        min_hist = self._config.min_required_history
        if rest_cand.history_len < min_hist or ws_cand.history_len < min_hist:
            self._metrics.not_comparable_count += 1
            record = CandidateComparisonRecord(
                key=key,
                symbol=rest_cand.symbol,
                timeframe=rest_cand.timeframe,
                open_time=rest_cand.candle.open_time,
                close_time=rest_cand.candle.close_time,
                status=CandidateComparisonStatus.NOT_COMPARABLE,
                rest_candidate=rest_cand,
                ws_candidate=ws_cand,
                rest_signal=rest_cand.signal,
                ws_signal=ws_cand.signal,
                signals_match=(rest_cand.signal == ws_cand.signal),
                data_matched=True,
                latency_ms=lat_ms,
                evaluated_time=now,
                reason=f"Insufficient history for valid comparison: REST={rest_cand.history_len}, WS={ws_cand.history_len} (min={min_hist}).",
            )
            self._history.append(record)
            return record

        # 3. Strategy candidate signal comparison
        signals_match = (rest_cand.signal == ws_cand.signal)
        ind_mismatches = self._compare_indicators(rest_cand.indicators, ws_cand.indicators)

        if signals_match:
            self._metrics.match_count += 1
            record = CandidateComparisonRecord(
                key=key,
                symbol=rest_cand.symbol,
                timeframe=rest_cand.timeframe,
                open_time=rest_cand.candle.open_time,
                close_time=rest_cand.candle.close_time,
                status=CandidateComparisonStatus.MATCH,
                rest_candidate=rest_cand,
                ws_candidate=ws_cand,
                rest_signal=rest_cand.signal,
                ws_signal=ws_cand.signal,
                signals_match=True,
                data_matched=True,
                latency_ms=lat_ms,
                mismatched_indicators=tuple(ind_mismatches),
                evaluated_time=now,
                reason=f"Candidate signals agree on '{rest_cand.signal}'.",
            )
        else:
            self._metrics.candidate_mismatch_count += 1
            record = CandidateComparisonRecord(
                key=key,
                symbol=rest_cand.symbol,
                timeframe=rest_cand.timeframe,
                open_time=rest_cand.candle.open_time,
                close_time=rest_cand.candle.close_time,
                status=CandidateComparisonStatus.CANDIDATE_MISMATCH,
                rest_candidate=rest_cand,
                ws_candidate=ws_cand,
                rest_signal=rest_cand.signal,
                ws_signal=ws_cand.signal,
                signals_match=False,
                data_matched=True,
                latency_ms=lat_ms,
                mismatched_indicators=tuple(ind_mismatches),
                evaluated_time=now,
                reason=f"Candidate signal discrepancy: REST produced '{rest_cand.signal}', WS produced '{ws_cand.signal}'.",
            )

        self._history.append(record)
        return record

    # --------------------------------------------------------------------------
    # Public Ingestion API
    # --------------------------------------------------------------------------

    def ingest_candidate(self, candidate: CandidateEvaluation) -> CandidateComparisonRecord:
        """Ingest a candidate evaluation from either REST or WebSocket pipeline.

        Args:
            candidate: Validated CandidateEvaluation instance.

        Returns:
            CandidateComparisonRecord reflecting MATCH, MISMATCH, PENDING, DUPLICATE, or INVALID.
        """
        now = self._time_fn()
        source = candidate.source
        if source == CandidateSource.REST:
            self._metrics.total_rest_evaluated += 1
        else:
            self._metrics.total_ws_evaluated += 1

        # 1. Structural Validation
        err = self._validate_candidate(candidate)
        if err is not None:
            self._metrics.invalid_input_count += 1
            self._metrics.total_comparisons_resolved += 1
            record = CandidateComparisonRecord(
                key=(candidate.symbol, candidate.timeframe, getattr(candidate.candle, "open_time", 0)),
                symbol=candidate.symbol,
                timeframe=candidate.timeframe,
                open_time=getattr(candidate.candle, "open_time", 0),
                close_time=getattr(candidate.candle, "close_time", 0),
                status=CandidateComparisonStatus.INVALID_INPUT,
                rest_candidate=candidate if source == CandidateSource.REST else None,
                ws_candidate=candidate if source == CandidateSource.WEBSOCKET else None,
                evaluated_time=now,
                reason=f"Candidate validation failed: {err}",
            )
            self._history.append(record)
            return record

        key = (candidate.symbol, candidate.timeframe, candidate.candle.open_time)
        dedup_key = (source, candidate.symbol, candidate.timeframe, candidate.candle.open_time)

        # 2. Deduplication check
        if dedup_key in self._seen_evaluations:
            self._metrics.duplicate_count += 1
            record = CandidateComparisonRecord(
                key=key,
                symbol=candidate.symbol,
                timeframe=candidate.timeframe,
                open_time=candidate.candle.open_time,
                close_time=candidate.candle.close_time,
                status=CandidateComparisonStatus.DUPLICATE,
                rest_candidate=candidate if source == CandidateSource.REST else None,
                ws_candidate=candidate if source == CandidateSource.WEBSOCKET else None,
                rest_signal=candidate.signal if source == CandidateSource.REST else None,
                ws_signal=candidate.signal if source == CandidateSource.WEBSOCKET else None,
                evaluated_time=now,
                reason=f"Duplicate candidate observation from {source.value} for {candidate.symbol} {candidate.timeframe} at {candidate.candle.open_time}.",
            )
            self._history.append(record)
            return record

        self._seen_evaluations[dedup_key] = now
        if len(self._seen_evaluations) > self._config.max_history_records:
            self._seen_evaluations.popitem(last=False)

        # 3. Check if counterpart is already waiting
        if source == CandidateSource.REST:
            if key in self._pending_ws:
                ws_cand = self._pending_ws.pop(key)
                return self._resolve_comparison(rest_cand=candidate, ws_cand=ws_cand, key=key)

            # Check pending capacity
            if len(self._pending_rest) >= self._config.max_pending_evaluations:
                self._evict_oldest_pending(CandidateSource.REST)

            self._pending_rest[key] = candidate
            return CandidateComparisonRecord(
                key=key,
                symbol=candidate.symbol,
                timeframe=candidate.timeframe,
                open_time=candidate.candle.open_time,
                close_time=candidate.candle.close_time,
                status=CandidateComparisonStatus.PENDING,
                rest_candidate=candidate,
                ws_candidate=None,
                rest_signal=candidate.signal,
                ws_signal=None,
                evaluated_time=now,
                reason="Awaiting WebSocket candidate counterpart arrival.",
            )

        else:  # WEBSOCKET
            if key in self._pending_rest:
                rest_cand = self._pending_rest.pop(key)
                return self._resolve_comparison(rest_cand=rest_cand, ws_cand=candidate, key=key)

            # Check pending capacity
            if len(self._pending_ws) >= self._config.max_pending_evaluations:
                self._evict_oldest_pending(CandidateSource.WEBSOCKET)

            self._pending_ws[key] = candidate
            return CandidateComparisonRecord(
                key=key,
                symbol=candidate.symbol,
                timeframe=candidate.timeframe,
                open_time=candidate.candle.open_time,
                close_time=candidate.candle.close_time,
                status=CandidateComparisonStatus.PENDING,
                rest_candidate=None,
                ws_candidate=candidate,
                rest_signal=None,
                ws_signal=candidate.signal,
                evaluated_time=now,
                reason="Awaiting REST candidate counterpart arrival.",
            )

    # --------------------------------------------------------------------------
    # Pending Timeout Reconciliation
    # --------------------------------------------------------------------------

    def reconcile_pending(self, current_time: float | None = None) -> list[CandidateComparisonRecord]:
        """Scan pending candidate buffers and transition expired entries to MISSING_*."""
        now = current_time if current_time is not None else self._time_fn()
        finalized: list[CandidateComparisonRecord] = []
        timeout = self._config.pending_timeout_seconds

        # 1. Expired REST candidates waiting for WS
        expired_rest_keys = [
            k for k, cand in self._pending_rest.items() if (now - cand.received_time) >= timeout
        ]
        for k in expired_rest_keys:
            cand = self._pending_rest.pop(k)
            self._metrics.missing_ws_count += 1
            self._metrics.total_comparisons_resolved += 1
            record = CandidateComparisonRecord(
                key=k,
                symbol=cand.symbol,
                timeframe=cand.timeframe,
                open_time=cand.candle.open_time,
                close_time=cand.candle.close_time,
                status=CandidateComparisonStatus.MISSING_WEBSOCKET,
                rest_candidate=cand,
                ws_candidate=None,
                rest_signal=cand.signal,
                ws_signal=None,
                evaluated_time=now,
                reason=f"WebSocket candidate failed to arrive within {timeout:.1f}s pending timeout window.",
            )
            self._history.append(record)
            finalized.append(record)

        # 2. Expired WS candidates waiting for REST
        expired_ws_keys = [
            k for k, cand in self._pending_ws.items() if (now - cand.received_time) >= timeout
        ]
        for k in expired_ws_keys:
            cand = self._pending_ws.pop(k)
            self._metrics.missing_rest_count += 1
            self._metrics.total_comparisons_resolved += 1
            record = CandidateComparisonRecord(
                key=k,
                symbol=cand.symbol,
                timeframe=cand.timeframe,
                open_time=cand.candle.open_time,
                close_time=cand.candle.close_time,
                status=CandidateComparisonStatus.MISSING_REST,
                rest_candidate=None,
                ws_candidate=cand,
                rest_signal=None,
                ws_signal=cand.signal,
                evaluated_time=now,
                reason=f"REST candidate failed to arrive within {timeout:.1f}s pending timeout window.",
            )
            self._history.append(record)
            finalized.append(record)

        return finalized

    def get_history(self, limit: int | None = None) -> list[CandidateComparisonRecord]:
        """Return a copy of finalized comparison records in chronological evaluation order."""
        if limit is None or limit >= len(self._history):
            return list(self._history)
        return list(self._history)[-limit:]

    def reset(self) -> None:
        """Reset all in-memory buffers and metrics."""
        self._pending_rest.clear()
        self._pending_ws.clear()
        self._seen_evaluations.clear()
        self._history.clear()
        self._metrics = CandidateShadowMetrics()


# ==============================================================================
# Isolated Candidate Shadow Runner (Task 4)
# ==============================================================================

class CandidateShadowRunner:
    """Safe, optional orchestrator coordinating candidate evaluations across feeds.

    Safety & Boundary Rules:
    - Disabled by default: requires explicit config.enabled=True opt-in.
    - Observational only: candidate outputs are never routed to live trading or SQLite.
    - Zero interference with production scanner or forward_tracking.db.
    - Bounded execution by candle count and wall-clock duration.
    - Clean shutdown without dangling background tasks or open sockets.
    """

    def __init__(
        self,
        config: CandidateShadowConfig | None = None,
        signal_engine: SignalEngine | None = None,
        comparator: CandidateShadowComparator | None = None,
        ws_supervisor: WebSocketSupervisor | None = None,
        rest_client: CandlestickClient | None = None,
        sleep_fn: Callable[[float], Any] | None = None,
        time_fn: Callable[[], float] | None = None,
    ) -> None:
        """Initialize candidate shadow runner.

        Args:
            config: Optional CandidateShadowConfig settings. Defaults to disabled configuration.
            signal_engine: Injected SignalEngine instance. Defaults to SignalEngine().
            comparator: Injected CandidateShadowComparator. Defaults to new instance.
            ws_supervisor: Injected WebSocketSupervisor instance or mock.
            rest_client: Injected CandlestickClient instance or mock.
            sleep_fn: Injected async sleep function (defaults to asyncio.sleep).
            time_fn: Injected monotonic clock function (defaults to time.monotonic).
        """
        self._config = config or CandidateShadowConfig()
        self._signal_engine = signal_engine or SignalEngine()
        self._comparator = comparator or CandidateShadowComparator(config=self._config, time_fn=time_fn)
        self._sleep_fn = sleep_fn or asyncio.sleep
        self._time_fn = time_fn or time.monotonic

        self._symbols = tuple(validate_symbol(s) for s in self._config.symbols)
        self._timeframe = validate_timeframe(self._config.timeframe)

        # Rolling candle history per stream: (source, symbol, timeframe) -> list[Candle]
        self._candle_history: dict[tuple[CandidateSource, str, str], list[Candle]] = {
            (src, sym, self._timeframe): []
            for src in (CandidateSource.REST, CandidateSource.WEBSOCKET)
            for sym in self._symbols
        }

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

        # Track latest REST candle open_time seen per symbol
        self._latest_rest_open_times: dict[str, int] = {s: 0 for s in self._symbols}

    # --------------------------------------------------------------------------
    # Properties
    # --------------------------------------------------------------------------

    @property
    def is_enabled(self) -> bool:
        """True if integration is explicitly enabled in configuration."""
        return self._config.enabled

    @property
    def is_running(self) -> bool:
        """True if background runner tasks are active."""
        return self._is_running

    @property
    def comparator(self) -> CandidateShadowComparator:
        """Attached CandidateShadowComparator."""
        return self._comparator

    @property
    def metrics(self) -> CandidateShadowMetrics:
        """Live candidate comparison metrics."""
        return self._comparator.metrics

    @property
    def supervisor(self) -> WebSocketSupervisor:
        """Attached WebSocketSupervisor instance."""
        return self._ws_supervisor

    # --------------------------------------------------------------------------
    # Seed History & Candidate Generation
    # --------------------------------------------------------------------------

    def seed_history(
        self,
        source: CandidateSource,
        symbol: str,
        timeframe: str,
        candles: Sequence[Candle],
    ) -> None:
        """Seed rolling candle history with pre-existing closed candles without triggering evaluations."""
        key = (source, validate_symbol(symbol), validate_timeframe(timeframe))
        hist = self._candle_history.setdefault(key, [])
        for c in candles:
            if isinstance(c, Candle) and c.is_closed:
                hist.append(c)
        # Cap to limit
        if len(hist) > self._config.candle_history_limit:
            self._candle_history[key] = hist[-self._config.candle_history_limit:]

    def _process_candle_and_evaluate(
        self,
        source: CandidateSource,
        candle: Candle,
    ) -> CandidateComparisonRecord | None:
        """Append candle to rolling history, compute candidate signal, and ingest into comparator."""
        if not isinstance(candle, Candle) or not candle.is_closed:
            return None

        sym = candle.symbol
        tf = candle.timeframe
        key = (source, sym, tf)
        hist = self._candle_history.setdefault(key, [])

        # Prevent duplicate append to history
        if hist and hist[-1].open_time == candle.open_time:
            return None

        hist.append(candle)
        if len(hist) > self._config.candle_history_limit:
            self._candle_history[key] = hist[-self._config.candle_history_limit:]

        # Generate candidate signal via SignalEngine
        try:
            sig = self._signal_engine.generate_signal(
                self._candle_history[key],
                reference_time_ms=candle.close_time,
            )
            cand_eval = CandidateEvaluation(
                source=source,
                symbol=sym,
                timeframe=tf,
                candle=candle,
                signal=sig.signal,
                rationale=sig.rationale,
                indicators=dict(sig.indicators),
                history_len=len(self._candle_history[key]),
                received_time=self._time_fn(),
            )
            return self._comparator.ingest_candidate(cand_eval)
        except Exception as exc:
            logger.warning("Error generating candidate signal for %s %s (%s): %s", sym, tf, source.value, exc)
            return None

    # --------------------------------------------------------------------------
    # Background Feeds
    # --------------------------------------------------------------------------

    async def _poll_rest_feed(self) -> None:
        """Periodically poll REST client for newly closed candles."""
        while self._is_running and not self._stop_event.is_set():
            for symbol in self._symbols:
                try:
                    candles = await self._fetch_rest_candles(symbol, self._timeframe)
                    for c in candles:
                        if c.is_closed and c.open_time > self._latest_rest_open_times[symbol]:
                            self._latest_rest_open_times[symbol] = c.open_time
                            self._process_candle_and_evaluate(CandidateSource.REST, c)
                except Exception as exc:
                    logger.warning("Error polling REST in candidate shadow runner for %s: %s", symbol, exc)

            try:
                await self._sleep_fn(self._config.poll_interval_seconds)
            except asyncio.CancelledError:
                break

    async def _fetch_rest_candles(self, symbol: str, timeframe: str) -> list[Candle]:
        """Fetch closed candles from REST client or callable mock."""
        client = self._rest_client
        if client is None:
            client = CandlestickClient()

        if hasattr(client, "get_candles"):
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
        """Consume closed candles from WebSocket supervisor and evaluate candidates."""
        while self._is_running and not self._stop_event.is_set():
            try:
                candle = await self._ws_supervisor.get_candle(timeout=0.5)
                self._process_candle_and_evaluate(CandidateSource.WEBSOCKET, candle)
            except (asyncio.TimeoutError, TimeoutError):
                continue
            except (SupervisorClosedError, asyncio.CancelledError):
                break
            except Exception as exc:
                logger.warning("Error consuming WebSocket candle in candidate shadow runner: %s", exc)
                try:
                    await self._sleep_fn(0.1)
                except asyncio.CancelledError:
                    break

    async def _periodic_reconcile(self) -> None:
        """Periodically evaluate pending candidate timeouts."""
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
        """Start the candidate shadow integration runner.

        Raises:
            CandidateShadowDisabledError: If config.enabled is False.
        """
        # MANDATORY OPT-IN CHECK: Disabled by default!
        if not self._config.enabled:
            raise CandidateShadowDisabledError(
                "Candidate shadow integration is disabled by default. "
                "Set enabled=True in CandidateShadowConfig to explicitly opt in."
            )

        if self._is_running:
            return

        self._is_running = True
        self._stop_event.clear()

        # Start supervisor
        if not self._ws_supervisor.is_running:
            await self._ws_supervisor.start()

        self._rest_task = asyncio.create_task(self._poll_rest_feed(), name="CandidateShadow-REST")
        self._ws_task = asyncio.create_task(self._listen_ws_feed(), name="CandidateShadow-WS")
        self._reconcile_task = asyncio.create_task(self._periodic_reconcile(), name="CandidateShadow-Reconcile")

        await asyncio.sleep(0)
        logger.info(
            "CandidateShadowRunner started for %s on interval %s.",
            self._symbols,
            self._timeframe,
        )

    async def stop(self) -> None:
        """Gracefully stop runner, cancel background tasks, and drain pending buffers."""
        if not self._is_running:
            return

        logger.info("Stopping CandidateShadowRunner...")
        self._is_running = False
        self._stop_event.set()

        for task in (self._rest_task, self._ws_task, self._reconcile_task):
            if task is not None and not task.done():
                task.cancel()
                try:
                    await task
                except (asyncio.CancelledError, Exception):
                    pass

        try:
            await self._ws_supervisor.stop()
        except Exception as exc:
            logger.warning("Error stopping WebSocket supervisor in candidate shadow runner: %s", exc)

        # Final pending drain & reconciliation
        self._comparator.reconcile_pending()

        logger.info("CandidateShadowRunner stopped cleanly.")

    async def run_until_complete(self) -> CandidateShadowMetrics:
        """Execute candidate shadow evaluation loop until configured limits are reached.

        Returns:
            Final CandidateShadowMetrics summary container.
        """
        await self.start()
        start_time = self._time_fn()

        try:
            while self._is_running and not self._stop_event.is_set():
                elapsed = self._time_fn() - start_time

                if (
                    self._config.max_duration_seconds is not None
                    and elapsed >= self._config.max_duration_seconds
                ):
                    logger.info("CandidateShadowRunner reached max duration (%.2fs). Stopping.", elapsed)
                    break

                if (
                    self._config.max_evaluations is not None
                    and self._comparator.metrics.total_comparisons_resolved >= self._config.max_evaluations
                ):
                    logger.info(
                        "CandidateShadowRunner reached max comparisons (%d). Stopping.",
                        self._config.max_evaluations,
                    )
                    break

                await self._sleep_fn(0.1)

        finally:
            await self.stop()

        return self._comparator.metrics

    async def __aenter__(self) -> CandidateShadowRunner:
        """Async context manager entry."""
        await self.start()
        return self

    async def __aexit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        """Async context manager exit."""
        await self.stop()
