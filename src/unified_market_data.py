"""Unified Market Data Provider and Bounded Candle Buffer Module (WS-9.2).

Provides a thread-safe, bounded unified market data provider that can serve
validated closed candlestick data from an in-memory WebSocket-fed buffer or
transparently fall back to the existing REST CandlestickClient.

Guarantees & Invariants:
1. Mandatory REST_ONLY Default: Production default remains REST_ONLY. WebSocket
   candidate integration is never started or activated by default.
2. Zero Production Side Effects: No database interaction, no file persistence,
   no background threads/tasks in constructors, and no live/paper orders.
3. Thread Safety: Buffer operations are protected by re-entrant locks (RLock).
   Network calls are NEVER executed while holding internal buffer locks.
4. Closed Candle Boundary: Only validated, confirmed closed candles (c.is_closed=True)
   are admitted into the buffer. Forming ticks are strictly rejected.
5. Exact Deduplication & Conflict Detection: Identical duplicate candles are
   safely ignored; conflicting candles (differing OHLCV at the same open_time)
   raise ConflictingCandleError.
6. Chronological Integrity: Out-of-order candles are rejected with OutOfOrderCandleError.
7. Freshness & Lookahead Protection: Serves from buffer only when the newest
   candle passes freshness checks and the reference-time cutoff is respected.
"""

from __future__ import annotations

from collections import deque
from collections.abc import Sequence
from dataclasses import dataclass
from enum import Enum
import logging
import math
import threading
import time
from typing import Any, Protocol, runtime_checkable

from src.candlestick import (
    Candle,
    CandlestickClient,
    validate_candle_limit,
    validate_timeframe,
)
from src.config import AppConfig
from src.freshness import check_candle_freshness
from src.market_data import (
    MarketDataError,
    ValidationError,
    validate_symbol,
)

logger = logging.getLogger(__name__)


# ==============================================================================
# Enumerations
# ==============================================================================

class MarketDataMode(str, Enum):
    """Operational mode for market data ingestion."""

    REST_ONLY = "REST_ONLY"
    WS_SHADOW = "WS_SHADOW"
    WS_PRIMARY_WITH_REST_FALLBACK = "WS_PRIMARY_WITH_REST_FALLBACK"


class FallbackReason(str, Enum):
    """Reason for routing candle request to REST fallback."""

    REST_ONLY_MODE = "REST_ONLY_MODE"
    WS_SHADOW_MODE = "WS_SHADOW_MODE"
    FORCE_REFRESH = "FORCE_REFRESH"
    SUPERVISOR_NOT_CONFIGURED = "SUPERVISOR_NOT_CONFIGURED"
    SUPERVISOR_NOT_STREAMING = "SUPERVISOR_NOT_STREAMING"
    STREAM_DEGRADED = "STREAM_DEGRADED"
    STREAM_UNRECONCILED = "STREAM_UNRECONCILED"
    BUFFER_EMPTY = "BUFFER_EMPTY"
    INSUFFICIENT_HISTORY = "INSUFFICIENT_HISTORY"
    STALE_DATA = "STALE_DATA"
    CLOCK_SKEW = "CLOCK_SKEW"
    CLOSED_ONLY_REQUIRED = "CLOSED_ONLY_REQUIRED"


# ==============================================================================
# Exceptions
# ==============================================================================

class UnifiedMarketDataError(MarketDataError):
    """Base exception for unified market data provider operations."""


class BufferIntegrityError(UnifiedMarketDataError):
    """Raised when candle buffer data violates integrity or continuity constraints."""


class ConflictingCandleError(BufferIntegrityError):
    """Raised when an incoming candle conflicts with an existing candle at the same timestamp."""


class OutOfOrderCandleError(BufferIntegrityError):
    """Raised when an incoming candle is chronologically older than the latest buffered candle."""


# ==============================================================================
# Provider Protocol Contract
# ==============================================================================

@runtime_checkable
class CandleDataProvider(Protocol):
    """Protocol defining the standard candlestick retrieval contract."""

    def get_candles(
        self,
        symbol: str,
        timeframe: str | None = None,
        limit: int | None = None,
        *,
        now_ms: int | None = None,
        closed_only: bool = False,
        use_cache: bool = True,
        force_refresh: bool = False,
    ) -> list[Candle]:
        """Fetch and validate candlestick data for a single trading pair and timeframe."""
        ...


# ==============================================================================
# Configuration & Metrics
# ==============================================================================

@dataclass(frozen=True)
class UnifiedMarketDataConfig:
    """Configuration settings for UnifiedMarketDataProvider."""

    mode: MarketDataMode = MarketDataMode.REST_ONLY
    max_buffer_capacity: int = 500
    max_age_seconds: float | None = None
    timeframe_aware_freshness: bool = True
    auto_seed_on_fallback: bool = True
    min_required_candles: int = 1

    def __post_init__(self) -> None:
        if (
            isinstance(self.max_buffer_capacity, bool)
            or not isinstance(self.max_buffer_capacity, int)
            or self.max_buffer_capacity < 1
        ):
            raise ValidationError(
                f"max_buffer_capacity must be an integer >= 1, got {self.max_buffer_capacity!r}."
            )
        if self.max_age_seconds is not None:
            if (
                isinstance(self.max_age_seconds, bool)
                or not isinstance(self.max_age_seconds, (int, float))
                or self.max_age_seconds <= 0
            ):
                raise ValidationError(
                    f"max_age_seconds must be a positive number, got {self.max_age_seconds!r}."
                )
        if (
            isinstance(self.min_required_candles, bool)
            or not isinstance(self.min_required_candles, int)
            or self.min_required_candles < 1
        ):
            raise ValidationError(
                f"min_required_candles must be an integer >= 1, got {self.min_required_candles!r}."
            )
        if not isinstance(self.mode, MarketDataMode):
            try:
                object.__setattr__(self, "mode", MarketDataMode(str(self.mode).strip().upper()))
            except (ValueError, KeyError) as exc:
                raise ValidationError(
                    f"Invalid MarketDataMode: {self.mode!r}. Supported: {[m.value for m in MarketDataMode]}."
                ) from exc


class UnifiedMarketDataMetrics:
    """Thread-safe telemetry metrics for UnifiedMarketDataProvider."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._total_requests: int = 0
        self._buffer_hits: int = 0
        self._rest_fallbacks: int = 0
        self._fallback_reasons: dict[str, int] = {}

    def record_request(self) -> None:
        with self._lock:
            self._total_requests += 1

    def record_buffer_hit(self) -> None:
        with self._lock:
            self._buffer_hits += 1

    def record_rest_fallback(self, reason: str | FallbackReason) -> None:
        key = reason.value if isinstance(reason, FallbackReason) else str(reason)
        with self._lock:
            self._rest_fallbacks += 1
            self._fallback_reasons[key] = self._fallback_reasons.get(key, 0) + 1

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {
                "total_requests": self._total_requests,
                "buffer_hits": self._buffer_hits,
                "rest_fallbacks": self._rest_fallbacks,
                "fallback_reasons": dict(self._fallback_reasons),
            }


# ==============================================================================
# Candle Comparison Helpers
# ==============================================================================

def are_candles_identical(c1: Candle, c2: Candle, tolerance: float = 1e-6) -> bool:
    """Determine whether two candles represent identical OHLCV data."""
    if c1.symbol != c2.symbol or c1.timeframe != c2.timeframe:
        return False
    if c1.open_time != c2.open_time or c1.close_time != c2.close_time:
        return False
    if c1.is_closed != c2.is_closed:
        return False
    for p1, p2 in (
        (c1.open_price, c2.open_price),
        (c1.high_price, c2.high_price),
        (c1.low_price, c2.low_price),
        (c1.close_price, c2.close_price),
        (c1.volume, c2.volume),
    ):
        if math.isnan(p1) or math.isnan(p2):
            return False
        if abs(p1 - p2) > tolerance:
            return False
    return True


# ==============================================================================
# Bounded Candle Buffer
# ==============================================================================

class BoundedCandleBuffer:
    """Thread-safe, bounded in-memory sliding candle buffer partitioned by (symbol, timeframe).

    Guarantees:
    - Thread-safe mutation and retrieval under RLock.
    - Strict closed-candle verification (is_closed == True).
    - Monotonic chronological ordering (newest appended to right).
    - Exact duplicate deduplication (returns False, no mutation).
    - Conflicting duplicate rejection (raises ConflictingCandleError).
    - Out-of-order arrival rejection (raises OutOfOrderCandleError).
    - Predictable FIFO capacity eviction at max_capacity boundary.
    - Returns isolated list copies so callers cannot mutate internal state.
    """

    def __init__(self, max_capacity: int = 500) -> None:
        if (
            isinstance(max_capacity, bool)
            or not isinstance(max_capacity, int)
            or max_capacity < 1
        ):
            raise ValidationError(
                f"max_capacity must be an integer >= 1, got {max_capacity!r}."
            )
        self._max_capacity: int = max_capacity
        self._lock = threading.RLock()
        self._streams: dict[tuple[str, str], deque[Candle]] = {}
        self._seen: dict[tuple[str, str], dict[int, Candle]] = {}

    @property
    def max_capacity(self) -> int:
        """Maximum allowable candle capacity per stream."""
        return self._max_capacity

    def add_candle(self, candle: Candle) -> bool:
        """Add a single validated closed candle to the stream buffer.

        Args:
            candle: Validated Candle instance with is_closed=True.

        Returns:
            True if candle was newly added, False if it was an exact duplicate.

        Raises:
            ValidationError: If input is not a Candle or contains non-finite values.
            BufferIntegrityError: If candle is forming (not closed).
            ConflictingCandleError: If candle open_time matches existing candle with different OHLCV.
            OutOfOrderCandleError: If candle open_time is earlier than the latest buffered candle.
        """
        if not isinstance(candle, Candle):
            raise ValidationError(f"Expected Candle instance, got {type(candle).__name__}.")
        if not candle.is_closed:
            raise BufferIntegrityError(
                f"Forming candle rejected for {candle.symbol}/{candle.timeframe}: "
                f"only confirmed closed candles may be added to buffer."
            )

        sym = validate_symbol(candle.symbol)
        tf = validate_timeframe(candle.timeframe)
        key = (sym, tf)

        with self._lock:
            if key not in self._streams:
                self._streams[key] = deque()
                self._seen[key] = {}

            stream = self._streams[key]
            seen = self._seen[key]

            # 1. Duplicate & Conflict Detection
            existing = seen.get(candle.open_time)
            if existing is not None:
                if are_candles_identical(existing, candle):
                    return False
                raise ConflictingCandleError(
                    f"Conflicting candle for {sym}/{tf} at open_time {candle.open_time}: "
                    f"existing OHLCV=({existing.open_price}, {existing.high_price}, {existing.low_price}, {existing.close_price}, {existing.volume}) "
                    f"vs incoming OHLCV=({candle.open_price}, {candle.high_price}, {candle.low_price}, {candle.close_price}, {candle.volume})."
                )

            # 2. Chronological Monotonicity Check
            if stream:
                latest = stream[-1]
                if candle.open_time < latest.open_time:
                    raise OutOfOrderCandleError(
                        f"Cannot append out-of-order candle for {sym}/{tf}: "
                        f"candle open_time {candle.open_time} < latest open_time {latest.open_time}."
                    )

            # 3. Capacity & Eviction
            if len(stream) >= self._max_capacity:
                evicted = stream.popleft()
                seen.pop(evicted.open_time, None)

            # 4. Append
            stream.append(candle)
            seen[candle.open_time] = candle
            return True

    def seed_candles(self, candles: Sequence[Candle]) -> int:
        """Seed the buffer with a sequence of validated closed candles.

        Used for deterministic historical initialization or REST backfill.
        Validates all candles, groups by stream, checks consistency, and merges
        in chronological order up to max_capacity.

        Args:
            candles: Sequence of validated closed Candle objects.

        Returns:
            Number of newly inserted candles across all streams.

        Raises:
            ValidationError: If any element is not a Candle or has invalid fields.
            BufferIntegrityError: If any candle is forming.
            ConflictingCandleError: If conflicting data is detected.
        """
        if not candles:
            return 0

        # Pre-validate all inputs before acquiring lock
        validated_candles: list[Candle] = []
        for c in candles:
            if not isinstance(c, Candle):
                raise ValidationError(f"Expected Candle instance, got {type(c).__name__}.")
            if not c.is_closed:
                raise BufferIntegrityError(
                    f"Forming candle rejected during seeding for {c.symbol}/{c.timeframe}."
                )
            validated_candles.append(c)

        # Group by stream
        grouped: dict[tuple[str, str], list[Candle]] = {}
        for c in validated_candles:
            sym = validate_symbol(c.symbol)
            tf = validate_timeframe(c.timeframe)
            grouped.setdefault((sym, tf), []).append(c)

        total_added = 0
        with self._lock:
            for key, incoming_list in grouped.items():
                if key not in self._streams:
                    self._streams[key] = deque()
                    self._seen[key] = {}

                stream = self._streams[key]
                seen = self._seen[key]

                # Sort incoming by open_time
                sorted_incoming = sorted(incoming_list, key=lambda c: c.open_time)

                # Check internal incoming consistency
                temp_seen: dict[int, Candle] = {}
                for c in sorted_incoming:
                    prev = temp_seen.get(c.open_time)
                    if prev is not None:
                        if not are_candles_identical(prev, c):
                            raise ConflictingCandleError(
                                f"Conflicting incoming candles in seed batch for {key[0]}/{key[1]} at {c.open_time}."
                            )
                    else:
                        temp_seen[c.open_time] = c

                # Merge with existing
                # Check conflicts with existing seen
                new_candles: list[Candle] = []
                for c in sorted_incoming:
                    exist = seen.get(c.open_time)
                    if exist is not None:
                        if not are_candles_identical(exist, c):
                            raise ConflictingCandleError(
                                f"Conflicting candle with existing buffer for {key[0]}/{key[1]} at {c.open_time}."
                            )
                    else:
                        new_candles.append(c)

                if not new_candles:
                    continue

                # Combine existing + new_candles, sort, and retain up to max_capacity
                all_candles = sorted(list(stream) + new_candles, key=lambda c: c.open_time)
                if len(all_candles) > self._max_capacity:
                    all_candles = all_candles[-self._max_capacity:]

                # Rebuild stream and seen map
                stream.clear()
                seen.clear()
                for c in all_candles:
                    stream.append(c)
                    seen[c.open_time] = c

                total_added += len(new_candles)

        return total_added

    def get_candles(
        self,
        symbol: str,
        timeframe: str,
        limit: int | None = None,
        *,
        reference_time_ms: int | None = None,
        closed_only: bool = True,
    ) -> list[Candle]:
        """Retrieve a chronological snapshot of eligible candles from the buffer.

        Args:
            symbol: Trading pair ticker symbol.
            timeframe: Candlestick interval.
            limit: Maximum count of candles to return.
            reference_time_ms: Optional cutoff timestamp (epoch ms). Only candles
                               with close_time <= reference_time_ms are returned.
            closed_only: If True, returns only confirmed closed candles.

        Returns:
            New list containing requested Candle instances in chronological order.
        """
        sym = validate_symbol(symbol)
        tf = validate_timeframe(timeframe)
        key = (sym, tf)

        if reference_time_ms is not None:
            if (
                isinstance(reference_time_ms, bool)
                or not isinstance(reference_time_ms, int)
                or reference_time_ms <= 0
            ):
                raise ValidationError(
                    f"reference_time_ms must be a positive integer, got {reference_time_ms!r}."
                )

        if limit is not None:
            validate_candle_limit(limit)

        with self._lock:
            stream = self._streams.get(key)
            if not stream:
                return []

            filtered: list[Candle] = []
            for c in stream:
                if closed_only and not c.is_closed:
                    continue
                if reference_time_ms is not None and c.close_time > reference_time_ms:
                    continue
                filtered.append(c)

            if limit is not None:
                filtered = filtered[-limit:]

            return filtered

    def get_latest_candle(self, symbol: str, timeframe: str) -> Candle | None:
        """Retrieve the newest candle in the buffer for symbol/timeframe, or None."""
        sym = validate_symbol(symbol)
        tf = validate_timeframe(timeframe)
        key = (sym, tf)
        with self._lock:
            stream = self._streams.get(key)
            if not stream:
                return None
            return stream[-1]

    def size(self, symbol: str, timeframe: str) -> int:
        """Return the current number of buffered candles for symbol/timeframe."""
        sym = validate_symbol(symbol)
        tf = validate_timeframe(timeframe)
        key = (sym, tf)
        with self._lock:
            stream = self._streams.get(key)
            return len(stream) if stream else 0

    def clear(self, symbol: str | None = None, timeframe: str | None = None) -> None:
        """Clear buffered candles for a specific stream or all streams."""
        with self._lock:
            if symbol is not None and timeframe is not None:
                sym = validate_symbol(symbol)
                tf = validate_timeframe(timeframe)
                key = (sym, tf)
                if key in self._streams:
                    self._streams[key].clear()
                    self._seen[key].clear()
            else:
                self._streams.clear()
                self._seen.clear()


# ==============================================================================
# Unified Market Data Provider
# ==============================================================================

class UnifiedMarketDataProvider:
    """Unified market data provider serving closed candles from in-memory WebSocket buffer

    or transparently falling back to the REST CandlestickClient.

    Safety & Operational Semantics:
    1. Matching Contract: Implements the exact get_candles() signature and semantics
       of CandlestickClient.
    2. Zero Lock on I/O: Buffer locks are released BEFORE any REST network call is initiated.
    3. Safe Fallback: Fallback occurs deterministically when the WebSocket supervisor
       is absent, not in STREAMING state, buffer is empty or insufficient, or newest
       candle fails freshness checks.
    4. Exception Propagation: REST network/transport exceptions propagate cleanly without
       silent fabrication of candles.
    5. Isolated Seeding: Successful REST fallback results can safely seed the in-memory
       buffer without mutating supervisor state or validator watermarks.
    """

    def __init__(
        self,
        rest_client: CandlestickClient,
        *,
        supervisor: Any | None = None,
        buffer: BoundedCandleBuffer | None = None,
        config: UnifiedMarketDataConfig | None = None,
        app_config: AppConfig | None = None,
        auto_seed_on_fallback: bool = True,
    ) -> None:
        """Initialize provider with validated dependencies.

        Args:
            rest_client: Required authoritative CandlestickClient for REST fallback.
            supervisor: Optional WebSocketSupervisor managing streaming lifecycle.
            buffer: Optional BoundedCandleBuffer instance.
            config: Optional UnifiedMarketDataConfig. Defaults to REST_ONLY mode.
            app_config: Optional AppConfig for resolving fallback parameters.
            auto_seed_on_fallback: If True, seeds closed REST fallback candles into buffer.
        """
        if not hasattr(rest_client, "get_candles") or not callable(rest_client.get_candles):
            raise ValidationError(
                f"rest_client must implement get_candles(), got {type(rest_client).__name__}."
            )
        self._rest_client: CandlestickClient = rest_client
        self._supervisor: Any | None = supervisor
        self._config: UnifiedMarketDataConfig = (
            config if config is not None else UnifiedMarketDataConfig()
        )
        self._app_config: AppConfig | None = app_config
        self._buffer: BoundedCandleBuffer = (
            buffer
            if buffer is not None
            else BoundedCandleBuffer(max_capacity=self._config.max_buffer_capacity)
        )
        self._metrics: UnifiedMarketDataMetrics = UnifiedMarketDataMetrics()
        self._auto_seed_on_fallback: bool = bool(auto_seed_on_fallback)

    @property
    def rest_client(self) -> CandlestickClient:
        """Injected REST candlestick client."""
        return self._rest_client

    @property
    def supervisor(self) -> Any | None:
        """Injected WebSocket supervisor or None."""
        return self._supervisor

    @property
    def buffer(self) -> BoundedCandleBuffer:
        """Bounded in-memory candle buffer."""
        return self._buffer

    @property
    def config(self) -> UnifiedMarketDataConfig:
        """Active configuration settings."""
        return self._config

    @property
    def mode(self) -> MarketDataMode:
        """Active operational mode."""
        return self._config.mode

    @property
    def metrics(self) -> dict[str, Any]:
        """Telemetry snapshot of requests, hits, and fallback counts."""
        return self._metrics.snapshot()

    def on_candle_received(self, candle: Candle) -> bool:
        """Callback to feed an incoming validated closed candle from WebSocket into the buffer."""
        return self._buffer.add_candle(candle)

    def seed_candles(self, candles: Sequence[Candle]) -> int:
        """Seed closed historical candles into the provider buffer."""
        return self._buffer.seed_candles(candles)

    def _is_supervisor_streaming(self) -> bool:
        """Determine whether the injected supervisor is active and in STREAMING state."""
        if self._supervisor is None:
            return False
        state = getattr(self._supervisor, "state", None)
        if state is None:
            return False
        state_str = state.value if hasattr(state, "value") else str(state)
        return state_str in ("STREAMING", "RUNNING")

    def _check_stream_health(self, symbol: str, timeframe: str) -> tuple[bool, FallbackReason | None]:
        """Check whether the supervisor and specific stream are healthy for streaming.

        Returns:
            Tuple of (is_healthy, fallback_reason). If healthy, fallback_reason is None.
        """
        if self._supervisor is None:
            return False, FallbackReason.SUPERVISOR_NOT_CONFIGURED

        state = getattr(self._supervisor, "state", None)
        if state is None:
            return False, FallbackReason.SUPERVISOR_NOT_STREAMING

        state_str = state.value if hasattr(state, "value") else str(state)
        if state_str not in ("STREAMING", "RUNNING", "DEGRADED"):
            return False, FallbackReason.SUPERVISOR_NOT_STREAMING

        # Stream-level reconciliation check
        if hasattr(self._supervisor, "stream_needs_reconciliation"):
            try:
                if self._supervisor.stream_needs_reconciliation(symbol, timeframe):
                    return False, FallbackReason.STREAM_UNRECONCILED
            except Exception:
                return False, FallbackReason.STREAM_UNRECONCILED

        # Stream-level lifecycle state check
        if hasattr(self._supervisor, "get_stream_info"):
            try:
                info = self._supervisor.get_stream_info(symbol, timeframe)
                if info is None:
                    return False, FallbackReason.STREAM_DEGRADED
                s_state = getattr(info, "state", None)
                s_state_str = s_state.value if hasattr(s_state, "value") else str(s_state)
                if s_state_str != "SUBSCRIBED":
                    return False, FallbackReason.STREAM_DEGRADED
                r_state = getattr(info, "reconciliation_state", None)
                if r_state is not None:
                    r_state_str = r_state.value if hasattr(r_state, "value") else str(r_state)
                    if r_state_str != "SYNCHRONIZED":
                        return False, FallbackReason.STREAM_UNRECONCILED
            except Exception:
                return False, FallbackReason.STREAM_DEGRADED
        elif state_str == "DEGRADED":
            # If supervisor state is DEGRADED and no per-stream info is available, fail safe
            return False, FallbackReason.STREAM_DEGRADED

        return True, None

    def get_candles(
        self,
        symbol: str,
        timeframe: str | None = None,
        limit: int | None = None,
        *,
        now_ms: int | None = None,
        closed_only: bool = False,
        use_cache: bool = True,
        force_refresh: bool = False,
    ) -> list[Candle]:
        """Fetch and validate candlestick data matching the CandlestickClient contract.

        Attempts to serve validated closed candles from the in-memory buffer when
        the WebSocket source is healthy, current, and has sufficient depth.
        Otherwise falls back deterministically to the REST client.

        Args:
            symbol: Trading pair ticker symbol (e.g. 'BTCUSDT').
            timeframe: Candlestick interval (e.g. '1h'). Defaults to config or '1h'.
            limit: Number of candles (1 to 1000). Defaults to config or 100.
            now_ms: Optional reference timestamp (epoch ms) for evaluating is_closed / cutoff.
            closed_only: If True, returns only confirmed closed candles.
            use_cache: Forwarded to REST client if fallback occurs.
            force_refresh: If True, bypasses buffer and cache, querying REST directly.

        Returns:
            List of validated Candle objects in chronological order.
        """
        valid_sym = validate_symbol(symbol)
        tf = (
            timeframe
            if timeframe is not None
            else (self._app_config.default_interval if self._app_config else "1h")
        )
        valid_tf = validate_timeframe(tf)
        lim = (
            limit
            if limit is not None
            else (self._app_config.default_candle_limit if self._app_config else 100)
        )
        valid_limit = validate_candle_limit(lim)

        if now_ms is not None:
            if (
                isinstance(now_ms, bool)
                or not isinstance(now_ms, int)
                or now_ms <= 0
            ):
                raise ValidationError(
                    f"now_ms must be a positive integer, got {now_ms!r}."
                )

        if not isinstance(closed_only, bool):
            raise ValidationError(
                f"closed_only must be a boolean, got {type(closed_only).__name__}."
            )

        self._metrics.record_request()

        # 1. Mode Gate: REST_ONLY and WS_SHADOW require REST authority
        if self._config.mode == MarketDataMode.REST_ONLY:
            self._metrics.record_rest_fallback(FallbackReason.REST_ONLY_MODE)
            return self._execute_rest_fallback(
                valid_sym, valid_tf, valid_limit, now_ms, closed_only, use_cache, force_refresh
            )

        if self._config.mode == MarketDataMode.WS_SHADOW:
            self._metrics.record_rest_fallback(FallbackReason.WS_SHADOW_MODE)
            return self._execute_rest_fallback(
                valid_sym, valid_tf, valid_limit, now_ms, closed_only, use_cache, force_refresh
            )

        # 2. Force Refresh Gate
        if force_refresh:
            self._metrics.record_rest_fallback(FallbackReason.FORCE_REFRESH)
            return self._execute_rest_fallback(
                valid_sym, valid_tf, valid_limit, now_ms, closed_only, use_cache, force_refresh
            )

        # 3. Forming Candle Gate (Buffer only stores closed candles)
        if not closed_only:
            self._metrics.record_rest_fallback(FallbackReason.CLOSED_ONLY_REQUIRED)
            return self._execute_rest_fallback(
                valid_sym, valid_tf, valid_limit, now_ms, closed_only, use_cache, force_refresh
            )

        # 4. Supervisor & Stream Health Gate
        is_healthy, health_reason = self._check_stream_health(valid_sym, valid_tf)
        if not is_healthy:
            self._metrics.record_rest_fallback(health_reason or FallbackReason.SUPERVISOR_NOT_STREAMING)
            return self._execute_rest_fallback(
                valid_sym, valid_tf, valid_limit, now_ms, closed_only, use_cache, force_refresh
            )

        # 5. Buffer Sufficiency & Freshness Gate (Evaluated under buffer lock)
        buffered_candles = self._buffer.get_candles(
            valid_sym,
            valid_tf,
            limit=valid_limit,
            reference_time_ms=now_ms,
            closed_only=True,
        )

        if not buffered_candles:
            self._metrics.record_rest_fallback(FallbackReason.BUFFER_EMPTY)
            return self._execute_rest_fallback(
                valid_sym, valid_tf, valid_limit, now_ms, closed_only, use_cache, force_refresh
            )

        # Ensure buffer contains enough history to satisfy requested limit
        required_depth = max(valid_limit, self._config.min_required_candles)
        if len(buffered_candles) < required_depth:
            self._metrics.record_rest_fallback(FallbackReason.INSUFFICIENT_HISTORY)
            return self._execute_rest_fallback(
                valid_sym, valid_tf, valid_limit, now_ms, closed_only, use_cache, force_refresh
            )

        # Freshness Check on newest buffered candle
        latest_candle = buffered_candles[-1]
        try:
            freshness_report = check_candle_freshness(
                latest_candle,
                max_age_seconds=self._config.max_age_seconds,
                reference_time_ms=now_ms,
                config=self._app_config,
                timeframe_aware=self._config.timeframe_aware_freshness,
            )
        except Exception as fresh_err:
            logger.warning("Freshness evaluation exception for %s/%s: %s", valid_sym, valid_tf, fresh_err)
            self._metrics.record_rest_fallback(FallbackReason.STALE_DATA)
            return self._execute_rest_fallback(
                valid_sym, valid_tf, valid_limit, now_ms, closed_only, use_cache, force_refresh
            )

        if not freshness_report.is_fresh:
            if freshness_report.age_seconds < 0:
                self._metrics.record_rest_fallback(FallbackReason.CLOCK_SKEW)
            else:
                self._metrics.record_rest_fallback(FallbackReason.STALE_DATA)
            return self._execute_rest_fallback(
                valid_sym, valid_tf, valid_limit, now_ms, closed_only, use_cache, force_refresh
            )

        # 6. All criteria passed: serve from buffer
        self._metrics.record_buffer_hit()
        return buffered_candles

    def _execute_rest_fallback(
        self,
        symbol: str,
        timeframe: str,
        limit: int,
        now_ms: int | None,
        closed_only: bool,
        use_cache: bool,
        force_refresh: bool,
    ) -> list[Candle]:
        """Execute REST retrieval without holding any internal buffer locks.

        If auto_seed_on_fallback is active and closed candles are retrieved,
        seeds them into the local buffer to warm up history.
        """
        rest_candles = self._rest_client.get_candles(
            symbol=symbol,
            timeframe=timeframe,
            limit=limit,
            now_ms=now_ms,
            closed_only=closed_only,
            use_cache=use_cache,
            force_refresh=force_refresh,
        )

        if self._auto_seed_on_fallback and rest_candles:
            closed_candidates = [c for c in rest_candles if c.is_closed]
            if closed_candidates:
                try:
                    self._buffer.seed_candles(closed_candidates)
                except Exception as seed_err:
                    logger.debug(
                        "Auto-seed into buffer skipped after REST fallback for %s/%s: %s",
                        symbol,
                        timeframe,
                        seed_err,
                    )

        return rest_candles

    def clear_cache(self) -> None:
        """Clear cached entries in underlying REST client if supported."""
        if hasattr(self._rest_client, "clear_cache"):
            self._rest_client.clear_cache()

    def close(self) -> None:
        """Cleanly close underlying REST resources if supported."""
        if hasattr(self._rest_client, "close"):
            self._rest_client.close()

    def __enter__(self) -> UnifiedMarketDataProvider:
        return self

    def __exit__(self, *args: Any) -> None:
        self.close()
