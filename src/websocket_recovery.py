"""Binance Spot WebSocket Gap Recovery & REST Backfill Module.

Provides safe, bounded recovery of missing closed kline candles using the
official public REST candlestick client. Fully isolated from production scanning,
strategy evaluation, and database persistence.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from enum import Enum
import logging
import math
from typing import Any, Callable

from src.candlestick import (
    Candle,
    CandlestickClient,
    MAX_CANDLE_LIMIT,
    TIMEFRAME_TO_MS,
    validate_timeframe,
)
from src.market_data import (
    MarketDataError,
    NetworkError,
    RateLimitError,
    SymbolNotFoundError,
    ValidationError,
    validate_symbol,
)
from src.websocket_client import (
    CandleEligibilityResult,
    CandleEligibilityStatus,
    ClosedCandleValidator,
    WebSocketKlineEvent,
    WebSocketMessageError,
    WebSocketValidationError,
    convert_kline_event_to_candle,
)

logger = logging.getLogger(__name__)


# ==============================================================================
# Recovery Status & Result Structures
# ==============================================================================

class GapRecoveryStatus(str, Enum):
    """Classification status for gap recovery execution."""

    SUCCESS = "SUCCESS"                # Gap successfully recovered, validated, and reconciled
    NO_GAP = "NO_GAP"                  # No gap detected between watermark and later candle
    INCOMPLETE = "INCOMPLETE"          # REST returned empty, missing, or truncated candles
    CONFLICT = "CONFLICT"              # Conflicting OHLCV between REST and WebSocket
    REST_ERROR = "REST_ERROR"          # REST client exception, network failure, or timeout
    LIMIT_EXCEEDED = "LIMIT_EXCEEDED"  # Missing candle count exceeds max recovery bounds
    INVALID_DATA = "INVALID_DATA"      # Malformed candle, non-closed candle, or invariant failure
    UNALIGNED = "UNALIGNED"            # Timestamps not aligned to timeframe intervals


@dataclass(frozen=True)
class GapRecoveryResult:
    """Immutable result container for REST gap recovery operations.

    Attributes:
        status: Outcome classification of the recovery attempt.
        symbol: Validated trading pair ticker symbol.
        interval: Validated timeframe interval.
        expected_open_time: Expected next open timestamp in epoch milliseconds.
        later_open_time: Open timestamp of the later observed candle.
        missing_count: Number of missing candles calculated for the gap.
        recovered_candles: Tuple of newly recovered historical Candle instances.
        reconciled_candles: Complete chronological tuple including recovered candles and the later candle.
        reason: Diagnostic description of the outcome.
        is_success: True if all missing candles were recovered and reconciled.
    """

    status: GapRecoveryStatus
    symbol: str
    interval: str
    expected_open_time: int
    later_open_time: int
    missing_count: int
    recovered_candles: tuple[Candle, ...] = ()
    reconciled_candles: tuple[Candle, ...] = ()
    reason: str = ""
    is_success: bool = False

    @property
    def has_conflict(self) -> bool:
        """True if recovery detected conflicting OHLCV data."""
        return self.status == GapRecoveryStatus.CONFLICT

    @property
    def is_incomplete(self) -> bool:
        """True if REST returned partial or missing candles."""
        return self.status == GapRecoveryStatus.INCOMPLETE

    @property
    def is_rest_error(self) -> bool:
        """True if REST request failed due to network or HTTP error."""
        return self.status == GapRecoveryStatus.REST_ERROR

    @property
    def is_limit_exceeded(self) -> bool:
        """True if missing count or gap duration exceeded configured bounds."""
        return self.status == GapRecoveryStatus.LIMIT_EXCEEDED

    @property
    def is_invalid(self) -> bool:
        """True if recovery failed due to invalid data or alignment."""
        return self.status in (GapRecoveryStatus.INVALID_DATA, GapRecoveryStatus.UNALIGNED)


# ==============================================================================
# Gap Recovery Component
# ==============================================================================

class WebSocketGapRecovery:
    """Reconciles missing Binance Spot closed klines via public REST market data.

    Safety Boundaries:
    - Public Market Data Only: Zero private endpoints, zero API keys.
    - Zero Persistence: In-memory reconciliation only; never writes to SQLite or state files.
    - Deterministic Conflict Rules: If REST and WebSocket report the same candle, identical
      values are deduplicated while conflicting values abort recovery safely.
    - Incomplete Safeguards: If any expected intermediate candle is missing from REST,
      recovery fails explicitly and the later WebSocket candle remains blocked.
    - Bounded Resource Usage: Max recovery limits and request bounds prevent unbounded operations.
    """

    def __init__(
        self,
        rest_client: Any | None = None,
        *,
        validator: ClosedCandleValidator | None = None,
        max_recovery_candles: int = 1000,
        batch_limit: int = 1000,
        max_gap_duration_ms: int | None = None,
        timeout_seconds: float | None = 10.0,
    ) -> None:
        """Initialize gap recovery component with optional client injection and safety bounds.

        Args:
            rest_client: Optional CandlestickClient instance, mock, or fetcher callable.
                If None, instantiated on demand.
            validator: Optional default ClosedCandleValidator to apply reconciled candles to.
            max_recovery_candles: Maximum number of missing candles allowed in a single recovery.
            batch_limit: Maximum candles to request per REST call (bounded by exchange max 1000).
            max_gap_duration_ms: Optional maximum allowed gap duration in milliseconds.
            timeout_seconds: Optional timeout in seconds for REST requests.

        Raises:
            WebSocketValidationError: If limits are non-positive or invalid types.
        """
        if (
            isinstance(max_recovery_candles, bool)
            or not isinstance(max_recovery_candles, int)
            or max_recovery_candles <= 0
        ):
            raise WebSocketValidationError(
                f"max_recovery_candles must be a positive integer, got {max_recovery_candles!r}."
            )

        if (
            isinstance(batch_limit, bool)
            or not isinstance(batch_limit, int)
            or batch_limit <= 0
            or batch_limit > MAX_CANDLE_LIMIT
        ):
            raise WebSocketValidationError(
                f"batch_limit must be between 1 and {MAX_CANDLE_LIMIT}, got {batch_limit!r}."
            )

        if max_gap_duration_ms is not None:
            if (
                isinstance(max_gap_duration_ms, bool)
                or not isinstance(max_gap_duration_ms, int)
                or max_gap_duration_ms <= 0
            ):
                raise WebSocketValidationError(
                    f"max_gap_duration_ms must be a positive integer, got {max_gap_duration_ms!r}."
                )

        if timeout_seconds is not None:
            if (
                isinstance(timeout_seconds, bool)
                or not isinstance(timeout_seconds, (int, float))
                or timeout_seconds <= 0
            ):
                raise WebSocketValidationError(
                    f"timeout_seconds must be a positive number, got {timeout_seconds!r}."
                )

        self._rest_client = rest_client
        self._validator = validator
        self._max_recovery_candles = max_recovery_candles
        self._batch_limit = batch_limit
        self._max_gap_duration_ms = max_gap_duration_ms
        self._timeout_seconds = timeout_seconds

    @property
    def max_recovery_candles(self) -> int:
        """Maximum allowable candles to recover in a single operation."""
        return self._max_recovery_candles

    @property
    def batch_limit(self) -> int:
        """Max limit per REST request."""
        return self._batch_limit

    @property
    def max_gap_duration_ms(self) -> int | None:
        """Maximum allowed gap duration in milliseconds, if configured."""
        return self._max_gap_duration_ms

    @property
    def timeout_seconds(self) -> float | None:
        """Configured timeout in seconds for REST requests."""
        return self._timeout_seconds

    @property
    def validator(self) -> ClosedCandleValidator | None:
        """Attached ClosedCandleValidator instance, if any."""
        return self._validator

    def calculate_missing_open_times(
        self,
        interval: str,
        expected_open_time: int,
        later_open_time: int,
    ) -> list[int]:
        """Calculate exact list of expected open timestamps missing in the gap.

        Args:
            interval: Candlestick timeframe string (e.g. '1h').
            expected_open_time: Next expected open timestamp in epoch ms.
            later_open_time: Open timestamp of the later observed candle in epoch ms.

        Returns:
            List of expected open timestamps in chronological order.

        Raises:
            WebSocketValidationError: If timeframe is unsupported or timestamps are invalid/unaligned.
        """
        norm_tf = validate_timeframe(interval)
        if norm_tf not in TIMEFRAME_TO_MS:
            raise WebSocketValidationError(f"Unsupported interval for gap calculation: '{interval}'.")

        step_ms = TIMEFRAME_TO_MS[norm_tf]

        if expected_open_time <= 0 or later_open_time <= 0:
            raise WebSocketValidationError("Timestamps must be positive integers.")

        if later_open_time < expected_open_time:
            raise WebSocketValidationError(
                f"later_open_time ({later_open_time}) cannot be earlier than expected_open_time ({expected_open_time})."
            )

        gap_ms = later_open_time - expected_open_time
        if gap_ms % step_ms != 0:
            raise WebSocketValidationError(
                f"Gap duration ({gap_ms}ms) is not an exact multiple of interval duration ({step_ms}ms)."
            )

        missing_count = gap_ms // step_ms
        return [expected_open_time + i * step_ms for i in range(missing_count)]

    def _fetch_from_rest(
        self,
        symbol: str,
        interval: str,
        limit: int,
        start_time: int | None = None,
        end_time: int | None = None,
    ) -> list[Candle]:
        """Fetch closed candles from REST client using duck-typing / dependency injection."""
        client = self._rest_client
        if client is None:
            client = CandlestickClient()

        import inspect

        all_kwargs: dict[str, Any] = {
            "symbol": symbol,
            "timeframe": interval,
            "interval": interval,
            "limit": limit,
            "closed_only": True,
            "force_refresh": True,
        }
        if start_time is not None:
            all_kwargs["start_time"] = start_time
            all_kwargs["startTime"] = start_time
        if end_time is not None:
            all_kwargs["end_time"] = end_time
            all_kwargs["endTime"] = end_time

        def _call_with_sig(fn: Any) -> list[Candle]:
            try:
                sig = inspect.signature(fn)
                has_var_kw = any(
                    p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values()
                )
                if has_var_kw:
                    return fn(**all_kwargs)
                filtered_kw = {k: v for k, v in all_kwargs.items() if k in sig.parameters}
                return fn(**filtered_kw)
            except (ValueError, TypeError):
                return fn(**all_kwargs)

        has_real_get_candles = (
            hasattr(type(client), "get_candles")
            or (hasattr(client, "_mock_children") and "get_candles" in client._mock_children)
            or ("get_candles" in getattr(client, "__dict__", {}))
            or (not callable(client) and hasattr(client, "get_candles"))
        )

        if has_real_get_candles:
            return _call_with_sig(client.get_candles)

        if callable(client):
            return _call_with_sig(client)

        raise WebSocketValidationError(
            f"Configured rest_client {type(client).__name__} does not implement get_candles."
        )

    def recover_gap(
        self,
        symbol: str,
        interval: str,
        expected_open_time: int,
        later_candle: Candle | WebSocketKlineEvent,
        *,
        apply_to_validator: bool = False,
        validator: ClosedCandleValidator | None = None,
    ) -> GapRecoveryResult:
        """Execute historical REST gap recovery and reconcile with later WebSocket candle.

        Args:
            symbol: Cryptocurrency trading pair (e.g. 'BTCUSDT').
            interval: Candlestick timeframe (e.g. '1h').
            expected_open_time: Expected next open timestamp in ms.
            later_candle: Canonical Candle or WebSocketKlineEvent for the later observed bar.
            apply_to_validator: If True, feeds recovered sequence and later candle into validator.
            validator: Optional validator override. Defaults to self._validator.

        Returns:
            GapRecoveryResult indicating SUCCESS, INCOMPLETE, CONFLICT, or REST_ERROR.
        """
        # 1. Validate domain parameters
        try:
            norm_sym = validate_symbol(symbol)
            norm_tf = validate_timeframe(interval)
        except ValidationError as exc:
            return GapRecoveryResult(
                status=GapRecoveryStatus.INVALID_DATA,
                symbol=str(symbol),
                interval=str(interval),
                expected_open_time=expected_open_time,
                later_open_time=0,
                missing_count=0,
                reason=str(exc),
                is_success=False,
            )

        if norm_tf not in TIMEFRAME_TO_MS:
            return GapRecoveryResult(
                status=GapRecoveryStatus.INVALID_DATA,
                symbol=norm_sym,
                interval=norm_tf,
                expected_open_time=expected_open_time,
                later_open_time=0,
                missing_count=0,
                reason=f"Interval '{norm_tf}' not supported for gap arithmetic.",
                is_success=False,
            )
        step_ms = TIMEFRAME_TO_MS[norm_tf]

        # 2. Extract and validate later candle
        later_obj: Candle
        if isinstance(later_candle, WebSocketKlineEvent):
            if not later_candle.is_closed:
                return GapRecoveryResult(
                    status=GapRecoveryStatus.INVALID_DATA,
                    symbol=norm_sym,
                    interval=norm_tf,
                    expected_open_time=expected_open_time,
                    later_open_time=later_candle.open_time,
                    missing_count=0,
                    reason="Later candle is a forming kline (is_closed=False); recovery requires confirmed closed candle.",
                    is_success=False,
                )
            try:
                converted = convert_kline_event_to_candle(
                    later_candle, expected_symbol=norm_sym, expected_interval=norm_tf
                )
            except (WebSocketValidationError, WebSocketMessageError, ValidationError) as exc:
                return GapRecoveryResult(
                    status=GapRecoveryStatus.INVALID_DATA,
                    symbol=norm_sym,
                    interval=norm_tf,
                    expected_open_time=expected_open_time,
                    later_open_time=later_candle.open_time,
                    missing_count=0,
                    reason=f"Later candle failed conversion: {exc}",
                    is_success=False,
                )
            if converted is None:
                return GapRecoveryResult(
                    status=GapRecoveryStatus.INVALID_DATA,
                    symbol=norm_sym,
                    interval=norm_tf,
                    expected_open_time=expected_open_time,
                    later_open_time=later_candle.open_time,
                    missing_count=0,
                    reason="Later candle converted to None.",
                    is_success=False,
                )
            later_obj = converted
        elif isinstance(later_candle, Candle):
            if not later_candle.is_closed:
                return GapRecoveryResult(
                    status=GapRecoveryStatus.INVALID_DATA,
                    symbol=norm_sym,
                    interval=norm_tf,
                    expected_open_time=expected_open_time,
                    later_open_time=later_candle.open_time,
                    missing_count=0,
                    reason="Later Candle is marked is_closed=False; recovery requires confirmed closed candle.",
                    is_success=False,
                )
            if later_candle.symbol != norm_sym or later_candle.timeframe != norm_tf:
                return GapRecoveryResult(
                    status=GapRecoveryStatus.INVALID_DATA,
                    symbol=norm_sym,
                    interval=norm_tf,
                    expected_open_time=expected_open_time,
                    later_open_time=later_candle.open_time,
                    missing_count=0,
                    reason=f"Later candle symbol/timeframe mismatch: ({later_candle.symbol}, {later_candle.timeframe}) vs ({norm_sym}, {norm_tf}).",
                    is_success=False,
                )
            later_obj = later_candle
        else:
            return GapRecoveryResult(
                status=GapRecoveryStatus.INVALID_DATA,
                symbol=norm_sym,
                interval=norm_tf,
                expected_open_time=expected_open_time,
                later_open_time=0,
                missing_count=0,
                reason=f"later_candle must be Candle or WebSocketKlineEvent, got {type(later_candle).__name__}.",
                is_success=False,
            )

        later_open_time = later_obj.open_time

        # 3. Check for NO_GAP condition
        if later_open_time == expected_open_time:
            reconciled = (later_obj,)
            if apply_to_validator:
                target_val = validator or self._validator
                if target_val is not None:
                    target_val.process_candle(later_obj)
            return GapRecoveryResult(
                status=GapRecoveryStatus.NO_GAP,
                symbol=norm_sym,
                interval=norm_tf,
                expected_open_time=expected_open_time,
                later_open_time=later_open_time,
                missing_count=0,
                recovered_candles=(),
                reconciled_candles=reconciled,
                reason="No gap detected: later candle matches expected open time.",
                is_success=True,
            )

        # 4. Check for Out-of-Order later candle
        if later_open_time < expected_open_time:
            return GapRecoveryResult(
                status=GapRecoveryStatus.INVALID_DATA,
                symbol=norm_sym,
                interval=norm_tf,
                expected_open_time=expected_open_time,
                later_open_time=later_open_time,
                missing_count=0,
                reason=f"Later candle open_time ({later_open_time}) is earlier than expected ({expected_open_time}).",
                is_success=False,
            )

        # 5. Check interval alignment
        gap_ms = later_open_time - expected_open_time
        if gap_ms % step_ms != 0:
            return GapRecoveryResult(
                status=GapRecoveryStatus.UNALIGNED,
                symbol=norm_sym,
                interval=norm_tf,
                expected_open_time=expected_open_time,
                later_open_time=later_open_time,
                missing_count=0,
                reason=f"Gap duration ({gap_ms}ms) is not an exact multiple of interval ({step_ms}ms).",
                is_success=False,
            )

        missing_count = gap_ms // step_ms

        # 6. Check recovery bounds limit
        if missing_count > self._max_recovery_candles:
            return GapRecoveryResult(
                status=GapRecoveryStatus.LIMIT_EXCEEDED,
                symbol=norm_sym,
                interval=norm_tf,
                expected_open_time=expected_open_time,
                later_open_time=later_open_time,
                missing_count=missing_count,
                reason=f"Gap of {missing_count} candles exceeds max_recovery_candles limit ({self._max_recovery_candles}).",
                is_success=False,
            )

        if self._max_gap_duration_ms is not None and gap_ms > self._max_gap_duration_ms:
            return GapRecoveryResult(
                status=GapRecoveryStatus.LIMIT_EXCEEDED,
                symbol=norm_sym,
                interval=norm_tf,
                expected_open_time=expected_open_time,
                later_open_time=later_open_time,
                missing_count=missing_count,
                reason=f"Gap duration of {gap_ms}ms exceeds max_gap_duration_ms limit ({self._max_gap_duration_ms}ms).",
                is_success=False,
            )

        expected_open_times = [expected_open_time + i * step_ms for i in range(missing_count)]

        # 7. Fetch candles via REST client with bounded request size
        raw_candles: list[Candle] = []
        try:
            if missing_count > self._batch_limit:
                # Batched requests in chunks of batch_limit
                for batch_idx in range(0, missing_count, self._batch_limit):
                    batch_times = expected_open_times[batch_idx : batch_idx + self._batch_limit]
                    b_start = batch_times[0]
                    b_end = batch_times[-1] + step_ms - 1
                    b_limit = min(self._batch_limit, len(batch_times) + 5)
                    batch_res = self._fetch_from_rest(
                        symbol=norm_sym,
                        interval=norm_tf,
                        limit=b_limit,
                        start_time=b_start,
                        end_time=b_end,
                    )
                    if batch_res:
                        raw_candles.extend(batch_res)
            else:
                req_limit = min(self._batch_limit, MAX_CANDLE_LIMIT, max(missing_count + 10, 50))
                raw_candles = self._fetch_from_rest(
                    symbol=norm_sym,
                    interval=norm_tf,
                    limit=req_limit,
                    start_time=expected_open_time,
                    end_time=later_open_time,
                )
        except (
            MarketDataError,
            NetworkError,
            RateLimitError,
            SymbolNotFoundError,
            ValidationError,
            TimeoutError,
            Exception,
        ) as exc:
            logger.warning("REST backfill fetch failed for %s %s: %s", norm_sym, norm_tf, exc)
            return GapRecoveryResult(
                status=GapRecoveryStatus.REST_ERROR,
                symbol=norm_sym,
                interval=norm_tf,
                expected_open_time=expected_open_time,
                later_open_time=later_open_time,
                missing_count=missing_count,
                reason=f"REST request failed: {exc}",
                is_success=False,
            )

        if not raw_candles:
            return GapRecoveryResult(
                status=GapRecoveryStatus.INCOMPLETE,
                symbol=norm_sym,
                interval=norm_tf,
                expected_open_time=expected_open_time,
                later_open_time=later_open_time,
                missing_count=missing_count,
                reason="REST returned empty candles response.",
                is_success=False,
            )

        # 8. Index and validate REST candles
        rest_by_open: dict[int, Candle] = {}
        for c in raw_candles:
            if not isinstance(c, Candle):
                return GapRecoveryResult(
                    status=GapRecoveryStatus.INVALID_DATA,
                    symbol=norm_sym,
                    interval=norm_tf,
                    expected_open_time=expected_open_time,
                    later_open_time=later_open_time,
                    missing_count=missing_count,
                    reason=f"Non-Candle object returned in REST response: {type(c).__name__}.",
                    is_success=False,
                )
            if not c.is_closed:
                # Never accept unfinished / forming candles during historical backfill
                continue
            if c.symbol != norm_sym or c.timeframe != norm_tf:
                continue

            # Validate price and timestamp sanity
            if c.close_time < c.open_time or c.open_time <= 0:
                return GapRecoveryResult(
                    status=GapRecoveryStatus.INVALID_DATA,
                    symbol=norm_sym,
                    interval=norm_tf,
                    expected_open_time=expected_open_time,
                    later_open_time=later_open_time,
                    missing_count=missing_count,
                    reason=f"Malformed timestamps in REST candle at open_time {c.open_time}.",
                    is_success=False,
                )

            rest_by_open[c.open_time] = c

        # 9. Ensure ALL missing intermediate intervals are present
        recovered: list[Candle] = []
        for t_open in expected_open_times:
            if t_open not in rest_by_open:
                return GapRecoveryResult(
                    status=GapRecoveryStatus.INCOMPLETE,
                    symbol=norm_sym,
                    interval=norm_tf,
                    expected_open_time=expected_open_time,
                    later_open_time=later_open_time,
                    missing_count=missing_count,
                    reason=f"REST response incomplete: missing required intermediate candle at open_time {t_open}.",
                    is_success=False,
                )
            recovered.append(rest_by_open[t_open])

        # 10. Reconcile later WebSocket candle if present in REST
        if later_open_time in rest_by_open:
            rest_later = rest_by_open[later_open_time]
            # Compare canonical identity and values
            is_matching = (
                rest_later.close_time == later_obj.close_time
                and math.isclose(rest_later.open_price, later_obj.open_price, rel_tol=1e-9, abs_tol=1e-9)
                and math.isclose(rest_later.high_price, later_obj.high_price, rel_tol=1e-9, abs_tol=1e-9)
                and math.isclose(rest_later.low_price, later_obj.low_price, rel_tol=1e-9, abs_tol=1e-9)
                and math.isclose(rest_later.close_price, later_obj.close_price, rel_tol=1e-9, abs_tol=1e-9)
                and math.isclose(rest_later.volume, later_obj.volume, rel_tol=1e-9, abs_tol=1e-9)
            )
            if not is_matching:
                return GapRecoveryResult(
                    status=GapRecoveryStatus.CONFLICT,
                    symbol=norm_sym,
                    interval=norm_tf,
                    expected_open_time=expected_open_time,
                    later_open_time=later_open_time,
                    missing_count=missing_count,
                    reason=(
                        f"Conflicting OHLCV payload between REST and WebSocket for candle at open_time {later_open_time}: "
                        f"REST=({rest_later.open_price}, {rest_later.high_price}, {rest_later.low_price}, {rest_later.close_price}, {rest_later.volume}) vs "
                        f"WS=({later_obj.open_price}, {later_obj.high_price}, {later_obj.low_price}, {later_obj.close_price}, {later_obj.volume})."
                    ),
                    is_success=False,
                )

        # 11. Build strict chronological reconciled sequence
        reconciled = tuple(recovered + [later_obj])

        # Verify strict monotonicity of the reconciled sequence
        for idx in range(len(reconciled) - 1):
            if reconciled[idx + 1].open_time != reconciled[idx].open_time + step_ms:
                return GapRecoveryResult(
                    status=GapRecoveryStatus.INVALID_DATA,
                    symbol=norm_sym,
                    interval=norm_tf,
                    expected_open_time=expected_open_time,
                    later_open_time=later_open_time,
                    missing_count=missing_count,
                    reason="Reconciled candle sequence failed chronological interval progression check.",
                    is_success=False,
                )

        # 12. Optionally apply atomically to ClosedCandleValidator
        if apply_to_validator:
            target_val = validator or self._validator
            if target_val is not None:
                if hasattr(target_val, "process_candles_atomic"):
                    success, val_results = target_val.process_candles_atomic(reconciled)
                    if not success:
                        failed_res = next(
                            (r for r in val_results if not r.is_eligible and not r.is_duplicate),
                            val_results[-1] if val_results else None,
                        )
                        failed_reason = (
                            failed_res.reason if failed_res else "Batch validation rejected."
                        )
                        return GapRecoveryResult(
                            status=GapRecoveryStatus.INVALID_DATA,
                            symbol=norm_sym,
                            interval=norm_tf,
                            expected_open_time=expected_open_time,
                            later_open_time=later_open_time,
                            missing_count=missing_count,
                            recovered_candles=tuple(recovered),
                            reconciled_candles=reconciled,
                            reason=f"Validator atomic batch rejected: {failed_reason}",
                            is_success=False,
                        )
                else:
                    for c in reconciled:
                        val_res = target_val.process_candle(c)
                        if not val_res.is_eligible and not val_res.is_duplicate:
                            return GapRecoveryResult(
                                status=GapRecoveryStatus.INVALID_DATA,
                                symbol=norm_sym,
                                interval=norm_tf,
                                expected_open_time=expected_open_time,
                                later_open_time=later_open_time,
                                missing_count=missing_count,
                                recovered_candles=tuple(recovered),
                                reconciled_candles=reconciled,
                                reason=f"Validator rejected candle at open_time {c.open_time}: {val_res.reason}.",
                                is_success=False,
                            )

        return GapRecoveryResult(
            status=GapRecoveryStatus.SUCCESS,
            symbol=norm_sym,
            interval=norm_tf,
            expected_open_time=expected_open_time,
            later_open_time=later_open_time,
            missing_count=missing_count,
            recovered_candles=tuple(recovered),
            reconciled_candles=reconciled,
            reason=f"Successfully recovered {missing_count} missing candle(s) and reconciled sequence.",
            is_success=True,
        )

    def reconcile_and_apply(
        self,
        symbol: str,
        interval: str,
        expected_open_time: int,
        later_candle: Candle | WebSocketKlineEvent,
        *,
        validator: ClosedCandleValidator | None = None,
    ) -> GapRecoveryResult:
        """Recover missing gap candles and advance validator state in a single call."""
        target_val = validator or self._validator
        if target_val is None:
            raise WebSocketValidationError(
                "reconcile_and_apply requires a configured validator instance."
            )
        return self.recover_gap(
            symbol=symbol,
            interval=interval,
            expected_open_time=expected_open_time,
            later_candle=later_candle,
            apply_to_validator=True,
            validator=target_val,
        )


# Aliases for nomenclature flexibility
GapRecoveryManager = WebSocketGapRecovery
RestBackfillRecovery = WebSocketGapRecovery
