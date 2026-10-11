"""Market Scanner Module - Data Structures, Deduplication, and Core Engine.

Foundational configuration, alert containers, bounded in-memory deduplication,
and core market scanning engine for the cryptocurrency market intelligence scanner.
"""

from __future__ import annotations

import logging
import math
import time
from collections import OrderedDict
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Sequence

from src.analysis import SUPPORTED_REGIMES
from src.candlestick import (
    Candle,
    CandlestickClient,
    validate_candle_limit,
    validate_timeframe,
)
from src.market_data import (
    MarketDataError,
    StaleDataError,
    ValidationError,
    validate_symbol,
)
from src.signals import (
    SIGNAL_BUY,
    SIGNAL_HOLD,
    SIGNAL_SELL,
    SUPPORTED_SIGNALS,
    SignalEngine,
    TradingSignal,
)

logger = logging.getLogger(__name__)


# ==============================================================================
# Scanner Configuration
# ==============================================================================

@dataclass(frozen=True)
class ScannerConfig:
    """Immutable configuration container for market scanning operations.

    Note on Automatic Watchlist Integration:
    In automatic watchlist mode (to be integrated in subsequent scanner steps),
    the scanner runner should resolve symbols via AppConfig.default_symbols
    (from src.config.load_config().default_symbols) when configured with
    automatic mode.
    """

    symbols: tuple[str, ...] = ("BTCUSDT", "ETHUSDT")
    timeframe: str = "5m"
    candle_limit: int = 100
    poll_interval_seconds: float = 30.0
    alert_on_signals: tuple[str, ...] = (SIGNAL_BUY, SIGNAL_SELL)
    max_dedup_history: int = 1000

    def __post_init__(self) -> None:
        """Strictly validate and normalize all scanner configuration parameters."""
        # 1. Symbols collection validation
        if isinstance(self.symbols, (str, bytes)):
            raise ValidationError(
                f"symbols must be a collection of symbol strings, not a single string: {self.symbols!r}."
            )
        if not isinstance(self.symbols, (list, tuple, set, frozenset)):
            raise ValidationError(
                f"symbols must be a collection of strings, got {type(self.symbols).__name__}."
            )
        if len(self.symbols) == 0:
            raise ValidationError("symbols cannot be empty; at least one symbol is required.")

        normalized_symbols: list[str] = []
        seen_symbols: set[str] = set()
        for i, s in enumerate(self.symbols):
            norm = validate_symbol(s)
            if norm in seen_symbols:
                raise ValidationError(
                    f"Duplicate symbol detected in symbols configuration: {norm!r} (at index {i})."
                )
            seen_symbols.add(norm)
            normalized_symbols.append(norm)

        object.__setattr__(self, "symbols", tuple(normalized_symbols))

        # 2. Timeframe validation (uses existing project validate_timeframe)
        valid_tf = validate_timeframe(self.timeframe)
        object.__setattr__(self, "timeframe", valid_tf)

        # 3. Candle limit validation: uses existing domain validator (1 to 1000)
        valid_limit = validate_candle_limit(self.candle_limit)
        object.__setattr__(self, "candle_limit", valid_limit)

        # 4. Poll interval validation: strictly positive finite float, reject booleans
        if (
            isinstance(self.poll_interval_seconds, bool)
            or not isinstance(self.poll_interval_seconds, (int, float))
            or not math.isfinite(self.poll_interval_seconds)
            or self.poll_interval_seconds <= 0.0
        ):
            raise ValidationError(
                f"poll_interval_seconds must be a positive finite number, got {self.poll_interval_seconds!r}."
            )
        object.__setattr__(self, "poll_interval_seconds", float(self.poll_interval_seconds))

        # 5. Alert signal filter validation
        if isinstance(self.alert_on_signals, (str, bytes)):
            raise ValidationError(
                f"alert_on_signals must be a collection of signals, not a string: {self.alert_on_signals!r}."
            )
        if not isinstance(self.alert_on_signals, (list, tuple, set, frozenset)):
            raise ValidationError(
                f"alert_on_signals must be a collection, got {type(self.alert_on_signals).__name__}."
            )
        if len(self.alert_on_signals) == 0:
            raise ValidationError("alert_on_signals cannot be empty; at least one signal is required.")

        normalized_alert_signals: list[str] = []
        seen_signals: set[str] = set()
        for sig in self.alert_on_signals:
            if not isinstance(sig, str):
                raise ValidationError(f"Signal must be string, got {type(sig).__name__} ({sig!r}).")
            norm_sig = sig.strip().upper()
            if norm_sig not in SUPPORTED_SIGNALS:
                raise ValidationError(
                    f"Invalid signal {sig!r} in alert_on_signals; expected one of {SUPPORTED_SIGNALS}."
                )
            if norm_sig in seen_signals:
                raise ValidationError(f"Duplicate signal {norm_sig!r} in alert_on_signals.")
            seen_signals.add(norm_sig)
            normalized_alert_signals.append(norm_sig)

        object.__setattr__(self, "alert_on_signals", tuple(normalized_alert_signals))

        # 6. Max deduplication history validation: strictly positive int, reject booleans
        if isinstance(self.max_dedup_history, bool) or not isinstance(self.max_dedup_history, int):
            raise ValidationError(
                f"max_dedup_history must be a positive integer, got {type(self.max_dedup_history).__name__} ({self.max_dedup_history!r})."
            )
        if self.max_dedup_history <= 0:
            raise ValidationError(
                f"max_dedup_history must be strictly positive, got {self.max_dedup_history}."
            )

        # 7. Deduplication capacity must be at least the number of configured symbols
        # to ensure a single watchlist scan cannot evict its own entries.
        if self.max_dedup_history < len(self.symbols):
            raise ValidationError(
                f"max_dedup_history ({self.max_dedup_history}) must be at least the number of "
                f"configured symbols ({len(self.symbols)}) to prevent watchlist self-eviction during a single scan."
            )


# ==============================================================================
# Scanner Alert Data Structure
# ==============================================================================

@dataclass(frozen=True)
class ScannerAlert:
    """Immutable market scanner alert generated from a closed candlestick evaluation.

    The alert_id field provides a deterministic unique identifier derived from
    symbol, timeframe, and candle close timestamp, representing the specific closed
    candle evaluation that triggered this alert.
    """

    symbol: str
    timeframe: str
    candle_close_time: int
    signal: str
    rationale: str
    trend_regime: str
    latest_close: float
    indicators: MappingProxyType[str, float | int | str | bool | None]
    generated_at: int
    alert_id: str = field(default="")

    def __post_init__(self) -> None:
        """Validate alert fields strictly and enforce read-only indicator metadata."""
        # 1. Symbol validation
        valid_sym = validate_symbol(self.symbol)
        object.__setattr__(self, "symbol", valid_sym)

        # 2. Timeframe validation
        valid_tf = validate_timeframe(self.timeframe)
        object.__setattr__(self, "timeframe", valid_tf)

        # 3. Candle close time: positive epoch ms int, reject booleans
        if (
            isinstance(self.candle_close_time, bool)
            or not isinstance(self.candle_close_time, int)
            or self.candle_close_time <= 0
        ):
            raise ValidationError(
                f"candle_close_time must be a positive integer epoch timestamp, got {self.candle_close_time!r}."
            )

        # 4. Signal validation
        if not isinstance(self.signal, str) or self.signal not in SUPPORTED_SIGNALS:
            raise ValidationError(
                f"Invalid alert signal {self.signal!r}; expected one of {SUPPORTED_SIGNALS}."
            )

        # 5. Rationale validation
        if not isinstance(self.rationale, str) or not self.rationale.strip():
            raise ValidationError(f"Alert rationale must be non-empty string, got {self.rationale!r}.")

        # 6. Trend regime validation
        if not isinstance(self.trend_regime, str) or self.trend_regime not in SUPPORTED_REGIMES:
            raise ValidationError(
                f"Invalid alert trend_regime {self.trend_regime!r}; expected one of {SUPPORTED_REGIMES}."
            )

        # 7. Latest close validation: positive finite float, reject booleans
        if (
            isinstance(self.latest_close, bool)
            or not isinstance(self.latest_close, (int, float))
            or not math.isfinite(self.latest_close)
            or self.latest_close <= 0.0
        ):
            raise ValidationError(
                f"latest_close must be positive finite float, got {self.latest_close!r}."
            )
        object.__setattr__(self, "latest_close", float(self.latest_close))

        # 8. Generated at timestamp: positive epoch ms int, reject booleans
        if (
            isinstance(self.generated_at, bool)
            or not isinstance(self.generated_at, int)
            or self.generated_at <= 0
        ):
            raise ValidationError(
                f"generated_at must be a positive integer epoch timestamp, got {self.generated_at!r}."
            )

        # 9. Indicators mapping deep validation and defensive copy
        if not isinstance(self.indicators, (dict, MappingProxyType)):
            raise ValidationError(
                f"indicators must be a mapping/dict, got {type(self.indicators).__name__}."
            )

        for k, v in self.indicators.items():
            if not isinstance(k, str):
                raise ValidationError(f"Indicator key must be str, got {type(k).__name__} ({k!r}).")
            if v is not None and not isinstance(v, (float, int, str, bool)):
                raise ValidationError(
                    f"Indicator value for {k!r} must be scalar (float, int, str, bool, None), "
                    f"got {type(v).__name__} ({v!r})."
                )
            if isinstance(v, float) and not math.isfinite(v):
                raise ValidationError(f"Indicator value for {k!r} must be finite float, got {v}.")

        object.__setattr__(self, "indicators", MappingProxyType(dict(self.indicators)))

        # 10. Deterministic alert ID based on candle evaluation identity
        expected_id = f"{valid_sym}_{valid_tf}_{self.candle_close_time}"
        object.__setattr__(self, "alert_id", expected_id)


# ==============================================================================
# Alert Deduplicator
# ==============================================================================

class AlertDeduplicator:
    """Bounded in-memory deduplication registry for candle-level alerts.

    Key Architecture:
    The deduplication key is strictly composite: `(symbol, timeframe, candle_close_time)`.
    This identifies the evaluated closed candle itself, ensuring that at most one
    alert is recorded per candle boundary regardless of the signal direction.

    Eviction Policy:
    Backed by an OrderedDict maintaining insertion order. When the number of retained
    keys exceeds `max_history`, the oldest recorded key is evicted (FIFO).
    Because capacity is bounded to prevent unbounded memory growth, an evicted candle key
    may eventually be recorded again if re-evaluated after falling out of the history buffer.
    """

    def __init__(self, max_history: int = 1000) -> None:
        """Initialize deduplicator with validated maximum retention capacity.

        Args:
            max_history: Maximum number of composite alert keys to retain in memory.

        Raises:
            ValidationError: If max_history is boolean, non-integer, or <= 0.
        """
        if isinstance(max_history, bool) or not isinstance(max_history, int):
            raise ValidationError(
                f"max_history must be a positive integer, got {type(max_history).__name__} ({max_history!r})."
            )
        if max_history <= 0:
            raise ValidationError(f"max_history must be strictly positive, got {max_history}.")

        self._max_history: int = max_history
        self._seen: OrderedDict[tuple[str, str, int], None] = OrderedDict()

    @property
    def max_history(self) -> int:
        """Maximum retention capacity of the deduplicator."""
        return self._max_history

    @property
    def size(self) -> int:
        """Current number of active deduplication keys in memory."""
        return len(self._seen)

    def _normalize_key(
        self, symbol: str, timeframe: str, candle_close_time: int
    ) -> tuple[str, str, int]:
        """Normalize and validate composite candle key components.

        Raises:
            ValidationError: If any key component fails domain validation.
        """
        valid_sym = validate_symbol(symbol)
        valid_tf = validate_timeframe(timeframe)
        if (
            isinstance(candle_close_time, bool)
            or not isinstance(candle_close_time, int)
            or candle_close_time <= 0
        ):
            raise ValidationError(
                f"candle_close_time must be positive integer epoch ms, got {candle_close_time!r}."
            )
        return (valid_sym, valid_tf, candle_close_time)

    def is_recorded(self, symbol: str, timeframe: str, candle_close_time: int) -> bool:
        """Check whether a candle evaluation key has already been recorded.

        Args:
            symbol: Trading pair ticker symbol.
            timeframe: Candle interval timeframe.
            candle_close_time: Exact close timestamp in epoch milliseconds.

        Returns:
            True if the key is already present in the active deduplication cache.
        """
        key = self._normalize_key(symbol, timeframe, candle_close_time)
        return key in self._seen

    def is_duplicate(self, symbol: str, timeframe: str, candle_close_time: int) -> bool:
        """Semantic alias for is_recorded."""
        return self.is_recorded(symbol, timeframe, candle_close_time)

    def is_recorded_alert(self, alert: ScannerAlert) -> bool:
        """Check whether an alert's composite candle key has already been recorded."""
        if not isinstance(alert, ScannerAlert):
            raise ValidationError(
                f"Expected ScannerAlert instance, got {type(alert).__name__}."
            )
        return self.is_recorded(alert.symbol, alert.timeframe, alert.candle_close_time)

    def is_duplicate_alert(self, alert: ScannerAlert) -> bool:
        """Semantic alias for is_recorded_alert."""
        return self.is_recorded_alert(alert)

    def record(self, symbol: str, timeframe: str, candle_close_time: int) -> bool:
        """Record a candle evaluation key into the deduplication registry.

        If the key is already present, this is a no-op that returns False.
        If the key is new, it is inserted and True is returned. If capacity
        is exceeded, the oldest recorded key is evicted.

        Args:
            symbol: Trading pair ticker symbol.
            timeframe: Candle interval timeframe.
            candle_close_time: Exact close timestamp in epoch milliseconds.

        Returns:
            True if the key was newly recorded; False if it was already present.
        """
        key = self._normalize_key(symbol, timeframe, candle_close_time)
        if key in self._seen:
            return False

        self._seen[key] = None

        if len(self._seen) > self._max_history:
            self._seen.popitem(last=False)

        return True

    def record_alert(self, alert: ScannerAlert) -> bool:
        """Convenience method to record the composite key of a ScannerAlert instance.

        Args:
            alert: Validated ScannerAlert instance.

        Returns:
            True if the alert's candle key was newly recorded; False if duplicate.
        """
        if not isinstance(alert, ScannerAlert):
            raise ValidationError(
                f"Expected ScannerAlert instance, got {type(alert).__name__}."
            )
        return self.record(alert.symbol, alert.timeframe, alert.candle_close_time)

    def clear(self) -> None:
        """Clear all recorded deduplication keys from memory."""
        self._seen.clear()

    def unrecord(self, symbol: str, timeframe: str, candle_close_time: int) -> bool:
        """Remove a candle evaluation key from the deduplication registry.

        Used when downstream alert delivery fails, ensuring the alert remains
        eligible for delivery in a subsequent scan iteration without losing it.

        Args:
            symbol: Trading pair ticker symbol.
            timeframe: Candle interval timeframe.
            candle_close_time: Exact close timestamp in epoch milliseconds.

        Returns:
            True if the key was present and removed; False if not found.
        """
        key = self._normalize_key(symbol, timeframe, candle_close_time)
        if key in self._seen:
            del self._seen[key]
            return True
        return False

    def unrecord_alert(self, alert: ScannerAlert) -> bool:
        """Convenience method to unrecord the composite key of a ScannerAlert instance.

        Args:
            alert: Validated ScannerAlert instance.

        Returns:
            True if the alert's candle key was present and removed; False if not found.
        """
        if not isinstance(alert, ScannerAlert):
            raise ValidationError(
                f"Expected ScannerAlert instance, got {type(alert).__name__}."
            )
        return self.unrecord(alert.symbol, alert.timeframe, alert.candle_close_time)


# ==============================================================================
# Market Scanner Core Engine
# ==============================================================================

class MarketScanner:
    """Market scanner orchestrating candlestick ingestion, signal evaluation, and alert deduplication.

    Dependency Injection Architecture:
    Injects CandlestickClient for public candle data, SignalEngine for deterministic
    signal generation, and AlertDeduplicator for bounded alert deduplication.
    """

    def __init__(
        self,
        config: ScannerConfig,
        candlestick_client: CandlestickClient,
        signal_engine: SignalEngine,
        deduplicator: AlertDeduplicator | None = None,
    ) -> None:
        """Initialize market scanner with validated dependencies and deduplication capacity.

        Args:
            config: Immutable ScannerConfig instance.
            candlestick_client: CandlestickClient instance for fetching market data.
            signal_engine: SignalEngine instance for evaluating trading signals.
            deduplicator: Optional AlertDeduplicator instance. If None, initialized using
                          config.max_dedup_history.

        Raises:
            ValidationError: If any dependency is invalid or if deduplicator capacity
                             is insufficient for the configured watchlist.
        """
        if not isinstance(config, ScannerConfig):
            raise ValidationError(
                f"Expected ScannerConfig instance for config, got {type(config).__name__}."
            )
        if not isinstance(candlestick_client, CandlestickClient):
            raise ValidationError(
                f"Expected CandlestickClient instance for candlestick_client, got {type(candlestick_client).__name__}."
            )
        if not isinstance(signal_engine, SignalEngine):
            raise ValidationError(
                f"Expected SignalEngine instance for signal_engine, got {type(signal_engine).__name__}."
            )

        if deduplicator is None:
            dedup = AlertDeduplicator(max_history=config.max_dedup_history)
        else:
            if not isinstance(deduplicator, AlertDeduplicator):
                raise ValidationError(
                    f"Expected AlertDeduplicator instance for deduplicator, got {type(deduplicator).__name__}."
                )
            dedup = deduplicator

        # Deduplication Capacity Protection:
        # Ensure deduplicator capacity is at least equal to the watchlist size so a single
        # scan pass over the configured symbols cannot evict its own entries.
        if dedup.max_history < len(config.symbols):
            raise ValidationError(
                f"AlertDeduplicator capacity ({dedup.max_history}) must be at least the "
                f"number of configured symbols ({len(config.symbols)}) to prevent self-eviction during a single scan."
            )

        self._config = config
        self._candlestick_client = candlestick_client
        self._signal_engine = signal_engine
        self._deduplicator = dedup

    @property
    def config(self) -> ScannerConfig:
        """Scanner configuration container."""
        return self._config

    @property
    def candlestick_client(self) -> CandlestickClient:
        """Injected public candlestick market data client."""
        return self._candlestick_client

    @property
    def signal_engine(self) -> SignalEngine:
        """Injected trading signal generation engine."""
        return self._signal_engine

    @property
    def deduplicator(self) -> AlertDeduplicator:
        """Injected bounded in-memory alert deduplicator."""
        return self._deduplicator

    def scan_symbol(
        self,
        symbol: str,
        timeframe: str | None = None,
        *,
        reference_time_ms: int | None = None,
    ) -> ScannerAlert | None:
        """Scan a single symbol and timeframe, returning an alert only on an eligible signal.

        Args:
            symbol: Trading pair ticker symbol (e.g. 'BTCUSDT').
            timeframe: Optional candle interval. Defaults to config.timeframe.
            reference_time_ms: Optional explicit reference timestamp in epoch ms to prevent
                               look-ahead bias during historical evaluation or testing.

        Returns:
            Validated ScannerAlert if an eligible non-duplicate signal is generated; None otherwise.

        Raises:
            ValidationError: On invalid symbol, timeframe, or reference_time_ms argument.
            MarketDataError: On transport/exchange failures from candlestick client.
        """
        valid_sym = validate_symbol(symbol)
        valid_tf = (
            validate_timeframe(timeframe)
            if timeframe is not None
            else self._config.timeframe
        )

        if reference_time_ms is not None:
            if (
                isinstance(reference_time_ms, bool)
                or not isinstance(reference_time_ms, int)
                or reference_time_ms <= 0
            ):
                raise ValidationError(
                    f"reference_time_ms must be a positive integer epoch timestamp, got {reference_time_ms!r}."
                )

        # 1. Fetch candles from exchange client
        raw_candles = self._candlestick_client.get_candles(
            symbol=valid_sym,
            timeframe=valid_tf,
            limit=self._config.candle_limit,
            now_ms=reference_time_ms,
            closed_only=True,
        )

        # 2. Strict closed-candle filtering and look-ahead bias protection
        closed_candles = [
            c
            for c in raw_candles
            if isinstance(c, Candle)
            and c.is_closed
            and (reference_time_ms is None or c.close_time <= reference_time_ms)
        ]

        # 3. Empty data or insufficient history guardrails
        if not closed_candles:
            return None

        if len(closed_candles) < self._signal_engine.min_required_history:
            return None

        # 4. Generate signal with narrow exception handling for stale or invalid data
        try:
            signal = self._signal_engine.generate_signal(
                closed_candles,
                reference_time_ms=reference_time_ms,
            )
        except (StaleDataError, ValidationError) as exc:
            logger.warning(
                "Signal generation skipped for %s/%s due to data/snapshot invalidity: %s",
                valid_sym,
                valid_tf,
                exc,
            )
            return None

        # 5. Respect alert_on_signals configuration filter (routine HOLD suppressed by default)
        if signal.signal not in self._config.alert_on_signals:
            return None

        # 6. Check deduplication before constructing full alert
        latest_candle = closed_candles[-1]
        close_ts = latest_candle.close_time

        if self._deduplicator.is_recorded(valid_sym, valid_tf, close_ts):
            return None

        # 7. Construct immutable ScannerAlert using established project fields and conventions
        gen_at = (
            reference_time_ms
            if reference_time_ms is not None
            else int(time.time() * 1000)
        )
        trend_regime = str(signal.indicators.get("trend_regime", "NEUTRAL"))
        latest_close = float(
            signal.indicators.get("latest_close", latest_candle.close_price)
        )

        alert = ScannerAlert(
            symbol=valid_sym,
            timeframe=valid_tf,
            candle_close_time=close_ts,
            signal=signal.signal,
            rationale=signal.rationale,
            trend_regime=trend_regime,
            latest_close=latest_close,
            indicators=signal.indicators,
            generated_at=gen_at,
        )

        # 8. Record in deduplicator (atomic check & insert)
        if not self._deduplicator.record_alert(alert):
            return None

        return alert

    def scan_once(
        self,
        *,
        reference_time_ms: int | None = None,
    ) -> list[ScannerAlert]:
        """Scan all configured symbols once and return newly generated alerts.

        Handles per-symbol data and analysis failures gracefully without aborting
        the scan across the remaining symbols in the watchlist.

        Args:
            reference_time_ms: Optional explicit reference timestamp in epoch ms.

        Returns:
            List of newly generated, non-duplicate ScannerAlert instances.

        Raises:
            ValidationError: If reference_time_ms is invalid.
        """
        if reference_time_ms is not None:
            if (
                isinstance(reference_time_ms, bool)
                or not isinstance(reference_time_ms, int)
                or reference_time_ms <= 0
            ):
                raise ValidationError(
                    f"reference_time_ms must be a positive integer epoch timestamp, got {reference_time_ms!r}."
                )

        alerts: list[ScannerAlert] = []
        for sym in self._config.symbols:
            try:
                alert = self.scan_symbol(
                    symbol=sym,
                    timeframe=self._config.timeframe,
                    reference_time_ms=reference_time_ms,
                )
                if alert is not None:
                    alerts.append(alert)
            except MarketDataError as exc:
                # Narrow domain exception handling: resilience against single-symbol failures
                logger.warning(
                    "Market scan error for symbol %s: %s; continuing watchlist scan.",
                    sym,
                    exc,
                )
                continue

        return alerts
