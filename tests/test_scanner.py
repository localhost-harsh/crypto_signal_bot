"""Unit Tests for Milestone 9 Scanner Data Structures, Deduplication, and Core Engine.

Comprehensive test suite verifying:
- ScannerConfig validation, normalization, domain limits, and capacity rules
- ScannerAlert construction, immutability, defensive mapping copy, and deterministic IDs
- AlertDeduplicator composite keys, normalization, FIFO eviction, and query helpers
- MarketScanner dependency injection and property access
- One-symbol and multi-symbol scanning (BUY, SELL, HOLD suppression)
- Unclosed candle filtering and reference timestamp lookahead protection
- Deduplication across repeated scans and multi-symbol watchlists
- Per-symbol error resilience in scan_once without masking programmer bugs
- Empty data, insufficient history, stale data, and invalid snapshot guardrails
- End-to-end integration with real SignalEngine and synthetic candles
"""

from __future__ import annotations

import json
import math
from dataclasses import FrozenInstanceError
from pathlib import Path
from types import MappingProxyType
from typing import Any, Sequence
from unittest.mock import patch

import pytest

from src.analysis import (
    REGIME_BEARISH,
    REGIME_BULLISH,
    REGIME_NEUTRAL,
    MarketAnalysisSnapshot,
    MarketAnalyzer,
)
from src.candlestick import Candle, CandlestickClient
from src.indicators import MACDValue
from src.market_data import (
    MarketDataError,
    NetworkError,
    StaleDataError,
    SymbolNotFoundError,
    ValidationError,
)
from src.scanner import (
    AlertDeduplicator,
    MarketScanner,
    ScannerAlert,
    ScannerConfig,
)
from src.signals import (
    SIGNAL_BUY,
    SIGNAL_HOLD,
    SIGNAL_SELL,
    SUPPORTED_SIGNALS,
    SignalEngine,
    TradingSignal,
)


# ==============================================================================
# 1. ScannerConfig Tests
# ==============================================================================

def test_scanner_config_defaults() -> None:
    """Verify default values of ScannerConfig match specifications."""
    config = ScannerConfig()
    assert config.symbols == ("BTCUSDT", "ETHUSDT")
    assert config.timeframe == "5m"
    assert config.candle_limit == 100
    assert config.poll_interval_seconds == 30.0
    assert config.alert_on_signals == (SIGNAL_BUY, SIGNAL_SELL)
    assert config.max_dedup_history == 1000


def test_scanner_config_symbol_normalization() -> None:
    """Verify lowercase and unnormalized symbols are converted to uppercase tuples."""
    config = ScannerConfig(symbols=["btcusdt", " ethusdt ", "solusdt"])
    assert config.symbols == ("BTCUSDT", "ETHUSDT", "SOLUSDT")


def test_scanner_config_frozen_immutability() -> None:
    """Verify ScannerConfig is an immutable frozen dataclass."""
    config = ScannerConfig()
    with pytest.raises(FrozenInstanceError):
        config.timeframe = "1h"  # type: ignore[misc]


@pytest.mark.parametrize(
    "invalid_symbols,err_match",
    [
        ([], "cannot be empty"),
        ((), "cannot be empty"),
        ("BTCUSDT", "collection of symbol strings"),  # string passed instead of collection
        (b"BTCUSDT", "collection of symbol strings"),
        (123, "collection of strings"),
        (None, "collection of strings"),
        (["BTCUSDT", "btcusdt"], "Duplicate symbol"),  # duplicate after normalization
        (["BTCUSDT", "BTCUSDT"], "Duplicate symbol"),
        (["INVALID!"], "Invalid symbol"),
        ([""], "Invalid symbol"),
        ([123], "must be a string"),
        ([True], "must be a string"),
    ],
)
def test_scanner_config_invalid_symbols(invalid_symbols: object, err_match: str) -> None:
    """Verify empty, malformed, non-collection, or duplicate symbols raise ValidationError."""
    with pytest.raises(ValidationError, match=err_match):
        ScannerConfig(symbols=invalid_symbols)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "invalid_tf",
    ["", " ", "invalid", "10m", "5M", 123, True, False, None],
)
def test_scanner_config_invalid_timeframe(invalid_tf: object) -> None:
    """Verify invalid candlestick interval timeframes raise ValidationError."""
    with pytest.raises(ValidationError):
        ScannerConfig(timeframe=invalid_tf)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "invalid_limit",
    [0, -1, -100, 1001, 2000, True, False, "100", None, 50.5],
)
def test_scanner_config_invalid_candle_limit(invalid_limit: object) -> None:
    """Verify non-positive, boolean, or limit > 1000 raise ValidationError via domain validator."""
    with pytest.raises(ValidationError):
        ScannerConfig(candle_limit=invalid_limit)  # type: ignore[arg-type]


@pytest.mark.parametrize("valid_limit", [1, 50, 100, 500, 1000])
def test_scanner_config_valid_candle_limit_boundaries(valid_limit: int) -> None:
    """Verify valid candle_limit boundaries [1, 1000] are accepted."""
    config = ScannerConfig(candle_limit=valid_limit)
    assert config.candle_limit == valid_limit


@pytest.mark.parametrize(
    "invalid_poll",
    [0.0, -1.0, -30.0, True, False, "30.0", None, float("nan"), float("inf"), float("-inf")],
)
def test_scanner_config_invalid_poll_interval(invalid_poll: object) -> None:
    """Verify non-positive, non-numeric, or non-finite polling intervals raise ValidationError."""
    with pytest.raises(ValidationError):
        ScannerConfig(poll_interval_seconds=invalid_poll)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "invalid_signals,err_match",
    [
        ([], "cannot be empty"),
        ((), "cannot be empty"),
        ("BUY", "collection of signals"),  # string instead of collection
        (["INVALID"], "Invalid signal"),
        ([SIGNAL_BUY, "UNKNOWN"], "Invalid signal"),
        ([SIGNAL_BUY, "buy"], "Duplicate signal"),
        ([123], "Signal must be string"),
        (None, "collection"),
    ],
)
def test_scanner_config_invalid_alert_on_signals(invalid_signals: object, err_match: str) -> None:
    """Verify invalid signal filters raise ValidationError."""
    with pytest.raises(ValidationError, match=err_match):
        ScannerConfig(alert_on_signals=invalid_signals)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "invalid_dedup",
    [0, -1, -100, True, False, "1000", None, 100.5],
)
def test_scanner_config_invalid_max_dedup_history(invalid_dedup: object) -> None:
    """Verify non-positive or non-integer max_dedup_history values raise ValidationError."""
    with pytest.raises(ValidationError):
        ScannerConfig(max_dedup_history=invalid_dedup)  # type: ignore[arg-type]


def test_scanner_config_dedup_capacity_relative_to_watchlist() -> None:
    """Verify max_dedup_history must be at least len(symbols) to prevent watchlist self-eviction."""
    # 3 symbols but max_dedup_history=2 -> Rejected
    with pytest.raises(ValidationError, match="must be at least the number of configured symbols"):
        ScannerConfig(symbols=["BTCUSDT", "ETHUSDT", "SOLUSDT"], max_dedup_history=2)

    # 3 symbols with max_dedup_history=3 -> Accepted
    config = ScannerConfig(symbols=["BTCUSDT", "ETHUSDT", "SOLUSDT"], max_dedup_history=3)
    assert config.max_dedup_history == 3


# ==============================================================================
# 2. ScannerAlert Tests
# ==============================================================================

def test_scanner_alert_valid_construction_and_immutability() -> None:
    """Verify valid ScannerAlert construction, alert_id derivation, and immutability."""
    raw_indicators = {
        "latest_close": 68000.0,
        "fast_sma": 67500.0,
        "slow_sma": 67000.0,
        "rsi": 58.5,
        "macd_histogram": 42.0,
    }
    alert = ScannerAlert(
        symbol="btcusdt",
        timeframe="5m",
        candle_close_time=1_700_000_299_999,
        signal=SIGNAL_BUY,
        rationale="Bullish trend alignment and confirmed RSI momentum.",
        trend_regime="BULLISH",
        latest_close=68000.0,
        indicators=raw_indicators,
        generated_at=1_700_000_305_000,
    )

    # Normalized fields
    assert alert.symbol == "BTCUSDT"
    assert alert.timeframe == "5m"
    assert alert.candle_close_time == 1_700_000_299_999
    assert alert.signal == SIGNAL_BUY
    assert alert.trend_regime == "BULLISH"
    assert alert.latest_close == 68000.0
    assert alert.generated_at == 1_700_000_305_000

    # Deterministic alert_id derived from candle evaluation identity
    assert alert.alert_id == "BTCUSDT_5m_1700000299999"

    # Frozen immutability
    with pytest.raises(FrozenInstanceError):
        alert.signal = SIGNAL_SELL  # type: ignore[misc]


def test_scanner_alert_defensive_copying_and_readonly_indicators() -> None:
    """Verify indicator metadata is defensively copied and wrapped in MappingProxyType."""
    raw_indicators = {"rsi": 65.0, "atr": 120.0}
    alert = ScannerAlert(
        symbol="BTCUSDT",
        timeframe="5m",
        candle_close_time=1_700_000_299_999,
        signal=SIGNAL_BUY,
        rationale="Valid test rationale",
        trend_regime="BULLISH",
        latest_close=68000.0,
        indicators=raw_indicators,
        generated_at=1_700_000_305_000,
    )

    # 1. Modifying the caller's input dictionary does not mutate alert.indicators
    raw_indicators["rsi"] = 999.0
    assert alert.indicators["rsi"] == 65.0

    # 2. Indicators is read-only MappingProxyType
    assert isinstance(alert.indicators, MappingProxyType)
    with pytest.raises(TypeError):
        alert.indicators["rsi"] = 80.0  # type: ignore[index]


@pytest.mark.parametrize(
    "kwargs,err_match",
    [
        ({"symbol": ""}, "Invalid symbol"),
        ({"symbol": "INVALID!"}, "Invalid symbol"),
        ({"timeframe": "invalid_tf"}, "Unsupported timeframe"),
        ({"candle_close_time": 0}, "candle_close_time"),
        ({"candle_close_time": -100}, "candle_close_time"),
        ({"candle_close_time": True}, "candle_close_time"),
        ({"candle_close_time": "1700000299999"}, "candle_close_time"),
        ({"signal": "INVALID_SIGNAL"}, "Invalid alert signal"),
        ({"rationale": ""}, "rationale"),
        ({"rationale": "   "}, "rationale"),
        ({"trend_regime": "SIDEWAYS"}, "trend_regime"),
        ({"latest_close": 0.0}, "latest_close"),
        ({"latest_close": -10.0}, "latest_close"),
        ({"latest_close": True}, "latest_close"),
        ({"latest_close": float("nan")}, "latest_close"),
        ({"latest_close": float("inf")}, "latest_close"),
        ({"generated_at": 0}, "generated_at"),
        ({"generated_at": -50}, "generated_at"),
        ({"generated_at": True}, "generated_at"),
        ({"indicators": "not_a_dict"}, "indicators"),
        ({"indicators": {123: 10.0}}, "Indicator key must be str"),
        ({"indicators": {"bad_val": [1, 2, 3]}}, "must be scalar"),
        ({"indicators": {"nan_val": float("nan")}}, "finite float"),
    ],
)
def test_scanner_alert_validation(kwargs: dict[str, object], err_match: str) -> None:
    """Verify invalid alert fields raise ValidationError."""
    base_args: dict[str, object] = {
        "symbol": "BTCUSDT",
        "timeframe": "5m",
        "candle_close_time": 1_700_000_299_999,
        "signal": SIGNAL_BUY,
        "rationale": "Test rationale",
        "trend_regime": "BULLISH",
        "latest_close": 68000.0,
        "indicators": {"rsi": 50.0},
        "generated_at": 1_700_000_305_000,
    }
    base_args.update(kwargs)
    with pytest.raises(ValidationError, match=err_match):
        ScannerAlert(**base_args)  # type: ignore[arg-type]


# ==============================================================================
# 3. AlertDeduplicator Tests
# ==============================================================================

def test_deduplicator_initial_state_and_recording() -> None:
    """Verify unseen keys are recorded once and report duplicate on repeated checks."""
    dedup = AlertDeduplicator(max_history=100)
    assert dedup.size == 0
    assert dedup.max_history == 100

    # 1. First check: unseen
    assert not dedup.is_recorded("BTCUSDT", "5m", 1_700_000_299_999)
    assert not dedup.is_duplicate("BTCUSDT", "5m", 1_700_000_299_999)

    # 2. Record new key: returns True
    recorded = dedup.record("BTCUSDT", "5m", 1_700_000_299_999)
    assert recorded is True
    assert dedup.size == 1

    # 3. Subsequent check: reported as duplicate
    assert dedup.is_recorded("BTCUSDT", "5m", 1_700_000_299_999)
    assert dedup.is_duplicate("BTCUSDT", "5m", 1_700_000_299_999)

    # 4. Attempt to re-record: returns False, size unchanged
    re_recorded = dedup.record("BTCUSDT", "5m", 1_700_000_299_999)
    assert re_recorded is False
    assert dedup.size == 1


def test_deduplicator_symbol_normalization() -> None:
    """Verify symbol normalization applies to deduplication keys."""
    dedup = AlertDeduplicator()
    dedup.record("btcusdt", "5m", 1_700_000_299_999)

    # Both lowercase and uppercase resolve to duplicate
    assert dedup.is_recorded("BTCUSDT", "5m", 1_700_000_299_999)
    assert dedup.is_recorded(" btcusdt ", "5m", 1_700_000_299_999)
    assert not dedup.record("BTCUSDT", "5m", 1_700_000_299_999)


def test_deduplicator_composite_key_independence() -> None:
    """Verify distinct symbols, timeframes, or timestamps produce independent keys."""
    dedup = AlertDeduplicator()
    t1 = 1_700_000_299_999
    t2 = 1_700_000_599_999

    dedup.record("BTCUSDT", "5m", t1)
    assert dedup.size == 1

    # Different symbol -> unseen
    assert not dedup.is_recorded("ETHUSDT", "5m", t1)
    # Different timeframe -> unseen
    assert not dedup.is_recorded("BTCUSDT", "15m", t1)
    # Different candle close time -> unseen
    assert not dedup.is_recorded("BTCUSDT", "5m", t2)

    # Record them all
    assert dedup.record("ETHUSDT", "5m", t1)
    assert dedup.record("BTCUSDT", "15m", t1)
    assert dedup.record("BTCUSDT", "5m", t2)
    assert dedup.size == 4


def test_deduplicator_keyed_to_candle_identity_regardless_of_signal() -> None:
    """Deduplication is keyed to candle identity, preventing separate alerts for BUY and SELL on same candle."""
    dedup = AlertDeduplicator()
    close_ts = 1_700_000_299_999

    alert_buy = ScannerAlert(
        symbol="BTCUSDT",
        timeframe="5m",
        candle_close_time=close_ts,
        signal=SIGNAL_BUY,
        rationale="Buy evaluation",
        trend_regime="BULLISH",
        latest_close=68000.0,
        indicators={"rsi": 55.0},
        generated_at=1_700_000_305_000,
    )
    alert_sell = ScannerAlert(
        symbol="BTCUSDT",
        timeframe="5m",
        candle_close_time=close_ts,
        signal=SIGNAL_SELL,
        rationale="Hypothetical conflicting sell evaluation",
        trend_regime="BEARISH",
        latest_close=68000.0,
        indicators={"rsi": 45.0},
        generated_at=1_700_000_305_500,
    )

    # Record BUY alert
    assert dedup.record_alert(alert_buy) is True

    # Re-recording with SELL alert for the exact same candle must report duplicate
    assert dedup.record_alert(alert_sell) is False
    assert dedup.size == 1


def test_deduplicator_bounded_capacity_and_fifo_eviction() -> None:
    """Verify deduplicator enforces max_history capacity and evicts oldest-recorded keys."""
    capacity = 3
    dedup = AlertDeduplicator(max_history=capacity)

    ts_base = 1_700_000_000_000
    # Record 3 keys (fills capacity)
    dedup.record("BTCUSDT", "5m", ts_base + 1)
    dedup.record("BTCUSDT", "5m", ts_base + 2)
    dedup.record("BTCUSDT", "5m", ts_base + 3)
    assert dedup.size == 3

    # All 3 are recorded
    assert dedup.is_recorded("BTCUSDT", "5m", ts_base + 1)
    assert dedup.is_recorded("BTCUSDT", "5m", ts_base + 2)
    assert dedup.is_recorded("BTCUSDT", "5m", ts_base + 3)

    # Record 4th key: evicts oldest (ts_base + 1)
    dedup.record("BTCUSDT", "5m", ts_base + 4)
    assert dedup.size == 3

    # Oldest key has been evicted
    assert not dedup.is_recorded("BTCUSDT", "5m", ts_base + 1)
    # Newer keys remain
    assert dedup.is_recorded("BTCUSDT", "5m", ts_base + 2)
    assert dedup.is_recorded("BTCUSDT", "5m", ts_base + 3)
    assert dedup.is_recorded("BTCUSDT", "5m", ts_base + 4)

    # An evicted key can be recorded again after eviction
    assert dedup.record("BTCUSDT", "5m", ts_base + 1) is True
    # Now ts_base + 2 should have been evicted
    assert not dedup.is_recorded("BTCUSDT", "5m", ts_base + 2)


@pytest.mark.parametrize(
    "invalid_cap",
    [0, -1, -50, True, False, "100", None, 10.5],
)
def test_deduplicator_invalid_capacity(invalid_cap: object) -> None:
    """Verify non-positive or boolean capacities raise ValidationError."""
    with pytest.raises(ValidationError):
        AlertDeduplicator(max_history=invalid_cap)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "sym,tf,ts,err_match",
    [
        ("", "5m", 1_000, "Invalid symbol"),
        ("INVALID!", "5m", 1_000, "Invalid symbol"),
        ("BTCUSDT", "bad_tf", 1_000, "Unsupported timeframe"),
        ("BTCUSDT", "5m", 0, "candle_close_time"),
        ("BTCUSDT", "5m", -10, "candle_close_time"),
        ("BTCUSDT", "5m", True, "candle_close_time"),
        ("BTCUSDT", "5m", "1000", "candle_close_time"),
    ],
)
def test_deduplicator_invalid_key_components(sym: str, tf: str, ts: object, err_match: str) -> None:
    """Verify invalid key components raise ValidationError."""
    dedup = AlertDeduplicator()
    with pytest.raises(ValidationError, match=err_match):
        dedup.is_recorded(sym, tf, ts)  # type: ignore[arg-type]

    with pytest.raises(ValidationError, match=err_match):
        dedup.record(sym, tf, ts)  # type: ignore[arg-type]


def test_deduplicator_clear_and_record_alert_type_check() -> None:
    """Verify clear() empties registry and record_alert validates type."""
    dedup = AlertDeduplicator()
    dedup.record("BTCUSDT", "5m", 1_700_000_000_000)
    assert dedup.size == 1

    dedup.clear()
    assert dedup.size == 0
    assert not dedup.is_recorded("BTCUSDT", "5m", 1_700_000_000_000)

    # record_alert rejects non-ScannerAlert
    with pytest.raises(ValidationError, match="Expected ScannerAlert instance"):
        dedup.record_alert("not_an_alert")  # type: ignore[arg-type]


def test_deduplicator_query_helpers() -> None:
    """Verify is_recorded_alert and is_duplicate_alert query methods."""
    dedup = AlertDeduplicator()
    alert = ScannerAlert(
        symbol="BTCUSDT",
        timeframe="5m",
        candle_close_time=1_700_000_000_000,
        signal=SIGNAL_BUY,
        rationale="Test",
        trend_regime="BULLISH",
        latest_close=100.0,
        indicators={"rsi": 50.0},
        generated_at=1_700_000_001_000,
    )

    assert not dedup.is_recorded_alert(alert)
    assert not dedup.is_duplicate_alert(alert)

    assert dedup.record_alert(alert) is True

    assert dedup.is_recorded_alert(alert) is True
    assert dedup.is_duplicate_alert(alert) is True

    with pytest.raises(ValidationError, match="Expected ScannerAlert instance"):
        dedup.is_recorded_alert("invalid")  # type: ignore[arg-type]


def test_deduplicator_unrecord_and_unrecord_alert() -> None:
    """Verify unrecord and unrecord_alert remove candle keys from the registry."""
    dedup = AlertDeduplicator()
    alert = ScannerAlert(
        symbol="BTCUSDT",
        timeframe="5m",
        candle_close_time=1_700_000_000_000,
        signal=SIGNAL_BUY,
        rationale="Test",
        trend_regime="BULLISH",
        latest_close=100.0,
        indicators={"rsi": 50.0},
        generated_at=1_700_000_001_000,
    )

    # 1. Recording alert
    assert dedup.record_alert(alert) is True
    assert dedup.is_recorded_alert(alert) is True
    assert dedup.size == 1

    # 2. Unrecording alert
    assert dedup.unrecord_alert(alert) is True
    assert dedup.is_recorded_alert(alert) is False
    assert dedup.size == 0

    # 3. Unrecording an absent key returns False
    assert dedup.unrecord_alert(alert) is False
    assert dedup.unrecord("BTCUSDT", "5m", 1_700_000_000_000) is False

    # 4. Direct unrecord by key
    dedup.record("ETHUSDT", "15m", 1_700_000_100_000)
    assert dedup.is_recorded("ETHUSDT", "15m", 1_700_000_100_000) is True
    assert dedup.unrecord("ethusdt", "15m", 1_700_000_100_000) is True  # normalizes symbol
    assert dedup.is_recorded("ETHUSDT", "15m", 1_700_000_100_000) is False

    # 5. Type checking on unrecord_alert
    with pytest.raises(ValidationError, match="Expected ScannerAlert instance"):
        dedup.unrecord_alert("not_an_alert")  # type: ignore[arg-type]


# ==============================================================================
# Helper Factories and Test Doubles for MarketScanner
# ==============================================================================

def make_test_candle(
    index: int,
    symbol: str = "BTCUSDT",
    timeframe: str = "5m",
    open_price: float = 100.0,
    high_price: float = 105.0,
    low_price: float = 95.0,
    close_price: float = 100.0,
    volume: float = 10.0,
    is_closed: bool = True,
    duration_ms: int = 300_000,
    base_time_ms: int = 1_700_000_000_000,
) -> Candle:
    """Create a validated test candle with deterministic timestamps."""
    open_time = base_time_ms + index * duration_ms
    close_time = open_time + duration_ms - 1
    return Candle(
        symbol=symbol,
        timeframe=timeframe,
        open_time=open_time,
        open_price=open_price,
        high_price=high_price,
        low_price=low_price,
        close_price=close_price,
        volume=volume,
        close_time=close_time,
        is_closed=is_closed,
    )


class StubCandlestickClient(CandlestickClient):
    """Test double for CandlestickClient providing predetermined candle responses."""

    def __init__(
        self,
        candle_map: dict[tuple[str, str], list[Candle]] | None = None,
        error_map: dict[str, Exception] | None = None,
    ) -> None:
        super().__init__()
        self.candle_map: dict[tuple[str, str], list[Candle]] = candle_map or {}
        self.error_map: dict[str, Exception] = error_map or {}
        self.call_history: list[dict[str, Any]] = []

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
        self.call_history.append({
            "symbol": symbol,
            "timeframe": timeframe,
            "limit": limit,
            "now_ms": now_ms,
            "closed_only": closed_only,
        })
        if symbol in self.error_map:
            raise self.error_map[symbol]
        tf = timeframe or "5m"
        return list(self.candle_map.get((symbol, tf), []))


class StubSignalEngine(SignalEngine):
    """Test double for SignalEngine allowing injected signals or exceptions."""

    def __init__(
        self,
        canned_signal: TradingSignal | None = None,
        exception_to_raise: Exception | None = None,
        min_history: int = 50,
    ) -> None:
        super().__init__()
        self.canned_signal = canned_signal
        self.exception_to_raise = exception_to_raise
        self._min_history = min_history
        self.evaluated_candles: list[Sequence[Candle]] = []

    @property
    def min_required_history(self) -> int:
        return self._min_history

    def generate_signal(
        self,
        candles: Sequence[Candle],
        *,
        reference_time_ms: int | None = None,
    ) -> TradingSignal:
        self.evaluated_candles.append(candles)
        if self.exception_to_raise is not None:
            raise self.exception_to_raise
        if self.canned_signal is not None:
            return self.canned_signal
        return super().generate_signal(candles, reference_time_ms=reference_time_ms)


# ==============================================================================
# 4. MarketScanner Dependency Injection & Property Tests
# ==============================================================================

def test_market_scanner_dependency_injection_type_validation() -> None:
    """Verify MarketScanner rejects non-instance or invalid dependencies."""
    config = ScannerConfig()
    client = StubCandlestickClient()
    engine = StubSignalEngine()

    with pytest.raises(ValidationError, match="Expected ScannerConfig instance"):
        MarketScanner("not-a-config", client, engine)  # type: ignore[arg-type]

    with pytest.raises(ValidationError, match="Expected CandlestickClient instance"):
        MarketScanner(config, "not-a-client", engine)  # type: ignore[arg-type]

    with pytest.raises(ValidationError, match="Expected SignalEngine instance"):
        MarketScanner(config, client, "not-an-engine")  # type: ignore[arg-type]

    with pytest.raises(ValidationError, match="Expected AlertDeduplicator instance"):
        MarketScanner(config, client, engine, deduplicator="not-a-dedup")  # type: ignore[arg-type]


def test_market_scanner_dedup_capacity_injection_check() -> None:
    """Verify MarketScanner rejects injected deduplicator with capacity < watchlist size."""
    config = ScannerConfig(symbols=["BTCUSDT", "ETHUSDT", "SOLUSDT"], max_dedup_history=100)
    client = StubCandlestickClient()
    engine = StubSignalEngine()
    too_small_dedup = AlertDeduplicator(max_history=2)

    with pytest.raises(ValidationError, match="AlertDeduplicator capacity .* must be at least"):
        MarketScanner(config, client, engine, deduplicator=too_small_dedup)


def test_market_scanner_properties_and_defaults() -> None:
    """Verify scanner exposes properties and initializes default deduplicator from config."""
    config = ScannerConfig(max_dedup_history=500)
    client = StubCandlestickClient()
    engine = StubSignalEngine()

    scanner = MarketScanner(config, client, engine)
    assert scanner.config == config
    assert scanner.candlestick_client == client
    assert scanner.signal_engine == engine
    assert isinstance(scanner.deduplicator, AlertDeduplicator)
    assert scanner.deduplicator.max_history == 500


# ==============================================================================
# 5. MarketScanner.scan_symbol Tests
# ==============================================================================

def test_scan_symbol_buy_alert_construction() -> None:
    """Verify scan_symbol produces a valid ScannerAlert on eligible BUY signal."""
    symbol = "BTCUSDT"
    candles = [make_test_candle(i, symbol=symbol, close_price=100.0 + i) for i in range(50)]
    latest_close = candles[-1].close_price
    close_ts = candles[-1].close_time

    canned_sig = TradingSignal(
        symbol=symbol,
        timeframe="5m",
        timestamp=close_ts,
        signal=SIGNAL_BUY,
        rationale="Strong bullish momentum detected.",
        indicators=MappingProxyType({
            "latest_close": latest_close,
            "trend_regime": REGIME_BULLISH,
            "rsi": 62.5,
        }),
    )

    client = StubCandlestickClient(candle_map={(symbol, "5m"): candles})
    engine = StubSignalEngine(canned_signal=canned_sig, min_history=50)
    config = ScannerConfig(symbols=[symbol], alert_on_signals=(SIGNAL_BUY, SIGNAL_SELL))
    scanner = MarketScanner(config, client, engine)

    alert = scanner.scan_symbol(symbol, reference_time_ms=close_ts + 5000)

    assert alert is not None
    assert alert.symbol == symbol
    assert alert.timeframe == "5m"
    assert alert.candle_close_time == close_ts
    assert alert.signal == SIGNAL_BUY
    assert alert.rationale == "Strong bullish momentum detected."
    assert alert.trend_regime == REGIME_BULLISH
    assert alert.latest_close == latest_close
    assert alert.alert_id == f"{symbol}_5m_{close_ts}"
    assert alert.generated_at == close_ts + 5000

    # Verify deduplicator has recorded this alert
    assert scanner.deduplicator.is_recorded(symbol, "5m", close_ts)
    assert scanner.deduplicator.is_recorded_alert(alert)


def test_scan_symbol_sell_alert_construction() -> None:
    """Verify scan_symbol produces a valid ScannerAlert on eligible SELL signal."""
    symbol = "ETHUSDT"
    candles = [make_test_candle(i, symbol=symbol, close_price=2000.0 - i) for i in range(50)]
    close_ts = candles[-1].close_time

    canned_sig = TradingSignal(
        symbol=symbol,
        timeframe="5m",
        timestamp=close_ts,
        signal=SIGNAL_SELL,
        rationale="Bearish breakdown confirmed.",
        indicators=MappingProxyType({
            "latest_close": candles[-1].close_price,
            "trend_regime": REGIME_BEARISH,
            "rsi": 38.0,
        }),
    )

    client = StubCandlestickClient(candle_map={(symbol, "5m"): candles})
    engine = StubSignalEngine(canned_signal=canned_sig, min_history=50)
    config = ScannerConfig(symbols=[symbol])
    scanner = MarketScanner(config, client, engine)

    alert = scanner.scan_symbol(symbol)
    assert alert is not None
    assert alert.signal == SIGNAL_SELL
    assert alert.trend_regime == REGIME_BEARISH


def test_scan_symbol_hold_suppression_default() -> None:
    """Verify routine HOLD signals are suppressed by default and not alerted or recorded."""
    symbol = "BTCUSDT"
    candles = [make_test_candle(i, symbol=symbol) for i in range(50)]
    close_ts = candles[-1].close_time

    canned_sig = TradingSignal(
        symbol=symbol,
        timeframe="5m",
        timestamp=close_ts,
        signal=SIGNAL_HOLD,
        rationale="Neutral chop, holding.",
        indicators=MappingProxyType({"latest_close": 100.0, "trend_regime": REGIME_NEUTRAL}),
    )

    client = StubCandlestickClient(candle_map={(symbol, "5m"): candles})
    engine = StubSignalEngine(canned_signal=canned_sig, min_history=50)
    scanner = MarketScanner(ScannerConfig(symbols=[symbol]), client, engine)

    alert = scanner.scan_symbol(symbol)
    assert alert is None
    # Deduplicator should remain empty since no alert was produced
    assert scanner.deduplicator.size == 0


def test_scan_symbol_hold_alert_when_configured() -> None:
    """Verify HOLD alerts are emitted when alert_on_signals explicitly includes HOLD."""
    symbol = "BTCUSDT"
    candles = [make_test_candle(i, symbol=symbol) for i in range(50)]
    close_ts = candles[-1].close_time

    canned_sig = TradingSignal(
        symbol=symbol,
        timeframe="5m",
        timestamp=close_ts,
        signal=SIGNAL_HOLD,
        rationale="Hold configured.",
        indicators=MappingProxyType({"latest_close": 100.0, "trend_regime": REGIME_NEUTRAL}),
    )

    client = StubCandlestickClient(candle_map={(symbol, "5m"): candles})
    engine = StubSignalEngine(canned_signal=canned_sig, min_history=50)
    config = ScannerConfig(symbols=[symbol], alert_on_signals=(SIGNAL_BUY, SIGNAL_SELL, SIGNAL_HOLD))
    scanner = MarketScanner(config, client, engine)

    alert = scanner.scan_symbol(symbol)
    assert alert is not None
    assert alert.signal == SIGNAL_HOLD
    assert scanner.deduplicator.size == 1


def test_scan_symbol_filters_unclosed_candles() -> None:
    """Verify forming (unclosed) candles are filtered out before signal evaluation."""
    symbol = "BTCUSDT"
    # 50 closed candles + 1 unclosed candle at end
    candles = [make_test_candle(i, symbol=symbol, is_closed=True) for i in range(50)]
    candles.append(make_test_candle(50, symbol=symbol, is_closed=False))

    closed_close_ts = candles[49].close_time
    canned_sig = TradingSignal(
        symbol=symbol,
        timeframe="5m",
        timestamp=closed_close_ts,
        signal=SIGNAL_BUY,
        rationale="Buy on closed candle.",
        indicators=MappingProxyType({"latest_close": 100.0, "trend_regime": REGIME_BULLISH}),
    )

    client = StubCandlestickClient(candle_map={(symbol, "5m"): candles})
    engine = StubSignalEngine(canned_signal=canned_sig, min_history=50)
    scanner = MarketScanner(ScannerConfig(symbols=[symbol]), client, engine)

    alert = scanner.scan_symbol(symbol)
    assert alert is not None
    # Alert timestamp must match the closed candle, not the forming candle
    assert alert.candle_close_time == closed_close_ts
    # Engine must only have received the 50 closed candles
    assert len(engine.evaluated_candles[0]) == 50


def test_scan_symbol_reference_time_filters_future_candles() -> None:
    """Verify candles closing after reference_time_ms are filtered out (look-ahead protection)."""
    symbol = "BTCUSDT"
    # Candle 0 closes at t0, Candle 1 closes at t1
    c0 = make_test_candle(0, symbol=symbol, base_time_ms=1_000_000)
    c1 = make_test_candle(1, symbol=symbol, base_time_ms=1_000_000)
    # Suppose min_history=1
    client = StubCandlestickClient(candle_map={(symbol, "5m"): [c0, c1]})

    canned_sig = TradingSignal(
        symbol=symbol,
        timeframe="5m",
        timestamp=c0.close_time,
        signal=SIGNAL_BUY,
        rationale="Only c0 evaluated.",
        indicators=MappingProxyType({"latest_close": 100.0, "trend_regime": REGIME_BULLISH}),
    )
    engine = StubSignalEngine(canned_signal=canned_sig, min_history=1)
    scanner = MarketScanner(ScannerConfig(symbols=[symbol]), client, engine)

    # Reference time set between c0.close_time and c1.close_time
    ref_time = c0.close_time + 1000
    alert = scanner.scan_symbol(symbol, reference_time_ms=ref_time)

    assert alert is not None
    assert alert.candle_close_time == c0.close_time
    assert len(engine.evaluated_candles[0]) == 1
    assert engine.evaluated_candles[0][0] == c0


def test_scan_symbol_empty_candles_returns_none() -> None:
    """Verify empty candle response returns None without raising errors."""
    client = StubCandlestickClient(candle_map={("BTCUSDT", "5m"): []})
    engine = StubSignalEngine()
    scanner = MarketScanner(ScannerConfig(), client, engine)

    assert scanner.scan_symbol("BTCUSDT") is None
    assert len(engine.evaluated_candles) == 0


def test_scan_symbol_insufficient_history_returns_none() -> None:
    """Verify insufficient candle history returns None without generating alerts."""
    candles = [make_test_candle(i) for i in range(10)]  # Only 10 candles
    client = StubCandlestickClient(candle_map={("BTCUSDT", "5m"): candles})
    engine = StubSignalEngine(min_history=50)  # Requires 50
    scanner = MarketScanner(ScannerConfig(), client, engine)

    assert scanner.scan_symbol("BTCUSDT") is None
    assert len(engine.evaluated_candles) == 0


def test_scan_symbol_stale_data_returns_none() -> None:
    """Verify stale data exception from signal engine is caught and returns None."""
    candles = [make_test_candle(i) for i in range(50)]
    client = StubCandlestickClient(candle_map={("BTCUSDT", "5m"): candles})
    engine = StubSignalEngine(
        exception_to_raise=StaleDataError("Candle data exceeds freshness threshold.")
    )
    scanner = MarketScanner(ScannerConfig(), client, engine)

    assert scanner.scan_symbol("BTCUSDT") is None


def test_scan_symbol_invalid_snapshot_returns_none() -> None:
    """Verify ValidationError on snapshot data is caught and returns None."""
    candles = [make_test_candle(i) for i in range(50)]
    client = StubCandlestickClient(candle_map={("BTCUSDT", "5m"): candles})
    engine = StubSignalEngine(
        exception_to_raise=ValidationError("Snapshot timestamp mismatch.")
    )
    scanner = MarketScanner(ScannerConfig(), client, engine)

    assert scanner.scan_symbol("BTCUSDT") is None


def test_scan_symbol_transport_error_propagates() -> None:
    """Verify transport errors from client propagate to caller for single symbol scan."""
    client = StubCandlestickClient(error_map={"FAILUSDT": NetworkError("Connection timed out.")})
    engine = StubSignalEngine()
    scanner = MarketScanner(ScannerConfig(symbols=["FAILUSDT"]), client, engine)

    with pytest.raises(NetworkError, match="Connection timed out"):
        scanner.scan_symbol("FAILUSDT")


@pytest.mark.parametrize(
    "sym,tf,ref,err_match",
    [
        ("", "5m", None, "Invalid symbol"),
        ("INVALID!", "5m", None, "Invalid symbol"),
        (123, "5m", None, "must be a string"),
        ("BTCUSDT", "bad_tf", None, "Unsupported timeframe"),
        ("BTCUSDT", "5m", 0, "reference_time_ms"),
        ("BTCUSDT", "5m", -10, "reference_time_ms"),
        ("BTCUSDT", "5m", True, "reference_time_ms"),
        ("BTCUSDT", "5m", "1000", "reference_time_ms"),
    ],
)
def test_scan_symbol_invalid_arguments_validation(
    sym: object, tf: object, ref: object, err_match: str
) -> None:
    """Verify scan_symbol validates arguments strictly."""
    client = StubCandlestickClient()
    engine = StubSignalEngine()
    scanner = MarketScanner(ScannerConfig(), client, engine)

    with pytest.raises(ValidationError, match=err_match):
        scanner.scan_symbol(sym, tf, reference_time_ms=ref)  # type: ignore[arg-type]


def test_scan_symbol_deduplication_subsequent_call_returns_none() -> None:
    """Verify repeating scan_symbol on the same candle produces an alert once, then returns None."""
    symbol = "BTCUSDT"
    candles = [make_test_candle(i, symbol=symbol) for i in range(50)]
    close_ts = candles[-1].close_time

    canned_sig = TradingSignal(
        symbol=symbol,
        timeframe="5m",
        timestamp=close_ts,
        signal=SIGNAL_BUY,
        rationale="Buy",
        indicators=MappingProxyType({"latest_close": 100.0, "trend_regime": REGIME_BULLISH}),
    )
    client = StubCandlestickClient(candle_map={(symbol, "5m"): candles})
    engine = StubSignalEngine(canned_signal=canned_sig, min_history=50)
    scanner = MarketScanner(ScannerConfig(symbols=[symbol]), client, engine)

    # First call: produces alert
    first_alert = scanner.scan_symbol(symbol)
    assert first_alert is not None
    assert scanner.deduplicator.size == 1

    # Second call (same closed candle): suppressed as duplicate
    second_alert = scanner.scan_symbol(symbol)
    assert second_alert is None
    assert scanner.deduplicator.size == 1


def test_scan_symbol_custom_timeframe_override() -> None:
    """Verify scan_symbol can evaluate custom timeframe overriding config.timeframe."""
    symbol = "BTCUSDT"
    candles_1h = [make_test_candle(i, symbol=symbol, timeframe="1h") for i in range(50)]
    close_ts = candles_1h[-1].close_time

    canned_sig = TradingSignal(
        symbol=symbol,
        timeframe="1h",
        timestamp=close_ts,
        signal=SIGNAL_BUY,
        rationale="1h Buy",
        indicators=MappingProxyType({"latest_close": 100.0, "trend_regime": REGIME_BULLISH}),
    )
    client = StubCandlestickClient(candle_map={(symbol, "1h"): candles_1h})
    engine = StubSignalEngine(canned_signal=canned_sig, min_history=50)
    config = ScannerConfig(symbols=[symbol], timeframe="5m")
    scanner = MarketScanner(config, client, engine)

    alert = scanner.scan_symbol(symbol, timeframe="1h")
    assert alert is not None
    assert alert.timeframe == "1h"
    assert alert.alert_id == f"{symbol}_1h_{close_ts}"


# ==============================================================================
# 6. MarketScanner.scan_once Tests
# ==============================================================================

def test_scan_once_multi_symbol_success() -> None:
    """Verify scan_once evaluates full configured watchlist and returns generated alerts."""
    symbols = ("BTCUSDT", "ETHUSDT")
    candles_btc = [make_test_candle(i, symbol="BTCUSDT") for i in range(50)]
    candles_eth = [make_test_candle(i, symbol="ETHUSDT") for i in range(50)]

    ts_btc = candles_btc[-1].close_time
    ts_eth = candles_eth[-1].close_time

    sig_btc = TradingSignal(
        symbol="BTCUSDT",
        timeframe="5m",
        timestamp=ts_btc,
        signal=SIGNAL_BUY,
        rationale="BTC Buy",
        indicators=MappingProxyType({"latest_close": 60000.0, "trend_regime": REGIME_BULLISH}),
    )
    sig_eth = TradingSignal(
        symbol="ETHUSDT",
        timeframe="5m",
        timestamp=ts_eth,
        signal=SIGNAL_SELL,
        rationale="ETH Sell",
        indicators=MappingProxyType({"latest_close": 3000.0, "trend_regime": REGIME_BEARISH}),
    )

    client = StubCandlestickClient(candle_map={
        ("BTCUSDT", "5m"): candles_btc,
        ("ETHUSDT", "5m"): candles_eth,
    })

    class MultiSignalEngine(SignalEngine):
        @property
        def min_required_history(self) -> int:
            return 50

        def generate_signal(self, candles: Sequence[Candle], *, reference_time_ms: int | None = None) -> TradingSignal:
            sym = candles[-1].symbol
            return sig_btc if sym == "BTCUSDT" else sig_eth

    config = ScannerConfig(symbols=symbols)
    scanner = MarketScanner(config, client, MultiSignalEngine())

    alerts = scanner.scan_once()
    assert len(alerts) == 2
    assert alerts[0].symbol == "BTCUSDT"
    assert alerts[0].signal == SIGNAL_BUY
    assert alerts[1].symbol == "ETHUSDT"
    assert alerts[1].signal == SIGNAL_SELL
    assert scanner.deduplicator.size == 2


def test_scan_once_deduplication_across_repeated_passes() -> None:
    """Verify consecutive scan_once calls produce alerts on pass 1 and zero alerts on pass 2."""
    symbols = ("BTCUSDT", "ETHUSDT")
    candles_btc = [make_test_candle(i, symbol="BTCUSDT") for i in range(50)]
    candles_eth = [make_test_candle(i, symbol="ETHUSDT") for i in range(50)]

    client = StubCandlestickClient(candle_map={
        ("BTCUSDT", "5m"): candles_btc,
        ("ETHUSDT", "5m"): candles_eth,
    })

    class MultiSignalEngine(SignalEngine):
        @property
        def min_required_history(self) -> int:
            return 50

        def generate_signal(self, candles: Sequence[Candle], *, reference_time_ms: int | None = None) -> TradingSignal:
            sym = candles[-1].symbol
            return TradingSignal(
                symbol=sym,
                timeframe="5m",
                timestamp=candles[-1].close_time,
                signal=SIGNAL_BUY,
                rationale="Buy",
                indicators=MappingProxyType({"latest_close": 100.0, "trend_regime": REGIME_BULLISH}),
            )

    config = ScannerConfig(symbols=symbols)
    scanner = MarketScanner(config, client, MultiSignalEngine())

    # Pass 1: 2 alerts generated
    alerts_1 = scanner.scan_once()
    assert len(alerts_1) == 2

    # Pass 2: Exact same closed candles -> 0 alerts generated (deduplicated)
    alerts_2 = scanner.scan_once()
    assert len(alerts_2) == 0


def test_scan_once_per_symbol_resilience_network_error() -> None:
    """Verify network error on one symbol does not abort scan of remaining symbols."""
    symbols = ("BTCUSDT", "FAILUSDT", "ETHUSDT")
    candles_btc = [make_test_candle(i, symbol="BTCUSDT") for i in range(50)]
    candles_eth = [make_test_candle(i, symbol="ETHUSDT") for i in range(50)]

    client = StubCandlestickClient(
        candle_map={
            ("BTCUSDT", "5m"): candles_btc,
            ("ETHUSDT", "5m"): candles_eth,
        },
        error_map={"FAILUSDT": NetworkError("Remote server disconnected.")},
    )

    class MultiSignalEngine(SignalEngine):
        @property
        def min_required_history(self) -> int:
            return 50

        def generate_signal(self, candles: Sequence[Candle], *, reference_time_ms: int | None = None) -> TradingSignal:
            sym = candles[-1].symbol
            return TradingSignal(
                symbol=sym,
                timeframe="5m",
                timestamp=candles[-1].close_time,
                signal=SIGNAL_BUY,
                rationale="Buy",
                indicators=MappingProxyType({"latest_close": 100.0, "trend_regime": REGIME_BULLISH}),
            )

    config = ScannerConfig(symbols=symbols)
    scanner = MarketScanner(config, client, MultiSignalEngine())

    alerts = scanner.scan_once()
    # BTCUSDT and ETHUSDT successfully scanned despite FAILUSDT network failure
    assert len(alerts) == 2
    assert alerts[0].symbol == "BTCUSDT"
    assert alerts[1].symbol == "ETHUSDT"


def test_scan_once_per_symbol_resilience_symbol_not_found() -> None:
    """Verify symbol not found on exchange does not abort watchlist scan."""
    symbols = ("UNKNOWNUSDT", "BTCUSDT")
    candles_btc = [make_test_candle(i, symbol="BTCUSDT") for i in range(50)]

    client = StubCandlestickClient(
        candle_map={("BTCUSDT", "5m"): candles_btc},
        error_map={"UNKNOWNUSDT": SymbolNotFoundError("Symbol UNKNOWNUSDT does not exist.")},
    )

    canned_sig = TradingSignal(
        symbol="BTCUSDT",
        timeframe="5m",
        timestamp=candles_btc[-1].close_time,
        signal=SIGNAL_BUY,
        rationale="Buy",
        indicators=MappingProxyType({"latest_close": 100.0, "trend_regime": REGIME_BULLISH}),
    )
    engine = StubSignalEngine(canned_signal=canned_sig, min_history=50)
    scanner = MarketScanner(ScannerConfig(symbols=symbols), client, engine)

    alerts = scanner.scan_once()
    assert len(alerts) == 1
    assert alerts[0].symbol == "BTCUSDT"


def test_scan_once_does_not_mask_programmer_errors() -> None:
    """Verify unexpected programmer errors (e.g. TypeError) are NOT caught by scan_once."""
    symbols = ("BTCUSDT",)
    client = StubCandlestickClient(
        error_map={"BTCUSDT": TypeError("Bug: unexpected NoneType")}
    )
    engine = StubSignalEngine()
    scanner = MarketScanner(ScannerConfig(symbols=symbols), client, engine)

    with pytest.raises(TypeError, match="Bug: unexpected NoneType"):
        scanner.scan_once()


@pytest.mark.parametrize(
    "invalid_ref",
    [0, -10, True, False, "1000", 50.5],
)
def test_scan_once_invalid_reference_time(invalid_ref: object) -> None:
    """Verify scan_once rejects non-positive or boolean reference_time_ms."""
    scanner = MarketScanner(ScannerConfig(), StubCandlestickClient(), StubSignalEngine())
    with pytest.raises(ValidationError, match="reference_time_ms"):
        scanner.scan_once(reference_time_ms=invalid_ref)  # type: ignore[arg-type]


def test_scan_once_all_hold_returns_empty_list() -> None:
    """Verify scan_once returns empty list when all symbols produce HOLD."""
    symbols = ("BTCUSDT", "ETHUSDT")
    candles_btc = [make_test_candle(i, symbol="BTCUSDT") for i in range(50)]
    candles_eth = [make_test_candle(i, symbol="ETHUSDT") for i in range(50)]

    client = StubCandlestickClient(candle_map={
        ("BTCUSDT", "5m"): candles_btc,
        ("ETHUSDT", "5m"): candles_eth,
    })

    class HoldSignalEngine(SignalEngine):
        @property
        def min_required_history(self) -> int:
            return 50

        def generate_signal(self, candles: Sequence[Candle], *, reference_time_ms: int | None = None) -> TradingSignal:
            return TradingSignal(
                symbol=candles[-1].symbol,
                timeframe="5m",
                timestamp=candles[-1].close_time,
                signal=SIGNAL_HOLD,
                rationale="Hold",
                indicators=MappingProxyType({"latest_close": 100.0, "trend_regime": REGIME_NEUTRAL}),
            )

    config = ScannerConfig(symbols=symbols)
    scanner = MarketScanner(config, client, HoldSignalEngine())

    alerts = scanner.scan_once()
    assert alerts == []
    assert scanner.deduplicator.size == 0


def test_scan_once_watchlist_sized_capacity_prevents_self_eviction() -> None:
    """Verify when capacity equals watchlist size, a single scan does not evict its own entries."""
    symbols = ("BTCUSDT", "ETHUSDT", "SOLUSDT")
    candles = {
        (sym, "5m"): [make_test_candle(i, symbol=sym) for i in range(50)]
        for sym in symbols
    }
    client = StubCandlestickClient(candle_map=candles)

    class MultiSignalEngine(SignalEngine):
        @property
        def min_required_history(self) -> int:
            return 50

        def generate_signal(self, c: Sequence[Candle], *, reference_time_ms: int | None = None) -> TradingSignal:
            sym = c[-1].symbol
            return TradingSignal(
                symbol=sym,
                timeframe="5m",
                timestamp=c[-1].close_time,
                signal=SIGNAL_BUY,
                rationale="Buy",
                indicators=MappingProxyType({"latest_close": 100.0, "trend_regime": REGIME_BULLISH}),
            )

    # Config with exactly capacity = 3 for 3 symbols
    config = ScannerConfig(symbols=symbols, max_dedup_history=3)
    dedup = AlertDeduplicator(max_history=3)
    scanner = MarketScanner(config, client, MultiSignalEngine(), deduplicator=dedup)

    # Scan 1: generates 3 alerts
    alerts_1 = scanner.scan_once()
    assert len(alerts_1) == 3
    assert dedup.size == 3

    # Scan 2 immediately after on same candles: ALL 3 are still in cache (none was self-evicted)
    alerts_2 = scanner.scan_once()
    assert len(alerts_2) == 0


# ==============================================================================
# 7. End-to-End Integration with Real SignalEngine
# ==============================================================================

def test_market_scanner_end_to_end_real_signal_engine() -> None:
    """Verify end-to-end integration of MarketScanner with real SignalEngine and MarketAnalyzer."""
    symbol = "BTCUSDT"
    analyzer = MarketAnalyzer(sma_periods=(10, 30))
    real_engine = SignalEngine(analyzer=analyzer, max_data_age_seconds=600.0)

    # Generate 50 realistic synthetic candles with upward trending close prices
    candles: list[Candle] = []
    base_ts = 1_700_000_000_000
    for i in range(50):
        open_p = 100.0 + i * 2.0
        close_p = open_p + 1.5
        high_p = close_p + 1.0
        low_p = open_p - 0.5
        candles.append(
            Candle(
                symbol=symbol,
                timeframe="5m",
                open_time=base_ts + i * 300_000,
                open_price=open_p,
                high_price=high_p,
                low_price=low_p,
                close_price=close_p,
                volume=10.0,
                close_time=base_ts + (i + 1) * 300_000 - 1,
                is_closed=True,
            )
        )

    last_candle = candles[-1]
    ref_time = last_candle.close_time + 10_000

    client = StubCandlestickClient(candle_map={(symbol, "5m"): candles})
    config = ScannerConfig(
        symbols=[symbol],
        candle_limit=100,
        alert_on_signals=(SIGNAL_BUY, SIGNAL_SELL, SIGNAL_HOLD),
    )
    scanner = MarketScanner(config, client, real_engine)

    alert = scanner.scan_symbol(symbol, reference_time_ms=ref_time)
    assert alert is not None
    assert alert.symbol == symbol
    assert alert.candle_close_time == last_candle.close_time
    assert alert.signal in SUPPORTED_SIGNALS
    assert alert.trend_regime in ("BULLISH", "BEARISH", "NEUTRAL")
    assert alert.latest_close == last_candle.close_price
    assert alert.alert_id == f"{symbol}_5m_{last_candle.close_time}"

    # Repeated scan deduplicates
    assert scanner.scan_symbol(symbol, reference_time_ms=ref_time) is None


# ==============================================================================
# 9. Persistent Alert Deduplication Tests (Milestone 12 Step 4)
# ==============================================================================

def test_deduplicator_in_memory_only_when_state_file_none() -> None:
    """Verify deduplicator operates purely in-memory with zero disk interaction when state_file_path=None."""
    dedup = AlertDeduplicator(max_history=500, state_file_path=None)
    assert dedup.state_file_path is None
    assert dedup.size == 0

    assert dedup.record("BTCUSDT", "5m", 1_700_000_000_000) is True
    assert dedup.is_recorded("BTCUSDT", "5m", 1_700_000_000_000) is True
    assert dedup.size == 1


@pytest.mark.parametrize(
    "invalid_path,err_match",
    [
        (True, "must be a string or Path"),
        (False, "must be a string or Path"),
        (12345, "must be a string or Path"),
        ([], "must be a string or Path"),
        ("", "cannot be empty"),
        ("   ", "cannot be empty"),
    ],
)
def test_deduplicator_invalid_state_file_path(invalid_path: object, err_match: str) -> None:
    """Verify non-string/Path, boolean, or blank state_file_path raises ValidationError."""
    with pytest.raises(ValidationError, match=err_match):
        AlertDeduplicator(state_file_path=invalid_path)  # type: ignore[arg-type]


def test_deduplicator_atomic_persistence_and_reload(tmp_path: Path) -> None:
    """Verify atomic persistence on record and successful reload across new deduplicator instances."""
    state_file = tmp_path / "alerts_state.json"
    dedup1 = AlertDeduplicator(max_history=100, state_file_path=state_file)
    assert dedup1.state_file_path == state_file.resolve()
    assert not state_file.exists()

    ts1 = 1_700_000_300_000
    ts2 = 1_700_000_600_000
    assert dedup1.record("BTCUSDT", "5m", ts1) is True
    assert dedup1.record("ETHUSDT", "15m", ts2) is True
    assert dedup1.size == 2

    # Check file exists and contains valid JSON payload
    assert state_file.exists()
    with open(state_file, "r", encoding="utf-8") as f:
        data = json.load(f)

    assert data["version"] == 1
    assert data["max_history"] == 100
    assert len(data["entries"]) == 2
    assert data["entries"][0]["symbol"] == "BTCUSDT"
    assert data["entries"][0]["timeframe"] == "5m"
    assert data["entries"][0]["candle_close_time"] == ts1
    assert data["entries"][1]["symbol"] == "ETHUSDT"
    assert data["entries"][1]["timeframe"] == "15m"
    assert data["entries"][1]["candle_close_time"] == ts2

    # Create new deduplicator instance reading same state file (simulating process restart)
    dedup2 = AlertDeduplicator(max_history=100, state_file_path=state_file)
    assert dedup2.size == 2
    assert dedup2.is_recorded("BTCUSDT", "5m", ts1) is True
    assert dedup2.is_recorded("ETHUSDT", "15m", ts2) is True
    assert dedup2.is_recorded("SOLUSDT", "5m", ts1) is False

    # Attempting to record already-persisted alert returns False (deduplicated)
    assert dedup2.record("BTCUSDT", "5m", ts1) is False


def test_deduplicator_reload_respects_max_history(tmp_path: Path) -> None:
    """Verify reloading from disk strictly respects max_history limit, retaining newest entries."""
    state_file = tmp_path / "bounded_state.json"
    raw_payload = {
        "version": 1,
        "max_history": 10,
        "updated_at": 1_700_000_000_000,
        "entries": [
            {"symbol": "BTCUSDT", "timeframe": "5m", "candle_close_time": 1_700_000_001_000, "recorded_at": 1},
            {"symbol": "BTCUSDT", "timeframe": "5m", "candle_close_time": 1_700_000_002_000, "recorded_at": 2},
            {"symbol": "BTCUSDT", "timeframe": "5m", "candle_close_time": 1_700_000_003_000, "recorded_at": 3},
            {"symbol": "BTCUSDT", "timeframe": "5m", "candle_close_time": 1_700_000_004_000, "recorded_at": 4},
            {"symbol": "BTCUSDT", "timeframe": "5m", "candle_close_time": 1_700_000_005_000, "recorded_at": 5},
        ],
    }
    with open(state_file, "w", encoding="utf-8") as f:
        json.dump(raw_payload, f)

    # Initialize deduplicator with max_history=3
    dedup = AlertDeduplicator(max_history=3, state_file_path=state_file)
    assert dedup.size == 3

    # Oldest 2 entries (1_000, 2_000) must be discarded
    assert not dedup.is_recorded("BTCUSDT", "5m", 1_700_000_001_000)
    assert not dedup.is_recorded("BTCUSDT", "5m", 1_700_000_002_000)
    # Newest 3 entries (3_000, 4_000, 5_000) must be present
    assert dedup.is_recorded("BTCUSDT", "5m", 1_700_000_003_000)
    assert dedup.is_recorded("BTCUSDT", "5m", 1_700_000_004_000)
    assert dedup.is_recorded("BTCUSDT", "5m", 1_700_000_005_000)


def test_deduplicator_corrupted_json_quarantined_and_recovers(tmp_path: Path) -> None:
    """Verify corrupted JSON is quarantined with timestamped .bak extension, and in-memory operations continue."""
    state_file = tmp_path / "corrupted_state.json"
    state_file.write_text("{malformed: json, not complete...", encoding="utf-8")

    dedup = AlertDeduplicator(max_history=100, state_file_path=state_file)
    # In-memory deduplicator starts clean with 0 items
    assert dedup.size == 0

    # Diagnostic backup file exists in the directory
    backups = list(tmp_path.glob("corrupted_state.corrupted.*.bak"))
    assert len(backups) == 1
    assert backups[0].read_text(encoding="utf-8") == "{malformed: json, not complete..."

    # Recording new items succeeds and writes clean state file
    assert dedup.record("BTCUSDT", "1h", 1_700_000_000_000) is True
    assert state_file.exists()
    with open(state_file, "r", encoding="utf-8") as f:
        data = json.load(f)
    assert len(data["entries"]) == 1


def test_deduplicator_invalid_schema_quarantined_and_recovers(tmp_path: Path) -> None:
    """Verify invalid JSON schema (e.g. list instead of dict, or missing entries) is safely quarantined."""
    state_file = tmp_path / "bad_schema.json"
    state_file.write_text(json.dumps(["not", "a", "dict"]), encoding="utf-8")

    dedup = AlertDeduplicator(max_history=100, state_file_path=state_file)
    assert dedup.size == 0

    backups = list(tmp_path.glob("bad_schema.corrupted.*.bak"))
    assert len(backups) == 1


def test_deduplicator_skips_invalid_individual_entries_on_load(tmp_path: Path) -> None:
    """Verify single corrupted entries within a valid JSON schema are skipped without aborting valid entries."""
    state_file = tmp_path / "partial_corrupt.json"
    payload = {
        "version": 1,
        "max_history": 100,
        "entries": [
            {"symbol": "BTCUSDT", "timeframe": "5m", "candle_close_time": 1_700_000_000_000},
            {"symbol": "INVALID!", "timeframe": "5m", "candle_close_time": 1_700_000_001_000},  # bad symbol
            {"symbol": "ETHUSDT", "timeframe": "bad_tf", "candle_close_time": 1_700_000_002_000},  # bad tf
            {"symbol": "ETHUSDT", "timeframe": "15m", "candle_close_time": -100},  # negative close time
            {"symbol": "SOLUSDT", "timeframe": "1h", "candle_close_time": 1_700_000_004_000},  # valid
        ],
    }
    state_file.write_text(json.dumps(payload), encoding="utf-8")

    dedup = AlertDeduplicator(max_history=100, state_file_path=state_file)
    assert dedup.size == 2
    assert dedup.is_recorded("BTCUSDT", "5m", 1_700_000_000_000) is True
    assert dedup.is_recorded("SOLUSDT", "1h", 1_700_000_004_000) is True


def test_deduplicator_missing_file_creates_parent_and_persists(tmp_path: Path) -> None:
    """Verify non-existent state file starts clean and creates nested parent directory on first write."""
    state_file = tmp_path / "sub" / "deep" / "state.json"
    assert not state_file.parent.exists()

    dedup = AlertDeduplicator(max_history=100, state_file_path=state_file)
    assert dedup.size == 0

    assert dedup.record("BTCUSDT", "5m", 1_700_000_000_000) is True
    assert state_file.exists()
    assert dedup.size == 1


def test_deduplicator_unrecord_and_clear_persists_state(tmp_path: Path) -> None:
    """Verify unrecord and clear update the persistent state file atomically."""
    state_file = tmp_path / "unrecord_state.json"
    dedup = AlertDeduplicator(max_history=100, state_file_path=state_file)

    dedup.record("BTCUSDT", "5m", 1_700_000_000_000)
    dedup.record("ETHUSDT", "15m", 1_700_000_100_000)
    assert dedup.size == 2

    # Unrecord one entry
    assert dedup.unrecord("BTCUSDT", "5m", 1_700_000_000_000) is True
    assert dedup.size == 1

    with open(state_file, "r", encoding="utf-8") as f:
        data = json.load(f)
    assert len(data["entries"]) == 1
    assert data["entries"][0]["symbol"] == "ETHUSDT"

    # Clear all entries
    dedup.clear()
    assert dedup.size == 0
    with open(state_file, "r", encoding="utf-8") as f:
        data = json.load(f)
    assert len(data["entries"]) == 0


def test_deduplicator_persistence_failure_does_not_crash_in_memory(tmp_path: Path) -> None:
    """Verify persistence failure (e.g. permission or replace error) does not crash or corrupt in-memory registry."""
    state_file = tmp_path / "fail_state.json"
    dedup = AlertDeduplicator(max_history=100, state_file_path=state_file)

    with patch("os.replace", side_effect=OSError("Read-only filesystem")):
        # Must not raise; logs warning and updates in-memory registry
        recorded = dedup.record("BTCUSDT", "5m", 1_700_000_000_000)
        assert recorded is True
        assert dedup.size == 1
        assert dedup.is_recorded("BTCUSDT", "5m", 1_700_000_000_000) is True


def test_market_scanner_restart_with_persistent_deduplication(tmp_path: Path) -> None:
    """Verify MarketScanner restart recovery: already-alerted closed candles are not duplicated across restarts."""
    state_file = tmp_path / "scanner_persistence.json"
    symbol = "BTCUSDT"
    base_ts = 1_700_000_000_000

    candles = [
        Candle(
            symbol=symbol,
            timeframe="5m",
            open_time=base_ts + i * 300_000,
            open_price=100.0 + i,
            high_price=102.0 + i,
            low_price=99.0 + i,
            close_price=101.5 + i,
            volume=50.0,
            close_time=base_ts + (i + 1) * 300_000 - 1,
            is_closed=True,
        )
        for i in range(50)
    ]
    last_candle = candles[-1]
    ref_time = last_candle.close_time + 10_000

    client = StubCandlestickClient(candle_map={(symbol, "5m"): candles})
    real_engine = SignalEngine()

    # Instance 1: runs scan and emits alert
    config1 = ScannerConfig(
        symbols=[symbol],
        candle_limit=100,
        alert_on_signals=(SIGNAL_BUY, SIGNAL_SELL, SIGNAL_HOLD),
        state_file_path=state_file,
    )
    scanner1 = MarketScanner(config1, client, real_engine)
    alert1 = scanner1.scan_symbol(symbol, reference_time_ms=ref_time)
    assert alert1 is not None
    assert alert1.candle_close_time == last_candle.close_time

    # State file was created and contains the alert key
    assert state_file.exists()

    # Instance 2 (simulating restart after process crash or termination)
    config2 = ScannerConfig(
        symbols=[symbol],
        candle_limit=100,
        alert_on_signals=(SIGNAL_BUY, SIGNAL_SELL, SIGNAL_HOLD),
        state_file_path=state_file,
    )
    scanner2 = MarketScanner(config2, client, real_engine)

    # Scanner 2 evaluates same market data candle: alert is suppressed as duplicate
    alert2 = scanner2.scan_symbol(symbol, reference_time_ms=ref_time)
    assert alert2 is None
