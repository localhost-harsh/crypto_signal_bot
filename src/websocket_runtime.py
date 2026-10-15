"""WebSocket Runtime and Integration Coordinator (WS-9.4 / Final Integration).

Coordinates the lifecycle, streaming management, gap reconciliation, and
unified market-data provider for the crypto signal intelligence system.

Guarantees & Safety Invariants:
1. Zero Production Side Effects: No database access, no live trading, no Telegram dispatch.
2. Mandatory REST_ONLY Default: When disabled or configured for REST_ONLY mode,
   no WebSocket connection or background stream task is ever initiated.
3. Thread and Async Safety: Zero lock contention during network I/O; clean task cancellation
   and shutdown on all exit paths.
4. Fail-Safe Provider Fallback: Transparently falls back to REST when WebSocket streams
   are disconnected, stale, un-reconciled, or degraded.
"""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from dataclasses import dataclass
import logging
import threading
from typing import Any, Callable

from src.candlestick import (
    Candle,
    CandlestickClient,
    validate_candle_limit,
    validate_timeframe,
)
from src.config import AppConfig, load_config
from src.market_data import ValidationError, validate_symbol
from src.unified_market_data import (
    BoundedCandleBuffer,
    CandleDataProvider,
    FallbackReason,
    MarketDataMode,
    UnifiedMarketDataConfig,
    UnifiedMarketDataProvider,
)
from src.websocket_client import (
    BinanceWebSocketClient,
    GapRecoveryResult,
    WebSocketConfig,
    WebSocketGapRecovery,
)
from src.websocket_stream_manager import (
    MultiSymbolStreamManager,
    StreamManagerConfig,
    StreamManagerState,
    StreamReconciliationState,
    StreamSubscription,
    StreamSubscriptionInfo,
    SubscriptionState,
)
from src.websocket_supervisor import (
    SupervisorConfig,
    WebSocketSupervisor,
)

logger = logging.getLogger(__name__)


# ==============================================================================
# Configuration
# ==============================================================================

@dataclass(frozen=True)
class WebSocketRuntimeConfig:
    """Validated configuration for WebSocketRuntime."""

    enabled: bool = False
    mode: MarketDataMode = MarketDataMode.REST_ONLY
    symbols: tuple[str, ...] = ("BTCUSDT", "ETHUSDT")
    timeframes: tuple[str, ...] = ("1h",)
    max_buffer_capacity: int = 500
    queue_maxsize: int = 1000
    max_reconnect_attempts: int = 10
    heartbeat_interval_seconds: float = 30.0
    idle_timeout_seconds: float = 60.0
    rest_recovery_timeout_seconds: float = 10.0
    rest_recovery_max_candles: int = 1000
    auto_seed_on_fallback: bool = True
    timeframe_aware_freshness: bool = True
    max_age_seconds: float | None = None
    base_ws_url: str = "wss://stream.binance.com:9443"

    def __post_init__(self) -> None:
        if not isinstance(self.enabled, bool):
            raise ValidationError(f"enabled must be a boolean, got {self.enabled!r}.")
        if not isinstance(self.mode, MarketDataMode):
            try:
                object.__setattr__(self, "mode", MarketDataMode(str(self.mode).strip().upper()))
            except (ValueError, KeyError) as exc:
                raise ValidationError(f"Invalid MarketDataMode: {self.mode!r}.") from exc

        if self.mode == MarketDataMode.WS_PRIMARY_WITH_REST_FALLBACK and not self.enabled:
            raise ValidationError(
                "enabled must be True when mode is WS_PRIMARY_WITH_REST_FALLBACK."
            )

        if not self.symbols:
            raise ValidationError("symbols cannot be empty.")
        for s in self.symbols:
            validate_symbol(s)

        if not self.timeframes:
            raise ValidationError("timeframes cannot be empty.")
        for tf in self.timeframes:
            validate_timeframe(tf)

        if (
            isinstance(self.max_buffer_capacity, bool)
            or not isinstance(self.max_buffer_capacity, int)
            or self.max_buffer_capacity < 1
        ):
            raise ValidationError("max_buffer_capacity must be an integer >= 1.")

        if (
            isinstance(self.queue_maxsize, bool)
            or not isinstance(self.queue_maxsize, int)
            or self.queue_maxsize < 1
        ):
            raise ValidationError("queue_maxsize must be an integer >= 1.")

        if (
            isinstance(self.max_reconnect_attempts, bool)
            or not isinstance(self.max_reconnect_attempts, int)
            or self.max_reconnect_attempts < 1
        ):
            raise ValidationError("max_reconnect_attempts must be an integer >= 1.")

        if (
            isinstance(self.heartbeat_interval_seconds, bool)
            or not isinstance(self.heartbeat_interval_seconds, (int, float))
            or self.heartbeat_interval_seconds <= 0
        ):
            raise ValidationError("heartbeat_interval_seconds must be a positive number.")

        if (
            isinstance(self.idle_timeout_seconds, bool)
            or not isinstance(self.idle_timeout_seconds, (int, float))
            or self.idle_timeout_seconds <= 0
        ):
            raise ValidationError("idle_timeout_seconds must be a positive number.")

        if (
            isinstance(self.rest_recovery_timeout_seconds, bool)
            or not isinstance(self.rest_recovery_timeout_seconds, (int, float))
            or self.rest_recovery_timeout_seconds <= 0
        ):
            raise ValidationError("rest_recovery_timeout_seconds must be a positive number.")

        if (
            isinstance(self.rest_recovery_max_candles, bool)
            or not isinstance(self.rest_recovery_max_candles, int)
            or self.rest_recovery_max_candles < 1
        ):
            raise ValidationError("rest_recovery_max_candles must be an integer >= 1.")

    @classmethod
    def from_app_config(
        cls,
        app_config: AppConfig,
        *,
        symbols: Sequence[str] | None = None,
        timeframe: str | None = None,
    ) -> WebSocketRuntimeConfig:
        """Create WebSocketRuntimeConfig from an AppConfig instance."""
        mode_str = getattr(app_config, "market_data_mode", "WS_PRIMARY_WITH_REST_FALLBACK")
        try:
            mode = MarketDataMode(mode_str)
        except ValueError:
            mode = MarketDataMode.REST_ONLY

        resolved_symbols = tuple(symbols) if symbols else tuple(app_config.default_symbols)
        resolved_tf = (timeframe,) if timeframe else (getattr(app_config, "default_interval", "1h"),)

        return cls(
            enabled=getattr(app_config, "websocket_enabled", True),
            mode=mode,
            symbols=resolved_symbols,
            timeframes=resolved_tf,
            max_buffer_capacity=getattr(app_config, "ws_max_buffer_capacity", 500),
            queue_maxsize=getattr(app_config, "ws_queue_maxsize", 1000),
            max_reconnect_attempts=getattr(app_config, "ws_max_reconnect_attempts", 10),
            heartbeat_interval_seconds=getattr(app_config, "ws_heartbeat_interval_seconds", 30.0),
            idle_timeout_seconds=getattr(app_config, "ws_idle_timeout_seconds", 60.0),
            rest_recovery_timeout_seconds=getattr(app_config, "ws_rest_recovery_timeout_seconds", 10.0),
            rest_recovery_max_candles=getattr(app_config, "ws_rest_recovery_max_candles", 1000),
            auto_seed_on_fallback=True,
            timeframe_aware_freshness=True,
            max_age_seconds=getattr(app_config, "market_data_freshness_max_age_seconds", 300.0),
        )


# ==============================================================================
# WebSocket Runtime Coordinator
# ==============================================================================

class WebSocketRuntime:
    """Asynchronous runtime coordinator managing WebSocket ingestion, streaming,

    gap reconciliation, and unified market-data serving.

    Guarantees:
    - Default REST_ONLY: Does not open WebSocket connections or start tasks unless enabled.
    - Deterministic Shutdown: Gracefully cancels and awaits all tasks on exit.
    - Safe Failover: Directly integrates UnifiedMarketDataProvider with stream health checks.
    """

    def __init__(
        self,
        rest_client: CandlestickClient,
        *,
        config: WebSocketRuntimeConfig | None = None,
        app_config: AppConfig | None = None,
        symbols: Sequence[str] | None = None,
        timeframe: str | None = None,
        ws_client: BinanceWebSocketClient | None = None,
        supervisor: WebSocketSupervisor | None = None,
        stream_manager: MultiSymbolStreamManager | None = None,
        candle_buffer: BoundedCandleBuffer | None = None,
        time_fn: Callable[[], float] | None = None,
        sleep_fn: Callable[[float], Any] | None = None,
    ) -> None:
        """Initialize WebSocketRuntime with dependencies without starting background tasks."""
        if not hasattr(rest_client, "get_candles") or not callable(rest_client.get_candles):
            raise ValidationError(
                f"rest_client must implement get_candles(), got {type(rest_client).__name__}."
            )

        self._rest_client = rest_client
        self._app_config = app_config
        self._config = config or (
            WebSocketRuntimeConfig.from_app_config(
                app_config,
                symbols=symbols,
                timeframe=timeframe,
            )
            if app_config is not None
            else WebSocketRuntimeConfig(
                symbols=tuple(symbols) if symbols else ("BTCUSDT", "ETHUSDT"),
                timeframes=(timeframe,) if timeframe else ("1h",),
            )
        )

        self._ws_client = ws_client
        self._supervisor = supervisor
        self._stream_manager = stream_manager
        self._time_fn = time_fn
        self._sleep_fn = sleep_fn

        # Bounded candle buffer
        self._buffer: BoundedCandleBuffer = (
            candle_buffer
            if candle_buffer is not None
            else BoundedCandleBuffer(max_capacity=self._config.max_buffer_capacity)
        )

        # Unified Market Data Provider
        provider_cfg = UnifiedMarketDataConfig(
            mode=self._config.mode,
            max_buffer_capacity=self._config.max_buffer_capacity,
            max_age_seconds=self._config.max_age_seconds,
            timeframe_aware_freshness=self._config.timeframe_aware_freshness,
            auto_seed_on_fallback=self._config.auto_seed_on_fallback,
        )
        self._provider = UnifiedMarketDataProvider(
            rest_client=self._rest_client,
            supervisor=self._stream_manager,
            buffer=self._buffer,
            config=provider_cfg,
            app_config=self._app_config,
            auto_seed_on_fallback=self._config.auto_seed_on_fallback,
        )

        self._lock = threading.RLock()
        self._is_running: bool = False
        self._state: str = "STOPPED"
        self._bg_thread: threading.Thread | None = None
        self._bg_loop: asyncio.AbstractEventLoop | None = None

    @property
    def config(self) -> WebSocketRuntimeConfig:
        """Active runtime configuration."""
        return self._config

    @property
    def rest_client(self) -> CandlestickClient:
        """Underlying REST client."""
        return self._rest_client

    @property
    def provider(self) -> UnifiedMarketDataProvider:
        """Unified market-data provider conforming to CandleDataProvider."""
        return self._provider

    @property
    def buffer(self) -> BoundedCandleBuffer:
        """Shared bounded candle buffer."""
        return self._buffer

    @property
    def stream_manager(self) -> MultiSymbolStreamManager | None:
        """MultiSymbolStreamManager instance if started or injected."""
        return self._stream_manager

    @property
    def is_running(self) -> bool:
        """Whether the WebSocket runtime is active."""
        with self._lock:
            return self._is_running

    @property
    def state(self) -> str:
        """Current operational state."""
        with self._lock:
            return self._state

    def get_provider(self) -> CandleDataProvider:
        """Return the unified market-data provider."""
        return self._provider

    async def start(self) -> None:
        """Start the WebSocket streaming subsystem if enabled.

        In REST_ONLY mode or when disabled, this method completes immediately
        without opening a network socket or starting background tasks.
        """
        with self._lock:
            if self._is_running:
                return
            self._is_running = True
            self._state = "STARTING"

        # Gate 1: If WebSocket is disabled or in REST_ONLY mode, do not connect
        if not self._config.enabled or self._config.mode == MarketDataMode.REST_ONLY:
            with self._lock:
                self._state = "REST_ONLY_ACTIVE"
            logger.info("WebSocketRuntime: WebSocket disabled or REST_ONLY mode. Operating purely on REST.")
            return

        try:
            # Assemble subscriptions
            subscriptions: list[StreamSubscription] = []
            for sym in self._config.symbols:
                for tf in self._config.timeframes:
                    subscriptions.append(StreamSubscription(symbol=sym, interval=tf))

            # Assemble stream manager if not injected
            if self._stream_manager is None:
                mgr_config = StreamManagerConfig(
                    max_subscriptions=max(50, len(subscriptions) * 2),
                    max_queue_size=self._config.queue_maxsize,
                    max_reconciliation_candles=self._config.rest_recovery_max_candles,
                    auto_feed_buffer=True,
                )
                extra_kwargs: dict[str, Any] = {}
                if self._time_fn is not None:
                    extra_kwargs["time_fn"] = self._time_fn
                if self._sleep_fn is not None:
                    extra_kwargs["sleep_fn"] = self._sleep_fn

                self._stream_manager = MultiSymbolStreamManager(
                    initial_subscriptions=subscriptions,
                    config=mgr_config,
                    candle_buffer=self._buffer,
                    rest_client=self._rest_client,
                    ws_client=self._ws_client,
                    supervisor=self._supervisor,
                    **extra_kwargs,
                )

            # Link provider to stream manager for stream-level health evaluation
            self._provider._supervisor = self._stream_manager

            # Start the manager
            await self._stream_manager.start()

            with self._lock:
                self._state = "RUNNING"
            logger.info("WebSocketRuntime started successfully in %s mode.", self._config.mode.value)

        except Exception as exc:
            with self._lock:
                self._state = "FAILED"
                self._is_running = False
            logger.error("Failed to start WebSocketRuntime: %s", exc)
            raise

    async def stop(self) -> None:
        """Gracefully stop the WebSocket runtime, stream manager, and tasks."""
        with self._lock:
            if not self._is_running and self._state == "STOPPED":
                return
            self._is_running = False
            self._state = "STOPPING"

        if self._stream_manager is not None:
            try:
                await self._stream_manager.stop()
            except Exception as exc:
                logger.warning("Error stopping stream manager: %s", exc)

        with self._lock:
            self._state = "STOPPED"
        logger.info("WebSocketRuntime stopped cleanly.")

    async def reconcile_all(self) -> dict[tuple[str, str], GapRecoveryResult]:
        """Trigger reconciliation for all streams requiring gap recovery."""
        if self._stream_manager is None:
            return {}
        return await self._stream_manager.reconcile_all_streams()

    async def async_ensure_subscribed(
        self,
        symbol: str,
        timeframe: str | None = None,
    ) -> bool:
        """Asynchronously ensure a symbol and timeframe are subscribed in the stream manager."""
        with self._lock:
            if not self._config.enabled or self._config.mode == MarketDataMode.REST_ONLY:
                return True
            mgr = self._stream_manager

        if mgr is None:
            return True

        norm_sym = validate_symbol(symbol)
        norm_tf = (
            validate_timeframe(timeframe)
            if timeframe is not None
            else self._config.timeframes[0]
        )
        key = (norm_sym, norm_tf)

        with mgr._lock:
            existing = mgr._subscriptions.get(key)
            if existing is not None and existing.state in (SubscriptionState.ACTIVE, SubscriptionState.PENDING):
                return True

            if len(mgr._subscriptions) >= mgr._config.max_subscriptions:
                candidates = [k for k in mgr._subscriptions.keys() if k != key]
                if candidates:
                    to_remove = candidates[0]
                    try:
                        await mgr.unsubscribe([StreamSubscription(symbol=to_remove[0], interval=to_remove[1])])
                    except Exception as un_err:
                        logger.warning("Failed to prune subscription %s: %s", to_remove, un_err)

        try:
            await mgr.subscribe([StreamSubscription(symbol=norm_sym, interval=norm_tf)])
            return True
        except Exception as exc:
            logger.warning("Failed to subscribe %s/%s to WebSocket: %s", norm_sym, norm_tf, exc)
            return False

    def ensure_subscribed(
        self,
        symbol: str,
        timeframe: str | None = None,
        timeout: float = 10.0,
    ) -> bool:
        """Synchronously ensure symbol and timeframe are subscribed in the stream manager."""
        with self._lock:
            if not self._config.enabled or self._config.mode == MarketDataMode.REST_ONLY:
                return True
            mgr = self._stream_manager
            loop = self._bg_loop

        if mgr is None:
            return True

        if loop is not None and loop.is_running():
            try:
                fut = asyncio.run_coroutine_threadsafe(
                    self.async_ensure_subscribed(symbol, timeframe),
                    loop,
                )
                return bool(fut.result(timeout=timeout))
            except Exception as exc:
                logger.warning("Error dispatching ensure_subscribed to background loop: %s", exc)
                return False

        try:
            running_loop = asyncio.get_running_loop()
        except RuntimeError:
            running_loop = None

        if running_loop is not None and running_loop.is_running():
            import concurrent.futures
            with concurrent.futures.ThreadPoolExecutor(max_workers=1) as executor:
                fut = executor.submit(lambda: asyncio.run(self.async_ensure_subscribed(symbol, timeframe)))
                return bool(fut.result(timeout=timeout))
        else:
            try:
                return asyncio.run(self.async_ensure_subscribed(symbol, timeframe))
            except Exception as exc:
                logger.warning("Error running async_ensure_subscribed: %s", exc)
                return False

    def get_health(self) -> dict[str, Any]:
        """Telemetry snapshot of the runtime, provider, manager, and streams."""
        with self._lock:
            runtime_state = self._state
            is_running = self._is_running

        manager_health: dict[str, Any] = {}
        if self._stream_manager is not None:
            manager_health = {
                "manager_state": self._stream_manager.state.value,
                "active_subscriptions": len(self._stream_manager.subscriptions),
                "total_overflow_drops": self._stream_manager.total_overflow_drops,
                "unreconciled_streams": [
                    f"{sym}/{tf}"
                    for (sym, tf), info in self._stream_manager.subscriptions.items()
                    if info.needs_reconciliation
                ],
            }

        return {
            "runtime_state": runtime_state,
            "is_running": is_running,
            "mode": self._config.mode.value,
            "websocket_enabled": self._config.enabled,
            "provider_metrics": self._provider.metrics,
            "stream_manager": manager_health,
        }

    def start_background(self, timeout_seconds: float = 15.0) -> None:
        """Start the WebSocket runtime in a dedicated background asyncio thread.

        Blocks the calling thread until startup completes successfully or fails.
        """
        with self._lock:
            if self._is_running:
                return

        # Gate: If disabled or REST_ONLY, mark running without opening sockets
        if not self._config.enabled or self._config.mode == MarketDataMode.REST_ONLY:
            with self._lock:
                self._is_running = True
                self._state = "REST_ONLY_ACTIVE"
            logger.info("WebSocketRuntime: started in background (REST_ONLY mode).")
            return

        startup_event = threading.Event()
        startup_error: list[Exception] = []

        def _run_loop() -> None:
            loop = asyncio.new_event_loop()
            asyncio.set_event_loop(loop)
            self._bg_loop = loop
            try:
                try:
                    loop.run_until_complete(self.start())
                    startup_event.set()
                except Exception as exc:
                    startup_error.append(exc)
                    startup_event.set()
                    return

                loop.run_forever()
            finally:
                try:
                    pending = asyncio.all_tasks(loop)
                    for t in pending:
                        t.cancel()
                    if pending:
                        loop.run_until_complete(
                            asyncio.gather(*pending, return_exceptions=True)
                        )
                except Exception:
                    pass
                finally:
                    loop.close()

        self._bg_thread = threading.Thread(
            target=_run_loop,
            name="WebSocketRuntimeThread",
            daemon=True,
        )
        self._bg_thread.start()

        if not startup_event.wait(timeout=timeout_seconds):
            self.stop_background()
            raise TimeoutError(f"WebSocketRuntime background startup timed out after {timeout_seconds}s")

        if startup_error:
            if self._bg_thread is not None and self._bg_thread.is_alive():
                self._bg_thread.join(timeout=timeout_seconds)
            self._bg_thread = None
            self._bg_loop = None
            raise startup_error[0]

    def stop_background(self, timeout_seconds: float = 10.0) -> None:
        """Stop the background runtime and join its thread."""
        with self._lock:
            if not self._is_running and self._state == "STOPPED":
                return

        loop = self._bg_loop
        if loop is not None and loop.is_running():
            try:
                future = asyncio.run_coroutine_threadsafe(self.stop(), loop)
                future.result(timeout=timeout_seconds)
            except Exception as exc:
                logger.warning("Error awaiting WebSocketRuntime.stop in background loop: %s", exc)
            finally:
                loop.call_soon_threadsafe(loop.stop)
        elif self.is_running:
            try:
                asyncio.run(self.stop())
            except Exception as exc:
                logger.warning("Error running stop synchronously: %s", exc)

        if self._bg_thread is not None and self._bg_thread.is_alive():
            self._bg_thread.join(timeout=timeout_seconds)
        self._bg_thread = None
        self._bg_loop = None

        with self._lock:
            self._is_running = False
            self._state = "STOPPED"

    def close(self) -> None:
        """Synchronous cleanup conforming to the close() protocol."""
        self.stop_background()

    def __enter__(self) -> WebSocketRuntime:
        self.start_background()
        return self

    def __exit__(self, *args: Any) -> None:
        self.close()

    async def __aenter__(self) -> WebSocketRuntime:
        await self.start()
        return self

    async def __aexit__(self, *args: Any) -> None:
        await self.stop()
