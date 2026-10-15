# WS-1: WebSocket Architecture Inspection & Baseline Report

**Status:** Completed<br>
**Milestone:** WS-1 — Architecture Inspection & Baseline<br>
**Target Repository:** `crypto_signal_bot`<br>
**Date:** 2026-10-15<br>
**Author:** AI Pair Programmer (Inspection & Architectural Review)<br>

---

## 1. Executive Summary

This report establishes the architectural baseline and technical foundation for integrating Binance Spot WebSocket streaming data into the `crypto_signal_bot` repository. As mandated by Milestone **WS-1**, this work consists solely of **read-only code inspection, execution of non-mutating unit tests, dependency analysis, and integration boundary design**. No WebSocket code, application modifications, dependency changes, or production operations were executed.

### Core Key Findings:
1. **Public-Only Architecture**: The current system operates strictly on Binance public Spot REST endpoints (`/api/v3/ticker/price`, `/api/v3/klines`, `/api/v3/exchangeInfo`, `/api/v3/ticker/24hr`). In `src/config.py`, `check_forbidden_credentials()` explicitly forbids and rejects private exchange credentials (`BINANCE_API_KEY`, `BINANCE_API_SECRET`), and `PAPER_TRADING_ENABLED` is required to be `True`.
2. **Immutability and Lookahead Safeguards**: Candlesticks are represented by the immutable frozen dataclass `Candle` (`src/candlestick.py`). The system strictly filters and evaluates only closed candles (`is_closed=True`, `close_time <= ref_time`), mathematically preventing lookahead bias.
3. **Data Freshness and Multi-Timeframe Synchronization**: `src/freshness.py` enforces timeframe-aware max-age thresholds and detects future clock skew. `src/synchronization.py` provides exact `close_time` bisect alignment across timeframes without synthetic candle fabrication.
4. **Deduplication and Idempotency**: Alerts are deduplicated at the candle boundary via `(symbol, timeframe, candle_close_time)` in `AlertDeduplicator` (`src/scanner.py`). In SQLite forward tracking (`src/forward_tracking.py`), an idempotency guard (`bar.close_time <= rec.baseline_last_observed_candle_close_ms`) prevents duplicate processing of previously observed candles.
5. **Single-Writer Advisory Locking**: The continuous scanner holds an advisory process file lock (`StateFileLock` on `forward_tracking.db.lock` in `src/scanner_runner.py`) while executing, preventing concurrent write contention.
6. **Dependency Assessment**: The project's active virtual environment (`.venv`, Python 3.13.1) currently contains only `requests`, `python-dotenv`, `pytest`, `SQLAlchemy`, and their sub-dependencies. An external WebSocket library (specifically `websockets>=13.0` or `websockets>=14.0`) is not installed in `.venv`. While the host OS Python 3.13 installation contains `websockets 15.0.1`, adding a formal dependency to `.venv` will be required when implementation begins in later milestones (no packages were installed during WS-1).

---

## 2. Verified Current Architecture

Every entry below has been directly verified from the repository's active source code.

### 2.1 Component & Interface Directory

| Module / Path | Key Functions & Classes | Verified Architectural Role |
| :--- | :--- | :--- |
| [`src/config.py`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/config.py) | `AppConfig`, `load_config()`, `check_forbidden_credentials()` | Loads environment variables, validates configuration, and aborts if `BINANCE_API_KEY` or `BINANCE_API_SECRET` are detected. Enforces `paper_trading_enabled=True`. |
| [`src/market_data.py`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/market_data.py) | `BinanceMarketDataClient`, `MarketDataRetryPolicy`, `MarketDataRetryConfig`, `validate_symbol()`, `parse_ticker_response()` | Public REST transport layer for Spot ticker prices, exchange metadata, and 24h ticker statistics. Bounded exponential backoff with HTTP 429/418 Retry-After handling. |
| [`src/candlestick.py`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/candlestick.py) | `Candle`, `CandlestickClient`, `parse_candle()`, `parse_candles_response()`, `validate_timeframe()`, `validate_candle_limit()` | Ingestion and parsing of Spot OHLCV klines (`/api/v3/klines`). Validates timestamps, prices, and OHLC invariants. Enforces completed vs. forming distinction (`is_closed`). |
| [`src/cache.py`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/cache.py) | `MarketDataCache`, `MarketDataCacheKey`, `CacheEntry` | In-memory, LRU-evicting cache for candlestick sequences with configurable per-item TTL and clock injection. |
| [`src/synchronization.py`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/synchronization.py) | `synchronize_timeframes()`, `align_by_common_timestamps()`, `AlignedTimeframeBar` | Binary search (`bisect_right`) alignment across multiple timeframes relative to base candle `close_time`. Strictly prohibits future candle lookahead. |
| [`src/freshness.py`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/freshness.py) | `check_candle_freshness()`, `check_candles_freshness()`, `assert_candle_freshness()`, `resolve_timeframe_max_age()` | Deterministic recency evaluation of candles. Calculates dynamic max age (`timeframe_seconds + max(300.0, 0.10 * timeframe_seconds)`) and detects clock skew anomalies. |
| [`src/indicators.py`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/indicators.py) | `calculate_sma()`, `calculate_ema()`, `calculate_macd()`, `calculate_rsi()`, `calculate_atr()`, `extract_close_prices()` | Pure mathematical indicator calculations over scalar price/candle sequences. |
| [`src/signals.py`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/signals.py) | `SignalEngine`, `TradingSignal` | Baseline trend-following strategy engine. Evaluates SMA(20/50), MACD(12,26,9), and RSI(14) to output `BUY`, `SELL`, or `HOLD` with a diagnosed trend regime. |
| [`src/multi_timeframe.py`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/multi_timeframe.py) | `MultiTimeframeAnalyzer`, `TechnicalEvidence`, `TimeframeAnalysis` | Evaluates technical alignment across standard intervals (5m, 15m, 1h, 4h), checking for trend agreement and breakout conditions. |
| [`src/volume_analysis.py`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/volume_analysis.py) | `VolumeAnalyzer`, `VolumeEvidence` | Rolling 20-period relative volume (RVOL) analysis, volume expansion confirmation, volume deficiency, and climax spike detection. |
| [`src/market_context.py`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/market_context.py) | `MarketContextAnalyzer`, `MarketContextEvidence` | Evaluates broader crypto market health via BTCUSDT benchmark. Prevents circular dependencies when evaluating BTC pairs directly. |
| [`src/news_sentiment.py`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/news_sentiment.py) | `NewsSentimentAnalyzer`, `NewsEvidence` | Ingests verified public headline news, applying staleness limits, deduplication, and sentiment evaluation. |
| [`src/multi_factor.py`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/multi_factor.py) | `MultiFactorEngine`, `MultiFactorPolicy`, `MultiFactorAnalysisResult` | Composite confluence engine that approves or rejects candidate signals based on MTF technicals, volume, BTC regime, and news sentiment. |
| [`src/scanner.py`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/scanner.py) | `MarketScanner`, `ScannerConfig`, `ScannerAlert`, `AlertDeduplicator` | Watchlist scanning engine. Filters closed candles, generates signals, constructs `ScannerAlert`, and prevents duplicate alerts via bounded FIFO deduplication. |
| [`src/scanner_runner.py`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/scanner_runner.py) | `ScannerRunner`, `run_scanner()`, `format_alert()` | Execution loop orchestrating periodic scans, multi-factor evaluation, trade plan generation, alert delivery, forward-tracking progression, and shutdown handling. |
| [`src/trade_setup.py`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/trade_setup.py) | `TradeSetup`, `create_trade_setup_from_alert()` | Calculates entry reference, ATR-based stop-loss, and multi-tier take-profit levels (TP1, TP2, TP3) honoring exchange price tick sizes and precisions. |
| [`src/forward_tracking.py`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/forward_tracking.py) | `ForwardTrackingManager`, `ForwardTrackedRecord`, `SqliteTrackingBackend`, `JsonTrackingBackend` | Persists forward paper setups, tracking Baseline vs. Filtered outcomes side-by-side using conservative same-candle execution rules, slippage, and fees. |
| [`src/database.py`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/database.py) | `create_db_engine()`, `create_session_factory()`, `session_scope()`, `init_db()` | SQLAlchemy 2.0 SQLite engine factory configuring WAL journal mode, busy timeouts (5000ms), and foreign key PRAGMAs. |
| [`src/repository.py`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/repository.py) | `SignalRepository` | Data access layer for `forward_tracking.db`. Manages transactional persistence of signals and trades with atomic rollbacks. |
| [`src/paper_portfolio.py`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/paper_portfolio.py) | `PaperPortfolioManager`, `StateFileLock`, `PortfolioLockError` | Simulated portfolio manager with process-level advisory file locks (`StateFileLock`) protecting state files and databases from concurrent executions. |
| [`src/telegram_notifier.py`](file:///c:/Users/HARSH/OneDrive/Documents/crypto_signal_bot/src/telegram_notifier.py) | `TelegramClient`, `TelegramCircuitBreaker` | Dispatches sanitized alert notifications with circuit-breaker fault tolerance, rate limiting, and deduplication rollback on delivery failure. |

---

## 3. End-to-End REST Data Flow

The diagram below illustrates the exact current data path from Binance REST polling through to database tracking and user alerting:

```
[Binance Public Spot REST]
           │
           │ GET /api/v3/klines (symbol, interval, limit)
           ▼
[BinanceMarketDataClient / CandlestickClient]
   • _get_with_retry() (Bounded exponential backoff, Retry-After handling)
   • Response JSON decoding & schema check
           │
           ▼
[Parsing & Validation Layer] (src/candlestick.py)
   • parse_candles_response()
   • parse_candle():
       - Timestamp validity (open_time, close_time > 0, close_time >= open_time)
       - Price & volume validity (prices > 0, finite; volume >= 0)
       - OHLC invariants (high >= open, high >= close, high >= low; low <= open, low <= close)
       - Closed candle selection: is_closed = (close_time <= ref_time)
       - Chronological monotonicity & duplicate open_time rejection
           │
           ▼
[MarketScanner.scan_symbol()] (src/scanner.py)
   • Filtering: closed_candles = [c for c in raw if c.is_closed and c.close_time <= ref_time]
   • Insufficient history check: len(closed_candles) >= min_required_history (30)
   • Freshness evaluation: check_candle_freshness() (elapsed age <= effective_max_age)
           │
           ▼
[SignalEngine.generate_signal()] (src/signals.py)
   • Extract close prices & calculate SMA(20), SMA(50), MACD(12,26,9), RSI(14)
   • Determine trend regime (BULLISH, BEARISH, NEUTRAL)
   • Evaluate momentum & signal rules -> TradingSignal (BUY, SELL, HOLD)
           │
   ┌───────┴──────────────────────────────────────────┐
   │ If signal == HOLD or signal not in alert_on_signals: STOP (Return None)
   └───────┬──────────────────────────────────────────┘
           │
           ▼
[AlertDeduplicator.record_alert()] (src/scanner.py)
   • Key: (symbol, timeframe, candle_close_time)
   • Deduplicate: If key in seen -> STOP (Return None)
   • FIFO buffer insertion with capacity eviction
           │
           ▼
[ScannerAlert Construction] (src/scanner.py)
   • alert_id = f"{symbol}_{timeframe}_{candle_close_time}"
   • Pack immutable indicators and metrics
           │
           ▼
[ScannerRunner.run() Loop] (src/scanner_runner.py)
   │
   ├─► [MultiFactorEngine.evaluate()] (src/multi_factor.py) [Optional/Configured]
   │     • MultiTimeframeAnalyzer (5m, 15m, 1h, 4h technical alignment)
   │     • VolumeAnalyzer (RVOL, expansion, deficiency, climax)
   │     • MarketContextAnalyzer (BTCUSDT benchmark regime & relative strength)
   │     • NewsSentimentAnalyzer (Verified headline sentiment & staleness)
   │     • Result: MultiFactorAnalysisResult (BUY, SELL, or NO_TRADE; evidence_score)
   │
   ├─► [Trade Setup Calculation] (src/trade_setup.py)
   │     • create_trade_setup_from_alert(): ATR stop-loss, TP1, TP2, TP3
   │
   ├─► [SQLite Forward Tracking] (src/forward_tracking.py)
   │     • ForwardTrackingManager.record_decision():
   │         - Creates ForwardTrackedRecord (signal_id, baseline, approval)
   │         - Dual-portfolio insert into forward_tracking.db:
   │             Row 1: PORTFOLIO_TYPE_BASELINE (always recorded)
   │             Row 2: PORTFOLIO_TYPE_FILTERED (recorded only if approved)
   │     • Forward Tracking Outcome Progression:
   │         - Independent loop: process_forward_tracking_outcomes()
   │         - Fetches closed candles for open positions (PENDING_FILL, ACTIVE)
   │         - Fills pending orders at next bar open +/- slippage
   │         - Evaluates SL/TP touches with conservative same-candle resolution
   │         - Advances cursor: bar.close_time <= rec.baseline_last_observed_candle_close_ms skipped
   │
   ├─► [Alert Formatting & Output] (src/formatting.py & src/scanner_runner.py)
   │     • format_alert(): terminal presentation with adaptive price precision
   │
   └─► [Telegram Notification] (src/telegram_notifier.py) [If enabled]
         • Circuit breaker check -> sanitize text -> dispatch
         • On delivery error -> deduplication rollback (eligible for next cycle retry)
```

### 3.1 Stage-by-Stage Verification Matrix

| Pipeline Stage | Module / Function | Inputs & Outputs | Validation & Error Handling | Cache & Deduplication Behavior | Safety for WS Reuse |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **1. REST Fetch** | `BinanceMarketDataClient._get_with_retry` / `CandlestickClient.get_candles` | In: symbol, interval, limit.<br>Out: `requests.Response` / `list[Candle]`. | Retries transient errors (429, 418, 5xx). Fails fast on 400, 404, symbol not found. | Cached in `MarketDataCache` if enabled. TTL eviction, bounded entries. | **Fallback Only**: Reusable for backfill, reconciliation, and exchange info. |
| **2. Response Validation** | `parse_candles_response` / `parse_candle` | In: Raw JSON array.<br>Out: `list[Candle]`. | Rejects non-numeric prices, negative volume, inverted timestamps, non-chronological candles. | Pure logic; no cache. | **Adapter Required**: WebSocket klines arrive as JSON objects (`k` dict), requiring a dedicated WS parser. |
| **3. Candle Construction** | `parse_candle` | In: Raw kline fields.<br>Out: Frozen `Candle` instance. | Verifies OHLC invariants (`high >= max(open, close)`, `low <= min(open, close)`). Evaluates `is_closed`. | Immutable data structure. | **Fully Safe**: Frozen dataclass directly models both REST and WebSocket candles. |
| **4. Closed-Candle Selection** | `MarketScanner.scan_symbol` | In: Raw candle sequence.<br>Out: `closed_candles` list. | Discards forming candles (`is_closed=False`) and candles where `close_time > ref_time`. | Pure filter. | **Crucial for WS**: Must strictly ignore WebSocket messages where `k.x == False`. |
| **5. Freshness & Sync** | `check_candle_freshness` / `synchronize_timeframes` | In: `Candle` or series.<br>Out: `FreshnessReport`, `AlignedTimeframeBar`. | Detects stale candles (`age > effective_max_age`) and future clock skew. Bisect alignment without lookahead. | Pure logic; clock-injectable. | **Fully Safe**: Directly reusable for streaming candle validation. |
| **6. Indicators & Signals** | `SignalEngine.generate_signal` | In: `closed_candles`.<br>Out: `TradingSignal`. | Requires minimum 30 closed candles. Validates price series continuity. | Pure logic. | **Fully Safe**: Reusable as-is; agnostic to REST vs. WS origin. |
| **7. Multi-Factor Confluence** | `MultiFactorEngine.evaluate` | In: Closed candles, metadata, news.<br>Out: `MultiFactorAnalysisResult`. | Checks MTF technicals, volume RVOL, BTC regime. Explicitly handles missing data. | Evaluates cached candles and metadata. | **Fully Safe**: Operates strictly on validated closed candles. |
| **8. Deduplication** | `AlertDeduplicator.record_alert` | In: `ScannerAlert`.<br>Out: `bool` (recorded or duplicate). | Composite key `(symbol, tf, close_time)`. Atomic check and insert. Optional JSON persistence. | Bounded FIFO eviction buffer. | **Fully Safe**: Preserves identical alert deduplication semantics. |
| **9. Paper Tracking** | `ForwardTrackingManager` / `SignalRepository` | In: Decision setup & closed candles.<br>Out: `ForwardTrackedRecord`. | Idempotent duplicate check via DB primary key & unique index. Locks DB with `StateFileLock`. | Persistent SQLite (`forward_tracking.db`). | **Fully Safe**: Cursor tracking (`last_observed_candle_close_ms`) protects against duplicate WS events. |
| **10. Notifier / Alerts** | `ScannerRunner._deliver_telegram_trade_setup` | In: `ScannerAlert`, `TradeSetup`.<br>Out: Telegram message dispatch. | Circuit breaker blocks dispatch if failing; rolls back dedup on error. | In-memory recent trade setups buffer. | **Fully Safe**: Independent of market data transport. |

---

## 4. WebSocket Integration Boundary Recommendation

### 4.1 Boundary Architecture Principle: "Parallel Independent Ingestion, Shared Processing Core"
The WebSocket client must **not** be tightly coupled into the production scanner runner initially. Instead, it must be introduced as an independent, standalone client running parallel to existing infrastructure.

```
Existing Pipeline:
[Binance REST API] ──► [CandlestickClient] ──► [MarketScanner] ──► [SignalEngine] ──► [ForwardTrackingManager]

Proposed WS Integration:
[Binance WS Stream] ──► [BinanceWebSocketClient]
                               │
                               ▼
                   [Closed-Candle Adapter] (Validates k.x == True, parses to Candle)
                               │
                               ▼
                   [WS Candle Buffer / Reconciler] (Detects gaps, backfills via REST)
                               │
                               ▼
                   [Shared Validation & Analysis Core] (Reuses existing modules unmodified)
                               ├── src/freshness.py
                               ├── src/synchronization.py
                               ├── src/signals.py
                               ├── src/multi_factor.py
                               └── src/forward_tracking.py
```

### 4.2 Key Boundary Guarantees:
1. **Never Process Forming Candles for Signals**: Binance WebSocket kline streams emit updates every 1,000–2,000ms while a candle is forming (`k.x == False`). The WebSocket adapter must **drop or buffer** forming ticks and **only emit a candle event when `k.x == True`** and `k.T <= reference_clock_ms`.
2. **Deterministic Data Conversion**: A dedicated parsing function (`parse_ws_kline()`) must convert the Binance WebSocket payload dictionary into the canonical, immutable `Candle` dataclass, running the identical OHLC invariant and timestamp checks currently executed by `parse_candle()`.
3. **Gap Detection and REST Backfill**: Network drops or WebSocket disconnects can cause missed klines. When a closed candle arrives with `open_time > last_seen_close_time + 1`, the client must enter a recovery state, trigger a public REST backfill via `CandlestickClient.get_candles()`, reconcile the missing sequence in chronological order, and only then resume streaming processing.
4. **Idempotency & Re-entrancy Protection**: Streaming clients can receive re-delivered or delayed frames upon reconnect. The existing cursor check in `ForwardTrackingManager.update_outcomes()`:
   ```python
   if rec.baseline_last_observed_candle_close_ms is not None and bar.close_time <= rec.baseline_last_observed_candle_close_ms:
       continue
   ```
   guarantees that re-processed candles are ignored.
5. **Database Concurrency and Process Locking**: `ScannerRunner` acquires an exclusive advisory file lock (`StateFileLock` on `forward_tracking.db.lock`). The WebSocket pipeline must respect this lock and never perform uncoordinated parallel writes to the SQLite database.
6. **Preservation of Zero-Credential Safety**: The WebSocket client will connect strictly to public market data streams (`wss://stream.binance.com:9443/ws` or `/stream`). No API keys, secrets, or authenticated endpoints will be included in configuration or connections.

---

## 5. Failure, Recovery, and Data-Integrity Risks

| Failure / Risk Scenario | Likelihood | Impact | Existing Defense in Repository | Required WebSocket Mitigation |
| :--- | :--- | :--- | :--- | :--- |
| **Premature Candle Evaluation (Lookahead Bias)** | High | Severe | `CandlestickClient(closed_only=True)` and `c.close_time <= ref_time` checks. | Strict gate: Discard all WS frames where `k.x == False`. Validate `close_time <= now_ms`. |
| **Missed Candles during Reconnect** | High | Medium | REST client fetches batches of 100 historical candles. | Kline sequence tracker: If `open_time != prev_close_time + 1`, trigger REST backfill before advancing cursor. |
| **Duplicate Event Ingestion** | High | High | `AlertDeduplicator` keyed on `(symbol, tf, close_time)`; SQLite unique constraint on `(signal_id, portfolio_type)`. | WS event deduplication buffer before signal evaluation. Rely on `last_observed_candle_close_ms` cursor in tracking. |
| **Out-of-Order Frame Delivery** | Medium | High | `parse_candles_response()` validates chronological sequence. | Frame buffer with monotonic reordering before dispatching to downstream analysis. |
| **Connection Drop at 24-Hour Exchange Limit** | Certain (100% at 24h) | Medium | REST client is stateless per request. | Proactive connection rotation or bounded exponential backoff reconnection with jitter (1s–60s). |
| **Unbounded Backoff / Thread Hang** | Medium | Medium | `MarketDataRetryConfig.max_cumulative_delay_seconds` caps retries. | Strict timeout on socket receive, ping/pong heartbeats every 3 minutes, graceful shutdown event. |
| **SQLite Lock Contention / Database Busy** | Low | High | SQLite WAL mode, PRAGMA `busy_timeout=5000`, `StateFileLock`. | WS client must not write directly to DB without holding or coordinating through the existing tracking lock. |
| **Accidental Credential Exposure** | Zero (if rules kept) | Critical | `check_forbidden_credentials()` in `src/config.py` blocks startup if keys exist. | Public stream URL only (`wss://stream.binance.com:9443`). No authorization headers or keys. |

---

## 6. Dependency Findings

### 6.1 Virtual Environment Audit (`.venv`)
A full inspection of the active virtual environment (`.venv\Scripts\python.exe -m pip list`) reveals the following installed packages:
- `certifi==2026.7.22`
- `charset-normalizer==3.5.2`
- `colorama==0.4.6`
- `idna==3.20`
- `iniconfig==2.3.1`
- `packaging==26.3`
- `pip==24.3.1`
- `pluggy==1.6.0`
- `Pygments==2.21.0`
- `pytest==9.1.1`
- `python-dotenv==1.2.4`
- `requests==2.34.2`
- `SQLAlchemy==2.1.4`
- `typing_extensions==4.16.0`
- `urllib3==2.8.0`

### 6.2 Host Python Environment vs. Project Virtual Environment
- In the host Python 3.13 installation (`C:\Program Files\Python313\python.exe`), `websockets 15.0.1` and `aiohttp 3.12.15` are present.
- **However, in the project `.venv`, NO WebSocket library is installed.**
- The project's `requirements.txt` currently specifies only:
  ```
  requests>=2.31.0
  python-dotenv>=1.0.0
  pytest>=8.0.0
  sqlalchemy>=2.0.0
  ```

### 6.3 Standard Library vs. External Library Assessment
- **Python Standard Library**: Python 3.13 provides `asyncio`, `socket`, `ssl`, and `http.client`. It does **not** provide a native RFC 6455 WebSocket client. Writing a bespoke RFC 6455 client over raw sockets requires custom frame masking, defragmentation, control-frame (ping/pong) handling, and TLS handshake management, introducing significant maintenance and reliability risk.
- **External Dependency Requirement**: A dedicated, battle-tested asynchronous WebSocket library (such as `websockets>=13.0` or `websockets>=14.0`) is genuinely needed for production stability.
- **Milestone Safety Rule Adherence**: In accordance with WS-1 Critical Safety Rule 10 ("Do not install packages or alter dependencies during WS-1"), **no packages have been installed or added to `requirements.txt` during this milestone**. The dependency addition is scheduled for milestone **WS-2**.

### 6.4 Official Binance Documentation Constraints
- **Stream URL**: `wss://stream.binance.com:9443/ws` (single stream) or `wss://stream.binance.com:9443/stream?streams=<stream1>/<stream2>` (combined streams).
- **Stream Format**: `<symbol>@kline_<interval>` (e.g., `btcusdt@kline_1h`, `ethusdt@kline_5m`; symbol must be lowercase).
- **Live Stream Limit**: Up to 1024 streams per combined connection.
- **Payload `k.x` Flag**: The boolean attribute `x` indicates whether the kline is closed. `x == true` occurs only on the final tick of the interval.
- **Heartbeat / Keepalive**: Server sends WebSocket ping frames periodically; client must reply with pong frames within 10 minutes or connection is severed.
- **24-Hour Force Disconnect**: Binance terminates connections after 24 hours. Automatic reconnect with backoff is required.
- **Rate Limits**: Limit of 5 incoming connection messages per second per IP; 300 connection attempts per 5 minutes.

---

## 7. Twelve-Stage Implementation Roadmap

The roadmap below defines the structured, incremental rollout of WebSocket capabilities without disrupting the existing production scanner or paper trading engine.

```
WS-1: Architecture Inspection & Baseline (Completed in this milestone)
  │
  ▼
WS-2: Standalone Public WebSocket Client
  │
  ▼
WS-3: Closed-Candle Validation & Deduplication
  │
  ▼
WS-4: Reconnection, Backoff & Graceful Shutdown
  │
  ▼
WS-5: REST Backfill & Chronological Reconciliation
  │
  ▼
WS-6: Freshness, Synchronization & Cursor Safety
  │
  ▼
WS-7: Failure-Injection & Reliability Tests
  │
  ▼
WS-8: Provider Boundary & Controlled Integration Design
  │
  ▼
WS-9: REST/WebSocket Shadow Comparison
  │
  ▼
WS-10: Controlled Paper-Tracking Integration
  │
  ▼
WS-11: Observability & Resource Limits
  │
  ▼
WS-12: Final Integration & Regression Gate
```

### Stage Specifications:

#### WS-1: Architecture Inspection and Baseline (Current Milestone)
- **Scope**: Codebase audit, REST data flow mapping, boundary definition, dependency assessment, baseline testing.
- **Files Changed**: Only `docs/websocket/WS-1_ARCHITECTURE_BASELINE.md`.
- **Tests Required**: Run focused non-mutating test subset (market data, candlestick, freshness, sync, cache, database, lifecycle).
- **Exit Criteria**: Comprehensive architecture report approved; baseline recorded; no code or dependency mutations.
- **Safety Risks**: None (read-only).

#### WS-2: Standalone Public WebSocket Client
- **Scope**: Add `websockets` dependency to `requirements.txt`. Implement a standalone `BinanceWebSocketClient` in `src/websocket_client.py` connecting to public stream (`wss://stream.binance.com:9443/ws`). Operate in isolated thread or async loop independent of scanner.
- **Files Likely to Change**: `requirements.txt`, `src/websocket_client.py` (new), `tests/test_websocket_client.py` (new).
- **Tests Required**: Mock WebSocket server tests verifying connection, stream subscription (`<symbol>@kline_<interval>`), and frame reception.
- **Exit Criteria**: Client connects, subscribes, receives mock frames, and disconnects cleanly. Zero touch to production scanner.
- **Safety Risks**: Network hangs or blocking event loops. Mitigation: isolated thread with shutdown event.

#### WS-3: Closed-Candle Validation and Deduplication
- **Scope**: Implement `parse_ws_kline()` to transform Binance WS kline JSON payloads to frozen `Candle` instances. Enforce `k.x == True` gate (discard all forming ticks). Validate OHLC invariants and timestamps.
- **Files Likely to Change**: `src/candlestick.py` (or WS adapter), `tests/test_websocket_parser.py` (new).
- **Tests Required**: Unit tests verifying forming klines (`k.x=False`) are rejected, closed klines (`k.x=True`) produce valid `Candle` objects, and invalid OHLC raises `ValidationError`.
- **Exit Criteria**: 100% test coverage for payload parsing and closed-only filtering.
- **Safety Risks**: Inadvertent leakage of forming candles. Mitigation: strict boolean assertion `assert payload["k"]["x"] is True`.

#### WS-4: Reconnection, Backoff, and Graceful Shutdown
- **Scope**: Implement exponential backoff with jitter for reconnection. Handle 24-hour Binance forced disconnects, unexpected socket resets, and ping/pong heartbeats. Support clean shutdown releasing all resources.
- **Files Likely to Change**: `src/websocket_client.py`, `tests/test_websocket_reconnection.py` (new).
- **Tests Required**: Simulated disconnections, abnormal closures (1006), forced timeouts, ping/pong validation, clean thread exit without lingering sockets.
- **Exit Criteria**: Client withstands repeated disconnection injections, recovers within bounded backoff, and shuts down without leaking sockets.
- **Safety Risks**: Rapid reconnection loop triggering Binance IP bans. Mitigation: capped backoff with jitter and max attempt bounds.

#### WS-5: REST Backfill and Chronological Reconciliation
- **Scope**: Implement gap detection (`open_time > last_close_time + 1`). On disconnect recovery or detected gap, call `CandlestickClient.get_candles()` via public REST, reconcile missed candles chronologically, and buffer them before resuming live stream processing.
- **Files Likely to Change**: `src/websocket_reconciler.py` (new), `tests/test_websocket_backfill.py` (new).
- **Tests Required**: Synthetic gap generation, REST backfill integration, chronological ordering verification, duplicate removal.
- **Exit Criteria**: Missed candles are backfilled from REST and delivered without gaps or duplicate timestamps.
- **Safety Risks**: REST rate limiting during backfill. Mitigation: reuse `MarketDataRetryPolicy` with HTTP 429 backoff.

#### WS-6: Freshness, Synchronization, and Cursor Safety
- **Scope**: Integrate `src/freshness.py` and `src/synchronization.py` with the streaming candle pipeline. Ensure stream timestamps match exchange close boundaries and multi-timeframe candles synchronize without lookahead bias.
- **Files Likely to Change**: `src/websocket_pipeline.py` (new), `tests/test_websocket_synchronization.py` (new).
- **Tests Required**: Multi-timeframe stream alignment tests, clock skew detection, stale data flagging.
- **Exit Criteria**: Aligned multi-timeframe bars generated from streaming data match the exact outputs produced by REST synchronization.
- **Safety Risks**: Clock drift between local machine and Binance exchange. Mitigation: freshness tolerance buffer and clock skew flagging.

#### WS-7: Failure-Injection and Reliability Tests
- **Scope**: Comprehensive stress testing under hostile simulated conditions: packet loss, corrupted frames, malformed JSON, out-of-order delivery, extreme latency, and mock exchange downtime.
- **Files Likely to Change**: `tests/test_websocket_resilience.py` (new).
- **Tests Required**: Fault injection harness testing all error paths and edge cases.
- **Exit Criteria**: Zero uncaught exceptions, zero deadlocks, zero resource leaks under continuous fault injection.
- **Safety Risks**: Test flakiness. Mitigation: fully deterministic mock transport with injectable time.

#### WS-8: Provider Boundary and Controlled Integration Design
- **Scope**: Create an abstracted `MarketDataProvider` interface capable of switching between or combining REST polling and WebSocket streaming. Define configuration toggles (`MARKET_DATA_PROVIDER=rest|websocket|hybrid`).
- **Files Likely to Change**: `src/market_data_provider.py` (new), `src/config.py`, `tests/test_market_data_provider.py` (new).
- **Tests Required**: Interface parity tests ensuring both providers satisfy the identical contract.
- **Exit Criteria**: Provider interface validated; default remains `rest` ensuring backward compatibility.
- **Safety Risks**: Breaking existing scanner runner interface. Mitigation: default to REST provider with zero behavioral changes.

#### WS-9: REST/WebSocket Shadow Comparison
- **Scope**: Run WebSocket client in "shadow mode" parallel to REST polling. Compare emitted closed candles, computed indicators, and signals side-by-side without triggering trades or alerts.
- **Files Likely to Change**: `src/shadow_comparator.py` (new), `tests/test_shadow_comparator.py` (new).
- **Tests Required**: Shadow comparison tests checking 100% agreement between REST and WS generated signals over identical historical periods.
- **Exit Criteria**: Zero divergence in signals, indicator values, or candle OHLCV over comparison window.
- **Safety Risks**: Divergence due to candle close timing. Mitigation: compare strictly on identical `candle_close_time`.

#### WS-10: Controlled Paper-Tracking Integration
- **Scope**: Connect verified WebSocket-provided closed candles to `ForwardTrackingManager` in an isolated test environment with a temporary SQLite database. Verify outcome progression and cursor safety.
- **Files Likely to Change**: `tests/test_websocket_forward_tracking.py` (new).
- **Tests Required**: Full paper-trading lifecycle tests using streaming candle feed with temporary SQLite DB.
- **Exit Criteria**: Outcomes, fills, SL/TP triggers, and MFE/MAE metrics match REST-driven tracking with zero duplicate fills.
- **Safety Risks**: Accidental mutation of `forward_tracking.db`. Mitigation: strictly enforce temporary in-memory or fixture DB paths in tests; verify production DB untouched.

#### WS-11: Observability and Resource Limits
- **Scope**: Add telemetry metrics to `HealthMonitor` for WebSocket connection state, reconnect count, message latency, gap count, and memory footprint. Enforce bounded buffer limits.
- **Files Likely to Change**: `src/health.py`, `src/websocket_client.py`, `tests/test_websocket_health.py` (new).
- **Tests Required**: Health telemetry recording tests, memory leak tests under high message volume.
- **Exit Criteria**: Health monitor accurately exposes WebSocket status; memory remains strictly bounded.
- **Safety Risks**: Memory bloat from accumulating unpruned message buffers. Mitigation: fixed-size deque buffers.

#### WS-12: Final Integration and Regression Gate
- **Scope**: Final end-to-end integration test gate. Run complete test suite across all subsystems. Verify production scanner, Telegram notifier, paper portfolio, and forward tracking remain 100% regression-free.
- **Files Likely to Change**: Documentation updates, final integration config wiring.
- **Tests Required**: Full project test suite execution across all 54 test modules.
- **Exit Criteria**: All tests pass; zero regressions; production scanner safe to enable WebSocket provider.
- **Safety Risks**: Unintended side effects in production scanning. Mitigation: feature flag defaults to REST until explicitly enabled by user.

---

## 8. Explicit Implementation Prerequisites

Before any code for **WS-2** (Standalone Public WebSocket Client) is written, the following prerequisites must be confirmed:
1. **User Review and Sign-off**: WS-1 report reviewed and accepted by the user.
2. **Virtual Environment Isolation**: Dependency installation must target only the local project virtual environment (`.venv`), never host global Python.
3. **Dedicated New Module**: WebSocket logic must live in a new, uncoupled module (e.g., `src/websocket_client.py`), leaving `src/market_data.py` and `src/candlestick.py` completely operational for REST fallback.
4. **No Production Database Interaction**: WS-2 through WS-9 tests must use mock transports or temporary test databases (`tmp_path`), never `forward_tracking.db`.
5. **No Live Exchange Credentials**: Verify `.env` contains no API keys or secrets before any network connectivity test.

---

## 9. Baseline Test & Inspection Results

### 9.1 Environment & Git Status
- **Current Git Branch**: `main` (up to date with `origin/main`).
- **Working Tree**: Pre-existing unstaged modifications exist across several working files from prior development milestones (`.gitignore`, `requirements.txt`, `src/scanner_runner.py`, etc.). No branch switching, stash, reset, or checkout was performed.
- **Production Database**: `forward_tracking.db` exists in workspace root (155,648 bytes) and was **strictly preserved without read, write, or modification**.
- **Preserved Directories**: `backups/`, `phase2k_trial_20261012_194456/`, and `scratch/` were **strictly preserved without alteration**.

### 9.2 Focused Non-Mutating Unit Test Execution Results
The following non-mutating test modules were executed using `.venv\Scripts\python.exe -m pytest` to establish the baseline of the existing market data, calculation, database, and tracking subsystems:

```
Test Suite 1: Market Data, Candlesticks, Freshness, Synchronization, Caching
Command: .venv\Scripts\python.exe -m pytest tests/test_market_data.py tests/test_candlestick.py tests/test_freshness.py tests/test_synchronization.py tests/test_cache.py
Result: 300 passed in 6.48s (100% pass rate)

Test Suite 2: SQLite Database Foundation & Repository
Command: .venv\Scripts\python.exe -m pytest tests/test_database.py tests/test_repository.py
Result: 31 passed in 4.62s (100% pass rate)

Test Suite 3: SQLite Paper-Trade Lifecycle Verification
Command: .venv\Scripts\python.exe -m pytest tests/test_sqlite_lifecycle_verification.py
Result: 12 passed in 3.62s (100% pass rate)

Test Suite 4: Independent Outcome Processing & Idempotency
Command: .venv\Scripts\python.exe -m pytest tests/test_independent_outcome_processing.py
Result: 11 passed in 3.92s (100% pass rate)

Test Suite 5: Process Locking & Contention
Command: .venv\Scripts\python.exe -m pytest tests/test_scanner_runner.py -k "lock"
Result: 6 passed, 75 deselected in 2.55s (100% pass rate)

Test Suite 6: Market Scanner & Alert Deduplication
Command: .venv\Scripts\python.exe -m pytest tests/test_scanner.py
Result: 168 passed in 1.93s (100% pass rate)

Test Suite 7: Multi-Factor Intelligence & Confluence
Command: .venv\Scripts\python.exe -m pytest tests/test_multi_factor.py
Result: 30 passed in 6.91s (100% pass rate)

TOTAL BASELINE TESTS VERIFIED: 558 PASSED, 0 FAILED.
```

All tested subsystems operate exactly as specified with zero failures.

---

## 10. Unverified Assumptions and Open Questions

1. **Combined Streams vs. Individual Streams**: Binance supports combined streams (`/stream?streams=btcusdt@kline_1h/ethusdt@kline_1h/...`) up to 1024 streams per socket. For watchlist monitoring (e.g. 10–50 pairs across 1–4 timeframes), a single combined stream socket is far more efficient than individual connections. *Assumption to verify in WS-2: Combined stream performance on Windows with asyncio.*
2. **Ping/Pong Protocol Details**: The Binance WebSocket documentation specifies server-initiated ping frames and client-initiated pong frames. Some Binance endpoints also accept text-based JSON `{"method": "PING"}`. *Assumption to verify in WS-4: Standard RFC 6455 protocol ping/pong handling via `websockets` library is sufficient.*
3. **Execution Model for Scanner Integration**: When WebSocket streaming is fully integrated in WS-10/WS-12, should the runner maintain a continuous background event loop thread that pushes closed candles into a thread-safe queue consumed by the runner, or should the runner become fully native `asyncio`? *Recommendation: Maintain a dedicated background daemon thread running an asyncio event loop, communicating with the synchronous scanner runner via `queue.Queue`. This avoids rewriting the entire synchronous scanner, Telegram, and SQLite architecture.*

---

## 11. Recommendation for Milestone WS-2

**Milestone WS-2 is ready to begin upon user approval.**

### Specific Recommendations for WS-2:
1. **Dependency Addition**: Add `websockets>=13.0` to `requirements.txt` and install into the project virtual environment (`.venv`).
2. **Isolated Client Implementation**: Create `src/websocket_client.py` as an entirely self-contained client class (`BinanceWebSocketClient`) that:
   - Connects only to Binance public Spot endpoint `wss://stream.binance.com:9443/ws` or `/stream`.
   - Never requests or accepts private credentials.
   - Runs in a background thread or isolated async loop.
   - Exposes clean callbacks: `on_message(raw_json)`, `on_error(exc)`, `on_close()`.
3. **Do Not Touch Production Scanner**: Keep `src/scanner_runner.py`, `src/scanner.py`, and `forward_tracking.db` completely untouched during WS-2.
4. **Mocked Unit Testing**: Validate WS-2 using a local mock WebSocket server in `tests/test_websocket_client.py`.
