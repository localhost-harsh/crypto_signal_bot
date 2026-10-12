# Crypto Signal Bot

A modular Python project focused on cryptocurrency market data analysis and paper-trading simulation.

---

## ⚠️ Important Safety & Project Boundaries

- **Paper-Trading Only**: This project is strictly designed for **paper-trading simulation and market analysis**. No real capital, private account credentials, or live order executions are supported.
- **Zero Secrets in Code or Version Control**: Never commit API keys, bot tokens, passwords, or private environment variables.
- **Public Market Data Only**: Market data ingestion relies strictly on public endpoints (e.g., Binance public market data) that do not require private exchange keys.
- **Phase-Gated Development**: Milestone 7 introduces deterministic signal recommendations (`BUY`, `SELL`, `HOLD`), but simulated order execution, balance mutations, and position sizing are strictly deferred to Milestone 8. Live exchange trading is permanently prohibited.

---

## Project Structure

```text
crypto_signal_bot/
├── .github/
│   └── workflows/
│       └── tests.yml          # CI workflow running automated tests on main
├── .env.example               # Template for local environment variables
├── .gitignore                 # Git exclusion rules (venv, cache, logs, secrets, db)
├── pytest.ini                 # Pytest configuration (testpaths, pythonpath, options)
├── README.md                  # Project documentation and setup guide
├── requirements.txt           # Minimal Python dependencies
├── docs/
│   └── BUG_LOG.md             # Bug tracker, root cause analyses, and regression tests
├── src/
│   ├── __init__.py            # Application package and public exports
│   ├── analysis.py            # Market analysis engine and trend regime classification
│   ├── backtest.py            # Historical backtesting engine for spot long-only portfolios
│   ├── cache.py               # In-memory market data cache with LRU eviction and TTL
│   ├── candlestick.py         # Binance public spot OHLCV candlestick ingestion & validation
│   ├── config.py              # Environment settings loader and safety validation
│   ├── freshness.py           # Candlestick recency assessment and staleness detection
│   ├── historical_signal_analysis.py # Historical signal performance analysis and sample sufficiency metrics
│   ├── indicators.py          # Technical indicators (SMA, EMA, RSI, ATR, MACD)
│   ├── logging_config.py      # Structured console/JSON logging and credential redaction
│   ├── market_data.py         # Binance public spot market data ingestion
│   ├── monte_carlo.py         # Monte Carlo simulation, sequence risk & ruin analysis
│   ├── performance_report.py  # Performance reporting, deterministic JSON export, and terminal formatting
│   ├── risk_metrics.py        # Portfolio risk and performance evaluation metrics
│   ├── scanner.py             # Market scanner, configuration, and alert deduplication
│   ├── scanner_runner.py      # Continuous scanner runner and terminal interface
│   ├── signal_evaluation.py   # Historical signal quality evaluation and forward excursion metrics
│   ├── signals.py             # Deterministic signal generation engine (BUY, SELL, HOLD)
│   ├── strategy_robustness.py # Multi-scenario strategy robustness testing & stress-testing
│   ├── synchronization.py     # Multi-timeframe alignment without lookahead bias
│   ├── telegram_commands.py   # Interactive Telegram command routing, context inspection & polling listener
│   ├── telegram_notifier.py   # Telegram notification configuration, formatting, and delivery client
│   └── walk_forward.py        # Out-of-sample split & walk-forward validation framework
└── tests/
    ├── __init__.py            # Automated test suite package
    ├── test_analysis.py       # Unit tests for market analysis engine & regime classification
    ├── test_analytics_integration.py # Multi-stage analytics integration & end-to-end workflow tests
    ├── test_backtest.py       # Unit and integration tests for backtesting engine
    ├── test_cache.py          # Unit tests for in-memory cache and LRU eviction
    ├── test_candlestick.py    # Unit tests for candlestick ingestion and validation
    ├── test_config.py         # Configuration and safety guardrail tests
    ├── test_freshness.py      # Unit tests for data freshness and staleness detection
    ├── test_historical_signal_analysis.py # Unit and integration tests for historical signal analysis
    ├── test_indicators.py     # Unit tests for technical indicators calculations
    ├── test_logging_config.py # Unit tests for structured logging and credential redaction
    ├── test_market_data.py    # Mocked tests for Binance market data ingestion
    ├── test_monte_carlo.py    # Unit and integration tests for Monte Carlo sequence risk analysis
    ├── test_performance_report.py # Unit and integration tests for performance reporting layer
    ├── test_risk_metrics.py   # Unit and integration tests for risk metrics foundation
    ├── test_scanner.py        # Unit and integration tests for market scanner & deduplication
    ├── test_scanner_runner.py # Unit and integration tests for scanner runner & terminal interface
    ├── test_signal_evaluation.py # Unit and integration tests for signal quality evaluation
    ├── test_signals.py        # Unit and integration tests for signal engine & lookahead protection
    ├── test_strategy_robustness.py # Unit and integration tests for strategy robustness testing
    ├── test_synchronization.py# Unit tests for multi-timeframe synchronization
    ├── test_telegram_commands.py # Unit and integration tests for Telegram command handler & polling listener
    ├── test_telegram_notifier.py # Unit tests for Telegram configuration, alert formatting, and delivery client
    └── test_walk_forward.py   # Unit and integration tests for walk-forward validation
```

---

## Getting Started

### 1. Prerequisites

- Python 3.10+ (tested on Python 3.12 and 3.13)
- Git installed

### 2. Set Up Virtual Environment

#### On Windows (PowerShell):
```powershell
python -m venv .venv

# If script execution is restricted in your PowerShell session:
Set-ExecutionPolicy -Scope Process -ExecutionPolicy RemoteSigned

# Activate the virtual environment:
.\.venv\Scripts\Activate.ps1
```

#### On Linux / macOS:
```bash
python3 -m venv .venv
source .venv/bin/activate
```

### 3. Install Dependencies

Install the initial minimal dependencies into your virtual environment:
```powershell
# Inside activated virtual environment:
pip install -r requirements.txt

# Or directly using the virtual environment pip binary:
.\.venv\Scripts\pip.exe install -r requirements.txt
```

### 4. Configure Environment Variables

Create your local `.env` file from the provided template:

```powershell
Copy-Item .env.example .env     # Windows PowerShell
# or
cp .env.example .env            # macOS / Linux
```

Adjust the values in `.env` as needed. The default settings use public Binance endpoints and simulated paper balances.

#### Configuration Hardening & Secret Guardrails

The application configuration layer (`src.config`) strictly enforces operational reliability and safety boundaries:

- **Forbidden Exchange Credentials**: The bot operates exclusively on public market data and paper trading. Supplying private credentials (`BINANCE_API_KEY` or `BINANCE_API_SECRET`) triggers an immediate startup safety violation (`ValueError`), preventing accidental credential leakage or unauthorized trading capabilities.
- **Log Level Validation**: `LOG_LEVEL` is validated against standard Python logging levels: `DEBUG`, `INFO`, `WARNING`, `ERROR`, and `CRITICAL`.
- **Log Format Validation**: `LOG_FORMAT` supports `console` (human-readable terminal output) and `json` (machine-readable structured logging), defaulting to `console`.
- **Safe Serialization**: `AppConfig.to_safe_dict()` and `TelegramConfig.to_safe_dict()` provide dictionary representations safe for logging and operational health inspection. Telegram bot tokens are strictly masked (`[REDACTED]`) in representations and safe dictionaries.

#### Centralized Structured Logging & Secret Redaction

The `src.logging_config` module provides centralized application logging:

- **Idempotent Setup**: `configure_logging(config)` configures the root logger based on `config.log_level` and `config.log_format` (`console` or `json`). Calling it repeatedly replaces application handlers without duplicating output or removing foreign handlers (such as test runners).
- **JSON Formatting**: When `LOG_FORMAT=json`, outputs deterministic JSON log records containing ISO-8601 UTC timestamps, level, logger name, message, and safe contextual attributes.
- **Secret Redaction**: Emitted log messages, formatting arguments, contextual fields, and exception tracebacks are automatically filtered to redact Telegram bot tokens (`[REDACTED]`) and sensitive URL paths (`/bot[REDACTED]/`).


### 5. Running Tests & Code Quality Verification

Run the complete test suite and code quality checks using PowerShell:

```powershell
# Run the complete test suite:
.\.venv\Scripts\python.exe -m pytest -q

# Verify clean bytecode compilation across all source and test modules:
.\.venv\Scripts\python.exe -m compileall -q src tests

# Check for git whitespace or line-ending anomalies:
git diff --check

# Check repository working tree and branch status:
git status --short --branch
```

---

## Market Data Ingestion (Public Binance Spot API)

The `src.market_data` module provides spot price retrieval using Binance's official public REST API (`GET /api/v3/ticker/price`):

- **No Private Credentials**: Relies strictly on public endpoints—no API key or secret required.
- **Strict Data Validation**: Validates symbol formatting and parses prices, rejecting missing, non-numeric, non-finite (`NaN`, `Inf`), zero, or negative prices.
- **Resilient Error Handling**: Maps network timeouts, connection failures, Binance rate limits (`HTTP 429` / `418`), and unknown symbols (`HTTP 400` / `404`) to explicit domain exceptions (`NetworkError`, `RateLimitError`, `SymbolNotFoundError`, `ValidationError`).
- **Configurable**: Reuses the centralized application configuration system (`BINANCE_PUBLIC_BASE_URL`, `BINANCE_REQUEST_TIMEOUT_SECONDS`).

- **Market Data Resilience & Retry Policy**:
  - Reusable, bounded exponential backoff retry engine (`MarketDataRetryPolicy`, `MarketDataRetryConfig`).
  - Automatically retries transient faults: HTTP 500, 502, 503, 504, connection timeouts, and network disconnects.
  - Rate-limit aware: respects HTTP 429 / 418 `Retry-After` headers (numeric seconds and HTTP dates) up to `max_retry_after_seconds` (fails fast if server wait exceeds budget).
  - Permanent failure fast-fail: HTTP 400 and 404 (and Binance error code `-1121`) abort immediately without sleeping or retrying.
  - Cumulative delay cap: guarantees bounded total retry delay (`max_cumulative_delay_seconds`), preventing runaway backoff cascades.
  - Single-layer retry ownership: `CandlestickClient` and composite queries (`get_multi_timeframe_candles`, `get_multi_symbol_candles`) use single-layer request-level retry ownership, preventing exponential retry multiplication.
  - Freshness safety: retries do not guarantee timely delivery or prevent missed candle boundaries; stale candle timestamps remain safely rejected by the downstream freshness validator.

### Python Usage Example

```python
from src import (
    BinanceMarketDataClient,
    MarketDataRetryConfig,
    MarketDataRetryPolicy,
    fetch_ticker_price,
)

# 1. Quick price check for a single trading pair
ticker = fetch_ticker_price("BTCUSDT")
print(f"{ticker.symbol}: ${ticker.price:,.2f}")

# 2. Batch price check using BinanceMarketDataClient with customized retry policy
retry_policy = MarketDataRetryPolicy(
    config=MarketDataRetryConfig(
        max_attempts=3,
        base_delay_seconds=0.5,
        max_delay_seconds=4.0,
        max_retry_after_seconds=30.0,
        max_cumulative_delay_seconds=10.0,
    )
)
client = BinanceMarketDataClient(retry_policy=retry_policy)
prices = client.get_ticker_prices(["BTCUSDT", "ETHUSDT"])
for symbol, data in prices.items():
    print(f"{symbol}: ${data.price:,.2f}")
```

---

## OHLCV Candlestick Data Retrieval & Validation

The `src.candlestick` module provides candlestick ingestion from Binance's official Spot REST API (`GET /api/v3/klines`):

- **Comprehensive Candle Model**: Each candle represents `open_time`, `open_price`, `high_price`, `low_price`, `close_price`, `volume`, `close_time`, and `is_closed` (with convenient shorthand aliases `.open`, `.high`, `.low`, `.close`, and `.is_forming`).
- **Supported Timeframes**: Supports all official Binance Spot intervals: `1s`, `1m`, `3m`, `5m`, `15m`, `30m`, `1h`, `2h`, `4h`, `6h`, `8h`, `12h`, `1d`, `3d`, `1w`, `1M`.
- **Strict Data Integrity**:
  - Validates positive integers for `open_time` and `close_time`, ensuring `close_time >= open_time`.
  - Rejects missing, non-numeric, non-finite (`NaN`, `Inf`), zero, or negative prices.
  - Enforces OHLC consistency: `high >= max(open, close, low)` and `low <= min(open, close, high)`.
  - Rejects negative or non-finite volume (allows zero volume for illiquid intervals).
  - Validates chronological ordering and rejects duplicate timestamps.
  - Gracefully handles empty exchange responses.
- **Completed vs Forming Candles**: Dynamically evaluates whether each candle is confirmed closed or actively forming. The `closed_only=True` parameter ensures trading logic never accidentally consumes an incomplete candle as confirmed.
- **Single & Multi-Timeframe Retrieval**: Seamlessly retrieve individual or multiple timeframes without duplicated logic.

### Python Usage Examples

```python
from src import CandlestickClient, fetch_candles, fetch_multi_timeframe_candles

# 1. Fetch recent 1-hour candles for BTCUSDT
candles = fetch_candles("BTCUSDT", timeframe="1h", limit=50)
for c in candles:
    print(f"[{c.timeframe}] O:{c.open} H:{c.high} L:{c.low} C:{c.close} Vol:{c.volume} (Closed: {c.is_closed})")

# 2. Fetch only confirmed closed candles
confirmed = fetch_candles("BTCUSDT", timeframe="15m", limit=20, closed_only=True)
latest_closed = confirmed[-1]
print(f"Latest closed 15m candle close price: ${latest_closed.close:,.2f}")

# 3. Multi-timeframe analysis using CandlestickClient
client = CandlestickClient()
mtf_candles = client.get_multi_timeframe_candles(
    symbol="BTCUSDT",
    timeframes=["1m", "15m", "1h", "4h"],
    limit=50,
    closed_only=True,
)
for tf, tf_candles in mtf_candles.items():
    print(f"Timeframe {tf}: {len(tf_candles)} closed candles loaded")

# 4. CandlestickClient with custom retry policy
client = CandlestickClient(retry_policy=retry_policy)
candles = client.get_candles("BTCUSDT", timeframe="1h", limit=100)
```

---

## Market-Data Caching (`src.cache`)

The `src.cache` module provides lightweight in-memory caching for candlestick queries:

- **Parameter-Bound Keys**: Cache keys capture `symbol`, `timeframe`, `limit`, `closed_only`, and time boundaries.
- **LRU Capacity Limits**: Automatically evicts least recently used items when `market_data_cache_max_entries` is reached, avoiding unbounded memory growth.
- **TTL Expiration**: Configurable expiration (`MARKET_DATA_CACHE_TTL_SECONDS`, default 60s). Stale entries are never returned.
- **Caller Mutation Isolation**: Stores immutable tuples and returns new list instances on lookup, protecting internal cache state against accidental caller mutation.
- **Zero Failed Caching**: Failed HTTP requests, network timeouts, and invalid market data are never stored.
- **Deterministic Testing**: Supports clock injection for reproducible time-dependent testing without arbitrary delays.

### Caching Usage Example

```python
from src import CandlestickClient

client = CandlestickClient()

# 1. First retrieval fetches from Binance and caches result
candles = client.get_candles("BTCUSDT", "1h", limit=50)

# 2. Subsequent query within TTL returns immediately from memory
cached = client.get_candles("BTCUSDT", "1h", limit=50)

# 3. Force-refresh bypasses cache and updates it with fresh data
fresh = client.get_candles("BTCUSDT", "1h", limit=50, force_refresh=True)

# 4. Clear cache manually when needed
client.clear_cache()
```

---

## Multi-Timeframe Synchronization (`src.synchronization`)

The `src.synchronization` module aligns candlestick series across multiple timeframes without array-index assumptions, data fabrication, or lookahead bias:

- **Close-Time Alignment Convention**: Finalized bar values are only known when a candle completes. By default, synchronization uses `close_time`, matching each base candle with the latest confirmed candle in secondary timeframes where `c.close_time <= base_candle.close_time`.
- **Anti-Lookahead Guarantee**: Future unclosed candles are never aligned with past timestamps. For strict lookahead-free signals, always use `alignment_key="close_time"`. The optional `alignment_key="open_time"` matches by interval start time and is reserved for display/bucket grouping, as historical closed bars sharing an open timestamp contain future bar data.
- **Explicit Missing Data**: Gaps and missing periods are represented as `None` rather than artificially fabricated candles.
- **Chronological & Duplicate Validation**: Rejects duplicated timestamps and non-chronological sequences with `ValidationError`.

### Synchronization Usage Example

```python
from src import CandlestickClient, synchronize_timeframes

client = CandlestickClient()
series = client.get_multi_timeframe_candles("BTCUSDT", timeframes=["15m", "1h", "4h"], limit=50)

# Synchronize 1h and 4h series relative to 15m base bars
aligned_bars = synchronize_timeframes(series, base_timeframe="15m")

for bar in aligned_bars:
    base = bar.base_candle
    h1 = bar.get("1h")
    h4 = bar.get("4h")
    print(f"Timestamp {bar.timestamp} | 15m Close: {base.close} | 1h Confirmed: {h1.close if h1 else 'None'}")
```

---

## Market-Data Freshness Assessment (`src.freshness`)

The `src.freshness` module validates whether market data is sufficiently recent for trading decisions:

- **Forming vs Completed Distinction**: Correctly evaluates completed candles against `close_time` and actively forming candles within `open_time..close_time`.
- **Delayed & Overdue Detection**: Identifies overdue unclosed intervals and delayed updates.
- **Clock Skew Detection**: Flags future timestamps as anomalies.
- **Deterministic Clocks**: Accepts explicit reference epoch timestamps for reproducible testability.
- **Strict Domain Exceptions**: `assert_candle_freshness` raises `StaleDataError` instead of disguising stale data.

### Freshness Usage Example

```python
from src import CandlestickClient, assert_candle_freshness, check_candle_freshness

client = CandlestickClient()
candles = client.get_candles("BTCUSDT", "1h", limit=10)

# 1. Non-raising freshness assessment
report = check_candle_freshness(candles[-1], max_age_seconds=120.0)
if not report.is_fresh:
    print(f"Data is stale: {report.reason}")

# 2. Strict assertion raising StaleDataError if data exceeds freshness threshold
assert_candle_freshness(candles, max_age_seconds=300.0)
```

---

## Technical Indicators & Market Analysis (`src.indicators` & `src.analysis`)

Milestone 6 introduces a pure Python, lookahead-free market analysis engine that calculates technical indicators directly from validated candlestick data:

- **Mathematical Indicators**:
  - **SMA (Simple Moving Average)**: Standard arithmetic moving average over configurable periods.
  - **EMA (Exponential Moving Average)**: Multiplier $\alpha = \frac{2}{n+1}$, seeded by the initial period SMA.
  - **RSI (Relative Strength Index)**: J. Welles Wilder Jr.'s original smoothed RSI with inclusive bounds strictly in $[0.0, 100.0]$. Flat prices yield neutral `50.0`.
  - **ATR (Average True Range)**: Measures true price expansion using Wilder's smoothing: $\max(H-L, |H-C_{prev}|, |L-C_{prev}|)$.
  - **MACD (Moving Average Convergence Divergence)**: Fast EMA (12), Slow EMA (26), Signal EMA (9), and Histogram ($MACD - Signal$).
- **Strict 1:1 Index Alignment**: Output lists match the length of the input series with `None` padding across the warm-up period.
- **Deterministic Market Analysis**:
  - `MarketAnalyzer`: Aggregates indicators and computes an immutable `MarketAnalysisSnapshot`.
  - **Trend Regime Classification**: Evaluates latest indicator metrics into `BULLISH`, `BEARISH`, or `NEUTRAL`.
  - **Safety Boundaries**: Missing required history (< 50 bars) or zero volatility ($ATR == 0.0$) strictly classifies as `NEUTRAL`.
- **Snapshot Immutability**: All nested indicator mappings are defensively copied into read-only `MappingProxyType` instances.

### Market Analysis Usage Example

```python
from src import CandlestickClient, MarketAnalyzer

client = CandlestickClient()
candles = client.get_candles("BTCUSDT", "1h", limit=100)

analyzer = MarketAnalyzer()
snapshot = analyzer.analyze(candles)

print(f"Symbol: {snapshot.symbol} | Timeframe: {snapshot.timeframe}")
print(f"Latest Close: {snapshot.latest_close:.2f}")
print(f"Trend Regime: {snapshot.trend_regime}")
print(f"Summary: {snapshot.summary}")
print(f"SMA 20: {snapshot.sma[20]:.2f} | SMA 50: {snapshot.sma[50]:.2f}")
print(f"RSI 14: {snapshot.rsi:.1f}")
if snapshot.macd:
    print(f"MACD: {snapshot.macd.macd:.2f} | Signal: {snapshot.macd.signal:.2f} | Hist: {snapshot.macd.histogram:.2f}")
print(f"ATR 14: {snapshot.atr:.2f}")
```

---

## Signal Generation Engine (`src.signals`)

Milestone 7 introduces a deterministic, testable, and strictly signal-only **Signal Generation Engine** (`SignalEngine`) that consumes validated market data and analysis snapshots to generate immutable trading recommendations (`BUY`, `SELL`, `HOLD`) with full rationales and indicator metadata:

- **Strict Signal-Only Scope**:
  - Produces directional signals (`BUY`, `SELL`, `HOLD`) only.
  - No order execution, no account balance mutations, no position sizing, and no execution-enabling flags.
- **Public API Methods**:
  - `generate_signal(candles, *, reference_time_ms=None)`: Evaluates a series of `Candle` objects and generates a signal for the latest closed bar.
  - `evaluate_snapshot(snapshot, latest_candle, *, reference_time_ms=None)`: Evaluates a precomputed `MarketAnalysisSnapshot` against its corresponding closed `Candle`.
- **Configurable RSI Thresholds**:
  - Defaults: `rsi_overbought=70.0`, `rsi_oversold=30.0`.
  - Strictly validates the invariant: $0.0 < rsi\_oversold < 50.0 < rsi\_overbought < 100.0$.
- **Strict Decision Precedence**:
  1. **Structural Validation & Completeness**: Validates indicator types and ranges; any `None` indicator (warm-up in progress) safely returns `HOLD`.
  2. **ATR Volatility Precedence**: Zero or near-zero volatility ($ATR \le 10^{-12}$) forces `HOLD`.
  3. **MACD Precision Tolerance**: Floating-point near-zero noise ($|MACD - Signal| \le \text{tolerance}$) forces `HOLD`.
  4. **Regime Precedence**: `NEUTRAL` trend regime forces `HOLD`.
  5. **Directional Rules**:
     - **BUY**: Bullish regime, $latest\_close > slow\_sma$, $fast\_sma > slow\_sma$, $MACD > Signal$, and $50.0 < RSI \le rsi\_overbought$.
     - **SELL**: Bearish regime, $latest\_close < slow\_sma$, $fast\_sma < slow\_sma$, $MACD < Signal$, and $rsi\_oversold \le RSI < 50.0$.
     - **Overbought / Oversold**: RSI exceeding configured boundaries produces `HOLD` with boundary-specific rationales.
     - **Neutral Midpoint**: $RSI == 50.0$ produces `HOLD`.
     - **Deterministic Fallbacks**: Failed confirmation criteria produce `HOLD` with descriptive rationales.
- **Safeguards & Lookahead Protection**:
  - Enforces closed-candle checks (`latest_candle.is_closed is True`).
  - Strict consistency check between snapshot and candle (symbol, timeframe, timestamp, close price).
  - Enforces freshness validation without bypass; supports deterministic `reference_time_ms` injection for test reproducibility.
  - Verified causal historical prefix independence: future candles cannot alter signals computed at historical bar $T$.

### Signal Generation Usage Example

```python
from src import CandlestickClient, SignalEngine

client = CandlestickClient()
candles = client.get_candles("BTCUSDT", "1h", limit=100)

engine = SignalEngine(rsi_overbought=70.0, rsi_oversold=30.0)
signal = engine.generate_signal(candles)

print(f"Symbol: {signal.symbol} | Timeframe: {signal.timeframe}")
print(f"Signal: {signal.signal}")
print(f"Rationale: {signal.rationale}")
print(f"Close: {signal.indicators['latest_close']}")
print(f"RSI: {signal.indicators['rsi']}")
print(f"MACD Histogram: {signal.indicators['macd_histogram']}")
```

---

## Historical Backtesting Engine (`src.backtest`)

Milestone 8 introduces an offline, deterministic, in-memory **Historical Backtesting Engine** (`BacktestEngine`) that simulates trading performance by evaluating historical candlesticks against recommendations from `SignalEngine` for a spot long-only portfolio.

### Core Architecture & Assumptions

- **Offline & In-Memory**: Operates entirely without network requests, exchange credentials, or private API keys. Works directly on caller-supplied sequences of closed historical candles.
- **Spot Long-Only Rules**:
  - Supports a single hypothetical position at a time (Flat or Long).
  - `CASH + BUY`: Enters a long position at the next candle's open price.
  - `LONG + SELL`: Exits the long position at the next candle's open price.
  - `LONG + BUY`: Continues holding; pyramiding is strictly prohibited.
  - `CASH + SELL`: Does nothing; short selling is strictly prohibited.
  - `HOLD`: Continues holding current position or cash state.
  - Terminal open positions are liquidated at the final candle's close price with exit reason `END_OF_DATASET`.
- **Anti-Lookahead Signal Timing & Execution**:
  - Signals are generated at the close of candle $T$ using strictly the historical prefix `candles[:T+1]`.
  - Signal execution occurs strictly at the **open of candle $T+1$** (`candle[T+1].open_price`).
  - The signal generated on the terminal candle ($N-1$) is recorded in signal counts but never executed because no subsequent candle exists.
- **Warmup Behavior**:
  - Minimum history is derived dynamically from `signal_engine.min_required_history` (default: 50 candles).
  - Candle series shorter than the warmup threshold raise `ValidationError`.
  - When $N == \text{warmup\_bars}$, exactly 1 signal is evaluated, 0 trades execute, and the benchmark return is reported as `None` (unavailable).
- **Execution Frictions & Cash Allocation**:
  - **Adverse Slippage**:
    - Entry fill: $P_{\text{entry}} = \text{open} \times (1 + \text{slippage\_rate})$
    - Exit fill: $P_{\text{exit}} = \text{open} \times (1 - \text{slippage\_rate})$
  - **Fixed Cash Allocation**:
    - $\text{allocation\_amount} = \text{available\_cash} \times \text{trade\_allocation}$
    - $\text{quantity} = \frac{\text{allocation\_amount}}{P_{\text{entry}} \times (1 + \text{fee\_rate})}$
    - Outlay never exceeds available cash; cash is strictly non-negative.
  - **Accounting Equations**:
    - $\text{Gross PnL} = \text{quantity} \times (P_{\text{exit}} - P_{\text{entry}})$ (uses slippage-adjusted fills, excludes fees).
    - $\text{Net PnL} = \text{Gross PnL} - \text{entry\_fee} - \text{exit\_fee}$.
    - $\text{Trade Return \%} = \frac{\text{Net PnL}}{\text{entry\_outlay}} \times 100.0$.
    - Informational slippage cost is tracked separately without being deducted a second time.
- **Mark-to-Market Drawdown**:
  - Evaluated at every candle close using net liquidation value: $\text{Equity}_t = \text{Cash}_t + \text{quantity} \times \text{close}_t \times (1 - \text{slippage\_rate}) \times (1 - \text{fee\_rate})$.
  - Maximum drawdown is calculated peak-to-trough from the initial capital and subsequent equity highs, capturing intermediate unrealized losses during open trades.
- **Buy-and-Hold Benchmark**:
  - When $N > \text{warmup\_bars}$, the benchmark starts at `candles[warmup_bars].open_price` (timestamp `candles[warmup_bars].open_time`) and ends at `candles[-1].close_price` (timestamp `candles[-1].close_time`), aligning perfectly with the strategy's first possible execution.
  - When $N == \text{warmup\_bars}$, no execution candle exists, and benchmark metrics are returned as `None`.

### Configuration Options (`BacktestConfig`)

| Parameter | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `initial_capital` | `float` | `10000.0` | Initial portfolio cash balance (must be finite and $> 0$). |
| `fee_rate` | `float` | `0.001` | Proportional exchange fee per fill (0.1% default, must be $\ge 0$). |
| `slippage_rate` | `float` | `0.0005` | Proportional adverse execution slippage (0.05% default, must be $\ge 0$). |
| `trade_allocation` | `float` | `1.0` | Fraction of available cash allocated per trade entry ($0.0 < \alpha \le 1.0$). |

### Backtesting Usage Example

```python
from src import BacktestConfig, BacktestEngine, CandlestickClient, SignalEngine

# 1. Fetch historical candles using public REST API
client = CandlestickClient()
candles = client.get_candles("BTCUSDT", "1h", limit=200)

# 2. Configure backtest and signal engine
config = BacktestConfig(
    initial_capital=10_000.0,
    fee_rate=0.001,        # 0.1% taker fee
    slippage_rate=0.0005,   # 0.05% slippage
    trade_allocation=1.0,   # Allocate 100% of available cash
)
engine = BacktestEngine(signal_engine=SignalEngine(), config=config)

# 3. Run deterministic backtest
result = engine.run(candles)

# 4. Inspect performance metrics
print(f"Symbol: {result.symbol} | Timeframe: {result.timeframe}")
print(f"Evaluated Bars: {result.evaluated_bars} (Warmup: {result.warmup_bars})")
print(f"Signals - BUY: {result.buy_signals}, SELL: {result.sell_signals}, HOLD: {result.hold_signals}")
print(f"Completed Trades: {result.total_completed_trades} (Wins: {result.winning_trades}, Losses: {result.losing_trades})")
if result.win_rate is not None:
    print(f"Win Rate: {result.win_rate:.2f}%")
if result.profit_factor is not None:
    print(f"Profit Factor: {result.profit_factor:.2f}")
print(f"Initial Capital: ${result.initial_capital:,.2f}")
print(f"Final Capital: ${result.final_capital:,.2f}")
print(f"Total Net PnL: ${result.total_net_pnl:,.2f} ({result.total_return_pct:+.2f}%)")
print(f"Max Drawdown: {result.max_drawdown_pct:.2f}%")
if result.benchmark_return_pct is not None:
    print(f"Buy-and-Hold Benchmark: {result.benchmark_return_pct:+.2f}%")
print(f"Total Fees Paid: ${result.total_fees:.2f}")
print(f"Estimated Slippage Cost: ${result.total_slippage_cost:.2f}")
```

### Risk Disclaimer & Limitations

- **No Future Performance Guarantee**: Historical backtesting results reflect hypothetical performance over past market data and do not guarantee future returns.
- **Simplified Simulation Model**: Simulates spot market execution at next-bar open prices; it does not model intra-bar order book depth, market impact for large order quantities, exchange outage risks, or variable network latency.
- **No Real Trading Execution**: This module is strictly analytical and paper-trading focused. Real exchange orders, credentials, and live execution remain permanently out of scope.

---

## Risk Metrics Foundation

The `src.risk_metrics` module provides deterministic, offline risk and trade performance evaluation for completed backtest results and simulated trade executions.

### Key Capabilities & Architecture

- **Offline & Deterministic**: Evaluates historical trades (`HypotheticalTrade`) and chronological equity curves without network calls, random sampling, or hidden state.
- **Strict Invariant Validation**: Validates trade sequence chronology, numeric finiteness, trade count accounting (`total == wins + losses + breakeven`), and non-negative parameters.
- **Division-by-Zero & Non-Finite Immunity**: Never returns `NaN` or `infinity`. All undefined ratios (such as profit factor with zero losses) safely return `None`, clearly distinguishing unavailable metrics from genuine zero values.
- **Immutable Results**: Metrics are encapsulated in the frozen dataclass `RiskMetrics`, ensuring downstream analytical pipelines cannot inadvertently mutate values.
- **Dual Invocation Modes**: Computes metrics from raw trade sequences and equity curves via `calculate_risk_metrics()`, or directly extracts them from a `BacktestResult` via `calculate_risk_metrics_from_backtest()`.

### Metric Definitions & Edge-Case Behavior

| Metric | Return Type | Definition / Mathematical Formula | Edge-Case Behavior |
| :--- | :--- | :--- | :--- |
| **Win Rate** (`win_rate_pct`) | `float \| None` | $(\text{winning\_trades} / \text{total\_completed\_trades}) \times 100.0$ | Returns `None` when 0 trades exist. Returns `100.0%` for all-winning trades and `0.0%` for all-losing or all-breakeven trades. |
| **Profit Factor** (`profit_factor`) | `float \| None` | $\text{gross\_profit} / \text{gross\_loss}$ | Returns `None` when `gross_loss == 0.0` (zero losses or no trades) to avoid infinity. Returns `0.0` when `gross_profit == 0.0` and `gross_loss > 0.0`. |
| **Gross Profit** (`gross_profit`) | `float` | $\sum \text{net\_pnl}$ for all winning trades ($\text{net\_pnl} > 0.0$) | Defaults to `0.0` when no winning trades exist. |
| **Gross Loss** (`gross_loss`) | `float` | $\sum \|\text{net\_pnl}\|$ for all losing trades ($\text{net\_pnl} < 0.0$) | Defaults to `0.0` when no losing trades exist. |
| **Maximum Drawdown** (`max_drawdown_pct`) | `float` | $\max((\text{peak} - \text{equity}_t) / \text{peak}) \times 100.0$ | Evaluated chronologically from initial capital or first equity value. Defaults to `0.0%` for empty, flat, or rising curves. Non-positive peaks yield `0.0%` without division errors. |
| **Average Trade Return** (`avg_trade_return_pct`) | `float \| None` | $\frac{1}{N} \sum_{i=1}^N \text{return\_pct}_i$ across all completed trades | Returns `None` when 0 trades exist. Expressed as percentage return. |
| **Average Trade PnL** (`avg_trade_pnl`) | `float \| None` | $\frac{1}{N} \sum_{i=1}^N \text{net\_pnl}_i$ across all completed trades | Returns `None` when 0 trades exist. Expressed in quote currency / cash. |
| **Average Win PnL** (`avg_win_pnl`) | `float \| None` | $\text{gross\_profit} / \text{winning\_trades}$ | Returns `None` when 0 winning trades exist. Strictly positive ($> 0.0$). |
| **Average Loss PnL** (`avg_loss_pnl`) | `float \| None` | $\sum_{\text{net\_pnl} < 0} \text{net\_pnl} / \text{losing\_trades}$ | Returns `None` when 0 losing trades exist. Strictly negative ($< 0.0$), preserving outcome sign. |
| **Average Win Return %** (`avg_win_return_pct`) | `float \| None` | Mean $\text{return\_pct}$ across winning trades | Returns `None` when 0 winning trades exist. |
| **Average Loss Return %** (`avg_loss_return_pct`) | `float \| None` | Mean $\text{return\_pct}$ across losing trades | Returns `None` when 0 losing trades exist. Preserves negative sign. |
| **Payoff Ratio** (`payoff_ratio`) | `float \| None` | $\text{avg\_win\_pnl} / \|\text{avg\_loss\_pnl}\|$ | Returns `None` when winning trades are 0, losing trades are 0, or average loss is 0. |

### Important Limitations & Risk Disclaimer

- **Ex-Ante Risk/Reward Limitation**: The backtesting engine executes long-only spot trades triggered by dynamic signal transitions (`BUY` $\to$ `SELL`) rather than bracket orders with fixed stop-loss or take-profit targets. Because initial risk is not defined or recorded on entry, a classic **ex-ante Risk/Reward ratio** cannot be calculated. The bot explicitly reports the realized **Payoff Ratio** ($\text{Average Win} / \|\text{Average Loss}\|$) instead and does not fabricate hypothetical stop-loss levels.
- **Historical Backtesting Disclaimer**: Historical backtest performance does not guarantee future results. Simulated trading does not capture live execution dynamics, real slippage spikes, order book depth changes, or market impact.

### Python API Usage

```python
from src import (
    BacktestEngine,
    CandlestickClient,
    SignalEngine,
    calculate_risk_metrics,
    calculate_risk_metrics_from_backtest,
)

# 1. Run backtest
client = CandlestickClient()
candles = client.get_candles("BTCUSDT", "1h", limit=300)
result = BacktestEngine(signal_engine=SignalEngine()).run(candles)

# 2. Evaluate risk metrics from BacktestResult
metrics = calculate_risk_metrics_from_backtest(result)

# 3. Inspect calculated metrics
print(f"Total Trades: {metrics.total_completed_trades}")
print(f"Wins: {metrics.winning_trades} | Losses: {metrics.losing_trades} | Breakeven: {metrics.breakeven_trades}")
if metrics.win_rate_pct is not None:
    print(f"Win Rate: {metrics.win_rate_pct:.2f}%")
if metrics.profit_factor is not None:
    print(f"Profit Factor: {metrics.profit_factor:.2f}")
else:
    print(f"Profit Factor: N/A (Gross Profit: ${metrics.gross_profit:,.2f}, Gross Loss: ${metrics.gross_loss:,.2f})")
print(f"Max Drawdown: {metrics.max_drawdown_pct:.2f}%")
if metrics.payoff_ratio is not None:
    print(f"Payoff Ratio (Avg Win / |Avg Loss|): {metrics.payoff_ratio:.2f}")
if metrics.avg_trade_return_pct is not None:
    print(f"Avg Trade Return: {metrics.avg_trade_return_pct:+.2f}%")
```

---

## Signal Quality Evaluation Foundation

The `src.signal_evaluation` module provides a deterministic, historical evaluation engine that measures market outcomes *after* a signal is emitted across configurable forward horizons, strictly without lookahead bias.

### Key Capabilities & Architecture

- **Post-Signal Evaluation Only**: Analyzes market movement occurring strictly on candles after the signal candle. It does not generate signals, execute trades, or predict future prices.
- **Strict No-Lookahead Guarantees**:
  - The signal candle itself ($i$) is strictly excluded from all future return, high, low, and excursion calculations.
  - Future candles are sliced as $\text{candles}[i + 1 : i + 1 + h]$.
  - Changing candles beyond a horizon $h$ has zero mathematical effect on horizon $h$.
  - Incomplete horizons never partially consume subsequent candles into return or excursion values.
  - Candlestick sequences and signals are validated for strict chronological order without silent reordering.
- **Configurable Forward Horizons**: Horizons are positive integer candle counts (default: `(1, 3, 5, 10)`). On a 1-hour timeframe, horizons 1, 3, 5, 10 correspond directly to 1h, 3h, 5h, 10h forward intervals.
- **Explicit Incomplete-Window Representation**: If fewer than $h$ subsequent candles exist, `is_complete` is `False`, `observed_candles_count` records the available candle count, and performance metrics return `None` (never substitute `0.0` or partial-window metrics for missing data).
- **Directional Interpretation for Spot Long-Only**:
  - **`BUY`**: Upward price movement is favorable (`favorable_excursion_pct` $\ge 0.0$); downward movement is adverse (`adverse_excursion_pct` $\le 0.0$).
  - **`SELL`**: In this spot long-only system, `SELL` signals are position exits, not short entries. Downward price movement after an exit is favorable (`favorable_excursion_pct` $\ge 0.0$, representing drawdown avoided / loss prevented). Upward price rally after an exit is adverse (`adverse_excursion_pct` $\le 0.0$, representing post-exit missed upside / opportunity cost).
  - **`HOLD`**: Neutral market continuation without directional entry or exit commitment. Raw price return and price excursions are preserved; directional excursions are `None`.

### Mathematical Formulations

| Metric | Code Field | Return Type | Mathematical Formula | Directional Interpretation |
| :--- | :--- | :--- | :--- | :--- |
| **Reference Price** | `reference_price` | `float` | $P_0 = \text{signal\_candle}.\text{close\_price}$ | Benchmark price on signal bar close. |
| **Terminal Price** | $P_h$ | `float` | $\text{candle}[i + h].\text{close\_price}$ | Close price at horizon terminal candle. |
| **Forward Return** | `price_return_pct` | `float \| None` | $\frac{P_h - P_0}{P_0} \times 100.0$ | Raw market price return over $h$ bars (`None` if incomplete). |
| **Max High Excursion** | `max_high_pct` | `float \| None` | $\frac{\max_{k=1..h}(\text{high}_k) - P_0}{P_0} \times 100.0$ | Highest intra-horizon price peak above $P_0$. |
| **Max Low Excursion** | `max_low_pct` | `float \| None` | $\frac{\min_{k=1..h}(\text{low}_k) - P_0}{P_0} \times 100.0$ | Lowest intra-horizon price trough below $P_0$. |
| **Favorable Excursion (MFE)** | `favorable_excursion_pct` | `float \| None` | **BUY**: $\max(0.0, \text{max\_high\_pct})$<br>**SELL**: $\max(0.0, -\text{max\_low\_pct})$ | Always $\ge 0.0$. Peak upside for BUY; peak loss avoided for SELL. |
| **Adverse Excursion (MAE)** | `adverse_excursion_pct` | `float \| None` | **BUY**: $\min(0.0, \text{max\_low\_pct})$<br>**SELL**: $\min(0.0, -\text{max\_high\_pct})$ | Always $\le 0.0$. Max drawdown for BUY; missed upside for SELL. |

### Aggregation (`aggregate_signal_evaluations`)

Summarizes evaluations grouped by `(signal_type, horizon_bars)`:
- Strictly isolates completed outcomes from incomplete outcomes (`completed_evaluations` vs `incomplete_evaluations`).
- Incomplete horizons never dilute or bias mean return calculations.
- If completed sample count is 0, mean return and win ratios report `None` rather than `0.0`.
- Reports sample counts, positive return ratio, negative return ratio, and mean excursions without speculative statistical claims.

### Python API Usage

```python
from src import (
    DEFAULT_HORIZONS,
    CandlestickClient,
    SignalEngine,
    aggregate_signal_evaluations,
    evaluate_signal,
    evaluate_signals,
)

# 1. Fetch candles and generate historical signal
client = CandlestickClient()
candles = client.get_candles("BTCUSDT", "1h", limit=100)
engine = SignalEngine()

# Evaluate signal generated at candle index 50
prefix_candles = candles[:51]
signal = engine.generate_signal(prefix_candles)

# 2. Evaluate forward quality across future candles (indices 51..99)
eval_result = evaluate_signal(signal, candles, horizons=(1, 3, 5, 10))

print(f"Signal: {eval_result.signal.signal} on {eval_result.signal.symbol} at {eval_result.reference_time_ms}")
print(f"Reference Price: ${eval_result.reference_price:,.2f}")
for h, h_eval in eval_result.horizons.items():
    if h_eval.is_complete:
        print(f"  Horizon {h} bars: Return={h_eval.price_return_pct:+.2f}%, "
              f"MFE={h_eval.favorable_excursion_pct:+.2f}%, MAE={h_eval.adverse_excursion_pct:+.2f}%")
    else:
        print(f"  Horizon {h} bars: Incomplete ({h_eval.observed_candles_count}/{h} bars observed)")

# 3. Batch evaluation and aggregation
signals = [signal]
batch_evals = evaluate_signals(signals, candles, horizons=DEFAULT_HORIZONS)
summary = aggregate_signal_evaluations(batch_evals)
for (sig_type, h), h_summary in summary.summaries.items():
    print(f"[{sig_type} | {h}b] Complete: {h_summary.completed_evaluations}/{h_summary.total_evaluations}, "
          f"Mean Return: {h_summary.mean_price_return_pct}")
```

### Risk Disclaimer & Limitations

- **No Predictive Guarantee**: Forward signal evaluation measures historical post-signal market outcomes only. Past forward performance does not guarantee future results or indicate strategy profitability.
- **Not an Execution System**: Forward price returns and excursion percentages reflect theoretical market movement from the signal candle's closing price. They do not simulate order execution, exchange fees, slippage, liquidity depth, or funding costs.

---

## Performance Reports

The `src.performance_report` module consolidates historical backtesting simulations, realized risk metrics, and forward signal-quality evaluations into unified, immutable, and deterministically formatted reports.

### Key Capabilities & Architecture

- **Unified Presentation Layer**: Consolidates `BacktestResult`, `RiskMetrics`, and optional `SignalQualitySummary` into an immutable `PerformanceReport` data structure without altering or re-running backtesting simulations or signal generation.
- **Strict Scope Validation**: Prevents misleading aggregation by verifying that all supplied inputs share the exact same evaluation scope:
  - `symbol` and `timeframe` of signal evaluations must match the backtest scope.
  - Evaluated signal timestamps must fall within the backtest time period `[start_time, end_time]`.
  - Contradictory `risk_metrics` inputs (e.g. mismatched trade counts or win rate) are rejected via `ValidationError`.
  - `signal_quality` (pre-aggregated) and `signal_evaluations` (raw sequence) are mutually exclusive.
- **Strict Distinction Between Zero and Unavailable (`None`)**:
  - Missing or undefined metrics (e.g. win rate on zero trades, profit factor on zero losses, unmeasured benchmark, or incomplete forward horizons) are strictly preserved as `None` in Python, serialized as `null` in JSON, and formatted as `N/A` in terminal output.
  - Realized zero metrics (e.g. $0.00 gross profit, 0.00% max drawdown) are explicitly rendered with exact numeric zero values.
- **Deterministic JSON Serialization**:
  - Valid standard JSON serialization (`format_performance_report_json` / `report.to_json`) with `allow_nan=False` guaranteeing strict JSON specification compliance (rejects `NaN` and `Infinity`).
  - Unavailable fields serialize explicitly as JSON `null`.
  - Contains no credentials, tokens, or non-deterministic metadata.
- **Clean Terminal Representation**:
  - Standalone formatter (`format_performance_report`) rendering 64-character boxed notification blocks with explicit section headings, currency formatting, signed percentage returns, and UTC timestamps.
  - Zero external table or terminal formatting dependencies.

### Report Fields & Definitions

| Category | Field Name | Type | Description | Unavailable Representation |
| :--- | :--- | :--- | :--- | :--- |
| **Metadata** | `symbol` | `str` | Evaluated trading pair (e.g. `"BTCUSDT"`). | Required |
| | `timeframe` | `str` | Evaluated candlestick interval (e.g. `"1h"`). | Required |
| | `start_time`, `end_time` | `int` | Backtest period boundaries in epoch milliseconds. | Required |
| | `total_bars`, `evaluated_bars`, `warmup_bars` | `int` | Bar counts evaluated during backtest. | Required |
| **Portfolio** | `initial_capital`, `final_capital` | `float` | Starting and ending paper portfolio balances. | Required ($> 0.0$) |
| | `total_net_pnl`, `total_return_pct` | `float` | Realized net PnL and cumulative portfolio return %. | Required |
| | `max_drawdown_pct` | `float` | Maximum peak-to-trough portfolio equity decline %. | Defaults to `0.0%` if no decline. |
| **Benchmark** | `benchmark_return_pct` | `float \| None` | Buy-and-hold market return over evaluated period. | `None` / `null` / `"N/A"` |
| | `benchmark_start_price`, `benchmark_end_price` | `float \| None` | Buy-and-hold start (open) and end (close) prices. | `None` / `null` / `"N/A"` |
| **Trade & Risk** | `total_completed_trades` | `int` | Count of closed round-trip trades. | Required ($\ge 0$) |
| | `winning_trades`, `losing_trades`, `breakeven_trades` | `int` | Categorized closed trade counts. | Required ($\ge 0$) |
| | `win_rate_pct` | `float \| None` | Percentage of winning completed trades. | `None` if 0 completed trades. |
| | `profit_factor` | `float \| None` | Gross profit divided by gross loss. | `None` if gross loss is 0. |
| | `gross_profit`, `gross_loss` | `float` | Cumulative positive PnL and negative PnL. | Defaults to `0.0` if no trades. |
| | `avg_trade_pnl`, `avg_trade_return_pct` | `float \| None` | Mean PnL ($) and mean return (%) per trade. | `None` if 0 completed trades. |
| | `avg_win_pnl`, `avg_loss_pnl` | `float \| None` | Mean winning PnL ($) and mean losing PnL ($). | `None` if 0 wins / losses. |
| | `avg_win_return_pct`, `avg_loss_return_pct` | `float \| None` | Mean winning return (%) and losing return (%). | `None` if 0 wins / losses. |
| | `payoff_ratio` | `float \| None` | Ratio of average winning PnL to average losing PnL. | `None` if 0 wins, losses, or zero loss. |
| **Costs** | `total_fees`, `total_slippage_cost` | `float` | Cumulative simulated execution costs. | Defaults to `0.0`. |
| **Signal Quality**| `signal_quality` | `SignalQualitySummary \| None` | Post-signal forward excursion metrics across horizons. | Optional (`None` if omitted). |

### Terminal Output Format

```text
================================================================
  PERFORMANCE REPORT: BTCUSDT (1h)
----------------------------------------------------------------
  Period:             2023-11-14 22:13:20 UTC to 2023-11-14 23:13:20 UTC
  Total Bars:         100 (Evaluated: 80, Warmup: 20)

  PORTFOLIO & BENCHMARK PERFORMANCE:
  ----------------------------------
  Initial Capital:    $10,000.00
  Final Capital:      $10,080.00
  Total Net PnL:      +$80.00 (+0.80%)
  Max Drawdown:       0.40%
  Buy & Hold Return:  +1.50%

  TRADE & RISK METRICS:
  ---------------------
  Completed Trades:   2 (Wins: 1, Losses: 1, Breakeven: 0)
  Win Rate:           50.00%
  Profit Factor:      3.00
  Gross Profit:       $120.00
  Gross Loss:         $40.00
  Avg Trade Return:   +2.00%
  Avg Trade PnL:      +$40.00
  Avg Win PnL:        +$120.00
  Avg Loss PnL:       -$40.00
  Payoff Ratio:       3.00

  EXECUTION COSTS:
  ----------------
  Total Fees Paid:    $4.00
  Est Slippage Cost:  $2.00

  SIGNAL QUALITY EVALUATION:
  --------------------------
  Signals Evaluated:  1
  [BUY]
    - Horizon 1b:  Return=+5.00% | MFE=+6.00% | MAE=-1.00% (Complete: 1/1)
================================================================
```

### Python API Usage

```python
from src import (
    BacktestEngine,
    CandlestickClient,
    SignalEngine,
    build_performance_report,
    evaluate_signals,
    format_performance_report,
    format_performance_report_json,
)

# 1. Execute backtest simulation
client = CandlestickClient()
candles = client.get_candles("BTCUSDT", "1h", limit=300)
backtest_result = BacktestEngine(signal_engine=SignalEngine()).run(candles)

# 2. Build report (automatically calculates risk metrics)
report = build_performance_report(backtest_result)

# 3. Print human-readable terminal presentation
print(format_performance_report(report))

# 4. Serialize to deterministic JSON
json_output = format_performance_report_json(report, indent=2)
# or via convenience method: report.to_json(indent=2)
print(json_output)
```

### Historical Performance Disclaimer

- **Past Performance Is No Guarantee**: Historical backtesting simulations, realized risk metrics, and signal-quality forward evaluations are analytical tools based on past market data. They do not predict, forecast, or guarantee future trading performance or investment returns.
- **Simulation Frictions**: Simulated backtests may underestimate real-world friction such as order book depth depletion, extreme volatility slippage, exchange rate limits, and network latency.

---

## Historical Signal Performance Analysis

The `src.historical_signal_analysis` module provides descriptive statistical evaluation of historical `SignalEvaluation` outcomes grouped strictly by `(symbol, timeframe, signal_type, horizon_bars)`.

### Key Capabilities & Architecture

- **Strict Cohort Separation**: Outcomes are grouped strictly by `(symbol, timeframe, signal_type, horizon_bars)`. Different trading pairs, timeframes, signal recommendations, or evaluation horizons are never mixed.
- **Completed Outcome Statistics Only**: Calculations for mean return, median return, positive outcome %, negative outcome %, and mean excursions evaluate completed horizons only. Incomplete horizons are reported separately (`incomplete_evaluations`) and are never treated as zero-return outcomes.
- **Sample Sufficiency Validation (`min_sample_size`)**:
  - Configurable minimum completed sample size (default: `5`).
  - When `completed_evaluations < min_sample_size`, the cohort is marked as `is_sufficient_sample = False` with an explicit insufficient data warning (`INSUFFICIENT DATA (N < min)`).
  - Descriptive statistics are still calculated if completed data exists, but the cohort is never labeled a reliable winner or loser.
- **Statistically Honest Semantics**:
  - `BUY`: Evaluates upward movement as favorable excursion (peak upside) and downward movement as adverse excursion (maximum drawdown).
  - `SELL`: Interprets signals as spot portfolio exits, not short entries. Favorable excursion represents post-exit drawdown avoided; adverse excursion represents missed upside rally. Never describes avoided drawdown as realized profit.
  - `HOLD`: Routine market continuation without directional entry or exit commitment. Price return is evaluated; directional excursions remain `None`.
  - Repeated or duplicate evaluations are processed without silent deletion, ensuring all input samples are reflected in descriptive statistics.
- **Deterministic JSON & Terminal Serialization**:
  - `format_historical_signal_analysis_json`: Standard JSON with `allow_nan=False`, explicit `null` for unavailable values, and zero secrets.
  - `format_historical_signal_analysis`: Clean 64-character text presentation with directional excursion labels, outcome splits, and sufficiency statuses.

### Cohort Statistics Reference

| Field | Type | Description |
| :--- | :--- | :--- |
| `symbol` | `str` | Trading pair identifier (e.g. `"BTCUSDT"`). |
| `timeframe` | `str` | Candlestick interval (e.g. `"1h"`). |
| `signal_type` | `str` | Directional recommendation (`"BUY"`, `"SELL"`, or `"HOLD"`). |
| `horizon_bars` | `int` | Forward evaluation interval in candles. |
| `total_evaluations` | `int` | Total signal evaluations in this cohort. |
| `completed_evaluations` | `int` | Evaluations with full forward candle history. |
| `incomplete_evaluations`| `int` | Evaluations lacking forward candle history. |
| `mean_return_pct` | `float \| None` | Arithmetic mean forward return % on completed outcomes. |
| `median_return_pct` | `float \| None` | Mathematical median forward return % on completed outcomes. |
| `positive_return_pct` | `float \| None` | Percentage of completed evaluations with return $> 0.0$. |
| `negative_return_pct` | `float \| None` | Percentage of completed evaluations with return $< 0.0$. |
| `mean_favorable_excursion_pct` | `float \| None` | Mean MFE (upside for BUY, drawdown avoided for SELL, None for HOLD). |
| `mean_adverse_excursion_pct` | `float \| None` | Mean MAE (drawdown for BUY, missed upside for SELL, None for HOLD). |
| `min_sample_size` | `int` | Configured sample size threshold. |
| `is_sufficient_sample` | `bool` | True if `completed_evaluations >= min_sample_size`. |

### Python API Usage

```python
from src import (
    DEFAULT_MIN_SAMPLE_SIZE,
    CandlestickClient,
    SignalEngine,
    analyze_historical_signal_performance,
    evaluate_signals,
    format_historical_signal_analysis,
    format_historical_signal_analysis_json,
)

# 1. Evaluate historical signals
client = CandlestickClient()
candles = client.get_candles("BTCUSDT", "1h", limit=300)
engine = SignalEngine()

signals = [engine.generate_signal(candles[:i]) for i in range(50, 100)]
evaluations = evaluate_signals(signals, candles, horizons=(1, 3, 5, 10))

# 2. Analyze historical signal performance
analysis = analyze_historical_signal_performance(evaluations, min_sample_size=DEFAULT_MIN_SAMPLE_SIZE)

# 3. Print human-readable terminal summary
print(format_historical_signal_analysis(analysis))

# 4. Serialize to deterministic JSON
json_output = format_historical_signal_analysis_json(analysis, indent=2)
# or via convenience method: analysis.to_json(indent=2)
print(json_output)
```

### Risk Disclaimer & Limitations

- **Descriptive Statistics Only**: Historical signal performance analysis describes past post-signal outcomes. It does not calculate statistical significance, predict future price behavior, or guarantee strategy profitability.
- **Execution Unmodelled**: Forward price excursions do not incorporate exchange execution latency, order book liquidity, spread costs, or trading fees.

---

## Strategy Robustness Testing

The `src.strategy_robustness` module provides an offline diagnostic sensitivity evaluation layer that tests whether backtested strategy outcomes remain reasonably stable under controlled variations in trading friction assumptions (exchange fee rates, execution slippage) and strategy parameters (RSI thresholds).

### Key Architecture & Safeguards

- **Diagnostic Research Only**: Robustness testing is an analytical tool to assess sensitivity to costs and parameters. It does **not** perform curve-fitting, hill-climbing, or automatic parameter optimization, and does **not** claim or guarantee future live trading profitability.
- **Identical Dataset Scope**: Every scenario is executed over the exact same immutable candlestick sequence and identical date range without forward-looking data leakage.
- **Standard Scenario Suite**:
  - `baseline`: Unmodified baseline configuration (validates exact baseline equivalence).
  - `fee_150_pct` & `fee_200_pct`: Fee rate scaled by 1.5x and 2.0x (evaluates resilience against higher exchange fee tiers).
  - `slippage_200_pct`: Execution slippage scaled by 2.0x (evaluates resilience in thinner liquidity or wider bid-ask spreads).
  - `stress_costs`: Combined 2.0x fee rate and 2.0x slippage rate.
  - `rsi_35_65`: Restricted RSI thresholds (oversold 35.0, overbought 65.0; narrows entry and exit zones).
  - `rsi_25_75`: Expanded RSI thresholds (oversold 25.0, overbought 75.0; widens entry and exit zones).
- **Statistically Grounded Zero-Cost Handling**: When baseline fee or slippage is 0.0, multiplying by a scaling factor yields 0.0. Rather than fabricating an arbitrary default exchange fee, cost-scaling scenarios for zero-cost baselines are marked unsupported and omitted to avoid false cost-stress claims.
- **Decoupled Sample Sufficiency**: Scenarios with completed trades below `min_trade_count` (default: 5) are explicitly marked with `is_sufficient_sample = False` and an insufficient data warning, completely separated from execution `status` (`SUCCESS` vs `FAILED`).
- **Failed Scenario Resilience**: Any scenario triggering an execution or validation error is recorded with `status = "FAILED"` and the exact error message preserved in the results without silent deletion or crashing.
- **Deterministic Serialization**: JSON serialization enforces `allow_nan=False` with explicit `null` for unavailable metrics.

### Python API Usage

```python
from src import (
    BacktestConfig,
    BacktestEngine,
    CandlestickClient,
    SignalEngine,
    format_strategy_robustness_report,
    format_strategy_robustness_report_json,
    run_strategy_robustness_analysis,
)

# 1. Fetch historical candles and initialize baseline engine
client = CandlestickClient()
candles = client.get_candles("BTCUSDT", "1h", limit=300)
baseline_engine = BacktestEngine(
    signal_engine=SignalEngine(),
    config=BacktestConfig(fee_rate=0.001, slippage_rate=0.0005),
)

# 2. Run robustness analysis across standard scenarios
report = run_strategy_robustness_analysis(candles, baseline_engine=baseline_engine)

# 3. Print human-readable terminal report with metric diffs
print(format_strategy_robustness_report(report))

# 4. Serialize to deterministic JSON
json_output = format_strategy_robustness_report_json(report, indent=2)
# or via convenience method: report.to_json(indent=2)
print(json_output)
```

### Robustness Disclaimer & Limitations

- **No Performance Guarantee**: Demonstrating stability across synthetic stress scenarios does not forecast live performance, execution order routing latency, exchange connectivity, or regime shifts.
- **Small Sample Limitations**: Results derived from small trade counts ($N < \text{min\_trade\_count}$) lack statistical power and should not be used to infer strategic robustness.
- **Spot Long-Only Constraints**: The strategy engine executes long-only spot positions without bracket stop-losses. Parameter sensitivity evaluates signal trigger shifts rather than dynamic bracket stops.

---

## Out-of-Sample & Walk-Forward Validation

The `src.walk_forward` module provides a deterministic, offline research evaluation framework to measure strategy stability, performance persistence, and parameter decay between In-Sample (IS) development intervals and held-out Out-of-Sample (OOS) evaluation intervals.

### Evaluation-Only Architecture & Methodology

- **Evaluation-Only Analysis (No Machine Learning / Fitting)**: The underlying technical strategy uses fixed, deterministic rules. Walk-forward analysis evaluates the temporal stability of these fixed rules across rolling and expanding chronological folds; no parameter fitting, curve fitting, or optimization algorithms are executed.
- **Strict Chronology & Zero Lookahead**: In-Sample evaluation never accesses candles at or beyond the split boundary. All data partitioning is strictly chronological.
- **Accurate Warm-Up Accounting**: When warm-starting Out-of-Sample evaluations (`warm_start_oos=True`), preceding warmup candles are supplied to the indicator engine for continuity without lookahead leakage. Warmup candles are strictly excluded from OOS evaluation bar counts and trade records; exact OOS boundary timestamps and evaluated bar counts are reported.
- **Portfolio Isolation**: In-Sample and Out-of-Sample evaluations begin with completely independent portfolio states and the configured initial capital (e.g., 10,000 USDT). Positions, cash, and realized profits from In-Sample periods are never carried forward into Out-of-Sample periods.
- **Non-Overlapping Out-of-Sample Folds**: The walk-forward window generator strictly enforces `step_bars >= test_bars` to ensure that Out-of-Sample evaluation windows do not overlap. This guarantees that OOS trades and return periods are never double-counted in aggregate statistics.
- **Rolling vs. Anchored Folds**:
  - *Rolling Walk-Forward*: Both In-Sample and Out-of-Sample windows move forward by `step_bars`, maintaining a constant training history size (`train_bars`).
  - *Anchored Walk-Forward*: The In-Sample window expands from candle index `0` while the Out-of-Sample window moves forward, testing how performance behaves as historical context accumulates.
- **Graceful Handling of Incomplete Terminal Windows**: Trailing bars that are insufficient to form a full Out-of-Sample window (`< test_bars`) are safely excluded without fabricating partial folds or synthetic data.
- **Sample Sufficiency Separation**: Windows with completed trades below `min_trade_count` (default: 5) are explicitly flagged with `is_sufficient_sample = False`, completely decoupling trade count sufficiency from successful execution status. Undefined metrics (e.g. win rate on zero trades, profit factor on zero losses) remain `None` / `null` without zero substitution.
- **Deterministic JSON Serialization**: Formats with `allow_nan=False` ensuring valid JSON compliance and explicit `null` fields for undefined metrics.

### Python API Usage

```python
from src import (
    BacktestEngine,
    CandlestickClient,
    SignalEngine,
    evaluate_out_of_sample_split,
    format_walk_forward_report,
    format_walk_forward_report_json,
    run_walk_forward_analysis,
    split_candles_chronologically,
)

# 1. Fetch historical candles and initialize engine
client = CandlestickClient()
candles = client.get_candles("BTCUSDT", "1h", limit=500)
engine = BacktestEngine(signal_engine=SignalEngine())

# 2. Single Chronological In-Sample (70%) vs Out-of-Sample (30%) split
oos_result = evaluate_out_of_sample_split(
    candles,
    engine=engine,
    split_ratio=0.70,
    min_trade_count=5,
    warm_start_oos=True,
)
print(f"IS Return: {oos_result.is_result.total_return_pct:+.2f}%, "
      f"OOS Return: {oos_result.oos_result.total_return_pct:+.2f}%, "
      f"Diff: {oos_result.return_pct_diff:+.2f}%")

# 3. Rolling Walk-Forward Analysis across multiple folds
report = run_walk_forward_analysis(
    candles,
    engine=engine,
    train_bars=150,
    test_bars=50,
    step_bars=50,
    anchored=False,
    min_trade_count=5,
)

# 4. Human-readable terminal report
print(format_walk_forward_report(report))

# 5. Deterministic JSON output
json_str = report.to_json(indent=2)
# or format_walk_forward_report_json(report, indent=2)
```

### Walk-Forward Research Disclaimer & Limitations

- **No Predictive Guarantee**: Out-of-sample and walk-forward evaluations assess historical rule stability only. Passing walk-forward validation does not guarantee future live trading profitability or protection against adverse market shifts.
- **Evaluation-Only Scope**: Does not optimize strategy parameters or learn dynamic rules. Evaluates fixed signal rules against historical time-series segments.
- **Execution Friction Caveat**: Backtest execution uses simulated fills at bar open prices with configured fee and slippage rates; real exchange conditions (latency, order queue position, depth of market) may deviate from theoretical fills.

---

## Monte Carlo Simulation & Sequence Risk Analysis

The `src.monte_carlo` module provides a deterministic, offline sequence risk analysis and stress-testing engine. It evaluates trade sequence path dependency, drawdown distribution, probability of drawdown threshold breaches, and risk of ruin over completed backtest trades and walk-forward evaluations using empirical resampling methods.

### Key Capabilities & Methodology

- **Sequence Risk & Path Dependency**: Historical backtests execute trades in one fixed chronological sequence. Monte Carlo simulation reshuffles or resamples the trade sequence across thousands of iterations to expose sequence risk, tail drawdown risk, and the likelihood of capital ruin.
- **Resampling Methodologies**:
  - *Shuffle (Without Replacement)*: Randomly permutes trade order without changing the trade set. Under the additive dollar-PnL model, terminal capital is strictly conserved across all non-ruined paths ($E_N = E_0 + \sum \text{net\_pnl}_i$). If an adverse draw sequence causes equity to hit ruin ($E \le 0$), capital is floored at zero and terminal conservation breaks naturally.
  - *Bootstrap (With Replacement)*: Randomly samples trades with replacement, generating path variance in both maximum drawdown and terminal capital.
- **Equity Simulation Accounting Models**:
  - *`dollar_pnl` (Default & Backtest-Aligned)*: Iterates trade net dollar PnL additively: $E_k = \max(0.0, E_{k-1} + \text{net\_pnl}_{\pi(k)})$. Strictly matches the actual dollar-accounting mechanics of `BacktestEngine`.
  - *`return_pct` (Optional Full-Equity Compounding)*: Reinvests full portfolio equity on every trade: $E_k = \max(0.0, E_{k-1} \times (1 + r_{\pi(k)} / 100.0))$. Explicitly documented as a hypothetical model distinct from fixed-position-size backtests.
- **Ruin Detection & Drawdown Mechanics**:
  - *Capital Flooring*: Equity is floored at `$0.00`; debt or negative equity cannot fund subsequent trades.
  - *Ruin Detection*: A path is ruined if raw equity reaches or drops below zero ($E_k^{\text{raw}} \le 0.0$).
  - *100% Drawdown Post-Ruin*: Once ruined, running peak equity remains positive while current equity is `$0.00`, locking path maximum drawdown at exactly $100.0\%$.
  - *Exact Breach Semantics*: Threshold breaches are computed using $\ge$ semantics ($\text{MaxDD} \ge \text{threshold}$). For example, an exact $20.0\%$ drawdown counts as a breach of the $20.0\%$ threshold.
- **Statistical Rigor & Sample Sufficiency**:
  - *Quantile Calculation*: Uses standard Type 7 linear interpolation ($\alpha = p \times (N - 1)$), producing robust percentiles across 50th, 75th, 90th, 95th, and 99th confidence levels.
  - *Sample Sufficiency*: Sequences with fewer than `min_trade_count` trades (default: 10) are explicitly flagged with `is_sufficient_sample = False`, warning that empirical distributions carry wide confidence intervals.
  - *Zero-Trade Handling*: When zero completed trades are provided, all quantiles and breach probabilities evaluate to `None` / JSON `null` without fabricating synthetic zero distributions.
  - *Deterministic Seeded PRNG*: Uses `random.Random(seed)` (default seed: `42`) to guarantee 100% reproducible simulations across test and production environments.
- **Polymorphic Input Extraction**:
  - Accepts `BacktestResult`, `OutOfSampleSplitResult`, `WalkForwardReport`, or a direct `Sequence[HypotheticalTrade]`.
  - *Walk-Forward Distinction*: When analyzing a `WalkForwardReport`, out-of-sample trades are concatenated sequentially from the first fold's initial capital. The report explicitly marks `source_type = "WalkForwardReport (Concatenated OOS Trades)"` to distinguish concatenated trajectory metrics from original fold averages.

### Python API Usage

```python
from src import (
    BacktestEngine,
    CandlestickClient,
    MonteCarloSimulationConfig,
    SignalEngine,
    format_monte_carlo_report,
    format_monte_carlo_report_json,
    run_monte_carlo_simulation,
)

# 1. Run backtest to obtain completed trade results
client = CandlestickClient()
candles = client.get_candles("BTCUSDT", "1h", limit=500)
engine = BacktestEngine(signal_engine=SignalEngine())
result = engine.run(candles)

# 2. Run Monte Carlo simulation (Shuffle resampling, 1,000 iterations, seed 42)
mc_result = run_monte_carlo_simulation(
    result,
    config=MonteCarloSimulationConfig(
        num_simulations=1_000,
        method="shuffle",
        equity_model="dollar_pnl",
        seed=42,
    ),
)

# 3. Print human-readable terminal report
print(format_monte_carlo_report(mc_result))

# 4. Export deterministic JSON report
json_str = format_monte_carlo_report_json(mc_result, indent=2)
# or via convenience method: mc_result.to_json(indent=2)
print(json_str)
```

### Monte Carlo Research Disclaimer & Limitations

- **I.I.D. Resampling Assumption**: Resampling historical trades assumes outcomes are independent and identically distributed (I.I.D.) exchangeable variables. In live markets, trade returns often exhibit autocorrelation, volatility clustering, and macroeconomic regime persistence.
- **No Predictive Guarantee**: Monte Carlo sequence analysis measures historical path vulnerability. Resampled outcomes do not predict future live portfolio performance or guarantee that live drawdowns will stay within simulated bounds.
- **Offline Analytical Scope**: Strictly an offline analytical research tool for backtesting evaluation; does not place live orders or connect to exchange accounts.

---

## Integrated Analytics Workflow

The cryptocurrency signal intelligence system provides a unified, multi-stage analytics pipeline designed for rigorous, offline strategy research. The pipeline integrates 7 decoupled, pure-function analytics engines without redundant calculations, hidden state mutation, or tight monolithic coupling.

### Architecture & Engine Components

| Stage | Module | Primary Class / Function | Purpose |
| :--- | :--- | :--- | :--- |
| **1. Backtest** | `src.backtest` | `BacktestEngine.run()` | Simulates historical trade execution on closed candles with configurable fees and slippage. |
| **2. Risk Metrics** | `src.risk_metrics` | `calculate_risk_metrics()` | Computes risk-adjusted performance (Sharpe, Sortino, drawdowns, win rate, profit factor, exposure). |
| **3. Performance Report** | `src.performance_report` | `build_performance_report()` | Assembles an immutable, structured performance report combining backtest results and risk metrics. |
| **4. Forward Signals** | `src.signal_evaluation` | `evaluate_signals()` | Measures future price path realization (MFE, MAE, horizon returns) for emitted trading signals. |
| **5. Historical Analysis** | `src.historical_signal_analysis` | `analyze_historical_signal_performance()` | Evaluates signal quality, directional accuracy, distribution stats, and market regime stratification. |
| **6. Strategy Robustness**| `src.strategy_robustness` | `run_strategy_robustness_analysis()` | Stress-tests strategy parameters against adverse fee, slippage, and indicator threshold variations. |
| **7. Walk-Forward** | `src.walk_forward` | `run_walk_forward_analysis()` | Evaluates out-of-sample temporal persistence across chronological rolling or anchored folds. |
| **8. Monte Carlo** | `src.monte_carlo` | `run_monte_carlo_simulation()` | Simulates sequence permutations to evaluate path dependency, drawdown quantiles, and ruin risk. |

### Integration Verification & Standalone APIs

The public APIs in `src` are designed to be composable and interoperable:
- Output models from upstream stages directly serve as valid inputs to downstream stages (e.g. `BacktestResult` feeds both `calculate_risk_metrics()`, `build_performance_report()`, and `run_monte_carlo_simulation()`).
- Signal evaluations (`SignalEvaluation`) directly supply historical performance analysis (`analyze_historical_signal_performance()`).
- Walk-forward validation (`WalkForwardReport`) directly provides reconstructed trade sequences to Monte Carlo sequence analysis (`run_monte_carlo_simulation()`).
- All calculations are deterministic when random seeds are fixed. Undefined metrics remain explicit `None` / `null` without synthetic zero substitution or fabricated data.
- The end-to-end integration and data consistency across all 8 stages are verified by `tests/test_analytics_integration.py`.

### Minimal Runnable Workflow Example

Below is a complete, minimal example demonstrating how to chain the analytics components together:

```python
from src import (
    BacktestConfig,
    BacktestEngine,
    CandlestickClient,
    MonteCarloSimulationConfig,
    SignalEngine,
    analyze_historical_signal_performance,
    build_performance_report,
    calculate_risk_metrics,
    evaluate_signals,
    format_historical_signal_analysis,
    format_monte_carlo_report,
    format_performance_report,
    format_strategy_robustness_report,
    format_walk_forward_report,
    run_monte_carlo_simulation,
    run_strategy_robustness_analysis,
    run_walk_forward_analysis,
)

# Ingestion: Fetch or prepare historical candle sequence (e.g., 300 1h candles)
client = CandlestickClient()
candles = client.get_candles("BTCUSDT", "1h", limit=300)

signal_engine = SignalEngine()
backtest_config = BacktestConfig(initial_capital=10000.0, fee_rate=0.001, slippage_rate=0.0005)
backtest_engine = BacktestEngine(signal_engine=signal_engine, config=backtest_config)

# Stage 1: Run baseline backtest
bt_result = backtest_engine.run(candles)

# Stage 2 & 3: Risk Metrics and Performance Report
risk_metrics = calculate_risk_metrics(bt_result.trades, initial_capital=bt_result.initial_capital)
perf_report = build_performance_report(bt_result, risk_metrics=risk_metrics)
print(format_performance_report(perf_report))

# Stage 4 & 5: Forward Signal Evaluation & Historical Signal Analysis
# Generate signals across historical candle slices
signals = []
for i in range(50, len(candles) - 10):
    sig = signal_engine.generate_signal(candles[: i + 1], reference_time_ms=candles[i].close_time)
    if sig.signal.value in ("BUY", "SELL"):
        signals.append(sig)

if signals:
    evaluations = evaluate_signals(signals, candles, horizons=(1, 3, 5))
    hist_analysis = analyze_historical_signal_performance(evaluations, min_sample_size=5)
    print(format_historical_signal_analysis(hist_analysis))

# Stage 6: Strategy Robustness & Parameter Stress-Testing
robustness_report = run_strategy_robustness_analysis(candles, baseline_engine=backtest_engine)
print(format_strategy_robustness_report(robustness_report))

# Stage 7: Walk-Forward Out-of-Sample Validation
wf_report = run_walk_forward_analysis(
    candles,
    engine=backtest_engine,
    train_bars=120,
    test_bars=40,
    step_bars=40,
)
print(format_walk_forward_report(wf_report))

# Stage 8: Monte Carlo Sequence Risk Analysis
# 8A. From In-Sample Backtest Trades:
if bt_result.trades:
    mc_bt = run_monte_carlo_simulation(
        bt_result,
        config=MonteCarloSimulationConfig(num_simulations=500, seed=42),
    )
    print(format_monte_carlo_report(mc_bt))

# 8B. From Reconstructed Out-of-Sample Walk-Forward Trades:
if wf_report.summary.total_oos_trades > 0:
    mc_wf = run_monte_carlo_simulation(
        wf_report,
        config=MonteCarloSimulationConfig(num_simulations=500, seed=42),
    )
    print(format_monte_carlo_report(mc_wf))
```

### Input Prerequisites & Conditional Execution

Each stage requires specific prerequisites to execute meaningfully:

1. **Backtesting (`BacktestEngine`)**: Requires a valid, chronologically ordered sequence of closed `Candle` objects with at least enough bars to compute strategy indicators (minimum 35 bars).
2. **Risk Metrics & Performance Reports (`calculate_risk_metrics`, `build_performance_report`)**: Can be calculated on any backtest. If zero trades occurred, return metrics remain safely defined as `0.0`, while ratio metrics (e.g. win rate, profit factor) remain `None` / `null` without mathematical distortion.
3. **Forward Signal Evaluation (`evaluate_signals`)**: Requires future candles beyond the signal bar (`len(forward_candles) >= horizon + 1`). If the requested horizon exceeds available future bars, the evaluation is marked incomplete (`is_complete = False`), protecting against truncated evaluation windows.
4. **Historical Signal Analysis (`analyze_historical_signal_performance`)**: Requires evaluated signals. If the number of evaluations is below `min_sample_size`, the result sets `is_sufficient_sample = False` and outputs a prominent `INSUFFICIENT DATA (N < min_size)` warning.
5. **Strategy Robustness (`run_strategy_robustness_analysis`)**: Requires sufficient candles to run standard stress variations. Scenarios that produce fewer than `min_trade_count` trades are flagged as insufficient samples.
6. **Walk-Forward Validation (`run_walk_forward_analysis`)**: Requires total candle bars $\ge \text{train\_bars} + \text{test\_bars}$. Any incomplete trailing window is cleanly omitted. Folds with insufficient trades are flagged with `is_sufficient_sample = False`.
7. **Monte Carlo Simulation (`run_monte_carlo_simulation`)**: Does not raise `ValidationError` merely because there are zero trades. Zero trades safely produce a valid `MonteCarloSimulationResult` with `total_trades_analyzed = 0`, `is_sufficient_sample = False`, and simulation quantiles, breach probabilities, and ruin probability explicitly set to `None` without fabricating synthetic paths. Runs with small trade counts ($1 \le N < \text{min\_trade\_count}$) produce explicit sample insufficiency warnings in both terminal formatting and JSON dictionaries.

### Interpreting Reports Across Stages

- **Risk & Performance**: Evaluates total return %, maximum drawdown %, Sharpe ratio, Sortino ratio, win rate, and profit factor. Compares strategy performance against a passive buy-and-hold benchmark over the identical bar interval.
- **Forward Signal Evaluation**: Measures whether price moved in the predicted direction before hitting adverse excursion boundaries. MFE tracks peak favorable potential, while MAE measures intra-trade drawdown risk.
- **Strategy Robustness**: Highlights sensitivity to real-world friction. If modest fee increases (1.5x, 2.0x) or slippage increases collapse the profit factor or flip net PnL negative, the strategy is over-fitted to frictionless assumptions.
- **Walk-Forward Analysis**: Compares In-Sample (IS) metrics to Out-of-Sample (OOS) metrics across chronological folds. An Walk-Forward Efficiency (WFE) ratio significantly below 50% indicates in-sample curve-fitting and performance degradation on unseen data.
- **Monte Carlo Analysis**: Measures sequence risk through path permutation. Evaluates whether a strategy with positive overall return could have suffered unacceptable drawdowns or account ruin under an unlucky sequence of trade losses.

### In-Sample, Out-of-Sample & Reconstructed Sequences

- **In-Sample (IS)**: Historical data used to formulate strategy rules or initial backtests. Subject to selection bias and survivorship bias.
- **Out-of-Sample (OOS)**: Strictly held-out chronological periods never seen during strategy parameter selection. Measures realistic generalization.
- **Reconstructed Hypothetical Sequences**: When Out-of-Sample trades from multiple walk-forward folds are concatenated for Monte Carlo simulation, the resulting sequence is a reconstructed hypothetical series. Each walk-forward fold originally started with independent capital resets. Concatenating their trades allows sequence risk stress-testing across all held-out trades, but does not represent a single uninterrupted live account compounding curve.

### Core Assumptions & Mandatory Research Disclaimers

> [!WARNING]
> **Essential Analytics & Research Limitations**:
>
> 1. **Exchangeability Assumption (I.I.D.)**: Monte Carlo trade shuffling assumes that trade outcomes are mutually independent and identically distributed. Live crypto markets exhibit significant autocorrelation, volatility clustering, and changing macroeconomic regimes that trade shuffling does not reproduce.
> 2. **Intratrade Drawdown Omission**: Trade-level drawdown metrics are computed from realized closed-trade outcomes. They may omit severe adverse intra-trade price excursions (unrealized drawdowns) that occurred while a position was open.
> 3. **Hypothetical Percentage Compounding vs. Fixed Dollar-PnL**: Full-equity percentage compounding assumes all realized profits are instantly reinvested into position sizing. Fixed dollar-PnL models assume fixed stake sizing. Neither model accounts for liquidity limits, slippage scaling, or real margin constraints.
> 4. **Historical Descriptive Nature**: All signal evaluations, historical win rates, and forward excursion metrics are descriptive summaries of past data and provide no guarantee of future profitability.
> 5. **Small Sample Uncertainty**: Backtests and folds with small trade counts ($N < 30$) lack statistical significance and carry wide confidence intervals.
> 6. **Independent Portfolio Resets**: Walk-forward evaluation folds evaluate independent trading windows with independent capital resets; equity does not roll over between folds.
> 7. **Backtesting vs. Live Execution**: Simulated backtesting does not account for exchange order queue position, partial fills, WebSocket disconnects, exchange downtime, or execution latency. This software is strictly a research and signal intelligence tool and does not execute live trades.

---

## Continuous Market Scanner & Terminal Interface

The `src.scanner` and `src.scanner_runner` modules provide automated market surveillance across configured cryptocurrency pairs using public Binance Spot market data, generating deterministic alerts in the terminal without live trading or private exchange credentials.

### Key Capabilities & Architecture

- **Public Data Only**: Fetches closed historical candles from Binance's public REST API (`GET /api/v3/klines`) using `CandlestickClient`. No private API keys, secrets, or account credentials are used or supported.
- **Signal-Only Scope**: Analyzes closed candles using `SignalEngine` (SMA, EMA, RSI, MACD, ATR) to produce deterministic `BUY`, `SELL`, or `HOLD` recommendations. Does not place orders, mutate balances, or execute trades.
- **Alert Deduplication (`AlertDeduplicator`)**:
  - Uses composite alert deduplication keys: `(symbol, timeframe, candle_close_time, signal)`.
  - Emits an alert at most once per closed candle bar. If subsequent scan iterations observe the same closed candle bar with the same signal, duplicate notifications are suppressed.
  - Bounded FIFO cache capacity (`max_history`, default 1000 items) prevents unbounded memory growth while preserving recent history.
- **Configurable Signal Filtering**:
  - By default, alerts on actionable signals: `BUY` and `SELL`.
  - Routine `HOLD` signals are suppressed by default to prevent terminal noise, but can be enabled via `--include-hold`.
- **Default Watchlist Alignment**:
  - Reuses `AppConfig.default_symbols` (`BTCUSDT`, `ETHUSDT`) as the default watchlist, eliminating duplicate hardcoded symbol sets. Custom pairs can be supplied via CLI or configuration.
- **Graceful Lifecycle & Shutdown**:
  - Runs indefinitely or for a finite number of iterations (`--iterations N`).
  - Supports clean interruption via `Ctrl+C` (`KeyboardInterrupt`), exiting cleanly without partial or orphaned work.
  - Responsive stop-event synchronization (`stop_event.wait`) wakes the runner immediately when shutdown is signaled from another thread.
  - Sleeps strictly between iterations; never sleeps after the final iteration.
  - Transient network or exchange errors (`MarketDataError`) are logged as warnings and followed by standard polling backoff, preventing tight retry loops.

### Terminal Alert Format

When an actionable signal is detected on a closed candle, the scanner renders a clean, educational notification block in the terminal:

```text
================================================================
  CRYPTO SIGNAL ALERT: [BUY] BTCUSDT (5m)
----------------------------------------------------------------
  Symbol:             BTCUSDT
  Timeframe:          5m
  Signal:             BUY
  Latest Close:       68,000.50
  Trend Regime:       BULLISH
  Candle Close (UTC): 2023-11-14 22:18:19 UTC
  Alert ID:           BTCUSDT:5m:1700000299999:BUY
  Rationale:          Bullish RSI momentum and trend alignment.
  Indicators:
    - fast_sma: 67,500.00
    - macd: 15.25
    - macd_signal: 10.00
    - rsi: 62.50
    - slow_sma: 67,000.00
================================================================
```

- **UTC Timestamps**: Candle close timestamps are converted to explicit UTC representation (`YYYY-MM-DD HH:MM:SS UTC`), eliminating local timezone ambiguity.
- **Objective Metrics**: Displays raw indicator values, trend regime, and mathematical rationale without speculative hype or profit guarantees.

### Command Line Interface (CLI)

The continuous scanner can be launched directly via the CLI:

```powershell
# Continuous scanning with default settings (BTCUSDT, ETHUSDT on 5m, poll interval 30s):
.\.venv\Scripts\python.exe -m src.scanner_runner

# Run exactly one scan pass across custom trading pairs:
.\.venv\Scripts\python.exe -m src.scanner_runner --symbols "BTCUSDT,ETHUSDT,SOLUSDT" --timeframe 15m --iterations 1

# Continuous scan with custom poll interval and including routine HOLD signals:
.\.venv\Scripts\python.exe -m src.scanner_runner --poll-interval 15.0 --include-hold
```

#### CLI Options

| Option | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `--symbols` | `str` | `AppConfig.default_symbols` | Comma-separated trading pairs (e.g., `'BTCUSDT,ETHUSDT'`). |
| `--timeframe` | `str` | `'5m'` | Candlestick interval timeframe (e.g., `'1m'`, `'5m'`, `'15m'`, `'1h'`). |
| `--candle-limit` | `int` | `AppConfig.default_candle_limit` | Historical candle bars to fetch per symbol (1 to 1000). |
| `--poll-interval`| `float`| `30.0` | Sleep interval in seconds between scan iterations. |
| `--iterations` | `int` | `None` (indefinite) | Maximum scan iterations to execute. Stops automatically upon completion. |
| `--include-hold` | `flag` | `False` | Include routine `HOLD` signals in terminal output. |

#### CLI Validation & Error Handling
Invalid arguments (e.g., `--iterations 0`, `--poll-interval -5.0`, malformed symbols) produce concise error messages on `stderr` and exit with status code `1` without verbose stack traces.

### Python API Usage

```python
from src import (
    AppConfig,
    CandlestickClient,
    MarketScanner,
    ScannerConfig,
    ScannerRunner,
    SignalEngine,
    create_scanner_config_from_app_config,
    create_scanner_runner,
    run_scanner,
)

# 1. Single scan pass using MarketScanner directly
config = ScannerConfig(
    symbols=("BTCUSDT", "ETHUSDT"),
    timeframe="5m",
    candle_limit=100,
    alert_on_signals=("BUY", "SELL"),
)
scanner = MarketScanner(
    config=config,
    candlestick_client=CandlestickClient(),
    signal_engine=SignalEngine(),
)
alerts = scanner.scan_once()
for alert in alerts:
    print(f"[{alert.signal}] {alert.symbol}: Close={alert.latest_close} at {alert.candle_close_time}")

# 2. Continuous scanning with ScannerRunner
runner = create_scanner_runner(config=config, poll_interval_seconds=15.0)
completed = runner.run(max_iterations=3)
print(f"Completed {completed} scan iterations.")

# 3. Persistent Alert Deduplication across restarts
persisted_config = ScannerConfig(
    symbols=("BTCUSDT", "ETHUSDT"),
    state_file_path="data/scanner_state.json",
)
persisted_runner = create_scanner_runner(config=persisted_config)
```

### Persistent Alert Deduplication & State Recovery

The market scanner includes an alert deduplication engine (`AlertDeduplicator`) that prevents redundant alerts for the same closed candle across successive scan cycles and process restarts:

- **Composite Key Architecture**: Deduplication is keyed by `(symbol, timeframe, candle_close_time)`, ensuring each completed candle evaluation produces at most one alert.
- **Optional JSON Persistence**:
  - In-memory only by default (`state_file_path=None`), requiring zero filesystem permissions.
  - Enabled by setting `SCANNER_STATE_FILE_PATH` in environment or passing `state_file_path` to `ScannerConfig` / `create_scanner_runner`.
  - Atomic replacement: State is persisted via temporary files in the same directory using `NamedTemporaryFile` flush + `os.fsync` + `os.replace`, guaranteeing safe atomic updates on crash.
- **Safe State Recovery & Quarantine**:
  - On startup, loads valid historical entries up to `max_dedup_history`.
  - If a state file contains corrupted JSON or an invalid schema, it is safely quarantined with a unique timestamped `.bak` extension for diagnostic review, and the scanner proceeds cleanly with an in-memory registry.
  - Persistence or filesystem write failures are logged as warnings and never terminate market scanning.
- **Delivery Rollback Consistency**:
  - In `ScannerRunner`, if Telegram delivery fails after exhausting all retries, the alert key is rolled back (`unrecord_alert`) both in memory and on disk so it remains eligible for delivery in a subsequent scan cycle.
- **Crash & Delivery Disclaimers**:
  - Exactly-once Telegram delivery cannot be guaranteed: a crash occurring after Telegram accepts a message but before local state persistence can produce duplicate notifications upon restart.
  - The deduplication architecture is designed for single-process operation without inter-process file locking.

### Process Lifecycle, Graceful Shutdown & Resource Management (Milestone 12 Step 5)

The scanner runner (`ScannerRunner`) and CLI entry point implement a controlled process lifecycle with graceful OS signal handling:

- **Supported Termination Signals**:
  - Handles `SIGINT` (Ctrl+C keyboard interrupt) and `SIGTERM` (process manager / container termination) where supported by the host platform.
- **Controlled, Safe Shutdown**:
  - When shutdown is requested via OS signals or `runner.request_shutdown()`, any currently in-flight scan pass and alert delivery complete safely before exiting.
  - No new scan iterations begin after shutdown is requested.
  - Sleep between iterations is interruptible: waking up immediately when shutdown is signaled rather than blocking through the entire polling interval.
- **Signal-Handler Safety**:
  - Handlers execute minimal atomic flag/event operations only (`threading.Event.set()`).
  - Signal frames strictly avoid file I/O, network requests, logging locks, or complex resource cleanup to prevent deadlocks and re-entrancy bugs.
  - Handlers are installed via `SignalShutdownContext` only when running the CLI or when explicitly requested (`install_signal_handlers=True`), avoiding interference with test runners or embedding hosts.
  - Previous signal handlers are safely saved and restored upon exit.
  - Environments where signal registration is unsupported or restricted (e.g. non-main worker threads raising `ValueError`) are handled gracefully without breaking startup.
- **Resource Cleanup & Ownership**:
  - HTTP sessions and connections owned by the application (`CandlestickClient`, `TelegramClient`) are closed cleanly and idempotently via `runner.close()` upon shutdown or context exit.
  - External dependencies injected by the caller are preserved and not closed by `ScannerRunner`.
  - Partial initialization failures in `create_scanner_runner` safely close newly instantiated resources before propagating errors.
- **Deduplication State Survival**:
  - Persistent alert deduplication history (`state_file_path`) is preserved across shutdowns and restarts; state files are never deleted or cleared during shutdown.
  - If alert delivery fails during a shutdown cycle, deduplication rollback (`unrecord_alert`) remains active so the alert is not lost or falsely marked as delivered.
- **Unavoidable Limitations of Blocking I/O**:
  - Synchronous HTTP requests (`requests.Session.get`/`post`) cannot be interrupted mid-syscall on Windows until the underlying socket timeout expires. Timeouts are bounded by `binance_request_timeout_seconds` (default: 10.0s) and `telegram_timeout_seconds` (default: 10.0s).

### Safety & Limitations

- **Signal-Only & Educational**: Signals are informational and analytical. They do not constitute financial advice.
- **No Order Placement**: This project does not execute orders or interface with trading accounts.
- **Telegram Delivery Scope**: Milestone 10 Steps 1–4 establish configuration, message formatting, delivery client, scanner integration, and delivery reliability with bounded retries and exponential backoff. Real Telegram delivery has not been verified (tested exclusively with mocks and fake transport).
- **No Private Exchange Keys**: Operates exclusively via public REST endpoints.

---

## Telegram Notifications

Milestone 10 introduces optional Telegram notifications for cryptocurrency market scanner alerts, developed in phased, independently verified steps:

### Milestone 10 Roadmap & Phase Status

1. **Step 1: Configuration & Message Formatting (Completed)**:
   - Immutable `TelegramConfig` (disabled by default, strict credential validation when enabled).
   - Environment-variable loader (`load_telegram_config`) with boolean normalization.
   - Safe plain-text message formatting (`format_telegram_alert`) respecting the 4096-character limit.
2. **Step 2: API Delivery Client (Completed — Tested with Mocks Only)**:
   - Synchronous `TelegramClient` sending plain-text alerts via Telegram's Bot API (`POST /bot<TOKEN>/sendMessage`).
   - Plain-text requirement strictly enforced (`parse_mode` omitted entirely).
   - Injectable HTTP transport (`requests.Session`) for 100% mocked, isolated testing with zero network access.
   - Strict token masking: bot tokens and token URLs are never logged, printed, or exposed in exception messages or tracebacks (`from None`, regex sanitization).
   - Automatic HTTP redirects disabled (`allow_redirects=False`) to prevent token leakage across endpoints.
   - Comprehensive error handling: 400 Bad Request, 401/403 Auth failures, 429 Rate Limits (with `retry_after`), 5xx Server errors, network timeouts, and invalid/non-JSON responses.
   - Safe no-op behavior when notifications are disabled (returns `None` without invoking transport).
3. **Step 3: Continuous Scanner Integration (Completed — Tested with Mocks Only)**:
   - Synchronous integration of `TelegramClient` into `ScannerRunner`.
   - Notifications are strictly opt-in and disabled by default. When disabled, the scanner continues running with zero Telegram calls.
   - When enabled, eligible alerts emitted on closed candles are formatted and dispatched to Telegram.
   - Delivery failures (`TelegramDeliveryError`) are safely logged as warnings and displayed on the terminal interface without crashing the runner loop.
   - **Deduplication Resilience**: Upon delivery failure, the alert key is rolled back from `AlertDeduplicator` (`unrecord_alert`), ensuring the alert remains eligible for delivery in a subsequent scan cycle without entering an automatic in-process retry loop.
   - When delivery succeeds, deduplication remains active to prevent duplicate notifications for the same candle evaluation.
   - **Note**: Real Telegram delivery has not been tested; all integration tests execute against mocked clients and responses.
4. **Step 4: Delivery Reliability, Retry Policy & Rate Limiting (Completed — Tested with Mocks Only)**:
   - Bounded exponential backoff policy (`TelegramRetryPolicy`) wrapping Telegram delivery attempts.
   - Handles transient network timeouts (`TelegramNetworkError`), server errors (`TelegramServerError`), and rate limits (`TelegramRateLimitError`).
   - Telegram HTTP 429 flood-control compliance honoring server-supplied `retry_after` parameters.
   - Refuses retry without waiting if server `retry_after` exceeds configured allowed budget, preventing server instruction violations.
   - Deduplication rollback occurs strictly after retry attempts are completely exhausted, preserving internal retry integrity.

### Key Capabilities & Architecture

- **Disabled by Default**: Telegram notifications are strictly opt-in and disabled by default. If disabled, missing credentials do not block the application or scanner.
- **Environment-Variable Driven Configuration**:
  - `TELEGRAM_ENABLED`: Boolean string (`true`, `false`, `1`, `0`, `yes`, `no`, `on`, `off`). Defaults to `false`.
  - `TELEGRAM_BOT_TOKEN`: Secret Telegram bot token string. Sourced strictly from environment variables.
  - `TELEGRAM_CHAT_ID`: Destination Telegram chat ID or channel ID string.
  - `TELEGRAM_LISTENER_ENABLED`: Boolean string (`true`, `false`, `1`, `0`, `yes`, `no`, `on`, `off`). Defaults to `false`. Enables background long-polling listener for inbound commands.
  - `TELEGRAM_TIMEOUT_SECONDS`: Optional HTTP timeout override (default: `10.0`s).
  - `TELEGRAM_MAX_ATTEMPTS`: Maximum delivery attempts including initial attempt (default: `3`).
  - `TELEGRAM_BASE_DELAY_SECONDS`: Base backoff delay in seconds (default: `1.0`s).
  - `TELEGRAM_MAX_DELAY_SECONDS`: Maximum backoff delay cap (default: `8.0`s).
  - `TELEGRAM_MAX_RETRY_AFTER_SECONDS`: Maximum permitted HTTP 429 wait time (default: `60.0`s).
- **Delivery Reliability & Retry Architecture (`TelegramRetryPolicy`)**:
  - **Ownership**: `TelegramRetryPolicy` is the single owner of retry logic, wrapping `TelegramClient` delivery operations.
  - **Retryable vs Non-Retryable Classification**:
    - *Retryable*: `TelegramNetworkError` (connection drop, timeout), `TelegramServerError` (HTTP 5xx), `TelegramRateLimitError` (HTTP 429 when `retry_after <= max_retry_after_seconds`).
    - *Non-Retryable*: `TelegramAuthError` (HTTP 401/403), `TelegramAPIError` (HTTP 400, malformed response, client error), `TelegramConfigurationError`, `ValidationError`, and unexpected programmer exceptions. Non-retryable errors abort immediately on attempt 1 without sleeping.
  - **Exponential Backoff Formula**:
    $$\text{delay} = \min(\text{base\_delay\_seconds} \times 2^{\text{retry\_index}}, \text{max\_delay\_seconds})$$
    - Default progression: Attempt 1 failure $\to$ 1.0s, Attempt 2 failure $\to$ 2.0s, capped at 8.0s.
    - Zero sleep before initial attempt; zero sleep after final attempt.
    - Clamped exponentiation prevents numeric overflow.
  - **HTTP 429 Rate Limiting Policy**:
    - When Telegram returns HTTP 429 with valid `parameters.retry_after`: that exact duration is preferred over normal exponential backoff as long as it is $\le \text{max\_retry\_after\_seconds}$ (default 60s).
    - If `retry_after` exceeds `max_retry_after_seconds`, delivery stops immediately without retrying early, raising `TelegramRateLimitError`. The bot never violates Telegram's instruction by retrying before the requested wait time.
    - Absent, negative, or malformed `retry_after` values safely fall back to bounded exponential backoff.
  - **Deduplication Interaction & Delivery Guarantees**:
    - **No Exactly-Once Delivery**: Telegram's `sendMessage` API does not provide a general client-supplied idempotency token. If a network timeout occurs after Telegram accepts the message but before the client receives the response, retrying may produce duplicate messages.
    - Internal retry attempts preserve the exact formatted message text and alert ID.
    - `ScannerRunner` receives the final delivery outcome. If all retries are exhausted, the runner logs a warning and rolls back deduplication (`unrecord_alert`), allowing the alert to be evaluated on a future scan cycle without in-process infinite retry loops. Deduplication is not rolled back during intermediate retries.
  - **Synchronous Execution**: Telegram delivery is synchronous and in-process retries may briefly delay subsequent market scan iterations up to the bounded backoff ceiling.
  - **Zero Secrets in Code or Logs**:
    - Credentials must never be committed to version control.
    - The bot token is masked (`'[REDACTED]'`) in `repr(config)`, `repr(client)`, and omitted from all validation error messages, network errors, and exception representations.
    - Retry logs record safe metadata only: attempt count, delay, exception class, and alert ID.
  - **Mock Testing Isolation**:
    - All automated delivery and retry tests use mocked `requests.Session` transport and injected sleeper callables. No test contacts `api.telegram.org` or waits for real backoff time.

### Interactive Telegram Command Listener (Milestone 16 MVP)

The interactive Telegram command listener provides on-demand, read-only system queries via direct Telegram messages, decoupled from market scanning and without modifying portfolio state.

#### Supported Telegram Commands
All commands execute in-memory, generate pure plain-text responses, and perform zero order or balance mutations:

- `/start`: Welcome overview detailing the bot's identity, active operational mode (simulated paper trading), and available command listing.
- `/help`: Comprehensive command reference detailing syntax and operational guidelines.
- `/status`: Real-time operational status including runner state (`RUNNING` / `IDLE / STOPPED`), monitored symbols, timeframe, poll interval, runner uptime, paper portfolio metrics when enabled (or clear notice when in alert-only mode), scan passes, and delivery telemetry.
- `/signals [SYMBOL]`: Displays the most recent actionable `TradeSetup` cards (up to 3) generated by the market scanner. Accepts an optional uppercase symbol filter (e.g. `/signals BTCUSDT`). Returns a clear notification if no active setups have been recorded.
- `/watchlist`: Displays the currently active watchlist of trading pairs, timeframe, candle limit, poll interval, and execution mode.
- **Unknown or Malformed Commands**: Returns an informative notice (`Unknown command '<CMD>'. Type /help to view available commands.`) without raising unhandled exceptions or leaking internal traces.

#### Inbound Command Polling vs. Outbound Notifications
- **Outbound Notifications**: Triggered synchronously by market scans when actionable signals or trade setups occur on closed candles (`POST /bot<TOKEN>/sendMessage`). Controlled by `TELEGRAM_ENABLED=true`.
- **Inbound Command Polling**: Driven by an independent background daemon thread (`TelegramCommandListener`) that continuously long-polls Telegram's `getUpdates` endpoint (`POST /bot<TOKEN>/getUpdates`) to process incoming operator commands and deliver replies. Controlled by the `--telegram-listener` CLI flag or `TELEGRAM_LISTENER_ENABLED=true`.
- **Decoupled Safety**: Setting `TELEGRAM_ENABLED=true` enables outbound alert notifications only; it does **not** activate inbound command polling. Activating the inbound listener requires an explicit opt-in and requires valid Telegram credentials.

#### Security & Fault-Tolerance Boundaries
- **Strict Single-Chat Authorization Gate**: All incoming updates are checked against `TELEGRAM_CHAT_ID`. Messages from any other chat or group are rejected immediately; unauthorized chat IDs and message bodies are never recorded in application logs.
- **Fail-Safe Webhook Conflict Detection**: Telegram Bot API prohibits long-polling when an active webhook is registered. On listener startup, `verify_webhook_safety()` queries `getWebhookInfo`. If an active webhook URL is present, startup immediately aborts with `TelegramWebhookConflictError` without deleting, modifying, or clearing the remote webhook.
- **Monotonic Offset Progression & At-Most-Once Consumption**: Update offsets advance monotonically (`update_id + 1`) upon ingestion. If command execution or reply delivery fails, the update is not re-attempted in a loop, avoiding command replay cycles.
- **Per-Update Exception Resilience**: Update handling wraps payload parsing, context resolution, and message delivery in defensive `try/except` blocks so a malformed Telegram payload or temporary delivery failure cannot terminate the polling thread.
- **Bounded Shutdown**: The listener thread observes `stop_event` and joins during runner shutdown with a socket-aware timeout bound (`poll_timeout_seconds + 6.0s`), ensuring clean termination on Windows when `Ctrl+C` is pressed.



---

## Operational Health Telemetry & Telegram Failure Circuit Breaker

Milestone 12 Step 6 introduces operational health telemetry and an in-memory circuit breaker around Telegram alert delivery, protecting continuous market scanning during notification outages and exposing structured, sanitized runtime metrics.

### Part A: Operational Health Telemetry (`src.health`)

- **Lightweight, Non-Intrusive**: No web servers, external daemons, or heavy monitoring databases. Exposes a clean, serializable `HealthSnapshot` model.
- **Defensive Telemetry Isolation**: Telemetry tracking (`HealthMonitor`) is isolated with defensive error suppression so telemetry operations cannot crash or mask original scanner or delivery exceptions.
- **Snapshot Metrics**:
  - Scanner lifecycle status (`running`, `stopped`, `shutting_down`, `idle`), uptime, and shutdown reason.
  - Scan iteration counts (attempted vs. completed), latest scan outcome (`SUCCESS`, `EMPTY`, `ERROR`), and UTC timestamp.
  - Market data recency: last observed successful market-data fetch time.
  - Telegram alert delivery telemetry: total attempts, successes, failures, consecutive failures, and last success UTC timestamp.
  - Circuit breaker state (`CLOSED`, `OPEN`, `HALF_OPEN`), failure threshold, cooldown, and skipped delivery counts.
  - Alert deduplication persistence status (`healthy`, `in_memory`, `error`), cached entries count, and sanitized last persistence error.
  - Sanitized configuration validity and summary without exposing sensitive credentials.
- **Timezone-Aware UTC**: All timestamps use timezone-aware UTC ISO 8601 formatting with `Z` suffix.
- **Deterministic Serialization & CLI Output**:
  - `snapshot.to_dict()` and `snapshot.to_json()` for machine-readable JSON exports.
  - `snapshot.format_terminal()` for clean terminal layout.
  - CLI commands: `--health` prints terminal block and exits 0; `--health-json` prints JSON and exits 0.

### Part B: Telegram Failure Circuit Breaker (`src.telegram_notifier`)

- **Purpose**: Protects the scanner loop during sustained Telegram network outages or API failures by fast-failing delivery attempts without repeated network timeouts.
- **State Machine Transitions**:
  - **`CLOSED`**: Normal operation. Alerts are formatted and dispatched through `TelegramRetryPolicy`.
  - **`OPEN`**: Tripped when consecutive delivery failures reach `failure_threshold` (default: 3). Subsequent delivery attempts are skipped immediately without network transport, raising `TelegramCircuitBreakerOpenError`.
  - **`HALF_OPEN`**: After `cooldown_seconds` (default: 60.0s) elapses, permits a single controlled probe alert through to Telegram:
    - If the probe succeeds: circuit closes (`CLOSED`), consecutive failures reset to 0, and normal delivery resumes.
    - If the probe fails: circuit immediately reopens (`OPEN`) and a fresh cooldown period begins.
- **Separation from HTTP Retry Policy**:
  - `TelegramRetryPolicy` manages low-level transient request attempts with exponential backoff.
  - The circuit breaker monitors overall delivery outcomes: a delivery attempt only counts as 1 consecutive failure after all HTTP retries are exhausted.
- **Deduplication Rollback Semantics**:
  - Skipped or failed alerts are rolled back from `AlertDeduplicator` (`unrecord_alert`).
  - Alerts are never marked as delivered when skipped by an open circuit, ensuring they remain eligible for subsequent delivery once the circuit recovers.
- **Log Flooding Prevention**:
  - State transitions (opening circuit, probe failures) log warnings once.
  - Repeated alert skips while open log safely at `DEBUG` level and display a single concise terminal notice, avoiding spamming warning logs.

### Configuration

| Environment Variable | Type | Default | Description |
| -------------------- | ---- | ------- | ----------- |
| `TELEGRAM_CIRCUIT_BREAKER_FAILURE_THRESHOLD` | `int` | `3` | Consecutive delivery failures required to open the circuit breaker (min: 1). |
| `TELEGRAM_CIRCUIT_BREAKER_COOLDOWN_SECONDS` | `float` | `60.0` | Cooldown duration in seconds before entering `HALF_OPEN` probe state (min: > 0.0). |

### Operational Limitations

- **In-Memory State**: Circuit breaker state is maintained in-process and resets upon bot restart.
- **Single-Probe Concurrency**: While `HALF_OPEN`, only one probe request is permitted at a time; concurrent requests while a probe is in-flight are skipped.
- **Synchronous Delivery Latency**: During the probe request, delivery is synchronous; if Telegram times out, the scan loop waits for the configured HTTP timeout before tripping back to `OPEN`.

---

## Local Operator Guide (Windows PowerShell)

A comprehensive operations handbook for running, inspecting, and troubleshooting the Crypto Signal Bot locally on Windows with zero cloud hosting dependencies and ₹0 operational budget.

### 1. Environment & Prerequisites

- **Python Version**: Python 3.10+ (tested locally on Python 3.13.1; verified in CI matrix across Python 3.12 and 3.13).
- **Environment**: Local Windows terminal (PowerShell 5.1 or PowerShell 7+).
- **Virtual Environment Setup**:
  ```powershell
  # If execution policy blocks local scripts in this session:
  Set-ExecutionPolicy -Scope Process -ExecutionPolicy RemoteSigned

  # Activate virtual environment:
  .\.venv\Scripts\Activate.ps1

  # Alternatively, invoke the virtual environment binary directly:
  .\.venv\Scripts\python.exe --version
  ```

### 2. Safe Configuration & Secret Guardrails

1. Create your local `.env` configuration file from the template:
   ```powershell
   Copy-Item .env.example .env
   ```
2. **Strict Guardrails**:
   - **Zero Live Trading**: This project operates strictly as a market intelligence and paper-trading engine. Live order execution, balance mutations, and private exchange account connections are permanently disabled.
   - **Forbidden Exchange Keys**: Supplying `BINANCE_API_KEY` or `BINANCE_API_SECRET` triggers an immediate startup safety exception (`ValueError`), preventing unauthorized API operations or credential leakage.
   - **Public REST Endpoints Only**: Market data ingestion uses public endpoints (`https://api.binance.com`).

### 3. Scanner CLI Operations

The scanner CLI entry point is [`src.scanner_runner`](src/scanner_runner.py):

#### A. Display CLI Options & Help
```powershell
.\.venv\Scripts\python.exe -m src.scanner_runner --help
```
Supported flags:
- `--symbols`: Comma-separated trading pairs (e.g. `'BTCUSDT,ETHUSDT'`). Defaults to `DEFAULT_SYMBOLS` or `BTCUSDT,ETHUSDT`.
- `--timeframe`: Candlestick interval timeframe (default: `'5m'`).
- `--candle-limit`: Historical candle count to ingest (default: from `DEFAULT_CANDLE_LIMIT` or `100`).
- `--poll-interval`: Polling interval in seconds between scan passes (default: `30.0`).
- `--iterations`: Bounded scan iterations count. If omitted, runs continuously until stopped.
- `--max-duration-seconds`: Maximum execution duration in seconds before initiating graceful shutdown.
- `--include-hold`: Include routine `HOLD` signals in terminal output (default: `False`).
- `--paper-trading`: Explicitly enable simulated paper trading portfolio management (default: False, alert-only mode).
- `--telegram-listener`: Explicitly enable inbound interactive Telegram command listener (requires TELEGRAM_ENABLED=true, default: False).
- `--health`: Print human-readable operational telemetry snapshot and exit.
- `--health-json`: Print machine-readable JSON operational telemetry snapshot and exit.

#### B. Single Bounded Scan Pass (Safe Validation)
Execute a single scan pass across the default watchlist to verify market ingestion, analysis, and signal generation:
```powershell
.\.venv\Scripts\python.exe -m src.scanner_runner --iterations 1
```
For custom pairs and timeframe:
```powershell
.\.venv\Scripts\python.exe -m src.scanner_runner --symbols BTCUSDT,ETHUSDT,SOLUSDT --timeframe 1h --iterations 1
```

#### C. Continuous Market Scanning Mode
Start the continuous scanning loop:
```powershell
.\.venv\Scripts\python.exe -m src.scanner_runner --poll-interval 30
```
- **Graceful Termination**: Press `Ctrl+C` in PowerShell. The runner intercepts `SIGINT` (and `SIGTERM` where supported by the host runtime) via `SignalShutdownContext`, finishes any currently in-flight scan pass and alert delivery safely, closes open HTTP connections idempotently, preserves alert state files without truncation, and exits cleanly with code 0.

#### D. Interactive Telegram Command Listener Mode
Run the continuous scanner with both outbound alert notifications and interactive inbound Telegram command polling:

```powershell
# Interactive scanning in default Alert-Only Mode (no simulated balance mutations):
.\.venv\Scripts\python.exe -m src.scanner_runner --symbols BTCUSDT,ETHUSDT --timeframe 5m --telegram-listener

# Interactive scanning with Paper Portfolio simulation:
.\.venv\Scripts\python.exe -m src.scanner_runner --symbols BTCUSDT,ETHUSDT --timeframe 5m --paper-trading --telegram-listener

# Bounded diagnostic run with interactive commands:
.\.venv\Scripts\python.exe -m src.scanner_runner --symbols BTCUSDT --timeframe 5m --poll-interval 60 --max-duration-seconds 45 --telegram-listener
```

- **Environment Requirements**: Both outbound alerts and the inbound listener require valid Telegram credentials in `.env` (`TELEGRAM_ENABLED=true`, `TELEGRAM_BOT_TOKEN`, and `TELEGRAM_CHAT_ID`). If `TELEGRAM_ENABLED=false` or credentials are missing, passing `--telegram-listener` safely fails startup with a validation error.
- **Graceful Termination**: Press `Ctrl+C` in PowerShell. The runner intercepts `SIGINT` (and `SIGTERM` where supported), signals the listener thread's stop event, performs a bounded socket-aware join (`poll_timeout_seconds + 6.0s`), and exits cleanly with code 0.

### 4. Operational Health Telemetry Inspection

Inspect runtime health without starting continuous market scanning:

- **Human-Readable Terminal Summary**:
  ```powershell
  .\.venv\Scripts\python.exe -m src.scanner_runner --health
  ```
  Renders clean terminal blocks detailing scanner status (`running`, `stopped`, `idle`), uptime, iteration counts (attempted vs completed), last scan status/error/alert count, market data fetch recency, Telegram alert metrics, circuit breaker state, configuration validity, and deduplication persistence health.

- **Machine-Readable JSON Snapshot**:
  ```powershell
  .\.venv\Scripts\python.exe -m src.scanner_runner --health-json
  ```
  Outputs deterministic JSON with UTC ISO-8601 timestamps, ideal for scripting, scheduled task health checks, or local automation.

### 5. Logging Configuration & Secret Redaction

Configure logging in `.env`:
- `LOG_LEVEL`: Standard levels: `DEBUG`, `INFO`, `WARNING`, `ERROR`, or `CRITICAL` (default: `INFO`).
- `LOG_FORMAT`:
  - `console`: Clean human-readable terminal output.
  - `json`: Structured JSON log records containing UTC ISO-8601 timestamps, log level, logger name, message, and safe contextual attributes.
- **Automatic Secret Redaction**: All log records, exception representations, formatting arguments, and tracebacks automatically redact Telegram bot tokens (`[REDACTED]`) and sensitive token URL paths (`/bot[REDACTED]/`), preventing token leakage.

### 6. Alert Deduplication & State Recovery

- **Configuration**:
  - In-memory only by default (`state_file_path=None`).
  - Enable persistent deduplication across restarts by setting `SCANNER_STATE_FILE_PATH=data/scanner_state.json` in `.env`.
- **Deduplication Key Architecture**: Keyed by composite tuple `(symbol, timeframe, candle_close_time)`. Guarantees at most one alert is emitted per closed candle boundary.
- **Atomic Persistence**: Writes via `NamedTemporaryFile` + `fsync` + `os.replace` to prevent state corruption during sudden reboots.
- **Corrupted State Auto-Quarantine**: If the state file contains corrupted JSON or an invalid schema upon startup, it is automatically moved to `{stem}.corrupted.{timestamp}.bak`, logged as a warning, and the bot initializes a safe, fresh in-memory registry without aborting startup.

### 7. Reliability & Troubleshooting Runbook

#### A. Binance Public API Issues
- **Transient Network Timeouts & HTTP 5xx**: Handled automatically via `MarketDataRetryPolicy` with bounded exponential backoff (`max_attempts=3`, `base_delay=0.1s`, `max_delay=1.0s`).
- **HTTP 429 / 418 Rate Limiting**: The client parses the server's `Retry-After` header and pauses up to `max_retry_after_seconds` (default: `30.0s`). If the server requires waiting longer than the budget, it fails fast immediately with `RateLimitError` to avoid runaway stalls.
- **Single-Symbol Failures**: If one symbol in a watchlist fails due to rate limits or data errors, it is logged as a warning and the runner continues processing remaining symbols.

#### B. Telegram Notification Outages & Circuit Breaker
- **HTTP 5xx Server Errors**: Handled by `TelegramRetryPolicy` (default: 3 attempts with exponential backoff).
- **Circuit Breaker Activation**: After `TELEGRAM_CIRCUIT_BREAKER_FAILURE_THRESHOLD` (default: 3) consecutive delivery failures, the in-memory circuit breaker trips to `OPEN`.
  - While `OPEN`, subsequent alert deliveries are skipped immediately without network transport, preventing scanner loop stalls and avoiding warning log spam.
  - Terminal displays a single notice: `[Telegram Circuit Breaker] Skipped alert ...: circuit is OPEN`.
  - **Deduplication Rollback**: Skipped or failed alerts are rolled back (`unrecord_alert`) so they remain eligible for delivery once Telegram recovers.
- **Automatic Recovery**: After `TELEGRAM_CIRCUIT_BREAKER_COOLDOWN_SECONDS` (default: 60s), the breaker enters `HALF_OPEN` and dispatches a single probe alert. If the probe succeeds, the circuit closes (`CLOSED`) and normal delivery resumes. If the probe fails, the circuit reopens (`OPEN`) for a fresh cooldown.

### 8. Verification Status & External Service Boundaries

- **Milestone 12 Step 7 (Local End-to-End Validation)**:
  - Verified local CLI commands (`--health`, `--health-json`, `--iterations 1`).
  - Identified and resolved test-isolation defect `BUG-20261012-01` in [`tests/test_telegram_notifier.py`](tests/test_telegram_notifier.py) and [`tests/test_scanner_runner.py`](tests/test_scanner_runner.py) using isolated subprocess testing.
- **Milestone 12 Step 8 (Operational Failure Simulation & Chaos Testing)**:
  - Validated 16 deterministic failure scenarios in [`tests/test_production_resilience.py`](tests/test_production_resilience.py): network timeouts, HTTP 429 rate limits, Telegram 500 server errors, circuit-breaker tripping/recovery, process restart state survival, and corrupted file auto-quarantine.
  - All 1,214 full-suite tests passed.
- **Real Telegram External Service Delivery**:
  - Real Telegram delivery remains **unverified against live Telegram Bot API servers** until credentials (`TELEGRAM_BOT_TOKEN`, `TELEGRAM_CHAT_ID`) are configured and live external testing is explicitly authorized.
  - All automated test suites (Milestone 10 and Milestone 12) use isolated transport mocks with zero live network calls.

---

## Continuous Integration

GitHub Actions workflow [`.github/workflows/tests.yml`](.github/workflows/tests.yml) automatically validates code quality and test integrity on every push and pull request targeting the `main` branch:

- **Matrix Testing**: Executes across supported Python versions (`3.12` and `3.13`) on `ubuntu-latest`.
- **Security Hardening**: Enforces least-privilege `permissions: contents: read`.
- **Safe Environment**: Sets `TELEGRAM_ENABLED=false` to prevent accidental notification attempts during CI.
- **Quality Gates**:
  1. Dependencies installed reproducibly from [`requirements.txt`](requirements.txt).
  2. Bytecode compilation across all source and test modules (`python -m compileall -q src tests`).
  3. Git whitespace and line-ending checks (`git diff --check`).
  4. Complete automated test suite execution (`pytest -q`).

---

## Quality Assurance & Bug Tracking

All identified defects, their root causes, and regression tests are tracked in [docs/BUG_LOG.md](docs/BUG_LOG.md).
