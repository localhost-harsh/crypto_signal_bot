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
│   ├── cache.py               # In-memory market data cache with LRU eviction and TTL
│   ├── candlestick.py         # Binance public spot OHLCV candlestick ingestion & validation
│   ├── config.py              # Environment settings loader and safety validation
│   ├── freshness.py           # Candlestick recency assessment and staleness detection
│   ├── indicators.py          # Technical indicators (SMA, EMA, RSI, ATR, MACD)
│   ├── market_data.py         # Binance public spot market data ingestion
│   ├── signals.py             # Deterministic signal generation engine (BUY, SELL, HOLD)
│   └── synchronization.py     # Multi-timeframe alignment without lookahead bias
└── tests/
    ├── __init__.py            # Automated test suite package
    ├── test_analysis.py       # Unit tests for market analysis engine & regime classification
    ├── test_cache.py          # Unit tests for in-memory cache and LRU eviction
    ├── test_candlestick.py    # Unit tests for candlestick ingestion and validation
    ├── test_config.py         # Configuration and safety guardrail tests
    ├── test_freshness.py      # Unit tests for data freshness and staleness detection
    ├── test_indicators.py     # Unit tests for technical indicators calculations
    ├── test_market_data.py    # Mocked tests for Binance market data ingestion
    ├── test_signals.py        # Unit and integration tests for signal engine & lookahead protection
    └── test_synchronization.py# Unit tests for multi-timeframe synchronization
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

### 5. Running Tests

Run the test suite using `pytest`:

```powershell
# Inside activated virtual environment:
pytest

# Or directly via the virtual environment binary:
.\.venv\Scripts\pytest.exe
```

---

## Market Data Ingestion (Public Binance Spot API)

The `src.market_data` module provides spot price retrieval using Binance's official public REST API (`GET /api/v3/ticker/price`):

- **No Private Credentials**: Relies strictly on public endpoints—no API key or secret required.
- **Strict Data Validation**: Validates symbol formatting and parses prices, rejecting missing, non-numeric, non-finite (`NaN`, `Inf`), zero, or negative prices.
- **Resilient Error Handling**: Maps network timeouts, connection failures, Binance rate limits (`HTTP 429` / `418`), and unknown symbols (`HTTP 400` / `404`) to explicit domain exceptions (`NetworkError`, `RateLimitError`, `SymbolNotFoundError`, `ValidationError`).
- **Configurable**: Reuses the centralized application configuration system (`BINANCE_PUBLIC_BASE_URL`, `BINANCE_REQUEST_TIMEOUT_SECONDS`).

### Python Usage Example

```python
from src import BinanceMarketDataClient, fetch_ticker_price

# 1. Quick price check for a single trading pair
ticker = fetch_ticker_price("BTCUSDT")
print(f"{ticker.symbol}: ${ticker.price:,.2f}")

# 2. Batch price check using BinanceMarketDataClient
client = BinanceMarketDataClient()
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

## Continuous Integration

GitHub Actions workflow [`.github/workflows/tests.yml`](.github/workflows/tests.yml) automatically runs the test suite across supported Python versions (`3.12`, `3.13`) on every push and pull request targeting the `main` branch.

---

## Quality Assurance & Bug Tracking

All identified defects, their root causes, and regression tests are tracked in [docs/BUG_LOG.md](docs/BUG_LOG.md).
