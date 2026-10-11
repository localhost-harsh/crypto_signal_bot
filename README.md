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
│   ├── indicators.py          # Technical indicators (SMA, EMA, RSI, ATR, MACD)
│   ├── market_data.py         # Binance public spot market data ingestion
│   ├── scanner.py             # Market scanner, configuration, and alert deduplication
│   ├── scanner_runner.py      # Continuous scanner runner and terminal interface
│   ├── signals.py             # Deterministic signal generation engine (BUY, SELL, HOLD)
│   ├── synchronization.py     # Multi-timeframe alignment without lookahead bias
│   └── telegram_notifier.py   # Telegram notification configuration, formatting, and delivery client
└── tests/
    ├── __init__.py            # Automated test suite package
    ├── test_analysis.py       # Unit tests for market analysis engine & regime classification
    ├── test_backtest.py       # Unit and integration tests for backtesting engine
    ├── test_cache.py          # Unit tests for in-memory cache and LRU eviction
    ├── test_candlestick.py    # Unit tests for candlestick ingestion and validation
    ├── test_config.py         # Configuration and safety guardrail tests
    ├── test_freshness.py      # Unit tests for data freshness and staleness detection
    ├── test_indicators.py     # Unit tests for technical indicators calculations
    ├── test_market_data.py    # Mocked tests for Binance market data ingestion
    ├── test_scanner.py        # Unit and integration tests for market scanner & deduplication
    ├── test_scanner_runner.py # Unit and integration tests for scanner runner & terminal interface
    ├── test_signals.py        # Unit and integration tests for signal engine & lookahead protection
    ├── test_synchronization.py# Unit tests for multi-timeframe synchronization
    └── test_telegram_notifier.py # Unit tests for Telegram configuration, alert formatting, and delivery client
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
```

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



---

## Continuous Integration

GitHub Actions workflow [`.github/workflows/tests.yml`](.github/workflows/tests.yml) automatically runs the test suite across supported Python versions (`3.12`, `3.13`) on every push and pull request targeting the `main` branch.

---

## Quality Assurance & Bug Tracking

All identified defects, their root causes, and regression tests are tracked in [docs/BUG_LOG.md](docs/BUG_LOG.md).
