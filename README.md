# Crypto Signal Bot

A modular Python project focused on cryptocurrency market data analysis and paper-trading simulation.

---

## ⚠️ Important Safety & Project Boundaries

- **Paper-Trading Only**: This project is strictly designed for **paper-trading simulation and market analysis**. No real capital, private account credentials, or live order executions are supported.
- **Zero Secrets in Code or Version Control**: Never commit API keys, bot tokens, passwords, or private environment variables.
- **Public Market Data Only**: Market data ingestion relies strictly on public endpoints (e.g., Binance public market data) that do not require private exchange keys.
- **Phase-Gated Development**: Trading strategies and signal generation logic are not included in this phase; the current focus is foundation, configuration, and data pipelines.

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
│   ├── candlestick.py         # Binance public spot OHLCV candlestick ingestion & validation
│   ├── config.py              # Environment settings loader and safety validation
│   └── market_data.py         # Binance public spot market data ingestion
└── tests/
    ├── __init__.py            # Automated test suite package
    ├── test_candlestick.py    # Unit tests for candlestick ingestion and validation
    ├── test_config.py         # Configuration and safety guardrail tests
    └── test_market_data.py    # Mocked tests for Binance market data ingestion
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

## Continuous Integration

GitHub Actions workflow [`.github/workflows/tests.yml`](.github/workflows/tests.yml) automatically runs the test suite across supported Python versions (`3.12`, `3.13`) on every push and pull request targeting the `main` branch.

---

## Quality Assurance & Bug Tracking

All identified defects, their root causes, and regression tests are tracked in [docs/BUG_LOG.md](docs/BUG_LOG.md).
