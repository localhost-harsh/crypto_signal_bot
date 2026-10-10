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
├── .env.example       # Template for local environment variables
├── .gitignore          # Git exclusion rules (venv, cache, logs, secrets, db)
├── README.md           # Project documentation and setup guide
├── requirements.txt    # Minimal Python dependencies
├── docs/
│   └── BUG_LOG.md      # Bug tracker, root cause analyses, and regression tests
├── src/
│   └── __init__.py     # Core application package
└── tests/
    └── __init__.py     # Automated test suite
```

---

## Getting Started

### 1. Prerequisites

- Python 3.10+ installed
- Git installed

### 2. Set Up Virtual Environment

#### On Windows (PowerShell):
```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
```

#### On Linux / macOS:
```bash
python3 -m venv .venv
source .venv/bin/activate
```

### 3. Install Dependencies

Install the initial minimal dependencies:
```bash
pip install -r requirements.txt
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
```bash
pytest
```

---

## Quality Assurance & Bug Tracking

All identified defects, their root causes, and regression tests are tracked in [docs/BUG_LOG.md](docs/BUG_LOG.md).
