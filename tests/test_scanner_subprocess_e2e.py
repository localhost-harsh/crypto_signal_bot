"""Subprocess End-to-End Integration Tests for Scanner Runner (REL-02).

Executes genuine `python -m src.scanner_runner` subprocess invocations against an
isolated SQLite tracking database and local mock HTTP server.

Verifies:
- Multiple scan iterations complete cleanly.
- Forward tracking outcomes are progressed without duplicating candle observations.
- SQLite process-level lock blocks a concurrent second scanner instance with exit code 1.
- Lock is released cleanly upon exit.
- Temporary databases only; zero mutation of production files or live endpoints.
"""

from __future__ import annotations

import http.server
import json
import os
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Any, Generator
from unittest.mock import MagicMock
from urllib.parse import parse_qs, urlparse

import pytest

from src.candlestick import Candle
from src.forward_tracking import create_forward_tracking_manager
from src.paper_portfolio import StateFileLock


class MockBinanceHandler(http.server.BaseHTTPRequestHandler):
    """Deterministic HTTP handler mocking Binance public market-data endpoints."""

    def log_message(self, format: str, *args: Any) -> None:
        """Suppress stdout/stderr request logging."""
        pass

    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        path = parsed.path
        query = parse_qs(parsed.query)

        if path == "/api/v3/klines":
            now_ms = int(time.time() * 1000)
            curr_hour = (now_ms // 3600_000) * 3600_000
            klines = []
            for i in range(100, 0, -1):
                open_time = curr_hour - i * 3600_000
                close_time = open_time + 3600_000 - 1
                klines.append([
                    open_time,
                    "50000.00",
                    "50500.00",
                    "49500.00",
                    "50100.00",
                    "100.0",
                    close_time,
                    "5000000.0",
                    1000,
                    "50.0",
                    "2500000.0",
                    "0",
                ])
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps(klines).encode("utf-8"))
            return

        if path == "/api/v3/ticker/price":
            sym = query.get("symbol", ["BTCUSDT"])[0]
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps({"symbol": sym, "price": "50100.00"}).encode("utf-8"))
            return

        if path == "/api/v3/exchangeInfo":
            data = {
                "symbols": [
                    {
                        "symbol": "BTCUSDT",
                        "status": "TRADING",
                        "baseAsset": "BTC",
                        "quoteAsset": "USDT",
                        "isSpotTradingAllowed": True,
                    }
                ]
            }
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps(data).encode("utf-8"))
            return

        self.send_response(404)
        self.end_headers()


@pytest.fixture
def mock_binance_server() -> Generator[str, None, None]:
    """Start local mock Binance HTTP server on an ephemeral port."""
    server = http.server.HTTPServer(("127.0.0.1", 0), MockBinanceHandler)
    port = server.server_port
    server_thread = threading.Thread(target=server.serve_forever, daemon=True)
    server_thread.start()
    yield f"http://127.0.0.1:{port}"
    server.shutdown()
    server.server_close()


def test_subprocess_scanner_runner_e2e_and_locking(
    tmp_path: Path,
    mock_binance_server: str,
) -> None:
    """Subprocess integration test verifying multi-cycle run, idempotent observation, and lock contention."""
    db_path = tmp_path / "subprocess_e2e.db"
    project_root = Path(__file__).resolve().parent.parent

    # 1. Pre-seed SQLite database with an active forward tracking record
    now_ms = int(time.time() * 1000)
    curr_hour = (now_ms // 3600_000) * 3600_000
    seed_candle_time = curr_hour - 5 * 3600_000

    mgr = create_forward_tracking_manager(
        backend="sqlite",
        db_path_or_url=str(db_path),
    )
    from tests.test_forward_tracking import make_dummy_mf_result
    mf_res = make_dummy_mf_result(is_approved=True, score=80.0)

    rec = mgr.record_decision(
        symbol="BTCUSDT",
        timeframe="1h",
        candle_close_time=seed_candle_time,
        baseline_signal="BUY",
        multi_factor_result=mf_res,
    )
    rec.is_approved = True
    rec.status = "ACTIVE"
    rec.baseline_status = "ACTIVE"
    rec.fill_price = 50000.0
    rec.fill_time_ms = seed_candle_time
    rec.baseline_fill_price = 50000.0
    rec.baseline_fill_time_ms = seed_candle_time
    rec.bars_observed = 0
    rec.baseline_bars_observed = 0
    rec.stop_loss = 40000.0
    rec.take_profit_1 = 60000.0
    mgr._backend.save_updated_records([rec])
    mgr.close()

    env = dict(os.environ)
    env["BINANCE_PUBLIC_BASE_URL"] = mock_binance_server
    env["PYTHONPATH"] = str(project_root)

    cmd = [
        sys.executable,
        "-m",
        "src.scanner_runner",
        "--symbols", "BTCUSDT",
        "--timeframe", "1h",
        "--iterations", "2",
        "--scan-interval", "1",
        "--forward-tracking-backend", "sqlite",
        "--forward-tracking-db", str(db_path),
    ]

    # 2. Run first scanner instance for 2 iterations
    proc = subprocess.run(
        cmd,
        cwd=str(project_root),
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert proc.returncode == 0, f"Scanner runner failed with stderr:\n{proc.stderr}\nstdout:\n{proc.stdout}"

    # Verify that the scanner progressed outcomes and did not duplicate observations
    mgr_check = create_forward_tracking_manager(
        backend="sqlite",
        db_path_or_url=str(db_path),
    )
    check_rec = mgr_check.get_record(rec.signal_id)
    assert check_rec is not None
    # Must have observed the eligible candles and marked the last observed candle
    assert check_rec.bars_observed > 0
    first_bars_observed = check_rec.bars_observed
    assert check_rec.last_observed_candle_close_ms is not None
    mgr_check.close()

    # 3. Run a third iteration: same candle batch served; bars_observed MUST NOT increment again
    cmd_iter1 = [
        sys.executable,
        "-m",
        "src.scanner_runner",
        "--symbols", "BTCUSDT",
        "--timeframe", "1h",
        "--iterations", "1",
        "--forward-tracking-backend", "sqlite",
        "--forward-tracking-db", str(db_path),
    ]
    proc3 = subprocess.run(
        cmd_iter1,
        cwd=str(project_root),
        env=env,
        capture_output=True,
        text=True,
        timeout=20,
    )
    assert proc3.returncode == 0

    mgr_check2 = create_forward_tracking_manager(
        backend="sqlite",
        db_path_or_url=str(db_path),
    )
    check_rec2 = mgr_check2.get_record(rec.signal_id)
    assert check_rec2 is not None
    assert check_rec2.bars_observed == first_bars_observed, (
        f"Idempotency violated: bars_observed changed from {first_bars_observed} to {check_rec2.bars_observed}"
    )
    mgr_check2.close()

    # 4. Lock contention test: hold lock externally and assert second instance exits with code 1
    with StateFileLock(str(db_path)):
        proc_locked = subprocess.run(
            cmd_iter1,
            cwd=str(project_root),
            env=env,
            capture_output=True,
            text=True,
            timeout=20,
        )
        assert proc_locked.returncode == 1
        assert "locked by another running process" in proc_locked.stderr or "PortfolioLockError" in proc_locked.stderr

    # 5. Lock released cleanly: running after release succeeds
    proc_freed = subprocess.run(
        cmd_iter1,
        cwd=str(project_root),
        env=env,
        capture_output=True,
        text=True,
        timeout=20,
    )
    assert proc_freed.returncode == 0
