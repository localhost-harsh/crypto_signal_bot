"""Tests for Market Discovery Service and Universe Filtering Module.

Verifies:
- Dynamic discovery of eligible USDT trading pairs without hardcoded watchlists.
- Exclusion of inactive, leveraged, stablecoin, and low-liquidity markets.
- Categorization and reporting of discovered, eligible, and excluded markets.
- Cache TTL and refresh behavior, including newly listed coin detection.
- Rotating batch generator and fair market rotation.
- Ambiguous and base-asset symbol resolution for on-demand signals.
"""

from __future__ import annotations

import time
from typing import Any
from unittest.mock import MagicMock

import pytest

from src.market_data import BinanceMarketDataClient, MarketDataError, ValidationError
from src.market_discovery import (
    MarketDiscoveryConfig,
    MarketDiscoveryResult,
    MarketDiscoveryService,
    MarketMetadata,
)


# ==============================================================================
# Sample Exchange Payloads for Testing
# ==============================================================================

SAMPLE_EXCHANGE_INFO = {
    "serverTime": 1700000000000,
    "symbols": [
        {
            "symbol": "BTCUSDT",
            "status": "TRADING",
            "baseAsset": "BTC",
            "quoteAsset": "USDT",
            "isSpotTradingAllowed": True,
        },
        {
            "symbol": "ETHUSDT",
            "status": "TRADING",
            "baseAsset": "ETH",
            "quoteAsset": "USDT",
            "isSpotTradingAllowed": True,
        },
        {
            "symbol": "SOLUSDT",
            "status": "TRADING",
            "baseAsset": "SOL",
            "quoteAsset": "USDT",
            "isSpotTradingAllowed": True,
        },
        {
            "symbol": "DOGEUSDT",
            "status": "TRADING",
            "baseAsset": "DOGE",
            "quoteAsset": "USDT",
            "isSpotTradingAllowed": True,
        },
        {
            "symbol": "PEPEUSDT",
            "status": "TRADING",
            "baseAsset": "PEPE",
            "quoteAsset": "USDT",
            "isSpotTradingAllowed": True,
        },
        {
            "symbol": "DELISTEDUSDT",
            "status": "BREAK",
            "baseAsset": "DELISTED",
            "quoteAsset": "USDT",
            "isSpotTradingAllowed": False,
        },
        {
            "symbol": "BTCUPUSDT",
            "status": "TRADING",
            "baseAsset": "BTCUP",
            "quoteAsset": "USDT",
            "isSpotTradingAllowed": True,
        },
        {
            "symbol": "BTCDOWNUSDT",
            "status": "TRADING",
            "baseAsset": "BTCDOWN",
            "quoteAsset": "USDT",
            "isSpotTradingAllowed": True,
        },
        {
            "symbol": "USDCUSDT",
            "status": "TRADING",
            "baseAsset": "USDC",
            "quoteAsset": "USDT",
            "isSpotTradingAllowed": True,
        },
        {
            "symbol": "LOWVOLUSDT",
            "status": "TRADING",
            "baseAsset": "LOWVOL",
            "quoteAsset": "USDT",
            "isSpotTradingAllowed": True,
        },
        {
            "symbol": "BTCBUSD",
            "status": "TRADING",
            "baseAsset": "BTC",
            "quoteAsset": "BUSD",
            "isSpotTradingAllowed": True,
        },
    ],
}

SAMPLE_24H_TICKERS = [
    {"symbol": "BTCUSDT", "quoteVolume": "500000000.00", "lastPrice": "65000.00"},
    {"symbol": "ETHUSDT", "quoteVolume": "300000000.00", "lastPrice": "3500.00"},
    {"symbol": "SOLUSDT", "quoteVolume": "150000000.00", "lastPrice": "150.00"},
    {"symbol": "DOGEUSDT", "quoteVolume": "80000000.00", "lastPrice": "0.15"},
    {"symbol": "PEPEUSDT", "quoteVolume": "40000000.00", "lastPrice": "0.00001"},
    {"symbol": "DELISTEDUSDT", "quoteVolume": "0.00", "lastPrice": "1.00"},
    {"symbol": "BTCUPUSDT", "quoteVolume": "5000000.00", "lastPrice": "20.00"},
    {"symbol": "BTCDOWNUSDT", "quoteVolume": "5000000.00", "lastPrice": "10.00"},
    {"symbol": "USDCUSDT", "quoteVolume": "100000000.00", "lastPrice": "1.00"},
    {"symbol": "LOWVOLUSDT", "quoteVolume": "50000.00", "lastPrice": "0.50"},  # Below 100k
    {"symbol": "BTCBUSD", "quoteVolume": "10000000.00", "lastPrice": "65000.00"},
]


# ==============================================================================
# MarketDiscoveryConfig Tests
# ==============================================================================

def test_market_discovery_config_validation() -> None:
    """Verify MarketDiscoveryConfig validates inputs strictly."""
    cfg = MarketDiscoveryConfig(
        quote_asset="usdt",
        min_24h_volume=50000.0,
        refresh_interval_seconds=1800.0,
        batch_size=25,
    )
    assert cfg.quote_asset == "USDT"
    assert cfg.min_24h_volume == 50000.0
    assert cfg.refresh_interval_seconds == 1800.0
    assert cfg.batch_size == 25

    # Invalid quote asset
    with pytest.raises(ValidationError, match="quote_asset cannot be empty"):
        MarketDiscoveryConfig(quote_asset="")

    # Invalid min_24h_volume
    with pytest.raises(ValidationError, match="min_24h_volume must be non-negative"):
        MarketDiscoveryConfig(min_24h_volume=-10.0)

    # Invalid refresh interval
    with pytest.raises(ValidationError, match="refresh_interval_seconds must be positive"):
        MarketDiscoveryConfig(refresh_interval_seconds=0.0)

    # Invalid batch size
    with pytest.raises(ValidationError, match="batch_size must be a positive integer"):
        MarketDiscoveryConfig(batch_size=0)


# ==============================================================================
# Discovery and Filtering Tests
# ==============================================================================

def test_market_discovery_filters_and_ranking() -> None:
    """Verify discovery service excludes inactive, leveraged, stablecoin, and low-volume pairs."""
    mock_client = MagicMock(spec=BinanceMarketDataClient)
    mock_client.get_exchange_info.return_value = SAMPLE_EXCHANGE_INFO
    mock_client.get_24h_ticker.return_value = SAMPLE_24H_TICKERS

    service = MarketDiscoveryService(
        config=MarketDiscoveryConfig(quote_asset="USDT", min_24h_volume=100_000.0),
        market_data_client=mock_client,
    )

    result = service.discover_markets()

    # 10 USDT symbols total in sample
    assert result.total_discovered == 10

    # Eligible: BTC, ETH, SOL, DOGE, PEPE (5 symbols)
    assert len(result.eligible_markets) == 5
    expected_symbols = ["BTCUSDT", "ETHUSDT", "SOLUSDT", "DOGEUSDT", "PEPEUSDT"]
    assert [m.symbol for m in result.eligible_markets] == expected_symbols

    # Exclusions breakdown
    # DELISTEDUSDT (status_not_trading)
    # BTCUPUSDT, BTCDOWNUSDT (leveraged_token)
    # USDCUSDT (stablecoin_pair)
    # LOWVOLUSDT (low_liquidity)
    assert len(result.excluded_markets) == 5
    excluded_reasons = {m.symbol: reason for m, reason in result.excluded_markets}
    assert excluded_reasons["DELISTEDUSDT"] == "status_not_trading"
    assert excluded_reasons["BTCUPUSDT"] == "leveraged_token"
    assert excluded_reasons["BTCDOWNUSDT"] == "leveraged_token"
    assert excluded_reasons["USDCUSDT"] == "stablecoin_pair"
    assert excluded_reasons["LOWVOLUSDT"] == "low_liquidity"

    # Summary reporting
    summary = service.get_summary()
    assert summary["eligible_markets"] == 5
    assert summary["excluded_markets"] == 5
    assert summary["exclusion_reasons"]["leveraged_token"] == 2
    assert summary["exclusion_reasons"]["low_liquidity"] == 1


def test_market_discovery_caching_and_refresh() -> None:
    """Verify cached metadata is reused until TTL expires."""
    mock_client = MagicMock(spec=BinanceMarketDataClient)
    mock_client.get_exchange_info.return_value = SAMPLE_EXCHANGE_INFO
    mock_client.get_24h_ticker.return_value = SAMPLE_24H_TICKERS

    fake_now = 1000.0
    service = MarketDiscoveryService(
        config=MarketDiscoveryConfig(refresh_interval_seconds=300.0),
        market_data_client=mock_client,
        clock_fn=lambda: fake_now,
    )

    # First call fetches from API
    res1 = service.discover_markets()
    assert mock_client.get_exchange_info.call_count == 1
    assert mock_client.get_24h_ticker.call_count == 1

    # Second call within TTL reuses cache
    fake_now = 1100.0
    res2 = service.discover_markets()
    assert mock_client.get_exchange_info.call_count == 1
    assert mock_client.get_24h_ticker.call_count == 1
    assert res1.timestamp == res2.timestamp

    # Force refresh or TTL expiry refreshes metadata
    fake_now = 1400.0  # +400s > 300s TTL
    res3 = service.discover_markets()
    assert mock_client.get_exchange_info.call_count == 2
    assert mock_client.get_24h_ticker.call_count == 2


def test_new_listing_detected_after_refresh() -> None:
    """Verify a newly listed cryptocurrency appears in eligible universe after refresh."""
    mock_client = MagicMock(spec=BinanceMarketDataClient)
    mock_client.get_exchange_info.return_value = SAMPLE_EXCHANGE_INFO
    mock_client.get_24h_ticker.return_value = SAMPLE_24H_TICKERS

    fake_now = 1000.0
    service = MarketDiscoveryService(
        config=MarketDiscoveryConfig(refresh_interval_seconds=60.0),
        market_data_client=mock_client,
        clock_fn=lambda: fake_now,
    )

    res1 = service.discover_markets()
    assert "WIFUSDT" not in service.get_eligible_symbols()

    # Simulate new listing on exchange
    new_exchange_info = {
        "serverTime": 1700000000000,
        "symbols": list(SAMPLE_EXCHANGE_INFO["symbols"]) + [
            {
                "symbol": "WIFUSDT",
                "status": "TRADING",
                "baseAsset": "WIF",
                "quoteAsset": "USDT",
                "isSpotTradingAllowed": True,
            }
        ],
    }
    new_tickers = list(SAMPLE_24H_TICKERS) + [
        {"symbol": "WIFUSDT", "quoteVolume": "25000000.00", "lastPrice": "2.50"}
    ]
    mock_client.get_exchange_info.return_value = new_exchange_info
    mock_client.get_24h_ticker.return_value = new_tickers

    fake_now = 1100.0  # Expire TTL
    service.discover_markets()

    eligible = service.get_eligible_symbols()
    assert "WIFUSDT" in eligible
    meta = service.get_market_metadata("WIFUSDT")
    assert meta is not None
    assert meta.base_asset == "WIF"
    assert meta.quote_volume_24h == 25000000.00


# ==============================================================================
# Rotating Batch Scanning Tests
# ==============================================================================

def test_rotating_batches_fair_coverage() -> None:
    """Verify get_next_batch rotates fairly through the eligible universe."""
    mock_client = MagicMock(spec=BinanceMarketDataClient)
    mock_client.get_exchange_info.return_value = SAMPLE_EXCHANGE_INFO
    mock_client.get_24h_ticker.return_value = SAMPLE_24H_TICKERS

    service = MarketDiscoveryService(
        config=MarketDiscoveryConfig(batch_size=2),
        market_data_client=mock_client,
    )

    # 5 eligible symbols: BTC, ETH, SOL, DOGE, PEPE
    batch1 = service.get_next_batch(batch_size=2)
    assert batch1 == ("BTCUSDT", "ETHUSDT")

    batch2 = service.get_next_batch(batch_size=2)
    assert batch2 == ("SOLUSDT", "DOGEUSDT")

    batch3 = service.get_next_batch(batch_size=2)
    assert batch3 == ("PEPEUSDT", "BTCUSDT")  # Wraps around cleanly

    batch4 = service.get_next_batch(batch_size=2)
    assert batch4 == ("ETHUSDT", "SOLUSDT")


# ==============================================================================
# Symbol Resolution Tests
# ==============================================================================

def test_resolve_symbol_exact_and_base() -> None:
    """Verify resolve_symbol matches both exact tickers and base asset names."""
    mock_client = MagicMock(spec=BinanceMarketDataClient)
    mock_client.get_exchange_info.return_value = SAMPLE_EXCHANGE_INFO
    mock_client.get_24h_ticker.return_value = SAMPLE_24H_TICKERS

    service = MarketDiscoveryService(market_data_client=mock_client)

    # Exact symbol with suffix
    sym, matches = service.resolve_symbol("BTCUSDT")
    assert sym == "BTCUSDT"

    # Base asset without suffix
    sym, matches = service.resolve_symbol("BTC")
    assert sym == "BTCUSDT"

    sym, matches = service.resolve_symbol("doge")
    assert sym == "DOGEUSDT"

    sym, matches = service.resolve_symbol("PEPE")
    assert sym == "PEPEUSDT"

    # Unknown symbol
    sym, matches = service.resolve_symbol("NONEXISTENTCOIN")
    assert sym is None
    assert matches == ()


def test_resolve_symbol_ambiguous_matches() -> None:
    """Verify ambiguous coin matching returns multiple candidate pairs for clarification."""
    multi_pair_info = {
        "symbols": [
            {"symbol": "SOLUSDT", "status": "TRADING", "baseAsset": "SOL", "quoteAsset": "USDT"},
            {"symbol": "SOLBTC", "status": "TRADING", "baseAsset": "SOL", "quoteAsset": "BTC"},
            {"symbol": "SOLETH", "status": "TRADING", "baseAsset": "SOL", "quoteAsset": "ETH"},
        ]
    }
    multi_tickers = [
        {"symbol": "SOLUSDT", "quoteVolume": "10000000.00"},
        {"symbol": "SOLBTC", "quoteVolume": "5000000.00"},
        {"symbol": "SOLETH", "quoteVolume": "2000000.00"},
    ]

    mock_client = MagicMock(spec=BinanceMarketDataClient)
    mock_client.get_exchange_info.return_value = multi_pair_info
    mock_client.get_24h_ticker.return_value = multi_tickers

    service = MarketDiscoveryService(market_data_client=mock_client)

    # When querying base "SOL", quote "USDT" is the configured default so it resolves to SOLUSDT cleanly
    sym, matches = service.resolve_symbol("SOL")
    assert sym == "SOLUSDT"

    # When exact ticker is given, matches directly
    sym, matches = service.resolve_symbol("SOLBTC")
    assert sym == "SOLBTC"
