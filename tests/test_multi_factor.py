"""Test suite for Milestone 22D Multi-Factor Crypto Intelligence Engine.

Covers:
- Technical evidence alignment and conflicts across 5m, 15m, 1h, 4h.
- Volume dynamics: RVOL, baseline, volume expansion, deficiency, climax spike, zero/anomalous volume.
- Broader market context (BTCUSDT): trend alignment, relative strength, and circular BTC self-reference.
- Coin-specific verified news: sentiment mapping, deduplication, staleness filtering, provider error isolation.
- Evidence aggregation and decision policy: composite evidence score, approval gates, NO_TRADE reasons.
- Lookahead-free enforcement: timestamps bounded strictly to reference close time.
- Telegram /signal and ScannerRunner integration: NO_TRADE displays without fabricated trade levels.
"""

from __future__ import annotations

import time
from typing import Any, Sequence
from unittest.mock import MagicMock

import pytest

from src.candlestick import Candle, CandlestickClient
from src.market_data import MarketDataError, ValidationError
from src.market_discovery import MarketDiscoveryService, MarketMetadata
from src.market_context import MarketContextAnalyzer, MarketContextEvidence
from src.multi_factor import (
    DECISION_BUY,
    DECISION_NO_TRADE,
    DECISION_SELL,
    MultiFactorAnalysisResult,
    MultiFactorEngine,
    MultiFactorPolicy,
)
from src.multi_timeframe import (
    MultiTimeframeAnalyzer,
    TechnicalEvidence,
    TimeframeAnalysis,
)
from src.news_sentiment import (
    MockNewsProvider,
    NewsArticle,
    NewsEvidence,
    NewsSentimentAnalyzer,
    PublicCryptoNewsProvider,
)
from src.signals import SIGNAL_BUY, SIGNAL_HOLD, SIGNAL_SELL, SignalEngine, TradingSignal
from src.telegram_commands import TelegramCommandContext, TelegramCommandHandler
from src.volume_analysis import VolumeAnalyzer, VolumeEvidence


# ==============================================================================
# Deterministic Candle Helpers
# ==============================================================================

def make_candles(
    count: int = 60,
    *,
    symbol: str = "ETHUSDT",
    timeframe: str = "5m",
    start_price: float = 60000.0,
    price_step: float = 5.0,
    volume: float = 100.0,
    interval_ms: int = 300_000,
    base_timestamp_ms: int = 1_700_000_000_000,
) -> list[Candle]:
    """Generate deterministic sequence of closed candles."""
    candles = []
    curr_price = start_price
    for i in range(count):
        op_time = base_timestamp_ms + (i * interval_ms)
        cl_time = op_time + interval_ms - 1
        curr_price += price_step
        c = Candle(
            symbol=symbol,
            timeframe=timeframe,
            open_time=op_time,
            open_price=curr_price - 2.0,
            high_price=curr_price + 5.0,
            low_price=curr_price - 3.0,
            close_price=curr_price,
            volume=volume,
            close_time=cl_time,
            is_closed=True,
        )
        candles.append(c)
    return candles


# ==============================================================================
# 1. Multi-Timeframe Technical Analysis Tests
# ==============================================================================

class TestMultiTimeframeTechnicalAnalysis:
    """Tests for MultiTimeframeAnalyzer and TechnicalEvidence."""

    def test_bullish_alignment_across_all_timeframes(self) -> None:
        """Verify perfect alignment score when all timeframes exhibit bullish structure."""
        base_time = 1_700_000_000_000
        candles_5m = make_candles(60, timeframe="5m", price_step=5.0, base_timestamp_ms=base_time)
        candles_15m = make_candles(60, timeframe="15m", price_step=10.0, interval_ms=900_000, base_timestamp_ms=base_time)
        candles_1h = make_candles(60, timeframe="1h", price_step=20.0, interval_ms=3_600_000, base_timestamp_ms=base_time)
        candles_4h = make_candles(60, timeframe="4h", price_step=40.0, interval_ms=14_400_000, base_timestamp_ms=base_time)

        tf_map = {
            "5m": candles_5m,
            "15m": candles_15m,
            "1h": candles_1h,
            "4h": candles_4h,
        }

        analyzer = MultiTimeframeAnalyzer()
        evidence = analyzer.evaluate(
            "ETHUSDT",
            SIGNAL_BUY,
            "5m",
            multi_timeframe_candles=tf_map,
        )

        assert evidence.is_aligned is True
        assert evidence.alignment_score >= 0.75
        assert evidence.status == "ALIGNED"
        assert len(evidence.aligned_timeframes) >= 3
        assert len(evidence.conflicting_timeframes) == 0

    def test_conflicting_timeframes_detected(self) -> None:
        """Verify conflict detected when higher timeframes are bearish while primary is bullish."""
        base_time = 1_700_000_000_000
        candles_5m = make_candles(60, timeframe="5m", price_step=5.0, base_timestamp_ms=base_time)
        # Bearish higher timeframes
        candles_15m = make_candles(60, timeframe="15m", price_step=-5.0, interval_ms=900_000, base_timestamp_ms=base_time)
        candles_1h = make_candles(60, timeframe="1h", price_step=-20.0, interval_ms=3_600_000, base_timestamp_ms=base_time)
        candles_4h = make_candles(60, timeframe="4h", price_step=-40.0, interval_ms=14_400_000, base_timestamp_ms=base_time)

        tf_map = {
            "5m": candles_5m,
            "15m": candles_15m,
            "1h": candles_1h,
            "4h": candles_4h,
        }

        analyzer = MultiTimeframeAnalyzer()
        evidence = analyzer.evaluate(
            "ETHUSDT",
            SIGNAL_BUY,
            "5m",
            multi_timeframe_candles=tf_map,
        )

        assert evidence.is_aligned is False
        assert evidence.status == "CONFLICTING"
        assert len(evidence.conflicting_timeframes) > 0

    def test_missing_timeframe_produces_explicit_unavailable_state(self) -> None:
        """Verify missing timeframes are recorded explicitly in unavailable_timeframes."""
        candles_5m = make_candles(60, timeframe="5m")
        # Only 5m is available, others missing
        tf_map = {"5m": candles_5m}

        analyzer = MultiTimeframeAnalyzer()
        evidence = analyzer.evaluate(
            "ETHUSDT",
            SIGNAL_BUY,
            "5m",
            multi_timeframe_candles=tf_map,
        )

        assert "15m" in evidence.unavailable_timeframes
        assert "1h" in evidence.unavailable_timeframes
        assert "4h" in evidence.unavailable_timeframes

    def test_lookahead_safeguard_filters_future_candles(self) -> None:
        """Verify candles closing after reference_time_ms are discarded to prevent lookahead."""
        base_time = 1_700_000_000_000
        candles = make_candles(60, timeframe="5m", base_timestamp_ms=base_time)
        ref_time = candles[29].close_time  # 30th candle

        analyzer = MultiTimeframeAnalyzer(min_candles=20)
        analysis = analyzer.analyze_single_timeframe(candles, reference_time_ms=ref_time)

        assert analysis is not None
        assert analysis.latest_close == candles[29].close_price


# ==============================================================================
# 2. Volume Analysis Tests
# ==============================================================================

class TestVolumeAnalysis:
    """Tests for VolumeAnalyzer and VolumeEvidence."""

    def test_volume_expansion_detected(self) -> None:
        """Verify volume expansion when current candle volume exceeds 1.2x 20-period baseline."""
        candles = make_candles(30, volume=100.0)
        # 31st candle has 180.0 volume (1.8x baseline)
        c_last = Candle(
            symbol="ETHUSDT",
            timeframe="5m",
            open_time=candles[-1].close_time + 1,
            open_price=candles[-1].close_price,
            high_price=candles[-1].close_price + 10.0,
            low_price=candles[-1].close_price,
            close_price=candles[-1].close_price + 8.0,
            volume=180.0,
            close_time=candles[-1].close_time + 300_000,
            is_closed=True,
        )
        candles.append(c_last)

        analyzer = VolumeAnalyzer()
        evidence = analyzer.analyze_volume(candles, SIGNAL_BUY)

        assert evidence.is_volume_expansion is True
        assert evidence.relative_volume == pytest.approx(1.8, rel=1e-2)
        assert evidence.is_volume_deficient is False

    def test_volume_deficiency_detected(self) -> None:
        """Verify volume deficiency when current candle volume is below 0.6x baseline."""
        candles = make_candles(30, volume=100.0)
        # 31st candle has 40.0 volume (0.4x baseline)
        c_last = Candle(
            symbol="ETHUSDT",
            timeframe="5m",
            open_time=candles[-1].close_time + 1,
            open_price=candles[-1].close_price,
            high_price=candles[-1].close_price + 2.0,
            low_price=candles[-1].close_price - 1.0,
            close_price=candles[-1].close_price + 1.0,
            volume=40.0,
            close_time=candles[-1].close_time + 300_000,
            is_closed=True,
        )
        candles.append(c_last)

        analyzer = VolumeAnalyzer()
        evidence = analyzer.analyze_volume(candles, SIGNAL_BUY)

        assert evidence.is_volume_deficient is True
        assert evidence.is_volume_expansion is False
        assert evidence.relative_volume == pytest.approx(0.4, rel=1e-2)

    def test_climax_volume_spike_detected(self) -> None:
        """Verify abnormal climax spike flagged when volume >= 3.5x baseline."""
        candles = make_candles(30, volume=100.0)
        c_last = Candle(
            symbol="ETHUSDT",
            timeframe="5m",
            open_time=candles[-1].close_time + 1,
            open_price=candles[-1].close_price,
            high_price=candles[-1].close_price + 20.0,
            low_price=candles[-1].close_price,
            close_price=candles[-1].close_price + 15.0,
            volume=400.0,
            close_time=candles[-1].close_time + 300_000,
            is_closed=True,
        )
        candles.append(c_last)

        analyzer = VolumeAnalyzer()
        evidence = analyzer.analyze_volume(candles, SIGNAL_BUY)

        assert evidence.is_climax_volume is True
        assert evidence.relative_volume == pytest.approx(4.0, rel=1e-2)

    def test_zero_or_insufficient_volume_handled_safely(self) -> None:
        """Verify zero or insufficient volume series returns UNAVAILABLE without dividing by zero."""
        candles = make_candles(5, volume=0.0)

        analyzer = VolumeAnalyzer()
        evidence = analyzer.analyze_volume(candles, SIGNAL_BUY)

        assert evidence.status == "UNAVAILABLE"
        assert evidence.relative_volume == 0.0


# ==============================================================================
# 3. Market Context (BTC Benchmark) Tests
# ==============================================================================

class TestMarketContextAnalysis:
    """Tests for MarketContextAnalyzer and MarketContextEvidence."""

    def test_btc_self_reference_avoids_circular_dependency(self) -> None:
        """Verify BTC self-reference returns SELF_REFERENCE without calling exchange or recursing."""
        mock_client = MagicMock(spec=CandlestickClient)
        analyzer = MarketContextAnalyzer(mock_client)

        evidence = analyzer.evaluate_context(
            "BTCUSDT",
            SIGNAL_BUY,
            "5m",
        )

        assert evidence.is_self_reference is True
        assert evidence.status == "SELF_REFERENCE"
        assert evidence.supports_signal is True
        assert evidence.is_conflicting is False
        # Must NOT fetch BTC candles when evaluating BTC itself
        assert mock_client.get_candles.call_count == 0

    def test_btc_bullish_trend_supports_candidate_buy(self) -> None:
        """Verify bullish BTC trend supports candidate BUY signal."""
        btc_candles = make_candles(60, symbol="BTCUSDT", price_step=50.0)
        eth_candles = make_candles(60, symbol="ETHUSDT", price_step=5.0)

        analyzer = MarketContextAnalyzer()
        evidence = analyzer.evaluate_context(
            "ETHUSDT",
            SIGNAL_BUY,
            "5m",
            candidate_candles=eth_candles,
            btc_candles=btc_candles,
            reference_time_ms=btc_candles[-1].close_time,
        )

        assert evidence.supports_signal is True
        assert evidence.is_conflicting is False
        assert evidence.btc_regime == "BULLISH"

    def test_btc_bearish_trend_conflicts_with_candidate_buy(self) -> None:
        """Verify bearish BTC trend conflicts with candidate BUY signal."""
        btc_candles = make_candles(60, symbol="BTCUSDT", price_step=-50.0)
        eth_candles = make_candles(60, symbol="ETHUSDT", price_step=5.0)

        analyzer = MarketContextAnalyzer()
        evidence = analyzer.evaluate_context(
            "ETHUSDT",
            SIGNAL_BUY,
            "5m",
            candidate_candles=eth_candles,
            btc_candles=btc_candles,
            reference_time_ms=btc_candles[-1].close_time,
        )

        assert evidence.supports_signal is False
        assert evidence.is_conflicting is True
        assert evidence.btc_regime == "BEARISH"

    def test_missing_btc_data_handled_conservatively(self) -> None:
        """Verify missing BTC data produces UNAVAILABLE status without raising exceptions."""
        analyzer = MarketContextAnalyzer(candlestick_client=None)
        evidence = analyzer.evaluate_context(
            "SOLUSDT",
            SIGNAL_BUY,
            "5m",
            btc_candles=(),
        )

        assert evidence.status == "UNAVAILABLE"
        assert evidence.supports_signal is False
        assert evidence.is_conflicting is False


# ==============================================================================
# 4. Verified Coin-Specific News Tests
# ==============================================================================

class TestNewsSentimentAnalysis:
    """Tests for NewsSentimentAnalyzer, MockNewsProvider, and PublicCryptoNewsProvider."""

    def test_positive_news_supports_buy_signal(self) -> None:
        """Verify positive news item supports BUY signal."""
        provider = MockNewsProvider()
        now_ms = int(time.time() * 1000)
        provider.set_articles("SOL", [
            NewsArticle(
                headline="Solana mainnet upgrade launched successfully with high throughput",
                source="CoinDesk",
                published_time_ms=now_ms - 3_600_000,
                retrieved_time_ms=now_ms,
                url="https://example.com/solana-upgrade",
                coin="SOL",
                directional_interpretation="POSITIVE",
                evidence="Protocol upgrade successfully deployed",
            )
        ])

        analyzer = NewsSentimentAnalyzer(provider)
        evidence = analyzer.evaluate_news("SOLUSDT", SIGNAL_BUY)

        assert evidence.overall_sentiment == "POSITIVE"
        assert evidence.supports_signal is True
        assert evidence.conflicts_with_signal is False

    def test_conflicting_negative_news_conflicts_with_buy(self) -> None:
        """Verify breaking negative news conflicts with BUY signal."""
        provider = MockNewsProvider()
        now_ms = int(time.time() * 1000)
        provider.set_articles("ETH", [
            NewsArticle(
                headline="Major exploit detected in Ethereum smart contract bridge protocol",
                source="TheBlock",
                published_time_ms=now_ms - 1_800_000,
                retrieved_time_ms=now_ms,
                url="https://example.com/eth-exploit",
                coin="ETH",
                directional_interpretation="NEGATIVE",
                evidence="Exploit / hack reported",
            )
        ])

        analyzer = NewsSentimentAnalyzer(provider)
        evidence = analyzer.evaluate_news("ETHUSDT", SIGNAL_BUY)

        assert evidence.overall_sentiment == "NEGATIVE"
        assert evidence.supports_signal is False
        assert evidence.conflicts_with_signal is True

    def test_stale_news_is_rejected(self) -> None:
        """Verify news older than max_age_seconds is filtered out."""
        provider = MockNewsProvider()
        now_ms = int(time.time() * 1000)
        # Article from 72 hours ago
        stale_time_ms = now_ms - (72 * 3600 * 1000)
        provider.set_articles("BTC", [
            NewsArticle(
                headline="Old news headline from 3 days ago",
                source="CoinTelegraph",
                published_time_ms=stale_time_ms,
                retrieved_time_ms=now_ms,
                url="https://example.com/old-news",
                coin="BTC",
                directional_interpretation="POSITIVE",
                evidence="Old news",
            )
        ])

        analyzer = NewsSentimentAnalyzer(provider, max_age_hours=24.0)
        evidence = analyzer.evaluate_news("BTCUSDT", SIGNAL_BUY)

        assert evidence.article_count == 0
        assert evidence.overall_sentiment in ("NEUTRAL", "UNAVAILABLE")

    def test_duplicate_syndicated_headlines_are_deduplicated(self) -> None:
        """Verify syndicated identical headlines are deduplicated."""
        provider = MockNewsProvider()
        now_ms = int(time.time() * 1000)
        headline = "Ethereum ETF experiences record daily inflows"
        provider.set_articles("ETH", [
            NewsArticle(
                headline=headline,
                source="Source A",
                published_time_ms=now_ms - 1000,
                retrieved_time_ms=now_ms,
                url="https://example.com/1",
                coin="ETH",
                directional_interpretation="POSITIVE",
                evidence="Inflows",
            ),
            NewsArticle(
                headline=headline,  # Duplicate
                source="Source B",
                published_time_ms=now_ms - 500,
                retrieved_time_ms=now_ms,
                url="https://example.com/2",
                coin="ETH",
                directional_interpretation="POSITIVE",
                evidence="Inflows",
            ),
        ])

        analyzer = NewsSentimentAnalyzer(provider)
        evidence = analyzer.evaluate_news("ETHUSDT", SIGNAL_BUY)

        assert evidence.article_count == 1

    def test_provider_error_fails_gracefully_to_unavailable(self) -> None:
        """Verify network errors in news provider result in UNAVAILABLE without crashing."""
        provider = MockNewsProvider(should_fail=True)
        analyzer = NewsSentimentAnalyzer(provider)

        evidence = analyzer.evaluate_news("BTCUSDT", SIGNAL_BUY)

        assert evidence.overall_sentiment == "UNAVAILABLE"
        assert evidence.article_count == 0


# ==============================================================================
# 5. Multi-Factor Evidence Aggregation & Decision Policy Tests
# ==============================================================================

class TestMultiFactorEngineDecisionPolicy:
    """Tests for MultiFactorEngine confluence aggregation and approval rules."""

    def test_all_factors_aligned_approves_buy(self) -> None:
        """Verify BUY is approved when technical, volume, BTC, and news all align."""
        base_time = 1_700_000_000_000
        candles_5m = make_candles(60, symbol="ETHUSDT", timeframe="5m", price_step=5.0, volume=150.0, base_timestamp_ms=base_time)
        candles_15m = make_candles(60, symbol="ETHUSDT", timeframe="15m", price_step=10.0, base_timestamp_ms=base_time)
        candles_1h = make_candles(60, symbol="ETHUSDT", timeframe="1h", price_step=20.0, base_timestamp_ms=base_time)
        candles_4h = make_candles(60, symbol="ETHUSDT", timeframe="4h", price_step=40.0, base_timestamp_ms=base_time)
        btc_candles = make_candles(60, symbol="BTCUSDT", price_step=50.0, base_timestamp_ms=base_time)

        tf_map = {"5m": candles_5m, "15m": candles_15m, "1h": candles_1h, "4h": candles_4h}

        mock_provider = MockNewsProvider()
        mock_provider.set_articles("ETH", [
            NewsArticle(
                headline="Ethereum Layer 2 adoption hits new record high with network growth",
                source="CoinDesk",
                published_time_ms=base_time,
                retrieved_time_ms=base_time + 1000,
                url="https://example.com/eth",
                coin="ETH",
                directional_interpretation="POSITIVE",
                evidence="Adoption high",
            )
        ])

        engine = MultiFactorEngine(
            news_analyzer=NewsSentimentAnalyzer(mock_provider),
        )

        result = engine.evaluate(
            "ETHUSDT",
            SIGNAL_BUY,
            "5m",
            candles_5m,
            multi_timeframe_candles=tf_map,
            btc_candles=btc_candles,
            reference_time_ms=candles_5m[-1].close_time,
        )

        assert result.final_decision == DECISION_BUY
        assert result.is_approved is True
        assert result.evidence_score >= 60.0
        assert len(result.rejection_reasons) == 0

    def test_conflicting_higher_timeframe_rejects_to_no_trade(self) -> None:
        """Verify setup is rejected to NO_TRADE when higher timeframe conflicts."""
        base_time = 1_700_000_000_000
        candles_5m = make_candles(60, timeframe="5m", price_step=5.0, base_timestamp_ms=base_time)
        # Bearish higher timeframes
        candles_15m = make_candles(60, timeframe="15m", price_step=-10.0, base_timestamp_ms=base_time)
        candles_1h = make_candles(60, timeframe="1h", price_step=-20.0, base_timestamp_ms=base_time)
        candles_4h = make_candles(60, timeframe="4h", price_step=-40.0, base_timestamp_ms=base_time)

        tf_map = {"5m": candles_5m, "15m": candles_15m, "1h": candles_1h, "4h": candles_4h}

        engine = MultiFactorEngine()
        result = engine.evaluate(
            "ETHUSDT",
            SIGNAL_BUY,
            "5m",
            candles_5m,
            multi_timeframe_candles=tf_map,
        )

        assert result.final_decision == DECISION_NO_TRADE
        assert result.is_approved is False
        assert any("conflicts with BUY" in r for r in result.rejection_reasons)
        assert "multi_timeframe" in result.conflicting_factors

    def test_volume_deficiency_rejects_to_no_trade(self) -> None:
        """Verify setup is rejected to NO_TRADE when volume is deficient."""
        base_time = 1_700_000_000_000
        candles_5m = make_candles(30, timeframe="5m", volume=100.0, base_timestamp_ms=base_time)
        # Last candle has only 20 volume (0.2x baseline)
        c_last = Candle(
            symbol="ETHUSDT",
            timeframe="5m",
            open_time=candles_5m[-1].close_time + 1,
            open_price=candles_5m[-1].close_price,
            high_price=candles_5m[-1].close_price + 5.0,
            low_price=candles_5m[-1].close_price,
            close_price=candles_5m[-1].close_price + 4.0,
            volume=20.0,
            close_time=candles_5m[-1].close_time + 300_000,
            is_closed=True,
        )
        candles_5m.append(c_last)

        engine = MultiFactorEngine()
        result = engine.evaluate(
            "ETHUSDT",
            SIGNAL_BUY,
            "5m",
            candles_5m,
        )

        assert result.final_decision == DECISION_NO_TRADE
        assert result.is_approved is False
        assert any("Volume is deficient" in r for r in result.rejection_reasons)
        assert "volume_deficient" in result.conflicting_factors

    def test_conflicting_btc_macro_rejects_to_no_trade(self) -> None:
        """Verify candidate BUY is rejected to NO_TRADE when BTC is in a strong downtrend."""
        base_time = 1_700_000_000_000
        candles_5m = make_candles(60, symbol="SOLUSDT", price_step=5.0, volume=150.0, base_timestamp_ms=base_time)
        btc_candles = make_candles(60, symbol="BTCUSDT", price_step=-50.0, base_timestamp_ms=base_time)

        tf_map = {
            "5m": candles_5m,
            "15m": make_candles(60, symbol="SOLUSDT", price_step=5.0, base_timestamp_ms=base_time),
            "1h": make_candles(60, symbol="SOLUSDT", price_step=5.0, base_timestamp_ms=base_time),
            "4h": make_candles(60, symbol="SOLUSDT", price_step=5.0, base_timestamp_ms=base_time),
        }

        engine = MultiFactorEngine()
        result = engine.evaluate(
            "SOLUSDT",
            SIGNAL_BUY,
            "5m",
            candles_5m,
            multi_timeframe_candles=tf_map,
            btc_candles=btc_candles,
            reference_time_ms=candles_5m[-1].close_time,
        )

        assert result.final_decision == DECISION_NO_TRADE
        assert result.is_approved is False
        assert any("Macro crypto context conflicts" in r for r in result.rejection_reasons)
        assert "btc_context" in result.conflicting_factors

    def test_missing_news_does_not_block_technically_sound_trade(self) -> None:
        """Verify unavailable news is handled conservatively without blocking valid technical setup."""
        base_time = 1_700_000_000_000
        candles = make_candles(60, symbol="BTCUSDT", price_step=10.0, volume=150.0, base_timestamp_ms=base_time)
        tf_map = {
            "5m": candles,
            "15m": candles,
            "1h": candles,
            "4h": candles,
        }

        # Empty news provider
        empty_provider = MockNewsProvider()
        engine = MultiFactorEngine(
            news_analyzer=NewsSentimentAnalyzer(empty_provider),
            policy=MultiFactorPolicy(allow_missing_news=True),
        )

        result = engine.evaluate(
            "BTCUSDT",
            SIGNAL_BUY,
            "5m",
            candles,
            multi_timeframe_candles=tf_map,
            reference_time_ms=candles[-1].close_time,
        )

        assert result.news_evidence.overall_sentiment in ("NEUTRAL", "UNAVAILABLE")
        assert result.is_approved is True
        assert result.final_decision == DECISION_BUY

    def test_hold_signal_always_returns_no_trade(self) -> None:
        """Verify baseline HOLD signal generates NO_TRADE without computing setup."""
        candles = make_candles(60)
        engine = MultiFactorEngine()
        result = engine.evaluate(
            "ETHUSDT",
            SIGNAL_HOLD,
            "5m",
            candles,
        )

        assert result.final_decision == DECISION_NO_TRADE
        assert result.is_approved is False


# ==============================================================================
# 6. Telegram /signal Command Multi-Factor Integration Tests
# ==============================================================================

class TestTelegramSignalMultiFactorIntegration:
    """Tests verifying /signal command output with multi-factor engine."""

    def test_signal_command_renders_multi_factor_confluence_block(self) -> None:
        """Verify /signal displays the Multi-Factor Confluence details and evidence score."""
        candles = make_candles(60, symbol="BTCUSDT", price_step=10.0, volume=150.0)
        mock_client = MagicMock(spec=CandlestickClient)
        mock_client.get_candles.return_value = candles

        mock_disc = MagicMock(spec=MarketDiscoveryService)
        mock_disc.resolve_symbol.return_value = ("BTCUSDT", ("BTCUSDT",))
        mock_disc.get_market_metadata.return_value = MarketMetadata(
            symbol="BTCUSDT",
            status="TRADING",
            base_asset="BTC",
            quote_asset="USDT",
            is_spot_trading_allowed=True,
            quote_volume_24h=500_000_000.0,
            last_price=65000.0,
            tick_size=0.01,
            price_precision=2,
        )

        mock_engine = MagicMock(spec=SignalEngine)
        mock_engine.generate_signal.return_value = TradingSignal(
            symbol="BTCUSDT",
            timeframe="5m",
            timestamp=candles[-1].close_time,
            signal=SIGNAL_BUY,
            rationale="Trend momentum confirmed.",
            indicators={
                "latest_close": 65000.0,
                "atr": 500.0,
                "rsi": 62.0,
                "trend_regime": "BULLISH",
            },
        )

        ctx = TelegramCommandContext(
            candlestick_client=mock_client,
            discovery_service=mock_disc,
            signal_engine=mock_engine,
        )
        handler = TelegramCommandHandler(context=ctx)
        resp = handler.handle_command("/signal BTC")

        assert "On-Demand Signal" in resp
        assert "Final Decision:" in resp
        assert "Evidence Score:" in resp
        assert "Multi-Factor Confluence:" in resp
        assert "Technical (MTF):" in resp
        assert "Volume Dynamics:" in resp
        assert "Market Context:" in resp
        assert "News Sentiment:" in resp

    def test_rejected_signal_does_not_fabricate_trade_setup_levels(self) -> None:
        """Verify /signal on a multi-factor rejected candidate displays NO TRADE without entry/SL/TP levels."""
        candles = make_candles(60, symbol="ETHUSDT", price_step=5.0, volume=10.0)  # Deficient volume
        mock_client = MagicMock(spec=CandlestickClient)
        mock_client.get_candles.return_value = candles

        mock_disc = MagicMock(spec=MarketDiscoveryService)
        mock_disc.resolve_symbol.return_value = ("ETHUSDT", ("ETHUSDT",))
        mock_disc.get_market_metadata.return_value = MarketMetadata(
            symbol="ETHUSDT",
            status="TRADING",
            base_asset="ETH",
            quote_asset="USDT",
            is_spot_trading_allowed=True,
            quote_volume_24h=100_000_000.0,
            last_price=3000.0,
        )

        # Baseline engine generates BUY
        mock_engine = MagicMock(spec=SignalEngine)
        mock_engine.generate_signal.return_value = TradingSignal(
            symbol="ETHUSDT",
            timeframe="5m",
            timestamp=candles[-1].close_time,
            signal=SIGNAL_BUY,
            rationale="Short-term moving average cross.",
            indicators={
                "latest_close": 3000.0,
                "atr": 30.0,
                "rsi": 58.0,
                "trend_regime": "BULLISH",
            },
        )

        # Configured policy strictly requiring volume confirmation
        strict_policy = MultiFactorPolicy(require_volume_confirmation=True, min_evidence_score=70.0)
        # Higher timeframes bearish to force rejection
        htf_candles = make_candles(60, symbol="ETHUSDT", price_step=-10.0)
        tf_map = {"5m": candles, "15m": htf_candles, "1h": htf_candles, "4h": htf_candles}

        mf_engine = MultiFactorEngine(policy=strict_policy)
        ctx = TelegramCommandContext(
            candlestick_client=mock_client,
            discovery_service=mock_disc,
            signal_engine=mock_engine,
            multi_factor_engine=mf_engine,
        )
        handler = TelegramCommandHandler(context=ctx)
        resp = handler.handle_command("/signal ETH")

        assert "Final Decision:     [NO_TRADE]" in resp
        assert "Trade Setup Plan:" in resp
        assert "NO TRADE" in resp
        # Crucial invariant: Must NOT fabricate trade plan levels when rejected!
        assert "Reference Entry:" not in resp
        assert "Stop Loss:" not in resp
        assert "Take Profit 1 (1R):" not in resp


# ==============================================================================
# 7. Lookahead Prevention, Resilience & Provider Caching Tests
# ==============================================================================

class TestLookaheadAndResilience:
    """Verify absence of lookahead bias and robust provider resilience."""

    def test_higher_timeframe_future_candles_excluded(self) -> None:
        """Verify candles closing strictly after reference timestamp are excluded."""
        base_time = 1_700_000_000_000
        # 15m candles starting 40 periods earlier so 35 closed before ref_time
        candles_15m = make_candles(
            60,
            timeframe="15m",
            interval_ms=900_000,
            base_timestamp_ms=base_time - (40 * 900_000),
        )
        ref_time = candles_15m[35].close_time

        analyzer = MultiTimeframeAnalyzer(min_candles=20)
        res = analyzer.analyze_single_timeframe(candles_15m, reference_time_ms=ref_time)

        assert res is not None
        assert res.candle_close_time <= ref_time

    def test_news_articles_in_future_are_rejected(self) -> None:
        """Verify future news timestamps (clock skew or spoofing) are rejected."""
        provider = MockNewsProvider()
        now_ms = int(time.time() * 1000)
        # Article with timestamp 1 hour into the future
        future_time = now_ms + 3_600_000
        provider.set_articles([
            NewsArticle(
                headline="Future announcement not yet published",
                source="FutureSource",
                published_time_ms=future_time,
                retrieved_time_ms=now_ms,
                url="https://example.com/future",
                coin="BTC",
                directional_interpretation="POSITIVE",
                evidence="Future",
            )
        ])

        analyzer = NewsSentimentAnalyzer(provider)
        evidence = analyzer.evaluate_news("BTCUSDT", SIGNAL_BUY)

        # Future news must not be treated as confirmed current news
        assert evidence.article_count == 0

    def test_evidence_score_limitations_and_labeling(self) -> None:
        """Verify evidence score is documented strictly as an empirical metric and bounded [0, 100]."""
        candles = make_candles(60)
        engine = MultiFactorEngine()
        result = engine.evaluate("ETHUSDT", SIGNAL_BUY, "5m", candles)

        assert 0.0 <= result.evidence_score <= 100.0
        # Check provenance documentation
        assert "policy" in result.provenance
        assert "min_evidence_score" in result.provenance["policy"]

    def test_public_news_provider_caching(self) -> None:
        """Verify PublicCryptoNewsProvider caches responses to avoid repeated network requests."""
        mock_session = MagicMock()
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "Data": [
                {
                    "title": "Bitcoin network hash rate sets new record high",
                    "published_on": int(time.time()),
                    "url": "https://example.com/btc-hash",
                    "source": "CoinDesk",
                    "categories": "BTC|Mining",
                    "body": "Hash rate increased significantly.",
                }
            ]
        }
        mock_session.get.return_value = mock_response

        provider = PublicCryptoNewsProvider(session=mock_session, cache_ttl_seconds=60.0)
        # First call fetches via session
        articles_1 = provider.fetch_news("BTCUSDT", "BTC")
        assert len(articles_1) == 1
        assert mock_session.get.call_count == 1

        # Second call uses in-memory cache without hitting network
        articles_2 = provider.fetch_news("BTCUSDT", "BTC")
        assert len(articles_2) == 1
        assert mock_session.get.call_count == 1


# ==============================================================================
# 8. Scanner Runner Multi-Factor Integration Tests
# ==============================================================================

class TestScannerRunnerMultiFactorIntegration:
    """Verify ScannerRunner filters candidate signals through MultiFactorEngine."""

    def test_scanner_runner_evaluates_multi_factor_before_dispatch(self) -> None:
        """Verify ScannerRunner with MultiFactorEngine dispatches only approved signals."""
        from src.scanner import MarketScanner, ScannerAlert, ScannerConfig
        from src.scanner_runner import ScannerRunner

        # Setup mock scanner producing 1 candidate alert
        mock_scanner = MagicMock(spec=MarketScanner)
        mock_scanner.config = ScannerConfig(
            symbols=("ETHUSDT",),
            timeframe="5m",
            poll_interval_seconds=10.0,
            candle_limit=100,
            alert_on_signals=(SIGNAL_BUY,),
        )
        from types import MappingProxyType
        sample_alert = ScannerAlert(
            symbol="ETHUSDT",
            timeframe="5m",
            candle_close_time=1700000000000,
            signal=SIGNAL_BUY,
            rationale="Test buy",
            trend_regime="BULLISH",
            latest_close=3000.0,
            indicators=MappingProxyType({"rsi": 60.0, "atr": 20.0}),
            generated_at=1700000000000,
            alert_id="ETHUSDT_5m_BUY_1700000000000",
        )
        mock_scanner.scan_once.return_value = [sample_alert]

        # Setup mock multi-factor engine that rejects candidate
        mock_mf_engine = MagicMock(spec=MultiFactorEngine)
        rejected_result = MultiFactorAnalysisResult(
            symbol="ETHUSDT",
            timeframe="5m",
            baseline_signal=SIGNAL_BUY,
            final_decision=DECISION_NO_TRADE,
            is_approved=False,
            evidence_score=40.0,
            approval_reason="",
            rejection_reasons=("Volume is deficient; lacks conviction.",),
            conflicting_factors=("volume_deficient",),
            technical_evidence=TechnicalEvidence(
                symbol="ETHUSDT",
                primary_timeframe="5m",
                timeframe_analyses={},
                alignment_score=0.5,
                is_aligned=False,
                supporting_timeframes=("5m",),
                conflicting_timeframes=("1h",),
                unavailable_timeframes=(),
                breakout_detected=False,
                status="CONFLICTING",
                summary="Conflicting",
            ),
            volume_evidence=VolumeEvidence(
                symbol="ETHUSDT",
                timeframe="5m",
                current_volume=20.0,
                baseline_volume=100.0,
                relative_volume=0.2,
                is_volume_expansion=False,
                is_breakout_supported=False,
                is_volume_deficient=True,
                is_climax_volume=False,
                volume_trend="DECLINING",
                liquidity_24h_quote=None,
                status="DEFICIENT",
                summary="Volume deficient",
            ),
            market_context_evidence=MarketContextEvidence(
                candidate_symbol="ETHUSDT",
                btc_symbol="BTCUSDT",
                btc_regime="BULLISH",
                btc_rsi=55.0,
                btc_macd_hist=10.0,
                btc_close=60000.0,
                supports_signal=True,
                is_conflicting=False,
                is_self_reference=False,
                relative_strength_vs_btc=0.0,
                status="SUPPORTIVE",
                summary="BTC supportive",
            ),
            news_evidence=NewsEvidence(
                symbol="ETHUSDT",
                articles=(),
                overall_sentiment="UNAVAILABLE",
                supports_signal=False,
                conflicts_with_signal=False,
                provider_status="EMPTY",
                most_recent_pub_time=None,
                summary="News unavailable",
            ),
            timestamp_ms=1700000000000,
            provenance={"engine": "MultiFactorEngine"},
        )
        mock_mf_engine.evaluate.return_value = rejected_result

        dispatched_alerts = []
        mock_output = MagicMock()

        runner = ScannerRunner(
            scanner=mock_scanner,
            output_fn=mock_output,
            on_alert_fn=lambda a: dispatched_alerts.append(a),
            multi_factor_engine=mock_mf_engine,
        )

        runner.run(max_iterations=1)

        # Rejected signal must NOT be dispatched to on_alert_fn or output as active alert
        assert len(dispatched_alerts) == 0
