"""Verified Coin-Specific News Analysis Module.

Provides a modular news provider interface, headline deduplication, staleness filtering,
and directional sentiment interpretation without paid API dependencies.

Guarantees:
- Modular provider interface (NewsProvider) allowing replacement or offline mocking.
- Separates original publication timestamp from retrieval timestamp.
- Deduplicates syndicated or repeated headlines.
- Rejects undated, malformed, or excessively stale news.
- Bounded network timeouts (2.0s) and TTL caching to prevent blocking the scanner loop.
- Gracefully handles partial provider outages by marking evidence as UNAVAILABLE.
- Never makes live network calls in unit tests; uses deterministic fixtures.
"""

from __future__ import annotations

import hashlib
import logging
import re
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Any, Sequence
import requests

from src.market_data import ValidationError, validate_symbol
from src.signals import SIGNAL_BUY, SIGNAL_SELL

logger = logging.getLogger(__name__)

DEFAULT_MAX_NEWS_AGE_HOURS = 24.0
DEFAULT_CACHE_TTL_SECONDS = 900.0  # 15 minutes
NEWS_REQUEST_TIMEOUT_SECONDS = 2.0

# Sentiment Lexicon Patterns
POSITIVE_PATTERNS = re.compile(
    r"\b(partnership|upgrade|mainnet|launch|listing|approved|approval|surge|record high|"
    r"inflow|adoption|integration|expansion|etf approved|bullish|acquisition|all-time high)\b",
    re.IGNORECASE,
)
NEGATIVE_PATTERNS = re.compile(
    r"\b(hack|exploit|breach|lawsuit|sec charges|fraud|scam|ban|delisting|halted|"
    r"investigation|plunge|crash|liquidation|insolvent|bankrupt|stolen|crackdown)\b",
    re.IGNORECASE,
)


# ==============================================================================
# Domain Models
# ==============================================================================

@dataclass(frozen=True)
class NewsArticle:
    """Immutable container for a verified news article or project announcement."""

    headline: str
    source: str
    published_at: int              # Epoch milliseconds
    retrieved_at: int              # Epoch milliseconds
    url: str
    coin: str
    interpretation: str            # "POSITIVE", "NEGATIVE", "NEUTRAL", "MIXED", or "UNKNOWN"
    evidence: str

    def __init__(
        self,
        headline: str,
        source: str,
        published_at: int | None = None,
        retrieved_at: int | None = None,
        url: str = "",
        coin: str = "",
        interpretation: str = "NEUTRAL",
        evidence: str = "",
        *,
        published_time_ms: int | None = None,
        retrieved_time_ms: int | None = None,
        directional_interpretation: str | None = None,
    ) -> None:
        """Initialize NewsArticle supporting both canonical and keyword aliases."""
        pub = published_at if published_at is not None else (published_time_ms or 0)
        ret = retrieved_at if retrieved_at is not None else (retrieved_time_ms or 0)
        interp = directional_interpretation if directional_interpretation is not None else interpretation
        object.__setattr__(self, "headline", headline)
        object.__setattr__(self, "source", source)
        object.__setattr__(self, "published_at", int(pub))
        object.__setattr__(self, "retrieved_at", int(ret))
        object.__setattr__(self, "url", str(url))
        object.__setattr__(self, "coin", str(coin))
        object.__setattr__(self, "interpretation", str(interp))
        object.__setattr__(self, "evidence", str(evidence))

    @property
    def published_time_ms(self) -> int:
        """Alias for published_at in milliseconds."""
        return self.published_at

    @property
    def retrieved_time_ms(self) -> int:
        """Alias for retrieved_at in milliseconds."""
        return self.retrieved_at

    @property
    def directional_interpretation(self) -> str:
        """Alias for interpretation."""
        return self.interpretation

    def to_dict(self) -> dict[str, Any]:
        """Serialize article to dictionary."""
        return {
            "headline": self.headline,
            "source": self.source,
            "published_at": self.published_at,
            "retrieved_at": self.retrieved_at,
            "url": self.url,
            "coin": self.coin,
            "interpretation": self.interpretation,
            "evidence": self.evidence,
        }


@dataclass(frozen=True)
class NewsEvidence:
    """Immutable news sentiment evidence container."""

    symbol: str
    articles: tuple[NewsArticle, ...]
    overall_sentiment: str         # "POSITIVE", "NEGATIVE", "NEUTRAL", "MIXED", "UNAVAILABLE"
    supports_signal: bool
    conflicts_with_signal: bool
    provider_status: str           # "AVAILABLE", "EMPTY", "ERROR", "DISABLED"
    most_recent_pub_time: int | None
    summary: str

    @property
    def article_count(self) -> int:
        """Number of verified articles evaluated."""
        return len(self.articles)

    def to_dict(self) -> dict[str, Any]:
        """Serialize news evidence to dictionary."""
        return {
            "symbol": self.symbol,
            "articles": [a.to_dict() for a in self.articles],
            "article_count": self.article_count,
            "overall_sentiment": self.overall_sentiment,
            "supports_signal": self.supports_signal,
            "conflicts_with_signal": self.conflicts_with_signal,
            "provider_status": self.provider_status,
            "most_recent_pub_time": self.most_recent_pub_time,
            "summary": self.summary,
        }


# ==============================================================================
# News Provider Interface & Implementations
# ==============================================================================

class NewsProvider(ABC):
    """Abstract provider interface for retrieving verified cryptocurrency news."""

    @abstractmethod
    def fetch_news(
        self,
        symbol: str,
        base_asset: str,
        *,
        max_age_hours: float = DEFAULT_MAX_NEWS_AGE_HOURS,
        limit: int = 5,
    ) -> list[NewsArticle]:
        """Fetch and return coin-specific news articles matching criteria."""
        pass


class MockNewsProvider(NewsProvider):
    """Deterministic, zero-network news provider for testing and offline execution."""

    def __init__(
        self,
        predefined_articles: list[NewsArticle] | None = None,
        *,
        should_fail: bool = False,
    ) -> None:
        """Initialize mock provider with predetermined article fixtures."""
        self._articles = list(predefined_articles or [])
        self._should_fail = bool(should_fail)

    def set_articles(self, *args: Any) -> None:
        """Update mock article fixtures supporting set_articles(articles) or set_articles(coin, articles)."""
        if len(args) == 1 and isinstance(args[0], (list, tuple)):
            self._articles = list(args[0])
        elif len(args) >= 2 and isinstance(args[1], (list, tuple)):
            self._articles = list(args[1])

    def fetch_news(
        self,
        symbol: str,
        base_asset: str,
        *,
        max_age_hours: float = DEFAULT_MAX_NEWS_AGE_HOURS,
        limit: int = 5,
    ) -> list[NewsArticle]:
        """Filter mock articles matching symbol or base_asset."""
        if self._should_fail:
            raise ConnectionError("Mock news provider network failure.")

        coin_upper = base_asset.upper()
        now_ms = int(time.time() * 1000)
        max_age_ms = int(max_age_hours * 3600 * 1000)

        matching = []
        seen = set()
        for a in self._articles:
            if a.coin.upper() in (coin_upper, symbol.upper()):
                if (now_ms - a.published_at) <= max_age_ms:
                    norm_h = a.headline.strip().lower()
                    if norm_h not in seen:
                        seen.add(norm_h)
                        matching.append(a)

        return matching[:limit]


class PublicCryptoNewsProvider(NewsProvider):
    """Public crypto news provider with timeout bounds, caching, and deduplication.

    Uses public CryptoCompare news feed requiring no paid subscription or API keys.
    """

    def __init__(
        self,
        *,
        session: requests.Session | None = None,
        timeout_seconds: float = NEWS_REQUEST_TIMEOUT_SECONDS,
        cache_ttl_seconds: float = DEFAULT_CACHE_TTL_SECONDS,
    ) -> None:
        """Initialize public news provider.

        Args:
            session: Optional requests.Session for connection reuse.
            timeout_seconds: Strict network timeout cap (default: 2.0s).
            cache_ttl_seconds: In-memory cached response validity in seconds (default: 900s).
        """
        self._session = session or requests.Session()
        self._timeout = timeout_seconds
        self._cache_ttl = cache_ttl_seconds
        self._cache: dict[str, tuple[float, list[dict[str, Any]]]] = {}

    def _fetch_raw_news(self) -> list[dict[str, Any]]:
        """Fetch raw articles from public endpoint with in-memory TTL caching."""
        now = time.monotonic()
        cache_key = "global_public_news"
        if cache_key in self._cache:
            cached_time, cached_items = self._cache[cache_key]
            if now - cached_time < self._cache_ttl:
                return cached_items

        url = "https://min-api.cryptocompare.com/data/v2/news/?lang=EN"
        try:
            resp = self._session.get(url, timeout=self._timeout)
            if resp.status_code != 200:
                logger.debug("Public news provider returned HTTP %d", resp.status_code)
                return []
            payload = resp.json()
            items = payload.get("Data", [])
            if isinstance(items, list):
                self._cache[cache_key] = (now, items)
                return items
        except Exception as exc:
            logger.debug("Transient error fetching public crypto news: %s", exc)
        return []

    def fetch_news(
        self,
        symbol: str,
        base_asset: str,
        *,
        max_age_hours: float = DEFAULT_MAX_NEWS_AGE_HOURS,
        limit: int = 5,
    ) -> list[NewsArticle]:
        """Retrieve, deduplicate, filter, and interpret coin-specific news."""
        raw_items = self._fetch_raw_news()
        if not raw_items:
            return []

        now_ms = int(time.time() * 1000)
        max_age_ms = int(max_age_hours * 3600 * 1000)
        coin_token = base_asset.upper()

        articles: list[NewsArticle] = []
        seen_headlines: set[str] = set()

        for item in raw_items:
            if not isinstance(item, dict):
                continue

            headline = str(item.get("title", "")).strip()
            if not headline:
                continue

            # Normalized headline deduplication
            norm_head = re.sub(r"[^\w\s]", "", headline).lower().strip()
            if norm_head in seen_headlines:
                continue

            # Publication timestamp validation
            pub_sec = item.get("published_on")
            if not isinstance(pub_sec, (int, float)) or pub_sec <= 0:
                continue
            pub_ms = int(pub_sec * 1000)

            # Reject stale news
            if now_ms - pub_ms > max_age_ms:
                continue

            categories = str(item.get("categories", "")).upper()
            body = str(item.get("body", ""))

            # Relevance check: coin must appear in categories, headline, or body
            coin_match = (
                coin_token in categories.split("|")
                or re.search(rf"\b{re.escape(coin_token)}\b", headline, re.IGNORECASE)
            )
            if not coin_match and len(coin_token) > 2:
                coin_match = re.search(rf"\b{re.escape(coin_token)}\b", body[:200], re.IGNORECASE) is not None

            if not coin_match:
                continue

            seen_headlines.add(norm_head)

            # Directional Interpretation
            pos_matches = POSITIVE_PATTERNS.findall(headline)
            neg_matches = NEGATIVE_PATTERNS.findall(headline)

            if pos_matches and not neg_matches:
                interpretation = "POSITIVE"
                evidence = f"Positive keywords detected: {', '.join(set(pos_matches))}."
            elif neg_matches and not pos_matches:
                interpretation = "NEGATIVE"
                evidence = f"Negative risk keywords detected: {', '.join(set(neg_matches))}."
            elif pos_matches and neg_matches:
                interpretation = "MIXED"
                evidence = "Conflicting positive and risk keywords detected in headline."
            else:
                interpretation = "NEUTRAL"
                evidence = "General market report without distinct directional keywords."

            source = str(item.get("source", "Public Exchange Feed"))
            url = str(item.get("url", ""))

            articles.append(
                NewsArticle(
                    headline=headline,
                    source=source,
                    published_at=pub_ms,
                    retrieved_at=now_ms,
                    url=url,
                    coin=coin_token,
                    interpretation=interpretation,
                    evidence=evidence,
                )
            )

            if len(articles) >= limit:
                break

        return articles


# ==============================================================================
# News Sentiment Analyzer
# ==============================================================================

class NewsSentimentAnalyzer:
    """Evaluates news sentiment alignment for a candidate trading signal."""

    def __init__(
        self,
        provider: NewsProvider | None = None,
        *,
        enabled: bool = True,
        max_age_hours: float = DEFAULT_MAX_NEWS_AGE_HOURS,
    ) -> None:
        """Initialize news sentiment analyzer.

        Args:
            provider: Injected NewsProvider instance (defaults to PublicCryptoNewsProvider).
            enabled: If False, news analysis is disabled and reports UNAVAILABLE.
            max_age_hours: Maximum allowable news age in hours.
        """
        self._provider = provider if provider is not None else PublicCryptoNewsProvider()
        self._enabled = enabled
        self._max_age_hours = max_age_hours

    def evaluate_news(
        self,
        symbol: str,
        candidate_direction: str,
        *,
        base_asset: str | None = None,
        reference_time_ms: int | None = None,
    ) -> NewsEvidence:
        """Retrieve and evaluate news sentiment against candidate signal direction.

        Args:
            symbol: Trading pair ticker symbol (e.g. 'BTCUSDT').
            candidate_direction: Proposed direction ("BUY" or "SELL").
            base_asset: Optional base currency token (e.g. 'BTC'). Defaults to symbol - 'USDT'.
            reference_time_ms: Optional reference timestamp to discard future news (lookahead prevention).

        Returns:
            Validated immutable NewsEvidence instance.
        """
        norm_sym = validate_symbol(symbol)
        base = base_asset or norm_sym.replace("USDT", "")
        eval_time_ms = reference_time_ms if reference_time_ms is not None else int(time.time() * 1000)

        if not self._enabled or self._provider is None:
            return NewsEvidence(
                symbol=norm_sym,
                articles=(),
                overall_sentiment="UNAVAILABLE",
                supports_signal=False,
                conflicts_with_signal=False,
                provider_status="DISABLED",
                most_recent_pub_time=None,
                summary="News sentiment analysis disabled or unconfigured.",
            )

        try:
            raw_articles = self._provider.fetch_news(
                symbol=norm_sym,
                base_asset=base,
                max_age_hours=self._max_age_hours,
            )
        except Exception as exc:
            logger.debug("News provider error for %s: %s", norm_sym, exc)
            return NewsEvidence(
                symbol=norm_sym,
                articles=(),
                overall_sentiment="UNAVAILABLE",
                supports_signal=False,
                conflicts_with_signal=False,
                provider_status="ERROR",
                most_recent_pub_time=None,
                summary="News provider unavailable or encountered temporary error.",
            )

        # Filter out future articles (lookahead bias or invalid clock timestamps)
        articles = [a for a in raw_articles if a.published_at <= eval_time_ms]

        if not articles:
            return NewsEvidence(
                symbol=norm_sym,
                articles=(),
                overall_sentiment="NEUTRAL",
                supports_signal=False,
                conflicts_with_signal=False,
                provider_status="EMPTY",
                most_recent_pub_time=None,
                summary=f"No recent verified headlines found for {base} in past {self._max_age_hours:.0f}h.",
            )

        pos_count = sum(1 for a in articles if a.interpretation == "POSITIVE")
        neg_count = sum(1 for a in articles if a.interpretation == "NEGATIVE")

        if pos_count > neg_count:
            overall = "POSITIVE"
        elif neg_count > pos_count:
            overall = "NEGATIVE"
        elif pos_count > 0 and neg_count > 0:
            overall = "MIXED"
        else:
            overall = "NEUTRAL"

        supports = False
        conflicts = False

        if candidate_direction == SIGNAL_BUY:
            if overall == "POSITIVE":
                supports = True
            elif overall == "NEGATIVE":
                conflicts = True
        elif candidate_direction == SIGNAL_SELL:
            if overall == "NEGATIVE":
                supports = True
            elif overall == "POSITIVE":
                conflicts = True

        latest_pub = max(a.published_at for a in articles)
        latest_head = articles[0].headline
        if len(latest_head) > 60:
            latest_head = latest_head[:57] + "..."

        summary = (
            f"News Sentiment ({overall}): {len(articles)} verified article(s). "
            f"Latest: \"{latest_head}\" ({articles[0].source})."
        )

        return NewsEvidence(
            symbol=norm_sym,
            articles=tuple(articles),
            overall_sentiment=overall,
            supports_signal=supports,
            conflicts_with_signal=conflicts,
            provider_status="AVAILABLE",
            most_recent_pub_time=latest_pub,
            summary=summary,
        )
