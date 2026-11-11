"""Tests for MassiveDataSource (mocked API, real SDK model objects).

Snapshots are built with TickerSnapshot.from_dict() from JSON shaped like the real
API response, NOT with MagicMock. A MagicMock accepts any attribute name, which
previously hid a bug where the code read a non-existent `last_trade.timestamp`.
"""

from unittest.mock import MagicMock, patch

import pytest
from massive.rest.models import TickerSnapshot

from app.market.cache import PriceCache
from app.market.massive_client import MassiveDataSource, _extract_price

# 2024-02-10T16:00:00Z
TS_SECONDS = 1707580800
TS_NS = TS_SECONDS * 1_000_000_000
TS_MS = TS_SECONDS * 1_000


def _make_snapshot(ticker: str, price: float, timestamp_ns: int = TS_NS) -> TickerSnapshot:
    """Build a real TickerSnapshot from API-shaped JSON (lastTrade.t is nanoseconds)."""
    return TickerSnapshot.from_dict(
        {
            "ticker": ticker,
            "todaysChange": 1.0,
            "todaysChangePerc": 0.5,
            "updated": timestamp_ns,
            "day": {"o": price - 1, "h": price + 1, "l": price - 2, "c": price, "v": 1000},
            "prevDay": {"o": price - 2, "h": price, "l": price - 3, "c": price - 1, "v": 2000},
            "lastTrade": {"p": price, "s": 100, "t": timestamp_ns, "x": 4},
        }
    )


class TestExtractPrice:
    """Unit tests for parsing a TickerSnapshot into (price, seconds)."""

    def test_uses_last_trade_with_nanosecond_timestamp(self):
        price, ts = _extract_price(_make_snapshot("AAPL", 190.50))
        assert price == 190.50
        assert ts == pytest.approx(TS_SECONDS)

    def test_falls_back_to_day_close_without_last_trade(self):
        snap = TickerSnapshot.from_dict(
            {"ticker": "AAPL", "updated": TS_NS, "day": {"c": 189.0}, "min": {"c": 188.0}}
        )
        price, ts = _extract_price(snap)
        assert price == 189.0
        assert ts == pytest.approx(TS_SECONDS)

    def test_falls_back_to_minute_bar_with_millisecond_timestamp(self):
        snap = TickerSnapshot.from_dict({"ticker": "AAPL", "min": {"c": 188.0, "t": TS_MS}})
        price, ts = _extract_price(snap)
        assert price == 188.0
        assert ts == pytest.approx(TS_SECONDS)

    def test_last_trade_without_timestamp_uses_updated(self):
        snap = TickerSnapshot.from_dict(
            {"ticker": "AAPL", "updated": TS_NS, "lastTrade": {"p": 190.0}}
        )
        assert _extract_price(snap) == (190.0, pytest.approx(TS_SECONDS))

    def test_no_price_returns_none(self):
        assert _extract_price(TickerSnapshot.from_dict({"ticker": "AAPL"})) is None


@pytest.mark.asyncio
class TestMassiveDataSource:
    """Unit tests for MassiveDataSource with mocked API."""

    async def test_poll_updates_cache(self):
        """Test that polling updates the cache."""
        cache = PriceCache()
        source = MassiveDataSource(
            api_key="test-key",
            price_cache=cache,
            poll_interval=60.0,  # Long interval so the loop doesn't auto-poll
        )
        source._tickers = ["AAPL", "GOOGL"]
        source._client = MagicMock()  # Satisfy the _poll_once guard

        mock_snapshots = [
            _make_snapshot("AAPL", 190.50),
            _make_snapshot("GOOGL", 175.25),
        ]

        with patch.object(source, "_fetch_snapshots", return_value=mock_snapshots):
            await source._poll_once()

        assert cache.get_price("AAPL") == 190.50
        assert cache.get_price("GOOGL") == 175.25

    async def test_malformed_snapshot_skipped(self):
        """Test that malformed snapshots are skipped gracefully."""
        cache = PriceCache()
        source = MassiveDataSource(
            api_key="test-key",
            price_cache=cache,
            poll_interval=60.0,
        )
        source._tickers = ["AAPL", "BAD"]
        source._client = MagicMock()  # Satisfy the _poll_once guard

        good_snap = _make_snapshot("AAPL", 190.50)
        bad_snap = TickerSnapshot.from_dict({"ticker": "BAD"})  # No trade, day or minute bar

        with patch.object(source, "_fetch_snapshots", return_value=[good_snap, bad_snap]):
            await source._poll_once()

        # Good ticker processed, bad one skipped
        assert cache.get_price("AAPL") == 190.50
        assert cache.get_price("BAD") is None

    async def test_api_error_does_not_crash(self):
        """Test that API errors don't crash the poller."""
        cache = PriceCache()
        source = MassiveDataSource(
            api_key="test-key",
            price_cache=cache,
            poll_interval=60.0,
        )
        source._tickers = ["AAPL"]
        source._client = MagicMock()  # Satisfy the _poll_once guard

        with patch.object(source, "_fetch_snapshots", side_effect=Exception("network error")):
            await source._poll_once()  # Should not raise

        assert cache.get_price("AAPL") is None  # No update happened

    async def test_timestamp_conversion(self):
        """Test that lastTrade timestamps are converted from nanoseconds to seconds."""
        cache = PriceCache()
        source = MassiveDataSource(
            api_key="test-key",
            price_cache=cache,
            poll_interval=60.0,
        )
        source._tickers = ["AAPL"]
        source._client = MagicMock()  # Satisfy the _poll_once guard

        mock_snapshots = [_make_snapshot("AAPL", 190.50)]

        with patch.object(source, "_fetch_snapshots", return_value=mock_snapshots):
            await source._poll_once()

        update = cache.get("AAPL")
        assert update is not None
        assert update.timestamp == pytest.approx(TS_SECONDS)  # ns → seconds

    async def test_add_ticker(self):
        """Test adding a ticker."""
        cache = PriceCache()
        source = MassiveDataSource(api_key="test-key", price_cache=cache)

        await source.add_ticker("AAPL")
        assert "AAPL" in source.get_tickers()

    async def test_add_ticker_uppercase_normalization(self):
        """Test that tickers are normalized to uppercase."""
        cache = PriceCache()
        source = MassiveDataSource(api_key="test-key", price_cache=cache)

        await source.add_ticker("aapl")
        assert "AAPL" in source.get_tickers()

    async def test_add_ticker_strips_whitespace(self):
        """Test that ticker whitespace is stripped."""
        cache = PriceCache()
        source = MassiveDataSource(api_key="test-key", price_cache=cache)

        await source.add_ticker("  AAPL  ")
        assert "AAPL" in source.get_tickers()

    async def test_remove_ticker(self):
        """Test removing a ticker."""
        cache = PriceCache()
        source = MassiveDataSource(api_key="test-key", price_cache=cache)
        source._tickers = ["AAPL", "GOOGL"]
        cache.update("AAPL", 190.00)

        await source.remove_ticker("AAPL")
        assert "AAPL" not in source.get_tickers()
        assert cache.get("AAPL") is None

    async def test_get_tickers(self):
        """Test getting the list of active tickers."""
        cache = PriceCache()
        source = MassiveDataSource(api_key="test-key", price_cache=cache)
        source._tickers = ["AAPL", "GOOGL"]

        tickers = source.get_tickers()
        assert tickers == ["AAPL", "GOOGL"]

    async def test_empty_tickers_skips_poll(self):
        """Test that polling is skipped when there are no tickers."""
        cache = PriceCache()
        source = MassiveDataSource(api_key="test-key", price_cache=cache)
        source._tickers = []

        # Should not call _fetch_snapshots
        with patch.object(source, "_fetch_snapshots") as mock_fetch:
            await source._poll_once()
            mock_fetch.assert_not_called()

    async def test_stop_is_idempotent(self):
        """Test that stop() can be called multiple times."""
        cache = PriceCache()
        source = MassiveDataSource(api_key="test-key", price_cache=cache)

        await source.stop()
        await source.stop()  # Should not raise

    async def test_stop_cancels_task(self):
        """Test that stop() cancels the polling task."""
        cache = PriceCache()
        source = MassiveDataSource(api_key="test-key", price_cache=cache, poll_interval=10.0)

        # Mock the client and start
        with patch("app.market.massive_client.RESTClient"):
            with patch.object(source, "_fetch_snapshots", return_value=[]):
                await source.start(["AAPL"])

        # Verify task is running
        assert source._task is not None
        assert not source._task.done()

        # Stop and verify task is cancelled
        await source.stop()
        assert source._task is None

    async def test_start_immediate_poll(self):
        """Test that start() does an immediate poll before starting the loop."""
        cache = PriceCache()
        source = MassiveDataSource(api_key="test-key", price_cache=cache, poll_interval=60.0)

        mock_snapshots = [_make_snapshot("AAPL", 190.50)]

        with patch("app.market.massive_client.RESTClient"):
            with patch.object(source, "_fetch_snapshots", return_value=mock_snapshots):
                await source.start(["AAPL"])

        # Cache should have data immediately from the first poll
        assert cache.get_price("AAPL") == 190.50

        await source.stop()
