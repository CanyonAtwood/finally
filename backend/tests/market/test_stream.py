"""Tests for the SSE streaming module."""

import asyncio
import json
from types import SimpleNamespace

import pytest
from fastapi import FastAPI

from app.market.cache import PriceCache
from app.market.stream import _generate_events, create_stream_router


class FakeRequest:
    """Minimal Request stand-in that disconnects after N checks."""

    def __init__(self, disconnect_after: int = 1, client: bool = True):
        self._remaining = disconnect_after
        self.client = SimpleNamespace(host="127.0.0.1") if client else None

    async def is_disconnected(self) -> bool:
        if self._remaining <= 0:
            return True
        self._remaining -= 1
        return False


async def _collect(cache, request, interval=0.001):
    return [chunk async for chunk in _generate_events(cache, request, interval)]


@pytest.mark.asyncio
async def test_first_event_is_retry_directive():
    chunks = await _collect(PriceCache(), FakeRequest(disconnect_after=0))
    assert chunks == ["retry: 1000\n\n"]


@pytest.mark.asyncio
async def test_empty_cache_emits_no_data():
    chunks = await _collect(PriceCache(), FakeRequest(disconnect_after=2))
    assert all(not c.startswith("data:") for c in chunks)


@pytest.mark.asyncio
async def test_emits_prices_as_json():
    cache = PriceCache()
    cache.update("AAPL", 190.0)
    cache.update("GOOGL", 175.0)
    chunks = await _collect(cache, FakeRequest(disconnect_after=1))
    data_chunks = [c for c in chunks if c.startswith("data: ")]
    assert len(data_chunks) == 1
    assert data_chunks[0].endswith("\n\n")
    payload = json.loads(data_chunks[0][len("data: "):])
    assert set(payload) == {"AAPL", "GOOGL"}
    assert payload["AAPL"]["price"] == 190.0
    assert payload["AAPL"]["ticker"] == "AAPL"


@pytest.mark.asyncio
async def test_unchanged_version_not_resent():
    cache = PriceCache()
    cache.update("AAPL", 190.0)
    chunks = await _collect(cache, FakeRequest(disconnect_after=3))
    assert len([c for c in chunks if c.startswith("data:")]) == 1


@pytest.mark.asyncio
async def test_new_update_triggers_new_event():
    cache = PriceCache()
    cache.update("AAPL", 190.0)
    request = FakeRequest(disconnect_after=3)
    chunks = []
    async for chunk in _generate_events(cache, request, 0.001):
        chunks.append(chunk)
        if chunk.startswith("data:") and len(chunks) == 2:
            cache.update("AAPL", 191.0)
    data = [c for c in chunks if c.startswith("data:")]
    assert len(data) == 2
    assert json.loads(data[1][6:])["AAPL"]["price"] == 191.0


@pytest.mark.asyncio
async def test_unknown_client_handled():
    chunks = await _collect(PriceCache(), FakeRequest(disconnect_after=0, client=False))
    assert chunks == ["retry: 1000\n\n"]


@pytest.mark.asyncio
async def test_cancellation_is_swallowed():
    cache = PriceCache()
    gen = _generate_events(cache, FakeRequest(disconnect_after=100), 10)
    await gen.__anext__()  # retry
    task = asyncio.ensure_future(gen.__anext__())
    await asyncio.sleep(0.01)
    task.cancel()
    with pytest.raises((asyncio.CancelledError, StopAsyncIteration)):
        await task


def test_router_registers_prices_route():
    import app.market.stream as stream_mod

    router = create_stream_router(PriceCache())
    FastAPI().include_router(router)
    paths = {r.path for r in router.routes}
    assert "/api/stream/prices" in paths
    assert router is stream_mod.router
