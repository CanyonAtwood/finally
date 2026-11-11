# Market Data Interface — Unified Python API

How FinAlly's backend gets stock prices. One abstract interface, two implementations:

- **`MassiveDataSource`**: real prices from the Massive REST API, used when `MASSIVE_API_KEY` is set and non-empty.
- **`SimulatorDataSource`**: GBM price simulator, used otherwise (the default). See `MARKET_SIMULATOR.md`.

All other code (SSE stream, portfolio valuation, trade execution, LLM context) reads prices
from one shared **`PriceCache`**. It never talks to a data source directly, so it doesn't care
which source is running.

Code lives in `backend/app/market/`. Most of this design is **already implemented**. Section 9
lists the corrections and small extensions still needed, found while researching
`MASSIVE_API.md`.

---

## 1. Architecture

```
                 ┌──────────────────────────────┐
  env var ──────▶│ create_market_data_source()  │  factory.py
                 └──────────────┬───────────────┘
                    MASSIVE_API_KEY set?
                  yes ┌─────────┴─────────┐ no
                      ▼                   ▼
        ┌──────────────────────┐ ┌──────────────────────┐
        │ MassiveDataSource    │ │ SimulatorDataSource  │   both implement
        │ polls REST every 15s │ │ GBM step every 0.5s  │   MarketDataSource (ABC)
        └──────────┬───────────┘ └──────────┬───────────┘
                   │  cache.update(ticker, price, ts)
                   ▼                        ▼
               ┌────────────────────────────────┐
               │ PriceCache (thread-safe, dict) │  cache.py
               └──┬──────────────┬───────────┬──┘
                  │              │           │  cache.get / get_all / get_price
         SSE /api/stream/prices  portfolio   chat (LLM context)
```

**Push, not pull.** Each source writes to the cache on its own schedule from a background
asyncio task. Readers always get the latest value at once with no I/O. Because of this, a slow
Massive API call can never block a trade or an SSE tick.

---

## 2. Module layout

```
backend/app/market/
├── __init__.py        # re-exports the public API below
├── models.py          # PriceUpdate (frozen dataclass)
├── interface.py       # MarketDataSource (ABC)
├── cache.py           # PriceCache
├── factory.py         # create_market_data_source(cache)
├── massive_client.py  # MassiveDataSource
├── simulator.py       # GBMSimulator + SimulatorDataSource
├── seed_prices.py     # seed prices, per-ticker vol/drift, correlation groups
└── stream.py          # create_stream_router(cache) → GET /api/stream/prices
```

Public API (`from app.market import ...`):

```python
PriceUpdate, PriceCache, MarketDataSource, create_market_data_source, create_stream_router
```

---

## 3. Core types

### 3.1 `PriceUpdate` (models.py)

Immutable snapshot of one ticker at one moment. It is the only price type that leaves the
market package.

```python
@dataclass(frozen=True, slots=True)
class PriceUpdate:
    ticker: str
    price: float              # rounded to 2 dp
    previous_price: float     # price at the previous update (== price on the first update)
    timestamp: float          # Unix SECONDS (float)

    change: float             # property: price - previous_price
    change_percent: float     # property: tick-over-tick %
    direction: str            # property: "up" | "down" | "flat"
    def to_dict(self) -> dict # JSON form used by SSE
```

SSE payload (one event carries every ticker):

```json
data: {"AAPL": {"ticker": "AAPL", "price": 190.42, "previous_price": 190.38,
                "timestamp": 1762732800.12, "change": 0.04, "change_percent": 0.021,
                "direction": "up"}, "MSFT": {...}}
```

### 3.2 `MarketDataSource` (interface.py)

```python
class MarketDataSource(ABC):
    async def start(self, tickers: list[str]) -> None: ...
        # Start the background task. Seeds the cache before returning when it can,
        # so the first SSE event and the first /api/portfolio call already have prices.
    async def stop(self) -> None: ...
        # Cancel the task. Idempotent. No cache writes after it returns.
    async def add_ticker(self, ticker: str) -> None: ...
        # No-op if already tracked. Included from the next cycle onward.
    async def remove_ticker(self, ticker: str) -> None: ...
        # No-op if not tracked. Also evicts the ticker from the cache.
    def get_tickers(self) -> list[str]: ...
```

Contract rules that both implementations must follow:

1. **Tickers are upper-case** strings. Callers normalize with `.upper().strip()` at the API
   boundary, and sources normalize again defensively.
2. **Errors never escape the background loop.** Log them, keep the last good price, and retry
   on the next cycle.
3. **Only one source runs at a time** and it is the only writer to the cache.
4. **The source decides how often to update.** Readers must not assume a cadence.

### 3.3 `PriceCache` (cache.py)

```python
class PriceCache:
    def update(self, ticker: str, price: float, timestamp: float | None = None) -> PriceUpdate
    def get(self, ticker: str) -> PriceUpdate | None
    def get_price(self, ticker: str) -> float | None
    def get_all(self) -> dict[str, PriceUpdate]        # shallow copy
    def remove(self, ticker: str) -> None
    version: int                                       # bumped on every update
```

- It uses a `threading.Lock` rather than an asyncio lock, so it stays safe if a writer ever
  runs in a thread (the Massive client already runs its HTTP call in `asyncio.to_thread`).
- `version` lets the SSE generator skip sending when nothing has changed. With Massive polling
  every 15 s, most 500 ms SSE ticks send nothing.

### 3.4 Factory (factory.py)

```python
def create_market_data_source(price_cache: PriceCache) -> MarketDataSource:
    api_key = os.environ.get("MASSIVE_API_KEY", "").strip()
    if api_key:
        return MassiveDataSource(api_key=api_key, price_cache=price_cache,
                                 poll_interval=float(os.environ.get("MASSIVE_POLL_INTERVAL", 15)))
    return SimulatorDataSource(price_cache=price_cache)
```

| Env var | Default | Effect |
|---|---|---|
| `MASSIVE_API_KEY` | empty | Non-empty → Massive. Empty or missing → simulator. |
| `MASSIVE_POLL_INTERVAL` | `15` | Seconds between snapshot polls. Use 15 on a free/low plan, 2–5 on a real-time plan. *(to add, §9)* |

The factory returns an **unstarted** source. Nothing makes network calls until `start()`.

---

## 4. Wiring into FastAPI

```python
# backend/app/main.py
from contextlib import asynccontextmanager
from fastapi import FastAPI
from app.market import PriceCache, create_market_data_source, create_stream_router
from app.db import init_db, get_watchlist_tickers

@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()                                      # lazy schema + seed
    cache = PriceCache()
    source = create_market_data_source(cache)
    await source.start(get_watchlist_tickers("default"))
    app.state.price_cache = cache
    app.state.market_source = source
    try:
        yield
    finally:
        await source.stop()

app = FastAPI(lifespan=lifespan)
# The router needs the cache at import time, so create the cache at module level
# or build the router inside the lifespan. Either works. Just keep a single cache.
```

Watchlist routes keep the source in sync with the database:

```python
@router.post("/api/watchlist")
async def add_to_watchlist(body: AddTicker, request: Request):
    ticker = body.ticker.upper().strip()
    db_add_watchlist("default", ticker)                     # 409 if already present
    await request.app.state.market_source.add_ticker(ticker)
    return {"ticker": ticker, "price": request.app.state.price_cache.get_price(ticker)}

@router.delete("/api/watchlist/{ticker}")
async def remove_from_watchlist(ticker: str, request: Request):
    ticker = ticker.upper().strip()
    db_remove_watchlist("default", ticker)
    if not db_has_position("default", ticker):              # keep pricing held positions
        await request.app.state.market_source.remove_ticker(ticker)
```

> **Tracked set = watchlist ∪ open positions.** A ticker the user still holds must keep its
> price after it leaves the watchlist, or the portfolio can't value it. Start the source with
> that union. When a buy opens a position in a ticker that isn't being tracked, call
> `add_ticker` before filling the order.

### Consumers

```python
cache: PriceCache = request.app.state.price_cache

# Trade execution: fill at the cached price
price = cache.get_price(ticker)
if price is None:
    raise HTTPException(400, f"No price available for {ticker} yet")

# Portfolio valuation
for pos in positions:
    px = cache.get_price(pos.ticker) or pos.avg_cost        # fall back to cost on cold start
```

**Cold start:** both sources fill the cache inside `start()` (the simulator with seed prices,
Massive with an immediate first poll), so the cache is normally populated before the first
request. The `avg_cost` fallback covers a failed first Massive poll.

---

## 5. `MassiveDataSource` design

### 5.1 Normal mode: snapshot polling (Starter plan and up)

Each cycle sends **one** request for all tracked tickers:

```python
snaps = await asyncio.to_thread(
    client.get_snapshot_all, market_type=SnapshotMarketType.STOCKS, tickers=self._tickers)
```

Parsing (see `MASSIVE_API.md` §3):

```python
def _extract(snap) -> tuple[float, float] | None:
    """Return (price, timestamp_seconds) or None if the snapshot has no usable price."""
    lt = snap.last_trade
    if lt and lt.price:
        ts_ns = lt.sip_timestamp or snap.updated
        return lt.price, (ts_ns / 1e9) if ts_ns else time.time()
    if snap.day and snap.day.close:                          # plan without trades
        return snap.day.close, (snap.updated / 1e9) if snap.updated else time.time()
    if snap.min and snap.min.close:
        return snap.min.close, (snap.min.timestamp / 1e3) if snap.min.timestamp else time.time()
    return None
```

- Tickers that Massive doesn't recognize are simply missing from the response. Log them once
  at WARNING and leave them uncached. The UI shows "—" for them.
- Write to the cache only when the price or timestamp has changed. This avoids sending
  identical SSE frames and false "flat" flashes when the market is closed.

### 5.2 Fallback mode: end-of-day (free Basic plan)

A free key gets **403 NOT_AUTHORIZED** on the snapshot endpoint. Without a fallback, the app
would show no prices at all. Instead:

1. On `BadResponse` with status 403 or `NOT_AUTHORIZED` in the body, log once:
   *"Massive plan has no snapshot access; switching to end-of-day prices."*
   Then set `self._mode = "eod"`.
2. In EOD mode, each cycle calls `get_grouped_daily_aggs(date)` for the most recent trading day
   (walking back over weekends and holidays, max 6 calls), filters to the tracked tickers, and
   writes `bar.close` with `bar.timestamp / 1000`.
3. The EOD poll interval goes up to **15 minutes** (the data changes once a day, and this keeps
   the 5 calls/min budget safe). When a ticker is added, refresh from the last fetched grouped
   result without a new call, and refetch only if the ticker isn't in it.

Prices are static in EOD mode, so the UI looks frozen. That is accurate. The README should say
that live prices need a Starter or higher plan, or the simulator.

### 5.3 Errors and rate limits

| Condition | Behaviour |
|---|---|
| 429 / 5xx | The SDK retries 3× with backoff. If it still fails: log at ERROR, keep the old prices, retry next cycle |
| 401 / bad key (`BadResponse` with `"status":"ERROR"` / unauthorized) | Log ERROR once per 5 min and keep polling. **Do not** switch to the simulator silently: the user asked for real data |
| 403 NOT_AUTHORIZED | Switch to EOD mode (§5.2) |
| Network error / timeout | Same as 5xx |
| Malformed snapshot item | Skip that ticker and log at WARNING |

### 5.4 Timestamps

| Source field | Unit | Conversion |
|---|---|---|
| `last_trade.sip_timestamp`, `snapshot.updated` | ns | `/ 1e9` |
| `min.timestamp`, aggregate `timestamp` | ms | `/ 1e3` |
| `PriceUpdate.timestamp` | **s** | the cache always stores seconds |

---

## 6. `SimulatorDataSource` summary

Full design is in `MARKET_SIMULATOR.md`. Interface-level behaviour:

- `start(tickers)` builds a `GBMSimulator` and writes the seed prices to the cache straight away.
- A background task calls `sim.step()` every **0.5 s** and writes every ticker.
- `add_ticker` accepts **any** symbol (unknown ones get a random seed price of $50–300 and
  default volatility) and caches its first price at once.
- It never fails due to external factors, so it is the default for development, CI and demos.

---

## 7. Behavioural differences the UI should tolerate

| | Simulator | Massive snapshot | Massive EOD |
|---|---|---|---|
| Update cadence | 500 ms | `MASSIVE_POLL_INTERVAL` (15 s default) | 15 min (value changes daily) |
| Unknown ticker | Gets a synthetic price | Never priced | Never priced |
| Market closed | Keeps moving | Last trade stays fixed | Fixed |
| Data delay | n/a | 15 min (Starter/Dev), real-time (Advanced) | 1 day |

Sparklines and the main chart fill in much more slowly with Massive. That is expected.

---

## 8. Testing

- **Contract test** (`tests/market/test_interface_contract.py`, to add): parametrize over both
  sources (Massive with a fake client) and assert start → cache filled, add → priced,
  remove → evicted, stop → no more writes, and stop is idempotent.
- **Massive mocks must use the real model classes**, not bare `MagicMock`. Build them with
  `TickerSnapshot.from_dict({...})` from the JSON in `MASSIVE_API.md`. A `MagicMock` accepts any
  attribute name, which is exactly how the `last_trade.timestamp` bug (§9.1) got past the tests.
- Simulator tests: see `MARKET_SIMULATOR.md` §8.

---

## 9. Required changes to the current implementation

| # | Change | Why |
|---|---|---|
| 9.1 | ✅ **Done (2026-11-09).** Fixed the timestamp in `massive_client.py`: `_extract_price()` implements §5.1 (`sip_timestamp`, ns → `/1e9`, with day/minute-bar fallbacks). | `LastTrade` has no `timestamp` attribute. In production every snapshot raises `AttributeError`, gets skipped, and **no Massive prices ever reach the cache**. The tests pass only because they use `MagicMock`. |
| 9.2 | ✅ **Done (2026-11-09).** Rewrote `tests/market/test_massive.py` fixtures with `TickerSnapshot.from_dict`. | Stops this class of bug from coming back. |
| 9.3 | Add EOD fallback mode (§5.2). | Free keys can't call snapshots, so prices would otherwise be blank. |
| 9.4 | Read `MASSIVE_POLL_INTERVAL` in the factory. | Paid-plan users can poll faster without a code change. |
| 9.5 | Track watchlist ∪ positions (§4). | Held tickers removed from the watchlist would otherwise lose their price. |
| 9.6 | *(optional)* Add `session_open: float` to `PriceUpdate`: the first price the cache saw for the ticker (simulator: seed price; Massive: `prev_day.close`). Expose `session_change_percent`. | Gives the watchlist's "daily change %" a defined meaning (open question in PLAN §13). |
| 9.7 | *(optional)* Keep a ring buffer of the last ~600 updates per ticker in `PriceCache`, plus `GET /api/prices/{ticker}/history`. | The main chart has data right away instead of only from page load (open question in PLAN §13). |
