# Market Data Backend — Detailed Design

The complete, implementable design for FinAlly's market data subsystem: the unified API, the
GBM simulator, and the Massive (formerly Polygon.io) client, plus SSE streaming and FastAPI
wiring. Every code block in sections 3–9 is complete module source. It was run against the
existing test suite plus the new tests in section 11 (97 tests passing, `ruff` clean) and a
live `uvicorn` + `curl` check of the SSE stream.

**Status, 2026-12-01.** `backend/app/market/` already has a working first version (see
`MARKET_DATA_SUMMARY.md`). This document is the **target** design. It keeps the existing
public API and adds the open items from `MARKET_INTERFACE.md` §9 and `MARKET_SIMULATOR.md` §9.
Section 2 lists every change. Background reading (only if needed): `MASSIVE_API.md` for the
REST endpoints and model fields, `MARKET_SIMULATOR.md` for the GBM math.

---

## Contents

1. Architecture
2. What changes compared with the current code
3. `models.py` — `PriceUpdate`
4. `cache.py` — `PriceCache`
5. `interface.py` — `MarketDataSource` and `normalize_ticker`
6. `seed_prices.py` and `simulator.py` — the simulator
7. `massive_client.py` — the Massive source
8. `factory.py` — choosing a source
9. `stream.py` — SSE and the history endpoint
10. Wiring into FastAPI (`main.py`, watchlist, trades, portfolio)
11. Tests
12. Behaviour reference (cadence, errors, edge cases)
13. Configuration summary
14. Implementation checklist

---

## 1. Architecture

```
                  ┌──────────────────────────────┐
  environment ───▶│ create_market_data_source()  │  factory.py
                  └──────────────┬───────────────┘
                     MASSIVE_API_KEY set?
                   yes ┌─────────┴──────────┐ no
                       ▼                    ▼
       ┌────────────────────────┐  ┌────────────────────────┐
       │ MassiveDataSource      │  │ SimulatorDataSource    │  both implement
       │ snapshot poll / 15 s   │  │ GBMSimulator.step()    │  MarketDataSource (ABC)
       │ ↳ 403 → EOD mode/15min │  │ every 0.5 s            │
       └───────────┬────────────┘  └───────────┬────────────┘
                   │ cache.update(ticker, price, ts, session_open)
                   ▼                           ▼
             ┌──────────────────────────────────────────┐
             │ PriceCache  latest PriceUpdate per ticker │  cache.py
             │             + ring buffer of history      │
             │             + version counter             │
             └──┬───────────────┬───────────────┬────────┘
                │               │               │   get / get_all / get_price / get_history
   GET /api/stream/prices   trades &        LLM chat context,
   (SSE, deltas)            portfolio       GET /api/prices/{t}/history
```

Rules that hold the design together:

1. **Push, not pull.** A source writes to the cache from its own background task. Readers get
   the latest value with no I/O, so a slow Massive call can never block a trade or an SSE tick.
2. **One writer.** Exactly one source runs, and it is the only thing that writes to the cache.
3. **The cache is the only shared state.** Routes, the portfolio service and the LLM layer
   import `PriceCache`, never a concrete source. The only things that touch the source itself
   are the app lifespan (start/stop) and the routes that change the tracked set
   (`add_ticker`/`remove_ticker`).
4. **Tracked set = watchlist ∪ open positions.** A held ticker must keep a price after it leaves
   the watchlist, or the portfolio can't value it (section 10).
5. **Errors never escape a background loop.** Log, keep the last good price, retry next cycle.

### Module layout

```
backend/app/market/
├── __init__.py        # public API re-exports
├── models.py          # PriceUpdate (frozen dataclass)
├── cache.py           # PriceCache (thread-safe; latest + history + version)
├── interface.py       # MarketDataSource (ABC) + normalize_ticker()
├── seed_prices.py     # seed prices, GBM params, correlation groups
├── simulator.py       # GBMSimulator (pure engine) + SimulatorDataSource
├── massive_client.py  # MassiveDataSource (snapshot mode + EOD fallback)
├── factory.py         # create_market_data_source(cache)
└── stream.py          # create_stream_router(), create_prices_router()
```

Public API:

```python
from app.market import (
    PriceUpdate, PriceCache, MarketDataSource, normalize_ticker,
    create_market_data_source, create_stream_router, create_prices_router,
)
```

---

## 2. What changes compared with the current code

| # | Module | Change | Why |
|---|---|---|---|
| C1 | `models.py` | Add `session_open` field and `session_change_percent` property; both go into `to_dict()` | Gives the watchlist's "daily change %" a defined meaning |
| C2 | `cache.py` | Store `session_open` (sticky per ticker); keep a ring buffer of `(ts, price)` per ticker (`get_history`); `remove` clears all three; `timestamp=0` no longer becomes "now" | Daily change; main chart can back-fill instead of starting empty |
| C3 | `interface.py` | `start(tickers, price_hints=None)`; add `normalize_ticker()`; `add_ticker` should price the ticker at once when it can | Positions don't jump in value after a restart; one validation rule for every caller |
| C4 | `simulator.py` | Inject `np.random.Generator` (seedable via `SIM_SEED`); stable crc32-based seed price for unknown tickers; `initial_prices` from hints; normalise tickers | Deterministic tests/E2E; same price when a ticker is re-added; no restart P&L jump |
| C5 | `massive_client.py` | EOD fallback on 403 `NOT_AUTHORIZED`; `session_open` = previous close; skip unchanged writes; copy the ticker list before the worker thread reads it; don't write tickers removed mid-request; `add_ticker` fetches at once (5 s cap); rate-limited error logging; injectable client | Free keys would otherwise show no prices; fixes a list-mutation race; fewer false "flat" flashes |
| C6 | `factory.py` | Read `MASSIVE_POLL_INTERVAL` and `SIM_SEED` | Paid plans can poll faster; reproducible runs |
| C7 | `stream.py` | Router built inside the factory (the module-level `router` registered duplicate routes when called twice); first event full, later events **deltas**; `id:` field; `: ping` heartbeat every 15 s; new `create_prices_router` for history | Correctness; smaller frames; proxies don't drop idle streams (Massive mode is idle most ticks) |

Backward compatibility: every existing call (`cache.update(t, p)`, `source.start(tickers)`,
`PriceUpdate(...)`, `MassiveDataSource(api_key, cache, poll_interval)`) still works. All 78
existing tests pass unchanged against the new code.

---

## 3. `models.py` — `PriceUpdate`

The only price type that leaves the market package. Immutable, so the SSE generator can detect
a change by identity (`is not`) and readers can hold one without locking.

```python
"""Data models for market data."""

from __future__ import annotations

import time
from dataclasses import dataclass, field


@dataclass(frozen=True, slots=True)
class PriceUpdate:
    """Immutable snapshot of a single ticker's price at a point in time."""

    ticker: str
    price: float
    previous_price: float
    timestamp: float = field(default_factory=time.time)  # Unix seconds
    session_open: float | None = None  # baseline for "daily change" (see cache.update)

    @property
    def change(self) -> float:
        """Absolute price change from the previous update."""
        return round(self.price - self.previous_price, 4)

    @property
    def change_percent(self) -> float:
        """Percentage change from the previous update (tick-over-tick)."""
        if self.previous_price == 0:
            return 0.0
        return round((self.price - self.previous_price) / self.previous_price * 100, 4)

    @property
    def direction(self) -> str:
        """'up', 'down', or 'flat' versus the previous update."""
        if self.price > self.previous_price:
            return "up"
        if self.price < self.previous_price:
            return "down"
        return "flat"

    @property
    def session_change_percent(self) -> float | None:
        """Percentage change since session_open, or None if there is no baseline."""
        if not self.session_open:
            return None
        return round((self.price - self.session_open) / self.session_open * 100, 4)

    def to_dict(self) -> dict:
        """Serialize for JSON / SSE transmission."""
        return {
            "ticker": self.ticker,
            "price": self.price,
            "previous_price": self.previous_price,
            "timestamp": self.timestamp,
            "change": self.change,
            "change_percent": self.change_percent,
            "direction": self.direction,
            "session_open": self.session_open,
            "session_change_percent": self.session_change_percent,
        }
```

Example:

```python
>>> u = PriceUpdate("AAPL", price=190.50, previous_price=190.00, timestamp=1.7e9, session_open=189.17)
>>> u.direction, u.change, u.change_percent, u.session_change_percent
('up', 0.5, 0.2632, 0.7031)
```

Field meanings:

| Field | Meaning | Used by |
|---|---|---|
| `price` | Latest price, 2 dp | everything |
| `previous_price` | Price at the previous write (equals `price` on the first write) | flash colour (`direction`) |
| `timestamp` | Unix **seconds** (float) when the price was observed | charts, sparklines |
| `session_open` | Baseline for "daily change": previous close (Massive snapshot), day open (Massive EOD), first price seen (simulator) | watchlist "Chg %" column |
| `change` / `change_percent` | Tick-over-tick | optional UI detail |
| `session_change_percent` | `(price − session_open) / session_open × 100` | watchlist "Chg %", LLM context |

---

## 4. `cache.py` — `PriceCache`

```python
"""Thread-safe in-memory price cache."""

from __future__ import annotations

import time
from collections import deque
from threading import Lock

from .models import PriceUpdate

DEFAULT_HISTORY_SIZE = 600  # 5 minutes of simulator ticks at 500 ms


class PriceCache:
    """Latest price (plus a short history) for each ticker.

    Writers: exactly one MarketDataSource at a time.
    Readers: SSE stream, portfolio valuation, trade execution, LLM context.
    """

    def __init__(self, history_size: int = DEFAULT_HISTORY_SIZE) -> None:
        self._prices: dict[str, PriceUpdate] = {}
        self._history: dict[str, deque[tuple[float, float]]] = {}
        self._session_open: dict[str, float] = {}
        self._history_size = history_size
        self._lock = Lock()
        self._version = 0  # bumped on every write; lets SSE skip idle ticks

    def update(
        self,
        ticker: str,
        price: float,
        timestamp: float | None = None,
        session_open: float | None = None,
    ) -> PriceUpdate:
        """Record a new price. Returns the stored PriceUpdate.

        previous_price is the last cached price (== price on the first write).
        session_open is sticky: pass it to set/replace the baseline; otherwise the
        first price ever written for the ticker becomes the baseline.
        """
        with self._lock:
            ts = time.time() if timestamp is None else timestamp
            prev = self._prices.get(ticker)
            if session_open is not None:
                self._session_open[ticker] = round(session_open, 2)
            baseline = self._session_open.setdefault(ticker, round(price, 2))

            update = PriceUpdate(
                ticker=ticker,
                price=round(price, 2),
                previous_price=prev.price if prev else round(price, 2),
                timestamp=ts,
                session_open=baseline,
            )
            self._prices[ticker] = update
            history = self._history.get(ticker)
            if history is None:
                history = self._history[ticker] = deque(maxlen=self._history_size)
            history.append((ts, update.price))
            self._version += 1
            return update

    def get(self, ticker: str) -> PriceUpdate | None:
        with self._lock:
            return self._prices.get(ticker)

    def get_price(self, ticker: str) -> float | None:
        update = self.get(ticker)
        return update.price if update else None

    def get_all(self) -> dict[str, PriceUpdate]:
        """Shallow copy of all current prices."""
        with self._lock:
            return dict(self._prices)

    def get_history(self, ticker: str) -> list[tuple[float, float]]:
        """[(timestamp, price), ...] oldest first; empty if unknown."""
        with self._lock:
            return list(self._history.get(ticker, ()))

    def remove(self, ticker: str) -> None:
        """Forget a ticker entirely (price, history and session baseline)."""
        with self._lock:
            self._prices.pop(ticker, None)
            self._history.pop(ticker, None)
            self._session_open.pop(ticker, None)

    @property
    def version(self) -> int:
        return self._version

    def __len__(self) -> int:
        with self._lock:
            return len(self._prices)

    def __contains__(self, ticker: str) -> bool:
        with self._lock:
            return ticker in self._prices
```

Design notes:

- **`threading.Lock`, not `asyncio.Lock`.** Writers run on the event loop today, but the
  Massive client does its HTTP in `asyncio.to_thread`; a threading lock stays correct if a
  write ever moves to a thread. Critical sections are a few dict operations, so contention on
  the event loop thread is not a concern.
- **`version`** increases on every write. The SSE generator compares it with the value it last
  saw and skips the whole tick when nothing changed. Reading an `int` without the lock is safe
  under the GIL. The worst case is one extra loop iteration.
- **`session_open` is sticky.** Massive passes it on every write (previous close). The
  simulator never passes it, so the first price becomes the baseline. `remove()` clears it, so
  a re-added ticker gets a fresh baseline.
- **History** is a `deque(maxlen=600)` per ticker: 5 minutes at simulator speed, 2.5 hours of
  15 s Massive polls. Memory: 600 × 2 floats × 50 tickers ≈ under 1 MB.
- Explicit `timestamp is None` check: the old `timestamp or time.time()` replaced a legitimate
  `0.0` with "now".

Usage:

```python
cache = PriceCache()
cache.update("AAPL", 190.0)                      # first write: flat, session_open=190.0
u = cache.update("AAPL", 190.25, timestamp=1.7e9)
assert u.previous_price == 190.0 and u.direction == "up"
cache.get_price("AAPL")      # 190.25
cache.get_history("AAPL")    # [(t0, 190.0), (1.7e9, 190.25)]
cache.get_all()              # {"AAPL": PriceUpdate(...)}  (copy; safe to iterate)
"AAPL" in cache, len(cache)  # True, 1
cache.remove("AAPL")         # price, history and baseline gone
```

---

## 5. `interface.py` — `MarketDataSource` and `normalize_ticker`

```python
"""Abstract interface for market data sources."""

from __future__ import annotations

import re
from abc import ABC, abstractmethod

_TICKER_RE = re.compile(r"^[A-Z][A-Z0-9.\-]{0,9}$")


def normalize_ticker(ticker: str) -> str:
    """Upper-case and strip a ticker; raise ValueError if it isn't a plausible symbol."""
    t = ticker.strip().upper()
    if not _TICKER_RE.match(t):
        raise ValueError(f"Invalid ticker symbol: {ticker!r}")
    return t


class MarketDataSource(ABC):
    """Contract for market data providers.

    A source pushes prices into a shared PriceCache from a background task.
    Nothing downstream asks a source for a price; it reads the cache.

    Lifecycle:
        source = create_market_data_source(cache)
        await source.start(["AAPL", "GOOGL"], price_hints={"AAPL": 187.2})
        await source.add_ticker("TSLA")
        await source.remove_ticker("GOOGL")
        await source.stop()
    """

    @abstractmethod
    async def start(
        self, tickers: list[str], price_hints: dict[str, float] | None = None
    ) -> None:
        """Start producing prices. Call once.

        Should populate the cache before returning when it can, so the first SSE
        event and the first portfolio request already have prices.
        price_hints: optional starting prices (e.g. avg_cost of held positions).
        Synthetic sources use them; real-data sources ignore them.
        """

    @abstractmethod
    async def stop(self) -> None:
        """Stop the background task. Idempotent. No cache writes after it returns."""

    @abstractmethod
    async def add_ticker(self, ticker: str) -> None:
        """Track a ticker. No-op if already tracked.

        Should price it immediately when it cheaply can (best effort).
        """

    @abstractmethod
    async def remove_ticker(self, ticker: str) -> None:
        """Stop tracking a ticker and evict it from the cache. No-op if unknown."""

    @abstractmethod
    def get_tickers(self) -> list[str]:
        """Currently tracked tickers."""
```

Contract rules for both implementations:

| Rule | Simulator | Massive |
|---|---|---|
| Tickers stored upper-case; invalid symbols raise `ValueError` | ✓ | ✓ |
| `start` fills the cache before returning | seed prices | first poll (if it succeeds) |
| `add_ticker` idempotent, prices at once when cheap | always | one fetch, 5 s cap; EOD mode uses cached bars, no call |
| `remove_ticker` idempotent, evicts from cache | ✓ | ✓ (late responses for it are dropped) |
| `stop` idempotent; no writes afterwards | ✓ | ✓ |
| Background errors logged, never raised | ✓ | ✓ |

`normalize_ticker` is also the validation used at the HTTP boundary (watchlist, trades, chat
actions), so every layer agrees on what a ticker is: 1–10 characters of `A–Z 0–9 . -`,
starting with a letter (`BRK.B` and `RDS-A` are valid).

---

## 6. The simulator

### 6.1 `seed_prices.py`

Unchanged apart from two constants at the end:

```python
"""Seed prices and per-ticker parameters for the market simulator."""

# Realistic starting prices for the default watchlist (as of project creation)
SEED_PRICES: dict[str, float] = {
    "AAPL": 190.00,
    "GOOGL": 175.00,
    "MSFT": 420.00,
    "AMZN": 185.00,
    "TSLA": 250.00,
    "NVDA": 800.00,
    "META": 500.00,
    "JPM": 195.00,
    "V": 280.00,
    "NFLX": 600.00,
}

# Per-ticker GBM parameters
# sigma: annualized volatility (higher = more price movement)
# mu: annualized drift / expected return
TICKER_PARAMS: dict[str, dict[str, float]] = {
    "AAPL": {"sigma": 0.22, "mu": 0.05},
    "GOOGL": {"sigma": 0.25, "mu": 0.05},
    "MSFT": {"sigma": 0.20, "mu": 0.05},
    "AMZN": {"sigma": 0.28, "mu": 0.05},
    "TSLA": {"sigma": 0.50, "mu": 0.03},  # High volatility
    "NVDA": {"sigma": 0.40, "mu": 0.08},  # High volatility, strong drift
    "META": {"sigma": 0.30, "mu": 0.05},
    "JPM": {"sigma": 0.18, "mu": 0.04},  # Low volatility (bank)
    "V": {"sigma": 0.17, "mu": 0.04},  # Low volatility (payments)
    "NFLX": {"sigma": 0.35, "mu": 0.05},
}

# Default parameters for tickers not in the list above (dynamically added)
DEFAULT_PARAMS: dict[str, float] = {"sigma": 0.25, "mu": 0.05}

# Correlation groups for the simulator's Cholesky decomposition
# Tickers in the same group have higher intra-group correlation
CORRELATION_GROUPS: dict[str, set[str]] = {
    "tech": {"AAPL", "GOOGL", "MSFT", "AMZN", "META", "NVDA", "NFLX"},
    "finance": {"JPM", "V"},
}

# Correlation coefficients
INTRA_TECH_CORR = 0.6  # Tech stocks move together
INTRA_FINANCE_CORR = 0.5  # Finance stocks move together
CROSS_GROUP_CORR = 0.3  # Between sectors / unknown tickers
TSLA_CORR = 0.3  # TSLA does its own thing

# Range for synthetic seed prices of tickers not listed in SEED_PRICES
SYNTHETIC_PRICE_MIN = 50.0
SYNTHETIC_PRICE_MAX = 300.0
```

Tune the feel of the market here: raise `sigma` for jumpier prices; change the correlations to
make sectors move more or less together. (`0.6 / 0.5 / 0.3` keeps the correlation matrix
positive definite for any ticker mix, so the Cholesky factorization always succeeds.)

### 6.2 Math in one paragraph

Each tick, each price is multiplied by `exp((μ − σ²/2)·Δt + σ·√Δt·Z)` with
`Δt = 0.5 s / (252 × 6.5 × 3600 s) ≈ 8.48e-8` of a trading year. That gives about 1.2 ¢ per tick
on AAPL and a ~1.4 % range over a simulated 6.5 h day. `Z = L·z`, where `L` is the Cholesky
factor of the sector correlation matrix, so tech names move together. After the GBM step, each
ticker has a 0.1 % chance per tick of a ±2–5 % "event" (about one every 50 s across 10
tickers). Internal prices keep full precision; only the output is rounded, otherwise sub-cent
moves would vanish and prices would get stuck. Full derivation: `MARKET_SIMULATOR.md` §2.

### 6.3 `simulator.py`

```python
"""GBM-based market simulator."""

from __future__ import annotations

import asyncio
import logging
import math
import zlib

import numpy as np

from .cache import PriceCache
from .interface import MarketDataSource, normalize_ticker
from .seed_prices import (
    CORRELATION_GROUPS,
    CROSS_GROUP_CORR,
    DEFAULT_PARAMS,
    INTRA_FINANCE_CORR,
    INTRA_TECH_CORR,
    SEED_PRICES,
    SYNTHETIC_PRICE_MAX,
    SYNTHETIC_PRICE_MIN,
    TICKER_PARAMS,
    TSLA_CORR,
)

logger = logging.getLogger(__name__)


def synthetic_seed_price(ticker: str) -> float:
    """Stable pseudo-random seed price in [50, 300] derived from the symbol.

    crc32 (unlike hash()) is stable across processes, so removing and re-adding
    a ticker, or restarting the app, gives the same starting price.
    """
    frac = zlib.crc32(ticker.encode()) / 0xFFFFFFFF
    return round(SYNTHETIC_PRICE_MIN + frac * (SYNTHETIC_PRICE_MAX - SYNTHETIC_PRICE_MIN), 2)


class GBMSimulator:
    """Correlated geometric Brownian motion. Pure, synchronous, no I/O.

        S(t+dt) = S(t) * exp((mu - sigma^2/2) * dt + sigma * sqrt(dt) * Z)

    Z is a vector of correlated standard normals (Cholesky of a sector matrix).
    """

    TRADING_SECONDS_PER_YEAR = 252 * 6.5 * 3600  # 5,896,800
    DEFAULT_DT = 0.5 / TRADING_SECONDS_PER_YEAR  # ~8.48e-8 (one 500 ms tick)

    def __init__(
        self,
        tickers: list[str],
        dt: float = DEFAULT_DT,
        event_probability: float = 0.001,
        rng: np.random.Generator | None = None,
        initial_prices: dict[str, float] | None = None,
    ) -> None:
        self._dt = dt
        self._sqrt_dt = math.sqrt(dt)
        self._event_prob = event_probability
        self._rng = rng if rng is not None else np.random.default_rng()
        self._initial = dict(initial_prices or {})

        self._tickers: list[str] = []  # order == Cholesky row order
        self._prices: dict[str, float] = {}  # full precision, never rounded
        self._params: dict[str, dict[str, float]] = {}
        self._cholesky: np.ndarray | None = None

        for ticker in tickers:
            self._add_ticker_internal(ticker)
        self._rebuild_cholesky()

    # --- Public API ---

    def step(self) -> dict[str, float]:
        """Advance every ticker one tick. Returns {ticker: price rounded to 2 dp}."""
        n = len(self._tickers)
        if n == 0:
            return {}

        z = self._rng.standard_normal(n)
        if self._cholesky is not None:
            z = self._cholesky @ z

        shocks = self._rng.random(n) < self._event_prob  # one draw per ticker

        result: dict[str, float] = {}
        for i, ticker in enumerate(self._tickers):
            p = self._params[ticker]
            mu, sigma = p["mu"], p["sigma"]
            self._prices[ticker] *= math.exp(
                (mu - 0.5 * sigma * sigma) * self._dt + sigma * self._sqrt_dt * z[i]
            )
            if shocks[i]:
                magnitude = self._rng.uniform(0.02, 0.05)
                sign = 1.0 if self._rng.random() < 0.5 else -1.0
                self._prices[ticker] *= 1.0 + sign * magnitude
                logger.debug("Random event on %s: %+.1f%%", ticker, sign * magnitude * 100)
            result[ticker] = round(self._prices[ticker], 2)
        return result

    def add_ticker(self, ticker: str) -> None:
        if ticker in self._prices:
            return
        self._add_ticker_internal(ticker)
        self._rebuild_cholesky()

    def remove_ticker(self, ticker: str) -> None:
        if ticker not in self._prices:
            return
        self._tickers.remove(ticker)
        del self._prices[ticker]
        del self._params[ticker]
        self._rebuild_cholesky()

    def get_price(self, ticker: str) -> float | None:
        return self._prices.get(ticker)

    def get_tickers(self) -> list[str]:
        return list(self._tickers)

    # --- Internals ---

    def _add_ticker_internal(self, ticker: str) -> None:
        if ticker in self._prices:
            return
        self._tickers.append(ticker)
        self._prices[ticker] = (
            self._initial.get(ticker) or SEED_PRICES.get(ticker) or synthetic_seed_price(ticker)
        )
        self._params[ticker] = dict(TICKER_PARAMS.get(ticker, DEFAULT_PARAMS))

    def _rebuild_cholesky(self) -> None:
        n = len(self._tickers)
        if n <= 1:
            self._cholesky = None
            return
        corr = np.eye(n)
        for i in range(n):
            for j in range(i + 1, n):
                rho = self._pairwise_correlation(self._tickers[i], self._tickers[j])
                corr[i, j] = corr[j, i] = rho
        self._cholesky = np.linalg.cholesky(corr)

    @staticmethod
    def _pairwise_correlation(t1: str, t2: str) -> float:
        if t1 == "TSLA" or t2 == "TSLA":
            return TSLA_CORR
        tech, finance = CORRELATION_GROUPS["tech"], CORRELATION_GROUPS["finance"]
        if t1 in tech and t2 in tech:
            return INTRA_TECH_CORR
        if t1 in finance and t2 in finance:
            return INTRA_FINANCE_CORR
        return CROSS_GROUP_CORR


class SimulatorDataSource(MarketDataSource):
    """MarketDataSource that steps a GBMSimulator every `update_interval` seconds."""

    def __init__(
        self,
        price_cache: PriceCache,
        update_interval: float = 0.5,
        event_probability: float = 0.001,
        seed: int | None = None,
    ) -> None:
        self._cache = price_cache
        self._interval = update_interval
        self._event_prob = event_probability
        self._seed = seed
        self._sim: GBMSimulator | None = None
        self._task: asyncio.Task | None = None

    async def start(
        self, tickers: list[str], price_hints: dict[str, float] | None = None
    ) -> None:
        normalized = list(dict.fromkeys(normalize_ticker(t) for t in tickers))
        self._sim = GBMSimulator(
            tickers=normalized,
            event_probability=self._event_prob,
            rng=np.random.default_rng(self._seed),
            initial_prices={normalize_ticker(k): v for k, v in (price_hints or {}).items()},
        )
        for ticker in normalized:  # seed the cache so SSE has data immediately
            self._cache.update(ticker=ticker, price=self._sim.get_price(ticker))
        self._task = asyncio.create_task(self._run_loop(), name="simulator-loop")
        logger.info("Simulator started with %d tickers", len(normalized))

    async def stop(self) -> None:
        if self._task and not self._task.done():
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        self._task = None
        logger.info("Simulator stopped")

    async def add_ticker(self, ticker: str) -> None:
        ticker = normalize_ticker(ticker)
        if self._sim is None or ticker in self._sim.get_tickers():
            return
        self._sim.add_ticker(ticker)
        self._cache.update(ticker=ticker, price=self._sim.get_price(ticker))
        logger.info("Simulator: added %s", ticker)

    async def remove_ticker(self, ticker: str) -> None:
        ticker = normalize_ticker(ticker)
        if self._sim is not None:
            self._sim.remove_ticker(ticker)
        self._cache.remove(ticker)
        logger.info("Simulator: removed %s", ticker)

    def get_tickers(self) -> list[str]:
        return self._sim.get_tickers() if self._sim else []

    async def _run_loop(self) -> None:
        while True:
            try:
                if self._sim is not None:
                    for ticker, price in self._sim.step().items():
                        self._cache.update(ticker=ticker, price=price)
            except Exception:
                logger.exception("Simulator step failed")  # never let the loop die
            await asyncio.sleep(self._interval)
```

Notes:

- **One RNG.** All randomness (normals, event draws, event sizes) comes from `self._rng`, so
  `SIM_SEED=42` reproduces a run exactly (wall-clock timestamps aside). The old code mixed the
  global `np.random` and `random` modules.
- **Seed price order:** `price_hints` (e.g. a held position's `avg_cost`) →
  `SEED_PRICES` → `synthetic_seed_price(ticker)`.
- **No locking needed.** `step()`, `add_ticker` and `remove_ticker` all run on the event loop
  thread and none of them awaits, so they can't interleave.
- **Cost:** for n = 50, one `standard_normal(50)`, one 50×50 mat-vec and 50 `exp` calls take
  well under 100 µs per tick. The Cholesky rebuild happens only when the ticker set changes.

Using the engine directly (tests, the terminal demo):

```python
import numpy as np
from app.market.simulator import GBMSimulator

sim = GBMSimulator(["AAPL", "TSLA", "PYPL"], rng=np.random.default_rng(1))
for _ in range(3):
    print(sim.step())
# {'AAPL': 190.0,  'TSLA': 250.03, 'PYPL': 125.17}
# {'AAPL': 190.0,  'TSLA': 250.05, 'PYPL': 125.17}
# {'AAPL': 189.99, 'TSLA': 250.03, 'PYPL': 125.16}   (PYPL seed = crc32-derived 125.xx)
sim.add_ticker("JPM")          # rebuilds L; JPM starts at 195.00
```

---

## 7. `massive_client.py` — the Massive source

### 7.1 Modes

| Mode | When | Call per cycle | Interval | Price written | `session_open` |
|---|---|---|---|---|---|
| `snapshot` | default; Starter plan and up | `get_snapshot_all(STOCKS, tickers=[...])`, one call for all tickers | `MASSIVE_POLL_INTERVAL` (15 s) | `lastTrade.p` → `day.c` → `min.c` | `prevDay.c` |
| `eod` | the first snapshot call returns 403 `NOT_AUTHORIZED` (free Basic plan) | `get_grouped_daily_aggs(date)`, one call for the whole market, walking back over weekends/holidays (max 5) | `max(interval, 15 min)` | `bar.close` of the latest complete trading day | `bar.open` |

The switch is one-way for the process lifetime: a plan doesn't change while the app runs.

### 7.2 Code

```python
"""Massive (formerly Polygon.io) REST client for real market data."""

from __future__ import annotations

import asyncio
import logging
import time
from datetime import UTC, date, datetime, timedelta
from typing import Literal

from massive import RESTClient
from massive.exceptions import BadResponse
from massive.rest.models import GroupedDailyAgg, SnapshotMarketType, TickerSnapshot

from .cache import PriceCache
from .interface import MarketDataSource, normalize_ticker

logger = logging.getLogger(__name__)

NS_PER_SECOND = 1_000_000_000
MS_PER_SECOND = 1_000

EOD_POLL_INTERVAL = 15 * 60  # grouped-daily data changes once a day
EOD_MAX_LOOKBACK_DAYS = 5  # each step back costs one of the 5 calls/min on Basic
ERROR_LOG_INTERVAL = 300  # repeat an identical failure at ERROR at most every 5 min
ADD_TICKER_TIMEOUT = 5.0  # cap on the immediate fetch done by add_ticker


def _extract_price(snap: TickerSnapshot) -> tuple[float, float] | None:
    """Return (price, unix_seconds) from a snapshot, or None if it has no usable price.

    lastTrade only exists on plans with trade data, so fall back to the day bar,
    then the minute bar. Units: sip_timestamp / updated are NANOSECONDS,
    min.timestamp is MILLISECONDS.
    """
    lt = snap.last_trade
    if lt is not None and lt.price:
        ts_ns = lt.sip_timestamp or snap.updated
        return lt.price, (ts_ns / NS_PER_SECOND) if ts_ns else time.time()
    if snap.day is not None and snap.day.close:
        ts_ns = snap.updated
        return snap.day.close, (ts_ns / NS_PER_SECOND) if ts_ns else time.time()
    if snap.min is not None and snap.min.close:
        ts_ms = snap.min.timestamp
        return snap.min.close, (ts_ms / MS_PER_SECOND) if ts_ms else time.time()
    return None


def _is_not_authorized(exc: BadResponse) -> bool:
    """403 'plan does not include this endpoint'. BadResponse's message is the raw body."""
    return "NOT_AUTHORIZED" in str(exc)


class MassiveDataSource(MarketDataSource):
    """Polls Massive and writes prices to the PriceCache.

    mode "snapshot": one GET /v2/snapshot/locale/us/markets/stocks/tickers per cycle
                     for all tracked tickers (Starter plan and up).
    mode "eod":      automatic fallback when the key gets 403 NOT_AUTHORIZED on
                     snapshots (free Basic plan). Uses grouped daily bars, one call
                     covers the whole market, polled every 15 min.
    """

    def __init__(
        self,
        api_key: str,
        price_cache: PriceCache,
        poll_interval: float = 15.0,
        client: RESTClient | None = None,
    ) -> None:
        self._api_key = api_key
        self._cache = price_cache
        self._interval = poll_interval
        self._client = client  # injectable for tests
        self._tickers: list[str] = []
        self._task: asyncio.Task | None = None
        self._mode: Literal["snapshot", "eod"] = "snapshot"
        self._eod_bars: dict[str, GroupedDailyAgg] = {}
        self._warned_missing: set[str] = set()
        self._last_error: tuple[str, float] | None = None

    # --- MarketDataSource ---

    async def start(
        self, tickers: list[str], price_hints: dict[str, float] | None = None
    ) -> None:
        # price_hints ignored: we only publish real prices
        if self._client is None:
            self._client = RESTClient(api_key=self._api_key)
        self._tickers = list(dict.fromkeys(normalize_ticker(t) for t in tickers))
        await self._poll_once()  # cache has data before the first request
        self._task = asyncio.create_task(self._poll_loop(), name="massive-poller")
        logger.info(
            "Massive poller started: %d tickers, mode=%s, every %.0fs",
            len(self._tickers), self._mode, self._current_interval(),
        )

    async def stop(self) -> None:
        if self._task and not self._task.done():
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        self._task = None
        logger.info("Massive poller stopped")

    async def add_ticker(self, ticker: str) -> None:
        ticker = normalize_ticker(ticker)
        if ticker in self._tickers:
            return
        self._tickers.append(ticker)
        self._warned_missing.discard(ticker)
        if self._task is None:  # not started: next start()/poll picks it up
            return
        try:  # best effort: price it now instead of waiting up to a full interval
            await asyncio.wait_for(
                self._poll_once([ticker], refetch_eod=False), timeout=ADD_TICKER_TIMEOUT
            )
        except TimeoutError:
            logger.warning("Massive: immediate fetch for %s timed out", ticker)

    async def remove_ticker(self, ticker: str) -> None:
        ticker = normalize_ticker(ticker)
        self._tickers = [t for t in self._tickers if t != ticker]
        self._cache.remove(ticker)

    def get_tickers(self) -> list[str]:
        return list(self._tickers)

    # --- Polling ---

    def _current_interval(self) -> float:
        return max(self._interval, EOD_POLL_INTERVAL) if self._mode == "eod" else self._interval

    async def _poll_loop(self) -> None:
        while True:
            await asyncio.sleep(self._current_interval())
            await self._poll_once()

    async def _poll_once(
        self, tickers: list[str] | None = None, refetch_eod: bool = True
    ) -> None:
        """One cycle. Never raises (except CancelledError): errors are logged and
        the last good prices stay in the cache."""
        wanted = list(tickers if tickers is not None else self._tickers)  # copy: the
        if not wanted or self._client is None:  # worker thread must not see mutations
            return
        try:
            if self._mode == "snapshot":
                try:
                    await self._poll_snapshot(wanted)
                except BadResponse as e:
                    if not _is_not_authorized(e):
                        raise
                    logger.warning(
                        "Massive plan has no snapshot access; switching to end-of-day "
                        "prices (refreshed every %d min). Live prices need a Starter "
                        "plan or the built-in simulator.", EOD_POLL_INTERVAL // 60,
                    )
                    self._mode = "eod"
                    await self._poll_eod(wanted, refetch=True)
            else:
                await self._poll_eod(wanted, refetch=refetch_eod)
            self._last_error = None
        except Exception as e:  # noqa: BLE001 - the loop must survive anything
            self._log_error(e)

    async def _poll_snapshot(self, tickers: list[str]) -> None:
        snapshots = await asyncio.to_thread(self._fetch_snapshots, tickers)
        seen: set[str] = set()
        for snap in snapshots:
            ticker = snap.ticker
            try:
                extracted = _extract_price(snap)
            except (AttributeError, TypeError) as e:
                logger.warning("Skipping malformed snapshot for %s: %s", ticker, e)
                continue
            if not ticker or extracted is None:
                logger.warning("Skipping snapshot for %s: no usable price", ticker)
                continue
            seen.add(ticker)
            price, ts = extracted
            prev_close = snap.prev_day.close if snap.prev_day and snap.prev_day.close else None
            self._write(ticker, price, ts, session_open=prev_close)
        self._warn_missing(set(tickers) - seen)

    async def _poll_eod(self, tickers: list[str], refetch: bool) -> None:
        if refetch or not self._eod_bars:
            bars = await asyncio.to_thread(self._fetch_latest_grouped)
            if bars:
                self._eod_bars = bars
        missing: set[str] = set()
        for ticker in tickers:
            bar = self._eod_bars.get(ticker)
            if bar is None or not bar.close:
                missing.add(ticker)
                continue
            ts = bar.timestamp / MS_PER_SECOND if bar.timestamp else time.time()
            self._write(ticker, bar.close, ts, session_open=bar.open)
        self._warn_missing(missing)

    def _write(
        self, ticker: str, price: float, ts: float, session_open: float | None
    ) -> None:
        if ticker not in self._tickers:  # removed while the request was in flight
            return
        current = self._cache.get(ticker)
        if current and current.price == round(price, 2) and current.timestamp == ts:
            return  # unchanged (market closed / EOD): don't bump version or flash "flat"
        self._cache.update(ticker, price, timestamp=ts, session_open=session_open)

    # --- Sync API calls (run in a worker thread) ---

    def _fetch_snapshots(self, tickers: list[str]) -> list[TickerSnapshot]:
        return self._client.get_snapshot_all(
            market_type=SnapshotMarketType.STOCKS, tickers=tickers
        )

    def _fetch_latest_grouped(self) -> dict[str, GroupedDailyAgg]:
        """Grouped daily bars for the most recent trading day before today (UTC).

        Weekends/holidays return no results, so walk back one day at a time.
        """
        day: date = datetime.now(UTC).date() - timedelta(days=1)
        for _ in range(EOD_MAX_LOOKBACK_DAYS):
            bars = self._client.get_grouped_daily_aggs(day.isoformat(), adjusted=True)
            if bars:
                logger.info("Massive EOD: using grouped daily bars for %s", day)
                return {b.ticker: b for b in bars if b.ticker}
            day -= timedelta(days=1)
        logger.warning("Massive EOD: no trading day found in the last %d days",
                       EOD_MAX_LOOKBACK_DAYS)
        return {}

    # --- Logging helpers ---

    def _warn_missing(self, missing: set[str]) -> None:
        for ticker in sorted(missing - self._warned_missing):
            logger.warning("Massive returned no price for %s (unknown symbol?)", ticker)
        self._warned_missing |= missing

    def _log_error(self, e: Exception) -> None:
        msg, now = f"{type(e).__name__}: {e}", time.monotonic()
        if self._last_error and self._last_error[0] == msg \
                and now - self._last_error[1] < ERROR_LOG_INTERVAL:
            logger.debug("Massive poll failed again: %s", msg)
            return
        self._last_error = (msg, now)
        logger.error("Massive poll failed: %s", msg)
```

### 7.3 Why each detail is there

- **`list(...)` copy before `to_thread`.** The worker thread joins the ticker list into the URL
  while `add_ticker` may append to `self._tickers` on the event loop. The old code passed the
  live list.
- **`_write` checks `ticker in self._tickers`.** A user can remove a ticker while a request for
  it is in flight. Without the check, the response would put it back in the cache.
- **`_write` skips unchanged prices.** When the market is closed (or always, in EOD mode),
  every poll returns the same trade. Re-writing it would bump `version` and emit an SSE frame
  with `direction: "flat"` for every ticker.
- **`_is_not_authorized` checks the body.** `BadResponse` carries only the raw response body,
  not the status code (`massive/rest/base.py`: `raise BadResponse(resp.data.decode())`). A 403
  body contains `"status":"NOT_AUTHORIZED"`. A bad key (401, `"Unknown API Key"`) does **not**
  match, so it stays in snapshot mode and keeps logging, and we never silently fall back to the
  simulator when the user asked for real data.
- **Retries.** The SDK already retries 429/5xx three times with backoff (urllib3). Anything
  still failing is logged at ERROR, once per 5 minutes for the same message, and the cache
  keeps the last good prices.
- **UTC date for EOD.** "Yesterday in UTC" is never later than the latest complete US session,
  and walking back covers weekends and holidays. This avoids depending on `tzdata` in the slim
  image. A 4-day holiday weekend costs 4 lookback calls; with the failed snapshot call that is
  5, which fits the free plan's 5 calls/min.
- **`add_ticker` waits up to 5 s.** So `POST /api/watchlist` can usually return the new price.
  On timeout the ticker is still tracked and the next poll prices it. In EOD mode the
  market-wide bars are already in memory, so adding costs no API call.

### 7.4 Timestamp units (the bug that has already happened once)

| Source field | Unit | Conversion |
|---|---|---|
| `last_trade.sip_timestamp`, `snapshot.updated` | nanoseconds | `/ 1e9` |
| `min.timestamp`, `GroupedDailyAgg.timestamp` | milliseconds | `/ 1e3` |
| `PriceUpdate.timestamp` | **seconds** | stored as-is |

`LastTrade` has **no** `.timestamp` attribute. Tests must build models with
`TickerSnapshot.from_dict(...)` / `GroupedDailyAgg.from_dict(...)`, never bare `MagicMock`s,
which accept any attribute name.

### 7.5 Example snapshot → cache

```python
snap = TickerSnapshot.from_dict({
    "ticker": "AAPL", "updated": 1700000000123456789,
    "lastTrade": {"p": 190.41, "t": 1700000000123456789},
    "prevDay": {"c": 189.17},
})
_extract_price(snap)   # (190.41, 1700000000.1234567)
# → cache.update("AAPL", 190.41, timestamp=1700000000.12, session_open=189.17)
# → PriceUpdate.session_change_percent == 0.6555
```

---

## 8. `factory.py` — choosing a source

```python
"""Factory for creating market data sources."""

from __future__ import annotations

import logging
import os

from .cache import PriceCache
from .interface import MarketDataSource
from .massive_client import MassiveDataSource
from .simulator import SimulatorDataSource

logger = logging.getLogger(__name__)


def _env_float(name: str, default: float, minimum: float) -> float:
    raw = os.environ.get(name, "").strip()
    if not raw:
        return default
    try:
        return max(float(raw), minimum)
    except ValueError:
        logger.warning("Ignoring invalid %s=%r; using %s", name, raw, default)
        return default


def _env_int(name: str) -> int | None:
    raw = os.environ.get(name, "").strip()
    try:
        return int(raw) if raw else None
    except ValueError:
        logger.warning("Ignoring invalid %s=%r", name, raw)
        return None


def create_market_data_source(price_cache: PriceCache) -> MarketDataSource:
    """MASSIVE_API_KEY set and non-empty -> Massive, otherwise the simulator.

    Returns an UNSTARTED source; nothing touches the network until start().
    """
    api_key = os.environ.get("MASSIVE_API_KEY", "").strip()
    if api_key:
        interval = _env_float("MASSIVE_POLL_INTERVAL", default=15.0, minimum=1.0)
        logger.info("Market data source: Massive API (poll every %.1fs)", interval)
        return MassiveDataSource(api_key=api_key, price_cache=price_cache,
                                 poll_interval=interval)

    seed = _env_int("SIM_SEED")
    logger.info("Market data source: GBM simulator (seed=%s)", seed)
    return SimulatorDataSource(price_cache=price_cache, seed=seed)
```

```bash
MASSIVE_API_KEY=            # empty → simulator
SIM_SEED=42                 # optional, simulator only: reproducible prices
MASSIVE_API_KEY=abc123      # → Massive
MASSIVE_POLL_INTERVAL=5     # optional, Massive only: seconds (min 1)
```

The factory returns an **unstarted** source, so creating one never touches the network.

---

## 9. `stream.py` — SSE and the history endpoint

```python
"""SSE streaming endpoint (and optional history endpoint) for live prices."""

from __future__ import annotations

import asyncio
import json
import logging
import time
from collections.abc import AsyncGenerator

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import StreamingResponse

from .cache import PriceCache
from .interface import normalize_ticker
from .models import PriceUpdate

logger = logging.getLogger(__name__)

SSE_HEADERS = {
    "Cache-Control": "no-cache",
    "Connection": "keep-alive",
    "X-Accel-Buffering": "no",  # disable proxy buffering (nginx etc.)
}


def create_stream_router(
    price_cache: PriceCache, interval: float = 0.5, heartbeat: float = 15.0
) -> APIRouter:
    """Build a fresh router per call (no module-level router, so calling this twice,
    e.g. in tests, doesn't register duplicate routes)."""
    router = APIRouter(prefix="/api/stream", tags=["streaming"])

    @router.get("/prices")
    async def stream_prices(request: Request) -> StreamingResponse:
        return StreamingResponse(
            _generate_events(price_cache, request, interval, heartbeat),
            media_type="text/event-stream",
            headers=SSE_HEADERS,
        )

    return router


def create_prices_router(price_cache: PriceCache) -> APIRouter:
    """Optional: GET /api/prices/{ticker}/history to back-fill the main chart."""
    router = APIRouter(prefix="/api/prices", tags=["prices"])

    @router.get("/{ticker}/history")
    async def price_history(ticker: str) -> dict:
        try:
            ticker = normalize_ticker(ticker)
        except ValueError as e:
            raise HTTPException(400, str(e)) from e
        points = price_cache.get_history(ticker)
        if not points and ticker not in price_cache:
            raise HTTPException(404, f"{ticker} is not being tracked")
        return {"ticker": ticker,
                "points": [{"timestamp": ts, "price": px} for ts, px in points]}

    return router


async def _generate_events(
    price_cache: PriceCache,
    request: Request,
    interval: float = 0.5,
    heartbeat: float = 15.0,
) -> AsyncGenerator[str, None]:
    """Yield SSE frames.

    The first data event holds every cached ticker; later events hold only the
    tickers whose PriceUpdate changed since the last event (delta). Idle periods
    get a comment heartbeat so proxies don't close the connection.
    """
    yield "retry: 1000\n\n"  # browser reconnects after 1 s

    client = request.client.host if request.client else "unknown"
    logger.info("SSE client connected: %s", client)
    sent: dict[str, PriceUpdate] = {}
    last_version = -1
    last_emit = time.monotonic()
    try:
        while not await request.is_disconnected():
            version = price_cache.version
            if version != last_version:
                last_version = version
                current = price_cache.get_all()
                # PriceUpdate is immutable and replaced on every write -> identity check
                changed = {t: u.to_dict() for t, u in current.items() if sent.get(t) is not u}
                sent = current
                if changed:
                    yield f"id: {version}\ndata: {json.dumps(changed)}\n\n"
                    last_emit = time.monotonic()
            if time.monotonic() - last_emit >= heartbeat:
                yield ": ping\n\n"
                last_emit = time.monotonic()
            await asyncio.sleep(interval)
        logger.info("SSE client disconnected: %s", client)
    except asyncio.CancelledError:
        logger.info("SSE stream cancelled: %s", client)
        raise
```

### 9.1 Wire format

```
retry: 1000

id: 12
data: {"AAPL": {"ticker": "AAPL", "price": 150.01, "previous_price": 150.01, "timestamp": 1796098358.71, "change": 0.0, "change_percent": 0.0, "direction": "flat", "session_open": 150.0, "session_change_percent": 0.0067}, "MSFT": {...}}

id: 14
data: {"MSFT": {"ticker": "MSFT", "price": 420.03, "previous_price": 420.04, ..., "direction": "down", ...}}

: ping
```

(Real output from the live check, abbreviated.)

- **First event = every cached ticker. Later events = only tickers that changed.** With the
  simulator every ticker changes every tick, so frames look the same as before. With Massive,
  frames are small and arrive only when something moved. On reconnect, the browser gets a
  full snapshot again.
- The client **merges** each event into its state (`prices = {...prices, ...event}`) and appends
  one sparkline point per ticker in the event. Removing a ticker is driven by the watchlist
  REST response, not by SSE.
- `: ping` comment lines are ignored by `EventSource` and keep proxies from closing idle
  connections.

### 9.2 Frontend consumer (reference)

```ts
// frontend: hooks/usePriceStream.ts
type PriceUpdate = {
  ticker: string; price: number; previous_price: number; timestamp: number;
  change: number; change_percent: number; direction: "up" | "down" | "flat";
  session_open: number | null; session_change_percent: number | null;
};

const es = new EventSource("/api/stream/prices");
es.onopen = () => setStatus("connected");
es.onerror = () => setStatus(es.readyState === EventSource.CLOSED ? "disconnected" : "reconnecting");
es.onmessage = (e) => {
  const batch: Record<string, PriceUpdate> = JSON.parse(e.data);
  setPrices((prev) => ({ ...prev, ...batch }));
  for (const u of Object.values(batch)) appendSparklinePoint(u.ticker, u.timestamp, u.price);
};
```

### 9.3 History endpoint (optional, recommended)

`GET /api/prices/{ticker}/history` → `{"ticker": "AAPL", "points": [{"timestamp": 1796098356.71, "price": 150.0}, ...]}`.
404 if the ticker isn't tracked, 400 if the symbol is invalid. The frontend calls it when a
ticker is selected for the main chart (and optionally once per watchlist ticker on page load
to pre-fill sparklines), then appends SSE points as they arrive.

---

## 10. Wiring into FastAPI

### 10.1 `main.py`

```python
# backend/app/main.py
from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.db import get_position_costs, get_watchlist_tickers, init_db   # DB layer (to build)
from app.market import (
    PriceCache, create_market_data_source, create_prices_router, create_stream_router,
)

price_cache = PriceCache()  # module level: the routers below need it at import time


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()                                           # lazy schema + seed
    positions = get_position_costs("default")           # {"AAPL": 187.20, ...} avg_cost
    tracked = sorted(set(get_watchlist_tickers("default")) | set(positions))

    source = create_market_data_source(price_cache)
    await source.start(tracked, price_hints=positions)  # simulator starts held tickers at cost
    app.state.price_cache = price_cache
    app.state.market_source = source
    try:
        yield
    finally:
        await source.stop()


app = FastAPI(title="FinAlly", lifespan=lifespan)
app.include_router(create_stream_router(price_cache))
app.include_router(create_prices_router(price_cache))
# ... portfolio / watchlist / chat / health routers, then static files mounted LAST:
# app.mount("/", StaticFiles(directory="static", html=True), name="static")
```

Dependency helpers so routes don't reach into `app.state` by hand:

```python
# backend/app/deps.py
from fastapi import Request

from app.market import MarketDataSource, PriceCache


def get_price_cache(request: Request) -> PriceCache:
    return request.app.state.price_cache


def get_market_source(request: Request) -> MarketDataSource:
    return request.app.state.market_source
```

### 10.2 Watchlist routes keep the source in sync

```python
# backend/app/routes/watchlist.py
from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel

from app import db
from app.deps import get_market_source, get_price_cache
from app.market import MarketDataSource, PriceCache, normalize_ticker

router = APIRouter(prefix="/api/watchlist", tags=["watchlist"])


class AddTicker(BaseModel):
    ticker: str


def _ticker_or_400(raw: str) -> str:
    try:
        return normalize_ticker(raw)
    except ValueError as e:
        raise HTTPException(400, str(e)) from e


@router.get("")
async def list_watchlist(cache: PriceCache = Depends(get_price_cache)):
    out = []
    for t in db.get_watchlist_tickers("default"):
        u = cache.get(t)
        out.append({"ticker": t, **(u.to_dict() if u else {"price": None})})
    return out


@router.post("", status_code=201)
async def add_to_watchlist(
    body: AddTicker,
    source: MarketDataSource = Depends(get_market_source),
    cache: PriceCache = Depends(get_price_cache),
):
    ticker = _ticker_or_400(body.ticker)
    if not db.add_watchlist("default", ticker):        # False if already present
        raise HTTPException(409, f"{ticker} is already on the watchlist")
    await source.add_ticker(ticker)                     # no-op if already tracked (position)
    u = cache.get(ticker)
    return {"ticker": ticker, **(u.to_dict() if u else {"price": None})}


@router.delete("/{ticker}", status_code=204)
async def remove_from_watchlist(ticker: str, source: MarketDataSource = Depends(get_market_source)):
    ticker = _ticker_or_400(ticker)
    if not db.remove_watchlist("default", ticker):
        raise HTTPException(404, f"{ticker} is not on the watchlist")
    if not db.has_position("default", ticker):          # keep pricing held tickers
        await source.remove_ticker(ticker)
```

### 10.3 Trades read the cache, and may extend the tracked set

```python
# backend/app/services/trading.py (excerpt)
async def price_for_trade(ticker: str, source: MarketDataSource, cache: PriceCache) -> float:
    """Fill price for a market order. Raises ValueError with a user-facing message."""
    ticker = normalize_ticker(ticker)
    if ticker not in source.get_tickers():
        await source.add_ticker(ticker)    # buying something off-watchlist: start tracking
    price = cache.get_price(ticker)
    if price is None:
        raise ValueError(f"No price available for {ticker} yet; try again shortly")
    return price

# After a SELL that closes a position in a ticker that is NOT on the watchlist:
#     await source.remove_ticker(ticker)
```

The same function is used by `POST /api/portfolio/trade` and by trades the LLM asks for, so
both go through identical validation.

### 10.4 Portfolio valuation and LLM context

```python
def value_positions(positions, cache: PriceCache) -> list[dict]:
    rows = []
    for p in positions:
        u = cache.get(p.ticker)
        price = u.price if u else p.avg_cost          # cold start / failed first Massive poll
        rows.append({
            "ticker": p.ticker, "quantity": p.quantity, "avg_cost": p.avg_cost,
            "current_price": price,
            "market_value": round(p.quantity * price, 2),
            "unrealized_pnl": round((price - p.avg_cost) * p.quantity, 2),
            "pnl_percent": round((price - p.avg_cost) / p.avg_cost * 100, 2) if p.avg_cost else 0.0,
            "price_stale": u is None,
        })
    return rows


def watchlist_context(cache: PriceCache, tickers: list[str]) -> str:
    """Compact text block for the LLM system prompt."""
    lines = []
    for t in tickers:
        u = cache.get(t)
        if u is None:
            lines.append(f"{t}: no price")
        else:
            chg = f"{u.session_change_percent:+.2f}%" if u.session_change_percent is not None else "n/a"
            lines.append(f"{t}: ${u.price:,.2f} ({chg} today)")
    return "\n".join(lines)
```

### 10.5 Snapshot task (consumer of the cache)

The 30-second `portfolio_snapshots` recorder in PLAN §7 is a second background task in the
lifespan. It only reads the cache:

```python
async def snapshot_loop(cache: PriceCache, interval: float = 30.0):
    while True:
        await asyncio.sleep(interval)
        try:
            db.record_snapshot("default", total_value(cache))
        except Exception:
            logger.exception("Portfolio snapshot failed")
```

---

## 11. Tests

Existing (unchanged and still passing): `test_models.py`, `test_cache.py`,
`test_simulator.py`, `test_simulator_source.py`, `test_factory.py`, `test_massive.py`.
New files below. Together: **97 tests pass** against the code in this document.

### 11.1 `tests/market/test_interface_contract.py`

One suite, run against both sources. Massive uses a fake client that returns real
`TickerSnapshot` objects.

```python
"""Both data sources must satisfy the same MarketDataSource contract."""

import asyncio

import pytest
from massive.rest.models import TickerSnapshot

from app.market.cache import PriceCache
from app.market.massive_client import MassiveDataSource
from app.market.simulator import SimulatorDataSource


class FakeMassiveClient:
    """Stands in for massive.RESTClient. Returns real model objects."""

    def __init__(self, prices: dict[str, float]):
        self.prices = prices
        self.calls = 0

    def get_snapshot_all(self, market_type, tickers):
        self.calls += 1
        return [
            TickerSnapshot.from_dict({
                "ticker": t,
                "updated": 1_700_000_000_000_000_000 + self.calls,
                "lastTrade": {"p": self.prices[t] + self.calls * 0.01,
                              "t": 1_700_000_000_000_000_000 + self.calls},
                "prevDay": {"c": self.prices[t]},
            })
            for t in tickers if t in self.prices
        ]


PRICES = {"AAPL": 190.0, "MSFT": 420.0, "PYPL": 70.0}


def make_simulator(cache):
    return SimulatorDataSource(cache, update_interval=0.01, seed=42)


def make_massive(cache):
    return MassiveDataSource("k", cache, poll_interval=0.01, client=FakeMassiveClient(PRICES))


@pytest.fixture(params=[make_simulator, make_massive], ids=["simulator", "massive"])
def source_and_cache(request):
    cache = PriceCache()
    return request.param(cache), cache


async def test_start_populates_cache(source_and_cache):
    source, cache = source_and_cache
    await source.start(["aapl", "MSFT"])
    try:
        assert cache.get_price("AAPL") is not None
        assert cache.get_price("MSFT") is not None
        assert sorted(source.get_tickers()) == ["AAPL", "MSFT"]
    finally:
        await source.stop()


async def test_add_is_priced_immediately_and_idempotent(source_and_cache):
    source, cache = source_and_cache
    await source.start(["AAPL"])
    try:
        await source.add_ticker("pypl")
        await source.add_ticker("PYPL")
        assert cache.get_price("PYPL") is not None
        assert source.get_tickers().count("PYPL") == 1
    finally:
        await source.stop()


async def test_remove_evicts(source_and_cache):
    source, cache = source_and_cache
    await source.start(["AAPL", "MSFT"])
    try:
        await source.remove_ticker("msft")
        await source.remove_ticker("MSFT")  # no-op
        await asyncio.sleep(0.05)  # let a few cycles run
        assert "MSFT" not in cache
        assert "MSFT" not in source.get_tickers()
    finally:
        await source.stop()


async def test_loop_updates_and_stop_halts_writes(source_and_cache):
    source, cache = source_and_cache
    await source.start(["AAPL"])
    v0 = cache.version
    await asyncio.sleep(0.05)
    assert cache.version > v0
    await source.stop()
    await source.stop()  # idempotent
    v1 = cache.version
    await asyncio.sleep(0.05)
    assert cache.version == v1


async def test_invalid_ticker_rejected(source_and_cache):
    source, _ = source_and_cache
    await source.start(["AAPL"])
    try:
        with pytest.raises(ValueError):
            await source.add_ticker("not a ticker!")
    finally:
        await source.stop()
```

### 11.2 `tests/market/test_massive_eod.py`

```python
"""Free-plan fallback: snapshot 403 -> grouped daily bars."""

from massive.exceptions import BadResponse
from massive.rest.models import GroupedDailyAgg

from app.market.cache import PriceCache
from app.market.massive_client import EOD_POLL_INTERVAL, MassiveDataSource

NOT_AUTHORIZED = '{"status":"NOT_AUTHORIZED","message":"You are not entitled to this data."}'


class FreePlanClient:
    def __init__(self):
        self.grouped_calls: list[str] = []

    def get_snapshot_all(self, market_type, tickers):
        raise BadResponse(NOT_AUTHORIZED)

    def get_grouped_daily_aggs(self, day, adjusted=True):
        self.grouped_calls.append(day)
        if len(self.grouped_calls) == 1:
            return []  # first date tried is a weekend/holiday
        return [
            GroupedDailyAgg.from_dict({"T": "AAPL", "o": 188.0, "c": 190.4, "t": 1705352400000}),
            GroupedDailyAgg.from_dict({"T": "MSFT", "o": 410.0, "c": 415.0, "t": 1705352400000}),
        ]


async def test_switches_to_eod_and_walks_back():
    cache, client = PriceCache(), FreePlanClient()
    source = MassiveDataSource("k", cache, poll_interval=15, client=client)
    await source.start(["AAPL"])
    try:
        assert source._mode == "eod"
        assert source._current_interval() == EOD_POLL_INTERVAL
        assert len(client.grouped_calls) == 2
        u = cache.get("AAPL")
        assert u.price == 190.4
        assert u.timestamp == 1705352400.0  # ms -> s
        assert u.session_open == 188.0

        # Adding a ticker reuses the cached market-wide bars: no new API call
        await source.add_ticker("MSFT")
        assert cache.get_price("MSFT") == 415.0
        assert len(client.grouped_calls) == 2
    finally:
        await source.stop()


async def test_unchanged_eod_bar_does_not_bump_version():
    cache = PriceCache()
    source = MassiveDataSource("k", cache, client=FreePlanClient())
    source._client = source._client  # injected
    source._tickers = ["AAPL"]
    await source._poll_once()
    v = cache.version
    await source._poll_once(refetch_eod=False)
    assert cache.version == v


async def test_other_errors_keep_snapshot_mode():
    class Broken:
        def get_snapshot_all(self, market_type, tickers):
            raise BadResponse('{"status":"ERROR","error":"Unknown API Key"}')

    cache = PriceCache()
    source = MassiveDataSource("k", cache, client=Broken())
    source._tickers = ["AAPL"]
    await source._poll_once()  # must not raise
    assert source._mode == "snapshot"
    assert cache.get("AAPL") is None
```

### 11.3 `tests/market/test_stream.py`

```python
"""SSE generator: first event is a full snapshot, then deltas, then heartbeats."""

import json

from app.market.cache import PriceCache
from app.market.stream import _generate_events


class FakeRequest:
    client = None

    def __init__(self, polls_before_disconnect: int):
        self.remaining = polls_before_disconnect

    async def is_disconnected(self) -> bool:
        self.remaining -= 1
        return self.remaining < 0


def parse(frame: str) -> dict:
    line = next(ln for ln in frame.splitlines() if ln.startswith("data: "))
    return json.loads(line[len("data: "):])


async def test_full_snapshot_then_delta():
    cache = PriceCache()
    cache.update("AAPL", 190.0)
    cache.update("MSFT", 420.0)
    gen = _generate_events(cache, FakeRequest(10), interval=0)

    assert await anext(gen) == "retry: 1000\n\n"
    first = parse(await anext(gen))
    assert set(first) == {"AAPL", "MSFT"}

    cache.update("AAPL", 191.0)
    second = parse(await anext(gen))
    assert set(second) == {"AAPL"}
    assert second["AAPL"]["direction"] == "up"
    await gen.aclose()


async def test_heartbeat_when_idle():
    cache = PriceCache()
    gen = _generate_events(cache, FakeRequest(5), interval=0, heartbeat=0)
    await anext(gen)  # retry
    assert await anext(gen) == ": ping\n\n"
    await gen.aclose()


async def test_router_factory_is_reentrant():
    from app.market.stream import create_stream_router

    r1, r2 = create_stream_router(PriceCache()), create_stream_router(PriceCache())
    assert len(r1.routes) == len(r2.routes) == 1
```

### 11.4 Additions to `tests/market/test_simulator.py`

```python
class TestDeterminismAndSeeding:
    def test_same_seed_same_path(self):
        import numpy as np

        a = GBMSimulator(["AAPL", "MSFT"], rng=np.random.default_rng(7))
        b = GBMSimulator(["AAPL", "MSFT"], rng=np.random.default_rng(7))
        assert [a.step() for _ in range(50)] == [b.step() for _ in range(50)]

    def test_synthetic_price_stable_and_in_range(self):
        from app.market.simulator import synthetic_seed_price

        assert synthetic_seed_price("PYPL") == synthetic_seed_price("PYPL")
        assert 50 <= synthetic_seed_price("ZZZZ") <= 300

    def test_initial_prices_override_seed(self):
        sim = GBMSimulator(["AAPL"], initial_prices={"AAPL": 123.45})
        assert sim.get_price("AAPL") == 123.45
```

### 11.5 Tests to add as the rest of the backend lands

| Test | Assertion |
|---|---|
| `PriceCache` history | `get_history` keeps at most `history_size` points, oldest first; `remove` clears it |
| `PriceCache` session baseline | first price becomes `session_open`; an explicit `session_open` overrides it and sticks |
| Watchlist route | `DELETE` of a held ticker keeps it in `source.get_tickers()` |
| Trade route | buying an untracked ticker starts tracking it and fills at the cached price |
| E2E (`SIM_SEED=1`, `LLM_MOCK=true`) | prices stream within 1 s of page load; reconnect after the server restarts |

Run:

```bash
cd backend
uv run --extra dev pytest tests/market -v
uv run --extra dev ruff check app/ tests/
```

---

## 12. Behaviour reference

### 12.1 Differences the UI must tolerate

| | Simulator | Massive snapshot | Massive EOD |
|---|---|---|---|
| Update cadence | 500 ms | `MASSIVE_POLL_INTERVAL` (15 s) | 15 min; value changes once a day |
| Unknown ticker | Gets a synthetic price | Never priced (warning logged once) | Never priced |
| Market closed | Keeps moving | Last trade, no SSE frames | Fixed |
| Data delay | n/a | 15 min (Starter/Developer), real time (Advanced) | 1 trading day |
| "Daily change" baseline | first price this process saw | previous close | that day's open |

Sparklines fill far more slowly with Massive; the history endpoint helps the main chart.

### 12.2 Errors and edge cases

| Situation | Behaviour |
|---|---|
| Empty watchlist at startup | Sources start with no tickers; SSE sends only `retry` and heartbeats |
| Trade before a price exists | `price_for_trade` raises → HTTP 400 "No price available for X yet" |
| Massive 429 / 5xx / timeout | SDK retries 3×; then ERROR log (throttled), old prices stay, retry next cycle |
| Massive bad key (401) | ERROR log every 5 min; no prices; **no** silent switch to the simulator |
| Massive 403 `NOT_AUTHORIZED` | Switch to EOD mode once, WARNING explains why |
| Malformed snapshot item | That ticker skipped, WARNING; others still written |
| Ticker removed mid-request | Response for it is discarded |
| Simulator step raises | Logged with traceback; loop continues |
| SSE client disconnects | Generator exits on the next `is_disconnected()` check (≤ 0.5 s) |
| App restart (simulator) | Held tickers start at their `avg_cost`; others at `SEED_PRICES`. Prices are not persisted |

### 12.3 Concurrency

Everything that writes the cache runs on the single event-loop thread, except Massive's HTTP
call, which runs in a worker thread and returns data. Writes from that data happen back on
the loop. The cache lock therefore guards against future changes rather than current races.
Source methods (`add_ticker`/`remove_ticker`) are called only from request handlers on the same
loop. The one await inside Massive's `add_ticker` is covered by the "removed mid-request" check.

---

## 13. Configuration summary

| Variable | Default | Effect |
|---|---|---|
| `MASSIVE_API_KEY` | empty | Non-empty selects Massive; otherwise the simulator |
| `MASSIVE_POLL_INTERVAL` | `15` | Seconds between snapshot polls (minimum 1). EOD mode uses at least 900 |
| `SIM_SEED` | unset | Integer seed for reproducible simulator prices |

| Constant | Where | Value |
|---|---|---|
| SSE interval / heartbeat | `create_stream_router(interval=, heartbeat=)` | 0.5 s / 15 s |
| Simulator tick / event probability | `SimulatorDataSource(update_interval=, event_probability=)` | 0.5 s / 0.001 |
| History length | `PriceCache(history_size=)` | 600 points |
| EOD interval / lookback | `massive_client.EOD_POLL_INTERVAL`, `EOD_MAX_LOOKBACK_DAYS` | 900 s / 5 days |
| Add-ticker fetch cap | `massive_client.ADD_TICKER_TIMEOUT` | 5 s |

---

## 14. Implementation checklist

1. Replace `models.py`, `cache.py`, `interface.py`, `simulator.py`, `massive_client.py`,
   `factory.py` and `stream.py` with the code in sections 3–9; append the two constants to
   `seed_prices.py`.
2. Update `app/market/__init__.py`:
   ```python
   from .cache import PriceCache
   from .factory import create_market_data_source
   from .interface import MarketDataSource, normalize_ticker
   from .models import PriceUpdate
   from .stream import create_prices_router, create_stream_router

   __all__ = ["PriceUpdate", "PriceCache", "MarketDataSource", "normalize_ticker",
              "create_market_data_source", "create_stream_router", "create_prices_router"]
   ```
3. Add the test files from section 11; run `pytest` and `ruff`.
4. `market_data_demo.py` needs no changes (it uses `GBMSimulator(tickers)` and the cache).
5. Add `MASSIVE_POLL_INTERVAL` and `SIM_SEED` to `.env.example` (commented out).
6. When the API layer is built, follow section 10: tracked set = watchlist ∪ positions,
   `price_hints` from positions, `normalize_ticker` at every boundary.
7. Update `backend/CLAUDE.md` and `MARKET_DATA_SUMMARY.md` with the new public API
   (`normalize_ticker`, `create_prices_router`, `get_history`, `session_open`).

