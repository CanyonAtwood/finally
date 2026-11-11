# Market Simulator — Approach and Code Structure

The default market data source, used whenever `MASSIVE_API_KEY` is empty. It produces
believable live stock prices in-process, with no network, no API key and no cost. It plugs into
the unified interface described in `MARKET_INTERFACE.md`.

Code: `backend/app/market/simulator.py` (engine and data source) and
`backend/app/market/seed_prices.py` (parameters). It is implemented. This document describes
it and lists the small improvements that remain (§9).

---

## 1. Goals

| Goal | How |
|---|---|
| Looks like a real market | Geometric Brownian motion (log-normal, never negative) with realistic per-ticker volatility |
| Stocks move together | Correlated random shocks via Cholesky decomposition of a sector correlation matrix |
| Some drama for demos | Rare random "events": sudden 2–5% jumps up or down |
| Smooth streaming | One step every 500 ms, matching the SSE cadence |
| Any ticker works | Unknown symbols get a plausible random seed price and default parameters |
| Cheap | One small numpy matrix-vector product per tick (n < 50) |
| Testable | Pure engine class (`GBMSimulator`) kept separate from the async/cache wrapper |

Non-goals: order-book microstructure, bid/ask spreads, volume, market hours, mean reversion.

---

## 2. The math

### 2.1 Geometric Brownian motion

Each tick, each ticker's price is multiplied by a log-normal factor:

```
S(t+Δt) = S(t) · exp( (μ − σ²/2)·Δt + σ·√Δt·Z )
```

| Symbol | Meaning | Value |
|---|---|---|
| `μ` | annualized drift | 0.03–0.08 per ticker |
| `σ` | annualized volatility | 0.17 (V) to 0.50 (TSLA) |
| `Δt` | one tick as a fraction of a trading year | `0.5 / (252 · 6.5 · 3600)` ≈ **8.48 × 10⁻⁸** |
| `Z` | correlated standard normal draw | from §2.2 |

Why it looks right:

- **Per-tick move** for AAPL (σ = 0.22): σ·√Δt ≈ 0.0064% ≈ **1.2¢** on $190. That means small,
  frequent flashes, which is what the UI wants.
- **Over a simulated trading day** (46,800 ticks ≈ 6.5 h of wall-clock time): σ/√252 ≈ **1.4%**,
  a normal daily range for a large-cap stock.
- The `−σ²/2` term (Itô correction) makes the *expected* price grow at `μ` instead of being
  biased upward. `exp(...)` guarantees the price stays positive.
- Time runs at 1:1 with trading hours. The simulator does **not** speed time up, so the drift
  `μ` is invisible within a session. Volatility and events provide the motion.

### 2.2 Correlated moves (Cholesky)

Real stocks in the same sector move together. With `n` tickers, we build a correlation matrix
`C` (n × n, ones on the diagonal), factor it once as `C = L·Lᵀ`, and each tick:

```python
z_independent = np.random.standard_normal(n)
z_correlated  = L @ z_independent            # Cov(z_correlated) == C
```

Pairwise correlation rules (`seed_prices.py`):

| Pair | ρ |
|---|---|
| Both in **tech** {AAPL, GOOGL, MSFT, AMZN, META, NVDA, NFLX} | 0.6 |
| Both in **finance** {JPM, V} | 0.5 |
| Anything involving **TSLA** | 0.3 (it does its own thing) |
| Cross-sector, or any unknown/added ticker | 0.3 |

This matrix is positive definite for any mix of these values, so the Cholesky factorization
always succeeds. `L` is rebuilt (O(n³), tiny for n < 50) only when a ticker is added or removed,
never per tick.

### 2.3 Random events

After the GBM step, each ticker independently has a probability `p = 0.001` per tick of a shock:

```python
if random.random() < event_probability:
    price *= 1 + random.choice([-1, 1]) * random.uniform(0.02, 0.05)
```

With 10 tickers at 2 ticks/s that is **one event about every 50 seconds** somewhere on the
watchlist. That keeps a demo lively, and an event is visible as a jump on the sparkline. Events
are permanent level shifts with no reversion, like a news reaction.

---

## 3. Parameters (`seed_prices.py`)

```python
SEED_PRICES = {"AAPL": 190.00, "GOOGL": 175.00, "MSFT": 420.00, "AMZN": 185.00,
               "TSLA": 250.00, "NVDA": 800.00, "META": 500.00, "JPM": 195.00,
               "V": 280.00, "NFLX": 600.00}

TICKER_PARAMS = {                       # sigma = annual vol, mu = annual drift
    "AAPL": {"sigma": 0.22, "mu": 0.05},  "GOOGL": {"sigma": 0.25, "mu": 0.05},
    "MSFT": {"sigma": 0.20, "mu": 0.05},  "AMZN":  {"sigma": 0.28, "mu": 0.05},
    "TSLA": {"sigma": 0.50, "mu": 0.03},  "NVDA":  {"sigma": 0.40, "mu": 0.08},
    "META": {"sigma": 0.30, "mu": 0.05},  "JPM":   {"sigma": 0.18, "mu": 0.04},
    "V":    {"sigma": 0.17, "mu": 0.04},  "NFLX":  {"sigma": 0.35, "mu": 0.05},
}
DEFAULT_PARAMS = {"sigma": 0.25, "mu": 0.05}          # for tickers added at runtime

CORRELATION_GROUPS = {"tech": {...}, "finance": {"JPM", "V"}}
INTRA_TECH_CORR, INTRA_FINANCE_CORR, CROSS_GROUP_CORR, TSLA_CORR = 0.6, 0.5, 0.3, 0.3
```

To tune the feel of the market, edit this file only. Higher `sigma` gives jumpier prices.
Edit `event_probability` (constructor argument) for more or less drama.

---

## 4. Code structure

Two classes with separate concerns:

```
GBMSimulator            pure, synchronous, no I/O; easy to unit-test
   ▲ owns
SimulatorDataSource     MarketDataSource implementation: asyncio task + PriceCache writes
```

### 4.1 `GBMSimulator` (engine)

```python
class GBMSimulator:
    TRADING_SECONDS_PER_YEAR = 252 * 6.5 * 3600          # 5,896,800
    DEFAULT_DT = 0.5 / TRADING_SECONDS_PER_YEAR           # ≈ 8.48e-8

    def __init__(self, tickers: list[str], dt: float = DEFAULT_DT,
                 event_probability: float = 0.001) -> None

    def step(self) -> dict[str, float]          # advance every ticker one tick → {ticker: price (2dp)}
    def add_ticker(self, ticker: str) -> None   # no-op if present; rebuilds Cholesky
    def remove_ticker(self, ticker: str) -> None
    def get_price(self, ticker: str) -> float | None
    def get_tickers(self) -> list[str]

    # internals
    _tickers: list[str]                    # order == row order of the Cholesky matrix
    _prices: dict[str, float]              # full-precision prices (not rounded)
    _params: dict[str, dict[str, float]]
    _cholesky: np.ndarray | None           # None when n <= 1
    _add_ticker_internal(ticker)           # batch add without rebuilding
    _rebuild_cholesky()
    _pairwise_correlation(t1, t2) -> float # static; sector rules from §2.2
```

The hot path (`step`):

```python
def step(self) -> dict[str, float]:
    n = len(self._tickers)
    if n == 0:
        return {}
    z = np.random.standard_normal(n)
    if self._cholesky is not None:
        z = self._cholesky @ z
    out = {}
    for i, t in enumerate(self._tickers):
        mu, sigma = self._params[t]["mu"], self._params[t]["sigma"]
        self._prices[t] *= math.exp((mu - 0.5 * sigma**2) * self._dt
                                    + sigma * math.sqrt(self._dt) * z[i])
        if random.random() < self._event_prob:
            self._prices[t] *= 1 + random.choice([-1, 1]) * random.uniform(0.02, 0.05)
        out[t] = round(self._prices[t], 2)
    return out
```

Internal prices keep full precision. Only the *output* is rounded. Rounding the internal state
would make sub-cent moves vanish and the walk would get stuck.

New tickers: `SEED_PRICES.get(t, random.uniform(50, 300))` and
`TICKER_PARAMS.get(t, DEFAULT_PARAMS)`.

### 4.2 `SimulatorDataSource` (adapter)

```python
class SimulatorDataSource(MarketDataSource):
    def __init__(self, price_cache: PriceCache, update_interval: float = 0.5,
                 event_probability: float = 0.001) -> None

    async def start(self, tickers):      # build GBMSimulator, write seed prices to cache, spawn task
    async def stop(self):                # cancel task, await it, swallow CancelledError (idempotent)
    async def add_ticker(self, ticker):  # sim.add_ticker + write its first price to cache at once
    async def remove_ticker(self, ticker):  # sim.remove_ticker + cache.remove
    def get_tickers(self)

    async def _run_loop(self):
        while True:
            try:
                for ticker, price in self._sim.step().items():
                    self._cache.update(ticker=ticker, price=price)
            except Exception:
                logger.exception("Simulator step failed")   # never let the loop die
            await asyncio.sleep(self._interval)
```

All of this runs on the event loop thread. `step()` takes microseconds, so it doesn't need a
worker thread. `add_ticker`/`remove_ticker` are called from request handlers on the same loop,
so they can never interleave with a `step()` and need no extra locking.

---

## 5. Lifecycle

```
app startup ─▶ factory → SimulatorDataSource(cache)
            ─▶ await source.start(watchlist ∪ positions)
                 ├─ GBMSimulator(tickers)  → seed prices, build Cholesky
                 ├─ cache.update(t, seed)  for each ticker   (SSE has data instantly)
                 └─ create_task(_run_loop)  ── every 0.5s: step() → cache.update(...)
user adds "PYPL" ─▶ source.add_ticker("PYPL") → rebuild L, cache gets a price at once
user removes     ─▶ source.remove_ticker(t)   → rebuild L, cache.remove(t)
app shutdown    ─▶ await source.stop()
```

Prices are **not persisted**. On every restart the simulator starts again from `SEED_PRICES`.
This is fine for a demo, but positions bought at a drifted price will show a jump in P&L after
a restart (see §9.3).

---

## 6. Interaction with the price cache and SSE

- `PriceCache.update` rounds to 2 dp and derives `previous_price` and `direction` from the last
  cached value. A tick that moves less than half a cent shows as `flat`, so the UI doesn't flash.
- The cache `version` goes up on every write. The simulator writes every 500 ms, so every SSE
  tick has fresh data.
- The first cache write for a ticker has `previous_price == price` (`flat`).

---

## 7. Performance

For n tickers per tick: one `standard_normal(n)`, one n×n mat-vec, and n `exp` calls in Python.
At n = 50 that is well under 100 µs. A Cholesky rebuild at n = 50 is under 1 ms and happens only
on watchlist changes.

---

## 8. Testing (`backend/tests/market/test_simulator*.py`)

| Test | Assertion |
|---|---|
| Prices stay positive | 10,000 steps, all > 0 |
| Output shape | `step()` returns exactly the tracked tickers, values rounded to 2 dp |
| Volatility calibration | With `event_probability=0`, the std of the log returns over many steps ≈ σ·√Δt (±10%) |
| Correlation | With `event_probability=0` and a larger `dt`, the sample correlation of AAPL/MSFT log returns ≈ 0.6, and JPM/AAPL ≈ 0.3 |
| Cholesky | `L @ L.T` ≈ C. n ∈ {0, 1} → `_cholesky is None` with no error |
| Events | `event_probability=1.0` → every tick's move is roughly 2–5% in size (allow for the tiny GBM part, e.g. ≥ 1.9%) |
| Add/remove | Idempotent. Unknown ticker gets a price in [50, 300] and `DEFAULT_PARAMS` |
| Data source | `start` fills the cache, the loop updates it, `add_ticker` is priced at once, `remove_ticker` evicts, `stop` is idempotent |

For statistical tests, seed both RNGs (`np.random.seed(...)`, `random.seed(...)`) or inject an
RNG (§9.1) so they can't flake.

---

## 9. Possible improvements (small, optional)

| # | Change | Benefit |
|---|---|---|
| 9.1 | Inject a single `rng: np.random.Generator` (constructor arg) and use it for normals, events and seed prices, instead of the global `np.random` and `random` | Deterministic tests and reproducible E2E runs (e.g. `SIM_SEED` env var) |
| 9.2 | Derive the random seed price for an unknown ticker from a hash of its symbol | Removing and re-adding a ticker gives the same starting price, not a new random one |
| 9.3 | When starting up, if the user holds positions, seed those tickers at their `avg_cost` (or the last recorded trade price) instead of `SEED_PRICES` | No artificial P&L jump after a container restart |
| 9.4 | Expose each ticker's seed price as `session_open` (see `MARKET_INTERFACE.md` §9.6) | Gives "change since session start %" for the watchlist |
| 9.5 | Optional `SIM_SPEED` multiplier on `dt` | Faster demos where drift and trends become visible |
