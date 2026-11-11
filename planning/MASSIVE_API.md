# Massive API (formerly Polygon.io) — Stock Price Reference

Reference for the parts of the Massive REST API that FinAlly uses (or could use) to fetch
**real-time / delayed** and **end-of-day** prices for **multiple tickers**.

> Polygon.io rebranded as **Massive.com** on 30 Oct 2025. Existing accounts, API keys and
> endpoint paths kept working. The default host is now `api.massive.com`, and the official
> Python package is `massive` (it replaces `polygon-api-client`).

Researched 2026-11-09 against the Massive docs (`massive.com/docs`) and the source of
`massive` **2.9.1** on PyPI. Field names and method signatures below come from that source.

---

## 1. Basics

| Item | Value |
|---|---|
| Base URL | `https://api.massive.com` |
| Auth (option A) | Query parameter `?apiKey=YOUR_KEY` |
| Auth (option B) | Header `Authorization: Bearer YOUR_KEY` |
| Format | JSON (some endpoints also support Apache Arrow) |
| Pagination | JSON responses include `next_url` when more pages exist. The Python client follows it automatically. |
| Ticker case | **Case-sensitive.** Always send upper-case (`AAPL`, not `aapl`). |
| Timestamps | Bars (`t` in aggregates): **Unix milliseconds**. Trades/quotes/snapshot `updated`: **Unix nanoseconds**. |

### Plans and rate limits (individual, non-professional)

| Plan | Price | Calls | Data recency | Snapshots? |
|---|---|---|---|---|
| **Stocks Basic** | $0 | **5 / minute** | **End-of-day only** | **No** |
| Stocks Starter | $29/mo | Unlimited | 15-min delayed | Yes |
| Stocks Developer | higher | Unlimited | 15-min delayed | Yes (+ trades) |
| Stocks Advanced | higher | Unlimited | **Real-time** | Yes (+ trades & quotes) |

Going over the limit returns **HTTP 429**. Asking for data your plan doesn't include returns a
non-200 response (typically **403**, `"status": "NOT_AUTHORIZED"`). Check
<https://massive.com/pricing> before relying on these numbers; they change.

**Why this matters for FinAlly:** a free key **cannot** call the snapshot endpoints. With a
free key the only useful data is end-of-day bars (sections 4–6). See
`MARKET_INTERFACE.md` §5 for how the backend handles this.

---

## 2. Python client

```bash
uv add massive          # package name on PyPI is "massive"; Python >= 3.10
```

```python
from massive import RESTClient
from massive.rest.models import SnapshotMarketType
from massive.exceptions import AuthError, BadResponse

client = RESTClient(api_key="...")   # if omitted, reads the MASSIVE_API_KEY env var
```

Constructor options worth knowing (from `massive/rest/__init__.py`):

| Arg | Default | Notes |
|---|---|---|
| `api_key` | `os.getenv("MASSIVE_API_KEY")` | Raises `AuthError` if missing |
| `connect_timeout` / `read_timeout` | `10.0` s each | |
| `retries` | `3` | urllib3 retry with backoff on 413, 429, 499, 500, 502, 503, 504 |
| `base` | `"https://api.massive.com"` | |
| `pagination` | `True` | `list_*` methods follow `next_url` automatically |

Error handling:

- `massive.exceptions.AuthError` — empty or missing API key (raised by the constructor).
- `massive.exceptions.BadResponse` — any non-200 response that is left after retries. The message
  is the raw response body, e.g. `{"status":"NOT_AUTHORIZED","message":"You are not entitled to this data..."}`.

**The client is synchronous** (urllib3). In an asyncio app, call it with
`await asyncio.to_thread(client.method, ...)` so it doesn't block the event loop.

Every method also takes `raw=True`, which returns the `urllib3.HTTPResponse` instead of model
objects. That is useful for debugging field names.

---

## 3. Snapshot — all tickers, filtered (main endpoint for live prices)

One request returns the latest trade, current day bar, latest minute bar and previous day bar
for **any number of tickers**. FinAlly's poller uses this endpoint.

```
GET /v2/snapshot/locale/us/markets/stocks/tickers?tickers=AAPL,MSFT,TSLA
```

| Param | Type | Notes |
|---|---|---|
| `tickers` | comma-separated string | Case-sensitive. Omit it to get the whole market (10,000+ tickers, a very large response). Massive says there is no hard limit on the count, but very long URLs can break. |
| `include_otc` | bool | Default `false` |

Plans: Starter and above (15-min delayed on Starter/Developer, real-time on Advanced).
**Not available on Basic.** Snapshot data is cleared at ~3:30 AM ET each day and fills back in
as exchanges report, so early-morning snapshots can be missing `day` values.

### Response

```json
{
  "status": "OK",
  "count": 1,
  "tickers": [
    {
      "ticker": "AAPL",
      "todaysChange": 1.23,
      "todaysChangePerc": 0.65,
      "updated": 1605192894630916600,
      "day":     {"o": 189.1, "h": 191.0, "l": 188.7, "c": 190.4, "v": 51234567, "vw": 190.02},
      "prevDay": {"o": 187.0, "h": 189.6, "l": 186.5, "c": 189.17, "v": 60111222, "vw": 188.3},
      "min":     {"o": 190.3, "h": 190.5, "l": 190.2, "c": 190.4, "v": 120000, "av": 51234567,
                  "t": 1684428600000, "n": 812, "vw": 190.38},
      "lastTrade": {"p": 190.41, "s": 100, "t": 1605192894630916600, "x": 4, "c": [14, 41], "i": "71675577320245"},
      "lastQuote": {"p": 190.40, "s": 3, "P": 190.42, "S": 5, "t": 1605192959994246100}
    }
  ]
}
```

| JSON | Python attribute (`TickerSnapshot`) | Meaning |
|---|---|---|
| `ticker` | `.ticker` | Symbol |
| `lastTrade.p` | `.last_trade.price` | **Latest trade price. Use this as "current price".** |
| `lastTrade.t` | `.last_trade.sip_timestamp` | Trade time, **nanoseconds** |
| `lastQuote.p` / `lastQuote.P` | `.last_quote.bid_price` / `.ask_price` | Best bid / ask (Advanced plan) |
| `day.c` | `.day.close` | Today's close so far (also a good current price if `lastTrade` is missing) |
| `prevDay.c` | `.prev_day.close` | Previous session close, the baseline for "daily change" |
| `todaysChange` / `todaysChangePerc` | `.todays_change` / `.todays_change_percent` | Change vs `prevDay.c` |
| `updated` | `.updated` | Last update, **nanoseconds** |

> ⚠️ **Gotcha:** the `LastTrade` model has **no `.timestamp` attribute**. The JSON field `t`
> maps to `.sip_timestamp`, and it is in **nanoseconds** (divide by `1e9` to get seconds).
> `lastTrade`/`lastQuote` only appear if your plan includes trades/quotes, so fall back to
> `day.close` and then `min.close`.

### Python

```python
snapshots = client.get_snapshot_all(
    market_type=SnapshotMarketType.STOCKS,   # or "stocks"
    tickers=["AAPL", "MSFT", "TSLA"],        # list or comma-separated string
)
for s in snapshots:
    price = (s.last_trade and s.last_trade.price) or (s.day and s.day.close)
    ts_ns = (s.last_trade and s.last_trade.sip_timestamp) or s.updated
    prev_close = s.prev_day.close if s.prev_day else None
    print(s.ticker, price, ts_ns / 1e9 if ts_ns else None, prev_close, s.todays_change_percent)
```

### Raw HTTP (no SDK)

```python
import os, httpx

r = httpx.get(
    "https://api.massive.com/v2/snapshot/locale/us/markets/stocks/tickers",
    params={"tickers": "AAPL,MSFT,TSLA"},
    headers={"Authorization": f"Bearer {os.environ['MASSIVE_API_KEY']}"},
    timeout=10,
)
r.raise_for_status()
for t in r.json()["tickers"]:
    print(t["ticker"], t.get("lastTrade", {}).get("p") or t["day"]["c"])
```

### Single-ticker variant

```
GET /v2/snapshot/locale/us/markets/stocks/tickers/{ticker}
```

```python
snap = client.get_snapshot_ticker(SnapshotMarketType.STOCKS, "AAPL")   # -> TickerSnapshot
```

---

## 4. Unified snapshot (v3) — alternative multi-ticker snapshot

```
GET /v3/snapshot?ticker.any_of=AAPL,MSFT,TSLA&limit=250
```

Newer endpoint that covers stocks, options, FX, crypto and indices in one schema. It takes
**at most 250 tickers per request** (`ticker.any_of`, `limit` ≤ 250) and paginates with `next_url`.
Plans: Starter and above (not Basic).

```python
for s in client.list_universal_snapshots(ticker_any_of=["AAPL", "MSFT"], limit=250):
    if s.error:                       # unknown tickers come back with error/message
        print(s.ticker, s.error); continue
    print(s.ticker, s.market_status,
          s.last_trade.price if s.last_trade else None,
          s.session.price if s.session else None,
          s.session.previous_close if s.session else None,
          s.session.change_percent if s.session else None)
```

Useful fields: `session.price`, `session.change`, `session.change_percent`,
`session.previous_close`, `session.open/high/low/close/volume`, `last_trade.price`,
`last_trade.sip_timestamp` (ns), `market_status` (`open`/`closed`/`early_trading`/`late_trading`).
Before a ticker has traded in the session, the price/change fields are **left out**, not set to 0.

FinAlly uses the v2 snapshot (section 3) because it has no 250-ticker cap and is simpler.
The v3 endpoint is a drop-in alternative if v2 is ever retired.

---

## 5. End-of-day: grouped daily bars (all tickers, one call) — works on the free plan

```
GET /v2/aggs/grouped/locale/us/market/stocks/{date}?adjusted=true
```

Returns the daily OHLCV bar for **every** US stock for one trading date in a **single request**.
This is the best end-of-day endpoint for many tickers on the 5-calls/min free plan. Filter the
results down to your watchlist on the client side.

| Param | Notes |
|---|---|
| `date` | `YYYY-MM-DD`. Weekends/holidays return `resultsCount: 0`. |
| `adjusted` | Split-adjusted, default `true` |
| `include_otc` | Default `false` |

Plans: **all, including Basic** (Basic has 2 years of history).

```json
{"status": "OK", "adjusted": true, "queryCount": 3, "resultsCount": 3,
 "results": [{"T": "AAPL", "o": 189.1, "h": 191.0, "l": 188.7, "c": 190.4,
              "v": 51234567, "vw": 190.02, "t": 1705352400000, "n": 612345}]}
```

```python
from datetime import date, timedelta

def latest_grouped_daily(client, watch: set[str], max_lookback_days: int = 6):
    """Walk back from yesterday until we hit a trading day. Returns {ticker: GroupedDailyAgg}."""
    d = date.today() - timedelta(days=1)
    for _ in range(max_lookback_days):
        bars = client.get_grouped_daily_aggs(d.isoformat(), adjusted=True)
        if bars:
            return {b.ticker: b for b in bars if b.ticker in watch}
        d -= timedelta(days=1)
    return {}

eod = latest_grouped_daily(client, {"AAPL", "MSFT", "TSLA"})
for t, bar in eod.items():
    print(t, bar.close, bar.timestamp / 1000)   # bar timestamp is in MILLISECONDS
```

`GroupedDailyAgg` attributes: `ticker, open, high, low, close, volume, vwap, timestamp (ms), transactions, otc`.

> On the Basic plan, today's bar usually shows up only after the session closes, so
> "yesterday's" date is the reliable choice during market hours. Each lookback step costs one
> of your 5 calls/min.

---

## 6. End-of-day: per-ticker endpoints

### Previous day bar

```
GET /v2/aggs/ticker/{ticker}/prev
```

All plans. Returns the most recent complete daily bar. One call per ticker, so on the free plan
10 tickers take 2+ minutes. Prefer grouped daily (section 5) for many tickers.

```python
prev = client.get_previous_close_agg("AAPL")
# massive 2.x returns a list of PreviousCloseAgg; older versions returned one object
bar = prev[0] if isinstance(prev, list) else prev
print(bar.ticker, bar.close, bar.timestamp)    # timestamp in ms
```

### Daily open/close for a specific date

```
GET /v1/open-close/{ticker}/{date}
```

Includes pre-market and after-hours prices.

```python
oc = client.get_daily_open_close_agg("AAPL", "2026-11-06", adjusted=True)
print(oc.open, oc.high, oc.low, oc.close, oc.pre_market, oc.after_hours, oc.volume)
```

---

## 7. Historical bars (custom aggregates)

```
GET /v2/aggs/ticker/{ticker}/range/{multiplier}/{timespan}/{from}/{to}
```

Any bar size (`minute`, `hour`, `day`, `week`, …) over a date range. Useful later for
back-filling the main chart with real history.

```python
# 1-minute bars for today; list_aggs paginates automatically
bars = list(client.list_aggs("AAPL", 1, "minute", "2026-11-06", "2026-11-06", limit=50000))

# Daily bars for the last ~6 months
daily = client.get_aggs("AAPL", 1, "day", "2026-05-01", "2026-11-06", adjusted=True, sort="asc")
for b in daily:
    print(b.timestamp, b.open, b.high, b.low, b.close, b.volume)   # ms timestamps
```

---

## 8. Last trade / last quote (single ticker)

```
GET /v2/last/trade/{ticker}      # needs a plan with trades (Developer+)
GET /v2/last/nbbo/{ticker}       # needs a plan with quotes (Advanced+)
```

```python
t = client.get_last_trade("AAPL");  print(t.price, t.size, t.sip_timestamp)        # ns
q = client.get_last_quote("AAPL");  print(q.bid_price, q.ask_price, q.sip_timestamp)
```

One call per ticker, so the multi-ticker snapshot is almost always the better choice.

---

## 9. WebSocket (not used by FinAlly)

Massive also streams trades/quotes/minute bars over WebSocket (`wss://socket.massive.com/stocks`,
or `delayed.massive.com` for 15-min delayed data). The plan deliberately uses REST polling
instead: it is simpler, works on every paid tier, and fits the shared price-cache design.

```python
from massive import WebSocketClient
ws = WebSocketClient(api_key="...", subscriptions=["T.AAPL", "T.MSFT"])  # T=trades, Q=quotes, AM=minute bars
ws.run(handle_msg=lambda msgs: [print(m) for m in msgs])
```

---

## 10. Choosing an endpoint

| Need | Endpoint | Calls for N tickers | Plan |
|---|---|---|---|
| Live/delayed price, many tickers | v2 snapshot `get_snapshot_all(tickers=...)` | **1** | Starter+ |
| Same, with a 250-ticker cap | v3 `list_universal_snapshots` | ⌈N/250⌉ | Starter+ |
| End-of-day close, many tickers | grouped daily `get_grouped_daily_aggs(date)` | **1** (+1 per non-trading day walked back) | **Basic** |
| Previous close, one ticker | `get_previous_close_agg` | N | Basic |
| Chart history | `list_aggs` / `get_aggs` | N | Basic (2y) |

### Polling budget

| Plan | Recommended poll interval | Reason |
|---|---|---|
| Basic (EOD) | every 15 min to 1 h, grouped daily | Data changes only once a day, and you have 5 calls/min |
| Starter / Developer | 5–15 s, snapshot | Unlimited calls, but data is 15-min delayed anyway |
| Advanced | 2–5 s, snapshot | Real-time data |

Sources: [Full Market Snapshot](https://massive.com/docs/rest/stocks/snapshots/full-market-snapshot),
[Unified Snapshot](https://massive.com/docs/rest/stocks/snapshots/unified-snapshot),
[Daily Market Summary](https://massive.com/docs/rest/stocks/aggregates/daily-market-summary),
[Previous Day Bar](https://massive.com/docs/rest/stocks/aggregates/previous-day-bar),
[REST Quickstart](https://massive.com/docs/rest/quickstart),
[Pricing](https://massive.com/pricing),
[client-python](https://github.com/massive-com/client-python).
