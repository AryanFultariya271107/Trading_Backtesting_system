# System Architecture & Project Structure Blueprint

> **Project:** Trading & Backtesting System (Indian Markets / NSE)  
> **Core Stack:** HTML + CSS + TypeScript (Vite) · TradingView `lightweight-charts` v5.4 · Python FastAPI · `NseIndiaApi` (`nse` v5.2.1) · Redis · PostgreSQL 16 + TimescaleDB

---

## 1. Critical Stack Realities & Constraints

1. **`NseIndiaApi` (`nse` v5.2.1) is HTTP polling & primarily EOD—not a WebSocket tick stream:**
   - Default client rate limit is **3 requests/second** (`pyrate-limiter`) with a single cookie session (`FileCookieStore` / `MemoryCookieStore`).
   - Historical methods (`fetch_equity_historical_data`, `fetch_historical_index_data`, `fetch_historical_fno_data`) and bhavcopies (`equity_bhavcopy`, `indices_bhavcopy`, `delivery_bhavcopy`, `fno_bhavcopy`) provide **daily (EOD)** data.
   - Real-time endpoints (`quote`, `equity_quote`, `list_indices`, `list_equity_stocks_by_index`, `option_chain`) return **point-in-time snapshots**.
   - **Architectural decision:** Isolate all NSE access inside a single **Market Data Ingester** process. Clients and backtesters read strictly from Redis/PostgreSQL. To capture intraday candles (`1m`, `5m`, `15m`) from NSE snapshots, the Ingester polls prioritized endpoints during market hours (`09:15–15:30 IST`) and aggregates candles in memory before flushing to Postgres. Wrap `nse` behind a `MarketDataProvider` interface so a broker WebSocket/historical adapter (Kite, Dhan, Upstox, Fyers) can be plugged in later without touching downstream code.
   - **Corporate Actions:** Sync `nse.actions` (splits, bonuses, dividends) and apply precomputed adjustment multipliers so backtests use split-adjusted prices while raw exchange bars stay immutable.

2. **`lightweight-charts` v5.4.0 Conventions:**
   - `UTCTimestamp` is **Unix seconds** (`Nominal<number, "UTCTimestamp">`), never milliseconds.
   - Display `Asia/Kolkata` (IST) via `timeScale.tickMarkFormatter` and `localization.timeFormatter` using `Intl.DateTimeFormat` instead of pre-shifting timestamps.
   - Use v5 APIs: `chart.addSeries(SeriesType, options, paneIndex)` for multi-pane charts, `createSeriesMarkers(series, markers)` for Buy/Sell backtest signals, `series.setData(...)` on load/prepend, and `series.update(bar)` for live WebSocket deltas.

3. **Frontend Stack Decision (HTML + CSS + Vanilla TypeScript + Vite):**
   - Keeps the lightweight mental model of plain HTML/CSS/JS while leveraging `lightweight-charts` v5's native TypeScript typings (`dist/typings.d.ts`), strict WebSocket/REST DTO contracts synced with FastAPI OpenAPI, and Web Worker message safety without framework overhead.

---

## 2. The 10 Core System Design Rules

1. **Isolate Hot, Warm, and Cold Paths:**
   - **Hot Path (Live Quotes / Ticks):** In-memory / Redis PubSub → WebSocket → `series.update()` (`<20 ms` internal handoff).
   - **Warm Path (Chart History / Watchlists):** FastAPI + Redis hot cache + indexed Postgres reads (`<50 ms`).
   - **Cold Path (Backtesting & EOD Ingestion):** Async worker pool (`Polars`/`NumPy` + Postgres `COPY`), completely off the API event loop.
2. **Database-First Read Boundary:** Users and backtest workers never call `NseIndiaApi` directly; every read goes through Cache → PostgreSQL.
3. **Provider Abstraction (Anti-Corruption Layer):** Normalize external NSE fields into canonical internal models (`NormalizedBar`, `NormalizedQuote`, `CorporateAction`) at the ingestion edge.
4. **Compute Once, Read Many (Pre-Aggregation):** Pre-roll `1m`/`1d` data into `5m`, `15m`, `1h`, `1w` using TimescaleDB Continuous Aggregates and maintain precomputed adjustment factors.
5. **Batch Writes & Binary Reads (Zero ORM in Loops):** Coalesce live writes into 2–5s bulk upserts; read backtest data via `asyncpg` binary arrays into `NumPy`/`Polars`, and write trade/equity results via Postgres `COPY`.
6. **Viewport Windowing & Delta Wire Payloads:** Load 500–1,500 bars initially, lazy-load history on pan (`subscribeVisibleLogicalRangeChange`), and stream only the updating candle over WebSocket.
7. **Downsample Large Curves (LTTB):** Use Largest-Triangle-Three-Buckets server-side to keep equity/drawdown charts ≤ 2,000 points per viewport.
8. **Idempotency & Deterministic Reproducibility:** Ingestion upserts (`ON CONFLICT DO UPDATE`) are safely re-runnable; every `backtest_run` snapshots parameters, cost model, strategy version, and `data_cutoff_ts`.
9. **Backpressure & Bounded Queues:** Coalesce rapid WebSocket updates (e.g., 150–250ms batches), drop stale intermediate ticks for slow clients, and cap worker concurrency/memory.
10. **Strict Temporal Integrity (Zero Look-Ahead Bias):** Store timestamps in UTC `TIMESTAMPTZ`; signals evaluated on bar `t` close execute no earlier than bar `t+1` open.

---

## 3. Full System Architecture

```text
                                 [ BROWSER ]
+-----------------------------------------------------------------------------+
|  Frontend (Vite + HTML + CSS + Vanilla TypeScript)                          |
|  +----------------------------------+  +----------------------------------+ |
|  | Main UI Thread                   |  | Web Worker Thread                | |
|  | - Lightweight Charts v5.4 Canvas |  | - Indicator Math (EMA/RSI/MACD)  | |
|  | - Watchlist / Strategy Drawer    |  | - Large JSON / Array Transforms  | |
|  | - Trade Ledger & Equity Curve    |  +----------------------------------+ |
|  +----------------+-----------------+---------------------------------------+
+-------------------|-----------------------------------|---------------------+
                    | HTTPS REST (/api/*)               | WSS (/ws/stream)
                    v                                   v
+-----------------------------------------------------------------------------+
|               EDGE PROXY (Vite Proxy in Dev / Nginx or Caddy in Prod)       |
+-----------------------------------+-----------------------------------------+
                                    |
                                    v
+-----------------------------------------------------------------------------+
|               API & REAL-TIME GATEWAY (FastAPI + Uvicorn Async)             |
|  - REST Controllers (Instruments, Bars, Strategies, Backtests, Watchlists)  |
|  - WebSocket Room Manager (Subscribes to Redis Pub/Sub -> Coalesced Fanout) |
|  - Singleflight Cache Shield (Prevents duplicate DB hits on cold cache)     |
+-------+---------------------------------------+-------------------+---------+
        | Enqueue Backtest                      | Read/Write        ^ Sub
        v                                       v                   |
+-------------------------------+    +------------------------------+---------+
|  BACKTEST WORKER POOL         |    |           REDIS (Hot Tier)             |
|  (ARQ + Polars / NumPy)       |    |  - quote:{SYM} Hash (<1ms Watchlist)   |
| - Signal Eval (bar[t])        |    |  - bar:forming:{SYM}:1m (Live Candle)  |
| - Next-Bar Execution (t+1)    |    |  - Cache: Hot OHLCV Slices (TTL)       |
| - Indian Brokerage/Tax Model  |    |  - Pub/Sub: ticks / bars / job_status  |
| - Metrics + LTTB Equity       |    |  - ARQ Job Queue + Distributed Locks   |
+---------------+---------------+    +------------------+---------------------+
                |                                       ^
                | Binary Array Read                     | Publish Live Updates
                | + Bulk COPY Write                     | + Forming Bar
                v                                       |
+------------------------------------+      +-----------+---------------------+
|  POSTGRESQL 16 + TIMESCALEDB       |      |  MARKET DATA INGESTER           |
|  - instruments (INT surrogate key) |<-----|  (Isolated Python Process)      |
|  - ohlcv_bars (Hypertable + Comp.) |Batch |  - 1 Shared NSE(5.2.1) Session  |
|  - Continuous Aggr (5m,15m,1h,1w)  |Upsert|  - Global 3 req/s Rate Limiter  |
|  - corporate_actions / adjustments |      |  - Tiered Poll: Bulk Index >    |
|  - backtest_runs / trades / equity |      |    Active WS Symbols > EOD Sync |
+------------------------------------+      +---------------------------------+
```

---

## 4. Target Monorepo Project Structure

```text
Trading_Backtesting_system/
├── .env.example                        # DB_URL, REDIS_URL, NSE_DATA_DIR, ENV
├── docker-compose.yml                  # Local/Prod stack: postgres(timescale), redis, api, ingester, worker
├── Makefile                            # Shortcut commands: dev, migrate, seed, test, lint
├── Planing Steps/
│   ├── Project Planing Steps.md
│   └── System Architecture & Project Structure.md
│
├── infra/
│   ├── postgres/
│   │   └── init.sql                    # Enables timescaledb, pg_trgm extensions & base roles
│   ├── nginx/
│   │   └── nginx.conf                  # Serves built frontend/dist + proxies /api & /ws
│   └── dockerfiles/
│       ├── backend.Dockerfile          # Shared Python image for api, ingester, worker
│       └── frontend.Dockerfile         # Node build -> Nginx static image
│
├── backend/
│   ├── pyproject.toml                  # fastapi, uvicorn, asyncpg, polars, numpy, redis, arq, nse
│   ├── alembic.ini                     # Database migration config
│   ├── migrations/                     # Alembic SQL migrations (tables, hypertables, continuous aggs)
│   │   └── versions/
│   │
│   ├── shared/                         # Shared across api, ingester, and backtester
│   │   ├── __init__.py
│   │   ├── config.py                   # Pydantic Settings (DB, Redis, NSE rate limits, IST TZ)
│   │   ├── types.py                    # Canonical DTOs: NormalizedBar, NormalizedQuote, Timeframe enum
│   │   ├── redis_keys.py               # Centralized key & Pub/Sub channel naming
│   │   ├── market_calendar.py          # NSE hours (09:15-15:30 IST), trading-day & holiday checks
│   │   └── db.py                       # asyncpg connection pool & Redis client factories
│   │
│   ├── app/                            # PROCESS 1: FastAPI REST + WebSocket Gateway
│   │   ├── main.py                     # App lifespan, CORS, GZip middleware, router registration
│   │   ├── dependencies.py             # DB/Redis/config dependency injection
│   │   ├── schemas/                    # Pydantic request/response contracts (source for TS types)
│   │   │   ├── market.py
│   │   │   ├── backtest.py
│   │   │   └── watchlist.py
│   │   ├── routes/
│   │   │   ├── health.py               # /health, /nse-status (ingestion freshness & circuit state)
│   │   │   ├── instruments.py          # Symbol search, metadata, date coverage
│   │   │   ├── market_data.py          # /bars (REST slice), /quotes/latest, /option-chain
│   │   │   ├── strategies.py           # List strategies & JSON parameter schemas
│   │   │   ├── backtests.py            # POST enqueue, GET summary/trades/equity (LTTB downsampled)
│   │   │   └── watchlists.py           # CRUD watchlists & saved chart preferences
│   │   ├── services/
│   │   │   ├── bar_service.py          # Redis hot-slice cache + Postgres read + forming-bar stitch
│   │   │   ├── lttb.py                 # Fast NumPy LTTB downsampling for large equity curves
│   │   │   └── singleflight.py         # Request coalescing for concurrent identical history reads
│   │   └── ws/
│   │       ├── manager.py              # Room subscriptions, coalesced frame broadcast, backpressure
│   │       └── handler.py              # /ws/stream endpoint & heartbeat ping/pong
│   │
│   ├── ingester/                       # PROCESS 2: Standalone Market Data Poller & EOD Sync
│   │   ├── runner.py                   # Orchestrates live loop (market hours) + EOD cron
│   │   ├── providers/
│   │   │   ├── base.py                 # Abstract MarketDataProvider protocol
│   │   │   └── nse_adapter.py          # Wraps nse.NSE (1 cookie store, 3 req/s throttle, retries)
│   │   ├── live_poller.py              # Priority queue: bulk index calls + active WS symbol quotes
│   │   ├── candle_builder.py           # Aggregates snapshots -> forming 1m bars -> Redis Pub/Sub
│   │   ├── batch_writer.py             # Buffers bars in memory, bulk upserts to Postgres every 2-5s
│   │   └── eod_sync.py                 # Downloads bhavcopies, delivery qty, corporate actions & adj factors
│   │
│   ├── backtester/                     # PROCESS 3: Standalone Async Compute Worker (ARQ)
│   │   ├── worker.py                   # ARQ worker entrypoint, job lifecycle, Redis progress pub
│   │   ├── data_loader.py              # Fast asyncpg binary load -> Polars/NumPy + split adjustment
│   │   ├── engine/
│   │   │   ├── base.py                 # Execution contract (strict bar[t] signal -> bar[t+1] fill)
│   │   │   ├── vectorized.py           # Fast NumPy/Polars runner for single assets & param sweeps
│   │   │   ├── event_loop.py           # Bar-by-bar portfolio engine (cash, SL/TP, multi-symbol)
│   │   │   ├── cost_model.py           # Indian costs: Brokerage, STT, NSE Txn, SEBI, Stamp, GST + Slippage
│   │   │   └── metrics.py              # CAGR, Sharpe, Sortino, MaxDD, Profit Factor, Expectancy
│   │   ├── strategies/
│   │   │   ├── registry.py             # Strategy lookup & JSON param schema export
│   │   │   ├── base.py                 # BaseStrategy interface
│   │   │   ├── ema_crossover.py        # Built-in trend strategy
│   │   │   └── rsi_mean_reversion.py   # Built-in mean-reversion strategy
│   │   └── result_writer.py            # Postgres COPY bulk insert for trades & equity curve
│   │
│   ├── scripts/                        # One-off CLI admin tasks
│   │   ├── seed_instruments.py         # Populate NSE equities & indices
│   │   ├── backfill_eod.py             # Bulk historical backfill (e.g., 5-10 yrs Nifty 500)
│   │   └── export_openapi.py           # Dumps FastAPI schema for frontend TS typegen
│   │
│   └── tests/
│       ├── unit/                       # Cost model, metrics, candle builder, no-lookahead checks
│       ├── integration/                # Postgres COPY, Redis Pub/Sub, API endpoints
│       └── fixtures/                   # Mocked NSE JSON & sample bhavcopy CSVs
│
└── frontend/                           # Vite + HTML + CSS + Vanilla TypeScript
    ├── index.html                      # App shell (CSS Grid layout: header, watchlist, chart, drawer)
    ├── package.json                    # lightweight-charts ^5.4.0, vite, typescript, openapi-typescript
    ├── tsconfig.json                   # strict: true, target: ES2022
    ├── vite.config.ts                  # /api & /ws proxy to FastAPI + Web Worker bundling
    └── src/
        ├── main.ts                     # Bootstraps state, chart, WS client, UI panels
        ├── state/
        │   └── store.ts                # Lightweight reactive store (active symbol, tf, backtest run)
        ├── styles/
        │   ├── tokens.css              # Design tokens (dark/light colors, spacing, typography)
        │   ├── layout.css              # CSS Grid terminal layout (header, watchlist, chart, drawer)
        │   └── panels.css              # Watchlist rows, forms, KPI cards, virtualized trade table
        ├── api/
        │   ├── types.ts                # Auto-generated from FastAPI OpenAPI + WS union types
        │   ├── http.ts                 # Fetch wrapper with AbortController (cancels stale symbol fetches)
        │   └── wsClient.ts             # Reconnecting WS, symbol subscription diffing, heartbeat
        ├── chart/
        │   ├── chartManager.ts         # Owns IChartApi, v5 multi-pane layout, autoSize, setData vs update
        │   ├── seriesManager.ts        # Candlestick, Volume, EMA/SMA overlays, RSI/MACD panes
        │   ├── markers.ts              # createSeriesMarkers() wrapper for Backtest Buy/Sell arrows
        │   ├── priceLines.ts           # Entry / Stop-Loss / Target horizontal lines
        │   ├── historyLoader.ts        # subscribeVisibleLogicalRangeChange lazy pagination
        │   ├── timeFormatters.ts       # UTCTimestamp helper (seconds) + Asia/Kolkata Intl formatters
        │   └── legend.ts               # rAF-throttled subscribeCrosshairMove OHLCV floating readout
        ├── workers/
        │   └── indicator.worker.ts     # Offloads EMA, SMA, RSI, MACD, Bollinger off main UI thread
        └── ui/
            ├── topbar.ts               # Symbol search modal, timeframe selector, NSE status pill
            ├── watchlist.ts            # Live LTP/% change table updated via WS ticks
            ├── backtestDrawer.ts       # Strategy selector, dynamic param inputs, capital/fee config
            ├── resultsPanel.ts         # KPI cards + secondary Equity/Drawdown chart
            └── tradeTable.ts           # Clickable trade log (jumps main chart to entry/exit time)
```

---

## 5. Component & Data Flow Details

### A. Market Data Ingester (`NseIndiaApi` Tiered Strategy)
Because `nse` `5.2.1` throttles requests to ~3 req/s:
- **Tier 1 (Bulk Snapshots):** Poll `list_indices()` and `list_equity_stocks_by_index("nifty 50")` — **1 HTTP call updates 50 stocks simultaneously**.
- **Tier 2 (Active Symbols):** Poll individual `quote(symbol)` / `option_chain(symbol)` only for symbols currently subscribed in active WebSocket rooms. Stop polling immediately when rooms empty.
- **Tier 3 (EOD Batch Sync, 16:30–18:00 IST):** Fetch `equity_bhavcopy`, `indices_bhavcopy`, `delivery_bhavcopy`, `fno_bhavcopy`, `actions`, and `holidays` once daily to finalize authoritative daily OHLCV, delivery %, and split/bonus factors.
- **Write Coalescing:** Keep forming `1m` candles in RAM + Redis (`bar:forming:{SYM}:1m`); batch-upsert closed/updated bars to Postgres every 2–5 seconds.

### B. Database Architecture (PostgreSQL 16 + TimescaleDB)

| Group | Table / View | Key Columns & Performance Design |
|---|---|---|
| **Master** | `instruments` | `id SERIAL PK`, `symbol`, `exchange`, `segment` (`EQ`/`IDX`/`FNO`), `isin`, `lot_size`, `tick_size`, `listed_from`, `delisted_at` — `pg_trgm` index on `symbol` |
| | `market_holidays` | `(holiday_date, segment)` PK — synced from `nse.holidays()` |
| | `corporate_actions` | `instrument_id`, `ex_date`, `action_type` (`SPLIT`/`BONUS`/`DIVIDEND`), `ratio_num`, `ratio_den`, `adj_factor` |
| | `price_adjustments` | Precomputed `(instrument_id, effective_from, effective_to, mult)` so split-adjusted reads never rewrite raw history |
| **Time-Series** | `ohlcv_bars` *(Hypertable)* | `(instrument_id INT, timeframe SMALLINT, ts TIMESTAMPTZ, open, high, low, close, volume BIGINT, delivery_qty BIGINT, oi BIGINT)` · **PK `(instrument_id, timeframe, ts)`** · Compressed after 30 days (`segmentby='instrument_id,timeframe'`) |
| | `cagg_5m`, `cagg_15m`, `cagg_1h`, `cagg_1w` | TimescaleDB **Continuous Aggregates** rolling up `1m` / `1d` bars automatically |
| **Backtest** | `strategies` | `id`, `code_key`, `name`, `param_schema_json`, `version` |
| | `backtest_runs` | `id UUID PK`, `strategy_id`, `universe_json`, `timeframe`, `start_ts`, `end_ts`, `params_json`, `cost_model_json`, `status`, `metrics_json`, `data_cutoff_ts` |
| | `backtest_trades` | `run_id`, `instrument_id`, `side`, `entry_ts`, `entry_price`, `exit_ts`, `exit_price`, `qty`, `fees`, `net_pnl`, `pnl_pct`, `exit_reason` · Index `(run_id, entry_ts)` |
| | `backtest_equity` | `run_id`, `ts`, `equity`, `drawdown_pct`, `cash` · **PK `(run_id, ts)`** |
| **User / UI** | `watchlists`, `watchlist_items` | Saved symbol lists driving Tier-2 live polling priorities |

### C. Key Communication Contracts

**REST Endpoints (`backend/app/routes/`):**
- `GET /api/instruments?q=REL&segment=EQ` — trigram autocomplete.
- `GET /api/bars?symbol=RELIANCE&tf=1d&before=1766000000&limit=500&adjusted=true` — returns ascending `{ time, open, high, low, close, volume }` (Unix seconds), stitching Redis forming bar when `tf=1m`.
- `POST /api/backtests` — persists `QUEUED` run in Postgres, enqueues job in Redis ARQ, returns `202 { run_id }`.
- `GET /api/backtests/{run_id}` — returns KPIs, `trades[]`, and LTTB-downsampled `equity_curve[]`.

**WebSocket Protocol (`/ws/stream`):**
- **Client → Server:** `{"op": "subscribe", "channels": ["bars:RELIANCE:1m", "quotes:NIFTY 50", "backtest:<run_id>"]}`
- **Server → Client (coalesced every 150–250ms):**
  - `{"type": "bar_update", "symbol": "RELIANCE", "tf": "1m", "bar": {"time": 1766123400, "open": 2950.1, "high": 2952.0, "low": 2949.5, "close": 2951.4, "volume": 12400}}` → passed directly to `candlestickSeries.update(bar)`.
  - `{"type": "backtest_status", "run_id": "...", "status": "RUNNING", "progress": 65}`

---

## 6. Runtime Process Topology

| Process | Entrypoint / Image | Scaling & Isolation Rule |
|---|---|---|
| `postgres` | `timescale/timescaledb:latest-pg16` | Stateful source of truth + Continuous Aggregates |
| `redis` | `redis:7-alpine` | Sub-ms quote cache, Pub/Sub fanout, ARQ queue |
| `api` | `uvicorn app.main:app --workers 2` | Stateless REST + WebSocket gateway (horizontally scalable) |
| `ingester` | `python -m ingester.runner` | **Strictly 1 instance** (protects NSE cookie store & 3 req/s budget) |
| `worker` | `arq backtester.worker.WorkerSettings` | **1 to N instances** (scale by CPU cores for parallel backtests) |
| `frontend` | `npm run dev` (dev) / Nginx static (prod) | Static bundle talking only over `/api` and `/ws` |

---

## 7. Failure Modes & Hardening Checklist

| Risk / Bottleneck | Impact if Unhandled | Safeguard |
|---|---|---|
| **NSE Cookie Expiry / 403 / 429** | Live polling breaks; charts error | Ingester handles retries + exponential backoff + session reset; UI falls back to cached Postgres/Redis data with `"Delayed / Market Closed"` badge. |
| **No Historical Intraday Data on NSE** | User requests 1-year `5m` backtest with empty bars | Store per-instrument `coverage` metadata; show clear range warnings in UI and plug broker adapter behind `MarketDataProvider` when needed. |
| **Unadjusted Split / Bonus** | False `-80%` price crash in backtest | Daily `actions` sync updates `price_adjustments`; backtester defaults to `adjusted=true`. |
| **Main-Thread Browser Freeze** | Chart lags during hover or symbol switch | Use Vite + TS, abort stale `fetch` calls via `AbortController`, run indicator math in `indicator.worker.ts`, throttle crosshair legend via `requestAnimationFrame`. |
| **Large Sweep OOM / Slow DB Writes** | Worker crashes API or stalls Postgres | Separate container memory limits, stream multi-stock universes symbol-by-symbol, write results via Postgres `COPY`. |

---

## 8. Phased Build Order

1. **Infra & Schema:** Set up `docker-compose.yml` (TimescaleDB + Redis) and Alembic migration `001` (`instruments`, `ohlcv_bars` hypertable, `corporate_actions`, `backtest_*`).
2. **Ingester & Historical Seed:** Build `nse_adapter.py`, `seed_instruments.py`, and `backfill_eod.py` to load 5–10 years of Nifty 50 daily bars + corporate actions.
3. **API + Live Chart:** Build `/api/bars`, `/ws/stream`, and `frontend/` (Vite + TS + `lightweight-charts` v5) for live quotes & multi-pane charts.
4. **Backtesting Engine:** Implement `data_loader.py`, `vectorized.py`, `cost_model.py`, `ema_crossover.py`, and ARQ `worker.py`, then connect `backtestDrawer.ts`, `markers.ts`, and `resultsPanel.ts`.
