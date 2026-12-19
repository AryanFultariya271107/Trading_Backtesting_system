# System Architecture & Project Structure Blueprint

> **Project:** Trading & Backtesting System (Indian Markets / NSE)  
> **Core Stack:** HTML + CSS + TypeScript (Vite) · TradingView `lightweight-charts` v5.4 · Python FastAPI · `NseIndiaApi` (`nse` v5.2.1) · Future Legal Broker WebSocket Feed · Redis · PostgreSQL 16 + TimescaleDB

---

## 1. Critical Stack Realities & Design Choices

1. **`nse_sync` (`NseIndiaApi` / `nse` v5.2.1) and `realtime_feed` (Broker WebSocket) are separate services:**
   - **`NseIndiaApi` (`nse` v5.2.1)** is HTTP polling & primarily EOD/reference data:
     - Default rate limit is **3 requests/second** (`pyrate-limiter`) with a single cookie session (`FileCookieStore` / `MemoryCookieStore`).
     - Historical methods (`fetch_equity_historical_data`, `fetch_historical_index_data`, `fetch_historical_fno_data`) and bhavcopies (`equity_bhavcopy`, `indices_bhavcopy`, `delivery_bhavcopy`, `fno_bhavcopy`) provide **daily (EOD)** data.
     - Snapshot endpoints (`quote`, `equity_quote`, `list_indices`, `list_equity_stocks_by_index`, `option_chain`) return **point-in-time snapshots** (`~1–3s` realistic refresh, not sub-second ticks).
   - **Broker WebSocket API (future legal feed — Kite, Dhan, Upstox, Fyers, etc.):**
     - Provides true low-latency live ticks and intraday historical bars using broker-specific numeric/exchange tokens (`instrument_token` / `security_id`).
   - **Architectural decision:** Keep **`nse_sync`** (reference, official EOD, delivery %, corporate actions, holidays) and **`realtime_feed`** (Broker WebSocket + optional dev polling fallback) as **completely separate processes** that never share runtime loops or external SDK code. Even after adding a broker feed, `nse_sync` continues running independently for free NSE reference & official EOD reconciliation.

2. **Database Separation — Option 1 (Separate PostgreSQL Schemas in 1 TimescaleDB Database):**
   - Run **one** PostgreSQL 16 + TimescaleDB database (`trading_db`) partitioned cleanly into **3 isolated schemas**:
     - **`nse.*`** — Official exchange master data, holidays, corporate actions, adjustments, and EOD daily/F&O bars.
     - **`realtime.*`** — Broker/live provider token mappings, live ticks (optional short retention), and `1m` intraday bars + continuous aggregates (`5m`, `15m`, `1h`).
     - **`backtest.*`** — Strategies, backtest runs, trade logs, equity curves, and user watchlists.
   - **Why Schemas over Separate DBs:** Preserves strict ownership & role separation per service (`nse_sync` writes `nse.*`; `realtime_feed` writes `realtime.*`; `backtester` writes `backtest.*`) while keeping **foreign keys (`instrument_id`)** and **single-query SQL joins** (stitching `nse.daily_bars` + `realtime.intraday_bars` + `nse.corporate_actions`) fast and atomic.

3. **Accuracy + Speed Strategy (Commit-First + Push + EOD Reconciliation):**
   - For `NseIndiaApi` polling (or `1m` bar commits), **Commit-First + Push** ensures the chart never displays unpersisted bars: write/upsert into Postgres first (`~2–5 ms`), then emit the committed bar immediately via `LISTEN/NOTIFY` or Redis Pub/Sub to FastAPI WebSockets (`series.update()`).
   - When a high-rate Broker WebSocket (`500+ ticks/sec`) is active later, live ticks flow through **Redis Pub/Sub → WS** immediately while `realtime_feed` flushes `1m` bar upserts to `realtime.intraday_bars` on a configurable `1–2s` cadence.
   - **EOD Reconciliation:** After market close (`16:30+ IST`), `nse_sync` fetches official `equity_bhavcopy` / `indices_bhavcopy` so authoritative NSE settlement closes always supersede live approximations (`source_priority` guard).

4. **`lightweight-charts` v5.4.0 & Frontend Stack (HTML + CSS + Vanilla TypeScript + Vite):**
   - `UTCTimestamp` is **Unix seconds** (`Nominal<number, "UTCTimestamp">`), never milliseconds.
   - Display `Asia/Kolkata` (IST) via `timeScale.tickMarkFormatter` and `localization.timeFormatter` using `Intl.DateTimeFormat` instead of pre-shifting timestamps.
   - Use v5 APIs: `chart.addSeries(SeriesType, options, paneIndex)`, `createSeriesMarkers(series, markers)`, `series.setData(...)` on load/prepend, and `series.update(bar)` for live WebSocket deltas.
   - Vanilla TS + Vite gives strict compile-time safety against `dist/typings.d.ts` and FastAPI OpenAPI types with zero framework overhead.

---

## 2. The 10 Core System Design Rules

1. **Isolate Hot, Warm, and Cold Paths:**
   - **Hot Path (Live Ticks / Forming Bars):** Redis PubSub (or Postgres `NOTIFY` for MVP) → FastAPI WS → `series.update()` (`<20 ms` internal handoff).
   - **Warm Path (Chart History / Watchlists):** FastAPI + Redis hot cache + indexed Postgres reads (`<50 ms`).
   - **Cold Path (Backtesting & EOD Ingestion):** Async worker pool (`Polars`/`NumPy` + Postgres `COPY`), completely off the API loop.
2. **Database-First Read Boundary:** Frontend and backtest workers never call `NseIndiaApi` or Broker APIs directly; every read goes through Cache → PostgreSQL.
3. **Separate Data Pipelines & Canonical Internal Types:** `nse_sync` and `realtime_feed` run independently and translate external payloads into canonical DTOs (`NormalizedBar`, `NormalizedTick`, `CorporateAction`) mapped to internal `instrument_id`.
4. **Schema-Level Ownership + Source Priority:** `nse_sync` owns `nse.*`, `realtime_feed` owns `realtime.*`, `backtester` owns `backtest.*`. High-priority official records (`nse_bhavcopy` = 100) can never be overwritten by lower-priority live polling (`nse_poll` = 20).
5. **Compute Once, Read Many (Pre-Aggregation):** Pre-roll `1m`/`1d` bars into `5m`, `15m`, `1h`, `1w` using TimescaleDB Continuous Aggregates and maintain precomputed corporate-action adjustment multipliers.
6. **Batch Writes & Binary Reads (Zero ORM in Loops):** Flush batched bar writes efficiently; read backtest data via `asyncpg` binary arrays into `NumPy`/`Polars`, and write trade/equity results via Postgres `COPY`.
7. **Viewport Windowing & Delta Wire Payloads:** Load 500–1,500 bars initially, lazy-load older history on pan (`subscribeVisibleLogicalRangeChange`), and stream only the single updating bar over WebSocket.
8. **Downsample Large Curves (LTTB):** Apply Largest-Triangle-Three-Buckets server-side so equity/drawdown charts return ≤ 2,000 points per viewport.
9. **Idempotency & Deterministic Reproducibility:** All ingestion upserts (`ON CONFLICT DO UPDATE`) are safely re-runnable; every `backtest.runs` row snapshots strategy version, params, cost model, and `data_cutoff_ts`.
10. **Strict Temporal Integrity (Zero Look-Ahead Bias):** Store all timestamps in UTC `TIMESTAMPTZ`; filter out pre-open/post-close noise from regular-session candles; signals on bar `t` close execute no earlier than bar `t+1` open.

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
| - Reads nse.* + realtime.*    |    |  - bar:forming:{SYM}:1m (Live Candle)  |
| - Writes backtest.* via COPY  |    |  - Cache: Hot OHLCV Slices (TTL)       |
| - Indian Brokerage/Tax Model  |    |  - Pub/Sub: ticks / bars / job_status  |
+---------------+---------------+    |  - ARQ Job Queue + Distributed Locks   |
                |                    +----------+-------------------+---------+
                | Binary Read / COPY            ^                   ^
                v                               | Publish           | Publish
+----------------------------------------+      | EOD Events        | Live Bars
|   POSTGRESQL 16 + TIMESCALEDB          |      |                   |
|   (1 DB: trading_db, 3 Schemas)        |      |                   |
|                                        |      |                   |
|  [ Schema: nse.* ]                     |      |                   |
|   - instruments, holidays, actions     |<-----+-----+             |
|   - daily_bars (Hypertable), fno_bars  |            |             |
|                                        |            |             |
|  [ Schema: realtime.* ]                |            |             |
|   - provider_map, intraday_bars (1m)   |<-----------+-------------+---------+
|   - Continuous Aggr (5m, 15m, 1h)      |            |                       |
|                                        |            |                       |
|  [ Schema: backtest.* ]                |            |                       |
|   - strategies, runs, trades, equity   |            |                       |
+----------------------------------------+            |                       |
                                                      |                       |
                                    +-----------------+----+  +---------------+---------------+
                                    |  PROCESS A: nse_sync |  | PROCESS B: realtime_feed      |
                                    |  (NseIndiaApi 5.2.1) |  | (Legal Broker WS / Dev Poll)  |
                                    | - 1 Cookie Session   |  | - Brokers: Kite / Dhan / etc. |
                                    | - Global 3 req/s cap |  | - Optional nse_poll_dev       |
                                    | - Bhavcopy & Actions |  | - CandleBuilder (1m bars)     |
                                    +----------------------+  +-------------------------------+
```

---

## 4. Target Monorepo Project Structure

```text
Trading_Backtesting_system/
├── .env.example                        # DB_URL, REDIS_URL, NSE_DATA_DIR, REALTIME_PROVIDER
├── .gitignore                          # Ignores .venv/, node_modules/, dist/, .env, cookies.txt, data/
├── docker-compose.yml                  # postgres(timescale), redis, api, nse_sync, realtime_feed, worker
├── Makefile                            # Shortcut commands: dev, migrate, seed, test, lint
├── Planing Steps/
│   ├── Project Planing Steps.md
│   └── System Architecture & Project Structure.md
│
├── infra/
│   ├── postgres/
│   │   └── init.sql                    # Enables timescaledb & pg_trgm, creates nse/realtime/backtest schemas
│   ├── nginx/
│   │   └── nginx.conf                  # Serves built frontend/dist + proxies /api & /ws
│   └── dockerfiles/
│       ├── backend.Dockerfile          # Shared Python image for api, nse_sync, realtime_feed, worker
│       └── frontend.Dockerfile         # Node build -> Nginx static image
│
├── backend/
│   ├── pyproject.toml                  # fastapi, uvicorn, asyncpg, polars, numpy, redis, arq, nse
│   ├── alembic.ini                     # Database migration config
│   ├── migrations/                     # Alembic SQL migrations across nse, realtime, backtest schemas
│   │   └── versions/
│   │
│   ├── shared/                         # Shared across api, nse_sync, realtime_feed, backtester
│   │   ├── __init__.py
│   │   ├── config.py                   # Pydantic Settings (DB, Redis, NSE limits, IST TZ, provider mode)
│   │   ├── types.py                    # Canonical DTOs: NormalizedBar, NormalizedTick, Timeframe enum
│   │   ├── redis_keys.py               # Centralized key & Pub/Sub channel naming
│   │   ├── market_calendar.py          # NSE hours (09:15-15:30 IST), trading-day & holiday checks
│   │   └── db.py                       # asyncpg connection pool & Redis client factories
│   │
│   ├── nse_sync/                       # PROCESS 1: NseIndiaApi Service (Writes strictly to nse.*)
│   │   ├── runner.py                   # Scheduled syncs: holidays, instruments, actions, EOD bhavcopy
│   │   ├── client.py                   # Single NSE(5.2.1) session, FileCookieStore, 3 req/s throttle
│   │   ├── instruments_sync.py         # Syncs NSE equities, indices, ISINs, lot sizes, holidays
│   │   ├── historical_backfill.py      # Backfills daily OHLCV (fetch_equity_historical_data / bhavcopy)
│   │   ├── actions_sync.py             # Syncs splits/bonuses/dividends & recomputes price_adjustments
│   │   └── eod_job.py                  # Post-market reconciliation (equity, indices, delivery, fno bhavcopy)
│   │
│   ├── realtime_feed/                  # PROCESS 2: Live Stream Service (Writes strictly to realtime.*)
│   │   ├── runner.py                   # Manages live feed lifecycle, reconnects & heartbeats
│   │   ├── brokers/                    # Isolated legal broker WebSocket implementations (future-ready)
│   │   │   ├── base.py                 # LiveFeedProvider Protocol (connect, subscribe, on_tick)
│   │   │   ├── kite_ws.py              # (Future) Zerodha Kite WebSocket adapter
│   │   │   ├── dhan_ws.py              # (Future) Dhan / Upstox / Fyers WebSocket adapter
│   │   │   └── nse_poll_dev.py         # (Optional dev) Low-rate NSE quote poller before broker API
│   │   ├── candle_builder.py           # Normalizes cumulative/tick volume -> 1m OHLCV bars
│   │   └── persistence.py              # Commit-First / configurable batch upsert + Redis Pub/Sub publish
│   │
│   ├── app/                            # PROCESS 3: FastAPI REST + WebSocket Gateway
│   │   ├── main.py                     # App lifespan, CORS, GZip middleware, router registration
│   │   ├── dependencies.py             # DB/Redis/config dependency injection
│   │   ├── schemas/                    # Pydantic request/response contracts (source for TS types)
│   │   │   ├── market.py
│   │   │   ├── backtest.py
│   │   │   └── watchlist.py
│   │   ├── routes/
│   │   │   ├── health.py               # /health, /feed-status (nse_sync & realtime_feed health)
│   │   │   ├── instruments.py          # Symbol search, metadata, date coverage across schemas
│   │   │   ├── market_data.py          # /bars (stitches nse.* + realtime.*), /quotes/latest
│   │   │   ├── strategies.py           # List strategies & JSON parameter schemas
│   │   │   ├── backtests.py            # POST enqueue, GET summary/trades/equity (LTTB downsampled)
│   │   │   └── watchlists.py           # CRUD watchlists & saved chart preferences
│   │   ├── services/
│   │   │   ├── bar_service.py          # Redis cache + Postgres read (nse.daily_bars / realtime.intraday)
│   │   │   ├── lttb.py                 # Fast NumPy LTTB downsampling for large equity curves
│   │   │   └── singleflight.py         # Request coalescing for concurrent identical history reads
│   │   └── ws/
│   │       ├── manager.py              # Room subscriptions, coalesced frame broadcast, backpressure
│   │       └── handler.py              # /ws/stream endpoint & heartbeat ping/pong
│   │
│   ├── backtester/                     # PROCESS 4: Standalone Async Compute Worker (ARQ)
│   │   ├── worker.py                   # ARQ worker entrypoint, job lifecycle, Redis progress pub
│   │   ├── data_loader.py              # Fast asyncpg binary load from nse.* / realtime.* + adjustments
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
│   │   └── result_writer.py            # Postgres COPY bulk insert into backtest.*
│   │
│   ├── scripts/                        # One-off CLI admin tasks
│   │   ├── seed_instruments.py         # Populate NSE equities & indices into nse.instruments
│   │   ├── backfill_eod.py             # Bulk historical backfill (e.g., 5-10 yrs Nifty 500)
│   │   └── export_openapi.py           # Dumps FastAPI schema for frontend TS typegen
│   │
│   └── tests/
│       ├── unit/                       # Cost model, metrics, candle builder, no-lookahead checks
│       ├── integration/                # Postgres COPY, Redis Pub/Sub, cross-schema joins, API
│       └── fixtures/                   # Mocked NSE JSON, broker tick payloads & bhavcopy CSVs
│
└── frontend/                           # Vite + HTML + CSS + Vanilla TypeScript
    ├── index.html                      # App shell
    ├── package.json                    # lightweight-charts ^5.4.0, vite, typescript
    ├── tsconfig.json                   # strict: true, target: ES2022, moduleResolution: bundler
    ├── vite.config.ts                  # /api & /ws proxy to FastAPI + Web Worker bundling
    └── src/
        ├── vite-env.d.ts               # Vite client types (CSS imports, env)
        ├── main.ts                     # Bootstraps state, chart, WS client, UI panels
        ├── state/
        │   └── store.ts                # Reactive store (active symbol, tf, backtest run)
        ├── styles/
        │   ├── tokens.css              # Design tokens (dark/light colors, spacing, typography)
        │   ├── layout.css              # CSS Grid terminal layout (header, watchlist, chart, drawer)
        │   └── panels.css              # Watchlist rows, forms, KPI cards, trade table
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
        │   └── legend.ts               # rAF-throttled subscribeCrosshairMove OHLCV readout
        ├── workers/
        │   └── indicator.worker.ts     # Offloads EMA, SMA, RSI, MACD, Bollinger off main UI thread
        └── ui/
            ├── topbar.ts               # Symbol search modal, timeframe selector, feed status pill
            ├── watchlist.ts            # Live LTP/% change table updated via WS ticks
            ├── backtestDrawer.ts       # Strategy selector, dynamic param inputs, capital/fee config
            ├── resultsPanel.ts         # KPI cards + secondary Equity/Drawdown chart
            └── tradeTable.ts           # Clickable trade log (jumps main chart to entry/exit time)
```

---

## 5. Database Architecture (3 Separate Schemas in PostgreSQL 16 + TimescaleDB)

All 3 schemas live in one `trading_db` database so `instrument_id` foreign keys and cross-schema SQL reads work cleanly without cross-DB join barriers:

| Schema | Table / View | Key Columns & Purpose |
|---|---|---|
| **`nse`** | `nse.instruments` | `id SERIAL PK`, `symbol`, `exchange`, `segment` (`EQ`/`IDX`/`FNO`), `isin` (canonical identity), `lot_size`, `tick_size`, `listed_from`, `delisted_at` — `pg_trgm` index on `symbol` |
| | `nse.market_holidays` | `(holiday_date, segment)` PK — synced from `nse.holidays()` |
| | `nse.corporate_actions` | `instrument_id FK`, `ex_date`, `action_type` (`SPLIT`/`BONUS`/`DIVIDEND`), `ratio_num`, `ratio_den`, `adj_factor` |
| | `nse.price_adjustments` | Precomputed `(instrument_id, effective_from, effective_to, mult)` so split-adjusted queries never rewrite raw history |
| | `nse.daily_bars` *(Hypertable)* | `(instrument_id INT FK, ts TIMESTAMPTZ, open, high, low, close, volume BIGINT, delivery_qty BIGINT, delivery_pct NUMERIC(6,2), source TEXT, source_priority SMALLINT)` · **PK `(instrument_id, ts)`** · Compressed after 1 year |
| | `nse.cagg_1w` | TimescaleDB Continuous Aggregate rolling up `nse.daily_bars` into weekly bars |
| | `nse.fno_daily_bars` *(Hypertable)* | Historical futures & options EOD bars from `fno_bhavcopy` |
| **`realtime`** | `realtime.provider_map` | `(instrument_id INT FK -> nse.instruments, provider TEXT, external_symbol TEXT, external_token TEXT)` — isolates Kite/Dhan/Upstox tokens from the rest of the app |
| | `realtime.intraday_bars` *(Hypertable)* | `(instrument_id INT FK, timeframe SMALLINT, ts TIMESTAMPTZ, open, high, low, close, volume BIGINT, oi BIGINT, source TEXT, source_priority SMALLINT)` · **PK `(instrument_id, timeframe, ts)`** · Compressed after 30 days (`segmentby='instrument_id,timeframe'`) |
| | `realtime.cagg_5m`, `15m`, `1h` | TimescaleDB Continuous Aggregates rolling up `realtime.intraday_bars` (`1m`) automatically |
| | `realtime.ticks` *(Optional short-TTL hypertable)* | Raw broker ticks with a 7–30 day retention drop policy for debugging/replay |
| **`backtest`** | `backtest.strategies` | `id SERIAL PK`, `code_key`, `name`, `param_schema_json`, `version` |
| | `backtest.runs` | `id UUID PK`, `strategy_id FK`, `universe_json`, `timeframe`, `start_ts`, `end_ts`, `params_json`, `cost_model_json`, `status`, `metrics_json`, `data_cutoff_ts` |
| | `backtest.trades` | `run_id FK`, `instrument_id FK -> nse.instruments`, `side`, `entry_ts`, `entry_price`, `exit_ts`, `exit_price`, `qty`, `fees`, `net_pnl`, `pnl_pct`, `exit_reason` · Index `(run_id, entry_ts)` |
| | `backtest.equity_curve` | `run_id FK`, `ts`, `equity`, `drawdown_pct`, `cash` · **PK `(run_id, ts)`** |
| | `backtest.watchlists` / `watchlist_items` | Saved symbol lists driving live feed subscriptions |

### Cross-Schema Protection & Stitching Rules
- **Role isolation:** Create separate DB roles or connection credentials per service if desired (`nse_writer` writes only `nse.*`; `rt_writer` writes only `realtime.*`; `api_reader` reads `nse.*` + `realtime.*` and reads/writes `backtest.*`).
- **Source priority guard:** On `nse.daily_bars` and `realtime.intraday_bars`, enforce:
  ```sql
  ON CONFLICT (...) DO UPDATE SET ...
  WHERE EXCLUDED.source_priority >= target.source_priority;
  ```
  (`nse_bhavcopy` = 100 > `broker_historical` = 80 > `broker_ws` = 50 > `nse_poll_dev` = 20).
- **Daily chart stitching:** When `GET /api/bars?symbol=RELIANCE&tf=1d` runs during market hours, `bar_service.py` fetches historical daily bars from `nse.daily_bars` and appends today's live aggregated bar from `realtime.intraday_bars` (until `nse_sync` seals today's official bar after market close).

---

## 6. Key Communication Contracts

**REST Endpoints (`backend/app/routes/`):**
- `GET /api/instruments?q=REL&segment=EQ` — trigram autocomplete against `nse.instruments`.
- `GET /api/bars?symbol=RELIANCE&tf=1d&before=1766000000&limit=500&adjusted=true` — returns ascending `{ time, open, high, low, close, volume }` (Unix seconds).
- `POST /api/backtests` — persists `QUEUED` run in `backtest.runs`, enqueues job in Redis ARQ, returns `202 { run_id }`.
- `GET /api/backtests/{run_id}` — returns KPIs, `trades[]`, and LTTB-downsampled `equity_curve[]`.

**WebSocket Protocol (`/ws/stream`):**
- **Client → Server:** `{"op": "subscribe", "channels": ["bars:RELIANCE:1m", "quotes:NIFTY 50", "backtest:<run_id>"]}`
- **Server → Client (coalesced every 150–250ms when high-frequency):**
  - `{"type": "bar_update", "symbol": "RELIANCE", "tf": "1m", "bar": {"time": 1766123400, "open": 2950.1, "high": 2952.0, "low": 2949.5, "close": 2951.4, "volume": 12400}}` → passed directly to `candlestickSeries.update(bar)`.
  - `{"type": "backtest_status", "run_id": "...", "status": "RUNNING", "progress": 65}`

---

## 7. Runtime Process Topology

| Process | Entrypoint / Image | Scaling & Isolation Rule |
|---|---|---|
| `postgres` | `timescale/timescaledb:latest-pg16` | Stateful source of truth (`nse.*`, `realtime.*`, `backtest.*`) |
| `redis` | `redis:7-alpine` | Sub-ms quote cache, Pub/Sub fanout, ARQ queue |
| `api` | `uvicorn app.main:app --workers 2` | Stateless REST + WebSocket gateway (horizontally scalable) |
| `nse_sync` | `python -m nse_sync.runner` | **Strictly 1 instance** (protects NSE cookie store & 3 req/s budget) |
| `realtime_feed` | `python -m realtime_feed.runner` | **1 instance per broker session** (optional until broker API is added) |
| `worker` | `arq backtester.worker.WorkerSettings` | **1 to N instances** (scale by CPU cores for parallel backtests) |
| `frontend` | `npm run dev` (dev) / Nginx static (prod) | Static bundle talking only over `/api` and `/ws` |

---

## 8. Failure Modes & Hardening Checklist

| Risk / Bottleneck | Impact if Unhandled | Safeguard |
|---|---|---|
| **NSE Cookie Expiry / 403 / 429** | `nse_sync` fails transiently | Exponential backoff + session reset in `nse_sync`; `realtime_feed`, backtests, and charts keep serving from Postgres/Redis unaffected. |
| **Broker WebSocket Disconnect** | Missed live ticks during session | Reconnect loop with exponential backoff + optional REST historical candle gap-fill on reconnect. |
| **Unadjusted Split / Bonus** | False `-80%` price crash in backtest | `nse.actions_sync` updates `nse.price_adjustments`; backtester defaults to `adjusted=true`. |
| **Pre-open / Post-close Noise** | Fake `1m` spike wicks | `CandleBuilder` drops or isolates ticks outside `09:15–15:30 IST` regular session. |
| **Main-Thread Browser Freeze** | Chart lags during hover or symbol switch | Vite + TS, `AbortController` on stale fetches, `indicator.worker.ts`, `requestAnimationFrame`-throttled crosshair legend. |
| **Large Sweep OOM / Slow DB Writes** | Worker crashes API or stalls Postgres | Separate container memory limits, symbol-by-symbol streaming, bulk Postgres `COPY` into `backtest.*`. |

---

## 9. Phased Build Order

1. **Infra & Schemas:** Set up `docker-compose.yml` (TimescaleDB + Redis) and `init.sql` / Alembic migration `001` creating `nse`, `realtime`, and `backtest` schemas.
2. **`nse_sync` & Historical Seed:** Build `nse_sync/client.py`, `instruments_sync.py`, and `historical_backfill.py` to load 5–10 years of Nifty 50 daily bars + corporate actions into `nse.*`.
3. **API + Live Chart:** Build `/api/bars`, `/ws/stream`, and `frontend/` (Vite + TS + `lightweight-charts` v5) displaying real NSE candles from `nse.daily_bars`.
4. **Backtesting Engine:** Implement `data_loader.py`, `vectorized.py`, `cost_model.py`, `ema_crossover.py`, and ARQ `worker.py` writing into `backtest.*`, then connect `backtestDrawer.ts`, `markers.ts`, and `resultsPanel.ts`.
5. **Broker Real-Time Stream (`realtime_feed`):** Add your legal Broker WebSocket adapter (`kite_ws.py` / `dhan_ws.py`), populate `realtime.provider_map`, and turn on sub-second live `1m` candles into `realtime.*`.
