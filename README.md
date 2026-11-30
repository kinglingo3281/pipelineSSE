> **Public portfolio snapshot:** This repository is a sanitized export of selected components from a larger private production system developed between 2023 and 2026. Original Git history, production credentials, user information, private endpoints, proprietary logic, restricted integrations, internal infrastructure, and some newer revisions are intentionally excluded. The public commit demonstrates selected architecture and implementation work; it does not represent the original development timeline or a complete production deployment.

# SSE Signal Server

[![CI](https://github.com/kinglingo3281/pipelineSSE/actions/workflows/ci.yml/badge.svg)](https://github.com/kinglingo3281/pipelineSSE/actions/workflows/ci.yml)

Real-time Server-Sent Events (SSE) server that aggregates trading signals from multiple pipelines and streams them to connected clients.

## Architecture Overview

This server sits at the center of a multi-pipeline trading signal system:

```
┌─────────────┐     webhook      ┌──────────────┐     SSE stream     ┌───────────────────┐
│  Signal      │ ──────────────> │              │ ──────────────────> │                   │
│  Pipeline    │  /api/v3-signal │   SSE Server │                    │  Trading Terminal  │
│  (autoZAP)   │                 │   (this repo) │                    │  (cryptoterminal)  │
└─────────────┘                  │              │                    │                   │
                                 │  - Express    │                    │  - Next.js app     │
┌─────────────┐   file watcher   │  - PostgreSQL │                    │  - Hyperliquid     │
│  Analysis    │ ──────────────> │  - Chokidar  │                    │  - Auto-trade bots │
│  Pipeline    │  JSON files     │  - Winston   │                    │                   │
│  (analysis)  │                 │              │                    └───────────────────┘
└─────────────┘                  └──────────────┘
```

### Data Sources

1. **Analysis Pipeline** — Writes enhanced analysis JSON files to a watched directory. The `EnhancedDataWatcher` (chokidar) picks up new files, parses them, and inserts the data into PostgreSQL. This data is then broadcast to all connected SSE clients.

2. **Signal Pipeline (autoZAP)** — A standalone Python signal engine that generates trading signals using CCXT + pandas. Signals are delivered via webhook POST to this server's `/api/v3-signal` endpoint, stored in the database, and broadcast to clients.

### Client

The **Trading Terminal (cryptoterminal)** connects to this server via SSE (`/events` endpoint) and receives a unified real-time stream of all signal types. It uses this data to power its Alpha Dashboard, auto-trade bots, and signal display.

## Components

| File | Purpose |
|------|---------|
| `start-sse-server.bat/.sh` | Entry point — starts ngrok tunnel + server wrapper |
| `sse-server-wrapper.js` | Process manager with auto-restart, scheduled restarts, and cleanup |
| `electron-client/src/backend/pure-sse-server.js` | Main Express SSE server (auth, CORS, compression, broadcasting) |
| `enhanced-data-watcher.js` | Chokidar file watcher — ingests analysis JSON into PostgreSQL |
| `json-cleanup-service.js` | Periodic cleanup of old analysis JSON files |
| `setup-database.js` | PostgreSQL schema setup utility |
| `ecosystem.config.js` | PM2 process manager configuration |
| `monitoring/` | Logger (winston), memory watchdog, metrics collector, Telegram alerts, admin dashboard |

## Setup

### Prerequisites

- Node.js >= 16
- PostgreSQL
- ngrok (for tunnel to public URL)

### Installation

```bash
npm install
```

### Configuration

Copy `.env.example` to `.env` and configure:

```bash
cp .env.example .env
```

Key settings:
- `DATABASE_URL` — PostgreSQL connection string
- `CORS_ORIGIN` — Comma-separated allowed origins for your trading terminal
- `SSE_MASTER_KEY` — Authentication key for SSE clients
- `VISUALIZATIONS_DIR` — Directory where the analysis pipeline writes JSON files
- `TRADE_SIGNALS_DIR` — Directory for trade signal data

### Database Setup

```bash
node setup-database.js
```

### Running

**Development:**
```bash
node sse-server-wrapper.js
```

**Production (PM2):**
```bash
pm2 start ecosystem.config.js
```

**With ngrok tunnel:**
```bash
# Windows
start-sse-server.bat

# Linux
./start-sse-server.sh
```

## Endpoints

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/events` | GET (SSE) | Main SSE stream — clients connect here |
| `/health` | GET | Health check |
| `/api/v3-signal` | POST | Webhook endpoint for external signal pipelines |
| `/admin/dashboard` | GET | Monitoring dashboard UI |
| `/admin/metrics` | GET | JSON metrics snapshot |

## Monitoring

- **Admin Dashboard** — Web UI at `/admin/dashboard` showing connections, memory, broadcast stats
- **Memory Watchdog** — Monitors heap usage, triggers GC, alerts on thresholds
- **Telegram Alerts** — Optional alerts for critical events (configure `TELEGRAM_BOT_TOKEN` and `TELEGRAM_CHAT_ID` in `.env`)
- **Winston Logging** — Rotating file + console logs with configurable levels

## Read-only stream and ingestion boundaries

The SSE stream distributes shared analytical cache data, not account-specific wallet or exchange credentials. Browser signing material is not a confidential credential; it is only a casual-access deterrent. Connection capacity is bounded globally (`MAX_GLOBAL_CONNECTIONS`, default 1000); per-IP limits are optional and should only be enabled when the proxy preserves distinct client identities. Capacity defaults are starting points, not measured guarantees. The signal-ingestion POST endpoint requires a separately configured `V3_WEBHOOK_SECRET`, and rejects requests if it is absent. Configure the matching token on the producer before deployment. These changes do not change wallet sign-in or trading authorization. A future deployment can replace the browser gate with an edge rate limiter or verified session credentials if needed.

### Stream access modes

`SSE_ACCESS_MODE=public` explicitly enables the shared read-only cache stream without browser signing material. It is not intended for account data or private feeds. The default `legacy` mode retains the old request format for existing clients, requires a configured gate key, and is only a casual-access deterrent. Both modes use configurable connection and read-request limits; configure the proxy/edge to preserve client identity where appropriate, and tune rate limits from measured load. The read-only detail endpoints are rate-limited as well. Ingestion remains separately authenticated. The server creates connection IDs in public mode, rejects overlapping legacy IDs and removes only the matching response on disconnect. No wallet or user permissions are granted by a stream connection.

### Candidate data contract

The ingestion watcher validates finite positive prices, actual take-profit/stop geometry, and consistent strategy/entry mode before writing trade rows. Empty analysis is preserved in the analysis session rather than emitted as a fabricated signal. The selected candidate metadata is retained within the existing JSON column and forwarded in the lightweight SSE payload without changing database schema. Legacy signal types remain available. No automatic breakout execution is added.

### Offline stream benchmark

`npm run benchmark:stream` opens 200 real local HTTP connections and broadcasts 20 compressed 500-row messages through the same framing/fanout module as the server. It reports delivered frames, failed writes, p95 fanout time and RSS delta. CI runs it without production credentials. Tune with `BENCH_CLIENTS`, `BENCH_ROUNDS`, and `BENCH_ROWS`. Slow clients are disconnected on overlapping backpressure or bounded drain timeout; `SSE_DRAIN_TIMEOUT_MS` and `SSE_MAX_BUFFERED_BYTES` are configurable. This tests transport fanout, not PostgreSQL, proxy, TLS or full production deployment capacity.

CI also runs a 1,000-client loopback stress case with 10 broadcasts. Both cases check each client's exact frame sequence and count, not just total delivery. The configured server cap is not itself a production capacity guarantee.

### Server module boundaries

`trade-cache.js` owns read SQL, refresh coalescing, readiness and exact indexed lookups; `stream-payload.js` owns the lightweight wire projection; `stream-access.js` owns the legacy gate and failed-auth tracking; `v3-ingestion.js` owns the separate write endpoint. `analysis-repository.js` owns persistence of analysis records while the watcher handles file discovery and lifecycle. Empty historical caches are now treated as ready after a successful query; newly queued clients are no longer lost during a previous batch. Retried reads preserve the previous snapshot on failures. Tests use injected database clients without accessing production.

### Cross-repository contract test

The CI `contract` job checks out pinned analytics and terminal revisions, generates candidates using the real Python analytical functions, persists them through `AnalysisRepository` in a disposable PostgreSQL 16 table, refreshes the production cache query, transmits the compressed frame over loopback HTTP and runs the terminal's actual passive-entry validator. It verifies unchanged trade geometry and strategy metadata, and rejects breakout candidates on the passive path. The test schema is deliberately scoped to this public contract; it is not the private production database schema, and no exchange orders are submitted.
