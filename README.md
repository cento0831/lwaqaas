# LWAQAAS — Local Water & Air Quality Anomaly Alert System (Currently Under Development)

A lightweight, async environmental monitoring service built with **FastAPI**, **httpx**, **Pydantic v2**, and **SQLite (WAL)**. LWAQAAS polls public air quality (**AirNow**) and water quality (**USGS Water Data OGC API v1**) streams on a configurable schedule, normalizes readings into a unified schema, flags statistical and threshold anomalies in real time, and exposes a REST API, an RSS 2.0 alert feed, and an interactive Chart.js dashboard.

---

## Live Deployment

- **Live Web App URL:** `https://<your-deployed-app-url>` *(placeholder — replace with your live Render or Fly.io URL once deployed)*
- **Health Check:** `https://<your-deployed-app-url>/health`
- **RSS Alert Feed:** `https://<your-deployed-app-url>/rss`

---

## Architecture

```mermaid
flowchart LR
    AirNow["AirNow REST API"] --> Poller["PollerService (asyncio.gather + TTLCache)"]
    USGS["USGS Water Data OGC API v1"] --> Poller

    Poller -->|"httpx retries & 429 isolation"| Normalize["Unified SensorReading (Pydantic v2)"]
    Normalize -->|"Parameterized upsert"| DB[("SQLite WAL (sensor_readings, anomalies)")]

    DB -->|"24h rolling window"| Detector["AnomalyDetector (Z-score + AQI rules)"]
    Detector -->|"Dedup & escalation"| DB

    DB --> API["FastAPI App (Lifespan Scheduler)"]
    API --> REST["REST JSON (/health, /readings, /anomalies, /poll)"]
    API --> RSS["RSS 2.0 XML (/rss)"]
    API --> UI["Chart.js Dashboard (/)"]
```

---

## Features & Anomaly Detection Rules

- **Dual-Source Async ETL:** Concurrently fetches AirNow ZIP-code observations (`PM2.5`, `O3`, `PM10`) and USGS OGC API v1 `latest-continuous` GeoJSON features (`00060` streamflow, `00065` gage height, `00010` water temperature, `63680` turbidity).
- **Resilience & Caching:** Exponential backoff retries on transient `5xx`/timeout/transport errors, fast fail on HTTP `429`, secret-safe error messages, in-memory `TTLCache`, and partial-failure isolation so one upstream outage does not stop the other source.
- **24-Hour Rolling Z-Score:** Evaluates each newly persisted reading against the prior 24 hours of the same `(source, station_id, metric)` stream:
  - Requires at least `5` historical samples (cold-start guard).
  - Skips Z-score division if rolling standard deviation is `0` (zero-variance guard).
  - Flags `warning` when `|Z| >= 2.5` (configurable via `ANOMALY_Z_THRESHOLD`) and `critical` when `|Z| >= 3.5`.
- **AirNow AQI Threshold:** Independently flags AirNow readings with `AQI >= 100` (`warning` for `100–149`, `critical` for `>= 150`), even during cold start.
- **Alert Deduplication & Escalation:** Suppresses repeat anomalies on the same `(source, station_id, metric)` within `ANOMALY_DEDUP_MINUTES` (default `60` min) unless severity escalates from `warning` to `critical`.

---

## API Endpoints

| Method | Path | Description |
| --- | --- | --- |
| `GET` | `/` | Single-page Chart.js dashboard with 24h charts, status cards, and "Refresh Now" button |
| `GET` | `/health` | Database connectivity, last poll timestamps per source, reading count, and `ok` / `degraded` / `error` status |
| `GET` | `/readings` | Chronological readings with optional `source`, `metric`, and `hours` (`1–168`, default `24`) filters |
| `GET` | `/anomalies` | Newest-first anomalies with optional `source`, `severity`, and `limit` (`1–500`, default `50`) filters |
| `POST` | `/poll` | Triggers an immediate poll (uses TTL cache unless `?force=true`) |
| `GET` | `/rss` | Valid RSS 2.0 XML feed (`application/rss+xml`) of the 20 most recent anomalies |

---

## Local Setup

### 1. Create a Virtual Environment & Install Dependencies

Requires **Python 3.12+**.

**Windows (PowerShell):**

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -e ".[dev]"
```

**macOS / Linux:**

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
```

### 2. Configure Environment Variables

Copy `.env.example` to `.env` and fill in your API keys (`.env` is gitignored — never commit secrets):

```powershell
Copy-Item .env.example .env
```

```bash
cp .env.example .env
```

| Variable | Default | Description |
| --- | --- | --- |
| `AIRNOW_API_KEY` | `your_airnow_api_key` | Required for AirNow current observation polls |
| `USGS_API_KEY` | `your_usgs_api_key` | Optional `X-Api-Key` header for higher USGS OGC API v1 rate limits |
| `TARGET_ZIP_CODE` | `19104` | Target US ZIP code for AirNow monitoring |
| `USGS_MONITORING_LOCATION_ID` | `USGS-01474500` | USGS station ID (e.g., Schuylkill River at Philadelphia) |
| `DATABASE_PATH` | `lwaqaas.db` | SQLite file path (`:memory:` supported for tests) |
| `POLL_INTERVAL_MINUTES` | `15` | Background scheduler polling interval |
| `CACHE_TTL_SECONDS` | `300` | In-memory TTL cache duration for upstream responses |
| `ANOMALY_Z_THRESHOLD` | `2.5` | Minimum `|Z|` to trigger a statistical warning |
| `ANOMALY_AQI_THRESHOLD` | `100` | Minimum AirNow AQI to trigger a domain-threshold alert |
| `ANOMALY_DEDUP_MINUTES` | `60` | Suppression window for duplicate alerts per sensor stream |

### 3. Run the Server

```bash
uvicorn app.main:app --reload
```

Open `http://127.0.0.1:8000/` in your browser for the dashboard, or `http://127.0.0.1:8000/docs` for interactive OpenAPI documentation.

### 4. Run Tests & Linting

Unit and integration tests mock all external HTTP I/O via `respx` and use isolated in-memory/temporary SQLite databases:

```bash
pytest
ruff check .
ruff format --check .
```

---

## Hosting & Deployment (Render / Fly.io)

LWAQAAS can be deployed as a single-instance Python web service on platforms like **Render** or **Fly.io**. Because `pydantic-settings` reads directly from process environment variables, no `.env` file is needed in production.

> **Security Reminder:** Never commit `.env`, `*.db`, or API keys to Git. Always configure secrets in your hosting provider's dashboard or secrets manager.

### 1. Required Environment Variables (Host Dashboard)

Configure these environment variables in your Render **Environment** tab or via `fly secrets set` / `fly.toml`:

| Variable | Required | Example / Recommended Value | Notes |
| --- | --- | --- | --- |
| `AIRNOW_API_KEY` | Yes | *(secret)* | AirNow API key for ZIP-code air quality polling |
| `USGS_API_KEY` | Recommended | *(secret)* | Sent as `X-Api-Key` for higher USGS OGC API v1 rate limits |
| `TARGET_ZIP_CODE` | Yes | `19104` | US ZIP code for AirNow observations |
| `USGS_MONITORING_LOCATION_ID` | Yes | `USGS-01474500` | USGS station ID for water quality polling |
| `DATABASE_PATH` | Yes | `/data/lwaqaas.db` | Path inside the mounted persistent disk/volume |

Optional tuning variables (`POLL_INTERVAL_MINUTES`, `CACHE_TTL_SECONDS`, `ANOMALY_Z_THRESHOLD`, `ANOMALY_AQI_THRESHOLD`, `ANOMALY_DEDUP_MINUTES`) can also be set in the dashboard or left at their defaults.

### 2. Persistent Storage for SQLite (`DATABASE_PATH`)

Container filesystems on Render and Fly.io are **ephemeral**—any local SQLite file written outside a mounted volume is wiped on every restart or deploy. Attach a persistent disk/volume and point `DATABASE_PATH` to it:

- **Render:** Add a **Persistent Disk** to your Web Service with mount path `/data` and set `DATABASE_PATH=/data/lwaqaas.db`.
- **Fly.io:** Create a volume (`fly volumes create lwaqaas_data --size 1 --region <region>`), mount it at `/data` in `fly.toml` (`[mounts]` `source = "lwaqaas_data"`, `destination = "/data"`), and set `DATABASE_PATH=/data/lwaqaas.db`.

> **Note:** Run a single Uvicorn worker (`--workers 1`, the default) when using SQLite so the in-process lifespan scheduler and SQLite WAL writes do not contend across multiple processes.

### 3. Build & Start Commands

- **Build Command:** `pip install .`
- **Start Command:**

```bash
uvicorn app.main:app --host 0.0.0.0 --port ${PORT:-8000}
```

Once deployed, verify `GET /health` returns `status: "ok"` (or `"degraded"` if one upstream is temporarily unreachable) and update the **Live Web App URL** placeholder at the top of this README.

---

## Benchmarking & Recording Metrics

[scripts/benchmark.py](scripts/benchmark.py) measures end-to-end ingestion/poller latency (`POST /poll?force=true` including HTTP normalization, SQLite WAL persistence, and 24h rolling anomaly detection) as well as p50/p95 response times across all API endpoints.

### Offline Self-Contained Benchmark (Default)

Spins up an isolated local ASGI instance backed by a temporary SQLite WAL database and deterministic mocked AirNow/USGS payloads (`respx`):

```bash
python scripts/benchmark.py
```

Useful options:

```bash
# Use in-memory SQLite instead of a WAL file on disk
python scripts/benchmark.py --db-mode memory

# Customize iteration counts and export JSON for tracking over time
python scripts/benchmark.py --poll-iterations 50 --api-iterations 200 --json > benchmark_results.json
```

### Live Local Server Benchmark

Start `uvicorn app.main:app` in one terminal, then target it from another terminal:

```bash
python scripts/benchmark.py --base-url http://127.0.0.1:8000 --api-iterations 100
```

Add `--include-force-poll` if you also want to time a single live upstream `POST /poll?force=true` cycle against AirNow and USGS.

### Recorded Baseline Metrics

Recorded with `python scripts/benchmark.py` (`local-asgi (file)` mode, temporary SQLite WAL database, mocked upstream payloads on Windows 11 / Python 3.13.5, Intel Core Ultra 9 185H on battery power):

```text
LWAQAAS Benchmark Report — Mode: local-asgi (file)
==================================================================================================
Operation                                                 N  p50 (ms)  p95 (ms)     mean     rate/s
--------------------------------------------------------------------------------------------------
POST /poll?force=true (mocked ETL + SQLite + anomaly)    30   1016.15   1169.20  1037.72    4.8 r/s
GET /health                                             100      3.72      4.31     3.78 264.3 req/s
GET /readings?hours=24                                  100      6.61      6.99     6.69 149.5 req/s
GET /anomalies?limit=50                                 100      2.83      3.05     2.87 348.5 req/s
GET /rss                                                100      3.24      3.64     3.29 303.8 req/s
GET /                                                   100      3.93      4.31     3.99 250.4 req/s
POST /poll                                              100      1.69      1.91     1.72 580.8 req/s
==================================================================================================
```

> **Note:** On `POST /poll?force=true`, each uncached fetch instantiates a fresh `httpx.AsyncClient` context (loading TLS trust stores), whereas cached `POST /poll` and indexed SQLite read routes (`GET /health`, `GET /readings`, `GET /anomalies`, `GET /rss`) respond in single-digit milliseconds.
