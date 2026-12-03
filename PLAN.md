# PLAN.md — Local Water & Air Quality Anomaly Alert System (LWAQAAS)

## 1. Overview & Goals
LWAQAAS is a lightweight environmental monitoring backend that polls public air and water quality sensors, normalizes readings into a unified schema, detects statistical anomalies in real time, and exposes a REST API, RSS alert feed, and interactive dashboard.

### Default Target Location (Configurable via `.env`)
- **AirNow ZIP Code:** `19104` (Philadelphia, PA — override via `TARGET_ZIP_CODE`)
- **AirNow Search Distance:** `25` miles
- **USGS Monitoring Location ID:** `USGS-01474500` (Schuylkill River at Philadelphia — override via `USGS_MONITORING_LOCATION_ID`)
- **Polling Interval:** Every `15` minutes (configurable via `POLL_INTERVAL_MINUTES`)
- **Cache TTL:** `300` seconds (5 minutes)

---

## 2. System Architecture
```text
[AirNow API] ──────┐
                   ├──► Async ETL Clients (httpx + TTL Cache + Retries)
[USGS OGC API v1] ─┘              │
                                  ▼
                     Unified Pydantic Schema
                                  │
                                  ▼
                      SQLite (`lwaqaas.db`)
                     (readings + anomalies)
                                  │
                                  ▼
                Anomaly Engine (24h Rolling Z-Score + AQI Threshold)
                                  │
          ┌───────────────────────┼───────────────────────┐
          ▼                       ▼                       ▼
   REST API (JSON)        RSS Alert Feed (XML)     Chart.js Dashboard
```

---

## 3. Repository & Folder Structure
```text
lwaqaas/
├── .env                    # Local secrets (gitignored)
├── .env.example            # Safe env variable template
├── .gitignore
├── AGENTS.md               # Permanent AI agent rules
├── PLAN.md                 # This technical blueprint
├── README.md               # Docs, Mermaid diagram, benchmarks
├── pyproject.toml          # Dependencies, Ruff, and pytest config
├── app/
│   ├── __init__.py
│   ├── main.py             # FastAPI app, lifespan scheduler, routes
│   ├── config.py           # pydantic-settings configuration
│   ├── models.py           # Pydantic v2 schemas (SensorReading, Anomaly, Health)
│   ├── db.py               # SQLite connection, schema init, CRUD queries
│   ├── clients/
│   │   ├── __init__.py
│   │   ├── airnow.py       # Async AirNow API client
│   │   └── usgs.py         # Async USGS OGC API v1 client
│   ├── services/
│   │   ├── __init__.py
│   │   ├── poller.py       # Orchestrates polling, caching, and DB writes
│   │   ├── anomaly.py      # Rolling Z-score + threshold detector
│   │   └── rss.py          # RSS 2.0 XML generator for alerts
│   └── static/
│       └── index.html      # Single-page Chart.js dashboard
├── scripts/
│   └── benchmark.py        # Latency & throughput benchmark for README
└── tests/
    ├── __init__.py
    ├── conftest.py         # In-memory SQLite fixtures & sample payloads
    ├── test_clients.py     # Mocked AirNow & USGS client tests
    ├── test_poller.py      # Caching & partial-failure resilience tests
    ├── test_anomaly.py     # Synthetic time-series Z-score & dedup tests
    └── test_api.py         # FastAPI endpoint & RSS feed tests
```

---

## 4. Environment Variables (`.env.example`)
```env
AIRNOW_API_KEY=your_airnow_api_key
USGS_API_KEY=your_usgs_api_key
TARGET_ZIP_CODE=19104
USGS_MONITORING_LOCATION_ID=USGS-01474500
DATABASE_PATH=lwaqaas.db
POLL_INTERVAL_MINUTES=15
CACHE_TTL_SECONDS=300
ANOMALY_Z_THRESHOLD=2.5
ANOMALY_AQI_THRESHOLD=100
ANOMALY_DEDUP_MINUTES=60
```

---

## 5. External API Integration Specs

### A. AirNow API
- **Endpoint:** `GET https://www.airnowapi.org/aq/observation/zipCode/current/`
- **Query Params:** `format=application/json`, `zipCode={TARGET_ZIP_CODE}`, `distance=25`, `API_KEY={AIRNOW_API_KEY}`
- **Metrics Extracted:** `PM2.5` (AQI), `O3` (Ozone AQI), `PM10` (if present).
- **Normalization:** Map `ParameterName` -> `metric`, `AQI` -> `value`, unit = `"AQI"`, `source = "airnow"`, combine `DateObserved` + `HourObserved` + `LocalTimeZone` into UTC ISO-8601 `recorded_at`.

### B. USGS Water Data OGC API v1
- **Endpoint:** `GET https://api.waterdata.usgs.gov/ogcapi/v1/collections/latest-continuous/items`
- **Headers:** `X-Api-Key: {USGS_API_KEY}` (optional fallback if unauthenticated, required for higher rate limits).
- **Query Params:** `f=json`, `monitoring_location_id={USGS_MONITORING_LOCATION_ID}`, `limit=50`
- **Target Parameter Codes:**
  - `00060`: Streamflow / Discharge (`ft3/s`)
  - `00065`: Gage height (`ft`)
  - `00010`: Water temperature (`deg C`)
  - `63680`: Turbidity (`FNU`, if available at station)
- **Normalization:** Map GeoJSON `features[].properties` (`parameter_code`, `value`, `unit_of_measure`, `time`) into `SensorReading` with `source = "usgs"`. Skip null or non-numeric values gracefully.

---

## 6. Database Schema (SQLite)

### Table: `sensor_readings`
Stores every normalized observation. Unique constraint prevents duplicate rows from repeated polls.
```sql
CREATE TABLE IF NOT EXISTS sensor_readings (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    source TEXT NOT NULL,           -- 'airnow' | 'usgs'
    station_id TEXT NOT NULL,       -- ZIP code or USGS monitoring_location_id
    metric TEXT NOT NULL,           -- e.g. 'PM2.5', 'O3', 'streamflow', 'water_temp'
    value REAL NOT NULL,
    unit TEXT NOT NULL,
    recorded_at TEXT NOT NULL,      -- UTC ISO-8601 timestamp
    ingested_at TEXT NOT NULL,      -- UTC ISO-8601 timestamp
    UNIQUE(source, station_id, metric, recorded_at)
);

CREATE INDEX IF NOT EXISTS idx_readings_lookup
    ON sensor_readings(source, station_id, metric, recorded_at DESC);
```

### Table: `anomalies`
Stores flagged spikes with statistical context for auditability.
```sql
CREATE TABLE IF NOT EXISTS anomalies (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    reading_id INTEGER NOT NULL,
    source TEXT NOT NULL,
    station_id TEXT NOT NULL,
    metric TEXT NOT NULL,
    value REAL NOT NULL,
    rolling_mean REAL,
    rolling_std REAL,
    z_score REAL,
    severity TEXT NOT NULL,         -- 'warning' | 'critical'
    reason TEXT NOT NULL,           -- e.g. 'Z-score 3.12 >= 2.5' or 'AQI 142 >= 100'
    detected_at TEXT NOT NULL,      -- UTC ISO-8601 timestamp
    FOREIGN KEY (reading_id) REFERENCES sensor_readings(id)
);

CREATE INDEX IF NOT EXISTS idx_anomalies_recent
    ON anomalies(detected_at DESC, source, metric);
```

---

## 7. Anomaly Detection Specification
1. **Rolling Window:** For each newly inserted reading, query the previous **24 hours** of readings for the same `(source, station_id, metric)` excluding the current reading.
2. **Minimum Sample Guard:** Require at least **5 historical readings** before computing a Z-score (avoids false alarms on cold start).
3. **Zero-Variance Guard:** If standard deviation = 0, skip Z-score calculation (do not divide by zero).
4. **Statistical Rule:** Compute `Z = (x - mean) / std`. Flag anomaly if `|Z| >= 2.5` (`warning` if `2.5 <= |Z| < 3.5`, `critical` if `|Z| >= 3.5`).
5. **Domain Threshold Rule (Air Quality):** Independently flag any AirNow reading where `value >= 100` (`warning` if `100 <= AQI < 150`, `critical` if `AQI >= 150`), even during cold start.
6. **Deduplication:** Before inserting an anomaly, check if an anomaly for the same `(source, station_id, metric)` was already recorded within the last `ANOMALY_DEDUP_MINUTES` (default 60 min). If so, suppress the duplicate alert unless severity escalated from `warning` to `critical`.

---

## 8. API & Dashboard Specification
- `GET /health`: Returns app status, DB connectivity, last successful poll timestamps per source (`airnow`, `usgs`), and total stored readings.
- `GET /readings`: Query params: `source` (optional), `metric` (optional), `hours` (default `24`, max `168`). Returns chronological readings.
- `GET /anomalies`: Query params: `source` (optional), `severity` (optional), `limit` (default `50`). Returns newest alerts first.
- `POST /poll`: Triggers an immediate on-demand poll (respects TTL cache unless `?force=true`).
- `GET /rss`: Returns valid RSS 2.0 XML (`application/rss+xml`) of the 20 most recent anomalies.
- `GET /`: Serves `app/static/index.html` with:
  - Status cards (latest AQI, latest streamflow/temp, active alert count).
  - Interactive Chart.js time-series graphs (last 24h) with anomaly points highlighted as red markers.
  - "Refresh Now" button calling `POST /poll` and an RSS feed link.

---

## 9. 45-Minute Finals-Week Milestones

### Milestone 1: Config, Database & Async ETL Poller (`feat/data-poller`)
- **Deliverables:** `pyproject.toml`, `app/config.py`, `app/models.py`, `app/db.py`, `app/clients/airnow.py`, `app/clients/usgs.py`, `app/services/poller.py`.
- **Tests:** `tests/conftest.py`, `tests/test_clients.py`, `tests/test_poller.py` (valid responses, null fields, timeouts, HTTP 429, TTL cache hit, one-API-down partial resilience).
- **Done When:** `pytest` and `ruff check .` pass with 0 errors.

### Milestone 2: Statistical Anomaly Detection Engine (`feat/anomaly-engine`)
- **Deliverables:** `app/services/anomaly.py`, integration into `poller.py` so every newly ingested reading is evaluated automatically.
- **Tests:** `tests/test_anomaly.py` covering normal variance, Z-score spike (`>= 2.5`), AQI threshold (`>= 100`), cold-start (fewer than 5 readings),