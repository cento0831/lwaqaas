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