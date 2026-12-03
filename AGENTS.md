# AGENTS.md — LWAQAAS Project Rules

## 1. Project Identity
- **Project:** LWAQAAS (Local Water & Air Quality Anomaly Alert System)
- **Goal:** A lightweight, production-grade ETL, statistical anomaly detection, and alerting service monitoring local air quality (AirNow) and water quality (USGS) data.

## 2. Agent Workflow & Collaboration Rules
- **Plan First:** Before modifying or creating multiple files, output a brief checklist of what you will change and wait for approval if the scope exceeds the current milestone.
- **Small Increments:** Implement only the specific milestone or task requested. Never refactor or rewrite unrelated working files.
- **Keep Functions Focused:** Write short, single-responsibility functions and explain non-obvious algorithms (such as Z-score math, deduplication windows, or SQL window queries) with brief inline comments.
- **No Silent Assumptions:** If an API field, schema column, or requirement is ambiguous, state the assumption explicitly before writing code.
- **Teaching Mode:** Whenever introducing a complex pattern (async concurrency, lifespan hooks, retry backoff), include a 2–3 sentence explanation in your response so the developer can explain every line in a technical interview.

## 3. Tech Stack & Architectural Standards
- **Language:** Python 3.12+ with strict type hints (`from __future__ import annotations` if needed, full parameter and return types).
- **Web Framework:** FastAPI with async route handlers and `lifespan` context managers (do NOT use deprecated `@app.on_event`).
- **Validation & Config:** Pydantic v2 (`BaseModel`) and `pydantic-settings` (`BaseSettings`) for environment configuration.
- **HTTP Client:** `httpx.AsyncClient` with explicit timeouts (default 10s), exponential backoff retries for transient 5xx/network errors, and graceful handling of HTTP 429 rate limits.
- **Database:** SQLite (`aiosqlite` or `sqlite3` wrapped cleanly) with parameterized queries ONLY—never interpolate variables into SQL strings.
- **Caching:** In-memory TTL cache (`cachetools.TTLCache`) to prevent redundant upstream API calls during bursts.
- **Frontend:** Single-page static HTML + vanilla JS + Chart.js (via CDN). Keep frontend minimal; prioritize backend reliability.
- **Linting/Formatting:** Code must pass `ruff check` and `ruff format`.

## 4. External API Rules (Strict)
- **USGS Water Data:** MUST use the modernized **USGS Water Data OGC API v1** (`https://api.waterdata.usgs.gov/ogcapi/v1/`). NEVER use the legacy `waterservices.usgs.gov` endpoint.
- **AirNow:** Use the official AirNow REST API (`https://www.airnowapi.org/aq/observation/zipCode/current/`).
- **Rate Limits & Resiliency:** Never crash the entire polling cycle if one upstream API fails. Log the failure, return partial results from the healthy API, and surface degraded status in `GET /health`.

## 5. Security & Secrets Rules
- **Never Read or Print Secrets:** Never read `.env`, never print API keys in logs or tracebacks, and never hardcode keys in source or test files.
- **Config Reference:** Use `.env.example` as the schema reference for required environment variables.
- **Git Safety:** Never stage or commit `.env`, `*.db`, `__pycache__/`, or `.venv/`.

## 6. Testing & Verification Rules
- **Mandatory Tests:** Every new module, service, or endpoint MUST include corresponding `pytest` unit/integration tests.
- **Mock External I/O:** NEVER hit live AirNow or USGS APIs in unit tests. Use `respx` or `unittest.mock` with realistic fixture payloads.
- **Edge Cases Required:** Always test valid payloads, empty/null sensor readings, upstream timeouts, HTTP 429/500 responses, zero-variance time series (std dev = 0), and duplicate anomaly suppression.
- **Verify Before Finishing:** Run `pytest` and `ruff check .` after every code change. Do not mark a task complete until all tests pass.