"""FastAPI application, lifespan background poller, and REST/RSS/UI routes."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import statistics
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Annotated, Literal

from fastapi import FastAPI, HTTPException, Query, Request, Response
from fastapi.responses import FileResponse

from app.config import Settings, get_settings
from app.db import Database
from app.models import (
    Anomaly,
    HealthResponse,
    MetricSummary,
    PollResult,
    SensorReading,
    SeverityType,
    SourceType,
    StationsResponse,
)
from app.services.poller import PollerService
from app.services.rss import build_anomalies_rss

logger = logging.getLogger(__name__)

STATIC_DIR = Path(__file__).resolve().parent / "static"
INDEX_HTML_PATH = STATIC_DIR / "index.html"


async def _periodic_poll_loop(
    poller: PollerService,
    interval_seconds: float,
    stop_event: asyncio.Event,
) -> None:
    """Run periodic polling until `stop_event` is set, isolating unexpected errors."""
    while not stop_event.is_set():
        try:
            await poller.poll_once()
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Unexpected error in background polling loop")

        # Wait on stop_event instead of sleeping unconditionally so shutdown is immediate.
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=interval_seconds)
        except TimeoutError:
            continue


def _merge_poll_timestamps(
    runtime_timestamps: dict[str, datetime | None],
    db_timestamps: dict[str, datetime | None],
) -> dict[str, datetime | None]:
    """Combine in-memory poller timestamps with persisted DB ingestion timestamps."""
    merged: dict[str, datetime | None] = {}
    for source in ("airnow", "usgs"):
        rt = runtime_timestamps.get(source)
        persisted = db_timestamps.get(source)
        if rt is not None and persisted is not None:
            merged[source] = max(rt, persisted)
        else:
            merged[source] = rt or persisted
    return merged


def _get_db(request: Request) -> Database:
    """Retrieve the active `Database` instance from FastAPI application state."""
    return request.app.state.db


def _get_poller(request: Request) -> PollerService:
    """Retrieve the active `PollerService` instance from FastAPI application state."""
    return request.app.state.poller


def _get_settings_from_state(request: Request) -> Settings:
    """Retrieve the active `Settings` instance from FastAPI application state."""
    return request.app.state.settings


def _clean_optional_filter(value: str | None) -> str | None:
    """Normalize an optional filter string, treating blank input as omitted."""
    if value is None:
        return None
    cleaned = value.strip()
    return cleaned or None


def _clean_required_override(value: str | None, *, field_name: str) -> str | None:
    """Normalize an optional override parameter, rejecting whitespace-only values."""
    if value is None:
        return None
    cleaned = value.strip()
    if not cleaned:
        raise HTTPException(status_code=422, detail=f"{field_name} must not be blank.")
    return cleaned


def _summarize_readings(readings: list[SensorReading]) -> list[MetricSummary]:
    """Aggregate chronological readings into per-stream baseline and latest summaries."""
    grouped: dict[tuple[SourceType, str, str], list[SensorReading]] = {}
    for reading in readings:
        key = (reading.source, reading.station_id, reading.metric)
        grouped.setdefault(key, []).append(reading)

    summaries: list[MetricSummary] = []
    for (source, station_id, metric), series in sorted(grouped.items()):
        values = [item.value for item in series]
        latest = series[-1]
        mean = statistics.mean(values)
        std_dev = statistics.stdev(values) if len(values) >= 2 else 0.0
        delta = latest.value - mean
        pct = (delta / mean) * 100.0 if mean != 0.0 else None
        summaries.append(
            MetricSummary(
                source=source,
                station_id=station_id,
                metric=metric,
                unit=latest.unit,
                sample_count=len(values),
                latest_value=latest.value,
                latest_recorded_at=latest.recorded_at,
                mean=mean,
                std_dev=std_dev,
                min_value=min(values),
                max_value=max(values),
                delta_from_mean=delta,
                pct_from_mean=pct,
            )
        )
    return summaries


def create_app(
    *,
    settings: Settings | None = None,
    db: Database | None = None,
    poller: PollerService | None = None,
    start_scheduler: bool = True,
) -> FastAPI:
    """Construct and configure the LWAQAAS FastAPI application."""

    @asynccontextmanager
    async def lifespan(fastapi_app: FastAPI):
        resolved_settings = settings or get_settings()
        owns_db = db is None
        resolved_db = db if db is not None else Database(resolved_settings.database_path)

        await resolved_db.connect()
        await resolved_db.init_schema()

        resolved_poller = (
            poller
            if poller is not None
            else PollerService(db=resolved_db, settings=resolved_settings)
        )

        fastapi_app.state.settings = resolved_settings
        fastapi_app.state.db = resolved_db
        fastapi_app.state.poller = resolved_poller

        stop_event = asyncio.Event()
        poll_task: asyncio.Task[None] | None = None
        if start_scheduler:
            interval_seconds = float(resolved_settings.poll_interval_minutes * 60)
            poll_task = asyncio.create_task(
                _periodic_poll_loop(resolved_poller, interval_seconds, stop_event),
                name="lwaqaas-periodic-poller",
            )

        try:
            yield
        finally:
            stop_event.set()
            if poll_task is not None:
                poll_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await poll_task
            if owns_db:
                await resolved_db.close()

    fastapi_app = FastAPI(
        title="LWAQAAS — Local Water & Air Quality Anomaly Alert System",
        version="0.1.0",
        lifespan=lifespan,
    )

    @fastapi_app.get("/", include_in_schema=False)
    async def serve_dashboard() -> FileResponse:
        """Serve the single-page Chart.js environmental monitoring dashboard."""
        return FileResponse(INDEX_HTML_PATH, media_type="text/html")

    @fastapi_app.get("/health", response_model=HealthResponse)
    async def health_check(request: Request) -> HealthResponse:
        """Report database connectivity, latest poll timestamps, and upstream errors."""
        active_db = _get_db(request)
        active_poller = _get_poller(request)

        database_ok = await active_db.check_connectivity()
        if database_ok:
            try:
                total_readings = await active_db.get_total_readings()
                db_timestamps = await active_db.get_last_poll_timestamps()
            except Exception:
                logger.warning("Database query failed during /health check", exc_info=True)
                database_ok = False
                total_readings = 0
                db_timestamps = {"airnow": None, "usgs": None}
        else:
            total_readings = 0
            db_timestamps = {"airnow": None, "usgs": None}

        last_poll_timestamps = _merge_poll_timestamps(
            active_poller.last_success,
            db_timestamps,
        )

        details: dict[str, str] = {}
        for source, error_msg in active_poller.last_errors.items():
            if error_msg is not None:
                details[source] = error_msg

        status: Literal["ok", "degraded", "error"]
        if not database_ok:
            details["database"] = "Database connectivity check failed"
            status = "error"
        elif details:
            status = "degraded"
        else:
            status = "ok"

        return HealthResponse(
            status=status,
            database_ok=database_ok,
            last_poll_timestamps=last_poll_timestamps,
            total_readings=total_readings,
            details=details,
        )

    @fastapi_app.get("/stations", response_model=StationsResponse)
    async def list_stations(request: Request) -> StationsResponse:
        """Return configured default locations and all stations with stored readings."""
        active_db = _get_db(request)
        active_settings = _get_settings_from_state(request)
        observed = await active_db.get_distinct_stations()
        stations = await active_db.get_known_stations(
            default_zip_code=active_settings.target_zip_code,
            default_monitoring_location_id=active_settings.usgs_monitoring_location_id,
        )
        return StationsResponse(
            default_zip_code=active_settings.target_zip_code,
            default_monitoring_location_id=active_settings.usgs_monitoring_location_id,
            zip_codes=observed["airnow"],
            monitoring_location_ids=observed["usgs"],
            stations=stations,
        )

    @fastapi_app.get("/readings", response_model=list[SensorReading])
    async def list_readings(
        request: Request,
        source: Annotated[SourceType | None, Query()] = None,
        metric: Annotated[str | None, Query()] = None,
        station_id: Annotated[str | None, Query()] = None,
        zip_code: Annotated[str | None, Query()] = None,
        monitoring_location_id: Annotated[str | None, Query()] = None,
        hours: Annotated[int, Query(ge=1, le=168)] = 24,
    ) -> list[SensorReading]:
        """Return chronological sensor readings within the requested lookback window."""
        active_db = _get_db(request)
        since = datetime.now(UTC) - timedelta(hours=hours)
        return await active_db.get_readings(
            source=source,
            metric=_clean_optional_filter(metric),
            since=since,
            station_id=_clean_optional_filter(station_id),
            zip_code=_clean_optional_filter(zip_code),
            monitoring_location_id=_clean_optional_filter(monitoring_location_id),
        )

    @fastapi_app.get("/readings/summary", response_model=list[MetricSummary])
    async def summarize_readings(
        request: Request,
        source: Annotated[SourceType | None, Query()] = None,
        metric: Annotated[str | None, Query()] = None,
        station_id: Annotated[str | None, Query()] = None,
        zip_code: Annotated[str | None, Query()] = None,
        monitoring_location_id: Annotated[str | None, Query()] = None,
        hours: Annotated[int, Query(ge=1, le=168)] = 24,
    ) -> list[MetricSummary]:
        """Return baseline statistics and latest values per sensor metric stream."""
        active_db = _get_db(request)
        since = datetime.now(UTC) - timedelta(hours=hours)
        readings = await active_db.get_readings(
            source=source,
            metric=_clean_optional_filter(metric),
            since=since,
            station_id=_clean_optional_filter(station_id),
            zip_code=_clean_optional_filter(zip_code),
            monitoring_location_id=_clean_optional_filter(monitoring_location_id),
        )
        return _summarize_readings(readings)

    @fastapi_app.get("/anomalies", response_model=list[Anomaly])
    async def list_anomalies(
        request: Request,
        source: Annotated[SourceType | None, Query()] = None,
        severity: Annotated[SeverityType | None, Query()] = None,
        station_id: Annotated[str | None, Query()] = None,
        zip_code: Annotated[str | None, Query()] = None,
        monitoring_location_id: Annotated[str | None, Query()] = None,
        hours: Annotated[int | None, Query(ge=1, le=168)] = None,
        limit: Annotated[int, Query(ge=1, le=500)] = 50,
    ) -> list[Anomaly]:
        """Return detected anomalies ordered newest-first with optional filters."""
        active_db = _get_db(request)
        since = datetime.now(UTC) - timedelta(hours=hours) if hours is not None else None
        return await active_db.get_anomalies(
            source=source,
            severity=severity,
            limit=limit,
            station_id=_clean_optional_filter(station_id),
            zip_code=_clean_optional_filter(zip_code),
            monitoring_location_id=_clean_optional_filter(monitoring_location_id),
            since=since,
        )

    @fastapi_app.post("/poll", response_model=PollResult)
    async def trigger_poll(
        request: Request,
        force: Annotated[bool, Query()] = False,
        zip_code: Annotated[str | None, Query(min_length=1, max_length=10)] = None,
        monitoring_location_id: Annotated[str | None, Query(min_length=1, max_length=64)] = None,
    ) -> PollResult:
        """Trigger an immediate on-demand poll (respecting TTL cache unless force=true)."""
        active_poller = _get_poller(request)
        clean_zip = _clean_required_override(zip_code, field_name="zip_code")
        clean_location_id = _clean_required_override(
            monitoring_location_id,
            field_name="monitoring_location_id",
        )
        return await active_poller.poll_once(
            force=force,
            zip_code=clean_zip,
            monitoring_location_id=clean_location_id,
        )

    @fastapi_app.get("/rss")
    async def anomalies_rss_feed(request: Request) -> Response:
        """Return a valid RSS 2.0 XML feed of the 20 most recent anomalies."""
        active_db = _get_db(request)
        active_settings = _get_settings_from_state(request)
        recent_anomalies = await active_db.get_anomalies(limit=20)
        base_url = str(request.base_url).rstrip("/")
        xml_payload = build_anomalies_rss(
            recent_anomalies,
            base_url=base_url,
            ttl_minutes=active_settings.poll_interval_minutes,
        )
        return Response(content=xml_payload, media_type="application/rss+xml")

    return fastapi_app


app = create_app()
