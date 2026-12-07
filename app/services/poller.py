"""Polling orchestrator coordinating async upstream clients, TTL caching, and DB writes."""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from functools import partial

from cachetools import TTLCache

from app.clients.airnow import AirNowClient
from app.clients.http import UpstreamAPIError
from app.clients.usgs import USGSClient
from app.config import Settings
from app.db import Database
from app.models import PollResult, SensorReading
from app.services.anomaly import AnomalyDetector

logger = logging.getLogger(__name__)


class PollerService:
    """Fetches AirNow and USGS data concurrently with TTL caching and fault isolation."""

    def __init__(
        self,
        db: Database,
        settings: Settings,
        airnow_client: AirNowClient | None = None,
        usgs_client: USGSClient | None = None,
        timer: Callable[[], float] | None = None,
        anomaly_detector: AnomalyDetector | None = None,
    ) -> None:
        self._db = db
        self._settings = settings
        self._airnow = airnow_client or AirNowClient(settings)
        self._usgs = usgs_client or USGSClient(settings)
        self._anomaly_detector = anomaly_detector or AnomalyDetector(db, settings)
        self._cache: TTLCache[str, list[SensorReading]] = TTLCache(
            maxsize=64,
            ttl=settings.cache_ttl_seconds,
            timer=timer or time.monotonic,
        )
        # Lock prevents concurrent poll triggers from causing duplicate upstream bursts.
        self._poll_lock = asyncio.Lock()
        self._last_success: dict[str, datetime | None] = {"airnow": None, "usgs": None}
        self._last_errors: dict[str, str | None] = {"airnow": None, "usgs": None}

    @property
    def last_success(self) -> dict[str, datetime | None]:
        """Return timestamps of the most recent successful upstream poll per source."""
        return dict(self._last_success)

    @property
    def last_errors(self) -> dict[str, str | None]:
        """Return the latest error message per upstream source, if any."""
        return dict(self._last_errors)

    async def poll_once(
        self,
        *,
        force: bool = False,
        zip_code: str | None = None,
        monitoring_location_id: str | None = None,
    ) -> PollResult:
        """Poll AirNow and USGS concurrently, persist new readings, and isolate failures."""
        resolved_zip = (
            zip_code if zip_code is not None else self._settings.target_zip_code
        ).strip()
        if not resolved_zip:
            raise ValueError("AirNow zip_code must not be blank.")

        resolved_location_id = (
            monitoring_location_id
            if monitoring_location_id is not None
            else self._settings.usgs_monitoring_location_id
        ).strip()
        if not resolved_location_id:
            raise ValueError("USGS monitoring_location_id must not be blank.")

        async with self._poll_lock:
            airnow_key = f"airnow:{resolved_zip}"
            usgs_key = f"usgs:{resolved_location_id}"

            (
                (airnow_readings, airnow_cached, airnow_err),
                (
                    usgs_readings,
                    usgs_cached,
                    usgs_err,
                ),
            ) = await asyncio.gather(
                self._fetch_source(
                    "airnow",
                    airnow_key,
                    partial(self._airnow.fetch_current_observations, zip_code=resolved_zip),
                    force=force,
                ),
                self._fetch_source(
                    "usgs",
                    usgs_key,
                    partial(
                        self._usgs.fetch_latest_readings,
                        monitoring_location_id=resolved_location_id,
                    ),
                    force=force,
                ),
            )

            fresh_readings: list[SensorReading] = []
            if not airnow_cached:
                fresh_readings.extend(airnow_readings)
            if not usgs_cached:
                fresh_readings.extend(usgs_readings)

            inserted = await self._db.insert_readings(fresh_readings)
            anomalies = await self._anomaly_detector.evaluate_readings(inserted) if inserted else []

            errors: dict[str, str] = {}
            if airnow_err is not None:
                errors["airnow"] = airnow_err
            if usgs_err is not None:
                errors["usgs"] = usgs_err

            if not errors:
                status = "ok"
            elif len(errors) < 2:
                status = "partial"
            else:
                status = "failed"

            return PollResult(
                readings_fetched=len(airnow_readings) + len(usgs_readings),
                readings_inserted=len(inserted),
                anomalies_detected=len(anomalies),
                from_cache={"airnow": airnow_cached, "usgs": usgs_cached},
                errors=errors,
                status=status,
            )

    async def _fetch_source(
        self,
        source: str,
        cache_key: str,
        fetcher: Callable[[], Awaitable[list[SensorReading]]],
        *,
        force: bool,
    ) -> tuple[list[SensorReading], bool, str | None]:
        """Return `(readings, from_cache, error_message)` for a single upstream source."""
        if not force and cache_key in self._cache:
            logger.debug("TTL cache hit for %s", source)
            self._last_errors[source] = None
            return list(self._cache[cache_key]), True, None

        try:
            readings = await fetcher()
        except UpstreamAPIError as exc:
            msg = str(exc)
            self._last_errors[source] = msg
            logger.warning("Upstream poll failed for %s: %s", source, msg)
            return [], False, msg
        except Exception as exc:
            msg = f"{source} unexpected error ({type(exc).__name__})"
            self._last_errors[source] = msg
            logger.exception("Unexpected poll failure for %s (%s)", source, type(exc).__name__)
            return [], False, msg

        if self._settings.cache_ttl_seconds > 0:
            self._cache[cache_key] = readings
        self._last_success[source] = datetime.now(UTC)
        self._last_errors[source] = None
        return readings, False, None
