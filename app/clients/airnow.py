"""Async client for the AirNow Current Observations by ZIP Code REST API."""

from __future__ import annotations

import logging
import math
from datetime import UTC, date, datetime, time, timedelta, timezone
from typing import Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import httpx

from app.clients.http import UpstreamAPIError, fetch_json_with_retry
from app.config import Settings
from app.models import SensorReading

logger = logging.getLogger(__name__)

AIRNOW_OBSERVATION_URL = "https://www.airnowapi.org/aq/observation/zipCode/current/"
AIRNOW_TARGET_PARAMETERS = frozenset({"PM2.5", "O3", "PM10"})

# Fixed offsets for standard US AirNow abbreviations (ZoneInfo lacks DST abbrevs like EDT/PDT).
_TIMEZONE_OFFSETS: dict[str, timezone] = {
    "UTC": UTC,
    "GMT": UTC,
    "EST": timezone(timedelta(hours=-5)),
    "EDT": timezone(timedelta(hours=-4)),
    "CST": timezone(timedelta(hours=-6)),
    "CDT": timezone(timedelta(hours=-5)),
    "MST": timezone(timedelta(hours=-7)),
    "MDT": timezone(timedelta(hours=-6)),
    "PST": timezone(timedelta(hours=-8)),
    "PDT": timezone(timedelta(hours=-7)),
    "AKST": timezone(timedelta(hours=-9)),
    "AKDT": timezone(timedelta(hours=-8)),
    "HST": timezone(timedelta(hours=-10)),
}


def _resolve_timezone(tz_name: str | None) -> timezone | ZoneInfo:
    """Resolve an AirNow LocalTimeZone string to a tzinfo object."""
    if not tz_name:
        return UTC
    cleaned = tz_name.strip()
    upper = cleaned.upper()
    if upper in _TIMEZONE_OFFSETS:
        return _TIMEZONE_OFFSETS[upper]
    try:
        return ZoneInfo(cleaned)
    except ZoneInfoNotFoundError:
        logger.warning("Unknown AirNow timezone %r; defaulting to UTC", cleaned)
        return UTC


def _parse_airnow_timestamp(
    date_observed: Any,
    hour_observed: Any,
    local_tz: Any,
) -> datetime | None:
    """Combine AirNow DateObserved, HourObserved, and LocalTimeZone into UTC datetime."""
    if not isinstance(date_observed, str) or not date_observed.strip():
        return None
    if isinstance(hour_observed, bool) or not isinstance(hour_observed, (int, float)):
        return None
    hour_int = int(hour_observed)
    if not (0 <= hour_int <= 23):
        return None

    try:
        obs_date = date.fromisoformat(date_observed.strip())
    except ValueError:
        return None

    tz = _resolve_timezone(local_tz if isinstance(local_tz, str) else None)
    local_dt = datetime.combine(obs_date, time(hour=hour_int), tzinfo=tz)
    return local_dt.astimezone(UTC)


def _parse_observation(item: Any, station_id: str) -> SensorReading | None:
    """Normalize a single AirNow JSON observation object into `SensorReading`."""
    if not isinstance(item, dict):
        return None

    param = item.get("ParameterName")
    if not isinstance(param, str) or param.strip() not in AIRNOW_TARGET_PARAMETERS:
        return None
    metric = param.strip()

    raw_aqi = item.get("AQI")
    if isinstance(raw_aqi, bool) or raw_aqi is None:
        return None
    try:
        aqi_value = float(raw_aqi)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(aqi_value) or aqi_value < 0:
        return None

    recorded_at = _parse_airnow_timestamp(
        item.get("DateObserved"),
        item.get("HourObserved"),
        item.get("LocalTimeZone"),
    )
    if recorded_at is None:
        return None

    return SensorReading(
        source="airnow",
        station_id=station_id,
        metric=metric,
        value=aqi_value,
        unit="AQI",
        recorded_at=recorded_at,
    )


class AirNowClient:
    """Async ETL client for AirNow ZIP code observations."""

    def __init__(
        self,
        settings: Settings,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        self._settings = settings
        self._http_client = http_client

    async def fetch_current_observations(
        self,
        *,
        zip_code: str | None = None,
    ) -> list[SensorReading]:
        """Fetch and normalize current AirNow AQI readings for the target ZIP code."""
        api_key = self._settings.airnow_api_key.get_secret_value().strip()
        if not api_key:
            raise UpstreamAPIError(
                source="airnow",
                message="airnow API key is not configured",
            )

        resolved_zip = (
            zip_code if zip_code is not None else self._settings.target_zip_code
        ).strip()
        if not resolved_zip:
            raise ValueError("AirNow zip_code must not be blank.")

        params = {
            "format": "application/json",
            "zipCode": resolved_zip,
            "distance": self._settings.airnow_distance_miles,
            "API_KEY": api_key,
        }

        if self._http_client is not None:
            payload = await self._request(self._http_client, params)
        else:
            async with httpx.AsyncClient() as client:
                payload = await self._request(client, params)

        if not isinstance(payload, list):
            raise UpstreamAPIError(
                source="airnow",
                message="airnow returned unexpected non-list payload",
            )

        readings: list[SensorReading] = []
        for item in payload:
            reading = _parse_observation(item, station_id=resolved_zip)
            if reading is not None:
                readings.append(reading)

        return readings

    async def _request(self, client: httpx.AsyncClient, params: dict[str, Any]) -> Any:
        return await fetch_json_with_retry(
            client,
            source="airnow",
            url=AIRNOW_OBSERVATION_URL,
            params=params,
            request_timeout=self._settings.http_timeout_seconds,
            max_retries=self._settings.http_max_retries,
            backoff_base=self._settings.http_backoff_base_seconds,
        )
