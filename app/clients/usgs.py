"""Async client for the USGS Water Data OGC API v1 (latest-continuous)."""

from __future__ import annotations

import logging
import math
from datetime import UTC, datetime
from typing import Any

import httpx

from app.clients.http import UpstreamAPIError, fetch_json_with_retry
from app.config import Settings
from app.models import SensorReading

logger = logging.getLogger(__name__)

USGS_OGC_LATEST_URL = "https://api.waterdata.usgs.gov/ogcapi/v1/collections/latest-continuous/items"

# Maps USGS parameter codes to normalized (metric_name, default_unit).
USGS_PARAMETER_MAP: dict[str, tuple[str, str]] = {
    "00060": ("streamflow", "ft3/s"),
    "00065": ("gage_height", "ft"),
    "00010": ("water_temp", "deg C"),
    "63680": ("turbidity", "FNU"),
}


def _parse_iso_utc(raw_time: Any) -> datetime | None:
    """Parse an ISO-8601 timestamp string (supporting 'Z') into UTC datetime."""
    if not isinstance(raw_time, str) or not raw_time.strip():
        return None
    normalized = raw_time.strip()
    if normalized.endswith("Z"):
        normalized = f"{normalized[:-1]}+00:00"
    try:
        parsed = datetime.fromisoformat(normalized)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _parse_feature(feature: Any, default_station_id: str) -> SensorReading | None:
    """Normalize a single USGS OGC GeoJSON feature into `SensorReading`."""
    if not isinstance(feature, dict):
        return None
    props = feature.get("properties")
    if not isinstance(props, dict):
        return None

    param_code = props.get("parameter_code")
    if not isinstance(param_code, str) or param_code.strip() not in USGS_PARAMETER_MAP:
        return None
    metric, default_unit = USGS_PARAMETER_MAP[param_code.strip()]

    raw_value = props.get("value")
    if isinstance(raw_value, bool) or raw_value is None:
        return None
    try:
        numeric_value = float(raw_value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(numeric_value):
        return None

    recorded_at = _parse_iso_utc(props.get("time"))
    if recorded_at is None:
        return None

    raw_unit = props.get("unit_of_measure")
    unit = raw_unit.strip() if isinstance(raw_unit, str) and raw_unit.strip() else default_unit

    raw_station = props.get("monitoring_location_id")
    station_id = (
        raw_station.strip()
        if isinstance(raw_station, str) and raw_station.strip()
        else default_station_id
    )

    return SensorReading(
        source="usgs",
        station_id=station_id,
        metric=metric,
        value=numeric_value,
        unit=unit,
        recorded_at=recorded_at,
    )


class USGSClient:
    """Async ETL client for USGS Water Data OGC API v1 latest-continuous items."""

    def __init__(
        self,
        settings: Settings,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        self._settings = settings
        self._http_client = http_client

    async def fetch_latest_readings(
        self,
        *,
        monitoring_location_id: str | None = None,
    ) -> list[SensorReading]:
        """Fetch and normalize latest USGS continuous readings for the target station."""
        resolved_location_id = (
            monitoring_location_id
            if monitoring_location_id is not None
            else self._settings.usgs_monitoring_location_id
        ).strip()
        if not resolved_location_id:
            raise ValueError("USGS monitoring_location_id must not be blank.")

        params: dict[str, Any] = {
            "f": "json",
            "monitoring_location_id": resolved_location_id,
            "limit": 50,
        }
        headers: dict[str, str] = {}
        api_key = self._settings.usgs_api_key.get_secret_value().strip()
        if api_key:
            headers["X-Api-Key"] = api_key

        if self._http_client is not None:
            payload = await self._request(self._http_client, params, headers)
        else:
            async with httpx.AsyncClient() as client:
                payload = await self._request(client, params, headers)

        if not isinstance(payload, dict):
            raise UpstreamAPIError(
                source="usgs",
                message="usgs returned unexpected non-object GeoJSON payload",
            )

        features = payload.get("features")
        if features is None:
            return []
        if not isinstance(features, list):
            raise UpstreamAPIError(
                source="usgs",
                message="usgs payload 'features' field is not a list",
            )

        readings: list[SensorReading] = []
        for feature in features:
            reading = _parse_feature(
                feature,
                default_station_id=resolved_location_id,
            )
            if reading is not None:
                readings.append(reading)

        return readings

    async def _request(
        self,
        client: httpx.AsyncClient,
        params: dict[str, Any],
        headers: dict[str, str],
    ) -> Any:
        return await fetch_json_with_retry(
            client,
            source="usgs",
            url=USGS_OGC_LATEST_URL,
            params=params,
            headers=headers or None,
            request_timeout=self._settings.http_timeout_seconds,
            max_retries=self._settings.http_max_retries,
            backoff_base=self._settings.http_backoff_base_seconds,
        )
