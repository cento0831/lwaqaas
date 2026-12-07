"""Async client for the AirNow Current Observations REST API."""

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

# AirNow retired /aq/observation/zipCode/current/ and /aq/observation/latLong/current/
# on 2026-09-30 in favor of the unified ziplatlong endpoint (without `distance`).
AIRNOW_OBSERVATION_URL = "https://www.airnowapi.org/aq/observation/current/ziplatlong"
AIRNOW_TARGET_PARAMETERS = frozenset({"PM2.5", "O3", "PM10"})
_PARAMETER_ALIASES: dict[str, str] = {
    "OZONE": "O3",
}

_HTTP_STATUS_GUIDANCE: dict[int, str] = {
    401: (
        "AirNow API authentication failed (HTTP 401): verify AIRNOW_API_KEY is valid "
        "and active at https://docs.airnowapi.org/."
    ),
    403: (
        "AirNow API access forbidden (HTTP 403): check AIRNOW_API_KEY permissions, "
        "account status, and usage limits at https://docs.airnowapi.org/."
    ),
    410: (
        "AirNow API endpoint or parameters retired (HTTP 410 Gone): verify the client "
        "targets https://www.airnowapi.org/aq/observation/current/ziplatlong without "
        "deprecated parameters per https://docs.airnowapi.org/webservices."
    ),
}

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


def _first_present(item: dict[str, Any], *keys: str) -> Any:
    """Return the first non-None value among candidate keys in `item`."""
    for key in keys:
        value = item.get(key)
        if value is not None:
            return value
    return None


def _parse_hour_observed(hour_observed: Any) -> tuple[int, int] | None:
    """Parse AirNow hourObserved (int/float hour or 'HH:MM' / 'HH' string)."""
    if isinstance(hour_observed, bool) or hour_observed is None:
        return None
    if isinstance(hour_observed, (int, float)):
        if not math.isfinite(hour_observed):
            return None
        hour_int = int(hour_observed)
        return (hour_int, 0) if 0 <= hour_int <= 23 else None
    if isinstance(hour_observed, str):
        cleaned = hour_observed.strip()
        if not cleaned:
            return None
        parts = cleaned.split(":")
        if len(parts) > 2 or not all(part.isdigit() for part in parts):
            return None
        hour_int = int(parts[0])
        minute_int = int(parts[1]) if len(parts) == 2 else 0
        if 0 <= hour_int <= 23 and 0 <= minute_int <= 59:
            return (hour_int, minute_int)
    return None


def _parse_airnow_timestamp(
    date_observed: Any,
    hour_observed: Any,
    local_tz: Any,
) -> datetime | None:
    """Combine AirNow dateObserved, hourObserved, and localTimeZone into UTC datetime."""
    if not isinstance(date_observed, str) or not date_observed.strip():
        return None
    parsed_time = _parse_hour_observed(hour_observed)
    if parsed_time is None:
        return None
    hour_int, minute_int = parsed_time

    try:
        obs_date = date.fromisoformat(date_observed.strip())
    except ValueError:
        return None

    tz = _resolve_timezone(local_tz if isinstance(local_tz, str) else None)
    local_dt = datetime.combine(obs_date, time(hour=hour_int, minute=minute_int), tzinfo=tz)
    return local_dt.astimezone(UTC)


def _parse_observation(item: Any, station_id: str) -> SensorReading | None:
    """Normalize a single AirNow JSON observation object into `SensorReading`."""
    if not isinstance(item, dict):
        return None

    raw_param = _first_present(item, "parameterName", "ParameterName")
    if not isinstance(raw_param, str):
        return None
    cleaned_param = raw_param.strip()
    metric = _PARAMETER_ALIASES.get(cleaned_param.upper(), cleaned_param)
    if metric not in AIRNOW_TARGET_PARAMETERS:
        return None

    raw_aqi = _first_present(item, "nowcastAQI", "aqi", "AQI")
    if isinstance(raw_aqi, bool) or raw_aqi is None:
        return None
    try:
        aqi_value = float(raw_aqi)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(aqi_value) or aqi_value < 0:
        return None

    recorded_at = _parse_airnow_timestamp(
        _first_present(item, "dateObserved", "DateObserved"),
        _first_present(item, "hourObserved", "HourObserved"),
        _first_present(item, "localTimeZone", "LocalTimeZone"),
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


def _validate_coordinates(
    latitude: float | None,
    longitude: float | None,
) -> tuple[float, float] | None:
    """Validate optional coordinate pairs, ensuring both or neither are provided."""
    if latitude is None and longitude is None:
        return None
    if latitude is None or longitude is None:
        raise ValueError("Both latitude and longitude must be provided together.")
    if isinstance(latitude, bool) or isinstance(longitude, bool):
        raise ValueError("Latitude and longitude must be numeric values.")
    lat = float(latitude)
    lon = float(longitude)
    if not (math.isfinite(lat) and -90.0 <= lat <= 90.0):
        raise ValueError("Latitude must be finite and between -90 and 90.")
    if not (math.isfinite(lon) and -180.0 <= lon <= 180.0):
        raise ValueError("Longitude must be finite and between -180 and 180.")
    return (lat, lon)


def _format_web_service_error(payload: dict[str, Any], api_key: str) -> str | None:
    """Extract a secret-safe error summary if AirNow returned a WebServiceError dict."""
    if "WebServiceError" not in payload:
        return None
    raw_err = payload["WebServiceError"]
    detail = ""
    if isinstance(raw_err, list) and raw_err:
        first = raw_err[0]
        detail = str(first.get("Message", first) if isinstance(first, dict) else first)
    elif raw_err is not None:
        detail = str(raw_err)
    if api_key and api_key in detail:
        detail = detail.replace(api_key, "[REDACTED]")
    return f"airnow web service error: {detail}" if detail else "airnow web service error"


class AirNowClient:
    """Async ETL client for AirNow current observations by ZIP code or lat/lon."""

    def __init__(
        self,
        settings: Settings,
        http_client: httpx.AsyncClient | None = None,
        *,
        latitude: float | None = None,
        longitude: float | None = None,
    ) -> None:
        self._settings = settings
        self._http_client = http_client
        self._default_coords = _validate_coordinates(latitude, longitude)

    def _build_query_params(
        self,
        *,
        api_key: str,
        zip_code: str | None,
        latitude: float | None,
        longitude: float | None,
    ) -> tuple[dict[str, Any], str]:
        """Build AirNow ziplatlong query params (without deprecated `distance`) and station_id."""
        coords = _validate_coordinates(latitude, longitude)
        if zip_code is not None and coords is not None:
            raise ValueError("Specify either zip_code or latitude/longitude, not both.")

        params: dict[str, Any] = {
            "format": "application/json",
            "API_KEY": api_key,
        }

        effective_coords = (
            coords if coords is not None else (self._default_coords if zip_code is None else None)
        )
        if effective_coords is not None:
            lat, lon = effective_coords
            params["latitude"] = lat
            params["longitude"] = lon
            station_id = f"{lat:.4f},{lon:.4f}"
            return params, station_id

        resolved_zip = (
            zip_code if zip_code is not None else self._settings.target_zip_code
        ).strip()
        if not resolved_zip:
            raise ValueError("AirNow zip_code must not be blank.")
        params["zipCode"] = resolved_zip
        return params, resolved_zip

    async def fetch_current_observations(
        self,
        *,
        zip_code: str | None = None,
    ) -> list[SensorReading]:
        """Fetch and normalize current AirNow AQI readings for the target ZIP code."""
        latitude: float | None = None,
        longitude: float | None = None,
    ) -> list[SensorReading]:
        """Fetch and normalize current AirNow AQI readings by ZIP code or lat/lon."""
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
        params, station_id = self._build_query_params(
            api_key=api_key,
            zip_code=zip_code,
            latitude=latitude,
            longitude=longitude,
        )

        if self._http_client is not None:
            payload = await self._request(self._http_client, params)
        else:
            async with httpx.AsyncClient() as client:
                payload = await self._request(client, params)

        if isinstance(payload, dict):
            err_msg = _format_web_service_error(payload, api_key)
            if err_msg is not None:
                logger.error("%s", err_msg)
                raise UpstreamAPIError(source="airnow", message=err_msg)

        if not isinstance(payload, list):
            raise UpstreamAPIError(
                source="airnow",
                message="airnow returned unexpected non-list payload",
            )

        readings: list[SensorReading] = []
        for item in payload:
            reading = _parse_observation(item, station_id=resolved_zip)
            reading = _parse_observation(item, station_id=station_id)
            if reading is not None:
                readings.append(reading)

        return readings

    async def _request(self, client: httpx.AsyncClient, params: dict[str, Any]) -> Any:
        try:
            return await fetch_json_with_retry(
                client,
                source="airnow",
                url=AIRNOW_OBSERVATION_URL,
                params=params,
                request_timeout=self._settings.http_timeout_seconds,
                max_retries=self._settings.http_max_retries,
                backoff_base=self._settings.http_backoff_base_seconds,
            )
        except UpstreamAPIError as exc:
            guidance = (
                _HTTP_STATUS_GUIDANCE.get(exc.status_code) if exc.status_code is not None else None
            )
            if guidance is not None:
                logger.error("%s", guidance)
                raise UpstreamAPIError(
                    source="airnow",
                    message=guidance,
                    status_code=exc.status_code,
                ) from exc
            raise
