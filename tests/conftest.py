"""Shared pytest fixtures and realistic mocked API payloads for LWAQAAS."""

from __future__ import annotations

from collections.abc import AsyncIterator
from typing import Any

import pytest

from app.config import Settings
from app.db import Database


@pytest.fixture
def test_settings() -> Settings:
    """Return isolated in-memory test settings with fast zero-delay retries."""
    return Settings(
        _env_file=None,
        airnow_api_key="test-airnow-secret",
        usgs_api_key="test-usgs-secret",
        target_zip_code="19104",
        airnow_distance_miles=25,
        usgs_monitoring_location_id="USGS-01474500",
        database_path=":memory:",
        poll_interval_minutes=15,
        cache_ttl_seconds=300,
        http_timeout_seconds=2.0,
        http_max_retries=3,
        http_backoff_base_seconds=0.0,
    )


@pytest.fixture
async def db() -> AsyncIterator[Database]:
    """Yield a connected and schema-initialized in-memory SQLite database."""
    database = Database(":memory:")
    await database.connect()
    await database.init_schema()
    try:
        yield database
    finally:
        await database.close()


@pytest.fixture
def airnow_valid_payload() -> list[dict[str, Any]]:
    """Return a realistic AirNow ZIP observation JSON array."""
    return [
        {
            "DateObserved": "2026-12-03 ",
            "HourObserved": 14,
            "LocalTimeZone": "EST",
            "ReportingArea": "Philadelphia",
            "StateCode": "PA",
            "Latitude": 39.95,
            "Longitude": -75.16,
            "ParameterName": "PM2.5",
            "AQI": 42,
            "Category": {"Number": 1, "Name": "Good"},
        },
        {
            "DateObserved": "2026-12-03",
            "HourObserved": 14,
            "LocalTimeZone": "EST",
            "ReportingArea": "Philadelphia",
            "StateCode": "PA",
            "ParameterName": "O3",
            "AQI": 31,
            "Category": {"Number": 1, "Name": "Good"},
        },
    ]


@pytest.fixture
def usgs_valid_payload() -> dict[str, Any]:
    """Return a realistic USGS Water Data OGC API v1 GeoJSON FeatureCollection."""
    return {
        "type": "FeatureCollection",
        "features": [
            {
                "type": "Feature",
                "id": "feat-00060",
                "properties": {
                    "monitoring_location_id": "USGS-01474500",
                    "parameter_code": "00060",
                    "value": "2450.0",
                    "unit_of_measure": "ft3/s",
                    "time": "2026-12-03T19:00:00Z",
                },
            },
            {
                "type": "Feature",
                "id": "feat-00065",
                "properties": {
                    "monitoring_location_id": "USGS-01474500",
                    "parameter_code": "00065",
                    "value": 6.12,
                    "unit_of_measure": "ft",
                    "time": "2026-12-03T19:00:00Z",
                },
            },
            {
                "type": "Feature",
                "id": "feat-00010",
                "properties": {
                    "monitoring_location_id": "USGS-01474500",
                    "parameter_code": "00010",
                    "value": 9.4,
                    "unit_of_measure": "deg C",
                    "time": "2026-12-03T19:00:00Z",
                },
            },
        ],
    }
