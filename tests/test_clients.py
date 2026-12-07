"""Mocked unit tests for AirNow, USGS OGC API v1 clients, and SQLite repository."""

from __future__ import annotations

import logging
from datetime import UTC, datetime
from typing import Any

import httpx
import pytest
import respx

from app.clients.airnow import AIRNOW_OBSERVATION_URL, AirNowClient
from app.clients.http import RateLimitError, UpstreamAPIError
from app.clients.usgs import USGS_OGC_LATEST_URL, USGSClient
from app.config import Settings
from app.db import Database
from app.models import SensorReading


class TestAirNowClient:
    """Unit tests for `AirNowClient` using `respx` HTTP mocks."""

    @respx.mock
    async def test_fetch_valid_observations(
        self,
        test_settings: Settings,
        airnow_valid_payload: list[dict[str, Any]],
    ) -> None:
        route = respx.get(AIRNOW_OBSERVATION_URL).mock(
            return_value=httpx.Response(200, json=airnow_valid_payload)
        )

        client = AirNowClient(test_settings)
        readings = await client.fetch_current_observations()

        assert route.called
        sent_params = route.calls[0].request.url.params
        assert sent_params["format"] == "application/json"
        assert sent_params["zipCode"] == "19104"
        assert sent_params["API_KEY"] == "test-airnow-secret"
        assert "distance" not in sent_params
        assert len(readings) == 2
        pm25, ozone = readings
        assert pm25.source == "airnow"
        assert pm25.station_id == "19104"
        assert pm25.metric == "PM2.5"
        assert pm25.value == 42.0
        assert pm25.unit == "AQI"
        # 14:00 EST (-05:00) == 19:00 UTC
        assert pm25.recorded_at == datetime(2026, 12, 3, 19, 0, tzinfo=UTC)
        assert ozone.metric == "O3"
        assert ozone.value == 31.0

    @respx.mock
    async def test_fetch_2026_spec_camelcase_and_ozone_mapping(
        self,
        test_settings: Settings,
    ) -> None:
        payload = [
            {
                "dateObserved": "2026-12-03",
                "hourObserved": "15:00",
                "localTimeZone": "EST",
                "reportingAreaName": "Philadelphia",
                "siteID": "421010055",
                "parameterName": "PM2.5",
                "nowcastAQI": 55,
                "aqiCategoryName": "Moderate",
            },
            {
                "dateObserved": "2026-12-03",
                "hourObserved": "15:00",
                "localTimeZone": "EST",
                "reportingAreaName": "Philadelphia",
                "siteID": "421010055",
                "parameterName": "OZONE",
                "nowcastAQI": None,
                "aqi": 41,
                "aqiCategoryName": "Good",
            },
        ]
        route = respx.get(AIRNOW_OBSERVATION_URL).mock(
            return_value=httpx.Response(200, json=payload)
        )

        readings = await AirNowClient(test_settings).fetch_current_observations(zip_code="19104")

        assert route.called
        assert "distance" not in route.calls[0].request.url.params
        assert len(readings) == 2
        pm25, ozone = readings
        assert pm25.metric == "PM2.5"
        assert pm25.value == 55.0
        # 15:00 EST (-05:00) == 20:00 UTC
        assert pm25.recorded_at == datetime(2026, 12, 3, 20, 0, tzinfo=UTC)
        assert ozone.metric == "O3"
        assert ozone.value == 41.0

    @respx.mock
    async def test_fetch_by_lat_lon_omits_zip_and_distance(
        self,
        test_settings: Settings,
    ) -> None:
        payload = [
            {
                "dateObserved": "2026-12-03",
                "hourObserved": "14:00",
                "localTimeZone": "PST",
                "parameterName": "PM2.5",
                "nowcastAQI": 29,
            }
        ]
        route = respx.get(AIRNOW_OBSERVATION_URL).mock(
            return_value=httpx.Response(200, json=payload)
        )

        client = AirNowClient(test_settings, latitude=37.7749, longitude=-122.4194)
        readings = await client.fetch_current_observations()

        assert route.called
        sent_params = route.calls[0].request.url.params
        assert sent_params["latitude"] == "37.7749"
        assert sent_params["longitude"] == "-122.4194"
        assert "zipCode" not in sent_params
        assert "distance" not in sent_params
        assert len(readings) == 1
        assert readings[0].station_id == "37.7749,-122.4194"
        # 14:00 PST (-08:00) == 22:00 UTC
        assert readings[0].recorded_at == datetime(2026, 12, 3, 22, 0, tzinfo=UTC)

        # Explicit per-call override also works cleanly
        await client.fetch_current_observations(latitude=39.95, longitude=-75.16)
        override_params = route.calls[1].request.url.params
        assert override_params["latitude"] == "39.95"
        assert override_params["longitude"] == "-75.16"
        assert "zipCode" not in override_params

    async def test_invalid_location_arguments_raise_value_error(
        self,
        test_settings: Settings,
    ) -> None:
        with pytest.raises(ValueError, match="latitude and longitude"):
            AirNowClient(test_settings, latitude=39.95)

        client = AirNowClient(test_settings)
        with pytest.raises(ValueError, match="latitude and longitude"):
            await client.fetch_current_observations(longitude=-75.16)
        with pytest.raises(ValueError, match="not both"):
            await client.fetch_current_observations(
                zip_code="19104",
                latitude=39.95,
                longitude=-75.16,
            )
        with pytest.raises(ValueError, match="between -90 and 90"):
            await client.fetch_current_observations(latitude=95.0, longitude=-75.16)

    @pytest.mark.parametrize(
        ("status_code", "expected_fragment"),
        [
            (410, "HTTP 410"),
            (401, "HTTP 401"),
            (403, "HTTP 403"),
        ],
    )
    @respx.mock
    async def test_http_410_401_403_logs_actionable_message_without_leaking_key(
        self,
        test_settings: Settings,
        caplog: pytest.LogCaptureFixture,
        status_code: int,
        expected_fragment: str,
    ) -> None:
        respx.get(AIRNOW_OBSERVATION_URL).mock(
            return_value=httpx.Response(
                status_code,
                json={"WebServiceError": [{"Message": "Error"}]},
            )
        )

        with (
            caplog.at_level(logging.ERROR, logger="app.clients.airnow"),
            pytest.raises(UpstreamAPIError) as exc_info,
        ):
            await AirNowClient(test_settings).fetch_current_observations()

        assert exc_info.value.status_code == status_code
        assert expected_fragment in str(exc_info.value)
        assert expected_fragment in caplog.text
        assert "docs.airnowapi.org" in caplog.text
        assert "test-airnow-secret" not in caplog.text
        assert "test-airnow-secret" not in str(exc_info.value)

    @respx.mock
    async def test_web_service_error_dict_raises_without_leaking_key(
        self,
        test_settings: Settings,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        respx.get(AIRNOW_OBSERVATION_URL).mock(
            return_value=httpx.Response(
                200,
                json={"WebServiceError": [{"Message": "Invalid API key"}]},
            )
        )

        with (
            caplog.at_level(logging.ERROR, logger="app.clients.airnow"),
            pytest.raises(UpstreamAPIError) as exc_info,
        ):
            await AirNowClient(test_settings).fetch_current_observations()

        assert "Invalid API key" in str(exc_info.value)
        assert "test-airnow-secret" not in str(exc_info.value)
        assert "test-airnow-secret" not in caplog.text

    @respx.mock
    async def test_skips_null_negative_and_invalid_readings(
        self,
        test_settings: Settings,
    ) -> None:
        payload = [
            {
                "DateObserved": "2026-12-03",
                "HourObserved": 14,
                "LocalTimeZone": "EST",
                "ParameterName": "PM2.5",
                "AQI": None,
            },
            {
                "DateObserved": "2026-12-03",
                "HourObserved": 14,
                "LocalTimeZone": "EST",
                "ParameterName": "O3",
                "AQI": -1,
            },
            {
                "DateObserved": "2026-12-03",
                "HourObserved": 14,
                "LocalTimeZone": "EST",
                "ParameterName": "CO",
                "AQI": 15,
            },
            {
                "DateObserved": "2026-12-03",
                "HourObserved": 14,
                "LocalTimeZone": "EDT",
                "ParameterName": "PM10",
                "AQI": 28,
            },
        ]
        respx.get(AIRNOW_OBSERVATION_URL).mock(return_value=httpx.Response(200, json=payload))

        readings = await AirNowClient(test_settings).fetch_current_observations()

        assert len(readings) == 1
        assert readings[0].metric == "PM10"
        assert readings[0].value == 28.0
        # 14:00 EDT (-04:00) == 18:00 UTC
        assert readings[0].recorded_at == datetime(2026, 12, 3, 18, 0, tzinfo=UTC)

    @respx.mock
    async def test_rate_limit_429_does_not_leak_api_key(
        self,
        test_settings: Settings,
    ) -> None:
        route = respx.get(AIRNOW_OBSERVATION_URL).mock(
            return_value=httpx.Response(429, headers={"Retry-After": "60"})
        )

        with pytest.raises(RateLimitError) as exc_info:
            await AirNowClient(test_settings).fetch_current_observations()

        assert route.call_count == 1
        assert exc_info.value.status_code == 429
        assert exc_info.value.retry_after == "60"
        assert "test-airnow-secret" not in str(exc_info.value)

    @respx.mock
    async def test_5xx_retries_and_recovers(
        self,
        test_settings: Settings,
        airnow_valid_payload: list[dict[str, Any]],
    ) -> None:
        route = respx.get(AIRNOW_OBSERVATION_URL).mock(
            side_effect=[
                httpx.Response(503),
                httpx.Response(500),
                httpx.Response(200, json=airnow_valid_payload),
            ]
        )

        readings = await AirNowClient(test_settings).fetch_current_observations()

        assert route.call_count == 3
        assert len(readings) == 2

    @respx.mock
    async def test_timeout_exhausts_retries_without_leaking_key(
        self,
        test_settings: Settings,
    ) -> None:
        route = respx.get(AIRNOW_OBSERVATION_URL).mock(side_effect=httpx.ReadTimeout("timed out"))

        with pytest.raises(UpstreamAPIError) as exc_info:
            await AirNowClient(test_settings).fetch_current_observations()

        assert route.call_count == test_settings.http_max_retries
        assert "test-airnow-secret" not in str(exc_info.value)


class TestUSGSClient:
    """Unit tests for `USGSClient` using `respx` HTTP mocks."""

    @respx.mock
    async def test_fetch_valid_ogc_features(
        self,
        test_settings: Settings,
        usgs_valid_payload: dict[str, Any],
    ) -> None:
        route = respx.get(USGS_OGC_LATEST_URL).mock(
            return_value=httpx.Response(200, json=usgs_valid_payload)
        )

        readings = await USGSClient(test_settings).fetch_latest_readings()

        assert route.called
        sent_headers = route.calls[0].request.headers
        assert sent_headers.get("X-Api-Key") == "test-usgs-secret"
        assert len(readings) == 3
        by_metric = {r.metric: r for r in readings}
        assert by_metric["streamflow"].value == 2450.0
        assert by_metric["streamflow"].unit == "ft3/s"
        assert by_metric["gage_height"].value == 6.12
        assert by_metric["water_temp"].value == 9.4

    @respx.mock
    async def test_skips_null_non_numeric_and_empty_features(
        self,
        test_settings: Settings,
    ) -> None:
        payload = {
            "type": "FeatureCollection",
            "features": [
                {
                    "type": "Feature",
                    "properties": {
                        "parameter_code": "00060",
                        "value": None,
                        "unit_of_measure": "ft3/s",
                        "time": "2026-12-03T19:00:00Z",
                    },
                },
                {
                    "type": "Feature",
                    "properties": {
                        "parameter_code": "00010",
                        "value": "Ice",
                        "unit_of_measure": "deg C",
                        "time": "2026-12-03T19:00:00Z",
                    },
                },
                {
                    "type": "Feature",
                    "properties": {
                        "parameter_code": "63680",
                        "value": "12.5",
                        "unit_of_measure": "",
                        "time": "2026-12-03T19:00:00Z",
                    },
                },
            ],
        }
        respx.get(USGS_OGC_LATEST_URL).mock(return_value=httpx.Response(200, json=payload))

        readings = await USGSClient(test_settings).fetch_latest_readings()

        assert len(readings) == 1
        assert readings[0].metric == "turbidity"
        assert readings[0].unit == "FNU"
        assert readings[0].value == 12.5

    @respx.mock
    async def test_empty_features_list_returns_empty(
        self,
        test_settings: Settings,
    ) -> None:
        respx.get(USGS_OGC_LATEST_URL).mock(
            return_value=httpx.Response(200, json={"type": "FeatureCollection", "features": []})
        )

        readings = await USGSClient(test_settings).fetch_latest_readings()
        assert readings == []

    @respx.mock
    async def test_usgs_rate_limit_and_500_errors(
        self,
        test_settings: Settings,
    ) -> None:
        respx.get(USGS_OGC_LATEST_URL).mock(return_value=httpx.Response(429))
        with pytest.raises(RateLimitError):
            await USGSClient(test_settings).fetch_latest_readings()

        respx.get(USGS_OGC_LATEST_URL).mock(return_value=httpx.Response(502))
        with pytest.raises(UpstreamAPIError) as exc_info:
            await USGSClient(test_settings).fetch_latest_readings()
        assert exc_info.value.status_code == 502
        assert "test-usgs-secret" not in str(exc_info.value)


class TestDatabaseRepository:
    """Unit tests for parameterized SQLite persistence and deduplication."""

    async def test_insert_deduplication_and_queries(self, db: Database) -> None:
        assert await db.check_connectivity() is True
        assert await db.get_total_readings() == 0

        t1 = datetime(2026, 12, 3, 18, 0, tzinfo=UTC)
        t2 = datetime(2026, 12, 3, 19, 0, tzinfo=UTC)
        batch = [
            SensorReading(
                source="airnow",
                station_id="19104",
                metric="PM2.5",
                value=40.0,
                unit="AQI",
                recorded_at=t1,
            ),
            SensorReading(
                source="usgs",
                station_id="USGS-01474500",
                metric="streamflow",
                value=2450.0,
                unit="ft3/s",
                recorded_at=t2,
            ),
        ]

        first_insert = await db.insert_readings(batch)
        assert len(first_insert) == 2
        assert all(r.id is not None and r.ingested_at is not None for r in first_insert)

        # Duplicate insert should be ignored by UNIQUE(source, station_id, metric, recorded_at)
        second_insert = await db.insert_readings(batch)
        assert second_insert == []
        assert await db.get_total_readings() == 2

        airnow_only = await db.get_readings(source="airnow", metric="PM2.5")
        assert len(airnow_only) == 1
        assert airnow_only[0].value == 40.0

        last_polls = await db.get_last_poll_timestamps()
        assert last_polls["airnow"] is not None
        assert last_polls["usgs"] is not None
