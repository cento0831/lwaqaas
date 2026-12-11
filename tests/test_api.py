"""Integration tests for FastAPI endpoints, RSS 2.0 XML feed, and lifespan scheduler."""

from __future__ import annotations

import asyncio
import xml.etree.ElementTree as ET
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import AsyncMock

import httpx
import pytest
import respx

from app.clients.airnow import AIRNOW_OBSERVATION_URL
from app.clients.usgs import USGS_OGC_LATEST_URL
from app.config import Settings
from app.db import Database
from app.main import create_app
from app.models import Anomaly, SensorReading


@pytest.fixture
async def api_client(
    db: Database,
    test_settings: Settings,
) -> AsyncIterator[httpx.AsyncClient]:
    """Yield an AsyncClient wired to the FastAPI app with lifespan active and scheduler off."""
    fastapi_app = create_app(settings=test_settings, db=db, start_scheduler=False)
    async with (
        fastapi_app.router.lifespan_context(fastapi_app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=fastapi_app),
            base_url="http://testserver",
        ) as client,
    ):
        yield client


class TestDashboardAndHealthRoutes:
    """Tests for `GET /` and `GET /health`."""

    async def test_root_serves_dashboard_html(self, api_client: httpx.AsyncClient) -> None:
        resp = await api_client.get("/")
        assert resp.status_code == 200
        assert resp.headers["content-type"].startswith("text/html")
        body = resp.text
        assert "Chart" in body
        assert "Refresh Now" in body
        assert "/poll" in body
        assert 'href="/rss"' in body
        assert 'id="location-preset"' in body
        assert "19104" in body
        assert "USGS-01474500" in body
        assert 'id="zip-code-input"' in body
        assert 'id="usgs-location-input"' in body
        assert 'id="source-status-banner"' in body
        assert 'id="air-chart-notice"' in body
        assert 'id="water-chart-notice"' in body

    async def test_health_ok_and_error_on_db_failure(
        self,
        api_client: httpx.AsyncClient,
        db: Database,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        resp = await api_client.get("/health")
        assert resp.status_code == 200
        payload = resp.json()
        assert payload["status"] == "ok"
        assert payload["database_ok"] is True
        assert payload["total_readings"] == 0
        assert payload["last_poll_timestamps"] == {"airnow": None, "usgs": None}
        assert payload["details"] == {}

        # Simulate DB connectivity failure
        monkeypatch.setattr(db, "check_connectivity", AsyncMock(return_value=False))
        err_resp = await api_client.get("/health")
        assert err_resp.status_code == 200
        err_payload = err_resp.json()
        assert err_payload["status"] == "error"
        assert err_payload["database_ok"] is False
        assert "database" in err_payload["details"]

    async def test_stations_returns_defaults_and_distinct_db_stations(
        self,
        api_client: httpx.AsyncClient,
        db: Database,
    ) -> None:
        empty_resp = await api_client.get("/stations")
        assert empty_resp.status_code == 200
        empty_data = empty_resp.json()
        assert empty_data["default_zip_code"] == "19104"
        assert empty_data["default_monitoring_location_id"] == "USGS-01474500"
        assert empty_data["zip_codes"] == []
        assert empty_data["monitoring_location_ids"] == []
        assert empty_data["stations"] == []

        now = datetime.now(UTC).replace(microsecond=0)
        await db.insert_readings(
            [
                SensorReading(
                    source="airnow",
                    station_id="20001",
                    metric="PM2.5",
                    value=42.0,
                    unit="AQI",
                    recorded_at=now - timedelta(hours=2),
                ),
                SensorReading(
                    source="airnow",
                    station_id="19104",
                    metric="O3",
                    value=38.0,
                    unit="AQI",
                    recorded_at=now - timedelta(hours=1),
                ),
                SensorReading(
                    source="airnow",
                    station_id="19104",
                    metric="PM2.5",
                    value=44.0,
                    unit="AQI",
                    recorded_at=now,
                ),
                SensorReading(
                    source="usgs",
                    station_id="USGS-01646500",
                    metric="streamflow",
                    value=3200.0,
                    unit="ft3/s",
                    recorded_at=now - timedelta(hours=1),
                ),
            ]
        )

        populated_resp = await api_client.get("/stations")
        assert populated_resp.status_code == 200
        populated_data = populated_resp.json()
        assert populated_data["default_zip_code"] == "19104"
        assert populated_data["default_monitoring_location_id"] == "USGS-01474500"
        assert populated_data["zip_codes"] == ["19104", "20001"]
        assert populated_data["monitoring_location_ids"] == ["USGS-01646500"]
        assert len(populated_data["stations"]) == 3


class TestReadingsAndAnomaliesRoutes:
    """Tests for `GET /readings` and `GET /anomalies`."""

    async def test_readings_chronological_order_and_filters(
        self,
        api_client: httpx.AsyncClient,
        db: Database,
    ) -> None:
        now = datetime.now(UTC).replace(microsecond=0)
        await db.insert_readings(
            [
                SensorReading(
                    source="usgs",
                    station_id="USGS-01474500",
                    metric="streamflow",
                    value=2100.0,
                    unit="ft3/s",
                    recorded_at=now - timedelta(hours=30),
                ),
                SensorReading(
                    source="usgs",
                    station_id="USGS-01474500",
                    metric="streamflow",
                    value=2300.0,
                    unit="ft3/s",
                    recorded_at=now - timedelta(hours=2),
                ),
                SensorReading(
                    source="airnow",
                    station_id="19104",
                    metric="PM2.5",
                    value=45.0,
                    unit="AQI",
                    recorded_at=now - timedelta(hours=1),
                ),
            ]
        )

        default_resp = await api_client.get("/readings")
        assert default_resp.status_code == 200
        default_items = default_resp.json()
        assert len(default_items) == 2
        assert [item["metric"] for item in default_items] == ["streamflow", "PM2.5"]

        filtered_resp = await api_client.get(
            "/readings",
            params={"source": "usgs", "metric": "streamflow", "hours": 48},
        )
        assert filtered_resp.status_code == 200
        filtered_items = filtered_resp.json()
        assert [item["value"] for item in filtered_items] == [2100.0, 2300.0]

        invalid_resp = await api_client.get("/readings", params={"hours": 200})
        assert invalid_resp.status_code == 422

    async def test_anomalies_newest_first_and_filters(
        self,
        api_client: httpx.AsyncClient,
        db: Database,
    ) -> None:
        now = datetime.now(UTC).replace(microsecond=0)
        inserted = await db.insert_readings(
            [
                SensorReading(
                    source="airnow",
                    station_id="19104",
                    metric="PM2.5",
                    value=120.0,
                    unit="AQI",
                    recorded_at=now - timedelta(hours=2),
                ),
                SensorReading(
                    source="usgs",
                    station_id="USGS-01474500",
                    metric="streamflow",
                    value=4800.0,
                    unit="ft3/s",
                    recorded_at=now - timedelta(hours=1),
                ),
            ]
        )

        await db.insert_anomaly(
            Anomaly(
                reading_id=inserted[0].id or 1,
                source="airnow",
                station_id="19104",
                metric="PM2.5",
                value=120.0,
                severity="warning",
                reason="AQI 120 >= 100",
                detected_at=now - timedelta(minutes=30),
            )
        )
        await db.insert_anomaly(
            Anomaly(
                reading_id=inserted[1].id or 2,
                source="usgs",
                station_id="USGS-01474500",
                metric="streamflow",
                value=4800.0,
                rolling_mean=2400.0,
                rolling_std=100.0,
                z_score=24.0,
                severity="critical",
                reason="Z-score 24.00 >= 2.5",
                detected_at=now - timedelta(minutes=5),
            )
        )

        all_resp = await api_client.get("/anomalies")
        assert all_resp.status_code == 200
        items = all_resp.json()
        assert len(items) == 2
        assert items[0]["source"] == "usgs"
        assert items[1]["source"] == "airnow"

        crit_resp = await api_client.get(
            "/anomalies",
            params={"source": "usgs", "severity": "critical", "limit": 5},
        )
        assert crit_resp.status_code == 200
        crit_items = crit_resp.json()
        assert len(crit_items) == 1
        assert crit_items[0]["severity"] == "critical"

    async def test_readings_location_filtering_and_defaults(
        self,
        api_client: httpx.AsyncClient,
        db: Database,
    ) -> None:
        now = datetime.now(UTC).replace(microsecond=0)
        await db.insert_readings(
            [
                SensorReading(
                    source="airnow",
                    station_id="19104",
                    metric="PM2.5",
                    value=40.0,
                    unit="AQI",
                    recorded_at=now - timedelta(hours=2),
                ),
                SensorReading(
                    source="usgs",
                    station_id="USGS-01474500",
                    metric="streamflow",
                    value=2200.0,
                    unit="ft3/s",
                    recorded_at=now - timedelta(hours=2),
                ),
                SensorReading(
                    source="airnow",
                    station_id="20001",
                    metric="PM2.5",
                    value=55.0,
                    unit="AQI",
                    recorded_at=now - timedelta(hours=1),
                ),
                SensorReading(
                    source="usgs",
                    station_id="USGS-01646500",
                    metric="streamflow",
                    value=4100.0,
                    unit="ft3/s",
                    recorded_at=now - timedelta(hours=1),
                ),
            ]
        )

        # Default behavior preserves returning all readings across stations
        default_resp = await api_client.get("/readings")
        assert default_resp.status_code == 200
        assert len(default_resp.json()) == 4

        # Blank location filters are ignored cleanly
        # Blank location filters are ignored like blank metric
        blank_resp = await api_client.get(
            "/readings",
            params={"station_id": "   ", "zip_code": " ", "monitoring_location_id": ""},
        )
        assert blank_resp.status_code == 200
        assert len(blank_resp.json()) == 4

        # Filter by exact station_id
        station_resp = await api_client.get("/readings", params={"station_id": "20001"})
        assert station_resp.status_code == 200
        station_items = station_resp.json()
        assert [(item["source"], item["station_id"]) for item in station_items] == [
            ("airnow", "20001")
        ]

        # Filter by paired zip_code + monitoring_location_id
        paired_resp = await api_client.get(
            "/readings",
            params={"zip_code": "20001", "monitoring_location_id": "USGS-01646500"},
        )
        assert paired_resp.status_code == 200
        paired_items = paired_resp.json()
        assert {(item["source"], item["station_id"]) for item in paired_items} == {
            ("airnow", "20001"),
            ("usgs", "USGS-01646500"),
        }

        # Filter by single source location override
        usgs_only_resp = await api_client.get(
            "/readings",
            params={"monitoring_location_id": "USGS-01474500"},
        )
        assert usgs_only_resp.status_code == 200
        assert [item["station_id"] for item in usgs_only_resp.json()] == ["USGS-01474500"]

    async def test_anomalies_location_filtering_and_defaults(
        self,
        api_client: httpx.AsyncClient,
        db: Database,
    ) -> None:
        now = datetime.now(UTC).replace(microsecond=0)
        inserted = await db.insert_readings(
            [
                SensorReading(
                    source="airnow",
                    station_id="19104",
                    metric="PM2.5",
                    value=125.0,
                    unit="AQI",
                    recorded_at=now - timedelta(hours=2),
                ),
                SensorReading(
                    source="airnow",
                    station_id="20001",
                    metric="PM2.5",
                    value=165.0,
                    unit="AQI",
                    recorded_at=now - timedelta(hours=1),
                ),
                SensorReading(
                    source="usgs",
                    station_id="USGS-01646500",
                    metric="streamflow",
                    value=8500.0,
                    unit="ft3/s",
                    recorded_at=now - timedelta(minutes=30),
                ),
            ]
        )
        for idx, reading in enumerate(inserted):
            await db.insert_anomaly(
                Anomaly(
                    reading_id=reading.id or (idx + 1),
                    source=reading.source,
                    station_id=reading.station_id,
                    metric=reading.metric,
                    value=reading.value,
                    severity="critical" if reading.value >= 150 else "warning",
                    reason="Threshold test",
                    detected_at=now - timedelta(minutes=30 - idx * 10),
                )
            )

        all_resp = await api_client.get("/anomalies")
        assert all_resp.status_code == 200
        assert len(all_resp.json()) == 3

        station_resp = await api_client.get("/anomalies", params={"station_id": "19104"})
        assert station_resp.status_code == 200
        assert [a["station_id"] for a in station_resp.json()] == ["19104"]

        paired_resp = await api_client.get(
            "/anomalies",
            params={"zip_code": "20001", "monitoring_location_id": "USGS-01646500"},
        )
        assert paired_resp.status_code == 200
        assert {(a["source"], a["station_id"]) for a in paired_resp.json()} == {
            ("airnow", "20001"),
            ("usgs", "USGS-01646500"),
        }

    async def test_stations_discovery_and_default_flags(
        self,
        api_client: httpx.AsyncClient,
        db: Database,
    ) -> None:
        empty_resp = await api_client.get("/stations")
        assert empty_resp.status_code == 200
        empty_data = empty_resp.json()
        assert empty_data["default_zip_code"] == "19104"
        assert empty_data["default_monitoring_location_id"] == "USGS-01474500"
        assert empty_data["stations"] == []

        now = datetime.now(UTC).replace(microsecond=0)
        await db.insert_readings(
            [
                SensorReading(
                    source="airnow",
                    station_id="19104",
                    metric="PM2.5",
                    value=42.0,
                    unit="AQI",
                    recorded_at=now - timedelta(hours=2),
                ),
                SensorReading(
                    source="airnow",
                    station_id="19104",
                    metric="O3",
                    value=38.0,
                    unit="AQI",
                    recorded_at=now - timedelta(hours=1),
                ),
                SensorReading(
                    source="usgs",
                    station_id="USGS-01646500",
                    metric="streamflow",
                    value=4500.0,
                    unit="ft3/s",
                    recorded_at=now - timedelta(minutes=30),
                ),
            ]
        )

        resp = await api_client.get("/stations")
        assert resp.status_code == 200
        stations = resp.json()["stations"]
        assert len(stations) == 2

        air_station = next(s for s in stations if s["source"] == "airnow")
        assert air_station["station_id"] == "19104"
        assert air_station["metrics"] == ["O3", "PM2.5"]
        assert air_station["reading_count"] == 2
        assert air_station["is_default"] is True

        usgs_station = next(s for s in stations if s["source"] == "usgs")
        assert usgs_station["station_id"] == "USGS-01646500"
        assert usgs_station["metrics"] == ["streamflow"]
        assert usgs_station["reading_count"] == 1
        assert usgs_station["is_default"] is False

    async def test_readings_summary_baseline_and_filters(
        self,
        api_client: httpx.AsyncClient,
        db: Database,
    ) -> None:
        now = datetime.now(UTC).replace(microsecond=0)
        await db.insert_readings(
            [
                SensorReading(
                    source="usgs",
                    station_id="USGS-01474500",
                    metric="streamflow",
                    value=100.0,
                    unit="ft3/s",
                    recorded_at=now - timedelta(hours=3),
                ),
                SensorReading(
                    source="usgs",
                    station_id="USGS-01474500",
                    metric="streamflow",
                    value=200.0,
                    unit="ft3/s",
                    recorded_at=now - timedelta(hours=2),
                ),
                SensorReading(
                    source="usgs",
                    station_id="USGS-01474500",
                    metric="streamflow",
                    value=300.0,
                    unit="ft3/s",
                    recorded_at=now - timedelta(hours=1),
                ),
                SensorReading(
                    source="airnow",
                    station_id="20001",
                    metric="PM2.5",
                    value=50.0,
                    unit="AQI",
                    recorded_at=now - timedelta(hours=1),
                ),
            ]
        )

        resp = await api_client.get(
            "/readings/summary",
            params={"monitoring_location_id": "USGS-01474500", "hours": 24},
        )
        assert resp.status_code == 200
        items = resp.json()
        assert len(items) == 1
        summary = items[0]
        assert summary["source"] == "usgs"
        assert summary["station_id"] == "USGS-01474500"
        assert summary["metric"] == "streamflow"
        assert summary["sample_count"] == 3
        assert summary["latest_value"] == pytest.approx(300.0)
        assert summary["mean"] == pytest.approx(200.0)
        assert summary["std_dev"] == pytest.approx(100.0)
        assert summary["min_value"] == pytest.approx(100.0)
        assert summary["max_value"] == pytest.approx(300.0)
        assert summary["delta_from_mean"] == pytest.approx(100.0)
        assert summary["pct_from_mean"] == pytest.approx(50.0)

        # Single-sample stream returns std_dev = 0.0 without error
        air_resp = await api_client.get("/readings/summary", params={"zip_code": "20001"})
        assert air_resp.status_code == 200
        air_items = air_resp.json()
        assert len(air_items) == 1
        assert air_items[0]["std_dev"] == 0.0
        assert air_items[0]["delta_from_mean"] == 0.0

    async def test_anomalies_hours_filter_and_plain_english_explanation(
        self,
        api_client: httpx.AsyncClient,
        db: Database,
    ) -> None:
        now = datetime.now(UTC).replace(microsecond=0)
        inserted = await db.insert_readings(
            [
                SensorReading(
                    source="airnow",
                    station_id="19104",
                    metric="PM2.5",
                    value=120.0,
                    unit="AQI",
                    recorded_at=now - timedelta(hours=40),
                ),
                SensorReading(
                    source="usgs",
                    station_id="USGS-01474500",
                    metric="streamflow",
                    value=4800.0,
                    unit="ft3/s",
                    recorded_at=now - timedelta(hours=1),
                ),
            ]
        )
        await db.insert_anomaly(
            Anomaly(
                reading_id=inserted[0].id or 1,
                source="airnow",
                station_id="19104",
                metric="PM2.5",
                value=120.0,
                severity="warning",
                reason="AQI 120 >= 100",
                detected_at=now - timedelta(hours=36),
            )
        )
        await db.insert_anomaly(
            Anomaly(
                reading_id=inserted[1].id or 2,
                source="usgs",
                station_id="USGS-01474500",
                metric="streamflow",
                value=4800.0,
                rolling_mean=2400.0,
                rolling_std=100.0,
                z_score=24.0,
                severity="critical",
                reason=(
                    "streamflow spiked to 4800 ft3/s above 24h baseline 2400.00 ft3/s "
                    "(Z-score 24.00 >= 2.5)"
                ),
                detected_at=now - timedelta(minutes=15),
            )
        )

        recent_resp = await api_client.get("/anomalies", params={"hours": 24})
        assert recent_resp.status_code == 200
        recent_items = recent_resp.json()
        assert len(recent_items) == 1
        assert recent_items[0]["source"] == "usgs"
        assert "24h baseline mean of 2400.00" in recent_items[0]["explanation"]
        assert "24.00 standard deviations above" in recent_items[0]["explanation"]

        week_resp = await api_client.get("/anomalies", params={"hours": 168})
        assert week_resp.status_code == 200
        week_items = week_resp.json()
        assert len(week_items) == 2
        assert "AQI health threshold" in week_items[1]["explanation"]


class TestPollAndHealthIntegration:
    """Tests for `POST /poll` cache behavior, force flag, and `/health` degradation."""

    @respx.mock
    async def test_poll_cache_force_and_partial_degradation(
        self,
        api_client: httpx.AsyncClient,
        airnow_valid_payload: list[dict[str, Any]],
        usgs_valid_payload: dict[str, Any],
    ) -> None:
        respx.route(host="testserver").pass_through()
        airnow_route = respx.get(AIRNOW_OBSERVATION_URL).mock(
            return_value=httpx.Response(200, json=airnow_valid_payload)
        )
        usgs_route = respx.get(USGS_OGC_LATEST_URL).mock(
            return_value=httpx.Response(200, json=usgs_valid_payload)
        )

        first = await api_client.post("/poll")
        assert first.status_code == 200
        first_data = first.json()
        assert first_data["status"] == "ok"
        assert first_data["readings_fetched"] == 5
        assert first_data["readings_inserted"] == 5
        assert first_data["from_cache"] == {"airnow": False, "usgs": False}
        assert airnow_route.call_count == 1
        assert usgs_route.call_count == 1

        # Subsequent call hits TTL cache
        cached = await api_client.post("/poll")
        assert cached.status_code == 200
        assert cached.json()["from_cache"] == {"airnow": True, "usgs": True}
        assert airnow_route.call_count == 1
        assert usgs_route.call_count == 1

        # force=true bypasses cache and surfaces degraded health when AirNow fails
        airnow_route.mock(return_value=httpx.Response(429))
        forced = await api_client.post("/poll", params={"force": "true"})
        assert forced.status_code == 200
        forced_data = forced.json()
        assert forced_data["status"] == "partial"
        assert "airnow" in forced_data["errors"]
        assert "test-airnow-secret" not in str(forced_data["errors"])
        assert airnow_route.call_count == 2
        assert usgs_route.call_count == 2

        health = await api_client.get("/health")
        assert health.status_code == 200
        health_data = health.json()
        assert health_data["status"] == "degraded"
        assert health_data["database_ok"] is True
        assert health_data["total_readings"] == 5
        assert health_data["last_poll_timestamps"]["airnow"] is not None
        assert health_data["last_poll_timestamps"]["usgs"] is not None
        assert "airnow" in health_data["details"]

    @respx.mock
    async def test_poll_location_overrides_independent_cache_and_validation(
        self,
        api_client: httpx.AsyncClient,
        airnow_valid_payload: list[dict[str, Any]],
        usgs_valid_payload: dict[str, Any],
    ) -> None:
        respx.route(host="testserver").pass_through()
        dc_usgs_payload = {
            "type": "FeatureCollection",
            "features": [
                {
                    "type": "Feature",
                    "id": "feat-dc-00060",
                    "properties": {
                        "monitoring_location_id": "USGS-01646500",
                        "parameter_code": "00060",
                        "value": "5120.0",
                        "unit_of_measure": "ft3/s",
                        "time": "2026-12-03T19:00:00Z",
                    },
                }
            ],
        }

        airnow_route = respx.get(AIRNOW_OBSERVATION_URL).mock(
            side_effect=[
                httpx.Response(200, json=airnow_valid_payload),
                httpx.Response(200, json=airnow_valid_payload),
                httpx.Response(500),
                httpx.Response(500),
                httpx.Response(500),
            ]
        )
        usgs_route = respx.get(USGS_OGC_LATEST_URL).mock(
            side_effect=[
                httpx.Response(200, json=usgs_valid_payload),
                httpx.Response(200, json=dc_usgs_payload),
                httpx.Response(200, json=dc_usgs_payload),
            ]
        )

        # Default poll uses configured Philadelphia defaults
        default_poll = await api_client.post("/poll")
        assert default_poll.status_code == 200
        assert default_poll.json()["status"] == "ok"
        assert airnow_route.calls[0].request.url.params["zipCode"] == "19104"
        assert usgs_route.calls[0].request.url.params["monitoring_location_id"] == "USGS-01474500"

        # Override location bypasses default location cache and stores readings under override IDs
        override_poll = await api_client.post(
            "/poll",
            params={"zip_code": "20001", "monitoring_location_id": "USGS-01646500"},
        )
        assert override_poll.status_code == 200
        override_data = override_poll.json()
        assert override_data["status"] == "ok"
        assert override_data["readings_fetched"] == 3
        assert override_data["readings_inserted"] == 3
        assert override_data["from_cache"] == {"airnow": False, "usgs": False}
        assert airnow_route.calls[1].request.url.params["zipCode"] == "20001"
        assert usgs_route.calls[1].request.url.params["monitoring_location_id"] == "USGS-01646500"

        # Repeat call for same override location hits TTL cache
        override_cached = await api_client.post(
            "/poll",
            params={"zip_code": "20001", "monitoring_location_id": "USGS-01646500"},
        )
        assert override_cached.status_code == 200
        assert override_cached.json()["from_cache"] == {"airnow": True, "usgs": True}

        # Readings endpoint can filter specifically to the override location
        dc_readings = await api_client.get(
            "/readings",
            params={
                "hours": 168,
                "zip_code": "20001",
                "monitoring_location_id": "USGS-01646500",
            },
        )
        assert dc_readings.status_code == 200
        assert {(r["source"], r["station_id"]) for r in dc_readings.json()} == {
            ("airnow", "20001"),
            ("usgs", "USGS-01646500"),
        }

        # Blank overrides are rejected with HTTP 422
        bad_zip = await api_client.post("/poll", params={"zip_code": "   "})
        assert bad_zip.status_code == 422
        bad_usgs = await api_client.post("/poll", params={"monitoring_location_id": "   "})
        assert bad_usgs.status_code == 422

        # Partial failure on a third ZIP degrades /health; returning to cached OK clears it
        partial_poll = await api_client.post(
            "/poll",
            params={
                "zip_code": "99999",
                "monitoring_location_id": "USGS-01646500",
                "force": "true",
            },
        )
        assert partial_poll.status_code == 200
        assert partial_poll.json()["status"] == "partial"
        degraded_health = await api_client.get("/health")
        assert degraded_health.json()["status"] == "degraded"

        recovered_poll = await api_client.post("/poll")
        assert recovered_poll.status_code == 200
        assert recovered_poll.json()["status"] == "ok"
        recovered_health = await api_client.get("/health")
        assert recovered_health.json()["status"] == "ok"

    @respx.mock
    async def test_poll_both_sources_fail_and_plain_english_anomaly_reason(
        self,
        api_client: httpx.AsyncClient,
        db: Database,
    ) -> None:
        respx.route(host="testserver").pass_through()
        respx.get(AIRNOW_OBSERVATION_URL).mock(return_value=httpx.Response(503))
        respx.get(USGS_OGC_LATEST_URL).mock(return_value=httpx.Response(500))

        failed_poll = await api_client.post("/poll")
        assert failed_poll.status_code == 200
        failed_data = failed_poll.json()
        assert failed_data["status"] == "failed"
        assert "airnow" in failed_data["errors"]
        assert "usgs" in failed_data["errors"]

        health = await api_client.get("/health")
        assert health.status_code == 200
        health_data = health.json()
        assert health_data["status"] == "degraded"
        assert "airnow" in health_data["details"]
        assert "usgs" in health_data["details"]

        # Seed 5 baseline readings and poll a USGS spike to verify plain-English reason
        now = datetime.now(UTC).replace(microsecond=0)
        await db.insert_readings(
            [
                SensorReading(
                    source="usgs",
                    station_id="USGS-01474500",
                    metric="streamflow",
                    value=100.0 + idx,
                    unit="ft3/s",
                    recorded_at=now - timedelta(hours=6 - idx),
                )
                for idx in range(5)
            ]
        )

        spike_time = (now - timedelta(minutes=10)).isoformat().replace("+00:00", "Z")
        respx.get(USGS_OGC_LATEST_URL).mock(
            return_value=httpx.Response(
                200,
                json={
                    "type": "FeatureCollection",
                    "features": [
                        {
                            "type": "Feature",
                            "id": "feat-spike-00060",
                            "properties": {
                                "monitoring_location_id": "USGS-01474500",
                                "parameter_code": "00060",
                                "value": "500.0",
                                "unit_of_measure": "ft3/s",
                                "time": spike_time,
                            },
                        }
                    ],
                },
            )
        )

        spike_poll = await api_client.post("/poll", params={"force": "true"})
        assert spike_poll.status_code == 200
        assert spike_poll.json()["anomalies_detected"] == 1

        anomalies_resp = await api_client.get(
            "/anomalies",
            params={"monitoring_location_id": "USGS-01474500"},
        )
        assert anomalies_resp.status_code == 200
        items = anomalies_resp.json()
        assert len(items) == 1
        reason = items[0]["reason"]
        assert "streamflow spiked to 500 ft3/s above 24h baseline 102.00 ft3/s" in reason
        assert "Z-score" in reason


class TestRSSFeedRoute:
    """Tests for `GET /rss` XML validity, item cap, and escaping."""

    async def test_rss_empty_feed_is_valid_xml(self, api_client: httpx.AsyncClient) -> None:
        resp = await api_client.get("/rss")
        assert resp.status_code == 200
        assert resp.headers["content-type"].startswith("application/rss+xml")

        root = ET.fromstring(resp.text)
        assert root.tag == "rss"
        assert root.attrib.get("version") == "2.0"
        channel = root.find("channel")
        assert channel is not None
        assert channel.findtext("title")
        assert channel.findtext("link")
        assert channel.findtext("description")
        assert channel.findall("item") == []

    async def test_rss_caps_at_20_items_and_escapes_xml(
        self,
        api_client: httpx.AsyncClient,
        db: Database,
    ) -> None:
        now = datetime.now(UTC).replace(microsecond=0)
        readings = await db.insert_readings(
            [
                SensorReading(
                    source="airnow",
                    station_id="19104",
                    metric="PM2.5",
                    value=110.0 + idx,
                    unit="AQI",
                    recorded_at=now - timedelta(hours=25 - idx),
                )
                for idx in range(25)
            ]
        )

        for idx, reading in enumerate(readings):
            await db.insert_anomaly(
                Anomaly(
                    reading_id=reading.id or (idx + 1),
                    source="airnow",
                    station_id="19104",
                    metric="PM2.5",
                    value=reading.value,
                    severity="critical" if reading.value >= 150 else "warning",
                    reason=f"AQI {reading.value:g} >= 100 & <alert>",
                    detected_at=now - timedelta(minutes=25 - idx),
                )
            )

        resp = await api_client.get("/rss")
        assert resp.status_code == 200
        assert resp.headers["content-type"].startswith("application/rss+xml")

        root = ET.fromstring(resp.text)
        channel = root.find("channel")
        assert channel is not None
        items = channel.findall("item")
        assert len(items) == 20

        # Newest item (idx=24, value=134) should appear first with required RSS fields
        newest = items[0]
        assert "134" in (newest.findtext("title") or "")
        assert newest.findtext("link")
        assert newest.findtext("guid") == "lwaqaas-anomaly-25"
        assert newest.findtext("pubDate")
        assert newest.findtext("category") == "warning"
        assert "& <alert>" in (newest.findtext("description") or "")


class TestLifespanBackgroundScheduler:
    """Verify the FastAPI lifespan starts and stops the periodic poller cleanly."""

    @respx.mock
    async def test_lifespan_starts_and_stops_periodic_poller(
        self,
        db: Database,
        test_settings: Settings,
        airnow_valid_payload: list[dict[str, Any]],
        usgs_valid_payload: dict[str, Any],
    ) -> None:
        respx.route(host="testserver").pass_through()
        airnow_route = respx.get(AIRNOW_OBSERVATION_URL).mock(
            return_value=httpx.Response(200, json=airnow_valid_payload)
        )
        usgs_route = respx.get(USGS_OGC_LATEST_URL).mock(
            return_value=httpx.Response(200, json=usgs_valid_payload)
        )

        fastapi_app = create_app(settings=test_settings, db=db, start_scheduler=True)
        async with fastapi_app.router.lifespan_context(fastapi_app):
            # Yield control briefly so the background task completes its initial poll cycle.
            for _ in range(20):
                if await db.get_total_readings() == 5:
                    break
                await asyncio.sleep(0.02)

            assert airnow_route.call_count == 1
            assert usgs_route.call_count == 1
            assert await db.get_total_readings() == 5
