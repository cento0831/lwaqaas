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
