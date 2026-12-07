"""Regression tests for audited edge cases, error handling, and SQLite indexes."""

from __future__ import annotations

import math
import xml.etree.ElementTree as ET
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import AsyncMock

import httpx
import pytest
import respx
from pydantic import ValidationError

from app.clients.airnow import AIRNOW_OBSERVATION_URL, AirNowClient
from app.clients.http import UpstreamAPIError, fetch_json_with_retry
from app.config import Settings
from app.db import Database
from app.main import create_app
from app.models import Anomaly, SensorReading
from app.services.rss import build_anomalies_rss


class TestDatabaseIndexesAndGuards:
    """Verify SQLite indexes, nested DB path creation, and limit guards."""

    async def test_expected_indexes_created(self, db: Database) -> None:
        cursor = await db.conn.execute(
            "SELECT name FROM sqlite_master WHERE type = 'index' AND name NOT LIKE 'sqlite_%';"
        )
        rows = await cursor.fetchall()
        await cursor.close()
        index_names = {row["name"] for row in rows}

        assert {
            "idx_readings_lookup",
            "idx_readings_recorded_at",
            "idx_readings_source_ingested",
            "idx_anomalies_recent",
            "idx_anomalies_dedup",
            "idx_anomalies_severity",
            "idx_anomalies_reading_id",
        }.issubset(index_names)

    async def test_nested_file_db_creation_and_invalid_limit(self, tmp_path: Path) -> None:
        nested_db = tmp_path / "nested" / "dir" / "lwaqaas.db"
        async with Database(str(nested_db)) as database:
            assert nested_db.exists()
            assert await database.check_connectivity() is True
            with pytest.raises(ValueError, match="limit"):
                await database.get_anomalies(limit=0)


class TestModelAndConfigValidation:
    """Verify non-finite float rejection and non-blank config validation."""

    @pytest.mark.parametrize("bad_value", [math.nan, math.inf, -math.inf])
    def test_sensor_reading_rejects_non_finite_value(self, bad_value: float) -> None:
        with pytest.raises(ValidationError, match="finite"):
            SensorReading(
                source="airnow",
                station_id="19104",
                metric="PM2.5",
                value=bad_value,
                unit="AQI",
                recorded_at=datetime(2026, 12, 3, 19, 0, tzinfo=UTC),
            )

    @pytest.mark.parametrize("bad_value", [math.nan, math.inf])
    def test_anomaly_rejects_non_finite_stats(self, bad_value: float) -> None:
        with pytest.raises(ValidationError, match="finite"):
            Anomaly(
                reading_id=1,
                source="usgs",
                station_id="USGS-01474500",
                metric="streamflow",
                value=3000.0,
                z_score=bad_value,
                severity="critical",
                reason="Z-score spike",
                detected_at=datetime(2026, 12, 3, 19, 0, tzinfo=UTC),
            )

    def test_settings_rejects_blank_identifiers(self) -> None:
        with pytest.raises(ValidationError, match="blank"):
            Settings(_env_file=None, usgs_monitoring_location_id="   ")
        with pytest.raises(ValidationError, match="blank"):
            Settings(_env_file=None, database_path="  ")


class TestHttpAndClientEdgeCases:
    """Verify HTTP retry validation, 3xx handling, and AirNow NaN hour guard."""

    async def test_fetch_json_rejects_zero_retries(self) -> None:
        async with httpx.AsyncClient() as client:
            with pytest.raises(ValueError, match="max_retries"):
                await fetch_json_with_retry(
                    client,
                    source="airnow",
                    url=AIRNOW_OBSERVATION_URL,
                    max_retries=0,
                )

    @respx.mock
    async def test_fetch_json_handles_unexpected_redirect_status(self) -> None:
        respx.get(AIRNOW_OBSERVATION_URL).mock(
            return_value=httpx.Response(302, headers={"Location": "https://example.com"})
        )
        async with httpx.AsyncClient() as client:
            with pytest.raises(UpstreamAPIError) as exc_info:
                await fetch_json_with_retry(
                    client,
                    source="airnow",
                    url=AIRNOW_OBSERVATION_URL,
                    max_retries=1,
                )
        assert exc_info.value.status_code == 302

    @respx.mock
    async def test_airnow_skips_nan_hour_observed_gracefully(
        self,
        test_settings: Settings,
    ) -> None:
        raw_json = (
            '[{"DateObserved": "2026-12-03", "HourObserved": NaN, '
            '"LocalTimeZone": "EST", "ParameterName": "PM2.5", "AQI": 45}]'
        )
        respx.get(AIRNOW_OBSERVATION_URL).mock(
            return_value=httpx.Response(
                200,
                text=raw_json,
                headers={"content-type": "application/json"},
            )
        )
        readings = await AirNowClient(test_settings).fetch_current_observations()
        assert readings == []


class TestRssAndApiResilience:
    """Verify XML control-char sanitization and `/health` / `/readings` edge cases."""

    def test_rss_strips_illegal_xml_control_characters(self) -> None:
        anomaly = Anomaly(
            id=1,
            reading_id=1,
            source="airnow",
            station_id="19104\x00",
            metric="PM2.5",
            value=135.0,
            severity="warning",
            reason="AQI 135 >= 100\x07\x0b",
            detected_at=datetime(2026, 12, 3, 19, 0, tzinfo=UTC),
        )
        xml_text = build_anomalies_rss([anomaly])
        root = ET.fromstring(xml_text)
        item = root.find("channel/item")
        assert item is not None
        assert "\x00" not in (item.findtext("title") or "")
        assert "\x07" not in (item.findtext("description") or "")

    async def test_health_degrades_on_mid_check_db_error_and_blank_metric_ignored(
        self,
        db: Database,
        test_settings: Settings,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        await db.insert_readings(
            [
                SensorReading(
                    source="airnow",
                    station_id="19104",
                    metric="PM2.5",
                    value=42.0,
                    unit="AQI",
                    recorded_at=datetime.now(UTC),
                )
            ]
        )

        fastapi_app = create_app(settings=test_settings, db=db, start_scheduler=False)
        async with (
            fastapi_app.router.lifespan_context(fastapi_app),
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=fastapi_app),
                base_url="http://testserver",
            ) as client,
        ):
            readings_resp = await client.get("/readings", params={"metric": "   "})
            assert readings_resp.status_code == 200
            assert len(readings_resp.json()) == 1

            monkeypatch.setattr(
                db,
                "get_total_readings",
                AsyncMock(side_effect=RuntimeError("transient sqlite error")),
            )
            health_resp = await client.get("/health")
            assert health_resp.status_code == 200
            payload = health_resp.json()
            assert payload["status"] == "error"
            assert payload["database_ok"] is False
            assert "database" in payload["details"]
