"""Tests for production environment config loading and persistent SQLite paths."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import pytest

from app.config import Settings
from app.db import Database
from app.models import SensorReading


def test_settings_loads_from_env_without_dotenv(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Settings should load from environment variables even when no .env file exists."""
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("AIRNOW_API_KEY", "dummy-airnow-key")
    monkeypatch.setenv("USGS_API_KEY", "dummy-usgs-key")
    monkeypatch.setenv("TARGET_ZIP_CODE", "10001")
    monkeypatch.setenv("USGS_MONITORING_LOCATION_ID", "USGS-01302020")
    monkeypatch.setenv("DATABASE_PATH", "/data/lwaqaas.db")

    settings = Settings()

    assert settings.airnow_api_key.get_secret_value() == "dummy-airnow-key"
    assert settings.usgs_api_key.get_secret_value() == "dummy-usgs-key"
    assert settings.target_zip_code == "10001"
    assert settings.usgs_monitoring_location_id == "USGS-01302020"
    assert settings.database_path == "/data/lwaqaas.db"


def test_settings_masks_api_keys_in_repr(monkeypatch: pytest.MonkeyPatch) -> None:
    """SecretStr fields must not expose raw API keys in string representations."""
    monkeypatch.setenv("AIRNOW_API_KEY", "super-secret-airnow")
    monkeypatch.setenv("USGS_API_KEY", "super-secret-usgs")

    settings = Settings(_env_file=None)
    rendered = f"{settings!r} {settings!s}"

    assert "super-secret-airnow" not in rendered
    assert "super-secret-usgs" not in rendered


async def test_database_creates_parent_directory_and_persists_readings(tmp_path: Path) -> None:
    """Database.connect() should create missing parent dirs and persist across reconnects."""
    db_file = tmp_path / "mounted_volume" / "nested" / "lwaqaas.db"
    assert not db_file.parent.exists()

    reading = SensorReading(
        source="airnow",
        station_id="19104",
        metric="PM2.5",
        value=42.0,
        unit="AQI",
        recorded_at=datetime(2026, 12, 3, 19, 0, tzinfo=UTC),
    )

    db1 = Database(str(db_file))
    async with db1:
        inserted = await db1.insert_readings([reading])
        assert len(inserted) == 1

    assert db_file.exists()

    db2 = Database(str(db_file))
    async with db2:
        total = await db2.get_total_readings()
        rows = await db2.get_readings()

    assert total == 1
    assert len(rows) == 1
    assert rows[0].metric == "PM2.5"
    assert rows[0].value == 42.0
