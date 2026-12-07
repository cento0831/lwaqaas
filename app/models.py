"""Pydantic v2 domain models for normalized readings, anomalies, and status."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Literal

from pydantic import BaseModel, Field, field_validator

SourceType = Literal["airnow", "usgs"]
SeverityType = Literal["warning", "critical"]


def ensure_utc(value: datetime) -> datetime:
    """Normalize a datetime to timezone-aware UTC."""
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


class SensorReading(BaseModel):
    """Normalized observation from either AirNow or USGS."""

    id: int | None = None
    source: SourceType
    station_id: str = Field(min_length=1)
    metric: str = Field(min_length=1)
    value: float
    unit: str = Field(min_length=1)
    recorded_at: datetime
    ingested_at: datetime | None = None

    @field_validator("recorded_at", "ingested_at", mode="after")
    @classmethod
    def _normalize_timestamps(cls, value: datetime | None) -> datetime | None:
        if value is None:
            return None
        return ensure_utc(value)


class Anomaly(BaseModel):
    """Statistical or threshold anomaly flagged from a sensor reading."""

    id: int | None = None
    reading_id: int
    source: SourceType
    station_id: str
    metric: str
    value: float
    rolling_mean: float | None = None
    rolling_std: float | None = None
    z_score: float | None = None
    severity: SeverityType
    reason: str
    detected_at: datetime

    @field_validator("detected_at", mode="after")
    @classmethod
    def _normalize_detected_at(cls, value: datetime) -> datetime:
        return ensure_utc(value)


class HealthResponse(BaseModel):
    """Service health and upstream polling status payload."""

    status: Literal["ok", "degraded", "error"]
    database_ok: bool
    last_poll_timestamps: dict[str, datetime | None]
    total_readings: int
    details: dict[str, str] = Field(default_factory=dict)


class PollResult(BaseModel):
    """Summary returned after executing a polling cycle."""

    readings_fetched: int
    readings_inserted: int
    anomalies_detected: int = 0
    from_cache: dict[str, bool]
    errors: dict[str, str] = Field(default_factory=dict)
    status: Literal["ok", "partial", "failed"]
