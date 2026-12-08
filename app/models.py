"""Pydantic v2 domain models for normalized readings, anomalies, and status."""

from __future__ import annotations

import math
from datetime import UTC, datetime
from typing import Literal

from pydantic import BaseModel, Field, computed_field, field_validator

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

    @field_validator("value", mode="after")
    @classmethod
    def _validate_finite_value(cls, value: float) -> float:
        if not math.isfinite(value):
            raise ValueError("SensorReading value must be finite.")
        return value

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

    @field_validator("value", "rolling_mean", "rolling_std", "z_score", mode="after")
    @classmethod
    def _validate_finite_floats(cls, value: float | None) -> float | None:
        if value is not None and not math.isfinite(value):
            raise ValueError("Anomaly numeric fields must be finite.")
        return value

    @field_validator("detected_at", mode="after")
    @classmethod
    def _normalize_detected_at(cls, value: datetime) -> datetime:
        return ensure_utc(value)

    @computed_field
    @property
    def explanation(self) -> str:
        """Return a plain-English explanation with baseline vs. current context."""
        unit_suffix = " AQI" if self.source == "airnow" else ""
        current_str = f"{self.value:g}{unit_suffix}"

        if self.z_score is not None and self.rolling_mean is not None:
            direction = "above" if self.z_score >= 0 else "below"
            std_part = f" (std dev {self.rolling_std:.2f})" if self.rolling_std is not None else ""
            base_msg = (
                f"{self.metric} reached {current_str}, which is {abs(self.z_score):.2f} "
                f"standard deviations {direction} the 24h baseline mean of "
                f"{self.rolling_mean:.2f}{std_part}"
            )
            if self.source == "airnow" and "AQI" in self.reason:
                return f"{base_msg}, and exceeded the AQI health threshold."
            return f"{base_msg}."

        if self.source == "airnow" and "AQI" in self.reason:
            if self.rolling_mean is not None:
                return (
                    f"{self.metric} reached {current_str} (exceeding the AQI health threshold), "
                    f"compared to a 24h baseline mean of {self.rolling_mean:.2f}."
                )
            return (
                f"{self.metric} reached {current_str}, exceeding the AQI health threshold "
                "(insufficient 24h history for baseline comparison)."
            )

        if self.rolling_mean is not None:
            return (
                f"{self.metric} reading of {current_str} vs. 24h baseline mean of "
                f"{self.rolling_mean:.2f} ({self.reason})."
            )
        return f"{self.metric} reading of {current_str} flagged: {self.reason}."


class StationSummary(BaseModel):
    """Discovered monitoring station metadata and observed metrics."""

    source: SourceType
    station_id: str
    metrics: list[str]
    reading_count: int
    latest_recorded_at: datetime | None = None
    is_default: bool = False


class StationsResponse(BaseModel):
    """Known stations in storage along with configured default location IDs."""

    default_zip_code: str
    default_monitoring_location_id: str
    zip_codes: list[str] = Field(default_factory=list)
    monitoring_location_ids: list[str] = Field(default_factory=list)
    stations: list[StationSummary]


class MetricSummary(BaseModel):
    """Historical baseline and latest-value summary for one sensor metric stream."""

    source: SourceType
    station_id: str
    metric: str
    unit: str
    sample_count: int
    latest_value: float
    latest_recorded_at: datetime
    mean: float
    std_dev: float
    min_value: float
    max_value: float
    delta_from_mean: float
    pct_from_mean: float | None = None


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
