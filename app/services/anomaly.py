"""Statistical and domain-threshold anomaly detection engine."""

from __future__ import annotations

import logging
import math
import statistics
from collections.abc import Callable, Sequence
from datetime import UTC, datetime, timedelta

from app.config import Settings
from app.db import Database
from app.models import Anomaly, SensorReading, SeverityType, ensure_utc

logger = logging.getLogger(__name__)

MIN_HISTORICAL_SAMPLES = 5
ROLLING_WINDOW_HOURS = 24
CRITICAL_Z_THRESHOLD = 3.5
CRITICAL_AQI_THRESHOLD = 150
_ZERO_STD_EPSILON = 1e-12


def _compute_rolling_stats(
    historical_values: Sequence[float],
    current_value: float,
) -> tuple[float | None, float | None, float | None]:
    """Compute `(rolling_mean, rolling_std, z_score)` respecting cold-start and zero-std guards."""
    if len(historical_values) < MIN_HISTORICAL_SAMPLES:
        return None, None, None

    rolling_mean = statistics.mean(historical_values)
    rolling_std = statistics.stdev(historical_values)

    # Skip Z-score division when variance is zero (or floating-point noise around zero).
    if math.isclose(rolling_std, 0.0, abs_tol=_ZERO_STD_EPSILON):
        return rolling_mean, 0.0, None

    z_score = (current_value - rolling_mean) / rolling_std
    return rolling_mean, rolling_std, z_score


def _evaluate_z_score(
    reading: SensorReading,
    rolling_mean: float | None,
    z_score: float | None,
    z_threshold: float,
) -> tuple[SeverityType, str] | None:
    """Return `(severity, reason)` if `|Z|` meets or exceeds the configured Z threshold."""
    if z_score is None or rolling_mean is None:
        return None
    abs_z = abs(z_score)
    if abs_z < z_threshold:
        return None

    critical_cutoff = max(CRITICAL_Z_THRESHOLD, z_threshold)
    severity: SeverityType = "critical" if abs_z >= critical_cutoff else "warning"
    if z_score >= 0:
        reason = (
            f"{reading.metric} spiked to {reading.value:g} {reading.unit} "
            f"above 24h baseline {rolling_mean:.2f} {reading.unit} "
            f"(Z-score {z_score:.2f} >= {z_threshold:g})"
        )
    else:
        reason = (
            f"{reading.metric} dropped to {reading.value:g} {reading.unit} "
            f"below 24h baseline {rolling_mean:.2f} {reading.unit} "
            f"(Z-score {z_score:.2f} <= -{z_threshold:g})"
        )
    return severity, reason


def _evaluate_aqi_threshold(
    reading: SensorReading,
    aqi_threshold: int,
) -> tuple[SeverityType, str] | None:
    """Return `(severity, reason)` when an AirNow reading meets the AQI threshold."""
    if reading.source != "airnow" or reading.value < aqi_threshold:
        return None

    critical_cutoff = max(CRITICAL_AQI_THRESHOLD, aqi_threshold)
    severity: SeverityType = "critical" if reading.value >= critical_cutoff else "warning"
    reason = f"AQI {reading.value:g} >= {aqi_threshold}"
    return severity, reason


def _highest_severity(severities: Sequence[SeverityType]) -> SeverityType:
    """Return `'critical'` if present in `severities`, otherwise `'warning'`."""
    return "critical" if "critical" in severities else "warning"


class AnomalyDetector:
    """Evaluates newly persisted readings via 24h rolling Z-score and AQI rules."""

    def __init__(
        self,
        db: Database,
        settings: Settings,
        now_fn: Callable[[], datetime] | None = None,
    ) -> None:
        self._db = db
        self._settings = settings
        self._now_fn = now_fn or (lambda: datetime.now(UTC))

    async def evaluate_readings(self, readings: Sequence[SensorReading]) -> list[Anomaly]:
        """Evaluate a batch of newly persisted readings in chronological order."""
        ordered = sorted(readings, key=lambda r: (ensure_utc(r.recorded_at), r.id or 0))
        detected: list[Anomaly] = []
        for reading in ordered:
            anomaly = await self.evaluate_reading(reading)
            if anomaly is not None:
                detected.append(anomaly)
        return detected

    async def evaluate_reading(self, reading: SensorReading) -> Anomaly | None:
        """Evaluate a single persisted `SensorReading` and persist an alert if triggered."""
        if reading.id is None:
            raise ValueError(
                "SensorReading must be persisted with an id before anomaly evaluation."
            )

        window_end = ensure_utc(reading.recorded_at)
        window_start = window_end - timedelta(hours=ROLLING_WINDOW_HOURS)

        # Query the previous 24h window for this exact sensor stream, excluding this reading.
        historical_values = await self._db.get_rolling_window_values(
            source=reading.source,
            station_id=reading.station_id,
            metric=reading.metric,
            window_start=window_start,
            window_end=window_end,
            exclude_reading_id=reading.id,
        )

        rolling_mean, rolling_std, z_score = _compute_rolling_stats(
            historical_values,
            reading.value,
        )

        triggers: list[tuple[SeverityType, str]] = []
        z_trigger = _evaluate_z_score(
            reading,
            rolling_mean,
            z_score,
            self._settings.anomaly_z_threshold,
        )
        if z_trigger is not None:
            triggers.append(z_trigger)

        aqi_trigger = _evaluate_aqi_threshold(reading, self._settings.anomaly_aqi_threshold)
        if aqi_trigger is not None:
            triggers.append(aqi_trigger)

        if not triggers:
            return None

        severity = _highest_severity([sev for sev, _ in triggers])
        reason = "; ".join(msg for _, msg in triggers)
        detected_at = ensure_utc(self._now_fn())

        if await self._is_suppressed_duplicate(reading, severity, detected_at):
            logger.debug(
                "Suppressed duplicate %s anomaly for %s/%s/%s",
                severity,
                reading.source,
                reading.station_id,
                reading.metric,
            )
            return None

        anomaly = Anomaly(
            reading_id=reading.id,
            source=reading.source,
            station_id=reading.station_id,
            metric=reading.metric,
            value=reading.value,
            rolling_mean=rolling_mean,
            rolling_std=rolling_std,
            z_score=z_score,
            severity=severity,
            reason=reason,
            detected_at=detected_at,
        )
        return await self._db.insert_anomaly(anomaly)

    async def _is_suppressed_duplicate(
        self,
        reading: SensorReading,
        severity: SeverityType,
        detected_at: datetime,
    ) -> bool:
        """Return True when a recent alert exists and severity did not escalate."""
        dedup_minutes = self._settings.anomaly_dedup_minutes
        if dedup_minutes <= 0:
            return False

        dedup_since = detected_at - timedelta(minutes=dedup_minutes)
        recent = await self._db.get_latest_anomaly_in_window(
            source=reading.source,
            station_id=reading.station_id,
            metric=reading.metric,
            since=dedup_since,
            until=detected_at,
        )
        if recent is None:
            return False

        # Allow alert through only when severity escalates from warning to critical.
        return not (recent.severity == "warning" and severity == "critical")
