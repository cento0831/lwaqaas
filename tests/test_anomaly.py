"""Unit and integration tests for `AnomalyDetector`."""

from __future__ import annotations

import statistics
from datetime import UTC, datetime, timedelta

import pytest

from app.config import Settings
from app.db import Database
from app.models import SensorReading, SourceType
from app.services.anomaly import AnomalyDetector


class FakeDatetimeClock:
    """Deterministic UTC clock for testing deduplication windows."""

    def __init__(self, initial: datetime | None = None) -> None:
        self.now = initial or datetime(2026, 12, 3, 19, 0, tzinfo=UTC)

    def __call__(self) -> datetime:
        return self.now

    def advance(self, *, minutes: int = 0, hours: int = 0) -> None:
        self.now += timedelta(minutes=minutes, hours=hours)


async def _insert_series(
    db: Database,
    *,
    source: SourceType,
    station_id: str,
    metric: str,
    unit: str,
    values: list[float],
    end_time: datetime,
    step: timedelta = timedelta(hours=1),
) -> list[SensorReading]:
    """Insert a sequence of historical readings ending at `end_time`."""
    count = len(values)
    readings = [
        SensorReading(
            source=source,
            station_id=station_id,
            metric=metric,
            value=val,
            unit=unit,
            recorded_at=end_time - step * (count - 1 - idx),
        )
        for idx, val in enumerate(values)
    ]
    return await db.insert_readings(readings)


async def _insert_one(
    db: Database,
    *,
    source: SourceType,
    station_id: str,
    metric: str,
    unit: str,
    value: float,
    recorded_at: datetime,
) -> SensorReading:
    """Insert and return a single persisted `SensorReading`."""
    inserted = await db.insert_readings(
        [
            SensorReading(
                source=source,
                station_id=station_id,
                metric=metric,
                value=value,
                unit=unit,
                recorded_at=recorded_at,
            )
        ]
    )
    assert len(inserted) == 1
    return inserted[0]


class TestAnomalyDetector:
    """Tests covering rolling Z-score, AQI threshold, guards, and deduplication."""

    async def test_normal_variance_does_not_flag(
        self,
        db: Database,
        test_settings: Settings,
    ) -> None:
        base_time = datetime(2026, 12, 3, 19, 0, tzinfo=UTC)
        await _insert_series(
            db,
            source="usgs",
            station_id="USGS-01474500",
            metric="streamflow",
            unit="ft3/s",
            values=[100.0, 102.0, 98.0, 101.0, 99.0, 100.0],
            end_time=base_time - timedelta(hours=1),
        )
        current = await _insert_one(
            db,
            source="usgs",
            station_id="USGS-01474500",
            metric="streamflow",
            unit="ft3/s",
            value=101.5,
            recorded_at=base_time,
        )

        detector = AnomalyDetector(db, test_settings)
        assert await detector.evaluate_reading(current) is None
        assert await db.get_anomalies() == []

    async def test_z_score_warning_and_critical_tiers(
        self,
        db: Database,
        test_settings: Settings,
    ) -> None:
        base_time = datetime(2026, 12, 3, 19, 0, tzinfo=UTC)
        baseline = [10.0, 12.0, 10.0, 12.0, 10.0, 12.0]  # mean=11.0, stdev≈1.0954
        mean = statistics.mean(baseline)
        std = statistics.stdev(baseline)

        await _insert_series(
            db,
            source="usgs",
            station_id="USGS-01474500",
            metric="water_temp",
            unit="deg C",
            values=baseline,
            end_time=base_time - timedelta(hours=1),
        )

        # Target Z ≈ 2.74 -> warning (2.5 <= |Z| < 3.5)
        clock = FakeDatetimeClock(base_time)
        detector = AnomalyDetector(db, test_settings, now_fn=clock)
        warn_reading = await _insert_one(
            db,
            source="usgs",
            station_id="USGS-01474500",
            metric="water_temp",
            unit="deg C",
            value=mean + 2.75 * std,
            recorded_at=base_time,
        )
        warn_anomaly = await detector.evaluate_reading(warn_reading)
        assert warn_anomaly is not None
        assert warn_anomaly.id is not None
        assert warn_anomaly.severity == "warning"
        assert warn_anomaly.z_score == pytest.approx(2.75, rel=1e-6)
        assert warn_anomaly.rolling_mean == pytest.approx(mean)
        assert warn_anomaly.rolling_std == pytest.approx(std)
        assert "Z-score" in warn_anomaly.reason

        # Advance beyond dedup window and test critical negative drop (Z <= -3.5)
        clock.advance(minutes=75)
        crit_reading = await _insert_one(
            db,
            source="usgs",
            station_id="USGS-01474500",
            metric="water_temp",
            unit="deg C",
            value=mean - 6.0 * std,
            recorded_at=base_time + timedelta(minutes=75),
        )
        crit_anomaly = await detector.evaluate_reading(crit_reading)
        assert crit_anomaly is not None
        assert crit_anomaly.severity == "critical"
        assert crit_anomaly.z_score is not None and crit_anomaly.z_score <= -3.5

    async def test_cold_start_requires_five_samples_for_z_score(
        self,
        db: Database,
        test_settings: Settings,
    ) -> None:
        base_time = datetime(2026, 12, 3, 19, 0, tzinfo=UTC)
        # Only 4 historical readings -> Z-score must be skipped
        await _insert_series(
            db,
            source="usgs",
            station_id="USGS-01474500",
            metric="gage_height",
            unit="ft",
            values=[5.0, 5.1, 4.9, 5.0],
            end_time=base_time - timedelta(hours=1),
        )
        spike = await _insert_one(
            db,
            source="usgs",
            station_id="USGS-01474500",
            metric="gage_height",
            unit="ft",
            value=25.0,
            recorded_at=base_time,
        )

        detector = AnomalyDetector(db, test_settings)
        assert await detector.evaluate_reading(spike) is None

    async def test_zero_variance_guard_prevents_division_by_zero(
        self,
        db: Database,
        test_settings: Settings,
    ) -> None:
        base_time = datetime(2026, 12, 3, 19, 0, tzinfo=UTC)
        await _insert_series(
            db,
            source="usgs",
            station_id="USGS-01474500",
            metric="turbidity",
            unit="FNU",
            values=[10.0, 10.0, 10.0, 10.0, 10.0],
            end_time=base_time - timedelta(hours=1),
        )
        usgs_spike = await _insert_one(
            db,
            source="usgs",
            station_id="USGS-01474500",
            metric="turbidity",
            unit="FNU",
            value=50.0,
            recorded_at=base_time,
        )

        detector = AnomalyDetector(db, test_settings)
        # Zero std dev -> Z-score skipped; USGS has no AQI threshold -> no anomaly
        assert await detector.evaluate_reading(usgs_spike) is None

        # Zero variance on AirNow still allows AQI >= 100 threshold rule to fire
        await _insert_series(
            db,
            source="airnow",
            station_id="19104",
            metric="PM2.5",
            unit="AQI",
            values=[40.0, 40.0, 40.0, 40.0, 40.0],
            end_time=base_time - timedelta(hours=1),
        )
        air_spike = await _insert_one(
            db,
            source="airnow",
            station_id="19104",
            metric="PM2.5",
            unit="AQI",
            value=115.0,
            recorded_at=base_time,
        )
        air_anomaly = await detector.evaluate_reading(air_spike)
        assert air_anomaly is not None
        assert air_anomaly.severity == "warning"
        assert air_anomaly.rolling_mean == pytest.approx(40.0)
        assert air_anomaly.rolling_std == pytest.approx(0.0)
        assert air_anomaly.z_score is None
        assert "AQI 115 >= 100" in air_anomaly.reason

    async def test_airnow_aqi_threshold_during_cold_start_and_tiers(
        self,
        db: Database,
        test_settings: Settings,
    ) -> None:
        base_time = datetime(2026, 12, 3, 19, 0, tzinfo=UTC)
        clock = FakeDatetimeClock(base_time)
        detector = AnomalyDetector(db, test_settings, now_fn=clock)

        # 0 prior readings, AQI=100 -> warning
        warn_reading = await _insert_one(
            db,
            source="airnow",
            station_id="19104",
            metric="PM2.5",
            unit="AQI",
            value=100.0,
            recorded_at=base_time,
        )
        warn_anomaly = await detector.evaluate_reading(warn_reading)
        assert warn_anomaly is not None
        assert warn_anomaly.severity == "warning"
        assert warn_anomaly.z_score is None
        assert warn_anomaly.rolling_mean is None
        assert warn_anomaly.reason == "AQI 100 >= 100"

        # Different metric with AQI=155 -> critical
        crit_reading = await _insert_one(
            db,
            source="airnow",
            station_id="19104",
            metric="O3",
            unit="AQI",
            value=155.0,
            recorded_at=base_time,
        )
        crit_anomaly = await detector.evaluate_reading(crit_reading)
        assert crit_anomaly is not None
        assert crit_anomaly.severity == "critical"
        assert crit_anomaly.reason == "AQI 155 >= 100"

        # USGS values >= 100 do NOT trigger the AirNow AQI rule
        usgs_reading = await _insert_one(
            db,
            source="usgs",
            station_id="USGS-01474500",
            metric="streamflow",
            unit="ft3/s",
            value=2450.0,
            recorded_at=base_time,
        )
        assert await detector.evaluate_reading(usgs_reading) is None

    async def test_rolling_window_excludes_older_than_24h_and_other_streams(
        self,
        db: Database,
        test_settings: Settings,
    ) -> None:
        base_time = datetime(2026, 12, 3, 19, 0, tzinfo=UTC)
        # 5 readings older than 24h should NOT enter the 24h window
        await _insert_series(
            db,
            source="usgs",
            station_id="USGS-01474500",
            metric="streamflow",
            unit="ft3/s",
            values=[100.0, 102.0, 98.0, 101.0, 99.0],
            end_time=base_time - timedelta(hours=25),
        )
        # 5 readings on a DIFFERENT metric should NOT leak into streamflow's window
        await _insert_series(
            db,
            source="usgs",
            station_id="USGS-01474500",
            metric="gage_height",
            unit="ft",
            values=[5.0, 5.2, 4.8, 5.1, 4.9],
            end_time=base_time - timedelta(hours=1),
        )
        # Include 4 readings inside 24h (T-23h..T-20h) -> total 4 < 5
        await _insert_series(
            db,
            source="usgs",
            station_id="USGS-01474500",
            metric="streamflow",
            unit="ft3/s",
            values=[100.0, 101.0, 99.0, 100.5],
            end_time=base_time - timedelta(hours=20),
            step=timedelta(hours=1),
        )
        current = await _insert_one(
            db,
            source="usgs",
            station_id="USGS-01474500",
            metric="streamflow",
            unit="ft3/s",
            value=500.0,
            recorded_at=base_time,
        )

        detector = AnomalyDetector(db, test_settings)
        assert await detector.evaluate_reading(current) is None

        # Add 1 more reading at exact T - 24h to hit 5 samples and verify exact boundary inclusion
        await _insert_one(
            db,
            source="usgs",
            station_id="USGS-01474500",
            metric="streamflow",
            unit="ft3/s",
            value=99.5,
            recorded_at=base_time - timedelta(hours=24),
        )
        # Re-evaluating `current` now finds 5 samples (excluding `current` itself!)
        anomaly = await detector.evaluate_reading(current)
        assert anomaly is not None
        assert anomaly.severity == "critical"
        assert anomaly.rolling_mean == pytest.approx(100.0)

    async def test_combined_z_score_and_aqi_uses_highest_severity(
        self,
        db: Database,
        test_settings: Settings,
    ) -> None:
        base_time = datetime(2026, 12, 3, 19, 0, tzinfo=UTC)
        await _insert_series(
            db,
            source="airnow",
            station_id="19104",
            metric="PM2.5",
            unit="AQI",
            values=[30.0, 32.0, 28.0, 31.0, 29.0],
            end_time=base_time - timedelta(hours=1),
        )
        # Value 120 is AQI warning (100..149) AND Z-score critical (|Z| >> 3.5)
        reading = await _insert_one(
            db,
            source="airnow",
            station_id="19104",
            metric="PM2.5",
            unit="AQI",
            value=120.0,
            recorded_at=base_time,
        )

        detector = AnomalyDetector(db, test_settings)
        anomaly = await detector.evaluate_reading(reading)
        assert anomaly is not None
        assert anomaly.severity == "critical"
        assert "Z-score" in anomaly.reason
        assert "AQI 120 >= 100" in anomaly.reason

    async def test_deduplication_suppresses_duplicates_and_allows_escalation(
        self,
        db: Database,
        test_settings: Settings,
    ) -> None:
        base_time = datetime(2026, 12, 3, 19, 0, tzinfo=UTC)
        clock = FakeDatetimeClock(base_time)
        detector = AnomalyDetector(db, test_settings, now_fn=clock)

        # 1. Initial warning -> recorded
        r1 = await _insert_one(
            db,
            source="airnow",
            station_id="19104",
            metric="PM2.5",
            unit="AQI",
            value=110.0,
            recorded_at=base_time,
        )
        a1 = await detector.evaluate_reading(r1)
        assert a1 is not None and a1.severity == "warning"

        # 2. Another warning 20 min later (within 60 min dedup) -> suppressed
        clock.advance(minutes=20)
        r2 = await _insert_one(
            db,
            source="airnow",
            station_id="19104",
            metric="PM2.5",
            unit="AQI",
            value=125.0,
            recorded_at=base_time + timedelta(minutes=20),
        )
        assert await detector.evaluate_reading(r2) is None

        # 3. Escalation warning -> critical 35 min after initial -> allowed
        clock.advance(minutes=15)
        r3 = await _insert_one(
            db,
            source="airnow",
            station_id="19104",
            metric="PM2.5",
            unit="AQI",
            value=165.0,
            recorded_at=base_time + timedelta(minutes=35),
        )
        a3 = await detector.evaluate_reading(r3)
        assert a3 is not None and a3.severity == "critical"

        # 4. Another critical 10 min later -> suppressed (already critical)
        clock.advance(minutes=10)
        r4 = await _insert_one(
            db,
            source="airnow",
            station_id="19104",
            metric="PM2.5",
            unit="AQI",
            value=180.0,
            recorded_at=base_time + timedelta(minutes=45),
        )
        assert await detector.evaluate_reading(r4) is None

        # 5. Warning 61 min after the critical alert (window expired) -> recorded
        clock.advance(minutes=61)
        r5 = await _insert_one(
            db,
            source="airnow",
            station_id="19104",
            metric="PM2.5",
            unit="AQI",
            value=112.0,
            recorded_at=base_time + timedelta(minutes=106),
        )
        a5 = await detector.evaluate_reading(r5)
        assert a5 is not None and a5.severity == "warning"

        stored = await db.get_anomalies(source="airnow")
        assert len(stored) == 3
        # Ordered newest first
        assert [a.severity for a in stored] == ["warning", "critical", "warning"]

    async def test_batch_evaluation_and_unpersisted_guard(
        self,
        db: Database,
        test_settings: Settings,
    ) -> None:
        base_time = datetime(2026, 12, 3, 19, 0, tzinfo=UTC)
        detector = AnomalyDetector(db, test_settings)

        unpersisted = SensorReading(
            source="airnow",
            station_id="19104",
            metric="PM2.5",
            value=130.0,
            unit="AQI",
            recorded_at=base_time,
        )
        with pytest.raises(ValueError, match="persisted"):
            await detector.evaluate_reading(unpersisted)

        # Insert 5 normal readings + 1 spike out of order, verify batch sorts chronologically
        readings_to_insert = [
            SensorReading(
                source="usgs",
                station_id="USGS-01474500",
                metric="streamflow",
                value=900.0,
                unit="ft3/s",
                recorded_at=base_time,
            ),
            *[
                SensorReading(
                    source="usgs",
                    station_id="USGS-01474500",
                    metric="streamflow",
                    value=100.0 + idx,
                    unit="ft3/s",
                    recorded_at=base_time - timedelta(hours=5 - idx),
                )
                for idx in range(5)
            ],
        ]
        persisted = await db.insert_readings(readings_to_insert)
        anomalies = await detector.evaluate_readings(persisted)
        assert len(anomalies) == 1
        assert anomalies[0].value == 900.0
        assert anomalies[0].severity == "critical"
