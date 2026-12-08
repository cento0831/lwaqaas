"""Async SQLite persistence layer using strictly parameterized queries."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import aiosqlite

from app.models import (
    Anomaly,
    SensorReading,
    SeverityType,
    SourceType,
    StationSummary,
    ensure_utc,
)

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS sensor_readings (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    source TEXT NOT NULL,
    station_id TEXT NOT NULL,
    metric TEXT NOT NULL,
    value REAL NOT NULL,
    unit TEXT NOT NULL,
    recorded_at TEXT NOT NULL,
    ingested_at TEXT NOT NULL,
    UNIQUE(source, station_id, metric, recorded_at)
);

CREATE INDEX IF NOT EXISTS idx_readings_lookup
    ON sensor_readings(source, station_id, metric, recorded_at DESC);

CREATE INDEX IF NOT EXISTS idx_readings_recorded_at
    ON sensor_readings(recorded_at ASC, source, metric);

CREATE INDEX IF NOT EXISTS idx_readings_source_ingested
    ON sensor_readings(source, ingested_at DESC);

CREATE TABLE IF NOT EXISTS anomalies (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    reading_id INTEGER NOT NULL,
    source TEXT NOT NULL,
    station_id TEXT NOT NULL,
    metric TEXT NOT NULL,
    value REAL NOT NULL,
    rolling_mean REAL,
    rolling_std REAL,
    z_score REAL,
    severity TEXT NOT NULL,
    reason TEXT NOT NULL,
    detected_at TEXT NOT NULL,
    FOREIGN KEY (reading_id) REFERENCES sensor_readings(id)
);

CREATE INDEX IF NOT EXISTS idx_anomalies_recent
    ON anomalies(detected_at DESC, source, metric);

CREATE INDEX IF NOT EXISTS idx_anomalies_dedup
    ON anomalies(source, station_id, metric, detected_at DESC, id DESC);

CREATE INDEX IF NOT EXISTS idx_anomalies_severity
    ON anomalies(severity, detected_at DESC, id DESC);

CREATE INDEX IF NOT EXISTS idx_anomalies_reading_id
    ON anomalies(reading_id);
"""

_INSERT_READING_SQL = """
INSERT INTO sensor_readings (
    source, station_id, metric, value, unit, recorded_at, ingested_at
)
VALUES (?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(source, station_id, metric, recorded_at) DO NOTHING
RETURNING id, ingested_at;
"""

_INSERT_ANOMALY_SQL = """
INSERT INTO anomalies (
    reading_id, source, station_id, metric, value,
    rolling_mean, rolling_std, z_score, severity, reason, detected_at
)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
RETURNING id, detected_at;
"""


class Database:
    """Async SQLite repository managing schema initialization and CRUD queries."""

    def __init__(self, db_path: str) -> None:
        self._db_path = db_path
        self._conn: aiosqlite.Connection | None = None

    @property
    def conn(self) -> aiosqlite.Connection:
        """Return the active connection or raise if not connected."""
        if self._conn is None:
            raise RuntimeError("Database is not connected; call connect() first.")
        return self._conn

    async def connect(self) -> None:
        """Open the SQLite connection and configure pragmas."""
        if self._conn is not None:
            return
        if self._db_path != ":memory:" and not self._db_path.startswith("file:"):
            parent = Path(self._db_path).parent
            if parent != Path("."):
                parent.mkdir(parents=True, exist_ok=True)
        conn = await aiosqlite.connect(self._db_path)
        conn.row_factory = aiosqlite.Row
        await conn.execute("PRAGMA foreign_keys = ON;")
        await conn.execute("PRAGMA busy_timeout = 5000;")
        if self._db_path != ":memory:":
            await conn.execute("PRAGMA journal_mode = WAL;")
        self._conn = conn

    async def close(self) -> None:
        """Close the SQLite connection if open."""
        if self._conn is not None:
            await self._conn.close()
            self._conn = None

    async def __aenter__(self) -> Database:
        await self.connect()
        await self.init_schema()
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.close()

    async def init_schema(self) -> None:
        """Create tables and indexes if they do not already exist."""
        await self.conn.executescript(SCHEMA_SQL)
        await self.conn.commit()

    async def insert_readings(self, readings: Sequence[SensorReading]) -> list[SensorReading]:
        """Insert normalized readings, skipping duplicates via the unique constraint.

        Returns only the newly inserted readings populated with their database IDs
        and ingestion timestamps.
        """
        if not readings:
            return []

        now_iso = datetime.now(UTC).isoformat()
        inserted: list[SensorReading] = []

        try:
            for reading in readings:
                recorded_iso = ensure_utc(reading.recorded_at).isoformat()
                ingested_iso = (
                    ensure_utc(reading.ingested_at).isoformat()
                    if reading.ingested_at is not None
                    else now_iso
                )
                cursor = await self.conn.execute(
                    _INSERT_READING_SQL,
                    (
                        reading.source,
                        reading.station_id,
                        reading.metric,
                        reading.value,
                        reading.unit,
                        recorded_iso,
                        ingested_iso,
                    ),
                )
                row = await cursor.fetchone()
                await cursor.close()
                if row is not None:
                    inserted.append(
                        reading.model_copy(
                            update={
                                "id": int(row["id"]),
                                "ingested_at": datetime.fromisoformat(row["ingested_at"]),
                            }
                        )
                    )

            await self.conn.commit()
        except Exception:
            await self.conn.rollback()
            raise
        return inserted

    async def get_readings(
        self,
        source: SourceType | None = None,
        metric: str | None = None,
        since: datetime | None = None,
        station_id: str | None = None,
        zip_code: str | None = None,
        monitoring_location_id: str | None = None,
    ) -> list[SensorReading]:
        """Fetch chronological sensor readings matching optional filters."""
        clauses: list[str] = []
        params: list[Any] = []

        if source is not None:
            clauses.append("source = ?")
            params.append(source)
        if metric is not None:
            clauses.append("metric = ?")
            params.append(metric)
        if since is not None:
            clauses.append("recorded_at >= ?")
            params.append(ensure_utc(since).isoformat())
        _append_location_filters(
            clauses,
            params,
            station_id=station_id,
            zip_code=zip_code,
            monitoring_location_id=monitoring_location_id,
        )

        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        query = (
            "SELECT id, source, station_id, metric, value, unit, recorded_at, ingested_at "
            f"FROM sensor_readings {where_sql} ORDER BY recorded_at ASC, id ASC;"
        )

        cursor = await self.conn.execute(query, tuple(params))
        rows = await cursor.fetchall()
        await cursor.close()

        return [
            SensorReading(
                id=int(row["id"]),
                source=row["source"],
                station_id=row["station_id"],
                metric=row["metric"],
                value=float(row["value"]),
                unit=row["unit"],
                recorded_at=datetime.fromisoformat(row["recorded_at"]),
                ingested_at=datetime.fromisoformat(row["ingested_at"]),
            )
            for row in rows
        ]

    async def get_total_readings(self) -> int:
        """Return total count of persisted sensor readings."""
        cursor = await self.conn.execute("SELECT COUNT(*) AS cnt FROM sensor_readings;")
        row = await cursor.fetchone()
        await cursor.close()
        return int(row["cnt"]) if row is not None else 0

    async def get_last_poll_timestamps(self) -> dict[str, datetime | None]:
        """Return the latest `ingested_at` timestamp observed per upstream source."""
        result: dict[str, datetime | None] = {"airnow": None, "usgs": None}
        cursor = await self.conn.execute(
            "SELECT source, MAX(ingested_at) AS last_ingested FROM sensor_readings GROUP BY source;"
        )
        rows = await cursor.fetchall()
        await cursor.close()

        for row in rows:
            src = row["source"]
            ts = row["last_ingested"]
            if src in result and ts is not None:
                result[src] = ensure_utc(datetime.fromisoformat(ts))
        return result

    async def get_distinct_stations(self) -> dict[str, list[str]]:
        """Return sorted distinct station IDs observed per upstream source."""
        stations: dict[str, list[str]] = {"airnow": [], "usgs": []}
        cursor = await self.conn.execute(
            "SELECT DISTINCT source, station_id FROM sensor_readings ORDER BY station_id ASC;"
        )
        rows = await cursor.fetchall()
        await cursor.close()

        for row in rows:
            src = row["source"]
            if src in stations:
                stations[src].append(str(row["station_id"]))
        return stations

    async def check_connectivity(self) -> bool:
        """Verify SQLite connection health with a lightweight query."""
        try:
            cursor = await self.conn.execute("SELECT 1;")
            await cursor.fetchone()
            await cursor.close()
            return True
        except Exception:
            return False

    async def get_rolling_window_values(
        self,
        *,
        source: SourceType,
        station_id: str,
        metric: str,
        window_start: datetime,
        window_end: datetime,
        exclude_reading_id: int,
    ) -> list[float]:
        """Return historical reading values in `[window_start, window_end)` excluding one ID."""
        query = """
            SELECT value
            FROM sensor_readings
            WHERE source = ?
              AND station_id = ?
              AND metric = ?
              AND id != ?
              AND recorded_at >= ?
              AND recorded_at < ?
            ORDER BY recorded_at ASC, id ASC;
        """
        cursor = await self.conn.execute(
            query,
            (
                source,
                station_id,
                metric,
                exclude_reading_id,
                ensure_utc(window_start).isoformat(),
                ensure_utc(window_end).isoformat(),
            ),
        )
        rows = await cursor.fetchall()
        await cursor.close()
        return [float(row["value"]) for row in rows]

    async def get_latest_anomaly_in_window(
        self,
        *,
        source: SourceType,
        station_id: str,
        metric: str,
        since: datetime,
        until: datetime,
    ) -> Anomaly | None:
        """Return the most recent anomaly for a sensor stream within `[since, until]`."""
        query = """
            SELECT id, reading_id, source, station_id, metric, value,
                   rolling_mean, rolling_std, z_score, severity, reason, detected_at
            FROM anomalies
            WHERE source = ?
              AND station_id = ?
              AND metric = ?
              AND detected_at >= ?
              AND detected_at <= ?
            ORDER BY detected_at DESC, id DESC
            LIMIT 1;
        """
        cursor = await self.conn.execute(
            query,
            (
                source,
                station_id,
                metric,
                ensure_utc(since).isoformat(),
                ensure_utc(until).isoformat(),
            ),
        )
        row = await cursor.fetchone()
        await cursor.close()
        if row is None:
            return None
        return _row_to_anomaly(row)

    async def insert_anomaly(self, anomaly: Anomaly) -> Anomaly:
        """Persist a detected anomaly and return it with its assigned database ID."""
        detected_iso = ensure_utc(anomaly.detected_at).isoformat()
        try:
            cursor = await self.conn.execute(
                _INSERT_ANOMALY_SQL,
                (
                    anomaly.reading_id,
                    anomaly.source,
                    anomaly.station_id,
                    anomaly.metric,
                    anomaly.value,
                    anomaly.rolling_mean,
                    anomaly.rolling_std,
                    anomaly.z_score,
                    anomaly.severity,
                    anomaly.reason,
                    detected_iso,
                ),
            )
            row = await cursor.fetchone()
            await cursor.close()
            await self.conn.commit()
        except Exception:
            await self.conn.rollback()
            raise
        if row is None:
            raise RuntimeError("Inserting anomaly did not return a row.")
        return anomaly.model_copy(
            update={
                "id": int(row["id"]),
                "detected_at": datetime.fromisoformat(row["detected_at"]),
            }
        )

    async def get_known_stations(
        self,
        *,
        default_zip_code: str,
        default_monitoring_location_id: str,
    ) -> list[StationSummary]:
        """Return distinct stations present in `sensor_readings` with metric summaries."""
        query = """
            SELECT source, station_id, metric,
                   COUNT(*) AS cnt,
                   MAX(recorded_at) AS latest_recorded_at
            FROM sensor_readings
            GROUP BY source, station_id, metric
            ORDER BY source ASC, station_id ASC, metric ASC;
        """
        cursor = await self.conn.execute(query)
        rows = await cursor.fetchall()
        await cursor.close()

        grouped: dict[tuple[SourceType, str], dict[str, Any]] = {}
        for row in rows:
            src: SourceType = row["source"]
            station_id = str(row["station_id"])
            key = (src, station_id)
            latest_ts = (
                ensure_utc(datetime.fromisoformat(row["latest_recorded_at"]))
                if row["latest_recorded_at"] is not None
                else None
            )
            entry = grouped.get(key)
            if entry is None:
                is_default = (src == "airnow" and station_id == default_zip_code) or (
                    src == "usgs" and station_id == default_monitoring_location_id
                )
                entry = {
                    "source": src,
                    "station_id": station_id,
                    "metrics": [],
                    "reading_count": 0,
                    "latest_recorded_at": latest_ts,
                    "is_default": is_default,
                }
                grouped[key] = entry

            entry["metrics"].append(str(row["metric"]))
            entry["reading_count"] += int(row["cnt"])
            if latest_ts is not None and (
                entry["latest_recorded_at"] is None or latest_ts > entry["latest_recorded_at"]
            ):
                entry["latest_recorded_at"] = latest_ts

        return [StationSummary(**data) for data in grouped.values()]

    async def get_anomalies(
        self,
        source: SourceType | None = None,
        severity: SeverityType | None = None,
        limit: int = 50,
        station_id: str | None = None,
        zip_code: str | None = None,
        monitoring_location_id: str | None = None,
        since: datetime | None = None,
    ) -> list[Anomaly]:
        """Fetch recorded anomalies ordered newest-first with optional filters."""
        if limit < 1:
            raise ValueError("limit must be >= 1")
        clauses: list[str] = []
        params: list[Any] = []

        if source is not None:
            clauses.append("source = ?")
            params.append(source)
        if severity is not None:
            clauses.append("severity = ?")
            params.append(severity)
        if since is not None:
            clauses.append("detected_at >= ?")
            params.append(ensure_utc(since).isoformat())
        _append_location_filters(
            clauses,
            params,
            station_id=station_id,
            zip_code=zip_code,
            monitoring_location_id=monitoring_location_id,
        )

        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(limit)
        query = (
            "SELECT id, reading_id, source, station_id, metric, value, "
            "rolling_mean, rolling_std, z_score, severity, reason, detected_at "
            f"FROM anomalies {where_sql} ORDER BY detected_at DESC, id DESC LIMIT ?;"
        )
        cursor = await self.conn.execute(query, tuple(params))
        rows = await cursor.fetchall()
        await cursor.close()
        return [_row_to_anomaly(row) for row in rows]


def _append_location_filters(
    clauses: list[str],
    params: list[Any],
    *,
    station_id: str | None,
    zip_code: str | None,
    monitoring_location_id: str | None,
) -> None:
    """Append parameterized SQL clauses for station and per-source location filters."""
    if station_id is not None:
        clauses.append("station_id = ?")
        params.append(station_id)

    loc_branches: list[str] = []
    if zip_code is not None:
        loc_branches.append("(source = 'airnow' AND station_id = ?)")
        params.append(zip_code)
    if monitoring_location_id is not None:
        loc_branches.append("(source = 'usgs' AND station_id = ?)")
        params.append(monitoring_location_id)
    if loc_branches:
        clauses.append(f"({' OR '.join(loc_branches)})")


def _row_to_anomaly(row: aiosqlite.Row) -> Anomaly:
    """Convert a SQLite row into an `Anomaly` domain model."""
    return Anomaly(
        id=int(row["id"]),
        reading_id=int(row["reading_id"]),
        source=row["source"],
        station_id=row["station_id"],
        metric=row["metric"],
        value=float(row["value"]),
        rolling_mean=(float(row["rolling_mean"]) if row["rolling_mean"] is not None else None),
        rolling_std=float(row["rolling_std"]) if row["rolling_std"] is not None else None,
        z_score=float(row["z_score"]) if row["z_score"] is not None else None,
        severity=row["severity"],
        reason=row["reason"],
        detected_at=datetime.fromisoformat(row["detected_at"]),
    )
