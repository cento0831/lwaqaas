"""Async SQLite persistence layer using strictly parameterized queries."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Any

import aiosqlite

from app.models import SensorReading, SourceType, ensure_utc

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
"""

_INSERT_READING_SQL = """
INSERT INTO sensor_readings (
    source, station_id, metric, value, unit, recorded_at, ingested_at
)
VALUES (?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(source, station_id, metric, recorded_at) DO NOTHING
RETURNING id, ingested_at;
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
        conn = await aiosqlite.connect(self._db_path)
        conn.row_factory = aiosqlite.Row
        await conn.execute("PRAGMA foreign_keys = ON;")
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
        return inserted

    async def get_readings(
        self,
        source: SourceType | None = None,
        metric: str | None = None,
        since: datetime | None = None,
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

    async def check_connectivity(self) -> bool:
        """Verify SQLite connection health with a lightweight query."""
        try:
            cursor = await self.conn.execute("SELECT 1;")
            await cursor.fetchone()
            await cursor.close()
            return True
        except Exception:
            return False
