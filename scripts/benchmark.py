"""Latency and throughput benchmark for LWAQAAS ingestion and REST/RSS endpoints.

Default mode spins up an isolated in-process FastAPI + SQLite (WAL) instance with
mocked AirNow and USGS upstream payloads via `respx`, so benchmarks run cleanly
offline without touching `.env` or external APIs. Pass `--base-url` to measure a
running local `uvicorn` server instead.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import math
import statistics
import sys
import tempfile
import time
from dataclasses import asdict, dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import respx

# Ensure repository root is importable when invoked as `python scripts/benchmark.py`.
_REPO_ROOT = Path(__file__).resolve().parent.parent
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from app.clients.airnow import AIRNOW_OBSERVATION_URL  # noqa: E402
from app.clients.usgs import USGS_OGC_LATEST_URL  # noqa: E402
from app.config import Settings  # noqa: E402
from app.db import Database  # noqa: E402
from app.main import create_app  # noqa: E402
from app.models import Anomaly, SensorReading  # noqa: E402


@dataclass(frozen=True)
class LatencySummary:
    """Aggregated latency statistics (in milliseconds) for a benchmarked operation."""

    name: str
    iterations: int
    errors: int
    min_ms: float
    p50_ms: float
    p95_ms: float
    max_ms: float
    mean_ms: float
    throughput_per_sec: float


def _percentile(sorted_samples: list[float], pct: float) -> float:
    """Compute a linear-interpolated percentile from pre-sorted millisecond samples."""
    if not sorted_samples:
        return 0.0
    if len(sorted_samples) == 1:
        return sorted_samples[0]
    rank = (pct / 100.0) * (len(sorted_samples) - 1)
    low = math.floor(rank)
    high = math.ceil(rank)
    if low == high:
        return sorted_samples[low]
    weight = rank - low
    return sorted_samples[low] * (1.0 - weight) + sorted_samples[high] * weight


def _summarize(
    name: str,
    samples_ms: list[float],
    total_wall_s: float,
    *,
    errors: int = 0,
    units_processed: int | None = None,
) -> LatencySummary:
    """Build a `LatencySummary` from collected millisecond timings."""
    ordered = sorted(samples_ms)
    count = len(ordered)
    total_units = units_processed if units_processed is not None else count
    throughput = (total_units / total_wall_s) if total_wall_s > 0 else 0.0
    return LatencySummary(
        name=name,
        iterations=count,
        errors=errors,
        min_ms=ordered[0] if ordered else 0.0,
        p50_ms=_percentile(ordered, 50.0),
        p95_ms=_percentile(ordered, 95.0),
        max_ms=ordered[-1] if ordered else 0.0,
        mean_ms=statistics.mean(ordered) if ordered else 0.0,
        throughput_per_sec=throughput,
    )


async def _seed_baseline(db: Database, now: datetime) -> None:
    """Populate 24 hours of realistic AirNow + USGS history for rolling queries."""
    readings: list[SensorReading] = []
    for hour_offset in range(24, 0, -1):
        ts = now - timedelta(hours=hour_offset)
        readings.append(
            SensorReading(
                source="airnow",
                station_id="19104",
                metric="PM2.5",
                value=38.0 + (hour_offset % 6),
                unit="AQI",
                recorded_at=ts,
            )
        )
        readings.append(
            SensorReading(
                source="airnow",
                station_id="19104",
                metric="O3",
                value=29.0 + (hour_offset % 5),
                unit="AQI",
                recorded_at=ts,
            )
        )
        readings.append(
            SensorReading(
                source="usgs",
                station_id="USGS-01474500",
                metric="streamflow",
                value=2400.0 + (hour_offset % 8) * 15.0,
                unit="ft3/s",
                recorded_at=ts,
            )
        )
        readings.append(
            SensorReading(
                source="usgs",
                station_id="USGS-01474500",
                metric="water_temp",
                value=9.2 + (hour_offset % 4) * 0.1,
                unit="deg C",
                recorded_at=ts,
            )
        )

    inserted = await db.insert_readings(readings)
    for idx, reading in enumerate(inserted[:5]):
        await db.insert_anomaly(
            Anomaly(
                reading_id=reading.id or (idx + 1),
                source=reading.source,
                station_id=reading.station_id,
                metric=reading.metric,
                value=reading.value,
                rolling_mean=reading.value - 5.0,
                rolling_std=1.5,
                z_score=3.33,
                severity="warning",
                reason="Seeded benchmark anomaly",
                detected_at=now - timedelta(minutes=10 * (idx + 1)),
            )
        )


def _make_mock_payloads(step_time: datetime, *, spike: bool = False) -> tuple[Any, Any]:
    """Generate deterministic AirNow and USGS OGC v1 payloads for a given timestamp."""
    aqi_val = 155 if spike else 44
    flow_val = 3900.0 if spike else 2435.0

    airnow_payload = [
        {
            "DateObserved": step_time.strftime("%Y-%m-%d"),
            "HourObserved": step_time.hour,
            "LocalTimeZone": "UTC",
            "ReportingArea": "Philadelphia",
            "StateCode": "PA",
            "ParameterName": "PM2.5",
            "AQI": aqi_val,
        },
        {
            "DateObserved": step_time.strftime("%Y-%m-%d"),
            "HourObserved": step_time.hour,
            "LocalTimeZone": "UTC",
            "ReportingArea": "Philadelphia",
            "StateCode": "PA",
            "ParameterName": "O3",
            "AQI": 33,
        },
    ]
    usgs_payload = {
        "type": "FeatureCollection",
        "features": [
            {
                "type": "Feature",
                "properties": {
                    "monitoring_location_id": "USGS-01474500",
                    "parameter_code": "00060",
                    "value": flow_val,
                    "unit_of_measure": "ft3/s",
                    "time": step_time.isoformat(),
                },
            },
            {
                "type": "Feature",
                "properties": {
                    "monitoring_location_id": "USGS-01474500",
                    "parameter_code": "00065",
                    "value": 6.18,
                    "unit_of_measure": "ft",
                    "time": step_time.isoformat(),
                },
            },
            {
                "type": "Feature",
                "properties": {
                    "monitoring_location_id": "USGS-01474500",
                    "parameter_code": "00010",
                    "value": 9.5,
                    "unit_of_measure": "deg C",
                    "time": step_time.isoformat(),
                },
            },
        ],
    }
    return airnow_payload, usgs_payload


async def _measure_http_endpoint(
    client: httpx.AsyncClient,
    method: str,
    path: str,
    iterations: int,
    *,
    warmup: int = 5,
) -> LatencySummary:
    """Measure response latency for an HTTP endpoint after a brief warmup."""
    for _ in range(warmup):
        await client.request(method, path)

    samples_ms: list[float] = []
    errors = 0
    wall_start = time.perf_counter()
    for _ in range(iterations):
        t0 = time.perf_counter()
        resp = await client.request(method, path)
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        samples_ms.append(elapsed_ms)
        if resp.status_code >= 400:
            errors += 1
    wall_s = time.perf_counter() - wall_start

    return _summarize(f"{method} {path}", samples_ms, wall_s, errors=errors)


async def run_local_asgi_benchmark(
    *,
    poll_iterations: int,
    api_iterations: int,
    db_mode: str,
) -> dict[str, Any]:
    """Benchmark an isolated local ASGI app with mocked AirNow/USGS responses."""
    now = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)

    with tempfile.TemporaryDirectory(prefix="lwaqaas_bench_") as tmp_dir:
        db_path = ":memory:" if db_mode == "memory" else str(Path(tmp_dir) / "bench.db")
        settings = Settings(
            _env_file=None,
            airnow_api_key="bench-airnow-key",
            usgs_api_key="bench-usgs-key",
            database_path=db_path,
            cache_ttl_seconds=300,
            http_backoff_base_seconds=0.0,
        )
        db = Database(db_path)
        fastapi_app = create_app(settings=settings, db=db, start_scheduler=False)

        async with (
            fastapi_app.router.lifespan_context(fastapi_app),
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=fastapi_app),
                base_url="http://benchserver",
            ) as client,
        ):
            await _seed_baseline(db, now)

            with respx.mock(assert_all_called=False) as mock_router:
                mock_router.route(host="benchserver").pass_through()

                # Warm up the HTTP/DB pipeline once before timing forced ingestion cycles.
                warm_air, warm_usgs = _make_mock_payloads(now + timedelta(hours=1))
                mock_router.get(AIRNOW_OBSERVATION_URL).mock(
                    return_value=httpx.Response(200, json=warm_air)
                )
                mock_router.get(USGS_OGC_LATEST_URL).mock(
                    return_value=httpx.Response(200, json=warm_usgs)
                )
                await client.post("/poll?force=true")

                poll_samples_ms: list[float] = []
                poll_errors = 0
                total_readings_inserted = 0
                poll_wall_start = time.perf_counter()

                for idx in range(poll_iterations):
                    # Advance timestamp per poll so each cycle tests unique DB inserts + Z-scores.
                    step_time = now + timedelta(hours=idx + 2)
                    air_payload, usgs_payload = _make_mock_payloads(
                        step_time,
                        spike=(idx % 10 == 9),
                    )
                    mock_router.get(AIRNOW_OBSERVATION_URL).mock(
                        return_value=httpx.Response(200, json=air_payload)
                    )
                    mock_router.get(USGS_OGC_LATEST_URL).mock(
                        return_value=httpx.Response(200, json=usgs_payload)
                    )

                    t0 = time.perf_counter()
                    resp = await client.post("/poll?force=true")
                    elapsed_ms = (time.perf_counter() - t0) * 1000.0
                    poll_samples_ms.append(elapsed_ms)

                    if resp.status_code >= 400:
                        poll_errors += 1
                    else:
                        total_readings_inserted += int(resp.json().get("readings_inserted", 0))

                poll_wall_s = time.perf_counter() - poll_wall_start
                ingestion_summary = _summarize(
                    "POST /poll?force=true (mocked ETL + SQLite + anomaly)",
                    poll_samples_ms,
                    poll_wall_s,
                    errors=poll_errors,
                    units_processed=total_readings_inserted,
                )

                # Prime TTL cache so cached `POST /poll` is also benchmarked.
                await client.post("/poll")

                endpoint_specs = [
                    ("GET", "/health"),
                    ("GET", "/readings?hours=24"),
                    ("GET", "/anomalies?limit=50"),
                    ("GET", "/rss"),
                    ("GET", "/"),
                    ("POST", "/poll"),
                ]
                endpoint_summaries = [
                    await _measure_http_endpoint(client, method, path, api_iterations)
                    for method, path in endpoint_specs
                ]

        await db.close()

    return {
        "mode": f"local-asgi ({db_mode})",
        "ingestion": asdict(ingestion_summary),
        "endpoints": [asdict(item) for item in endpoint_summaries],
    }


async def run_live_server_benchmark(
    *,
    base_url: str,
    api_iterations: int,
    include_force_poll: bool,
) -> dict[str, Any]:
    """Benchmark an already-running local `uvicorn` server over HTTP."""
    clean_url = base_url.rstrip("/")
    async with httpx.AsyncClient(base_url=clean_url, timeout=30.0) as client:
        ingestion_dict: dict[str, Any] | None = None
        if include_force_poll:
            t0 = time.perf_counter()
            resp = await client.post("/poll?force=true")
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            ingestion_dict = asdict(
                _summarize(
                    "POST /poll?force=true (live upstream)",
                    [elapsed_ms],
                    elapsed_ms / 1000.0,
                    errors=1 if resp.status_code >= 400 else 0,
                )
            )

        endpoint_specs = [
            ("GET", "/health"),
            ("GET", "/readings?hours=24"),
            ("GET", "/anomalies?limit=50"),
            ("GET", "/rss"),
            ("GET", "/"),
        ]
        endpoint_summaries = [
            await _measure_http_endpoint(client, method, path, api_iterations)
            for method, path in endpoint_specs
        ]

    return {
        "mode": f"live-http ({clean_url})",
        "ingestion": ingestion_dict,
        "endpoints": [asdict(item) for item in endpoint_summaries],
    }


def _print_table(report: dict[str, Any]) -> None:
    """Render benchmark metrics as a readable terminal table."""
    print(f"\nLWAQAAS Benchmark Report — Mode: {report['mode']}")
    print("=" * 98)
    header = (
        f"{'Operation':<54} {'N':>4} {'p50 (ms)':>9} {'p95 (ms)':>9} {'mean':>8} {'rate/s':>10}"
    )
    print(header)
    print("-" * 98)

    rows: list[dict[str, Any]] = []
    if report["ingestion"] is not None:
        rows.append(report["ingestion"])
    rows.extend(report["endpoints"])

    for row in rows:
        unit_label = "r/s" if "force=true" in row["name"] else "req/s"
        rate_str = f"{row['throughput_per_sec']:.1f} {unit_label}"
        print(
            f"{row['name']:<54} {row['iterations']:>4} "
            f"{row['p50_ms']:>9.2f} {row['p95_ms']:>9.2f} "
            f"{row['mean_ms']:>8.2f} {rate_str:>10}"
        )
    print("=" * 98)


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Benchmark LWAQAAS ingestion and API latency.")
    parser.add_argument(
        "--base-url",
        default=None,
        help="Optional running server URL (e.g. http://127.0.0.1:8000). Omit for offline ASGI.",
    )
    parser.add_argument(
        "--poll-iterations",
        type=int,
        default=30,
        help="Number of forced ingestion cycles in offline ASGI mode (default: 30).",
    )
    parser.add_argument(
        "--api-iterations",
        type=int,
        default=100,
        help="Number of timed requests per API endpoint (default: 100).",
    )
    parser.add_argument(
        "--db-mode",
        choices=["file", "memory"],
        default="file",
        help="SQLite backend in offline ASGI mode: WAL file or :memory: (default: file).",
    )
    parser.add_argument(
        "--include-force-poll",
        action="store_true",
        help="When using --base-url, also time a single live POST /poll?force=true request.",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="Output benchmark results as formatted JSON.",
    )
    return parser.parse_args()


async def _async_main() -> None:
    args = _parse_args()
    if args.base_url:
        report = await run_live_server_benchmark(
            base_url=args.base_url,
            api_iterations=args.api_iterations,
            include_force_poll=args.include_force_poll,
        )
    else:
        report = await run_local_asgi_benchmark(
            poll_iterations=args.poll_iterations,
            api_iterations=args.api_iterations,
            db_mode=args.db_mode,
        )

    if args.json:
        print(json.dumps(report, indent=2))
    else:
        _print_table(report)


if __name__ == "__main__":
    asyncio.run(_async_main())
