"""Integration tests for `PollerService` TTL caching and partial-failure resilience."""

from __future__ import annotations

import logging
from typing import Any

import httpx
import pytest
import respx

from app.clients.airnow import AIRNOW_OBSERVATION_URL
from app.clients.usgs import USGS_OGC_LATEST_URL
from app.config import Settings
from app.db import Database
from app.services.poller import PollerService


class FakeClock:
    """Deterministic monotonic clock helper for testing TTL cache expiration."""

    def __init__(self, initial: float = 1000.0) -> None:
        self.now = initial

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


class TestPollerService:
    """Tests for concurrent polling, TTL caching, force refresh, and fault isolation."""

    @respx.mock
    async def test_poll_once_happy_path_and_ttl_cache_hit(
        self,
        db: Database,
        test_settings: Settings,
        airnow_valid_payload: list[dict[str, Any]],
        usgs_valid_payload: dict[str, Any],
    ) -> None:
        airnow_route = respx.get(AIRNOW_OBSERVATION_URL).mock(
            return_value=httpx.Response(200, json=airnow_valid_payload)
        )
        usgs_route = respx.get(USGS_OGC_LATEST_URL).mock(
            return_value=httpx.Response(200, json=usgs_valid_payload)
        )

        clock = FakeClock()
        poller = PollerService(db=db, settings=test_settings, timer=clock)

        first = await poller.poll_once()
        assert first.status == "ok"
        assert first.readings_fetched == 5
        assert first.readings_inserted == 5
        assert first.from_cache == {"airnow": False, "usgs": False}
        assert first.errors == {}
        assert airnow_route.call_count == 1
        assert usgs_route.call_count == 1

        # Second call within 300s TTL hits cache without calling upstream APIs
        clock.advance(120.0)
        second = await poller.poll_once()
        assert second.status == "ok"
        assert second.readings_fetched == 5
        assert second.readings_inserted == 0
        assert second.from_cache == {"airnow": True, "usgs": True}
        assert airnow_route.call_count == 1
        assert usgs_route.call_count == 1

        # force=True bypasses active TTL cache
        forced = await poller.poll_once(force=True)
        assert forced.status == "ok"
        assert forced.from_cache == {"airnow": False, "usgs": False}
        assert airnow_route.call_count == 2
        assert usgs_route.call_count == 2

        # Advancing past TTL (300s) expires cache automatically
        clock.advance(301.0)
        expired = await poller.poll_once()
        assert expired.from_cache == {"airnow": False, "usgs": False}
        assert airnow_route.call_count == 3
        assert usgs_route.call_count == 3

    @respx.mock
    async def test_partial_resilience_when_airnow_fails_with_429(
        self,
        db: Database,
        test_settings: Settings,
        usgs_valid_payload: dict[str, Any],
    ) -> None:
        respx.get(AIRNOW_OBSERVATION_URL).mock(return_value=httpx.Response(429))
        respx.get(USGS_OGC_LATEST_URL).mock(
            return_value=httpx.Response(200, json=usgs_valid_payload)
        )

        poller = PollerService(db=db, settings=test_settings)
        result = await poller.poll_once()

        assert result.status == "partial"
        assert result.readings_fetched == 3
        assert result.readings_inserted == 3
        assert "airnow" in result.errors
        assert "usgs" not in result.errors
        assert await db.get_total_readings() == 3

        stored = await db.get_readings(source="usgs")
        assert len(stored) == 3

    @respx.mock
    async def test_partial_resilience_when_usgs_times_out(
        self,
        db: Database,
        test_settings: Settings,
        airnow_valid_payload: list[dict[str, Any]],
    ) -> None:
        respx.get(AIRNOW_OBSERVATION_URL).mock(
            return_value=httpx.Response(200, json=airnow_valid_payload)
        )
        respx.get(USGS_OGC_LATEST_URL).mock(side_effect=httpx.ConnectTimeout("connect timeout"))

        poller = PollerService(db=db, settings=test_settings)
        result = await poller.poll_once()

        assert result.status == "partial"
        assert result.readings_fetched == 2
        assert result.readings_inserted == 2
        assert "usgs" in result.errors
        assert "airnow" not in result.errors
        assert await db.get_total_readings() == 2

    @respx.mock
    async def test_both_upstreams_fail_without_crashing_or_leaking_secrets(
        self,
        db: Database,
        test_settings: Settings,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        respx.get(AIRNOW_OBSERVATION_URL).mock(return_value=httpx.Response(500))
        respx.get(USGS_OGC_LATEST_URL).mock(return_value=httpx.Response(503))

        poller = PollerService(db=db, settings=test_settings)
        with caplog.at_level(logging.WARNING):
            result = await poller.poll_once()

        assert result.status == "failed"
        assert result.readings_fetched == 0
        assert result.readings_inserted == 0
        assert set(result.errors.keys()) == {"airnow", "usgs"}
        assert "test-airnow-secret" not in caplog.text
        assert "test-usgs-secret" not in caplog.text
        assert "test-airnow-secret" not in str(result.errors)
        assert "test-usgs-secret" not in str(result.errors)
