"""Shared async HTTP transport helpers with retry backoff and secret-safe errors."""

from __future__ import annotations

import asyncio
import logging
from typing import Any

import httpx

logger = logging.getLogger(__name__)


class UpstreamAPIError(Exception):
    """Raised when an upstream environmental API request fails."""

    def __init__(
        self,
        source: str,
        message: str,
        status_code: int | None = None,
    ) -> None:
        self.source = source
        self.status_code = status_code
        super().__init__(message)


class RateLimitError(UpstreamAPIError):
    """Raised when an upstream API responds with HTTP 429 Too Many Requests."""

    def __init__(
        self,
        source: str,
        retry_after: str | None = None,
    ) -> None:
        self.retry_after = retry_after
        detail = f" (Retry-After: {retry_after})" if retry_after else ""
        super().__init__(
            source=source,
            message=f"{source} rate limit exceeded (HTTP 429){detail}",
            status_code=429,
        )


async def fetch_json_with_retry(
    client: httpx.AsyncClient,
    *,
    source: str,
    url: str,
    params: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
    request_timeout: float = 10.0,
    max_retries: int = 3,
    backoff_base: float = 0.5,
) -> Any:
    """Perform an async GET request returning parsed JSON with exponential backoff.

    Retries transient 5xx responses, timeouts, and transport errors. Fails fast on
    HTTP 429 (raising `RateLimitError`) and non-retryable 4xx errors. Error messages
    deliberately exclude URLs and query parameters so API keys are never leaked.
    """
    if max_retries < 1:
        raise ValueError("max_retries must be >= 1")
    last_error: UpstreamAPIError | None = None

    for attempt in range(max_retries):
        try:
            response = await client.get(
                url,
                params=params,
                headers=headers,
                timeout=request_timeout,
            )
        except httpx.TimeoutException as exc:
            last_error = UpstreamAPIError(
                source=source,
                message=f"{source} request timed out ({type(exc).__name__})",
            )
            logger.warning(
                "Upstream timeout for %s (attempt %d/%d)",
                source,
                attempt + 1,
                max_retries,
            )
        except httpx.TransportError as exc:
            last_error = UpstreamAPIError(
                source=source,
                message=f"{source} transport error ({type(exc).__name__})",
            )
            logger.warning(
                "Upstream transport error for %s (attempt %d/%d): %s",
                source,
                attempt + 1,
                max_retries,
                type(exc).__name__,
            )
        else:
            status = response.status_code
            if status == 429:
                retry_after = response.headers.get("Retry-After")
                logger.warning("Upstream rate limit hit for %s (HTTP 429)", source)
                raise RateLimitError(source=source, retry_after=retry_after)

            if 500 <= status < 600:
                last_error = UpstreamAPIError(
                    source=source,
                    message=f"{source} upstream server error (HTTP {status})",
                    status_code=status,
                )
                logger.warning(
                    "Upstream 5xx for %s (HTTP %d, attempt %d/%d)",
                    source,
                    status,
                    attempt + 1,
                    max_retries,
                )
            elif 400 <= status < 500:
                raise UpstreamAPIError(
                    source=source,
                    message=f"{source} client error (HTTP {status})",
                    status_code=status,
                )
            elif not (200 <= status < 300):
                raise UpstreamAPIError(
                    source=source,
                    message=f"{source} unexpected HTTP status (HTTP {status})",
                    status_code=status,
                )
            else:
                try:
                    return response.json()
                except ValueError as exc:
                    raise UpstreamAPIError(
                        source=source,
                        message=f"{source} returned invalid JSON payload",
                        status_code=status,
                    ) from exc

        if attempt + 1 < max_retries and backoff_base > 0:
            delay = backoff_base * (2**attempt)
            await asyncio.sleep(delay)

    assert last_error is not None
    raise last_error
