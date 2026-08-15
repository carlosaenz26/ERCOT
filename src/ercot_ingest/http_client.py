from __future__ import annotations

import random
import time
from collections.abc import Mapping
from typing import Any

import httpx

from ercot_ingest.settings import Settings


class HttpError(RuntimeError):
    def __init__(self, message: str, *, status_code: int | None = None):
        super().__init__(message)
        self.status_code = status_code


class HttpClient:
    def __init__(self, settings: Settings):
        self.settings = settings
        self._client = httpx.Client(
            timeout=settings.http_timeout_seconds,
            headers={
                "User-Agent": settings.user_agent,
                "Accept": "application/json,text/plain,*/*;q=0.8",
            },
            follow_redirects=True,
        )

    def close(self) -> None:
        self._client.close()

    def __enter__(self) -> HttpClient:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def request(
        self,
        method: str,
        url: str,
        *,
        headers: Mapping[str, str] | None = None,
        params: Mapping[str, Any] | None = None,
        data: Mapping[str, Any] | None = None,
        json: Any = None,
        retry_on: tuple[int, ...] = (429, 500, 502, 503, 504),
    ) -> httpx.Response:
        delay = self.settings.retry_backoff_seconds
        last_error: Exception | None = None
        for attempt in range(self.settings.max_retries + 1):
            try:
                response = self._client.request(
                    method,
                    url,
                    headers=headers,
                    params=params,
                    data=data,
                    json=json,
                )
                if response.status_code in retry_on and attempt < self.settings.max_retries:
                    time.sleep(delay + random.uniform(0, delay * 0.1))
                    delay *= 2
                    continue
                return response
            except httpx.TimeoutException as exc:
                last_error = exc
                if attempt >= self.settings.max_retries:
                    raise HttpError(f"Timeout calling {url}") from exc
                time.sleep(delay)
                delay *= 2
        raise HttpError(f"Failed calling {url}: {last_error}")

    def get_json(
        self,
        url: str,
        *,
        headers: Mapping[str, str] | None = None,
        params: Mapping[str, Any] | None = None,
    ) -> Any:
        response = self.request("GET", url, headers=headers, params=params)
        if response.status_code >= 400:
            raise HttpError(
                f"GET {url} failed ({response.status_code}): {response.text[:300]}",
                status_code=response.status_code,
            )
        return response.json()
