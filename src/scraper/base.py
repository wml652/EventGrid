from __future__ import annotations

import asyncio
import logging
from abc import ABC, abstractmethod
from dataclasses import dataclass, field

import httpx

from src.scraper.models import RawEvent

log = logging.getLogger("eventgrid.scraper")

USER_AGENT = "EventGrid/1.0 (+https://github.com/wml652/EventGrid; academic ADBMS project)"


@dataclass
class ScrapeResult:
    source: str
    target_domain: str
    events: list[RawEvent] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not self.errors or bool(self.events)


class FetchError(RuntimeError):
    pass


async def fetch(
    client: httpx.AsyncClient,
    url: str,
    retries: int = 3,
    backoff: float = 0.75,
    params: dict[str, object] | None = None,
) -> httpx.Response:
    last: Exception | None = None
    for attempt in range(1, retries + 1):
        try:
            response = await client.get(url, params=params)
            if response.status_code in (429, 500, 502, 503, 504):
                raise FetchError(f"{url} returned {response.status_code}")
            response.raise_for_status()
            return response
        except httpx.HTTPStatusError as exc:
            raise FetchError(f"{url} returned {exc.response.status_code}") from exc
        except (httpx.HTTPError, FetchError) as exc:
            last = exc
            log.warning("fetch %s attempt %s failed: %s", url, attempt, exc)
            if attempt < retries:
                await asyncio.sleep(backoff * 2 ** (attempt - 1))
    raise FetchError(f"{url} failed after {retries} attempts: {last}")


def make_client(timeout: float = 20.0) -> httpx.AsyncClient:
    return httpx.AsyncClient(
        timeout=timeout,
        follow_redirects=True,
        headers={"User-Agent": USER_AGENT, "Accept": "application/json, text/html;q=0.9"},
    )


class Scraper(ABC):
    source: str
    target_domain: str

    async def run(self, client: httpx.AsyncClient) -> ScrapeResult:
        result = ScrapeResult(source=self.source, target_domain=self.target_domain)
        try:
            await self.collect(client, result)
        except Exception as exc:
            log.warning("scraper %s failed: %s", self.source, exc)
            result.errors.append(f"{type(exc).__name__}: {exc}")
        return result

    @abstractmethod
    async def collect(self, client: httpx.AsyncClient, result: ScrapeResult) -> None:
        raise NotImplementedError
