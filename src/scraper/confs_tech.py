from __future__ import annotations

from datetime import date, datetime, time, timezone

import httpx

from src.scraper.base import ScrapeResult, Scraper, fetch
from src.scraper.models import RawEvent

DATA_URL = "https://raw.githubusercontent.com/tech-conferences/conference-data/main/conferences/{year}/{topic}.json"
DEFAULT_TOPICS = (
    "general", "javascript", "python", "data", "devops", "security", "rust", "golang",
    "android", "ios", "ux", "cpp", "java", "kotlin", "php", "ruby", "dotnet", "elixir",
)


def _day(value: str | None) -> date | None:
    if not value:
        return None
    try:
        return date.fromisoformat(value[:10])
    except ValueError:
        return None


class ConfsTechScraper(Scraper):
    source = "confs_tech"
    target_domain = "raw.githubusercontent.com"

    def __init__(self, years: tuple[int, ...] = (2026, 2027), topics: tuple[str, ...] = DEFAULT_TOPICS) -> None:
        self.years = years
        self.topics = topics

    async def collect(self, client: httpx.AsyncClient, result: ScrapeResult) -> None:
        for year in self.years:
            for topic in self.topics:
                try:
                    response = await fetch(client, DATA_URL.format(year=year, topic=topic), retries=2)
                except Exception as exc:
                    if "404" not in str(exc):
                        result.errors.append(f"{year}/{topic}: {exc}")
                    continue
                for item in response.json():
                    event = self.to_event(item, topic)
                    if event is not None:
                        result.events.append(event)

    @staticmethod
    def to_event(item: dict, topic: str) -> RawEvent | None:
        start = _day(item.get("startDate"))
        name = item.get("name")
        if start is None or not name:
            return None
        end = _day(item.get("endDate")) or start
        url = item.get("url") or ""
        online = bool(item.get("online")) and not item.get("city")
        return RawEvent(
            title=name,
            start_at=datetime.combine(start, time(9, 0), tzinfo=timezone.utc),
            end_at=datetime.combine(end, time(18, 0), tzinfo=timezone.utc),
            event_type="conference",
            platform_code="confs_tech",
            source_url=url,
            host_domain=url or "confs.tech",
            organizer=name,
            country=item.get("country"),
            city="Online" if online else item.get("city"),
            is_online=online,
            tags=["conference", topic],
            extra_attributes={
                "source": "confs_tech",
                "topic": topic,
                "hybrid": bool(item.get("online")) and bool(item.get("city")),
                "cfp_url": item.get("cfpUrl"),
                "cfp_end": item.get("cfpEndDate"),
                "locales": item.get("locales"),
            },
        )
