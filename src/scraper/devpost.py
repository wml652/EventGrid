from __future__ import annotations

import re
from datetime import date, datetime, time, timezone

import httpx
from bs4 import BeautifulSoup

from src.db.routing import guess_country
from src.scraper.base import ScrapeResult, Scraper, fetch
from src.scraper.models import RawEvent

API_URL = "https://devpost.com/api/hackathons"

_MONTHS = {m: i for i, m in enumerate(("jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"), 1)}
_PART = re.compile(r"^(?:(?P<mon>[A-Za-z]{3})[a-z]*\s+)?(?P<day>\d{1,2})(?:,\s*(?P<year>\d{4}))?$")


def parse_period(text: str | None) -> tuple[date, date] | None:
    if not text:
        return None
    pieces = [p.strip() for p in re.split(r"\s+[-–]\s+", text.strip()) if p.strip()]
    if not pieces or len(pieces) > 2:
        return None
    parsed = [_PART.match(p) for p in pieces]
    if any(m is None for m in parsed):
        return None
    end_m = parsed[-1]
    start_m = parsed[0]
    year = end_m["year"] or start_m["year"]
    if year is None:
        return None
    end_mon = end_m["mon"] or start_m["mon"]
    start_mon = start_m["mon"]
    if start_mon is None or end_mon is None:
        return None
    end_year = int(year)
    start_year = int(start_m["year"]) if start_m["year"] else end_year
    end = date(end_year, _MONTHS[end_mon.lower()], int(end_m["day"]))
    start = date(start_year, _MONTHS[start_mon.lower()], int(start_m["day"]))
    if start > end:
        start = start.replace(year=start.year - 1)
    return start, end


def _prize(value: str | None) -> int:
    if not value:
        return 0
    digits = re.sub(r"[^0-9]", "", BeautifulSoup(value, "html.parser").get_text())
    return int(digits) if digits else 0


class DevpostScraper(Scraper):
    source = "devpost"
    target_domain = "devpost.com"

    def __init__(self, pages: int = 5) -> None:
        self.pages = pages

    async def collect(self, client: httpx.AsyncClient, result: ScrapeResult) -> None:
        for page in range(1, self.pages + 1):
            response = await fetch(client, API_URL, params={"page": page, "status[]": "upcoming"})
            items = response.json().get("hackathons", [])
            if not items:
                break
            for item in items:
                event = self.to_event(item)
                if event is not None:
                    result.events.append(event)

    @staticmethod
    def to_event(item: dict) -> RawEvent | None:
        period = parse_period(item.get("submission_period_dates"))
        title = item.get("title")
        if period is None or not title:
            return None
        start, end = period
        location = (item.get("displayed_location") or {}).get("location") or ""
        online = location.strip().lower() == "online"
        url = item.get("url") or ""
        themes = [t.get("name", "") for t in item.get("themes") or []]
        return RawEvent(
            title=title,
            start_at=datetime.combine(start, time(0, 0), tzinfo=timezone.utc),
            end_at=datetime.combine(end, time(23, 59), tzinfo=timezone.utc),
            event_type="hackathon",
            platform_code="devpost",
            source_url=url,
            host_domain=url or "devpost.com",
            organizer=item.get("organization_name"),
            country=None if online else guess_country(location),
            city="Online" if online else location[:120] or None,
            is_online=online,
            tags=["hackathon", *themes],
            extra_attributes={
                "source": "devpost",
                "devpost_id": item.get("id"),
                "prize_usd": _prize(item.get("prize_amount")),
                "registrations": item.get("registrations_count"),
                "location_text": location,
            },
        )
