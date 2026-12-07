from __future__ import annotations

import json
from datetime import datetime, timezone

import httpx
from bs4 import BeautifulSoup

from src.db.routing import guess_country
from src.scraper.base import ScrapeResult, Scraper, fetch
from src.scraper.models import RawEvent

SEASON_URL = "https://mlh.io/seasons/{season}/events"
MLH_REGION_HINTS = {"APAC": "APAC_MENA", "MENA": "APAC_MENA"}


def _parse_ts(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def extract_payload(html: str) -> dict:
    soup = BeautifulSoup(html, "html.parser")
    for script in soup.find_all("script", attrs={"type": "application/json"}):
        text = script.string or script.get_text()
        if "upcomingEvents" in text:
            return json.loads(text).get("props", {})
    for script in soup.find_all("script", attrs={"type": "application/ld+json"}):
        try:
            data = json.loads(script.string or "")
        except json.JSONDecodeError:
            continue
        items = data if isinstance(data, list) else [data]
        events = [i for i in items if isinstance(i, dict) and i.get("@type") in ("Event", "Hackathon")]
        if events:
            return {"ldEvents": events}
    return {}


class MLHScraper(Scraper):
    source = "mlh"
    target_domain = "mlh.io"

    def __init__(self, seasons: tuple[int, ...] = (2026, 2027)) -> None:
        self.seasons = seasons

    async def collect(self, client: httpx.AsyncClient, result: ScrapeResult) -> None:
        for season in self.seasons:
            try:
                response = await fetch(client, SEASON_URL.format(season=season))
            except Exception as exc:
                result.errors.append(f"season {season}: {exc}")
                continue
            payload = extract_payload(response.text)
            for item in (payload.get("upcomingEvents") or []) + (payload.get("pastEvents") or []):
                event = self.to_event(item)
                if event is not None:
                    result.events.append(event)
            for item in payload.get("ldEvents") or []:
                event = self.from_ld(item)
                if event is not None:
                    result.events.append(event)

    @staticmethod
    def to_event(item: dict) -> RawEvent | None:
        start = _parse_ts(item.get("startsAt"))
        name = item.get("name")
        if start is None or not name:
            return None
        location = item.get("location") or ""
        online = item.get("formatType") == "digital"
        country = guess_country(location)
        hint = MLH_REGION_HINTS.get((item.get("region") or "").upper())
        website = item.get("websiteUrl") or ""
        return RawEvent(
            title=name,
            start_at=start,
            end_at=_parse_ts(item.get("endsAt")),
            event_type="hackathon",
            platform_code="mlh",
            source_url=website or f"https://www.mlh.com{item.get('url', '')}",
            host_domain=website or "mlh.io",
            organizer=name,
            country=None if online else country,
            city="Online" if online else location[:120] or None,
            is_online=online,
            region_hint=hint,
            tags=["hackathon", "mlh", "students"],
            extra_attributes={
                "source": "mlh",
                "mlh_id": item.get("id"),
                "mlh_region": item.get("region"),
                "format": item.get("formatLabel"),
                "location_text": location,
            },
        )

    @staticmethod
    def from_ld(item: dict) -> RawEvent | None:
        start = _parse_ts(item.get("startDate"))
        name = item.get("name")
        if start is None or not name:
            return None
        location = item.get("location") or {}
        address = location.get("address") if isinstance(location, dict) else None
        country = address.get("addressCountry") if isinstance(address, dict) else None
        url = item.get("url") or ""
        return RawEvent(
            title=name,
            start_at=start,
            end_at=_parse_ts(item.get("endDate")),
            event_type="hackathon",
            platform_code="mlh",
            source_url=url,
            host_domain=url or "mlh.io",
            organizer=name,
            country=country if isinstance(country, str) else None,
            tags=["hackathon", "mlh"],
            extra_attributes={"source": "mlh"},
        )
