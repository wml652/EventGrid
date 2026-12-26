from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any

from pydantic import BaseModel, Field, field_validator

from src.db.routing import classify_region, normalize_country
from src.scraper.fingerprint import event_id_for, fingerprint, host_domain, normalize_title, org_id_for

EVENT_TYPES = (
    "hackathon", "conference", "meetup", "workshop", "summit", "bootcamp", "webinar", "datathon", "startup_program"
)


class RawEvent(BaseModel):
    title: str
    start_at: datetime
    end_at: datetime | None = None
    event_type: str = "conference"
    platform_code: str
    source_url: str | None = None
    host_domain: str
    organizer: str | None = None
    country: str | None = None
    city: str | None = None
    is_online: bool = False
    region_hint: str | None = None
    description: str | None = None
    tags: list[str] = Field(default_factory=list)
    extra_attributes: dict[str, Any] = Field(default_factory=dict)

    @field_validator("title")
    @classmethod
    def _strip_title(cls, value: str) -> str:
        cleaned = " ".join(value.split())
        if not cleaned:
            raise ValueError("empty title")
        return cleaned

    @field_validator("event_type")
    @classmethod
    def _event_type(cls, value: str) -> str:
        lowered = value.lower()
        return lowered if lowered in EVENT_TYPES else "conference"

    @field_validator("tags")
    @classmethod
    def _tags(cls, value: list[str]) -> list[str]:
        seen: list[str] = []
        for tag in value:
            norm = "-".join(tag.lower().split())[:48]
            if norm and norm not in seen:
                seen.append(norm)
        return seen


class CanonicalEvent(BaseModel):
    event_id: uuid.UUID
    region_group: str
    fingerprint_hash: str
    title: str
    normalized_title: str
    description: str | None
    event_type: str
    platform_code: str
    org_id: uuid.UUID
    org_name: str
    host_domain: str
    source_url: str | None
    country: str | None
    city: str | None
    is_online: bool
    start_at: datetime
    end_at: datetime | None
    extra_attributes: dict[str, Any]
    tags: list[str]


def canonicalize(raw: RawEvent) -> CanonicalEvent:
    domain = host_domain(raw.host_domain)
    country = normalize_country(raw.country)
    digest = fingerprint(raw.title, raw.start_at, domain)
    return CanonicalEvent(
        event_id=event_id_for(digest),
        region_group=classify_region(country, raw.is_online, raw.region_hint),
        fingerprint_hash=digest,
        title=raw.title,
        normalized_title=normalize_title(raw.title),
        description=raw.description,
        event_type=raw.event_type,
        platform_code=raw.platform_code,
        org_id=org_id_for(domain),
        org_name=raw.organizer or domain,
        host_domain=domain,
        source_url=raw.source_url,
        country=country,
        city=raw.city,
        is_online=raw.is_online,
        start_at=raw.start_at,
        end_at=raw.end_at,
        extra_attributes=raw.extra_attributes,
        tags=raw.tags,
    )
