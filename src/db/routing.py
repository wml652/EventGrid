from __future__ import annotations

import re

from src.config import REGION_APAC_MENA, REGION_INTL, SHARD_FOR_REGION

APAC_MENA_COUNTRIES = frozenset(
    c.lower()
    for c in (
        "Pakistan", "India", "Bangladesh", "Sri Lanka", "Nepal", "Bhutan", "Maldives", "Afghanistan",
        "China", "Hong Kong", "Taiwan", "Japan", "South Korea", "Korea", "Mongolia",
        "Singapore", "Malaysia", "Indonesia", "Philippines", "Vietnam", "Thailand", "Cambodia",
        "Laos", "Myanmar", "Brunei", "Australia", "New Zealand", "Fiji", "Papua New Guinea",
        "United Arab Emirates", "UAE", "Saudi Arabia", "Qatar", "Bahrain", "Kuwait", "Oman",
        "Egypt", "Jordan", "Lebanon", "Morocco", "Tunisia", "Algeria", "Libya", "Iraq", "Iran",
        "Israel", "Palestine", "Syria", "Yemen", "Turkey", "Türkiye", "Kazakhstan", "Uzbekistan",
    )
)

COUNTRY_ALIASES = {
    "usa": "United States",
    "us": "United States",
    "u.s.": "United States",
    "u.s.a": "United States",
    "u.s.a.": "United States",
    "united states of america": "United States",
    "uk": "United Kingdom",
    "u.k.": "United Kingdom",
    "england": "United Kingdom",
    "uae": "United Arab Emirates",
    "ksa": "Saudi Arabia",
    "republic of korea": "South Korea",
    "korea": "South Korea",
}


def normalize_country(country: str | None) -> str | None:
    if not country:
        return None
    cleaned = country.strip().strip(".,")
    if not cleaned:
        return None
    return COUNTRY_ALIASES.get(cleaned.lower(), cleaned)


def classify_region(country: str | None, is_online: bool = False, region_hint: str | None = None) -> str:
    normalized = normalize_country(country)
    if normalized and normalized.lower() in APAC_MENA_COUNTRIES:
        return REGION_APAC_MENA
    if not normalized and not is_online and region_hint == REGION_APAC_MENA:
        return REGION_APAC_MENA
    return REGION_INTL


def guess_country(text: str | None) -> str | None:
    if not text:
        return None
    parts = [p.strip() for p in text.replace("+", ",").split(",") if p.strip()]
    for part in reversed(parts):
        normalized = normalize_country(part)
        if normalized and (normalized.lower() in APAC_MENA_COUNTRIES or normalized in COUNTRY_ALIASES.values()):
            return normalized
    lowered = text.lower()
    for country in sorted(APAC_MENA_COUNTRIES, key=len, reverse=True):
        if len(country) > 3 and re.search(rf"\b{re.escape(country)}\b", lowered):
            return normalize_country(country.title())
    return None


PAKISTAN_CITIES = frozenset(
    c.lower()
    for c in (
        "Lahore", "Karachi", "Islamabad", "Rawalpindi", "Faisalabad",
        "Peshawar", "Multan", "Quetta", "Sialkot", "Gujranwala", "Hyderabad", "Bahawalpur",
    )
)


def infer_region_for_filter(
    region_group: str | None = None,
    country: str | None = None,
    city: str | None = None,
) -> str | None:
    if region_group:
        return region_group
    normalized_country = normalize_country(country)
    if normalized_country and normalized_country.lower() in APAC_MENA_COUNTRIES:
        return REGION_APAC_MENA
    if city and city.strip().lower() in PAKISTAN_CITIES:
        return REGION_APAC_MENA
    return None


def shard_for_region(region_group: str) -> str:
    try:
        return SHARD_FOR_REGION[region_group]
    except KeyError as exc:
        raise ValueError(f"unknown region_group {region_group!r}") from exc
