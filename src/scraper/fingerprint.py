from __future__ import annotations

import hashlib
import re
import unicodedata
import uuid
from datetime import date, datetime
from urllib.parse import urlparse

EVENT_NAMESPACE = uuid.UUID("6f1d3c52-8a0e-4b7a-9d2f-1c5e7a9b3d40")
ORG_NAMESPACE = uuid.UUID("0b9e6a2c-3f41-4d8e-a7c5-2e1f9d0b6c83")

_NON_ALNUM = re.compile(r"[^a-z0-9]+")


def normalize_title(title: str) -> str:
    decomposed = unicodedata.normalize("NFKD", title)
    ascii_only = decomposed.encode("ascii", "ignore").decode("ascii").lower()
    return _NON_ALNUM.sub(" ", ascii_only).strip()


def host_domain(value: str | None) -> str:
    if not value:
        return "unknown"
    candidate = value if "://" in value else f"https://{value}"
    host = (urlparse(candidate).hostname or "unknown").lower()
    return host[4:] if host.startswith("www.") else host


def canonical_key(title: str, start: date | datetime, domain: str) -> str:
    day = start.date() if isinstance(start, datetime) else start
    return f"{normalize_title(title)}|{day.isoformat()}|{host_domain(domain)}"


def fingerprint(title: str, start: date | datetime, domain: str) -> str:
    return hashlib.sha256(canonical_key(title, start, domain).encode("utf-8")).hexdigest()


def event_id_for(fingerprint_hash: str) -> uuid.UUID:
    return uuid.uuid5(EVENT_NAMESPACE, fingerprint_hash)


def org_id_for(domain: str) -> uuid.UUID:
    return uuid.uuid5(ORG_NAMESPACE, host_domain(domain))
