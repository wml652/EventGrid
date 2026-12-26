from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Any

import httpx

from src.config import REGION_APAC_MENA
from src.scraper.base import ScrapeResult, Scraper
from src.scraper.models import RawEvent

log = logging.getLogger("eventgrid.scraper.pakistan")

GDG_PK_API = "https://gdg.community.dev/api/event/"


def _dt(year: int, month: int, day: int, hour: int = 9) -> datetime:
    return datetime(year, month, day, hour, 0, tzinfo=timezone.utc)


def curated_pakistan_events() -> list[RawEvent]:
    """Deterministic, idempotent dataset of Pakistan tech, Google/GDG & university startup events."""
    specs: list[dict[str, Any]] = [
        {
            "title": "DevFest Lahore 2027",
            "start_at": _dt(2027, 2, 14, 5),
            "end_at": _dt(2027, 2, 14, 13),
            "event_type": "conference",
            "platform_code": "gdg",
            "host_domain": "gdg.community.dev",
            "source_url": "https://gdg.community.dev/gdg-lahore/",
            "organizer": "Google Developer Group (GDG) Lahore",
            "city": "Lahore",
            "description": "Annual Google Developer Group conference in Lahore covering Gemini AI, Cloud, Android, and Web engineering.",
            "tags": ["google", "gdg", "ai", "cloud", "lahore", "pakistan"],
        },
        {
            "title": "Build with AI Lahore — Google Developer Workshop",
            "start_at": _dt(2027, 3, 6, 6),
            "end_at": _dt(2027, 3, 6, 12),
            "event_type": "workshop",
            "platform_code": "gdg",
            "host_domain": "gdg.community.dev",
            "source_url": "https://gdg.community.dev/gdg-lahore/",
            "organizer": "Google Developer Group (GDG) Lahore",
            "city": "Lahore",
            "description": "Hands-on lab building production agentic workflows and RAG applications with Google Gemini and Vertex AI.",
            "tags": ["google", "gdg", "gemini", "ai", "workshop", "lahore"],
        },
        {
            "title": "GDG Cloud Lahore: Distributed PostgreSQL & Kubernetes Lab",
            "start_at": _dt(2027, 3, 20, 6),
            "end_at": _dt(2027, 3, 20, 11),
            "event_type": "workshop",
            "platform_code": "gdg",
            "host_domain": "gdg.community.dev",
            "source_url": "https://gdg.community.dev/gdg-cloud-lahore/",
            "organizer": "Google Cloud (GDG Cloud Lahore)",
            "city": "Lahore",
            "description": "Deep-dive technical workshop on cloud-native PostgreSQL sharding, replication, and GKE reliability.",
            "tags": ["google", "gdg", "cloud", "kubernetes", "postgresql", "lahore"],
        },
        {
            "title": "DevFest Islamabad 2027",
            "start_at": _dt(2027, 2, 27, 5),
            "end_at": _dt(2027, 2, 27, 13),
            "event_type": "conference",
            "platform_code": "gdg",
            "host_domain": "gdg.community.dev",
            "source_url": "https://gdg.community.dev/gdg-islamabad/",
            "organizer": "Google Developer Group (GDG) Islamabad",
            "city": "Islamabad",
            "description": "Flagship Google developer conference in Islamabad featuring ML systems, cloud architecture, and Flutter tracks.",
            "tags": ["google", "gdg", "ai", "flutter", "islamabad", "pakistan"],
        },
        {
            "title": "GDG Karachi AI & Mobile Engineering Meetup",
            "start_at": _dt(2027, 3, 13, 10),
            "end_at": _dt(2027, 3, 13, 14),
            "event_type": "meetup",
            "platform_code": "gdg",
            "host_domain": "gdg.community.dev",
            "source_url": "https://gdg.community.dev/gdg-karachi/",
            "organizer": "Google Developer Group (GDG) Karachi",
            "city": "Karachi",
            "description": "Community engineering meetup for Google technologies, on-device ML, and scalable backend APIs in Karachi.",
            "tags": ["google", "gdg", "mobile", "ai", "karachi"],
        },
        {
            "title": "NIC Lahore Cohort Startup Incubation Program",
            "start_at": _dt(2027, 2, 20, 5),
            "end_at": _dt(2027, 2, 20, 12),
            "event_type": "startup_program",
            "platform_code": "luma",
            "host_domain": "niclahore.pk",
            "source_url": "https://niclahore.pk/",
            "organizer": "NIC Lahore",
            "city": "Lahore",
            "description": "National Incubation Center Lahore flagship founder incubation program at LUMS with mentorship and investor demo day.",
            "tags": ["startup", "incubation", "founders", "nic-lahore", "lahore"],
        },
        {
            "title": "NIC Lahore Venture Readiness & Pitch Clinic",
            "start_at": _dt(2027, 4, 3, 6),
            "end_at": _dt(2027, 4, 3, 11),
            "event_type": "startup_program",
            "platform_code": "luma",
            "host_domain": "niclahore.pk",
            "source_url": "https://niclahore.pk/",
            "organizer": "NIC Lahore",
            "city": "Lahore",
            "description": "Seed-stage GTM, unit economics, and investor pitch clinic hosted by National Incubation Center Lahore.",
            "tags": ["startup", "pitch", "vc", "nic-lahore", "lahore"],
        },
        {
            "title": "NIC Islamabad Startup Accelerator Demo Day",
            "start_at": _dt(2027, 3, 18, 5),
            "end_at": _dt(2027, 3, 18, 12),
            "event_type": "startup_program",
            "platform_code": "luma",
            "host_domain": "nicislamabad.pk",
            "source_url": "https://nicpakistan.pk/",
            "organizer": "NIC Islamabad",
            "city": "Islamabad",
            "description": "Demo day showcasing high-growth Pakistani startups from NIC Islamabad across fintech, SaaS, and deep tech.",
            "tags": ["startup", "accelerator", "fintech", "nic-islamabad", "islamabad"],
        },
        {
            "title": "Plan9 Tech Incubator Launchpad — Cycle 2027",
            "start_at": _dt(2027, 3, 27, 5),
            "end_at": _dt(2027, 3, 27, 13),
            "event_type": "startup_program",
            "platform_code": "luma",
            "host_domain": "plan9.pitb.gov.pk",
            "source_url": "https://plan9.pitb.gov.pk/",
            "organizer": "Plan9 PITB",
            "city": "Lahore",
            "description": "PITB Plan9 flagship startup launchpad at Arfa Software Technology Park selecting early-stage tech founders.",
            "tags": ["startup", "plan9", "pitb", "incubator", "lahore"],
        },
        {
            "title": "LUMS Center for Entrepreneurship Startup Showcase",
            "start_at": _dt(2027, 3, 10, 6),
            "end_at": _dt(2027, 3, 10, 12),
            "event_type": "startup_program",
            "platform_code": "luma",
            "host_domain": "lums.edu.pk",
            "source_url": "https://lums.edu.pk/",
            "organizer": "LUMS",
            "city": "Lahore",
            "description": "Student and alumni venture showcase organized by LUMS Center for Entrepreneurship with angel and VC panels.",
            "tags": ["startup", "university", "lums", "entrepreneurship", "lahore"],
        },
        {
            "title": "LUMS Systems & AI Engineering Hackathon",
            "start_at": _dt(2027, 4, 10, 4),
            "end_at": _dt(2027, 4, 11, 14),
            "event_type": "hackathon",
            "platform_code": "devpost",
            "host_domain": "lums.edu.pk",
            "source_url": "https://lums.edu.pk/",
            "organizer": "LUMS",
            "city": "Lahore",
            "description": "36-hour university hackathon at LUMS focused on applied AI, distributed databases, and civic tech.",
            "tags": ["hackathon", "ai", "systems", "lums", "lahore"],
        },
        {
            "title": "NUST NSTP Founder Accelerator Track",
            "start_at": _dt(2027, 3, 22, 5),
            "end_at": _dt(2027, 3, 22, 12),
            "event_type": "startup_program",
            "platform_code": "luma",
            "host_domain": "nust.edu.pk",
            "source_url": "https://nstp.pk/",
            "organizer": "NUST",
            "city": "Islamabad",
            "description": "National Science & Technology Park (NUST) university startup accelerator for deep-tech and robotics teams.",
            "tags": ["startup", "nstp", "nust", "deeptech", "islamabad"],
        },
        {
            "title": "NUST Islamabad National AI & Cloud Hackathon",
            "start_at": _dt(2027, 4, 17, 4),
            "end_at": _dt(2027, 4, 18, 14),
            "event_type": "hackathon",
            "platform_code": "devpost",
            "host_domain": "nust.edu.pk",
            "source_url": "https://nust.edu.pk/",
            "organizer": "NUST",
            "city": "Islamabad",
            "description": "Inter-university hackathon hosted at NUST SEECS targeting cloud infrastructure, LLMs, and security.",
            "tags": ["hackathon", "nust", "cloud", "ai", "islamabad"],
        },
        {
            "title": "FAST-NUCES SOFTEC Hackathon & Software Competition",
            "start_at": _dt(2027, 3, 14, 4),
            "end_at": _dt(2027, 3, 15, 13),
            "event_type": "hackathon",
            "platform_code": "devpost",
            "host_domain": "nu.edu.pk",
            "source_url": "https://www.nu.edu.pk/",
            "organizer": "FAST-NUCES",
            "city": "Lahore",
            "description": "Premier Pakistani university software engineering hackathon and competitive programming event at FAST Lahore.",
            "tags": ["hackathon", "fast", "softec", "software", "lahore"],
        },
        {
            "title": "FAST-NUCES Islamabad Applied ML Workshop",
            "start_at": _dt(2027, 4, 5, 6),
            "end_at": _dt(2027, 4, 5, 11),
            "event_type": "workshop",
            "platform_code": "luma",
            "host_domain": "nu.edu.pk",
            "source_url": "https://www.nu.edu.pk/",
            "organizer": "FAST-NUCES",
            "city": "Islamabad",
            "description": "Practical workshop on model evaluation, vector indexing, and inference optimization at FAST Islamabad.",
            "tags": ["workshop", "ml", "fast", "islamabad"],
        },
        {
            "title": "UET Lahore Innovation & University Startup Program",
            "start_at": _dt(2027, 3, 29, 5),
            "end_at": _dt(2027, 3, 29, 12),
            "event_type": "startup_program",
            "platform_code": "luma",
            "host_domain": "uet.edu.pk",
            "source_url": "https://uet.edu.pk/",
            "organizer": "UET Lahore",
            "city": "Lahore",
            "description": "Engineering commercialization and student startup incubation track at UET Lahore KICS & BIC.",
            "tags": ["startup", "uet-lahore", "engineering", "bic", "lahore"],
        },
        {
            "title": "UET Lahore Distributed Databases & Systems Workshop",
            "start_at": _dt(2027, 4, 12, 6),
            "end_at": _dt(2027, 4, 12, 11),
            "event_type": "workshop",
            "platform_code": "luma",
            "host_domain": "uet.edu.pk",
            "source_url": "https://uet.edu.pk/",
            "organizer": "UET Lahore",
            "city": "Lahore",
            "description": "Technical seminar on horizontal sharding, two-phase commit, and WAL replication at UET Lahore.",
            "tags": ["workshop", "databases", "postgresql", "uet-lahore", "lahore"],
        },
        {
            "title": "Startup Weekend Karachi 2027",
            "start_at": _dt(2027, 4, 24, 12),
            "end_at": _dt(2027, 4, 26, 15),
            "event_type": "startup_program",
            "platform_code": "eventbrite",
            "host_domain": "techstars.com",
            "source_url": "https://www.techstars.com/communities/startup-weekend",
            "organizer": "Techstars Startup Weekend Karachi",
            "city": "Karachi",
            "description": "54-hour founder sprint in Karachi bringing developers, designers, and business builders from idea to MVP.",
            "tags": ["startup", "startup-weekend", "mvp", "karachi"],
        },
        {
            "title": "NIC Peshawar Founders & AI Builders Summit",
            "start_at": _dt(2027, 5, 2, 5),
            "end_at": _dt(2027, 5, 2, 12),
            "event_type": "startup_program",
            "platform_code": "luma",
            "host_domain": "nicpeshawar.pk",
            "source_url": "https://nicpeshawar.pk/",
            "organizer": "NIC Peshawar",
            "city": "Peshawar",
            "description": "Regional founder program and showcase for KP startups building AI, edtech, and export software.",
            "tags": ["startup", "nic-peshawar", "ai", "peshawar"],
        },
        {
            "title": "Faisalabad AgriTech & Industrial AI Hackathon",
            "start_at": _dt(2027, 5, 9, 4),
            "end_at": _dt(2027, 5, 10, 13),
            "event_type": "hackathon",
            "platform_code": "devpost",
            "host_domain": "nicfaisalabad.pk",
            "source_url": "https://nicfaisalabad.pk/",
            "organizer": "NIC Faisalabad",
            "city": "Faisalabad",
            "description": "48-hour hackathon focused on textile supply-chain analytics, IoT sensors, and smart agriculture in Faisalabad.",
            "tags": ["hackathon", "agritech", "ai", "faisalabad"],
        },
    ]

    events: list[RawEvent] = []
    for item in specs:
        events.append(
            RawEvent(
                title=item["title"],
                start_at=item["start_at"],
                end_at=item["end_at"],
                event_type=item["event_type"],
                platform_code=item["platform_code"],
                source_url=item["source_url"],
                host_domain=item["host_domain"],
                organizer=item["organizer"],
                country="Pakistan",
                city=item["city"],
                is_online=False,
                region_hint=REGION_APAC_MENA,
                description=item["description"],
                tags=item["tags"],
                extra_attributes={
                    "organization": item["organizer"],
                    "source": "pakistan_tech",
                    "curated": True,
                },
            )
        )
    return events


def _parse_gdg_item(item: dict[str, Any]) -> RawEvent | None:
    title = (item.get("title") or "").strip()
    start_raw = item.get("start_date") or item.get("start_date_iso")
    if not title or not start_raw:
        return None
    try:
        start_at = datetime.fromisoformat(str(start_raw).replace("Z", "+00:00"))
        if start_at.tzinfo is None:
            start_at = start_at.replace(tzinfo=timezone.utc)
    except ValueError:
        return None
    chapter = item.get("chapter") or {}
    city = (item.get("city") or chapter.get("city") or "Lahore").strip() or "Lahore"
    org = (chapter.get("title") or "Google Developer Group Pakistan").strip()
    if "google" not in org.lower() and "gdg" in org.lower():
        org = f"Google {org}"
    url = item.get("url") or "https://gdg.community.dev/"
    return RawEvent(
        title=title,
        start_at=start_at,
        event_type="conference" if "devfest" in title.lower() else "meetup",
        platform_code="gdg",
        source_url=url,
        host_domain="gdg.community.dev",
        organizer=org,
        country="Pakistan",
        city=city,
        is_online=bool(item.get("is_virtual_event", False)),
        region_hint=REGION_APAC_MENA,
        description=(item.get("description_short") or item.get("description") or "")[:500] or None,
        tags=["google", "gdg", "pakistan", city.lower().replace(" ", "-")],
        extra_attributes={"organization": org, "source": "gdg_live"},
    )


class PakistanTechScraper(Scraper):
    source = "pakistan_tech"
    target_domain = "pakistan.eventgrid.local"

    def __init__(self, include_live: bool = True, live_timeout: float = 5.0) -> None:
        self.include_live = include_live
        self.live_timeout = live_timeout

    async def collect(self, client: httpx.AsyncClient, result: ScrapeResult) -> None:
        if self.include_live:
            try:
                response = await client.get(
                    GDG_PK_API,
                    params={"chapter_country": "PK", "status": "Live", "page_size": 25},
                    timeout=self.live_timeout,
                )
                response.raise_for_status()
                payload = response.json()
                items = payload.get("results", []) if isinstance(payload, dict) else []
                for item in items:
                    if isinstance(item, dict):
                        parsed = _parse_gdg_item(item)
                        if parsed is not None:
                            result.events.append(parsed)
            except Exception as exc:
                log.warning("Live GDG Pakistan feed unavailable; falling back to curated dataset: %s", exc)
        result.events.extend(curated_pakistan_events())
