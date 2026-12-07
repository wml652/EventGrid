from __future__ import annotations

import random
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Iterator

from src.scraper.models import RawEvent

APAC_MENA_CITIES = (
    ("Lahore", "Pakistan"), ("Karachi", "Pakistan"), ("Islamabad", "Pakistan"), ("Bengaluru", "India"),
    ("Mumbai", "India"), ("Delhi", "India"), ("Hyderabad", "India"), ("Pune", "India"), ("Dhaka", "Bangladesh"),
    ("Colombo", "Sri Lanka"), ("Kathmandu", "Nepal"), ("Singapore", "Singapore"), ("Kuala Lumpur", "Malaysia"),
    ("Jakarta", "Indonesia"), ("Manila", "Philippines"), ("Ho Chi Minh City", "Vietnam"), ("Bangkok", "Thailand"),
    ("Tokyo", "Japan"), ("Osaka", "Japan"), ("Seoul", "South Korea"), ("Shanghai", "China"), ("Shenzhen", "China"),
    ("Hong Kong", "Hong Kong"), ("Taipei", "Taiwan"), ("Sydney", "Australia"), ("Melbourne", "Australia"),
    ("Auckland", "New Zealand"), ("Dubai", "United Arab Emirates"), ("Abu Dhabi", "United Arab Emirates"),
    ("Riyadh", "Saudi Arabia"), ("Jeddah", "Saudi Arabia"), ("Doha", "Qatar"), ("Manama", "Bahrain"),
    ("Kuwait City", "Kuwait"), ("Muscat", "Oman"), ("Cairo", "Egypt"), ("Amman", "Jordan"), ("Beirut", "Lebanon"),
    ("Casablanca", "Morocco"), ("Tunis", "Tunisia"), ("Istanbul", "Turkey"),
)

INTL_CITIES = (
    ("San Francisco", "United States"), ("New York", "United States"), ("Seattle", "United States"),
    ("Austin", "United States"), ("Boston", "United States"), ("Chicago", "United States"),
    ("Toronto", "Canada"), ("Vancouver", "Canada"), ("Montreal", "Canada"), ("Mexico City", "Mexico"),
    ("Sao Paulo", "Brazil"), ("Buenos Aires", "Argentina"), ("Bogota", "Colombia"), ("Santiago", "Chile"),
    ("London", "United Kingdom"), ("Manchester", "United Kingdom"), ("Dublin", "Ireland"), ("Paris", "France"),
    ("Berlin", "Germany"), ("Munich", "Germany"), ("Amsterdam", "Netherlands"), ("Brussels", "Belgium"),
    ("Zurich", "Switzerland"), ("Vienna", "Austria"), ("Stockholm", "Sweden"), ("Oslo", "Norway"),
    ("Copenhagen", "Denmark"), ("Helsinki", "Finland"), ("Warsaw", "Poland"), ("Prague", "Czech Republic"),
    ("Lisbon", "Portugal"), ("Madrid", "Spain"), ("Barcelona", "Spain"), ("Milan", "Italy"), ("Athens", "Greece"),
    ("Lagos", "Nigeria"), ("Nairobi", "Kenya"), ("Cape Town", "South Africa"), ("Accra", "Ghana"),
    ("Kigali", "Rwanda"),
)

BRANDS = (
    "Nebula", "Quantum", "Vertex", "Aurora", "Catalyst", "Helix", "Nimbus", "Orbit", "Pulse", "Zenith",
    "Lumen", "Cipher", "Atlas", "Beacon", "Cobalt", "Delta", "Ember", "Fusion", "Granite", "Horizon",
    "Ionic", "Juniper", "Kinetic", "Lattice", "Meridian", "Nova", "Onyx", "Prism", "Quasar", "Radiant",
    "Summit", "Tensor", "Umbra", "Vector", "Wavelength", "Xenon", "Yonder", "Zephyr", "Apex", "Binary",
    "Circuit", "Dynamo", "Echo", "Flux", "Gradient", "Hyperion", "Inertia", "Jetstream", "Kernel", "Lambda",
    "Monolith", "Nexus", "Oasis", "Paragon", "Relay", "Sentinel", "Titan", "Uplink", "Voyager", "Warp",
)

TOPICS = (
    ("AI", "ai"), ("Machine Learning", "machine-learning"), ("Rust", "rust"), ("Python", "python"),
    ("JavaScript", "javascript"), ("TypeScript", "typescript"), ("Go", "golang"), ("Kotlin", "kotlin"),
    ("Cloud Native", "cloud-native"), ("Kubernetes", "kubernetes"), ("DevOps", "devops"), ("Security", "security"),
    ("Blockchain", "blockchain"), ("Web3", "web3"), ("Data Engineering", "data-engineering"),
    ("PostgreSQL", "postgresql"), ("Databases", "databases"), ("Mobile", "mobile"), ("Flutter", "flutter"),
    ("React", "react"), ("Frontend", "frontend"), ("GameDev", "gamedev"), ("Robotics", "robotics"),
    ("IoT", "iot"), ("Quantum Computing", "quantum-computing"), ("Fintech", "fintech"), ("HealthTech", "healthtech"),
    ("Climate Tech", "climate-tech"), ("Open Source", "open-source"), ("LLM", "llm"), ("Computer Vision", "computer-vision"),
    ("Edge Computing", "edge-computing"), ("SRE", "sre"), ("Product Design", "design"), ("AR VR", "ar-vr"),
    ("Embedded Systems", "embedded"), ("Serverless", "serverless"), ("GraphQL", "graphql"), ("Big Data", "big-data"),
    ("EdTech", "edtech"),
)

KINDS = (
    ("hackathon", "Hackathon", 0.32),
    ("conference", "Conference", 0.2),
    ("meetup", "Meetup", 0.18),
    ("workshop", "Workshop", 0.1),
    ("summit", "Summit", 0.08),
    ("bootcamp", "Bootcamp", 0.05),
    ("datathon", "Datathon", 0.04),
    ("webinar", "Webinar", 0.03),
)

PLATFORMS = (
    ("devpost", "devpost.com"), ("mlh", "mlh.io"), ("meetup", "meetup.com"), ("eventbrite", "eventbrite.com"),
    ("luma", "lu.ma"), ("confs_tech", "confs.tech"), ("github", "github.com"), ("gdg", "gdg.community.dev"),
)

EXTRA_TAGS = (
    "beginner-friendly", "students", "prizes", "networking", "career-fair", "women-in-tech", "remote-friendly",
    "sponsored", "free", "paid", "workshop-track", "keynotes", "open-source", "startups", "research",
)

TITLE_VARIANTS = (
    lambda t: t.upper(),
    lambda t: t.lower(),
    lambda t: f"The {t}",
    lambda t: t.replace(" ", " - ", 1),
    lambda t: f"{t}!",
    lambda t: f"{t} Edition",
)


@dataclass(frozen=True)
class GeneratorConfig:
    count: int = 25_000
    seed: int = 42
    duplicate_ratio: float = 0.08
    apac_mena_ratio: float = 0.45
    online_ratio: float = 0.08
    start: datetime = datetime(2026, 1, 1, tzinfo=timezone.utc)
    span_days: int = 730


class SyntheticEventGenerator:
    def __init__(self, config: GeneratorConfig | None = None) -> None:
        self.config = config or GeneratorConfig()
        self.rng = random.Random(self.config.seed)
        self._kinds = [k for k in KINDS]
        self._kind_weights = [k[2] for k in KINDS]

    def _base(self, index: int) -> RawEvent:
        rng = self.rng
        cfg = self.config
        online = rng.random() < cfg.online_ratio
        if online:
            city, country = "Online", None
        elif rng.random() < cfg.apac_mena_ratio / (1 - cfg.online_ratio):
            city, country = rng.choice(APAC_MENA_CITIES)
        else:
            city, country = rng.choice(INTL_CITIES)
        brand = rng.choice(BRANDS)
        topic, topic_tag = rng.choice(TOPICS)
        kind, kind_word, _ = rng.choices(self._kinds, weights=self._kind_weights, k=1)[0]
        start = cfg.start + timedelta(days=rng.randrange(cfg.span_days), hours=rng.randrange(8, 18))
        end = start + timedelta(days=rng.choice((0, 1, 1, 2, 2, 3)), hours=rng.randrange(2, 9))
        place = "Online" if online else city
        title = f"{brand} {topic} {kind_word} {place} {start.year}"
        platform, platform_domain = rng.choice(PLATFORMS)
        city_slug = "".join(ch for ch in place.lower() if ch.isalnum())
        org_domain = f"{brand.lower()}-{city_slug}.org" if rng.random() < 0.6 else platform_domain
        tags = [topic_tag, kind, *rng.sample(EXTRA_TAGS, k=rng.randint(1, 3))]
        extra = {
            "source": "synthetic",
            "seed": cfg.seed,
            "group": index,
            "capacity": rng.choice((50, 100, 150, 250, 500, 1000, 2500)),
            "prize_usd": rng.choice((0, 0, 1000, 5000, 10000, 25000)) if kind in ("hackathon", "datathon") else 0,
            "language": "en",
        }
        return RawEvent(
            title=title,
            start_at=start,
            end_at=end,
            event_type=kind,
            platform_code=platform,
            source_url=f"https://{platform_domain}/events/{index}",
            host_domain=org_domain,
            organizer=f"{brand} {place} Community",
            country=country,
            city=city,
            is_online=online,
            description=f"{kind_word} on {topic} hosted by the {brand} community in {place}.",
            tags=tags,
            extra_attributes=extra,
        )

    def _duplicate(self, base: RawEvent) -> RawEvent:
        rng = self.rng
        variant = rng.choice(TITLE_VARIANTS)
        platform, platform_domain = rng.choice([p for p in PLATFORMS if p[0] != base.platform_code])
        extra = {**base.extra_attributes, "near_duplicate": True, "mirror_platform": platform}
        return base.model_copy(
            update={
                "title": variant(base.title),
                "platform_code": platform,
                "host_domain": platform_domain,
                "source_url": f"https://{platform_domain}/e/{base.extra_attributes['group']}-{rng.randrange(10**6)}",
                "start_at": base.start_at + timedelta(minutes=rng.choice((0, 0, 30, 60))),
                "extra_attributes": extra,
            }
        )

    def generate(self) -> Iterator[RawEvent]:
        produced: list[RawEvent] = []
        index = 0
        while index < self.config.count:
            if produced and self.rng.random() < self.config.duplicate_ratio:
                event = self._duplicate(self.rng.choice(produced[-500:]))
            else:
                event = self._base(index)
                produced.append(event)
            index += 1
            yield event

    def batch(self) -> list[RawEvent]:
        return list(self.generate())


def generate_events(count: int = 25_000, seed: int = 42, duplicate_ratio: float = 0.08) -> list[RawEvent]:
    return SyntheticEventGenerator(GeneratorConfig(count=count, seed=seed, duplicate_ratio=duplicate_ratio)).batch()
