from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from src.db.routing import infer_region_for_filter, normalize_country

EVENT_FIELDS = (
    "e.event_id, e.region_group, e.title, e.description, e.event_type, e.platform_code, "
    "COALESCE(NULLIF(e.extra_attributes->>'organization', ''), o.name, e.host_domain) AS organization, "
    "e.country, e.city, e.is_online, e.start_at, e.end_at, e.source_url, e.host_domain, e.merged_count"
)


@dataclass
class EventQuery:
    region_group: str | None = None
    event_type: str | None = None
    tag: str | None = None
    q: str | None = None
    start_from: datetime | None = None
    start_to: datetime | None = None
    limit: int = 50
    city: str | None = None
    country: str | None = None
    organization: str | None = None
    category: str | None = None
    params: list[Any] = field(default_factory=list)

    @property
    def effective_region(self) -> str | None:
        return infer_region_for_filter(self.region_group, self.country, self.city)

    @property
    def effective_event_type(self) -> str | None:
        return self.category or self.event_type

    def _bind(self, value: Any) -> str:
        self.params.append(value)
        return f"${len(self.params)}"

    def build(self) -> tuple[str, list[Any]]:
        self.params = []
        joins = " LEFT JOIN organizations o ON o.org_id = e.org_id"
        where: list[str] = []
        region = self.effective_region
        if self.tag:
            joins = (
                " JOIN event_tags t ON t.region_group = e.region_group"
                f" AND t.event_id = e.event_id AND t.tag = {self._bind(self.tag.lower())}"
                + joins
            )
        if region:
            where.append(f"e.region_group = {self._bind(region)}")
        ev_type = self.effective_event_type
        if ev_type:
            where.append(f"e.event_type = {self._bind(ev_type.lower())}")
        if self.city:
            where.append(f"e.city ILIKE {self._bind('%' + self.city.strip() + '%')}")
        if self.country:
            normalized_country = normalize_country(self.country) or self.country.strip()
            where.append(f"e.country ILIKE {self._bind('%' + normalized_country + '%')}")
        if self.organization:
            org_pat = self._bind("%" + self.organization.strip() + "%")
            where.append(
                f"(COALESCE(o.name, '') ILIKE {org_pat}"
                f" OR COALESCE(e.extra_attributes->>'organization', '') ILIKE {org_pat}"
                f" OR e.host_domain ILIKE {org_pat})"
            )
        if self.q:
            q_pat = self._bind("%" + self.q.strip() + "%")
            tag_region_guard = f" AND qt.region_group = {self._bind(region)}" if region else ""
            where.append(
                f"(e.title ILIKE {q_pat}"
                f" OR COALESCE(e.description, '') ILIKE {q_pat}"
                f" OR COALESCE(o.name, '') ILIKE {q_pat}"
                f" OR COALESCE(e.extra_attributes->>'organization', '') ILIKE {q_pat}"
                f" OR EXISTS (SELECT 1 FROM event_tags qt WHERE qt.region_group = e.region_group"
                f"{tag_region_guard} AND qt.event_id = e.event_id AND qt.tag ILIKE {q_pat}))"
            )
        if self.start_from:
            where.append(f"e.start_at >= {self._bind(self.start_from)}")
        if self.start_to:
            where.append(f"e.start_at < {self._bind(self.start_to)}")
        clause = f" WHERE {' AND '.join(where)}" if where else ""
        sql = (
            f"SELECT {EVENT_FIELDS} FROM events e{joins}{clause}"
            f" ORDER BY e.start_at, e.event_id LIMIT {self._bind(self.limit)}"
        )
        return sql, list(self.params)


TRENDING_TAGS = """
SELECT tag,
       sum(n)::bigint AS events,
       coalesce(sum(n) FILTER (WHERE region_group = 'INTL'), 0)::bigint AS intl,
       coalesce(sum(n) FILTER (WHERE region_group = 'APAC_MENA'), 0)::bigint AS apac_mena
FROM (
    SELECT region_group, tag, count(*) AS n
    FROM event_tags
    {where}
    GROUP BY region_group, tag
) per_shard
GROUP BY tag
ORDER BY events DESC, tag
LIMIT $1
"""


def trending_tags_sql(region_group: str | None) -> tuple[str, bool]:
    if region_group:
        return TRENDING_TAGS.format(where="WHERE region_group = $2"), True
    return TRENDING_TAGS.format(where=""), False
