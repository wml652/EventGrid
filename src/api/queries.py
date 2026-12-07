from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

EVENT_FIELDS = (
    "e.event_id, e.region_group, e.title, e.event_type, e.platform_code, e.country, e.city, "
    "e.is_online, e.start_at, e.end_at, e.source_url, e.host_domain, e.merged_count"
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
    params: list[Any] = field(default_factory=list)

    def _bind(self, value: Any) -> str:
        self.params.append(value)
        return f"${len(self.params)}"

    def build(self) -> tuple[str, list[Any]]:
        self.params = []
        joins = ""
        where: list[str] = []
        if self.tag:
            joins = (
                " JOIN event_tags t ON t.region_group = e.region_group"
                f" AND t.event_id = e.event_id AND t.tag = {self._bind(self.tag.lower())}"
            )
        if self.region_group:
            where.append(f"e.region_group = {self._bind(self.region_group)}")
        if self.event_type:
            where.append(f"e.event_type = {self._bind(self.event_type.lower())}")
        if self.q:
            where.append(f"e.title ILIKE {self._bind('%' + self.q + '%')}")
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
