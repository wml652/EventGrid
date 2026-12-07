from __future__ import annotations

import asyncio
import json
import time
from dataclasses import dataclass, field
from datetime import timezone
from typing import Iterable, Sequence

import asyncpg

from src.config import BASELINE, COORDINATOR, REGION_APAC_MENA, REGION_INTL, get_settings
from src.db.pools import Cluster
from src.db.routing import shard_for_region
from src.scraper.models import CanonicalEvent, RawEvent, canonicalize

STAGE_COLUMNS = (
    "stage_id", "event_id", "region_group", "fingerprint_hash", "title", "normalized_title",
    "description", "event_type", "platform_code", "org_id", "host_domain", "source_url",
    "country", "city", "is_online", "start_at", "end_at", "extra_attributes",
)

EVENT_COLUMNS = STAGE_COLUMNS[1:]

CREATE_STAGE = """
CREATE TEMP TABLE eg_stage (
    stage_id integer PRIMARY KEY,
    event_id uuid NOT NULL,
    region_group text NOT NULL,
    fingerprint_hash char(64) NOT NULL,
    title text NOT NULL,
    normalized_title text NOT NULL,
    description text,
    event_type text NOT NULL,
    platform_code text NOT NULL,
    org_id uuid,
    host_domain text NOT NULL,
    source_url text,
    country text,
    city text,
    is_online boolean NOT NULL,
    start_at timestamptz NOT NULL,
    end_at timestamptz,
    extra_attributes jsonb NOT NULL,
    merged boolean NOT NULL DEFAULT false
) ON COMMIT DROP;
CREATE TEMP TABLE eg_stage_tags (stage_id integer NOT NULL, tag text NOT NULL) ON COMMIT DROP;
"""

MATCH_EXISTING = """
WITH m AS (
    SELECT s.stage_id, x.event_id, x.fingerprint_hash
    FROM eg_stage s
    CROSS JOIN LATERAL (
        SELECT e.event_id, e.fingerprint_hash
        FROM events e
        WHERE e.region_group = s.region_group
          AND e.start_at >= date_trunc('day', s.start_at)
          AND e.start_at < date_trunc('day', s.start_at) + interval '1 day'
          AND e.fingerprint_hash <> s.fingerprint_hash
          AND e.title % s.title
        ORDER BY similarity(e.title, s.title) DESC, e.created_at
        LIMIT 1
    ) x
    WHERE NOT EXISTS (
        SELECT 1 FROM events e2
        WHERE e2.region_group = s.region_group
          AND e2.event_id = s.event_id
          AND e2.fingerprint_hash = s.fingerprint_hash
    )
)
UPDATE eg_stage s
SET event_id = m.event_id, fingerprint_hash = m.fingerprint_hash, merged = true
FROM m
WHERE s.stage_id = m.stage_id
"""

MATCH_BATCH = """
WITH pairs AS (
    SELECT DISTINCT ON (b.stage_id) b.stage_id, a.event_id, a.fingerprint_hash
    FROM eg_stage a
    JOIN eg_stage b
      ON a.region_group = b.region_group
     AND date_trunc('day', a.start_at) = date_trunc('day', b.start_at)
     AND a.stage_id < b.stage_id
     AND a.fingerprint_hash <> b.fingerprint_hash
     AND a.title % b.title
    ORDER BY b.stage_id, a.stage_id
)
UPDATE eg_stage s
SET event_id = p.event_id, fingerprint_hash = p.fingerprint_hash, merged = true
FROM pairs p
WHERE s.stage_id = p.stage_id
"""

UPSERT = f"""
INSERT INTO events ({", ".join(EVENT_COLUMNS)}, merged_count)
SELECT DISTINCT ON (region_group, event_id, fingerprint_hash)
       {", ".join(EVENT_COLUMNS)},
       (count(*) OVER (PARTITION BY region_group, event_id, fingerprint_hash) - 1)::integer
FROM eg_stage
ORDER BY region_group, event_id, fingerprint_hash, merged, stage_id
ON CONFLICT (region_group, event_id, fingerprint_hash) DO UPDATE
SET merged_count = events.merged_count + EXCLUDED.merged_count + 1,
    extra_attributes = events.extra_attributes || EXCLUDED.extra_attributes,
    end_at = COALESCE(EXCLUDED.end_at, events.end_at),
    updated_at = now()
"""

COUNT_NEW = """
SELECT count(*) FROM (
    SELECT DISTINCT region_group, event_id, fingerprint_hash FROM eg_stage
) s
WHERE NOT EXISTS (
    SELECT 1 FROM events e
    WHERE e.region_group = s.region_group
      AND e.event_id = s.event_id
      AND e.fingerprint_hash = s.fingerprint_hash
)
"""

INSERT_TAGS = """
INSERT INTO event_tags (region_group, event_id, tag)
SELECT DISTINCT s.region_group, s.event_id, t.tag
FROM eg_stage_tags t
JOIN eg_stage s USING (stage_id)
ON CONFLICT DO NOTHING
"""

UPSERT_ORGS = """
INSERT INTO organizations (org_id, name, domain, country)
SELECT * FROM unnest($1::uuid[], $2::text[], $3::text[], $4::text[])
ON CONFLICT DO NOTHING
"""

INSERT_AUDIT = """
INSERT INTO scrape_audit_logs
    (target_domain, records_fetched, duplicates_merged, shard_routing_ms, rows_intl, rows_apac_mena, status, error)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
RETURNING audit_id
"""


@dataclass
class BatchOutcome:
    staged: int = 0
    inserted: int = 0

    @property
    def merged(self) -> int:
        return self.staged - self.inserted


@dataclass
class IngestResult:
    target_domain: str
    records_fetched: int
    inserted: int
    duplicates_merged: int
    shard_routing_ms: float
    rows_by_region: dict[str, int] = field(default_factory=dict)
    audit_id: int | None = None

    def as_dict(self) -> dict[str, object]:
        return {
            "target_domain": self.target_domain,
            "records_fetched": self.records_fetched,
            "inserted": self.inserted,
            "duplicates_merged": self.duplicates_merged,
            "shard_routing_ms": round(self.shard_routing_ms, 3),
            "rows_by_region": self.rows_by_region,
            "audit_id": self.audit_id,
        }


def _to_utc(event: CanonicalEvent) -> CanonicalEvent:
    start = event.start_at if event.start_at.tzinfo else event.start_at.replace(tzinfo=timezone.utc)
    end = event.end_at
    if end is not None and end.tzinfo is None:
        end = end.replace(tzinfo=timezone.utc)
    return event.model_copy(update={"start_at": start.astimezone(timezone.utc), "end_at": end})


def prepare(raws: Iterable[RawEvent]) -> list[CanonicalEvent]:
    return [_to_utc(canonicalize(raw)) for raw in raws]


def _stage_rows(events: Sequence[CanonicalEvent]) -> tuple[list[tuple], list[tuple[int, str]]]:
    rows: list[tuple] = []
    tags: list[tuple[int, str]] = []
    for idx, ev in enumerate(events):
        rows.append(
            (
                idx, ev.event_id, ev.region_group, ev.fingerprint_hash, ev.title, ev.normalized_title,
                ev.description, ev.event_type, ev.platform_code, ev.org_id, ev.host_domain, ev.source_url,
                ev.country, ev.city, ev.is_online, ev.start_at, ev.end_at, json.dumps(ev.extra_attributes),
            )
        )
        tags.extend((idx, tag) for tag in ev.tags)
    return rows, tags


async def write_batch(conn: asyncpg.Connection, events: Sequence[CanonicalEvent], threshold: float) -> BatchOutcome:
    if not events:
        return BatchOutcome()
    rows, tags = _stage_rows(events)
    async with conn.transaction():
        await conn.execute(f"SET LOCAL pg_trgm.similarity_threshold = {float(threshold)}; SET LOCAL TimeZone = 'UTC'")
        await conn.execute(CREATE_STAGE)
        await conn.copy_records_to_table("eg_stage", records=rows, columns=STAGE_COLUMNS)
        if tags:
            await conn.copy_records_to_table("eg_stage_tags", records=tags, columns=("stage_id", "tag"))
        await conn.execute("ANALYZE eg_stage")
        await conn.execute(MATCH_EXISTING)
        for _ in range(5):
            status = await conn.execute(MATCH_BATCH)
            if status.endswith(" 0"):
                break
        inserted = await conn.fetchval(COUNT_NEW)
        await conn.execute(UPSERT)
        await conn.execute(INSERT_TAGS)
    return BatchOutcome(staged=len(events), inserted=inserted)


async def upsert_organizations(conn: asyncpg.Connection, events: Sequence[CanonicalEvent]) -> None:
    orgs: dict[str, CanonicalEvent] = {}
    for ev in events:
        orgs.setdefault(ev.host_domain, ev)
    if not orgs:
        return
    values = list(orgs.values())
    await conn.execute(
        UPSERT_ORGS,
        [e.org_id for e in values],
        [e.org_name for e in values],
        [e.host_domain for e in values],
        [e.country for e in values],
    )


def _chunks(items: Sequence[CanonicalEvent], size: int) -> Iterable[Sequence[CanonicalEvent]]:
    for start in range(0, len(items), size):
        yield items[start:start + size]


class IngestionCoordinator:
    def __init__(self, cluster: Cluster, batch_size: int = 2000, threshold: float | None = None) -> None:
        self.cluster = cluster
        self.batch_size = batch_size
        self.threshold = threshold if threshold is not None else get_settings().trgm_threshold

    @staticmethod
    def route(events: Sequence[CanonicalEvent]) -> dict[str, list[CanonicalEvent]]:
        routed: dict[str, list[CanonicalEvent]] = {REGION_INTL: [], REGION_APAC_MENA: []}
        for ev in events:
            routed[ev.region_group].append(ev)
        return routed

    async def _write_shard(self, region: str, events: Sequence[CanonicalEvent]) -> BatchOutcome:
        total = BatchOutcome()
        if not events:
            return total
        async with self.cluster.acquire(shard_for_region(region)) as conn:
            for chunk in _chunks(events, self.batch_size):
                outcome = await write_batch(conn, chunk, self.threshold)
                total.staged += outcome.staged
                total.inserted += outcome.inserted
        return total

    async def ingest_events(self, events: Sequence[CanonicalEvent], target_domain: str, audit: bool = True) -> IngestResult:
        async with self.cluster.acquire(COORDINATOR) as coord:
            await upsert_organizations(coord, events)
        started = time.perf_counter()
        routed = self.route(events)
        regions = [r for r in routed if routed[r]]
        outcomes = await asyncio.gather(*(self._write_shard(r, routed[r]) for r in regions))
        routing_ms = (time.perf_counter() - started) * 1000
        by_region = {r: 0 for r in routed}
        for region, outcome in zip(regions, outcomes):
            by_region[region] = outcome.inserted
        result = IngestResult(
            target_domain=target_domain,
            records_fetched=len(events),
            inserted=sum(o.inserted for o in outcomes),
            duplicates_merged=sum(o.merged for o in outcomes),
            shard_routing_ms=routing_ms,
            rows_by_region=by_region,
        )
        if audit:
            result.audit_id = await self.record_audit(result)
        return result

    async def ingest(self, raws: Iterable[RawEvent], target_domain: str, audit: bool = True) -> IngestResult:
        return await self.ingest_events(prepare(raws), target_domain, audit)

    async def ingest_baseline(self, events: Sequence[CanonicalEvent], target_domain: str) -> IngestResult:
        total = BatchOutcome()
        by_region = {REGION_INTL: 0, REGION_APAC_MENA: 0}
        count_sql = "SELECT region_group, count(*) AS n FROM events GROUP BY 1"
        async with self.cluster.acquire(BASELINE) as conn:
            await upsert_organizations(conn, events)
            before = {r["region_group"]: r["n"] for r in await conn.fetch(count_sql)}
            started = time.perf_counter()
            for chunk in _chunks(events, self.batch_size):
                outcome = await write_batch(conn, chunk, self.threshold)
                total.staged += outcome.staged
                total.inserted += outcome.inserted
            elapsed = (time.perf_counter() - started) * 1000
            rows = await conn.fetch(count_sql)
        for row in rows:
            by_region[row["region_group"]] = row["n"] - before.get(row["region_group"], 0)
        return IngestResult(
            target_domain=target_domain,
            records_fetched=len(events),
            inserted=total.inserted,
            duplicates_merged=total.merged,
            shard_routing_ms=elapsed,
            rows_by_region=by_region,
        )

    async def record_audit(self, result: IngestResult, status: str = "ok", error: str | None = None) -> int:
        async with self.cluster.acquire(COORDINATOR) as coord:
            return await coord.fetchval(
                INSERT_AUDIT,
                result.target_domain,
                result.records_fetched,
                result.duplicates_merged,
                round(result.shard_routing_ms, 3),
                result.rows_by_region.get(REGION_INTL, 0),
                result.rows_by_region.get(REGION_APAC_MENA, 0),
                status,
                error,
            )
