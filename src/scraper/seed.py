from __future__ import annotations

import argparse
import asyncio
import json
import sys
import time

from src.config import BASELINE, SHARD_APAC_MENA, SHARD_INTL
from src.db.pools import Cluster
from src.scraper.etl import IngestionCoordinator, IngestResult, prepare
from src.scraper.generator import generate_events

PURGE_EVENTS = "DELETE FROM events WHERE extra_attributes->>'source' = 'synthetic'"
PURGE_TAGS = """
DELETE FROM event_tags t
WHERE NOT EXISTS (
    SELECT 1 FROM events e WHERE e.region_group = t.region_group AND e.event_id = t.event_id
)
"""


async def purge_synthetic(cluster: Cluster) -> None:
    async def purge(node: str) -> None:
        async with cluster.acquire(node) as conn:
            await conn.execute(PURGE_EVENTS)
            await conn.execute(PURGE_TAGS)
            await conn.execute("VACUUM ANALYZE events")
            await conn.execute("VACUUM ANALYZE event_tags")

    await asyncio.gather(*(purge(n) for n in (SHARD_INTL, SHARD_APAC_MENA, BASELINE)))


async def analyze(cluster: Cluster) -> None:
    async def run(node: str) -> None:
        async with cluster.acquire(node) as conn:
            await conn.execute("ANALYZE events")
            await conn.execute("ANALYZE event_tags")

    await asyncio.gather(*(run(n) for n in (SHARD_INTL, SHARD_APAC_MENA, BASELINE)))


async def seed(cluster: Cluster, count: int = 20_000, seed_value: int = 42, batch_size: int = 2000) -> dict[str, object]:
    events = prepare(generate_events(count=count, seed=seed_value))
    await purge_synthetic(cluster)
    ingestor = IngestionCoordinator(cluster, batch_size=batch_size)
    started = time.perf_counter()
    sharded: IngestResult = await ingestor.ingest_events(events, "synthetic.eventgrid.local")
    sharded_s = time.perf_counter() - started
    started = time.perf_counter()
    baseline: IngestResult = await ingestor.ingest_baseline(events, "synthetic.eventgrid.local")
    baseline_s = time.perf_counter() - started
    await analyze(cluster)
    return {
        "count": count,
        "seed": seed_value,
        "sharded": {**sharded.as_dict(), "seconds": round(sharded_s, 3), "rows_per_sec": round(count / sharded_s, 1)},
        "baseline": {**baseline.as_dict(), "seconds": round(baseline_s, 3), "rows_per_sec": round(count / baseline_s, 1)},
    }


async def _main(count: int, seed_value: int) -> dict[str, object]:
    cluster = Cluster()
    try:
        return await seed(cluster, count, seed_value)
    finally:
        await cluster.close()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="seed")
    parser.add_argument("--count", type=int, default=20_000)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args(argv)
    print(json.dumps(asyncio.run(_main(args.count, args.seed)), indent=2, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())
