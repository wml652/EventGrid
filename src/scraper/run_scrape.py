from __future__ import annotations

import argparse
import asyncio
import json
import logging
import sys

from src.db.pools import Cluster
from src.scraper.base import ScrapeResult, Scraper, make_client
from src.scraper.confs_tech import ConfsTechScraper
from src.scraper.devpost import DevpostScraper
from src.scraper.etl import IngestionCoordinator, IngestResult, prepare
from src.scraper.mlh import MLHScraper


def default_scrapers(devpost_pages: int = 5) -> list[Scraper]:
    return [DevpostScraper(pages=devpost_pages), MLHScraper(), ConfsTechScraper()]


async def scrape_all(scrapers: list[Scraper]) -> list[ScrapeResult]:
    async with make_client() as client:
        return list(await asyncio.gather(*(s.run(client) for s in scrapers)))


async def ingest_result(ingestor: IngestionCoordinator, result: ScrapeResult) -> dict[str, object]:
    events = prepare(result.events)
    if not events:
        empty = IngestResult(result.target_domain, 0, 0, 0, 0.0, {})
        empty.audit_id = await ingestor.record_audit(empty, status="failed", error="; ".join(result.errors)[:2000] or "no events")
        return {**empty.as_dict(), "source": result.source, "status": "failed", "errors": result.errors}
    cluster_result = await ingestor.ingest_events(events, result.target_domain, audit=False)
    status = "partial" if result.errors else "ok"
    cluster_result.audit_id = await ingestor.record_audit(
        cluster_result, status=status, error="; ".join(result.errors)[:2000] or None
    )
    baseline = await ingestor.ingest_baseline(events, result.target_domain)
    return {
        **cluster_result.as_dict(),
        "source": result.source,
        "status": status,
        "errors": result.errors,
        "baseline_inserted": baseline.inserted,
    }


async def run(scrapers: list[Scraper] | None = None) -> list[dict[str, object]]:
    cluster = Cluster()
    try:
        ingestor = IngestionCoordinator(cluster)
        results = await scrape_all(scrapers or default_scrapers())
        return [await ingest_result(ingestor, r) for r in results]
    finally:
        await cluster.close()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="run_scrape")
    parser.add_argument("--devpost-pages", type=int, default=5)
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.WARNING, format="%(levelname)s %(name)s %(message)s")
    summary = asyncio.run(run(default_scrapers(args.devpost_pages)))
    print(json.dumps(summary, indent=2, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())
