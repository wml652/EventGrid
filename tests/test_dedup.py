from __future__ import annotations

from src.config import BASELINE, SHARD_APAC_MENA, get_settings
from src.db.pools import connection
from src.scraper.etl import IngestionCoordinator, prepare


async def _count(node: str, token: str) -> int:
    async with connection(node) as conn:
        return await conn.fetchval("SELECT count(*) FROM events WHERE extra_attributes->>'token' = $1", token)


async def test_exact_duplicate_upsert_merges(cluster, make_event, token) -> None:
    ingestor = IngestionCoordinator(cluster)
    raw = make_event(f"Exact Dup Hack {token}")
    first = await ingestor.ingest_events(prepare([raw]), "pytest", audit=False)
    second = await ingestor.ingest_events(prepare([raw, raw]), "pytest", audit=False)
    assert first.inserted == 1
    assert second.inserted == 0 and second.duplicates_merged == 2
    async with connection(SHARD_APAC_MENA) as conn:
        merged = await conn.fetchval(
            "SELECT merged_count FROM events WHERE extra_attributes->>'token' = $1", token
        )
    assert merged == 2
    assert await _count(SHARD_APAC_MENA, token) == 1


async def test_fuzzy_duplicate_across_platforms_merges_via_pg_trgm(cluster, make_event, token) -> None:
    ingestor = IngestionCoordinator(cluster)
    original = make_event(f"Nebula Rust Hackathon Lahore {token}")
    mirror = make_event(f"The Nebula Rust Hackathon Lahore {token}", domain="devpost.com")
    assert prepare([original])[0].fingerprint_hash != prepare([mirror])[0].fingerprint_hash
    await ingestor.ingest_events(prepare([original]), "pytest", audit=False)
    result = await ingestor.ingest_events(prepare([mirror]), "pytest", audit=False)
    assert result.inserted == 0 and result.duplicates_merged == 1
    assert await _count(SHARD_APAC_MENA, token) == 1


async def test_fuzzy_duplicates_within_one_batch_merge(cluster, make_event, token) -> None:
    ingestor = IngestionCoordinator(cluster)
    batch = [
        make_event(f"Quantum AI Summit Karachi {token}"),
        make_event(f"QUANTUM AI SUMMIT KARACHI {token}!", domain="lu.ma"),
        make_event(f"Quantum AI Summit Karachi {token} Edition", domain="meetup.com"),
    ]
    result = await ingestor.ingest_events(prepare(batch), "pytest", audit=False)
    assert result.inserted == 1 and result.duplicates_merged == 2


async def test_distinct_events_are_not_merged(cluster, make_event, token) -> None:
    ingestor = IngestionCoordinator(cluster)
    batch = [
        make_event(f"Nebula Rust Hackathon Lahore {token}"),
        make_event(f"Orbit Python Meetup Islamabad {token}", domain="meetup.com"),
    ]
    result = await ingestor.ingest_events(prepare(batch), "pytest", audit=False)
    assert result.inserted == 2 and result.duplicates_merged == 0


async def test_same_title_different_day_not_merged(cluster, make_event, token) -> None:
    from datetime import datetime, timezone

    ingestor = IngestionCoordinator(cluster)
    batch = [
        make_event(f"Monthly Rust Meetup {token}", day=datetime(2027, 4, 1, 18, tzinfo=timezone.utc)),
        make_event(f"Monthly Rust Meetup {token}", day=datetime(2027, 5, 1, 18, tzinfo=timezone.utc)),
    ]
    result = await ingestor.ingest_events(prepare(batch), "pytest", audit=False)
    assert result.inserted == 2


async def test_similarity_threshold_separates_variants(cluster) -> None:
    threshold = get_settings().trgm_threshold
    async with connection(SHARD_APAC_MENA) as conn:
        dup = await conn.fetchval(
            "SELECT similarity('Nebula Rust Hackathon Lahore 2027', 'The Nebula Rust Hackathon Lahore 2027')"
        )
        distinct = await conn.fetchval(
            "SELECT similarity('Nebula Rust Hackathon Lahore 2027', 'Nebula Rust Hackathon Karachi 2027')"
        )
    assert dup >= threshold > distinct


async def test_baseline_dedup_matches_cluster(cluster, make_event, token) -> None:
    ingestor = IngestionCoordinator(cluster)
    batch = prepare([
        make_event(f"Helix Data Datathon Dubai {token}", country="UAE"),
        make_event(f"Helix Data Datathon Dubai {token}!", country="UAE", domain="eventbrite.com"),
    ])
    sharded = await ingestor.ingest_events(batch, "pytest", audit=False)
    baseline = await ingestor.ingest_baseline(batch, "pytest")
    assert (sharded.inserted, sharded.duplicates_merged) == (baseline.inserted, baseline.duplicates_merged) == (1, 1)
    assert await _count(BASELINE, token) == 1


async def test_audit_log_written(cluster, make_event, token) -> None:
    ingestor = IngestionCoordinator(cluster)
    result = await ingestor.ingest_events(prepare([make_event(f"Audit Probe {token}")]), f"{token}.pytest.local")
    async with connection("coordinator") as conn:
        row = await conn.fetchrow("SELECT * FROM scrape_audit_logs WHERE audit_id = $1", result.audit_id)
        await conn.execute("DELETE FROM scrape_audit_logs WHERE audit_id = $1", result.audit_id)
    assert row["target_domain"] == f"{token}.pytest.local"
    assert row["records_fetched"] == 1 and row["rows_apac_mena"] == 1
    assert float(row["shard_routing_ms"]) > 0
