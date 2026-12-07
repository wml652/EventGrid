from __future__ import annotations

import pytest

from src.config import BASELINE, COORDINATOR, REGION_APAC_MENA, REGION_INTL, SHARD_APAC_MENA, SHARD_INTL
from src.db.pools import connection
from src.db.routing import classify_region, guess_country, shard_for_region
from src.scraper.etl import IngestionCoordinator, prepare


@pytest.mark.parametrize(
    ("country", "online", "expected"),
    [
        ("Pakistan", False, REGION_APAC_MENA),
        ("UAE", False, REGION_APAC_MENA),
        ("Saudi Arabia", False, REGION_APAC_MENA),
        ("Japan", False, REGION_APAC_MENA),
        ("Germany", False, REGION_INTL),
        ("U.S.A.", False, REGION_INTL),
        (None, True, REGION_INTL),
    ],
)
def test_classify_region(country: str | None, online: bool, expected: str) -> None:
    assert classify_region(country, online) == expected


def test_region_hint_only_applies_without_country() -> None:
    assert classify_region(None, False, REGION_APAC_MENA) == REGION_APAC_MENA
    assert classify_region("Canada", False, REGION_APAC_MENA) == REGION_INTL


def test_guess_country_word_boundaries() -> None:
    assert guess_country("Bengaluru, India") == "India"
    assert guess_country("Indianapolis, Indiana") is None
    assert guess_country("Dubai, UAE") == "United Arab Emirates"


def test_shard_for_region() -> None:
    assert shard_for_region(REGION_INTL) == SHARD_INTL
    assert shard_for_region(REGION_APAC_MENA) == SHARD_APAC_MENA
    with pytest.raises(ValueError):
        shard_for_region("EU")


async def test_rows_land_only_on_owning_shard(cluster, make_event, token) -> None:
    raws = [
        make_event(f"Routing Probe Lahore {token}", country="Pakistan"),
        make_event(f"Routing Probe Berlin {token}", country="Germany"),
        make_event(f"Routing Probe Online {token}", country=None, online=True),
    ]
    events = prepare(raws)
    result = await IngestionCoordinator(cluster).ingest_events(events, f"{token}.pytest.local", audit=False)
    assert result.rows_by_region == {REGION_INTL: 2, REGION_APAC_MENA: 1}
    ids = {e.title: e.event_id for e in events}
    async with connection(SHARD_APAC_MENA) as apac, connection(SHARD_INTL) as intl:
        assert await apac.fetchval("SELECT count(*) FROM events WHERE event_id = $1", ids[f"Routing Probe Lahore {token}"]) == 1
        assert await intl.fetchval("SELECT count(*) FROM events WHERE event_id = $1", ids[f"Routing Probe Lahore {token}"]) == 0
        assert await intl.fetchval("SELECT count(*) FROM events WHERE event_id = ANY($1::uuid[])",
                                   [ids[f"Routing Probe Berlin {token}"], ids[f"Routing Probe Online {token}"]]) == 2
        buckets = await apac.fetch(
            "SELECT tableoid::regclass::text AS bucket FROM events WHERE event_id = $1",
            ids[f"Routing Probe Lahore {token}"],
        )
        assert buckets[0]["bucket"] in {"events_h0", "events_h1", "events_h2", "events_h3"}
    async with connection(COORDINATOR) as coord:
        rows = await coord.fetch(
            "SELECT tableoid::regclass::text AS part, region_group FROM events WHERE title LIKE $1 ORDER BY title",
            f"Routing Probe % {token}",
        )
    assert {(r["part"], r["region_group"]) for r in rows} == {("events_apac_mena", "APAC_MENA"), ("events_intl", "INTL")}
    assert len(rows) == 3


async def test_shard_check_constraint_rejects_wrong_region(cluster) -> None:
    import asyncpg

    async with connection(SHARD_INTL) as conn:
        with pytest.raises(asyncpg.CheckViolationError):
            await conn.execute(
                "INSERT INTO events (event_id, region_group, fingerprint_hash, title, normalized_title, event_type, "
                "platform_code, host_domain, start_at) VALUES (uuid_generate_v4(), 'APAC_MENA', repeat('a', 64), "
                "'x', 'x', 'meetup', 'devpost', 'x.pytest.local', now())"
            )


async def test_hash_buckets_are_balanced() -> None:
    async with connection(SHARD_INTL) as conn:
        rows = await conn.fetch("SELECT tableoid::regclass::text AS bucket, count(*) AS n FROM events GROUP BY 1")
    counts = [r["n"] for r in rows]
    assert len(counts) == 4
    assert min(counts) > 0.8 * (sum(counts) / 4)


async def test_baseline_is_unpartitioned() -> None:
    async with connection(BASELINE) as conn:
        kind = await conn.fetchval("SELECT relkind::text FROM pg_class WHERE relname = 'events'")
    assert kind == "r"
