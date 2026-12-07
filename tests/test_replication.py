from __future__ import annotations

import asyncio
import time
import uuid

import asyncpg
import pytest

from src.config import COORDINATOR, READ_REPLICA, SHARD_APAC_MENA, SHARD_INTL
from src.db.pools import connection
from src.scraper.etl import IngestionCoordinator, prepare


async def _wait_for(node: str, sql: str, *args, expected=1, timeout: float = 15.0):
    deadline = time.monotonic() + timeout
    async with connection(node) as conn:
        while True:
            value = await conn.fetchval(sql, *args)
            if value == expected or time.monotonic() > deadline:
                return value
            await asyncio.sleep(0.1)


async def test_wal_streaming_is_active() -> None:
    async with connection(SHARD_APAC_MENA) as conn:
        rows = await conn.fetch("SELECT state, sync_state FROM pg_stat_replication")
        wal_level = await conn.fetchval("SHOW wal_level")
    assert rows and rows[0]["state"] == "streaming"
    assert wal_level in ("replica", "logical")
    async with connection(READ_REPLICA) as conn:
        assert await conn.fetchval("SELECT pg_is_in_recovery()") is True
        assert await conn.fetchval("SHOW hot_standby") == "on"


async def test_shard_write_reaches_replica(cluster, make_event, token) -> None:
    event = prepare([make_event(f"Replication Probe Doha {token}", country="Qatar")])[0]
    await IngestionCoordinator(cluster).ingest_events([event], "pytest", audit=False)
    seen = await _wait_for(READ_REPLICA, "SELECT count(*) FROM events WHERE event_id = $1", event.event_id)
    assert seen == 1


async def test_replica_counts_match_primary_after_catchup() -> None:
    async with connection(SHARD_APAC_MENA) as primary:
        target = await primary.fetchval("SELECT pg_current_wal_lsn()")
        count = await primary.fetchval("SELECT count(*) FROM events")
    caught = await _wait_for(READ_REPLICA, "SELECT pg_last_wal_replay_lsn() >= $1::pg_lsn", target, expected=True)
    assert caught is True
    async with connection(READ_REPLICA) as replica:
        assert await replica.fetchval("SELECT count(*) FROM events") >= count


async def test_replica_is_read_only() -> None:
    async with connection(READ_REPLICA) as conn:
        with pytest.raises(asyncpg.ReadOnlySQLTransactionError):
            await conn.execute("DELETE FROM events WHERE false")


async def test_reference_tables_replicate_to_every_shard(token) -> None:
    domain = f"{token}.pytest.local"
    org_id = uuid.uuid4()
    async with connection(COORDINATOR) as conn:
        await conn.execute(
            "INSERT INTO organizations (org_id, name, domain, country) VALUES ($1, $2, $3, 'Pakistan')",
            org_id, f"pytest org {token}", domain,
        )
    try:
        for node in (SHARD_INTL, SHARD_APAC_MENA, READ_REPLICA):
            seen = await _wait_for(node, "SELECT count(*) FROM organizations WHERE org_id = $1", org_id)
            assert seen == 1, node
    finally:
        async with connection(COORDINATOR) as conn:
            await conn.execute("DELETE FROM organizations WHERE org_id = $1", org_id)
    for node in (SHARD_INTL, SHARD_APAC_MENA):
        assert await _wait_for(node, "SELECT count(*) FROM organizations WHERE org_id = $1", org_id, expected=0) == 0


async def test_platforms_identical_on_all_nodes() -> None:
    snapshots = []
    for node in (COORDINATOR, SHARD_INTL, SHARD_APAC_MENA):
        async with connection(node) as conn:
            snapshots.append([tuple(r) for r in await conn.fetch("SELECT * FROM platforms ORDER BY platform_id")])
    assert snapshots[0] == snapshots[1] == snapshots[2]
    assert len(snapshots[0]) >= 8


async def test_local_join_with_reference_table_on_shard() -> None:
    async with connection(SHARD_APAC_MENA) as conn:
        plan = await conn.fetchval(
            "EXPLAIN (FORMAT JSON) SELECT p.name, count(*) FROM events e "
            "JOIN platforms p ON p.code = e.platform_code GROUP BY p.name"
        )
    assert "Foreign Scan" not in str(plan)
