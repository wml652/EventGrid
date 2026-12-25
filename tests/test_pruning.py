from __future__ import annotations

import pytest

from src.api.queries import EventQuery, trending_tags_sql
from src.benchmark.workloads import GROUP_BY_MONTH
from src.config import COORDINATOR, SHARD_APAC_MENA, SHARD_INTL
from src.db.explain import explain, summarize
from src.db.pools import connection

LITERAL = (
    "SELECT event_id, title FROM events WHERE region_group = '{region}' "
    "AND event_type = 'hackathon' ORDER BY start_at LIMIT 20"
)


@pytest.mark.parametrize(
    ("region", "scanned", "pruned"),
    [("APAC_MENA", SHARD_APAC_MENA, SHARD_INTL), ("INTL", SHARD_INTL, SHARD_APAC_MENA)],
)
async def test_plan_time_pruning_with_explain_analyze(region: str, scanned: str, pruned: str) -> None:
    async with connection(COORDINATOR) as conn:
        raw = await conn.fetchval(f"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {LITERAL.format(region=region)}")
    summary = summarize(raw)
    assert summary["shards_scanned"] == [scanned]
    assert pruned in summary["shards_pruned"]
    assert "execution_ms" in summary


@pytest.mark.parametrize(("region", "scanned"), [("APAC_MENA", SHARD_APAC_MENA), ("INTL", SHARD_INTL)])
async def test_execution_time_pruning_with_generic_plan(region: str, scanned: str) -> None:
    async with connection(COORDINATOR) as conn:
        await conn.execute("SET plan_cache_mode = force_generic_plan")
        await conn.execute(
            "PREPARE prune_probe(text) AS SELECT event_id FROM events WHERE region_group = $1 LIMIT 5"
        )
        raw = await conn.fetchval(f"EXPLAIN (ANALYZE, FORMAT JSON) EXECUTE prune_probe('{region}')")
    summary = summarize(raw)
    assert summary["subplans_removed"] == 1
    assert summary["shards_scanned"] == [scanned]


async def test_unfiltered_query_scans_both_shards() -> None:
    async with connection(COORDINATOR) as conn:
        _, summary = await explain(conn, "SELECT count(*) FROM events")
    assert summary["shards_scanned"] == sorted([SHARD_APAC_MENA, SHARD_INTL])
    assert summary["shards_pruned"] == []


async def test_region_filter_pushed_into_remote_sql() -> None:
    sql, params = EventQuery(region_group="INTL", event_type="hackathon", limit=5).build()
    async with connection(COORDINATOR) as conn:
        _, summary = await explain(conn, sql, params)
    assert summary["shards_scanned"] == [SHARD_INTL]
    assert len(summary["remote_sql"]) == 1
    assert "region_group = 'INTL'" in summary["remote_sql"][0] or "region_group = $" in summary["remote_sql"][0]
    assert "event_type" in summary["remote_sql"][0]


async def test_tag_join_is_pushed_down_per_shard() -> None:
    sql, params = EventQuery(tag="rust", limit=5).build()
    async with connection(COORDINATOR) as conn:
        _, summary = await explain(conn, sql, params)
    assert len(summary["remote_sql"]) == 2
    assert all("INNER JOIN public.event_tags" in r for r in summary["remote_sql"])


async def test_trending_tags_aggregate_pushed_down() -> None:
    sql, _ = trending_tags_sql(None)
    async with connection(COORDINATOR) as conn:
        _, summary = await explain(conn, sql, [10])
    assert len(summary["remote_sql"]) == 2
    assert all("GROUP BY" in r and "count(*)" in r for r in summary["remote_sql"])


async def test_monthly_histogram_aggregate_pushed_down() -> None:
    async with connection(COORDINATOR) as conn:
        _, summary = await explain(conn, GROUP_BY_MONTH)
    assert summary["shards_scanned"] == sorted([SHARD_APAC_MENA, SHARD_INTL])
    assert len(summary["remote_sql"]) == 2
    assert all("GROUP BY" in r and "count(*)" in r and "start_month" in r for r in summary["remote_sql"])


async def test_fdw_servers_configured() -> None:
    async with connection(COORDINATOR) as conn:
        rows = await conn.fetch("SELECT srvname, srvoptions FROM pg_foreign_server ORDER BY 1")
    options = {r["srvname"]: dict(o.split("=", 1) for o in r["srvoptions"]) for r in rows}
    for name in (SHARD_APAC_MENA, SHARD_INTL):
        assert options[name]["use_remote_estimate"] == "true"
        assert options[name]["fetch_size"] == "1000"
