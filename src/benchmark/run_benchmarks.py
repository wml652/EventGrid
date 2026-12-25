from __future__ import annotations

import argparse
import asyncio
import json
import os
import platform
import statistics
import sys
import time
from datetime import datetime, timezone
from typing import Any

from src.benchmark.faults import start_node, stop_node, wait_until_up
from src.benchmark.report import write_reports
from src.benchmark.workloads import (
    GROUP_BY_MONTH,
    GROUP_BY_REGION_TYPE,
    GROUP_BY_TAGS,
    SELECT_FIELDS,
    SHARD_LOCAL_GENERIC,
    SHARD_LOCAL_LITERAL,
    SHARD_LOCAL_QUERY,
    measure,
)
from src.config import (
    BASELINE,
    COORDINATOR,
    READ_REPLICA,
    REGION_APAC_MENA,
    REGION_INTL,
    SHARD_APAC_MENA,
    SHARD_FOR_REGION,
    SHARD_INTL,
    get_settings,
)
from src.db.explain import explain, summarize
from src.db.pools import Cluster, connect, connection
from src.scraper.seed import seed

WINDOW = (datetime(2026, 6, 1, tzinfo=timezone.utc), datetime(2026, 9, 1, tzinfo=timezone.utc))


async def environment() -> dict[str, Any]:
    async with connection(COORDINATOR) as conn:
        version = await conn.fetchval("SHOW server_version")
    totals: dict[str, int] = {}
    for node in (SHARD_INTL, SHARD_APAC_MENA, BASELINE, READ_REPLICA):
        async with connection(node) as conn:
            totals[node] = await conn.fetchval("SELECT count(*) FROM events")
    return {
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "profile": get_settings().profile,
        "postgres_version": version,
        "python": platform.python_version(),
        "os": f"{platform.system()} {platform.release()}",
        "cpu_count": os.cpu_count(),
        "row_counts": totals,
    }


async def replica_catchup_ms(timeout: float = 60.0) -> float:
    async with connection(SHARD_APAC_MENA) as primary:
        target = await primary.fetchval("SELECT pg_current_wal_lsn()")
    started = time.perf_counter()
    async with connection(READ_REPLICA) as replica:
        while time.perf_counter() - started < timeout:
            if await replica.fetchval("SELECT pg_last_wal_replay_lsn() >= $1::pg_lsn", target):
                return round((time.perf_counter() - started) * 1000, 3)
            await asyncio.sleep(0.05)
    raise TimeoutError("replica did not catch up")


async def bench_ingestion(trials: int, count: int) -> dict[str, Any]:
    cluster = Cluster(max_size=4)
    runs: list[dict[str, Any]] = []
    try:
        for trial in range(trials):
            outcome = await seed(cluster, count=count, seed_value=42)
            outcome["replica_catchup_ms"] = await replica_catchup_ms()
            outcome["trial"] = trial + 1
            runs.append(outcome)
    finally:
        await cluster.close()
    sharded = [r["sharded"]["rows_per_sec"] for r in runs]
    baseline = [r["baseline"]["rows_per_sec"] for r in runs]
    return {
        "records": count,
        "trials": runs,
        "sharded_rows_per_sec_median": round(statistics.median(sharded), 1),
        "baseline_rows_per_sec_median": round(statistics.median(baseline), 1),
        "speedup": round(statistics.median(sharded) / statistics.median(baseline), 3),
        "duplicates_merged": runs[-1]["sharded"]["duplicates_merged"],
        "inserted": runs[-1]["sharded"]["inserted"],
    }


async def pruning_checks() -> list[dict[str, Any]]:
    checks: list[dict[str, Any]] = []
    async with connection(COORDINATOR) as conn:
        for region, other in ((REGION_APAC_MENA, REGION_INTL), (REGION_INTL, REGION_APAC_MENA)):
            sql = SHARD_LOCAL_LITERAL.format(fields=SELECT_FIELDS, region=region)
            raw = await conn.fetchval(f"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {sql}")
            summary = summarize(raw)
            checks.append({
                "mode": "plan-time (literal)",
                "region": region,
                "shards_scanned": summary["shards_scanned"],
                "pruned_shard": SHARD_FOR_REGION[other],
                "passed": summary["shards_scanned"] == [SHARD_FOR_REGION[region]],
                "execution_ms": summary.get("execution_ms"),
            })
        await conn.execute("SET plan_cache_mode = force_generic_plan")
        await conn.execute(f"PREPARE eg_prune(text) AS {SHARD_LOCAL_GENERIC}")
        for region, other in ((REGION_APAC_MENA, REGION_INTL), (REGION_INTL, REGION_APAC_MENA)):
            raw = await conn.fetchval(f"EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) EXECUTE eg_prune('{region}')")
            summary = summarize(raw)
            checks.append({
                "mode": "execution-time (generic plan)",
                "region": region,
                "shards_scanned": summary["shards_scanned"],
                "pruned_shard": SHARD_FOR_REGION[other],
                "subplans_removed": summary["subplans_removed"],
                "passed": summary["shards_scanned"] == [SHARD_FOR_REGION[region]] and summary["subplans_removed"] >= 1,
                "execution_ms": summary.get("execution_ms"),
            })
        await conn.execute("DEALLOCATE eg_prune")
    return checks


async def bench_shard_local(iterations: int) -> dict[str, Any]:
    results: dict[str, Any] = {}
    for region in (REGION_APAC_MENA, REGION_INTL):
        params = (region, "hackathon", *WINDOW)
        per_target: dict[str, Any] = {}
        for label, node in (("sharded_coordinator", COORDINATOR), ("shard_direct", SHARD_FOR_REGION[region]), ("baseline", BASELINE)):
            async with connection(node) as conn:
                per_target[label] = (await measure(conn, SHARD_LOCAL_QUERY, params, iterations)).as_dict()
        if region == REGION_APAC_MENA:
            async with connection(READ_REPLICA) as conn:
                per_target["read_replica"] = (await measure(conn, SHARD_LOCAL_QUERY, params, iterations)).as_dict()
        results[region] = per_target
    return {"iterations": iterations, "query": SHARD_LOCAL_QUERY.strip(), "results": results, "pruning": await pruning_checks()}


async def bench_cross_shard(iterations: int) -> dict[str, Any]:
    queries = {"group_by_region_type": GROUP_BY_REGION_TYPE, "trending_tags": GROUP_BY_TAGS, "monthly_histogram": GROUP_BY_MONTH}
    results: dict[str, Any] = {}
    for name, sql in queries.items():
        entry: dict[str, Any] = {"query": sql.strip()}
        for label, node in (("sharded_coordinator", COORDINATOR), ("baseline", BASELINE)):
            async with connection(node) as conn:
                entry[label] = (await measure(conn, sql, (), iterations, warmup=5)).as_dict()
        async with connection(COORDINATOR) as conn:
            _, summary = await explain(conn, sql, analyze=True)
        entry["shards_scanned"] = summary["shards_scanned"]
        entry["remote_sql"] = summary["remote_sql"]
        results[name] = entry
    return {"iterations": iterations, "results": results}


async def _attempt(node: str, sql: str, params: tuple = ()) -> dict[str, Any]:
    started = time.perf_counter()
    try:
        conn = await connect(node, timeout=3.0)
    except Exception as exc:
        return {"ok": False, "error": f"{type(exc).__name__}: {exc}"[:240], "ms": round((time.perf_counter() - started) * 1000, 3)}
    try:
        rows = await asyncio.wait_for(conn.fetch(sql, *params), timeout=15)
        return {"ok": True, "rows": len(rows), "ms": round((time.perf_counter() - started) * 1000, 3)}
    except Exception as exc:
        return {"ok": False, "error": f"{type(exc).__name__}: {exc}"[:240], "ms": round((time.perf_counter() - started) * 1000, 3)}
    finally:
        await conn.close()


async def bench_fault_tolerance() -> dict[str, Any]:
    apac = (REGION_APAC_MENA, "hackathon", *WINDOW)
    intl = (REGION_INTL, "hackathon", *WINDOW)
    before = {
        "apac_via_coordinator": await _attempt(COORDINATOR, SHARD_LOCAL_QUERY, apac),
        "intl_via_coordinator": await _attempt(COORDINATOR, SHARD_LOCAL_QUERY, intl),
    }
    stop_started = time.perf_counter()
    stop_node(SHARD_INTL)
    stop_ms = round((time.perf_counter() - stop_started) * 1000, 3)
    try:
        during = {
            "apac_via_coordinator": await _attempt(COORDINATOR, SHARD_LOCAL_QUERY, apac),
            "apac_trending_tags": await _attempt(
                COORDINATOR,
                "SELECT tag, count(*) FROM event_tags WHERE region_group = 'APAC_MENA' GROUP BY tag ORDER BY 2 DESC LIMIT 10",
            ),
            "apac_via_read_replica": await _attempt(READ_REPLICA, SHARD_LOCAL_QUERY, apac),
            "intl_via_coordinator": await _attempt(COORDINATOR, SHARD_LOCAL_QUERY, intl),
            "global_aggregate_via_coordinator": await _attempt(COORDINATOR, GROUP_BY_REGION_TYPE),
        }
    finally:
        restart_started = time.perf_counter()
        start_node(SHARD_INTL)
        await wait_until_up(SHARD_INTL)
        restart_ms = round((time.perf_counter() - restart_started) * 1000, 3)
    after = {
        "intl_via_coordinator": await _attempt(COORDINATOR, SHARD_LOCAL_QUERY, intl),
        "global_aggregate_via_coordinator": await _attempt(COORDINATOR, GROUP_BY_REGION_TYPE),
    }
    expectations = {
        "apac_survives_intl_outage": during["apac_via_coordinator"]["ok"] and during["apac_trending_tags"]["ok"],
        "replica_reads_survive": during["apac_via_read_replica"]["ok"],
        "intl_unavailable_during_outage": not during["intl_via_coordinator"]["ok"],
        "intl_recovers_after_restart": after["intl_via_coordinator"]["ok"] and after["global_aggregate_via_coordinator"]["ok"],
    }
    return {
        "stopped_node": SHARD_INTL,
        "stop_ms": stop_ms,
        "restart_ms": restart_ms,
        "before": before,
        "during_outage": during,
        "after_restart": after,
        "expectations": expectations,
        "passed": all(expectations.values()),
    }


async def _set_remote_estimate(enabled: bool) -> None:
    value = "true" if enabled else "false"
    async with connection(COORDINATOR) as conn:
        for server in (SHARD_INTL, SHARD_APAC_MENA):
            await conn.execute(f"ALTER SERVER {server} OPTIONS (SET use_remote_estimate '{value}')")


async def bench_remote_estimate(iterations: int) -> dict[str, Any]:
    results: dict[str, Any] = {}
    try:
        for mode in ("true", "false"):
            await _set_remote_estimate(mode == "true")
            per_query: dict[str, Any] = {}
            for region in (REGION_APAC_MENA, REGION_INTL):
                params = (region, "hackathon", *WINDOW)
                async with connection(COORDINATOR) as conn:
                    stats = (await measure(conn, SHARD_LOCAL_QUERY, params, iterations)).as_dict()
                    _, summary = await explain(conn, SHARD_LOCAL_QUERY, params)
                per_query[f"shard_local_{region.lower()}"] = {
                    **stats,
                    "shards_scanned": summary["shards_scanned"],
                }
            async with connection(COORDINATOR) as conn:
                stats = (await measure(conn, GROUP_BY_REGION_TYPE, (), max(20, iterations // 4), warmup=5)).as_dict()
                _, summary = await explain(conn, GROUP_BY_REGION_TYPE)
            per_query["group_by_region_type"] = {
                **stats,
                "shards_scanned": summary["shards_scanned"],
                "pushed_down": all("GROUP BY" in s for s in summary["remote_sql"]),
            }
            results[mode] = per_query
    finally:
        await _set_remote_estimate(True)
    return {"iterations": iterations, "results": results}


async def run(args: argparse.Namespace) -> dict[str, Any]:
    results: dict[str, Any] = {}
    print("[1/5] ingestion", flush=True)
    results["ingestion"] = await bench_ingestion(args.trials, args.records)
    results["environment"] = await environment()
    print("[2/5] shard-local latency + pruning", flush=True)
    results["shard_local"] = await bench_shard_local(args.iterations)
    print("[3/5] cross-shard aggregation", flush=True)
    results["cross_shard"] = await bench_cross_shard(max(20, args.iterations // 4))
    print("[4/5] FDW use_remote_estimate comparison", flush=True)
    results["remote_estimate"] = await bench_remote_estimate(args.iterations)
    if args.skip_fault:
        results["fault_tolerance"] = {"skipped": True}
    else:
        print("[5/5] fault tolerance", flush=True)
        results["fault_tolerance"] = await bench_fault_tolerance()
    return results


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="run_benchmarks")
    parser.add_argument("--records", type=int, default=20_000)
    parser.add_argument("--trials", type=int, default=3)
    parser.add_argument("--iterations", type=int, default=200)
    parser.add_argument("--skip-fault", action="store_true")
    args = parser.parse_args(argv)
    results = asyncio.run(run(args))
    json_path, md_path = write_reports(results)
    pruning_ok = all(c["passed"] for c in results["shard_local"]["pruning"])
    fault_ok = results["fault_tolerance"].get("passed", True)
    print(json.dumps({
        "results_json": str(json_path),
        "results_md": str(md_path),
        "pruning_passed": pruning_ok,
        "fault_tolerance_passed": fault_ok,
    }, indent=2))
    return 0 if pruning_ok and fault_ok else 1


if __name__ == "__main__":
    sys.exit(main())
