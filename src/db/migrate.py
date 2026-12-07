from __future__ import annotations

import asyncio
import re
import sys
import time
from pathlib import Path

import asyncpg

from src.config import (
    BASELINE,
    COORDINATOR,
    READ_REPLICA,
    REGION_APAC_MENA,
    REGION_INTL,
    ROOT,
    SHARD_APAC_MENA,
    SHARD_INTL,
    Settings,
    get_settings,
)
from src.db.pools import connection

MIGRATIONS = ROOT / "db" / "migrations"
NON_TRANSACTIONAL = ("subscription",)
SHARD_REGIONS = {SHARD_INTL: REGION_INTL, SHARD_APAC_MENA: REGION_APAC_MENA}
PLACEHOLDER = re.compile(r"\{\{(\w+)\}\}")


def template_vars(node: str, settings: Settings) -> dict[str, str]:
    coordinator = settings.node(COORDINATOR)
    intl = settings.node(SHARD_INTL)
    apac = settings.node(SHARD_APAC_MENA)
    values = {
        "user": coordinator.user,
        "password": coordinator.password,
        "database": coordinator.database,
        "shard_intl_host": intl.internal_host,
        "shard_intl_port": str(intl.internal_port),
        "shard_apac_mena_host": apac.internal_host,
        "shard_apac_mena_port": str(apac.internal_port),
        "coordinator_conninfo": coordinator.internal_conninfo,
    }
    region = SHARD_REGIONS.get(node)
    if region:
        values["region"] = region
        values["region_slug"] = region.lower()
    return values


def render(sql: str, values: dict[str, str]) -> str:
    def replace(match: re.Match[str]) -> str:
        key = match.group(1)
        if key not in values:
            raise KeyError(f"missing template value {key}")
        return values[key]

    return PLACEHOLDER.sub(replace, sql)


def files_for(role: str, start: int = 0, stop: int = 10_000) -> list[Path]:
    selected = []
    for path in sorted((MIGRATIONS / role).glob("*.sql")):
        number = int(path.name.split("_", 1)[0])
        if start <= number <= stop:
            selected.append(path)
    return selected


async def ensure_ledger(conn: asyncpg.Connection) -> None:
    await conn.execute(
        "CREATE TABLE IF NOT EXISTS schema_migrations ("
        "filename text PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now())"
    )


async def apply(node: str, role: str, paths: list[Path], settings: Settings) -> list[str]:
    applied: list[str] = []
    values = template_vars(node, settings)
    async with connection(node, settings, timeout=15) as conn:
        await ensure_ledger(conn)
        done = {r["filename"] for r in await conn.fetch("SELECT filename FROM schema_migrations")}
        for path in paths:
            key = f"{role}/{path.name}"
            if key in done:
                continue
            sql = render(path.read_text(encoding="utf-8"), values)
            if any(marker in path.name for marker in NON_TRANSACTIONAL):
                await conn.execute(sql)
                await conn.execute("INSERT INTO schema_migrations (filename) VALUES ($1)", key)
            else:
                async with conn.transaction():
                    await conn.execute(sql)
                    await conn.execute("INSERT INTO schema_migrations (filename) VALUES ($1)", key)
            applied.append(key)
    return applied


async def wait_for_replica(settings: Settings, timeout: float = 60.0) -> dict[str, object]:
    deadline = time.monotonic() + timeout
    async with connection(SHARD_APAC_MENA, settings) as primary:
        target = await primary.fetchval("SELECT pg_current_wal_lsn()")
    async with connection(READ_REPLICA, settings) as replica:
        while time.monotonic() < deadline:
            replayed = await replica.fetchval("SELECT pg_last_wal_replay_lsn()")
            caught_up = await replica.fetchval("SELECT $1::pg_lsn >= $2::pg_lsn", replayed, target)
            if caught_up:
                tables = await replica.fetchval(
                    "SELECT count(*) FROM pg_tables WHERE schemaname = 'public' AND tablename LIKE 'events%'"
                )
                return {"replayed_lsn": str(replayed), "events_tables": tables}
            await asyncio.sleep(0.5)
    raise TimeoutError("read replica did not catch up")


async def wait_for_subscriptions(settings: Settings, timeout: float = 60.0) -> None:
    deadline = time.monotonic() + timeout
    async with connection(COORDINATOR, settings) as coord:
        expected = await coord.fetchval("SELECT count(*) FROM platforms")
    for shard in (SHARD_INTL, SHARD_APAC_MENA):
        async with connection(shard, settings) as conn:
            while True:
                count = await conn.fetchval("SELECT count(*) FROM platforms")
                if count >= expected:
                    break
                if time.monotonic() > deadline:
                    raise TimeoutError(f"subscription on {shard} did not sync")
                await asyncio.sleep(0.5)


async def verify(settings: Settings) -> dict[str, object]:
    async with connection(COORDINATOR, settings) as conn:
        foreign = await conn.fetch(
            "SELECT c.relname, s.srvname FROM pg_foreign_table f "
            "JOIN pg_class c ON c.oid = f.ftrelid JOIN pg_foreign_server s ON s.oid = f.ftserver ORDER BY 1"
        )
    async with connection(SHARD_APAC_MENA, settings) as conn:
        replication = await conn.fetch("SELECT application_name, state, sync_state FROM pg_stat_replication")
    return {
        "foreign_tables": {r["relname"]: r["srvname"] for r in foreign},
        "replication": [dict(r) for r in replication],
    }


async def migrate_all(settings: Settings | None = None) -> dict[str, object]:
    settings = settings or get_settings()
    report: dict[str, object] = {}
    report["coordinator_reference"] = await apply(COORDINATOR, "coordinator", files_for("coordinator", 1, 2), settings)
    for shard in (SHARD_INTL, SHARD_APAC_MENA):
        report[shard] = await apply(shard, "shard", files_for("shard"), settings)
    report["coordinator_fdw"] = await apply(COORDINATOR, "coordinator", files_for("coordinator", 3), settings)
    report[BASELINE] = await apply(BASELINE, "baseline", files_for("baseline"), settings)
    await wait_for_subscriptions(settings)
    report[READ_REPLICA] = await wait_for_replica(settings)
    report["verify"] = await verify(settings)
    return report


def main() -> int:
    report = asyncio.run(migrate_all())
    for key, value in report.items():
        print(f"{key}: {value}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
