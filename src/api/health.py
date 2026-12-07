from __future__ import annotations

import asyncio
import time
from typing import Any

from src.config import (
    BASELINE,
    COORDINATOR,
    NODE_NAMES,
    READ_REPLICA,
    SHARD_APAC_MENA,
    SHARD_INTL,
    Settings,
    get_settings,
)
from src.db.pools import connect

ROLES = {
    COORDINATOR: "query router / postgres_fdw / ingestion coordinator",
    SHARD_INTL: "worker shard (INTL, 4 hash buckets)",
    SHARD_APAC_MENA: "worker shard (APAC_MENA, 4 hash buckets) + WAL primary",
    READ_REPLICA: "hot standby streaming from shard_apac_mena",
    BASELINE: "unsharded single-node baseline",
}

DATA_NODES = (SHARD_INTL, SHARD_APAC_MENA, READ_REPLICA, BASELINE)


def _plain(row: Any) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for key, value in dict(row).items():
        if hasattr(value, "total_seconds"):
            out[key] = round(value.total_seconds() * 1000, 3)
        elif value is not None and not isinstance(value, (int, float, str, bool, list, dict)):
            out[key] = str(value)
        else:
            out[key] = value
    return out


async def node_status(node: str, settings: Settings, timeout: float = 2.0) -> dict[str, Any]:
    cfg = settings.node(node)
    started = time.perf_counter()
    info: dict[str, Any] = {"node": node, "role": ROLES[node], "host": cfg.host, "port": cfg.port}
    try:
        conn = await asyncio.wait_for(connect(node, settings, timeout=timeout), timeout=timeout + 0.5)
    except Exception as exc:
        info.update(status="down", error=f"{type(exc).__name__}: {exc}"[:300])
        return info
    try:
        row = await conn.fetchrow(
            "SELECT split_part(version(), ' ', 2) AS version, pg_is_in_recovery() AS in_recovery, "
            "current_setting('wal_level') AS wal_level, current_setting('max_prepared_transactions')::int AS max_prepared"
        )
        info.update(status="up", latency_ms=round((time.perf_counter() - started) * 1000, 2), **dict(row))
        if node in DATA_NODES:
            counts = await conn.fetch("SELECT region_group, count(*)::bigint AS n FROM events GROUP BY 1 ORDER BY 1")
            info["rows"] = {r["region_group"]: r["n"] for r in counts}
            info["prepared_xacts"] = await conn.fetchval("SELECT count(*) FROM pg_prepared_xacts")
        if node == SHARD_APAC_MENA:
            info["replication"] = [
                _plain(r)
                for r in await conn.fetch(
                    "SELECT application_name, client_addr, state, sync_state, sent_lsn, replay_lsn, "
                    "pg_wal_lsn_diff(sent_lsn, replay_lsn)::bigint AS lag_bytes, write_lag, flush_lag, replay_lag "
                    "FROM pg_stat_replication"
                )
            ]
        if node in (SHARD_INTL, SHARD_APAC_MENA):
            info["subscriptions"] = [
                _plain(r)
                for r in await conn.fetch(
                    "SELECT subname, pid IS NOT NULL AS active, received_lsn, latest_end_time FROM pg_stat_subscription"
                )
            ]
        if node == READ_REPLICA:
            row = await conn.fetchrow(
                "SELECT pg_last_wal_receive_lsn() AS receive_lsn, pg_last_wal_replay_lsn() AS replay_lsn, "
                "pg_last_xact_replay_timestamp() AS last_replay, "
                "EXTRACT(EPOCH FROM now() - pg_last_xact_replay_timestamp())::float AS replay_age_s"
            )
            info["standby"] = _plain(row)
        if node == COORDINATOR:
            info["foreign_servers"] = [
                _plain(r)
                for r in await conn.fetch(
                    "SELECT srvname, array_to_string(srvoptions, ', ') AS options FROM pg_foreign_server ORDER BY 1"
                )
            ]
    except Exception as exc:
        info.update(status="degraded", error=f"{type(exc).__name__}: {exc}"[:300])
    finally:
        await conn.close()
    return info


async def audit_logs(settings: Settings, limit: int = 10) -> list[dict[str, Any]]:
    try:
        conn = await connect(COORDINATOR, settings, timeout=2.0)
    except Exception:
        return []
    try:
        rows = await conn.fetch(
            "SELECT audit_id, target_domain, records_fetched, duplicates_merged, shard_routing_ms::float AS shard_routing_ms, "
            "rows_intl, rows_apac_mena, status, error, executed_at FROM scrape_audit_logs ORDER BY executed_at DESC LIMIT $1",
            limit,
        )
        return [_plain(r) for r in rows]
    finally:
        await conn.close()


async def cluster_health(settings: Settings | None = None, audit_limit: int = 10) -> dict[str, Any]:
    settings = settings or get_settings()
    nodes, logs = await asyncio.gather(
        asyncio.gather(*(node_status(n, settings) for n in NODE_NAMES)),
        audit_logs(settings, audit_limit),
    )
    up = sum(1 for n in nodes if n["status"] == "up")
    apac = next(n for n in nodes if n["node"] == SHARD_APAC_MENA)
    lag = [r.get("lag_bytes") for r in apac.get("replication", [])]
    return {
        "profile": settings.profile,
        "status": "healthy" if up == len(nodes) else ("degraded" if up else "down"),
        "nodes_up": up,
        "nodes_total": len(nodes),
        "replication_lag_bytes": lag[0] if lag else None,
        "nodes": list(nodes),
        "scrape_audit_logs": logs,
    }
