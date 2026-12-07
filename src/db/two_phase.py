from __future__ import annotations

import json
import time
import uuid
from dataclasses import dataclass, field

import asyncpg

from src.config import COORDINATOR, REGIONS, SHARD_APAC_MENA, SHARD_INTL, Settings, get_settings
from src.db.pools import connect
from src.db.routing import shard_for_region

GID_PREFIX = "eg_"
FAILURE_POINTS = ("before_prepare", "after_prepare_source", "after_prepare_all", "after_decision")


class TransferError(RuntimeError):
    pass


class SimulatedCrash(RuntimeError):
    pass


class CoordinatorCrash(SimulatedCrash):
    pass


@dataclass
class TransferResult:
    gid: str
    event_id: uuid.UUID
    from_region: str
    to_region: str
    status: str
    tags_moved: int = 0
    phases_ms: dict[str, float] = field(default_factory=dict)

    def as_dict(self) -> dict[str, object]:
        return {
            "gid": self.gid,
            "event_id": str(self.event_id),
            "from_region": self.from_region,
            "to_region": self.to_region,
            "status": self.status,
            "tags_moved": self.tags_moved,
            "phases_ms": {k: round(v, 3) for k, v in self.phases_ms.items()},
        }


def _gid() -> str:
    return f"{GID_PREFIX}{uuid.uuid4().hex}"


def _quote(gid: str) -> str:
    if not gid.startswith(GID_PREFIX) or not gid[len(GID_PREFIX):].isalnum():
        raise ValueError(f"invalid gid {gid!r}")
    return f"'{gid}'"


class TwoPhaseCommitManager:
    def __init__(self, settings: Settings | None = None) -> None:
        self.settings = settings or get_settings()

    async def _connect(self, node: str) -> asyncpg.Connection:
        return await connect(node, self.settings)

    async def locate(self, event_id: uuid.UUID) -> str | None:
        for region in REGIONS:
            conn = await self._connect(shard_for_region(region))
            try:
                found = await conn.fetchval(
                    "SELECT 1 FROM events WHERE region_group = $1 AND event_id = $2", region, event_id
                )
            finally:
                await conn.close()
            if found:
                return region
        return None

    async def transfer(self, event_id: uuid.UUID, to_region: str, fail_at: str | None = None) -> TransferResult:
        if to_region not in REGIONS:
            raise ValueError(f"unknown region {to_region!r}")
        if fail_at is not None and fail_at not in FAILURE_POINTS:
            raise ValueError(f"unknown failure point {fail_at!r}")
        from_region = await self.locate(event_id)
        if from_region is None:
            raise LookupError(f"event {event_id} not found on any shard")
        if from_region == to_region:
            raise TransferError(f"event {event_id} already in {to_region}")
        source_node = shard_for_region(from_region)
        target_node = shard_for_region(to_region)
        gid = _gid()
        result = TransferResult(gid, event_id, from_region, to_region, status="pending")
        coord = await self._connect(COORDINATOR)
        source = await self._connect(source_node)
        target = await self._connect(target_node)
        prepared: list[tuple[str, asyncpg.Connection]] = []
        clock = time.perf_counter()

        def mark(phase: str) -> None:
            nonlocal clock
            now = time.perf_counter()
            result.phases_ms[phase] = (now - clock) * 1000
            clock = now

        try:
            await coord.execute(
                "INSERT INTO dtx_log (gid, event_id, from_region, to_region, decision, participants) "
                "VALUES ($1, $2, $3, $4, 'pending', $5)",
                gid, event_id, from_region, to_region, [source_node, target_node],
            )
            await source.execute("BEGIN")
            row = await source.fetchrow(
                "SELECT * FROM events WHERE region_group = $1 AND event_id = $2 FOR UPDATE", from_region, event_id
            )
            if row is None:
                raise TransferError(f"event {event_id} vanished from {from_region}")
            tags = [r["tag"] for r in await source.fetch(
                "SELECT tag FROM event_tags WHERE region_group = $1 AND event_id = $2", from_region, event_id
            )]
            await source.execute("DELETE FROM event_tags WHERE region_group = $1 AND event_id = $2", from_region, event_id)
            await source.execute("DELETE FROM events WHERE region_group = $1 AND event_id = $2", from_region, event_id)
            await target.execute("BEGIN")
            record = dict(row)
            extra = record["extra_attributes"]
            extra = json.loads(extra) if isinstance(extra, str) else dict(extra or {})
            extra["transferred_from"] = from_region
            extra["transfer_gid"] = gid
            record.update(region_group=to_region, extra_attributes=json.dumps(extra))
            columns = list(record.keys())
            placeholders = ", ".join(f"${i}" for i in range(1, len(columns) + 1))
            await target.execute(
                f"INSERT INTO events ({', '.join(columns)}) VALUES ({placeholders})", *record.values()
            )
            if tags:
                await target.executemany(
                    "INSERT INTO event_tags (region_group, event_id, tag) VALUES ($1, $2, $3)",
                    [(to_region, event_id, t) for t in tags],
                )
            result.tags_moved = len(tags)
            mark("work")
            if fail_at == "before_prepare":
                raise SimulatedCrash("injected failure before prepare")
            await source.execute(f"PREPARE TRANSACTION {_quote(gid)}")
            prepared.append((source_node, source))
            if fail_at == "after_prepare_source":
                raise SimulatedCrash("injected failure after source prepared")
            await target.execute(f"PREPARE TRANSACTION {_quote(gid)}")
            prepared.append((target_node, target))
            mark("prepare")
            if fail_at == "after_prepare_all":
                raise SimulatedCrash("injected failure after all participants prepared")
            await coord.execute("UPDATE dtx_log SET decision = 'commit', decided_at = now() WHERE gid = $1", gid)
            mark("decision")
            if fail_at == "after_decision":
                raise CoordinatorCrash("injected coordinator crash after commit decision")
            for _, conn in prepared:
                await conn.execute(f"COMMIT PREPARED {_quote(gid)}")
            await coord.execute("UPDATE dtx_log SET resolved_at = now() WHERE gid = $1", gid)
            mark("commit")
            result.status = "committed"
            return result
        except CoordinatorCrash:
            result.status = "in_doubt"
            raise
        except BaseException:
            await self._abort(gid, coord, source, target, prepared)
            result.status = "aborted"
            raise
        finally:
            for conn in (source, target, coord):
                if not conn.is_closed():
                    await conn.close()

    async def _abort(
        self,
        gid: str,
        coord: asyncpg.Connection,
        source: asyncpg.Connection,
        target: asyncpg.Connection,
        prepared: list[tuple[str, asyncpg.Connection]],
    ) -> None:
        prepared_conns = {id(c) for _, c in prepared}
        for conn in (source, target):
            if conn.is_closed():
                continue
            try:
                if id(conn) in prepared_conns:
                    await conn.execute(f"ROLLBACK PREPARED {_quote(gid)}")
                elif conn.is_in_transaction():
                    await conn.execute("ROLLBACK")
            except asyncpg.PostgresError:
                pass
        if not coord.is_closed():
            await coord.execute(
                "UPDATE dtx_log SET decision = 'abort', decided_at = now(), resolved_at = now() WHERE gid = $1", gid
            )

    async def in_doubt(self) -> dict[str, list[str]]:
        found: dict[str, list[str]] = {}
        for node in (SHARD_INTL, SHARD_APAC_MENA):
            conn = await self._connect(node)
            try:
                rows = await conn.fetch(
                    "SELECT gid FROM pg_prepared_xacts WHERE database = current_database() AND gid LIKE $1 ORDER BY prepared",
                    f"{GID_PREFIX}%",
                )
            finally:
                await conn.close()
            found[node] = [r["gid"] for r in rows]
        return found

    async def recover(self) -> list[dict[str, str]]:
        actions: list[dict[str, str]] = []
        pending = await self.in_doubt()
        if not any(pending.values()):
            return actions
        coord = await self._connect(COORDINATOR)
        try:
            for node, gids in pending.items():
                conn = await self._connect(node)
                try:
                    for gid in gids:
                        decision = await coord.fetchval("SELECT decision FROM dtx_log WHERE gid = $1", gid)
                        verb = "COMMIT" if decision == "commit" else "ROLLBACK"
                        await conn.execute(f"{verb} PREPARED {_quote(gid)}")
                        actions.append({"node": node, "gid": gid, "action": verb.lower()})
                finally:
                    await conn.close()
            for gid in {a["gid"] for a in actions}:
                await coord.execute(
                    "UPDATE dtx_log SET resolved_at = now(), "
                    "decision = CASE WHEN decision = 'pending' THEN 'abort' ELSE decision END WHERE gid = $1",
                    gid,
                )
        finally:
            await coord.close()
        return actions
