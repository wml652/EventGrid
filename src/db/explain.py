from __future__ import annotations

import json
import re
from typing import Any, Iterator, Sequence

import asyncpg

from src.config import SHARD_APAC_MENA, SHARD_INTL

RELATION_SHARDS = {
    "events_intl": SHARD_INTL,
    "event_tags_intl": SHARD_INTL,
    "events_apac_mena": SHARD_APAC_MENA,
    "event_tags_apac_mena": SHARD_APAC_MENA,
}
ALL_SHARDS = (SHARD_INTL, SHARD_APAC_MENA)
_RELATION_TOKEN = re.compile(r"\b(?:public\.)?(events_intl|events_apac_mena|event_tags_intl|event_tags_apac_mena)\b")


def _load(raw: Any) -> dict[str, Any]:
    data = json.loads(raw) if isinstance(raw, str) else raw
    return data[0] if isinstance(data, list) else data


def walk(node: dict[str, Any]) -> Iterator[dict[str, Any]]:
    yield node
    for child in node.get("Plans", []) or []:
        yield from walk(child)


def summarize(raw_plan: Any) -> dict[str, Any]:
    document = _load(raw_plan)
    root = document["Plan"]
    relations: list[str] = []
    remote_sql: list[str] = []
    node_types: list[str] = []
    subplans_removed = 0
    for node in walk(root):
        node_types.append(node.get("Node Type", ""))
        subplans_removed += int(node.get("Subplans Removed", 0) or 0)
        if node.get("Node Type") == "Foreign Scan":
            names = []
            if node.get("Relation Name"):
                names.append(node["Relation Name"])
            names.extend(_RELATION_TOKEN.findall(node.get("Relations", "") or ""))
            for name in names:
                if name not in relations:
                    relations.append(name)
            if node.get("Remote SQL"):
                remote_sql.append(node["Remote SQL"])
    scanned = sorted({RELATION_SHARDS[r] for r in relations if r in RELATION_SHARDS})
    summary: dict[str, Any] = {
        "shards_scanned": scanned,
        "shards_pruned": [s for s in ALL_SHARDS if s not in scanned],
        "foreign_relations": relations,
        "subplans_removed": subplans_removed,
        "remote_sql": remote_sql,
        "top_node": root.get("Node Type"),
        "node_types": node_types,
    }
    if "Execution Time" in document:
        summary["execution_ms"] = document["Execution Time"]
        summary["planning_ms"] = document.get("Planning Time")
        summary["shared_hit_blocks"] = sum(int(n.get("Shared Hit Blocks", 0) or 0) for n in walk(root))
    return summary


async def explain(
    conn: asyncpg.Connection,
    sql: str,
    params: Sequence[Any] = (),
    analyze: bool = False,
) -> tuple[dict[str, Any], dict[str, Any]]:
    options = "ANALYZE, BUFFERS, VERBOSE, FORMAT JSON" if analyze else "VERBOSE, FORMAT JSON"
    raw = await conn.fetchval(f"EXPLAIN ({options}) {sql}", *params)
    document = _load(raw)
    return document, summarize(document)


def scans_only(summary: dict[str, Any], shard: str) -> bool:
    return summary["shards_scanned"] == [shard]
