from __future__ import annotations

import statistics
import time
from dataclasses import dataclass
from typing import Any, Sequence

import asyncpg

SELECT_FIELDS = "event_id, region_group, title, event_type, start_at, country, city"

SHARD_LOCAL_QUERY = f"""
SELECT {SELECT_FIELDS}
FROM events
WHERE region_group = $1
  AND event_type = $2
  AND start_at >= $3
  AND start_at < $4
ORDER BY start_at
LIMIT 50
"""

SHARD_LOCAL_LITERAL = """
SELECT {fields}
FROM events
WHERE region_group = '{region}'
  AND event_type = 'hackathon'
  AND start_at >= '2026-06-01'
  AND start_at < '2026-09-01'
ORDER BY start_at
LIMIT 50
"""

SHARD_LOCAL_GENERIC = f"""
SELECT {SELECT_FIELDS}
FROM events
WHERE region_group = $1
  AND event_type = 'hackathon'
  AND start_at >= '2026-06-01'
  AND start_at < '2026-09-01'
ORDER BY start_at
LIMIT 50
"""

GROUP_BY_REGION_TYPE = """
SELECT region_group, event_type, count(*) AS events, min(start_at) AS first_start, max(start_at) AS last_start
FROM events
GROUP BY region_group, event_type
ORDER BY region_group, events DESC
"""

GROUP_BY_TAGS = """
SELECT tag, sum(n)::bigint AS events
FROM (
    SELECT region_group, tag, count(*) AS n
    FROM event_tags
    GROUP BY region_group, tag
) per_shard
GROUP BY tag
ORDER BY events DESC, tag
LIMIT 20
"""

GROUP_BY_MONTH = """
SELECT region_group, date_trunc('month', start_at AT TIME ZONE 'UTC') AS month, count(*) AS events
FROM events
GROUP BY region_group, date_trunc('month', start_at AT TIME ZONE 'UTC')
ORDER BY 1, 2
"""


@dataclass
class LatencyStats:
    samples: list[float]

    def as_dict(self) -> dict[str, float]:
        data = sorted(self.samples)
        return {
            "n": len(data),
            "p50_ms": round(percentile(data, 50), 3),
            "p95_ms": round(percentile(data, 95), 3),
            "p99_ms": round(percentile(data, 99), 3),
            "mean_ms": round(statistics.fmean(data), 3),
            "min_ms": round(data[0], 3),
            "max_ms": round(data[-1], 3),
        }


def percentile(sorted_values: Sequence[float], pct: float) -> float:
    if not sorted_values:
        return 0.0
    rank = (len(sorted_values) - 1) * pct / 100
    low = int(rank)
    high = min(low + 1, len(sorted_values) - 1)
    return sorted_values[low] + (sorted_values[high] - sorted_values[low]) * (rank - low)


async def measure(
    conn: asyncpg.Connection,
    sql: str,
    params: Sequence[Any] = (),
    iterations: int = 200,
    warmup: int = 20,
) -> LatencyStats:
    statement = await conn.prepare(sql)
    for _ in range(warmup):
        await statement.fetch(*params)
    samples: list[float] = []
    for _ in range(iterations):
        started = time.perf_counter()
        await statement.fetch(*params)
        samples.append((time.perf_counter() - started) * 1000)
    return LatencyStats(samples)
