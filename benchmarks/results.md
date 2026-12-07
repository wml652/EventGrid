# EventGrid Benchmark Results

Generated 2026-12-07T19:37:42+00:00 · profile `native` · PostgreSQL 18.6 · Python 3.12.16 · Windows 11 · 12 logical CPUs

Row counts at benchmark time: `shard_intl` = 10,634, `shard_apac_mena` = 8,261, `single_node_baseline` = 18,895, `read_replica` = 8,261

## 1. Parallel batch ingestion

20,000 synthetic events per trial (seed 42, ~8% planted near-duplicates), SHA-256 fingerprint + `pg_trgm` fuzzy dedup + `INSERT ... ON CONFLICT DO UPDATE`. Sharded = both shards written concurrently by the ingestion coordinator; baseline = one monolithic node.

| Trial | Sharded rows/s | Baseline rows/s | Sharded s | Baseline s | Duplicates merged | Replica catch-up ms |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | 8,133.4 | 2,196.5 | 2.459 | 9.105 | 1648 | 61.818 |
| 2 | 4,736.7 | 2,673.2 | 4.222 | 7.482 | 1648 | 64.071 |
| 3 | 4,463.8 | 2,411.7 | 4.48 | 8.293 | 1648 | 54.214 |

**Median: sharded 4,736.7 rows/s vs baseline 2,411.7 rows/s → 1.964x.** 18,352 unique events stored, 1,648 duplicates merged.

## 2. Shard-local filtered query latency

200 iterations per target (prepared statement, warm cache).

```sql
SELECT event_id, region_group, title, event_type, start_at, country, city
FROM events
WHERE region_group = $1
  AND event_type = $2
  AND start_at >= $3
  AND start_at < $4
ORDER BY start_at
LIMIT 50
```

| Region | Target | P50 ms | P95 ms | P99 ms | Mean ms |
| --- | --- | --- | --- | --- | --- |
| APAC_MENA | sharded_coordinator | 2.761 | 3.681 | 4.181 | 2.882 |
| APAC_MENA | shard_direct | 0.627 | 0.853 | 0.914 | 0.647 |
| APAC_MENA | baseline | 0.799 | 1.3 | 1.501 | 0.881 |
| APAC_MENA | read_replica | 0.353 | 0.767 | 0.865 | 0.423 |
| INTL | sharded_coordinator | 2.583 | 3.543 | 3.814 | 2.738 |
| INTL | shard_direct | 0.586 | 0.861 | 0.936 | 0.648 |
| INTL | baseline | 0.753 | 1.009 | 1.126 | 0.761 |

### Partition pruning assertions (`EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)`)

| Mode | Filter region | Shards scanned | Expected pruned | Subplans removed | Result |
| --- | --- | --- | --- | --- | --- |
| plan-time (literal) | APAC_MENA | shard_apac_mena | shard_intl | - | PASS |
| plan-time (literal) | INTL | shard_intl | shard_apac_mena | - | PASS |
| execution-time (generic plan) | APAC_MENA | shard_apac_mena | shard_intl | 1 | PASS |
| execution-time (generic plan) | INTL | shard_intl | shard_apac_mena | 1 | PASS |

## 3. Cross-shard GROUP BY aggregation

50 iterations per target.

| Query | Sharded P50 ms | Sharded P95 ms | Baseline P50 ms | Baseline P95 ms | Shards scanned |
| --- | --- | --- | --- | --- | --- |
| group_by_region_type | 10.03 | 15.941 | 7.169 | 9.548 | shard_apac_mena, shard_intl |
| trending_tags | 21.008 | 23.222 | 16.992 | 19.752 | shard_apac_mena, shard_intl |
| monthly_histogram | 45.141 | 47.487 | 8.499 | 11.009 | shard_apac_mena, shard_intl |

Remote SQL pushed to each shard:

- `group_by_region_type`: `SELECT region_group, event_type, count(*), min(start_at), max(start_at) FROM public.events GROUP BY 1, 2`
- `trending_tags`: `SELECT region_group, tag, count(*) FROM public.event_tags GROUP BY 1, 2`
- `monthly_histogram`: `SELECT region_group, start_at FROM public.events`

## 4. Fault tolerance (`shard_intl` stopped)

| Phase | Probe | Outcome | ms | Detail |
| --- | --- | --- | --- | --- |
| before | apac_via_coordinator | ok | 103.75 | 50 rows |
| before | intl_via_coordinator | ok | 91.578 | 50 rows |
| during_outage | apac_via_coordinator | ok | 229.3 | 50 rows |
| during_outage | apac_trending_tags | ok | 192.497 | 10 rows |
| during_outage | apac_via_read_replica | ok | 74.863 | 50 rows |
| during_outage | intl_via_coordinator | error | 4149.888 | ClientCannotConnectError: could not connect to server "shard_intl" |
| during_outage | global_aggregate_via_coordinator | error | 4209.686 | ClientCannotConnectError: could not connect to server "shard_intl" |
| after_restart | intl_via_coordinator | ok | 125.161 | 50 rows |
| after_restart | global_aggregate_via_coordinator | ok | 181.683 | 16 rows |

Stop took 1305.336 ms, restart + ready took 1228.612 ms.

| Expectation | Result |
| --- | --- |
| apac_survives_intl_outage | PASS |
| replica_reads_survive | PASS |
| intl_unavailable_during_outage | PASS |
| intl_recovers_after_restart | PASS |
