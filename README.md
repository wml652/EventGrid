# EventGrid

EventGrid is a horizontally sharded PostgreSQL system that aggregates tech events (hackathons, conferences, meetups) from public feeds in real time. It was built for an Advanced Database Management Systems course. It demonstrates hybrid LIST → HASH partitioning across worker nodes, query routing through `postgres_fdw`, partition pruning, logically replicated reference tables, two-phase commit for cross-shard moves, a WAL streaming hot standby, and a reproducible benchmark against an unsharded baseline.

## Contents

- [Architecture](#architecture)
- [Data model and sharding](#data-model-and-sharding)
- [Quickstart (native, single laptop)](#quickstart-native-single-laptop)
- [Quickstart (Docker)](#quickstart-docker)
- [Multi-laptop LAN setup](#multi-laptop-lan-setup)
- [Ingestion and deduplication](#ingestion-and-deduplication)
- [Two-phase commit](#two-phase-commit)
- [API and dashboard](#api-and-dashboard)
- [Benchmark results](#benchmark-results)
- [Tests](#tests)
- [Project layout](#project-layout)

## Architecture

```mermaid
flowchart LR
    subgraph Sources["Public feeds"]
        DP["Devpost API"]
        MLH["MLH season pages"]
        CT["confs.tech data (GitHub)"]
        GEN["Synthetic generator<br/>25k+ events"]
    end

    subgraph App["Python services"]
        ETL["Async scrapers + ETL<br/>SHA-256 + pg_trgm dedup"]
        API["FastAPI + dashboard"]
        TPC["TwoPhaseCommitManager"]
    end

    subgraph Cluster["PostgreSQL cluster"]
        C[("coordinator<br/>router · postgres_fdw<br/>ref-table publisher · dtx_log")]
        SI[("shard_intl<br/>events HASH x4")]
        SA[("shard_apac_mena<br/>events HASH x4")]
        RR[("read_replica<br/>hot standby")]
        B[("single_node_baseline<br/>monolith")]
    end

    DP & MLH & CT & GEN --> ETL
    ETL -- "routed upserts (INTL)" --> SI
    ETL -- "routed upserts (APAC_MENA)" --> SA
    ETL -- "same workload" --> B
    ETL -- "audit + organizations" --> C
    API -- "reads / EXPLAIN" --> C
    API -- "replica reads" --> RR
    TPC -- "PREPARE / COMMIT PREPARED" --> SI & SA
    TPC -- "decision log" --> C
    C -- "postgres_fdw foreign partitions" --> SI & SA
    C -. "logical replication<br/>platforms, organizations" .-> SI & SA
    SA == "WAL streaming (physical slot)" ==> RR
```

| Node | Native port | Docker port | Role |
| --- | --- | --- | --- |
| `coordinator` | 5433 | 5432 | Query router, `postgres_fdw` host, ingestion coordinator, reference-table publisher, 2PC decision log |
| `shard_intl` | 5434 | 5433 | Worker that stores `INTL` rows, hash-partitioned into 4 buckets |
| `shard_apac_mena` | 5435 | 5434 | Worker that stores `APAC_MENA` rows, hash-partitioned into 4 buckets. It is also the WAL primary for the replica |
| `read_replica` | 5436 | 5435 | Hot standby that streams WAL from `shard_apac_mena` (`hot_standby = on`) |
| `single_node_baseline` | 5437 | 5436 | Unsharded monolith with the same schema and indexes, used for apples-to-apples comparison |

The native profile moves every port up by one so it can run next to an existing PostgreSQL on 5432.

## Data model and sharding

```mermaid
flowchart TB
    E["coordinator: events<br/>PARTITION BY LIST (region_group)"]
    E --> FI["events_intl<br/>FOREIGN TABLE → shard_intl"]
    E --> FA["events_apac_mena<br/>FOREIGN TABLE → shard_apac_mena"]
    FI --> I["shard_intl: events<br/>PARTITION BY HASH (event_id)"]
    FA --> A["shard_apac_mena: events<br/>PARTITION BY HASH (event_id)"]
    I --> I0["events_h0"] & I1["events_h1"] & I2["events_h2"] & I3["events_h3"]
    A --> A0["events_h0"] & A1["events_h1"] & A2["events_h2"] & A3["events_h3"]
```

- **Hybrid list-hash partitioning.** On the coordinator, `events` and `event_tags` are `PARTITION BY LIST (region_group)`. Each list partition is a `postgres_fdw` foreign table. On its shard, the matching table is `PARTITION BY HASH (event_id)` with modulus 4. A `CHECK (region_group = '<region>')` constraint stops a row from landing on the wrong shard.
- **Foreign servers.** Both servers use `use_remote_estimate 'true'`, `fetch_size '1000'` and `async_capable 'true'`. The coordinator also enables `enable_partitionwise_join` and `enable_partitionwise_aggregate`. Together these push joins and per-shard `GROUP BY` down to the workers.
- **Replicated reference tables.** `platforms` and `organizations` are mastered on the coordinator and published as `ref_pub`. Each shard subscribes (`ref_sub_intl`, `ref_sub_apac_mena`), so joins against them run locally on the shard with no network shuffle. The read replica inherits them through WAL.
- **Indexes.** The schema enables `pg_trgm` and `uuid-ossp`. It has a GIN index on `extra_attributes` (JSONB), a GIN index on `title gin_trgm_ops`, a B-tree on `(region_group, start_at)` and a B-tree on `(event_type, start_at)`.
- **Dedup key.** The unique constraint is `UNIQUE (region_group, event_id, fingerprint_hash)`, and `event_id = uuid5(fingerprint)`. Identical events therefore always collide on the same key.
- **2PC.** `max_prepared_transactions = 64` is set on the coordinator, both shards and the replica.

Migrations live in `db/migrations/{coordinator,shard,baseline}`. `python -m src.db.migrate` applies them in dependency order:

1. Coordinator extensions and reference tables.
2. Shard schema and subscriptions.
3. FDW servers and partitioned tables.
4. Baseline schema.

It then waits for the subscriptions and the replica to catch up and verifies both. The replica is never migrated directly, because it receives the schema through WAL.

## Quickstart (native, single laptop)

This needs PostgreSQL 16+ binaries (`initdb`, `pg_ctl`, `pg_basebackup`) and Python 3.12. On Windows the PostgreSQL installer's `bin` directory is detected automatically. Elsewhere, put it on `PATH` or set `EVENTGRID_PG_BIN`.

```bash
python -m uv venv --python 3.12 .venv
python -m uv pip install --python .venv/Scripts/python.exe -r requirements.txt

.venv/Scripts/python -m scripts.native_cluster up
.venv/Scripts/python -m src.db.migrate
.venv/Scripts/python -m src.scraper.run_scrape
.venv/Scripts/python -m src.scraper.seed --count 20000
.venv/Scripts/python -m pytest -v
.venv/Scripts/python -m src.benchmark.run_benchmarks
.venv/Scripts/python -m uvicorn src.api.main:app --port 8000
```

`native_cluster up` creates five independent clusters under the gitignored `.pg_cluster/` directory. It sets them up with `initdb --auth=scram-sha-256`, writes each node's `eventgrid.conf` and `pg_hba.conf`, and starts them with `pg_ctl`. It builds the replica with `pg_basebackup -R -X stream -C -S replica_slot`. Other subcommands are `status`, `down`, `reset`, `stop-node <name>` and `start-node <name>`. The same commands are wrapped by `scripts/native_cluster.ps1` and `scripts/native_cluster.sh`.

On Linux or macOS, use `.venv/bin/python` in place of `.venv/Scripts/python`.

## Quickstart (Docker)

```bash
docker compose up -d --build
export EVENTGRID_PROFILE=docker
python -m src.db.migrate
python -m src.scraper.run_scrape
python -m src.scraper.seed --count 20000
pytest -v
python -m src.benchmark.run_benchmarks
uvicorn src.api.main:app --port 8000
```

Compose builds one `postgres:16` image with role-specific config files from `infra/postgres/`. Inside the Docker network the FDW servers and subscriptions use service names (`shard_intl:5432`, `coordinator:5432`). The replica's entrypoint runs `pg_basebackup` from `shard_apac_mena` on first boot. In the docker profile, the fault-tolerance benchmark uses `docker compose stop/start shard_intl`.

## Multi-laptop LAN setup

Each laptop runs one role over Wi-Fi or Ethernet. The example below uses `192.168.1.0/24`.

```mermaid
flowchart LR
    L1["Laptop A<br/>coordinator + API"] -- "FDW / 5432" --> L2["Laptop B<br/>shard_intl"]
    L1 -- "FDW / 5432" --> L3["Laptop C<br/>shard_apac_mena"]
    L3 == "WAL stream" ==> L4["Laptop D<br/>read_replica"]
    L1 -. "logical repl" .-> L2 & L3
    L1 --> L5["Laptop E<br/>single_node_baseline"]
```

1. **On every Ubuntu or WSL2 laptop**, install PostgreSQL 16 and configure its role:
   ```bash
   sudo bash scripts/setup_lan_node.sh shard_intl --subnet 192.168.1.0/24
   sudo bash scripts/setup_lan_node.sh shard_apac_mena --subnet 192.168.1.0/24
   sudo bash scripts/setup_lan_node.sh coordinator --subnet 192.168.1.0/24
   sudo bash scripts/setup_lan_node.sh single_node_baseline --subnet 192.168.1.0/24
   sudo bash scripts/setup_lan_node.sh read_replica --subnet 192.168.1.0/24 --primary-host <laptop-C-ip>
   ```
   The script writes `conf.d/eventgrid.conf` (`listen_addresses='*'`, `wal_level`, `max_prepared_transactions = 64`, `hot_standby`). It also adds `pg_hba` rules for the subnet, including `replication`, creates the `eventgrid` database and opens the port in `ufw`. For the replica role it takes a fresh base backup with a physical slot.
2. **On WSL2**, either forward the port from Windows (`netsh interface portproxy add v4tov4 listenport=5432 connectport=5432 connectaddress=<wsl-ip>`) or enable mirrored networking. Also allow TCP 5432 in Windows Firewall.
3. **On a native Windows laptop**, run `scripts/native_cluster.ps1 up`. Then set `listen_addresses = '*'` in `.pg_cluster/<node>/eventgrid.conf`, add a `host all all 192.168.1.0/24 scram-sha-256` line to that node's `pg_hba.conf`, and restart the node.
4. **On the coordinator laptop**, point the tooling at the LAN and migrate:
   ```bash
   export EVENTGRID_PROFILE=native
   export EVENTGRID_COORDINATOR_HOST=192.168.1.10 EVENTGRID_COORDINATOR_PORT=5432 EVENTGRID_COORDINATOR_INTERNAL_HOST=192.168.1.10 EVENTGRID_COORDINATOR_INTERNAL_PORT=5432
   export EVENTGRID_SHARD_INTL_HOST=192.168.1.11 EVENTGRID_SHARD_INTL_PORT=5432 EVENTGRID_SHARD_INTL_INTERNAL_HOST=192.168.1.11 EVENTGRID_SHARD_INTL_INTERNAL_PORT=5432
   export EVENTGRID_SHARD_APAC_MENA_HOST=192.168.1.12 EVENTGRID_SHARD_APAC_MENA_PORT=5432 EVENTGRID_SHARD_APAC_MENA_INTERNAL_HOST=192.168.1.12 EVENTGRID_SHARD_APAC_MENA_INTERNAL_PORT=5432
   export EVENTGRID_READ_REPLICA_HOST=192.168.1.13 EVENTGRID_READ_REPLICA_PORT=5432
   export EVENTGRID_SINGLE_NODE_BASELINE_HOST=192.168.1.14 EVENTGRID_SINGLE_NODE_BASELINE_PORT=5432
   python -m src.db.migrate
   ```
5. **If an existing coordinator has to be re-pointed** after IPs change, run:
   ```bash
   psql -h 192.168.1.10 -U postgres -d eventgrid \
     -v intl_host=192.168.1.11 -v intl_port=5432 \
     -v apac_host=192.168.1.12 -v apac_port=5432 \
     -v db_password=eventgrid -f scripts/configure_coordinator_lan.sql
   ```
   Then re-point each shard's subscription:
   ```bash
   psql -h 192.168.1.11 -U postgres -d eventgrid -c "ALTER SUBSCRIPTION ref_sub_intl CONNECTION 'host=192.168.1.10 port=5432 user=postgres password=eventgrid dbname=eventgrid'"
   ```

## Ingestion and deduplication

```mermaid
sequenceDiagram
    participant S as Scrapers (httpx, async)
    participant IC as IngestionCoordinator
    participant C as coordinator
    participant SI as shard_intl
    participant SA as shard_apac_mena
    S->>IC: RawEvent batches (Devpost, MLH, confs.tech, generator)
    IC->>IC: canonicalize: SHA-256(normalized_title|start_date|host_domain), uuid5 event_id, region
    IC->>C: upsert organizations (published to shards)
    par routed in parallel
        IC->>SI: COPY → temp stage, pg_trgm match, ON CONFLICT upsert
    and
        IC->>SA: COPY → temp stage, pg_trgm match, ON CONFLICT upsert
    end
    IC->>C: INSERT scrape_audit_logs (records_fetched, duplicates_merged, shard_routing_ms)
```

- **Scrapers** (`src/scraper/`):
  - `DevpostScraper` reads the public hackathon JSON API.
  - `MLHScraper` reads the season page's embedded JSON payload and falls back to JSON-LD.
  - `ConfsTechScraper` reads the confs.tech conference data on GitHub.

  All three use `httpx.AsyncClient` with exponential-backoff retry on 429 and 5xx responses. A failing source records a `failed`/`partial` audit row instead of crashing the run.
- **Generator** (`src/scraper/generator.py`): a seeded, deterministic set of 80 cities, 60 brands, 40 topics, 8 event types and 8 platforms. About 8% of rows are planted near-duplicates: case, punctuation, "The …" and "… Edition" variants of an earlier event, re-listed on a different platform the same day.
- **Exact duplicates** collapse on `ON CONFLICT (region_group, event_id, fingerprint_hash) DO UPDATE`, which increments `merged_count` and merges `extra_attributes`.
- **Fuzzy duplicates** are handled set-based inside each shard transaction. A `COPY` loads the batch into a temp stage table. With `pg_trgm.similarity_threshold = 0.75`, a lateral `title % title` lookup on the trigram GIN index finds existing same-day, same-region rows. A batch self-join then folds near-duplicates within the batch. Matched rows are re-keyed to the canonical fingerprint before the upsert. The 0.75 threshold sits between measured variant similarity (≥ 0.83) and distinct same-day titles (≤ 0.68).
- **Upserts go directly to the owning shard.** postgres_fdw cannot run `ON CONFLICT DO UPDATE`, and foreign partitions cannot carry unique indexes. The ingestion coordinator therefore routes each row by `region_group` and writes to both shards concurrently. All reads go through the coordinator.

The live run on 2026-12-08 ingested 628 real events: Devpost 45, MLH 72 and confs.tech 511. The confs.tech feed contained 85 cross-topic duplicates, which were merged.

## Two-phase commit

`POST /events/transfer-region` moves an event, and all of its tags, from one shard to the other atomically. It uses `TwoPhaseCommitManager` (`src/db/two_phase.py`).

```mermaid
sequenceDiagram
    participant M as TwoPhaseCommitManager
    participant C as coordinator (dtx_log)
    participant Src as source shard
    participant Dst as target shard
    M->>C: INSERT dtx_log (gid, 'pending')
    M->>Src: BEGIN · SELECT … FOR UPDATE · DELETE event + tags
    M->>Dst: BEGIN · INSERT event + tags (region flipped)
    M->>Src: PREPARE TRANSACTION 'gid'
    M->>Dst: PREPARE TRANSACTION 'gid'
    M->>C: UPDATE dtx_log SET decision = 'commit'  (commit point)
    M->>Src: COMMIT PREPARED 'gid'
    M->>Dst: COMMIT PREPARED 'gid'
    Note over M,Dst: any failure before the commit point → ROLLBACK / ROLLBACK PREPARED, decision = 'abort'
```

- **Fault injection.** `simulate_failure` accepts `before_prepare`, `after_prepare_source`, `after_prepare_all` or `after_decision`. The first three abort cleanly on every participant.
- **Coordinator crash.** `after_decision` simulates a coordinator crash after the decision is logged. Both participants are left holding prepared transactions.
- **Recovery.** `POST /cluster/recover` (`TwoPhaseCommitManager.recover`) scans `pg_prepared_xacts` on each shard and resolves every `eg_*` gid from `dtx_log`. A gid with no logged commit is presumed aborted.

## API and dashboard

| Endpoint | Description |
| --- | --- |
| `GET /` | Single-page console. It shows live node tiles, a query router with shard chips (scanned/pruned), remote SQL and `EXPLAIN ANALYZE` timing, trending-tag bars, a 2PC transfer form with fault injection and recovery, and the scrape audit log |
| `GET /events` | Filters: `region_group`, `event_type`, `tag`, `q` (ILIKE on title), `start_from`, `start_to`, `limit`. `analyze=true` runs `EXPLAIN ANALYZE`, `include_plan=true` returns the raw JSON plan, and `source=replica` serves APAC_MENA reads from the hot standby. Every response includes `query_plan_summary` with `shards_scanned`, `shards_pruned`, `remote_sql` and `subplans_removed` |
| `GET /analytics/trending-tags` | Cross-shard `GROUP BY`. Each shard aggregates `(region_group, tag)` remotely and the coordinator merges the results |
| `POST /events/transfer-region` | `{"event_id": "...", "target_region": "INTL", "simulate_failure": null}`. Runs a distributed 2PC move |
| `POST /cluster/recover` | Resolves in-doubt prepared transactions |
| `GET /cluster/health` | Per-node status, version, recovery state, row counts, `pg_stat_replication` lag, `pg_stat_subscription`, standby replay age, prepared-transaction count and the latest `scrape_audit_logs` |

Example response fragment:

```json
"query_plan_summary": {
  "shards_scanned": ["shard_apac_mena"],
  "shards_pruned": ["shard_intl"],
  "foreign_relations": ["events_apac_mena"],
  "remote_sql": ["SELECT ... FROM public.events WHERE ((region_group = 'APAC_MENA')) AND ((event_type = 'hackathon')) ORDER BY start_at ASC NULLS LAST"]
}
```

## Benchmark results

Run with `python -m src.benchmark.run_benchmarks`. Full output is in [`benchmarks/results.md`](benchmarks/results.md) and [`benchmarks/results.json`](benchmarks/results.json).

The figures below come from one laptop: Windows 11, 12 logical CPUs, PostgreSQL 18.6 native profile, Python 3.12. All five nodes shared the same machine and disk.

### 1. Parallel batch ingestion (20,000 events, 3 trials)

| Trial | Sharded rows/s | Baseline rows/s | Duplicates merged | Replica catch-up |
| --- | --- | --- | --- | --- |
| 1 | 8,133 | 2,197 | 1,648 | 62 ms |
| 2 | 4,737 | 2,673 | 1,648 | 64 ms |
| 3 | 4,464 | 2,412 | 1,648 | 54 ms |

**Median: 4,737 rows/s sharded vs 2,412 rows/s baseline, a 1.96× speedup.** Each run stored 18,352 unique events and merged exactly the 1,648 planted near-duplicates.

### 2. Shard-local filtered query (200 iterations)

| Region | Target | P50 ms | P95 ms |
| --- | --- | --- | --- |
| APAC_MENA | coordinator (FDW, pruned) | 2.761 | 3.681 |
| APAC_MENA | shard direct | 0.627 | 0.853 |
| APAC_MENA | read_replica | 0.353 | 0.767 |
| APAC_MENA | baseline | 0.799 | 1.300 |
| INTL | coordinator (FDW, pruned) | 2.583 | 3.543 |
| INTL | shard direct | 0.586 | 0.861 |
| INTL | baseline | 0.753 | 1.009 |

The `EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)` pruning assertions all **passed**:

- With a literal region filter, plan-time pruning scans only the owning shard, in both directions.
- With a generic prepared plan, execution-time pruning reports `Subplans Removed: 1`, in both directions.

### 3. Cross-shard aggregation (50 iterations)

| Query | Sharded P50 ms | Baseline P50 ms | Pushed down? |
| --- | --- | --- | --- |
| `GROUP BY region_group, event_type` | 10.03 | 7.17 | yes: `... GROUP BY 1, 2` per shard |
| trending tags (`GROUP BY region_group, tag`) | 21.01 | 16.99 | yes: per-shard partial counts |
| monthly histogram (`date_trunc(... AT TIME ZONE 'UTC')`) | 45.14 | 8.50 | **no**: rows are shipped |

### 4. Fault tolerance (`shard_intl` stopped with `pg_ctl stop -m fast`)

| Probe during outage | Outcome |
| --- | --- |
| APAC_MENA filtered query via coordinator | ok (50 rows) |
| APAC_MENA tag aggregation via coordinator | ok |
| APAC_MENA query on `read_replica` | ok |
| INTL query via coordinator | error: `could not connect to server "shard_intl"` (expected) |
| global aggregate via coordinator | error (expected) |
| INTL and global queries after restart | ok |

### What the numbers show

- **Write scale-out is real.** Each shard has its own WAL, buffer pool and trigram GIN index, and the ingestion coordinator writes to both concurrently. That roughly doubles throughput, even with every node on one laptop's disk. On separate LAN machines the shards would no longer compete for I/O.
- **Point reads pay a router tax.** Through the coordinator, a pruned query costs about 2 ms more than hitting the shard directly. With `use_remote_estimate 'true'`, every planning cycle issues a remote `EXPLAIN` before the actual fetch. Routing-aware clients can go straight to the shard, and replica reads are the cheapest path of all.
- **Pushdown decides analytics cost.** Aggregates whose `GROUP BY` includes the partition key are pushed to each shard and stay within ~1.3–1.4× of the monolith. The monthly histogram uses a `text` time-zone constant that postgres_fdw will not ship, so every row crosses the wire and the query is ~5× slower. That is an ADBMS lesson: check `Remote SQL` before trusting a distributed plan.
- **Partial availability.** Losing `shard_intl` only takes out queries that need INTL data. Pruned APAC_MENA queries never open a connection to the dead server, and the hot standby keeps serving reads.

## Tests

`pytest -v` runs 65 tests against the live cluster:

| File | Coverage |
| --- | --- |
| `test_routing.py` | Region classifier, rows landing only on the owning shard and its hash bucket, CHECK constraint rejection, bucket balance, unpartitioned baseline |
| `test_pruning.py` | Plan-time and execution-time pruning through `EXPLAIN ANALYZE`, filter, join and aggregate pushdown, FDW server options |
| `test_dedup.py` | SHA-256 exact upserts, `pg_trgm` cross-platform and in-batch fuzzy merges, no false merges, threshold separation, baseline parity, audit rows |
| `test_two_phase.py` | Atomic commit (both directions), rollback at three injected crash points, coordinator-crash recovery, presumed abort of orphan prepared transactions, validation |
| `test_replication.py` | WAL streaming state, shard write visible on the replica, replica read-only, logical replication of reference tables to every shard, local reference joins |
| `test_api.py` | Every endpoint, including the dashboard, filters, `EXPLAIN ANALYZE` output, replica routing, validation errors, 2PC via HTTP (commit, abort, in-doubt, recover) and health |
| `test_fingerprint.py`, `test_generator.py` | Canonical fingerprinting, deterministic 25k-event generation, planted duplicates |

Test rows are tagged `extra_attributes.source = 'pytest'` and purged after each test.

## Project layout

```
docker-compose.yml            five PostgreSQL 16 services
infra/postgres/               Dockerfile, role configs, replica entrypoint, hba init
db/migrations/                coordinator / shard / baseline SQL (templated hosts)
scripts/native_cluster.py     initdb + pg_ctl five-node local cluster (.ps1 / .sh wrappers)
scripts/setup_lan_node.sh     per-laptop role setup for Ubuntu / WSL2
scripts/configure_coordinator_lan.sql
src/config.py                 node topology, profiles (native / docker / LAN overrides)
src/db/                       pools, migrate, routing, EXPLAIN parsing, 2PC manager
src/scraper/                  async scrapers, generator, fingerprinting, ETL, seed
src/api/                      FastAPI app, queries, health, static dashboard
src/benchmark/                workloads, fault control, runner, report writer
tests/                        pytest + pytest-asyncio suite
benchmarks/                   results.md / results.json from the last run
```
