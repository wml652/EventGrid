# CLAUDE.md — EventGrid Architecture & Engineering Invariants

## 1. Five-Node PostgreSQL Topology

EventGrid runs five independent PostgreSQL instances defined in `src/config.py`:

| Node | Role | `PROFILES["docker"]` External | `PROFILES["docker"]` Internal | `PROFILES["native"]` |
| --- | --- | --- | --- | --- |
| `coordinator` | Query router (`postgres_fdw`), reference-table publisher (`ref_pub`), `scrape_audit_logs`, `dtx_log` | `localhost:5432` | `coordinator:5432` | `localhost:5433` |
| `shard_intl` | Worker shard for `INTL` (`PARTITION BY HASH (event_id)`, 4 buckets) | `localhost:5433` | `shard_intl:5432` | `localhost:5434` |
| `shard_apac_mena` | Worker shard for `APAC_MENA` (4 hash buckets) + physical WAL primary | `localhost:5434` | `shard_apac_mena:5432` | `localhost:5435` |
| `read_replica` | Hot standby streaming WAL from `shard_apac_mena` (`replica_slot`, read-only) | `localhost:5435` | `read_replica:5432` | `localhost:5436` |
| `single_node_baseline` | Unsharded monolith with identical schema & indexes for benchmarking | `localhost:5436` | `single_node_baseline:5432` | `localhost:5437` |

- `PROFILES["docker"]` and `PROFILES["native"]` port mappings and `EVENTGRID_*` LAN overrides must remain intact.
- Migrations are applied in dependency order by `src/db/migrate.py`; `read_replica` is never migrated directly (receives schema via WAL).

## 2. Module Boundaries & Data-Path Invariants

- **Hybrid LIST → HASH Partitioning**: `coordinator.events` and `coordinator.event_tags` are `PARTITION BY LIST (region_group)` backed by `postgres_fdw` foreign partitions. Each shard enforces `CHECK (region_group = '<region>')` and sub-partitions `BY HASH (event_id)` (modulus 4).
- **ETL (`src/scraper/etl.py`)**: Writes directly to owning shards in parallel (`COPY` → temp stage → `pg_trgm` fuzzy match → `INSERT ... ON CONFLICT DO UPDATE`), because `postgres_fdw` does not support `ON CONFLICT DO UPDATE`. Reference table `organizations` is upserted on `coordinator` and logically replicated to shards (`ref_pub`).
- **Read Path (`src/api/main.py`, `src/api/queries.py`)**: All sharded reads route through `coordinator` FDW (with partition pruning and remote aggregate/join pushdown), or directly to `read_replica` when `source=replica` and `region_group=APAC_MENA`.
- **Two-Phase Commit (`src/db/two_phase.py`)**: Cross-shard moves (`POST /events/transfer-region`) use PostgreSQL `PREPARE TRANSACTION` / `COMMIT PREPARED` / `ROLLBACK PREPARED` coordinated via `coordinator.dtx_log` (presumed abort).
  - Connections should use `Cluster` pools when provided, with clean transaction teardown: in `_abort()`, always check `conn.is_in_transaction()` and execute `ROLLBACK` before issuing `ROLLBACK PREPARED` or releasing connections back to `asyncpg.Pool`.
  - Durable idempotency is tracked on `coordinator.dtx_log` via `idempotency_key`.
  - Background recovery sweeps in-doubt `pg_prepared_xacts` entries older than the configured age threshold; manual `POST /cluster/recover` resolves immediately.
- **Generated Columns & Migrations**: Any `GENERATED ALWAYS ... STORED` expression must be strictly `IMMUTABLE` in PostgreSQL 16–18 (verify exact column types in `db/migrations/` first), and `TwoPhaseCommitManager` must exclude generated columns when copying rows across shards.

## 3. Security Invariants

- **No hardcoded secrets in application code**: Credentials and API keys are supplied via environment variables (`EVENTGRID_DB_PASSWORD`, `EVENTGRID_ADMIN_API_KEY`, etc.).
- **Constant-time auth comparison**: Admin API key checks (`POST /events/transfer-region`, `POST /cluster/recover`) must use `hmac.compare_digest`.
- **Parameterized SQL only**: Never interpolate untrusted user input into SQL strings. Any identifier/GID interpolation (e.g., `PREPARE TRANSACTION` GIDs) must pass strict allowlist validation (`_quote`).

## 4. Standard Verification Commands

```bash
# Docker profile (Codespaces / CI)
export EVENTGRID_PROFILE=docker
docker compose up -d --build --wait
python -m src.db.migrate
python -m src.scraper.seed --count 5000
pytest -v

# Native local profile
python -m scripts.native_cluster up
python -m src.db.migrate
pytest -v
```
