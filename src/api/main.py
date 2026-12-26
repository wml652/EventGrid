from __future__ import annotations

import asyncio
import hmac
import logging
import time
import uuid
from contextlib import asynccontextmanager, suppress
from datetime import datetime
from pathlib import Path
from typing import Any, AsyncIterator, Literal

import asyncpg
from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request
from fastapi.encoders import jsonable_encoder
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse
from pydantic import BaseModel, Field

from src.api.health import cluster_health
from src.api.queries import EventQuery, trending_tags_sql
from src.config import COORDINATOR, READ_REPLICA, SHARD_APAC_MENA, SHARD_INTL, get_settings
from src.db.explain import explain
from src.db.pools import Cluster
from src.db.two_phase import (
    CoordinatorCrash,
    IdempotencyMismatchError,
    SimulatedCrash,
    TransferError,
    TwoPhaseCommitManager,
)
from src.scraper.base import make_client
from src.scraper.etl import IngestionCoordinator, prepare
from src.scraper.generator import generate_events
from src.scraper.pakistan import PakistanTechScraper
from src.scraper.run_scrape import default_scrapers

logger = logging.getLogger(__name__)
STATIC = Path(__file__).parent / "static"
Region = Literal["INTL", "APAC_MENA"]
FailurePoint = Literal["before_prepare", "after_prepare_source", "after_prepare_all", "after_decision"]
IngestSource = Literal["pakistan", "global"]


class TransferRequest(BaseModel):
    event_id: uuid.UUID
    target_region: Region
    simulate_failure: FailurePoint | None = None


class IngestRequest(BaseModel):
    sources: list[IngestSource] = Field(default_factory=lambda: ["pakistan"])
    synthetic_count: int = Field(default=0, ge=0, le=50000)


async def _recovery_sweeper(manager: TwoPhaseCommitManager, interval_s: float, min_age_s: float) -> None:
    while True:
        await asyncio.sleep(interval_s)
        try:
            actions = await manager.recover(min_age_seconds=min_age_s)
            if actions:
                logger.warning("2PC background sweeper resolved %d prepared transaction(s): %s", len(actions), actions)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("2PC background sweeper error: %s", exc)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    settings = get_settings()
    app.state.settings = settings
    app.state.cluster = Cluster(settings)
    app.state.tpc = TwoPhaseCommitManager(settings, cluster=app.state.cluster)
    sweeper: asyncio.Task[None] | None = None
    if settings.recovery_interval_s > 0:
        sweeper = asyncio.create_task(
            _recovery_sweeper(app.state.tpc, settings.recovery_interval_s, settings.recovery_min_age_s)
        )
    app.state.recovery_task = sweeper
    try:
        yield
    finally:
        if sweeper is not None:
            sweeper.cancel()
            with suppress(asyncio.CancelledError):
                await sweeper
        await app.state.cluster.close()


app = FastAPI(title="EventGrid", version="1.0.0", lifespan=lifespan)

_cors_origins = list(get_settings().cors_origins)
app.add_middleware(
    CORSMiddleware,
    allow_origins=_cors_origins,
    allow_credentials="*" not in _cors_origins,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.exception_handler(asyncpg.PostgresError)
async def postgres_error(request: Request, exc: asyncpg.PostgresError) -> JSONResponse:
    return JSONResponse(status_code=503, content={"detail": f"{type(exc).__name__}: {exc}"})


@app.exception_handler(OSError)
async def network_error(request: Request, exc: OSError) -> JSONResponse:
    return JSONResponse(status_code=503, content={"detail": f"node unreachable: {exc}"})


def _cluster(request: Request) -> Cluster:
    return request.app.state.cluster


async def require_admin_auth(
    request: Request,
    x_api_key: str | None = Header(default=None, alias="X-API-Key"),
    authorization: str | None = Header(default=None, alias="Authorization"),
) -> None:
    settings = getattr(request.app.state, "settings", None) or get_settings()
    expected = settings.admin_api_key
    if not expected:
        return
    candidate = x_api_key
    if not candidate and authorization:
        scheme, _, token = authorization.partition(" ")
        if scheme.lower() == "bearer" and token:
            candidate = token.strip()
    if not candidate or not hmac.compare_digest(candidate, expected):
        raise HTTPException(status_code=401, detail="invalid or missing admin API key")


@app.get("/", include_in_schema=False)
async def dashboard() -> FileResponse:
    return FileResponse(STATIC / "index.html")


@app.get("/events")
async def list_events(
    request: Request,
    region_group: Region | None = None,
    event_type: str | None = None,
    category: str | None = None,
    city: str | None = Query(default=None, max_length=80),
    country: str | None = Query(default=None, max_length=80),
    organization: str | None = Query(default=None, max_length=120),
    tag: str | None = None,
    q: str | None = Query(default=None, max_length=120),
    start_from: datetime | None = None,
    start_to: datetime | None = None,
    limit: int = Query(default=50, ge=1, le=500),
    explain_plan: bool = Query(default=False, alias="explain"),
    analyze: bool = False,
    include_plan: bool = False,
    source: Literal["coordinator", "replica"] = "coordinator",
) -> dict[str, Any]:
    query = EventQuery(
        region_group=region_group,
        event_type=event_type,
        tag=tag,
        q=q,
        start_from=start_from,
        start_to=start_to,
        limit=limit,
        city=city,
        country=country,
        organization=organization,
        category=category,
    )
    sql, params = query.build()
    node = READ_REPLICA if source == "replica" else COORDINATOR
    if source == "replica" and query.effective_region != "APAC_MENA":
        raise HTTPException(
            status_code=400,
            detail="read_replica only holds APAC_MENA; pass region_group=APAC_MENA or a Pakistan city/country filter",
        )
    want_explain = explain_plan or analyze or include_plan
    async with _cluster(request).acquire(node) as conn:
        rows = await conn.fetch(sql, *params)
        document, summary = (None, None)
        if node == COORDINATOR and want_explain:
            document, summary = await explain(conn, sql, params, analyze=analyze)
        elif node == READ_REPLICA:
            summary = {
                "shards_scanned": ["read_replica"],
                "shards_pruned": ["shard_intl"],
                "note": "served by hot standby",
            }
    body: dict[str, Any] = {
        "count": len(rows),
        "served_by": node,
        "inferred_region": query.effective_region,
        "query_plan_summary": summary,
        "sql": sql,
        "events": [dict(r) for r in rows],
    }
    if include_plan and document is not None:
        body["plan"] = document
    return jsonable_encoder(body)


@app.get("/analytics/trending-tags")
async def trending_tags(
    request: Request,
    limit: int = Query(default=15, ge=1, le=100),
    region_group: Region | None = None,
    explain_plan: bool = Query(default=False, alias="explain"),
    analyze: bool = False,
) -> dict[str, Any]:
    sql, scoped = trending_tags_sql(region_group)
    params: list[Any] = [limit, region_group] if scoped else [limit]
    summary = None
    async with _cluster(request).acquire(COORDINATOR) as conn:
        rows = await conn.fetch(sql, *params)
        if explain_plan or analyze:
            _, summary = await explain(conn, sql, params, analyze=analyze)
    return jsonable_encoder({"tags": [dict(r) for r in rows], "query_plan_summary": summary, "sql": sql.strip()})


@app.post("/admin/ingest", dependencies=[Depends(require_admin_auth)])
async def admin_ingest(request: Request, body: IngestRequest) -> dict[str, Any]:
    started = time.perf_counter()
    cluster = _cluster(request)
    ingestor = IngestionCoordinator(cluster)
    details: list[dict[str, Any]] = []
    total_fetched = 0
    total_inserted = 0
    total_merged = 0
    by_region = {"INTL": 0, "APAC_MENA": 0}

    scrapers = []
    if "pakistan" in body.sources:
        scrapers.append(PakistanTechScraper(include_live=True, live_timeout=4.0))
    if "global" in body.sources:
        scrapers.extend(default_scrapers(devpost_pages=2))

    if scrapers:
        async with make_client(timeout=10.0) as client:
            scrape_results = await asyncio.gather(*(s.run(client) for s in scrapers))
        for res in scrape_results:
            events = prepare(res.events)
            if not events:
                details.append({"source": res.source, "fetched": 0, "inserted": 0, "duplicates_merged": 0, "errors": res.errors})
                continue
            outcome = await ingestor.ingest_events(events, res.target_domain, audit=True)
            total_fetched += outcome.records_fetched
            total_inserted += outcome.inserted
            total_merged += outcome.duplicates_merged
            for reg, cnt in outcome.rows_by_region.items():
                by_region[reg] = by_region.get(reg, 0) + cnt
            details.append({**outcome.as_dict(), "source": res.source, "errors": res.errors})

    if body.synthetic_count > 0:
        synth_events = prepare(generate_events(count=body.synthetic_count, seed=42))
        outcome = await ingestor.ingest_events(synth_events, "synthetic.eventgrid.local", audit=True)
        total_fetched += outcome.records_fetched
        total_inserted += outcome.inserted
        total_merged += outcome.duplicates_merged
        for reg, cnt in outcome.rows_by_region.items():
            by_region[reg] = by_region.get(reg, 0) + cnt
        details.append({**outcome.as_dict(), "source": "synthetic", "errors": []})

    shard_counts: dict[str, int] = {}
    for node in (SHARD_INTL, SHARD_APAC_MENA, READ_REPLICA):
        try:
            async with cluster.acquire(node) as conn:
                shard_counts[node] = int(await conn.fetchval("SELECT count(*) FROM events"))
        except Exception:
            shard_counts[node] = -1

    duration_ms = round((time.perf_counter() - started) * 1000, 3)
    return jsonable_encoder(
        {
            "sources": list(body.sources),
            "synthetic_count": body.synthetic_count,
            "fetched": total_fetched,
            "inserted_or_updated": total_fetched,
            "inserted": total_inserted,
            "duplicates_merged": total_merged,
            "duration_ms": duration_ms,
            "by_region": by_region,
            "shard_counts": shard_counts,
            "details": details,
        }
    )


@app.post("/events/transfer-region", dependencies=[Depends(require_admin_auth)])
async def transfer_region(
    request: Request,
    body: TransferRequest,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key", max_length=128),
) -> JSONResponse:
    manager: TwoPhaseCommitManager = request.app.state.tpc
    try:
        result = await manager.transfer(
            body.event_id,
            body.target_region,
            fail_at=body.simulate_failure,
            idempotency_key=idempotency_key,
        )
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except IdempotencyMismatchError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    except TransferError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except CoordinatorCrash as exc:
        pending = await manager.in_doubt()
        return JSONResponse(
            status_code=202,
            content={"status": "in_doubt", "detail": str(exc), "prepared_xacts": pending,
                     "hint": "POST /cluster/recover resolves in-doubt transactions from dtx_log"},
        )
    except SimulatedCrash as exc:
        located = await manager.locate(body.event_id)
        return JSONResponse(
            status_code=409,
            content={"status": "aborted", "detail": str(exc), "event_region_after_abort": located},
        )
    return JSONResponse(content=result.as_dict())


@app.post("/cluster/recover", dependencies=[Depends(require_admin_auth)])
async def recover(request: Request) -> dict[str, Any]:
    manager: TwoPhaseCommitManager = request.app.state.tpc
    return {"actions": await manager.recover(min_age_seconds=0.0)}


@app.get("/cluster/health")
async def health(audit_limit: int = Query(default=10, ge=1, le=100)) -> dict[str, Any]:
    return jsonable_encoder(await cluster_health(get_settings(), audit_limit))
