from __future__ import annotations

import asyncio
import hmac
import logging
import uuid
from contextlib import asynccontextmanager, suppress
from datetime import datetime
from pathlib import Path
from typing import Any, AsyncIterator, Literal

import asyncpg
from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request
from fastapi.encoders import jsonable_encoder
from fastapi.responses import FileResponse, JSONResponse
from pydantic import BaseModel

from src.api.health import cluster_health
from src.api.queries import EventQuery, trending_tags_sql
from src.config import COORDINATOR, READ_REPLICA, get_settings
from src.db.explain import explain
from src.db.pools import Cluster
from src.db.two_phase import (
    CoordinatorCrash,
    IdempotencyMismatchError,
    SimulatedCrash,
    TransferError,
    TwoPhaseCommitManager,
)

logger = logging.getLogger(__name__)
STATIC = Path(__file__).parent / "static"
Region = Literal["INTL", "APAC_MENA"]
FailurePoint = Literal["before_prepare", "after_prepare_source", "after_prepare_all", "after_decision"]


class TransferRequest(BaseModel):
    event_id: uuid.UUID
    target_region: Region
    simulate_failure: FailurePoint | None = None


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
    query = EventQuery(region_group, event_type, tag, q, start_from, start_to, limit)
    sql, params = query.build()
    node = READ_REPLICA if source == "replica" else COORDINATOR
    if source == "replica" and region_group != "APAC_MENA":
        raise HTTPException(status_code=400, detail="read_replica only holds APAC_MENA; pass region_group=APAC_MENA")
    want_explain = explain_plan or analyze or include_plan
    async with _cluster(request).acquire(node) as conn:
        rows = await conn.fetch(sql, *params)
        document, summary = (None, None)
        if node == COORDINATOR and want_explain:
            document, summary = await explain(conn, sql, params, analyze=analyze)
        elif node == READ_REPLICA:
            summary = {"shards_scanned": ["read_replica"], "shards_pruned": [], "note": "served by hot standby"}
    body: dict[str, Any] = {
        "count": len(rows),
        "served_by": node,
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
