from __future__ import annotations

import asyncio
import uuid
from datetime import datetime, timedelta, timezone
from typing import AsyncIterator, Callable

import httpx
import pytest

from src.config import BASELINE, COORDINATOR, NODE_NAMES, SHARD_APAC_MENA, SHARD_INTL, get_settings
from src.db.pools import Cluster, connect, connection
from src.scraper.models import RawEvent

TEST_SOURCE = "pytest"
TEST_DOMAIN_SUFFIX = ".pytest.local"


def _cluster_reachable() -> list[str]:
    async def probe() -> list[str]:
        missing = []
        for node in NODE_NAMES:
            try:
                conn = await connect(node, timeout=3.0)
            except Exception:
                missing.append(node)
                continue
            await conn.close()
        return missing

    return asyncio.run(probe())


def pytest_sessionstart(session: pytest.Session) -> None:
    missing = _cluster_reachable()
    if missing:
        pytest.exit(
            f"cluster nodes unreachable: {', '.join(missing)} "
            f"(profile={get_settings().profile}); start it with `python -m scripts.native_cluster up`",
            returncode=3,
        )


@pytest.fixture
def token() -> str:
    return uuid.uuid4().hex[:10]


@pytest.fixture
def make_event(token: str) -> Callable[..., RawEvent]:
    def factory(
        title: str,
        country: str | None = "Pakistan",
        day: datetime | None = None,
        domain: str | None = None,
        tags: list[str] | None = None,
        online: bool = False,
    ) -> RawEvent:
        start = day or datetime(2027, 3, 14, 10, 0, tzinfo=timezone.utc)
        return RawEvent(
            title=title,
            start_at=start,
            end_at=start + timedelta(hours=8),
            event_type="hackathon",
            platform_code="devpost",
            source_url=f"https://{token}{TEST_DOMAIN_SUFFIX}/e",
            host_domain=domain or f"{token}{TEST_DOMAIN_SUFFIX}",
            organizer=f"pytest {token}",
            country=country,
            city="Test City",
            is_online=online,
            tags=tags or ["pytest", f"pytest-{token}"],
            extra_attributes={"source": TEST_SOURCE, "token": token},
        )

    return factory


async def _purge() -> None:
    for node in (SHARD_INTL, SHARD_APAC_MENA, BASELINE):
        async with connection(node) as conn:
            await conn.execute(
                "DELETE FROM event_tags t USING events e WHERE e.region_group = t.region_group "
                "AND e.event_id = t.event_id AND e.extra_attributes->>'source' = $1",
                TEST_SOURCE,
            )
            await conn.execute("DELETE FROM events WHERE extra_attributes->>'source' = $1", TEST_SOURCE)
    async with connection(COORDINATOR) as conn:
        await conn.execute("DELETE FROM organizations WHERE domain LIKE $1", f"%{TEST_DOMAIN_SUFFIX}")


@pytest.fixture
async def cluster() -> AsyncIterator[Cluster]:
    instance = Cluster()
    try:
        yield instance
    finally:
        await instance.close()
        await _purge()


@pytest.fixture
async def api_client() -> AsyncIterator[httpx.AsyncClient]:
    from src.api.main import app

    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://eventgrid.test") as client:
            yield client
    await _purge()
