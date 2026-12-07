from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from typing import AsyncIterator

import asyncpg

from src.config import Settings, get_settings


async def connect(node: str, settings: Settings | None = None, timeout: float = 5.0) -> asyncpg.Connection:
    cfg = (settings or get_settings()).node(node)
    return await asyncpg.connect(
        host=cfg.host,
        port=cfg.port,
        user=cfg.user,
        password=cfg.password,
        database=cfg.database,
        timeout=timeout,
    )


@asynccontextmanager
async def connection(node: str, settings: Settings | None = None, timeout: float = 5.0) -> AsyncIterator[asyncpg.Connection]:
    conn = await connect(node, settings, timeout)
    try:
        yield conn
    finally:
        await conn.close()


class Cluster:
    def __init__(self, settings: Settings | None = None, min_size: int = 1, max_size: int = 8) -> None:
        self.settings = settings or get_settings()
        self.min_size = min_size
        self.max_size = max_size
        self._pools: dict[str, asyncpg.Pool] = {}
        self._lock = asyncio.Lock()

    async def pool(self, node: str) -> asyncpg.Pool:
        existing = self._pools.get(node)
        if existing is not None and not existing.is_closing():
            return existing
        async with self._lock:
            existing = self._pools.get(node)
            if existing is not None and not existing.is_closing():
                return existing
            cfg = self.settings.node(node)
            created = await asyncpg.create_pool(
                host=cfg.host,
                port=cfg.port,
                user=cfg.user,
                password=cfg.password,
                database=cfg.database,
                min_size=self.min_size,
                max_size=self.max_size,
                timeout=5.0,
                max_inactive_connection_lifetime=60.0,
            )
            self._pools[node] = created
            return created

    @asynccontextmanager
    async def acquire(self, node: str) -> AsyncIterator[asyncpg.Connection]:
        pool = await self.pool(node)
        async with pool.acquire() as conn:
            yield conn

    async def reset(self, node: str) -> None:
        pool = self._pools.pop(node, None)
        if pool is not None:
            pool.terminate()

    async def close(self) -> None:
        pools = list(self._pools.values())
        self._pools.clear()
        for pool in pools:
            try:
                await asyncio.wait_for(pool.close(), timeout=5)
            except Exception:
                pool.terminate()
