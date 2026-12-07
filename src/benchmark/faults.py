from __future__ import annotations

import asyncio
import subprocess
import time

from src.config import ROOT, get_settings
from src.db.pools import connect


def stop_node(node: str) -> None:
    if get_settings().profile == "docker":
        subprocess.run(["docker", "compose", "stop", node], cwd=ROOT, check=True, capture_output=True)
        return
    from scripts import native_cluster

    native_cluster.stop_node(node)


def start_node(node: str) -> None:
    if get_settings().profile == "docker":
        subprocess.run(["docker", "compose", "start", node], cwd=ROOT, check=True, capture_output=True)
        return
    from scripts import native_cluster

    native_cluster.start_node(node)


async def wait_until_up(node: str, timeout: float = 60.0) -> float:
    started = time.monotonic()
    while time.monotonic() - started < timeout:
        try:
            conn = await connect(node, timeout=2.0)
        except Exception:
            await asyncio.sleep(0.5)
            continue
        await conn.close()
        return time.monotonic() - started
    raise TimeoutError(f"{node} did not come back within {timeout}s")
