from __future__ import annotations

import os
import platform
import shutil
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

COORDINATOR = "coordinator"
SHARD_INTL = "shard_intl"
SHARD_APAC_MENA = "shard_apac_mena"
READ_REPLICA = "read_replica"
BASELINE = "single_node_baseline"

NODE_NAMES = (COORDINATOR, SHARD_INTL, SHARD_APAC_MENA, READ_REPLICA, BASELINE)

REGION_INTL = "INTL"
REGION_APAC_MENA = "APAC_MENA"
REGIONS = (REGION_INTL, REGION_APAC_MENA)
SHARD_FOR_REGION = {REGION_INTL: SHARD_INTL, REGION_APAC_MENA: SHARD_APAC_MENA}
FOREIGN_PARTITION_FOR_REGION = {REGION_INTL: "events_intl", REGION_APAC_MENA: "events_apac_mena"}

PROFILES: dict[str, dict[str, tuple[str, int, str, int]]] = {
    "native": {
        COORDINATOR: ("localhost", 5433, "localhost", 5433),
        SHARD_INTL: ("localhost", 5434, "localhost", 5434),
        SHARD_APAC_MENA: ("localhost", 5435, "localhost", 5435),
        READ_REPLICA: ("localhost", 5436, "localhost", 5436),
        BASELINE: ("localhost", 5437, "localhost", 5437),
    },
    "docker": {
        COORDINATOR: ("localhost", 5432, "coordinator", 5432),
        SHARD_INTL: ("localhost", 5433, "shard_intl", 5432),
        SHARD_APAC_MENA: ("localhost", 5434, "shard_apac_mena", 5432),
        READ_REPLICA: ("localhost", 5435, "read_replica", 5432),
        BASELINE: ("localhost", 5436, "single_node_baseline", 5432),
    },
}


@dataclass(frozen=True)
class NodeConfig:
    name: str
    host: str
    port: int
    internal_host: str
    internal_port: int
    user: str
    password: str
    database: str

    @property
    def dsn(self) -> str:
        return f"postgresql://{self.user}:{self.password}@{self.host}:{self.port}/{self.database}"

    @property
    def internal_conninfo(self) -> str:
        return (
            f"host={self.internal_host} port={self.internal_port} "
            f"user={self.user} password={self.password} dbname={self.database}"
        )


@dataclass(frozen=True)
class Settings:
    profile: str
    nodes: dict[str, NodeConfig]
    cluster_dir: Path
    pg_bin: Path | None
    trgm_threshold: float
    admin_api_key: str | None = None
    recovery_interval_s: float = 30.0
    recovery_min_age_s: float = 10.0
    cors_origins: tuple[str, ...] = ("*",)

    def node(self, name: str) -> NodeConfig:
        return self.nodes[name]


def _env(name: str, default: str) -> str:
    return os.environ.get(name) or default


def _discover_pg_bin() -> Path | None:
    explicit = os.environ.get("EVENTGRID_PG_BIN")
    if explicit:
        return Path(explicit)
    found = shutil.which("pg_ctl")
    if found:
        return Path(found).parent
    if platform.system() == "Windows":
        base = Path(r"C:\Program Files\PostgreSQL")
        if base.exists():
            versions = sorted((p for p in base.iterdir() if p.name.isdigit()), key=lambda p: int(p.name))
            if versions:
                return versions[-1] / "bin"
    else:
        base = Path("/usr/lib/postgresql")
        if base.exists():
            versions = sorted((p for p in base.iterdir() if p.name.isdigit()), key=lambda p: int(p.name))
            if versions:
                return versions[-1] / "bin"
    return None


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    profile = _env("EVENTGRID_PROFILE", "native")
    base = PROFILES.get(profile, PROFILES["native"])
    user = _env("EVENTGRID_DB_USER", "postgres")
    password = _env("EVENTGRID_DB_PASSWORD", "eventgrid")
    database = _env("EVENTGRID_DB_NAME", "eventgrid")
    nodes: dict[str, NodeConfig] = {}
    for name in NODE_NAMES:
        host, port, ihost, iport = base[name]
        key = name.upper()
        nodes[name] = NodeConfig(
            name=name,
            host=_env(f"EVENTGRID_{key}_HOST", host),
            port=int(_env(f"EVENTGRID_{key}_PORT", str(port))),
            internal_host=_env(f"EVENTGRID_{key}_INTERNAL_HOST", ihost),
            internal_port=int(_env(f"EVENTGRID_{key}_INTERNAL_PORT", str(iport))),
            user=user,
            password=password,
            database=database,
        )
    return Settings(
        profile=profile,
        nodes=nodes,
        cluster_dir=Path(_env("EVENTGRID_CLUSTER_DIR", str(ROOT / ".pg_cluster"))),
        pg_bin=_discover_pg_bin(),
        trgm_threshold=float(_env("EVENTGRID_TRGM_THRESHOLD", "0.75")),
        admin_api_key=os.environ.get("EVENTGRID_ADMIN_API_KEY") or None,
        recovery_interval_s=float(_env("EVENTGRID_RECOVERY_INTERVAL_S", "30.0")),
        recovery_min_age_s=float(_env("EVENTGRID_RECOVERY_MIN_AGE_S", "10.0")),
        cors_origins=tuple(
            o.strip() for o in _env("EVENTGRID_CORS_ORIGINS", "*").split(",") if o.strip()
        ) or ("*",),
    )
