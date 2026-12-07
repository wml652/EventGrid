from __future__ import annotations

import argparse
import os
import platform
import shutil
import subprocess
import sys
import time
from pathlib import Path

from src.config import (
    BASELINE,
    COORDINATOR,
    NODE_NAMES,
    READ_REPLICA,
    SHARD_APAC_MENA,
    SHARD_INTL,
    get_settings,
)

PRIMARIES = (COORDINATOR, SHARD_INTL, SHARD_APAC_MENA, BASELINE)
REPLICATION_SLOT = "replica_slot"

COMMON_CONF = {
    "listen_addresses": "'localhost'",
    "max_connections": "200",
    "shared_buffers": "128MB",
    "max_prepared_transactions": "64",
    "max_wal_senders": "10",
    "max_replication_slots": "10",
    "wal_keep_size": "256MB",
    "hot_standby": "on",
    "logging_collector": "off",
    "log_min_messages": "warning",
}

ROLE_CONF = {
    COORDINATOR: {
        "wal_level": "logical",
        "enable_partitionwise_join": "on",
        "enable_partitionwise_aggregate": "on",
    },
    SHARD_INTL: {"wal_level": "logical"},
    SHARD_APAC_MENA: {"wal_level": "logical"},
    BASELINE: {"wal_level": "replica"},
    READ_REPLICA: {"wal_level": "logical", "hot_standby_feedback": "on"},
}


def _bin(tool: str) -> str:
    settings = get_settings()
    exe = f"{tool}.exe" if platform.system() == "Windows" else tool
    if settings.pg_bin is not None:
        candidate = settings.pg_bin / exe
        if candidate.exists():
            return str(candidate)
    found = shutil.which(tool)
    if found:
        return found
    raise SystemExit(f"cannot locate {tool}; set EVENTGRID_PG_BIN")


def _env() -> dict[str, str]:
    env = dict(os.environ)
    env["PGPASSWORD"] = get_settings().node(COORDINATOR).password
    return env


def _run(args: list[str], check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(args, check=check, text=True, capture_output=True, env=_env())


def _data_dir(node: str) -> Path:
    return get_settings().cluster_dir / node


def _log_file(node: str) -> Path:
    return get_settings().cluster_dir / f"{node}.log"


def _conf_text(node: str) -> str:
    cfg = get_settings().node(node)
    values = {**COMMON_CONF, **ROLE_CONF[node], "port": str(cfg.port)}
    return "".join(f"{k} = {v}\n" for k, v in values.items())


def _hba_text() -> str:
    lines = [
        "local all all scram-sha-256",
        "host all all 127.0.0.1/32 scram-sha-256",
        "host all all ::1/128 scram-sha-256",
        "local replication all scram-sha-256",
        "host replication all 127.0.0.1/32 scram-sha-256",
        "host replication all ::1/128 scram-sha-256",
    ]
    return "\n".join(lines) + "\n"


def _write_node_conf(node: str) -> None:
    data = _data_dir(node)
    (data / "eventgrid.conf").write_text(_conf_text(node), encoding="utf-8")
    (data / "pg_hba.conf").write_text(_hba_text(), encoding="utf-8")
    main = data / "postgresql.conf"
    text = main.read_text(encoding="utf-8")
    if "include_if_exists 'eventgrid.conf'" not in text:
        main.write_text(text + "\ninclude_if_exists 'eventgrid.conf'\n", encoding="utf-8")


def is_running(node: str) -> bool:
    data = _data_dir(node)
    if not data.exists():
        return False
    return _run([_bin("pg_ctl"), "status", "-D", str(data)], check=False).returncode == 0


def is_ready(node: str) -> bool:
    cfg = get_settings().node(node)
    result = _run([_bin("pg_isready"), "-h", cfg.host, "-p", str(cfg.port), "-U", cfg.user], check=False)
    return result.returncode == 0


def wait_ready(node: str, timeout: float = 60.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if is_ready(node):
            return
        time.sleep(0.5)
    raise SystemExit(f"{node} did not become ready; see {_log_file(node)}")


def start_node(node: str) -> None:
    if is_running(node):
        wait_ready(node)
        return
    data = _data_dir(node)
    subprocess.Popen(
        [_bin("pg_ctl"), "start", "-D", str(data), "-l", str(_log_file(node)), "-s"],
        env=_env(),
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        stdin=subprocess.DEVNULL,
        creationflags=getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0) | getattr(subprocess, "DETACHED_PROCESS", 0),
    )
    wait_ready(node)


def stop_node(node: str, mode: str = "fast") -> None:
    if is_running(node):
        _run([_bin("pg_ctl"), "stop", "-D", str(_data_dir(node)), "-m", mode, "-w", "-t", "60"])


def _psql(node: str, sql: str, database: str = "postgres") -> str:
    cfg = get_settings().node(node)
    result = _run(
        [_bin("psql"), "-h", cfg.host, "-p", str(cfg.port), "-U", cfg.user, "-d", database, "-tAc", sql]
    )
    return result.stdout.strip()


def _ensure_database(node: str) -> None:
    cfg = get_settings().node(node)
    exists = _psql(node, f"SELECT 1 FROM pg_database WHERE datname = '{cfg.database}'")
    if exists != "1":
        _psql(node, f'CREATE DATABASE "{cfg.database}"')


def _init_primary(node: str) -> None:
    settings = get_settings()
    data = _data_dir(node)
    if (data / "PG_VERSION").exists():
        return
    data.parent.mkdir(parents=True, exist_ok=True)
    pwfile = settings.cluster_dir / "pwfile"
    pwfile.write_text(settings.node(node).password + "\n", encoding="utf-8")
    _run(
        [
            _bin("initdb"),
            "-D", str(data),
            "-U", settings.node(node).user,
            "--auth=scram-sha-256",
            f"--pwfile={pwfile}",
            "--encoding=UTF8",
            "--no-locale",
        ]
    )
    pwfile.unlink(missing_ok=True)
    _write_node_conf(node)


def _init_replica() -> None:
    data = _data_dir(READ_REPLICA)
    if (data / "PG_VERSION").exists():
        return
    source = get_settings().node(SHARD_APAC_MENA)
    slot = _psql(SHARD_APAC_MENA, f"SELECT 1 FROM pg_replication_slots WHERE slot_name = '{REPLICATION_SLOT}'")
    if slot == "1":
        _psql(SHARD_APAC_MENA, f"SELECT pg_drop_replication_slot('{REPLICATION_SLOT}')")
    _run(
        [
            _bin("pg_basebackup"),
            "-h", source.host,
            "-p", str(source.port),
            "-U", source.user,
            "-D", str(data),
            "-R",
            "-X", "stream",
            "-C",
            "-S", REPLICATION_SLOT,
            "-c", "fast",
        ]
    )
    _write_node_conf(READ_REPLICA)


def up() -> None:
    settings = get_settings()
    settings.cluster_dir.mkdir(parents=True, exist_ok=True)
    for node in PRIMARIES:
        _init_primary(node)
        start_node(node)
        _ensure_database(node)
    _init_replica()
    start_node(READ_REPLICA)
    status()


def down() -> None:
    for node in (READ_REPLICA, *reversed(PRIMARIES)):
        stop_node(node)
    status()


def reset() -> None:
    down()
    cluster_dir = get_settings().cluster_dir
    if cluster_dir.exists():
        shutil.rmtree(cluster_dir)
    print(f"removed {cluster_dir}")


def status() -> None:
    settings = get_settings()
    for node in NODE_NAMES:
        cfg = settings.node(node)
        state = "ready" if is_ready(node) else ("running" if is_running(node) else "stopped")
        print(f"{node:<22} {cfg.host}:{cfg.port:<6} {state}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="native_cluster")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("up")
    sub.add_parser("down")
    sub.add_parser("status")
    sub.add_parser("reset")
    stop = sub.add_parser("stop-node")
    stop.add_argument("node", choices=NODE_NAMES)
    start = sub.add_parser("start-node")
    start.add_argument("node", choices=NODE_NAMES)
    args = parser.parse_args(argv)
    if args.command == "up":
        up()
    elif args.command == "down":
        down()
    elif args.command == "status":
        status()
    elif args.command == "reset":
        reset()
    elif args.command == "stop-node":
        stop_node(args.node)
    elif args.command == "start-node":
        start_node(args.node)
    return 0


if __name__ == "__main__":
    sys.exit(main())
