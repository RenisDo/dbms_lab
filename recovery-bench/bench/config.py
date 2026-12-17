"""Engines, durability profiles, naming and seeding.

Profiles are passed to the servers as command-line flags (not mounted config
files): Docker Desktop on Windows mounts NTFS files as world-writable and
mysqld silently ignores world-writable option files.
"""
from __future__ import annotations

import hashlib
import os
import random
from dataclasses import dataclass


@dataclass(frozen=True)
class EngineSpec:
    name: str          # "pg" | "mysql"
    short: str         # run_id prefix: "pg" | "my"
    service: str       # compose service
    container: str
    data_volume: str
    golden_tar: str    # file name inside the rb_golden volume
    port: int
    user: str
    password: str
    database: str


GOLDEN_VOLUME = "rb_golden"

ENGINES: dict[str, EngineSpec] = {
    "pg": EngineSpec("pg", "pg", "pg", "rb_pg", "rb_pg_data", "pg.tar",
                     int(os.getenv("RB_PG_PORT", "15432")), "postgres", "bench", "ecommerce_lab"),
    "mysql": EngineSpec("mysql", "my", "mysql", "rb_mysql", "rb_mysql_data", "mysql.tar",
                        int(os.getenv("RB_MY_PORT", "13306")), "root", "bench", "ecommerce_lab"),
}

_ALIASES = {"pg": "pg", "postgres": "pg", "postgresql": "pg",
            "mysql": "mysql", "my": "mysql", "innodb": "mysql"}


def engine(name: str) -> EngineSpec:
    try:
        return ENGINES[_ALIASES[name.lower()]]
    except KeyError:
        raise ValueError(f"unknown engine {name!r}") from None


# Equal buffers for fairness (spec section 11).
PG_BASE = {
    "listen_addresses": "*",
    "shared_buffers": "4GB",
    "max_connections": "1100",
    "wal_writer_delay": "200ms",
    "log_checkpoints": "on",
}
MY_BASE = {
    "innodb-buffer-pool-size": "4G",
    "max-connections": "1100",
    "skip-name-resolve": "ON",
    "innodb-redo-log-capacity": "1G",
    "log-error-verbosity": "3",
}

PROFILES: dict[str, dict[str, dict[str, str]]] = {
    "durable": {
        "pg": {"fsync": "on", "synchronous_commit": "on", "full_page_writes": "on"},
        "mysql": {"innodb-flush-log-at-trx-commit": "1", "sync-binlog": "1",
                  "innodb-doublewrite": "ON"},
    },
    "relaxed": {
        "pg": {"fsync": "on", "synchronous_commit": "off", "full_page_writes": "on"},
        "mysql": {"innodb-flush-log-at-trx-commit": "2", "sync-binlog": "0",
                  "innodb-doublewrite": "ON"},
    },
    "unsafe": {
        "pg": {"fsync": "off", "synchronous_commit": "off", "full_page_writes": "off"},
        "mysql": {"innodb-flush-log-at-trx-commit": "0", "sync-binlog": "0",
                  "innodb-doublewrite": "OFF"},
    },
    # W3-fpw block: durable commit, but full_page_writes / doublewrite off.
    "nofpw": {
        "pg": {"fsync": "on", "synchronous_commit": "on", "full_page_writes": "off"},
        "mysql": {"innodb-flush-log-at-trx-commit": "1", "sync-binlog": "1",
                  "innodb-doublewrite": "OFF"},
    },
}


def server_settings(engine_name: str, profile: str,
                    overrides: dict[str, str] | None = None) -> dict[str, str]:
    e = engine(engine_name).name
    if profile not in PROFILES:
        raise ValueError(f"unknown profile {profile!r}")
    base = PG_BASE if e == "pg" else MY_BASE
    return {**base, **PROFILES[profile][e], **(overrides or {})}


def server_args(engine_name: str, profile: str,
                overrides: dict[str, str] | None = None) -> list[str]:
    e = engine(engine_name).name
    settings = server_settings(e, profile, overrides)
    if e == "pg":
        args = ["postgres"]
        for k, v in settings.items():
            args += ["-c", f"{k}={v}"]
    else:
        args = ["mysqld"] + [f"--{k}={v}" for k, v in settings.items()]
    for a in args:
        if any(c.isspace() for c in a):
            raise ValueError(f"server arg contains whitespace: {a!r}")
    return args


def split_concurrency(n: int, threads_per_proc: int = 25, max_procs: int = 8) -> list[int]:
    """Number of threads for each client process (spec 15: 50=2x25 ... 1000=8x125)."""
    if n <= 0:
        raise ValueError("concurrency must be positive")
    procs = min(max_procs, max(1, -(-n // threads_per_proc)))
    base, rem = divmod(n, procs)
    return [base + (1 if i < rem else 0) for i in range(procs)]


def make_run_id(engine_name: str, workload: str, profile: str, axis: str, rep: int) -> str:
    return f"{engine(engine_name).short}-{workload}-{profile}-{axis}-r{rep}"


def run_seed(run_id: str) -> int:
    return int(hashlib.sha256(run_id.encode("utf-8")).hexdigest()[:12], 16)


def crash_delay_s(run_id: str, t_min: float = 10.0, t_max: float = 40.0) -> float:
    return random.Random(run_seed(run_id)).uniform(t_min, t_max)
