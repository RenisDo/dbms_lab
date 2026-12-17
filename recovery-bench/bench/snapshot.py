"""Golden snapshot build / restore (= per-run reset).

build:   empty volume -> initdb by the image entrypoint -> dump + schema extension + bench_setup.sql
         -> verify row counts -> clean shutdown -> tar the data volume into rb_golden/<engine>.tar
restore: rm container -> recreate data volume -> untar golden -> start with the requested profile

Usage:
    python -m bench.snapshot build --engine pg|mysql|all
    python -m bench.snapshot restore --engine pg --profile durable
"""
from __future__ import annotations

import argparse
import sys
import time

from . import config, paths, probe
from .docker_ctl import DockerCtl

EXPECTED = {"inventory": 1200, "bench_coupons": 9999, "bench_stock": 1000000,
            "min_on_hand": 1000000, "bench_orders": 0}

COUNT_SQL = """
SELECT (SELECT COUNT(*) FROM product_inventories),
       (SELECT COUNT(*) FROM discount_coupons WHERE code LIKE 'BENCH%'),
       (SELECT COUNT(*) FROM bench_stock),
       (SELECT MIN(quantity_on_hand) FROM product_inventories),
       (SELECT COUNT(*) FROM orders WHERE client_request_id LIKE 'BENCH:%');
"""


def _log(msg: str) -> None:
    print(f"[snapshot {time.strftime('%H:%M:%S')}] {msg}", flush=True)


def verify_counts(engine: str, ctl: DockerCtl) -> dict:
    out = ctl.exec_sql(engine, COUNT_SQL).strip().splitlines()[-1]
    sep = "|" if config.engine(engine).name == "pg" else "\t"
    vals = [int(v) for v in out.split(sep)]
    return dict(zip(EXPECTED.keys(), vals))


def build(engine: str, ctl: DockerCtl | None = None) -> dict:
    ctl = ctl or DockerCtl()
    e = config.engine(engine)
    t0 = time.perf_counter()
    _log(f"{e.name}: removing containers and recreating volume {e.data_volume}")
    ctl.rm_all()
    ctl.volume_recreate(e.data_volume)
    ctl.up(e.name, config.server_args(e.name, "durable"))
    _log(f"{e.name}: waiting for initdb + server (first start can take ~1 min)")
    r = probe.wait_ready(e.name, timeout=600, interval=0.5)
    if not r.ok:
        raise RuntimeError(f"{e.name} did not become ready: {r.last_error}")
    for label, f in (("dump", paths.DUMP_FILES[e.name]),
                     ("schema extension", paths.SCHEMA_EXTENSION_FILES[e.name]),
                     ("bench_setup", paths.BENCH_SETUP_FILES[e.name])):
        _log(f"{e.name}: loading {label} ({f.name})")
        ctl.exec_sql_file(e.name, f)
    counts = verify_counts(e.name, ctl)
    if counts != EXPECTED:
        raise RuntimeError(f"{e.name}: unexpected counts {counts}, expected {EXPECTED}")
    _log(f"{e.name}: counts OK {counts}")
    if e.name == "pg":
        ctl.exec_sql(e.name, "CHECKPOINT;")
    else:
        ctl.exec_sql(e.name, "SET GLOBAL innodb_fast_shutdown = 0;")  # full purge/merge before tar
    _log(f"{e.name}: clean shutdown")
    ctl.stop(e.name, 300)
    _log(f"{e.name}: archiving volume -> {config.GOLDEN_VOLUME}/{e.golden_tar}")
    ctl.tar_volume(e.data_volume, e.golden_tar)
    ctl.rm(e.name)
    _log(f"{e.name}: golden snapshot built in {time.perf_counter() - t0:.0f} s")
    return counts


def golden_exists(engine: str, ctl: DockerCtl | None = None) -> bool:
    return (ctl or DockerCtl()).golden_exists(config.engine(engine).golden_tar)


def restore(engine: str, profile: str, overrides: dict | None = None,
            ctl: DockerCtl | None = None) -> float:
    """Reset to the golden state and start the server with `profile`. Returns seconds taken
    (not including readiness wait)."""
    ctl = ctl or DockerCtl()
    e = config.engine(engine)
    t0 = time.perf_counter()
    ctl.rm_all()  # one engine at a time
    ctl.volume_recreate(e.data_volume)
    ctl.untar_volume(e.golden_tar, e.data_volume)
    ctl.up(e.name, config.server_args(e.name, profile, overrides))
    return time.perf_counter() - t0


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="python -m bench.snapshot")
    sub = ap.add_subparsers(dest="cmd", required=True)
    b = sub.add_parser("build")
    b.add_argument("--engine", required=True, choices=["pg", "mysql", "all"])
    rs = sub.add_parser("restore")
    rs.add_argument("--engine", required=True, choices=["pg", "mysql"])
    rs.add_argument("--profile", default="durable", choices=sorted(config.PROFILES))
    a = ap.parse_args(argv)
    if a.cmd == "build":
        for eng in (["pg", "mysql"] if a.engine == "all" else [a.engine]):
            build(eng)
        return 0
    secs = restore(a.engine, a.profile)
    r = probe.wait_ready(a.engine, timeout=300)
    print(f"restored {a.engine} ({a.profile}) in {secs:.1f} s; ready={r.ok} {r.last_error if not r.ok else ''}")
    return 0 if r.ok else 1


if __name__ == "__main__":
    sys.exit(main())
