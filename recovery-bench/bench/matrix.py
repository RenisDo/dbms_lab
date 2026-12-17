"""Run a whole matrix from YAML, resumable.

    python -m bench.matrix configs/matrix_smoke.yaml
    python -m bench.matrix configs/matrix_full.yaml --dry-run
    python -m bench.matrix configs/matrix_full.yaml --only "w2" --limit 5

Resume rules (per run_id):
    runs/<run_id>/verify.json with valid=true      -> skip
    verify.json with valid=false                    -> renamed <run_id>.invalid-N, logged in
                                                       invalid_runs.csv, re-run
    directory without verify.json (interrupted)     -> renamed <run_id>.aborted-N, re-run
At most 1 + MAX_RERUNS attempts per run_id. Run order is shuffled with a fixed seed
(derived from matrix_id) to spread thermal/cache drift across cells.
"""
from __future__ import annotations

import argparse
import csv
import json
import random
import re
import shutil
import sys
import time
import traceback
from datetime import datetime, timezone
from pathlib import Path

import yaml

from . import config, paths, summary
from .docker_ctl import DockerCtl
from .run import RunSpec, execute_run

MAX_RERUNS = 2
EST_S = {"w1": 95, "w2": 70, "w3": 150}       # rough per-run duration for --dry-run

_LIST_KEYS = ("engines", "profiles", "concurrency", "volume", "rows_per_tx", "m_workers",
              "commit_half", "log_target_gb")


def _as_list(v):
    return v if isinstance(v, list) else [v]


def expand(cfg: dict) -> list[RunSpec]:
    """YAML dict -> list of RunSpecs (unshuffled, duplicates rejected)."""
    matrix_id = cfg["matrix_id"]
    default_repeats = int(cfg.get("repeats", 1))
    specs: list[RunSpec] = []
    for b in cfg["blocks"]:
        unknown = set(b) - {"name", "workload", "repeats", "crash", "warmup_s", "max_load_s",
                            "hot_set", "coupon_pool", "overrides", "crash_kind", *_LIST_KEYS}
        if unknown:
            raise ValueError(f"block {b.get('name')}: unknown keys {sorted(unknown)}")
        wl = b["workload"]
        reps = int(b.get("repeats", default_repeats))
        common = {k: b[k] for k in ("warmup_s", "max_load_s", "hot_set", "coupon_pool",
                                    "overrides", "crash_kind") if k in b}
        for eng in _as_list(b["engines"]):
            for prof in _as_list(b.get("profiles", ["durable"])):
                variants: list[dict] = []
                if wl == "w1" and "volume" in b:
                    conc = _as_list(b.get("concurrency", [100]))
                    variants = [{"concurrency": c, "crash": {"mode": "volume", "target_acked": int(v)}}
                                for c in conc for v in _as_list(b["volume"])]
                elif wl == "w1":
                    crash = b.get("crash", {"mode": "random", "t_min_s": 10, "t_max_s": 40})
                    variants = [{"concurrency": int(c), "crash": dict(crash)}
                                for c in _as_list(b.get("concurrency", [100]))]
                elif wl == "w2":
                    variants = [{"rows_per_tx": int(n), "m_workers": int(m), "commit_half": bool(h)}
                                for n in _as_list(b.get("rows_per_tx", [20000]))
                                for m in _as_list(b.get("m_workers", [16]))
                                for h in _as_list(b.get("commit_half", [False]))]
                elif wl == "w3":
                    variants = [{"log_target_gb": float(g),
                                 "concurrency": int(_as_list(b.get("concurrency", [100]))[0])}
                                for g in _as_list(b.get("log_target_gb", [2]))]
                else:
                    raise ValueError(f"unknown workload {wl!r}")
                for var in variants:
                    for rep in range(1, reps + 1):
                        specs.append(RunSpec(engine=eng, workload=wl, profile=prof, rep=rep,
                                             matrix_id=matrix_id, block=b["name"],
                                             **common, **var))
    seen: dict[str, str] = {}
    for s in specs:
        if s.run_id in seen:
            raise ValueError(f"duplicate run_id {s.run_id} (blocks {seen[s.run_id]} and {s.block})")
        seen[s.run_id] = s.block
    return specs


def ordered(specs: list[RunSpec], matrix_id: str) -> list[RunSpec]:
    out = list(specs)
    random.Random(config.run_seed(f"order:{matrix_id}")).shuffle(out)
    return out


def _attempt_dirs(run_dir: Path) -> list[Path]:
    return sorted(run_dir.parent.glob(run_dir.name + ".invalid-*")) + \
        sorted(run_dir.parent.glob(run_dir.name + ".aborted-*"))


def _retire(run_dir: Path, kind: str) -> Path:
    n = 1 + len(list(run_dir.parent.glob(f"{run_dir.name}.{kind}-*")))
    dst = run_dir.with_name(f"{run_dir.name}.{kind}-{n}")
    shutil.move(str(run_dir), str(dst))
    return dst


def _log_invalid(matrix_id: str, run_id: str, reasons: str, moved_to: Path) -> None:
    f = paths.matrix_dir(matrix_id) / "invalid_runs.csv"
    new = not f.exists()
    with open(f, "a", encoding="utf-8", newline="") as fh:
        w = csv.writer(fh)
        if new:
            w.writerow(["utc", "run_id", "reasons", "moved_to"])
        w.writerow([datetime.now(timezone.utc).isoformat(), run_id, reasons, moved_to.name])


def _status(rp: paths.RunPaths) -> str:
    if rp.verify.exists():
        v = json.loads(rp.verify.read_text(encoding="utf-8"))
        return "valid" if v.get("valid") else "invalid"
    return "partial" if rp.dir.exists() else "todo"


def _snapshot_config(cfg_path: Path, matrix_id: str, force: bool) -> None:
    dst = paths.matrix_dir(matrix_id) / "matrix.yaml"
    dst.parent.mkdir(parents=True, exist_ok=True)
    text = cfg_path.read_text(encoding="utf-8")
    if dst.exists() and dst.read_text(encoding="utf-8") != text and not force:
        raise SystemExit(f"{dst} differs from {cfg_path}; resume needs an unchanged matrix "
                         f"(use a new matrix_id, or --force to overwrite)")
    dst.write_text(text, encoding="utf-8")


def run_matrix(cfg_path: Path, dry_run: bool = False, only: str | None = None,
               limit: int | None = None, force: bool = False) -> int:
    cfg = yaml.safe_load(cfg_path.read_text(encoding="utf-8"))
    matrix_id = cfg["matrix_id"]
    specs = ordered(expand(cfg), matrix_id)
    if only:
        rx = re.compile(only)
        specs = [s for s in specs if rx.search(s.run_id) or rx.search(s.block)]
    todo = [s for s in specs if _status(paths.RunPaths(matrix_id, s.run_id)) != "valid"]
    if limit:
        todo = todo[:limit]
    est = sum(EST_S[s.workload] + (300 if s.crash_kind == "os" else 0) for s in todo)
    print(f"matrix {matrix_id}: {len(specs)} runs, {len(specs) - len(todo) if not limit else '?'} "
          f"done, {len(todo)} to run, estimate ~{est / 3600:.1f} h", flush=True)
    if dry_run:
        for s in todo:
            print(f"  {s.block:12s} {s.run_id}")
        return 0
    _snapshot_config(cfg_path, matrix_id, force)
    ctl = DockerCtl()
    failed: list[str] = []
    t0 = time.time()
    try:
        for i, s in enumerate(todo, 1):
            rp = paths.RunPaths(matrix_id, s.run_id)
            print(f"\n=== [{i}/{len(todo)}] {s.run_id} (elapsed {(time.time() - t0) / 60:.0f} min)",
                  flush=True)
            ok = False
            while True:
                st = _status(rp)
                if st == "valid":
                    ok = True
                    break
                if st == "invalid":
                    v = json.loads(rp.verify.read_text(encoding="utf-8"))
                    reasons = "; ".join(v.get("invalid_reasons") or [])
                    moved = _retire(rp.dir, "invalid")
                    _log_invalid(matrix_id, s.run_id, reasons, moved)
                    print(f"    INVALID ({reasons}) -> {moved.name}", flush=True)
                elif st == "partial":
                    moved = _retire(rp.dir, "aborted")
                    print(f"    incomplete directory -> {moved.name}", flush=True)
                if len(_attempt_dirs(rp.dir)) > MAX_RERUNS:
                    print(f"    giving up on {s.run_id} after {MAX_RERUNS + 1} attempts", flush=True)
                    break
                try:
                    execute_run(s, ctl)
                except KeyboardInterrupt:
                    raise
                except Exception:  # noqa: BLE001 - record and move on / retry
                    tb = traceback.format_exc()
                    print(tb, flush=True)
                    rp.dir.mkdir(parents=True, exist_ok=True)
                    (rp.dir / "error.txt").write_text(tb, encoding="utf-8")
            if not ok:
                failed.append(s.run_id)
            summary.build(matrix_id)
    finally:
        ctl.rm_all()
        summary.build(matrix_id)
    print(f"\nmatrix {matrix_id} finished in {(time.time() - t0) / 3600:.2f} h; "
          f"failed: {failed or 'none'}", flush=True)
    return 1 if failed else 0


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="python -m bench.matrix")
    ap.add_argument("config", type=Path)
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--only", help="regex on run_id or block name")
    ap.add_argument("--limit", type=int)
    ap.add_argument("--force", action="store_true",
                    help="overwrite results/<id>/matrix.yaml even if it differs")
    a = ap.parse_args(argv)
    cfg = a.config if a.config.is_absolute() or a.config.exists() else paths.BENCH_ROOT / a.config
    return run_matrix(cfg, a.dry_run, a.only, a.limit, a.force)


if __name__ == "__main__":
    sys.exit(main())
