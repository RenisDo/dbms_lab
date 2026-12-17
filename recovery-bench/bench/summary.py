"""One CSV row per finished run (spec section 9), rebuilt from the run directories.

Rebuilding from meta/timeline/verify (instead of appending) keeps summary.csv correct across
resumes and re-runs. Only canonical run directories (runs/<run_id>) with a verify.json count;
renamed attempts (<run_id>.invalid-N / .aborted-N) are ignored.

    python -m bench.summary results/<matrix_id>
"""
from __future__ import annotations

import csv
import json
import re
import sys
from pathlib import Path

from . import paths

CANONICAL = re.compile(r"-r\d+$")   # runs/<run_id>; renamed attempts end in .invalid-N

COLUMNS = [
    "matrix_id", "block", "run_id", "engine", "version", "workload", "profile", "concurrency",
    "volume", "rows_per_tx", "m_workers", "commit_half", "log_target_gb", "rep", "seed", "valid",
    "tps_avg", "lat_p50_ms", "lat_p95_ms", "lat_p99_ms",
    "n_attempts", "n_acked", "n_inflight", "n_inflight_present", "n_inflight_absent",
    "n_lost_acked", "n_phantom", "n_partial", "n_unknown_in_db", "lost_ratio", "loss_window_ms", "loss_window_eff_ms", "kill_cmd_ms",
    "invariant_violations", "atomicity_violations",
    "crash_delay_s", "load_s", "kill_to_start_ms", "recovery_time_ms", "rows_usable_ms",
    "downtime_ms", "redo_bytes", "redo_target_reached", "redo_rate_mb_s", "log_redo_bytes",
    "redo_elapsed_s", "rollback_elapsed_s", "rollback_done_after_ready_s", "n_rolled_back_trx",
    "rows_to_undo", "w2_updates_s", "peak_mem_mb", "peak_cpu_pct", "client_cpu_pct_peak",
    "client_rss_mb_peak", "invalid_reasons",
]


def _load(p: Path) -> dict:
    return json.loads(p.read_text(encoding="utf-8")) if p.exists() else {}


def _stats_peaks(p: Path) -> tuple[float | None, float | None]:
    if not p.exists():
        return None, None
    mem = cpu = None
    with open(p, encoding="utf-8") as fh:
        for r in csv.DictReader(fh):
            try:
                m, c = float(r["mem_mb"]), float(r["cpu_pct"])
            except (KeyError, TypeError, ValueError):
                continue
            mem = m if mem is None else max(mem, m)
            cpu = c if cpu is None else max(cpu, c)
    return mem, cpu


def row(run_dir: Path, matrix_id: str) -> dict | None:
    rp = paths.RunPaths(matrix_id, run_dir.name)
    v = _load(rp.verify)
    if not v:
        return None
    meta, tl = _load(rp.meta), _load(rp.timeline)
    spec = meta.get("spec", {})
    crash = spec.get("crash") or {}
    log = tl.get("log") or {}
    lat = tl.get("latency_ms") or {}
    cls = v.get("classes") or {}
    mem, cpu = _stats_peaks(rp.stats)
    client = meta.get("client") or tl.get("client") or {}
    rate = tl.get("redo_rate_bytes_per_s")
    return {
        "matrix_id": matrix_id, "block": spec.get("block", ""), "run_id": run_dir.name,
        "engine": meta.get("engine"), "version": meta.get("server_version"),
        "workload": spec.get("workload"), "profile": spec.get("profile"),
        "concurrency": spec.get("concurrency") if spec.get("workload") != "w2" else None,
        "volume": crash.get("target_acked") if crash.get("mode") == "volume" else None,
        "rows_per_tx": spec.get("rows_per_tx") if spec.get("workload") == "w2" else None,
        "m_workers": spec.get("m_workers") if spec.get("workload") == "w2" else None,
        "commit_half": spec.get("commit_half") if spec.get("workload") == "w2" else None,
        "log_target_gb": spec.get("log_target_gb") if spec.get("workload") == "w3" else None,
        "rep": spec.get("rep"), "seed": meta.get("seed"), "valid": v.get("valid"),
        "tps_avg": tl.get("tps_avg"), "lat_p50_ms": lat.get("p50"), "lat_p95_ms": lat.get("p95"),
        "lat_p99_ms": lat.get("p99"),
        "n_attempts": v.get("n_attempts"), "n_acked": v.get("n_acked"),
        "n_inflight": v.get("n_inflight"), "n_inflight_present": cls.get("INFLIGHT_PRESENT"),
        "n_inflight_absent": cls.get("INFLIGHT_ABSENT"), "n_lost_acked": v.get("n_lost_acked"),
        "n_phantom": v.get("n_phantom"), "n_partial": v.get("n_partial"),
        "n_unknown_in_db": v.get("n_unknown_in_db"), "lost_ratio": v.get("lost_ratio"),
        "loss_window_ms": v.get("loss_window_ms"),
        "loss_window_eff_ms": v.get("loss_window_eff_ms"), "kill_cmd_ms": tl.get("kill_cmd_ms"),
        "invariant_violations": v.get("invariant_violations"),
        "atomicity_violations": v.get("atomicity_violations"),
        "crash_delay_s": meta.get("crash_delay_s"), "load_s": tl.get("load_s"),
        "kill_to_start_ms": tl.get("kill_to_start_ms"),
        "recovery_time_ms": tl.get("recovery_time_ms"), "rows_usable_ms": tl.get("rows_usable_ms"),
        "downtime_ms": tl.get("downtime_ms"), "redo_bytes": tl.get("redo_bytes"),
        "redo_target_reached": tl.get("redo_target_reached"),
        "redo_rate_mb_s": rate / 1024 ** 2 if rate else None,
        "log_redo_bytes": log.get("redo_replayed_bytes", log.get("redo_scanned_bytes")),
        "redo_elapsed_s": log.get("redo_elapsed_s"),
        "rollback_elapsed_s": log.get("rollback_elapsed_s"),
        "rollback_done_after_ready_s": log.get("rollback_done_after_ready_s"),
        "n_rolled_back_trx": log.get("n_rolled_back_trx"), "rows_to_undo": log.get("rows_to_undo"),
        "w2_updates_s": tl.get("w2_updates_s"), "peak_mem_mb": mem, "peak_cpu_pct": cpu,
        "client_cpu_pct_peak": client.get("cpu_pct_peak"),
        "client_rss_mb_peak": client.get("rss_mb_peak"),
        "invalid_reasons": "; ".join(v.get("invalid_reasons") or []),
    }


def build(matrix_id: str) -> Path:
    runs = paths.matrix_dir(matrix_id) / "runs"
    rows = []
    if runs.exists():
        for d in sorted(runs.iterdir()):
            if d.is_dir() and CANONICAL.search(d.name):
                r = row(d, matrix_id)
                if r:
                    rows.append(r)
    out = paths.matrix_dir(matrix_id) / "summary.csv"
    out.parent.mkdir(parents=True, exist_ok=True)
    with open(out, "w", encoding="utf-8", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=COLUMNS)
        w.writeheader()
        w.writerows(rows)
    return out


def main(argv: list[str] | None = None) -> int:
    argv = argv if argv is not None else sys.argv[1:]
    if not argv:
        print("usage: python -m bench.summary results/<matrix_id>")
        return 2
    print(build(Path(argv[0]).name))
    return 0


if __name__ == "__main__":
    sys.exit(main())
