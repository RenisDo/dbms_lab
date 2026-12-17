"""One benchmark run: reset -> warmup -> load -> crash -> restart -> readiness -> verify.

    python -m bench.run --engine pg --workload w1 --profile relaxed --concurrency 100
    python -m bench.run --engine mysql --workload w2 --rows-per-tx 20000 --m-workers 16
    python -m bench.run --engine pg --workload w3 --log-target-gb 2

verify.json is always the last file written: it marks the run as finished (matrix resume).
"""
from __future__ import annotations

import argparse
import json
import platform
import statistics
import sys
import time
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone

from . import config, db, logparse, paths, probe, snapshot, stats, verify
from .docker_ctl import DockerCtl
from .ledger import LedgerWriter, anchor, read_ledger
from .workers import WorkerPool
from .workloads import w2_bulk, w3_redo

WARMUP_THREADS = 4
WARMUP_RATE_PER_THREAD = 20.0   # tx/s per warmup thread
WARMUP_PROC_OFFSET = 90         # keeps payments.transaction_reference unique vs main procs
WORKLOADS = ("w1", "w2", "w3")
CRASH_KINDS = ("process", "os")


@dataclass
class RunSpec:
    engine: str
    workload: str = "w1"
    profile: str = "durable"
    concurrency: int = 100
    rep: int = 1
    matrix_id: str = "adhoc"
    block: str = ""
    warmup_s: float = 30.0
    crash: dict = field(default_factory=lambda: {"mode": "random", "t_min_s": 10.0, "t_max_s": 40.0})
    hot_set: int | None = None
    coupon_pool: int | None = None
    overrides: dict | None = None
    # W2
    rows_per_tx: int = 20000
    m_workers: int = 16
    commit_half: bool = False
    # W3
    log_target_gb: float = 2.0
    max_load_s: float = 900.0
    # crash tier: "process" = docker kill -s KILL; "os" = wsl --shutdown (whole Docker VM)
    crash_kind: str = "process"

    def __post_init__(self):
        if self.crash_kind not in CRASH_KINDS:
            raise ValueError(f"unknown crash_kind {self.crash_kind!r}")
        if self.workload not in WORKLOADS:
            raise ValueError(f"unknown workload {self.workload!r}")
        self.engine = config.engine(self.engine).name
        if self.profile not in config.PROFILES:
            raise ValueError(f"unknown profile {self.profile!r}")

    @property
    def axis(self) -> str:
        return self._axis() + ("-os" if self.crash_kind == "os" else "")

    def _axis(self) -> str:
        if self.workload == "w2":
            return f"n{self.rows_per_tx}-m{self.m_workers}" + ("-half" if self.commit_half else "")
        if self.workload == "w3":
            return f"g{self.log_target_gb:g}"
        if self.crash.get("mode") == "volume":
            return f"v{self.crash['target_acked']}"
        return f"c{self.concurrency}"

    @property
    def run_id(self) -> str:
        return config.make_run_id(self.engine, self.workload, self.profile, self.axis, self.rep)

    def server_overrides(self) -> dict:
        o = w3_redo.overrides(self.engine) if self.workload == "w3" else {}
        return {**o, **(self.overrides or {})}


def _log(run_id: str, msg: str) -> None:
    print(f"[{time.strftime('%H:%M:%S')} {run_id}] {msg}", flush=True)


def _write_json(path, obj) -> None:
    path.write_text(json.dumps(obj, indent=2, default=str), encoding="utf-8")


def capture_server_info(engine: str) -> dict:
    conn = db.connect(engine, autocommit=True)
    try:
        cur = conn.cursor()
        if config.engine(engine).name == "pg":
            cur.execute("SELECT version()")
            version = cur.fetchone()[0]
            cur.execute("SHOW ALL")
        else:
            cur.execute("SELECT VERSION()")
            version = cur.fetchone()[0]
            cur.execute("SHOW GLOBAL VARIABLES")
        return {"version": version, "settings": {r[0]: r[1] for r in cur.fetchall()}}
    finally:
        conn.close()


def _pct(values: list[float], p: float) -> float | None:
    if not values:
        return None
    values = sorted(values)
    k = min(len(values) - 1, max(0, round(p / 100 * (len(values) - 1))))
    return values[k]


def _sleep_until(t_ns: int) -> None:
    while time.perf_counter_ns() < t_ns - 2_000_000:
        time.sleep(min(0.5, max(0.0, (t_ns - time.perf_counter_ns()) / 1e9 - 0.002)))
    while time.perf_counter_ns() < t_ns:
        pass


# ------------------------------------------------------------------ workload phases
# Each returns (timeline_extra, after_restart) where after_restart() joins client threads.

def _warmup_w1(spec: RunSpec, rp: paths.RunPaths, seed: int) -> None:
    wp = WorkerPool(spec.engine, spec.run_id, [WARMUP_THREADS], [rp.warmup_ledger], seed,
                    phase="warmup", proc_offset=WARMUP_PROC_OFFSET, hot_set=spec.hot_set,
                    coupon_pool=spec.coupon_pool, rate_per_thread=WARMUP_RATE_PER_THREAD)
    wp.start_processes()
    wp.wait_connected(120)
    wp.go()
    time.sleep(spec.warmup_s)
    wp.stop()
    wres = wp.join(120)
    if wres["terminated"] or any(c != 0 for c in wres["exit_codes"]):
        raise RuntimeError(f"warmup pool failed: {wres}")


def _start_w1_pool(spec: RunSpec, rp: paths.RunPaths, seed: int) -> tuple[WorkerPool, int]:
    tpp = config.split_concurrency(spec.concurrency)
    pool = WorkerPool(spec.engine, spec.run_id, tpp, [rp.ledger_file(i) for i in range(len(tpp))],
                      seed, phase="main", hot_set=spec.hot_set, coupon_pool=spec.coupon_pool)
    _log(spec.run_id, f"starting {spec.concurrency} connections as {tpp}")
    pool.start_processes()
    pool.wait_connected(300)
    return pool, pool.go()


def _load_w1(spec, rp, seed, ctl, crash_delay):
    pool, t_load = _start_w1_pool(spec, rp, seed)
    if crash_delay is not None:
        _log(spec.run_id, f"load running; SIGKILL in {crash_delay:.2f} s")
        target = t_load + int(crash_delay * 1e9)
        while time.perf_counter_ns() < target - 2_000_000_000:
            time.sleep(1.0)
            _log(spec.run_id, f"acked={pool.acked()}")
        _sleep_until(target)
    else:
        goal = int(spec.crash["target_acked"])
        _log(spec.run_id, f"load running; SIGKILL after {goal} ACKed tx")
        while pool.acked() < goal:
            time.sleep(0.005)
    acked = pool.acked()
    t_req, t_done = _crash(spec, ctl)
    pool.stop()
    _log(spec.run_id, f"KILLED (acked counter={acked})")
    extra = {"t_load_start_ns": t_load, "t_kill_req_ns": t_req, "t_kill_done_ns": t_done,
             "acked_counter_at_kill": acked}
    return extra, lambda: {"workers": pool.join()}


def _load_w2(spec, rp, seed, ctl, crash_delay):
    rng = w2_bulk.ranges(spec.m_workers, spec.rows_per_tx)
    committers = w2_bulk.committing_workers(spec.m_workers, spec.commit_half)
    ledger = LedgerWriter(rp.ledger_file(0))
    workers = [w2_bulk.W2Worker(spec.engine, spec.run_id, k, lo, hi, k in committers,
                                ledger.append) for k, (lo, hi) in enumerate(rng)]
    _log(spec.run_id, f"{spec.m_workers} workers x {spec.rows_per_tx} rows "
                      f"({len(committers)} commit)")
    t_load = time.perf_counter_ns()
    for w in workers:
        w.start()
    deadline = time.perf_counter() + spec.max_load_s
    while not all(w.done.is_set() for w in workers):
        if time.perf_counter() > deadline:
            break
        time.sleep(0.01)
    t_barrier = time.perf_counter_ns()
    n_done = sum(w.done.is_set() for w in workers)
    t_req, t_done = _crash(spec, ctl)
    _log(spec.run_id, f"KILLED at barrier ({n_done}/{len(workers)} workers done, "
                      f"{(t_barrier - t_load) / 1e9:.1f} s of updates)")

    def after():
        for w in workers:
            w.release.set()
        for w in workers:
            w.thread.join(60)
        for w in workers:
            if w.record is None:      # never reached the barrier
                ledger.append({"kind": "w2", "w": f"w2-{w.k:02d}", "tag": w2_bulk.tag(spec.run_id, w.k),
                               "n_rows": w.hi - w.lo + 1, "st": w2_bulk.ERROR,
                               "err": "barrier timeout"})
        ledger.close()
        return {"w2_barrier_complete": n_done == len(workers)}

    extra = {"t_load_start_ns": t_load, "t_barrier_ns": t_barrier, "t_kill_req_ns": t_req,
             "t_kill_done_ns": t_done, "w2_updates_s": (t_barrier - t_load) / 1e9,
             "w2_ranges": rng, "w2_committers": sorted(committers)}
    return extra, after


def _load_w3(spec, rp, seed, ctl, crash_delay):
    target = int(spec.log_target_gb * 1024 ** 3)
    pool, t_load = _start_w1_pool(spec, rp, seed)
    bulks = [w3_redo.BulkUpdater(spec.engine, j) for j in range(w3_redo.BULK_THREADS)]
    for b in bulks:
        b.start()
    mon = db.connect(spec.engine, autocommit=True, read_timeout=30)
    samples = []
    reached = False
    deadline = time.perf_counter() + spec.max_load_s
    last_log = 0.0
    try:
        while True:
            r = w3_redo.redo_since_checkpoint(mon, spec.engine)
            now = time.perf_counter_ns()
            samples.append((now, r["bytes"]))
            if r["bytes"] >= target:
                reached = True
                break
            if time.perf_counter() > deadline or any(b.error for b in bulks):
                break
            if time.perf_counter() - last_log > 5:
                last_log = time.perf_counter()
                _log(spec.run_id, f"redo since checkpoint {r['bytes'] / 1024 ** 2:,.0f} MB "
                                  f"/ {target / 1024 ** 2:,.0f} MB, acked={pool.acked()}")
            time.sleep(0.25)
        final = w3_redo.redo_since_checkpoint(mon, spec.engine)
        t_req, t_done = _crash(spec, ctl)
    finally:
        try:
            mon.close()
        except Exception:  # noqa: BLE001
            pass
    for b in bulks:
        b.stop.set()
    pool.stop()
    _log(spec.run_id, f"KILLED at redo={final['bytes'] / 1024 ** 2:,.0f} MB (target "
                      f"{'reached' if reached else 'NOT reached'})")
    # MB/s over the whole load phase
    rate = None
    if len(samples) >= 2 and samples[-1][0] > samples[0][0]:
        rate = (samples[-1][1] - samples[0][1]) / ((samples[-1][0] - samples[0][0]) / 1e9)

    def after():
        for b in bulks:
            b.thread.join(30)
        return {"workers": pool.join(),
                "bulk": [{"commits": b.commits, "rows": b.rows, "error": b.error} for b in bulks]}

    extra = {"t_load_start_ns": t_load, "t_kill_req_ns": t_req, "t_kill_done_ns": t_done,
             "acked_counter_at_kill": pool.acked(), "redo_target_bytes": target,
             "redo_target_reached": reached, "redo_bytes": final["bytes"],
             "redo_lsn_current": final["current"], "redo_lsn_checkpoint": final["checkpoint"],
             "redo_rate_bytes_per_s": rate,
             "redo_samples": samples[:: max(1, len(samples) // 200)]}
    return extra, after


def _crash(spec: RunSpec, ctl: DockerCtl) -> tuple[int, int]:
    return ctl.os_crash() if spec.crash_kind == "os" else ctl.kill(spec.engine)


LOADERS = {"w1": _load_w1, "w2": _load_w2, "w3": _load_w3}


# ------------------------------------------------------------------ the run

def execute_run(spec: RunSpec, ctl: DockerCtl | None = None) -> paths.RunPaths:
    ctl = ctl or DockerCtl()
    eng = config.engine(spec.engine)
    run_id = spec.run_id
    rp = paths.RunPaths(spec.matrix_id, run_id)
    if rp.dir.exists() and any(rp.ledger_dir.glob("*.jsonl")):
        raise FileExistsError(f"{rp.dir} already has ledger files; delete it to re-run")
    rp.ensure()
    seed = config.run_seed(run_id)
    crash_delay = None
    if spec.workload == "w1" and spec.crash.get("mode", "random") == "random":
        crash_delay = config.crash_delay_s(run_id, spec.crash["t_min_s"], spec.crash["t_max_s"])
    overrides = spec.server_overrides()

    # 1) reset + start with profile
    _log(run_id, f"reset {eng.name} profile={spec.profile} overrides={overrides or '-'}")
    reset_s = snapshot.restore(eng.name, spec.profile, overrides, ctl)
    r = probe.wait_ready(eng.name, timeout=300)
    if not r.ok:
        raise RuntimeError(f"server not ready after reset: {r.last_error}")

    # 2) record actual configuration
    info = capture_server_info(eng.name)
    meta = {
        "run_id": run_id, "spec": asdict(spec), "seed": seed, "crash_delay_s": crash_delay,
        "engine": eng.name, "image_id": ctl.image_id(eng.name),
        "server_args": config.server_args(eng.name, spec.profile, overrides),
        "server_version": info["version"], "server_settings": info["settings"],
        "threads_per_proc": config.split_concurrency(spec.concurrency),
        "host": {"platform": platform.platform(), "python": sys.version.split()[0],
                 "machine": platform.machine()},
        "anchor": anchor(), "reset_s": reset_s,
        "created_utc": datetime.now(timezone.utc).isoformat(),
    }
    _write_json(rp.meta, meta)
    sampler = stats.Sampler(eng.container, rp.stats).start()
    try:
        return _execute_after_meta(spec, rp, ctl, eng, seed, crash_delay, sampler)
    finally:
        sampler.stop()


def _execute_after_meta(spec, rp, ctl, eng, seed, crash_delay, sampler) -> paths.RunPaths:
    run_id = spec.run_id
    # 3) warmup
    sampler.set_phase("warmup")
    if spec.workload in ("w2", "w3"):
        _log(run_id, f"prewarm bench_stock: {w2_bulk.prewarm(eng.name):.1f} s")
    if spec.workload in ("w1", "w3") and spec.warmup_s > 0:
        _log(run_id, f"warmup {spec.warmup_s:.0f} s")
        _warmup_w1(spec, rp, seed)

    # 4-5) load + crash
    sampler.set_phase("load")
    extra, after_restart = LOADERS[spec.workload](spec, rp, seed, ctl, crash_delay)
    t_kill_done = extra["t_kill_done_ns"]
    sampler.set_phase("recovery")

    # 6) restart + readiness (clients never reconnect)
    if spec.crash_kind == "os":
        back_s = ctl.wait_docker()
        extra["docker_back_s"] = back_s
        _log(run_id, f"Docker engine back after {back_s:.1f} s")
    t_start = ctl.start(eng.name)
    pr = probe.wait_ready(eng.name, timeout=1800)
    _log(run_id, f"ready={pr.ok} after {(pr.t_ready_ns - t_start) / 1e6 if pr.ok else -1:.0f} ms "
                 f"({pr.attempts} probes)")
    rows_usable = None
    if spec.workload == "w2" and pr.ok:
        open_ranges = [rg for k, rg in enumerate(extra["w2_ranges"])
                       if k not in set(extra["w2_committers"])]
        ids = [i for lo, hi in open_ranges for i in (lo, (lo + hi) // 2, hi)]
        rows_usable = probe.wait_rows_usable(eng.name, ids, timeout=1800)
        _log(run_id, f"rows usable={rows_usable.ok} after "
                     f"{(rows_usable.t_usable_ns - t_start) / 1e6 if rows_usable.ok else -1:.0f} ms")
    joined = after_restart()
    sampler.set_phase("verify")

    # 7) recovery log
    log_text = ctl.logs_since_start(eng.name)
    rp.db_log.write_text(log_text, encoding="utf-8")
    parsed = logparse.parse(eng.name, log_text)

    # 8) timeline (resource peaks over the load phase; stats.csv keeps the full series)
    client = sampler.stop()
    if client["warn_cpu_saturated"]:
        _log(run_id, f"WARNING client CPU peaked at {client['cpu_host_share_peak_load']}% of the "
                     f"host during load - the client may be the bottleneck")
    resources = stats.peaks(rp.stats, "load")
    ledger = read_ledger(rp.ledger_dir)
    t_load = extra["t_load_start_ns"]
    load_s = (extra["t_kill_req_ns"] - t_load) / 1e9
    main_acked = [x for x in ledger if x.get("phase") == "main" and x.get("st") == "ACKED"
                  and x.get("rid")]
    lat_ms = [(x["t_ack"] - x["t_begin"]) / 1e6 for x in main_acked]
    timeline = {
        **{k: v for k, v in extra.items() if k not in ("redo_samples",)},
        "t_start_ns": t_start, "t_ready_ns": pr.t_ready_ns, "ready": pr.ok,
        "probe_attempts": pr.attempts, "probe_last_error": pr.last_error,
        "load_s": load_s,
        "kill_cmd_ms": (t_kill_done - extra["t_kill_req_ns"]) / 1e6,
        "kill_to_start_ms": (t_start - t_kill_done) / 1e6,
        "recovery_time_ms": (pr.t_ready_ns - t_start) / 1e6 if pr.ok else None,
        "downtime_ms": (pr.t_ready_ns - t_kill_done) / 1e6 if pr.ok else None,
        "t_rows_usable_ns": rows_usable.t_usable_ns if rows_usable else None,
        "rows_usable_ms": ((rows_usable.t_usable_ns - t_start) / 1e6
                           if rows_usable and rows_usable.ok else None),
        "rows_usable_probe": asdict(rows_usable) if rows_usable else None,
        "n_acked_main": len(main_acked),
        "tps_avg": len(main_acked) / load_s if (load_s > 0 and main_acked) else None,
        "latency_ms": {"p50": _pct(lat_ms, 50), "p95": _pct(lat_ms, 95), "p99": _pct(lat_ms, 99),
                       "mean": statistics.fmean(lat_ms) if lat_ms else None},
        "log": parsed,
        "client": client,
        "resources_load": resources,
        "resources_recovery": stats.peaks(rp.stats, "recovery"),
        **joined,
    }
    if "redo_samples" in extra:
        timeline["redo_samples"] = extra["redo_samples"]
    _write_json(rp.timeline, timeline)

    # 9) verify -> verify.json (last file: marks the run as done)
    result = {"run_id": run_id, "workload": spec.workload, "engine": eng.name,
              "profile": spec.profile, "verified_utc": datetime.now(timezone.utc).isoformat()}
    reasons: list[str] = []
    if not pr.ok:
        reasons.append(f"server not ready after restart: {pr.last_error}")
    else:
        if spec.workload in ("w1", "w3"):
            result.update(verify.verify_w1(eng.name, run_id, ledger, t_kill_done))
        else:
            result.update(verify.verify_w2(eng.name, run_id, ledger))
            if not timeline.get("w2_barrier_complete"):
                reasons.append("W2 barrier not reached before kill")
            if rows_usable is not None and not rows_usable.ok:
                reasons.append("W2 rows never became usable")
        reasons += result.pop("invalid_reasons", [])
    if spec.workload == "w3" and not extra.get("redo_target_reached"):
        # still a valid data point (x axis = measured redo_bytes), but flagged
        result["note"] = "redo target not reached before max_load_s; redo_bytes is what was measured"
    for w in (joined.get("workers") or {}).get("terminated", []) or []:
        reasons.append(f"worker process {w} had to be terminated")
    result["invalid_reasons"] = reasons
    result["valid"] = not reasons
    verify.write(rp.verify, result)
    _log(run_id, "verify: " + json.dumps({k: result.get(k) for k in (
        "valid", "classes", "n_lost_acked", "invariant_violations", "atomicity_violations",
        "invalid_reasons") if k in result}))
    _log(run_id, f"done -> {rp.dir}")
    return rp


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="python -m bench.run")
    ap.add_argument("--engine", required=True, choices=["pg", "mysql"])
    ap.add_argument("--workload", default="w1", choices=list(WORKLOADS))
    ap.add_argument("--profile", default="durable", choices=sorted(config.PROFILES))
    ap.add_argument("--concurrency", type=int, default=100)
    ap.add_argument("--rep", type=int, default=1)
    ap.add_argument("--matrix-id", default="adhoc")
    ap.add_argument("--warmup", type=float, default=30.0, help="seconds (0 = no warmup)")
    ap.add_argument("--t-min", type=float, default=10.0)
    ap.add_argument("--t-max", type=float, default=40.0)
    ap.add_argument("--volume", type=int, default=None,
                    help="W1: crash after this many ACKed tx instead of at a random time")
    ap.add_argument("--hot-set", type=int, default=None,
                    help="use only K inventory rows (contention experiment); default all 1200")
    ap.add_argument("--coupon-pool", type=int, default=None,
                    help="use only K bench coupons (contention experiment); default all 9999")
    ap.add_argument("--rows-per-tx", type=int, default=20000, help="W2")
    ap.add_argument("--m-workers", type=int, default=16, help="W2")
    ap.add_argument("--commit-half", action="store_true", help="W2: first M/2 workers commit")
    ap.add_argument("--log-target-gb", type=float, default=2.0, help="W3")
    ap.add_argument("--crash-kind", default="process", choices=list(CRASH_KINDS),
                    help="process = docker kill; os = wsl --shutdown (Windows host only)")
    ap.add_argument("--max-load-s", type=float, default=900.0, help="W2/W3 load time limit")
    a = ap.parse_args(argv)
    crash = ({"mode": "volume", "target_acked": a.volume} if a.volume else
             {"mode": "random", "t_min_s": a.t_min, "t_max_s": a.t_max})
    spec = RunSpec(engine=a.engine, workload=a.workload, profile=a.profile,
                   concurrency=a.concurrency, rep=a.rep, matrix_id=a.matrix_id,
                   warmup_s=a.warmup, crash=crash, hot_set=a.hot_set,
                   coupon_pool=a.coupon_pool, rows_per_tx=a.rows_per_tx,
                   m_workers=a.m_workers, commit_half=a.commit_half,
                   log_target_gb=a.log_target_gb, max_load_s=a.max_load_s,
                   crash_kind=a.crash_kind)
    rp = execute_run(spec)
    return 0 if json.loads(rp.verify.read_text(encoding="utf-8")).get("valid") else 3


if __name__ == "__main__":
    sys.exit(main())
