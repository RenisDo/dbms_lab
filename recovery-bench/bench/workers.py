"""Client worker pool: N processes x M threads, one DB connection per thread.

Lifecycle (driven by the controller):
    pool.start_processes(); pool.wait_connected(); pool.go()
    ... crash ...
    pool.stop(); pool.join()

Threads never reconnect: after a crash every thread records its interrupted
attempt (INFLIGHT / FAILED_PRE_COMMIT) and exits, so no write can reach the
restarted server.
"""
from __future__ import annotations

import multiprocessing as mp
import random
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path

from . import db
from .ledger import LedgerWriter
from .workloads import w1_checkout as w1

THREAD_SHUTDOWN_GRACE_S = 45.0


@dataclass
class ProcArgs:
    engine: str
    run_id: str
    proc: int
    n_threads: int
    ledger_path: str
    seed: int
    phase: str = "main"
    hot_set: int | None = None
    rate_per_thread: float | None = None   # tx/s; None = as fast as possible
    workload: str = "w1"
    coupon_pool: int | None = None         # None = all BENCH coupons


@dataclass
class _Shared:
    connected: object = None       # mp.Value('i')
    connect_failed: object = None  # mp.Value('i')
    acked: object = None           # mp.Value('q')
    start: object = None           # mp.Event
    stop: object = None            # mp.Event
    errors: list = field(default_factory=list)


def _thread_main(a: ProcArgs, tid: int, ctx, ledger: LedgerWriter, sh, states: list,
                 local_acked: list, lock: threading.Lock) -> None:
    rng = random.Random(a.seed * 1_000_003 + a.proc * 10_007 + tid)
    try:
        conn = db.connect(a.engine, autocommit=False, connect_timeout=30, read_timeout=60,
                          application_name=f"rb-{a.phase}-{a.proc}-{tid}")
    except Exception as exc:  # noqa: BLE001
        ledger.append({"w": f"{a.proc:02d}-{tid:03d}", "phase": a.phase, "st": "CONNECT_FAILED",
                       "err": db.short_error(exc), "t": time.perf_counter_ns()})
        with sh.connect_failed.get_lock():
            sh.connect_failed.value += 1
        return
    ts = w1.ThreadState(a.run_id, a.proc, tid, a.phase, rng, ledger.append)
    states[tid] = ts
    with sh.connected.get_lock():
        sh.connected.value += 1
    sh.start.wait()
    interval = (1.0 / a.rate_per_thread) if a.rate_per_thread else 0.0
    next_t = time.perf_counter()
    try:
        while not sh.stop.is_set():
            try:
                st = w1.run_one(conn, a.engine, ctx, ts)
            except w1.ConnectionLost:
                break
            if st == w1.ACKED:
                with lock:
                    local_acked[0] += 1
            if interval:
                next_t += interval
                delay = next_t - time.perf_counter()
                if delay > 0:
                    time.sleep(delay)
    finally:
        try:
            conn.close()
        except Exception:  # noqa: BLE001
            pass


def _proc_main(a: ProcArgs, connected, connect_failed, acked, start, stop) -> None:
    sh = _Shared(connected, connect_failed, acked, start, stop)
    ledger = LedgerWriter(Path(a.ledger_path))
    try:
        cconn = db.connect(a.engine, autocommit=False, connect_timeout=30)
        try:
            ctx = w1.W1Context.load(cconn, hot_set=a.hot_set, seed=a.seed,
                                      coupon_pool=a.coupon_pool)
        finally:
            cconn.close()
        states: list = [None] * a.n_threads
        local_acked = [0]
        lock = threading.Lock()
        threads = [threading.Thread(target=_thread_main, daemon=True, name=f"w{tid}",
                                    args=(a, tid, ctx, ledger, sh, states, local_acked, lock))
                   for tid in range(a.n_threads)]
        for t in threads:
            t.start()

        # Publish this process's ACK count every 100 ms until all threads are done.
        published = 0
        while any(t.is_alive() for t in threads):
            if stop.is_set():
                break
            time.sleep(0.1)
            with lock:
                cur = local_acked[0]
            with acked.get_lock():
                acked.value += cur - published
            published = cur

        deadline = time.perf_counter() + THREAD_SHUTDOWN_GRACE_S
        for t in threads:
            t.join(max(0.0, deadline - time.perf_counter()))
        # Threads still blocked on a dead socket: record their in-progress attempt.
        for ts, t in zip(states, threads):
            if t.is_alive() and ts is not None and ts.current is not None:
                rec = dict(ts.current)
                rec["st"] = w1.INFLIGHT if rec.get("t_sent") is not None else w1.FAILED_PRE_COMMIT
                rec["err"] = "TIMEOUT_AT_SHUTDOWN"
                ledger.append(rec)
        with lock:
            cur = local_acked[0]
        with acked.get_lock():
            acked.value += cur - published
    except Exception as exc:  # noqa: BLE001
        ledger.append({"proc": a.proc, "st": "PROC_ERROR", "err": db.short_error(exc, 500)})
        raise
    finally:
        ledger.close()


class WorkerPool:
    def __init__(self, engine: str, run_id: str, threads_per_proc: list[int],
                 ledger_paths: list[Path], seed: int, phase: str = "main", proc_offset: int = 0,
                 hot_set: int | None = None, rate_per_thread: float | None = None,
                 coupon_pool: int | None = None):
        if len(ledger_paths) != len(threads_per_proc):
            raise ValueError("one ledger path per process required")
        ctx = mp.get_context("spawn")   # identical behaviour on Windows and Linux
        self._ctx = ctx
        self.total_threads = sum(threads_per_proc)
        self.connected = ctx.Value("i", 0)
        self.connect_failed = ctx.Value("i", 0)
        self.acked_v = ctx.Value("q", 0)
        self.start_ev = ctx.Event()
        self.stop_ev = ctx.Event()
        self.args = [ProcArgs(engine, run_id, proc_offset + i, n, str(p), seed, phase, hot_set,
                              rate_per_thread, coupon_pool=coupon_pool)
                     for i, (n, p) in enumerate(zip(threads_per_proc, ledger_paths))]
        self.procs: list = []

    def start_processes(self) -> None:
        for a in self.args:
            p = self._ctx.Process(target=_proc_main, name=f"rb-worker-{a.proc}",
                                  args=(a, self.connected, self.connect_failed, self.acked_v,
                                        self.start_ev, self.stop_ev))
            p.start()
            self.procs.append(p)

    def wait_connected(self, timeout: float = 120.0) -> int:
        deadline = time.perf_counter() + timeout
        while time.perf_counter() < deadline:
            done = self.connected.value + self.connect_failed.value
            if done >= self.total_threads:
                break
            if any(p.exitcode not in (None, 0) for p in self.procs):
                raise RuntimeError("a worker process died during startup; see its ledger file")
            time.sleep(0.05)
        if self.connect_failed.value:
            raise RuntimeError(f"{self.connect_failed.value} of {self.total_threads} "
                               f"connections failed")
        if self.connected.value < self.total_threads:
            raise TimeoutError(f"only {self.connected.value}/{self.total_threads} connected")
        return self.connected.value

    def go(self) -> int:
        self.start_ev.set()
        return time.perf_counter_ns()

    def stop(self) -> None:
        self.stop_ev.set()
        self.start_ev.set()   # release threads that never started

    def acked(self) -> int:
        return self.acked_v.value

    def join(self, timeout: float = THREAD_SHUTDOWN_GRACE_S + 30) -> dict:
        deadline = time.perf_counter() + timeout
        for p in self.procs:
            p.join(max(0.0, deadline - time.perf_counter()))
        killed = []
        for p in self.procs:
            if p.is_alive():
                p.terminate()
                p.join(5)
                killed.append(p.name)
        return {"exit_codes": [p.exitcode for p in self.procs], "terminated": killed,
                "acked": self.acked()}
