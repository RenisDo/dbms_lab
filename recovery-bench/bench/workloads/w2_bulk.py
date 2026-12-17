"""W2 - many large transactions in flight at crash time (undo / rollback).

M workers; worker k owns bench_stock ids [k*N, (k+1)*N) and runs ONE transaction that updates
all N rows in statements of BATCH rows, tagging them with updated_by = tag(k). Workers in the
"commit" set COMMIT; the rest keep the transaction open. When every worker has finished its
updates (barrier) the controller SIGKILLs the server.

After restart: uncommitted ranges must show 0 tagged rows, committed ranges exactly N
(verify.classify_w2), and probe.wait_rows_usable measures when the rows of the uncommitted
transactions can be locked again (t_rows_usable).
"""
from __future__ import annotations

import threading
import time
from dataclasses import dataclass, field

from .. import db

BATCH = 1000
BENCH_STOCK_ROWS = 1_000_000

OPEN = "OPEN"        # all updates done, transaction intentionally left open at kill time
ACKED = "ACKED"      # committed (and ACKed) before the kill
ERROR = "ERROR"


def tag(run_id: str, k: int) -> str:
    t = f"BENCH:{run_id}:w2-{k:02d}"
    if len(t) > 64:                       # bench_stock.updated_by is VARCHAR(64)
        raise ValueError(f"tag too long for updated_by: {t!r}")
    return t


def ranges(m: int, n: int) -> list[tuple[int, int]]:
    """Inclusive (lo, hi) id range of each worker; disjoint, all inside bench_stock."""
    if m * n > BENCH_STOCK_ROWS:
        raise ValueError(f"{m} x {n} rows exceed bench_stock ({BENCH_STOCK_ROWS})")
    return [(k * n, (k + 1) * n - 1) for k in range(m)]


def committing_workers(m: int, commit_half: bool) -> set[int]:
    return set(range(m // 2)) if commit_half else set()


@dataclass
class W2Worker:
    engine: str
    run_id: str
    k: int
    lo: int
    hi: int
    commit: bool
    emit: object                      # ledger append
    done: threading.Event = field(default_factory=threading.Event)
    release: threading.Event = field(default_factory=threading.Event)
    rows_done: int = 0
    record: dict | None = None
    thread: threading.Thread | None = None

    def start(self) -> None:
        self.thread = threading.Thread(target=self._main, name=f"w2-{self.k}", daemon=True)
        self.thread.start()

    def _main(self) -> None:
        t = tag(self.run_id, self.k)
        rec = {"kind": "w2", "w": f"w2-{self.k:02d}", "tag": t, "lo": self.lo, "hi": self.hi,
               "n_rows": self.hi - self.lo + 1, "commit": self.commit, "st": None,
               "t_begin": time.perf_counter_ns(), "t_updates_done": None, "t_sent": None,
               "t_ack": None, "err": None}
        conn = None
        try:
            conn = db.connect(self.engine, autocommit=False, connect_timeout=30,
                              read_timeout=3600, application_name=f"rb-w2-{self.k}")
            cur = conn.cursor()
            for a in range(self.lo, self.hi + 1, BATCH):
                b = min(a + BATCH - 1, self.hi)
                cur.execute("UPDATE bench_stock SET quantity_on_hand = quantity_on_hand + 1,"
                            " version = version + 1, updated_by = %s"
                            " WHERE id BETWEEN %s AND %s", (t, a, b))
                self.rows_done += cur.rowcount
            rec["t_updates_done"] = time.perf_counter_ns()
            if self.rows_done != rec["n_rows"]:
                raise RuntimeError(f"updated {self.rows_done} rows, expected {rec['n_rows']}")
            if self.commit:
                rec["t_sent"] = time.perf_counter_ns()
                conn.commit()
                rec["t_ack"] = time.perf_counter_ns()
                rec["st"] = ACKED
            else:
                rec["st"] = OPEN
        except Exception as exc:  # noqa: BLE001
            rec["st"] = ERROR
            rec["err"] = db.short_error(exc)
        finally:
            self.record = rec
            self.emit(rec)       # status is final before the kill
            self.done.set()
        # Keep the transaction open until the controller has killed the server.
        self.release.wait()
        try:
            if conn is not None:
                conn.close()
        except Exception:  # noqa: BLE001
            pass


def prewarm(engine: str) -> float:
    """Read bench_stock once so both engines start with it cached. Returns seconds."""
    t0 = time.perf_counter()
    conn = db.connect(engine, autocommit=True, read_timeout=600)
    try:
        cur = conn.cursor()
        cur.execute("SELECT COUNT(*), SUM(quantity_on_hand) FROM bench_stock")
        cur.fetchall()
    finally:
        conn.close()
    return time.perf_counter() - t0
