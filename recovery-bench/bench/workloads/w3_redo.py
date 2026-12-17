"""W3 - large amount of log since the last checkpoint (redo).

Load = the W1 pool + BULK_THREADS committed bulk updaters on bench_stock. Checkpoints are
spread out by server overrides so log accumulates; the controller polls the log distance since
the last checkpoint and SIGKILLs once it reaches the target (0.5 / 2 / 6 GB, same absolute size
for both engines). The x axis of the report is the redo_bytes measured at kill time.
"""
from __future__ import annotations

import threading
import time

from .. import config, db

BULK_THREADS = 2
BULK_BATCH = 5000                 # rows per committed bulk transaction
BENCH_STOCK_ROWS = 1_000_000

# Spread checkpoints so the target can be reached (spec 5/W3).
# MySQL: with the defaults the page cleaner flushes early once dirty pages exceed
# innodb_max_dirty_pages_pct_lwm (10 %) and the checkpoint age plateaued at ~0.7 GB in the
# day-2 test. lwm=0 disables that pre-flushing and adaptive flushing starts only at 70 % of the
# 16 GB redo capacity (11.2 GB > 6 GB target) - the equivalent of PG, whose background writer
# never advances the checkpoint.
OVERRIDES = {
    "pg": {"checkpoint_timeout": "1h", "max_wal_size": "16GB"},
    "mysql": {"innodb-redo-log-capacity": "16G", "innodb-max-dirty-pages-pct-lwm": "0",
              "innodb-adaptive-flushing-lwm": "70"},
}

PG_REDO_SQL = ("SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), redo_lsn)::bigint,"
               " pg_current_wal_lsn()::text, redo_lsn::text FROM pg_control_checkpoint()")
MY_REDO_SQL = ("SELECT VARIABLE_NAME, VARIABLE_VALUE FROM performance_schema.global_status"
               " WHERE VARIABLE_NAME IN ('Innodb_redo_log_current_lsn',"
               " 'Innodb_redo_log_checkpoint_lsn')")


def overrides(engine: str) -> dict[str, str]:
    return dict(OVERRIDES[config.engine(engine).name])


def redo_since_checkpoint(conn, engine: str) -> dict:
    """{'bytes': current LSN - checkpoint redo LSN, 'current': ..., 'checkpoint': ...}"""
    cur = conn.cursor()
    try:
        if config.engine(engine).name == "pg":
            cur.execute(PG_REDO_SQL)
            b, curr, ckpt = cur.fetchone()
            return {"bytes": int(b), "current": curr, "checkpoint": ckpt}
        cur.execute(MY_REDO_SQL)
        vals = {k: int(v) for k, v in cur.fetchall()}
        curr = vals["Innodb_redo_log_current_lsn"]
        ckpt = vals["Innodb_redo_log_checkpoint_lsn"]
        return {"bytes": curr - ckpt, "current": curr, "checkpoint": ckpt}
    finally:
        cur.close()


class BulkUpdater:
    """Committed bulk updates cycling over a private slice of bench_stock."""

    def __init__(self, engine: str, j: int, n_threads: int = BULK_THREADS,
                 batch: int = BULK_BATCH):
        self.engine, self.j, self.batch = engine, j, batch
        span = BENCH_STOCK_ROWS // n_threads
        self.lo, self.hi = j * span, (j + 1) * span - 1
        self.stop = threading.Event()
        self.commits = 0
        self.rows = 0
        self.error: str | None = None
        self.thread = threading.Thread(target=self._main, name=f"w3-bulk-{j}", daemon=True)

    def start(self) -> None:
        self.thread.start()

    def _main(self) -> None:
        a = self.lo
        try:
            conn = db.connect(self.engine, autocommit=False, connect_timeout=30, read_timeout=120,
                              application_name=f"rb-w3-bulk-{self.j}")
        except Exception as exc:  # noqa: BLE001
            self.error = db.short_error(exc)
            return
        try:
            cur = conn.cursor()
            while not self.stop.is_set():
                b = min(a + self.batch - 1, self.hi)
                # pad changes on every pass so InnoDB logs the 200-byte column too (it only
                # logs changed fields; PG rewrites the whole tuple anyway)
                pad = chr(97 + self.commits % 26) * 200
                cur.execute("UPDATE bench_stock SET quantity_on_hand = quantity_on_hand + 1,"
                            " version = version + 1, updated_by = 'w3-bulk', pad = %s"
                            " WHERE id BETWEEN %s AND %s", (pad, a, b))
                n = cur.rowcount
                conn.commit()
                self.commits += 1
                self.rows += n
                a = self.lo if b >= self.hi else b + 1
        except Exception as exc:  # noqa: BLE001
            # losing the connection is the expected end (server killed)
            if not db.is_connection_error(exc):
                self.error = db.short_error(exc)
        finally:
            try:
                conn.close()
            except Exception:  # noqa: BLE001
                pass
