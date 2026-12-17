"""Readiness polling after (re)start: connect + SELECT 1 every `interval` seconds."""
from __future__ import annotations

import time
from dataclasses import dataclass

from . import db


@dataclass
class ProbeResult:
    ok: bool
    t_ready_ns: int | None
    attempts: int
    last_error: str


def wait_ready(engine: str, timeout: float = 300.0, interval: float = 0.05) -> ProbeResult:
    deadline = time.perf_counter() + timeout
    attempts = 0
    last_error = ""
    while True:
        attempts += 1
        try:
            conn = db.connect(engine, autocommit=True, connect_timeout=1, read_timeout=5)
            try:
                cur = conn.cursor()
                cur.execute("SELECT 1")
                cur.fetchall()
                t_ready = time.perf_counter_ns()
                return ProbeResult(True, t_ready, attempts, last_error)
            finally:
                conn.close()
        except Exception as exc:  # noqa: BLE001 - anything means "not ready yet"
            last_error = db.short_error(exc)
        if time.perf_counter() >= deadline:
            return ProbeResult(False, None, attempts, last_error)
        time.sleep(interval)


# Lock-not-available errors returned by NOWAIT: PG 55P03, MySQL 3572.
_LOCKED = {"55P03", "3572"}


@dataclass
class RowsUsableResult:
    ok: bool
    t_usable_ns: int | None
    attempts: int
    pending: int
    last_error: str


def wait_rows_usable(engine: str, ids: list[int], timeout: float = 1800.0,
                     interval: float = 0.05, table: str = "bench_stock") -> RowsUsableResult:
    """Poll `SELECT ... FOR UPDATE NOWAIT` on each id until every row can be locked.

    After a crash, InnoDB keeps the row locks of resurrected transactions until their background
    rollback finishes; PostgreSQL has nothing to undo. Returns the time the last row became
    lockable (perf_counter ns)."""
    pending = list(dict.fromkeys(ids))
    deadline = time.perf_counter() + timeout
    attempts = 0
    last_error = ""
    conn = None
    sql = f"SELECT id FROM {table} WHERE id = %s FOR UPDATE NOWAIT"
    try:
        while pending:
            attempts += 1
            try:
                if conn is None:
                    conn = db.connect(engine, autocommit=False, connect_timeout=2, read_timeout=10)
                cur = conn.cursor()
                still = []
                for i in pending:
                    try:
                        cur.execute(sql, (i,))
                        cur.fetchall()
                    except Exception as exc:  # noqa: BLE001
                        if db.error_code(exc) not in _LOCKED:
                            raise
                        last_error = db.short_error(exc)
                        conn.rollback()          # PG: the failed statement aborted the tx
                        still.append(i)
                conn.rollback()
                pending = still
                if not pending:
                    return RowsUsableResult(True, time.perf_counter_ns(), attempts, 0, last_error)
            except Exception as exc:  # noqa: BLE001 - reconnect on anything else
                last_error = db.short_error(exc)
                try:
                    if conn is not None:
                        conn.close()
                except Exception:  # noqa: BLE001
                    pass
                conn = None
            if time.perf_counter() >= deadline:
                return RowsUsableResult(False, None, attempts, len(pending), last_error)
            time.sleep(interval)
        return RowsUsableResult(True, time.perf_counter_ns(), attempts, 0, last_error)
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:  # noqa: BLE001
                pass
