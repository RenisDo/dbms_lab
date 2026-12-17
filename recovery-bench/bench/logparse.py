"""Recovery milestones from the server log captured by `docker logs --timestamps`.

Every line starts with the Docker daemon timestamp (RFC 3339, ns); that clock is used for all
milestones so PG and MySQL are measured the same way. Missing milestones -> None + a warning.

    python -m bench.logparse results/<matrix>/runs/<run_id>/db.log
"""
from __future__ import annotations

import json
import re
import sys
from datetime import datetime, timezone
from pathlib import Path

_TS = re.compile(r"^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.(\d+))?Z\s?(.*)$")

PG_PATTERNS = {
    "process_start": re.compile(r"LOG:\s+starting PostgreSQL"),
    "interrupted": re.compile(r"database system was interrupted"),
    "redo_start": re.compile(r"redo starts at ([0-9A-F]+/[0-9A-F]+)"),
    "redo_not_required": re.compile(r"redo is not required"),
    "redo_done": re.compile(r"redo done at ([0-9A-F]+/[0-9A-F]+).*elapsed: ([\d.]+) s"),
    "eor_checkpoint_start": re.compile(r"checkpoint starting: end-of-recovery"),
    "ready": re.compile(r"database system is ready to accept connections"),
}

MY_PATTERNS = {
    "process_start": re.compile(r"mysqld \(mysqld [\d.]+\) starting as process"),
    "checkpoint_lsn": re.compile(r"latest found checkpoint is at lsn = (\d+)"),
    "crash_recovery_start": re.compile(r"Starting crash recovery"),
    "scanned_lsn": re.compile(r"scanned up to log sequence number (\d+)"),
    "apply_batch": re.compile(r"Applying a batch of (\d+) redo log records"),
    "apply_done": re.compile(r"Apply batch completed"),
    "innodb_init_end": re.compile(r"InnoDB initialization has ended"),
    "rollback_bg_start": re.compile(r"Starting in background the rollback"),
    "rolling_back": re.compile(r"Rolling back trx with id \d+, (\d+) rows to undo"),
    "rollback_done": re.compile(r"Rollback of non-prepared transactions completed"),
    "xa_prepared": re.compile(r"in prepared state after recovery"),
    # must not match the X Plugin line ("X Plugin ready for connections")
    "ready": re.compile(r"mysqld: ready for connections"),
}


def parse_ts(s: str, frac: str | None) -> datetime:
    us = (frac or "0")[:6].ljust(6, "0")
    return datetime.strptime(f"{s}.{us}", "%Y-%m-%dT%H:%M:%S.%f").replace(tzinfo=timezone.utc)


def split_lines(text: str):
    for line in text.splitlines():
        m = _TS.match(line)
        if m:
            yield parse_ts(m.group(1), m.group(2)), m.group(3)


def pg_lsn(s: str) -> int:
    hi, lo = s.split("/")
    return (int(hi, 16) << 32) | int(lo, 16)


def _secs(a: datetime | None, b: datetime | None) -> float | None:
    return (b - a).total_seconds() if a and b else None


def _iso(d: datetime | None) -> str | None:
    return d.isoformat().replace("+00:00", "Z") if d else None


def parse_pg(text: str) -> dict:
    first: dict[str, datetime] = {}
    lsn_start = lsn_done = None
    redo_elapsed_log = None
    for ts, msg in split_lines(text):
        for key, pat in PG_PATTERNS.items():
            m = pat.search(msg)
            if not m:
                continue
            if key == "process_start":
                first = {key: ts}          # a later start supersedes everything before it
                lsn_start = lsn_done = redo_elapsed_log = None
            elif key not in first:
                first[key] = ts
                if key == "redo_start":
                    lsn_start = pg_lsn(m.group(1))
                elif key == "redo_done":
                    lsn_done = pg_lsn(m.group(1))
                    redo_elapsed_log = float(m.group(2))
    warnings = []
    for k in ("process_start", "ready"):
        if k not in first:
            warnings.append(f"missing {k}")
    if "redo_start" in first and "redo_done" not in first:
        warnings.append("redo started but 'redo done' not found")
    crashed = "interrupted" in first or "redo_start" in first
    return {
        "engine": "pg",
        "crash_recovery": crashed,
        "ts": {k: _iso(v) for k, v in first.items()},
        "redo_elapsed_s": redo_elapsed_log if redo_elapsed_log is not None else (
            0.0 if "redo_not_required" in first else None),
        "redo_elapsed_ts_s": _secs(first.get("redo_start"), first.get("redo_done")),
        "redo_replayed_bytes": (lsn_done - lsn_start) if (lsn_start is not None and
                                                         lsn_done is not None) else None,
        # PG has no undo phase: aborted transactions are just marked aborted in the CLOG
        "rollback_elapsed_s": None,
        "eor_checkpoint_s": _secs(first.get("eor_checkpoint_start"), first.get("ready")),
        "process_start_to_ready_s": _secs(first.get("process_start"), first.get("ready")),
        "n_rolled_back_trx": None,
        "warnings": warnings,
    }


def parse_mysql(text: str) -> dict:
    first: dict[str, datetime] = {}
    last: dict[str, datetime] = {}
    checkpoint_lsn = max_scanned = None
    n_redo_records = 0
    n_rollback = rows_undo = n_xa = 0
    for ts, msg in split_lines(text):
        for key, pat in MY_PATTERNS.items():
            m = pat.search(msg)
            if not m:
                continue
            if key == "process_start":
                first, last = {}, {}
                checkpoint_lsn = max_scanned = None
                n_redo_records = n_rollback = rows_undo = n_xa = 0
            first.setdefault(key, ts)
            last[key] = ts
            if key == "checkpoint_lsn" and checkpoint_lsn is None:
                checkpoint_lsn = int(m.group(1))
            elif key == "scanned_lsn":
                max_scanned = max(max_scanned or 0, int(m.group(1)))
            elif key == "apply_batch":
                n_redo_records += int(m.group(1))
            elif key == "rolling_back":
                n_rollback += 1
                rows_undo += int(m.group(1))
            elif key == "xa_prepared":
                n_xa += 1
            break
    warnings = []
    for k in ("process_start", "ready"):
        if k not in first:
            warnings.append(f"missing {k}")
    crashed = "crash_recovery_start" in first
    if crashed and "apply_done" not in last and n_redo_records:
        warnings.append("redo batch started but 'Apply batch completed' not found")
    rb_start = first.get("rollback_bg_start") or first.get("rolling_back")
    if rb_start and "rollback_done" not in first:
        warnings.append("rollback started but not completed in the captured log")
    ts = {k: _iso(v) for k, v in first.items()}
    if "apply_done" in last:
        ts["apply_done"] = _iso(last["apply_done"])
    return {
        "engine": "mysql",
        "crash_recovery": crashed,
        "ts": ts,
        # crash-recovery start (redo scan) -> last "Apply batch completed"
        "redo_elapsed_s": _secs(first.get("crash_recovery_start"), last.get("apply_done"))
        if crashed else 0.0,
        "redo_scanned_bytes": (max_scanned - checkpoint_lsn)
        if (checkpoint_lsn is not None and max_scanned is not None) else None,
        "redo_records_applied": n_redo_records,
        "rollback_elapsed_s": _secs(rb_start, first.get("rollback_done")),
        "rollback_done_after_ready_s": _secs(first.get("ready"), first.get("rollback_done")),
        "n_rolled_back_trx": n_rollback,
        "rows_to_undo": rows_undo,
        "n_xa_prepared": n_xa,
        "process_start_to_ready_s": _secs(first.get("process_start"), first.get("ready")),
        "warnings": warnings,
    }


def parse(engine: str, text: str) -> dict:
    from . import config
    return parse_pg(text) if config.engine(engine).name == "pg" else parse_mysql(text)


def main(argv: list[str] | None = None) -> int:
    argv = argv if argv is not None else sys.argv[1:]
    if not argv:
        print("usage: python -m bench.logparse <db.log> [pg|mysql]")
        return 2
    text = Path(argv[0]).read_text(encoding="utf-8", errors="replace")
    engine = argv[1] if len(argv) > 1 else ("pg" if "PostgreSQL" in text[:5000] else "mysql")
    print(json.dumps(parse(engine, text), indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
