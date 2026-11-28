from __future__ import annotations

import json
import os
import re
import time
from datetime import datetime, timezone
from pathlib import Path


class StopAtFailpoint(RuntimeError):
    """Raised after the selected failpoint is released; never continues the transaction."""


class EventLogger:
    def __init__(self, path: str | Path, *, engine: str, run_id: str,
                 worker_id: str, request_id: str):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.engine = engine
        self.run_id = run_id
        self.worker_id = worker_id
        self.request_id = request_id

    def emit(self, event: str, **fields) -> None:
        record = {
            "ts_utc": datetime.now(timezone.utc).isoformat(timespec="microseconds"),
            "monotonic_ns": time.monotonic_ns(),
            "pid": os.getpid(),
            "engine": self.engine,
            "run_id": self.run_id,
            "worker_id": self.worker_id,
            "request_id": self.request_id,
            "event": event,
            **fields,
        }
        # One append-only JSON line per event. Store this on the controller host,
        # never inside the database VM being crash-tested.
        with self.path.open("a", encoding="utf-8") as fp:
            fp.write(json.dumps(record, ensure_ascii=False, default=str) + "\n")
            fp.flush()
            # Force only control/commit boundary events to stable storage. Calling
            # fsync for every SQL milestone would distort later throughput tests.
            if event in {
                "RUN_STARTED", "T1_BEGIN_ACK", "T1_COMMIT_SENT", "T1_COMMIT_ACK",
                "T2_BEGIN_ACK", "T2_COMMIT_SENT", "T2_COMMIT_ACK",
                "FAILPOINT_REACHED", "VERIFICATION_COMPLETED",
            }:
                os.fsync(fp.fileno())


def _safe_name(value: str) -> str:
    return re.sub(r"[^A-Za-z0-9_.-]", "_", value)


def pause_at_failpoint(*, selected: str | None, current: str,
                       signals_dir: str | Path, run_id: str,
                       worker_id: str, logger: EventLogger,
                       wait_timeout: float = 3600.0,
                       poll_interval: float = 0.25) -> None:
    """Pause at one named failpoint until an external controller creates .continue.

    Once released, this function raises StopAtFailpoint. The worker deliberately
    does not proceed to the next SQL statement; this preserves the intended
    crash boundary and prevents accidental COMMIT after an uncommitted failpoint.
    """
    if not selected or selected != current:
        return

    directory = Path(signals_dir)
    directory.mkdir(parents=True, exist_ok=True)
    stem = f"{_safe_name(run_id)}__{_safe_name(worker_id)}__{_safe_name(current)}"
    ready_path = directory / f"{stem}.ready.json"
    continue_path = directory / f"{stem}.continue"

    # Remove stale signal files so an earlier run cannot release this barrier.
    if continue_path.exists():
        continue_path.unlink()

    ready = {
        "run_id": run_id,
        "worker_id": worker_id,
        "failpoint": current,
        "request_id": logger.request_id,
        "pid": os.getpid(),
        "ts_utc": datetime.now(timezone.utc).isoformat(timespec="microseconds"),
        "event_log": str(logger.path.resolve()),
    }
    # Publish the event before the ready marker. The batch controller treats the
    # ready file as a barrier and may inspect the event log immediately after it appears.
    logger.emit("FAILPOINT_REACHED", failpoint=current,
                ready_file=str(ready_path.resolve()),
                continue_file=str(continue_path.resolve()))
    ready_path.write_text(json.dumps(ready, indent=2), encoding="utf-8")

    deadline = time.monotonic() + wait_timeout
    while not continue_path.exists():
        if time.monotonic() >= deadline:
            logger.emit("FAILPOINT_WAIT_TIMEOUT", failpoint=current)
            raise TimeoutError(f"Timed out waiting for {continue_path}")
        time.sleep(poll_interval)

    logger.emit("FAILPOINT_RELEASED_STOPPING", failpoint=current)
    raise StopAtFailpoint(
        f"Released from {current}. Worker is stopping without executing further SQL."
    )


def wait_for_start_barrier(*, barrier_dir: str | Path | None, run_id: str,
                           worker_id: str, logger: EventLogger,
                           wait_timeout: float = 3600.0,
                           poll_interval: float = 0.1) -> None:
    """Synchronize batch workers after DB connection and before transactions begin."""
    if not barrier_dir:
        return
    directory = Path(barrier_dir)
    directory.mkdir(parents=True, exist_ok=True)
    worker_key = _safe_name(worker_id)
    run_key = _safe_name(run_id)
    connected_path = directory / f"{worker_key}.connected.json"
    go_path = directory / f"{run_key}.GO"
    connected_path.write_text(json.dumps({
        "run_id": run_id,
        "worker_id": worker_id,
        "pid": os.getpid(),
        "connected_at": datetime.now(timezone.utc).isoformat(timespec="microseconds"),
    }, indent=2), encoding="utf-8")
    logger.emit("WORKER_WAITING_AT_START_BARRIER", connected_file=str(connected_path.resolve()))

    deadline = time.monotonic() + wait_timeout
    while not go_path.exists():
        if time.monotonic() >= deadline:
            logger.emit("START_BARRIER_TIMEOUT", go_file=str(go_path.resolve()))
            raise TimeoutError(f"Timed out waiting for batch start barrier: {go_path}")
        time.sleep(poll_interval)

    logger.emit("WORKER_START_BARRIER_RELEASED", go_file=str(go_path.resolve()))
