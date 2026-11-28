from __future__ import annotations

import json
import os
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


TIMELINE_EVENTS = (
    "crash_initiated",
    "crash_confirmed",
    "restart_initiated",
    "vm_powered_on",
    "database_ready",
    "workers_release_initiated",
    "workers_release_completed",
    "verification_initiated",
    "verification_completed",
)

MANUAL_EVENTS = {
    "crash_initiated",
    "crash_confirmed",
    "restart_initiated",
    "vm_powered_on",
}


def _now() -> tuple[str, int]:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds"), time.monotonic_ns()


def timeline_path(batch_dir: str | Path) -> Path:
    return Path(batch_dir) / "recovery_timeline.json"


def initialize_timeline(batch_dir: str | Path, *, engine: str, run_id: str) -> Path:
    path = timeline_path(batch_dir)
    timestamps = {event: None for event in TIMELINE_EVENTS}
    payload = {
        "schema_version": 1,
        "run_id": run_id,
        "engine": engine,
        "created_at": _now()[0],
        "timestamps": timestamps,
        "monotonic_ns": {event: None for event in TIMELINE_EVENTS},
        "readiness": {
            "method": "SELECT 1",
            "probe_started_at": None,
            "probe_completed_at": None,
            "poll_interval_seconds": None,
            "attempt_count": 0,
            "successful": False,
            "last_error": None,
        },
        "verification": {
            "status": None,
            "verified_workers": None,
            "failed_workers": None,
        },
        "durations_seconds": {},
    }
    _write_timeline(path, payload)
    return path


def ensure_timeline(batch_dir: str | Path, *, engine: str, run_id: str) -> Path:
    path = timeline_path(batch_dir)
    if not path.exists():
        initialize_timeline(batch_dir, engine=engine, run_id=run_id)
    return path


def record_event(
    batch_dir: str | Path,
    *,
    engine: str,
    run_id: str,
    event: str,
    captured_at: str | None = None,
    monotonic_ns: int | None = None,
    verification: dict[str, Any] | None = None,
) -> dict[str, Any]:
    if event not in TIMELINE_EVENTS:
        raise ValueError(f"Unknown recovery timeline event: {event}")
    path = ensure_timeline(batch_dir, engine=engine, run_id=run_id)
    payload = _read_timeline(path, engine=engine, run_id=run_id)
    timestamp, monotonic_value = _now()
    payload["timestamps"][event] = captured_at or timestamp
    payload["monotonic_ns"][event] = monotonic_ns if monotonic_ns is not None else monotonic_value
    if event == "verification_completed" and verification is not None:
        payload["verification"].update(verification)
    _update_durations(payload)
    _write_timeline(path, payload)
    return payload


def record_readiness(
    batch_dir: str | Path,
    *,
    engine: str,
    run_id: str,
    probe_started_at: str,
    probe_completed_at: str,
    probe_started_monotonic_ns: int,
    probe_completed_monotonic_ns: int,
    poll_interval_seconds: float,
    attempt_count: int,
    successful: bool,
    last_error: str | None,
) -> None:
    path = ensure_timeline(batch_dir, engine=engine, run_id=run_id)
    payload = _read_timeline(path, engine=engine, run_id=run_id)
    payload["readiness"] = {
        "method": "SELECT 1",
        "probe_started_at": probe_started_at,
        "probe_completed_at": probe_completed_at,
        "probe_started_monotonic_ns": probe_started_monotonic_ns,
        "probe_completed_monotonic_ns": probe_completed_monotonic_ns,
        "poll_interval_seconds": poll_interval_seconds,
        "attempt_count": attempt_count,
        "successful": successful,
        "last_error": last_error,
    }
    if successful:
        payload["timestamps"]["database_ready"] = probe_completed_at
        payload["monotonic_ns"]["database_ready"] = probe_completed_monotonic_ns
    _update_durations(payload)
    _write_timeline(path, payload)


def _read_timeline(path: Path, *, engine: str, run_id: str) -> dict[str, Any]:
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise RuntimeError(f"Cannot read recovery timeline {path}: {exc}") from exc
    if payload.get("engine") != engine or payload.get("run_id") != run_id:
        raise ValueError(f"Recovery timeline identity does not match {engine}/{run_id}: {path}")
    return payload


def _update_durations(payload: dict[str, Any]) -> None:
    clocks = payload.get("monotonic_ns", {})
    pairs = {
        "crash_confirmation_duration": ("crash_initiated", "crash_confirmed"),
        "restart_duration": ("restart_initiated", "vm_powered_on"),
        "database_readiness_duration": ("vm_powered_on", "database_ready"),
        "database_downtime": ("crash_confirmed", "database_ready"),
        "release_duration": ("workers_release_initiated", "workers_release_completed"),
        "verification_duration": ("verification_initiated", "verification_completed"),
        "end_to_end_recovery_time": ("crash_confirmed", "verification_completed"),
    }
    payload["durations_seconds"] = {
        name: (
            (clocks[end] - clocks[start]) / 1_000_000_000
            if isinstance(clocks.get(start), int)
            and isinstance(clocks.get(end), int)
            and clocks[end] >= clocks[start]
            else None
        )
        for name, (start, end) in pairs.items()
    }


def _write_timeline(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary_name = tempfile.mkstemp(
        prefix=f".{path.name}.", suffix=".tmp", dir=str(path.parent)
    )
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            json.dump(payload, stream, indent=2, ensure_ascii=False)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary_name, path)
    except Exception:
        try:
            os.unlink(temporary_name)
        except OSError:
            pass
        raise
