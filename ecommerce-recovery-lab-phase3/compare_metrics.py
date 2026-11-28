from __future__ import annotations

import argparse
import csv
import json
import math
import re
import statistics
import sys
from collections import Counter, defaultdict
from datetime import datetime
from pathlib import Path
from typing import Any


TIMELINE_METRICS = {
    "crash_confirmation_duration": "Crash confirmation duration",
    "restart_duration": "Restart duration",
    "database_readiness_duration": "Database readiness duration",
    "database_downtime": "Database downtime",
    "release_duration": "Release duration",
    "verification_duration": "Verification duration",
    "end_to_end_recovery_time": "End-to-end recovery time",
}

TIMELINE_EVENT_PAIRS = {
    "crash_confirmation_duration": ("crash_initiated", "crash_confirmed"),
    "restart_duration": ("restart_initiated", "vm_powered_on"),
    "database_readiness_duration": ("vm_powered_on", "database_ready"),
    "database_downtime": ("crash_confirmed", "database_ready"),
    "release_duration": ("workers_release_initiated", "workers_release_completed"),
    "verification_duration": ("verification_initiated", "verification_completed"),
    "end_to_end_recovery_time": ("crash_confirmed", "verification_completed"),
}

TIMELINE_EVENT_ORDER = (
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

CHECK_DETAILS = {
    "order_count": ("orders", "order_count"),
    "single_order_for_request": ("orders", "order_count"),
    "order_status": ("orders", "order_status"),
    "order_items_count": ("order_items", "order_items_count"),
    "payments_count": ("payments", "payments_count"),
    "payment_statuses": ("payments", "payment_statuses"),
    "coupon_redemptions_count": ("coupon_redemptions", "coupon_redemptions_count"),
    "coupon_redemption_statuses": ("coupon_redemptions", "coupon_redemption_statuses"),
    "inventory_reservations_count": ("inventory_reservations", "inventory_reservations_count"),
    "inventory_reservation_statuses": ("inventory_reservations", "inventory_reservation_statuses"),
    "quantity_on_hand": ("product_inventories", "quantity_on_hand"),
    "quantity_reserved": ("product_inventories", "quantity_reserved"),
    "coupon_usage_limit": ("discount_coupons", "coupon_usage_limit"),
    "coupon_used_count": ("discount_coupons", "coupon_used_count"),
    "coupon_reserved_count": ("discount_coupons", "coupon_reserved_count"),
    "coupon_remaining": ("discount_coupons", "coupon_remaining"),
    "coupon_counter_nonnegative": (
        "discount_coupons",
        "coupon_used_count/coupon_reserved_count/coupon_remaining",
    ),
}


class BatchFormatError(ValueError):
    pass


def _read_json(path: Path) -> Any:
    try:
        return json.loads(path.read_text(encoding="utf-8-sig"))
    except (OSError, json.JSONDecodeError) as exc:
        raise BatchFormatError(f"Cannot read valid JSON from {path}: {exc}") from exc


def _read_csv(path: Path) -> list[dict[str, str]]:
    try:
        with path.open("r", encoding="utf-8-sig", newline="") as stream:
            reader = csv.DictReader(stream)
            if not reader.fieldnames:
                raise BatchFormatError(f"CSV has no header: {path}")
            return list(reader)
    except OSError as exc:
        raise BatchFormatError(f"Cannot read CSV {path}: {exc}") from exc


def _boolean(value: Any) -> bool | None:
    if isinstance(value, bool):
        return value
    if value is None:
        return None
    normalized = str(value).strip().lower()
    if normalized in {"true", "1", "yes", "pass"}:
        return True
    if normalized in {"false", "0", "no", "fail"}:
        return False
    return None


def _event_logs(
    batch_dir: Path,
    worker_ids: set[str],
    engine: str,
    run_id: str,
) -> tuple[dict[str, list[dict]], list[str]]:
    logs: dict[str, list[dict]] = {}
    errors: list[str] = []
    logs_dir = batch_dir / "logs"
    for worker_id in worker_ids:
        safe_worker = re.sub(r"[^A-Za-z0-9_.-]", "_", worker_id)
        path = logs_dir / f"events_{safe_worker}.jsonl"
        if not path.exists():
            continue
        worker_events: list[dict] = []
        try:
            for line_number, line in enumerate(path.read_text(encoding="utf-8-sig").splitlines(), 1):
                if not line.strip():
                    continue
                try:
                    event = json.loads(line)
                except json.JSONDecodeError as exc:
                    errors.append(f"{path.name}:{line_number}: malformed JSON ({exc})")
                    continue
                if not isinstance(event, dict) or not isinstance(event.get("event"), str):
                    errors.append(f"{path.name}:{line_number}: event record has no event name")
                    continue
                if event.get("engine") not in (None, engine) or event.get("run_id") not in (None, run_id):
                    errors.append(f"{path.name}:{line_number}: event engine/run_id does not match batch")
                    continue
                if event.get("worker_id") not in (None, worker_id):
                    errors.append(f"{path.name}:{line_number}: event worker_id does not match log name")
                    continue
                worker_events.append(event)
        except OSError as exc:
            errors.append(f"Cannot read {path}: {exc}")
        logs[worker_id] = worker_events
    return logs, errors


def _readiness_of_failpoints(
    batch_dir: Path,
    workers: dict[str, dict[str, str]],
    events: dict[str, list[dict]],
    engine: str,
    run_id: str,
) -> tuple[set[str], list[str]]:
    reached: set[str] = set()
    errors: list[str] = []
    for path in (batch_dir / "signals").glob("*.ready.json"):
        try:
            signal = _read_json(path)
        except BatchFormatError as exc:
            errors.append(str(exc))
            continue
        if not isinstance(signal, dict):
            errors.append(f"READY signal must contain a JSON object: {path.name}")
            continue
        worker_id = str(signal.get("worker_id", ""))
        expected = workers.get(worker_id)
        if expected is None:
            errors.append(f"READY signal refers to unplanned worker {worker_id!r}: {path.name}")
            continue
        if signal.get("failpoint") != expected.get("failpoint"):
            errors.append(f"READY signal failpoint conflicts with worker plan for {worker_id}")
            continue
        expected_name = (
            f"{re.sub(r'[^A-Za-z0-9_.-]', '_', run_id)}__"
            f"{re.sub(r'[^A-Za-z0-9_.-]', '_', worker_id)}__"
            f"{re.sub(r'[^A-Za-z0-9_.-]', '_', expected['failpoint'])}.ready.json"
        )
        if path.name != expected_name:
            errors.append(f"READY signal filename conflicts with worker identity: {path.name}")
            continue
        if signal.get("run_id") and signal["run_id"] != run_id:
            errors.append(f"READY signal run_id conflicts with batch: {path.name}")
            continue
        if signal.get("engine") not in (None, engine):
            errors.append(f"READY signal engine conflicts with batch: {path.name}")
            continue
        reached.add(worker_id)
    for worker_id, records in events.items():
        reached_events = [e for e in records if e.get("event") == "FAILPOINT_REACHED"]
        for event in reached_events:
            expected = workers.get(worker_id)
            if expected is None or event.get("failpoint") != expected.get("failpoint"):
                errors.append(f"FAILPOINT_REACHED conflicts with worker plan for {worker_id}")
                continue
            reached.add(worker_id)
    return reached, errors


def _timeline_validation(timeline: dict, engine: str, run_id: str) -> list[str]:
    errors: list[str] = []
    if not isinstance(timeline, dict):
        return ["recovery timeline root must be a JSON object"]
    if timeline.get("schema_version") != 1:
        errors.append("unsupported recovery timeline schema_version")
    if timeline.get("engine") != engine or timeline.get("run_id") != run_id:
        errors.append("recovery timeline engine/run_id does not match batch")
    timestamps = timeline.get("timestamps")
    monotonic = timeline.get("monotonic_ns")
    if not isinstance(timestamps, dict) or not isinstance(monotonic, dict):
        return errors + ["recovery timeline lacks timestamps or monotonic_ns objects"]

    present: list[tuple[str, datetime, int | None]] = []
    for event in TIMELINE_EVENT_ORDER:
        raw_timestamp = timestamps.get(event)
        if raw_timestamp is None:
            continue
        try:
            timestamp = datetime.fromisoformat(str(raw_timestamp).replace("Z", "+00:00"))
        except ValueError:
            errors.append(f"invalid ISO 8601 timestamp for {event}")
            continue
        if timestamp.utcoffset() is None or timestamp.utcoffset().total_seconds() != 0:
            errors.append(f"timestamp for {event} is not UTC")
            continue
        mono = monotonic.get(event)
        if not isinstance(mono, int):
            errors.append(f"missing monotonic timestamp for {event}")
        present.append((event, timestamp, mono if isinstance(mono, int) else None))
    for index in range(1, len(present)):
        previous, current = present[index - 1], present[index]
        if current[1] < previous[1]:
            errors.append(f"timeline event ordering invalid: {current[0]} precedes {previous[0]}")
        if (
            previous[2] is not None
            and current[2] is not None
            and current[2] < previous[2]
        ):
            errors.append(f"monotonic event ordering invalid: {current[0]} precedes {previous[0]}")
    durations = timeline.get("durations_seconds", {})
    if isinstance(durations, dict):
        for metric, value in durations.items():
            if value is not None and (
                not isinstance(value, (int, float)) or not math.isfinite(value) or value < 0
            ):
                errors.append(f"invalid duration value for {metric}")
        for metric, (start, end) in TIMELINE_EVENT_PAIRS.items():
            if metric not in durations:
                errors.append(f"recovery timeline is missing duration metric {metric}")
                continue
            start_ns, end_ns = monotonic.get(start), monotonic.get(end)
            value = durations[metric]
            if isinstance(start_ns, int) and isinstance(end_ns, int) and end_ns >= start_ns:
                expected_duration = (end_ns - start_ns) / 1_000_000_000
                if (
                    not isinstance(value, (int, float))
                    or not math.isclose(
                        float(value), expected_duration, rel_tol=1e-6, abs_tol=1e-6
                    )
                ):
                    errors.append(f"duration {metric} does not match its monotonic timestamps")
            elif value is not None:
                errors.append(f"duration {metric} has no valid monotonic event pair")
    else:
        errors.append("recovery timeline durations_seconds must be an object")
    readiness = timeline.get("readiness", {})
    if not isinstance(readiness, dict):
        errors.append("recovery timeline readiness must be an object")
    elif readiness.get("successful"):
        if not isinstance(readiness.get("successful"), bool):
            errors.append("readiness successful must be a boolean")
        if not isinstance(readiness.get("attempt_count"), int) or readiness["attempt_count"] < 1:
            errors.append("successful readiness probe has invalid attempt_count")
        for field in ("probe_started_at", "probe_completed_at"):
            try:
                probe_timestamp = datetime.fromisoformat(
                    str(readiness[field]).replace("Z", "+00:00")
                )
                if (
                    probe_timestamp.utcoffset() is None
                    or probe_timestamp.utcoffset().total_seconds() != 0
                ):
                    errors.append(f"readiness {field} is not UTC")
            except (KeyError, ValueError):
                errors.append(f"successful readiness probe has invalid {field}")
    if not isinstance(timeline.get("verification"), dict):
        errors.append("recovery timeline verification must be an object")
    return errors


def _comparison_rows(batch_dir: Path) -> list[dict[str, str]] | None:
    path = batch_dir / "worker_recovery_comparison.csv"
    return _read_csv(path) if path.exists() else None


def _mismatches(
    engine: str,
    run_id: str,
    plan: dict[str, dict[str, str]],
    report: dict | None,
    comparison: list[dict[str, str]] | None,
    reached: set[str],
) -> tuple[list[dict[str, Any]], dict[str, bool | None], set[str]]:
    mismatch_rows: list[dict[str, Any]] = []
    verified: dict[str, bool | None] = {}
    failed_workers: set[str] = set()
    report_workers: dict[str, dict] = {}
    if isinstance(report, dict):
        for result in report.get("worker_results", []):
            worker_id = str(result.get("worker_id", ""))
            if worker_id:
                report_workers[worker_id] = result
    csv_workers = {row.get("worker_id", ""): row for row in comparison or []}

    if comparison is not None:
        for worker_id, row in csv_workers.items():
            passed = _boolean(row.get("verification_passed"))
            verified[worker_id] = passed
            if passed is False and worker_id in reached:
                failed_workers.add(worker_id)
    for worker_id, result in report_workers.items():
        passed = _boolean(result.get("passed"))
        verified[worker_id] = passed
        if passed is False and worker_id in reached:
            failed_workers.add(worker_id)

    for worker_id in sorted(failed_workers):
        result = report_workers.get(worker_id, {})
        checks = result.get("checks", {})
        failed_checks = [name for name, passed in checks.items() if passed is False]
        if not failed_checks:
            row = csv_workers.get(worker_id, {})
            failed_checks = [part for part in (row.get("failed_checks") or "").split(";") if part]
        if not failed_checks:
            failed_checks = ["N/A"]
        expected = result.get("expected", {})
        actual = result.get("actual", {})
        plan_row = plan.get(worker_id, {})
        for check in failed_checks:
            table, field = CHECK_DETAILS.get(check, ("N/A", check))
            mismatch_rows.append({
                "engine": engine,
                "run_id": run_id,
                "worker_id": worker_id,
                "failpoint": plan_row.get("failpoint", result.get("failpoint", "N/A")),
                "fixture": plan_row.get("fixture_name", result.get("fixture_name", "N/A")),
                "request_id": plan_row.get("request_id", result.get("request_id", "N/A")),
                "table": table,
                "field": field,
                "expected_value": expected.get(check, "N/A"),
                "actual_value": actual.get(check, "N/A"),
                "failed_check": check,
            })
    return mismatch_rows, verified, failed_workers


def _load_batch(batch_dir: Path, expected_engine: str) -> dict[str, Any]:
    if not batch_dir.is_dir():
        raise BatchFormatError(f"Batch directory does not exist: {batch_dir}")
    manifest_path = batch_dir / "manifest.json"
    expectations_path = batch_dir / "worker_expectations.csv"
    for required in (manifest_path, expectations_path):
        if not required.is_file():
            raise BatchFormatError(f"Required batch file is missing: {required}")
    manifest = _read_json(manifest_path)
    if not isinstance(manifest, dict):
        raise BatchFormatError("Batch manifest root must be a JSON object")
    engine = manifest.get("engine")
    run_id = manifest.get("run_id")
    if engine != expected_engine:
        raise BatchFormatError(f"Expected {expected_engine} batch, manifest says {engine!r}")
    if not isinstance(run_id, str) or not run_id:
        raise BatchFormatError("Batch manifest has no valid run_id")
    if batch_dir.name != f"{engine}_{run_id}":
        raise BatchFormatError(f"Batch directory name does not match manifest run_id: {batch_dir.name}")

    rows = _read_csv(expectations_path)
    workers: dict[str, dict[str, str]] = {}
    for row in rows:
        worker_id = (row.get("worker_id") or "").strip()
        failpoint = (row.get("failpoint") or "").strip()
        if not worker_id or not failpoint:
            raise BatchFormatError("worker_expectations.csv contains a row without worker_id/failpoint")
        if worker_id in workers:
            raise BatchFormatError(f"Duplicate worker_id in worker_expectations.csv: {worker_id}")
        workers[worker_id] = row
    if not workers:
        raise BatchFormatError("worker_expectations.csv contains no workers")

    manifest_workers = manifest.get("workers")
    if not isinstance(manifest_workers, list) or len(manifest_workers) != len(workers):
        raise BatchFormatError("Manifest worker list does not match worker_expectations.csv")
    manifest_ids = [str(worker.get("worker_id", "")) for worker in manifest_workers]
    if len(set(manifest_ids)) != len(manifest_ids) or set(manifest_ids) != set(workers):
        raise BatchFormatError("Manifest worker IDs do not match worker_expectations.csv")
    manifest_by_id = {str(worker.get("worker_id", "")): worker for worker in manifest_workers}
    for worker_id, plan_row in workers.items():
        manifest_worker = manifest_by_id[worker_id]
        for field in ("fixture_name", "request_id", "phase", "failpoint"):
            manifest_value = manifest_worker.get(field)
            plan_value = plan_row.get(field)
            if manifest_value is not None and str(manifest_value) != str(plan_value):
                raise BatchFormatError(f"Manifest {field} conflicts with worker plan for {worker_id}")
    event_logs, event_errors = _event_logs(batch_dir, set(workers), engine, run_id)
    reached, signal_errors = _readiness_of_failpoints(
        batch_dir, workers, event_logs, engine, run_id
    )
    errors = event_errors + signal_errors
    try:
        comparison = _comparison_rows(batch_dir)
    except BatchFormatError as exc:
        comparison = None
        errors.append(str(exc))
    report_path = batch_dir / "recovery_report.json"
    try:
        report = _read_json(report_path) if report_path.exists() else None
        if report is not None and not isinstance(report, dict):
            errors.append("recovery_report.json root must be an object")
            report = None
    except BatchFormatError as exc:
        report = None
        errors.append(str(exc))
    timeline_path = batch_dir / "recovery_timeline.json"
    try:
        timeline = _read_json(timeline_path) if timeline_path.exists() else None
        if timeline is not None and not isinstance(timeline, dict):
            errors.append("recovery_timeline.json root must be an object")
            timeline = None
    except BatchFormatError as exc:
        timeline = None
        errors.append(str(exc))

    if report is not None and (
        report.get("engine") != engine or report.get("run_id") != run_id
    ):
        errors.append("recovery_report.json engine/run_id does not match batch")
    if comparison is not None:
        seen_ids = [row.get("worker_id", "") for row in comparison]
        if len(set(seen_ids)) != len(seen_ids) or set(seen_ids) != set(workers):
            errors.append("worker recovery comparison rows do not match planned workers")
        for row in comparison:
            worker = workers.get(row.get("worker_id", ""), {})
            worker_id = row.get("worker_id")
            for field in ("failpoint", "fixture_name", "request_id", "phase"):
                if row.get(field) and row.get(field) != worker.get(field):
                    errors.append(f"recovery comparison {field} conflicts for {worker_id}")
    if report is not None:
        if not isinstance(report, dict):
            errors.append("recovery_report.json root must be an object")
        else:
            report_results = report.get("worker_results", [])
            if not isinstance(report_results, list):
                errors.append("recovery report worker_results must be an array")
                report_results = []
            if any(not isinstance(row, dict) for row in report_results):
                errors.append("recovery report worker_results contains a non-object item")
                report_results = [row for row in report_results if isinstance(row, dict)]
                report["worker_results"] = report_results
            report_ids = [str(row.get("worker_id", "")) for row in report_results]
            if len(set(report_ids)) != len(report_ids) or set(report_ids) != set(workers):
                errors.append("recovery report worker results do not match planned workers")
            for row in report_results:
                planned = workers.get(str(row.get("worker_id", "")), {})
                worker_id = str(row.get("worker_id", ""))
                for field in ("failpoint", "fixture_name", "request_id", "phase"):
                    report_value = row.get(field)
                    if report_value is not None and str(report_value) != str(planned.get(field)):
                        errors.append(f"recovery report {field} conflicts for {worker_id}")
            if comparison is not None:
                comparison_by_id = {row.get("worker_id"): row for row in comparison}
                for row in report_results:
                    csv_row = comparison_by_id.get(row.get("worker_id"), {})
                    report_passed = _boolean(row.get("passed"))
                    csv_passed = _boolean(csv_row.get("verification_passed"))
                    if report_passed is not None and csv_passed is not None and report_passed != csv_passed:
                        errors.append(f"recovery report and comparison result disagree for {row.get('worker_id')}")

    if timeline is not None:
        errors.extend(_timeline_validation(timeline, engine, run_id))
    mismatch_rows, verified, failed_workers = _mismatches(
        engine, run_id, workers, report, comparison, reached
    )
    verification = (timeline or {}).get("verification", {})
    if not isinstance(verification, dict):
        verification = {}
    if verification.get("status") is None and report:
        verification_status = "PASS" if report.get("all_workers_passed") else "FAIL"
    else:
        verification_status = str(verification.get("status") or "N/A").upper()

    missing_complete_evidence = []
    if comparison is None or report is None:
        missing_complete_evidence.append("post-recovery verification outputs are missing")
    if timeline is None:
        missing_complete_evidence.append("recovery_timeline.json is missing")
    reached_missing = sorted(set(workers) - reached)
    if reached_missing:
        missing_complete_evidence.append(f"{len(reached_missing)} worker(s) did not reach their failpoints")
    completed_workers = sum(
        1 for records in event_logs.values()
        if any(event.get("event") in {"WORKER_STOPPED_AT_FAILPOINT", "RUN_COMPLETED"} for event in records)
    )
    if completed_workers < len(workers):
        state = str(manifest.get("state", "")).upper()
        if state not in {"WORKERS_RELEASED_AFTER_RESTART", "VERIFIED_PASS", "VERIFICATION_FAILED"}:
            missing_complete_evidence.append(
                f"only {completed_workers}/{len(workers)} workers have a completion event"
            )
        else:
            completed_workers = len(workers)
    if timeline is not None:
        timestamps = timeline.get("timestamps", {})
        if not isinstance(timestamps, dict):
            timestamps = {}
        required_events = (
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
        absent = [name for name in required_events if not timestamps.get(name)]
        if absent:
            missing_complete_evidence.append("timeline milestones missing: " + ", ".join(absent))
        if verification_status in {"N/A", "ERROR", "INCOMPLETE"}:
            missing_complete_evidence.append(f"verification status is {verification_status}")
        readiness = timeline.get("readiness", {})
        if not isinstance(readiness, dict):
            readiness = {}
        if not readiness.get("successful"):
            missing_complete_evidence.append("database readiness probe did not succeed")

    plan_counts = Counter(row["failpoint"] for row in workers.values())
    reached_counts = Counter(workers[worker]["failpoint"] for worker in reached if worker in workers)
    verified_count = sum(value is not None for worker, value in verified.items() if worker in reached)
    correct_count = sum(value is True for worker, value in verified.items() if worker in reached)
    incorrect_count = sum(value is False for worker, value in verified.items() if worker in reached)
    total_plan = len(workers)
    if errors:
        status = "INVALID"
    elif missing_complete_evidence:
        status = "INCOMPLETE"
    else:
        status = "COMPLETE"

    return {
        "engine": engine,
        "run_id": run_id,
        "path": str(batch_dir),
        "manifest": manifest,
        "workers": workers,
        "events": event_logs,
        "timeline": timeline,
        "report": report,
        "comparison": comparison,
        "status": status,
        "errors": errors,
        "incomplete_reasons": missing_complete_evidence,
        "planned_workers": total_plan,
        "planned_by_failpoint": dict(plan_counts),
        "reached_workers": len(reached),
        "reached_worker_ids": sorted(reached),
        "reached_by_failpoint": dict(reached_counts),
        "not_reached_workers": total_plan - len(reached),
        "completed_workers": completed_workers,
        "verified_workers": verified_count,
        "correct_workers": correct_count,
        "incorrect_workers": incorrect_count,
        "correctness_percentage": (
            correct_count / verified_count * 100 if verified_count else None
        ),
        "mismatches": mismatch_rows,
        "failed_workers": failed_workers,
        "mismatch_table_counts": dict(Counter(row["table"] for row in mismatch_rows)),
        "mismatch_field_counts": dict(Counter(row["field"] for row in mismatch_rows)),
        "failpoint_coverage_percentage": (
            len(reached) / total_plan * 100 if total_plan else None
        ),
        "worker_completion_percentage": (
            completed_workers / total_plan * 100 if total_plan else None
        ),
        "transaction_metrics": _transaction_metrics(event_logs),
    }


def _percentile(values: list[float], percentile: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    index = max(0, math.ceil(percentile * len(ordered)) - 1)
    return ordered[index]


def _stats(values: list[float]) -> dict[str, float | int | None]:
    if not values:
        return {
            "count": 0, "average": None, "median": None,
            "minimum": None, "maximum": None, "p95": None, "p99": None,
        }
    return {
        "count": len(values),
        "average": statistics.mean(values),
        "median": statistics.median(values),
        "minimum": min(values),
        "maximum": max(values),
        "p95": _percentile(values, 0.95) if len(values) >= 20 else None,
        "p99": _percentile(values, 0.99) if len(values) >= 100 else None,
    }


def _transaction_metrics(event_logs: dict[str, list[dict]]) -> dict[str, dict]:
    values: dict[str, list[float]] = defaultdict(list)
    for records in event_logs.values():
        by_name = {record.get("event"): record for record in records}
        for event_name, metric_name in (
            ("T1_BEGIN_ACK", "t1_begin_latency_ms"),
            ("T1_COMMIT_ACK", "t1_commit_latency_ms"),
            ("T2_BEGIN_ACK", "t2_begin_latency_ms"),
            ("T2_COMMIT_ACK", "t2_commit_latency_ms"),
        ):
            value = by_name.get(event_name, {}).get("begin_duration_ms" if "BEGIN" in event_name else "commit_duration_ms")
            try:
                if value is not None:
                    values[metric_name].append(float(value))
            except (TypeError, ValueError):
                continue

        for phase in ("T1", "T2"):
            start = by_name.get(f"{phase}_BEGIN_SENT", {}).get("monotonic_ns")
            finish = by_name.get(f"{phase}_COMMIT_ACK", {}).get("monotonic_ns")
            if finish is None:
                finish = by_name.get("FAILPOINT_REACHED", {}).get("monotonic_ns")
            if isinstance(start, int) and isinstance(finish, int) and finish >= start:
                values[f"{phase.lower()}_execution_duration_ms"].append((finish - start) / 1_000_000)

        start = by_name.get("RUN_STARTED", {}).get("monotonic_ns")
        end = (
            by_name.get("WORKER_STOPPED_AT_FAILPOINT", {}).get("monotonic_ns")
            or by_name.get("RUN_COMPLETED", {}).get("monotonic_ns")
        )
        if isinstance(start, int) and isinstance(end, int) and end >= start:
            values["worker_execution_duration_ms"].append((end - start) / 1_000_000)
    requested = (
        "t1_begin_latency_ms", "t1_commit_latency_ms", "t2_begin_latency_ms",
        "t2_commit_latency_ms", "t1_execution_duration_ms", "t2_execution_duration_ms",
        "worker_execution_duration_ms",
    )
    return {name: _stats(values.get(name, [])) for name in requested}


def _timeline_comparison(postgres: dict, mysql: dict) -> list[dict[str, Any]]:
    pg_durations = (postgres.get("timeline") or {}).get("durations_seconds", {})
    my_durations = (mysql.get("timeline") or {}).get("durations_seconds", {})
    rows = []
    for key, label in TIMELINE_METRICS.items():
        pg_value = pg_durations.get(key)
        my_value = my_durations.get(key)
        if pg_value is not None and my_value is not None:
            pg_value = float(pg_value)
            my_value = float(my_value)
            difference = pg_value - my_value
        else:
            pg_value = float(pg_value) if pg_value is not None else None
            my_value = float(my_value) if my_value is not None else None
            difference = None
        rows.append({
            "metric": label,
            "metric_key": key,
            "postgres_seconds": pg_value,
            "mysql_seconds": my_value,
            "difference_seconds": difference,
        })
    return rows


def _failpoint_comparison(postgres: dict, mysql: dict) -> list[dict[str, Any]]:
    all_failpoints = sorted(
        set(postgres["planned_by_failpoint"]) | set(mysql["planned_by_failpoint"])
    )
    rows = []
    for failpoint in all_failpoints:
        pg_planned = postgres["planned_by_failpoint"].get(failpoint, 0)
        my_planned = mysql["planned_by_failpoint"].get(failpoint, 0)
        pg_reached = postgres["reached_by_failpoint"].get(failpoint, 0)
        my_reached = mysql["reached_by_failpoint"].get(failpoint, 0)
        pg_correct = sum(
            1 for worker_id, row in postgres["workers"].items()
            if row.get("failpoint") == failpoint
            and worker_id in postgres["reached_worker_ids"]
            and _worker_verified(postgres, worker_id) is True
        )
        my_correct = sum(
            1 for worker_id, row in mysql["workers"].items()
            if row.get("failpoint") == failpoint
            and worker_id in mysql["reached_worker_ids"]
            and _worker_verified(mysql, worker_id) is True
        )
        pg_incorrect = sum(
            1 for worker_id, row in postgres["workers"].items()
            if row.get("failpoint") == failpoint
            and worker_id in postgres["reached_worker_ids"]
            and _worker_verified(postgres, worker_id) is False
        )
        my_incorrect = sum(
            1 for worker_id, row in mysql["workers"].items()
            if row.get("failpoint") == failpoint
            and worker_id in mysql["reached_worker_ids"]
            and _worker_verified(mysql, worker_id) is False
        )
        rows.append({
            "failpoint": failpoint,
            "planned_workers_postgres": pg_planned,
            "planned_workers_mysql": my_planned,
            "postgres_reached": pg_reached,
            "postgres_correct": pg_correct,
            "postgres_incorrect": pg_incorrect,
            "mysql_reached": my_reached,
            "mysql_correct": my_correct,
            "mysql_incorrect": my_incorrect,
        })
    return rows


def _worker_verified(batch: dict, worker_id: str) -> bool | None:
    report = batch.get("report") or {}
    for row in report.get("worker_results", []):
        if row.get("worker_id") == worker_id:
            return _boolean(row.get("passed"))
    for row in batch.get("comparison") or []:
        if row.get("worker_id") == worker_id:
            return _boolean(row.get("verification_passed"))
    return None


def _summary_rows(postgres: dict, mysql: dict) -> list[dict[str, Any]]:
    rows = []
    for batch in (postgres, mysql):
        rows.extend([
            {"engine": batch["engine"], "run_id": batch["run_id"], "metric": "trial_status", "value": batch["status"], "unit": ""},
            {"engine": batch["engine"], "run_id": batch["run_id"], "metric": "planned_workers", "value": batch["planned_workers"], "unit": "workers"},
            {"engine": batch["engine"], "run_id": batch["run_id"], "metric": "distinct_failpoints", "value": len(batch["planned_by_failpoint"]), "unit": "failpoints"},
            {"engine": batch["engine"], "run_id": batch["run_id"], "metric": "reached_workers", "value": batch["reached_workers"], "unit": "workers"},
            {"engine": batch["engine"], "run_id": batch["run_id"], "metric": "not_reached_workers", "value": batch["not_reached_workers"], "unit": "workers"},
            {"engine": batch["engine"], "run_id": batch["run_id"], "metric": "failpoint_coverage", "value": batch["failpoint_coverage_percentage"], "unit": "%"},
            {"engine": batch["engine"], "run_id": batch["run_id"], "metric": "completed_workers", "value": batch["completed_workers"], "unit": "workers"},
            {"engine": batch["engine"], "run_id": batch["run_id"], "metric": "worker_completion", "value": batch["worker_completion_percentage"], "unit": "%"},
            {"engine": batch["engine"], "run_id": batch["run_id"], "metric": "verified_transactions", "value": batch["verified_workers"], "unit": "transactions"},
            {"engine": batch["engine"], "run_id": batch["run_id"], "metric": "correct_transactions", "value": batch["correct_workers"], "unit": "transactions"},
            {"engine": batch["engine"], "run_id": batch["run_id"], "metric": "incorrect_transactions", "value": batch["incorrect_workers"], "unit": "transactions"},
            {"engine": batch["engine"], "run_id": batch["run_id"], "metric": "recovery_correctness", "value": batch["correctness_percentage"], "unit": "%"},
        ])
    return rows


def _write_csv(
    path: Path, rows: list[dict[str, Any]], fields: list[str] | None = None
) -> None:
    fields = fields or (list(rows[0]) if rows else [])
    with path.open("w", encoding="utf-8-sig", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=fields)
        if fields:
            writer.writeheader()
            for row in rows:
                writer.writerow({
                    key: (
                        "N/A" if value is None
                        else json.dumps(value, ensure_ascii=False)
                        if isinstance(value, (dict, list))
                        else value
                    )
                    for key, value in row.items()
                })


def _format_value(value: Any) -> str:
    if value is None:
        return "N/A"
    if isinstance(value, float):
        return f"{value:.3f}"
    return str(value)


def _format_percent(value: Any) -> str:
    return "N/A" if value is None else f"{float(value):.2f}%"


def _markdown_table(
    headers: list[str],
    rows: list[list[Any]],
    alignments: list[str] | None = None,
) -> list[str]:
    alignments = alignments or ["left"] * len(headers)
    cells = [[str(value) for value in row] for row in rows]
    widths = [
        max([len(headers[index]), 3] + [len(row[index]) for row in cells])
        for index in range(len(headers))
    ]

    def format_row(values: list[str]) -> str:
        formatted = []
        for index, value in enumerate(values):
            if alignments[index] == "right":
                formatted.append(value.rjust(widths[index]))
            elif alignments[index] == "center":
                formatted.append(value.center(widths[index]))
            else:
                formatted.append(value.ljust(widths[index]))
        return "| " + " | ".join(formatted) + " |"

    separators = []
    for index, width in enumerate(widths):
        if alignments[index] == "right":
            separators.append("-" * (width - 1) + ":")
        elif alignments[index] == "center":
            separators.append(":" + "-" * (width - 2) + ":")
        else:
            separators.append(":" + "-" * (width - 1))
    return [format_row(headers), "| " + " | ".join(separators) + " |"] + [
        format_row(row) for row in cells
    ]


def _markdown_report(report: dict[str, Any]) -> str:
    pg, my = report["batches"]["postgres"], report["batches"]["mysql"]
    lines = [
        f"# Recovery comparison: {pg['run_id']} vs {my['run_id']}",
        "",
        f"- PostgreSQL trial: **{pg['status']}**",
        f"- MySQL trial: **{my['status']}**",
        "",
        "## Recovery correctness by failpoint",
        "",
    ]
    lines.extend(_markdown_table(
        ["Engine", "Planned", "Reached", "Verified", "Correct", "Incorrect", "Correctness"],
        [
            [
                "PostgreSQL", pg["planned_workers"], pg["reached_workers"],
                pg["verified_workers"], pg["correct_workers"], pg["incorrect_workers"],
                _format_percent(pg["correctness_percentage"]),
            ],
            [
                "MySQL", my["planned_workers"], my["reached_workers"],
                my["verified_workers"], my["correct_workers"], my["incorrect_workers"],
                _format_percent(my["correctness_percentage"]),
            ],
        ],
        ["left", "right", "right", "right", "right", "right", "right"],
    ))
    lines.extend([
        "",
    ])
    failpoint_rows = [
        [
            row["failpoint"],
            f"{row['planned_workers_postgres']} / {row['planned_workers_mysql']}",
            f"{row['postgres_correct']} / {row['postgres_reached']}",
            row["postgres_incorrect"],
            f"{row['mysql_correct']} / {row['mysql_reached']}",
            row["mysql_incorrect"],
        ]
        for row in report["failpoint_comparison"]
    ]
    failpoint_rows.append([
        f"**TOTAL**",
        f"**{pg['planned_workers']} / {my['planned_workers']}**",
        f"**{pg['correct_workers']} / {pg['reached_workers']}**",
        f"**{pg['incorrect_workers']}**",
        f"**{my['correct_workers']} / {my['reached_workers']}**",
        f"**{my['incorrect_workers']}**",
    ])
    lines.extend(_markdown_table(
        [
            "Failpoint", "Planned (PG/MySQL)", "PostgreSQL correct / reached",
            "PostgreSQL incorrect", "MySQL correct / reached", "MySQL incorrect",
        ],
        failpoint_rows,
        ["left", "right", "right", "right", "right", "right"],
    ))
    lines.extend([
        "",
        "## Recovery timeline (seconds)",
        "",
    ])
    lines.extend(_markdown_table(
        ["Metric", "PostgreSQL", "MySQL", "Difference (PG - MySQL)"],
        [
            [
                row["metric"],
                _format_value(row["postgres_seconds"]),
                _format_value(row["mysql_seconds"]),
                _format_value(row["difference_seconds"]),
            ]
            for row in report["timeline_comparison"]
        ],
        ["left", "right", "right", "right"],
    ))
    lines.extend(["", "## Transaction timing metrics", ""])
    for batch in (pg, my):
        lines.append(f"### {batch['engine'].title()} / {batch['run_id']}")
        lines.append("")
        lines.extend(_markdown_table(
            ["Metric", "Count", "Average ms", "Median ms", "Min ms", "Max ms", "P95 ms", "P99 ms"],
            [
                [
                    metric, stats["count"], _format_value(stats["average"]),
                    _format_value(stats["median"]), _format_value(stats["minimum"]),
                    _format_value(stats["maximum"]), _format_value(stats["p95"]),
                    _format_value(stats["p99"]),
                ]
                for metric, stats in batch["transaction_metrics"].items()
            ],
            ["left", "right", "right", "right", "right", "right", "right", "right"],
        ))
        lines.append("")
    lines.append("## Trial notes")
    lines.append("")
    for batch in (pg, my):
        reasons = batch["errors"] if batch["status"] == "INVALID" else batch["incomplete_reasons"]
        for reason in reasons:
            lines.append(f"- {batch['engine']} {batch['run_id']}: {reason}")
    if report["recovery_conclusion"] != "INCLUDED":
        lines.append("- Final recovery correctness conclusion is excluded because both trials are not COMPLETE.")
    if report["mismatches"]:
        lines.extend(["", "## Recovery mismatch details", ""])
        for item in report["mismatches"]:
            lines.extend([
                f"### {item['engine'].title()} / {item['run_id']} / {item['worker_id']}",
                "",
                f"- Failpoint: {item['failpoint']}",
                f"- Fixture: {item['fixture']}",
                f"- Request ID: {item['request_id']}",
                f"- Table: {item['table']}",
                f"- Field: {item['field']}",
                f"- Expected: `{item['expected_value']}`",
                f"- Actual: `{item['actual_value']}`",
                f"- Failed check: `{item['failed_check']}`",
                "",
            ])
    lines.extend([
        "",
        "Metrics are calculated from the selected batch output files only; this script does not connect to either database.",
        "Lock waits, deadlocks, CPU, memory, disk I/O, and throughput are N/A unless separately instrumented.",
        "",
    ])
    return "\n".join(lines)


def _print_report(report: dict[str, Any], output_format: str) -> None:
    if output_format == "json":
        print(json.dumps(report, indent=2, ensure_ascii=False))
    elif output_format == "markdown":
        print(_markdown_report(report))
    else:
        print("RECOVERY CORRECTNESS COMPARISON")
        print(f"PostgreSQL {report['batches']['postgres']['run_id']}: {report['batches']['postgres']['status']}")
        print(f"MySQL      {report['batches']['mysql']['run_id']}: {report['batches']['mysql']['status']}")
        print("Failpoint | Planned PG/MySQL | PostgreSQL correct/reached (incorrect) | MySQL correct/reached (incorrect)")
        for row in report["failpoint_comparison"]:
            print(
                f"{row['failpoint']} | {row['planned_workers_postgres']}/{row['planned_workers_mysql']} | "
                f"{row['postgres_correct']}/{row['postgres_reached']} ({row['postgres_incorrect']}) | "
                f"{row['mysql_correct']}/{row['mysql_reached']} ({row['mysql_incorrect']})"
            )
        for label, batch in (
            ("PostgreSQL", report["batches"]["postgres"]),
            ("MySQL", report["batches"]["mysql"]),
        ):
            print(
                f"TOTAL {label}: {batch['correct_workers']}/{batch['reached_workers']} correct/reached; "
                f"{batch['incorrect_workers']} incorrect; "
                f"correctness {_format_percent(batch['correctness_percentage'])} of verified"
            )
        print("\nRECOVERY TIMELINE COMPARISON (seconds; difference = PostgreSQL - MySQL)")
        for row in report["timeline_comparison"]:
            print(
                f"{row['metric']}: {_format_value(row['postgres_seconds'])} / "
                f"{_format_value(row['mysql_seconds'])} / {_format_value(row['difference_seconds'])}"
            )
        if report["recovery_conclusion"] != "INCLUDED":
            print("\nFinal correctness conclusion: EXCLUDED (both trials must be COMPLETE).")
        if report["mismatches"]:
            print(f"\nRecovery mismatches: {len(report['mismatches'])}; see comparison_report.md")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Compare PostgreSQL and MySQL recovery metrics from existing batch output files."
    )
    parser.add_argument("--postgres", required=True, help="PostgreSQL batch directory")
    parser.add_argument("--mysql", required=True, help="MySQL batch directory")
    parser.add_argument("--output-dir", help="comparison output directory")
    parser.add_argument("--format", choices=("table", "json", "markdown"), default="table")
    parser.add_argument("--strict", action="store_true", help="return non-zero when verified recovery mismatches exist")
    parser.add_argument("--overwrite", action="store_true", help="replace an existing comparison output directory")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        postgres = _load_batch(Path(args.postgres), "postgres")
        mysql = _load_batch(Path(args.mysql), "mysql")
        if postgres["run_id"] == mysql["run_id"]:
            raise BatchFormatError("PostgreSQL and MySQL run_id values must be distinct")
        pg_distribution = postgres["planned_by_failpoint"]
        my_distribution = mysql["planned_by_failpoint"]
        for batch in (postgres, mysql):
            if not batch["errors"] and pg_distribution != my_distribution:
                batch["errors"].append("PostgreSQL and MySQL worker plans have different failpoint distributions")
                batch["status"] = "INVALID"

        comparison_root = Path("results/comparisons")
        output_dir = Path(args.output_dir) if args.output_dir else (
            comparison_root / f"{postgres['run_id']}_vs_{mysql['run_id']}"
        )
        if output_dir.exists() and not args.overwrite:
            raise BatchFormatError(
                f"Output directory already exists: {output_dir}; pass --overwrite to replace it."
            )
        if output_dir.exists() and args.overwrite:
            if not output_dir.is_dir():
                raise BatchFormatError(f"Output path exists and is not a directory: {output_dir}")
            nested = [path for path in output_dir.iterdir() if path.is_dir()]
            if nested:
                raise BatchFormatError(
                    f"Refusing to overwrite directory containing nested data: {nested[0]}"
                )
            expected_names = {
                "comparison_summary.csv",
                "failpoint_comparison.csv",
                "recovery_timeline_comparison.csv",
                "recovery_mismatches.csv",
                "comparison_report.json",
                "comparison_report.md",
            }
            for path in output_dir.iterdir():
                if path.name in expected_names:
                    path.unlink()
        output_dir.mkdir(parents=True, exist_ok=True)

        failpoint_rows = _failpoint_comparison(postgres, mysql)
        timeline_rows = _timeline_comparison(postgres, mysql)
        mismatches = postgres["mismatches"] + mysql["mismatches"]
        complete = postgres["status"] == "COMPLETE" and mysql["status"] == "COMPLETE"
        report = {
            "schema_version": 1,
            "generated_at": datetime.now().astimezone().isoformat(timespec="seconds"),
            "recovery_conclusion": "INCLUDED" if complete else "EXCLUDED",
            "batches": {
                "postgres": {key: value for key, value in postgres.items() if key not in {"workers", "events", "report", "comparison", "manifest"}},
                "mysql": {key: value for key, value in mysql.items() if key not in {"workers", "events", "report", "comparison", "manifest"}},
            },
            "failpoint_comparison": failpoint_rows,
            "timeline_comparison": timeline_rows,
            "mismatches": mismatches,
            "notes": [
                "Correctness conclusion includes only pairs where both batches are COMPLETE.",
                "A reached failpoint is not counted as a verified recovery.",
                "P95 is shown with at least 20 samples; P99 is shown with at least 100 samples.",
                "Metrics requiring instrumentation absent from batch outputs are reported as N/A.",
            ],
        }
        summary_rows = _summary_rows(postgres, mysql)
        _write_csv(output_dir / "comparison_summary.csv", summary_rows)
        _write_csv(output_dir / "failpoint_comparison.csv", failpoint_rows)
        _write_csv(output_dir / "recovery_timeline_comparison.csv", timeline_rows)
        mismatch_fields = [
            "engine", "run_id", "worker_id", "failpoint", "fixture", "request_id",
            "table", "field", "expected_value", "actual_value", "failed_check",
        ]
        _write_csv(
            output_dir / "recovery_mismatches.csv",
            [{field: item.get(field) for field in mismatch_fields} for item in mismatches],
            fields=mismatch_fields,
        )
        (output_dir / "comparison_report.json").write_text(
            json.dumps(report, indent=2, ensure_ascii=False, default=str) + "\n",
            encoding="utf-8",
        )
        (output_dir / "comparison_report.md").write_text(
            _markdown_report(report), encoding="utf-8"
        )
        _print_report(report, args.format)
        print(f"\nComparison files: {output_dir.resolve()}")
        if args.strict and mismatches:
            return 1
        return 0
    except (BatchFormatError, OSError, ValueError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
