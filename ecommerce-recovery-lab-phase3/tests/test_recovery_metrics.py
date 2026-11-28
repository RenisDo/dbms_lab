import csv
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from compare_metrics import _load_batch, main
from workload.batch import batch_release, batch_verify
from workload.recovery_timeline import initialize_timeline, record_event, record_readiness


class RecoveryTimelineTests(unittest.TestCase):
    def test_records_monotonic_durations_and_readiness(self):
        with tempfile.TemporaryDirectory() as temporary:
            batch_dir = Path(temporary) / "postgres_TEST-001"
            initialize_timeline(batch_dir, engine="postgres", run_id="TEST-001")
            utc = "2026-11-26T08:00:00+00:00"
            for index, event in enumerate((
                "crash_initiated",
                "crash_confirmed",
                "restart_initiated",
                "vm_powered_on",
                "workers_release_initiated",
                "workers_release_completed",
                "verification_initiated",
            )):
                record_event(
                    batch_dir,
                    engine="postgres",
                    run_id="TEST-001",
                    event=event,
                    captured_at=utc,
                    monotonic_ns=1_000_000_000 * (index + 1),
                )
            record_readiness(
                batch_dir,
                engine="postgres",
                run_id="TEST-001",
                probe_started_at=utc,
                probe_completed_at=utc,
                probe_started_monotonic_ns=4_500_000_000,
                probe_completed_monotonic_ns=5_000_000_000,
                poll_interval_seconds=1,
                attempt_count=2,
                successful=True,
                last_error=None,
            )
            record_event(
                batch_dir,
                engine="postgres",
                run_id="TEST-001",
                event="verification_completed",
                captured_at=utc,
                monotonic_ns=9_000_000_000,
                verification={"status": "PASS", "verified_workers": 2, "failed_workers": 0},
            )
            payload = json.loads((batch_dir / "recovery_timeline.json").read_text(encoding="utf-8"))
            self.assertEqual(payload["durations_seconds"]["crash_confirmation_duration"], 1)
            self.assertEqual(payload["durations_seconds"]["restart_duration"], 1)
            self.assertEqual(payload["durations_seconds"]["database_readiness_duration"], 1)
            self.assertEqual(payload["durations_seconds"]["database_downtime"], 3)
            self.assertEqual(payload["durations_seconds"]["release_duration"], 1)
            self.assertEqual(payload["durations_seconds"]["verification_duration"], 2)
            self.assertTrue(payload["readiness"]["successful"])
            self.assertEqual(payload["verification"]["status"], "PASS")

    def test_batch_release_records_health_probe_and_release(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            batch_dir = root / "postgres_TEST-RELEASE"
            batch_dir.mkdir()
            initialize_timeline(batch_dir, engine="postgres", run_id="TEST-RELEASE")
            event_log = batch_dir / "logs.jsonl"
            event_log.write_text(
                json.dumps({"event": "WORKER_STOPPED_AT_FAILPOINT"}) + "\n",
                encoding="utf-8",
            )
            continue_file = batch_dir / "worker.continue"
            manifest = {
                "engine": "postgres",
                "run_id": "TEST-RELEASE",
                "state": "AWAITING_CRASH_AND_RESTART",
                "run_directory": str(batch_dir),
                "workers": [{
                    "worker_id": "W001",
                    "event_log": str(event_log),
                    "continue_file": str(continue_file),
                }],
            }
            manifest_path = batch_dir / "manifest.json"
            manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
            connection = Mock()
            with patch("workload.batch.connect", return_value=connection), patch(
                "workload.batch.fetch_one", return_value={"ready": 1}
            ):
                result = batch_release(
                    "postgres",
                    "TEST-RELEASE",
                    results_dir=root,
                    confirm_db_restarted=True,
                    timeout=0.1,
                )
            self.assertTrue(result["ok"])
            self.assertTrue(continue_file.is_file())
            timeline = json.loads((batch_dir / "recovery_timeline.json").read_text(encoding="utf-8"))
            self.assertTrue(timeline["readiness"]["successful"])
            self.assertEqual(timeline["readiness"]["attempt_count"], 1)
            self.assertIsNotNone(timeline["timestamps"]["workers_release_initiated"])
            self.assertIsNotNone(timeline["timestamps"]["workers_release_completed"])

    def test_batch_verify_records_existing_verifier_result(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            batch_dir = root / "postgres_TEST-VERIFY"
            batch_dir.mkdir()
            report_path = batch_dir / "recovery_report.json"
            report_path.write_text(json.dumps({
                "worker_count": 4,
                "failed_workers": 0,
            }), encoding="utf-8")
            with patch("workload.batch._batch_verify", return_value={"ok": True}):
                result = batch_verify("postgres", "TEST-VERIFY", results_dir=root)
            self.assertTrue(result["ok"])
            timeline = json.loads((batch_dir / "recovery_timeline.json").read_text(encoding="utf-8"))
            self.assertEqual(timeline["verification"]["status"], "PASS")
            self.assertEqual(timeline["verification"]["verified_workers"], 4)
            self.assertIsNotNone(timeline["timestamps"]["verification_initiated"])
            self.assertIsNotNone(timeline["timestamps"]["verification_completed"])


class CompareMetricsTests(unittest.TestCase):
    def _create_batch(self, parent: Path, engine: str, run_id: str, *, passed: bool = True) -> Path:
        batch_dir = parent / f"{engine}_{run_id}"
        (batch_dir / "signals").mkdir(parents=True)
        (batch_dir / "logs").mkdir()
        worker = {
            "worker_id": "W001",
            "fixture_name": "fixture_0001",
            "request_id": f"CRLAB:{run_id}:W001:000001",
            "phase": "full",
            "failpoint": "T1_BEFORE_COMMIT",
            "expected_state_after_recovery": "baseline",
        }
        (batch_dir / "worker_expectations.csv").write_text(
            "worker_id,fixture_name,request_id,phase,failpoint,expected_state_after_recovery\n"
            + ",".join(worker[key] for key in (
                "worker_id", "fixture_name", "request_id", "phase",
                "failpoint", "expected_state_after_recovery",
            )) + "\n",
            encoding="utf-8",
        )
        (batch_dir / "manifest.json").write_text(json.dumps({
            "engine": engine,
            "run_id": run_id,
            "state": "VERIFIED_PASS" if passed else "VERIFICATION_FAILED",
            "workers": [{"worker_id": "W001"}],
        }), encoding="utf-8")
        (batch_dir / "signals" / f"{run_id}__W001__T1_BEFORE_COMMIT.ready.json").write_text(
            json.dumps({
                "engine": engine,
                "run_id": run_id,
                "worker_id": "W001",
                "failpoint": "T1_BEFORE_COMMIT",
            }),
            encoding="utf-8",
        )
        events = [
            {"event": "RUN_STARTED", "monotonic_ns": 10},
            {"event": "FAILPOINT_REACHED", "failpoint": "T1_BEFORE_COMMIT", "monotonic_ns": 20},
            {"event": "WORKER_STOPPED_AT_FAILPOINT", "monotonic_ns": 30},
        ]
        (batch_dir / "logs" / "events_W001.jsonl").write_text(
            "\n".join(json.dumps(event) for event in events) + "\n",
            encoding="utf-8",
        )
        checks = {"quantity_reserved": passed}
        (batch_dir / "worker_recovery_comparison.csv").write_text(
            "worker_id,failpoint,verification_passed,failed_checks\n"
            f"W001,T1_BEFORE_COMMIT,{str(passed)},"
            f"{'' if passed else 'quantity_reserved'}\n",
            encoding="utf-8",
        )
        result = {
            **worker,
            "passed": passed,
            "checks": checks,
            "expected": {"quantity_reserved": 0},
            "actual": {"quantity_reserved": 0 if passed else 1},
        }
        report = {
            "engine": engine,
            "run_id": run_id,
            "worker_count": 1,
            "failed_workers": 0 if passed else 1,
            "all_workers_passed": passed,
            "worker_results": [result],
        }
        (batch_dir / "recovery_report.json").write_text(json.dumps(report), encoding="utf-8")
        self._write_timeline(batch_dir, engine, run_id, passed)
        return batch_dir

    def _write_timeline(self, batch_dir: Path, engine: str, run_id: str, passed: bool) -> None:
        event_names = (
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
        timestamps = {
            event: f"2026-11-26T08:00:{index:02d}+00:00"
            for index, event in enumerate(event_names)
        }
        monotonic = {event: (index + 1) * 1_000_000_000 for index, event in enumerate(event_names)}
        durations = {
            "crash_confirmation_duration": 1,
            "restart_duration": 1,
            "database_readiness_duration": 1,
            "database_downtime": 3,
            "release_duration": 1,
            "verification_duration": 1,
            "end_to_end_recovery_time": 7,
        }
        payload = {
            "schema_version": 1,
            "engine": engine,
            "run_id": run_id,
            "created_at": timestamps["crash_initiated"],
            "timestamps": timestamps,
            "monotonic_ns": monotonic,
            "durations_seconds": durations,
            "readiness": {
                "method": "SELECT 1",
                "probe_started_at": timestamps["vm_powered_on"],
                "probe_completed_at": timestamps["database_ready"],
                "poll_interval_seconds": 1,
                "attempt_count": 1,
                "successful": True,
            },
            "verification": {
                "status": "PASS" if passed else "FAIL",
                "verified_workers": 1,
                "failed_workers": 0 if passed else 1,
            },
        }
        (batch_dir / "recovery_timeline.json").write_text(json.dumps(payload), encoding="utf-8")

    def test_complete_comparison_exports_outputs(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            self._create_batch(root, "postgres", "PG-001")
            self._create_batch(root, "mysql", "MY-001")
            output = root / "comparison"
            result = main([
                "--postgres", str(root / "postgres_PG-001"),
                "--mysql", str(root / "mysql_MY-001"),
                "--output-dir", str(output),
            ])
            self.assertEqual(result, 0)
            for filename in (
                "comparison_summary.csv",
                "failpoint_comparison.csv",
                "recovery_timeline_comparison.csv",
                "recovery_mismatches.csv",
                "comparison_report.json",
                "comparison_report.md",
            ):
                self.assertTrue((output / filename).is_file(), filename)

    def test_strict_fails_on_verified_mismatch(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            self._create_batch(root, "postgres", "PG-001", passed=False)
            self._create_batch(root, "mysql", "MY-001")
            output = root / "comparison"
            result = main([
                "--postgres", str(root / "postgres_PG-001"),
                "--mysql", str(root / "mysql_MY-001"),
                "--output-dir", str(output),
                "--strict",
            ])
            self.assertEqual(result, 1)
            with (output / "recovery_mismatches.csv").open(
                encoding="utf-8-sig", newline=""
            ) as stream:
                mismatch_rows = list(csv.DictReader(stream))
            self.assertEqual(mismatch_rows[0]["table"], "product_inventories")
            self.assertEqual(mismatch_rows[0]["field"], "quantity_reserved")
            self.assertEqual(mismatch_rows[0]["expected_value"], "0")
            self.assertEqual(mismatch_rows[0]["actual_value"], "1")

    def test_missing_timeline_is_incomplete_and_invalid_order_is_invalid(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            batch_dir = self._create_batch(root, "postgres", "PG-001")
            timeline_file = batch_dir / "recovery_timeline.json"
            original = timeline_file.read_text(encoding="utf-8")
            timeline_file.unlink()
            self.assertEqual(_load_batch(batch_dir, "postgres")["status"], "INCOMPLETE")
            timeline_file.write_text(original, encoding="utf-8")
            payload = json.loads(original)
            payload["timestamps"]["crash_confirmed"] = "2026-11-26T07:59:00+00:00"
            timeline_file.write_text(json.dumps(payload), encoding="utf-8")
            self.assertEqual(_load_batch(batch_dir, "postgres")["status"], "INVALID")

    def test_unreached_worker_is_not_a_recovery_mismatch(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            batch_dir = self._create_batch(root, "postgres", "PG-001", passed=False)
            (batch_dir / "signals" / "PG-001__W001__T1_BEFORE_COMMIT.ready.json").unlink()
            event_path = batch_dir / "logs" / "events_W001.jsonl"
            events = [
                json.loads(line)
                for line in event_path.read_text(encoding="utf-8").splitlines()
                if json.loads(line).get("event") != "FAILPOINT_REACHED"
            ]
            event_path.write_text(
                "\n".join(json.dumps(event) for event in events) + "\n",
                encoding="utf-8",
            )
            batch = _load_batch(batch_dir, "postgres")
            self.assertEqual(batch["status"], "INCOMPLETE")
            self.assertEqual(batch["incorrect_workers"], 0)
            self.assertEqual(batch["mismatches"], [])


if __name__ == "__main__":
    unittest.main()
