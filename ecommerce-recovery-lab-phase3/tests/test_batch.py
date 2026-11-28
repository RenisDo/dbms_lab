import csv
import tempfile
import unittest
import threading
import time
from pathlib import Path
from unittest.mock import patch

from workload.events import EventLogger, StopAtFailpoint, pause_at_failpoint
from workload.batch import (
    batch_reset,
    expected_state_for,
    crash_transaction_state,
    recovery_action,
    expected_snapshot,
    verify_worker_snapshot,
    read_worker_plan,
    generate_plan,
)


class BatchPlanTests(unittest.TestCase):
    def test_expected_states(self):
        self.assertEqual(expected_state_for("T1_BEFORE_COMMIT"), "baseline")
        self.assertEqual(expected_state_for("T1_AFTER_COMMIT"), "pending")
        self.assertEqual(expected_state_for("T2_BEFORE_COMMIT"), "pending")
        self.assertEqual(expected_state_for("T2_AFTER_COMMIT"), "paid")

    def test_crash_classification(self):
        self.assertEqual(crash_transaction_state("T1_AFTER_INVENTORY_RESERVE"), "T1_ACTIVE_UNCOMMITTED")
        self.assertEqual(crash_transaction_state("T2_BEFORE_COMMIT"), "T1_COMMITTED_T2_ACTIVE_UNCOMMITTED")
        self.assertEqual(recovery_action("T2_BEFORE_COMMIT"), "PRESERVE_T1_ROLLBACK_T2")

    def test_generate_and_read_plan(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "workers.csv"
            generate_plan(path, count=12)
            workers = read_worker_plan(path, "TEST001")
            self.assertEqual(len(workers), 12)
            self.assertEqual(workers[0]["worker_id"], "W001")
            self.assertEqual(workers[0]["request_id"], "CRLAB:TEST001:W001:000001")
            self.assertEqual(workers[-1]["failpoint"], "T2_AFTER_COMMIT")
            self.assertEqual(len({w["fixture_name"] for w in workers}), 12)
            self.assertEqual(workers[0]["fixture_name"], "phase3_0001")
            self.assertTrue(all(w["phase"] == "full" for w in workers))

    def test_failpoint_release_raises_expected_exception(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            signals = root / "signals"
            log = root / "events.jsonl"
            continue_file = signals / "RUN1__W01__T1_BEFORE_COMMIT.continue"
            def release_worker():
                time.sleep(0.05)
                signals.mkdir(parents=True, exist_ok=True)
                continue_file.touch()
            thread = threading.Thread(target=release_worker)
            thread.start()
            logger = EventLogger(log, engine="postgres", run_id="RUN1",
                                 worker_id="W01", request_id="CRLAB:RUN1:W01:000001")
            with self.assertRaises(StopAtFailpoint):
                pause_at_failpoint(
                    selected="T1_BEFORE_COMMIT", current="T1_BEFORE_COMMIT",
                    signals_dir=signals, run_id="RUN1", worker_id="W01",
                    logger=logger, wait_timeout=2.0, poll_interval=0.01,
                )
            thread.join(timeout=2)
            self.assertTrue(log.exists())
            self.assertIn("FAILPOINT_RELEASED_STOPPING", log.read_text(encoding="utf-8"))

    def test_verifier_expected_states(self):
        common = {
            "worker_id": "W001", "fixture_name": "phase3_0001",
            "request_id": "CRLAB:TEST:W001:000001", "phase": "full",
            "quantity": 2, "initial_quantity_on_hand": 100,
            "initial_quantity_reserved": 0, "initial_coupon_limit": 100,
            "initial_coupon_used": 0, "initial_coupon_reserved": 0,
        }
        for state, failpoint, order_id in [
            ("baseline", "T1_BEFORE_COMMIT", None),
            ("pending", "T1_AFTER_COMMIT", 123),
            ("pending", "T2_BEFORE_COMMIT", 123),
            ("paid", "T2_AFTER_COMMIT", 123),
        ]:
            worker = {**common, "expected_state": state, "failpoint": failpoint}
            expected = expected_snapshot(worker)
            actual = {
                **expected,
                "order_id": order_id,
                "coupon_code": "RL0000001",
                "coupon_id": 81,
                "product_id": 4,
                "product_inventory_id": 2,
                "initial_quantity_on_hand": 100,
                "initial_quantity_reserved": 0,
                "initial_coupon_limit": 100,
                "initial_coupon_used": 0,
                "initial_coupon_reserved": 0,
            }
            result = verify_worker_snapshot(worker, actual)
            self.assertTrue(result["passed"], msg=f"{failpoint}: {result['checks']}")

    def test_duplicate_fixtures_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "workers.csv"
            with path.open("w", newline="", encoding="utf-8") as fp:
                writer = csv.DictWriter(fp, fieldnames=["worker_id", "fixture_name", "failpoint"])
                writer.writeheader()
                writer.writerow({"worker_id": "W01", "fixture_name": "same", "failpoint": "T1_BEFORE_COMMIT"})
                writer.writerow({"worker_id": "W02", "fixture_name": "same", "failpoint": "T2_BEFORE_COMMIT"})
            with self.assertRaisesRegex(ValueError, "Duplicate fixture_name"):
                read_worker_plan(path, "TEST001")

    def test_batch_reset_binds_request_id_pattern(self):
        fixture = {
            "fixture_name": "phase3_0001",
            "coupon_id": 81,
            "product_inventory_id": 2,
            "initial_quantity_on_hand": 100,
            "initial_quantity_reserved": 0,
            "initial_coupon_limit": 100,
            "initial_coupon_used": 0,
            "initial_coupon_reserved": 0,
        }
        statements = []

        def execute_stub(_conn, sql, params=()):
            statements.append((sql, params))
            if "SELECT fixture_name, coupon_id" in sql:
                return ([fixture], 1, None)
            return ([], 1, None)

        with patch("workload.batch.connect"), \
             patch("workload.batch.execute", side_effect=execute_stub), \
             patch("workload.batch.begin"), \
             patch("workload.batch.commit"), \
             patch("workload.batch.rollback"):
            result = batch_reset("postgres", [{"fixture_name": "phase3_0001"}])

        like_statements = [(sql, params) for sql, params in statements if "LIKE" in sql]
        self.assertEqual(len(like_statements), 6)
        for sql, params in like_statements:
            self.assertIn("LIKE %s", sql)
            self.assertNotIn("CRLAB:%", sql)
            self.assertEqual(params[0], "CRLAB:%")
        self.assertEqual(result["fixtures_reset"], 1)


if __name__ == "__main__":
    unittest.main()
