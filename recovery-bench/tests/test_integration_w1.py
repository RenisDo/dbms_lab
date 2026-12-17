"""W1 pool against a live server, no crash: every ACK must be in the DB, nothing else."""
import time

import pytest

from bench import checks, probe, snapshot
from bench.docker_ctl import DockerCtl
from bench.ledger import read_ledger
from bench.workers import WorkerPool

pytestmark = pytest.mark.docker


@pytest.mark.parametrize("engine", ["pg", "mysql"])
def test_w1_pool_no_crash(engine, tmp_path):
    snapshot.restore(engine, "durable")
    assert probe.wait_ready(engine, timeout=120).ok
    run_id = f"it-{engine}"
    pool = WorkerPool(engine, run_id, [3, 3], [tmp_path / "w0.jsonl", tmp_path / "w1.jsonl"],
                      seed=42, hot_set=20)
    pool.start_processes()
    assert pool.wait_connected(60) == 6
    pool.go()
    time.sleep(3)
    pool.stop()
    res = pool.join(60)
    assert res["exit_codes"] == [0, 0] and not res["terminated"]
    ledger = read_ledger(tmp_path)
    c = checks.basic_check(engine, run_id, ledger)
    assert c["acked_ledger"] > 50
    assert c["acked_ledger"] == res["acked"]
    assert c["bench_orders_in_db"] == c["acked_ledger"]
    assert c["acked_missing"] == 0 and c["partial_orders"] == 0
    assert c["inventory_invariant_violations"] == 0 and c["unknown_in_db"] == 0
    assert set(c["ledger_by_status"]) == {"ACKED"}  # fixed lock order: no deadlocks
    DockerCtl().rm(engine)
