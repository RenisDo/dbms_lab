import pytest
import yaml

from bench import matrix, paths
from bench.run import RunSpec


def test_full_matrix_has_spec_size_and_unique_ids():
    cfg = yaml.safe_load((paths.CONFIGS_DIR / "matrix_full.yaml").read_text(encoding="utf-8"))
    specs = matrix.expand(cfg)
    assert len(specs) == 226
    by_block = {}
    for s in specs:
        by_block[s.block] = by_block.get(s.block, 0) + 1
    assert by_block == {"w1_random": 120, "w1_volume": 18, "w2_bulk": 40, "w2_m": 12,
                        "w3_redo": 18, "w3_fpw": 18}
    ids = [s.run_id for s in specs]
    assert len(set(ids)) == len(ids)
    assert "my-w2-durable-n20000-m32-r3" in ids
    assert "pg-w3-nofpw-g0.5-r1" in ids
    assert "pg-w1-durable-v100000-r3" in ids


def test_order_is_deterministic_shuffle():
    cfg = yaml.safe_load((paths.CONFIGS_DIR / "matrix_smoke.yaml").read_text(encoding="utf-8"))
    a = [s.run_id for s in matrix.ordered(matrix.expand(cfg), "smoke")]
    b = [s.run_id for s in matrix.ordered(matrix.expand(cfg), "smoke")]
    assert a == b and a != [s.run_id for s in matrix.expand(cfg)]


def test_duplicate_and_unknown_keys_rejected():
    blk = {"name": "x", "workload": "w1", "engines": ["pg"], "concurrency": [100]}
    with pytest.raises(ValueError, match="duplicate"):
        matrix.expand({"matrix_id": "t", "blocks": [blk, dict(blk, name="y")]})
    with pytest.raises(ValueError, match="unknown keys"):
        matrix.expand({"matrix_id": "t", "blocks": [dict(blk, concurrencyy=[1])]})


def test_run_ids_per_workload():
    assert RunSpec("postgres", "w2", rows_per_tx=5000, m_workers=16,
                   commit_half=True).run_id == "pg-w2-durable-n5000-m16-half-r1"
    assert RunSpec("mysql", "w3", "nofpw", log_target_gb=0.5, rep=2).run_id == "my-w3-nofpw-g0.5-r2"
    assert RunSpec("pg", "w1", "relaxed", concurrency=500, rep=3).run_id == "pg-w1-relaxed-c500-r3"
    assert RunSpec("pg", crash={"mode": "volume", "target_acked": 1000}).run_id == \
        "pg-w1-durable-v1000-r1"


def test_w3_overrides_merge():
    s = RunSpec("mysql", "w3", overrides={"innodb-io-capacity": "1000"})
    o = s.server_overrides()
    assert o["innodb-redo-log-capacity"] == "16G" and o["innodb-io-capacity"] == "1000"
    assert RunSpec("pg", "w1").server_overrides() == {}


def test_w2_ranges_and_tag():
    from bench.workloads import w2_bulk
    r = w2_bulk.ranges(16, 50000)
    assert r[0] == (0, 49999) and r[-1] == (750000, 799999)
    with pytest.raises(ValueError):
        w2_bulk.ranges(32, 50000)
    assert len(w2_bulk.tag("my-w2-durable-n50000-m16-half-r5", 31)) <= 64
    assert w2_bulk.committing_workers(16, True) == set(range(8))
