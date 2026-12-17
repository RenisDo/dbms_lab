"""Builds both golden snapshots (~minutes). Run: python -m pytest -m docker tests/test_integration_snapshot.py"""
import pytest

from bench import probe, snapshot
from bench.docker_ctl import DockerCtl

pytestmark = pytest.mark.docker


@pytest.mark.parametrize("engine", ["pg", "mysql"])
def test_build_and_restore(engine):
    counts = snapshot.build(engine)
    assert counts == snapshot.EXPECTED
    secs = snapshot.restore(engine, "durable")
    assert probe.wait_ready(engine, timeout=120).ok
    assert DockerCtl().exec_sql(engine, "SELECT COUNT(*) FROM bench_stock").strip() == "1000000"
    assert secs < 60
    DockerCtl().rm(engine)
