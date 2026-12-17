from pathlib import Path

import pytest

from bench import logparse as lp

FIX = Path(__file__).parent / "fixtures"


def load(name):
    return (FIX / name).read_text(encoding="utf-8")


def test_pg_lsn():
    assert lp.pg_lsn("0/17E2D478") == 0x17E2D478
    assert lp.pg_lsn("1/0") == 1 << 32


def test_pg_relaxed_log():
    r = lp.parse_pg(load("pg_crash_relaxed.log"))
    assert r["crash_recovery"] is True
    assert r["redo_elapsed_s"] == pytest.approx(1.43)
    assert r["redo_replayed_bytes"] == 0x34EB3FB0 - 0x17E2D478
    assert r["ts"]["ready"] == "2026-12-16T19:10:55.972919Z"
    assert r["process_start_to_ready_s"] == pytest.approx(55.972919 - 53.566042, abs=1e-6)
    assert r["eor_checkpoint_s"] == pytest.approx(55.972919 - 55.319048, abs=1e-6)
    assert r["rollback_elapsed_s"] is None
    assert r["warnings"] == []


def test_pg_durable_log():
    r = lp.parse_pg(load("pg_crash_durable.log"))
    assert r["redo_elapsed_s"] == pytest.approx(0.53)
    assert r["redo_replayed_bytes"] == 0x26523680 - 0x17A28A90


def test_mysql_durable_log_ignores_x_plugin_ready():
    r = lp.parse_mysql(load("my_crash_durable.log"))
    assert r["crash_recovery"] is True
    # the mysqld line, not the earlier "X Plugin ready for connections" lines
    assert r["ts"]["ready"] == "2026-12-16T19:13:11.253864Z"
    assert r["redo_elapsed_s"] == pytest.approx(9.972998 - 7.611074, abs=1e-6)
    assert r["redo_scanned_bytes"] == 655395840 - 577312759
    assert r["redo_records_applied"] == 3111
    assert r["rollback_elapsed_s"] is not None and r["rollback_elapsed_s"] > 0
    assert r["rollback_done_after_ready_s"] < 0          # rollback finished before ready
    assert r["n_rolled_back_trx"] >= 1 and r["rows_to_undo"] >= 1
    assert r["warnings"] == []


def test_mysql_relaxed_background_rollback():
    r = lp.parse_mysql(load("my_crash_relaxed.log"))
    assert r["ts"]["rollback_bg_start"] == "2026-12-16T19:14:24.387668Z"
    assert r["rollback_elapsed_s"] == pytest.approx(24.402599 - 24.387668, abs=1e-6)
    assert r["redo_records_applied"] == 4005


def test_missing_markers_warn():
    r = lp.parse_mysql("2026-12-16T00:00:00.1Z garbage\n")
    assert "missing ready" in r["warnings"]
    assert r["redo_elapsed_s"] == 0.0
    p = lp.parse_pg("")
    assert "missing process_start" in p["warnings"]


def test_restart_inside_log_resets_state():
    pg = load("pg_crash_durable.log") + load("pg_crash_relaxed.log")
    assert lp.parse_pg(pg)["redo_elapsed_s"] == pytest.approx(1.43)
