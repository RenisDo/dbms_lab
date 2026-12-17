"""Every summary-driven chart/table renders on synthetic data shaped like the full matrix."""
import random

import pandas as pd

from bench import report, summary


def _row(**kw):
    r = {c: None for c in summary.COLUMNS}
    r.update(valid=True, crash_kind="process", commit_half=None)
    r.update(kw)
    return r


def synthetic() -> pd.DataFrame:
    rnd = random.Random(1)
    rows = []
    for eng in ("pg", "mysql"):
        for prof in ("durable", "relaxed", "unsafe"):
            for c in (50, 100, 500, 1000):
                for rep in range(3):
                    lost = 0 if prof == "durable" or eng == "mysql" else rnd.randint(10, 200)
                    rows.append(_row(block="w1_random", engine=eng, workload="w1", profile=prof,
                                     concurrency=c, rep=rep, tps_avg=2000 + rnd.random() * 100,
                                     lat_p95_ms=c * 0.8, n_lost_acked=lost,
                                     loss_window_eff_ms=50.0 if lost else None,
                                     recovery_time_ms=2000 + rnd.random() * 3000,
                                     peak_mem_mb=1000 + c, median_cpu_pct=390.0,
                                     peak_cpu_pct=410.0, client_rss_mb_peak=c * 0.6,
                                     client_cpu_pct_peak=300.0))
        for v in (1000, 10000, 100000):
            rows.append(_row(block="w1_volume", engine=eng, workload="w1", profile="durable",
                             concurrency=100, volume=v, recovery_time_ms=v / 50,
                             log_redo_bytes=v * 3000))
        for n in (1000, 5000, 20000, 50000):
            rows.append(_row(block="w2_bulk", engine=eng, workload="w2", profile="durable",
                             rows_per_tx=n, m_workers=16, commit_half=False,
                             recovery_time_ms=900, rows_usable_ms=900 + n / 10))
        for m in (8, 32):
            rows.append(_row(block="w2_m", engine=eng, workload="w2", profile="durable",
                             rows_per_tx=20000, m_workers=m, commit_half=False,
                             recovery_time_ms=900, rows_usable_ms=900 + m * 100))
        for prof, block in (("durable", "w3_redo"), ("nofpw", "w3_fpw")):
            for g in (0.5, 2.0, 6.0):
                rows.append(_row(block=block, engine=eng, workload="w3", profile=prof,
                                 log_target_gb=g, redo_bytes=g * 1024 ** 3,
                                 redo_elapsed_s=g * 10, recovery_time_ms=g * 11000,
                                 redo_rate_mb_s=40.0, w3_bulk_rows=g * 1e6))
        rows.append(_row(block="w1_os", engine=eng, workload="w1", profile="unsafe",
                         concurrency=100, crash_kind="os", n_lost_acked=5))
    return pd.DataFrame(rows, columns=summary.COLUMNS)


def test_all_summary_charts_render(tmp_path):
    df = synthetic()
    for fn in (report.chart_c2, report.chart_c3, report.chart_c5, report.chart_c6,
               report.chart_c7, report.chart_c8, report.chart_c9, report.chart_c10,
               report.chart_c11, report.chart_c12, report.table_t1, report.table_resources):
        outs = fn(tmp_path, df)
        assert outs, fn.__name__
        assert all(p.exists() and p.stat().st_size > 0 for p in outs)
    t1 = (tmp_path / "tables" / "T1_decision.md").read_text(encoding="utf-8")
    assert "W3 6 GB redo: recovery time" in t1 and "VM stop" in t1
    assert t1.count("\n| ") == 18          # header + 17 rows (no OS-crash relaxed data)


def test_os_crash_runs_excluded_from_process_charts():
    df = synthetic()
    assert (report._w1_random(df).crash_kind == "process").all()


def test_winner():
    assert report.winner(1.0, 2.0, "low") == "PostgreSQL"
    assert report.winner(1.0, 2.0, "high") == "MySQL"
    assert report.winner(1.0, 1.05, "low") == "tie"
    assert report.winner(0.0, 0.0, "low") == "tie"
    assert report.winner(0.0, 3.0, "low") == "PostgreSQL"
    assert report.winner(None, 3.0, "low") == "–"
