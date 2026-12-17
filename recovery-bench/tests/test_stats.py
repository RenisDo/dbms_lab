from bench import stats

LINE = ('\x1b[J\x1b[H{"BlockIO":"1.5MB / 0B","CPUPerc":"153.73%","Container":"rb_pg",'
        '"MemUsage":"4.25GiB / 8GiB","Name":"rb_pg","PIDs":"112"}\x1b[K')


def test_parse_size_mb():
    assert stats.parse_size_mb("1.5MiB") == 1.5
    assert stats.parse_size_mb("2GiB") == 2048
    assert stats.parse_size_mb("0B") == 0
    assert round(stats.parse_size_mb("1000kB"), 3) == round(1e6 / 1024 ** 2, 3)
    assert stats.parse_size_mb("--") is None


def test_parse_docker_line():
    d = stats.parse_docker_line(LINE)
    assert d == {"cpu_pct": 153.73, "mem_mb": 4.25 * 1024, "pids": 112}
    assert stats.parse_docker_line("\x1b[K") is None


def test_peaks_by_phase(tmp_path):
    p = tmp_path / "stats.csv"
    p.write_text("t_ns,phase,src,cpu_pct,mem_mb,pids\n"
                 "1,warmup,db,900,9000,1\n"
                 "2,load,db,100,1000,1\n3,load,db,300,3000,1\n4,load,db,200,2000,1\n"
                 "5,load,client,50,80,9\n6,recovery,db,,0,0\n", encoding="utf-8")
    r = stats.peaks(p, "load")
    assert r["db_cpu_pct_peak"] == 300 and r["db_mem_mb_peak"] == 3000
    assert r["db_cpu_pct_median"] == 200 and r["client_mem_mb_peak"] == 80
    assert stats.peaks(p, None)["db_mem_mb_peak"] == 9000
    assert stats.peaks(tmp_path / "missing.csv") == {}
