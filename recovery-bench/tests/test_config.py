from bench import config


def test_split_concurrency_matches_spec():
    assert config.split_concurrency(50) == [25, 25]
    assert config.split_concurrency(100) == [25] * 4
    s = config.split_concurrency(500)
    assert len(s) == 8 and sum(s) == 500 and max(s) == 63
    assert config.split_concurrency(1000) == [125] * 8
    assert config.split_concurrency(4) == [4]


def test_run_id_and_seed_deterministic():
    rid = config.make_run_id("pg", "w1", "relaxed", "c500", 3)
    assert rid == "pg-w1-relaxed-c500-r3"
    assert config.run_seed(rid) == config.run_seed(rid)
    assert config.run_seed(rid) != config.run_seed("my-w1-relaxed-c500-r3")
    d = config.crash_delay_s(rid)
    assert 10.0 <= d <= 40.0
    assert d == config.crash_delay_s(rid)


def test_server_args_profiles():
    pg = config.server_args("pg", "durable")
    assert pg[0] == "postgres" and "shared_buffers=4GB" in pg and "synchronous_commit=on" in pg
    pg_unsafe = config.server_args("pg", "unsafe")
    assert "fsync=off" in pg_unsafe and "full_page_writes=off" in pg_unsafe
    my = config.server_args("mysql", "relaxed")
    assert my[0] == "mysqld" and "--innodb-flush-log-at-trx-commit=2" in my
    assert "--innodb-buffer-pool-size=4G" in my and "--max-connections=1100" in my
    over = config.server_args("pg", "durable", {"max_wal_size": "16GB"})
    assert "max_wal_size=16GB" in over


def test_no_spaces_in_args():  # compose splits `command:` on whitespace
    for p in config.PROFILES:
        for e in config.ENGINES:
            assert all(" " not in a for a in config.server_args(e, p))


def test_engine_aliases():
    assert config.engine("postgres").name == "pg"
    assert config.engine("my").name == "mysql"
