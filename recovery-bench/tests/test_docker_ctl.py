import subprocess

from bench.docker_ctl import DockerCtl


class Rec:
    def __init__(self, stdout=b"2026-12-17T00:00:00.1Z\n"):
        self.calls = []
        self.stdout = stdout

    def __call__(self, args, **kw):
        self.calls.append((args, kw))
        return subprocess.CompletedProcess(args, 0, self.stdout, b"")


def test_up_passes_args_via_env():
    r = Rec()
    DockerCtl(runner=r).up("pg", ["postgres", "-c", "fsync=on"])
    args, kw = r.calls[-1]
    assert args[:2] == ["docker", "compose"] and args[-1] == "pg"
    assert "--force-recreate" in args
    assert kw["env"]["RB_PG_ARGS"] == "postgres -c fsync=on"


def test_kill_uses_sigkill_and_returns_times():
    r = Rec()
    t0, t1 = DockerCtl(runner=r).kill("mysql")
    assert r.calls[-1][0] == ["docker", "kill", "-s", "KILL", "rb_mysql"]
    assert t1 >= t0


def test_untar_uses_alpine_and_golden_volume():
    r = Rec()
    DockerCtl(runner=r).untar_volume("pg.tar", "rb_pg_data")
    a = r.calls[-1][0]
    assert "rb_golden:/g:ro" in a and "rb_pg_data:/d" in a
    assert a[-4:] == ["-xpf", "/g/pg.tar", "-C", "/d"]


def test_logs_since_start_uses_started_at():
    r = Rec()
    DockerCtl(runner=r).logs_since_start("pg")
    inspect, logs = r.calls[-2][0], r.calls[-1][0]
    assert inspect[:2] == ["docker", "inspect"]
    assert logs[:3] == ["docker", "logs", "--timestamps"]
    assert "--since" in logs and "2026-12-17T00:00:00.1Z" in logs


def test_exec_sql_pg_uses_psql_tuples_only():
    r = Rec(stdout=b"5\n")
    out = DockerCtl(runner=r).exec_sql("pg", "SELECT 5")
    a, kw = r.calls[-1]
    assert a[:4] == ["docker", "exec", "-i", "rb_pg"] and "-At" in a
    assert kw["input"] == b"SELECT 5" and out == "5\n"
