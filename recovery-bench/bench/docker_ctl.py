"""Thin wrapper over the Docker CLI: lifecycle, crash, volumes, logs, SQL exec."""
from __future__ import annotations

import os
import subprocess
import time
from pathlib import Path
from typing import Callable

from . import config, paths

ALPINE_IMAGE = "alpine:3.20@sha256:d9e853e87e55526f6b2917df91a2115c36dd7c696a35be12163d44e6e2a4b6bc"

Runner = Callable[..., subprocess.CompletedProcess]


class DockerError(RuntimeError):
    pass


def subprocess_runner(args: list[str], *, input: bytes | None = None,
                      env: dict | None = None, check: bool = True,
                      timeout: float | None = None) -> subprocess.CompletedProcess:
    full_env = {**os.environ, **env} if env else None
    cp = subprocess.run(args, input=input, env=full_env, capture_output=True, timeout=timeout)
    if check and cp.returncode != 0:
        raise DockerError(f"{' '.join(args[:6])}... failed ({cp.returncode}): "
                          f"{cp.stderr.decode(errors='replace')[-2000:]}")
    return cp


class DockerCtl:
    def __init__(self, runner: Runner = subprocess_runner, project: str = "rb"):
        self.run = runner
        self.project = project

    # ---------- lifecycle ----------
    def _compose(self, *args: str) -> list[str]:
        return ["docker", "compose", "-p", self.project, "-f", str(paths.COMPOSE_FILE), *args]

    def up(self, engine: str, args: list[str]) -> None:
        e = config.engine(engine)
        var = "RB_PG_ARGS" if e.name == "pg" else "RB_MY_ARGS"
        self.run(self._compose("up", "-d", "--force-recreate", "--no-deps", e.service),
                 env={var: " ".join(args)}, timeout=300)

    def kill(self, engine: str) -> tuple[int, int]:
        """SIGKILL the server. Returns (t_req_ns, t_done_ns) on the perf_counter clock."""
        e = config.engine(engine)
        t_req = time.perf_counter_ns()
        self.run(["docker", "kill", "-s", "KILL", e.container], timeout=60)
        return t_req, time.perf_counter_ns()

    def os_crash(self) -> tuple[int, int]:
        """Stop the whole WSL2 VM (Docker Desktop's Linux kernel) with `wsl --shutdown`.

        Measured on Docker Desktop 4.89: the guest kernel shuts down in an orderly way (~3 s)
        and flushes its page cache, so unsynced file writes SURVIVE - this is a "VM stop" tier,
        not a power loss. Returns (t_req_ns, t_done_ns)."""
        t_req = time.perf_counter_ns()
        self.run(["wsl", "--shutdown"], timeout=180)
        return t_req, time.perf_counter_ns()

    def docker_alive(self, timeout: float = 5) -> bool:
        try:
            return self.run(["docker", "info", "--format", "{{.ServerVersion}}"], check=False,
                            timeout=timeout).returncode == 0
        except subprocess.TimeoutExpired:
            return False

    def wait_docker(self, timeout: float = 900, nudge_after: float = 20) -> float:
        """Wait until the Docker engine answers again; issue `docker desktop start` once if it
        has not come back after nudge_after s. Returns seconds waited."""
        t0 = time.perf_counter()
        nudged = False
        while time.perf_counter() - t0 < timeout:
            if self.docker_alive():
                return time.perf_counter() - t0
            if not nudged and time.perf_counter() - t0 > nudge_after:
                nudged = True
                try:
                    self.run(["docker", "desktop", "start"], check=False, timeout=600)
                except subprocess.TimeoutExpired:
                    pass
                continue
            time.sleep(1)
        raise DockerError(f"Docker engine not back after {timeout:.0f} s")

    def start(self, engine: str) -> int:
        self.run(["docker", "start", config.engine(engine).container], timeout=120)
        return time.perf_counter_ns()

    def stop(self, engine: str, timeout_s: int = 120) -> None:
        self.run(["docker", "stop", "-t", str(timeout_s), config.engine(engine).container],
                 timeout=timeout_s + 60)

    def rm(self, engine: str) -> None:
        self.run(["docker", "rm", "-f", config.engine(engine).container], check=False, timeout=120)

    def rm_all(self) -> None:
        for e in config.ENGINES:
            self.rm(e)

    def inspect(self, engine: str, fmt: str) -> str:
        cp = self.run(["docker", "inspect", "-f", fmt, config.engine(engine).container], timeout=30)
        return cp.stdout.decode().strip()

    def is_running(self, engine: str) -> bool:
        cp = self.run(["docker", "inspect", "-f", "{{.State.Running}}",
                       config.engine(engine).container], check=False, timeout=30)
        return cp.returncode == 0 and cp.stdout.decode().strip() == "true"

    def started_at(self, engine: str) -> str:
        return self.inspect(engine, "{{.State.StartedAt}}")

    def image_id(self, engine: str) -> str:
        return self.inspect(engine, "{{.Image}}")

    # ---------- volumes / snapshot ----------
    def volume_exists(self, name: str) -> bool:
        return self.run(["docker", "volume", "inspect", name], check=False, timeout=30).returncode == 0

    def volume_create(self, name: str) -> None:
        self.run(["docker", "volume", "create", name], timeout=30)

    def volume_recreate(self, name: str) -> None:
        self.run(["docker", "volume", "rm", "-f", name], check=False, timeout=60)
        self.volume_create(name)

    def _alpine(self, *mounts_and_cmd: str) -> list[str]:
        return ["docker", "run", "--rm", *mounts_and_cmd]

    def tar_volume(self, src_volume: str, golden_tar: str) -> None:
        if not self.volume_exists(config.GOLDEN_VOLUME):
            self.volume_create(config.GOLDEN_VOLUME)
        self.run(self._alpine("-v", f"{src_volume}:/d:ro", "-v", f"{config.GOLDEN_VOLUME}:/g",
                              ALPINE_IMAGE, "tar", "-cf", f"/g/{golden_tar}", "-C", "/d", "."),
                 timeout=1800)

    def untar_volume(self, golden_tar: str, dst_volume: str) -> None:
        self.run(self._alpine("-v", f"{config.GOLDEN_VOLUME}:/g:ro", "-v", f"{dst_volume}:/d",
                              ALPINE_IMAGE, "tar", "-xpf", f"/g/{golden_tar}", "-C", "/d"),
                 timeout=1800)

    def golden_exists(self, golden_tar: str) -> bool:
        if not self.volume_exists(config.GOLDEN_VOLUME):
            return False
        cp = self.run(self._alpine("-v", f"{config.GOLDEN_VOLUME}:/g:ro", ALPINE_IMAGE,
                                   "test", "-s", f"/g/{golden_tar}"), check=False, timeout=120)
        return cp.returncode == 0

    # ---------- logs ----------
    def logs_since_start(self, engine: str) -> str:
        """Server log since the container's most recent start (daemon clock)."""
        since = self.started_at(engine)
        cp = self.run(["docker", "logs", "--timestamps", "--since", since,
                       config.engine(engine).container], timeout=120)
        # mysqld and postgres log to stderr; docker logs replays both streams.
        return cp.stdout.decode(errors="replace") + cp.stderr.decode(errors="replace")

    # ---------- SQL via the in-container client ----------
    def _client(self, engine: str) -> list[str]:
        e = config.engine(engine)
        if e.name == "pg":
            return ["docker", "exec", "-i", e.container, "psql", "-q", "-X", "-v", "ON_ERROR_STOP=1",
                    "-U", e.user, "-d", e.database, "-At"]
        return ["docker", "exec", "-i", "-e", f"MYSQL_PWD={e.password}", e.container,
                "mysql", "-u", e.user, "-N", "-B", e.database]

    def exec_sql(self, engine: str, sql: str, timeout: float = 600) -> str:
        cp = self.run(self._client(engine), input=sql.encode("utf-8"), timeout=timeout)
        return cp.stdout.decode(errors="replace")

    def exec_sql_file(self, engine: str, path: Path, timeout: float = 3600) -> str:
        return self.exec_sql(engine, Path(path).read_text(encoding="utf-8"), timeout=timeout)
