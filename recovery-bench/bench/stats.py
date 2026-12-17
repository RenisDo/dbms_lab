"""Resource sampling during a run -> runs/<run_id>/stats.csv (spec sections 9 and 11).

Two background samplers write one CSV (columns COLUMNS):
  src=db      `docker stats --format "{{json .}}" <container>` in streaming mode. The stream
              survives the SIGKILL + docker start (a dead container reports 0 B), so one
              subprocess covers the whole run. mem_mb is Docker's figure (cgroup usage minus
              inactive page cache), i.e. what counts against mem_limit.
  src=client  psutil over the controller process and all its children (worker processes):
              summed CPU % (100 = one core) and summed RSS.

Every row carries the run phase set by the controller (setup/warmup/load/recovery/verify), so
peaks can be taken over the load phase only.
"""
from __future__ import annotations

import csv
import json
import os
import re
import subprocess
import threading
import time
from pathlib import Path

import psutil

COLUMNS = ["t_ns", "phase", "src", "cpu_pct", "mem_mb", "pids"]
CLIENT_CPU_WARN_PCT = 70.0     # % of the host's total CPU (all cores)

_JSON = re.compile(r"\{.*\}")
_UNITS = {"b": 1, "kib": 1024, "mib": 1024 ** 2, "gib": 1024 ** 3, "tib": 1024 ** 4,
          "kb": 1000, "mb": 1000 ** 2, "gb": 1000 ** 3, "tb": 1000 ** 4}
_SIZE = re.compile(r"^\s*([0-9.]+)\s*([A-Za-z]+)\s*$")


def parse_size_mb(text: str) -> float | None:
    """'1.289MiB' -> 1.289; '0B' -> 0.0; '--' -> None."""
    m = _SIZE.match(text or "")
    if not m or m.group(2).lower() not in _UNITS:
        return None
    return float(m.group(1)) * _UNITS[m.group(2).lower()] / 1024 ** 2


def parse_docker_line(line: str) -> dict | None:
    """One line of `docker stats --format "{{json .}}"` (may carry ANSI clear codes)."""
    m = _JSON.search(line)
    if not m:
        return None
    try:
        d = json.loads(m.group(0))
    except json.JSONDecodeError:
        return None
    try:
        cpu = float(str(d.get("CPUPerc", "")).rstrip("%"))
    except ValueError:
        cpu = None
    mem = parse_size_mb(str(d.get("MemUsage", "")).split("/")[0])
    try:
        pids = int(d.get("PIDs"))
    except (TypeError, ValueError):
        pids = None
    return {"cpu_pct": cpu, "mem_mb": mem, "pids": pids}


class Sampler:
    def __init__(self, container: str, out: Path, interval: float = 1.0):
        self.container, self.out, self.interval = container, Path(out), interval
        self.phase = "setup"
        self._stop = threading.Event()
        self._lock = threading.Lock()
        self._fh = None
        self._w = None
        self._proc: subprocess.Popen | None = None
        self._threads: list[threading.Thread] = []
        self.client_cpu_peak = 0.0
        self.client_rss_peak = 0.0
        self.client_cpu_peak_load = 0.0
        self.client_rss_peak_load = 0.0
        self.n_cpu = psutil.cpu_count() or 1
        self.db_rows = 0
        self.client_load_samples = 0

    # ---------- lifecycle ----------
    def start(self) -> "Sampler":
        self.out.parent.mkdir(parents=True, exist_ok=True)
        self._fh = open(self.out, "w", encoding="utf-8", newline="")
        self._w = csv.writer(self._fh)
        self._w.writerow(COLUMNS)
        for target, name in ((self._db_main, "stats-db"), (self._client_main, "stats-client")):
            t = threading.Thread(target=target, name=name, daemon=True)
            t.start()
            self._threads.append(t)
        return self

    def set_phase(self, phase: str) -> None:
        self.phase = phase

    def stop(self) -> dict:
        self._stop.set()
        if self._proc and self._proc.poll() is None:
            self._proc.kill()
        for t in self._threads:
            t.join(10)
        with self._lock:
            if self._fh:
                self._fh.close()
                self._fh = None
        return self.client_summary()

    def __enter__(self):
        return self.start()

    def __exit__(self, *exc):
        self.stop()

    def client_summary(self) -> dict:
        cores_pct = 100.0 * self.n_cpu
        has_load = self.client_load_samples > 0   # load phases < 1 s (W2 on PG) have none
        share = self.client_cpu_peak_load / cores_pct * 100 if has_load else None
        return {"cpu_pct_peak": round(self.client_cpu_peak, 1),
                "rss_mb_peak": round(self.client_rss_peak, 1),
                "cpu_pct_peak_load": round(self.client_cpu_peak_load, 1) if has_load else None,
                "rss_mb_peak_load": round(self.client_rss_peak_load, 1) if has_load else None,
                "load_samples": self.client_load_samples, "host_cpus": self.n_cpu,
                "cpu_host_share_peak_load": round(share, 1) if has_load else None,
                "warn_cpu_saturated": bool(has_load and share > CLIENT_CPU_WARN_PCT)}

    def _row(self, src: str, cpu, mem, pids) -> None:
        with self._lock:
            if self._w:
                self._w.writerow([time.perf_counter_ns(), self.phase, src,
                                  "" if cpu is None else round(cpu, 2),
                                  "" if mem is None else round(mem, 2),
                                  "" if pids is None else pids])
                self._fh.flush()

    # ---------- DB container ----------
    def _db_main(self) -> None:
        while not self._stop.is_set():
            try:
                self._proc = subprocess.Popen(
                    ["docker", "stats", "--format", "{{json .}}", self.container],
                    stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True,
                    encoding="utf-8", errors="replace")
            except OSError:
                return
            last = 0.0
            for line in self._proc.stdout:
                if self._stop.is_set():
                    break
                d = parse_docker_line(line)
                if d is None:
                    continue
                now = time.perf_counter()
                if now - last < self.interval * 0.8:   # the stream repeats each sample
                    continue
                last = now
                self._row("db", d["cpu_pct"], d["mem_mb"], d["pids"])
                self.db_rows += 1
            self._proc.wait()
            if not self._stop.is_set():
                self._stop.wait(1.0)   # docker stats exited (container removed): retry

    # ---------- client processes ----------
    def _client_main(self) -> None:
        me = psutil.Process(os.getpid())
        procs: dict[int, psutil.Process] = {}
        while not self._stop.wait(self.interval):
            try:
                current = [me] + me.children(recursive=True)
            except psutil.Error:
                continue
            cpu = rss = 0.0
            alive = set()
            for p in current:
                try:
                    q = procs.get(p.pid)
                    if q is None:            # first sight: prime cpu_percent
                        procs[p.pid] = q = p
                        q.cpu_percent(None)
                        rss += q.memory_info().rss
                        alive.add(p.pid)
                        continue
                    cpu += q.cpu_percent(None)
                    rss += q.memory_info().rss
                    alive.add(p.pid)
                except psutil.Error:
                    continue
            for pid in list(procs):
                if pid not in alive:
                    del procs[pid]
            rss_mb = rss / 1024 ** 2
            self.client_cpu_peak = max(self.client_cpu_peak, cpu)
            self.client_rss_peak = max(self.client_rss_peak, rss_mb)
            if self.phase == "load":
                self.client_load_samples += 1
                self.client_cpu_peak_load = max(self.client_cpu_peak_load, cpu)
                self.client_rss_peak_load = max(self.client_rss_peak_load, rss_mb)
            self._row("client", cpu, rss_mb, len(alive))


def peaks(path: Path, phase: str | None = "load") -> dict:
    """Peak/median per src over rows of the given phase (None = all rows)."""
    out: dict = {}
    if not Path(path).exists():
        return out
    vals: dict[str, dict[str, list[float]]] = {}
    with open(path, encoding="utf-8") as fh:
        for r in csv.DictReader(fh):
            if phase is not None and r.get("phase") != phase:
                continue
            d = vals.setdefault(r.get("src", "db"), {"cpu_pct": [], "mem_mb": []})
            for k in ("cpu_pct", "mem_mb"):
                try:
                    d[k].append(float(r[k]))
                except (KeyError, TypeError, ValueError):
                    pass
    for src, d in vals.items():
        for k, xs in d.items():
            if xs:
                xs.sort()
                out[f"{src}_{k}_peak"] = xs[-1]
                out[f"{src}_{k}_median"] = xs[len(xs) // 2]
    return out
