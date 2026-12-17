"""Client-side ledger: the ground truth of what each worker sent and what was ACKed.

One JSONL file per client process. The first line is an anchor pairing the
perf_counter clock (used for every t_* field, in ns) with UTC wall time.
Records are buffered in memory and flushed every `flush_interval` seconds by a
background thread; the controller does not crash, so this is sufficient.
"""
from __future__ import annotations

import json
import threading
import time
from datetime import datetime, timezone
from pathlib import Path


def anchor() -> dict:
    return {"perf_ns": time.perf_counter_ns(),
            "utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")}


class LedgerWriter:
    def __init__(self, path: Path, flush_interval: float = 0.1):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._fh = open(self.path, "a", encoding="utf-8", newline="\n")
        self._fh.write(json.dumps({"_anchor": anchor()}) + "\n")
        self._fh.flush()
        self._buf: list[dict] = []
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._interval = flush_interval
        self._thread = threading.Thread(target=self._loop, name="ledger-flush", daemon=True)
        self._thread.start()

    def append(self, rec: dict) -> None:
        with self._lock:
            self._buf.append(rec)

    def flush(self) -> None:
        with self._lock:
            buf, self._buf = self._buf, []
        if buf:
            self._fh.write("".join(json.dumps(r, default=str) + "\n" for r in buf))
            self._fh.flush()

    def _loop(self) -> None:
        while not self._stop.wait(self._interval):
            self.flush()

    def close(self) -> None:
        self._stop.set()
        self._thread.join()
        self.flush()
        self._fh.close()


def read_anchor(path: Path) -> dict:
    with open(path, encoding="utf-8") as fh:
        return json.loads(fh.readline())["_anchor"]


def read_ledger(directory: Path, pattern: str = "*.jsonl") -> list[dict]:
    out: list[dict] = []
    for f in sorted(Path(directory).glob(pattern)):
        with open(f, encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                rec = json.loads(line)
                if "_anchor" not in rec:
                    out.append(rec)
    return out
