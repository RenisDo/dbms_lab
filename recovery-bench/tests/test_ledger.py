import threading
import time

from bench.ledger import LedgerWriter, read_ledger, read_anchor


def test_concurrent_append_and_read(tmp_path):
    w = LedgerWriter(tmp_path / "worker-00.jsonl")

    def f(k):
        for i in range(500):
            w.append({"rid": f"{k}-{i}", "st": "ACKED"})

    ts = [threading.Thread(target=f, args=(k,)) for k in range(8)]
    [t.start() for t in ts]
    [t.join() for t in ts]
    w.close()
    recs = read_ledger(tmp_path)
    assert len(recs) == 4000 and len({r["rid"] for r in recs}) == 4000


def test_flushes_periodically(tmp_path):
    w = LedgerWriter(tmp_path / "a.jsonl", flush_interval=0.05)
    w.append({"rid": "x"})
    time.sleep(0.3)
    assert '"rid": "x"' in (tmp_path / "a.jsonl").read_text()
    w.close()


def test_anchor_line(tmp_path):
    w = LedgerWriter(tmp_path / "a.jsonl")
    w.close()
    a = read_anchor(tmp_path / "a.jsonl")
    assert isinstance(a["perf_ns"], int) and a["utc"].endswith("Z")
    assert read_ledger(tmp_path) == []
