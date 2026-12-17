from bench import verify as v

KILL = 10_000_000_000  # t_kill on the perf_counter clock (ns)


def rec(rid, st, t_ack=None, t_sent=None, phase="main"):
    return {"rid": rid, "w": "00-001", "phase": phase, "st": st, "t_begin": 0,
            "t_sent": t_sent, "t_ack": t_ack, "inv": 1, "cp": 2, "q": 1}


def test_classify_attempt_table():
    full, part = (1, 1, 1), (1, 0, 1)
    assert v.classify_attempt("ACKED", full) == v.OK_DURABLE
    assert v.classify_attempt("ACKED", None) == v.LOST_ACKED
    assert v.classify_attempt("INFLIGHT", full) == v.INFLIGHT_PRESENT
    assert v.classify_attempt("INFLIGHT", None) == v.INFLIGHT_ABSENT
    for st in ("FAILED_PRE_COMMIT", "ABORTED_RETRY", "REJECTED_BUSINESS", "ERROR"):
        assert v.classify_attempt(st, None) == v.OK_ABSENT
        assert v.classify_attempt(st, full) == v.PHANTOM
    assert v.classify_attempt("ACKED", part) == v.PARTIAL
    assert v.classify_attempt("FAILED_PRE_COMMIT", part) == v.PARTIAL


def test_classify_w1_counts_and_loss_window():
    ledger = [
        {"_comment": "anchor-like records without rid are ignored"},
        rec("a", "ACKED", t_ack=KILL - 5_000_000_000, t_sent=1),   # durable, 5 s before kill
        rec("b", "ACKED", t_ack=KILL - 300_000_000, t_sent=1),     # lost, 300 ms before kill
        rec("c", "ACKED", t_ack=KILL - 100_000_000, t_sent=1),     # lost, 100 ms before kill
        rec("d", "INFLIGHT", t_sent=KILL - 1_000_000),
        rec("e", "INFLIGHT", t_sent=KILL - 1_000_000),
        rec("f", "FAILED_PRE_COMMIT"),
        rec("g", "ABORTED_RETRY"),                                 # phantom
        rec("h", "ACKED", t_ack=1, phase="warmup"),                # partial
        rec("a", "ACKED", t_ack=1),                                # duplicate record
        {"st": "CONNECT_FAILED", "w": "00-002"},
    ]
    orders = {"a": (1, 1, 1), "d": (1, 1, 1), "g": (1, 1, 1), "h": (1, 0, 1), "zz": (1, 1, 1)}
    r = v.classify_w1(ledger, orders, KILL)
    assert r["classes"] == {v.OK_DURABLE: 1, v.LOST_ACKED: 2, v.INFLIGHT_PRESENT: 1,
                            v.INFLIGHT_ABSENT: 1, v.OK_ABSENT: 1, v.PHANTOM: 1, v.PARTIAL: 1}
    assert r["n_attempts"] == 8 and r["n_acked"] == 4 and r["n_inflight"] == 2
    assert r["n_lost_acked"] == 2 and r["lost_ratio"] == 0.5
    assert r["loss_window_ms"] == 300.0
    assert r["lost_min_ack_to_kill_ms"] == 100.0
    # newest ACK of all is "c" (100 ms before kill); earliest lost is "b" (300 ms)
    assert r["loss_window_eff_ms"] == 200.0 and r["last_ack_to_kill_ms"] == 100.0
    assert r["durable_min_ack_to_kill_ms"] == 5000.0
    assert r["n_unknown_in_db"] == 1 and r["duplicate_records"] == 1
    assert r["classes_by_phase"]["warmup"][v.PARTIAL] == 1
    wrong = {w["rid"]: w["class"] for w in r["wrong_transactions"]}
    assert wrong == {"b": v.LOST_ACKED, "c": v.LOST_ACKED, "g": v.PHANTOM, "h": v.PARTIAL}
    # sorted: newest ack first (smallest ack_to_kill)
    assert r["wrong_transactions"][0]["rid"] == "c"
    assert any("connection" in x for x in r["invalid_reasons"])


def test_classify_w1_rejected_over_one_percent_is_invalid():
    ledger = [rec(f"ok{i}", "ACKED", t_ack=1) for i in range(98)]
    ledger += [rec("r1", "REJECTED_BUSINESS"), rec("r2", "REJECTED_BUSINESS")]
    orders = {f"ok{i}": (1, 1, 1) for i in range(98)}
    assert v.classify_w1(ledger, orders, KILL)["invalid_reasons"]           # 2 % > 1 %
    ok = v.classify_w1(ledger[:-1], orders, KILL)                            # 1/99 ~ 1.01 %
    assert ok["invalid_reasons"]
    ledger2 = [rec(f"ok{i}", "ACKED", t_ack=1) for i in range(199)] + [rec("r", "REJECTED_BUSINESS")]
    assert not v.classify_w1(ledger2, {f"ok{i}": (1, 1, 1) for i in range(199)},
                             KILL)["invalid_reasons"]                        # 0.5 %


def test_classify_w2_atomicity():
    ledger = [
        {"kind": "w2", "tag": "T0", "n_rows": 1000, "st": "ACKED"},
        {"kind": "w2", "tag": "T1", "n_rows": 1000, "st": "OPEN"},
        {"kind": "w2", "tag": "T2", "n_rows": 1000, "st": "OPEN"},
        {"kind": "w2", "tag": "T3", "n_rows": 1000, "st": "ACKED"},
    ]
    r = v.classify_w2(ledger, {"T0": 1000, "T2": 5, "T3": 999})
    assert r["committed_ok"] == 1 and r["uncommitted_ok"] == 1
    assert r["atomicity_violations"] == 2
    assert {b["tag"] for b in r["wrong_ranges"]} == {"T2", "T3"}
    assert not r["invalid_reasons"]
    r2 = v.classify_w2(ledger + [{"kind": "w2", "tag": "T4", "n_rows": 1, "st": "ERROR",
                                  "err": "boom"}], {})
    assert r2["invalid_reasons"]
