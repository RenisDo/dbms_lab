"""Post-recovery verification: ledger classification + global invariants -> verify.json.

Writing verify.json marks a run as finished (matrix.py resumes on it), so it is always the
last file written by run.py.

W1 classes (spec section 8), one per ledger attempt:
    OK_DURABLE        ACKED and present with item + payment + reservation
    LOST_ACKED        ACKED but absent                          -> durability violation
    INFLIGHT_PRESENT  COMMIT sent, no ACK, present              -> allowed, counted
    INFLIGHT_ABSENT   COMMIT sent, no ACK, absent               -> allowed, counted
    OK_ABSENT         never sent COMMIT (or rolled back), absent
    PHANTOM           never sent COMMIT (or rolled back), present -> atomicity violation
    PARTIAL           order present but item/payment/reservation count != 1 -> atomicity violation
Orders in the DB whose request id is not in the ledger at all are counted as UNKNOWN_IN_DB.
"""
from __future__ import annotations

import json
from collections import Counter

from . import db

OK_DURABLE = "OK_DURABLE"
LOST_ACKED = "LOST_ACKED"
INFLIGHT_PRESENT = "INFLIGHT_PRESENT"
INFLIGHT_ABSENT = "INFLIGHT_ABSENT"
OK_ABSENT = "OK_ABSENT"
PHANTOM = "PHANTOM"
PARTIAL = "PARTIAL"
W1_CLASSES = [OK_DURABLE, LOST_ACKED, INFLIGHT_PRESENT, INFLIGHT_ABSENT, OK_ABSENT, PHANTOM,
              PARTIAL]

REJECTED_LIMIT = 0.01          # spec 5: REJECTED_BUSINESS > 1% of attempts -> INVALID
COMPLETE = (1, 1, 1)           # (items, payments, reservations) of a W1 order

# ledger "st" values that are not per-attempt records
_NON_ATTEMPT = {"CONNECT_FAILED", "PROC_ERROR"}


def classify_attempt(st: str, present: tuple[int, int, int] | None) -> str:
    if present is not None and present != COMPLETE:
        return PARTIAL
    if st == "ACKED":
        return OK_DURABLE if present else LOST_ACKED
    if st == "INFLIGHT":
        return INFLIGHT_PRESENT if present else INFLIGHT_ABSENT
    return PHANTOM if present else OK_ABSENT


def classify_w1(ledger: list[dict], orders: dict[str, tuple[int, int, int]],
                t_kill_ns: int | None) -> dict:
    """Pure function: ledger records + {rid: (items, payments, reservations)} -> summary."""
    attempts: dict[str, dict] = {}
    duplicates = 0
    proc_errors: list[str] = []
    connect_failed = 0
    for r in ledger:
        st = r.get("st")
        if st == "PROC_ERROR":
            proc_errors.append(str(r.get("err")))
            continue
        if st == "CONNECT_FAILED":
            connect_failed += 1
            continue
        rid = r.get("rid")
        if not rid:
            continue
        if rid in attempts:
            duplicates += 1
            continue
        attempts[rid] = r

    classes: Counter = Counter()
    by_phase: dict[str, Counter] = {}
    status_counts: Counter = Counter()
    wrong: list[dict] = []
    lost_ack_to_kill: list[float] = []
    durable_ack_to_kill: list[float] = []
    for rid, r in attempts.items():
        st = r["st"]
        status_counts[st] += 1
        cls = classify_attempt(st, orders.get(rid))
        classes[cls] += 1
        by_phase.setdefault(r.get("phase", "main"), Counter())[cls] += 1
        a2k = None
        if t_kill_ns is not None and r.get("t_ack") is not None:
            a2k = (t_kill_ns - r["t_ack"]) / 1e6
            if cls == LOST_ACKED:
                lost_ack_to_kill.append(a2k)
            elif cls == OK_DURABLE:
                durable_ack_to_kill.append(a2k)
        if cls in (LOST_ACKED, PHANTOM, PARTIAL):
            s2k = (t_kill_ns - r["t_sent"]) / 1e6 if (t_kill_ns and r.get("t_sent")) else None
            wrong.append({"rid": rid, "worker": r.get("w"), "phase": r.get("phase"),
                          "class": cls, "ledger_status": st,
                          "ack_to_kill_ms": a2k, "sent_to_kill_ms": s2k,
                          "inv": r.get("inv"), "coupon": r.get("cp"), "q": r.get("q"),
                          "db_counts": list(orders[rid]) if rid in orders else None})
    # docker kill takes 0.2-0.7 s on Docker Desktop, so the process dies somewhere in
    # [t_kill_req, t_kill_done]. The newest ACK any client received is a tighter lower bound of
    # the real kill instant; the "effective" loss window is measured against it.
    acks = [r["t_ack"] for r in attempts.values() if r["st"] == "ACKED" and r.get("t_ack")]
    t_last_ack = max(acks) if acks else None
    lost_acks = [attempts[w["rid"]]["t_ack"] for w in wrong if w["class"] == LOST_ACKED]
    unknown = sorted(set(orders) - set(attempts))
    n_attempts = len(attempts)
    n_acked = status_counts["ACKED"]
    n_rejected = status_counts["REJECTED_BUSINESS"]
    invalid: list[str] = []
    if n_attempts and n_rejected / n_attempts > REJECTED_LIMIT:
        invalid.append(f"REJECTED_BUSINESS {n_rejected}/{n_attempts} > {REJECTED_LIMIT:.0%}")
    if proc_errors:
        invalid.append(f"{len(proc_errors)} worker process error(s)")
    if connect_failed:
        invalid.append(f"{connect_failed} connection(s) failed")
    wrong.sort(key=lambda x: (x["ack_to_kill_ms"] is None, x["ack_to_kill_ms"] or 0))
    return {
        "classes": {c: classes.get(c, 0) for c in W1_CLASSES},
        "classes_by_phase": {p: {c: v.get(c, 0) for c in W1_CLASSES} for p, v in by_phase.items()},
        "ledger_status": dict(status_counts),
        "n_attempts": n_attempts,
        "n_acked": n_acked,
        "n_inflight": status_counts["INFLIGHT"],
        "n_rejected_business": n_rejected,
        "n_lost_acked": classes[LOST_ACKED],
        "n_phantom": classes[PHANTOM],
        "n_partial": classes[PARTIAL],
        "n_unknown_in_db": len(unknown),
        "unknown_in_db_sample": unknown[:20],
        "lost_ratio": classes[LOST_ACKED] / n_acked if n_acked else 0.0,
        # earliest lost ACK -> kill (spec 5: "cửa sổ thời gian mất")
        "loss_window_ms": max(lost_ack_to_kill) if lost_ack_to_kill else 0.0,
        # newest lost ACK -> kill, and newest surviving ACK -> kill (context for C4)
        "loss_window_eff_ms": (t_last_ack - min(lost_acks)) / 1e6 if lost_acks else 0.0,
        "t_last_ack_ns": t_last_ack,
        "last_ack_to_kill_ms": (t_kill_ns - t_last_ack) / 1e6 if (t_kill_ns and t_last_ack) else None,
        "lost_min_ack_to_kill_ms": min(lost_ack_to_kill) if lost_ack_to_kill else None,
        "durable_min_ack_to_kill_ms": min(durable_ack_to_kill) if durable_ack_to_kill else None,
        "duplicate_records": duplicates,
        "proc_errors": proc_errors[:5],
        "wrong_transactions": wrong,
        "invalid_reasons": invalid,
    }


# ---------------------------------------------------------------- database side

def fetch_w1_orders(engine: str, run_id: str) -> dict[str, tuple[int, int, int]]:
    """client_request_id -> (n_items, n_payments, n_reservations) for this run's orders."""
    conn = db.connect(engine, autocommit=True, read_timeout=600)
    try:
        cur = conn.cursor()
        cur.execute("""
            SELECT o.client_request_id,
                   (SELECT COUNT(*) FROM order_items oi WHERE oi.order_id = o.id),
                   (SELECT COUNT(*) FROM payments p WHERE p.order_id = o.id),
                   (SELECT COUNT(*) FROM order_items oi
                      JOIN inventory_reservations ir ON ir.order_item_id = oi.id
                     WHERE oi.order_id = o.id)
            FROM orders o
            WHERE o.client_request_id LIKE %s
        """, (f"BENCH:{run_id}:%",))
        return {r[0]: (int(r[1]), int(r[2]), int(r[3])) for r in cur.fetchall()}
    finally:
        conn.close()


INVARIANT_SQL = {
    # initial_on_hand - sum(committed reservations) must equal quantity_on_hand (per row)
    "inventory_violations": """
        SELECT COUNT(*) FROM (
            SELECT b.inventory_id
            FROM bench_baseline b
            JOIN product_inventories pi ON pi.id = b.inventory_id
            LEFT JOIN inventory_reservations ir
                   ON ir.product_inventory_id = b.inventory_id AND ir.status = 'committed'
            GROUP BY b.inventory_id, b.initial_on_hand, pi.quantity_on_hand
            HAVING b.initial_on_hand - COALESCE(SUM(ir.quantity), 0) <> pi.quantity_on_hand
        ) v""",
    # used_count must equal initial_used + number of BENCH orders carrying the coupon
    "coupon_violations": """
        SELECT COUNT(*) FROM (
            SELECT cb.coupon_id
            FROM bench_coupon_baseline cb
            JOIN discount_coupons dc ON dc.id = cb.coupon_id
            LEFT JOIN orders o ON o.coupon_id = cb.coupon_id
                              AND o.client_request_id LIKE 'BENCH:%'
            GROUP BY cb.coupon_id, cb.initial_used, dc.used_count
            HAVING cb.initial_used + COUNT(o.id) <> dc.used_count
        ) v""",
    # every BENCH order has exactly one payment
    "payment_violations": """
        SELECT COUNT(*) FROM (
            SELECT o.id
            FROM orders o LEFT JOIN payments p ON p.order_id = o.id
            WHERE o.client_request_id LIKE 'BENCH:%'
            GROUP BY o.id
            HAVING COUNT(p.id) <> 1
        ) v""",
}


def fetch_invariants(engine: str) -> dict[str, int]:
    conn = db.connect(engine, autocommit=True, read_timeout=600)
    try:
        cur = conn.cursor()
        out = {}
        for name, sql in INVARIANT_SQL.items():
            cur.execute(sql)
            out[name] = int(cur.fetchone()[0])
        return out
    finally:
        conn.close()


def verify_w1(engine: str, run_id: str, ledger: list[dict], t_kill_ns: int | None) -> dict:
    res = classify_w1(ledger, fetch_w1_orders(engine, run_id), t_kill_ns)
    inv = fetch_invariants(engine)
    res["invariants"] = inv
    res["invariant_violations"] = sum(inv.values())
    return res


# ---------------------------------------------------------------- W2 (bulk / undo)

def classify_w2(ledger: list[dict], tagged_rows: dict[str, int]) -> dict:
    """ledger: one record per W2 worker {tag, n_rows, st: ACKED | OPEN | ...};
    tagged_rows: tag -> number of rows in bench_stock still carrying that tag after recovery.
    Committed transactions must keep all n_rows, uncommitted ones none (atomicity)."""
    workers = [r for r in ledger if r.get("kind") == "w2"]
    committed_ok = committed_bad = open_ok = open_bad = 0
    bad: list[dict] = []
    for r in workers:
        n = tagged_rows.get(r["tag"], 0)
        if r["st"] == "ACKED":
            if n == r["n_rows"]:
                committed_ok += 1
            else:
                committed_bad += 1
                bad.append({"tag": r["tag"], "st": r["st"], "expected": r["n_rows"], "found": n})
        else:
            if n == 0:
                open_ok += 1
            else:
                open_bad += 1
                bad.append({"tag": r["tag"], "st": r["st"], "expected": 0, "found": n})
    invalid = []
    errors = [r for r in workers if r["st"] not in ("ACKED", "OPEN")]
    if errors:
        invalid.append(f"{len(errors)} W2 worker(s) did not reach the barrier: "
                       f"{sorted({str(r.get('err'))[:80] for r in errors})}")
    return {
        "n_workers": len(workers),
        "committed_ok": committed_ok, "committed_violations": committed_bad,
        "uncommitted_ok": open_ok, "uncommitted_violations": open_bad,
        "atomicity_violations": committed_bad + open_bad,
        "wrong_ranges": bad,
        "invalid_reasons": invalid,
    }


def fetch_w2_tagged(engine: str, run_id: str) -> dict[str, int]:
    conn = db.connect(engine, autocommit=True, read_timeout=600)
    try:
        cur = conn.cursor()
        cur.execute("SELECT updated_by, COUNT(*) FROM bench_stock WHERE updated_by LIKE %s"
                    " GROUP BY updated_by", (f"BENCH:{run_id}:%",))
        return {r[0]: int(r[1]) for r in cur.fetchall()}
    finally:
        conn.close()


def verify_w2(engine: str, run_id: str, ledger: list[dict]) -> dict:
    return classify_w2(ledger, fetch_w2_tagged(engine, run_id))


def write(path, result: dict) -> None:
    path.write_text(json.dumps(result, indent=2, default=str), encoding="utf-8")
