"""Day-1 sanity check of a run: ledger vs database. Full classification lives in verify.py (day 2)."""
from __future__ import annotations

from . import db


def fetch_bench_orders(engine: str, run_id: str) -> dict[str, tuple[int, int, int]]:
    """client_request_id -> (n_items, n_payments, n_reservations) for this run's orders."""
    conn = db.connect(engine, autocommit=True, read_timeout=300)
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


def inventory_violations(engine: str) -> int:
    conn = db.connect(engine, autocommit=True, read_timeout=300)
    try:
        cur = conn.cursor()
        cur.execute("""
            SELECT COUNT(*) FROM (
                SELECT b.inventory_id
                FROM bench_baseline b
                JOIN product_inventories pi ON pi.id = b.inventory_id
                LEFT JOIN inventory_reservations ir ON ir.product_inventory_id = b.inventory_id
                GROUP BY b.inventory_id, b.initial_on_hand, pi.quantity_on_hand
                HAVING b.initial_on_hand - COALESCE(SUM(ir.quantity), 0) <> pi.quantity_on_hand
            ) v
        """)
        return int(cur.fetchone()[0])
    finally:
        conn.close()


def basic_check(engine: str, run_id: str, ledger: list[dict]) -> dict:
    orders = fetch_bench_orders(engine, run_id)
    tx = [r for r in ledger if r.get("rid")]
    acked = {r["rid"] for r in tx if r["st"] == "ACKED"}
    sent_not_acked = {r["rid"] for r in tx if r["st"] == "INFLIGHT"}
    present = set(orders)
    by_status: dict[str, int] = {}
    for r in ledger:
        by_status[r.get("st", "?")] = by_status.get(r.get("st", "?"), 0) + 1
    return {
        "ledger_by_status": by_status,
        "acked_ledger": len(acked),
        "bench_orders_in_db": len(present),
        "acked_missing": len(acked - present),
        "inflight_present": len(sent_not_acked & present),
        "present_not_acked_or_inflight": len(present - acked - sent_not_acked),
        "partial_orders": sum(1 for v in orders.values() if v != (1, 1, 1)),
        "inventory_invariant_violations": inventory_violations(engine),
        "unknown_in_db": len(present - {r["rid"] for r in tx}),
    }
