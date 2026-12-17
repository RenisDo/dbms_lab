"""W1 - small checkout transactions at high TPS (durability workload).

One transaction (lock order inventory -> coupon, fixed for every worker):
    SELECT inventory FOR UPDATE -> SELECT coupon FOR UPDATE -> INSERT orders -> INSERT order_items
    -> INSERT inventory_reservations -> UPDATE inventory -> UPDATE coupon -> INSERT payments -> COMMIT
"""
from __future__ import annotations

import random
import time
from dataclasses import dataclass
from decimal import ROUND_HALF_UP, Decimal

from .. import db

CENT = Decimal("0.01")
TAX_RATE = Decimal("0.08")
COUPON_DISCOUNT = Decimal("10")
MAX_RETRIES = 3
N_BENCH_COUPONS = 9999   # BENCH0001..BENCH9999 (code is varchar(9)); see sql/*/bench_setup.sql

# Ledger statuses
ACKED = "ACKED"
INFLIGHT = "INFLIGHT"                    # COMMIT sent, connection died before ACK
FAILED_PRE_COMMIT = "FAILED_PRE_COMMIT"  # connection died before COMMIT was sent
ABORTED_RETRY = "ABORTED_RETRY"          # deadlock / serialization; rolled back, retried
REJECTED_BUSINESS = "REJECTED_BUSINESS"  # out of stock / coupon exhausted
ERROR = "ERROR"                          # any other server error; rolled back


class ConnectionLost(Exception):
    """Raised after the ledger record of the interrupted attempt has been emitted."""


def compute_amounts(price: Decimal, q: int, shipping: Decimal) -> dict:
    subtotal = (price * q).quantize(CENT)
    discount = min(COUPON_DISCOUNT, subtotal.to_integral_value(rounding="ROUND_FLOOR"))
    tax = ((subtotal - discount) * TAX_RATE).quantize(CENT, rounding=ROUND_HALF_UP)
    total = subtotal - discount + tax + shipping
    return {"subtotal": subtotal, "discount": int(discount), "tax": tax, "total": total}


def tx_reference(proc: int, thread: int, seq: int) -> str:
    return f"{proc:02d}{thread:03d}{seq:011d}"


def request_id(run_id: str, proc: int, thread: int, seq: int) -> str:
    return f"BENCH:{run_id}:{proc:02d}-{thread:03d}:{seq}"


def select_pool(ids: list, k: int | None, seed: int, salt: str) -> list:
    """All ids (k=None/0) or a deterministic sorted subset of k ids. `salt` keeps the
    inventory and coupon subsets independent for the same run seed."""
    if not k or k >= len(ids):
        return list(ids)
    return sorted(random.Random(f"{seed}:{salt}").sample(list(ids), k))


@dataclass
class W1Context:
    inventory: list[tuple[int, int]]      # (inventory_id, product_id)
    price: dict[int, Decimal]
    coupons: list[int]
    addresses: list[tuple[int, int]]      # (user_id, address_id)
    shipping_method_id: int
    shipping_cost: Decimal
    paid_status_id: int
    payment_method_id: int

    @classmethod
    def load(cls, conn, hot_set: int | None = None, seed: int = 0,
             coupon_pool: int | None = None) -> "W1Context":
        cur = conn.cursor()

        def q(sql):
            cur.execute(sql)
            return cur.fetchall()

        inventory = [(int(a), int(b)) for a, b in q(
            "SELECT id, product_id FROM product_inventories ORDER BY id")]
        inventory = select_pool(inventory, hot_set, seed, "inventory")
        all_coupons = [int(r[0]) for r in q(
            "SELECT id FROM discount_coupons WHERE code LIKE 'BENCH%' ORDER BY id")]
        if len(all_coupons) != N_BENCH_COUPONS:
            raise RuntimeError(f"expected {N_BENCH_COUPONS} BENCH coupons, found "
                               f"{len(all_coupons)}: rebuild the golden snapshot "
                               f"(python -m bench.snapshot build --engine all)")
        ctx = cls(
            inventory=inventory,
            price={int(a): Decimal(str(b)) for a, b in q("SELECT id, price FROM products")},
            coupons=select_pool(all_coupons, coupon_pool, seed, "coupon"),
            addresses=[(int(a), int(b)) for a, b in q(
                "SELECT user_id, id FROM addresses ORDER BY id")],
            shipping_method_id=1,
            shipping_cost=Decimal(str(q("SELECT base_cost FROM shipping_methods WHERE id = 1")[0][0])),
            paid_status_id=int(q("SELECT id FROM order_statuses WHERE status_name = 'paid'")[0][0]),
            payment_method_id=int(q(
                "SELECT id FROM payment_methods WHERE name = 'credit_card'")[0][0]),
        )
        cur.close()
        conn.rollback()
        return ctx


class ThreadState:
    """Per-thread mutable state shared with the worker harness."""

    def __init__(self, run_id: str, proc: int, thread: int, phase: str, rng: random.Random, emit):
        self.run_id, self.proc, self.thread, self.phase = run_id, proc, thread, phase
        self.rng = rng
        self.emit = emit
        self.seq = 0
        self.current: dict | None = None   # in-progress record, recovered by harness on timeout

    @property
    def worker(self) -> str:
        return f"{self.proc:02d}-{self.thread:03d}"


def _insert_returning_id(cur, engine: str, sql: str, params: tuple) -> int:
    if engine == "pg":
        cur.execute(sql + " RETURNING id", params)
        return int(cur.fetchone()[0])
    cur.execute(sql, params)
    return int(cur.lastrowid)


def _attempt(conn, engine: str, ctx: W1Context, ts: ThreadState,
             inv: int, prod: int, q: int, coupon: int, user: int, addr: int) -> dict:
    ts.seq += 1
    rid = request_id(ts.run_id, ts.proc, ts.thread, ts.seq)
    rec = {"rid": rid, "w": ts.worker, "seq": ts.seq, "phase": ts.phase, "inv": inv,
           "prod": prod, "q": q, "cp": coupon, "t_begin": time.perf_counter_ns(),
           "t_sent": None, "t_ack": None, "st": None, "err": None, "oid": None}
    ts.current = rec
    amounts = compute_amounts(ctx.price[prod], q, ctx.shipping_cost)
    cur = conn.cursor()
    try:
        cur.execute("SELECT quantity_on_hand FROM product_inventories WHERE id = %s FOR UPDATE",
                    (inv,))
        row = cur.fetchone()
        if row is None or int(row[0]) < q:
            conn.rollback()
            rec["st"] = REJECTED_BUSINESS
            rec["err"] = "out_of_stock"
            return rec
        # Lock the coupon explicitly (second in the fixed order). Without this, InnoDB's FK check
        # on INSERT orders takes an S lock on the coupon row and the later UPDATE must upgrade
        # it to X -> S->X upgrade deadlocks between concurrent checkouts on the same coupon.
        cur.execute("SELECT used_count + reserved_count < usage_limit FROM discount_coupons"
                    " WHERE id = %s FOR UPDATE", (coupon,))
        row = cur.fetchone()
        if row is None or not row[0]:
            conn.rollback()
            rec["st"] = REJECTED_BUSINESS
            rec["err"] = "coupon_exhausted"
            return rec
        oid =_insert_returning_id(cur, engine, (
            "INSERT INTO orders (billing_address_id, coupon_id, created_at, discount_amount,"
            " order_status_id, shipping_address_id, shipping_cost, shipping_method_id, subtotal,"
            " tax_amount, total, user_id, client_request_id)"
            " VALUES (%s, %s, CURRENT_TIMESTAMP, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)"),
            (addr, coupon, amounts["discount"], ctx.paid_status_id, addr, ctx.shipping_cost,
             ctx.shipping_method_id, amounts["subtotal"], amounts["tax"], amounts["total"],
             user, rid))
        rec["oid"] = oid
        item_id = _insert_returning_id(cur, engine, (
            "INSERT INTO order_items (discount_amount, order_id, product_id, quantity,"
            " tax_amount, unit_price) VALUES (%s, %s, %s, %s, %s, %s)"),
            (amounts["discount"], oid, prod, q, amounts["tax"], ctx.price[prod]))
        cur.execute("INSERT INTO inventory_reservations (order_item_id, product_inventory_id,"
                    " quantity, status) VALUES (%s, %s, %s, 'committed')", (item_id, inv, q))
        cur.execute("UPDATE product_inventories SET quantity_on_hand = quantity_on_hand - %s"
                    " WHERE id = %s", (q, inv))
        cur.execute("UPDATE discount_coupons SET used_count = used_count + 1"
                    " WHERE id = %s AND used_count + reserved_count < usage_limit", (coupon,))
        if cur.rowcount != 1:
            conn.rollback()
            rec["st"] = REJECTED_BUSINESS
            rec["err"] = "coupon_exhausted"
            return rec
        cur.execute("INSERT INTO payments (amount, order_id, payment_method_id, processed_at,"
                    " status, transaction_reference)"
                    " VALUES (%s, %s, %s, CURRENT_TIMESTAMP, 'completed', %s)",
                    (amounts["total"], oid, ctx.payment_method_id,
                     tx_reference(ts.proc, ts.thread, ts.seq)))
        rec["t_sent"] = time.perf_counter_ns()
        conn.commit()
        rec["t_ack"] = time.perf_counter_ns()
        rec["st"] = ACKED
        return rec
    except Exception as exc:  # noqa: BLE001
        rec["err"] = db.short_error(exc)
        if db.is_connection_error(exc):
            rec["st"] = INFLIGHT if rec["t_sent"] is not None else FAILED_PRE_COMMIT
            rec["t_err"] = time.perf_counter_ns()
            raise ConnectionLost(rec["err"]) from exc
        try:
            conn.rollback()
        except Exception as exc2:  # noqa: BLE001
            if db.is_connection_error(exc2):
                rec["st"] = INFLIGHT if rec["t_sent"] is not None else FAILED_PRE_COMMIT
                raise ConnectionLost(rec["err"]) from exc2
        rec["st"] = ABORTED_RETRY if db.is_retryable(exc) else ERROR
        return rec
    finally:
        # Emit exactly once per attempt, including when ConnectionLost propagates.
        if rec["st"] is not None:
            ts.current = None
            ts.emit(rec)
        try:
            cur.close()
        except Exception:  # noqa: BLE001
            pass


def run_one(conn, engine: str, ctx: W1Context, ts: ThreadState) -> str:
    """One logical checkout, retried up to MAX_RETRIES times on deadlock/serialization.
    Returns the final status. Raises ConnectionLost if the server went away."""
    rng = ts.rng
    inv, prod = rng.choice(ctx.inventory)
    q = rng.randint(1, 3)
    coupon = rng.choice(ctx.coupons)
    user, addr = rng.choice(ctx.addresses)
    for attempt in range(MAX_RETRIES + 1):
        rec = _attempt(conn, engine, ctx, ts, inv, prod, q, coupon, user, addr)
        if rec["st"] != ABORTED_RETRY:
            return rec["st"]
    return ABORTED_RETRY
