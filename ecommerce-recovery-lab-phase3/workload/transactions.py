from __future__ import annotations

import uuid
import time
from decimal import Decimal, ROUND_HALF_UP
from typing import Any

from .db import begin, commit, execute, fetch_one, rollback
from .events import EventLogger, StopAtFailpoint, pause_at_failpoint

CENT = Decimal("0.01")


def money(value: Any) -> Decimal:
    return Decimal(str(value)).quantize(CENT, rounding=ROUND_HALF_UP)


def _status_id(conn, name: str) -> int:
    row = fetch_one(conn,
        "SELECT id FROM order_statuses WHERE status_name = %s", (name,))
    if not row:
        raise RuntimeError(f"Missing order_statuses row for status_name={name!r}")
    return int(row["id"])


def _load_fixture(conn, fixture_name: str) -> dict:
    row = fetch_one(conn, """
        SELECT
            f.fixture_name,
            f.coupon_id,
            f.product_id,
            f.product_inventory_id,
            f.user_id,
            f.billing_address_id,
            f.shipping_address_id,
            f.shipping_method_id,
            f.initial_quantity_on_hand,
            f.initial_quantity_reserved,
            f.initial_coupon_limit,
            f.initial_coupon_used,
            f.initial_coupon_reserved,
            p.name AS product_name,
            p.price AS product_price,
            p.is_active AS product_is_active,
            pi.quantity_on_hand,
            pi.quantity_reserved,
            dc.code AS coupon_code,
            dc.discount_type,
            dc.discount_value,
            dc.min_purchase_amount,
            dc.usage_limit,
            dc.used_count,
            dc.reserved_count,
            dc.is_active AS coupon_is_active,
            sm.base_cost AS shipping_cost,
            a.country_id AS shipping_country_id,
            a.state_province AS shipping_state
        FROM recovery_lab_fixture f
        JOIN products p ON p.id = f.product_id
        JOIN product_inventories pi ON pi.id = f.product_inventory_id
        JOIN discount_coupons dc ON dc.id = f.coupon_id
        JOIN shipping_methods sm ON sm.id = f.shipping_method_id
        JOIN addresses a ON a.id = f.shipping_address_id
        WHERE f.fixture_name = %s
    """, (fixture_name,))
    if not row:
        raise RuntimeError(f"Fixture {fixture_name!r} not found")
    return row


def _tax_rate(conn, country_id: int, state: str) -> Decimal:
    row = fetch_one(conn, """
        SELECT rate
        FROM tax_rates
        WHERE country_id = %s AND state_province = %s
        ORDER BY id
        LIMIT 1
    """, (country_id, state))
    return Decimal(str(row["rate"])) if row else Decimal("0")


def _calculate_amounts(conn, fixture: dict, quantity: int) -> dict:
    if not fixture["product_is_active"]:
        raise RuntimeError("Fixture product is not active")

    unit_price = money(fixture["product_price"])
    subtotal = money(unit_price * quantity)
    minimum = money(fixture["min_purchase_amount"])
    if subtotal < minimum:
        raise RuntimeError(
            f"Subtotal {subtotal} is below coupon minimum {minimum}"
        )

    discount_type = str(fixture["discount_type"]).lower()
    discount_value = money(fixture["discount_value"])
    if discount_type == "fixed_amount":
        discount = min(discount_value, subtotal)
    elif discount_type in {"percentage", "percent"}:
        discount = money(subtotal * discount_value / Decimal("100"))
        discount = min(discount, subtotal)
    else:
        raise RuntimeError(f"Unsupported coupon discount_type={discount_type!r}")

    # Source schema defines order_items.discount_amount as INTEGER. The dedicated
    # CRASHLAB1 coupon is a whole-dollar fixed discount, so it is exactly representable.
    if discount != discount.to_integral_value():
        raise RuntimeError(
            "This schema stores order_items.discount_amount as INTEGER; "
            "use a whole-number coupon discount or change that column to DECIMAL(14,2)."
        )

    shipping = money(fixture["shipping_cost"])
    rate = _tax_rate(conn, int(fixture["shipping_country_id"]),
                     str(fixture["shipping_state"]))
    taxable_amount = money(subtotal - discount)
    tax = money(taxable_amount * rate)
    total = money(taxable_amount + tax + shipping)
    return {
        "unit_price": unit_price,
        "subtotal": subtotal,
        "discount": discount,
        "shipping": shipping,
        "tax": tax,
        "total": total,
        "tax_rate": rate,
    }


def _check_request_not_already_used(conn, request_id: str) -> dict | None:
    return fetch_one(conn, """
        SELECT o.id, o.order_status_id, s.status_name, o.total
        FROM orders o
        JOIN order_statuses s ON s.id = o.order_status_id
        WHERE o.client_request_id = %s
    """, (request_id,))


def _lock_order_for_update(conn, request_id: str) -> dict | None:
    order = fetch_one(conn, """
        SELECT id, total, coupon_id, order_status_id, user_id
        FROM orders
        WHERE client_request_id = %s
        FOR UPDATE
    """, (request_id,))
    if not order:
        return None

    status = fetch_one(conn,
        "SELECT status_name FROM order_statuses WHERE id = %s",
        (order["order_status_id"],))
    if not status:
        raise RuntimeError(
            f"Order {order['id']} references a missing order status "
            f"(id={order['order_status_id']})"
        )
    return {**order, "status_name": status["status_name"]}


def run_t1(conn, *, engine: str, fixture_name: str, request_id: str,
           quantity: int,
           failpoint: str | None, signals_dir: str,
           run_id: str, worker_id: str, logger: EventLogger,
           wait_timeout: float) -> dict:
    """T1: create pending order, reserve stock and reserve one coupon use."""
    existing = _check_request_not_already_used(conn, request_id)
    if existing:
        logger.emit("T1_IDEMPOTENT_EXISTING_ORDER", order_id=existing["id"],
                    order_status=existing["status_name"])
        return {"result": "existing_order", **existing}

    fixture = _load_fixture(conn, fixture_name)
    amounts = _calculate_amounts(conn, fixture, quantity)
    pending_status = _status_id(conn, "pending")

    begin_started = time.monotonic_ns()
    logger.emit("T1_BEGIN_SENT")
    begin(conn, engine)
    logger.emit("T1_BEGIN_ACK", begin_duration_ms=(time.monotonic_ns() - begin_started) / 1_000_000)
    commit_sent = False

    try:
        # Always lock inventory first and coupon second in T1. Keep this lock order
        # consistent across workers to reduce avoidable deadlocks.
        inventory = fetch_one(conn, """
            SELECT id, quantity_on_hand, quantity_reserved
            FROM product_inventories
            WHERE id = %s
            FOR UPDATE
        """, (fixture["product_inventory_id"],))
        if not inventory:
            raise RuntimeError("Fixture inventory row does not exist")

        coupon = fetch_one(conn, """
            SELECT id, is_active, starts_at, ends_at, usage_limit,
                   used_count, reserved_count, min_purchase_amount,
                   discount_type, discount_value
            FROM discount_coupons
            WHERE id = %s
            FOR UPDATE
        """, (fixture["coupon_id"],))
        if not coupon:
            raise RuntimeError("Fixture coupon does not exist")

        available = int(inventory["quantity_on_hand"]) - int(inventory["quantity_reserved"])
        if available < quantity:
            raise RuntimeError(
                f"Insufficient stock: available={available}, requested={quantity}"
            )
        if (not coupon["is_active"] or int(coupon["used_count"]) +
                int(coupon["reserved_count"]) >= int(coupon["usage_limit"])):
            raise RuntimeError("Coupon is inactive or has no remaining uses")
        # Validate the active time window inside the DB to avoid client clock skew.
        active_window = fetch_one(conn, """
            SELECT CASE
                WHEN starts_at <= CURRENT_TIMESTAMP AND ends_at >= CURRENT_TIMESTAMP
                THEN 1 ELSE 0 END AS is_in_window
            FROM discount_coupons
            WHERE id = %s
        """, (fixture["coupon_id"],))
        if not active_window or int(active_window["is_in_window"]) != 1:
            raise RuntimeError("Coupon is outside its active time window")

        # Recheck the request key after acquiring locks. Unique index remains the
        # final guard against a simultaneous duplicate request.
        existing = _check_request_not_already_used(conn, request_id)
        if existing:
            rollback(conn)
            logger.emit("T1_DUPLICATE_REQUEST_DETECTED", order_id=existing["id"])
            return {"result": "existing_order", **existing}

        # Create order after inventory and coupon rows are locked. The coupon
        # counter is incremented later, alongside its redemption row, so the
        # failpoint names correspond to the actual completed SQL milestones.
        order_sql = """
            INSERT INTO orders (
                client_request_id, billing_address_id, coupon_id, created_at,
                discount_amount, order_status_id, shipping_address_id,
                shipping_cost, shipping_method_id, subtotal, tax_amount, total, user_id
            ) VALUES (
                %s, %s, %s, CURRENT_TIMESTAMP,
                %s, %s, %s, %s, %s, %s, %s, %s, %s
            )
        """
        params = (
            request_id,
            fixture["billing_address_id"],
            fixture["coupon_id"],
            amounts["discount"],
            pending_status,
            fixture["shipping_address_id"],
            amounts["shipping"],
            fixture["shipping_method_id"],
            amounts["subtotal"],
            amounts["tax"],
            amounts["total"],
            fixture["user_id"],
        )
        if engine == "postgres":
            rows, _, _ = execute(conn, order_sql + " RETURNING id", params)
            order_id = int(rows[0]["id"])
        else:
            _, rowcount, lastrowid = execute(conn, order_sql, params)
            if rowcount != 1 or lastrowid is None:
                raise RuntimeError("Could not retrieve inserted order id")
            order_id = int(lastrowid)

        logger.emit("T1_ORDER_INSERTED", order_id=order_id,
                    subtotal=str(amounts["subtotal"]),
                    discount=str(amounts["discount"]),
                    shipping=str(amounts["shipping"]),
                    tax=str(amounts["tax"]), total=str(amounts["total"]))
        pause_at_failpoint(selected=failpoint, current="T1_AFTER_ORDER_INSERT",
            signals_dir=signals_dir, run_id=run_id, worker_id=worker_id,
            logger=logger, wait_timeout=wait_timeout)

        item_sql = """
            INSERT INTO order_items (
                discount_amount, order_id, product_id, quantity, tax_amount, unit_price
            ) VALUES (%s, %s, %s, %s, %s, %s)
        """
        if engine == "postgres":
            rows, _, _ = execute(conn, item_sql + " RETURNING id", (
                int(amounts["discount"]), order_id, fixture["product_id"], quantity,
                amounts["tax"], amounts["unit_price"]))
            order_item_id = int(rows[0]["id"])
        else:
            _, rowcount, lastrowid = execute(conn, item_sql, (
                int(amounts["discount"]), order_id, fixture["product_id"], quantity,
                amounts["tax"], amounts["unit_price"]))
            if rowcount != 1 or lastrowid is None:
                raise RuntimeError("Could not retrieve inserted order_item id")
            order_item_id = int(lastrowid)

        logger.emit("T1_ORDER_ITEM_INSERTED", order_id=order_id,
                    order_item_id=order_item_id, product_id=fixture["product_id"],
                    quantity=quantity)
        pause_at_failpoint(selected=failpoint, current="T1_AFTER_ORDER_ITEMS_INSERT",
            signals_dir=signals_dir, run_id=run_id, worker_id=worker_id,
            logger=logger, wait_timeout=wait_timeout)

        _, affected, _ = execute(conn, """
            UPDATE product_inventories
            SET quantity_reserved = quantity_reserved + %s
            WHERE id = %s
              AND quantity_on_hand - quantity_reserved >= %s
        """, (quantity, fixture["product_inventory_id"], quantity))
        if affected != 1:
            raise RuntimeError("Stock reservation failed during conditional UPDATE")

        execute(conn, """
            INSERT INTO inventory_reservations (
                order_item_id, product_inventory_id, quantity, status
            ) VALUES (%s, %s, %s, 'reserved')
        """, (order_item_id, fixture["product_inventory_id"], quantity))
        logger.emit("T1_INVENTORY_RESERVED", order_id=order_id,
                    order_item_id=order_item_id,
                    product_inventory_id=fixture["product_inventory_id"],
                    quantity=quantity)
        pause_at_failpoint(selected=failpoint, current="T1_AFTER_INVENTORY_RESERVE",
            signals_dir=signals_dir, run_id=run_id, worker_id=worker_id,
            logger=logger, wait_timeout=wait_timeout)

        _, coupon_reserve_count, _ = execute(conn, """
            UPDATE discount_coupons
            SET reserved_count = reserved_count + 1
            WHERE id = %s
              AND is_active = TRUE
              AND used_count + reserved_count < usage_limit
              AND min_purchase_amount <= %s
        """, (fixture["coupon_id"], amounts["subtotal"]))
        if coupon_reserve_count != 1:
            raise RuntimeError("Could not reserve coupon use (limit or eligibility check failed)")

        execute(conn, """
            INSERT INTO coupon_redemptions (
                order_id, coupon_id, user_id, status, reserved_at
            ) VALUES (%s, %s, %s, 'reserved', CURRENT_TIMESTAMP)
        """, (order_id, fixture["coupon_id"], fixture["user_id"]))
        logger.emit("T1_COUPON_RESERVED", order_id=order_id,
                    coupon_id=fixture["coupon_id"], coupon_code=fixture["coupon_code"])
        pause_at_failpoint(selected=failpoint, current="T1_AFTER_COUPON_RESERVE",
            signals_dir=signals_dir, run_id=run_id, worker_id=worker_id,
            logger=logger, wait_timeout=wait_timeout)
        pause_at_failpoint(selected=failpoint, current="T1_BEFORE_COMMIT",
            signals_dir=signals_dir, run_id=run_id, worker_id=worker_id,
            logger=logger, wait_timeout=wait_timeout)

        logger.emit("T1_COMMIT_SENT", order_id=order_id)
        commit_sent = True
        commit_started = time.monotonic_ns()
        commit(conn)
        logger.emit("T1_COMMIT_ACK", order_id=order_id,
                    commit_duration_ms=(time.monotonic_ns() - commit_started) / 1_000_000)
        pause_at_failpoint(selected=failpoint, current="T1_AFTER_COMMIT",
            signals_dir=signals_dir, run_id=run_id, worker_id=worker_id,
            logger=logger, wait_timeout=wait_timeout)
        return {"result": "created_pending", "order_id": order_id,
                "client_request_id": request_id, "amount": str(amounts["total"])}

    except StopAtFailpoint:
        logger.emit("T1_STOPPED_AT_FAILPOINT")
        raise
    except Exception as exc:
        rollback(conn)
        if commit_sent:
            logger.emit("T1_COMMIT_OUTCOME_UNKNOWN", error_type=type(exc).__name__, error=str(exc))
        else:
            logger.emit("T1_ERROR_ROLLBACK", error_type=type(exc).__name__, error=str(exc))
        raise


def run_t2(conn, *, engine: str, request_id: str,
           payment_method_name: str, failpoint: str | None,
           signals_dir: str, run_id: str, worker_id: str,
           logger: EventLogger, wait_timeout: float) -> dict:
    """T2: record payment, finalize inventory and redeem the reserved coupon."""
    current = _check_request_not_already_used(conn, request_id)
    if not current:
        raise RuntimeError(f"No order exists for client_request_id={request_id!r}; run T1 first")
    if current["status_name"] == "paid":
        payment = fetch_one(conn, """
            SELECT id, status, transaction_reference
            FROM payments WHERE order_id = %s
        """, (current["id"],))
        if payment and payment["status"] == "completed":
            logger.emit("T2_IDEMPOTENT_ALREADY_PAID", order_id=current["id"],
                        payment_id=payment["id"])
            return {"result": "already_paid", "order_id": int(current["id"])}
        raise RuntimeError("Order is marked paid but no completed payment exists")

    begin_started = time.monotonic_ns()
    logger.emit("T2_BEGIN_SENT", order_id=current["id"])
    begin(conn, engine)
    logger.emit("T2_BEGIN_ACK", order_id=current["id"],
                begin_duration_ms=(time.monotonic_ns() - begin_started) / 1_000_000)
    commit_sent = False

    try:
        order = _lock_order_for_update(conn, request_id)
        if not order:
            raise RuntimeError("Order disappeared before T2")
        if order["status_name"] == "paid":
            existing_payment = fetch_one(conn, """
                SELECT id, status FROM payments WHERE order_id = %s
            """, (order["id"],))
            rollback(conn)
            if existing_payment and existing_payment["status"] == "completed":
                logger.emit("T2_IDEMPOTENT_RACE_ALREADY_PAID", order_id=order["id"])
                return {"result": "already_paid", "order_id": int(order["id"])}
            raise RuntimeError("Order is paid but no completed payment exists")
        if order["status_name"] != "pending":
            raise RuntimeError(f"Expected pending order, got {order['status_name']!r}")

        reservations, _, _ = execute(conn, """
            SELECT ir.order_item_id, ir.product_inventory_id, ir.quantity, ir.status
            FROM inventory_reservations ir
            JOIN order_items oi ON oi.id = ir.order_item_id
            WHERE oi.order_id = %s
            ORDER BY ir.product_inventory_id, ir.order_item_id
            FOR UPDATE
        """, (order["id"],))
        if not reservations:
            raise RuntimeError("No inventory reservation found for this order")
        if any(r["status"] != "reserved" for r in reservations):
            raise RuntimeError("Order contains a non-reserved inventory allocation")

        # Lock inventory records in deterministic order.
        for inventory_id in sorted({int(r["product_inventory_id"]) for r in reservations}):
            locked = fetch_one(conn, """
                SELECT id, quantity_on_hand, quantity_reserved
                FROM product_inventories
                WHERE id = %s
                FOR UPDATE
            """, (inventory_id,))
            if not locked:
                raise RuntimeError(f"Inventory row {inventory_id} not found")

        redemption = fetch_one(conn, """
            SELECT order_id, coupon_id, user_id, status
            FROM coupon_redemptions
            WHERE order_id = %s
            FOR UPDATE
        """, (order["id"],))
        if not redemption or redemption["status"] != "reserved":
            raise RuntimeError("Coupon redemption is missing or not reserved")

        coupon = fetch_one(conn, """
            SELECT id, used_count, reserved_count, usage_limit
            FROM discount_coupons
            WHERE id = %s
            FOR UPDATE
        """, (redemption["coupon_id"],))
        if not coupon or int(coupon["reserved_count"]) < 1:
            raise RuntimeError("Coupon reserved counter is inconsistent")

        method = fetch_one(conn, """
            SELECT id FROM payment_methods WHERE name = %s
        """, (payment_method_name,))
        if not method:
            raise RuntimeError(f"payment_methods.{payment_method_name} does not exist")

        payment_reference = "PAY-" + uuid.uuid4().hex[:12].upper()  # 16 chars
        execute(conn, """
            INSERT INTO payments (
                amount, order_id, payment_method_id, processed_at,
                status, transaction_reference
            ) VALUES (%s, %s, %s, CURRENT_TIMESTAMP, 'completed', %s)
        """, (order["total"], order["id"], method["id"], payment_reference))
        logger.emit("T2_PAYMENT_INSERTED", order_id=order["id"],
                    amount=str(order["total"]), payment_reference=payment_reference)
        pause_at_failpoint(selected=failpoint, current="T2_AFTER_PAYMENT_INSERT",
            signals_dir=signals_dir, run_id=run_id, worker_id=worker_id,
            logger=logger, wait_timeout=wait_timeout)

        for allocation in reservations:
            _, affected, _ = execute(conn, """
                UPDATE product_inventories
                SET quantity_on_hand = quantity_on_hand - %s,
                    quantity_reserved = quantity_reserved - %s
                WHERE id = %s
                  AND quantity_on_hand >= %s
                  AND quantity_reserved >= %s
            """, (allocation["quantity"], allocation["quantity"],
                  allocation["product_inventory_id"], allocation["quantity"],
                  allocation["quantity"]))
            if affected != 1:
                raise RuntimeError(
                    f"Could not finalize inventory row {allocation['product_inventory_id']}"
                )
            _, reservation_affected, _ = execute(conn, """
                UPDATE inventory_reservations
                SET status = 'committed', updated_at = CURRENT_TIMESTAMP
                WHERE order_item_id = %s
                  AND product_inventory_id = %s
                  AND status = 'reserved'
            """, (allocation["order_item_id"], allocation["product_inventory_id"]))
            if reservation_affected != 1:
                raise RuntimeError("Could not mark inventory reservation as committed")

        logger.emit("T2_INVENTORY_FINALIZED", order_id=order["id"],
                    allocation_count=len(reservations))
        pause_at_failpoint(selected=failpoint, current="T2_AFTER_INVENTORY_FINALIZE",
            signals_dir=signals_dir, run_id=run_id, worker_id=worker_id,
            logger=logger, wait_timeout=wait_timeout)

        _, affected, _ = execute(conn, """
            UPDATE discount_coupons
            SET reserved_count = reserved_count - 1,
                used_count = used_count + 1
            WHERE id = %s
              AND reserved_count >= 1
              AND used_count + 1 <= usage_limit
        """, (redemption["coupon_id"],))
        if affected != 1:
            raise RuntimeError("Could not convert coupon reservation into a redemption")
        _, redemption_affected, _ = execute(conn, """
            UPDATE coupon_redemptions
            SET status = 'redeemed', redeemed_at = CURRENT_TIMESTAMP
            WHERE order_id = %s AND status = 'reserved'
        """, (order["id"],))
        if redemption_affected != 1:
            raise RuntimeError("Could not mark coupon redemption as redeemed")
        logger.emit("T2_COUPON_REDEEMED", order_id=order["id"],
                    coupon_id=redemption["coupon_id"])
        pause_at_failpoint(selected=failpoint, current="T2_AFTER_COUPON_REDEEM",
            signals_dir=signals_dir, run_id=run_id, worker_id=worker_id,
            logger=logger, wait_timeout=wait_timeout)

        paid_status = _status_id(conn, "paid")
        _, affected, _ = execute(conn, """
            UPDATE orders
            SET order_status_id = %s
            WHERE id = %s AND order_status_id = %s
        """, (paid_status, order["id"], _status_id(conn, "pending")))
        if affected != 1:
            raise RuntimeError("Order status transition pending -> paid failed")
        logger.emit("T2_ORDER_MARKED_PAID", order_id=order["id"])
        pause_at_failpoint(selected=failpoint, current="T2_AFTER_ORDER_PAID",
            signals_dir=signals_dir, run_id=run_id, worker_id=worker_id,
            logger=logger, wait_timeout=wait_timeout)
        pause_at_failpoint(selected=failpoint, current="T2_BEFORE_COMMIT",
            signals_dir=signals_dir, run_id=run_id, worker_id=worker_id,
            logger=logger, wait_timeout=wait_timeout)

        logger.emit("T2_COMMIT_SENT", order_id=order["id"])
        commit_sent = True
        commit_started = time.monotonic_ns()
        commit(conn)
        logger.emit("T2_COMMIT_ACK", order_id=order["id"],
                    payment_reference=payment_reference,
                    commit_duration_ms=(time.monotonic_ns() - commit_started) / 1_000_000)
        pause_at_failpoint(selected=failpoint, current="T2_AFTER_COMMIT",
            signals_dir=signals_dir, run_id=run_id, worker_id=worker_id,
            logger=logger, wait_timeout=wait_timeout)
        return {"result": "paid", "order_id": int(order["id"]),
                "payment_reference": payment_reference}

    except StopAtFailpoint:
        logger.emit("T2_STOPPED_AT_FAILPOINT")
        raise
    except Exception as exc:
        rollback(conn)
        if commit_sent:
            logger.emit("T2_COMMIT_OUTCOME_UNKNOWN", error_type=type(exc).__name__, error=str(exc))
        else:
            logger.emit("T2_ERROR_ROLLBACK", error_type=type(exc).__name__, error=str(exc))
        raise
