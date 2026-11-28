from __future__ import annotations

from decimal import Decimal

from .db import execute, fetch_one
from .events import EventLogger


def verify(conn, *, request_id: str, expected: str, quantity: int,
           fixture_name: str, logger: EventLogger | None = None) -> dict:
    """Verify baseline (no order), pending (T1 committed only), or paid (T2 committed)."""
    expected = expected.lower()
    if expected not in {"baseline", "pending", "paid"}:
        raise ValueError("expected must be baseline, pending, or paid")

    f = fetch_one(conn, """
        SELECT f.*, dc.code AS coupon_code,
               pi.quantity_on_hand, pi.quantity_reserved,
               dc.usage_limit, dc.used_count, dc.reserved_count
        FROM recovery_lab_fixture f
        JOIN discount_coupons dc ON dc.id = f.coupon_id
        JOIN product_inventories pi ON pi.id = f.product_inventory_id
        WHERE f.fixture_name = %s
    """, (fixture_name,))
    if not f:
        raise RuntimeError(f"Fixture {fixture_name!r} not found")

    order = fetch_one(conn, """
        SELECT o.id, o.order_status_id, s.status_name, o.coupon_id, o.total
        FROM orders o
        JOIN order_statuses s ON s.id = o.order_status_id
        WHERE o.client_request_id = %s
    """, (request_id,))

    initial_on_hand = int(f["initial_quantity_on_hand"])
    initial_reserved = int(f["initial_quantity_reserved"])
    initial_used = int(f["initial_coupon_used"])
    initial_coupon_reserved = int(f["initial_coupon_reserved"])

    if expected == "baseline":
        wanted = {
            "order_exists": False,
            "order_status": None,
            "quantity_on_hand": initial_on_hand,
            "quantity_reserved": initial_reserved,
            "coupon_usage_limit": int(f["initial_coupon_limit"]),
            "coupon_used_count": initial_used,
            "coupon_reserved_count": initial_coupon_reserved,
            "coupon_remaining": int(f["initial_coupon_limit"]) - initial_used - initial_coupon_reserved,
            "payments": 0,
            "order_items": 0,
            "coupon_redemptions": 0,
            "inventory_reservations": 0,
        }
    elif expected == "pending":
        wanted = {
            "order_exists": True,
            "order_status": "pending",
            "quantity_on_hand": initial_on_hand,
            "quantity_reserved": initial_reserved + quantity,
            "coupon_usage_limit": int(f["initial_coupon_limit"]),
            "coupon_used_count": initial_used,
            "coupon_reserved_count": initial_coupon_reserved + 1,
            "coupon_remaining": int(f["initial_coupon_limit"]) - initial_used - initial_coupon_reserved - 1,
            "payments": 0,
            "order_items": 1,
            "coupon_redemptions": 1,
            "inventory_reservations": 1,
        }
    else:
        wanted = {
            "order_exists": True,
            "order_status": "paid",
            "quantity_on_hand": initial_on_hand - quantity,
            "quantity_reserved": initial_reserved,
            "coupon_usage_limit": int(f["initial_coupon_limit"]),
            "coupon_used_count": initial_used + 1,
            "coupon_reserved_count": initial_coupon_reserved,
            "coupon_remaining": int(f["initial_coupon_limit"]) - initial_used - 1 - initial_coupon_reserved,
            "payments": 1,
            "order_items": 1,
            "coupon_redemptions": 1,
            "inventory_reservations": 1,
        }

    actual: dict = {
        "order_exists": order is not None,
        "order_status": order["status_name"] if order else None,
        "quantity_on_hand": int(f["quantity_on_hand"]),
        "quantity_reserved": int(f["quantity_reserved"]),
        "coupon_usage_limit": int(f["usage_limit"]),
        "coupon_used_count": int(f["used_count"]),
        "coupon_reserved_count": int(f["reserved_count"]),
        "coupon_remaining": int(f["usage_limit"]) - int(f["used_count"]) - int(f["reserved_count"]),
        "payments": 0,
        "order_items": 0,
        "coupon_redemptions": 0,
        "inventory_reservations": 0,
        "payment_statuses": [],
        "redemption_statuses": [],
        "reservation_statuses": [],
    }

    if order:
        order_id = int(order["id"])
        actual["order_items"] = int(fetch_one(conn,
            "SELECT COUNT(*) AS n FROM order_items WHERE order_id = %s", (order_id,))["n"])
        actual["payments"] = int(fetch_one(conn,
            "SELECT COUNT(*) AS n FROM payments WHERE order_id = %s", (order_id,))["n"])
        actual["coupon_redemptions"] = int(fetch_one(conn,
            "SELECT COUNT(*) AS n FROM coupon_redemptions WHERE order_id = %s", (order_id,))["n"])
        actual["inventory_reservations"] = int(fetch_one(conn, """
            SELECT COUNT(*) AS n
            FROM inventory_reservations ir
            JOIN order_items oi ON oi.id = ir.order_item_id
            WHERE oi.order_id = %s
        """, (order_id,))["n"])
        actual["payment_statuses"], _, _ = execute(conn,
            "SELECT status FROM payments WHERE order_id = %s ORDER BY id", (order_id,))
        actual["redemption_statuses"], _, _ = execute(conn,
            "SELECT status FROM coupon_redemptions WHERE order_id = %s", (order_id,))
        actual["reservation_statuses"], _, _ = execute(conn, """
            SELECT ir.status
            FROM inventory_reservations ir
            JOIN order_items oi ON oi.id = ir.order_item_id
            WHERE oi.order_id = %s
            ORDER BY ir.order_item_id
        """, (order_id,))

    checks = {key: actual.get(key) == value for key, value in wanted.items()}
    if expected == "pending":
        checks["payment_not_present"] = actual["payments"] == 0
        checks["coupon_redemption_reserved"] = actual["redemption_statuses"] == [{"status": "reserved"}]
        checks["inventory_reservation_reserved"] = actual["reservation_statuses"] == [{"status": "reserved"}]
    elif expected == "paid":
        checks["payment_completed"] = actual["payment_statuses"] == [{"status": "completed"}]
        checks["coupon_redemption_redeemed"] = actual["redemption_statuses"] == [{"status": "redeemed"}]
        checks["inventory_reservation_committed"] = actual["reservation_statuses"] == [{"status": "committed"}]

    result = {
        "request_id": request_id,
        "expected_state": expected,
        "passed": all(checks.values()),
        "checks": checks,
        "expected": wanted,
        "actual": actual,
        "fixture": {
            "fixture_name": fixture_name,
            "coupon_code": f["coupon_code"],
            "inventory_id": f["product_inventory_id"],
            "coupon_id": f["coupon_id"],
        },
    }
    if logger:
        logger.emit("VERIFICATION_COMPLETED", passed=result["passed"],
                    expected_state=expected, checks=checks)
    return result
