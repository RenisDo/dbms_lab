from __future__ import annotations

import csv
import json
import os
import re
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .db import begin, connect, execute, fetch_one, rollback, commit
from .recovery_timeline import (
    initialize_timeline,
    record_event,
    record_readiness,
)

T1_FAILPOINTS = {
    "T1_AFTER_ORDER_INSERT",
    "T1_AFTER_ORDER_ITEMS_INSERT",
    "T1_AFTER_INVENTORY_RESERVE",
    "T1_AFTER_COUPON_RESERVE",
    "T1_BEFORE_COMMIT",
    "T1_AFTER_COMMIT",
}
T2_FAILPOINTS = {
    "T2_AFTER_PAYMENT_INSERT",
    "T2_AFTER_INVENTORY_FINALIZE",
    "T2_AFTER_COUPON_REDEEM",
    "T2_AFTER_ORDER_PAID",
    "T2_BEFORE_COMMIT",
    "T2_AFTER_COMMIT",
}
ALL_FAILPOINTS = [
    "T1_AFTER_ORDER_INSERT",
    "T1_AFTER_ORDER_ITEMS_INSERT",
    "T1_AFTER_INVENTORY_RESERVE",
    "T1_AFTER_COUPON_RESERVE",
    "T1_BEFORE_COMMIT",
    "T1_AFTER_COMMIT",
    "T2_AFTER_PAYMENT_INSERT",
    "T2_AFTER_INVENTORY_FINALIZE",
    "T2_AFTER_COUPON_REDEEM",
    "T2_AFTER_ORDER_PAID",
    "T2_BEFORE_COMMIT",
    "T2_AFTER_COMMIT",
]


def safe_segment(value: str) -> str:
    return re.sub(r"[^A-Za-z0-9_.-]", "_", str(value))


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


def read_worker_plan(csv_path: str | Path, run_id: str) -> list[dict[str, Any]]:
    path = Path(csv_path)
    if not path.exists():
        raise FileNotFoundError(f"Worker CSV not found: {path}")

    workers: list[dict[str, Any]] = []
    seen_worker_ids: set[str] = set()
    seen_request_ids: set[str] = set()
    seen_fixtures: set[str] = set()

    with path.open("r", encoding="utf-8-sig", newline="") as fp:
        reader = csv.DictReader(fp)
        required = {"worker_id", "fixture_name", "failpoint"}
        missing = required - set(reader.fieldnames or [])
        if missing:
            raise ValueError(f"CSV missing required columns: {', '.join(sorted(missing))}")

        for row_number, raw in enumerate(reader, start=2):
            worker_id = (raw.get("worker_id") or "").strip()
            fixture_name = (raw.get("fixture_name") or "").strip()
            failpoint = (raw.get("failpoint") or "").strip().upper()
            phase = (raw.get("phase") or "full").strip().lower() or "full"
            payment_method = (raw.get("payment_method") or "credit_card").strip() or "credit_card"
            request_id = (raw.get("request_id") or "").strip()
            try:
                quantity = int((raw.get("quantity") or "1").strip())
            except ValueError as exc:
                raise ValueError(f"CSV row {row_number}: quantity must be an integer") from exc

            if not worker_id or not fixture_name or not failpoint:
                raise ValueError(f"CSV row {row_number}: worker_id, fixture_name and failpoint are required")
            if worker_id in seen_worker_ids:
                raise ValueError(f"Duplicate worker_id in CSV: {worker_id}")
            if fixture_name in seen_fixtures:
                raise ValueError(
                    f"Duplicate fixture_name {fixture_name!r}. Mixed failpoint workers must use isolated fixtures "
                    "so a paused transaction does not block another worker on the same inventory/coupon rows."
                )
            if failpoint not in (T1_FAILPOINTS | T2_FAILPOINTS):
                raise ValueError(f"CSV row {row_number}: unsupported failpoint {failpoint!r}")
            if phase not in {"t1", "full"}:
                raise ValueError(f"CSV row {row_number}: batch phase must be t1 or full; use full for T2 failpoints")
            if phase == "t1" and failpoint not in T1_FAILPOINTS:
                raise ValueError(f"CSV row {row_number}: phase=t1 requires a T1 failpoint")
            if quantity < 1 or quantity > 3:
                raise ValueError(f"CSV row {row_number}: quantity must be between 1 and 3")

            if not request_id:
                request_id = f"CRLAB:{run_id}:{worker_id}:000001"
            if not request_id.startswith("CRLAB:"):
                raise ValueError(f"CSV row {row_number}: request_id must start with CRLAB:")
            if len(request_id) > 64:
                raise ValueError(f"CSV row {row_number}: request_id exceeds VARCHAR(64)")
            if request_id in seen_request_ids:
                raise ValueError(f"Duplicate request_id in CSV: {request_id}")

            expected_state = expected_state_for(failpoint)
            workers.append({
                "worker_id": worker_id,
                "fixture_name": fixture_name,
                "phase": phase,
                "failpoint": failpoint,
                "quantity": quantity,
                "payment_method": payment_method,
                "request_id": request_id,
                "expected_state": expected_state,
                "crash_transaction_state": crash_transaction_state(failpoint),
                "recovery_action": recovery_action(failpoint),
            })
            seen_worker_ids.add(worker_id)
            seen_request_ids.add(request_id)
            seen_fixtures.add(fixture_name)

    if not workers:
        raise ValueError("Worker CSV contains no worker rows")
    return workers


def expected_state_for(failpoint: str) -> str:
    if failpoint == "T1_AFTER_COMMIT":
        return "pending"
    if failpoint in T1_FAILPOINTS:
        return "baseline"
    if failpoint == "T2_AFTER_COMMIT":
        return "paid"
    if failpoint in T2_FAILPOINTS:
        return "pending"
    raise ValueError(f"Unknown failpoint: {failpoint}")


def crash_transaction_state(failpoint: str) -> str:
    if failpoint in T1_FAILPOINTS - {"T1_AFTER_COMMIT"}:
        return "T1_ACTIVE_UNCOMMITTED"
    if failpoint == "T1_AFTER_COMMIT":
        return "T1_COMMITTED"
    if failpoint in T2_FAILPOINTS - {"T2_AFTER_COMMIT"}:
        return "T1_COMMITTED_T2_ACTIVE_UNCOMMITTED"
    if failpoint == "T2_AFTER_COMMIT":
        return "T1_AND_T2_COMMITTED"
    raise ValueError(f"Unknown failpoint: {failpoint}")


def recovery_action(failpoint: str) -> str:
    if failpoint in T1_FAILPOINTS - {"T1_AFTER_COMMIT"}:
        return "ROLLBACK_T1"
    if failpoint == "T1_AFTER_COMMIT":
        return "PRESERVE_T1"
    if failpoint in T2_FAILPOINTS - {"T2_AFTER_COMMIT"}:
        return "PRESERVE_T1_ROLLBACK_T2"
    if failpoint == "T2_AFTER_COMMIT":
        return "PRESERVE_T1_AND_T2"
    raise ValueError(f"Unknown failpoint: {failpoint}")


def ensure_fixture_unique_indexes(conn, engine: str) -> None:
    indexes = [
        ("uq_recovery_fixture_coupon", "coupon_id"),
        ("uq_recovery_fixture_inventory", "product_inventory_id"),
    ]
    for index_name, column in indexes:
        if engine == "postgres":
            exists = fetch_one(conn, """
                SELECT 1 AS found
                FROM pg_indexes
                WHERE schemaname = current_schema()
                  AND tablename = 'recovery_lab_fixture'
                  AND indexname = %s
            """, (index_name,))
        else:
            exists = fetch_one(conn, """
                SELECT 1 AS found
                FROM information_schema.statistics
                WHERE table_schema = DATABASE()
                  AND table_name = 'recovery_lab_fixture'
                  AND index_name = %s
                LIMIT 1
            """, (index_name,))
        if not exists:
            execute(conn, f"CREATE UNIQUE INDEX {index_name} ON recovery_lab_fixture ({column})")


def provision_fixtures(engine: str, *, count: int, fixture_prefix: str = "phase3",
                       stock_per_fixture: int = 100, coupon_limit: int = 100,
                       coupon_minimum: int = 0, product_minimum: int = 10,
                       template_fixture: str = "crash_recovery_v1") -> dict:
    if count < 1:
        raise ValueError("count must be >= 1")
    if coupon_minimum < 0:
        raise ValueError("coupon_minimum must be >= 0")
    if product_minimum < 0:
        raise ValueError("product_minimum must be >= 0")
    if stock_per_fixture < 1 or stock_per_fixture > 500:
        raise ValueError("stock_per_fixture must be between 1 and 500 (source CHECK constraint)")
    if coupon_limit < 1:
        raise ValueError("coupon_limit must be >= 1")
    if len(fixture_prefix) > 48:
        raise ValueError("fixture_prefix is too long; keep it <= 48 characters")

    conn = connect(engine)
    created: list[dict] = []
    try:
        ensure_fixture_unique_indexes(conn, engine)
        template = fetch_one(conn, """
            SELECT user_id, billing_address_id, shipping_address_id, shipping_method_id
            FROM recovery_lab_fixture
            WHERE fixture_name = %s
        """, (template_fixture,))
        if not template:
            raise RuntimeError(
                f"Template fixture {template_fixture!r} not found. Apply Phase 1 schema setup first."
            )

        address_check = fetch_one(conn, """
            SELECT COUNT(*) AS n
            FROM addresses
            WHERE id IN (%s, %s) AND user_id = %s
        """, (template["billing_address_id"], template["shipping_address_id"], template["user_id"]))
        if int(address_check["n"]) != len({template["billing_address_id"], template["shipping_address_id"]}):
            raise RuntimeError("Template addresses do not belong to the template user")

        candidates, _, _ = execute(conn, """
            SELECT pi.id AS product_inventory_id,
                   pi.product_id,
                   pi.warehouse_id,
                   p.price AS product_price
            FROM product_inventories pi
            JOIN products p ON p.id = pi.product_id
            WHERE p.is_active = TRUE
              AND p.price >= %s
              AND NOT EXISTS (
                  SELECT 1 FROM recovery_lab_fixture f
                  WHERE f.product_inventory_id = pi.id
              )
            ORDER BY pi.id
        """, (product_minimum,))
        if len(candidates) < count:
            raise RuntimeError(
                f"Requested {count} worker fixtures but only {len(candidates)} unused inventory rows "
                  f"have active products priced >= {product_minimum}. Lower count or expand the source dataset."
            )

        existing_fixture_names, _, _ = execute(conn,
            "SELECT fixture_name FROM recovery_lab_fixture WHERE fixture_name LIKE %s",
            (fixture_prefix + "_%",))
        if existing_fixture_names:
            raise RuntimeError(
                f"Fixture prefix {fixture_prefix!r} already exists. Use a new prefix or remove old lab fixtures deliberately."
            )

        begin(conn, engine)
        try:
            coupon_seq = 1
            for i, candidate in enumerate(candidates[:count], start=1):
                fixture_name = f"{fixture_prefix}_{i:04d}"
                while True:
                    if coupon_seq > 9_999_999:
                        raise RuntimeError("Ran out of 9-character RL coupon codes")
                    coupon_code = f"RL{coupon_seq:07d}"
                    coupon_seq += 1
                    existing_code = fetch_one(conn,
                        "SELECT id FROM discount_coupons WHERE code = %s", (coupon_code,))
                    if not existing_code:
                        break

                execute(conn, """
                    INSERT INTO discount_coupons (
                        code, discount_type, discount_value, ends_at, is_active,
                        min_purchase_amount, starts_at,
                        usage_limit, used_count, reserved_count
                    ) VALUES (
                        %s, 'fixed_amount', 10.00, '2099-12-31 23:59:59', TRUE,
                        %s, '2020-01-01 00:00:00', %s, 0, 0
                    )
                """, (coupon_code, coupon_minimum, coupon_limit))
                coupon = fetch_one(conn,
                    "SELECT id FROM discount_coupons WHERE code = %s", (coupon_code,))
                if not coupon:
                    raise RuntimeError(f"Could not read back newly created coupon {coupon_code}")
                coupon_id = int(coupon["id"])
                inventory_id = int(candidate["product_inventory_id"])
                product_id = int(candidate["product_id"])

                execute(conn, """
                    UPDATE product_inventories
                    SET quantity_on_hand = %s, quantity_reserved = 0
                    WHERE id = %s AND product_id = %s
                """, (stock_per_fixture, inventory_id, product_id))
                inventory = fetch_one(conn, """
                    SELECT product_id, quantity_on_hand, quantity_reserved
                    FROM product_inventories
                    WHERE id = %s
                """, (inventory_id,))
                if (
                    not inventory
                    or int(inventory["product_id"]) != product_id
                    or int(inventory["quantity_on_hand"]) != stock_per_fixture
                    or int(inventory["quantity_reserved"]) != 0
                ):
                    raise RuntimeError(
                        f"Could not verify inventory row {inventory_id} was reset "
                        f"to {stock_per_fixture}/0"
                    )

                execute(conn, """
                    INSERT INTO recovery_lab_fixture (
                        fixture_name, coupon_id, product_id, product_inventory_id,
                        user_id, billing_address_id, shipping_address_id, shipping_method_id,
                        initial_quantity_on_hand, initial_quantity_reserved,
                        initial_coupon_limit, initial_coupon_used, initial_coupon_reserved
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, 0, %s, 0, 0)
                """, (
                    fixture_name, coupon_id, product_id, inventory_id,
                    template["user_id"], template["billing_address_id"],
                    template["shipping_address_id"], template["shipping_method_id"],
                    stock_per_fixture, coupon_limit,
                ))
                created.append({
                    "fixture_name": fixture_name,
                    "coupon_code": coupon_code,
                    "coupon_id": coupon_id,
                    "product_id": product_id,
                    "product_inventory_id": inventory_id,
                    "warehouse_id": int(candidate["warehouse_id"]),
                    "product_price": str(candidate["product_price"]),
                    "initial_quantity_on_hand": stock_per_fixture,
                    "initial_coupon_limit": coupon_limit,
                })
            commit(conn)
        except Exception:
            rollback(conn)
            raise

        return {
            "engine": engine,
            "created_count": len(created),
            "fixture_prefix": fixture_prefix,
            "fixtures": created,
            "note": "Each worker fixture has a distinct inventory row and coupon to prevent paused uncommitted workers blocking one another.",
        }
    finally:
        conn.close()


def fixture_snapshot(conn, fixture_name: str, request_id: str) -> dict:
    f = fetch_one(conn, """
        SELECT f.fixture_name, f.coupon_id, f.product_id, f.product_inventory_id,
               f.initial_quantity_on_hand, f.initial_quantity_reserved,
               f.initial_coupon_limit, f.initial_coupon_used, f.initial_coupon_reserved,
               pi.quantity_on_hand, pi.quantity_reserved,
               dc.code AS coupon_code, dc.usage_limit, dc.used_count, dc.reserved_count,
               dc.usage_limit - dc.used_count - dc.reserved_count AS coupon_remaining
        FROM recovery_lab_fixture f
        JOIN product_inventories pi ON pi.id = f.product_inventory_id
        JOIN discount_coupons dc ON dc.id = f.coupon_id
        WHERE f.fixture_name = %s
    """, (fixture_name,))
    if not f:
        raise RuntimeError(f"Fixture {fixture_name!r} does not exist")

    orders, _, _ = execute(conn, """
        SELECT o.id, s.status_name AS order_status
        FROM orders o
        JOIN order_statuses s ON s.id = o.order_status_id
        WHERE o.client_request_id = %s
        ORDER BY o.id
    """, (request_id,))
    order_id = int(orders[0]["id"]) if orders else None
    if order_id is None:
        item_count = payment_count = redemption_count = reservation_count = 0
        payment_statuses: list[str] = []
        redemption_statuses: list[str] = []
        reservation_statuses: list[str] = []
    else:
        item_count = int(fetch_one(conn,
            "SELECT COUNT(*) AS n FROM order_items WHERE order_id = %s", (order_id,))["n"])
        payment_count = int(fetch_one(conn,
            "SELECT COUNT(*) AS n FROM payments WHERE order_id = %s", (order_id,))["n"])
        redemption_count = int(fetch_one(conn,
            "SELECT COUNT(*) AS n FROM coupon_redemptions WHERE order_id = %s", (order_id,))["n"])
        reservation_count = int(fetch_one(conn, """
            SELECT COUNT(*) AS n
            FROM inventory_reservations ir
            JOIN order_items oi ON oi.id = ir.order_item_id
            WHERE oi.order_id = %s
        """, (order_id,))["n"])
        payment_rows, _, _ = execute(conn,
            "SELECT status FROM payments WHERE order_id = %s ORDER BY id", (order_id,))
        redemption_rows, _, _ = execute(conn,
            "SELECT status FROM coupon_redemptions WHERE order_id = %s", (order_id,))
        reservation_rows, _, _ = execute(conn, """
            SELECT ir.status
            FROM inventory_reservations ir
            JOIN order_items oi ON oi.id = ir.order_item_id
            WHERE oi.order_id = %s
            ORDER BY ir.order_item_id, ir.product_inventory_id
        """, (order_id,))
        payment_statuses = [str(r["status"]) for r in payment_rows]
        redemption_statuses = [str(r["status"]) for r in redemption_rows]
        reservation_statuses = [str(r["status"]) for r in reservation_rows]

    lab_orders_count = int(fetch_one(conn, """
        SELECT COUNT(*) AS n
        FROM orders
        WHERE client_request_id LIKE %s AND coupon_id = %s
    """, ("CRLAB:%", f["coupon_id"]))["n"])

    return {
        "fixture_name": fixture_name,
        "request_id": request_id,
        "fixture_lab_orders_count": lab_orders_count,
        "coupon_code": f["coupon_code"],
        "coupon_id": int(f["coupon_id"]),
        "product_id": int(f["product_id"]),
        "product_inventory_id": int(f["product_inventory_id"]),
        "order_count": len(orders),
        "order_id": order_id,
        "order_status": orders[0]["order_status"] if orders else None,
        "order_items_count": item_count,
        "payments_count": payment_count,
        "payment_statuses": payment_statuses,
        "coupon_redemptions_count": redemption_count,
        "coupon_redemption_statuses": redemption_statuses,
        "inventory_reservations_count": reservation_count,
        "inventory_reservation_statuses": reservation_statuses,
        "quantity_on_hand": int(f["quantity_on_hand"]),
        "quantity_reserved": int(f["quantity_reserved"]),
        "coupon_usage_limit": int(f["usage_limit"]),
        "coupon_used_count": int(f["used_count"]),
        "coupon_reserved_count": int(f["reserved_count"]),
        "coupon_remaining": int(f["coupon_remaining"]),
        "initial_quantity_on_hand": int(f["initial_quantity_on_hand"]),
        "initial_quantity_reserved": int(f["initial_quantity_reserved"]),
        "initial_coupon_limit": int(f["initial_coupon_limit"]),
        "initial_coupon_used": int(f["initial_coupon_used"]),
        "initial_coupon_reserved": int(f["initial_coupon_reserved"]),
    }


def expected_snapshot(worker: dict) -> dict:
    state = worker["expected_state"]
    q = int(worker["quantity"])
    stock = int(worker["initial_quantity_on_hand"])
    reserved = int(worker["initial_quantity_reserved"])
    limit = int(worker["initial_coupon_limit"])
    used = int(worker["initial_coupon_used"])
    coupon_reserved = int(worker["initial_coupon_reserved"])

    if state == "baseline":
        return {
            "order_count": 0, "order_status": None,
            "order_items_count": 0, "payments_count": 0,
            "payment_statuses": [], "coupon_redemptions_count": 0,
            "coupon_redemption_statuses": [], "inventory_reservations_count": 0,
            "inventory_reservation_statuses": [],
            "quantity_on_hand": stock, "quantity_reserved": reserved,
            "coupon_usage_limit": limit, "coupon_used_count": used,
            "coupon_reserved_count": coupon_reserved,
            "coupon_remaining": limit - used - coupon_reserved,
        }
    if state == "pending":
        return {
            "order_count": 1, "order_status": "pending",
            "order_items_count": 1, "payments_count": 0,
            "payment_statuses": [], "coupon_redemptions_count": 1,
            "coupon_redemption_statuses": ["reserved"],
            "inventory_reservations_count": 1,
            "inventory_reservation_statuses": ["reserved"],
            "quantity_on_hand": stock, "quantity_reserved": reserved + q,
            "coupon_usage_limit": limit, "coupon_used_count": used,
            "coupon_reserved_count": coupon_reserved + 1,
            "coupon_remaining": limit - used - coupon_reserved - 1,
        }
    if state == "paid":
        return {
            "order_count": 1, "order_status": "paid",
            "order_items_count": 1, "payments_count": 1,
            "payment_statuses": ["completed"], "coupon_redemptions_count": 1,
            "coupon_redemption_statuses": ["redeemed"],
            "inventory_reservations_count": 1,
            "inventory_reservation_statuses": ["committed"],
            "quantity_on_hand": stock - q, "quantity_reserved": reserved,
            "coupon_usage_limit": limit, "coupon_used_count": used + 1,
            "coupon_reserved_count": coupon_reserved,
            "coupon_remaining": limit - used - 1 - coupon_reserved,
        }
    raise ValueError(f"Unknown expected state {state!r}")


def verify_worker_snapshot(worker: dict, actual: dict) -> dict:
    expected = expected_snapshot(worker)
    checks = {key: actual.get(key) == value for key, value in expected.items()}
    checks["coupon_counter_nonnegative"] = (
        actual["coupon_used_count"] >= 0 and actual["coupon_reserved_count"] >= 0
        and actual["coupon_remaining"] >= 0
    )
    checks["single_order_for_request"] = actual["order_count"] <= 1
    result = {
        **worker,
        "actual_order_status": actual["order_status"],
        "actual_order_id": actual["order_id"],
        "expected": expected,
        "actual": {key: actual.get(key) for key in expected},
        "checks": checks,
        "passed": all(checks.values()),
    }
    return result


def _write_json(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=2, ensure_ascii=False, default=str), encoding="utf-8")


def _write_snapshot_csv(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if not rows:
        return
    scalar_rows = []
    for row in rows:
        scalar_rows.append({
            key: json.dumps(value, ensure_ascii=False) if isinstance(value, (list, dict)) else value
            for key, value in row.items()
        })
    with path.open("w", encoding="utf-8-sig", newline="") as fp:
        writer = csv.DictWriter(fp, fieldnames=list(scalar_rows[0].keys()))
        writer.writeheader()
        writer.writerows(scalar_rows)


def _manifest_path(results_dir: str | Path, engine: str, run_id: str) -> Path:
    return Path(results_dir) / f"{engine}_{safe_segment(run_id)}" / "manifest.json"


def _load_manifest(results_dir: str | Path, engine: str, run_id: str) -> tuple[dict, Path]:
    path = _manifest_path(results_dir, engine, run_id)
    if not path.exists():
        raise FileNotFoundError(f"Batch manifest not found: {path}")
    return json.loads(path.read_text(encoding="utf-8")), path


def _capture_many(conn, workers: list[dict]) -> list[dict]:
    return [fixture_snapshot(conn, w["fixture_name"], w["request_id"]) for w in workers]


def _check_baseline(worker: dict, snapshot: dict) -> list[str]:
    issues = []
    if snapshot["order_count"] != 0:
        issues.append("request_id already has an order; reset the fixture/request before this batch")
    if snapshot["fixture_lab_orders_count"] != 0:
        issues.append("fixture still has CRLAB orders from an earlier trial; run batch reset first")
    if snapshot["quantity_on_hand"] != snapshot["initial_quantity_on_hand"]:
        issues.append("inventory quantity_on_hand is not at fixture baseline")
    if snapshot["quantity_reserved"] != snapshot["initial_quantity_reserved"]:
        issues.append("inventory quantity_reserved is not at fixture baseline")
    if snapshot["coupon_usage_limit"] != snapshot["initial_coupon_limit"]:
        issues.append("coupon usage_limit is not at fixture baseline")
    if snapshot["coupon_used_count"] != snapshot["initial_coupon_used"]:
        issues.append("coupon used_count is not at fixture baseline")
    if snapshot["coupon_reserved_count"] != snapshot["initial_coupon_reserved"]:
        issues.append("coupon reserved_count is not at fixture baseline")
    return issues


def _write_expected_matrix(path: Path, workers: list[dict]) -> None:
    rows = []
    for w in workers:
        rows.append({
            "worker_id": w["worker_id"],
            "fixture_name": w["fixture_name"],
            "request_id": w["request_id"],
            "phase": w["phase"],
            "quantity": w["quantity"],
            "failpoint": w["failpoint"],
            "transaction_state_at_crash": w["crash_transaction_state"],
            "recovery_action_expected": w["recovery_action"],
            "expected_state_after_recovery": w["expected_state"],
        })
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8-sig", newline="") as fp:
        writer = csv.DictWriter(fp, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)


def batch_reset(engine: str, workers: list[dict]) -> dict:
    conn = connect(engine)
    fixture_names = [w["fixture_name"] for w in workers]
    marks = ",".join(["%s"] * len(fixture_names))
    try:
        fixtures, _, _ = execute(conn, f"""
            SELECT fixture_name, coupon_id, product_inventory_id,
                   initial_quantity_on_hand, initial_quantity_reserved,
                   initial_coupon_limit, initial_coupon_used, initial_coupon_reserved
            FROM recovery_lab_fixture
            WHERE fixture_name IN ({marks})
        """, tuple(fixture_names))
        if len(fixtures) != len(fixture_names):
            found = {f["fixture_name"] for f in fixtures}
            missing = sorted(set(fixture_names) - found)
            raise RuntimeError(f"Missing fixture(s): {missing}")

        begin(conn, engine)
        try:
            order_filter = f"client_request_id LIKE %s AND coupon_id IN (SELECT coupon_id FROM recovery_lab_fixture WHERE fixture_name IN ({marks}))"
            order_params = ("CRLAB:%", *fixture_names)
            execute(conn, f"""
                DELETE FROM shipments
                WHERE order_id IN (SELECT id FROM orders WHERE {order_filter})
            """, order_params)
            execute(conn, f"""
                DELETE FROM payments
                WHERE order_id IN (SELECT id FROM orders WHERE {order_filter})
            """, order_params)
            execute(conn, f"""
                DELETE FROM coupon_redemptions
                WHERE order_id IN (SELECT id FROM orders WHERE {order_filter})
            """, order_params)
            execute(conn, f"""
                DELETE FROM inventory_reservations
                WHERE order_item_id IN (
                    SELECT oi.id
                    FROM order_items oi
                    JOIN orders o ON o.id = oi.order_id
                    WHERE o.client_request_id LIKE %s
                      AND o.coupon_id IN (
                          SELECT coupon_id FROM recovery_lab_fixture
                          WHERE fixture_name IN ({marks})
                      )
                )
            """, order_params)
            execute(conn, f"""
                DELETE FROM order_items
                WHERE order_id IN (
                    SELECT id FROM orders
                    WHERE {order_filter}
                )
            """, order_params)
            execute(conn, f"DELETE FROM orders WHERE {order_filter}", order_params)

            for f in fixtures:
                execute(conn, """
                    UPDATE product_inventories
                    SET quantity_on_hand = %s, quantity_reserved = %s
                    WHERE id = %s
                """, (f["initial_quantity_on_hand"], f["initial_quantity_reserved"], f["product_inventory_id"]))
                execute(conn, """
                    UPDATE discount_coupons
                    SET usage_limit = %s, used_count = %s,
                        reserved_count = %s, is_active = TRUE
                    WHERE id = %s
                """, (f["initial_coupon_limit"], f["initial_coupon_used"],
                      f["initial_coupon_reserved"], f["coupon_id"]))
            commit(conn)
        except Exception:
            rollback(conn)
            raise
        return {"engine": engine, "fixtures_reset": len(fixtures), "deleted_lab_orders_for_fixture_coupons": True}
    finally:
        conn.close()


def delete_fixtures(engine: str, fixture_prefix: str) -> dict:
    if not fixture_prefix or len(fixture_prefix) > 48:
        raise ValueError("fixture_prefix must contain 1-48 characters")

    conn = connect(engine)
    try:
        fixtures, _, _ = execute(conn, """
            SELECT fixture_name, coupon_id, product_inventory_id,
                   initial_quantity_on_hand, initial_quantity_reserved,
                   initial_coupon_limit, initial_coupon_used, initial_coupon_reserved
            FROM recovery_lab_fixture
        """)
    finally:
        conn.close()

    fixture_pattern = re.compile(re.escape(fixture_prefix) + r"_\d{4}\Z")
    selected = [
        fixture for fixture in fixtures
        if fixture_pattern.fullmatch(fixture["fixture_name"])
    ]
    if not selected:
        raise RuntimeError(f"No fixtures found for prefix {fixture_prefix!r}")

    batch_reset(engine, [{"fixture_name": f["fixture_name"]} for f in selected])

    fixture_names = [f["fixture_name"] for f in selected]
    coupon_ids = [f["coupon_id"] for f in selected]
    fixture_marks = ", ".join(["%s"] * len(fixture_names))
    coupon_marks = ", ".join(["%s"] * len(coupon_ids))

    conn = connect(engine)
    try:
        begin(conn, engine)
        try:
            _, fixture_count, _ = execute(conn, f"""
                DELETE FROM recovery_lab_fixture
                WHERE fixture_name IN ({fixture_marks})
            """, tuple(fixture_names))
            if fixture_count != len(fixture_names):
                raise RuntimeError(
                    f"Deleted {fixture_count} of {len(fixture_names)} requested fixtures"
                )

            _, coupon_count, _ = execute(conn, f"""
                DELETE FROM discount_coupons
                WHERE id IN ({coupon_marks})
            """, tuple(coupon_ids))
            if coupon_count != len(coupon_ids):
                raise RuntimeError(
                    f"Deleted {coupon_count} of {len(coupon_ids)} fixture coupons"
                )
            commit(conn)
        except Exception:
            rollback(conn)
            raise
    finally:
        conn.close()

    return {
        "engine": engine,
        "fixture_prefix": fixture_prefix,
        "fixtures_deleted": fixture_count,
        "coupons_deleted": coupon_count,
        "product_inventory_rows_kept": True,
    }


def _worker_ready_path(signals_dir: Path, run_id: str, worker: dict) -> Path:
    stem = f"{safe_segment(run_id)}__{safe_segment(worker['worker_id'])}__{safe_segment(worker['failpoint'])}"
    return signals_dir / f"{stem}.ready.json"


def _worker_continue_path(signals_dir: Path, run_id: str, worker: dict) -> Path:
    stem = f"{safe_segment(run_id)}__{safe_segment(worker['worker_id'])}__{safe_segment(worker['failpoint'])}"
    return signals_dir / f"{stem}.continue"


def _wait_for_condition(workers: list[dict], predicate, *, timeout: float, interval: float = 0.2,
                        description: str) -> None:
    deadline = time.monotonic() + timeout
    while True:
        if all(predicate(w) for w in workers):
            return
        failed = []
        for w in workers:
            proc = w.get("_process")
            if proc is not None and proc.poll() is not None and not predicate(w):
                failed.append(f"{w['worker_id']} exited with code {proc.returncode}")
        if failed:
            raise RuntimeError(f"Workers exited before {description}: " + "; ".join(failed))
        if time.monotonic() >= deadline:
            missing = [w["worker_id"] for w in workers if not predicate(w)]
            raise TimeoutError(f"Timed out waiting for {description}; pending workers: {missing}")
        time.sleep(interval)


def _read_event_names(path: Path) -> set[str]:
    names: set[str] = set()
    if not path.exists():
        return names
    with path.open("r", encoding="utf-8") as fp:
        for line in fp:
            try:
                names.add(json.loads(line).get("event", ""))
            except json.JSONDecodeError:
                continue
    return names


def _validate_worker_failpoint_evidence(worker: dict) -> None:
    event_log = Path(worker["event_log"])
    ready_file = Path(worker["ready_file"])
    if not ready_file.exists():
        raise RuntimeError(f"Worker {worker['worker_id']} has no failpoint ready file")
    ready = json.loads(ready_file.read_text(encoding="utf-8"))
    if ready.get("request_id") != worker["request_id"]:
        raise RuntimeError(f"Worker {worker['worker_id']} ready-file request_id mismatch")
    if ready.get("failpoint") != worker["failpoint"]:
        raise RuntimeError(f"Worker {worker['worker_id']} reached {ready.get('failpoint')}, expected {worker['failpoint']}")
    events = _read_event_names(event_log)
    if "FAILPOINT_REACHED" not in events:
        raise RuntimeError(f"Worker {worker['worker_id']} did not log FAILPOINT_REACHED")
    if worker["failpoint"].startswith("T2_"):
        if "T1_COMMIT_ACK" not in events or "T2_BEGIN_ACK" not in events:
            raise RuntimeError(f"Worker {worker['worker_id']} reached a T2 failpoint without a confirmed T1 COMMIT and T2 BEGIN")
    elif worker["failpoint"] == "T1_AFTER_COMMIT":
        if "T1_COMMIT_ACK" not in events:
            raise RuntimeError(f"Worker {worker['worker_id']} reached T1_AFTER_COMMIT without T1_COMMIT_ACK")
    else:
        if "T1_COMMIT_ACK" in events:
            raise RuntimeError(f"Worker {worker['worker_id']} has T1_COMMIT_ACK despite a pre-COMMIT T1 failpoint")
    if worker["failpoint"] == "T2_AFTER_COMMIT" and "T2_COMMIT_ACK" not in events:
        raise RuntimeError(f"Worker {worker['worker_id']} reached T2_AFTER_COMMIT without T2_COMMIT_ACK")
    if worker["failpoint"].startswith("T2_") and worker["failpoint"] != "T2_AFTER_COMMIT" and "T2_COMMIT_ACK" in events:
        raise RuntimeError(f"Worker {worker['worker_id']} has T2_COMMIT_ACK despite a pre-COMMIT T2 failpoint")


def batch_start(engine: str, csv_path: str | Path, run_id: str, *,
                main_script: str | Path, results_dir: str | Path = "results/batches",
                ready_timeout: float = 180.0, wait_timeout: float = 3600.0) -> dict:
    if not re.fullmatch(r"[A-Za-z0-9_.-]{1,32}", run_id):
        raise ValueError("run_id must contain 1-32 letters, numbers, dot, underscore or hyphen")
    workers = read_worker_plan(csv_path, run_id)
    run_dir = Path(results_dir) / f"{engine}_{safe_segment(run_id)}"
    signals_dir = run_dir / "signals"
    barrier_dir = run_dir / "start_barrier"
    logs_dir = run_dir / "logs"
    stdout_dir = run_dir / "stdout"
    for directory in (run_dir, signals_dir, barrier_dir, logs_dir, stdout_dir):
        directory.mkdir(parents=True, exist_ok=True)
    initialize_timeline(run_dir, engine=engine, run_id=run_id)

    # Remove stale batch controls for this run ID, never the event logs from previous runs.
    for path in signals_dir.glob("*.ready.json"):
        path.unlink()
    for path in signals_dir.glob("*.continue"):
        path.unlink()
    go_file = barrier_dir / f"{safe_segment(run_id)}.GO"
    if go_file.exists():
        go_file.unlink()
    for path in barrier_dir.glob("*.connected.json"):
        path.unlink()

    conn = connect(engine)
    try:
        baseline_rows = _capture_many(conn, workers)
        for worker, snapshot in zip(workers, baseline_rows):
            issues = _check_baseline(worker, snapshot)
            if issues:
                raise RuntimeError(
                    f"Fixture {worker['fixture_name']} is not clean: " + "; ".join(issues)
                    + ". Run batch reset first."
                )
            # Freeze the expected baseline into the external batch manifest.
            worker.update({
                "initial_quantity_on_hand": snapshot["initial_quantity_on_hand"],
                "initial_quantity_reserved": snapshot["initial_quantity_reserved"],
                "initial_coupon_limit": snapshot["initial_coupon_limit"],
                "initial_coupon_used": snapshot["initial_coupon_used"],
                "initial_coupon_reserved": snapshot["initial_coupon_reserved"],
                "coupon_code": snapshot["coupon_code"],
                "product_id": snapshot["product_id"],
                "product_inventory_id": snapshot["product_inventory_id"],
            })
    finally:
        conn.close()

    _write_snapshot_csv(run_dir / "snapshot_baseline.csv", baseline_rows)
    _write_expected_matrix(run_dir / "worker_expectations.csv", workers)

    child_records: list[dict] = []
    try:
        for worker in workers:
            event_log = logs_dir / f"events_{safe_segment(worker['worker_id'])}.jsonl"
            stdout_log = stdout_dir / f"worker_{safe_segment(worker['worker_id'])}.log"
            if event_log.exists():
                event_log.unlink()
            command = [
                sys.executable, str(Path(main_script).resolve()), "run",
                "--engine", engine,
                "--phase", worker["phase"],
                "--run-id", run_id,
                "--worker-id", worker["worker_id"],
                "--request-id", worker["request_id"],
                "--fixture", worker["fixture_name"],
                "--quantity", str(worker["quantity"]),
                "--payment-method", worker["payment_method"],
                "--failpoint", worker["failpoint"],
                "--signals-dir", str(signals_dir.resolve()),
                "--event-log", str(event_log.resolve()),
                "--wait-timeout", str(wait_timeout),
                "--barrier-dir", str(barrier_dir.resolve()),
            ]
            out_fp = stdout_log.open("w", encoding="utf-8")
            try:
                proc = subprocess.Popen(
                    command,
                    cwd=str(Path(main_script).resolve().parent),
                    stdout=out_fp,
                    stderr=subprocess.STDOUT,
                    env=os.environ.copy(),
                )
            finally:
                out_fp.close()
            worker_copy = dict(worker)
            worker_copy.update({
                "pid": proc.pid,
                "event_log": str(event_log.resolve()),
                "stdout_log": str(stdout_log.resolve()),
                "ready_file": str(_worker_ready_path(signals_dir, run_id, worker)),
                "continue_file": str(_worker_continue_path(signals_dir, run_id, worker)),
                "connected_file": str(barrier_dir / f"{safe_segment(worker['worker_id'])}.connected.json"),
                "_process": proc,
            })
            child_records.append(worker_copy)

        _wait_for_condition(
            child_records,
            lambda w: Path(w["connected_file"]).exists(),
            timeout=ready_timeout,
            description="all workers to connect at the start barrier",
        )
        go_file.write_text(json.dumps({"run_id": run_id, "released_at": utc_now()}, indent=2), encoding="utf-8")

        _wait_for_condition(
            child_records,
            lambda w: Path(w["ready_file"]).exists(),
            timeout=ready_timeout,
            description="all workers to reach their configured failpoints",
        )
        for worker in child_records:
            _validate_worker_failpoint_evidence(worker)

        # Capture a second-session, committed-visible snapshot while workers are paused.
        # Uncommitted changes are intentionally invisible here; worker JSONL proves SQL milestones.
        conn = connect(engine)
        try:
            precrash_rows = _capture_many(conn, workers)
        finally:
            conn.close()
        _write_snapshot_csv(run_dir / "snapshot_precrash_visible.csv", precrash_rows)
        _write_json(run_dir / "workers_resolved.json", workers)

        manifest_workers = []
        for w in child_records:
            manifest_workers.append({k: v for k, v in w.items() if k != "_process"})
        manifest = {
            "engine": engine,
            "run_id": run_id,
            "state": "AWAITING_CRASH_AND_RESTART",
            "created_at": utc_now(),
            "csv_source": str(Path(csv_path).resolve()),
            "run_directory": str(run_dir.resolve()),
            "signals_dir": str(signals_dir.resolve()),
            "barrier_dir": str(barrier_dir.resolve()),
            "go_file": str(go_file.resolve()),
            "worker_count": len(workers),
            "baseline_snapshot": str((run_dir / "snapshot_baseline.csv").resolve()),
            "precrash_snapshot": str((run_dir / "snapshot_precrash_visible.csv").resolve()),
            "expected_matrix": str((run_dir / "worker_expectations.csv").resolve()),
            "workers": manifest_workers,
            "method_note": "Each worker uses a distinct fixture inventory row and coupon. Pre-crash snapshot is committed-visible state from a separate connection.",
        }
        manifest_path = _manifest_path(results_dir, engine, run_id)
        _write_json(manifest_path, manifest)
        return {
            "ok": True,
            "state": manifest["state"],
            "engine": engine,
            "run_id": run_id,
            "worker_count": len(workers),
            "manifest": str(manifest_path.resolve()),
            "baseline_snapshot": manifest["baseline_snapshot"],
            "precrash_snapshot": manifest["precrash_snapshot"],
            "expected_matrix": manifest["expected_matrix"],
            "message": "All workers reached their configured failpoints. Crash and restart the disposable DB server, then run batch release.",
        }
    except Exception:
        # Abort safely if the full worker barrier was not reached. Do not treat this as a crash experiment.
        go_file.write_text(json.dumps({"run_id": run_id, "abort": True}), encoding="utf-8")
        ready_deadline = time.monotonic() + 10
        while time.monotonic() < ready_deadline:
            for w in child_records:
                if w["_process"].poll() is None and not Path(w["ready_file"]).exists():
                    continue
            if all(w["_process"].poll() is not None or Path(w["ready_file"]).exists()
                   for w in child_records):
                break
            time.sleep(0.2)
        # Only signal workers after their ready file exists; pause_at_failpoint removes stale signals on entry.
        for w in child_records:
            if Path(w["ready_file"]).exists():
                Path(w["continue_file"]).touch(exist_ok=True)
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline and any(w["_process"].poll() is None for w in child_records):
            time.sleep(0.2)
        for w in child_records:
            if w["_process"].poll() is None:
                w["_process"].terminate()
        raise


def batch_release(engine: str, run_id: str, *, results_dir: str | Path = "results/batches",
                  confirm_db_restarted: bool = False, timeout: float = 60.0) -> dict:
    if not confirm_db_restarted:
        raise ValueError("Refusing to release workers. Add --confirm-db-restarted only after crash and restart are complete.")
    manifest, manifest_path = _load_manifest(results_dir, engine, run_id)
    if manifest.get("state") != "AWAITING_CRASH_AND_RESTART":
        raise RuntimeError(f"Batch state is {manifest.get('state')!r}; expected AWAITING_CRASH_AND_RESTART")

    run_dir = Path(manifest["run_directory"])
    poll_interval = 1.0
    probe_started_at = utc_now()
    probe_started_monotonic_ns = time.monotonic_ns()
    probe_completed_at = probe_started_at
    probe_completed_monotonic_ns = probe_started_monotonic_ns
    attempts = 0
    last_error = None
    ready = False
    readiness_deadline = time.monotonic() + timeout
    while True:
        attempts += 1
        conn = None
        try:
            conn = connect(engine)
            row = fetch_one(conn, "SELECT 1 AS ready")
            if not row or int(row["ready"]) != 1:
                raise RuntimeError("Database health query SELECT 1 did not return 1")
            probe_completed_at = utc_now()
            probe_completed_monotonic_ns = time.monotonic_ns()
            ready = True
            break
        except Exception as exc:
            last_error = f"{type(exc).__name__}: {exc}"
            probe_completed_at = utc_now()
            probe_completed_monotonic_ns = time.monotonic_ns()
        finally:
            if conn is not None:
                conn.close()
        if time.monotonic() >= readiness_deadline:
            break
        time.sleep(min(poll_interval, max(0.0, readiness_deadline - time.monotonic())))

    record_readiness(
        run_dir,
        engine=engine,
        run_id=run_id,
        probe_started_at=probe_started_at,
        probe_completed_at=probe_completed_at,
        probe_started_monotonic_ns=probe_started_monotonic_ns,
        probe_completed_monotonic_ns=probe_completed_monotonic_ns,
        poll_interval_seconds=poll_interval,
        attempt_count=attempts,
        successful=ready,
        last_error=last_error,
    )
    if not ready:
        raise RuntimeError(f"Database did not pass SELECT 1 readiness check: {last_error}")

    record_event(run_dir, engine=engine, run_id=run_id, event="workers_release_initiated")
    for worker in manifest["workers"]:
        Path(worker["continue_file"]).touch(exist_ok=True)

    deadline = time.monotonic() + timeout
    pending: list[str] = []
    while time.monotonic() < deadline:
        pending = []
        for worker in manifest["workers"]:
            events = _read_event_names(Path(worker["event_log"]))
            if "WORKER_STOPPED_AT_FAILPOINT" not in events:
                pending.append(worker["worker_id"])
        if not pending:
            break
        time.sleep(0.2)
    if pending:
        raise TimeoutError(f"Workers did not exit after release: {pending}")

    record_event(run_dir, engine=engine, run_id=run_id, event="workers_release_completed")
    manifest["state"] = "WORKERS_RELEASED_AFTER_RESTART"
    manifest["released_at"] = utc_now()
    _write_json(manifest_path, manifest)
    return {"ok": True, "state": manifest["state"], "released_workers": len(manifest["workers"]),
            "message": "All workers exited at their failpoints without issuing further SQL. Run batch verify now."}


def _batch_verify(engine: str, run_id: str, *, results_dir: str | Path = "results/batches") -> dict:
    manifest, manifest_path = _load_manifest(results_dir, engine, run_id)
    if manifest.get("state") not in {"WORKERS_RELEASED_AFTER_RESTART", "VERIFICATION_FAILED"}:
        raise RuntimeError(
            f"Batch state is {manifest.get('state')!r}; run batch release after database restart first."
        )
    workers = manifest["workers"]
    conn = connect(engine)
    try:
        after_rows = _capture_many(conn, workers)
    finally:
        conn.close()

    run_dir = Path(manifest["run_directory"])
    _write_snapshot_csv(run_dir / "snapshot_after_recovery.csv", after_rows)
    precrash_rows = list(csv.DictReader(Path(manifest["precrash_snapshot"]).open("r", encoding="utf-8-sig", newline="")))
    pre_by_request = {row["request_id"]: row for row in precrash_rows}

    results = []
    for worker, actual in zip(workers, after_rows):
        result = verify_worker_snapshot(worker, actual)
        pre = pre_by_request.get(worker["request_id"], {})
        result["precrash_visible_order_status"] = pre.get("order_status")
        result["post_recovery_order_status"] = actual.get("order_status")
        result["precrash_visible_quantity_on_hand"] = pre.get("quantity_on_hand")
        result["post_recovery_quantity_on_hand"] = actual.get("quantity_on_hand")
        result["precrash_visible_quantity_reserved"] = pre.get("quantity_reserved")
        result["post_recovery_quantity_reserved"] = actual.get("quantity_reserved")
        result["precrash_visible_coupon_used_count"] = pre.get("coupon_used_count")
        result["post_recovery_coupon_used_count"] = actual.get("coupon_used_count")
        result["precrash_visible_coupon_reserved_count"] = pre.get("coupon_reserved_count")
        result["post_recovery_coupon_reserved_count"] = actual.get("coupon_reserved_count")
        results.append(result)

    # Aggregate comparison over isolated fixtures.
    aggregate_expected = {
        "worker_count": len(workers),
        "baseline_workers": sum(1 for w in workers if w["expected_state"] == "baseline"),
        "pending_workers": sum(1 for w in workers if w["expected_state"] == "pending"),
        "paid_workers": sum(1 for w in workers if w["expected_state"] == "paid"),
        "total_quantity_on_hand": sum(expected_snapshot(w)["quantity_on_hand"] for w in workers),
        "total_quantity_reserved": sum(expected_snapshot(w)["quantity_reserved"] for w in workers),
        "total_coupon_used_count": sum(expected_snapshot(w)["coupon_used_count"] for w in workers),
        "total_coupon_reserved_count": sum(expected_snapshot(w)["coupon_reserved_count"] for w in workers),
        "total_payments": sum(expected_snapshot(w)["payments_count"] for w in workers),
    }
    aggregate_actual = {
        "worker_count": len(after_rows),
        "baseline_workers": sum(1 for r in after_rows if r["order_status"] is None),
        "pending_workers": sum(1 for r in after_rows if r["order_status"] == "pending"),
        "paid_workers": sum(1 for r in after_rows if r["order_status"] == "paid"),
        "total_quantity_on_hand": sum(r["quantity_on_hand"] for r in after_rows),
        "total_quantity_reserved": sum(r["quantity_reserved"] for r in after_rows),
        "total_coupon_used_count": sum(r["coupon_used_count"] for r in after_rows),
        "total_coupon_reserved_count": sum(r["coupon_reserved_count"] for r in after_rows),
        "total_payments": sum(r["payments_count"] for r in after_rows),
    }
    aggregate_checks = {k: aggregate_actual[k] == v for k, v in aggregate_expected.items()}

    flat_rows = []
    for r in results:
        expected = r["expected"]
        actual = r["actual"]
        flat = {
            "worker_id": r["worker_id"],
            "fixture_name": r["fixture_name"],
            "request_id": r["request_id"],
            "phase": r["phase"],
            "failpoint": r["failpoint"],
            "transaction_state_at_crash": r["crash_transaction_state"],
            "recovery_action_expected": r["recovery_action"],
            "expected_state_after_recovery": r["expected_state"],
            "precrash_visible_order_status": r["precrash_visible_order_status"],
            "post_recovery_order_status": r["post_recovery_order_status"],
            "expected_order_status": expected["order_status"],
            "precrash_visible_quantity_on_hand": r["precrash_visible_quantity_on_hand"],
            "post_recovery_quantity_on_hand": actual["quantity_on_hand"],
            "expected_quantity_on_hand": expected["quantity_on_hand"],
            "precrash_visible_quantity_reserved": r["precrash_visible_quantity_reserved"],
            "post_recovery_quantity_reserved": actual["quantity_reserved"],
            "expected_quantity_reserved": expected["quantity_reserved"],
            "post_recovery_coupon_used_count": actual["coupon_used_count"],
            "expected_coupon_used_count": expected["coupon_used_count"],
            "post_recovery_coupon_reserved_count": actual["coupon_reserved_count"],
            "expected_coupon_reserved_count": expected["coupon_reserved_count"],
            "post_recovery_coupon_remaining": actual["coupon_remaining"],
            "expected_coupon_remaining": expected["coupon_remaining"],
            "post_recovery_payments_count": actual["payments_count"],
            "expected_payments_count": expected["payments_count"],
            "post_recovery_payment_statuses": ";".join(actual["payment_statuses"]),
            "expected_payment_statuses": ";".join(expected["payment_statuses"]),
            "post_recovery_order_items_count": actual["order_items_count"],
            "expected_order_items_count": expected["order_items_count"],
            "post_recovery_inventory_reservations_count": actual["inventory_reservations_count"],
            "expected_inventory_reservations_count": expected["inventory_reservations_count"],
            "post_recovery_inventory_reservation_statuses": ";".join(actual["inventory_reservation_statuses"]),
            "expected_inventory_reservation_statuses": ";".join(expected["inventory_reservation_statuses"]),
            "post_recovery_coupon_redemptions_count": actual["coupon_redemptions_count"],
            "expected_coupon_redemptions_count": expected["coupon_redemptions_count"],
            "post_recovery_coupon_redemption_statuses": ";".join(actual["coupon_redemption_statuses"]),
            "expected_coupon_redemption_statuses": ";".join(expected["coupon_redemption_statuses"]),
            "verification_passed": r["passed"],
            "failed_checks": ";".join(k for k, v in r["checks"].items() if not v),
        }
        flat_rows.append(flat)

    csv_path = run_dir / "worker_recovery_comparison.csv"
    with csv_path.open("w", encoding="utf-8-sig", newline="") as fp:
        writer = csv.DictWriter(fp, fieldnames=list(flat_rows[0].keys()))
        writer.writeheader()
        writer.writerows(flat_rows)

    report = {
        "engine": engine,
        "run_id": run_id,
        "verified_at": utc_now(),
        "worker_count": len(workers),
        "passed_workers": sum(1 for r in results if r["passed"]),
        "failed_workers": sum(1 for r in results if not r["passed"]),
        "all_workers_passed": all(r["passed"] for r in results),
        "aggregate_expected": aggregate_expected,
        "aggregate_actual": aggregate_actual,
        "aggregate_checks": aggregate_checks,
        "aggregate_passed": all(aggregate_checks.values()),
        "comparison_csv": str(csv_path.resolve()),
        "baseline_snapshot": manifest["baseline_snapshot"],
        "precrash_visible_snapshot": manifest["precrash_snapshot"],
        "after_recovery_snapshot": str((run_dir / "snapshot_after_recovery.csv").resolve()),
        "worker_results": results,
        "method_note": "Pre-crash snapshots are committed-visible reads from an independent connection; uncommitted worker writes are not visible and are checked through their worker event logs plus post-recovery outcomes.",
    }
    _write_json(run_dir / "recovery_report.json", report)
    _write_json(run_dir / "worker_results.json", results)
    md_lines = [
        f"# Recovery report – {engine} / {run_id}",
        "",
        f"- Workers: {report['worker_count']}",
        f"- Passed: {report['passed_workers']}",
        f"- Failed: {report['failed_workers']}",
        f"- Aggregate checks: {'PASS' if report['aggregate_passed'] else 'FAIL'}",
        "",
        "| Worker | Fixture | Failpoint | Expected after recovery | Actual | Result |",
        "|---|---|---|---|---|---|",
    ]
    for r in results:
        md_lines.append(
            f"| {r['worker_id']} | {r['fixture_name']} | {r['failpoint']} | "
            f"{r['expected_state']} | {r['post_recovery_order_status'] or 'absent'} | "
            f"{'PASS' if r['passed'] else 'FAIL'} |"
        )
    md_lines.extend([
        "",
        "> Pre-crash snapshot is a committed-visible read from a separate connection. "
        "Changes inside an uncommitted worker transaction are not visible there; the worker event logs record the SQL milestones reached before the failpoint.",
        "",
    ])
    (run_dir / "recovery_report.md").write_text("\n".join(md_lines), encoding="utf-8")
    manifest["state"] = "VERIFIED_PASS" if report["all_workers_passed"] and report["aggregate_passed"] else "VERIFICATION_FAILED"
    manifest["verification_report"] = str((run_dir / "recovery_report.json").resolve())
    manifest["verified_at"] = report["verified_at"]
    _write_json(manifest_path, manifest)

    return {
        "ok": report["all_workers_passed"] and report["aggregate_passed"],
        "state": manifest["state"],
        "worker_count": report["worker_count"],
        "passed_workers": report["passed_workers"],
        "failed_workers": report["failed_workers"],
        "aggregate_passed": report["aggregate_passed"],
        "comparison_csv": str(csv_path.resolve()),
        "report_json": str((run_dir / "recovery_report.json").resolve()),
    }


def batch_verify(engine: str, run_id: str, *, results_dir: str | Path = "results/batches") -> dict:
    run_dir = Path(results_dir) / f"{engine}_{safe_segment(run_id)}"
    record_event(run_dir, engine=engine, run_id=run_id, event="verification_initiated")
    try:
        result = _batch_verify(engine, run_id, results_dir=results_dir)
    except Exception:
        record_event(
            run_dir,
            engine=engine,
            run_id=run_id,
            event="verification_completed",
            verification={"status": "ERROR", "verified_workers": None, "failed_workers": None},
        )
        raise
    report_path = run_dir / "recovery_report.json"
    report = json.loads(report_path.read_text(encoding="utf-8"))
    record_event(
        run_dir,
        engine=engine,
        run_id=run_id,
        event="verification_completed",
        verification={
            "status": "PASS" if result["ok"] else "FAIL",
            "verified_workers": report.get("worker_count"),
            "failed_workers": report.get("failed_workers"),
        },
    )
    return result


def generate_plan(output: str | Path, *, count: int, fixture_prefix: str = "phase3",
                  run_failpoints: list[str] | None = None, quantity_cycle: bool = True) -> dict:
    if count < 1:
        raise ValueError("count must be >= 1")
    failpoints = run_failpoints or ALL_FAILPOINTS
    if not failpoints:
        raise ValueError("At least one failpoint is required")
    invalid = [fp for fp in failpoints if fp not in (T1_FAILPOINTS | T2_FAILPOINTS)]
    if invalid:
        raise ValueError(f"Invalid failpoint(s): {invalid}")

    path = Path(output)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8-sig", newline="") as fp:
        fields = ["worker_id", "fixture_name", "phase", "failpoint", "quantity", "payment_method", "request_id"]
        writer = csv.DictWriter(fp, fieldnames=fields)
        writer.writeheader()
        for i in range(1, count + 1):
            failpoint = failpoints[(i - 1) % len(failpoints)]
            quantity = (1 + ((i - 1) % 3)) if quantity_cycle else 1
            writer.writerow({
                "worker_id": f"W{i:03d}",
                "fixture_name": f"{fixture_prefix}_{i:04d}",
                "phase": "full",
                "failpoint": failpoint,
                "quantity": quantity,
                "payment_method": "credit_card",
                "request_id": "",
            })
    return {"output": str(path.resolve()), "count": count, "failpoints_cycle": failpoints}


def load_workers_for_cli(csv_path: str | Path, run_id: str) -> list[dict]:
    return read_worker_plan(csv_path, run_id)
