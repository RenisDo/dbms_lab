-- Reset ONLY rows created by the recovery lab.
-- Workload requests must use client_request_id beginning with 'CRLAB:'.
-- Run after each trial, before restoring the database to the same baseline.

BEGIN;

DELETE FROM shipments
WHERE order_id IN (
    SELECT id FROM orders WHERE client_request_id LIKE 'CRLAB:%'
);

DELETE FROM payments
WHERE order_id IN (
    SELECT id FROM orders WHERE client_request_id LIKE 'CRLAB:%'
);

DELETE FROM coupon_redemptions
WHERE order_id IN (
    SELECT id FROM orders WHERE client_request_id LIKE 'CRLAB:%'
);

DELETE FROM inventory_reservations
WHERE order_item_id IN (
    SELECT oi.id
    FROM order_items oi
    JOIN orders o ON o.id = oi.order_id
    WHERE o.client_request_id LIKE 'CRLAB:%'
);

DELETE FROM order_items
WHERE order_id IN (
    SELECT id FROM orders WHERE client_request_id LIKE 'CRLAB:%'
);

DELETE FROM orders
WHERE client_request_id LIKE 'CRLAB:%';

UPDATE product_inventories pi
SET quantity_on_hand = f.initial_quantity_on_hand,
    quantity_reserved = f.initial_quantity_reserved
FROM recovery_lab_fixture f
WHERE f.fixture_name = 'crash_recovery_v1'
  AND pi.id = f.product_inventory_id;

UPDATE discount_coupons dc
SET used_count = f.initial_coupon_used,
    reserved_count = f.initial_coupon_reserved,
    is_active = TRUE
FROM recovery_lab_fixture f
WHERE f.fixture_name = 'crash_recovery_v1'
  AND dc.id = f.coupon_id;

COMMIT;

SELECT id, product_id, quantity_on_hand, quantity_reserved
FROM product_inventories WHERE id = 2;
SELECT id, code, usage_limit, used_count, reserved_count
FROM discount_coupons WHERE code = 'CRASHLAB1';
SELECT COUNT(*) AS remaining_lab_orders
FROM orders WHERE client_request_id LIKE 'CRLAB:%';
