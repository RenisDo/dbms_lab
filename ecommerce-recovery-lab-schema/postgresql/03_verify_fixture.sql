-- Read-only verification of the test fixture before/after a reset.
SELECT
    f.fixture_name,
    f.user_id,
    f.billing_address_id,
    f.shipping_address_id,
    f.shipping_method_id,
    p.id AS product_id,
    p.name AS product_name,
    p.is_active,
    p.price,
    pi.id AS product_inventory_id,
    pi.warehouse_id,
    pi.quantity_on_hand,
    pi.quantity_reserved,
    dc.code AS coupon_code,
    dc.usage_limit,
    dc.used_count,
    dc.reserved_count,
    dc.usage_limit - dc.used_count - dc.reserved_count AS coupon_remaining
FROM recovery_lab_fixture f
JOIN products p ON p.id = f.product_id
JOIN product_inventories pi ON pi.id = f.product_inventory_id
JOIN discount_coupons dc ON dc.id = f.coupon_id
WHERE f.fixture_name = 'crash_recovery_v1';

SELECT COUNT(*) AS lab_orders
FROM orders
WHERE client_request_id LIKE 'CRLAB:%';
