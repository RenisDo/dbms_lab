-- Recovery benchmark setup (PostgreSQL). Run once, after the dump and
-- ecommerce-recovery-lab-schema/postgresql/01_schema_setup.sql, while building the golden snapshot.
BEGIN;

-- 1) Long runs must not hit business limits: raise the on-hand ceiling and restock.
ALTER TABLE product_inventories DROP CONSTRAINT ck_product_inventories_quantity_on_hand;
ALTER TABLE product_inventories ADD CONSTRAINT ck_product_inventories_quantity_on_hand
    CHECK (quantity_on_hand BETWEEN 0 AND 10000000);
UPDATE product_inventories SET quantity_on_hand = 1000000;

-- 2) Pool of 9,999 bench coupons (code varchar(9): BENCH0001..BENCH9999). Large enough that
--    concurrent checkouts rarely lock the same coupon row (100 coupons made W1 lock-bound).
INSERT INTO discount_coupons (code, discount_type, discount_value, ends_at, is_active,
                              min_purchase_amount, starts_at, usage_limit, used_count, reserved_count)
SELECT 'BENCH' || lpad(g::text, 4, '0'), 'fixed_amount', 10.00,
       TIMESTAMP '2030-12-31 23:59:59', TRUE, 0, TIMESTAMP '2026-01-01 00:00:00',
       10000000, 0, 0
FROM generate_series(1, 9999) AS g;

-- 3) Indexes needed by verification joins (MySQL creates the FK index itself).
CREATE INDEX ix_order_items_order_id ON order_items (order_id);
CREATE INDEX ix_inventory_reservations_order_item ON inventory_reservations (order_item_id);

-- 4) Baselines for the global invariants (spec section 8).
CREATE TABLE bench_baseline (
    inventory_id INTEGER PRIMARY KEY,
    initial_on_hand INTEGER NOT NULL
);
INSERT INTO bench_baseline SELECT id, quantity_on_hand FROM product_inventories;

CREATE TABLE bench_coupon_baseline (
    coupon_id INTEGER PRIMARY KEY,
    initial_used INTEGER NOT NULL
);
INSERT INTO bench_coupon_baseline
SELECT id, used_count FROM discount_coupons WHERE code LIKE 'BENCH%';

-- 5) W2 table: 1,000,000 rows, inventory-like columns + ~200 B padding.
CREATE TABLE bench_stock (
    id INTEGER PRIMARY KEY,
    product_id INTEGER NOT NULL,
    warehouse_id INTEGER NOT NULL,
    quantity_on_hand INTEGER NOT NULL,
    quantity_reserved INTEGER NOT NULL,
    version INTEGER NOT NULL,
    updated_by VARCHAR(64) NOT NULL,
    pad CHAR(200) NOT NULL
);
INSERT INTO bench_stock
SELECT g, 1 + (g % 1000), 1 + (g % 5), 1000, 0, 0, 'init', repeat('x', 200)
FROM generate_series(0, 999999) AS g;

COMMIT;

ANALYZE;
