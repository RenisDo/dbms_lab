-- Recovery benchmark setup (MySQL 8.4). Run once, after the dump and
-- ecommerce-recovery-lab-schema/mysql/01_schema_setup.sql, while building the golden snapshot.

-- 1) Long runs must not hit business limits: raise the on-hand ceiling and restock.
ALTER TABLE product_inventories
    DROP CHECK ck_product_inventories_quantity_on_hand,
    ADD CONSTRAINT ck_product_inventories_quantity_on_hand
        CHECK (quantity_on_hand BETWEEN 0 AND 10000000);
UPDATE product_inventories SET quantity_on_hand = 1000000;

-- Helper digits table for set generation (dropped at the end).
CREATE TABLE bench_digits (d INT PRIMARY KEY);
INSERT INTO bench_digits VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9);

-- 2) Pool of 9,999 bench coupons (code varchar(9): BENCH0001..BENCH9999). Large enough that
--    concurrent checkouts rarely lock the same coupon row (100 coupons made W1 lock-bound).
INSERT INTO discount_coupons (code, discount_type, discount_value, ends_at, is_active,
                              min_purchase_amount, starts_at, usage_limit, used_count, reserved_count)
SELECT CONCAT('BENCH', LPAD(n, 4, '0')), 'fixed_amount', 10.00,
       '2030-12-31 23:59:59', TRUE, 0, '2026-01-01 00:00:00', 10000000, 0, 0
FROM (SELECT a.d * 1000 + b.d * 100 + c.d * 10 + d.d AS n
      FROM bench_digits a, bench_digits b, bench_digits c, bench_digits d) t
WHERE n BETWEEN 1 AND 9999
ORDER BY n;

-- 3) inventory_reservations(order_item_id) is the leading PK column; order_items(order_id)
--    already has the FK index. Nothing to add.

-- 4) Baselines for the global invariants (spec section 8).
CREATE TABLE bench_baseline (
    inventory_id INT PRIMARY KEY,
    initial_on_hand INT NOT NULL
);
INSERT INTO bench_baseline SELECT id, quantity_on_hand FROM product_inventories;

CREATE TABLE bench_coupon_baseline (
    coupon_id INT PRIMARY KEY,
    initial_used INT NOT NULL
);
INSERT INTO bench_coupon_baseline
SELECT id, used_count FROM discount_coupons WHERE code LIKE 'BENCH%';

-- 5) W2 table: 1,000,000 rows, inventory-like columns + ~200 B padding.
CREATE TABLE bench_stock (
    id INT PRIMARY KEY,
    product_id INT NOT NULL,
    warehouse_id INT NOT NULL,
    quantity_on_hand INT NOT NULL,
    quantity_reserved INT NOT NULL,
    version INT NOT NULL,
    updated_by VARCHAR(64) NOT NULL,
    pad CHAR(200) NOT NULL
) DEFAULT CHARSET=utf8mb4;

-- One INSERT ... SELECT of 1,000,000 rows (~250 MB redo; fits innodb-redo-log-capacity=1G).
INSERT INTO bench_stock
SELECT n, 1 + (n % 1000), 1 + (n % 5), 1000, 0, 0, 'init', REPEAT('x', 200)
FROM (SELECT a.d + b.d * 10 + c.d * 100 + d.d * 1000 + e.d * 10000 + f.d * 100000 AS n
      FROM bench_digits a, bench_digits b, bench_digits c, bench_digits d, bench_digits e,
           bench_digits f) t;

DROP TABLE bench_digits;

ANALYZE TABLE product_inventories, discount_coupons, orders, order_items, payments,
              inventory_reservations, bench_stock;
