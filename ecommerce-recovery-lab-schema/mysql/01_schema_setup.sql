-- E-commerce crash-recovery lab: MySQL 8.4 / InnoDB schema extension
-- Run ONCE after importing ecommerce-postgres(1).sql into a dedicated lab database.
-- Tested by schema review only; run against a disposable clone before using in experiments.

START TRANSACTION;

-- 1) Coupon counters.
ALTER TABLE discount_coupons
    ADD COLUMN usage_limit INT NOT NULL DEFAULT 100,
    ADD COLUMN used_count INT NOT NULL DEFAULT 0,
    ADD COLUMN reserved_count INT NOT NULL DEFAULT 0,
    ADD CONSTRAINT ck_discount_coupon_counters
    CHECK (
        usage_limit >= 0
        AND used_count >= 0
        AND reserved_count >= 0
        AND used_count + reserved_count <= usage_limit
    );

-- 2) Idempotency key for checkout requests. NULL is allowed for old sample orders.
ALTER TABLE orders
    ADD COLUMN client_request_id VARCHAR(64) NULL,
    ADD UNIQUE KEY uq_orders_client_request_id (client_request_id);

-- 3) One row per order/coupon redemption lifecycle.
CREATE TABLE coupon_redemptions (
    order_id INT NOT NULL,
    coupon_id INT NOT NULL,
    user_id INT NOT NULL,
    status VARCHAR(12) NOT NULL,
    reserved_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    redeemed_at TIMESTAMP NULL DEFAULT NULL,
    released_at TIMESTAMP NULL DEFAULT NULL,

    PRIMARY KEY (order_id),
    CONSTRAINT ck_coupon_redemptions_status
        CHECK (status IN ('reserved', 'redeemed', 'released')),
    CONSTRAINT fk_coupon_redemptions_order
        FOREIGN KEY (order_id) REFERENCES orders(id),
    CONSTRAINT fk_coupon_redemptions_coupon
        FOREIGN KEY (coupon_id) REFERENCES discount_coupons(id),
    CONSTRAINT fk_coupon_redemptions_user
        FOREIGN KEY (user_id) REFERENCES users(id),
    KEY ix_coupon_redemptions_coupon_status (coupon_id, status)
) ENGINE=InnoDB;

-- 4) Link each order item to the exact inventory row/warehouse reserved for it.
CREATE TABLE inventory_reservations (
    order_item_id INT NOT NULL,
    product_inventory_id INT NOT NULL,
    quantity INT NOT NULL,
    status VARCHAR(12) NOT NULL DEFAULT 'reserved',
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,

    PRIMARY KEY (order_item_id, product_inventory_id),
    CONSTRAINT ck_inventory_reservations_quantity CHECK (quantity > 0),
    CONSTRAINT ck_inventory_reservations_status
        CHECK (status IN ('reserved', 'committed', 'released')),
    CONSTRAINT fk_inventory_reservations_order_item
        FOREIGN KEY (order_item_id) REFERENCES order_items(id),
    CONSTRAINT fk_inventory_reservations_inventory
        FOREIGN KEY (product_inventory_id) REFERENCES product_inventories(id),
    KEY ix_inventory_reservations_inventory_status (product_inventory_id, status)
) ENGINE=InnoDB;

-- 5) Store deterministic fixture IDs and baseline values.
-- Metrics/event logs must still be written OUTSIDE the database under test.
CREATE TABLE recovery_lab_fixture (
    fixture_name VARCHAR(64) NOT NULL,
    coupon_id INT NOT NULL,
    product_id INT NOT NULL,
    product_inventory_id INT NOT NULL,
    user_id INT NOT NULL,
    billing_address_id INT NOT NULL,
    shipping_address_id INT NOT NULL,
    shipping_method_id INT NOT NULL,
    initial_quantity_on_hand INT NOT NULL,
    initial_quantity_reserved INT NOT NULL,
    initial_coupon_limit INT NOT NULL,
    initial_coupon_used INT NOT NULL,
    initial_coupon_reserved INT NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,

    PRIMARY KEY (fixture_name),
    CONSTRAINT fk_recovery_fixture_coupon
        FOREIGN KEY (coupon_id) REFERENCES discount_coupons(id),
    CONSTRAINT fk_recovery_fixture_product
        FOREIGN KEY (product_id) REFERENCES products(id),
    CONSTRAINT fk_recovery_fixture_inventory
        FOREIGN KEY (product_inventory_id) REFERENCES product_inventories(id),
    CONSTRAINT fk_recovery_fixture_user
        FOREIGN KEY (user_id) REFERENCES users(id),
    CONSTRAINT fk_recovery_fixture_billing_address
        FOREIGN KEY (billing_address_id) REFERENCES addresses(id),
    CONSTRAINT fk_recovery_fixture_shipping_address
        FOREIGN KEY (shipping_address_id) REFERENCES addresses(id),
    CONSTRAINT fk_recovery_fixture_shipping_method
        FOREIGN KEY (shipping_method_id) REFERENCES shipping_methods(id)
) ENGINE=InnoDB;

-- 6) Dedicated coupon for the lab. Code length is 9, matching the source schema.
INSERT INTO discount_coupons (
    code, discount_type, discount_value, ends_at, is_active,
    min_purchase_amount, starts_at,
    usage_limit, used_count, reserved_count
)
VALUES (
    'CRASHLAB1', 'fixed_amount', 10.00,
    '2027-12-31 23:59:59', 1,
    50, '2026-01-01 00:00:00',
    100, 0, 0
);

-- 7) Dedicated deterministic fixture based on rows in the supplied dataset:
-- product 4 is active; inventory row 2 belongs to product 4 / warehouse 2;
-- user 1 owns address 4; shipping method 1 exists.
-- This inventory row is reserved for the lab and reset to a known baseline.
UPDATE product_inventories
SET quantity_on_hand = 100,
    quantity_reserved = 0
WHERE id = 2
  AND product_id = 4
  AND warehouse_id = 2;

INSERT INTO recovery_lab_fixture (
    fixture_name, coupon_id, product_id, product_inventory_id,
    user_id, billing_address_id, shipping_address_id, shipping_method_id,
    initial_quantity_on_hand, initial_quantity_reserved,
    initial_coupon_limit, initial_coupon_used, initial_coupon_reserved
)
SELECT
    'crash_recovery_v1', id, 4, 2,
    1, 4, 4, 1,
    100, 0, 100, 0, 0
FROM discount_coupons
WHERE code = 'CRASHLAB1';

COMMIT;

-- Post-install sanity checks. Expected: one fixture row; stock 100/0;
-- coupon counters 100/0/0.
SELECT * FROM recovery_lab_fixture WHERE fixture_name = 'crash_recovery_v1';
SELECT id, product_id, warehouse_id, quantity_on_hand, quantity_reserved
FROM product_inventories WHERE id = 2;
SELECT id, code, usage_limit, used_count, reserved_count
FROM discount_coupons WHERE code = 'CRASHLAB1';
