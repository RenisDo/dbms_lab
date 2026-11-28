# E-commerce Crash-Recovery Lab – Schema Phase

## Purpose

This package extends the supplied e-commerce sample schema for crash-recovery experiments. It adds:

- Coupon counters (`usage_limit`, `used_count`, `reserved_count`).
- `coupon_redemptions` to track a coupon's reserved/redeemed/released lifecycle per order.
- `inventory_reservations` to identify the exact inventory row reserved by each order item.
- `orders.client_request_id` as a unique idempotency key for client requests.
- `recovery_lab_fixture` as a deterministic fixture manifest and baseline record.
- A dedicated coupon (`CRASHLAB1`) and a dedicated product/inventory/user/address/shipping fixture.
- Reset scripts that delete only lab orders with `client_request_id LIKE 'CRLAB:%'` and restore counters to baseline.

## Expected source dataset rows

The setup scripts assume the sample database was imported without changing its seeded IDs:

| Entity | Selected row | Why |
|---|---:|---|
| Active product | `products.id = 4` | Active product; sample price is 81.96, above the lab coupon's minimum purchase amount |
| Inventory row | `product_inventories.id = 2` | Product 4 in warehouse 2; reserved exclusively for the lab |
| User | `users.id = 1` | Existing synthetic user |
| Billing/shipping address | `addresses.id = 4` | Belongs to user 1; can be used for both roles in the fixture |
| Shipping method | `shipping_methods.id = 1` | Existing method |
| Coupon | Code `CRASHLAB1` | New dedicated coupon; limit 100, discount 10.00, minimum order amount 50 |

The scripts reset inventory row 2 to `quantity_on_hand=100` and `quantity_reserved=0`. This deliberately changes that one sample inventory row; do not use it for unrelated tests while the lab is running.

## Apply order

1. Create two separate databases, one for PostgreSQL and one for MySQL 8.4/InnoDB.
2. Import the original `ecommerce-postgres(1).sql` into both databases (use a MySQL-compatible conversion/import path if needed; the original file is PostgreSQL DDL and is not directly portable to MySQL).
3. Run exactly one matching schema setup script:
   - PostgreSQL: `sql/postgresql/01_schema_setup.sql`
   - MySQL: `sql/mysql/01_schema_setup.sql`
4. Verify the three sanity-check queries at the end of the setup script. There should be one `recovery_lab_fixture` row, inventory row 2 should be 100/0, and coupon `CRASHLAB1` should be 100/0/0.
5. Run the matching read-only verification query: `03_verify_fixture.sql`. The baseline should show stock `100/0`, coupon counters `100/0/0`, and `coupon_remaining=100`.
6. Run the matching reset script before each experiment:
   - PostgreSQL: `sql/postgresql/02_reset_fixture.sql`
   - MySQL: `sql/mysql/02_reset_fixture.sql`
7. Run `03_verify_fixture.sql` again and confirm `lab_orders=0` before starting a fresh trial.

## Workload contract

Every lab order must set `orders.client_request_id` to a unique value beginning with `CRLAB:`, for example `CRLAB:run-0001:req-000001`. This prefix is used by the reset scripts. Do not use it for ordinary sample orders.

The schema package does not create triggers, stored procedures, or functions. Transaction sequencing and fault injection should be implemented by the external Python workload controller so the same logical sequence and failpoints can be used with both DBMSs.

## Important experimental notes

- The setup scripts are one-time migrations; do not run them twice against the same database.
- Reset scripts are intended only for a disposable lab database and delete all orders using the `CRLAB:%` prefix plus their dependent rows.
- Keep workload event logs and ground-truth commit acknowledgements on the experiment controller, outside the database VM.
- This package has been reviewed against the supplied SQL schema, but it has not been executed against live PostgreSQL or MySQL servers in this session. Test it on disposable database clones before the experiment.
- The supplied source SQL uses PostgreSQL-specific syntax. A MySQL test database must be populated with a compatible MySQL import of the same logical dataset before applying the MySQL extension.
