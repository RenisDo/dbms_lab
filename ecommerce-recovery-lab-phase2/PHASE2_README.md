# Phase 2 – Transaction Workload (PostgreSQL + MySQL)

This phase implements the business transactions outside the DBMS, so the same
logical sequence and failpoints can be run against PostgreSQL and MySQL/InnoDB.
It does not create stored procedures or triggers.

## What the runner does

- **T1 – Place Order + Reserve**: creates a `pending` order and one `order_items`
  row, reserves inventory in `product_inventories`, inserts
  `inventory_reservations`, increments `discount_coupons.reserved_count`, and
  creates a `coupon_redemptions(status='reserved')` row. These writes are one
  database transaction.
- **T2 – Payment + Finalize**: inserts a completed payment, converts stock
  reservation into sold stock, converts the coupon reservation into a redeemed
  use, changes the order to `paid`, and commits all writes atomically.
- Event records are appended to JSONL files under `results/logs/`, outside the
  database. A per-run worker log records `BEGIN_SENT`, `BEGIN_ACK`,
  `COMMIT_SENT`, `COMMIT_ACK`, SQL milestones, failpoints, and errors.
- A selected failpoint creates a `.ready.json` file in `results/signals/` and
  waits for a matching `.continue` file. Once released, the worker exits without
  executing more SQL. This is intentional: it prevents an uncommitted test
  transaction from accidentally proceeding to COMMIT after the operator's test.
- `verify` compares recovered rows/counters against `baseline`, `pending`, or
  `paid` expectations.

## Install

Use Python 3.11+ on the experiment controller (host machine, not inside the DB VM):

```powershell
py -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

On Linux/macOS:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

Set connection environment variables from `.env.example`. The runner does not
load `.env` automatically, so credentials are not silently read from a file.
Example PowerShell for PostgreSQL:

```powershell
$env:PGHOST="192.168.10.10"
$env:PGPORT="5432"
$env:PGDATABASE="ecommerce_lab"
$env:PGUSER="lab_user"
$env:PGPASSWORD="your_password"
```

Set `MYSQL_HOST`, `MYSQL_PORT`, `MYSQL_DATABASE`, `MYSQL_USER`, and
`MYSQL_PASSWORD` similarly for MySQL.

## First smoke test (no crash)

Before injecting failures, reset the selected DB using its Phase 1 reset script
and verify the fixture is at baseline. Then run T1 and T2 using one request ID.

```powershell
python main.py run --engine postgres --phase t1 --run-id SMOKE001 --worker-id W01 --request-id CRLAB:SMOKE001:W01:000001 --quantity 1
python main.py verify --engine postgres --request-id CRLAB:SMOKE001:W01:000001 --expected pending --quantity 1
python main.py run --engine postgres --phase t2 --run-id SMOKE001 --worker-id W01 --request-id CRLAB:SMOKE001:W01:000001 --quantity 1
python main.py verify --engine postgres --request-id CRLAB:SMOKE001:W01:000001 --expected paid --quantity 1
```

Repeat the exact same commands with `--engine mysql`, after resetting the MySQL
lab database independently.

The configured fixture uses one product (product 4), one inventory row (2), one
coupon (`CRASHLAB1`), one customer (1), and `credit_card`. The source schema has
`order_items.quantity` limited to 1–3. The dedicated coupon uses a whole-dollar
fixed discount because the source schema currently defines
`order_items.discount_amount` as INTEGER. The runner derives shipping cost from
`shipping_methods` and tax rate from `tax_rates` for the fixture shipping
address; if no tax-rate row matches, tax is zero.

## Failpoint procedure

Use exactly one failpoint per worker invocation. Example: stop T1 after the
inventory reservation has been written but before coupon/order commit:

```powershell
python main.py run --engine postgres --phase t1 --run-id F001 --worker-id W01 --request-id CRLAB:F001:W01:000001 --quantity 1 --failpoint T1_AFTER_INVENTORY_RESERVE
```

The runner creates:

`results/signals/F001__W01__T1_AFTER_INVENTORY_RESERVE.ready.json`

At this point, the database transaction is still open and uncommitted. Now
perform the chosen crash action on the disposable PostgreSQL VM (or DB process).
After the DBMS is restarted, create the corresponding continuation file from
the controller host:

```powershell
New-Item -ItemType File -Force "results/signals/F001__W01__T1_AFTER_INVENTORY_RESERVE.continue"
```

The waiting worker exits without sending COMMIT. Verify the expected state:

```powershell
python main.py verify --engine postgres --request-id CRLAB:F001:W01:000001 --expected baseline --quantity 1
```

For T1 failpoints before COMMIT, expect `baseline`. For `T1_AFTER_COMMIT`,
expect `pending`. For T2 failpoints before COMMIT, expect `pending`. For
`T2_AFTER_COMMIT`, expect `paid`.

Available failpoints:

- `T1_AFTER_ORDER_INSERT`
- `T1_AFTER_ORDER_ITEMS_INSERT`
- `T1_AFTER_INVENTORY_RESERVE`
- `T1_AFTER_COUPON_RESERVE`
- `T1_BEFORE_COMMIT`
- `T1_AFTER_COMMIT`
- `T2_AFTER_PAYMENT_INSERT`
- `T2_AFTER_INVENTORY_FINALIZE`
- `T2_AFTER_COUPON_REDEEM`
- `T2_AFTER_ORDER_PAID`
- `T2_BEFORE_COMMIT`
- `T2_AFTER_COMMIT`

For T2, first create and commit T1 with `--phase t1`; then invoke `--phase t2`
using the same request ID. After a failed/crashed T2 attempt, verify `pending`.

## Important methodological notes

1. Run the controller and keep `results/` outside the database VM. Do not store
   event logs on the disk being crash-tested.
2. Never use a graceful `systemctl stop` as the only crash test. Distinguish
   process crash from VM/power-loss simulation in the report. Use disposable VMs.
3. The `COMMIT_ACK` event means the driver returned successfully from commit.
   `COMMIT_SENT` without `COMMIT_ACK` means the outcome is ambiguous from the
   client perspective; query by `client_request_id` after recovery.
4. For a pre-COMMIT failpoint, do not create the `.continue` file until after
   the database has been crashed and restarted. If you release the worker while
   the DB is healthy, closing the connection will roll back normally and the
   run is not a crash-recovery test.
5. The runner intentionally exits at a failpoint after release. Run T2 as a
   separate command after verifying T1's post-recovery state.
6. The runner is a first single-order baseline. Concurrency workers and an
   external automated Proxmox fault controller should be added only after this
   single-worker smoke test passes on both engines.
7. The event log uses monotonic time for durations. Do not compute elapsed time
   by subtracting wall-clock values if the system clock can change.
8. This code is a workload harness, not a payment gateway. Payment is simulated
   by the T2 transaction; no real external payment is made.
