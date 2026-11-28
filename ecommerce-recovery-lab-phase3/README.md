# E-commerce Recovery Lab – Phase 3: CSV-driven concurrent workload

This package upgrades the Phase 2 single-worker runner into a CSV-driven batch runner for PostgreSQL and MySQL/InnoDB. It also fixes the Phase 2 failpoint exception import so releasing a paused worker raises the intended `StopAtFailpoint` instead of a `NameError`.

## What changed

- The worker plan is defined by CSV. Each row supplies `worker_id`, `fixture_name`, `phase`, `failpoint`, `quantity`, `payment_method`, and optionally `request_id`.
- `batch start` launches all workers as separate Python processes, waits until all have connected, releases them through a common start barrier, and then waits until every worker reaches its own failpoint.
- Every worker must use a **distinct fixture**, with its own `product_inventory_id` and coupon. This is necessary for a mixed-failpoint batch: a worker paused before COMMIT keeps row locks. If several paused workers share the same inventory/coupon rows, they block one another and cannot all reach their failpoints.
- `fixtures provision` creates additional fixture rows and dedicated coupons using existing active products/inventory rows from the source dataset. It does not create new products or warehouses.
- `batch start` records the initial baseline and a pre-crash, committed-visible snapshot. After restart, `batch verify` records a post-recovery snapshot and compares every worker with the state implied by its failpoint.
- Per-worker event logs and snapshots are written to the controller machine, outside the database VM.

This batch matrix tests concurrent independent purchases and heterogeneous crash points. It is **not** the shared-row stock/coupon contention benchmark. That should be a separate workload using shared inventory/coupon resources without pausing several transactions while they hold the same locks.

## Files

```text
main.py
requirements.txt
.env.example
README.md
PHASE2_README.md                  # Phase 2 notes retained for reference
configs/
  worker_plan_12.csv              # 12 workers covering all 12 failpoints
  expected_states_12.csv         # static expected transaction state/recovery action matrix
  worker_plan_32.csv              # 32-worker template, requires 32 provisioned fixtures
workload/
  db.py
  events.py                       # includes shared start barrier
  transactions.py                 # original T1/T2 logic retained
  verifier.py                     # original single-worker verifier retained
  batch.py                        # fixture provisioning, CSV, orchestration, snapshots, batch verification
  recovery_timeline.py            # UTC milestones and monotonic recovery durations
compare_metrics.py                # file-based PostgreSQL/MySQL batch comparison
tests/
  test_batch.py
  test_recovery_metrics.py
```

## 1. Install and configure

Python 3.11+ is recommended.

```powershell
py -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

Set connection variables in the shell running the controller. The controller and worker processes must run on a machine that remains up while the database VM is crashed.

PostgreSQL example:

```powershell
$env:PGHOST="192.168.10.10"
$env:PGPORT="5432"
$env:PGDATABASE="ecommerce_lab"
$env:PGUSER="lab_user"
$env:PGPASSWORD="your_password"
```

MySQL example:

```powershell
$env:MYSQL_HOST="192.168.10.11"
$env:MYSQL_PORT="3306"
$env:MYSQL_DATABASE="ecommerce_lab"
$env:MYSQL_USER="lab_user"
$env:MYSQL_PASSWORD="your_password"
```

Use separate disposable databases/VMs for PostgreSQL and MySQL. Both must already have the Phase 1 schema extension applied, including `coupon_redemptions`, `inventory_reservations`, coupon counters, `orders.client_request_id`, and `recovery_lab_fixture`.

## 2. Provision a larger fixture pool

The original `crash_recovery_v1` remains the template fixture. A fixture prefix is the descriptive name shared by the fixtures created together; the runner appends a four-digit sequence, so `--prefix phase3` creates `phase3_0001` through `phase3_0012`, one per worker. It is a fixture naming label, not a batch command or run identifier.

```powershell
python main.py fixtures provision --engine postgres --count 12 --prefix phase3
```

Run the equivalent command against MySQL:

```powershell
python main.py fixtures provision --engine mysql --count 12 --prefix phase3
```

Each fixture receives:

- A distinct existing `product_inventories.id` not already assigned to any fixture.
- The active product referenced by that inventory row, with price >= the product minimum ($10 by default).
- A dedicated 9-character coupon code such as `RL0000001`.
- The template user's billing/shipping addresses and shipping method.
- A deterministic stock baseline (`quantity_on_hand=100`, `quantity_reserved=0` by default).
- Coupon baseline (`usage_limit=100`, `used_count=0`, `reserved_count=0` by default).

The command adds unique indexes on `recovery_lab_fixture.coupon_id` and `recovery_lab_fixture.product_inventory_id` if they do not already exist. Coupon minimum purchase amount defaults to 0; product minimum price is separate and defaults to $10. This keeps the fixed $10 coupon discount whole-number for the source schema's integer `order_items.discount_amount` column. The fixture pool uses existing data; it fails with an explicit capacity message if there are not enough unused active-product inventory rows meeting the product minimum. Increase capacity by importing/creating more valid source product/inventory records, not by silently reusing the same inventory row for multiple isolated workers.

To add 11,000 inventory rows for currently unused active-product/warehouse pairs, use the helper script below. It assigns zero stock and reserved quantity; fixture provisioning sets the selected rows to its requested stock baseline.

```powershell
python populate_inventory.py --engine postgres
python populate_inventory.py --engine mysql
```

Or run it against both databases using the corresponding environment variables above:

```powershell
python populate_inventory.py --engine both
```

The script avoids duplicate product/warehouse pairs and rolls back if the database does not have enough eligible pairs. It does not create products or warehouses.

**Important:** provisioning resets the selected inventory rows to the requested stock baseline. Use only a disposable lab database and do not assign these inventory rows to unrelated tests.

To remove one provisioned fixture group, use its exact prefix and confirm the destructive operation:

```powershell
python main.py fixtures delete --engine mysql --prefix phase3_100_ge10 --confirm
```

The command removes lab orders for those fixture coupons, restores inventory and coupon counters, then deletes the matching fixture rows and dedicated coupons. It keeps `product_inventories` rows, since those belong to the source dataset. Use `postgres` instead of `mysql` for PostgreSQL.

## 3. Create or edit the worker CSV

A sample is included at `configs/worker_plan_12.csv`. It contains 12 workers and covers each available failpoint once. `configs/expected_states_12.csv` shows the expected transaction state and Recovery action for that sample plan; its `SAMPLE-RUN` request IDs are illustrative. At runtime, `worker_expectations.csv` is generated with the actual run ID.

Generate a new plan with 32 workers (requires 32 available fixture rows):

```powershell
python main.py plan generate --count 32 --prefix phase3_32 --output configs/worker_plan_32.csv
```

Provision the matching fixture prefix before running the plan: `python main.py fixtures provision --engine postgres --count 32 --prefix phase3_32` (and likewise for MySQL). By default, failpoints cycle through the 12 T1/T2 failpoints and quantity cycles through 1, 2, 3. To make quantity 1 for every worker:

```powershell
python main.py plan generate --count 32 --prefix phase3_32 --output configs/worker_plan_32.csv --fixed-quantity
```

CSV columns:

| Column | Required | Meaning |
|---|---|---|
| `worker_id` | yes | Unique worker label, e.g. W001 |
| `fixture_name` | yes | Unique fixture assigned only to that worker |
| `phase` | no | `full` by default; `t1` runs T1 only; use `full` for T2 failpoints so T1 is committed first |
| `failpoint` | yes | One supported failpoint reached by this worker |
| `quantity` | no | 1–3, default 1 (source `order_items` CHECK constraint) |
| `payment_method` | no | Defaults to `credit_card` |
| `request_id` | no | If blank, generated as `CRLAB:<RUN_ID>:<WORKER_ID>:000001` |

The same `fixture_name` must not appear twice in one plan. Batch mode supports `t1` and `full`; use `full` for all T2 failpoints so each worker creates and commits its own pending order before starting T2. A separate inventory row and coupon per worker are required for mixed failpoints because a paused uncommitted transaction holds locks until crash/release.

### Expected state is derived automatically

| Failpoint group | Transaction state at crash | Recovery expectation | Expected order state |
|---|---|---|---|
| `T1_AFTER_ORDER_INSERT`, `T1_AFTER_ORDER_ITEMS_INSERT`, `T1_AFTER_INVENTORY_RESERVE`, `T1_AFTER_COUPON_RESERVE`, `T1_BEFORE_COMMIT` | T1 active, uncommitted | Roll back T1 completely | No order; baseline stock/coupon |
| `T1_AFTER_COMMIT` | T1 committed | Preserve T1 | `pending`; inventory and coupon reserved |
| `T2_AFTER_PAYMENT_INSERT`, `T2_AFTER_INVENTORY_FINALIZE`, `T2_AFTER_COUPON_REDEEM`, `T2_AFTER_ORDER_PAID`, `T2_BEFORE_COMMIT` | T1 committed; T2 active, uncommitted | Preserve T1, roll back T2 | `pending`; inventory and coupon remain reserved; no committed payment |
| `T2_AFTER_COMMIT` | T1 and T2 committed | Preserve T1 and T2 | `paid`; stock finalized; coupon redeemed; payment completed |

For `phase=full`, a T2 failpoint causes the worker to complete and COMMIT T1 first, then stop during T2. This is intentional. `phase=t2` is not accepted in a batch because batch reset establishes a clean baseline and the same batch worker must own its preceding T1.

## 4. Run one CSV batch

Use the same CSV for both DBMSs. Run PostgreSQL and MySQL trials separately, with a different `run_id` per engine.

### PostgreSQL example

First reset every fixture in the CSV to its recorded baseline and remove prior lab orders associated with those dedicated fixture coupons:

```powershell
python main.py batch reset --engine postgres --csv configs/worker_plan_12.csv --run-id PG-BATCH-001
```

Start all 12 workers:

```powershell
python main.py batch start --engine postgres --csv configs/worker_plan_12.csv --run-id PG-BATCH-001
```

`batch start` does the following:

1. Checks each fixture is at baseline.
2. Saves `snapshot_baseline.csv`.
3. Launches one subprocess per CSV row.
4. Waits for all workers to connect, then releases a common start barrier.
5. Waits until every worker writes its failpoint `.ready.json` file.
6. Saves `snapshot_precrash_visible.csv` and `worker_expectations.csv`.
7. Returns with state `AWAITING_CRASH_AND_RESTART`.

Now crash the disposable PostgreSQL server/VM using the selected crash method. Restart it and wait for database service readiness. Do not use a graceful shutdown if the scenario is intended to simulate an unexpected crash.

After the database is back, release the paused workers:

```powershell
python main.py batch release --engine postgres --run-id PG-BATCH-001 --confirm-db-restarted
```

The flag is an explicit operator confirmation. The command also checks that the DB accepts `SELECT 1`. Workers exit at their pause point and do not execute further SQL after release.

Finally, verify all workers:

```powershell
python main.py batch verify --engine postgres --run-id PG-BATCH-001
```

### MySQL example

Repeat the same commands with `--engine mysql` and a different run ID:

```powershell
python main.py batch reset --engine mysql --csv configs/worker_plan_12.csv --run-id MY-BATCH-001
python main.py batch start --engine mysql --csv configs/worker_plan_12.csv --run-id MY-BATCH-001
# Crash/restart the disposable MySQL VM, then:
python main.py batch release --engine mysql --run-id MY-BATCH-001 --confirm-db-restarted
python main.py batch verify --engine mysql --run-id MY-BATCH-001
```

## 5. Output files and comparisons

Each batch writes under `results/batches/<engine>_<run_id>/`:

| File | Contents |
|---|---|
| `snapshot_baseline.csv` | Fixture stock/coupon counters and request state before workload |
| `snapshot_precrash_visible.csv` | What a separate observer connection can see while workers are paused |
| `worker_expectations.csv` | Worker, failpoint, transaction state at crash, expected recovery action and expected business state |
| `snapshot_after_recovery.csv` | Actual database state after recovery and worker release |
| `worker_recovery_comparison.csv` | Per-worker expected vs actual status, stock, coupon, payment, item, reservation and redemption values; PASS/FAIL |
| `recovery_report.json` | Detailed checks and aggregate expected/actual totals |
| `recovery_report.md` | Human-readable summary table for the report |
| `worker_results.json` | Per-worker structured verification details |
| `logs/events_Wxxx.jsonl` | Worker SQL milestones, BEGIN/COMMIT events, failpoint and timing data |
| `stdout/worker_Wxxx.log` | Per-process stdout/stderr |
| `signals/*.ready.json` | Worker reached its failpoint |
| `signals/*.continue` | Controller released worker after recovery |
| `manifest.json` | Run metadata and paths |

The per-worker comparison includes:

- Which failpoint the worker reached.
- Transaction state at crash (`T1_ACTIVE_UNCOMMITTED`, `T1_COMMITTED`, `T1_COMMITTED_T2_ACTIVE_UNCOMMITTED`, `T1_AND_T2_COMMITTED`).
- Expected Recovery action (`ROLLBACK_T1`, `PRESERVE_T1`, `PRESERVE_T1_ROLLBACK_T2`, `PRESERVE_T1_AND_T2`).
- Expected and actual order status.
- Expected and actual `quantity_on_hand` / `quantity_reserved`.
- Expected and actual coupon `used_count`, `reserved_count`, `remaining`.
- Payment, order item, inventory reservation and coupon redemption counts/statuses.
- Per-worker PASS/FAIL and failed checks.

### Important meaning of the pre-crash snapshot

`snapshot_precrash_visible.csv` is captured through a separate connection while worker transactions are paused. Under normal isolation rules, writes from a worker's uncommitted transaction are not visible to that observer. Therefore, for a pre-COMMIT failpoint, the snapshot may still show the baseline even though the worker event log confirms that it already executed INSERT/UPDATE statements inside its open transaction. This is expected and is one of the properties being tested. The after-recovery snapshot determines whether those uncommitted writes were correctly rolled back.

## 6. Worker-level expected state examples

For one worker buying `quantity=2`, assuming fixture baseline `on_hand=100`, `reserved=0`, coupon `used=0`, `coupon_reserved=0`, `usage_limit=100`:

| Failpoint | Expected order after recovery | on_hand | reserved | coupon used | coupon reserved | Payment |
|---|---|---:|---:|---:|---:|---|
| `T1_BEFORE_COMMIT` | absent | 100 | 0 | 0 | 0 | absent |
| `T1_AFTER_COMMIT` | pending | 100 | 2 | 0 | 1 | absent |
| `T2_BEFORE_COMMIT` | pending | 100 | 2 | 0 | 1 | absent |
| `T2_AFTER_COMMIT` | paid | 98 | 0 | 1 | 0 | completed |

For the 12-worker mixed plan, expected states are calculated independently per worker and then summed for aggregate checks because each worker has a separate inventory row and coupon.

## 7. Important scope and limitations

1. This runner does not automatically power off/restart Proxmox VMs. You perform the crash/restart action manually (or integrate your own Proxmox controller later).
2. `batch release` must only be run after the database has actually crashed and restarted. Releasing a pre-COMMIT worker while the database is healthy merely causes a normal client disconnect/rollback and is not a crash-recovery experiment.
3. The current fixture provisioner uses existing active products and inventory rows whose product price satisfies the product minimum. It will report available capacity. It does not clone products/inventory to create unlimited fixtures.
4. Different workers use different inventory and coupon rows, so the batch stresses concurrent transactions and recovery across many records but avoids deliberate hot-row contention. Build a separate shared-resource workload for last-item/coupon contention.
5. The pre-crash snapshot is committed-visible only. Worker event logs provide evidence of uncommitted SQL milestones.
6. Recovery duration from the physical crash command to service readiness is not inferred from snapshot timestamps. Record the crash and service-ready times at the external controller/Proxmox layer for an accurate RTO metric. `batch release` only confirms that `SELECT 1` works after you report the restart complete.
7. This package was syntax-checked and unit-tested without a live PostgreSQL/MySQL connection. Run it first on disposable DB clones; actual DB integration and Proxmox crash behavior must be validated in your environment.

## 8. Tests

Run local unit tests (no database required):

```powershell
python -m unittest discover -s tests -v
```

The tests cover failpoint-to-expected-state mapping, crash classification, CSV generation/parsing, duplicate fixture prevention and a synthetic paid-state verifier check.

## 9. Recovery timeline and PostgreSQL/MySQL metrics

The controller creates `recovery_timeline.json` inside each batch directory. It automatically records worker release, the successful `SELECT 1` readiness probe, and verification start/completion. Database readiness is only recorded after both a connection and the health query succeed; failed attempts, the polling interval, and the last connection/query error are retained in the timeline.

The controller does not power-cycle the database VM. Record the four operator-observed VM milestones from the same controller host that runs the batch commands. Mark the beginning immediately before taking the action and mark completion only after observing the result:

```powershell
# Before initiating the crash operation:
python main.py batch timeline mark --engine postgres --run-id PG-BATCH-001 --event crash_initiated
# After confirming the database/VM is unavailable:
python main.py batch timeline mark --engine postgres --run-id PG-BATCH-001 --event crash_confirmed
# Immediately before starting the VM/service:
python main.py batch timeline mark --engine postgres --run-id PG-BATCH-001 --event restart_initiated
# After the VM is running (not merely when the start command was issued):
python main.py batch timeline mark --engine postgres --run-id PG-BATCH-001 --event vm_powered_on
```

Then run the usual `batch release` and `batch verify` commands. Release probes database readiness using `SELECT 1`, records probe attempts and errors, and only then releases workers. Repeat the same four timeline commands with the MySQL engine and its own run ID. If VM status is unavailable, `vm_powered_on` should represent the nearest observable host/service-start milestone; do not substitute database readiness for this event. Timestamps are UTC ISO 8601. Durations use monotonic clock readings captured on the controller host; keep that host running throughout the crash/restart trial.

Compare one completed batch per engine:

```powershell
python compare_metrics.py `
  --postgres results/batches/postgres_PG-BATCH-001 `
  --mysql results/batches/mysql_MY-BATCH-001
```

The comparison command never connects to either database or edits the source batch output. It writes these files under `results/comparisons/<POSTGRES_RUN_ID>_vs_<MYSQL_RUN_ID>/`:

- `comparison_summary.csv` — workload coverage and recovery counts/percentages.
- `failpoint_comparison.csv` — planned, reached, correct, and incorrect counts per failpoint.
- `recovery_timeline_comparison.csv` — timeline durations in seconds and PostgreSQL-minus-MySQL difference.
- `recovery_mismatches.csv` — each failed verifier check with worker, fixture, request, table/field, expected and actual values.
- `comparison_report.json` and `comparison_report.md` — detailed machine-readable and human-readable reports, including transaction timings and trial classification.

Use `--format json` or `--format markdown` to choose console output. `--strict` returns exit code 1 if verified recovery mismatches are present. If the output directory already exists, the command refuses to overwrite it unless `--overwrite` is supplied. For example:

```powershell
python compare_metrics.py `
  --postgres results/batches/postgres_PG-BATCH-001 `
  --mysql results/batches/mysql_MY-BATCH-001 `
  --strict
```

### Reading the comparison

- Each batch is classified `COMPLETE`, `INCOMPLETE`, or `INVALID`. Missing workflow milestones or recovery verification make a trial incomplete; malformed/inconsistent files or invalid timestamp ordering make it invalid. Available coverage and failure details are still reported.
- The final recovery correctness conclusion is included only when **both** trials are complete. A worker that reached a failpoint is not counted as correctly recovered until the existing verifier comparison marks it verified. Workers that did not reach their failpoints are not counted as recovery mismatches.
- Correctness percentage is correct verified transactions divided by verified transactions. If nothing was verified, it is `N/A`.
- Timeline durations are derived from persisted monotonic timestamps: crash confirmation (`crash_confirmed - crash_initiated`), restart (`vm_powered_on - restart_initiated`), database readiness (`database_ready - vm_powered_on`), database downtime (`database_ready - crash_confirmed`), release, verification, and end-to-end recovery (`verification_completed - crash_confirmed`). A missing input produces `N/A`, not an inferred value.
- Transaction latency and execution summaries are calculated only when worker event logs contain the corresponding timestamps/duration fields. P95 is reported with at least 20 samples and P99 with at least 100.
- Lock waits, blocking duration, deadlocks, CPU, memory, disk I/O, throughput, and unobserved RTO are `N/A`. Measuring them requires explicit database/OS/VM instrumentation; the comparison script does not estimate them.

The checked-in results currently contain a completed PostgreSQL example but no MySQL batch, so they are not a PostgreSQL-vs-MySQL benchmark pair. Do not treat synthetic unit-test fixtures as benchmark results.
