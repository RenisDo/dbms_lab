# Phase 3 – Recovery Timeline Instrumentation & PostgreSQL/MySQL Comparison

## 1. Project Context

This project is an E-commerce Transaction Recovery Benchmark.

The benchmark compares PostgreSQL and MySQL under concurrent transaction workloads, transaction failpoints, crash scenarios, and database recovery.

The current project already has a batch-based execution structure. Each benchmark run generates output files under:

```text
results/
└── batches/
    ├── postgres_<RUN_ID>/
    └── mysql_<RUN_ID>/
```

Each batch directory may contain:

- Worker event logs
- Worker stdout logs
- Worker plans
- Expected transaction states
- Baseline snapshots
- Pre-crash snapshots
- Post-recovery snapshots
- Worker recovery comparison files
- Recovery reports
- Manifest and metadata files

The task is to extend the existing Phase 3 implementation without breaking the current workload, failpoint, release, or verification behavior.

Before implementing changes, inspect the actual source code and output files. Do not assume filenames, schemas, event names, or command behavior without checking the project.

---

# PART A – CONTROLLER RECOVERY TIMELINE

## 2. Objective

Add recovery timeline instrumentation to the existing batch controller.

The controller must record important timestamps during the crash-recovery workflow and save them to:

```text
results/batches/<ENGINE>_<RUN_ID>/recovery_timeline.json
```

Examples:

```text
results/batches/postgres_PG12-001/recovery_timeline.json
results/batches/mysql_MY12-001/recovery_timeline.json
```

The timeline must be generated independently for each database engine and benchmark run.

The instrumentation must not modify the original worker event logs or overwrite existing recovery output files.

## 3. Timeline Events

Record the following milestones whenever the corresponding operation occurs.

### 3.1 Crash initiated

Timestamp when the benchmark operator or orchestration process begins the database crash operation.

Event:

```text
crash_initiated
```

This timestamp must not be inferred from the worker event log.

If the current controller cannot directly initiate or observe the crash operation, provide a suitable explicit command, callback, or manual timestamp-recording mechanism.

### 3.2 Crash confirmed

Timestamp when the database or VM is confirmed to have stopped.

Event:

```text
crash_confirmed
```

Use an observable condition where possible, such as:

- VM powered off
- Database service unavailable
- Database connection failure confirmed

Do not assume that issuing a crash command means the crash has already completed.

### 3.3 Restart initiated

Timestamp immediately before the restart operation begins.

Event:

```text
restart_initiated
```

### 3.4 VM powered on

Timestamp when the VM has completed its power-on operation and is considered running.

Event:

```text
vm_powered_on
```

If the benchmark does not manage a VM directly, record the equivalent database process or service startup milestone when available.

### 3.5 Database ready

Timestamp when the database is ready to accept queries.

Event:

```text
database_ready
```

Use a consistent readiness criterion for PostgreSQL and MySQL:

1. A connection can be established.
2. A simple health query such as `SELECT 1` completes successfully.

Do not use the first successful TCP connection alone as the database-ready timestamp.

Record:

- Readiness probe start time
- Readiness probe completion time
- Number of probe attempts
- Polling interval
- Database connection or query error, if relevant

### 3.6 Workers released

Timestamp when the controller begins releasing workers from their configured failpoints.

Event:

```text
workers_release_initiated
```

Also record the completion time of the release command when available:

```text
workers_release_completed
```

Do not assume that all workers have completed their release merely because the release command was issued.

### 3.7 Verification initiated

Timestamp when recovery verification starts.

Event:

```text
verification_initiated
```

### 3.8 Verification completed

Timestamp when the recovery verification process finishes.

Event:

```text
verification_completed
```

Record the verification result:

- PASS
- FAIL
- INCOMPLETE
- ERROR

Use the existing verifier result rather than creating a second independent correctness implementation.

---

## 4. Recovery Timeline JSON Schema

Create the following output file:

```text
recovery_timeline.json
```

Recommended structure:

```json
{
  "schema_version": 1,
  "run_id": "PG12-001",
  "engine": "postgres",
  "created_at": "2026-11-26T08:00:35.000Z",

  "timestamps": {
    "crash_initiated": "2026-11-26T08:00:00.000Z",
    "crash_confirmed": "2026-11-26T08:00:03.000Z",
    "restart_initiated": "2026-11-26T08:00:05.000Z",
    "vm_powered_on": "2026-11-26T08:00:12.000Z",
    "database_ready": "2026-11-26T08:00:28.000Z",
    "workers_release_initiated": "2026-11-26T08:00:30.000Z",
    "workers_release_completed": "2026-11-26T08:00:31.000Z",
    "verification_initiated": "2026-11-26T08:00:32.000Z",
    "verification_completed": "2026-11-26T08:00:35.000Z"
  },

  "readiness": {
    "method": "SELECT 1",
    "poll_interval_seconds": 1,
    "attempt_count": 24,
    "successful": true
  },

  "verification": {
    "status": "PASS",
    "verified_workers": 12,
    "failed_workers": 0
  },

  "durations_seconds": {
    "crash_confirmation_duration": 3.0,
    "restart_duration": 7.0,
    "database_readiness_duration": 16.0,
    "database_downtime": 25.0,
    "release_duration": 1.0,
    "verification_duration": 3.0,
    "end_to_end_recovery_time": 35.0
  }
}
```

The timestamps and values above are illustrative.

Use UTC ISO 8601 timestamps for persisted data.

Use a monotonic clock for measuring durations within the same process to avoid clock adjustments affecting elapsed-time calculations.

Do not fabricate missing timestamps. Represent unavailable timestamps and durations as `null` or `N/A`.

---

## 5. Recovery Timeline Metric Definitions

Use the following definitions consistently for both database engines.

### 5.1 Crash confirmation duration

```text
crash_confirmation_duration =
    crash_confirmed - crash_initiated
```

Measures how long it takes to confirm that the crash operation has completed.

### 5.2 Restart duration

```text
restart_duration =
    vm_powered_on - restart_initiated
```

Measures the time required for the VM or equivalent database host to complete its restart operation.

If VM-level instrumentation is unavailable, record the nearest observable milestone and document the limitation.

Do not silently redefine this metric as database readiness time.

### 5.3 Database readiness duration

```text
database_readiness_duration =
    database_ready - vm_powered_on
```

Measures the time between the host becoming available and the database passing its readiness probe.

If `vm_powered_on` is unavailable, do not calculate this metric unless an equivalent documented milestone exists.

### 5.4 Database downtime

```text
database_downtime =
    database_ready - crash_confirmed
```

Measures the interval during which the database is unavailable, from confirmed crash to successful readiness.

### 5.5 Release duration

```text
release_duration =
    workers_release_completed - workers_release_initiated
```

Measures the duration of the controller's worker-release operation.

### 5.6 Verification duration

```text
verification_duration =
    verification_completed - verification_initiated
```

Measures the time required to perform post-recovery verification.

### 5.7 End-to-end recovery time

```text
end_to_end_recovery_time =
    verification_completed - crash_confirmed
```

Measures the time from confirmed database failure until recovery verification is complete.

If verification fails, the elapsed time may still be reported, but the trial must not be labeled as a successful recovery.

---

# PART B – POSTGRESQL VS MYSQL COMPARISON SCRIPT

## 6. Objective

Create a comparison script:

```text
compare_metrics.py
```

The script must read the output files from one PostgreSQL batch and one MySQL batch.

Example:

```powershell
python compare_metrics.py `
  --postgres results/batches/postgres_PG12-001 `
  --mysql results/batches/mysql_MY12-001
```

The script must not connect to either database.

All metrics must be calculated from the existing batch output files, including:

- Worker plans
- Worker expectations
- Worker event logs
- Recovery comparison CSV files
- Recovery reports
- Recovery timeline JSON
- Snapshots
- Other relevant generated output files

Inspect the actual output schemas before implementing the parser.

---

## 7. Main Comparison Table

Create a primary table showing how many transactions recovered correctly for each failpoint.

The table must include:

| Column | Description |
|---|---|
| Failpoint | Configured failpoint name |
| Planned workers | Number of workers assigned to the failpoint |
| PostgreSQL reached | Number of PostgreSQL workers that reached the failpoint |
| PostgreSQL correct | Number of PostgreSQL transactions whose recovered state matches expectations |
| PostgreSQL incorrect | Number of PostgreSQL transactions with recovery mismatches |
| MySQL reached | Number of MySQL workers that reached the failpoint |
| MySQL correct | Number of MySQL transactions whose recovered state matches expectations |
| MySQL incorrect | Number of MySQL transactions with recovery mismatches |

The main comparison must also show totals.

Example:

```text
RECOVERY CORRECTNESS COMPARISON

+--------------------------------------+---------+----------------------+----------------------+
| Failpoint                            | Planned | PostgreSQL          | MySQL               |
|                                      | Workers | Correct / Reached    | Correct / Reached   |
+--------------------------------------+---------+----------------------+----------------------+
| T1_AFTER_ORDER_INSERT                | 1       | 1 / 1                | 1 / 1               |
| T1_AFTER_ORDER_ITEMS_INSERT          | 1       | 1 / 1                | 1 / 1               |
| T1_AFTER_INVENTORY_RESERVE           | 1       | 1 / 1                | 1 / 1               |
| T1_AFTER_COUPON_RESERVE              | 1       | 1 / 1                | 1 / 1               |
| T1_BEFORE_COMMIT                     | 1       | 1 / 1                | 1 / 1               |
| T1_AFTER_COMMIT                      | 1       | 1 / 1                | 1 / 1               |
| T2_AFTER_PAYMENT_INSERT               | 1       | 1 / 1                | 1 / 1               |
| T2_AFTER_INVENTORY_FINALIZE           | 1       | 1 / 1                | 1 / 1               |
| T2_AFTER_COUPON_REDEEM                | 1       | 1 / 1                | 1 / 1               |
| T2_AFTER_ORDER_PAID                   | 1       | 1 / 1                | 1 / 1               |
| T2_BEFORE_COMMIT                      | 1       | 1 / 1                | 1 / 1               |
| T2_AFTER_COMMIT                       | 1       | 1 / 1                | 1 / 1               |
+--------------------------------------+---------+----------------------+----------------------+
| TOTAL                                 | 12      | 12 / 12              | 12 / 12             |
+--------------------------------------+---------+----------------------+----------------------+
```

The example is illustrative only.

The actual values must be derived from the selected batch output files.

### Important counting rules

- Count configured failpoints from the worker plan or expectations file.
- Count reached failpoints from actual worker events or valid READY signals.
- Count correctly recovered transactions from the existing recovery comparison output.
- Do not treat reaching a failpoint as proof of recovery correctness.
- Do not treat a worker that did not reach its failpoint as a recovery mismatch.
- A worker that was not verified must be classified as `NOT_VERIFIED` or `INCOMPLETE`.
- Avoid double-counting a worker if multiple event records refer to the same failpoint.
- Match PostgreSQL and MySQL workers by workload identity or configured failpoint, not by assuming their execution order is identical.

The main table should use:

```text
Correct / Reached
```

as the primary comparison.

Also calculate:

```text
Recovery Correctness Percentage =
    Correct Transactions / Verified Transactions * 100
```

If no transactions were verified, display `N/A`.

---

## 8. Recovery Timeline Comparison Table

Create a second table comparing recovery timeline metrics.

| Metric | PostgreSQL | MySQL | Difference |
|---|---:|---:|---:|
| Crash confirmation duration | ... | ... | ... |
| Restart duration | ... | ... | ... |
| Database readiness duration | ... | ... | ... |
| Database downtime | ... | ... | ... |
| Release duration | ... | ... | ... |
| Verification duration | ... | ... | ... |
| End-to-end recovery time | ... | ... | ... |

Use seconds for all timeline durations.

For the difference column:

```text
Difference = PostgreSQL - MySQL
```

A positive value means PostgreSQL took longer.

A negative value means MySQL took longer.

If either value is missing, display `N/A`.

Do not calculate a difference from incomplete or invalid timeline data.

---

## 9. Recovery Mismatch Details

If one or more transactions fail recovery verification, print a detailed section below the comparison tables.

The report must identify:

- Engine
- Run ID
- Worker ID
- Failpoint
- Fixture
- Request ID
- Failed table
- Failed column or field
- Expected value
- Actual value
- Failed check name

Example:

```text
RECOVERY MISMATCH DETAILS

[PostgreSQL]

Worker: W008
Failpoint: T2_AFTER_INVENTORY_FINALIZE
Fixture: batch_0008

Table: product_inventories
Column: quantity_reserved

Expected: 2
Actual:   0

Failed check: INVENTORY_RESERVATION_STATE

--------------------------------------------

[MySQL]

Worker: W010
Failpoint: T2_AFTER_ORDER_PAID
Fixture: batch_0010

Table: orders
Column: order_status

Expected: paid
Actual:   pending

Failed check: ORDER_STATUS
```

The example is illustrative.

Use the actual mismatch structure from the verifier output.

If the verifier only provides a failed-check identifier, inspect the verifier source code to map it to the corresponding table and field.

Do not invent expected or actual values.

If a table or field cannot be identified reliably, display:

```text
Table: N/A
Field: <original failed check>
```

If a worker has multiple mismatches, list every mismatch separately.

If a transaction has no mismatch, do not include it in this section.

---

## 10. Batch Validity and Trial Classification

The script must classify each batch.

Supported statuses:

```text
COMPLETE
INCOMPLETE
INVALID
```

### COMPLETE

A trial is complete when:

- The configured workload was executed as intended.
- All required workers reached their configured failpoints.
- The crash/restart workflow was completed.
- Workers were released.
- Recovery verification completed.

### INCOMPLETE

A trial is incomplete when:

- One or more workers did not reach their failpoints.
- The batch timed out during preparation.
- The crash/restart process was not completed.
- Recovery verification did not finish.

### INVALID

A trial is invalid when:

- Required files are missing or malformed.
- The run ID cannot be matched reliably.
- The worker plan and recovery output are inconsistent.
- The timeline contains invalid event ordering.
- The output cannot be interpreted reliably.

Do not include incomplete or invalid trials in the final recovery correctness conclusion.

Still report their available workload coverage and failure information.

---

## 11. Additional Metrics

Calculate the following metrics whenever the required data exists.

### Workload metrics

- Planned worker count
- Distinct failpoint count
- Worker count per failpoint
- Reached failpoint count
- Not-reached worker count
- Failpoint coverage percentage
- Worker completion percentage

### Recovery metrics

- Verified transaction count
- Correct transaction count
- Incorrect transaction count
- Recovery correctness percentage
- Correctness per failpoint
- Correctness per transaction phase
- Mismatch count per table
- Mismatch count per field

### Transaction performance metrics

If the worker event logs contain sufficient timing information:

- T1 BEGIN latency
- T1 COMMIT latency
- T2 BEGIN latency
- T2 COMMIT latency
- T1 execution duration
- T2 execution duration
- Worker execution duration
- Average
- Median
- Minimum
- Maximum
- P95
- P99, when meaningful for the sample size

### Recovery timeline metrics

Read these from `recovery_timeline.json`:

- Crash confirmation duration
- Restart duration
- Database readiness duration
- Database downtime
- Release duration
- Verification duration
- End-to-end recovery time

### Metrics requiring additional instrumentation

If the current output files do not contain enough data, do not fabricate:

- Lock wait duration
- Blocking transaction duration
- Deadlock count
- CPU usage
- Memory usage
- Disk I/O
- Database throughput
- RTO based on unobserved timestamps

Print unavailable metrics as `N/A` and explain what additional instrumentation would be required.

---

## 12. Output Files

Generate a comparison directory:

```text
results/comparisons/<POSTGRES_RUN_ID>_vs_<MYSQL_RUN_ID>/
```

Export:

```text
comparison_summary.csv
failpoint_comparison.csv
recovery_timeline_comparison.csv
recovery_mismatches.csv
comparison_report.json
comparison_report.md
```

Do not modify the original batch directories.

If the output directory already exists, require an explicit overwrite option or generate a new directory.

---

## 13. Implementation Requirements

- Use Python.
- Use the standard library where practical.
- Use `csv`, `json`, `pathlib`, `argparse`, and `statistics`.
- Keep the implementation modular.
- Add type hints.
- Handle missing and malformed files.
- Avoid hardcoding the current 12-worker plan.
- Support arbitrary worker counts and failpoint distributions.
- Preserve the original failpoint names.
- Use consistent metric units.
- Display missing values as `N/A`.
- Avoid division by zero.
- Do not modify database contents.
- Do not modify original benchmark output files.

Provide command-line options:

```text
--postgres
--mysql
--output-dir
--format
--strict
--overwrite
```

The `--strict` option should return a non-zero exit code when recovery mismatches are detected.

---

## 14. Validation Requirements

Before finalizing the implementation:

1. Inspect the actual Phase 3 source code.
2. Inspect the actual PostgreSQL and MySQL output files.
3. Confirm the worker-plan schema.
4. Confirm the recovery-comparison schema.
5. Confirm how failpoint reachability is recorded.
6. Confirm how expected and actual values are represented.
7. Confirm how controller commands are implemented.
8. Test timeline recording with a simulated or controlled recovery workflow.
9. Test comparison with a complete batch.
10. Test comparison with an incomplete batch.
11. Test comparison with recovery mismatches.
12. Test missing timeline files.
13. Test invalid timestamp ordering.
14. Confirm the script does not modify original outputs.

If actual project output formats differ from the examples in this document, adapt the implementation to the real project rather than changing existing output formats unnecessarily.

---

## 15. Final Deliverables

Provide:

- Controller changes for recovery timeline recording.
- `recovery_timeline.json` output for each batch.
- `compare_metrics.py`.
- Unit tests.
- Example comparison output.
- Documentation of metric definitions.
- Documentation of unavailable metrics and required additional instrumentation.

Do not fabricate benchmark results.

If actual complete PostgreSQL and MySQL batches are unavailable, use a clearly labeled synthetic demo and explain that it is not a real benchmark result.
