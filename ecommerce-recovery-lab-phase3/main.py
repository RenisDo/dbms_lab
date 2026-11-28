from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path

from workload.batch import (
    ALL_FAILPOINTS,
    batch_reset,
    batch_start,
    batch_release,
    batch_verify,
    delete_fixtures,
    generate_plan,
    load_workers_for_cli,
    provision_fixtures,
)
from workload.db import connect
from workload.events import EventLogger, StopAtFailpoint, wait_for_start_barrier
from workload.recovery_timeline import MANUAL_EVENTS, record_event
from workload.transactions import run_t1, run_t2
from workload.verifier import verify

T1_FAILPOINTS = [
    "T1_AFTER_ORDER_INSERT",
    "T1_AFTER_ORDER_ITEMS_INSERT",
    "T1_AFTER_INVENTORY_RESERVE",
    "T1_AFTER_COUPON_RESERVE",
    "T1_BEFORE_COMMIT",
    "T1_AFTER_COMMIT",
]
T2_FAILPOINTS = [
    "T2_AFTER_PAYMENT_INSERT",
    "T2_AFTER_INVENTORY_FINALIZE",
    "T2_AFTER_COUPON_REDEEM",
    "T2_AFTER_ORDER_PAID",
    "T2_BEFORE_COMMIT",
    "T2_AFTER_COMMIT",
]


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="E-commerce crash-recovery workload runner for PostgreSQL and MySQL InnoDB"
    )
    sub = parser.add_subparsers(dest="command", required=True)

    run = sub.add_parser("run", help="run one worker: T1, T2, or both")
    run.add_argument("--engine", choices=["postgres", "mysql"], required=True)
    run.add_argument("--phase", choices=["t1", "t2", "full"], required=True)
    run.add_argument("--request-id", required=True)
    run.add_argument("--run-id", required=True)
    run.add_argument("--worker-id", default="W01")
    run.add_argument("--fixture", default="crash_recovery_v1")
    run.add_argument("--quantity", type=int, default=1)
    run.add_argument("--payment-method", default="credit_card")
    run.add_argument("--failpoint", choices=T1_FAILPOINTS + T2_FAILPOINTS)
    run.add_argument("--signals-dir", default="results/signals")
    run.add_argument("--event-log")
    run.add_argument("--wait-timeout", type=float, default=3600.0)
    run.add_argument("--barrier-dir", help="optional shared start barrier used by batch workers")

    check = sub.add_parser("verify", help="verify baseline/pending/paid state after recovery")
    check.add_argument("--engine", choices=["postgres", "mysql"], required=True)
    check.add_argument("--request-id", required=True)
    check.add_argument("--expected", choices=["baseline", "pending", "paid"], required=True)
    check.add_argument("--run-id", default="verify")
    check.add_argument("--worker-id", default="VERIFY")
    check.add_argument("--fixture", default="crash_recovery_v1")
    check.add_argument("--quantity", type=int, default=1)
    check.add_argument("--event-log")

    fixture = sub.add_parser("fixtures", help="provision isolated fixtures for concurrent workers")
    fixture_sub = fixture.add_subparsers(dest="fixtures_command", required=True)
    provision = fixture_sub.add_parser("provision", help="create one dedicated inventory/coupon fixture per worker")
    provision.add_argument("--engine", choices=["postgres", "mysql"], required=True)
    provision.add_argument("--count", type=int, required=True)
    provision.add_argument("--prefix", default="phase3")
    provision.add_argument("--stock", type=int, default=100)
    provision.add_argument("--coupon-limit", type=int, default=100)
    provision.add_argument("--coupon-minimum", type=int, default=0)
    provision.add_argument(
        "--product-minimum", type=int, default=10,
        help="minimum product price; defaults to 10 for the whole-number $10 coupon discount",
    )
    provision.add_argument("--template-fixture", default="crash_recovery_v1")
    fixture_delete = fixture_sub.add_parser(
        "delete", help="reset and delete fixtures and their dedicated coupons by prefix"
    )
    fixture_delete.add_argument("--engine", choices=["postgres", "mysql"], required=True)
    fixture_delete.add_argument("--prefix", required=True)
    fixture_delete.add_argument(
        "--confirm", action="store_true",
        help="confirm deletion of matching fixtures, their lab orders, and dedicated coupons",
    )

    plan = sub.add_parser("plan", help="generate a CSV worker plan")
    plan_sub = plan.add_subparsers(dest="plan_command", required=True)
    gen = plan_sub.add_parser("generate", help="generate worker CSV with a cyclic failpoint matrix")
    gen.add_argument("--count", type=int, required=True)
    gen.add_argument("--prefix", default="phase3")
    gen.add_argument("--output", default="configs/worker_plan.csv")
    gen.add_argument("--failpoints", help="comma-separated failpoints; defaults to all 12 failpoints")
    gen.add_argument("--fixed-quantity", action="store_true", help="use quantity=1 for every worker")

    batch = sub.add_parser("batch", help="run, release and verify a CSV-defined concurrent batch")
    batch_sub = batch.add_subparsers(dest="batch_command", required=True)

    batch_reset_parser = batch_sub.add_parser("reset", help="delete prior lab orders for the selected fixtures and restore baseline")
    batch_reset_parser.add_argument("--engine", choices=["postgres", "mysql"], required=True)
    batch_reset_parser.add_argument("--csv", required=True)
    batch_reset_parser.add_argument("--run-id", required=True)

    start = batch_sub.add_parser("start", help="launch CSV workers concurrently and wait until all reach failpoints")
    start.add_argument("--engine", choices=["postgres", "mysql"], required=True)
    start.add_argument("--csv", required=True)
    start.add_argument("--run-id", required=True)
    start.add_argument("--results-dir", default="results/batches")
    start.add_argument("--ready-timeout", type=float, default=180.0)
    start.add_argument("--wait-timeout", type=float, default=3600.0)

    release = batch_sub.add_parser("release", help="release paused workers after crash and database restart")
    release.add_argument("--engine", choices=["postgres", "mysql"], required=True)
    release.add_argument("--run-id", required=True)
    release.add_argument("--results-dir", default="results/batches")
    release.add_argument("--confirm-db-restarted", action="store_true")
    release.add_argument("--timeout", type=float, default=60.0)

    batch_check = batch_sub.add_parser("verify", help="compare all worker outcomes with their expected post-recovery states")
    batch_check.add_argument("--engine", choices=["postgres", "mysql"], required=True)
    batch_check.add_argument("--run-id", required=True)
    batch_check.add_argument("--results-dir", default="results/batches")

    timeline = batch_sub.add_parser("timeline", help="record operator-observed crash and restart milestones")
    timeline_sub = timeline.add_subparsers(dest="timeline_command", required=True)
    timeline_mark = timeline_sub.add_parser("mark", help="record a crash or host restart event")
    timeline_mark.add_argument("--engine", choices=["postgres", "mysql"], required=True)
    timeline_mark.add_argument("--run-id", required=True)
    timeline_mark.add_argument("--results-dir", default="results/batches")
    timeline_mark.add_argument("--event", choices=sorted(MANUAL_EVENTS), required=True)

    return parser


def _event_logger(args) -> EventLogger:
    default_path = Path("results/logs") / f"events_{args.run_id}_{args.worker_id}_{args.engine}.jsonl"
    return EventLogger(args.event_log or default_path,
        engine=args.engine, run_id=args.run_id,
        worker_id=args.worker_id, request_id=getattr(args, "request_id", ""))


def main() -> int:
    args = build_parser().parse_args()

    try:
        if args.command == "fixtures":
            if args.fixtures_command == "provision":
                result = provision_fixtures(
                    args.engine, count=args.count, fixture_prefix=args.prefix,
                    stock_per_fixture=args.stock, coupon_limit=args.coupon_limit,
                    coupon_minimum=args.coupon_minimum, product_minimum=args.product_minimum,
                    template_fixture=args.template_fixture,
                )
            else:
                if not args.confirm:
                    raise ValueError("Refusing to delete fixtures. Add --confirm to proceed.")
                result = delete_fixtures(args.engine, args.prefix)
            print(json.dumps(result, indent=2, ensure_ascii=False, default=str))
            return 0

        if args.command == "plan":
            failpoints = [x.strip().upper() for x in args.failpoints.split(",") if x.strip()] if args.failpoints else None
            result = generate_plan(args.output, count=args.count,
                fixture_prefix=args.prefix, run_failpoints=failpoints,
                quantity_cycle=not args.fixed_quantity)
            print(json.dumps(result, indent=2, ensure_ascii=False, default=str))
            return 0

        if args.command == "batch":
            if args.batch_command == "reset":
                workers = load_workers_for_cli(args.csv, args.run_id)
                result = batch_reset(args.engine, workers)
            elif args.batch_command == "timeline":
                if not re.fullmatch(r"[A-Za-z0-9_.-]{1,32}", args.run_id):
                    raise ValueError("run_id must contain 1-32 letters, numbers, dot, underscore or hyphen")
                run_dir = Path(args.results_dir) / f"{args.engine}_{args.run_id}"
                payload = record_event(
                    run_dir, engine=args.engine, run_id=args.run_id, event=args.event
                )
                result = {
                    "ok": True,
                    "engine": args.engine,
                    "run_id": args.run_id,
                    "event": args.event,
                    "timestamp": payload["timestamps"][args.event],
                    "timeline": str((run_dir / "recovery_timeline.json").resolve()),
                }
            elif args.batch_command == "start":
                result = batch_start(
                    args.engine, args.csv, args.run_id,
                    main_script=Path(__file__), results_dir=args.results_dir,
                    ready_timeout=args.ready_timeout, wait_timeout=args.wait_timeout,
                )
            elif args.batch_command == "release":
                result = batch_release(
                    args.engine, args.run_id, results_dir=args.results_dir,
                    confirm_db_restarted=args.confirm_db_restarted, timeout=args.timeout,
                )
            else:
                result = batch_verify(args.engine, args.run_id, results_dir=args.results_dir)
            print(json.dumps(result, indent=2, ensure_ascii=False, default=str))
            return 0 if result.get("ok", True) else 1

        logger = _event_logger(args)
        logger.emit("RUN_STARTED", command=args.command,
                    phase=getattr(args, "phase", None),
                    expected=getattr(args, "expected", None))
        conn = None
        try:
            conn = connect(args.engine)
            logger.emit("DB_CONNECTION_ESTABLISHED")

            if args.command == "run":
                if not args.request_id.startswith("CRLAB:"):
                    print("ERROR: request-id must start with CRLAB: so the reset process can identify lab rows.", file=sys.stderr)
                    return 2
                if len(args.request_id) > 64:
                    print("ERROR: request-id exceeds orders.client_request_id VARCHAR(64).", file=sys.stderr)
                    return 2
                if args.quantity < 1 or args.quantity > 3:
                    print("ERROR: quantity must be between 1 and 3 (source schema CHECK constraint).", file=sys.stderr)
                    return 2

                wait_for_start_barrier(
                    barrier_dir=args.barrier_dir, run_id=args.run_id,
                    worker_id=args.worker_id, logger=logger,
                    wait_timeout=args.wait_timeout,
                )
                outputs = []
                if args.phase in {"t1", "full"}:
                    outputs.append(run_t1(
                        conn, engine=args.engine, fixture_name=args.fixture,
                        request_id=args.request_id, quantity=args.quantity,
                        failpoint=args.failpoint, signals_dir=args.signals_dir,
                        run_id=args.run_id, worker_id=args.worker_id,
                        logger=logger, wait_timeout=args.wait_timeout,
                    ))
                if args.phase in {"t2", "full"}:
                    outputs.append(run_t2(
                        conn, engine=args.engine, request_id=args.request_id,
                        payment_method_name=args.payment_method,
                        failpoint=args.failpoint, signals_dir=args.signals_dir,
                        run_id=args.run_id, worker_id=args.worker_id,
                        logger=logger, wait_timeout=args.wait_timeout,
                    ))
                logger.emit("RUN_COMPLETED", results=outputs)
                print(json.dumps({"ok": True, "results": outputs}, indent=2, default=str))
                return 0

            result = verify(conn, request_id=args.request_id,
                expected=args.expected, quantity=args.quantity,
                fixture_name=args.fixture, logger=logger)
            print(json.dumps(result, indent=2, default=str))
            logger.emit("RUN_COMPLETED", passed=result["passed"])
            return 0 if result["passed"] else 1

        except StopAtFailpoint as exc:
            logger.emit("WORKER_STOPPED_AT_FAILPOINT", message=str(exc))
            print(json.dumps({"ok": True, "stopped_at_failpoint": True,
                              "message": str(exc), "event_log": str(logger.path)}, indent=2))
            return 0
        except Exception as exc:
            logger.emit("RUN_FAILED", error_type=type(exc).__name__, error=str(exc))
            print(f"ERROR: {type(exc).__name__}: {exc}", file=sys.stderr)
            return 1
        finally:
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass

    except Exception as exc:
        print(f"ERROR: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
