from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from workload.db import connect
from workload.events import EventLogger, StopAtFailpoint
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
        description="E-commerce T1/T2 workload runner for PostgreSQL and MySQL InnoDB"
    )
    sub = parser.add_subparsers(dest="command", required=True)

    run = sub.add_parser("run", help="run T1, T2, or both")
    run.add_argument("--engine", choices=["postgres", "mysql"], required=True)
    run.add_argument("--phase", choices=["t1", "t2", "full"], required=True)
    run.add_argument("--request-id", required=True,
                     help="Stable logical request ID, e.g. CRLAB:RUN001:W01:000001")
    run.add_argument("--run-id", required=True)
    run.add_argument("--worker-id", default="W01")
    run.add_argument("--fixture", default="crash_recovery_v1")
    run.add_argument("--quantity", type=int, default=1)
    run.add_argument("--payment-method", default="credit_card")
    run.add_argument("--failpoint", choices=T1_FAILPOINTS + T2_FAILPOINTS)
    run.add_argument("--signals-dir", default="results/signals")
    run.add_argument("--event-log")
    run.add_argument("--wait-timeout", type=float, default=3600.0)

    check = sub.add_parser("verify", help="verify baseline/pending/paid state after recovery")
    check.add_argument("--engine", choices=["postgres", "mysql"], required=True)
    check.add_argument("--request-id", required=True)
    check.add_argument("--expected", choices=["baseline", "pending", "paid"], required=True)
    check.add_argument("--run-id", default="verify")
    check.add_argument("--worker-id", default="VERIFY")
    check.add_argument("--fixture", default="crash_recovery_v1")
    check.add_argument("--quantity", type=int, default=1)
    check.add_argument("--event-log")
    return parser


def _event_logger(args) -> EventLogger:
    default_path = Path("results/logs") / f"events_{args.run_id}_{args.worker_id}_{args.engine}.jsonl"
    return EventLogger(args.event_log or default_path,
        engine=args.engine, run_id=args.run_id,
        worker_id=args.worker_id, request_id=args.request_id)


def main() -> int:
    args = build_parser().parse_args()

    if args.command == "run":
        if not args.request_id.startswith("CRLAB:"):
            print("ERROR: request-id must start with CRLAB: so the reset script can identify lab rows.", file=sys.stderr)
            return 2
        if len(args.request_id) > 64:
            print("ERROR: request-id exceeds orders.client_request_id VARCHAR(64).", file=sys.stderr)
            return 2
        if args.quantity < 1 or args.quantity > 3:
            print("ERROR: quantity must be between 1 and 3 (source schema CHECK constraint).", file=sys.stderr)
            return 2

    logger = _event_logger(args)
    logger.emit("RUN_STARTED", command=args.command,
                phase=getattr(args, "phase", None),
                expected=getattr(args, "expected", None))
    conn = None
    try:
        conn = connect(args.engine)
        logger.emit("DB_CONNECTION_ESTABLISHED")

        if args.command == "run":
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


if __name__ == "__main__":
    raise SystemExit(main())
