from __future__ import annotations

import os
from typing import Any


def connect(engine: str):
    engine = engine.lower()
    if engine in {"postgres", "postgresql", "pg"}:
        try:
            import psycopg
            from psycopg.rows import dict_row
        except ImportError as exc:  # pragma: no cover - environment-specific
            raise RuntimeError(
                "PostgreSQL driver missing. Install requirements.txt (psycopg[binary])."
            ) from exc

        return psycopg.connect(
            host=os.getenv("PGHOST", "127.0.0.1"),
            port=int(os.getenv("PGPORT", "5432")),
            dbname=os.getenv("PGDATABASE", "ecommerce_lab"),
            user=os.getenv("PGUSER", "postgres"),
            password=os.getenv("PGPASSWORD", ""),
            connect_timeout=int(os.getenv("DB_CONNECT_TIMEOUT", "10")),
            autocommit=True,
            row_factory=dict_row,
            application_name="ecommerce-recovery-lab",
        )

    if engine == "mysql":
        try:
            import pymysql
            from pymysql.cursors import DictCursor
        except ImportError as exc:  # pragma: no cover - environment-specific
            raise RuntimeError(
                "MySQL driver missing. Install requirements.txt (PyMySQL)."
            ) from exc

        return pymysql.connect(
            host=os.getenv("MYSQL_HOST", "127.0.0.1"),
            port=int(os.getenv("MYSQL_PORT", "3306")),
            database=os.getenv("MYSQL_DATABASE", "ecommerce_lab"),
            user=os.getenv("MYSQL_USER", "root"),
            password=os.getenv("MYSQL_PASSWORD", ""),
            connect_timeout=int(os.getenv("DB_CONNECT_TIMEOUT", "10")),
            read_timeout=int(os.getenv("DB_READ_TIMEOUT", "60")),
            write_timeout=int(os.getenv("DB_WRITE_TIMEOUT", "60")),
            autocommit=True,
            charset="utf8mb4",
            cursorclass=DictCursor,
        )

    raise ValueError("engine must be 'postgres' or 'mysql'")


def execute(conn, sql: str, params: tuple[Any, ...] = ()) -> tuple[list[dict], int, int | None]:
    """Execute one statement and return (rows, rowcount, lastrowid)."""
    cur = conn.cursor()
    try:
        cur.execute(sql, params)
        rows: list[dict] = []
        if cur.description:
            rows = list(cur.fetchall())
        return rows, int(cur.rowcount), getattr(cur, "lastrowid", None)
    finally:
        cur.close()


def fetch_one(conn, sql: str, params: tuple[Any, ...] = ()) -> dict | None:
    rows, _, _ = execute(conn, sql, params)
    return rows[0] if rows else None


def begin(conn, engine: str) -> None:
    if engine == "postgres":
        execute(conn, "BEGIN")
    elif engine == "mysql":
        execute(conn, "START TRANSACTION")
    else:
        raise ValueError(engine)


def commit(conn) -> None:
    # Connections run in autocommit mode for standalone SELECTs. T1/T2 enter an
    # explicit SQL transaction with BEGIN/START TRANSACTION, so finish it with
    # an explicit SQL COMMIT on both drivers.
    execute(conn, "COMMIT")


def rollback(conn) -> None:
    try:
        execute(conn, "ROLLBACK")
    except Exception:
        # Expected if the server has already crashed and the socket is gone.
        pass
