"""Driver connections and error classification (psycopg 3 / PyMySQL)."""
from __future__ import annotations

import socket

import psycopg
import pymysql

from . import config

PG_RETRYABLE = {"40001", "40P01"}          # serialization_failure, deadlock_detected
MY_RETRYABLE = {1213, 1205}                # deadlock, lock wait timeout
MY_CONNECTION_ERRNO = {0, 1053, 2003, 2006, 2013, 2055, 4031}
PG_CONNECTION_SQLSTATE = {"57P01", "57P02", "57P03"}   # admin/crash shutdown, cannot connect now


def connect(engine: str, *, autocommit: bool = False, connect_timeout: int = 5,
            read_timeout: int = 30, application_name: str = "recovery-bench"):
    e = config.engine(engine)
    if e.name == "pg":
        return psycopg.connect(
            host="127.0.0.1", port=e.port, dbname=e.database, user=e.user, password=e.password,
            connect_timeout=connect_timeout, autocommit=autocommit,
            application_name=application_name,
            # Detect a dead peer even if docker-proxy does not RST the socket.
            keepalives=1, keepalives_idle=5, keepalives_interval=2, keepalives_count=3,
        )
    return pymysql.connect(
        host="127.0.0.1", port=e.port, database=e.database, user=e.user, password=e.password,
        connect_timeout=connect_timeout, read_timeout=read_timeout, write_timeout=read_timeout,
        autocommit=autocommit, charset="utf8mb4",
    )


def error_code(exc: BaseException) -> str | None:
    sqlstate = getattr(exc, "sqlstate", None)
    if sqlstate:
        return str(sqlstate)
    if isinstance(exc, pymysql.err.MySQLError) and exc.args and isinstance(exc.args[0], int):
        return str(exc.args[0])
    return None


def is_retryable(exc: BaseException) -> bool:
    if isinstance(exc, pymysql.err.MySQLError):
        return bool(exc.args) and exc.args[0] in MY_RETRYABLE
    return getattr(exc, "sqlstate", None) in PG_RETRYABLE


def is_connection_error(exc: BaseException) -> bool:
    if isinstance(exc, pymysql.err.InterfaceError):
        return True
    if isinstance(exc, pymysql.err.OperationalError):
        return bool(exc.args) and exc.args[0] in MY_CONNECTION_ERRNO
    if isinstance(exc, (ConnectionError, socket.timeout, EOFError)):
        return True
    sqlstate = getattr(exc, "sqlstate", None)
    if sqlstate:
        return sqlstate.startswith("08") or sqlstate in PG_CONNECTION_SQLSTATE
    # psycopg raises OperationalError/InterfaceError without sqlstate when the socket dies.
    return isinstance(exc, (psycopg.OperationalError, psycopg.InterfaceError))


def short_error(exc: BaseException, limit: int = 200) -> str:
    code = error_code(exc)
    msg = str(exc).strip().replace("\n", " ")
    return f"{type(exc).__name__}[{code}]: {msg}"[:limit]
