"""Connection helpers."""

from __future__ import annotations

import os
import time
from collections.abc import Callable
from typing import TypeVar

import psycopg
from psycopg import errors

DEFAULT_DSN = "postgresql://migrate:migrate@localhost:55532/migrate"
T = TypeVar("T")

# errors that are a normal part of running concurrent transactions and are safe to retry
RETRYABLE = (errors.DeadlockDetected, errors.SerializationFailure)


def dsn() -> str:
    return os.environ.get("MIGRATE_DSN", DEFAULT_DSN)


def ensure_server(data_dir: str | None = None) -> str:
    """Return a DSN for a reachable Postgres and export it as MIGRATE_DSN.

    Order: $MIGRATE_DSN / the docker-compose port, else a real PostgreSQL 16 started in-process
    from the ``pgserver`` wheel (same server binary, just not containerised). Returns "" if none.
    """
    if available():
        return dsn()
    try:
        import pgserver
    except ImportError:
        return ""
    root = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    data_dir = data_dir or os.path.join(root, ".pgdata")
    srv = pgserver.get_server(data_dir, cleanup_mode=None)
    uri = srv.get_uri()
    os.environ["MIGRATE_DSN"] = uri
    return uri if available() else ""


def connect(autocommit: bool = True, statement_timeout_ms: int | None = None, **kw) -> psycopg.Connection:
    options = f"-c statement_timeout={statement_timeout_ms}" if statement_timeout_ms else ""
    return psycopg.connect(dsn(), autocommit=autocommit, options=options, **kw)


def available(timeout_s: float = 2.0) -> bool:
    try:
        with psycopg.connect(dsn(), connect_timeout=max(1, int(timeout_s))) as c:
            c.execute("SELECT 1")
        return True
    except Exception:
        return False


def with_retry(fn: Callable[[], T], attempts: int = 5, on_retry: Callable[[Exception], None] | None = None) -> T:
    """Run fn (which must open and finish its own transaction), retrying deadlocks/serialization failures."""
    for i in range(attempts):
        try:
            return fn()
        except RETRYABLE as e:
            if i == attempts - 1:
                raise
            if on_retry:
                on_retry(e)
            time.sleep(0.005 * (2**i))
    raise AssertionError("unreachable")


def run_ddl(conn: psycopg.Connection, sql: str, lock_timeout_ms: int = 2000, attempts: int = 20) -> int:
    """Run DDL that needs a table lock without stalling the application.

    A waiting ACCESS EXCLUSIVE request queues *every* later query on the table behind it, so the
    safe pattern is a short lock_timeout and retry, never an unbounded wait. Returns tries used.
    """
    for i in range(1, attempts + 1):
        try:
            with conn.transaction():
                conn.execute(f"SET LOCAL lock_timeout = '{lock_timeout_ms}ms'")
                conn.execute(sql)
            return i
        except (errors.LockNotAvailable, *RETRYABLE):
            if i == attempts:
                raise
            time.sleep(0.05 * i)
    raise AssertionError("unreachable")
