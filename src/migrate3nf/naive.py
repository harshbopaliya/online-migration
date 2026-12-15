"""The migrations people actually write first, kept here to measure what goes wrong.

* ``copy_then_switch``  INSERT ... SELECT everything into the new schema, then flip the app.
                         No dual-write: every write that lands on the old table during the copy
                         (or from a writer with a stale flag after the flip) is silently lost.
* ``locked_big_bang``   the "safe" fix: hold an EXCLUSIVE lock on the old table for the copy.
                         Nothing is lost *during* the copy, but every write blocks for the whole
                         copy (and fails at the app's statement_timeout), and writers that were
                         queued on the lock still land on the old table after the flip.
* naive backfill        dual-write + backfill, but the backfill skips the per-order lock
                         (``Migration.backfill(lock=False)``): a batch can overwrite a newer
                         dual-written value with its older snapshot.
"""

from __future__ import annotations

import time

import psycopg

from . import schema


def _expand(conn: psycopg.Connection) -> None:
    conn.execute(schema.EXPAND_DDL)
    conn.execute(schema.SYNC_FUNCTIONS)


def copy_then_switch(conn: psycopg.Connection) -> dict:
    _expand(conn)
    t0 = time.perf_counter()
    with conn.transaction():
        # one snapshot for the whole copy (INSERT ... SELECT semantics), else lines inserted
        # mid-copy would arrive without their order header
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        conn.execute("SELECT normalized.sync_all()")
    copy_ms = (time.perf_counter() - t0) * 1000
    conn.execute("UPDATE migration.flags SET value = 'normalized'")
    return {"copy_ms": copy_ms, "write_block_ms": 0.0}


def locked_big_bang(conn: psycopg.Connection) -> dict:
    _expand(conn)
    t0 = time.perf_counter()
    with conn.transaction():
        conn.execute("LOCK TABLE public.orders IN EXCLUSIVE MODE")  # readers OK, writers wait
        t_locked = time.perf_counter()
        conn.execute("SELECT normalized.sync_all()")
        conn.execute("UPDATE migration.flags SET value = 'normalized'")
    t1 = time.perf_counter()
    return {"copy_ms": (t1 - t_locked) * 1000, "write_block_ms": (t1 - t_locked) * 1000,
            "lock_wait_ms": (t_locked - t0) * 1000}
