"""The expand-contract runner. Every phase is idempotent and records itself in migration.phase_log.

    expand -> dual_write -> backfill -> verify -> cutover_reads -> stop_old_writes -> contract
       ^          ^            ^                       |                 |
       +----------+------------+-- rollback_to_legacy  +-- rollback_reads (flip flag back)
                                   (drop new schema; legacy was never touched)

After stop_old_writes the new schema is the system of record; the legacy table is still there
(read-only) until contract, but going back would need a reverse backfill (see README, Limits).
"""

from __future__ import annotations

import json
import time
from dataclasses import asdict, dataclass, field

import psycopg

from . import db, schema
from .verify import VerifyReport, verify

PHASES = ("expand", "dual_write", "backfill", "verify", "cutover_reads", "stop_old_writes", "contract")


class GateError(RuntimeError):
    """A phase refused to run because its precondition is not met."""


@dataclass
class BackfillReport:
    rows: int = 0
    batches: int = 0
    retries: int = 0
    seconds: float = 0.0
    resumed_from: int = 0
    high_water: int = 0
    batch_ms: list[float] = field(default_factory=list)

    @property
    def rows_per_s(self) -> float:
        return self.rows / self.seconds if self.seconds else 0.0


class Migration:
    def __init__(self, conn: psycopg.Connection | None = None):
        self.conn = conn or db.connect(autocommit=True)

    # ---- bookkeeping ----------------------------------------------------------------------
    def _log(self, phase: str, status: str, detail: dict | None = None) -> None:
        self.conn.execute(
            "INSERT INTO migration.phase_log (phase, status, started_at, finished_at, detail)"
            " VALUES (%s, %s, now(), CASE WHEN %s = 'done' THEN now() END, %s)"
            " ON CONFLICT (phase) DO UPDATE SET status = EXCLUDED.status,"
            "   finished_at = CASE WHEN EXCLUDED.status = 'done' THEN now() END, detail = EXCLUDED.detail",
            (phase, status, status, json.dumps(detail or {}, default=str)))

    def status(self) -> dict[str, str]:
        try:
            return dict(self.conn.execute("SELECT phase, status FROM migration.phase_log").fetchall())
        except psycopg.errors.UndefinedTable:
            return {}

    def done(self, phase: str) -> bool:
        return self.status().get(phase) == "done"

    def _require(self, *phases: str) -> None:
        missing = [p for p in phases if not self.done(p)]
        if missing:
            raise GateError(f"requires phases {missing} first")

    def set_flag(self, key: str, value: str) -> None:
        self.conn.execute("UPDATE migration.flags SET value = %s WHERE key = %s", (value, key))

    def flags(self) -> dict[str, str]:
        return dict(self.conn.execute("SELECT key, value FROM migration.flags").fetchall())

    # ---- 1. expand ------------------------------------------------------------------------
    def expand(self) -> None:
        """New schema next to the old one. Touches no legacy rows; the only legacy change is
        re-homing the line-id sequence, a catalog-only change."""
        self.conn.execute(schema.EXPAND_DDL)
        self.conn.execute(schema.SYNC_FUNCTIONS)
        self._log("expand", "done")

    # ---- 2. dual write --------------------------------------------------------------------
    def dual_write(self) -> int:
        """Install the sync triggers. CREATE TRIGGER needs a SHARE ROW EXCLUSIVE lock on the
        legacy table, so it runs with a short lock_timeout and retries instead of queueing."""
        self._require("expand")
        tries = db.run_ddl(self.conn, schema.DUAL_WRITE_TRIGGERS)
        self._log("dual_write", "done", {"lock_tries": tries})
        return tries

    # ---- 3. backfill ----------------------------------------------------------------------
    def backfill(self, batch_size: int = 2000, sleep_s: float = 0.0, max_batches: int | None = None,
                 lock: bool = True, require_dual_write: bool = True) -> BackfillReport:
        """Keyset-paginated, resumable backfill.

        * keyset (``id > last ORDER BY id LIMIT n``), never OFFSET: each batch is an index range scan
        * the high-water mark is fixed when the backfill starts; rows inserted later are the
          trigger's job (they were dual-written)
        * each batch and its checkpoint commit in ONE transaction, so a crash re-does at most
          one batch, and re-doing it is harmless (upserts)
        * ``sleep_s`` between batches is the throttle that leaves headroom for the application
        * ``lock=False`` skips the per-order advisory lock (see README: in this schema the
          customer-row lock taken by the first upsert happens to serialize writers anyway)
        * ``require_dual_write=False`` allows the classic mistake of backfilling *before* the
          dual-write is on (bench: "backfill, then dual-write")
        """
        self._require("dual_write" if require_dual_write else "expand")
        c = self.conn
        hw = c.execute("SELECT coalesce(max(id), 0) FROM public.orders").fetchone()[0]
        c.execute(
            "INSERT INTO migration.checkpoint (name, last_id, high_water) VALUES ('backfill', 0, %s)"
            " ON CONFLICT (name) DO NOTHING", (hw,))
        last, hw, done_rows = c.execute(
            "SELECT last_id, high_water, rows_done FROM migration.checkpoint WHERE name = 'backfill'").fetchone()
        rep = BackfillReport(resumed_from=last, high_water=hw, rows=0)
        self._log("backfill", "running", {"last_id": last, "high_water": hw})
        t_start = time.perf_counter()
        finished = False
        while max_batches is None or rep.batches < max_batches:
            t0 = time.perf_counter()

            def one_batch(last=last):
                with c.transaction():
                    row = c.execute(
                        "SELECT array_agg(DISTINCT order_no), max(id), count(*) FROM"
                        " (SELECT id, order_no FROM public.orders WHERE id > %s AND id <= %s ORDER BY id LIMIT %s) b",
                        (last, hw, batch_size)).fetchone()
                    if not row[2]:
                        return None
                    c.execute("SELECT normalized.sync_orders(%s, %s)", (row[0], lock))
                    c.execute("UPDATE migration.checkpoint SET last_id = %s, rows_done = rows_done + %s"
                              " WHERE name = 'backfill'", (row[1], row[2]))
                    return row[1], row[2]

            def count_retry(_e):
                rep.retries += 1

            res = db.with_retry(one_batch, attempts=10, on_retry=count_retry)
            if res is None:
                finished = True
                break
            last, n = res
            rep.rows += n
            rep.batches += 1
            rep.batch_ms.append((time.perf_counter() - t0) * 1000)
            if sleep_s:
                time.sleep(sleep_s)
        rep.seconds = time.perf_counter() - t_start
        if finished:
            self._log("backfill", "done", {"rows": done_rows + rep.rows, "batches": rep.batches,
                                           "retries": rep.retries})
        return rep

    # ---- 4. verify ------------------------------------------------------------------------
    def verify(self, sample: int = 500, bucket: int = 1000) -> VerifyReport:
        self._require("backfill")
        rep = verify(self.conn, sample=sample, bucket=bucket)
        self._log("verify", "done" if rep.ok else "failed", asdict(rep))
        return rep

    # ---- 5. read cut-over -----------------------------------------------------------------
    def cutover_reads(self) -> None:
        """Reads move to the new schema; writes still go to legacy and are dual-written in the
        same transaction, so a read always sees the caller's own write. Rollback = flip back."""
        self._require("verify")
        self.set_flag("read_from", "normalized")
        self._log("cutover_reads", "done")

    def rollback_reads(self) -> None:
        self.set_flag("read_from", "legacy")
        self._log("cutover_reads", "rolled_back")

    # ---- 6. stop old writes ---------------------------------------------------------------
    def stop_old_writes(self, reverify: bool = True) -> dict:
        """Atomically: drop the sync triggers, make the legacy table reject writes, and point
        writes at the new schema. Writers holding a stale flag get a clear error and redo the
        write on the new schema (app.OrderApp handles it) instead of losing it."""
        self._require("cutover_reads")
        if reverify:  # gate: never stop syncing while the copies disagree
            rep = verify(self.conn, sample=200)
            if not rep.ok:
                raise GateError(f"verification failed before write cut-over: {rep.summary()}")
        sql = (schema.DROP_DUAL_WRITE + schema.REJECT_LEGACY_WRITES
               + "UPDATE migration.flags SET value = 'normalized' WHERE key IN ('write_to', 'read_from');")
        t0 = time.perf_counter()
        tries = db.run_ddl(self.conn, sql)
        detail = {"lock_tries": tries, "ms": (time.perf_counter() - t0) * 1000}
        self._log("stop_old_writes", "done", detail)
        return detail

    # ---- 7. contract ----------------------------------------------------------------------
    def contract(self, drain_s: float = 1.0) -> dict:
        """Drop the legacy table and the migration-only columns/functions."""
        self._require("stop_old_writes")
        time.sleep(drain_s)  # let any in-flight stale writer bounce off the reject trigger first
        t0 = time.perf_counter()
        tries = db.run_ddl(self.conn, schema.CONTRACT_DDL)
        detail = {"lock_tries": tries, "ms": (time.perf_counter() - t0) * 1000}
        self._log("contract", "done", detail)
        return detail

    # ---- rollback -------------------------------------------------------------------------
    def rollback_to_legacy(self) -> None:
        """Any time before stop_old_writes: the legacy table was never modified, so going back
        is dropping the triggers and the new schema."""
        if self.done("stop_old_writes"):
            raise GateError("legacy table no longer receives writes; rolling back needs a reverse backfill")
        db.run_ddl(self.conn, schema.DROP_DUAL_WRITE
                   + "ALTER SEQUENCE public.orders_id_seq OWNED BY public.orders.id;"
                   + "DROP SCHEMA IF EXISTS normalized CASCADE; DROP SCHEMA IF EXISTS migration CASCADE;")

    # ---- everything -----------------------------------------------------------------------
    def run_all(self, batch_size: int = 2000, sleep_s: float = 0.0, on_phase=None) -> dict:
        out: dict = {}
        steps = [
            ("expand", self.expand),
            ("dual_write", self.dual_write),
            ("backfill", lambda: self.backfill(batch_size, sleep_s)),
            ("verify", self.verify),
            ("cutover_reads", self.cutover_reads),
            ("stop_old_writes", self.stop_old_writes),
            ("contract", self.contract),
        ]
        for name, fn in steps:
            if on_phase:
                on_phase(name)
            t0 = time.perf_counter()
            res = fn()
            out[name] = {"seconds": time.perf_counter() - t0, "result": res}
            if name == "verify" and not res.ok:
                raise GateError(f"verification failed: {res.summary()}")
        return out
