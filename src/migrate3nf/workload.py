"""Concurrent write load plus a ledger of every acknowledged write.

Each worker owns the orders whose ``order_no % n_workers == worker_index``, so the last write a
worker acknowledged for an order or line is, by construction, the value that must survive the
migration. ``check_ledger`` compares that against the final normalized schema: anything missing
is a write the database said "OK" to and then lost.
"""

from __future__ import annotations

import random
import threading
import time
from collections import defaultdict
from dataclasses import dataclass, field

import psycopg

from . import db, schema, seed
from .app import FlagCache, NewLine, OrderApp


def percentile(xs: list[float], p: float) -> float:
    if not xs:
        return float("nan")
    s = sorted(xs)
    k = min(len(s) - 1, max(0, round(p / 100 * (len(s) - 1))))
    return s[k]


@dataclass
class PhaseStats:
    write_lat_ms: list[float] = field(default_factory=list)
    read_lat_ms: list[float] = field(default_factory=list)
    writes: int = 0
    write_failed: int = 0
    reads: int = 0
    read_failed: int = 0
    retries: int = 0
    rejected: int = 0
    errors: dict[str, int] = field(default_factory=lambda: defaultdict(int))


@dataclass
class Ledger:
    """Expected final state of everything a worker touched."""

    lines: dict[int, tuple[int, int]] = field(default_factory=dict)  # line id -> (order_no, qty)
    deleted: set[int] = field(default_factory=set)
    status: dict[int, str] = field(default_factory=dict)  # order_no -> status
    placed: int = 0
    acked_writes: int = 0


class Workload:
    def __init__(self, n_workers: int = 8, n_customers: int = 2000, n_products: int = 300, seed_: int = 7,
                 ops_per_s_per_worker: float = 60.0, statement_timeout_ms: int = 2000, owned_sample: int = 3000):
        self.n = n_workers
        self.customers, self.products = seed.catalog(n_customers, n_products, seed_)
        self.flags = FlagCache()
        self.rate = ops_per_s_per_worker
        self.timeout_ms = statement_timeout_ms
        self.owned_sample = owned_sample
        self.phase = "baseline"
        self.stats: dict[str, PhaseStats] = defaultdict(PhaseStats)
        self.ledgers = [Ledger() for _ in range(n_workers)]
        self._stop = threading.Event()
        self._threads: list[threading.Thread] = []
        self._stats_lock = threading.Lock()
        self.seed = seed_

    # ---------------------------------------------------------------------------------------
    def _owned_lines(self, w: int) -> dict[int, list[int]]:
        """A sample of existing orders this worker owns: order_no -> line ids."""
        with db.connect() as c:
            rows = c.execute(
                "SELECT order_no, array_agg(id ORDER BY id) FROM public.orders WHERE order_no %% %s = %s"
                " GROUP BY order_no ORDER BY random() LIMIT %s", (self.n, w, self.owned_sample)).fetchall()
        return {o: list(ids) for o, ids in rows}

    def start(self) -> None:
        # snapshot every worker's share BEFORE any worker starts placing orders; otherwise a new
        # order placed by worker 0 can land in worker 4's share too (two owners -> false "losses")
        owned = [self._owned_lines(w) for w in range(self.n)]
        for w in range(self.n):
            t = threading.Thread(target=self._worker, args=(w, owned[w]), daemon=True)
            t.start()
            self._threads.append(t)

    def stop(self) -> None:
        self._stop.set()
        for t in self._threads:
            t.join()

    def set_phase(self, name: str) -> None:
        self.phase = name

    def _record(self, phase: str, kind: str, ms: float, res) -> None:
        with self._stats_lock:
            st = self.stats[phase]
            st.retries += res.retries
            st.rejected += res.rejected
            if kind == "read":
                st.reads += 1
                st.read_lat_ms.append(ms)
                if not res.ok:
                    st.read_failed += 1
            else:
                st.writes += 1
                st.write_lat_ms.append(ms)
                if not res.ok:
                    st.write_failed += 1
                    st.errors[res.error or "?"] += 1

    def _worker(self, w: int, owned: dict[int, list[int]]) -> None:
        rng = random.Random(self.seed * 1000 + w)
        app = OrderApp(self.flags, self.timeout_ms)
        led = self.ledgers[w]
        keys = list(owned)  # orders never disappear: we never delete an order's last line
        interval = 1.0 / self.rate
        try:
            while not self._stop.is_set():
                t_next = time.monotonic() + interval
                phase = self.phase
                r = rng.random()
                kind = "write"
                t0 = time.perf_counter()
                if r < 0.25 or not keys:
                    res = self._place(app, rng)
                    if res.ok:
                        owned[res.order_no] = [lid for lid, _ in res.lines]
                        keys.append(res.order_no)
                        led.placed += 1
                        for lid, q in res.lines:
                            led.lines[lid] = (res.order_no, q)
                        led.status[res.order_no] = "pending"
                elif r < 0.50:
                    o = rng.choice(keys)
                    st = rng.choice(schema.STATUSES)
                    res = app.update_status(o, st)
                    if res.ok and res.rows:
                        led.status[o] = st
                elif r < 0.75:
                    o = rng.choice(keys)
                    lid = rng.choice(owned[o])
                    q = rng.randint(1, 9)
                    res = app.update_qty(lid, q)
                    if res.ok and res.rows:
                        led.lines[lid] = (o, q)
                elif r < 0.80:
                    o = rng.choice(keys)
                    if len(owned[o]) < 2:
                        continue
                    lid = owned[o].pop()
                    res = app.delete_line(lid)
                    if res.ok:
                        led.deleted.add(lid)
                        led.lines.pop(lid, None)
                else:
                    kind = "read"
                    res = app.read_order(rng.choice(keys))
                ms = (time.perf_counter() - t0) * 1000
                if kind == "write" and res.ok:
                    led.acked_writes += 1
                self._record(phase, kind, ms, res)
                delay = t_next - time.monotonic()
                if delay > 0:
                    time.sleep(delay)
        finally:
            app.close()

    def _place(self, app: OrderApp, rng: random.Random):
        c = self.customers[rng.randrange(len(self.customers))]
        lines = []
        for _ in range(rng.randint(1, 3)):
            p = self.products[rng.randrange(len(self.products))]
            lines.append(NewLine(p.sku, p.name, p.base_price, rng.randint(1, 5)))
        return app.place_order(c.email, c.name, c.phone, c.addresses[0], lines)

    # ---------------------------------------------------------------------------------------
    def summary(self) -> dict[str, dict]:
        out = {}
        for ph, st in self.stats.items():
            out[ph] = {
                "writes": st.writes, "write_failed": st.write_failed,
                "write_p50_ms": percentile(st.write_lat_ms, 50), "write_p99_ms": percentile(st.write_lat_ms, 99),
                "write_max_ms": max(st.write_lat_ms, default=float("nan")),
                "reads": st.reads, "read_failed": st.read_failed,
                "read_p50_ms": percentile(st.read_lat_ms, 50), "read_p99_ms": percentile(st.read_lat_ms, 99),
                "retries": st.retries, "rejected_then_redone": st.rejected, "errors": dict(st.errors),
            }
        return out

    def totals(self) -> dict[str, int]:
        return {
            "writes": sum(s.writes for s in self.stats.values()),
            "write_failed": sum(s.write_failed for s in self.stats.values()),
            "acked_writes": sum(led.acked_writes for led in self.ledgers),
            "orders_placed": sum(led.placed for led in self.ledgers),
        }


@dataclass
class LedgerCheck:
    checked: int
    lost_orders: int  # acknowledged new orders that are missing
    lost_line_updates: int  # acknowledged quantity (or new line) that is missing or wrong
    lost_status_updates: int
    resurrected_lines: int  # acknowledged deletes that came back
    examples: list[str] = field(default_factory=list)

    @property
    def lost(self) -> int:
        return self.lost_orders + self.lost_line_updates + self.lost_status_updates + self.resurrected_lines


def check_ledger(conn: psycopg.Connection, ledgers: list[Ledger], where: str = "normalized") -> LedgerCheck:
    """Compare every acknowledged write against the final state of ``where`` (normalized|legacy)."""
    if where == "normalized":
        items = dict(((i, (o, q)) for i, o, q in conn.execute(
            "SELECT id, order_no, quantity FROM normalized.order_items").fetchall()))
        status = dict(conn.execute("SELECT order_no, status FROM normalized.orders").fetchall())
    else:
        items = {i: (o, q) for i, o, q in conn.execute("SELECT id, order_no, quantity FROM public.orders").fetchall()}
        status = dict(conn.execute(
            "SELECT DISTINCT ON (order_no) order_no, lower(btrim(status)) FROM public.orders"
            " ORDER BY order_no, updated_at DESC, id DESC").fetchall())
    lost_orders = lost_lines = lost_status = resurrected = checked = 0
    ex: list[str] = []
    for led in ledgers:
        for lid, exp in led.lines.items():
            checked += 1
            if items.get(lid) != exp:
                lost_lines += 1
                ex.append(f"line {lid}: expected {exp}, found {items.get(lid)}")
        for o, st in led.status.items():
            checked += 1
            if o not in status:
                lost_orders += 1
            elif status[o] != st:
                lost_status += 1
                ex.append(f"order {o}: expected status {st}, found {status[o]}")
        for lid in led.deleted:
            checked += 1
            if lid in items:
                resurrected += 1
                ex.append(f"line {lid}: deleted but present")
    return LedgerCheck(checked, lost_orders, lost_lines, lost_status, resurrected, ex[:20])
