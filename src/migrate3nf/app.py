"""The order service: the application whose table is being migrated underneath it.

It reads two flags from ``migration.flags`` (cached briefly, like a real feature-flag client):
``read_from`` and ``write_to``, each ``legacy`` or ``normalized``. Every operation exists in both
shapes, so the migration can move reads and writes independently.
"""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass

import psycopg
from psycopg import errors

from . import db, schema


class FlagCache:
    """Process-wide flag cache. A short TTL means writers can act on a stale value for up to
    ``ttl_s`` after a flip, which is exactly why "stop old writes" has to reject, not trust."""

    def __init__(self, ttl_s: float = 0.2):
        self.ttl_s = ttl_s
        self._lock = threading.Lock()
        self._flags = {"read_from": "legacy", "write_to": "legacy"}
        self._at = 0.0

    def get(self, conn: psycopg.Connection, force: bool = False) -> dict[str, str]:
        now = time.monotonic()
        with self._lock:
            if not force and now - self._at < self.ttl_s:
                return dict(self._flags)
        try:
            rows = conn.execute("SELECT key, value FROM migration.flags").fetchall()
            flags = {"read_from": "legacy", "write_to": "legacy", **dict(rows)}
        except errors.UndefinedTable:
            flags = {"read_from": "legacy", "write_to": "legacy"}
        with self._lock:
            self._flags, self._at = flags, time.monotonic()
        return dict(flags)


@dataclass
class NewLine:
    sku: str
    name: str
    price: float
    qty: int


@dataclass
class OpResult:
    ok: bool
    rows: int = 0
    lines: tuple[tuple[int, int], ...] = ()  # (line id, qty) of a placed order
    order_no: int | None = None
    retries: int = 0
    rejected: int = 0  # writes bounced by the retired legacy table and redone on the new schema
    error: str | None = None


class OrderApp:
    """One instance per worker thread (one connection each)."""

    def __init__(self, flags: FlagCache, statement_timeout_ms: int = 2000):
        self.flags = flags
        self.conn = db.connect(autocommit=False, statement_timeout_ms=statement_timeout_ms)

    def close(self) -> None:
        self.conn.close()

    # ---- dispatch with retries --------------------------------------------------------------
    def _run(self, kind: str, fn_name: str, *args) -> OpResult:
        retries = rejected = 0
        force = False
        for _ in range(6):
            mode = self.flags.get(self.conn, force=force)[kind]
            self.conn.rollback()  # the flag read must not hold a snapshot
            fn = getattr(self, f"_{fn_name}_{mode}")
            try:
                with self.conn.transaction():
                    res = fn(*args)
                res.retries, res.rejected = retries, rejected
                return res
            except db.RETRYABLE:
                retries += 1
                time.sleep(0.002 * retries)
            except psycopg.Error as e:
                if getattr(e, "sqlstate", None) == schema.LEGACY_RETIRED_SQLSTATE:
                    rejected += 1
                    force = True  # stale flag: re-read it and redo the write on the new schema
                    continue
                return OpResult(False, retries=retries, rejected=rejected, error=type(e).__name__)
        return OpResult(False, retries=retries, rejected=rejected, error="retries exhausted")

    def place_order(self, email: str, name: str, phone: str | None, addr: tuple[str, str, str, str],
                    lines: list[NewLine], status: str = "pending") -> OpResult:
        return self._run("write_to", "place_order", email, name, phone, addr, lines, status)

    def update_status(self, order_no: int, status: str) -> OpResult:
        return self._run("write_to", "update_status", order_no, status)

    def update_qty(self, line_id: int, qty: int) -> OpResult:
        return self._run("write_to", "update_qty", line_id, qty)

    def delete_line(self, line_id: int) -> OpResult:
        return self._run("write_to", "delete_line", line_id)

    def read_order(self, order_no: int) -> OpResult:
        return self._run("read_from", "read_order", order_no)

    # ---- legacy shape -------------------------------------------------------------------------
    def _place_order_legacy(self, email, name, phone, addr, lines, status) -> OpResult:
        c = self.conn
        order_no = c.execute("SELECT nextval('public.order_no_seq')").fetchone()[0]
        params = []
        for ln in lines:
            params += [order_no, status, email, name, phone, *addr, ln.sku, ln.name, ln.price, ln.qty]
        values = ",".join(["(%s, clock_timestamp(), %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)"] * len(lines))
        ids = c.execute(
            "INSERT INTO public.orders (order_no, ordered_at, status, customer_email, customer_name, customer_phone,"
            " ship_street, ship_city, ship_zip, ship_country, product_sku, product_name, unit_price, quantity)"
            f" VALUES {values} RETURNING id, quantity", params).fetchall()
        return OpResult(True, len(ids), tuple((r[0], r[1]) for r in ids), order_no)

    def _update_status_legacy(self, order_no, status) -> OpResult:
        cur = self.conn.execute(
            "UPDATE public.orders SET status = %s, updated_at = clock_timestamp() WHERE order_no = %s",
            (status, order_no))
        return OpResult(True, cur.rowcount)

    def _update_qty_legacy(self, line_id, qty) -> OpResult:
        cur = self.conn.execute(
            "UPDATE public.orders SET quantity = %s, updated_at = clock_timestamp() WHERE id = %s", (qty, line_id))
        return OpResult(True, cur.rowcount)

    def _delete_line_legacy(self, line_id) -> OpResult:
        cur = self.conn.execute("DELETE FROM public.orders WHERE id = %s", (line_id,))
        return OpResult(True, cur.rowcount)

    def _read_order_legacy(self, order_no) -> OpResult:
        rows = self.conn.execute(
            "SELECT id, status, customer_email, product_sku, quantity, unit_price FROM public.orders"
            " WHERE order_no = %s", (order_no,)).fetchall()
        return OpResult(True, len(rows))

    # ---- normalized shape ---------------------------------------------------------------------
    def _place_order_normalized(self, email, name, phone, addr, lines, status) -> OpResult:
        c = self.conn
        email = email.strip().lower()
        cust = c.execute(
            "INSERT INTO normalized.customers (email, name, phone) VALUES (%s, %s, %s)"
            " ON CONFLICT (email) DO UPDATE SET name = EXCLUDED.name, phone = coalesce(EXCLUDED.phone, customers.phone)"
            " RETURNING id", (email, " ".join(name.split()), phone)).fetchone()[0]
        street, city, zip_, country = addr
        addr_id = c.execute(
            "INSERT INTO normalized.addresses (customer_id, street, city, zip, country) VALUES (%s, %s, %s, %s, %s)"
            " ON CONFLICT (customer_id, street, city, zip, country) DO UPDATE SET street = EXCLUDED.street"
            " RETURNING id",
            (cust, " ".join(street.split()), " ".join(city.split()).title(), zip_.strip().upper(),
             country.strip().upper())).fetchone()[0]
        order_no = c.execute("SELECT nextval('public.order_no_seq')").fetchone()[0]
        c.execute(
            "INSERT INTO normalized.orders (order_no, customer_id, shipping_address_id, status, ordered_at)"
            " VALUES (%s, %s, %s, %s, clock_timestamp())", (order_no, cust, addr_id, status))
        ids = []
        for ln in sorted(lines, key=lambda x: x.sku):
            pid = c.execute(
                "INSERT INTO normalized.products (sku, name, current_price) VALUES (%s, %s, %s)"
                " ON CONFLICT (sku) DO UPDATE SET name = EXCLUDED.name, current_price = EXCLUDED.current_price"
                " RETURNING id", (ln.sku.strip().upper(), " ".join(ln.name.split()), ln.price)).fetchone()[0]
            ids.append(c.execute(
                "INSERT INTO normalized.order_items (id, order_no, product_id, quantity, unit_price)"
                " VALUES (nextval('public.orders_id_seq'), %s, %s, %s, %s) RETURNING id, quantity",
                (order_no, pid, ln.qty, ln.price)).fetchone())
        return OpResult(True, len(ids), tuple(ids), order_no)

    def _update_status_normalized(self, order_no, status) -> OpResult:
        cur = self.conn.execute("UPDATE normalized.orders SET status = %s WHERE order_no = %s", (status, order_no))
        return OpResult(True, cur.rowcount)

    def _update_qty_normalized(self, line_id, qty) -> OpResult:
        cur = self.conn.execute("UPDATE normalized.order_items SET quantity = %s WHERE id = %s", (qty, line_id))
        return OpResult(True, cur.rowcount)

    def _delete_line_normalized(self, line_id) -> OpResult:
        row = self.conn.execute("DELETE FROM normalized.order_items WHERE id = %s RETURNING order_no",
                                (line_id,)).fetchone()
        if row:  # same semantics as the legacy table: an order with no lines disappears
            self.conn.execute(
                "DELETE FROM normalized.orders o WHERE order_no = %s"
                " AND NOT EXISTS (SELECT 1 FROM normalized.order_items i WHERE i.order_no = o.order_no)", (row[0],))
        return OpResult(True, 1 if row else 0)

    def _read_order_normalized(self, order_no) -> OpResult:
        rows = self.conn.execute(
            "SELECT i.id, o.status, c.email, p.sku, i.quantity, i.unit_price FROM normalized.orders o"
            " JOIN normalized.customers c ON c.id = o.customer_id"
            " JOIN normalized.order_items i ON i.order_no = o.order_no"
            " JOIN normalized.products p ON p.id = i.product_id WHERE o.order_no = %s", (order_no,)).fetchall()
        return OpResult(True, len(rows))
