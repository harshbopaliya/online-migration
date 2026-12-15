"""Verification: is the 3NF copy exactly the legacy table, under the documented mapping rules?

Runs in ONE repeatable-read snapshot, so it can run while the application keeps writing: the
dual-write trigger changes both copies in the same transaction, so every snapshot sees them
consistent. Four independent checks:

1. counts            lines and orders on both sides
2. aggregates        sum(quantity * unit_price) on both sides
3. bucket checksums  md5 over each id range (lines) / order_no range (orders); a bad bucket is
                     drilled into with EXCEPT to count the exact rows that differ
4. deep compare      a random sample of orders rebuilt in Python with an independent
                     re-implementation of the mapping rules, compared field by field
"""

from __future__ import annotations

import re
import time
from dataclasses import dataclass, field
from decimal import Decimal

import psycopg

L_LINES = "SELECT id, order_no, upper(btrim(product_sku)) AS sku, quantity, unit_price FROM public.orders"
N_LINES = ("SELECT i.id, i.order_no, p.sku, i.quantity, i.unit_price FROM normalized.order_items i"
           " JOIN normalized.products p ON p.id = i.product_id")
L_ORDERS = (
    "SELECT DISTINCT ON (order_no) order_no, lower(btrim(customer_email)) AS email, lower(btrim(status)) AS status,"
    " ordered_at, normalized.norm_text(ship_street) AS street, initcap(normalized.norm_text(ship_city)) AS city,"
    " upper(btrim(ship_zip)) AS zip, upper(btrim(ship_country)) AS country"
    " FROM public.orders ORDER BY order_no, updated_at DESC, id DESC")
N_ORDERS = (
    "SELECT o.order_no, c.email, o.status, o.ordered_at, a.street, a.city, a.zip, a.country"
    " FROM normalized.orders o JOIN normalized.customers c ON c.id = o.customer_id"
    " JOIN normalized.addresses a ON a.id = o.shipping_address_id")


@dataclass
class VerifyReport:
    legacy_lines: int = 0
    new_lines: int = 0
    legacy_orders: int = 0
    new_orders: int = 0
    legacy_amount: Decimal = Decimal(0)
    new_amount: Decimal = Decimal(0)
    line_buckets: int = 0
    bad_line_buckets: int = 0
    order_buckets: int = 0
    bad_order_buckets: int = 0
    line_rows_diff: int = 0
    order_rows_diff: int = 0
    sampled_orders: int = 0
    sample_mismatches: int = 0
    examples: list[str] = field(default_factory=list)
    ms: float = 0.0

    @property
    def diff(self) -> int:
        """Total number of differing rows/facts. 0 means the copies agree."""
        return (abs(self.legacy_lines - self.new_lines) + abs(self.legacy_orders - self.new_orders)
                + self.line_rows_diff + self.order_rows_diff + self.sample_mismatches
                + (0 if self.legacy_amount == self.new_amount else 1))

    @property
    def ok(self) -> bool:
        return self.diff == 0

    def summary(self) -> str:
        return (f"lines {self.legacy_lines}/{self.new_lines}, orders {self.legacy_orders}/{self.new_orders}, "
                f"amount {self.legacy_amount}/{self.new_amount}, bad buckets {self.bad_line_buckets}+"
                f"{self.bad_order_buckets}, differing rows {self.line_rows_diff}+{self.order_rows_diff}, "
                f"sample mismatches {self.sample_mismatches}/{self.sampled_orders}")


def _buckets(conn, sql: str, key: str, bucket: int) -> dict[int, tuple[int, str]]:
    rows = conn.execute(
        f"SELECT {key} / {bucket} AS b, count(*), md5(string_agg(t::text, ',' ORDER BY {key})) FROM ({sql}) t GROUP BY b"
    ).fetchall()
    return {b: (n, h) for b, n, h in rows}


def _drill(conn, a: str, b: str, key: str, bucket: int, bad: list[int]) -> int:
    if not bad:
        return 0
    q = (f"SELECT count(*) FROM ((SELECT * FROM ({a}) x WHERE {key} / {bucket} = ANY(%(bad)s) EXCEPT ALL"
         f" SELECT * FROM ({b}) y WHERE {key} / {bucket} = ANY(%(bad)s)) UNION ALL"
         f" (SELECT * FROM ({b}) x WHERE {key} / {bucket} = ANY(%(bad)s) EXCEPT ALL"
         f" SELECT * FROM ({a}) y WHERE {key} / {bucket} = ANY(%(bad)s))) d")
    return conn.execute(q, {"bad": bad}).fetchone()[0]


# ---- independent Python re-implementation of the mapping rules (for the deep compare) ----------
def _ws(s: str) -> str:
    return " ".join(s.split())


def _initcap(s: str) -> str:
    """Postgres initcap(): upper-case the first letter of each alphanumeric run, lower the rest."""
    return re.sub(r"[A-Za-z0-9]+", lambda m: m.group(0)[0].upper() + m.group(0)[1:].lower(), s)


def expected_image(lines: list[tuple]) -> tuple[tuple, set[tuple]]:
    """legacy rows of one order -> (header, set of line facts)."""
    (_id, order_no, ordered_at, status, email, _name, _phone, street, city, zip_, country,
     _sku, _pname, _price, _qty, _upd) = max(lines, key=lambda r: (r[15], r[0]))
    header = (order_no, email.strip().lower(), status.strip().lower(), ordered_at, _ws(street), _initcap(_ws(city)),
              zip_.strip().upper(), country.strip().upper())
    items = {(r[0], r[1], r[11].strip().upper(), r[14], r[13]) for r in lines}
    return header, items


def _deep_compare(conn, sample: int, rep: VerifyReport) -> None:
    order_nos = [r[0] for r in conn.execute(
        "SELECT order_no FROM (SELECT DISTINCT order_no FROM public.orders) o ORDER BY random() LIMIT %s",
        (sample,)).fetchall()]
    rep.sampled_orders = len(order_nos)
    if not order_nos:
        return
    legacy: dict[int, list[tuple]] = {}
    for r in conn.execute("SELECT id, order_no, ordered_at, status, customer_email, customer_name, customer_phone,"
                          " ship_street, ship_city, ship_zip, ship_country, product_sku, product_name, unit_price,"
                          " quantity, updated_at FROM public.orders WHERE order_no = ANY(%s)", (order_nos,)):
        legacy.setdefault(r[1], []).append(r)
    headers = {r[0]: tuple(r) for r in conn.execute(N_ORDERS + " WHERE o.order_no = ANY(%s)", (order_nos,))}
    items: dict[int, set[tuple]] = {}
    for r in conn.execute(N_LINES + " WHERE i.order_no = ANY(%s)", (order_nos,)):
        items.setdefault(r[1], set()).add(tuple(r))
    for o in order_nos:
        exp_h, exp_i = expected_image(legacy[o])
        got_h, got_i = headers.get(o), items.get(o, set())
        if got_h != exp_h or got_i != exp_i:
            rep.sample_mismatches += 1
            if len(rep.examples) < 5:
                rep.examples.append(f"order {o}: expected {exp_h} {sorted(exp_i)} got {got_h} {sorted(got_i)}")


def verify(conn: psycopg.Connection, sample: int = 500, bucket: int = 1000) -> VerifyReport:
    rep = VerifyReport()
    t0 = time.perf_counter()
    with conn.transaction():
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        rep.legacy_lines, rep.legacy_orders, rep.legacy_amount = conn.execute(
            "SELECT count(*), count(DISTINCT order_no), coalesce(sum(quantity * unit_price), 0) FROM public.orders"
        ).fetchone()
        rep.new_lines, rep.new_amount = conn.execute(
            "SELECT count(*), coalesce(sum(quantity * unit_price), 0) FROM normalized.order_items").fetchone()
        rep.new_orders = conn.execute("SELECT count(*) FROM normalized.orders").fetchone()[0]

        lb, nb = _buckets(conn, L_LINES, "id", bucket), _buckets(conn, N_LINES, "id", bucket)
        bad = sorted(b for b in lb.keys() | nb.keys() if lb.get(b) != nb.get(b))
        rep.line_buckets, rep.bad_line_buckets = len(lb.keys() | nb.keys()), len(bad)
        rep.line_rows_diff = _drill(conn, L_LINES, N_LINES, "id", bucket, bad)

        lo, no = _buckets(conn, L_ORDERS, "order_no", bucket), _buckets(conn, N_ORDERS, "order_no", bucket)
        bad = sorted(b for b in lo.keys() | no.keys() if lo.get(b) != no.get(b))
        rep.order_buckets, rep.bad_order_buckets = len(lo.keys() | no.keys()), len(bad)
        rep.order_rows_diff = _drill(conn, L_ORDERS, N_ORDERS, "order_no", bucket, bad)

        _deep_compare(conn, sample, rep)
    rep.ms = (time.perf_counter() - t0) * 1000
    return rep
