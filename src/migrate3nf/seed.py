"""Seed the legacy wide table with realistic, dirty data.

The anomalies are the ones a table like this collects after years in production:

* the same customer typed with different email case / stray whitespace
* the same email with different names ("Ana Ruiz" vs "A. Ruiz"), and customers who moved
* addresses that differ only by whitespace or case
* product names that drifted ("Desk Lamp" vs "desk lamp "), SKUs in lower case
* prices that change over time, so the same SKU has many unit prices
* order-level facts (status) that disagree between lines of one order
  (an UPDATE that only touched some lines), and status casing ("Shipped")
* the same SKU twice in one order
"""

from __future__ import annotations

import random
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import psycopg

from . import schema

FIRST = ["Ana", "Ben", "Chen", "Dara", "Eli", "Fatima", "Gus", "Hana", "Ivan", "Jade", "Kofi", "Lena", "Mo", "Nia"]
LAST = ["Ruiz", "Okafor", "Smith", "Tanaka", "Novak", "Patel", "Haddad", "Kim", "Larsen", "Mendes", "Zhou"]
STREETS = ["Main St", "Oak Ave", "Harbor Rd", "Elm St", "Station Rd", "Park Lane", "Mill Way"]
CITIES = [("Springfield", "US"), ("Lyon", "FR"), ("Leeds", "GB"), ("Pune", "IN"), ("Austin", "US"), ("Porto", "PT")]
NOUNS = ["Lamp", "Mug", "Chair", "Cable", "Notebook", "Backpack", "Kettle", "Monitor", "Pen", "Desk"]
ADJ = ["Desk", "Travel", "Steel", "Mini", "Pro", "Classic", "Eco", "Smart"]
EPOCH = datetime(2023, 1, 1, tzinfo=UTC)

COLUMNS = (
    "id, order_no, ordered_at, status, customer_email, customer_name, customer_phone, ship_street, ship_city, "
    "ship_zip, ship_country, product_sku, product_name, unit_price, quantity, updated_at"
)


@dataclass(frozen=True)
class Customer:
    email: str
    name: str
    phone: str | None
    addresses: tuple[tuple[str, str, str, str], ...]


@dataclass(frozen=True)
class Product:
    sku: str
    name: str
    base_price: float


def catalog(n_customers: int, n_products: int, seed: int = 7) -> tuple[list[Customer], list[Product]]:
    rng = random.Random(seed)
    customers = []
    for i in range(n_customers):
        name = f"{rng.choice(FIRST)} {rng.choice(LAST)}"
        addrs = []
        for _ in range(2 if rng.random() < 0.08 else 1):  # some customers moved
            city, country = rng.choice(CITIES)
            addrs.append((f"{rng.randint(1, 999)} {rng.choice(STREETS)}", city, f"{rng.randint(10000, 99999)}", country))
        phone = None if rng.random() < 0.2 else f"+1-555-{rng.randint(1000000, 9999999)}"
        customers.append(Customer(f"user{i}@example.com", name, phone, tuple(addrs)))
    products = [
        Product(f"SKU-{i:05d}", f"{rng.choice(ADJ)} {rng.choice(NOUNS)}", round(rng.uniform(2, 400), 2))
        for i in range(n_products)
    ]
    return customers, products


def price_at(p: Product, when: datetime) -> float:
    """Prices drift up ~8%/year: the reason order_items must snapshot unit_price."""
    years = (when - EPOCH).days / 365.0
    return round(p.base_price * (1 + 0.08 * years), 2)


def _dirty_email(rng: random.Random, email: str) -> str:
    r = rng.random()
    if r < 0.08:
        return email.upper()
    if r < 0.15:
        return f" {email.capitalize()} "
    return email


def _dirty_name(rng: random.Random, name: str) -> str:
    r = rng.random()
    if r < 0.06:
        first, last = name.split(" ", 1)
        return f"{first[0]}. {last}"
    if r < 0.10:
        return name.lower()
    return name


def _dirty_addr(rng: random.Random, a: tuple[str, str, str, str]) -> tuple[str, str, str, str]:
    street, city, zip_, country = a
    if rng.random() < 0.08:
        street = street.replace(" ", "  ")
    if rng.random() < 0.08:
        city = city.lower()
    if rng.random() < 0.05:
        country = country.lower() + " "
    return street, city, zip_, country


def generate(n_orders: int, n_customers: int, n_products: int, seed: int = 7):
    """Yield legacy rows (one per line). ~2.5 lines per order on average."""
    customers, products = catalog(n_customers, n_products, seed)
    rng = random.Random(seed + 1)
    line_id = 0
    span = (datetime(2026, 6, 1, tzinfo=UTC) - EPOCH).total_seconds()
    for order_no in range(1, n_orders + 1):
        c = customers[rng.randrange(n_customers)]
        email = _dirty_email(rng, c.email)
        name = _dirty_name(rng, c.name)
        addr = _dirty_addr(rng, c.addresses[-1] if len(c.addresses) > 1 and rng.random() < 0.5 else c.addresses[0])
        ordered_at = EPOCH + timedelta(seconds=rng.random() * span)
        status = rng.choice(schema.STATUSES)
        if rng.random() < 0.03:
            status = status.capitalize()
        n_lines = rng.choice((1, 1, 2, 2, 3, 3, 4, 5))
        picked = [products[rng.randrange(n_products)] for _ in range(n_lines)]
        if n_lines > 1 and rng.random() < 0.02:
            picked[-1] = picked[0]  # the same SKU twice in one order
        stale_line = rng.randrange(n_lines) if n_lines > 1 and rng.random() < 0.03 else -1
        for k, p in enumerate(picked):
            line_id += 1
            sku = p.sku.lower() if rng.random() < 0.03 else p.sku
            pname = p.name.lower() + " " if rng.random() < 0.05 else p.name
            updated = ordered_at + timedelta(seconds=60 + k)
            line_status = status
            if k == stale_line:  # an UPDATE that missed this line: older timestamp, older status
                line_status = "pending"
                updated = ordered_at + timedelta(seconds=1)
            yield (
                line_id, order_no, ordered_at, line_status, email, name, c.phone, *addr,
                sku, pname, price_at(p, ordered_at), rng.randint(1, 5), updated,
            )


def seed_legacy(conn: psycopg.Connection, n_orders: int, n_customers: int, n_products: int, seed: int = 7) -> int:
    """Drop everything and build the "before" world. Returns the number of legacy lines."""
    conn.execute("DROP SCHEMA IF EXISTS normalized CASCADE")
    conn.execute("DROP SCHEMA IF EXISTS migration CASCADE")
    conn.execute(schema.LEGACY_DDL)
    n = 0
    with conn.cursor() as cur, cur.copy(f"COPY public.orders ({COLUMNS}) FROM STDIN") as cp:
        for row in generate(n_orders, n_customers, n_products, seed):
            cp.write_row(row)
            n += 1
    conn.execute(schema.LEGACY_INDEXES)
    conn.execute("SELECT setval('public.orders_id_seq', (SELECT max(id) FROM public.orders))")
    conn.execute("SELECT setval('public.order_no_seq', (SELECT max(order_no) FROM public.orders))")
    conn.execute("ANALYZE public.orders")
    return n
