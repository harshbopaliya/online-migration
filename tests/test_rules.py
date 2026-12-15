"""Pure-Python tests: no database needed."""

from datetime import UTC, datetime
from decimal import Decimal

from migrate3nf.seed import catalog, generate
from migrate3nf.verify import _initcap, expected_image
from migrate3nf.workload import percentile

T0 = datetime(2025, 1, 1, tzinfo=UTC)
T1 = datetime(2025, 1, 2, tzinfo=UTC)


def _line(id_, status, upd, email=" Ana@Example.com ", sku="sku-1", city="new  york", price="9.99", qty=2):
    return (id_, 7, T0, status, email, "Ana", None, "1  Main St", city, " 10001", "us ", sku, "Lamp", Decimal(price), qty, upd)


def test_initcap_matches_postgres_semantics():
    assert _initcap("new york") == "New York"
    assert _initcap("SPRINGFIELD") == "Springfield"
    assert _initcap("saint-denis") == "Saint-Denis"


def test_expected_image_latest_line_wins_and_values_normalised():
    header, items = expected_image([_line(1, "Shipped", T1), _line(2, "pending", T0, price="12.00")])
    assert header == (7, "ana@example.com", "shipped", T0, "1 Main St", "New York", "10001", "US")
    # price is a per-line snapshot: both prices survive
    assert items == {(1, 7, "SKU-1", 2, Decimal("9.99")), (2, 7, "SKU-1", 2, Decimal("12.00"))}


def test_expected_image_ties_broken_by_line_id():
    header, _ = expected_image([_line(1, "paid", T1), _line(2, "delivered", T1)])
    assert header[2] == "delivered"


def test_seed_is_deterministic_and_dirty():
    a = list(generate(400, 60, 20, seed=3))
    assert a == list(generate(400, 60, 20, seed=3))
    emails = {r[4] for r in a}
    assert len(emails) > len({e.strip().lower() for e in emails})  # case/whitespace variants
    prices: dict[str, set] = {}
    for r in a:
        prices.setdefault(r[11].strip().upper(), set()).add(r[13])
    assert any(len(p) > 1 for p in prices.values())  # price drift over time
    customers, products = catalog(60, 20, 3)
    assert len(customers) == 60 and len(products) == 20


def test_percentile():
    xs = list(range(1, 101))
    assert percentile(xs, 50) in (50, 51)
    assert percentile(xs, 99) == 99 or percentile(xs, 99) == 100
    assert percentile([], 50) != percentile([], 50)  # nan
