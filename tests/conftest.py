import pytest

from migrate3nf import db, seed

_DSN = None


def _server() -> str:
    global _DSN
    if _DSN is None:
        try:
            _DSN = db.ensure_server()
        except Exception:
            _DSN = ""
    return _DSN


@pytest.fixture
def pg():
    """A freshly seeded legacy world (~1500 orders / ~3.9k lines). Skips if no Postgres."""
    if not _server():
        pytest.skip("no Postgres: run `docker compose up -d` or `pip install pgserver`")
    conn = db.connect()
    seed.seed_legacy(conn, n_orders=1500, n_customers=300, n_products=80)
    yield conn
    conn.close()
