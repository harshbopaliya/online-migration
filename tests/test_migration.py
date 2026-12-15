"""Phase-by-phase behaviour against a real Postgres (no concurrent load here)."""

import psycopg
import pytest

from migrate3nf import GateError, Migration, verify
from migrate3nf.app import FlagCache, NewLine, OrderApp


def _count(conn, sql):
    return conn.execute(sql).fetchone()[0]


def test_seed_contains_the_anomalies(pg):
    emails = _count(pg, "SELECT count(DISTINCT customer_email) FROM public.orders")
    canon = _count(pg, "SELECT count(DISTINCT lower(btrim(customer_email))) FROM public.orders")
    assert emails > canon  # same customer, differently typed
    assert _count(pg, "SELECT count(*) FROM (SELECT lower(btrim(customer_email)) FROM public.orders"
                      " GROUP BY 1 HAVING count(DISTINCT customer_name) > 1) x") > 0
    assert _count(pg, "SELECT count(*) FROM (SELECT order_no FROM public.orders GROUP BY 1"
                      " HAVING count(DISTINCT lower(status)) > 1) x") > 0  # update anomaly
    assert _count(pg, "SELECT count(*) FROM (SELECT upper(btrim(product_sku)) FROM public.orders GROUP BY 1"
                      " HAVING count(DISTINCT unit_price) > 1) x") > 0  # price drift


def test_full_run_ends_in_clean_3nf(pg):
    lines = _count(pg, "SELECT count(*) FROM public.orders")
    orders = _count(pg, "SELECT count(DISTINCT order_no) FROM public.orders")
    amount = _count(pg, "SELECT sum(quantity * unit_price) FROM public.orders")
    emails = _count(pg, "SELECT count(DISTINCT lower(btrim(customer_email))) FROM public.orders")
    out = Migration(pg).run_all(batch_size=300)
    assert out["verify"]["result"].ok
    assert _count(pg, "SELECT to_regclass('public.orders') IS NULL")  # contracted
    assert _count(pg, "SELECT count(*) FROM normalized.order_items") == lines
    assert _count(pg, "SELECT count(*) FROM normalized.orders") == orders
    assert _count(pg, "SELECT sum(quantity * unit_price) FROM normalized.order_items") == amount
    assert _count(pg, "SELECT count(*) FROM normalized.customers") == emails  # de-duplicated
    assert _count(pg, "SELECT count(*) FROM information_schema.columns WHERE table_schema = 'normalized'"
                      " AND column_name LIKE 'src_%'") == 0
    # the line-id sequence survived the DROP TABLE and new lines continue from it
    app = OrderApp(FlagCache(ttl_s=0))
    res = app.place_order("new@example.com", "New Person", None, ("1 A St", "Lyon", "69001", "FR"),
                          [NewLine("SKU-NEW", "Thing", 3.5, 2)])
    app.close()
    assert res.ok and res.lines[0][0] > lines


def test_dirty_data_resolution_rules(pg):
    Migration(pg).run_all(batch_size=500)
    # one product, many historic prices: unit_price is a snapshot, current_price is the latest
    sku, n_prices = pg.execute(
        "SELECT p.sku, count(DISTINCT i.unit_price) FROM normalized.order_items i"
        " JOIN normalized.products p ON p.id = i.product_id GROUP BY p.sku ORDER BY 2 DESC LIMIT 1").fetchone()
    assert n_prices > 1
    latest = pg.execute(
        "SELECT i.unit_price FROM normalized.order_items i JOIN normalized.orders o ON o.order_no = i.order_no"
        " JOIN normalized.products p ON p.id = i.product_id WHERE p.sku = %s ORDER BY o.ordered_at DESC, i.id DESC"
        " LIMIT 1", (sku,)).fetchone()[0]
    assert pg.execute("SELECT current_price FROM normalized.products WHERE sku = %s", (sku,)).fetchone()[0] == latest
    # every stored value is canonical
    assert _count(pg, "SELECT count(*) FROM normalized.customers WHERE email <> lower(btrim(email))") == 0
    assert _count(pg, "SELECT count(*) FROM normalized.addresses WHERE street ~ '\\s\\s' OR country <> upper(country)") == 0
    assert _count(pg, "SELECT count(*) FROM normalized.products WHERE sku <> upper(sku)") == 0


def test_mixed_status_order_takes_latest_line(pg):
    o = pg.execute("SELECT order_no FROM public.orders GROUP BY 1 HAVING count(DISTINCT lower(status)) > 1"
                   " LIMIT 1").fetchone()[0]
    latest = pg.execute("SELECT lower(btrim(status)) FROM public.orders WHERE order_no = %s"
                        " ORDER BY updated_at DESC, id DESC LIMIT 1", (o,)).fetchone()[0]
    m = Migration(pg)
    m.expand()
    m.dual_write()
    m.backfill(batch_size=1000)
    assert pg.execute("SELECT status FROM normalized.orders WHERE order_no = %s", (o,)).fetchone()[0] == latest


def test_phases_are_idempotent(pg):
    m = Migration(pg)
    for _ in range(2):
        m.expand()
        m.dual_write()
    m.backfill(batch_size=700)
    first = _count(pg, "SELECT count(*) FROM normalized.order_items")
    pg.execute("DELETE FROM migration.checkpoint")  # force a full second pass
    m.backfill(batch_size=700)
    assert _count(pg, "SELECT count(*) FROM normalized.order_items") == first
    assert m.verify().ok


def test_backfill_resumes_from_checkpoint(pg):
    m = Migration(pg)
    m.expand()
    m.dual_write()
    part = m.backfill(batch_size=500, max_batches=3)  # "crash" after 3 batches
    assert part.batches == 3 and not m.done("backfill")
    rest = Migration().backfill(batch_size=500)  # a new process
    assert rest.resumed_from > 0
    assert part.rows + rest.rows == _count(pg, "SELECT count(*) FROM public.orders")
    assert m.done("backfill") and m.verify().ok


def test_verify_counts_exact_differences(pg):
    m = Migration(pg)
    m.expand()
    m.dual_write()
    m.backfill(batch_size=1000)
    assert m.verify().diff == 0
    pg.execute("ALTER TABLE public.orders DISABLE TRIGGER USER")  # simulate drift behind the trigger's back
    pg.execute("UPDATE public.orders SET quantity = quantity + 1 WHERE id IN (10, 20, 30)")
    cur = pg.execute("SELECT status FROM normalized.orders WHERE order_no = 5").fetchone()[0]
    new = "cancelled" if cur != "cancelled" else "paid"
    pg.execute("UPDATE public.orders SET status = %s, updated_at = clock_timestamp() WHERE order_no = 5", (new,))
    pg.execute("ALTER TABLE public.orders ENABLE TRIGGER USER")
    rep = verify(pg, sample=2000)
    assert rep.line_rows_diff == 6  # 3 rows, each missing on one side and extra on the other
    assert rep.order_rows_diff == 2
    assert rep.legacy_amount != rep.new_amount
    assert rep.sample_mismatches >= 1 and not rep.ok
    pg.execute("SELECT normalized.sync_orders(ARRAY(SELECT DISTINCT order_no FROM public.orders"
               " WHERE id IN (10, 20, 30) OR order_no = 5))")  # repair = re-sync those orders
    assert verify(pg).ok


def test_gates(pg):
    m = Migration(pg)
    m.expand()
    with pytest.raises(GateError):
        m.cutover_reads()  # not verified
    m.dual_write()
    m.backfill()
    pg.execute("UPDATE normalized.order_items SET quantity = quantity + 1 WHERE id = 1")
    assert not m.verify().ok
    with pytest.raises(GateError):
        m.cutover_reads()  # verify failed
    pg.execute("SELECT normalized.sync_orders(ARRAY[(SELECT order_no FROM public.orders WHERE id = 1)])")
    assert m.verify().ok
    m.cutover_reads()
    pg.execute("UPDATE normalized.order_items SET quantity = quantity + 1 WHERE id = 1")
    with pytest.raises(GateError):
        m.stop_old_writes()  # re-verifies before it stops syncing


def test_dual_write_is_synchronous(pg):
    m = Migration(pg)
    m.expand()
    m.dual_write()
    app = OrderApp(FlagCache(ttl_s=0))
    res = app.place_order("Zed@Example.com ", "Zed", None, ("9  Oak Ave", "leeds", "LS1", "gb"),
                          [NewLine("sku-x", "X", 1.0, 1), NewLine("SKU-Y", "Y", 2.0, 3)])
    assert res.ok
    (lid1, _), (lid2, _) = res.lines
    assert pg.execute("SELECT c.email, a.city, a.country FROM normalized.orders o JOIN normalized.customers c"
                      " ON c.id = o.customer_id JOIN normalized.addresses a ON a.id = o.shipping_address_id"
                      " WHERE order_no = %s", (res.order_no,)).fetchone() == ("zed@example.com", "Leeds", "GB")
    assert app.update_qty(lid1, 7).ok
    assert app.update_status(res.order_no, "paid").ok
    assert app.delete_line(lid2).ok
    assert pg.execute("SELECT quantity FROM normalized.order_items WHERE id = %s", (lid1,)).fetchone()[0] == 7
    assert _count(pg, f"SELECT count(*) FROM normalized.order_items WHERE id = {lid2}") == 0
    assert pg.execute("SELECT status FROM normalized.orders WHERE order_no = %s", (res.order_no,)).fetchone()[0] == "paid"
    assert app.delete_line(lid1).ok  # last line gone -> order gone, like the legacy table
    assert _count(pg, f"SELECT count(*) FROM normalized.orders WHERE order_no = {res.order_no}") == 0
    app.close()


def test_stop_old_writes_rejects_and_app_redoes_stale_writes(pg):
    m = Migration(pg)
    m.expand()
    m.dual_write()
    m.backfill()
    m.verify()
    m.cutover_reads()
    stale = FlagCache(ttl_s=3600)
    app = OrderApp(stale)
    assert stale.get(app.conn)["write_to"] == "legacy"  # cached before the flip
    app.conn.rollback()
    m.stop_old_writes()
    with pytest.raises(psycopg.Error) as ei:
        pg.execute("UPDATE public.orders SET quantity = 1 WHERE id = 1")
    assert ei.value.sqlstate == "55MG1"
    res = app.update_qty(1, 4)  # stale flag says legacy -> bounced -> redone on normalized
    assert res.ok and res.rejected == 1
    assert pg.execute("SELECT quantity FROM normalized.order_items WHERE id = 1").fetchone()[0] == 4
    app.close()


def test_rollback_points(pg):
    lines = _count(pg, "SELECT count(*) FROM public.orders")
    m = Migration(pg)
    m.expand()
    m.dual_write()
    m.backfill()
    m.verify()
    m.cutover_reads()
    m.rollback_reads()
    assert m.flags()["read_from"] == "legacy"
    m.rollback_to_legacy()
    assert _count(pg, "SELECT to_regnamespace('normalized') IS NULL")
    assert _count(pg, "SELECT count(*) FROM public.orders") == lines
    app = OrderApp(FlagCache(ttl_s=0))  # the app still works against the untouched legacy table
    assert app.update_qty(1, 3).ok and app.read_order(1).ok
    app.close()
    # after the point of no return, rollback refuses instead of silently losing new writes
    m2 = Migration(pg)
    m2.run_all()
    with pytest.raises(GateError):
        m2.rollback_to_legacy()
