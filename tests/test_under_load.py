"""The whole point: migrate while 6 writers keep inserting/updating/deleting, and prove nothing
acknowledged was lost. The same load against the naive strategies must lose writes (or block),
so the ledger check is not vacuous."""

import time

from migrate3nf import Migration, naive
from migrate3nf.workload import Workload, check_ledger


def _load(timeout_ms=2000) -> Workload:
    wl = Workload(n_workers=6, n_customers=300, n_products=80, ops_per_s_per_worker=60,
                  statement_timeout_ms=timeout_ms, owned_sample=500)
    wl.start()
    time.sleep(0.5)
    return wl


def test_expand_contract_under_load_loses_nothing(pg):
    wl = _load()
    m = Migration()
    m.expand()
    m.dual_write()
    time.sleep(0.5)
    wl.set_phase("backfill")
    m.backfill(batch_size=200, sleep_s=0.01)
    rep = m.verify(sample=1000)  # live, while writes continue
    assert rep.ok, rep.summary()
    m.cutover_reads()
    time.sleep(0.5)
    m.stop_old_writes()
    time.sleep(0.5)
    m.contract(drain_s=0.3)
    time.sleep(0.5)
    wl.stop()
    t = wl.totals()
    assert t["writes"] > 500 and t["write_failed"] == 0
    lc = check_ledger(m.conn, wl.ledgers, "normalized")
    assert lc.checked > 300
    assert lc.lost == 0, lc.examples


def test_copy_then_switch_loses_acknowledged_writes(pg):
    wl = _load()
    naive.copy_then_switch(pg)
    time.sleep(0.5)
    wl.stop()
    lc = check_ledger(pg, wl.ledgers, "normalized")
    # writes acknowledged during the copy went to the old table only; they're gone
    assert lc.lost > 0
    assert wl.totals()["write_failed"] == 0  # and nobody was told


def test_backfill_before_dual_write_diverges(pg):
    wl = _load()
    m = Migration()
    m.expand()
    m.backfill(batch_size=200, sleep_s=0.01, require_dual_write=False)
    time.sleep(0.3)  # writes in this gap reach only the legacy table
    m.dual_write()
    wl.stop()
    rep = m.verify(sample=1000)
    assert not rep.ok and rep.diff > 0
    assert check_ledger(pg, wl.ledgers, "normalized").lost > 0
    assert check_ledger(pg, wl.ledgers, "legacy").lost == 0  # the ledger is right; the copy is wrong


def test_locked_big_bang_blocks_writes(pg):
    wl = _load(timeout_ms=150)
    wl.set_phase("copy")
    info = naive.locked_big_bang(pg)
    wl.set_phase("after")
    time.sleep(0.5)
    wl.stop()
    s = wl.summary()["copy"]
    # every write during the copy waited on the lock: either it timed out or it waited ~the lock time
    assert s["write_failed"] > 0 or s["write_max_ms"] >= 0.5 * info["write_block_ms"]
