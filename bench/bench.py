"""Run each migration strategy under the same continuous write load and measure what happens.

    python bench/bench.py                 # ~300k legacy lines (default)
    python bench/bench.py --orders 20000  # quicker

Writes bench/results.txt.
"""

from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

from migrate3nf import db, naive, seed
from migrate3nf.migration import Migration
from migrate3nf.verify import verify
from migrate3nf.workload import Workload, check_ledger

sys.stdout.reconfigure(encoding="utf-8")
OUT: list[str] = []


def say(s: str = "") -> None:
    print(s, flush=True)
    OUT.append(s)


def phase_table(wl: Workload, order: list[str]) -> None:
    summ = wl.summary()
    say(f"  {'phase':<16}{'writes':>8}{'failed':>8}{'p50 ms':>9}{'p99 ms':>9}{'max ms':>9}"
        f"{'reads':>7}{'retried':>9}{'bounced':>9}")
    for ph in order:
        if ph not in summ:
            continue
        s = summ[ph]
        say(f"  {ph:<16}{s['writes']:>8}{s['write_failed']:>8}{s['write_p50_ms']:>9.1f}{s['write_p99_ms']:>9.1f}"
            f"{s['write_max_ms']:>9.1f}{s['reads']:>7}{s['retries']:>9}{s['rejected_then_redone']:>9}"
            + (f"   errors={s['errors']}" if s["errors"] else ""))


def fresh(args) -> int:
    with db.connect() as c:
        return seed.seed_legacy(c, args.orders, args.customers, args.products)


def make_load(args) -> Workload:
    wl = Workload(n_workers=args.workers, n_customers=args.customers, n_products=args.products,
                  ops_per_s_per_worker=args.rate, statement_timeout_ms=args.timeout_ms)
    wl.start()
    return wl


def settle(wl: Workload, name: str, s: float) -> None:
    wl.set_phase(name)
    time.sleep(s)


LABELS = {
    "online": "expand-contract (this project)",
    "nolock": "variant: dual-write + backfill WITHOUT the per-order advisory lock",
    "backfill_first": "naive: backfill first, THEN turn on dual-write",
}


def run_online(args, mode: str = "online") -> dict:
    n = fresh(args)
    lock = mode == "online"
    label = LABELS[mode]
    say(f"\n## {label}   legacy lines: {n}")
    wl = make_load(args)
    settle(wl, "baseline", args.settle)
    m = Migration()
    res: dict = {}
    wl.set_phase("expand")
    m.expand()
    if mode != "backfill_first":
        wl.set_phase("dual_write")
        m.dual_write()
        settle(wl, "dual_write", args.settle)
    wl.set_phase("backfill")
    bf = m.backfill(batch_size=args.batch, sleep_s=args.throttle, lock=mode != "nolock",
                    require_dual_write=mode != "backfill_first")
    res["backfill"] = bf
    if mode == "backfill_first":
        wl.set_phase("dual_write")
        m.dual_write()
    wl.set_phase("verify")
    v = m.verify(sample=1000)
    res["verify"] = v
    order = ["baseline", "expand", "dual_write", "backfill", "verify"]
    if mode == "backfill_first":
        order = ["baseline", "expand", "backfill", "dual_write", "verify"]
    if lock:
        m.cutover_reads()
        settle(wl, "cutover_reads", args.settle)
        wl.set_phase("stop_old_writes")
        res["stop"] = m.stop_old_writes()
        settle(wl, "new_schema_only", args.settle)
        wl.set_phase("contract")
        res["contract"] = m.contract(drain_s=0.5)
        settle(wl, "after", args.settle)
        order += ["cutover_reads", "stop_old_writes", "new_schema_only", "contract", "after"]
    else:
        settle(wl, "after", args.settle)
        order += ["after"]
    wl.stop()
    with db.connect() as c:
        if not lock:
            res["verify_end"] = verify(c, sample=1000)
        res["ledger"] = check_ledger(c, wl.ledgers, "normalized")
        res["ledger_legacy"] = None if lock else check_ledger(c, wl.ledgers, "legacy")
    phase_table(wl, order)
    say(f"  backfill: {bf.rows} rows in {bf.batches} batches of {args.batch}, {bf.seconds:.1f}s, "
        f"{bf.rows_per_s:,.0f} rows/s, throttle {args.throttle * 1000:.0f} ms/batch, "
        f"batch p50 {sorted(bf.batch_ms)[len(bf.batch_ms) // 2]:.0f} ms, deadlock retries {bf.retries}")
    say(f"  verify (live, during load): diff={v.diff}  [{v.summary()}]  {v.ms:.0f} ms")
    if not lock:
        say(f"  verify after load stopped: diff={res['verify_end'].diff}  [{res['verify_end'].summary()}]")
        for ex in res["verify_end"].examples[:2]:
            say(f"    e.g. {ex}")
        say(f"  ledger vs legacy table: lost={res['ledger_legacy'].lost} (the old table is still the system of record)")
    else:
        say(f"  stop_old_writes: {res['stop']['ms']:.0f} ms (lock tries {res['stop']['lock_tries']}), "
            f"contract: {res['contract']['ms']:.0f} ms (lock tries {res['contract']['lock_tries']})")
    lc = res["ledger"]
    say(f"  ledger vs final 3NF schema: checked {lc.checked} acknowledged facts, LOST {lc.lost} "
        f"(orders {lc.lost_orders}, line qty {lc.lost_line_updates}, status {lc.lost_status_updates}, "
        f"resurrected deletes {lc.resurrected_lines})")
    for e in lc.examples[:5]:
        say(f"    lost: {e}")
    t = wl.totals()
    say(f"  totals: writes attempted {t['writes']}, failed {t['write_failed']}, acknowledged {t['acked_writes']}")
    res["totals"] = t
    res["summary"] = wl.summary()
    return res


def run_naive(args, which: str) -> dict:
    n = fresh(args)
    say(f"\n## naive: {which}   legacy lines: {n}")
    wl = make_load(args)
    settle(wl, "baseline", args.settle)
    wl.set_phase("copy")
    with db.connect() as c:
        info = naive.copy_then_switch(c) if which == "copy_then_switch" else naive.locked_big_bang(c)
    settle(wl, "after", args.settle)
    wl.stop()
    with db.connect() as c:
        lc = check_ledger(c, wl.ledgers, "normalized")
    phase_table(wl, ["baseline", "copy", "after"])
    say(f"  copy took {info['copy_ms']:.0f} ms; writes blocked for {info['write_block_ms']:.0f} ms")
    say(f"  ledger vs final 3NF schema: checked {lc.checked} acknowledged facts, LOST {lc.lost} "
        f"(orders {lc.lost_orders}, line qty {lc.lost_line_updates}, status {lc.lost_status_updates}, "
        f"resurrected deletes {lc.resurrected_lines})")
    for e in lc.examples[:5]:
        say(f"    lost: {e}")
    t = wl.totals()
    say(f"  totals: writes attempted {t['writes']}, failed {t['write_failed']}, acknowledged {t['acked_writes']}")
    return {"info": info, "ledger": lc, "totals": t, "summary": wl.summary()}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--orders", type=int, default=120_000)
    ap.add_argument("--customers", type=int, default=20_000)
    ap.add_argument("--products", type=int, default=2_000)
    ap.add_argument("--workers", type=int, default=8)
    ap.add_argument("--rate", type=float, default=50.0, help="ops/s per worker")
    ap.add_argument("--timeout-ms", type=int, default=2000, help="app statement_timeout")
    ap.add_argument("--batch", type=int, default=2000)
    ap.add_argument("--throttle", type=float, default=0.02)
    ap.add_argument("--settle", type=float, default=3.0)
    ap.add_argument("--only", default="")
    args = ap.parse_args()
    dsn = db.ensure_server()
    if not dsn:
        sys.exit("no Postgres reachable: docker compose up -d, or pip install pgserver")
    with db.connect() as c:
        ver = c.execute("SHOW server_version").fetchone()[0]
    say(f"# online-migration bench  (PostgreSQL {ver}; {args.workers} writers x {args.rate:.0f} ops/s, "
        f"app statement_timeout {args.timeout_ms} ms; 25% place / 25% status / 25% qty / 5% delete / 20% read)")
    runs = args.only.split(",") if args.only else [
        "online", "copy_then_switch", "locked_big_bang", "backfill_first", "nolock"]
    for r in runs:
        if r in LABELS:
            run_online(args, r)
        else:
            run_naive(args, r)
    if not args.only:
        Path(__file__).with_name("results.txt").write_text("\n".join(OUT) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
