# Online Migration to 3NF (expand-contract)

This project takes a denormalized Postgres `orders` table (one wide row per order line, ~315k
rows of realistically dirty data) and migrates it to a clean 3NF schema **while 8 writers keep
inserting, updating and deleting**. It uses the expand-contract pattern: add the new schema,
dual-write, backfill under load, verify, cut reads over, stop old writes, then drop the old table.

Every acknowledged write is recorded in a ledger. At the end, the ledger is checked against the
final schema. Under the same load, four naive or variant strategies are measured next to it.

What the migration does, in code:

- Expand: creates a `normalized` schema (`customers`, `addresses`, `products`, `orders`,
  `order_items`) and a `migration` schema for flags, the phase log and the backfill checkpoint.
- Dual-write: statement-level triggers rebuild each affected order in 3NF inside the same transaction
  as the legacy write.
- Backfill: keyset-paginated batches, each committed with its checkpoint, so a crash resumes from the
  last committed batch.
- Verify: one repeatable-read snapshot compares counts, sums, per-bucket checksums and 1,000 random
  orders rebuilt by independent Python rules. The cut-over requires a diff of zero.
- Cut over and stop old writes: read and write flags are switched in phases. Old-table writes are
  rejected with SQLSTATE `55MG1`, and the app redoes those writes on the new schema.
- Contract and rollback: the legacy table is dropped only after a drain period. Rollback to the
  legacy table is available until the write cut-over.
- Baselines: `naive.py` implements the strategies measured in the Results section.

## Results

From `bench/bench.py` (full output in [`bench/results.txt`](bench/results.txt)). Setup: 120,000
orders / 315,221 legacy lines; 8 writers at 50 ops/s each (25% new order, 25% status change,
25% quantity change, 5% line delete, 20% read); app `statement_timeout` 2 s. Each strategy starts
from a freshly seeded table.

| Strategy | Writes attempted | Writes failed | Acknowledged writes **lost** | Writes blocked | Verify diff |
|---|---|---|---|---|---|
| **expand-contract (this project)** | 16,244 | **0** | **0** of 24,792 checked facts | none (worst single write 1.64 s, during backfill) | **0** (live, under load) |
| naive: `INSERT … SELECT` copy, then switch | 10,927 | 0 | **13,462** of 17,029 (2,880 whole orders) | none | n/a |
| naive: `LOCK TABLE … EXCLUSIVE`, copy, switch | 2,034 | **184** (timed out) | **7** of 2,948 | **47.4 s** (whole copy) | n/a |
| naive: backfill first, *then* dual-write | 20,120 | 0 | **12,905** of 30,349 | none | **29,751** rows/facts |
| variant: dual-write + backfill without the advisory lock | 8,597 | 0 | 0 of 13,505 | none | 0 |

Per phase, for the expand-contract run (write latency in ms):

| Phase | Writes | Failed | p50 | p99 | max | Note |
|---|---|---|---|---|---|---|
| baseline (before anything) | 906 | 0 | 2.1 | 13.4 | 23.1 | |
| expand | 53 | 0 | 1.9 | 6.1 | 7.8 | new schema only, no legacy rows touched |
| dual_write (trigger on) | 867 | 0 | 5.8 | 53.2 | 237.1 | each legacy write also rebuilds its order in 3NF |
| backfill (315k rows, 65.8 s) | 6,792 | 0 | 7.9 | 528.0 | 1,644.3 | writers wait behind the per-order lock of a 2,000-row batch |
| verify (7.3 s, live) | 2,179 | 0 | 6.2 | 11.8 | 39.4 | repeatable-read snapshot, no locks |
| cutover_reads | 924 | 0 | 6.2 | 12.4 | 14.6 | |
| stop_old_writes (174 ms DDL) | 2,515 | 0 | 6.5 | 22.0 | 198.7 | 8 writes hit the retired table, were rejected and redone |
| new schema only | 918 | 0 | 2.6 | 12.2 | 35.4 | the 2-4× dual-write overhead is gone |
| contract (115 ms DDL) | 171 | 0 | 2.3 | 60.9 | 78.6 | `DROP TABLE` with `lock_timeout` + retry: first try |

Backfill: 316,110 rows in 159 keyset batches of 2,000, **4,804 rows/s**, 20 ms throttle between
batches, 0 deadlock retries.

**What the naive numbers mean:**

- **Copy-then-switch** loses everything written during the 33.9 s copy. Nobody is told: 0 writes
  failed, and 13,462 acknowledged changes are gone. That includes 2,880 whole orders and 414 deleted
  lines that came back.
- **The locked big bang** is what people reach for to fix that. It turns the loss into **47 s of
  write downtime**: 184 of 285 writes in that window hit the 2 s timeout, and the rest waited.
  It *still* loses 7 writes. Writers that were queued on the lock had already decided to write to
  the old table. When the lock was released, they wrote there, after the switch.
- **Backfill before dual-write** is the classic ordering mistake. Every change to an
  already-copied row during the backfill is lost. Verification catches it (diff 29,751), and the
  cut-over gate refuses to proceed.

Absolute timings are noisy: 9 benchmark agents shared this machine, and Postgres ran in-process
rather than in Docker (see Limits). The counts (lost / failed / diff) don't depend on timing noise.

## The "before" world and the 3NF target

```text
public.orders  (one row per order LINE)
  id, order_no, ordered_at, status,
  customer_email, customer_name, customer_phone,          <- customer facts, repeated per line
  ship_street, ship_city, ship_zip, ship_country,          <- address facts, repeated per line
  product_sku, product_name, unit_price, quantity,         <- product facts, repeated per line
  updated_at
```

```mermaid
erDiagram
    customers ||--o{ addresses : "address book"
    customers ||--o{ orders : places
    addresses ||--o{ orders : "ships to"
    orders ||--|{ order_items : contains
    products ||--o{ order_items : "is sold as"
    customers { bigint id PK
                text email UK "lower(btrim()) enforced by CHECK"
                text name
                text phone }
    addresses { bigint id PK
                bigint customer_id FK
                text street_city_zip_country "UNIQUE per customer" }
    products  { bigint id PK
                text sku UK "upper() enforced by CHECK"
                text name
                numeric current_price }
    orders    { bigint order_no PK
                bigint customer_id FK
                bigint shipping_address_id FK
                text status "CHECK in 5 values"
                timestamptz ordered_at }
    order_items { bigint id PK "= the legacy line id"
                  bigint order_no FK
                  bigint product_id FK
                  int quantity "CHECK > 0"
                  numeric unit_price "price snapshot" }
```

### Normalization: which dependency each table removes

The legacy key is the line `id`. The table holds these functional dependencies that are *not*
on that key:

| FD in the legacy table | Anomaly it caused | Fixed by |
|---|---|---|
| `order_no → ordered_at, status, customer, shipping address` | **update anomaly**: changing an order's status must touch every line; seeded data has orders whose lines disagree (an UPDATE that missed a line) | `orders` (order_no PK) |
| `customer_email → customer_name, customer_phone` (transitively via order_no) | the same customer appears with different names; a customer can't exist without an order (**insert anomaly**); deleting their last line forgets them (**delete anomaly**) | `customers` (email UK) |
| `(customer, street, city, zip, country)` repeated per line | the same address in many spellings | `addresses`, unique per customer |
| `product_sku → product_name` | product renamed on some rows only | `products` (sku UK) |
| `product_sku → unit_price`? **No.** Price depends on *when* the order was placed | treating it as a product attribute would rewrite history | `order_items.unit_price` is a **snapshot**; `products.current_price` is separate |

The result is in BCNF: every determinant in each table is a key. `order_items.unit_price` is not
redundant with `products.current_price`. They are different facts: the price paid versus today's
price.

### How dirty data is resolved

These rules live in one SQL function, `normalized.sync_orders`. A Python re-implementation in
`verify.py` checks them independently.

| Dirty data (seeded) | Rule |
|---|---|
| `Ana@Example.com`, ` ana@example.com ` | one customer, keyed by `lower(btrim(email))` |
| same email, different names (`Ana Ruiz` / `A. Ruiz` / `ana ruiz`) | last-writer-wins by the line's `(updated_at, id)` |
| addresses differing in whitespace/case (`leeds`, `us `) | whitespace collapsed, city `initcap`, zip/country upper-cased, then de-duplicated |
| `sku-00042` vs `SKU-00042`; `desk lamp ` vs `Desk Lamp` | SKU upper-cased; product name = name on the most recent order of that SKU |
| price changes over time (~8 %/yr drift) | per-line `unit_price` snapshot; `current_price` = most recent order's price |
| lines of one order disagree on status, `Shipped` vs `shipped` | header status = the most recently updated line's, lower-cased |
| the same SKU twice in one order | kept as two items (keyed by line id): the migration is lossless, and merging them is a business decision |

## The migration

```mermaid
flowchart LR
    E[1 expand<br/>new schema + functions] --> D[2 dual-write<br/>statement triggers]
    D --> B[3 backfill<br/>keyset batches + checkpoint]
    B --> V[4 verify<br/>counts, sums, checksums, deep sample]
    V -->|diff = 0| R[5 cut over reads<br/>flag]
    R --> S[6 stop old writes<br/>flag + reject trigger, one txn]
    S --> C[7 contract<br/>drop legacy table + src_ columns]
    V -.diff > 0.-> X((gate: refuse))
    R -.rollback: flip flag.-> D
    D -.rollback_to_legacy: drop new schema.-> E0((legacy, untouched))
    B -.-> E0
```

Each phase is idempotent and logged in `migration.phase_log`. Gates refuse out-of-order or
unverified steps (`GateError`).

1. **Expand.** This adds `normalized.*`, `migration.*` (flags, phase log, checkpoint) and the sync
   functions. The only change to the legacy table is `ALTER SEQUENCE orders_id_seq OWNED BY NONE`,
   so the line-id sequence survives the final `DROP TABLE`. `order_items.id` *is* the legacy line
   id, so ids never need remapping.
2. **Dual-write with triggers, not app code.** These are `AFTER INSERT/UPDATE/DELETE … FOR EACH
   STATEMENT` triggers with transition tables. Each one calls `sync_orders(affected order_nos)`.
   I chose triggers because:
   - The 3NF write happens in the **same transaction** as the legacy write. There's no window
     where one side committed and the other didn't. A dual-write in the app is two writes, and the
     second can fail after the first committed.
   - Triggers catch **every** writer: old deploys, cron jobs, someone in `psql`.
   - Because both sides are always consistent at commit, verification can run on a *live*
     snapshot.

   The costs: write latency rises (p50 2.1 → 5.8 ms here), and logic in the database is harder to
   deploy and test. The trigger is installed with `lock_timeout` + retry (`db.run_ddl`), because a
   queued `SHARE ROW EXCLUSIVE` request would stall every query behind it.
3. **Backfill.**
   - Batches use keyset pagination (`id > last ORDER BY id LIMIT n`), so each batch is an index
     range scan, never `OFFSET`.
   - The high-water mark is fixed at start. Rows inserted later already went through the trigger.
   - Each batch and its checkpoint commit in one transaction, so a crash re-does at most one
     batch, and re-doing it is a no-op upsert (tested by killing after 3 batches and resuming from
     a new process).
   - The throttle is a sleep between batches.
   - Each batch *recomputes whole orders* from current legacy rows under a per-order
     `pg_advisory_xact_lock`, taken in sorted order. Under READ COMMITTED every later statement
     takes a fresh snapshot, so whichever of {backfill, trigger} gets an order's lock second sees
     the first one's committed writes: the last committer always recomputes last.
4. **Verify.** This runs in one `REPEATABLE READ READ ONLY` snapshot, with no locks, while
   writers continue.
   - It checks line and order counts, and `sum(quantity*unit_price)`.
   - It computes md5 checksums per 1,000-id bucket for lines and per 1,000-order_no bucket for
     headers. Mismatching buckets are drilled into with `EXCEPT ALL`, which reports the exact
     number of differing rows.
   - It deep-compares 1,000 random orders, rebuilt by the independent Python rules.
   - It reports one number, `diff`, and the cut-over requires `diff == 0`. A test corrupts 3
     lines and 1 order header behind the trigger's back and asserts exactly 6 + 2 differing rows.
5. **Cut over reads.** This is a flag (`migration.flags.read_from`). The app caches flags for
   200 ms. Read-your-writes holds, because the write it just made was dual-written in the same
   transaction. **Rollback** means flipping the flag back.
6. **Stop old writes.** In **one transaction** it:
   - drops the sync triggers
   - installs a `BEFORE … FOR EACH STATEMENT` trigger that raises SQLSTATE `55MG1`
   - flips `write_to`

   It first re-verifies and refuses if the copies differ. A writer with a stale flag doesn't lose
   its write. It gets `55MG1`, re-reads the flag, and redoes the write on the new schema. In the
   bench this happened 8 times, with 0 failures.
7. **Contract.** After a drain period, it drops `public.orders`, the sync functions and the
   `src_ts/src_line` provenance columns. It uses `lock_timeout` + retry.

**Rollback points:** through phase 5, `rollback_to_legacy()` drops the triggers and the new
schema. The legacy table was never modified, so nothing has to be undone. After phase 6 the
new schema is the system of record, and `rollback_to_legacy()` refuses (tested), because going
back would need a reverse backfill.

## Bugs and surprises found while measuring

- **My first ledger reported 3 "lost" writes for the correct migration.** It was a harness bug,
  not a migration bug. Each worker claimed its share of existing orders (`order_no % 8`) *after*
  the earlier workers had started placing new orders. So a fresh order could belong to two
  workers, and their "last acknowledged value" disagreed. The giveaway: the same order was "lost"
  against the *legacy* table too, which can't lose anything. The fix snapshots every worker's
  share before any thread starts. The lesson: check the checker against the source of truth
  first.
- **The advisory lock showed no measurable benefit in this schema, and it costs throughput.**
  - I expected a backfill without it to overwrite fresh dual-writes with stale snapshots.
  - It didn't, in 315k rows under load (0 lost, diff 0). The reason: every sync starts with
    `INSERT … ON CONFLICT DO UPDATE` on the order's customer row. Postgres locks the conflicting
    row even when the `DO UPDATE … WHERE` is false. So the trigger and the backfill already
    serialize on the customer row before they touch the order.
  - In the same run, the lock-free backfill ran 13,278 rows/s with write p99 131 ms. With the lock
    it ran 4,804 rows/s with p99 528 ms: one advisory lock per order (~800 per batch), with writers
    queuing behind them.
  - I kept the lock, because that serialization is accidental: it disappears if the sync order or
    the schema changes. But that is a judgment call the numbers don't settle, and smaller batches
    would lower the p99.
- **The naive copy needed `REPEATABLE READ`.** The first version failed with an FK violation.
  Under READ COMMITTED each statement of the copy sees a new snapshot, so lines inserted between
  the "headers" and "items" statements arrived without their order.
- **`ALTER SEQUENCE … OWNED BY` a column in another schema is rejected** ("sequence must be in
  same schema as table it is linked to"). Hence `OWNED BY NONE`.
- **The locked big bang still loses writes.** I expected it to be slow but correct. Writers
  blocked on the lock had already chosen the old table, and wrote there after the switch.

## Run it

Requires Python 3.11 or newer. Postgres 16 comes from `docker-compose.yml`, from a `MIGRATE_DSN` you
provide, or from the in-process `pgserver` fallback described below.

```bash
pip install -e ".[dev]"
docker compose up -d          # Postgres 16 on localhost:55532 (or set MIGRATE_DSN)
pytest -q                     # 20 tests, ~30-60 s
python bench/bench.py         # the tables above (~6 min); --orders 20000 for a quick run
```

If neither `MIGRATE_DSN` nor the compose port answers, `db.ensure_server()` starts a real
PostgreSQL 16 in-process from the [`pgserver`](https://pypi.org/project/pgserver/) wheel
(in the `dev` extra), with data in `.pgdata/`. If neither is available, the database tests
skip.

## Tests

`pytest` runs 20 tests (5 pure-Python, 15 against Postgres).

- **Rules** (no DB):
  - the Python `initcap` matches Postgres
  - the latest line wins the order header, with ties broken by line id
  - price snapshots are kept
  - the seed is deterministic and contains the anomalies
- **Phases:**
  - a full run ends in clean 3NF: counts and amounts preserved, customers de-duplicated, legacy
    table and `src_*` columns gone, the id sequence survives
  - the dirty-data rules hold (`current_price` = the latest order's price; all keys canonical)
  - a mixed-status order takes the latest line's status
  - phases are idempotent, including a full second backfill pass
  - the backfill resumes from its checkpoint in a new process
  - verification reports *exact* row differences, and a re-sync repairs them
  - the gates refuse to cut over unverified or diverged copies
  - dual-write is synchronous for insert, update and delete, including the last line deleting the
    order
  - the retired table rejects writes, and a stale-flag app write is redone on the new schema
  - rollback works at each point, and is refused after the point of no return
- **Under load** (6 writers):
  - expand-contract: >500 writes, 0 failed, **0 lost**, live verify diff 0
  - copy-then-switch **loses** acknowledged writes and reports 0 failures
  - backfill-before-dual-write **diverges** (verify diff > 0, ledger loss > 0, yet 0 loss against
    legacy, which proves the ledger is right)
  - the locked big bang **blocks** writes (timeouts or a wait close to the lock time)

## Limits

- **Docker was not used for any measurement.** Docker Desktop never came up on this machine
  during the work, so I did not start it. Every number here comes from a real **PostgreSQL 16.2
  binary run in-process** via the `pgserver` wheel (Windows build), not the `postgres:16`
  container in `docker-compose.yml`. CI uses the official container as a service. The SQL is
  identical; the timings would differ.
- One machine, shared with 8 other benchmark jobs: absolute latencies are noisy, and each strategy
  ran once. The counts and the 0-versus-non-zero comparisons are the robust part.
- The load is 400 ops/s from 8 threads. Each order has exactly one writer, so that the ledger can
  know the expected final value. Concurrent writers on the *same* order are serialized by the
  sync design, but the ledger doesn't check that case.
- There is no reverse sync after "stop old writes". Rollback beyond that point would need a
  reverse backfill, which isn't built.
- Customer name, phone and product name use last-writer-wins. Verification checks order- and
  line-level facts exactly, but checks only canonical form, not row-by-row, for those LWW display
  attributes. A deleted line doesn't revert a name it once set.
- The throttle is a fixed sleep. A production backfill would adapt to replication lag or p99
  latency. Replicas, `pg_repack`-style table swaps and logical replication are not covered.
- `CREATE INDEX CONCURRENTLY` isn't needed here: the new tables are indexed while empty, and the
  legacy table already had its `order_no` index.

## Project structure

```
src/migrate3nf/
  schema.py       SQL for the legacy table, the 3NF target and the sync function
  migration.py    expand-contract runner: phases, gates, rollback
  verify.py       snapshot verification: counts, sums, checksums, deep sample
  app.py          the order service that keeps writing during the migration
  naive.py        baseline strategies measured in the benchmark
  workload.py     concurrent writers and the ledger of acknowledged writes
  seed.py         seeds the legacy table with dirty data
  db.py           connections, ensure_server (pgserver fallback), DDL with lock_timeout
bench/bench.py    benchmark; bench/results.txt is its saved output
tests/            pytest suite (rules, phases, under load)
docker-compose.yml  Postgres 16 on localhost:55532
```

## License

MIT, as declared in `pyproject.toml`. The repository does not include a separate LICENSE file.
