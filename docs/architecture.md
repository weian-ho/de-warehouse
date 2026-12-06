# Architecture — milestone A2
 
Status: T061 (week 12). Describes the layers as built at the end of week 12 and what weeks 13–16
add. The dimensional model itself (grain, bus matrix, ERD) is in [`model.md`](model.md); how to run
everything is in the [README](../README.md).
 
## 1. The idea in one paragraph
 
Data moves one way, from Binance to the star schema, through four layers. Each layer makes **one
guarantee** that the next layer relies on, is written by **exactly one program**, and can be
**rebuilt from the layer before it**. So a bug or a bad load in any layer is fixed by correcting
the code and rebuilding that layer, never by hand-editing rows. The only layer that cannot be
rebuilt is bronze, because it *is* the record of what the source said.
 
## 2. Layers
 
| Layer | Tables (status) | Guarantee | Rebuildable from | Written by |
|---|---|---|---|---|
| **bronze** | `bronze.api_pages` (REST trade pages, exchangeInfo snapshots); bulk zips in `data/binance/` — *built, A1* | Complete and unmodified: every response stored exactly as received, append-only, never updated or deleted | The source — **except exchangeInfo snapshots**: Binance only serves the *current* rules, so past snapshots exist nowhere else | `extract.py` (`ingest`, `exchangeinfo`); the zips by download |
| **staging** (schema `raw`) | `raw.binance_agg_trades` — *built, A1* | Typed (exact `NUMERIC`, µs timestamps), one row per `(symbol, agg_trade_id)`, first writer wins, lineage (`source`, `bronze_page_id`) | bronze: `load --run-id`, `backfill` | `load.py`, `bulk.py` |
| **silver** | `silver.trades`, `silver.instrument_snapshots` — *planned, W13* | Conformed for joining: `trade_time` computed once in UTC, venue code, natural instrument key `(venue, symbol)`; a second venue adds rows, not columns | staging (trades), bronze (snapshots) | W13 transforms |
| **gold** | `dim_date`, `dim_venue`, `dim_asset`, `dim_instrument` (SCD2), `fact_trade`, `fact_market_minute` — *DDL built T052, `dim_instrument` loaded T055, facts W13–16* | Declared grain per fact (= its primary key), history-correct versions (no overlap, one current row), every fact row joins to its dimensions, constraints reject what breaks the model | silver; `dim_instrument` by replaying **all** bronze snapshots in observation order | `make gold`, `scd2.py`, W13–16 fact loads |
 
**Naming.** "Staging" is dbt's term for one typed table per source with no business logic. The
schema keeps its A1 name `raw`. Revision 1 of the plan put `raw.*` in bronze; it isn't bronze,
because it is typed, converted (ms → µs) and deduplicated.
 
### Not layers
 
| Thing | What it is | Rule |
|---|---|---|
| `meta.ingest_state`, `meta.snapshot_state` | Watermarks: how far each loader has got | Moved only in the same transaction as the data they describe; **reset together with that data** (`make gold-reset` clears `snapshot_state`) |
| `raw.agg_trades` | Week-3 SQL lab table (mixed ms/µs, deliberate duplicates, no key) | Never read by the pipeline |
| `recon.binance_agg_trades_rest` | T031 reconciliation side table | Never read by the pipeline |
 
## 3. Flow: A1 → A2
 
```text
 Binance (public, no API key)
   data.binance.vision ── daily zips ────────────┐
   data-api /api/v3/aggTrades ── ingest ─────┐   │
   data-api /api/v3/exchangeInfo ── exchangeinfo │
                                           │ │   │
 BRONZE    bronze.api_pages  <─────────────┴─┘   data/binance/*.zip
           (pages + snapshots, append-only)          │
              │ load (rows + watermark, 1 txn)      │ backfill (1 txn per day)
              v                                      v
 STAGING   raw.binance_agg_trades   PK (symbol, agg_trade_id), first writer wins
              │                                   validate: freshness / volume / schema
 ─ ─ ─ ─ ─ ─ ─│─ ─ ─ ─ ─ ─ ─ ─ ─ ─ A1 above, A2 below ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─ ─
              v                                   bronze.api_pages (snapshots)
 SILVER    silver.trades (W13)                    silver.instrument_snapshots (W13)
              │                                       │ load-instruments: SCD2, forward-only,
              │                                       v  1 txn per snapshot
 GOLD         │                         dim_instrument ── dim_asset (base, quote)
              │                                │
              ├──> fact_trade ─────────────────┤ as-of: valid_from <= t < valid_to
              └──> fact_market_minute ─────────┘ (version at minute start)
                   dim_date (UTC)  dim_venue
```
 
## 4. Rules that hold across layers
 
1. **Data flows down only.** A layer reads only from layers above it in the diagram, never from
   below. (Today `scd2.py` reads snapshots straight from bronze; in W13 it reads
   `silver.instrument_snapshots`, which is the same parsing moved out of the loader.)
2. **One writer per table.** If two programs write the same table, neither can guarantee anything.
3. **Every load is safe to repeat.** Staging: primary key + `ON CONFLICT DO NOTHING`. Gold
   dimension: hash-gated SCD2 + a forward-only snapshot watermark. Gold facts: replace the window
   (delete + insert in one transaction), never increment.
4. **A watermark lives and dies with its data.** Same transaction when it moves; same command when
   it is reset.
5. **Fail loudly.** A loader that meets data it can't place stops with an error that names the
   rule (named constraints, `PermanentError`); it never skips silently.
6. **All times UTC; all intervals half-open** `[from, to)`.
 
## 5. Replay, repair, rebuild

Idempotency makes a load safe to **repeat**; it does not make it able to **correct**. Staging uses
`ON CONFLICT DO NOTHING`, so a replay fills missing rows but never changes an existing one, even
after the loader is fixed.

| Need | Operation | Command / procedure | Status |
|---|---|---|---|
| Rows missing (crash, gap) | **Replay** | `load --run-id <id>`; `backfill --start … --end …` | built (A1) |
| Rows wrong in a known scope | **Repair**: delete the scope and reload it from *all* its sources in one transaction, `validate` the scope, then replace the same window in gold | none yet | W13–16, failure-and-backfill drill |
| A whole layer wrong | **Rebuild** | gold: `make gold-reset CONFIRM=yes` + `load-instruments` (+ fact loads, W13) | gold built; staging: not needed while repair exists |

`DO UPDATE` is deliberately **not** the repair mechanism: it would turn first-writer-wins into
last-writer-wins (re-running `backfill` after `ingest` would turn µs timestamps back into ms) and make
replaying an old page overwrite good rows. Bronze is never repaired in place: re-fetch, append, repair from the new page.
 
## 6. How each boundary is verified
 
| Boundary | Check | Where |
|---|---|---|
| source → bronze → staging | freshness, volume (zero tolerance on gapless ids), schema | `validate.py`, T033 |
| two sources agree | bulk vs REST reconciliation | T025, T031 |
| staging load safety | idempotent re-load, crash leaves no partial load | `test_integration.py`, T035 |
| bronze snapshots → `dim_instrument` | tests 1–8: one current row, boundaries, re-runs, order, crash | `test_scd2.py`, T056 |
| staging → `fact_market_minute` | per UTC day: Σ `volume` = Σ `qty`, Σ `agg_trade_rows` = rows, Σ `trade_count` = Σ fills, no `-1` instrument | smoke load, T061 |
 
## 7. What weeks 13–16 add
 
Weeks 13–16 turn these hand-run commands into a pipeline that runs and checks itself.
**Orchestration:** an Airflow DAG runs bronze → staging → silver → gold in order, and running it
twice must change nothing (the same idempotency rule, now for the whole DAG). **Incremental fact
loads:** `fact_trade` and `fact_market_minute` load only the new window and *replace* it, so late
trades (a backfill, or REST resuming) recompute their minutes instead of being skipped by
`ON CONFLICT DO NOTHING`. **Quality gate:** `validate`'s checks and the gold reconciliation run
between layers, and a FAIL stops the DAG before bad data reaches gold; failures alert. A
**failure-and-backfill drill** proves recovery end to end: break a run, fix it, rebuild, reconcile.
**Quality gates are fail-closed** A failed check is an error, not a false: the transaction rolls back and the task exits non-zero, so nothing downstream runs and readers keep the last good version. Input gates run between tasks, publication gates run inside the load before COMMIT. Gates prove completeness; tests prove the logic.
 
## 8. Open decisions
 
1. **Silver as views or tables?** Views cost nothing and can't drift from staging; tables are
   faster to scan. Decide in W13 by measuring the fact load, not by guessing.
2. **`fact_trade`: physical table or a view over silver?** Same grain as staging; the as-of
   instrument lookup is the expensive part (T018: 0.67 s vs 43 s by versions per key).
3. **dbt for silver/gold transforms** — the tracker places dbt in W26; A2 stays plain SQL.