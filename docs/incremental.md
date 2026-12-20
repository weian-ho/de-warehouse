# Incremental loading

How each layer decides what to read, what each mechanism can miss, and what covers each blind
spot. Companion to [`architecture.md`](architecture.md) (what each layer guarantees) and
[`optimisation.md`](optimisation.md) (how the day read is made cheap).

One sentence to remember: **every boundary uses the cheapest mechanism that can still be proven
complete for its source, and every mechanism has a named blind spot with a named check.**

## 1. Which mechanism each layer uses, and why

| Boundary | Mechanism | Progress kept in | Why this one |
|---|---|---|---|
| Binance REST → bronze → staging | **ID cursor**: next page starts at `last_agg_trade_id + 1` | `meta.ingest_state`, moved forward only (`GREATEST`), in the same transaction as the rows | Binance assigns the ids, they are gapless per symbol, and the API pages by id. The cursor walks the *source's* sequence, so it can be checked for completeness. |
| Binance bulk zips → staging | **Explicit range**: `backfill --start --end`, one transaction per day | none — the operator names the days | History is filled after the REST cursor has moved on; a cursor would never go back for it. The primary key makes overlap with REST harmless. |
| exchangeInfo → `gold.dim_instrument` | **Snapshot-diff** (hash of tracked attributes) + SCD2 | `meta.snapshot_state`, forward only | Binance only exposes the *current* rules. Comparing observations is the only change detection available. |
| staging → gold facts | **Named day, rebuilt whole** (`build-gold --day D`): delete the day, rebuild it from all its staged trades | `meta.gold_partitions`: what each build read (rows, qty, snapshot watermark) | A minute bar is a calculation whose inputs can grow. A cursor would skip a late trade; a rebuild absorbs it. Incremental across days, full recomputation within a day. |

Not used anywhere: a `loaded_at` (or any "when we wrote it") timestamp cursor. Section 2 shows why.

## 2. What each mechanism misses

### 2.1 Timestamp cursors miss rows that commit late (why we have none)

A loader that saves `max(loaded_at)` and next reads `loaded_at > watermark` assumes no row can
become visible later with an *earlier* timestamp. In Postgres that assumption is false:
`now()` is the time the **transaction started**, and a row is invisible until its transaction
**commits**.

| Step | Writer A | Writer B | Reader |
|---|---|---|---|
| 1 | inserts row A (stamped 15:06:14.289), stays open | | |
| 2 | | inserts row B (15:06:15.300), commits | |
| 3 | | | sees only B, saves watermark 15:06:15.300 |
| 4 | commits — A becomes visible with 15:06:14.289 | | |
| 5 | | | reads `loaded_at > 15:06:15.300`: **A is never read** |

Reproduced on Postgres 16 (script in the appendix). Every statement succeeded; nothing errored.
`>=` doesn't help (A is *older*), and saving the watermark in the same transaction as the rows
doesn't either (the reader really did process everything it could see). An overlap window only
helps if the delay is bounded.

Our REST cursor is immune for a different reason: `agg_trade_id` is assigned by Binance before we
see the trade, not by our commit order, and the ids are gapless, so a hole is detectable.

### 2.2 Rows behind a cursor

The REST cursor is at id 1,000. A bulk zip later supplies the missing id 850. Staging accepts it
(primary key, no conflict). The REST cursor rightly ignores it — it only walks forward through the
live feed. But any **downstream** process that used "ids > 1,000" or "rows loaded since my last
run" would never see 850, even though 850 changes an already-published minute bar. That is why
gold does not keep a cursor at all: it rebuilds named days.

### 2.3 The day-boundary gap

`build-gold`'s input gate checks `count = max_id − min_id + 1` **inside** the day. A trade missing
at the very **start or end** of a day shortens the range instead of leaving a hole in it, so the
check passes. Verified in the sandbox: with the first trade of 2024-12-20 deleted, `build-gold`
accepted and published the day (69,984 trades, all checks green).

### 2.4 The snapshot gap

Between two exchangeInfo snapshots, a change A → B → A is invisible: both observations say A.
No later processing can recover B. `valid_from` is the observation time, not the real change time.

## 3. How each blind spot is covered

| Blind spot | Covered by | Where |
|---|---|---|
| A REST run that leaves a hole | `validate` volume check: zero tolerance on gapless ids in the run's window; the load's gap rule keeps the watermark in place | T033, `load.py` |
| REST and bulk disagree | Bulk vs REST reconciliation on a shared window (counts, ids, Σ qty) | T025, T031 |
| Late rows behind the cursor change published gold | Day rebuilds: `build-gold --day D` replaces the day from all its staged trades; `meta.gold_partitions` records each build's input fingerprint so changed days can be found (T082) | T066, T082 |
| An incomplete day inside | `build-gold` input gate refuses to publish (fail-closed) | T066 |
| **Missing trades at a day's edges, or whole missing days** | **Boundary check** (below): ids must also continue *across* days | STRETCH |
| A wrong or partial gold build | Audit before COMMIT: staging = `fact_trade` = `fact_market_minute` on rows, qty, quote, fills | T066 |
| Unobserved instrument changes | Not recoverable; narrowed by taking snapshots more often, and every snapshot kept in bronze; trades priced off the version's tick grid expose a mistimed version | T055, T057 |

### Boundary check

```sql
-- ids must continue across days too. Returns only the days with a problem.
SET TIME ZONE 'UTC';
WITH d AS (
    SELECT (timestamptz 'epoch' + ts_us * interval '1 microsecond')::date AS day,
           min(agg_trade_id) AS first_id, max(agg_trade_id) AS last_id, count(*) AS rows_
    FROM raw.binance_agg_trades
    WHERE symbol = 'BTCUSDT'
    GROUP BY 1
), c AS (
    SELECT day, rows_,
           last_id - first_id + 1 - rows_                  AS missing_inside_day,
           first_id - lag(last_id) OVER (ORDER BY day) - 1 AS missing_before_day,
           lag(day) OVER (ORDER BY day)                    AS previous_day_with_trades
    FROM d
)
SELECT * FROM c
WHERE missing_inside_day <> 0 OR missing_before_day <> 0
   OR previous_day_with_trades <> day - 1
ORDER BY day;
```

Sandbox results:

| Data | Rows returned |
|---|---|
| Complete | none |
| First trade of 2024-12-20 deleted (the case the gate missed) | `2024-12-20 · missing_before_day 1 · previous 2024-12-19` |
| …and all of 2024-12-25 deleted | also `2024-12-26 · missing_before_day 69,984 · previous 2024-12-24` |

`missing_before_day` counts trades that belong to either edge of the two neighbouring days, or to
days missing entirely. On real data it also reports **known** gaps (for example, between the
backfilled days and the start of REST collection), so read it as a coverage map, not only as an
alarm. It scans the whole symbol (grouping by an expression is not sargable), so it is a periodic
audit, not part of every build.

## 4. Timestamp precision

Pre-2025 bulk files carry **millisecond** timestamps; REST (with `X-MBX-TIME-UNIT: MICROSECOND`)
and 2025+ files carry **microseconds**. Staging converts everything to µs, but a ms value
converted to µs ends in `000` — the unit changes, the precision doesn't.

Staging inserts with `ON CONFLICT DO NOTHING`, so for a trade that both paths deliver, **the first
loader wins**, and so does its precision. Re-running the other path later never upgrades it.
`gold.fact_trade.source` (`binance_bulk` / `binance_rest`) records which one each row has.

Consequences:
- **Minute bars are safe** if the bulk files truncate to the millisecond: a trade's ms and µs
  copies then always fall in the same minute. *Status: confirm with the T031 diagnostic (all
  bulk − REST differences in 0–999 µs means truncation).*
- **Ordering inside a minute** can differ by source: two trades 300 µs apart can look tied at ms
  precision. `open`/`close` order by `(trade_time, agg_trade_id)`, and `agg_trade_id` follows the
  exchange's order, so the result does not depend on precision.
- **Comparing timestamps across sources** must be done at ms precision.
- **Changing a row's precision** needs a scoped repair (delete and reload from the chosen source),
  never a replay: see `architecture.md`, *Replay, repair, rebuild*.

Which precision each day has:

```sql
SELECT date_key, source, count(*)
FROM gold.fact_trade WHERE symbol = 'BTCUSDT'
GROUP BY 1, 2 ORDER BY 1, 2;
```

## Appendix: the `loaded_at` demo

```python
"""Why a loaded_at watermark loses rows (READ COMMITTED, Postgres default)."""

import time
import psycopg

DSN = "host=localhost dbname=warehouse user=dw password=..."  # your connection
setup = psycopg.connect(DSN, autocommit=True)
setup.execute("DROP TABLE IF EXISTS public.demo_events")
setup.execute(
    "CREATE TABLE public.demo_events (id text PRIMARY KEY, loaded_at timestamptz NOT NULL DEFAULT now())"
)

a = psycopg.connect(DSN)  # writer A opens its transaction first
a.execute("INSERT INTO public.demo_events (id) VALUES ('A')")  # loaded_at = A's transaction START
time.sleep(1)
b = psycopg.connect(DSN)  # writer B starts later, commits first
b.execute("INSERT INTO public.demo_events (id) VALUES ('B')")
b.commit()

reader = psycopg.connect(DSN, autocommit=True)
run1 = reader.execute("SELECT id, loaded_at FROM public.demo_events").fetchall()
watermark = max(r[1] for r in run1)
print("run 1 sees:", [r[0] for r in run1])  # ['B']

a.commit()  # A appears now, with its OLD timestamp
run2 = reader.execute("SELECT id FROM public.demo_events WHERE loaded_at > %s", (watermark,)).fetchall()
print("run 2 sees:", [r[0] for r in run2])  # [] -> A is never processed
setup.execute("DROP TABLE public.demo_events")
```

## Evidence: 30-day backfill, run twice (T069)

| Symbol | Days | Staging rows | Gold trades | Gold minutes | days_failing | Duplicates | Differing days run 1 vs 2 | Rebuilt |
|---|---|---|---|---|---|---|---|---|
| ETHBTC | 2024-12-02 … 2024-12-31 (30) | … | … | … | 0 | 0 | 0 | 30 / 30 |
| BTCUSDT | 2024-12-26 … 2025-01-01 (7) | … | … | … | 0 | 0 | 0 | 7 / 7 |

Backfill re-run: `0 new` on every day. Build time: … s/day (ETHBTC), … s/day (BTCUSDT).

### T073b — Distinguishing Daily Completeness from Historical Coverage

#### Observed incident

During the first automated Airflow execution, the BTCUSDT daily
file for 2026-12-18 was successfully loaded into staging.

- Trade count: 1,464,567
- Internal trade ID continuity: PASS
- Start boundary validation: FAIL
- Historical ID gap: 79,863,454

Gold publication was correctly blocked, but the validation
failure exposed a flaw in the completeness contract.

#### Root cause

The original validator compared the first trade of the target
day with the nearest earlier trade in staging, regardless of
its event date.

This implicitly assumed that staging maintained one continuous
historical timeline, contradicting the warehouse's support for
independent historical backfills.

#### Architectural decision

Retrieve both the trade IDs and timestamps of neighbouring trades.

A boundary is checkable only when the neighbouring trade
belongs to the immediately adjacent UTC day.

| Boundary evidence | Decision |
|---|---|
| Adjacent neighbour, consecutive IDs | PASS |
| Adjacent neighbour, non-consecutive IDs | FAIL |
| Non-adjacent or unavailable neighbour | Not checkable; operational PASS |

Historical coverage gaps remain observable through logging
and should be managed separately from daily publication.

#### Trade-off

This design supports independently loaded historical periods
without requiring a globally continuous staging dataset.

However, it retains strict validation when adjacent-day
evidence exists, even when the gap may belong to the
neighbouring day rather than the target day.

Complete historical coverage monitoring remains a separate
responsibility for future pipeline development.