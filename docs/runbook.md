# Runbook: what to do when an alert arrives

Every alert ends with `next: docs/runbook.md#<section>`. Go to that section. Each one says what the
problem usually is, how to confirm it, and how to fix it.

**How urgent is it?** `[FAIL]` = the run stopped and needs you. `[WARN]` = the day is fine to use; look at
it in working hours. Readers of mart.* never see a day that failed: publish_status says whether they still get the previous version or nothing at all.

Set these first, from the alert. All the commands below use them (Git Bash, from the repo root):

```bash
D=2025-01-02
S=BTCUSDT
```

See where the day stands:

```bash
psql_dw -v d=$D -v s=$S <<'SQL'
SELECT build_status, gate_result, staging_rows, trade_rows, last_error
FROM meta.v_day_status WHERE day = :'d' AND symbol = :'s';
SQL
```

If the alert says **could not run**, the check itself is broken (a typo in `quality/checks.yml`, a renamed
column). The data has not been judged either way. Fix the query, then run the gate again.

## Rebuild the day

**A. Staging is right, gold is wrong.** Takes under a minute for a normal day:

```bash
uv run warehouse build-gold --day $D --symbol $S
uv run warehouse quality-gate --day $D --symbol $S && uv run warehouse publish --day $D --symbol $S
```

**B. Staging is wrong or incomplete.** Run the whole pipeline for the day; it reloads the daily file:

```bash
make airflow-cli CMD="airflow backfill create --dag-id build_gold_daily --from-date $D --to-date $D --max-active-runs 1 --reprocess-behavior completed"
```

Done when the query above shows `built` and `PASS`. After A the Airflow run stays red until you clear its
`quality_gate` task. **If the same check fails again after a rebuild, stop**: it is a bug, not bad data.
Look at what changed: `git log --oneline -5 -- sql/gold/build src/warehouse/gold.py quality/checks.yml`

## volume_equals_staging_qty

Gold's volume is not the volume in staging. Look at which checks failed **together**:

| Failed | Usual cause |
|---|---|
| this, rows and trade_count | staging changed after the build (a late trade, a backfill) |
| the same three and staging_ids_gapless | trades are missing from staging: go to [staging_ids_gapless](#staging_ids_gapless) |
| only this one | gold was edited by hand, or a bug in the minute model |

**Confirm.** Which minutes differ, and did trades arrive after the build?

```bash
psql_dw -v d=$D -v s=$S <<'SQL'
SET TIME ZONE 'UTC';
WITH st AS (
    SELECT date_trunc('minute', timestamptz 'epoch' + ts_us * interval '1 microsecond') AS minute, sum(qty) AS qty
    FROM raw.binance_agg_trades r
    WHERE symbol = :'s'
      AND ts_us >= (extract(epoch FROM :'d'::timestamptz) * 1000000)::bigint
      AND ts_us <  (extract(epoch FROM :'d'::timestamptz + interval '1 day') * 1000000)::bigint
      AND NOT EXISTS (SELECT 1 FROM quarantine.trade_rejects q
                      WHERE q.symbol = r.symbol AND q.agg_trade_id = r.agg_trade_id)
    GROUP BY 1
), g AS (
    SELECT minute_utc AS minute, volume AS qty FROM gold.fact_market_minute
    WHERE symbol = :'s' AND minute_utc >= :'d'::timestamptz AND minute_utc < :'d'::timestamptz + interval '1 day'
)
SELECT minute, st.qty AS staging, g.qty AS gold
FROM st FULL JOIN g USING (minute) WHERE st.qty IS DISTINCT FROM g.qty ORDER BY minute LIMIT 10;

SELECT count(*) AS trades_loaded_after_the_build
FROM raw.binance_agg_trades r JOIN meta.gold_partitions p
  ON p.table_name = 'fact_trade' AND p.symbol = r.symbol AND p.day = :'d'
WHERE r.symbol = :'s' AND r.loaded_at > p.built_at
  AND ts_us >= (extract(epoch FROM :'d'::timestamptz) * 1000000)::bigint
  AND ts_us <  (extract(epoch FROM :'d'::timestamptz + interval '1 day') * 1000000)::bigint;
SQL
```

**Fix.** [Rebuild A](#rebuild-the-day).

## rows_equal_staging_rows

Gold plus rejects does not have as many trades as staging. The alert shows `fact_trade`, `minutes` and
`rejects` separately, so you can see which one is off.

**Usual cause.** Together with the volume and trade_count checks: see
[volume_equals_staging_qty](#volume_equals_staging_qty). Alone: rows were deleted from `fact_trade`.
`0, more than 0` as the expected value: staging has nothing for this day.

**Confirm.** Trades that are in staging and nowhere else:

```bash
psql_dw -v d=$D -v s=$S <<'SQL'
SET TIME ZONE 'UTC';
SELECT r.agg_trade_id, r.source, r.loaded_at
FROM raw.binance_agg_trades r
WHERE r.symbol = :'s'
  AND ts_us >= (extract(epoch FROM :'d'::timestamptz) * 1000000)::bigint
  AND ts_us <  (extract(epoch FROM :'d'::timestamptz + interval '1 day') * 1000000)::bigint
  AND NOT EXISTS (SELECT 1 FROM gold.fact_trade f WHERE f.symbol = r.symbol AND f.agg_trade_id = r.agg_trade_id)
  AND NOT EXISTS (SELECT 1 FROM quarantine.trade_rejects q WHERE q.symbol = r.symbol AND q.agg_trade_id = r.agg_trade_id)
ORDER BY 1 LIMIT 10;
SQL
```

**Fix.** [Rebuild A](#rebuild-the-day), or B if staging is empty.

## trade_count_equals_staging_fills

The number of individual fills differs. Same causes, same confirmation and same fix as
[volume_equals_staging_qty](#volume_equals_staging_qty). If **only** this one fails, volume and rows are
right, so suspect `fill_count` in `fact_trade` or `trade_count` in the minute model.

## no_duplicate_grain_keys

The same trade or minute is in gold twice. The primary keys make that impossible, so one of them is gone.

**Confirm.** This must list two keys:

```bash
psql_dw <<'SQL'
SELECT conrelid::regclass AS table_name, conname FROM pg_constraint
WHERE contype = 'p' AND conrelid IN ('gold.fact_trade'::regclass, 'gold.fact_market_minute'::regclass);
SQL
```

**Fix.** [Rebuild A](#rebuild-the-day) removes the duplicates of this day. Then put back the missing key
(copy its line from `sql/gold/02_facts.sql` into `ALTER TABLE ... ADD ...`). If Postgres refuses because of
duplicates, it names one: rebuild that day too, and try again.

## staging_ids_gapless

Trades are missing inside the day. Binance's aggregate trade ids have no gaps, so a gap is always ours.

**Usual cause.** Rows were deleted from staging, or an ingest stopped partway and nothing filled the hole.

**Confirm.** Where are the holes?

```bash
psql_dw -v d=$D -v s=$S <<'SQL'
SET TIME ZONE 'UTC';
SELECT previous + 1 AS first_missing, agg_trade_id - previous - 1 AS how_many
FROM (SELECT agg_trade_id, lag(agg_trade_id) OVER (ORDER BY agg_trade_id) AS previous
      FROM raw.binance_agg_trades
      WHERE symbol = :'s'
        AND ts_us >= (extract(epoch FROM :'d'::timestamptz) * 1000000)::bigint
        AND ts_us <  (extract(epoch FROM :'d'::timestamptz + interval '1 day') * 1000000)::bigint) x
WHERE agg_trade_id <> previous + 1 ORDER BY 1 LIMIT 10;
SQL
```

**Fix.** [Rebuild B](#rebuild-the-day). Rebuild A cannot work: the build refuses a day with a hole. If the
daily file is not published yet, `ensure_staging` keeps retrying by itself; go back to bed.

## quarantined_trades

Trades with a zero or negative price or quantity. They are **not** in gold, so gold is safe to use, minus
those trades. Binance does not sell at -5: suspect our parser or a changed file format first.

**Confirm.** Which ones, and what did Binance really send?

```bash
psql_dw -v d=$D -v s=$S <<'SQL'
SET TIME ZONE 'UTC';
SELECT q.agg_trade_id, q.reason_code, q.price, q.qty, q.source, sent.trade AS binance_sent
FROM quarantine.trade_rejects q
LEFT JOIN bronze.api_pages b ON b.id = q.bronze_page_id
LEFT JOIN LATERAL (SELECT e AS trade FROM jsonb_array_elements(b.body) AS e
                   WHERE (e->>'a')::bigint = q.agg_trade_id) AS sent ON true
WHERE q.symbol = :'s'
  AND q.ts_us >= (extract(epoch FROM :'d'::timestamptz) * 1000000)::bigint
  AND q.ts_us <  (extract(epoch FROM :'d'::timestamptz + interval '1 day') * 1000000)::bigint
ORDER BY 1 LIMIT 10;
SQL
```

`binance_sent` is empty for `binance_bulk` rows: look the id up in the zip under `data/binance`.

**Fix.** If Binance's value is good, the fault is ours: fix the parser, delete those rows from staging, then
[rebuild B](#rebuild-the-day). If Binance really sent it, leave it in quarantine and decide in daylight.
**Do not raise `max_rejects` at 2 am**: that switches the alarm off for every future day.

## unknown_instrument_pct

A warning. Some trades have no instrument version, so they sit on instrument -1. Prices and volumes are right.

**Usual cause.** No exchangeInfo snapshot has been loaded for this symbol.

**Fix.** Load one, then [rebuild A](#rebuild-the-day):

```bash
uv run warehouse exchangeinfo
uv run warehouse load-instruments
```

## trades_vs_recent_days

A warning. The day has far more or far fewer trades than the days before it.

**Confirm.** If `staging_ids_gapless` passed, no trades are missing and the market really was unusual. Check
the news or another exchange. **Fix.** Nothing to fix. If it warns often, tune `min_pct` and `max_pct`.

## A task failed

The gate never got to judge the day. The alert names the task and the error.

| The alert says | Meaning | Do this |
|---|---|---|
| `ensure_staging` ... not published yet | Binance is late, and 6 retries were not enough | check that the file exists on data.binance.vision, then rebuild B |
| `ensure_staging` ... no daily file, and it was due | wrong symbol or day, or Binance skipped it | check the symbol and the date |
| `validate_staging` ... not a complete day | a hole inside the day or at one of its edges | `day_inside`: [staging_ids_gapless](#staging_ids_gapless). `day_start` or `day_end`: a neighbouring day is incomplete; rebuild B for that day first |
| `build_gold_day` ... audit FAILED | the build rolled back; gold still has the previous version | it is a bug in a model: see what changed in `sql/gold/build` |
| `ingest_trades` ... Banned | Binance blocked our IP for a while | pause `ingest_now` until the time in the message has passed |
| died without reporting an error | killed, out of memory, or the container stopped | `make airflow-ps`, then clear the task |
| failed before it was recorded | `.env` or `config.yaml` is broken | `uv run warehouse show-config` |
| cannot read meta.pipeline_runs, or database unavailable | Postgres is down | `make up`, then clear the failed task |


## A day is dirty

`v_last_30_days` shows `dirty`: the day was right when it was
built, but its inputs have changed since.

Run `uv run warehouse find-dirty-days`. It says why and prints
the repair commands.

If trades are **gone from staging**, reload staging first:
gold may be the better copy.