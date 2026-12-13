-- T069 proof: per-day evidence for one symbol and date range, saved under a tag so two runs can be compared.
-- Scratch script (keep it outside the repo). Usage:
--   psql_dw -v symbol=ETHBTC -v start=2024-12-02 -v end=2024-12-31 -v tag=run1 < t069_proof.sql
\set ON_ERROR_STOP on
SET TIME ZONE 'UTC';

CREATE SCHEMA IF NOT EXISTS recon;
CREATE TABLE IF NOT EXISTS recon.t069_runs (
    tag text, symbol text, day date,
    staging_rows bigint, staging_qty numeric, staging_fills numeric, staging_missing_ids bigint,
    trade_rows bigint, trade_qty numeric, trade_fills numeric, trade_unknown bigint,
    minutes bigint, minute_rows numeric, minute_volume numeric, minute_trade_count numeric,
    load_run_id text,
    PRIMARY KEY (tag, symbol, day)
);
DELETE FROM recon.t069_runs WHERE tag = :'tag' AND symbol = :'symbol';

INSERT INTO recon.t069_runs
SELECT :'tag', :'symbol', d.day,
       s.rows_, s.qty, s.fills, s.max_id - s.min_id + 1 - s.rows_,
       t.rows_, t.qty, t.fills, t.unknown,
       m.minutes, m.rows_, m.volume, m.trade_count,
       t.run_id
FROM (SELECT g::date AS day FROM generate_series((:'start')::date, (:'end')::date, interval '1 day') g) d
CROSS JOIN LATERAL (            -- staging: the input (ts_us range on constants -> uses the index)
    SELECT count(*) AS rows_, coalesce(sum(qty), 0) AS qty,
           coalesce(sum(last_trade_id - first_trade_id + 1), 0) AS fills,
           min(agg_trade_id) AS min_id, max(agg_trade_id) AS max_id
    FROM raw.binance_agg_trades
    WHERE symbol = :'symbol'
      AND ts_us >= (extract(epoch FROM d.day::timestamp) * 1000000)::bigint
      AND ts_us <  (extract(epoch FROM d.day::timestamp + interval '1 day') * 1000000)::bigint) s
CROSS JOIN LATERAL (            -- gold.fact_trade
    SELECT count(*) AS rows_, coalesce(sum(qty), 0) AS qty, coalesce(sum(fill_count), 0) AS fills,
           count(*) FILTER (WHERE instrument_key = -1) AS unknown, min(load_run_id) AS run_id
    FROM gold.fact_trade
    WHERE symbol = :'symbol'
      AND trade_time >= d.day::timestamp AT TIME ZONE 'UTC'
      AND trade_time <  (d.day + 1)::timestamp AT TIME ZONE 'UTC') t
CROSS JOIN LATERAL (            -- gold.fact_market_minute
    SELECT count(*) AS minutes, coalesce(sum(agg_trade_rows), 0) AS rows_,
           coalesce(sum(volume), 0) AS volume, coalesce(sum(trade_count), 0) AS trade_count
    FROM gold.fact_market_minute
    WHERE symbol = :'symbol'
      AND minute_utc >= d.day::timestamp AT TIME ZONE 'UTC'
      AND minute_utc <  (d.day + 1)::timestamp AT TIME ZONE 'UTC') m;

\echo
\echo '== 1. per-day reconciliation (model.md section 7): every *_ok must be t'
SELECT day, staging_rows, trade_rows, minutes,
       staging_missing_ids = 0                                       AS gapless_ok,
       staging_rows  = trade_rows  AND staging_rows  = minute_rows   AS rows_ok,
       staging_qty   = trade_qty   AND staging_qty   = minute_volume AS volume_ok,
       staging_fills = trade_fills AND staging_fills = minute_trade_count AS trade_count_ok,
       trade_unknown, load_run_id
FROM recon.t069_runs WHERE tag = :'tag' AND symbol = :'symbol' ORDER BY day;

\echo '== 2. summary'
SELECT count(*) AS days, sum(staging_rows) AS staging_rows, sum(trade_rows) AS gold_trades, sum(minutes) AS gold_minutes,
       count(*) FILTER (WHERE NOT (staging_missing_ids = 0 AND staging_rows = trade_rows AND staging_rows = minute_rows
                                   AND staging_qty = trade_qty AND staging_qty = minute_volume
                                   AND staging_fills = trade_fills AND staging_fills = minute_trade_count)) AS days_failing
FROM recon.t069_runs WHERE tag = :'tag' AND symbol = :'symbol';

\echo '== 3. duplicate checks: both must return 0 rows'
SELECT 'staging' AS layer, agg_trade_id, count(*) FROM raw.binance_agg_trades
WHERE symbol = :'symbol'
  AND ts_us >= (extract(epoch FROM (:'start')::date::timestamp) * 1000000)::bigint
  AND ts_us <  (extract(epoch FROM (:'end')::date::timestamp + interval '1 day') * 1000000)::bigint
GROUP BY agg_trade_id HAVING count(*) > 1
UNION ALL
SELECT 'fact_trade', agg_trade_id, count(*) FROM gold.fact_trade
WHERE symbol = :'symbol'
  AND trade_time >= (:'start')::date::timestamp AT TIME ZONE 'UTC'
  AND trade_time <  ((:'end')::date + 1)::timestamp AT TIME ZONE 'UTC'
GROUP BY agg_trade_id HAVING count(*) > 1;