-- T069: compare two tagged proof runs. Usage:
--   psql_dw -v symbol=ETHBTC -v a=run1 -v b=run2 < t069_compare.sql
\set ON_ERROR_STOP on
\echo '== days whose numbers differ between the two runs: must be 0 rows'
SELECT day FROM (
    SELECT day, staging_rows, staging_qty, staging_fills, trade_rows, trade_qty, trade_fills,
           minutes, minute_rows, minute_volume, minute_trade_count
    FROM recon.t069_runs WHERE tag = :'a' AND symbol = :'symbol'
    EXCEPT
    SELECT day, staging_rows, staging_qty, staging_fills, trade_rows, trade_qty, trade_fills,
           minutes, minute_rows, minute_volume, minute_trade_count
    FROM recon.t069_runs WHERE tag = :'b' AND symbol = :'symbol'
) x ORDER BY day;
\echo '== proof the second run really rebuilt every day (different load_run_id): rebuilt = days'
SELECT count(*) AS days,
       count(*) FILTER (WHERE a.load_run_id IS DISTINCT FROM b.load_run_id) AS rebuilt
FROM recon.t069_runs a JOIN recon.t069_runs b USING (symbol, day)
WHERE a.tag = :'a' AND b.tag = :'b' AND a.symbol = :'symbol';