-- sql/gold/build/fact_trade_day.sql
-- Model: gold.fact_trade for ONE UTC day of ONE symbol.
-- Grain: one row per Binance aggregate trade (PK venue_key, symbol, agg_trade_id).
--
-- Parameters (bound by warehouse/gold.py, never pasted into the text):
--   %(symbol)s            e.g. 'BTCUSDT'
--   %(day_start)s         D 00:00 UTC      %(day_end)s   D+1 00:00 UTC   (timestamptz, half-open)
--   %(lo_us)s, %(hi_us)s  the same window in microseconds, to match staging's ts_us column
--   %(run_id)s            the build's run id (lineage)
--
-- Runs inside build-gold's transaction together with fact_market_minute_day.sql and the
-- publication checks. Nothing here commits.

-- 1. Remove the day's previous result. Scope = the whole day, not "the keys we are about to
--    insert": a row that should no longer exist is removed too (replace the window).
DELETE FROM gold.fact_trade f
USING gold.dim_venue v
WHERE v.venue_code = 'binance'
  AND f.venue_key  = v.venue_key
  AND f.symbol     = %(symbol)s
  AND f.trade_time >= %(day_start)s
  AND f.trade_time <  %(day_end)s;

-- 2. Rebuild it from ALL of the day's staged trades.
--    The filter is on the stored column ts_us (sargable: index on (symbol, ts_us) can be used),
--    never on an expression of it.
INSERT INTO gold.fact_trade
       (venue_key, symbol, agg_trade_id, instrument_key, trade_time, price, qty,
        first_trade_id, last_trade_id, is_buyer_maker, is_best_match, source, load_run_id)
SELECT v.venue_key,
       r.symbol,
       r.agg_trade_id,
       coalesce(d.instrument_key, -1),        -- the version valid AT trade time; -1 if none (yet)
       t.trade_time,
       r.price, r.qty, r.first_trade_id, r.last_trade_id,
       r.is_buyer_maker, r.is_best_match, r.source,
       %(run_id)s
FROM raw.binance_agg_trades r
CROSS JOIN LATERAL (SELECT timestamptz 'epoch' + r.ts_us * interval '1 microsecond' AS trade_time) t
JOIN gold.dim_venue v ON v.venue_code = 'binance'
LEFT JOIN gold.dim_instrument d                -- as-of join (Q12), half-open [valid_from, valid_to)
       ON d.venue_key  = v.venue_key
      AND d.symbol     = r.symbol
      AND d.valid_from <= t.trade_time
      AND t.trade_time <  d.valid_to
WHERE r.symbol = %(symbol)s
  AND r.ts_us >= %(lo_us)s
  AND r.ts_us <  %(hi_us)s;
-- quote_qty, fill_count and date_key are generated columns: the table computes them (T052).