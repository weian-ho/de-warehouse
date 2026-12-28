-- sql/gold/build/fact_trade_day.sql
-- Model: gold.fact_trade for ONE UTC day of ONE symbol.
-- Grain: one row per Binance aggregate trade (PK venue_key, symbol, agg_trade_id).
--
-- Parameters (bound by warehouse/gold.py, never pasted into the text):
--   %(symbol)s            e.g. 'BTCUSDT'
--   %(day_start)s         D 00:00 UTC      %(day_end)s   D+1 00:00 UTC   (timestamptz, half-open)
--   %(lo_us)s, %(hi_us)s  the same window in microseconds, to match staging's ts_us column
--   %(run_id)s            the build's run id (lineage)      %(day)s   D itself
--
-- Runs inside build-gold's transaction together with fact_market_minute_day.sql and the
-- publication checks. Nothing here commits.

-- 0. Set aside the day's impossible trades (T080). This is the ONLY place that decides what is one;
--    step 2 just leaves out whatever is in the table. A row bad in both ways gets the first reason.
DELETE FROM quarantine.trade_rejects
WHERE symbol = %(symbol)s AND ts_us >= %(lo_us)s AND ts_us < %(hi_us)s;

INSERT INTO quarantine.trade_rejects
       (symbol, agg_trade_id, price, qty, first_trade_id, last_trade_id, ts_us,
        is_buyer_maker, is_best_match, source, bronze_page_id, reason_code, run_id)
SELECT symbol, agg_trade_id, price, qty, first_trade_id, last_trade_id, ts_us,
       is_buyer_maker, is_best_match, source, bronze_page_id,
       CASE WHEN price <= 0 THEN 'NON_POSITIVE_PRICE' ELSE 'NON_POSITIVE_QTY' END,
       %(run_id)s
FROM silver.v_trades
WHERE venue_code = 'binance' AND symbol = %(symbol)s AND ts_us >= %(lo_us)s AND ts_us < %(hi_us)s
  AND (price <= 0 OR qty <= 0);

-- 1a. If readers are being served this version, set it aside for them until the new one is published
--     (T083). An unpublished version is not kept: nobody has seen it.
INSERT INTO gold.fact_trade_previous
SELECT f.*
FROM gold.fact_trade f
JOIN gold.dim_venue v ON v.venue_code = 'binance' AND f.venue_key = v.venue_key
WHERE f.symbol = %(symbol)s AND f.trade_time >= %(day_start)s AND f.trade_time < %(day_end)s
  AND EXISTS (SELECT 1 FROM meta.gold_partitions p
              WHERE p.table_name = 'fact_trade' AND p.symbol = %(symbol)s AND p.day = %(day)s
                AND p.serving_built_at = p.built_at);

-- 1b. Remove the day's previous result. Scope = the whole day, not "the keys we are about to
--    insert": a row that should no longer exist is removed too (replace the window).
DELETE FROM gold.fact_trade f
USING gold.dim_venue v
WHERE v.venue_code = 'binance'
  AND f.venue_key  = v.venue_key
  AND f.symbol     = %(symbol)s
  AND f.trade_time >= %(day_start)s
  AND f.trade_time <  %(day_end)s;

-- 2. Rebuild it from ALL of the day's staged trades, except those set aside in step 0.
--    The filter is on the stored column ts_us (sargable: index on (symbol, ts_us) can be used),
--    never on an expression of it.
INSERT INTO gold.fact_trade
       (venue_key, symbol, agg_trade_id, instrument_key, trade_time, price, qty,
        first_trade_id, last_trade_id, is_buyer_maker, is_best_match, source, load_run_id)
SELECT v.venue_key,
       r.symbol,
       r.agg_trade_id,
       coalesce(d.instrument_key, -1),        -- the version valid AT trade time; -1 if none (yet)
       r.trade_time,
       r.price, r.qty, r.first_trade_id, r.last_trade_id,
       r.is_buyer_maker, r.is_best_match, r.source,
       %(run_id)s
FROM silver.v_trades r
JOIN gold.dim_venue v ON v.venue_code = r.venue_code
LEFT JOIN gold.dim_instrument d                -- as-of join (Q12), half-open [valid_from, valid_to)
       ON d.venue_key  = v.venue_key
      AND d.symbol     = r.symbol
      AND d.valid_from <= r.trade_time
      AND r.trade_time <  d.valid_to
WHERE r.venue_code = 'binance'
  AND r.symbol = %(symbol)s
  AND r.ts_us >= %(lo_us)s
  AND r.ts_us <  %(hi_us)s
  AND NOT EXISTS (SELECT 1 FROM quarantine.trade_rejects q
                  WHERE q.symbol = r.symbol AND q.agg_trade_id = r.agg_trade_id);
-- quote_qty, fill_count and date_key are generated columns: the table computes them (T052).
