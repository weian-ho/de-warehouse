-- sql/gold/build/fact_market_minute_day.sql
-- Model: gold.fact_market_minute for ONE UTC day of ONE symbol.
-- Grain: one row per venue x instrument x UTC minute with at least one trade (sparse, D5).
-- Built from the gold.fact_trade rows that fact_trade_day.sql has just written in the SAME
-- transaction, so both tables always describe the same set of trades.
--
-- Parameters: %(symbol)s, %(day_start)s, %(day_end)s, %(run_id)s, %(day)s  (see fact_trade_day.sql)

-- 1a. Keep the published version for readers until the new one is published (see fact_trade_day.sql).
INSERT INTO gold.fact_market_minute_previous
SELECT m.*
FROM gold.fact_market_minute m
JOIN gold.dim_venue v ON v.venue_code = 'binance' AND m.venue_key = v.venue_key
WHERE m.symbol = %(symbol)s AND m.minute_utc >= %(day_start)s AND m.minute_utc < %(day_end)s
  AND EXISTS (SELECT 1 FROM meta.gold_partitions p
              WHERE p.table_name = 'fact_market_minute' AND p.symbol = %(symbol)s AND p.day = %(day)s
                AND p.serving_built_at = p.built_at);

-- 1b. Remove the day's previous minutes. The primary key (venue_key, symbol, minute_utc)
--    serves this range directly.
DELETE FROM gold.fact_market_minute m
USING gold.dim_venue v
WHERE v.venue_code = 'binance'
  AND m.venue_key  = v.venue_key
  AND m.symbol     = %(symbol)s
  AND m.minute_utc >= %(day_start)s
  AND m.minute_utc <  %(day_end)s;

-- 2. Rebuild them.
INSERT INTO gold.fact_market_minute
       (venue_key, symbol, minute_utc, instrument_key, open, high, low, close,
        volume, quote_volume, agg_trade_rows, trade_count, load_run_id)
WITH m AS (
    SELECT f.venue_key,
           f.symbol,
           date_trunc('minute', f.trade_time, 'UTC')                                  AS minute_utc,
           -- open/close: first/last trade by (trade_time, agg_trade_id); time alone can tie (Q9)
           (array_agg(f.price ORDER BY f.trade_time, f.agg_trade_id))[1]             AS open,
           max(f.price)                                                               AS high,
           min(f.price)                                                               AS low,
           (array_agg(f.price ORDER BY f.trade_time DESC, f.agg_trade_id DESC))[1]   AS close,
           sum(f.qty)                                                                 AS volume,
           sum(f.quote_qty)                                                           AS quote_volume,
           count(*)                                                                   AS agg_trade_rows,
           sum(f.fill_count)                                                          AS trade_count
    FROM gold.fact_trade f
    JOIN gold.dim_venue v ON v.venue_code = 'binance' AND f.venue_key = v.venue_key
    WHERE f.symbol     = %(symbol)s
      AND f.trade_time >= %(day_start)s
      AND f.trade_time <  %(day_end)s
    GROUP BY 1, 2, 3
)
SELECT m.venue_key, m.symbol, m.minute_utc,
       coalesce(d.instrument_key, -1),        -- D6: the version valid at the minute's START
       m.open, m.high, m.low, m.close, m.volume, m.quote_volume, m.agg_trade_rows, m.trade_count,
       %(run_id)s
FROM m
LEFT JOIN gold.dim_instrument d
       ON d.venue_key  = m.venue_key
      AND d.symbol     = m.symbol
      AND d.valid_from <= m.minute_utc
      AND m.minute_utc <  d.valid_to;
