-- T061 STRETCH: smoke load ONE UTC day of BTCUSDT into gold.fact_market_minute, then reconcile it.
-- Scratch script (not the W13 loader). Re-runnable: it REPLACES the day (delete + insert in one transaction)
-- and publishes it only if the reconciliation passes (write -> audit -> publish).
-- Usage:  psql_dw -v day=2024-12-31 < smoke_load_minute.sql
\set ON_ERROR_STOP on
SET TIME ZONE 'UTC';

BEGIN;

-- the day's window as µs bounds, so the filter is on the stored column ts_us
CREATE TEMP TABLE w ON COMMIT DROP AS
SELECT (:'day')::date AS day,
       (extract(epoch FROM (:'day')::date::timestamp)        * 1e6)::bigint AS lo_us,
       (extract(epoch FROM (:'day')::date::timestamp + interval '1 day') * 1e6)::bigint AS hi_us;

-- replace the window: re-running gives the same rows, never doubles them
DELETE FROM gold.fact_market_minute f
USING gold.dim_venue v, w
WHERE f.venue_key = v.venue_key AND v.venue_code = 'binance' AND f.symbol = 'BTCUSDT'
  AND f.minute_utc >= w.day::timestamp AT TIME ZONE 'UTC'
  AND f.minute_utc <  (w.day + 1)::timestamp AT TIME ZONE 'UTC';

INSERT INTO gold.fact_market_minute
       (venue_key, symbol, minute_utc, instrument_key, open, high, low, close,
        volume, quote_volume, agg_trade_rows, trade_count, load_run_id)
WITH t AS (                       -- what silver will provide in W13: trade_time computed once
    SELECT r.symbol, r.agg_trade_id, r.price, r.qty,
           r.last_trade_id - r.first_trade_id + 1                   AS fills,
           timestamptz 'epoch' + r.ts_us * interval '1 microsecond' AS trade_time
    FROM raw.binance_agg_trades r, w
    WHERE r.symbol = 'BTCUSDT' AND r.ts_us >= w.lo_us AND r.ts_us < w.hi_us
),
m AS (                            -- grain: one row per venue x instrument x UTC minute (sparse)
    SELECT symbol,
           date_trunc('minute', trade_time, 'UTC')                                     AS minute_utc,
           (array_agg(price ORDER BY trade_time, agg_trade_id))[1]                    AS open,
           max(price)                                                                  AS high,
           min(price)                                                                  AS low,
           (array_agg(price ORDER BY trade_time DESC, agg_trade_id DESC))[1]          AS close,
           sum(qty)                                                                    AS volume,
           sum(price * qty)                                                            AS quote_volume,
           count(*)                                                                    AS agg_trade_rows,
           sum(fills)                                                                  AS trade_count
    FROM t
    GROUP BY 1, 2
)
SELECT v.venue_key, m.symbol, m.minute_utc,
       coalesce(d.instrument_key, -1),          -- D6: the version valid at the minute's start
       m.open, m.high, m.low, m.close, m.volume, m.quote_volume, m.agg_trade_rows, m.trade_count,
       'smoke-' || :'day'
FROM m
JOIN gold.dim_venue v ON v.venue_code = 'binance'
LEFT JOIN gold.dim_instrument d
       ON d.venue_key = v.venue_key AND d.symbol = m.symbol
      AND d.valid_from <= m.minute_utc AND m.minute_utc < d.valid_to;

-- AUDIT before PUBLISH: reconcile the uncommitted candidate against staging, inside the same
-- transaction. Other sessions still see the OLD rows until COMMIT (MVCC), so nobody ever reads
-- a half-replaced or unverified day.
CREATE TEMP TABLE checks ON COMMIT DROP AS
WITH s AS (SELECT count(*) AS rows_, sum(qty) AS qty, sum(price * qty) AS quote,
                  sum(last_trade_id - first_trade_id + 1) AS fills
           FROM raw.binance_agg_trades, w
           WHERE symbol = 'BTCUSDT' AND ts_us >= lo_us AND ts_us < hi_us),
     g AS (SELECT count(*) AS minutes, sum(agg_trade_rows) AS rows_, sum(volume) AS qty,
                  sum(quote_volume) AS quote, sum(trade_count) AS fills,
                  count(*) FILTER (WHERE instrument_key = -1) AS unknown_instrument
           FROM gold.fact_market_minute f, w
           WHERE f.symbol = 'BTCUSDT' AND f.date_key = to_char(w.day, 'YYYYMMDD')::int)
SELECT g.minutes, s.rows_ AS staging_rows, g.rows_ AS gold_rows,
       s.rows_ = g.rows_ AS rows_ok, s.qty = g.qty AS volume_ok,
       s.quote = g.quote AS quote_ok, s.fills = g.fills AS fills_ok,
       g.unknown_instrument
FROM s, g;

TABLE checks;

-- A false is not an error by itself: turn it into one. The error aborts the transaction, psql stops
-- (ON_ERROR_STOP) with a non-zero exit code, and the DELETE + INSERT above are rolled back.
DO $$
DECLARE c record;
BEGIN
    SELECT * INTO c FROM checks;
    IF c.staging_rows = 0 THEN
        RAISE EXCEPTION 'smoke load: no staging rows for this day - nothing to publish';
    END IF;
    IF NOT (c.rows_ok AND c.volume_ok AND c.quote_ok AND c.fills_ok) OR c.unknown_instrument > 0 THEN
        RAISE EXCEPTION 'smoke load FAILED, day not published: %', row_to_json(c);
    END IF;
END $$;

COMMIT;   -- PUBLISH: reached only if every check passed