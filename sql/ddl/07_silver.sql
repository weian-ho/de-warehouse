-- sql/ddl/07_silver.sql
-- T083: silver = trades of every venue in ONE shape. The gold models read this, never raw directly.
--
-- With one venue this only renames and converts: honest, and cheap (a view stores nothing). When
-- Kraken arrives it becomes a second SELECT under a UNION ALL here, and no gold model changes.
-- `symbol` is still the venue's own symbol, because dim_instrument is keyed by (venue, symbol). Mapping
-- BTCUSDT and Kraken's XBT/USDT to one conformed name needs a second venue to be worth anything.
--
-- Filter on ts_us, not trade_time: ts_us is a stored column, so its index can be used (T066).

CREATE SCHEMA IF NOT EXISTS silver;

CREATE OR REPLACE VIEW silver.v_trades AS
SELECT 'binance'::text                                            AS venue_code,
       symbol,
       agg_trade_id,
       timestamptz 'epoch' + ts_us * interval '1 microsecond'     AS trade_time,
       ts_us,
       price, qty, first_trade_id, last_trade_id, is_buyer_maker, is_best_match,
       source, bronze_page_id
FROM raw.binance_agg_trades;
