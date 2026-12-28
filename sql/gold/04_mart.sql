-- sql/gold/04_mart.sql
-- T083: write - audit - PUBLISH. Consumers read mart.*, never gold.*. Idempotent.
--
-- meta.gold_partitions says, per day, which build is in gold (built_at) and which build readers get
-- (serving_built_at):
--     equal                  the build in gold is published            -> readers see gold
--     serving is older       a rebuild is waiting for, or failed, its gate -> readers see *_previous
--     NULL                   never published                           -> readers see nothing
--
-- The build moves a published day into *_previous before it writes the new version; publish empties it
-- again. So *_previous only holds days that are between a rebuild and its publish.

CREATE TABLE IF NOT EXISTS gold.fact_trade_previous         (LIKE gold.fact_trade);
CREATE TABLE IF NOT EXISTS gold.fact_market_minute_previous (LIKE gold.fact_market_minute);
CREATE INDEX IF NOT EXISTS fact_trade_previous_symbol_time_idx
    ON gold.fact_trade_previous (venue_key, symbol, trade_time);
CREATE INDEX IF NOT EXISTS fact_market_minute_previous_symbol_time_idx
    ON gold.fact_market_minute_previous (venue_key, symbol, minute_utc);

CREATE SCHEMA IF NOT EXISTS mart;

CREATE OR REPLACE VIEW mart.v_fact_trade AS
SELECT f.*
FROM gold.fact_trade f
JOIN meta.gold_partitions p
  ON p.table_name = 'fact_trade' AND p.symbol = f.symbol
 AND p.day = (f.trade_time AT TIME ZONE 'UTC')::date
 AND p.serving_built_at = p.built_at
UNION ALL
SELECT * FROM gold.fact_trade_previous;

CREATE OR REPLACE VIEW mart.v_market_minute AS
SELECT m.*
FROM gold.fact_market_minute m
JOIN meta.gold_partitions p
  ON p.table_name = 'fact_market_minute' AND p.symbol = m.symbol
 AND p.day = (m.minute_utc AT TIME ZONE 'UTC')::date
 AND p.serving_built_at = p.built_at
UNION ALL
SELECT * FROM gold.fact_market_minute_previous;
