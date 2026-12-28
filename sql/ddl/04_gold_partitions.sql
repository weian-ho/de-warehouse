-- sql/ddl/04_gold_partitions.sql
-- T066: one row per (gold table, UTC day, symbol) that `warehouse build-gold` has published.
-- It records WHAT EACH BUILD USED, so T082 can later find days whose inputs have changed
-- (a late trade, a corrected row, a newer instrument snapshot). Written only by build-gold,
-- in the same transaction as the gold rows it describes; `warehouse find-dirty-days` (T082)
-- only switches `status`, `publish` (T083) only sets serving_built_at. Idempotent.

CREATE TABLE IF NOT EXISTS meta.gold_partitions (
    table_name               text        NOT NULL,   -- 'fact_trade' | 'fact_market_minute'
    day                      date        NOT NULL,   -- UTC day [day, day + 1)
    symbol                   text        NOT NULL,
    status                   text        NOT NULL CHECK (status IN ('built', 'dirty')),  -- 'dirty' is set by T082
    built_at                 timestamptz NOT NULL,
    run_id                   text        NOT NULL,
    staging_rows             bigint      NOT NULL,   -- input fingerprint: rows read from staging ...
    staging_qty              numeric     NOT NULL,   -- ... and their total qty (catches same-count corrections)
    snapshot_page_id         bigint,                 -- ... and the instrument-snapshot watermark in force
    output_rows              bigint      NOT NULL,   -- rows written to table_name for this day
    unknown_instrument_rows  bigint      NOT NULL,   -- rows on instrument -1: rebuild after a snapshot arrives
    PRIMARY KEY (table_name, day, symbol)
);

-- T082: rows and qty alone miss a corrected PRICE. NULL = built before T082: not compared.
ALTER TABLE meta.gold_partitions ADD COLUMN IF NOT EXISTS staging_quote numeric;   -- sum(price * qty)

-- T083: the built_at of the version readers get through mart.*: = built_at when this build is published,
-- older while a rebuild waits for its gate, NULL if the day was never published. A column of its own,
-- because a day can be published AND dirty.
ALTER TABLE meta.gold_partitions ADD COLUMN IF NOT EXISTS serving_built_at timestamptz;
