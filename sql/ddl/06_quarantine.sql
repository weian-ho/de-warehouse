-- sql/ddl/06_quarantine.sql
-- T080: trades that are in staging but may not enter gold, and why. Idempotent.
--
-- A COPY, not a move: staging keeps the row, so its trade ids stay gapless and
--     staging = gold + trade_rejects
-- still holds for rows, quantity and fills. Written by sql/gold/build/fact_trade_day.sql in the same
-- transaction as the day itself. Rebuilding a day replaces its rejects, so this shows the CURRENT ones;
-- the history of verdicts is in meta.check_results.

CREATE SCHEMA IF NOT EXISTS quarantine;

CREATE TABLE IF NOT EXISTS quarantine.trade_rejects (
    symbol          text          NOT NULL,
    agg_trade_id    bigint        NOT NULL,
    price           numeric(28,8) NOT NULL,
    qty             numeric(28,8) NOT NULL,
    first_trade_id  bigint        NOT NULL,
    last_trade_id   bigint        NOT NULL,
    ts_us           bigint        NOT NULL,
    is_buyer_maker  boolean       NOT NULL,
    is_best_match   boolean       NOT NULL,
    source          text          NOT NULL,
    bronze_page_id  bigint,                  -- where to look first: the raw response (NULL for bulk files)
    reason_code     text          NOT NULL CHECK (reason_code IN ('NON_POSITIVE_PRICE', 'NON_POSITIVE_QTY')),
    run_id          text          NOT NULL,
    rejected_at     timestamptz   NOT NULL DEFAULT now(),
    PRIMARY KEY (symbol, agg_trade_id)
);
