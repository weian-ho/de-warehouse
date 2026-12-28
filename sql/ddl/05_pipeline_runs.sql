-- sql/ddl/05_pipeline_runs.sql
-- T078: the pipeline's own run history, kept with the data (Airflow's metadata DB is disposable).
-- Idempotent. Needs 01 (meta.check_results) and 04 (meta.gold_partitions).
--
--   meta.pipeline_runs    a LOG:   one row per task attempt, written by warehouse/runs.py
--   meta.v_day_status     a STATE: one row per (day, symbol), worked out from the three meta tables
--   meta.v_last_30_days   the same for the last 30 complete UTC days, INCLUDING days with no run at all

CREATE TABLE IF NOT EXISTS meta.pipeline_runs (
    id           bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id       text        NOT NULL,   -- joins to bronze.api_pages, gold.*.load_run_id, meta.check_results
    dag_id       text,                   -- NULL = run from the CLI. A run is (dag_id, run_id): two DAGs that
                                         -- are scheduled for the same instant get the SAME run_id
    task         text        NOT NULL,   -- Airflow task id, or the CLI command
    attempt      int         NOT NULL DEFAULT 1,
    day          date,                   -- the UTC day processed; NULL if the task has no single day
    symbol       text,                   -- NULL if the task covers several symbols
    status       text        NOT NULL DEFAULT 'running'
                 CHECK (status IN ('running', 'success', 'retry', 'failed', 'skipped')),
    rows_in      bigint,                 -- rows the task read    (NULL = not reported)
    rows_out     bigint,                 -- rows the task wrote   (NULL = not reported)
    started_at   timestamptz NOT NULL DEFAULT clock_timestamp(),
    finished_at  timestamptz,
    error        text,                   -- 'ErrorClass: message', or the reason for a skip
    CONSTRAINT pipeline_runs_finished_unless_running CHECK ((status = 'running') = (finished_at IS NULL))
);
CREATE INDEX IF NOT EXISTS pipeline_runs_day_idx ON meta.pipeline_runs (day, symbol);

-- T083: WHICH build the gate judged. Comparing times is not enough: built_at is the START of the build's
-- transaction, so a verdict on the previous build can carry a later time than the next one (T064 again).
ALTER TABLE meta.check_results ADD COLUMN IF NOT EXISTS built_at timestamptz;

-- CREATE OR REPLACE VIEW cannot drop or reorder columns, so replace both by hand. Views hold no data.
DROP VIEW IF EXISTS meta.v_last_30_days;
DROP VIEW IF EXISTS meta.v_day_status;

CREATE VIEW meta.v_day_status AS
WITH runs AS (
    SELECT * FROM meta.pipeline_runs WHERE day IS NOT NULL AND symbol IS NOT NULL
),
-- the newest attempt of any task that BUILDS the day (the gate judges it, publish releases it)
last_step AS (
    SELECT DISTINCT ON (day, symbol) day, symbol, task, status, started_at, error
    FROM runs WHERE task NOT IN ('quality_gate', 'quality-gate', 'publish')
    ORDER BY day, symbol, id DESC
),
-- the newest run of the day: its last attempt of each task, so a retried task is counted once
last_run AS (
    SELECT DISTINCT ON (day, symbol) day, symbol, dag_id, run_id
    FROM runs ORDER BY day, symbol, id DESC
),
last_run_tasks AS (
    SELECT DISTINCT ON (r.day, r.symbol, r.task) r.*
    FROM runs r JOIN last_run l
      ON (l.day, l.symbol, l.run_id) = (r.day, r.symbol, r.run_id) AND l.dag_id IS NOT DISTINCT FROM r.dag_id
    ORDER BY r.day, r.symbol, r.task, r.id DESC
),
run_totals AS (
    SELECT day, symbol, run_id, max(attempt) AS attempts,
           date_trunc('second', sum(finished_at - started_at)) AS work_time,
           (array_agg(task || ': ' || error ORDER BY id DESC) FILTER (WHERE status IN ('failed', 'retry')))[1] AS last_error
    FROM last_run_tasks GROUP BY day, symbol, run_id
),
-- what is in gold now
gold AS (
    SELECT day, symbol, max(built_at) AS built_at, max(serving_built_at) AS serving_built_at,
           bool_or(status = 'dirty') AS dirty,
           max(staging_rows) AS staging_rows,
           max(output_rows) FILTER (WHERE table_name = 'fact_trade')         AS trade_rows,
           max(output_rows) FILTER (WHERE table_name = 'fact_market_minute') AS minute_rows
    FROM meta.gold_partitions GROUP BY day, symbol
),
-- the newest gate evaluation: its verdicts were inserted by one transaction, so they share checked_at
gate AS (
    SELECT DISTINCT ON (day, symbol) day, symbol, checked_at, max(built_at) AS judged,
           CASE WHEN bool_or(status = 'ERROR' OR (status = 'FAIL' AND severity = 'error')) THEN 'FAIL'
                WHEN bool_or(status <> 'PASS') THEN 'WARN'
                ELSE 'PASS' END AS result
    FROM meta.check_results GROUP BY day, symbol, checked_at
    ORDER BY day, symbol, checked_at DESC
),
keys AS (
    SELECT day, symbol FROM runs UNION SELECT day, symbol FROM gold
)
SELECT day, symbol,
       CASE
           -- a build newer than the last recorded step wins (e.g. a CLI range, which has no single day)
           WHEN g.built_at IS NOT NULL AND (s.started_at IS NULL OR g.built_at > s.started_at)
                THEN CASE WHEN g.dirty THEN 'dirty' ELSE 'built' END
           -- no task may run longer than 60 min (execution_timeout): 'running' after 2 h died silently
           WHEN s.status = 'running' AND s.started_at < now() - interval '2 hours' THEN 'lost: '     || s.task
           WHEN s.status = 'running'                                               THEN 'running: '  || s.task
           WHEN s.status = 'retry'                                                 THEN 'retrying: ' || s.task
           WHEN s.status = 'failed'                                                THEN 'failed: '   || s.task
           WHEN g.built_at IS NULL                                                 THEN 'incomplete'
           WHEN g.dirty                                                            THEN 'dirty'
           ELSE 'built'
       END AS build_status,
       CASE
           WHEN g.built_at IS NULL OR c.checked_at IS NULL THEN 'none'
           -- judged another build. (Verdicts from before T083 don't say which: go by the time.)
           WHEN NOT coalesce(c.judged = g.built_at, c.checked_at > g.built_at) THEN 'stale'
           ELSE c.result
       END AS gate_result,
       -- what readers of mart.* get for this day
       CASE WHEN g.serving_built_at = g.built_at    THEN 'published'
            WHEN g.serving_built_at IS NOT NULL     THEN 'previous version'
            ELSE 'not published' END AS publish_status,
       g.staging_rows, g.trade_rows, g.minute_rows,
       t.work_time, t.attempts, t.run_id AS last_run_id, t.last_error
FROM keys
LEFT JOIN last_step  s USING (day, symbol)
LEFT JOIN run_totals t USING (day, symbol)
LEFT JOIN gold       g USING (day, symbol)
LEFT JOIN gate       c USING (day, symbol);

-- The calendar comes first and the evidence is joined to it: a day on which nothing ran has no rows
-- anywhere, so only a calendar can show it. Days are UTC, whatever the session's time zone.
CREATE VIEW meta.v_last_30_days AS
WITH today AS (SELECT (now() AT TIME ZONE 'UTC')::date AS d),
expected AS (
    SELECT (today.d - n) AS day, symbol
    FROM today, generate_series(1, 30) AS n,
         -- the symbols the daily DAG has ever processed
         (SELECT DISTINCT symbol FROM meta.pipeline_runs
          WHERE dag_id = 'build_gold_daily' AND symbol IS NOT NULL) AS symbols
)
SELECT day, symbol,
       coalesce(v.build_status, 'MISSING')    AS build_status,
       coalesce(v.gate_result, 'none')        AS gate_result,
       coalesce(v.publish_status, 'not published') AS publish_status,
       v.staging_rows, v.trade_rows, v.minute_rows, v.work_time, v.attempts, v.last_run_id, v.last_error
FROM expected LEFT JOIN meta.v_day_status v USING (day, symbol)
ORDER BY day DESC, symbol;
