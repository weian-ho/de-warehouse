"""build_gold_daily (T073): one UTC day of staging -> gold, once the day has closed.

    ensure_staging(D) -> validate_staging(D) -> apply_dim_snapshots -> build_gold_day(D)
        -> quality_gate(D) -> publish(D)

D comes only from the data interval. CronDataIntervalTimetable("0 0 * * *", UTC) gives each run the
interval [D 00:00, D+1 00:00) and starts it after the interval closes. (A plain "@daily" string
would give a zero-width interval in Airflow 3; interval_day() refuses that.)

    ensure_staging    has D ARRIVED?   no -> TransientError -> retry later (the poll)
    validate_staging  is D CORRECT?    no -> PermanentError -> failed, a human repairs it
    build_gold_day    both facts in ONE transaction with the staging = fact_trade = minute audit (T066)
    quality_gate      quality/checks.yml on the new version, which readers can't see yet (T077)
    publish           the gate passed: readers of mart.* switch to it (T083)
                      If the gate fails, publish never runs and readers keep the previous version.

Every attempt of every task is recorded in meta.pipeline_runs (T078): SELECT * FROM meta.v_last_30_days;

max_active_runs=1: SCD2 applies and day builds never race. Historical days:
    airflow backfill create --dag-id build_gold_daily --from-date 2024-12-02 --to-date 2024-12-31
A manual trigger builds the last complete UTC day; pass {"symbol": "ETHBTC"} for another symbol.
"""

from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.sdk import CronDataIntervalTimetable, Param, dag, get_current_context, task
from warehouse_airflow import DEFAULT_ARGS, alert_on_failure, alert_warning, day_task

from warehouse.bulk import ensure_day
from warehouse.errors import PermanentError
from warehouse.gold import run_build_gold
from warehouse.scd2 import run_scd2
from warehouse.validate import (
    FAIL,
    PASS,
    blocking,
    format_summary,
    publish_day,
    run_quality_gate,
    validate_day,
)


@dag(
    dag_id="build_gold_daily",
    schedule=CronDataIntervalTimetable("0 0 * * *", timezone="UTC"),
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),  # dim_date starts 2024-01-01
    catchup=False,  # history goes through `airflow backfill create`, deliberately
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    on_failure_callback=alert_on_failure,
    params={
        "symbol": Param(None, type=["null", "string"], description="default: first symbol in config.yaml")
    },
    tags=["de-warehouse", "gold"],
    doc_md=__doc__,
)
def build_gold_daily():
    # The poll: a "not published yet" TransientError comes back here. Its own retry settings, so the
    # wait (about 4-5 h in total) doesn't use the 2 retries meant for real failures elsewhere.
    @task(
        retries=6,
        retry_delay=timedelta(minutes=10),
        max_retry_delay=timedelta(hours=1),
        execution_timeout=timedelta(minutes=60),
    )
    def ensure_staging() -> str:
        with day_task(get_current_context()) as t:
            return ensure_day(t.dsn, t.symbol, t.day, t.settings.bulk_base_url)

    @task
    def validate_staging() -> dict:
        with day_task(get_current_context()) as t:
            ev, results = validate_day(t.dsn, t.symbol, t.day)
            t.run.rows(read=ev.rows)
            if any(r.status == FAIL for r in results):
                raise PermanentError("staging is not a complete day:\n" + format_summary(t.run_id, results))
            return {"rows": ev.rows, "min_id": ev.min_id, "max_id": ev.max_id}

    @task
    def apply_dim_snapshots() -> dict:
        with day_task(get_current_context()) as t:
            applied = [r for r in run_scd2(t.dsn) if not r.skipped]
            new, changed = sum(r.new for r in applied), sum(r.changed for r in applied)
            t.run.rows(read=sum(r.symbols for r in applied), wrote=new + changed)
            return {"pages_applied": len(applied), "new": new, "changed": changed}

    @task(execution_timeout=timedelta(minutes=30))
    def build_gold_day() -> dict:
        with day_task(get_current_context()) as t:
            # run_id = Airflow's run id: meta.gold_partitions.run_id points at the exact DAG run
            (r,) = run_build_gold(t.dsn, t.day, t.day, t.symbol, t.run_id)
            t.run.rows(read=r.trades, wrote=r.trades + r.minutes)
            return {
                "day": str(r.day),
                "trades": r.trades,
                "minutes": r.minutes,
                "unknown_instrument": r.unknown_instrument_trades,
            }

    @task(execution_timeout=timedelta(minutes=15))
    def quality_gate() -> dict:
        ctx = get_current_context()
        with day_task(ctx) as t:
            results = run_quality_gate(t.dsn, t.symbol, t.day, t.run_id)
            if blocked := blocking(results):
                # PermanentError -> AirflowFailException: re-running the same query on the same data
                # gives the same answer. The verdicts are already committed.
                raise PermanentError("quality gate blocked:\n" + format_summary(t.run_id, blocked))
        if warnings := [r for r in results if r.status != PASS]:  # T076: warn = publish, but tell someone
            alert_warning(ctx, warnings, t.day, t.symbol)
        return {
            "passed": sum(r.status == PASS for r in results),
            "warnings": [r.check for r in warnings],
        }

    @task
    def publish() -> str:
        with day_task(get_current_context()) as t:
            return publish_day(t.dsn, t.symbol, t.day)

    (
        ensure_staging()
        >> validate_staging()
        >> apply_dim_snapshots()
        >> build_gold_day()
        >> quality_gate()
        >> publish()
    )


build_gold_daily()
