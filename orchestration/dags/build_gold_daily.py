"""build_gold_daily (T073): one UTC day of staging -> gold, once the day has closed.

    ensure_staging(D) -> validate_staging(D) -> apply_dim_snapshots -> build_gold_day(D) -> quality_gate(D)

D comes only from the data interval. CronDataIntervalTimetable("0 0 * * *", UTC) gives each run the
interval [D 00:00, D+1 00:00) and starts it after the interval closes. (A plain "@daily" string
would give a zero-width interval in Airflow 3; interval_day() refuses that.)

    ensure_staging    has D ARRIVED?   no -> TransientError -> retry later (the poll)
    validate_staging  is D CORRECT?    no -> PermanentError -> failed, a human repairs it
    build_gold_day    both facts in ONE transaction with the staging = fact_trade = minute audit (T066)
    quality_gate      quality/checks.yml on the COMMITTED day; every verdict -> meta.check_results (T077)
                      It fails the run but does not unpublish the day: a publish step comes in T083.

max_active_runs=1: SCD2 applies and day builds never race. Historical days:
    airflow backfill create --dag-id build_gold_daily --from-date 2024-12-02 --to-date 2024-12-31
A manual trigger builds the last complete UTC day; pass {"symbol": "ETHBTC"} for another symbol.
"""

from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.sdk import CronDataIntervalTimetable, Param, dag, get_current_context, task
from warehouse_airflow import DEFAULT_ARGS, airflow_outcomes, interval_day, load_settings, run_symbol

from warehouse.bulk import ensure_day
from warehouse.errors import PermanentError
from warehouse.gold import run_build_gold
from warehouse.scd2 import run_scd2
from warehouse.validate import FAIL, PASS, blocking, format_summary, run_quality_gate, validate_day


@dag(
    dag_id="build_gold_daily",
    schedule=CronDataIntervalTimetable("0 0 * * *", timezone="UTC"),
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),  # dim_date starts 2024-01-01
    catchup=False,  # history goes through `airflow backfill create`, deliberately
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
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
        ctx = get_current_context()
        with airflow_outcomes():
            settings = load_settings()
            return ensure_day(
                settings.dsn.get_secret_value(),
                run_symbol(ctx, settings),
                interval_day(ctx),
                settings.bulk_base_url,
            )

    @task
    def validate_staging() -> dict:
        ctx = get_current_context()
        with airflow_outcomes():
            settings = load_settings()
            day, symbol = interval_day(ctx), run_symbol(ctx, settings)
            ev, results = validate_day(settings.dsn.get_secret_value(), symbol, day)
            if any(r.status == FAIL for r in results):
                raise PermanentError(
                    "staging is not a complete day:\n" + format_summary(ctx["run_id"], results)
                )
            return {"rows": ev.rows, "min_id": ev.min_id, "max_id": ev.max_id}

    @task
    def apply_dim_snapshots() -> dict:
        with airflow_outcomes():
            results = run_scd2(load_settings().dsn.get_secret_value())
            applied = [r for r in results if not r.skipped]
            return {
                "pages_applied": len(applied),
                "new": sum(r.new for r in applied),
                "changed": sum(r.changed for r in applied),
            }

    @task(execution_timeout=timedelta(minutes=30))
    def build_gold_day() -> dict:
        ctx = get_current_context()
        with airflow_outcomes():
            settings = load_settings()
            day, symbol = interval_day(ctx), run_symbol(ctx, settings)
            # run_id = Airflow's run id: meta.gold_partitions.run_id now points at the exact DAG run
            (r,) = run_build_gold(settings.dsn.get_secret_value(), day, day, symbol, ctx["run_id"])
            return {
                "day": str(r.day),
                "trades": r.trades,
                "minutes": r.minutes,
                "unknown_instrument": r.unknown_instrument_trades,
            }

    @task(execution_timeout=timedelta(minutes=15))
    def quality_gate() -> dict:
        ctx = get_current_context()
        with airflow_outcomes():
            settings = load_settings()
            day, symbol = interval_day(ctx), run_symbol(ctx, settings)
            results = run_quality_gate(settings.dsn.get_secret_value(), symbol, day, ctx["run_id"])
            if blocked := blocking(results):
                # PermanentError -> AirflowFailException: re-running the same query on the same data
                # gives the same answer. The verdicts are already committed.
                raise PermanentError("quality gate blocked:\n" + format_summary(ctx["run_id"], blocked))
            return {
                "passed": sum(r.status == PASS for r in results),
                "warnings": [r.check for r in results if r.status != PASS],
            }

    ensure_staging() >> validate_staging() >> apply_dim_snapshots() >> build_gold_day() >> quality_gate()


build_gold_daily()
