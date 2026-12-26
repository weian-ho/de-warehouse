"""ingest_now (T073): every hour, pull what's new from Binance REST.

    ingest_trades            REST -> bronze -> staging; the watermark decides what is new
    snapshot_exchangeinfo    one exchangeInfo snapshot per symbol per UTC day; skipped once all exist

"@hourly" is a trigger timetable (a point in time, no interval), which is right here: neither task
processes "an hour of data". ingest_trades asks the watermark, so a late or retried run simply
continues from wherever the last one stopped.

max_active_runs=1: two overlapping runs would fetch the same pages into bronze twice (extract takes
no lock; load does). A catch-up run longer than an hour makes the next one wait instead.
"""

from __future__ import annotations

from datetime import UTC, timedelta

import pendulum
from airflow.sdk import Param, dag, get_current_context, task
from airflow.sdk.exceptions import AirflowSkipException
from warehouse_airflow import DEFAULT_ARGS, alert_on_failure, load_settings, run_symbol, tracked

from warehouse.cli import run_ingest
from warehouse.client import BinanceClient
from warehouse.extract import run_exchange_info, symbols_without_snapshot

# Must stay above (trades per hour / 1000), or the tail falls further behind every hour.
# Measure yours: SELECT count(*) / 24 FROM raw.binance_agg_trades WHERE symbol = 'BTCUSDT' AND <one day>.
MAX_PAGES_PER_RUN = 300


@dag(
    dag_id="ingest_now",
    schedule="@hourly",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    on_failure_callback=alert_on_failure,
    params={
        "symbol": Param(None, type=["null", "string"], description="default: first symbol in config.yaml")
    },
    tags=["de-warehouse", "ingest"],
    doc_md=__doc__,
)
def ingest_now():
    @task(execution_timeout=timedelta(minutes=50))
    def ingest_trades() -> dict:
        ctx = get_current_context()
        settings = load_settings()
        symbol = run_symbol(ctx, settings)
        with tracked(ctx, settings.dsn.get_secret_value(), symbol=symbol) as run:
            r = run_ingest(settings, symbol, ctx["run_id"], max_pages=MAX_PAGES_PER_RUN)
            run.rows(read=r.offered, wrote=r.inserted)
            return {"pages": r.pages, "inserted": r.inserted, "watermark": r.watermark_after}

    @task
    def snapshot_exchangeinfo() -> dict:
        ctx = get_current_context()
        # "today" = the UTC day of this run's logical date, never now(): a retry at 00:30 of the
        # 23:00 run must still ask about the 23:00 run's day
        day = ctx["logical_date"].astimezone(UTC).date()
        settings = load_settings()
        dsn = settings.dsn.get_secret_value()
        with tracked(ctx, dsn, day=day) as run:
            missing = symbols_without_snapshot(dsn, settings.symbols, day)
            if missing:
                with BinanceClient(settings.base_url, settings.http, settings.page_limit) as client:
                    landed = run_exchange_info(client, dsn, missing, ctx["run_id"])
                run.rows(wrote=landed)
            else:
                run.skip(f"all {len(settings.symbols)} symbols already have a snapshot for {day}")
        if run.skip_reason:  # raised out here: a skip is not a failure of the recorded work
            raise AirflowSkipException(run.skip_reason)
        return {"day": str(day), "landed": landed}

    ingest_trades()
    snapshot_exchangeinfo()


ingest_now()
