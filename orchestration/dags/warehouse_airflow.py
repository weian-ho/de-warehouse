"""Glue between Airflow and the warehouse package (T073). Not a DAG: it defines no DAG.

The dependency points one way only: these DAGs import `warehouse`; `warehouse` never imports
Airflow, so the CLI, the tests and CI run without Airflow installed.

The A1 error taxonomy, one level up:

    raised in a task                          Airflow outcome
    ---------------------------------------   --------------------------------------------------
    Banned, PermanentError                ->  AirflowFailException: failed now, retries skipped
    bad .env / config.yaml (load_settings)->  AirflowFailException: config won't fix itself
    TransientError, RateLimited,          ->  re-raised unchanged: the task's retries apply
    psycopg errors, bugs, anything else       (retries, retry_delay, retry_exponential_backoff)

Every task body runs inside day_task() or tracked(), which also records the attempt in
meta.pipeline_runs (T078).
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from typing import Any

from airflow.sdk.exceptions import AirflowFailException
from pydantic import ValidationError

from warehouse.config import Settings, get_settings
from warehouse.errors import Banned, PermanentError
from warehouse.runs import Run, record_run

# The plan's defaults. retry_exponential_backoff=True is read as a multiplier of 2.0 (verified in
# Airflow 3.4.0): with the default retry_delay of 5 min the waits are 5-10 min, then 10-20 min.
DEFAULT_ARGS: dict[str, Any] = {
    "owner": "de-warehouse",
    "retries": 2,
    "retry_exponential_backoff": True,
}


@contextmanager
def airflow_outcomes() -> Iterator[None]:
    """Translate warehouse failures that retrying cannot fix into an immediate task failure."""
    try:
        yield
    except (Banned, PermanentError) as exc:
        raise AirflowFailException(f"{type(exc).__name__}: {exc}") from exc


def load_settings() -> Settings:
    """Settings for a task. A config error fails the task at once, naming fields, never values."""
    try:
        return get_settings()
    except ValidationError as exc:
        fields = ", ".join(".".join(str(p) for p in e["loc"]) for e in exc.errors(include_input=False))
        # `from None`: the chained ValidationError would print the input values (passwords) to the log
        raise AirflowFailException(f"configuration error - check .env / config.yaml: {fields}") from None


def _utc(dt: datetime) -> datetime:
    """A plain stdlib datetime in UTC. Airflow passes pendulum DateTimes, and pendulum + timedelta
    silently DROPS a stdlib tzinfo (found testing T074), which then breaks every comparison."""
    return datetime.fromtimestamp(dt.timestamp(), tz=UTC)


def interval_day(context: Any) -> date:
    """THE day this run processes, read only from its data interval. Fails if it isn't one UTC day.

    Guards against a schedule that silently breaks D: a plain "@daily" string makes a zero-width
    interval in Airflow 3, and a non-midnight or non-UTC cron would shift the day.
    """
    start = _utc(context["data_interval_start"])
    end = _utc(context["data_interval_end"])
    # A manual trigger's interval comes from the TRIGGER TIME, not from --logical-date (T074 finding:
    # `dags trigger --logical-date 2024-12-27` processed 2026-12-18 and showed green as "2024-12-27").
    # Scheduled and backfill runs have logical_date == start; a plain manual trigger has
    # logical_date == trigger time, just after the interval. Anything else asked for another day.
    logical = context.get("logical_date")
    if logical is not None and not (start <= _utc(logical) < end + timedelta(days=1)):
        raise AirflowFailException(
            f"logical date {logical} is outside the interval this run would process ({start} .. {end}). "
            "To build a specific day use: airflow backfill create --from-date D --to-date D"
        )
    midnight = start.replace(hour=0, minute=0, second=0, microsecond=0)
    if end - start != timedelta(days=1) or start != midnight:
        raise AirflowFailException(
            f"expected one UTC day [00:00, +1 day), got data interval {start} .. {end}"
        )
    return start.date()


def run_symbol(context: Any, settings: Settings) -> str:
    """The symbol for this run: the `symbol` run param if given, else the first in config.yaml."""
    symbol = (context.get("params") or {}).get("symbol") or settings.symbols[0]
    if symbol not in settings.symbols:
        raise AirflowFailException(f"symbol {symbol!r} is not in config.yaml symbols {settings.symbols}")
    return symbol


@contextmanager
def tracked(context: Any, dsn: str, day: date | None = None, symbol: str | None = None) -> Iterator[Run]:
    """Record this task attempt in meta.pipeline_runs, and translate its failure for Airflow.

    Order matters: record_run is inside, so it sees the warehouse's own error class, before
    airflow_outcomes() turns it into an AirflowFailException.
    """
    ti = context["ti"]
    with (
        airflow_outcomes(),
        record_run(
            dsn,
            run_id=context["run_id"],
            dag_id=ti.dag_id,
            task=ti.task_id,
            attempt=ti.try_number,
            max_attempts=ti.max_tries + 1,  # max_tries counts RETRIES
            day=day,
            symbol=symbol,
        ) as run,
    ):
        yield run


@dataclass(frozen=True)
class DayTask:
    """What a build_gold_daily task needs to know, plus `run`, where it reports its row counts."""

    settings: Settings
    dsn: str
    day: date
    symbol: str
    run_id: str
    run: Run


@contextmanager
def day_task(context: Any) -> Iterator[DayTask]:
    """The frame around every task that processes one symbol for one UTC day."""
    settings = load_settings()
    dsn = settings.dsn.get_secret_value()
    day, symbol = interval_day(context), run_symbol(context, settings)
    with tracked(context, dsn, day, symbol) as run:
        yield DayTask(settings, dsn, day, symbol, context["run_id"], run)
