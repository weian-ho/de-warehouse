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

A FAILED RUN posts one message to the webhook in ALERT_WEBHOOK_URL (T079). Retries are silent.
"""

from __future__ import annotations

import logging
from collections.abc import Iterator
from contextlib import contextmanager, suppress
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from typing import Any

from airflow.sdk.exceptions import AirflowFailException
from pydantic import ValidationError

from warehouse.config import AlertSettings, Settings, get_settings
from warehouse.errors import Banned, PermanentError, WarehouseError
from warehouse.runs import Problem, Run, record_run, run_problems, send_alert
from warehouse.validate import RUNBOOK, CheckResult, blocking, format_alert, run_verdicts

logger = logging.getLogger(__name__)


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


# ---- alerts (T079) ----------------------------------------------------------------------------------
TASK_FAILED = f"{RUNBOOK}#a-task-failed"
MAX_ERROR_IN_ALERT = 1200  # leaves room for the run and the link, which must never be cut off


def alert_message(
    context: Any, headline: str, detail: str, day: Any = None, symbol: str | None = None
) -> str:
    """[FAIL] pipeline, day, symbol, run - then what is wrong and what to do next - then the log."""
    ti = context.get("ti")
    with suppress(Exception):  # ingest_now has no single day
        day = day or interval_day(context)
    title = [f"[{headline}] {ti.dag_id if ti else context['dag'].dag_id}"]
    title += [f"day {day}"] if day else []
    title += [symbol] if symbol else []
    title.append(f"run {context['run_id']}")
    if len(detail) > MAX_ERROR_IN_ALERT:
        detail = detail[:MAX_ERROR_IN_ALERT] + " ..."
    lines = [" \u00b7 ".join(title), "```" + detail.replace("```", "'''") + "```"]
    if ti:
        lines.append(f"log: {ti.log_url}")
    return "\n".join(lines)


def problem_detail(dsn: str, run_id: str, problem: Problem) -> str:
    """A blocked gate is described by its verdicts (T081), any other failure by its error."""
    if problem.task == "quality_gate":
        if verdicts := blocking(run_verdicts(dsn, run_id, problem.started_at)):
            return format_alert(verdicts)
    return f"{problem}\nnext: {TASK_FAILED}"


def _send(message: str) -> None:
    url = AlertSettings().alert_webhook_url
    send_alert(url.get_secret_value() if url else None, message)


def alert_on_failure(context: Any) -> None:
    """The DAGs' on_failure_callback: one alert per failed RUN, sent by the DAG PROCESSOR container.

    On the DAG, not in default_args, because of how tasks can die. When only the task's process is
    killed (out of memory), Airflow marks the task failed but runs NO task callback at all. The run
    still fails, so this one is always called (both verified on Airflow 3.4.0).

    A DAG callback is not given the error. meta.pipeline_runs has it (T078), and a row left on
    'running' there is what tells us a task died without a word.
    """
    problems: list[Problem] = []
    ti = context.get("ti")
    try:
        dsn = load_settings().dsn.get_secret_value()
        problems = run_problems(dsn, context["dag"].dag_id, context["run_id"])
        detail = "\n".join(problem_detail(dsn, context["run_id"], p) for p in problems) or (
            f"{ti.task_id if ti else 'a task'} failed before it was recorded. "
            f"Check .env / config.yaml, then the log.\nnext: {TASK_FAILED}"
        )
    except Exception as exc:  # the database may be the very thing that is down: alert all the same
        why = str(exc) if isinstance(exc, (WarehouseError, AirflowFailException)) else type(exc).__name__
        detail = f"{ti.task_id if ti else 'a task'} failed; no details, because: {why}\nnext: {TASK_FAILED}"
    first = problems[0] if problems else None
    try:
        _send(alert_message(context, "FAIL", detail, first and first.day, first and first.symbol))
    except Exception as exc:
        logger.error("alert NOT sent, could not build it: %s", type(exc).__name__)


def alert_warning(context: Any, warnings: list[CheckResult], day: date, symbol: str) -> None:
    """Failed `warn` checks: a person should know, but the run goes on. Sent by the task itself."""
    try:
        detail = format_alert(warnings)
        _send(alert_message(context, "WARN", detail, day, symbol))
    except Exception as exc:  # the task has succeeded, and that must stand
        logger.error("alert NOT sent, could not build it: %s", type(exc).__name__)


# The plan's defaults. retry_exponential_backoff=True is read as a multiplier of 2.0 (verified in
# Airflow 3.4.0): with the default retry_delay of 5 min the waits are 5-10 min, then 10-20 min.
DEFAULT_ARGS: dict[str, Any] = {
    "owner": "de-warehouse",
    "retries": 2,
    "retry_exponential_backoff": True,
}
