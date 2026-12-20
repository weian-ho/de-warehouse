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
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, date, timedelta
from typing import Any

from airflow.sdk.exceptions import AirflowFailException
from pydantic import ValidationError

from warehouse.config import Settings, get_settings
from warehouse.errors import Banned, PermanentError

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


def interval_day(context: Any) -> date:
    """THE day this run processes, read only from its data interval. Fails if it isn't one UTC day.

    Guards against a schedule that silently breaks D: a plain "@daily" string makes a zero-width
    interval in Airflow 3, and a non-midnight or non-UTC cron would shift the day.
    """
    start = context["data_interval_start"].astimezone(UTC)
    end = context["data_interval_end"].astimezone(UTC)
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
