"""T078: write one row in meta.pipeline_runs per task attempt.

    with record_run(dsn, run_id=run_id, task="build_gold_day", day=day, symbol=symbol) as run:
        r = build(...)
        run.rows(read=r.rows_read, wrote=r.rows_written)

Two short transactions of its own, before and after the work:

    INSERT status='running'  COMMIT   ->   the work   ->   UPDATE status, rows, error  COMMIT

- Its own connection: when the work rolls back, the record of the failure must not roll back with it.
- The row exists BEFORE the work starts. A process that is killed cannot write "I failed", but it has
  already written "I started" - a row left on 'running' is the evidence.

Like the rest of the package this knows nothing about Airflow; the DAGs' adapter passes the ids in.
"""

from __future__ import annotations

import logging
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import date

import psycopg

from warehouse.errors import Banned, PermanentError, TransientError

logger = logging.getLogger(__name__)

MAX_ERROR_CHARS = 2000

START_SQL = """
INSERT INTO meta.pipeline_runs (run_id, dag_id, task, attempt, day, symbol)
VALUES (%s, %s, %s, %s, %s, %s) RETURNING id
"""
FINISH_SQL = """
UPDATE meta.pipeline_runs
SET status = %s, rows_in = %s, rows_out = %s, error = %s, finished_at = clock_timestamp()
WHERE id = %s
"""


class Run:
    """What the work reports about itself. Everything is optional."""

    def __init__(self) -> None:
        self.rows_in: int | None = None
        self.rows_out: int | None = None
        self.skip_reason: str | None = None

    def rows(self, read: int | None = None, wrote: int | None = None) -> None:
        self.rows_in, self.rows_out = read, wrote

    def skip(self, reason: str) -> None:
        """There was nothing to do. Recorded as 'skipped', which is not a failure."""
        self.skip_reason = reason


def failure_status(exc: BaseException, attempt: int, max_attempts: int) -> str:
    """'failed' if this is final, 'retry' if another attempt follows (the A1 taxonomy again)."""
    if isinstance(exc, (PermanentError, Banned)) or attempt >= max_attempts:
        return "failed"
    return "retry"


def _start(dsn: str, values: tuple) -> int:
    """Strict: if the attempt can't be recorded, the work doesn't start. It needs the same database."""
    try:
        with psycopg.connect(dsn) as conn:
            return conn.execute(START_SQL, values).fetchone()[0]
    except psycopg.Error as exc:
        first = str(exc).splitlines()[0]
        if isinstance(exc, psycopg.OperationalError):
            raise TransientError(f"database unavailable: {first}") from exc
        raise PermanentError(f"cannot record the run: {first} - run: make up") from exc


def _finish(dsn: str, row_id: int, run: Run, status: str, error: str | None) -> None:
    """Best effort: the work is already committed or already failed, and bookkeeping must change neither."""
    try:
        with psycopg.connect(dsn) as conn:
            conn.execute(FINISH_SQL, (status, run.rows_in, run.rows_out, error, row_id))
    except psycopg.Error as exc:
        logger.error(
            "pipeline_runs row %s stays 'running': could not record %s (%s)",
            row_id,
            status,
            str(exc).splitlines()[0],
        )


@contextmanager
def record_run(
    dsn: str,
    *,
    run_id: str,
    task: str,
    dag_id: str | None = None,
    attempt: int = 1,
    max_attempts: int = 1,
    day: date | None = None,
    symbol: str | None = None,
) -> Iterator[Run]:
    """Record one attempt of one task around the `with` block. Exceptions pass through unchanged."""
    run = Run()
    row_id = _start(dsn, (run_id, dag_id, task, attempt, day, symbol))
    try:
        yield run
    except BaseException as exc:  # not Exception: Airflow's timeout and Ctrl-C are BaseExceptions
        error = f"{type(exc).__name__}: {exc}"[:MAX_ERROR_CHARS]
        _finish(dsn, row_id, run, failure_status(exc, attempt, max_attempts), error)
        raise
    _finish(dsn, row_id, run, "skipped" if run.skip_reason else "success", run.skip_reason)
