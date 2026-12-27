"""What happened to a run: record it (T078, record_run) and tell a person (T079, send_alert).

T078: write one row in meta.pipeline_runs per task attempt.

    with record_run(dsn, run_id=run_id, task="build_gold_day", day=day, symbol=symbol) as run:
        r = build(...)
        run.rows(read=r.rows_read, wrote=r.rows_written)

Two short transactions of its own, before and after the work:

    INSERT status='running'  COMMIT   ->   the work   ->   UPDATE status, rows, error  COMMIT

- Its own connection: when the work rolls back, the record of the failure must not roll back with it.
- The row exists BEFORE the work starts. A process that is killed cannot write "I failed", but it has
  already written "I started" - a row left on 'running' is the evidence.

T079: post a message to a Slack or Discord incoming webhook. Two rules:

- It never raises. An alert about a failure must not cause another one.
- It never logs the URL, which is the secret. `requests` puts the URL into its exception messages, so
  only the exception's TYPE is logged.

Like the rest of the package this knows nothing about Airflow; the DAGs' adapter passes the ids in.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date, datetime
from urllib.parse import urlsplit

import psycopg
import requests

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


# ---- T079: alerts --------------------------------------------------------------------------------
PROBLEMS_SQL = """
SELECT task, attempt, status, error, day, symbol, started_at
FROM (SELECT DISTINCT ON (task) * FROM meta.pipeline_runs
      WHERE dag_id = %s AND run_id = %s ORDER BY task, id DESC) AS last_attempts
WHERE status NOT IN ('success', 'skipped')
ORDER BY id
"""


@dataclass(frozen=True)
class Problem:
    task: str
    attempt: int
    status: str
    error: str | None
    day: date | None
    symbol: str | None
    started_at: datetime

    def __str__(self) -> str:
        if self.status == "running":  # started, never finished: nobody was left to write the end
            why = "died without reporting an error (killed, out of memory, or container stopped)"
        else:
            why = self.error or self.status
        return f"{self.task}, attempt {self.attempt}: {why}"


def run_problems(dsn: str, dag_id: str, run_id: str) -> list[Problem]:
    """The tasks of a FINISHED run whose last recorded attempt did not succeed."""
    try:
        with psycopg.connect(dsn, connect_timeout=5) as conn:
            return [Problem(*row) for row in conn.execute(PROBLEMS_SQL, (dag_id, run_id))]
    except psycopg.Error as exc:
        raise TransientError(f"cannot read meta.pipeline_runs: {str(exc).splitlines()[0]}") from exc


MAX_ALERT_CHARS = 1900  # Discord refuses messages over 2000
# At worst 3 x 8 s + 2 x 5 s: Airflow kills a DAG processor callback after 50 s by default.
ALERT_TIMEOUT = (3.05, 5)  # (connect, read) seconds
ALERT_ATTEMPTS = 3
MAX_ALERT_WAIT = 5.0  # seconds between attempts, whatever Retry-After asks for


def alert_payload(url: str, text: str) -> dict:
    """The JSON body for the service behind `url`: Discord wants `content`, Slack wants `text`."""
    if len(text) > MAX_ALERT_CHARS:
        text = text[: MAX_ALERT_CHARS - 4] + " ..."
    if (urlsplit(url).hostname or "").endswith(("discord.com", "discordapp.com")):
        # an error message that happens to contain @everyone must not ping everyone
        return {"content": text, "allowed_mentions": {"parse": []}}
    # in Slack & < > are control characters (links, <!channel>)
    return {"text": text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")}


def send_alert(url: str | None, text: str, sleep: Callable[[float], None] = time.sleep) -> bool:
    """Post `text` to the webhook. Returns whether it was accepted; logs why not; never raises."""
    if not url:
        logger.error("alert NOT sent, ALERT_WEBHOOK_URL is not set: %s", text)
        return False
    problem = "?"
    for attempt in range(1, ALERT_ATTEMPTS + 1):
        wait = float(2**attempt)
        try:
            resp = requests.post(
                url, json=alert_payload(url, text), timeout=ALERT_TIMEOUT, allow_redirects=False
            )
        except requests.RequestException as exc:
            problem = type(exc).__name__  # NOT str(exc): it contains the URL
            if isinstance(exc, ValueError):  # not a usable URL: trying again cannot help
                break
        else:
            if resp.ok and not resp.is_redirect:
                return True
            problem = f"HTTP {resp.status_code}"
            if resp.status_code != 429 and resp.status_code < 500:
                break  # e.g. 404: the webhook was deleted
            retry_after = resp.headers.get("Retry-After", "")
            wait = float(retry_after) if retry_after.replace(".", "", 1).isdigit() else wait
        if attempt < ALERT_ATTEMPTS:
            sleep(min(wait, MAX_ALERT_WAIT))
    logger.error("alert NOT sent (%s): %s", problem, text)
    return False
