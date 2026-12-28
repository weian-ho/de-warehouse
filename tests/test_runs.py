"""T078: the run log (meta.pipeline_runs) and the two views on it. T079: posting an alert.

The first test and the alert tests need nothing. The rest need Postgres (make up); without it they are
SKIPPED, not failed.
"""

import json
import logging
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import psycopg
import pytest
import requests
import responses
from psycopg.conninfo import make_conninfo
from psycopg.rows import dict_row

from warehouse.config import AlertSettings, get_settings
from warehouse.errors import Banned, PermanentError, RateLimited, TransientError
from warehouse.runs import alert_payload, failure_status, record_run, run_problems, send_alert

ROOT = Path(__file__).resolve().parents[1]
RUNS_DB = "warehouse_runs_test"  # its own database: never the real one, never another test module's
YESTERDAY = datetime.now(UTC).date() - timedelta(days=1)
DAG = "build_gold_daily"


class Killed(BaseException):
    """Stands in for Airflow's AirflowTaskTimeout, which is a BaseException and not an Exception."""


@pytest.mark.parametrize(
    "exc, attempt, status",
    [
        (PermanentError("bad day"), 1, "failed"),  # attempts are left, but none will follow
        (Banned(60), 1, "failed"),
        (TransientError("not yet"), 1, "retry"),
        (RateLimited(5), 2, "retry"),
        (TransientError("not yet"), 3, "failed"),  # that was the last attempt
        (Killed("timeout"), 1, "retry"),
        (KeyError("a bug"), 1, "retry"),  # Airflow retries bugs too
    ],
)
def test_failure_status(exc, attempt, status):
    assert failure_status(exc, attempt, max_attempts=3) == status


# ---------------------------------------------------------------- T079: alerts
SECRET = "T000/B000/XXXXsecretXXXX"
SLACK = f"https://hooks.slack.com/services/{SECRET}"
DISCORD = "https://discord.com/api/webhooks/1/XXXXsecretXXXX"


def test_each_service_gets_its_own_field():
    assert alert_payload(SLACK, "a < b & c") == {"text": "a &lt; b &amp; c"}
    assert alert_payload(DISCORD, "@everyone") == {"content": "@everyone", "allowed_mentions": {"parse": []}}


def test_a_long_message_fits_discords_limit():
    assert len(alert_payload(DISCORD, "x" * 5000)["content"]) <= 2000


@pytest.mark.parametrize("status", [200, 204])  # Slack answers 200, Discord 204
@responses.activate
def test_accepted_at_the_first_attempt(status):
    responses.post(SLACK, status=status)
    assert send_alert(SLACK, "hello") is True
    assert [json.loads(c.request.body) for c in responses.calls] == [{"text": "hello"}]


@responses.activate
def test_busy_then_accepted():
    waits = []
    responses.post(SLACK, status=429, headers={"Retry-After": "7"})
    responses.post(SLACK, status=503)
    responses.post(SLACK, status=200)
    assert send_alert(SLACK, "hello", sleep=waits.append) is True
    assert waits == [5.0, 4.0]  # Retry-After is capped: Airflow stops a slow callback


@pytest.mark.parametrize(
    "answer, attempts",
    [
        ({"status": 500}, 3),
        ({"status": 404}, 1),  # the webhook was deleted: asking again won't bring it back
        ({"status": 302, "headers": {"Location": "https://elsewhere.example"}}, 1),
        ({"body": requests.ConnectionError(f"Max retries exceeded with url: /services/{SECRET}")}, 3),
    ],
)
@responses.activate
def test_a_failed_alert_is_logged_without_the_secret_and_never_raises(caplog, answer, attempts):
    responses.post(SLACK, **answer)
    with caplog.at_level(logging.DEBUG):
        assert send_alert(SLACK, "build failed", sleep=lambda s: None) is False
    assert len(responses.calls) == attempts
    assert "alert NOT sent" in caplog.text and "build failed" in caplog.text  # the message is not lost
    assert "secret" not in caplog.text


@pytest.mark.parametrize("url", [None, "", "hooks.slack.com/services/XXXXsecretXXXX", "https://"])
def test_a_missing_or_malformed_url_is_an_error_in_the_log(caplog, url):
    assert send_alert(url, "build failed", sleep=lambda s: None) is False
    assert "alert NOT sent" in caplog.text and "secret" not in caplog.text


def test_alert_settings_work_without_any_database_settings(monkeypatch):
    for name in ("USER", "PASSWORD", "DB", "HOST", "PORT"):
        monkeypatch.delenv(f"POSTGRES_{name}", raising=False)
    monkeypatch.setenv("ALERT_WEBHOOK_URL", SLACK)
    settings = AlertSettings()
    assert settings.alert_webhook_url.get_secret_value() == SLACK
    assert "secret" not in repr(settings)


# ---------------------------------------------------------------- fixtures: a real database
@pytest.fixture(scope="module")
def dsn():
    assert RUNS_DB.endswith("_test")  # safety: this fixture DROPs the database it names
    try:
        base = get_settings().dsn.get_secret_value()
    except Exception as exc:  # no .env, e.g. in CI
        pytest.skip(f"no database settings ({type(exc).__name__}) - copy .env.example to .env")
    admin = make_conninfo(base, dbname="postgres")
    try:
        with psycopg.connect(admin, autocommit=True, connect_timeout=3) as conn:
            conn.execute(f"DROP DATABASE IF EXISTS {RUNS_DB} WITH (FORCE)")
            conn.execute(f"CREATE DATABASE {RUNS_DB}")
    except psycopg.OperationalError as exc:
        pytest.skip(f"Postgres not reachable ({str(exc).splitlines()[0]}) - is Docker up? run: make up")
    test_dsn = make_conninfo(base, dbname=RUNS_DB)
    with psycopg.connect(test_dsn, autocommit=True) as conn:
        conn.execute("SET client_min_messages = warning")
        for f in sorted((ROOT / "sql" / "ddl").glob("*.sql")):
            conn.execute(f.read_text(encoding="utf-8"))
    yield test_dsn
    with psycopg.connect(admin, autocommit=True) as conn:
        conn.execute(f"DROP DATABASE IF EXISTS {RUNS_DB} WITH (FORCE)")


@pytest.fixture
def conn(dsn):
    with psycopg.connect(dsn, autocommit=True, row_factory=dict_row) as c:
        c.execute("TRUNCATE meta.pipeline_runs, meta.gold_partitions, meta.check_results")
        yield c


def rows(conn) -> list[dict]:
    return conn.execute("SELECT * FROM meta.pipeline_runs ORDER BY id").fetchall()


# ---------------------------------------------------------------- record_run
def test_success_is_recorded_with_its_counts(dsn, conn):
    with record_run(
        dsn, run_id="r1", dag_id=DAG, task="build_gold_day", attempt=2, day=YESTERDAY, symbol="X"
    ) as run:
        run.rows(read=10, wrote=12)
    (row,) = rows(conn)
    assert (row["run_id"], row["dag_id"], row["task"], row["attempt"]) == ("r1", DAG, "build_gold_day", 2)
    assert (row["day"], row["symbol"], row["status"]) == (YESTERDAY, "X", "success")
    assert (row["rows_in"], row["rows_out"], row["error"]) == (10, 12, None)
    assert row["finished_at"] >= row["started_at"]


def test_the_start_is_already_committed_while_the_work_runs(dsn, conn):
    """If the process is killed now, this row is the only evidence that it ever started."""
    with record_run(dsn, run_id="r1", task="t"):
        assert [r["status"] for r in rows(conn)] == ["running"]  # read through ANOTHER connection


@pytest.mark.parametrize(
    "exc, status",
    [(PermanentError("no"), "failed"), (TransientError("later"), "retry"), (Killed("60 min"), "retry")],
)
def test_a_failure_is_recorded_and_passed_on_unchanged(dsn, conn, exc, status):
    with pytest.raises(type(exc)) as caught, record_run(dsn, run_id="r1", task="t", max_attempts=3):
        raise exc
    assert caught.value is exc
    assert [(r["status"], r["error"]) for r in rows(conn)] == [(status, f"{type(exc).__name__}: {exc}")]


def test_skip(dsn, conn):
    with record_run(dsn, run_id="r1", task="t") as run:
        run.skip("nothing new")
    assert [(r["status"], r["error"]) for r in rows(conn)] == [("skipped", "nothing new")]


def test_failing_to_record_the_end_does_not_change_the_outcome(dsn, conn):
    conn.execute("ALTER TABLE meta.pipeline_runs RENAME COLUMN rows_in TO broken")
    try:
        with record_run(dsn, run_id="ok", task="t"):
            pass  # the work succeeded: no exception may come out of the block
        with pytest.raises(PermanentError, match="the real reason"), record_run(dsn, run_id="bad", task="t"):
            raise PermanentError("the real reason")
    finally:
        conn.execute("ALTER TABLE meta.pipeline_runs RENAME COLUMN broken TO rows_in")
    assert [r["status"] for r in rows(conn)] == ["running", "running"]


def test_no_table_means_no_work(dsn, conn):
    conn.execute("ALTER TABLE meta.pipeline_runs RENAME TO hidden")
    worked = False
    try:
        with pytest.raises(PermanentError, match="make up"), record_run(dsn, run_id="r1", task="t"):
            worked = True
    finally:
        conn.execute("ALTER TABLE meta.hidden RENAME TO pipeline_runs")
    assert not worked


# ---------------------------------------------------------------- the views: tell a story, read the row
def step(conn, task, status, at, *, run="run1", dag=DAG, attempt=1, day=YESTERDAY, minutes=1, error=None):
    """One attempt that started `at` minutes ago and took `minutes`."""
    conn.execute(
        """INSERT INTO meta.pipeline_runs (run_id, dag_id, task, attempt, day, symbol, status, started_at,
               finished_at, error)
           VALUES (%(run)s, %(dag)s, %(task)s, %(attempt)s, %(day)s, 'X', %(status)s,
                   now() - %(at)s * interval '1 minute',
                   CASE WHEN %(status)s <> 'running' THEN now() - (%(at)s - %(minutes)s) * interval '1 minute' END,
                   %(error)s)""",
        locals(),
    )


def gold(conn, at, day=YESTERDAY, status="built", serving="this build"):
    """The day was (re)built `at` minutes ago, and readers get `serving`: this build, an older one or None."""
    for table, out in (("fact_trade", 500), ("fact_market_minute", 60)):
        conn.execute(
            """INSERT INTO meta.gold_partitions
                   (table_name, day, symbol, status, built_at, run_id, staging_rows, staging_qty,
                    output_rows, unknown_instrument_rows, serving_built_at)
               SELECT %(table)s, %(day)s, 'X', %(status)s, t.built_at, 'run1', 500, 1, %(out)s, 0,
                      CASE %(serving)s WHEN 'this build' THEN t.built_at
                                       WHEN 'an older one' THEN t.built_at - interval '1 day' END
               FROM (SELECT now() - %(at)s * interval '1 minute' AS built_at) t
               ON CONFLICT (table_name, day, symbol)
               DO UPDATE SET built_at = EXCLUDED.built_at, status = EXCLUDED.status,
                             serving_built_at = EXCLUDED.serving_built_at""",
            {"table": table, "day": day, "status": status, "at": at, "out": out, "serving": serving},
        )


def verdicts(conn, at, *severity_status, day=YESTERDAY):
    """One gate evaluation `at` minutes ago."""
    for severity, status in severity_status:
        conn.execute(
            """INSERT INTO meta.check_results
                   (checked_at, run_id, day, symbol, check_name, severity, status, observed, expected)
               VALUES (date_trunc('minute', now()) - %s * interval '1 minute', 'run1', %s, 'X', 'c', %s, %s, '', '')""",
            (at, day, severity, status),
        )


PASSED = [("error", "PASS"), ("warn", "PASS")]


def screen(conn, day=YESTERDAY) -> dict:
    (row,) = conn.execute("SELECT * FROM meta.v_last_30_days WHERE day = %s", (day,)).fetchall()
    return row


def status(conn) -> tuple[str, str, str]:
    r = screen(conn)
    return r["build_status"], r["gate_result"], r["publish_status"]


def test_a_good_day(conn):
    step(conn, "ensure_staging", "retry", 40, attempt=1, error="TransientError: not yet")
    step(conn, "ensure_staging", "success", 30, attempt=2, minutes=2)
    step(conn, "build_gold_day", "success", 20, minutes=3)
    gold(conn, 19)
    step(conn, "quality_gate", "success", 10)
    verdicts(conn, 9, *PASSED)
    r = screen(conn)
    assert status(conn) == ("built", "PASS", "published")
    assert (r["staging_rows"], r["trade_rows"], r["minute_rows"]) == (500, 500, 60)
    assert r["work_time"] == timedelta(minutes=6)  # 2 + 3 + 1: the superseded attempt is not counted
    assert (r["attempts"], r["last_error"]) == (2, None)  # the retry succeeded, so it is no longer an error


def test_a_day_on_which_nothing_ran_is_shown_as_missing(conn):
    step(conn, "build_gold_day", "success", 20)  # yesterday ran; the day before did not
    assert screen(conn, YESTERDAY - timedelta(days=1))["build_status"] == "MISSING"


@pytest.mark.parametrize(
    "task_status, started, shown",
    [
        ("running", 5, "running: validate_staging"),
        ("running", 121, "lost: validate_staging"),  # nothing may run this long: it died without a word
        ("retry", 5, "retrying: validate_staging"),
        ("failed", 5, "failed: validate_staging"),
        ("success", 5, "incomplete"),  # it stopped between tasks; nothing was built
    ],
)
def test_a_day_that_was_not_built(conn, task_status, started, shown):
    step(conn, "validate_staging", task_status, started)
    assert status(conn) == (shown, "none", "not published")


@pytest.mark.parametrize(
    "found, shown",
    [
        (PASSED, "PASS"),
        ([("error", "PASS"), ("warn", "FAIL")], "WARN"),
        ([("error", "FAIL"), ("warn", "PASS")], "FAIL"),
        ([("error", "PASS"), ("warn", "ERROR")], "FAIL"),  # couldn't run = not tested
    ],
)
def test_gate_result(conn, found, shown):
    step(conn, "build_gold_day", "success", 20)
    gold(conn, 19)
    verdicts(conn, 10, *found)
    assert status(conn)[:2] == ("built", shown)


def test_a_pass_does_not_carry_over_to_a_later_build(conn):
    step(conn, "build_gold_day", "success", 60)
    gold(conn, 59)
    verdicts(conn, 50, *PASSED)
    assert screen(conn)["gate_result"] == "PASS"
    step(conn, "build-gold", "success", 20, run="cli", dag=None)
    gold(conn, 19)
    assert screen(conn)["gate_result"] == "stale"


def test_a_verdict_on_another_build_is_stale_whatever_its_time_says(conn):
    """built_at is when the build's transaction STARTED, so an old verdict can look newer than the build."""
    gold(conn, 20)
    verdicts(conn, 10, *PASSED)
    assert screen_any(conn)["gate_result"] == "PASS"
    conn.execute("UPDATE meta.check_results SET built_at = now() - interval '1 day'")
    assert screen_any(conn)["gate_result"] == "stale"


@pytest.mark.parametrize(
    "serving, shown",
    [("this build", "published"), ("an older one", "previous version"), (None, "not published")],
)
def test_publish_status_says_which_version_readers_get(conn, serving, shown):
    gold(conn, 20, serving=serving)
    assert screen_any(conn)["publish_status"] == shown


def screen_any(conn) -> dict:
    return conn.execute("SELECT * FROM meta.v_day_status").fetchone()


def test_only_the_newest_gate_evaluation_counts(conn):
    step(conn, "build_gold_day", "success", 60)
    gold(conn, 59)
    verdicts(conn, 50, ("error", "FAIL"))
    verdicts(conn, 10, *PASSED)
    assert screen(conn)["gate_result"] == "PASS"


def test_a_failed_rebuild_shows_as_failed_while_the_old_build_stays_live(conn):
    step(conn, "build_gold_day", "success", 60)
    gold(conn, 59)
    step(conn, "validate_staging", "failed", 20, run="run2", error="PermanentError: hole")
    r = screen(conn)
    assert status(conn)[0::2] == ("failed: validate_staging", "published")
    assert (r["last_run_id"], r["last_error"]) == ("run2", "validate_staging: PermanentError: hole")


def test_a_repair_that_has_no_row_for_the_day_still_clears_the_failure(conn):
    """`build-gold --start --end` is one row without a day; gold_partitions is what shows it worked."""
    step(conn, "build_gold_day", "failed", 60)
    gold(conn, 10)
    assert screen(conn)["build_status"] == "built"


def test_a_dirty_day(conn):
    step(conn, "build_gold_day", "success", 20)
    gold(conn, 19, status="dirty")
    assert screen(conn)["build_status"] == "dirty"


def test_run_problems_names_what_is_wrong_and_nothing_else(dsn, conn):
    step(conn, "fixed_by_retry", "retry", 50, attempt=1, error="TransientError: blip")
    step(conn, "fixed_by_retry", "success", 40, attempt=2)
    step(conn, "skipped_one", "skipped", 40, error="nothing new")
    step(conn, "refused", "failed", 30, error="PermanentError: hole")
    step(conn, "killed", "running", 20)
    step(conn, "refused", "failed", 10, dag="ingest_now", error="another DAG, same run_id")
    problems = run_problems(dsn, DAG, "run1")
    assert [str(p) for p in problems] == [
        "refused, attempt 1: PermanentError: hole",
        "killed, attempt 1: died without reporting an error (killed, out of memory, or container stopped)",
    ]
    assert (problems[0].day, problems[0].symbol) == (YESTERDAY, "X")


def test_run_problems_without_a_database():
    with pytest.raises(TransientError, match="cannot read meta.pipeline_runs"):
        run_problems("host=127.0.0.1 port=1 dbname=x user=x", DAG, "run1")


def test_two_dags_with_the_same_run_id_are_not_mixed(conn):
    """At 00:00 UTC ingest_now and build_gold_daily both get run_id scheduled__<date>T00:00:00+00:00."""
    step(conn, "other_task", "success", 30, dag="ingest_now", minutes=10)
    step(conn, "build_gold_day", "success", 20, minutes=3)
    gold(conn, 19)
    assert screen(conn)["work_time"] == timedelta(minutes=3)


@pytest.mark.parametrize("zone", ["UTC", "Asia/Kuala_Lumpur", "Pacific/Kiritimati", "America/Los_Angeles"])
def test_the_last_30_complete_utc_days_in_any_session_time_zone(conn, zone):
    step(conn, "build_gold_day", "success", 20)
    conn.execute("SELECT set_config('TimeZone', %s, false)", (zone,))
    days = [r["day"] for r in conn.execute("SELECT day FROM meta.v_last_30_days")]
    assert days == [YESTERDAY - timedelta(days=n) for n in range(30)]


def test_v_day_status_covers_days_older_than_30(conn):
    old = date(2024, 12, 31)
    gold(conn, 5, day=old)
    (r,) = conn.execute("SELECT * FROM meta.v_day_status WHERE day = %s", (old,)).fetchall()
    assert (r["build_status"], r["gate_result"]) == ("built", "none")
