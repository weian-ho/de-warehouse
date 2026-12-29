"""T084: running a day again changes nothing, whatever happened to it before.

    1. run a day twice           -> the same content, from a build that really ran
    2. the inputs changed        -> after a rebuild, the same content as if they had always been right
    3. the build dies part-way   -> the previous version is untouched, and the next build works

"Content" is every column of every row, not a count and a sum. Only load_run_id is left out: it says WHICH
build wrote the row, so it is supposed to change.

Needs Postgres (make up); SKIPPED, not failed, without it. No network, no Airflow.
"""

from datetime import date, timedelta
from pathlib import Path

import psycopg
import pytest
from psycopg.conninfo import make_conninfo

from warehouse import gold
from warehouse.config import get_settings
from warehouse.validate import blocking, publish_day, run_quality_gate

ROOT = Path(__file__).resolve().parents[1]
TEST_DB = "warehouse_idempotency_test"  # its own database: never the real one, never another module's
SYMBOL = "BTCUSDT"
D = date(2024, 12, 10)
DAYS = [D - timedelta(days=1), D, D + timedelta(days=1)]  # neighbours: a build of D must not touch them
PER_DAY = 300
LAST_OF_D = 1000 + PER_DAY - 1  # the days' ids start at 0, 1000 and 2000, gapless inside each day
MID_OF_D = 1000 + PER_DAY // 2


@pytest.fixture(scope="module")
def dsn():
    assert TEST_DB.endswith("_test")  # safety: this fixture DROPs the database it names
    try:
        base = get_settings().dsn.get_secret_value()
    except Exception as exc:  # no .env
        pytest.skip(f"no database settings ({type(exc).__name__}) - copy .env.example to .env")
    admin = make_conninfo(base, dbname="postgres")
    try:
        with psycopg.connect(admin, autocommit=True, connect_timeout=3) as c:
            c.execute(f"DROP DATABASE IF EXISTS {TEST_DB} WITH (FORCE)")
            c.execute(f"CREATE DATABASE {TEST_DB}")
    except psycopg.OperationalError as exc:
        pytest.skip(f"Postgres not reachable ({str(exc).splitlines()[0]}) - is Docker up? run: make up")
    test_dsn = make_conninfo(base, dbname=TEST_DB)
    with psycopg.connect(test_dsn, autocommit=True) as c:
        c.execute("SET client_min_messages = warning")
        for folder in ("ddl", "gold"):
            for f in sorted((ROOT / "sql" / folder).glob("*.sql")):
                c.execute(f.read_text(encoding="utf-8"))
    yield test_dsn
    with psycopg.connect(admin, autocommit=True) as c:
        c.execute(f"DROP DATABASE IF EXISTS {TEST_DB} WITH (FORCE)")


@pytest.fixture
def conn(dsn):
    """Three complete days in staging, all built, checked and published by the run 'first'."""
    with psycopg.connect(dsn, autocommit=True) as c:
        c.execute(
            "TRUNCATE raw.binance_agg_trades, quarantine.trade_rejects, meta.gold_partitions, meta.check_results, "
            "gold.fact_trade, gold.fact_market_minute, gold.fact_trade_previous, gold.fact_market_minute_previous"
        )
        c.execute(
            """INSERT INTO raw.binance_agg_trades (symbol, agg_trade_id, price, qty, first_trade_id,
                   last_trade_id, ts_us, is_buyer_maker, is_best_match, source)
               SELECT %s, d * 1000 + n, 97000 + n %% 50, 0.001 * (1 + n %% 7), n * 3, n * 3 + n %% 3,
                      %s + d * 86400000000 + n * (86400000000 / %s), n %% 2 = 0, true, 'binance_bulk'
               FROM generate_series(0, 2) AS d, generate_series(0, %s - 1) AS n""",
            (SYMBOL, gold.day_window(DAYS[0])["lo_us"], PER_DAY, PER_DAY),
        )
        for day in DAYS:
            run_day(dsn, "first", day)
        yield c


def run_day(dsn: str, run_id: str, day: date = D) -> None:
    """What the DAG does with a day once it is in staging: build, gate, publish."""
    gold.run_build_gold(dsn, day, day, SYMBOL, run_id)
    assert not blocking(run_quality_gate(dsn, SYMBOL, day, run_id))
    publish_day(dsn, SYMBOL, day)


TABLES = {  # what is compared -> its time column
    "gold.fact_trade": "trade_time",
    "gold.fact_market_minute": "minute_utc",
    "mart.v_fact_trade": "trade_time",
    "mart.v_market_minute": "minute_utc",
    "gold.fact_trade_previous": "trade_time",
    "gold.fact_market_minute_previous": "minute_utc",
}


def content(conn, lineage: bool = False) -> dict[str, list[str]]:
    """Every row of every table, as text, for all three days. lineage=True keeps load_run_id."""
    drop = "" if lineage else " - 'load_run_id'"
    return {
        table: [r[0] for r in conn.execute(f"SELECT (to_jsonb(t){drop})::text FROM {table} t ORDER BY 1")]
        for table in TABLES
    }


def built_by(conn, day: date) -> set[tuple]:
    """Which run wrote each row readers get for `day`."""
    w = gold.day_window(day)
    return {
        (table, run_id)
        for table, col in TABLES.items()
        for (run_id,) in conn.execute(
            f"SELECT DISTINCT load_run_id FROM {table} WHERE {col} >= %s AND {col} < %s",
            (w["day_start"], w["day_end"]),
        )
    }


SERVED = [t for t in TABLES if not t.endswith("_previous")]


# ---- 1. twice = once ------------------------------------------------------------------------------
def test_running_a_day_twice_changes_nothing(dsn, conn):
    once = content(conn)
    assert len(once["mart.v_fact_trade"]) == len(DAYS) * PER_DAY  # the comparison isn't empty = empty
    run_day(dsn, "second")
    assert content(conn) == once
    # ... and the second run did the work. Skipping a day that exists would also "change nothing".
    assert built_by(conn, D) == {(t, "second") for t in SERVED}
    assert built_by(conn, DAYS[0]) == built_by(conn, DAYS[2]) == {(t, "first") for t in SERVED}


# ---- 2. the result depends on the inputs, not on the history ---------------------------------------
INPUT_CHANGES = {
    "a late trade": (  # the day was built before its last trade had arrived
        f"DELETE FROM raw.binance_agg_trades WHERE agg_trade_id = {LAST_OF_D}",
        "1 trade(s) arrived after the build",
    ),
    "a corrected price": (
        f"UPDATE raw.binance_agg_trades SET price = price - 1 WHERE agg_trade_id = {MID_OF_D}",
        "same trades, corrected values",
    ),
    "a trade that should not be there": (  # an extra last trade, removed from staging later
        f"""INSERT INTO raw.binance_agg_trades
            SELECT symbol, {LAST_OF_D + 1}, price, qty, first_trade_id, last_trade_id, ts_us + 1, is_buyer_maker,
                   is_best_match, source, bronze_page_id, loaded_at
            FROM raw.binance_agg_trades WHERE agg_trade_id = {LAST_OF_D}""",
        "1 trade(s) are gone from staging",
    ),
}


@pytest.mark.parametrize("change", INPUT_CHANGES)
def test_a_rebuild_gives_what_correct_inputs_would_have_given(dsn, conn, change):
    should_be = content(conn)  # built from the correct inputs
    break_it, reason = INPUT_CHANGES[change]

    # put staging in the wrong state, build that, then correct staging
    conn.execute("CREATE TEMP TABLE correct AS SELECT * FROM raw.binance_agg_trades")
    conn.execute(break_it)
    gold.run_build_gold(dsn, D, D, SYMBOL, "wrong")
    assert content(conn) != should_be
    conn.execute("TRUNCATE raw.binance_agg_trades")
    conn.execute("INSERT INTO raw.binance_agg_trades SELECT * FROM correct")

    (dirty,) = gold.find_dirty_days(dsn, SYMBOL)[1]  # exactly one day
    assert (dirty.day, dirty.reasons) == (D, [reason])
    run_day(dsn, "repaired")
    assert content(conn) == should_be
    assert gold.find_dirty_days(dsn, SYMBOL)[1] == []


# ---- 3. a build that dies --------------------------------------------------------------------------
@pytest.mark.parametrize("dies_after", ["fact_trade", "fact_market_minute"])
def test_a_build_that_dies_leaves_the_previous_version(dsn, conn, monkeypatch, dies_after):
    # different inputs, so that anything the dead build left behind would show
    conn.execute(f"UPDATE raw.binance_agg_trades SET price = 50000 WHERE agg_trade_id = {MID_OF_D}")
    state = "SELECT to_jsonb(p)::text FROM meta.gold_partitions p ORDER BY 1"
    before = content(conn, lineage=True), conn.execute(state).fetchall()

    real = gold._run_model
    ran = []

    def run_model_then_die(cur, model, params):
        done = real(cur, model, params)  # the old rows ARE deleted and the new ones written ...
        ran.append(model)
        if model == dies_after:
            raise RuntimeError("killed")  # ... and then the build stops
        return done

    with monkeypatch.context() as m:
        m.setattr(gold, "_run_model", run_model_then_die)
        with pytest.raises(RuntimeError, match="killed"):
            gold.run_build_gold(dsn, D, D, SYMBOL, "dead")
    assert ran[-1] == dies_after
    assert (content(conn, lineage=True), conn.execute(state).fetchall()) == before

    run_day(dsn, "next")  # nothing is left locked or half-done
    assert built_by(conn, D) == {(t, "next") for t in SERVED}
