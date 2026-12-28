"""Is one UTC day right? T073: day completeness checks and the daily-file download. T077: the quality gate.
T082: days whose inputs changed after they were built. T083: silver, and publishing to mart.

No network, no Airflow. The last section runs quality/checks.yml on a real, throwaway Postgres
database and is SKIPPED (not failed) if Postgres can't be reached.
"""

import hashlib
import json
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import psycopg
import pytest
import responses
from psycopg.conninfo import make_conninfo

from warehouse.bulk import bulk_url, download_day, missing_file_error
from warehouse.config import get_settings
from warehouse.errors import PermanentError, TransientError
from warehouse.extract import EXCHANGE_INFO_PATH
from warehouse.gold import (
    PublishedDay,
    day_window,
    find_dirty_days,
    format_dirty_days,
    mark_day,
    run_build_gold,
)
from warehouse.scd2 import run_scd2
from warehouse.validate import (
    ERROR,
    FAIL,
    PASS,
    CheckResult,
    CheckSpec,
    DayEvidence,
    blocking,
    check_day,
    day_proven_by_staging,
    decide_check,
    format_alert,
    load_checks,
    publish_day,
    run_quality_gate,
    run_verdicts,
)

D = date(2024, 12, 10)
ROOT = Path(__file__).resolve().parents[1]


LO = 1_733_788_800_000_000  # 2024-12-10 00:00 UTC in µs
HI = LO + 86_400_000_000
NEAR_PREV, NEAR_NEXT = LO - 1_000_000, HI + 1_000_000  # 1 s before / after the day: adjacent days
FAR_PREV, FAR_NEXT = LO - 30 * 86_400_000_000, HI + 30 * 86_400_000_000  # 30 days away


def ev(rows, min_id, max_id, prev_id, next_id, prev_ts=NEAR_PREV, next_ts=NEAR_NEXT) -> DayEvidence:
    return DayEvidence(D, rows, min_id, max_id, prev_id, next_id, prev_ts, next_ts)


# ---- check_day: is the day correct? (validate_staging) ------------------------------------------
@pytest.mark.parametrize(
    "evidence, expected",
    [
        (ev(100, 1000, 1099, 999, 1100), [PASS, PASS, PASS]),  # complete, both edges join
        (ev(99, 1000, 1099, 999, 1100), [FAIL, PASS, PASS]),  # hole inside
        (ev(100, 1001, 1100, 999, 1101), [PASS, FAIL, PASS]),  # first trade of the day missing (T067)
        (ev(100, 1000, 1099, 999, 1101), [PASS, PASS, FAIL]),  # last trade of the day missing
        (ev(100, 1000, 1099, None, None), [PASS, PASS, PASS]),  # no neighbours: edges not checkable
        (ev(0, None, None, 999, 1000), [FAIL, FAIL, FAIL]),  # no trades at all
        # neighbours weeks away: the missing ids are a coverage gap OUTSIDE the day, not checkable
        (ev(100, 1000, 1099, 500, 1100, prev_ts=FAR_PREV), [PASS, PASS, PASS]),  # the 2026-12-18 case
        (ev(100, 1000, 1099, 999, 5000, next_ts=FAR_NEXT), [PASS, PASS, PASS]),
        # ... but a gap to a neighbour on the ADJACENT day is still caught
        (ev(100, 1000, 1099, 500, 1100, prev_ts=NEAR_PREV), [PASS, FAIL, PASS]),
    ],
)
def test_check_day(evidence, expected):
    assert [r.status for r in check_day("BTCUSDT/2024-12-10", evidence)] == expected


# ---- day_proven_by_staging: has the REST tail passed through the whole day? (ensure_staging) -------
@pytest.mark.parametrize(
    "evidence, proven",
    [
        (ev(100, 1000, 1099, 999, 1100), True),
        (ev(100, 1000, 1099, None, 1100), False),  # nothing before: the tail may have started mid-day
        (ev(100, 1001, 1100, 999, 1101), False),  # a neighbour exists but doesn't join (first trade missing)
        (ev(100, 1000, 1099, 999, 1101), False),  # ... or the last trade is missing
        (ev(100, 1000, 1099, 500, 1100, prev_ts=FAR_PREV), False),  # far neighbour: not proven, load the file
        (ev(100, 1000, 1099, 999, None), False),  # nothing after: the day may not be over in staging
        (ev(99, 1000, 1099, 999, 1100), False),
        (ev(0, None, None, 999, 1000), False),
    ],
)
def test_day_proven_by_staging(evidence, proven):
    assert day_proven_by_staging(evidence) is proven


# ---- a missing daily file: late or never? ------------------------------------------------------
def test_missing_file_is_transient_while_it_may_still_be_published():
    now = datetime(2024, 12, 11, 3, 0, tzinfo=UTC)  # D + 1 day + 3 h
    assert isinstance(missing_file_error("BTCUSDT", D, now), TransientError)


def test_missing_file_is_permanent_once_overdue():
    now = datetime(2024, 12, 13, 0, 0, tzinfo=UTC)  # D + 1 day + 48 h: due
    assert isinstance(missing_file_error("BTCUSDT", D, now), PermanentError)


# ---- download_day ---------------------------------------------------------------------------
BASE = "https://bulk.example"
URL = bulk_url(BASE, "BTCUSDT", D)
ZIP = b"PK fake zip bytes"
RECENT = datetime(2024, 12, 11, 3, 0, tzinfo=UTC)
OLD = datetime(2025, 6, 1, tzinfo=UTC)


def checksum(body: bytes = ZIP) -> str:
    return f"{hashlib.sha256(body).hexdigest()}  BTCUSDT-aggTrades-2024-12-10.zip\n"


@responses.activate
def test_download_verifies_checksum_and_keeps_bronze_copy(tmp_path):
    responses.get(URL + ".CHECKSUM", body=checksum())
    responses.get(URL, body=ZIP)
    path = download_day(BASE, "BTCUSDT", D, tmp_path, now=RECENT)
    assert path.read_bytes() == ZIP
    assert path.with_name(path.name + ".CHECKSUM").is_file()
    assert sorted(p.name for p in tmp_path.iterdir()) == [path.name, path.name + ".CHECKSUM"]  # no .part left


@responses.activate
def test_corrupted_download_never_appears_under_its_real_name(tmp_path):
    responses.get(URL + ".CHECKSUM", body=checksum(b"something else"))
    responses.get(URL, body=ZIP)
    with pytest.raises(TransientError, match="sha256 mismatch"):
        download_day(BASE, "BTCUSDT", D, tmp_path, now=RECENT)
    assert list(tmp_path.iterdir()) == []  # neither the zip nor the .part: backfill can trust is_file()


@pytest.mark.parametrize("status", [403, 404])
@pytest.mark.parametrize("now, error", [(RECENT, TransientError), (OLD, PermanentError)])
@responses.activate
def test_missing_file_classified_by_age(tmp_path, status, now, error):
    responses.get(URL + ".CHECKSUM", status=status)
    with pytest.raises(error):
        download_day(BASE, "BTCUSDT", D, tmp_path, now=now)


@responses.activate
def test_server_error_is_transient(tmp_path):
    responses.get(URL + ".CHECKSUM", status=503)
    with pytest.raises(TransientError):
        download_day(BASE, "BTCUSDT", D, tmp_path, now=OLD)


@responses.activate
def test_already_downloaded_file_is_reused_without_network(tmp_path):
    (tmp_path / "BTCUSDT-aggTrades-2024-12-10.zip").write_bytes(ZIP)
    path = download_day(BASE, "BTCUSDT", D, tmp_path, now=RECENT)  # no responses registered: any call fails
    assert path.read_bytes() == ZIP


# ==== T077: the quality gate =====================================================================
# ---- decide_check and blocking: pure ------------------------------------------------------------
@pytest.mark.parametrize(
    "rows, status",
    [
        ([(5, 5, True)], PASS),
        ([(4, 5, False)], FAIL),
        ([(None, None, None)], FAIL),  # NULL = NULL is NULL: nothing to compare is not a pass
        ([], ERROR),
        ([(5, 5, True), (6, 6, True)], ERROR),
        ([(5, True)], ERROR),
        ([(5, 5, "yes")], ERROR),  # truthy is not true
    ],
)
def test_only_a_real_true_passes(rows, status):
    assert decide_check(CheckSpec("c", "error", "-"), "BTCUSDT/2024-12-10", rows).status == status


@pytest.mark.parametrize(
    "status, severity, blocks",
    [
        (PASS, "error", False),
        (FAIL, "error", True),
        (FAIL, "warn", False),
        (ERROR, "warn", True),  # it could not run: the data was not tested
    ],
)
def test_what_blocks(status, severity, blocks):
    assert bool(blocking([CheckResult("c", "t", status, "o", "e", severity)])) is blocks


# ---- the alert (T081) ----------------------------------------------------------------------------
def test_alert_names_check_severity_expected_observed_and_next_step():
    failed = CheckResult("staging_ids_gapless", "t", FAIL, "199", "200", "error")
    broken = CheckResult("unknown_instrument_pct", "t", ERROR, "no such column", "a query that runs", "warn")
    assert format_alert([failed, broken]).splitlines() == [
        "check: staging_ids_gapless (error)",
        "expected 200 · observed 199",
        "next: docs/runbook.md#staging_ids_gapless",
        "check: unknown_instrument_pct (warn, could not run)",
        "expected a query that runs · observed no such column",
        "next: docs/runbook.md#unknown_instrument_pct",
    ]


def test_every_next_step_exists_in_the_runbook():
    headings = {
        line[3:].strip()
        for line in (ROOT / "docs" / "runbook.md").read_text(encoding="utf-8").splitlines()
        if line.startswith("## ")
    }
    missing = {s.name for s in load_checks()} | {"A task failed"}
    assert missing - headings == set()


# ---- load_checks: a mistake in the file stops the gate ----------------------------------------------
OK_CHECK = "{name: a, severity: error, sql: SELECT 1}"


@pytest.mark.parametrize(
    "text, message",
    [
        ("", "no checks defined"),
        ("checks: []", "no checks defined"),
        ("checks: [{name: a, severity: eror, sql: SELECT 1}]", "'eror' is not"),
        ("checks: [{name: a, severity: error}]", "'sql' is missing"),
        ("checks: [{name: a, severity: error, sql: SELECT 1, treshold: 5}]", "treshold"),
        ("checks: [{name: a, severity: error, sql: SELECT 1, params: {day: 5}}]", "redefine"),
        (f"checks: [{OK_CHECK}, {OK_CHECK}]", "duplicate name"),
        ("checks: [", "cannot read"),
    ],
)
def test_bad_check_file_is_refused(tmp_path, text, message):
    path = tmp_path / "checks.yml"
    path.write_text(text, encoding="utf-8")
    with pytest.raises(PermanentError, match=message):
        load_checks(path)


# ---- the shipped checks on a real database: every check must be able to FAIL ---------------------------
GATE_DB = "warehouse_gate_test"  # its own database: never the real one, never another test module's
PER_DAY = 200
FIRST_DAY = D - timedelta(days=3)  # 3 earlier days: enough history for trades_vs_recent_days


@pytest.fixture(scope="module")
def gate_dsn():
    assert GATE_DB.endswith("_test")  # safety: this fixture DROPs the database it names
    try:
        base = get_settings().dsn.get_secret_value()
    except Exception as exc:  # no .env, e.g. in CI
        pytest.skip(f"no database settings ({type(exc).__name__}) - copy .env.example to .env")
    admin = make_conninfo(base, dbname="postgres")
    try:
        with psycopg.connect(admin, autocommit=True, connect_timeout=3) as conn:
            conn.execute(f"DROP DATABASE IF EXISTS {GATE_DB} WITH (FORCE)")
            conn.execute(f"CREATE DATABASE {GATE_DB}")
    except psycopg.OperationalError as exc:
        pytest.skip(f"Postgres not reachable ({str(exc).splitlines()[0]}) - is Docker up? run: make up")
    dsn = make_conninfo(base, dbname=GATE_DB)
    snapshot = {
        "symbols": [
            {
                "symbol": "BTCUSDT",
                "status": "TRADING",
                "baseAsset": "BTC",
                "quoteAsset": "USDT",
                "filters": [
                    {"filterType": "PRICE_FILTER", "tickSize": "0.01"},
                    {"filterType": "LOT_SIZE", "stepSize": "0.00001"},
                    {"filterType": "NOTIONAL", "minNotional": "5"},
                ],
            }
        ]
    }
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute("SET client_min_messages = warning")
        for folder in ("ddl", "gold"):
            for f in sorted((ROOT / "sql" / folder).glob("*.sql")):
                conn.execute(f.read_text(encoding="utf-8"))
        conn.execute(
            "INSERT INTO bronze.api_pages (endpoint, params, fetched_at, run_id, body) "
            "VALUES (%s, '{\"symbol\": \"BTCUSDT\"}', now(), 'test', %s)",
            (EXCHANGE_INFO_PATH, json.dumps(snapshot)),
        )
    run_scd2(dsn)
    yield dsn
    with psycopg.connect(admin, autocommit=True) as conn:
        conn.execute(f"DROP DATABASE IF EXISTS {GATE_DB} WITH (FORCE)")


@pytest.fixture
def built(gate_dsn):
    """Four clean, built days, D last. Each test then breaks something on D."""
    with psycopg.connect(gate_dsn, autocommit=True) as conn:
        conn.execute("TRUNCATE raw.binance_agg_trades, meta.gold_partitions, meta.check_results")
        conn.execute(
            "TRUNCATE gold.fact_trade, gold.fact_market_minute, gold.fact_trade_previous, "
            "gold.fact_market_minute_previous, quarantine.trade_rejects"
        )
        conn.execute(
            """INSERT INTO raw.binance_agg_trades (symbol, agg_trade_id, price, qty, first_trade_id,
                   last_trade_id, ts_us, is_buyer_maker, is_best_match, source)
               SELECT 'BTCUSDT', i, 97000, 0.01, i * 2, i * 2 + 1, %s + i * (86400000000 / %s), true, true,
                      'binance_bulk'
               FROM generate_series(0, 4 * %s - 1) AS i""",
            (day_window(FIRST_DAY)["lo_us"], PER_DAY, PER_DAY),
        )
        run_build_gold(gate_dsn, FIRST_DAY, D, "BTCUSDT", "build")
        yield conn


MID = 3 * PER_DAY + 100  # a trade in the middle of D
ON_D = "trade_time >= '2024-12-10 00:00+00' AND trade_time < '2024-12-11 00:00+00'"
ONE_MINUTE = "minute_utc = (SELECT max(minute_utc) FROM gold.fact_market_minute)"
RECONCILE = {"volume_equals_staging_qty", "rows_equal_staging_rows", "trade_count_equals_staging_fills"}

# what is broken -> SQL that breaks it, the checks that must notice (and no others), does it block?
BREAKS = {
    "one minute's volume off by 1e-8": (
        f"UPDATE gold.fact_market_minute SET volume = volume + 0.00000001 WHERE {ONE_MINUTE}",
        {"volume_equals_staging_qty"},
        True,
    ),
    "one trade missing from fact_trade": (
        f"DELETE FROM gold.fact_trade WHERE agg_trade_id = {MID}",
        {"rows_equal_staging_rows"},
        True,
    ),
    "one minute's fill count off by 1": (
        f"UPDATE gold.fact_market_minute SET trade_count = trade_count + 1 WHERE {ONE_MINUTE}",
        {"trade_count_equals_staging_fills"},
        True,
    ),
    "a trade reached staging after the build": (
        f"""INSERT INTO raw.binance_agg_trades (symbol, agg_trade_id, price, qty, first_trade_id,
                last_trade_id, ts_us, is_buyer_maker, is_best_match, source)
            SELECT symbol, {4 * PER_DAY}, price, qty, first_trade_id + 2, last_trade_id + 2, ts_us + 1,
                   is_buyer_maker, is_best_match, 'binance_rest'
            FROM raw.binance_agg_trades WHERE agg_trade_id = {4 * PER_DAY - 1}""",
        RECONCILE,
        True,
    ),
    "a hole inside the day in staging": (
        f"DELETE FROM raw.binance_agg_trades WHERE agg_trade_id = {MID}",
        RECONCILE | {"staging_ids_gapless"},
        True,
    ),
    "one trade on the unknown instrument": (
        f"UPDATE gold.fact_trade SET instrument_key = -1 WHERE agg_trade_id = {MID}",
        {"unknown_instrument_pct"},
        False,
    ),
    "a day with a tenth of the usual trades": (
        "UPDATE meta.gold_partitions SET output_rows = output_rows * 10 WHERE day < '2024-12-10'",
        {"trades_vs_recent_days"},
        False,
    ),
}


def gate(dsn: str, **kw) -> list[CheckResult]:
    return run_quality_gate(dsn, "BTCUSDT", D, "gate", **kw)


def not_passed(results: list[CheckResult]) -> set[str]:
    return {r.check for r in results if r.status != PASS}


def test_clean_day_passes_every_check(gate_dsn, built):
    assert not_passed(gate(gate_dsn)) == set()


@pytest.mark.parametrize("name", BREAKS)
def test_each_break_is_seen_by_the_right_checks(gate_dsn, built, name):
    sql, expected, blocks = BREAKS[name]
    assert built.execute(sql).rowcount > 0  # the break really happened
    results = gate(gate_dsn)
    assert not_passed(results) == expected
    assert bool(blocking(results)) is blocks


def test_duplicate_rows_are_seen_once_the_primary_key_is_gone(gate_dsn, built):
    built.execute("ALTER TABLE gold.fact_trade DROP CONSTRAINT fact_trade_pk")
    try:
        built.execute(
            f"""INSERT INTO gold.fact_trade (venue_key, symbol, agg_trade_id, instrument_key, trade_time, price,
                    qty, first_trade_id, last_trade_id, is_buyer_maker, is_best_match, source, load_run_id)
                SELECT venue_key, symbol, agg_trade_id, instrument_key, trade_time, price, qty, first_trade_id,
                       last_trade_id, is_buyer_maker, is_best_match, source, 'dup'
                FROM gold.fact_trade WHERE agg_trade_id = {MID} AND {ON_D}"""
        )
        assert not_passed(gate(gate_dsn)) == {"no_duplicate_grain_keys", "rows_equal_staging_rows"}
    finally:
        built.execute("TRUNCATE gold.fact_trade")
        built.execute(
            "ALTER TABLE gold.fact_trade ADD CONSTRAINT fact_trade_pk PRIMARY KEY (venue_key, symbol, agg_trade_id)"
        )


def test_impossible_trades_stay_out_of_gold_are_accounted_for_and_block(gate_dsn, built):
    """T080. Three bad rows in staging, one of them bad in both ways."""
    good = built.execute("SELECT * FROM raw.binance_agg_trades WHERE agg_trade_id = %s", (MID,)).fetchone()
    for offset, change in enumerate(("price = -5", "qty = 0", "price = 0, qty = 0")):
        built.execute(f"UPDATE raw.binance_agg_trades SET {change} WHERE agg_trade_id = {MID + offset}")
    (result,) = run_build_gold(gate_dsn, D, D, "BTCUSDT", "bad")

    assert (result.trades, result.rejects) == (PER_DAY - 3, 3)
    assert built.execute("SELECT min(price) > 0 AND min(qty) > 0 FROM gold.fact_trade").fetchone() == (True,)
    rejects = built.execute(
        "SELECT agg_trade_id, reason_code, run_id FROM quarantine.trade_rejects ORDER BY 1"
    ).fetchall()
    assert rejects == [
        (MID, "NON_POSITIVE_PRICE", "bad"),
        (MID + 1, "NON_POSITIVE_QTY", "bad"),
        (MID + 2, "NON_POSITIVE_PRICE", "bad"),
    ]
    results = gate(gate_dsn)  # the books still balance: only the reject itself is reported
    assert [r.check for r in blocking(results)] == ["quarantined_trades"] and not_passed(results) == {
        "quarantined_trades"
    }

    # repaired at the source and rebuilt: nothing left over
    built.execute(
        "UPDATE raw.binance_agg_trades SET price = %s, qty = %s WHERE agg_trade_id BETWEEN %s AND %s",
        (good[2], good[3], MID, MID + 2),
    )
    run_build_gold(gate_dsn, D, D, "BTCUSDT", "repaired")
    assert built.execute("SELECT count(*) FROM quarantine.trade_rejects").fetchone() == (0,)
    assert not_passed(gate(gate_dsn)) == set()


def test_every_shipped_check_has_a_break_that_trips_it():
    """Add a check to checks.yml without proving it can fail, and this test fails."""
    proven = {"no_duplicate_grain_keys", "quarantined_trades"}.union(
        *(expected for _, expected, _ in BREAKS.values())
    )
    assert {s.name for s in load_checks()} == proven


def test_a_day_that_was_never_built_is_blocked(gate_dsn, built):
    results = run_quality_gate(gate_dsn, "BTCUSDT", D + timedelta(days=30), "gate")
    assert blocking(results)


def test_a_broken_query_blocks_and_the_other_checks_still_run(gate_dsn, built, tmp_path):
    path = tmp_path / "checks.yml"
    path.write_text(
        """checks:
  - {name: typo, severity: warn, sql: SELECT nope FROM gold.fact_trade}
  - {name: writes, severity: warn, sql: "DELETE FROM gold.fact_trade RETURNING 1, 1, true"}
  - {name: fine, severity: error, sql: "SELECT 1, 1, true"}
""",
        encoding="utf-8",
    )
    results = gate(gate_dsn, checks_file=path)
    assert [r.status for r in results] == [ERROR, ERROR, PASS]
    assert [r.check for r in blocking(results)] == ["typo", "writes"]
    assert built.execute("SELECT count(*) FROM gold.fact_trade").fetchone()[0] == 4 * PER_DAY


def test_every_verdict_is_kept_across_a_rerun_with_the_same_run_id(gate_dsn, built):
    built.execute(BREAKS["one trade missing from fact_trade"][0])
    gate(gate_dsn)
    run_build_gold(gate_dsn, D, D, "BTCUSDT", "repair")
    gate(gate_dsn)
    history = built.execute(
        "SELECT status FROM meta.check_results WHERE check_name = 'rows_equal_staging_rows' ORDER BY id"
    ).fetchall()
    assert history == [(FAIL,), (PASS,)]


def test_run_verdicts_are_the_newest_evaluation_after_the_gate_started(gate_dsn, built):
    now = "SELECT clock_timestamp()"
    first_start = built.execute(now).fetchone()[0]
    built.execute(BREAKS["one trade missing from fact_trade"][0])
    gate(gate_dsn)
    assert [r.check for r in blocking(run_verdicts(gate_dsn, "gate", first_start))] == [
        "rows_equal_staging_rows"
    ]
    second_start = built.execute(now).fetchone()[0]  # cleared, but it broke before judging anything
    assert run_verdicts(gate_dsn, "gate", second_start) == []
    run_build_gold(gate_dsn, D, D, "BTCUSDT", "repair")
    gate(gate_dsn)
    assert blocking(run_verdicts(gate_dsn, "gate", first_start)) == []


# ==== T082: dirty days ============================================================================
def dirty(dsn: str, **kw) -> dict[date, list[str]]:
    return {d.day: d.reasons for d in find_dirty_days(dsn, **kw)[1]}


def statuses(conn) -> set[tuple]:
    return set(conn.execute("SELECT table_name, status FROM meta.gold_partitions WHERE day = %s", (D,)))


CLEAN = {("fact_trade", "built"), ("fact_market_minute", "built")}
MARKED = {("fact_trade", "dirty"), ("fact_market_minute", "dirty")}


def test_untouched_days_are_clean(gate_dsn, built):
    assert find_dirty_days(gate_dsn) == (4, [])


@pytest.mark.parametrize(
    "change, reason",
    [
        (BREAKS["a trade reached staging after the build"][0], "1 trade(s) arrived after the build"),
        (
            f"DELETE FROM raw.binance_agg_trades WHERE agg_trade_id = {4 * PER_DAY - 1}",
            "1 trade(s) are gone from staging",
        ),
        (
            f"UPDATE raw.binance_agg_trades SET price = 96000 WHERE agg_trade_id = {MID}",
            "same trades, corrected values",
        ),
        (
            f"UPDATE raw.binance_agg_trades SET qty = 0.02 WHERE agg_trade_id = {MID}",
            "same trades, corrected values",
        ),
        # the day was built before any snapshot had been loaded
        (
            "UPDATE meta.gold_partitions SET snapshot_page_id = NULL WHERE day = '2024-12-10'",
            "a newer instrument version covers this day",
        ),
    ],
)
def test_a_changed_input_is_found_marked_and_cured_by_a_rebuild(gate_dsn, built, change, reason):
    assert built.execute(change).rowcount > 0
    assert dirty(gate_dsn) == {D: [reason]}  # that day, that reason, and no other day
    assert statuses(built) == MARKED
    run_build_gold(gate_dsn, D, D, "BTCUSDT", "rebuild")
    assert statuses(built) == CLEAN
    assert dirty(gate_dsn) == {}


def test_a_late_trade_is_found_even_if_its_loaded_at_is_older_than_the_build(gate_dsn, built):
    """The T064 blind spot: loaded_at says 'before the build', yet the build never saw the row."""
    built.execute(BREAKS["a trade reached staging after the build"][0])
    built.execute("UPDATE raw.binance_agg_trades SET loaded_at = '2020-01-01'")
    assert list(dirty(gate_dsn)) == [D]


def test_a_version_that_starts_after_the_day_does_not_make_it_dirty(gate_dsn, built):
    built.execute("UPDATE meta.gold_partitions SET snapshot_page_id = NULL")
    built.execute(
        "UPDATE gold.dim_instrument SET valid_from = '2024-12-10 00:00+00' WHERE symbol = 'BTCUSDT'"
    )
    try:
        assert list(dirty(gate_dsn)) == [D]  # the three days before it keep -1: a rebuild would not help
    finally:
        built.execute("UPDATE gold.dim_instrument SET valid_from = '-infinity' WHERE symbol = 'BTCUSDT'")


def test_days_built_before_t082_are_compared_on_what_they_recorded(gate_dsn, built):
    built.execute("UPDATE meta.gold_partitions SET staging_quote = NULL")
    assert dirty(gate_dsn) == {}
    built.execute(BREAKS["a trade reached staging after the build"][0])
    assert list(dirty(gate_dsn)) == [D]


def test_a_mark_is_removed_when_staging_is_back_to_what_the_build_used(gate_dsn, built):
    built.execute(f"UPDATE raw.binance_agg_trades SET price = 96000 WHERE agg_trade_id = {MID}")
    dirty(gate_dsn)
    built.execute(f"UPDATE raw.binance_agg_trades SET price = 97000 WHERE agg_trade_id = {MID}")
    assert dirty(gate_dsn) == {} and statuses(built) == CLEAN


def test_a_day_rebuilt_while_it_was_being_judged_is_not_marked(gate_dsn, built):
    built.execute(f"UPDATE raw.binance_agg_trades SET price = 96000 WHERE agg_trade_id = {MID}")
    _, (judged,) = find_dirty_days(gate_dsn)
    run_build_gold(gate_dsn, D, D, "BTCUSDT", "meanwhile")
    mark_day(built, PublishedDay(**{**judged.__dict__, "status": "built"}))
    assert statuses(built) == CLEAN


def test_range_and_symbol_limit_the_search(gate_dsn, built):
    built.execute(f"UPDATE raw.binance_agg_trades SET price = 96000 WHERE agg_trade_id IN (0, {MID})")
    assert list(dirty(gate_dsn)) == [FIRST_DAY, D]
    assert list(dirty(gate_dsn, start=D)) == [D]
    assert list(dirty(gate_dsn, end=FIRST_DAY)) == [FIRST_DAY]
    assert find_dirty_days(gate_dsn, symbol="ETHBTC") == (0, [])


def test_the_repair_commands():
    def day(n, rows_now, symbol="BTCUSDT"):
        return PublishedDay(date(2024, 12, n), symbol, datetime.now(UTC), "built", 10, rows_now, True, False)

    text = format_dirty_days(9, [day(1, 11), day(2, 12), day(4, 11), day(5, 9)])
    assert [
        line.strip() for line in text.split("To repair:\n")[1].splitlines() if "quality-gate" not in line
    ] == [
        "uv run warehouse build-gold --start 2024-12-01 --end 2024-12-02 --symbol BTCUSDT",
        "uv run warehouse build-gold --start 2024-12-04 --end 2024-12-04 --symbol BTCUSDT",
        "uv run warehouse backfill --start 2024-12-05 --end 2024-12-05 --symbol BTCUSDT"
        "      # first: reload staging from the daily files",
        "uv run warehouse build-gold --start 2024-12-05 --end 2024-12-05 --symbol BTCUSDT",
    ]
    assert text.count("quality-gate") == 4


# ==== T083: silver and publish ====================================================================
def test_silver_is_staging_in_the_common_shape_and_loses_nothing(built):
    assert built.execute(
        """SELECT count(*), count(*) FILTER (
                      WHERE s.price = r.price AND s.qty = r.qty AND s.venue_code = 'binance'
                        AND (extract(epoch FROM s.trade_time) * 1000000)::bigint = r.ts_us)
           FROM raw.binance_agg_trades r LEFT JOIN silver.v_trades s USING (symbol, agg_trade_id)"""
    ).fetchone() == (4 * PER_DAY, 4 * PER_DAY)


def readers_see(conn) -> tuple:
    """Everything mart.* shows for D: trades, distinct trades, value, minutes, and who built them."""
    return conn.execute(
        """SELECT count(*), count(DISTINCT agg_trade_id), sum(quote_qty),
                  (SELECT sum(quote_volume) FROM mart.v_market_minute
                   WHERE minute_utc >= '2024-12-10 00:00+00' AND minute_utc < '2024-12-11 00:00+00'),
                  string_agg(DISTINCT load_run_id, ',')
           FROM mart.v_fact_trade
           WHERE trade_time >= '2024-12-10 00:00+00' AND trade_time < '2024-12-11 00:00+00'"""
    ).fetchone()


def leftovers(conn) -> int:
    return conn.execute(
        "SELECT (SELECT count(*) FROM gold.fact_trade_previous) + (SELECT count(*) FROM gold.fact_market_minute_previous)"
    ).fetchone()[0]


NOTHING = (0, 0, None, None, None)
DAY_VALUE = PER_DAY * 97000 * Decimal("0.01")


def publish(dsn) -> str:
    return publish_day(dsn, "BTCUSDT", D)


@pytest.fixture
def published(gate_dsn, built):
    gate(gate_dsn)
    publish(gate_dsn)
    return built


def test_a_new_day_is_invisible_until_it_is_published(gate_dsn, built):
    assert readers_see(built) == NOTHING
    gate(gate_dsn)
    assert readers_see(built) == NOTHING
    assert publish(gate_dsn) == "published"
    assert readers_see(built) == (PER_DAY, PER_DAY, DAY_VALUE, DAY_VALUE, "build")
    assert publish(gate_dsn) == "already published"


def test_a_rebuild_that_fails_the_gate_leaves_the_previous_version_in_place(gate_dsn, published):
    version_1 = readers_see(published)
    published.execute(f"UPDATE raw.binance_agg_trades SET price = -5 WHERE agg_trade_id = {MID}")
    for run in ("bad", "bad again"):  # a second failed attempt must not push version 1 out
        run_build_gold(gate_dsn, D, D, "BTCUSDT", run)
        assert readers_see(published) == version_1
        gate(gate_dsn)
        with pytest.raises(PermanentError, match="blocked it: quarantined_trades"):
            publish(gate_dsn)
        assert readers_see(published) == version_1


def test_a_good_rebuild_replaces_the_previous_version_in_one_step(gate_dsn, published):
    version_1 = readers_see(published)
    published.execute(f"UPDATE raw.binance_agg_trades SET price = 96000 WHERE agg_trade_id = {MID}")
    run_build_gold(gate_dsn, D, D, "BTCUSDT", "v2")
    gate(gate_dsn)
    assert readers_see(published) == version_1
    assert publish(gate_dsn) == "published, replacing the previous version"
    new = DAY_VALUE - 1000 * Decimal("0.01")
    assert readers_see(published) == (PER_DAY, PER_DAY, new, new, "v2")
    assert leftovers(published) == 0


def test_a_dirty_day_stays_visible(gate_dsn, published):
    version_1 = readers_see(published)
    published.execute(f"UPDATE raw.binance_agg_trades SET price = 96000 WHERE agg_trade_id = {MID}")
    assert list(dirty(gate_dsn)) == [D]
    assert readers_see(published) == version_1


def test_publish_refuses_a_build_the_gate_has_not_judged(gate_dsn, built):
    with pytest.raises(PermanentError, match="has not judged this build"):
        publish(gate_dsn)
    with pytest.raises(PermanentError, match="has not been built"):
        publish_day(gate_dsn, "BTCUSDT", D + timedelta(days=30))


def test_a_pass_for_the_previous_build_does_not_count_even_with_a_later_time(gate_dsn, built):
    gate(gate_dsn)
    run_build_gold(gate_dsn, D, D, "BTCUSDT", "v2")
    built.execute("UPDATE meta.check_results SET checked_at = now() + interval '1 hour'")
    with pytest.raises(PermanentError, match="has not judged this build"):
        publish(gate_dsn)


def test_a_failed_build_changes_nothing_for_readers(gate_dsn, published):
    version_1 = readers_see(published)
    published.execute(f"DELETE FROM raw.binance_agg_trades WHERE agg_trade_id = {MID}")
    with pytest.raises(PermanentError, match="missing trade id"):
        run_build_gold(gate_dsn, D, D, "BTCUSDT", "refused")
    assert readers_see(published) == version_1 and leftovers(published) == 0
