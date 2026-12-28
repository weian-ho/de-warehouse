"""Data-quality checks for A1 ingestion: freshness, volume, schema.

Each check returns a verdict (CheckResult), never rows:

    gather (database, validate_run)            decide (pure functions, no I/O)
    ───────────────────────────────            ───────────────────────────────
    watermark + window's last id        ──►    check_freshness()  ─┐
    rows loaded inside the window       ──►    check_volume()      ├─► list[CheckResult]
    the run's bronze records            ──►    check_schema()     ─┘

The window is one ingest run: from the first fromId it requested to the last
trade id it landed in bronze.
"""

import logging
from collections.abc import Iterable
from dataclasses import dataclass, field, replace
from datetime import date, datetime
from pathlib import Path
from typing import Any

import psycopg
import yaml

from warehouse.client import AGG_TRADES_PATH
from warehouse.errors import PermanentError, TransientError
from warehouse.extract import DDL_HINT, SOURCE
from warehouse.gold import LOCK_SQL, day_window

logger = logging.getLogger(__name__)

PASS, FAIL = "PASS", "FAIL"
ERROR = "ERROR"  # T077: the check could not run, so the data was not tested
SEVERITY_ERROR, SEVERITY_WARN = "error", "warn"
CHECKS_FILE = Path(__file__).resolve().parents[2] / "quality" / "checks.yml"

# aggTrades key -> the Python type json/jsonb gives us for it
EXPECTED_TYPES: dict[str, type] = {
    "a": int,
    "p": str,
    "q": str,
    "f": int,
    "l": int,
    "T": int,
    "m": bool,
    "M": bool,
}


@dataclass(frozen=True)
class CheckResult:
    check: str  # "freshness" | "volume" | "schema"
    target: str  # "BTCUSDT/aggTrades"
    status: str  # "PASS" | "FAIL" | "ERROR" (ERROR: quality gate only)
    observed: str
    expected: str
    severity: str = SEVERITY_ERROR  # "error" | "warn" (T077); the A1 checks are all errors


# ---- decide: pure functions, no database --------------------------------------------------
def check_freshness(target: str, watermark: int | None, window_last_id: int) -> CheckResult:
    """PASS if the watermark has reached the last trade id of the window."""
    ok = watermark is not None and watermark >= window_last_id
    return CheckResult(
        "freshness",
        target,
        PASS if ok else FAIL,
        observed=f"watermark {watermark}",
        expected=f">= {window_last_id}",
    )


def check_volume(target: str, loaded_rows: int, first_id: int, last_id: int) -> CheckResult:
    """PASS if every id in [first_id, last_id] is loaded. Zero tolerance: ids are gapless."""
    expected = last_id - first_id + 1
    diff = expected - loaded_rows
    note = f" ({diff} missing)" if diff > 0 else f" ({-diff} extra)" if diff < 0 else ""
    return CheckResult(
        "volume",
        target,
        PASS if diff == 0 else FAIL,
        observed=f"{loaded_rows} rows in ids {first_id}..{last_id}",
        expected=f"{expected} rows{note}",
    )


def _type_ok(value: Any, expected: type) -> bool:
    # bool is a subclass of int in Python: isinstance(True, int) is True, so exclude it
    if expected is int:
        return isinstance(value, int) and not isinstance(value, bool)
    return isinstance(value, expected)


def record_problem(rec: Any) -> str | None:
    """None if one record matches the aggTrades schema, else a short description."""
    if not isinstance(rec, dict):
        return f"not a JSON object ({type(rec).__name__})"
    missing = [k for k in EXPECTED_TYPES if k not in rec]
    if missing:
        return f"missing keys {missing}"
    wrong = [f"{k}={type(rec[k]).__name__}" for k, t in EXPECTED_TYPES.items() if not _type_ok(rec[k], t)]
    if wrong:
        return f"wrong types {wrong}"
    return None


def check_schema(target: str, pages: Iterable[tuple[int, Any]]) -> CheckResult:
    """PASS if every record of every page has all aggTrades keys with the expected types."""
    total = bad = 0
    first: str | None = None
    for bronze_id, body in pages:
        if not isinstance(body, list):
            total, bad = total + 1, bad + 1
            first = first or f"bronze page {bronze_id}: body is not a JSON list"
            continue
        for i, rec in enumerate(body):
            total += 1
            problem = record_problem(rec)
            if problem:
                bad += 1
                first = first or f"bronze page {bronze_id} record {i}: {problem}"
    observed = f"{bad} of {total} records bad" + (f"; first: {first}" if first else "")
    return CheckResult(
        "schema",
        target,
        PASS if bad == 0 and total > 0 else FAIL,
        observed=observed,
        expected="0 bad (keys a p q f l T m M, typed)",
    )


# ---- gather: read the database, then call the pure checks ---------------------------------
def _latest_run(conn: psycopg.Connection, symbol: str) -> str:
    row = conn.execute(
        """SELECT run_id FROM bronze.api_pages
           WHERE endpoint = %s AND params->>'symbol' = %s
           GROUP BY run_id ORDER BY max(id) DESC LIMIT 1""",
        (AGG_TRADES_PATH, symbol),
    ).fetchone()
    if row is None:
        raise PermanentError(f"no aggTrades runs for {symbol} in bronze - run ingest first")
    return row[0]


def validate_run(dsn: str, symbol: str, run_id: str | None = None) -> tuple[str, list[CheckResult]]:
    """Run the three checks for one ingest run (default: the latest). Returns (run_id, results)."""
    target = f"{symbol}/aggTrades"
    try:
        with psycopg.connect(dsn) as conn:
            run_id = run_id or _latest_run(conn, symbol)
            pages = conn.execute(
                """SELECT id, (params->>'fromId')::bigint, body FROM bronze.api_pages
                   WHERE run_id = %s AND endpoint = %s AND params->>'symbol' = %s ORDER BY id""",
                (run_id, AGG_TRADES_PATH, symbol),
            ).fetchall()
            if not pages:
                raise PermanentError(f"run {run_id} has no aggTrades pages for {symbol} in bronze")

            # the window: first requested fromId .. highest trade id actually landed
            first_id = min(from_id for _, from_id, _ in pages)
            ids = [
                r["a"]
                for _, _, body in pages
                if isinstance(body, list)
                for r in body
                if isinstance(r, dict) and _type_ok(r.get("a"), int)
            ]
            last_id = max(ids) if ids else first_id - 1

            wm_row = conn.execute(
                "SELECT last_agg_trade_id FROM meta.ingest_state WHERE source = %s AND symbol = %s",
                (SOURCE, symbol),
            ).fetchone()
            loaded = conn.execute(
                """SELECT count(*) FROM raw.binance_agg_trades
                   WHERE symbol = %s AND agg_trade_id BETWEEN %s AND %s""",  # PK range scan
                (symbol, first_id, last_id),
            ).fetchone()[0]
    except psycopg.Error as exc:
        first_line = str(exc).splitlines()[0]
        if isinstance(exc, psycopg.errors.UndefinedTable):
            raise PermanentError(f"{first_line} - {DDL_HINT} and sql/ddl/02_raw_binance.sql") from exc
        if isinstance(exc, psycopg.OperationalError):
            raise TransientError(f"database unavailable: {first_line}") from exc
        raise PermanentError(f"database error: {first_line}") from exc

    results = [
        check_freshness(target, None if wm_row is None else int(wm_row[0]), last_id),
        check_volume(target, loaded, first_id, last_id),
        check_schema(target, ((bronze_id, body) for bronze_id, _, body in pages)),
    ]
    n_fail = sum(r.status == FAIL for r in results)
    logger.info(
        "%s: run %s -> %s checks, %s PASS, %s FAIL",
        target,
        run_id,
        len(results),
        len(results) - n_fail,
        n_fail,
    )
    return run_id, results


# ---- day checks (T073): is one UTC day of staging complete? ----------------------------------
# Aggregate trade ids are gapless per symbol, so a complete day has no hole INSIDE it and no hole at
# either EDGE: the last trade before the day is min_id - 1, the first trade after it is max_id + 1.
# build_day's input gate sees only the inside; the edges are the gap T067 proved.
#
# An edge is only CHECKABLE when the neighbouring trade lies in the ADJACENT UTC day. If the nearest
# earlier trade is weeks back, the missing ids between them are a coverage gap before the day - there
# is no evidence they belong to the day itself (found on the first real run: 79,863,454 ids between
# an old REST tail and a bulk-loaded 2026-12-18).
DAY_US = 86_400_000_000


@dataclass(frozen=True)
class DayEvidence:
    day: date
    rows: int
    min_id: int | None
    max_id: int | None
    prev_id: int | None  # nearest trade before the day; None = staging has nothing earlier
    next_id: int | None  # nearest trade after the day; None = staging has nothing later
    prev_ts_us: int | None = None  # its timestamp: decides whether the start edge is checkable
    next_ts_us: int | None = None


def prev_is_adjacent(ev: DayEvidence) -> bool:
    """True if the nearest earlier trade is on the previous UTC day."""
    return ev.prev_ts_us is not None and ev.prev_ts_us >= day_window(ev.day)["lo_us"] - DAY_US


def next_is_adjacent(ev: DayEvidence) -> bool:
    """True if the nearest later trade is on the next UTC day."""
    return ev.next_ts_us is not None and ev.next_ts_us < day_window(ev.day)["hi_us"] + DAY_US


def check_day_inside(target: str, ev: DayEvidence) -> CheckResult:
    """PASS if the day has trades and no missing id between its first and last."""
    if ev.rows == 0:
        return CheckResult("day_inside", target, FAIL, f"{ev.day}: no trades", "> 0 trades")
    return replace(check_volume(target, ev.rows, ev.min_id, ev.max_id), check="day_inside")


def check_day_start(target: str, ev: DayEvidence) -> CheckResult:
    """PASS if the trade before the day is min_id - 1. Not checkable (PASS, said so) if staging has
    nothing on the previous day - a gap further back is a coverage gap, not this day's."""
    if ev.min_id is None:
        return CheckResult("day_start", target, FAIL, f"{ev.day}: no trades", "first id = previous id + 1")
    if ev.prev_id is None:
        return CheckResult("day_start", target, PASS, "nothing earlier in staging (not checkable)", "-")
    if not prev_is_adjacent(ev):
        return CheckResult(
            "day_start",
            target,
            PASS,
            f"nothing on the previous day (not checkable): coverage gap of {ev.min_id - ev.prev_id - 1:,} ids"
            f" back to id {ev.prev_id}",
            "-",
        )
    ok = ev.prev_id + 1 == ev.min_id
    return CheckResult(
        "day_start",
        target,
        PASS if ok else FAIL,
        f"previous id {ev.prev_id}, first id {ev.min_id}",
        f"first id = {ev.prev_id + 1}"
        + ("" if ok else f" ({ev.min_id - ev.prev_id - 1} missing at the start)"),
    )


def check_day_end(target: str, ev: DayEvidence) -> CheckResult:
    """PASS if the trade after the day is max_id + 1. Not checkable (PASS, said so) if staging has
    nothing on the next day - a gap further on is a coverage gap, not this day's."""
    if ev.max_id is None:
        return CheckResult("day_end", target, FAIL, f"{ev.day}: no trades", "next id = last id + 1")
    if ev.next_id is None:
        return CheckResult("day_end", target, PASS, "nothing later in staging (not checkable)", "-")
    if not next_is_adjacent(ev):
        return CheckResult(
            "day_end",
            target,
            PASS,
            f"nothing on the next day (not checkable): coverage gap of {ev.next_id - ev.max_id - 1:,} ids"
            f" up to id {ev.next_id}",
            "-",
        )
    ok = ev.max_id + 1 == ev.next_id
    return CheckResult(
        "day_end",
        target,
        PASS if ok else FAIL,
        f"last id {ev.max_id}, next id {ev.next_id}",
        f"next id = {ev.max_id + 1}" + ("" if ok else f" ({ev.next_id - ev.max_id - 1} missing at the end)"),
    )


def check_day(target: str, ev: DayEvidence) -> list[CheckResult]:
    return [check_day_inside(target, ev), check_day_start(target, ev), check_day_end(target, ev)]


def day_proven_by_staging(ev: DayEvidence) -> bool:
    """Stricter than check_day: BOTH neighbours must exist and join up. Only then has the REST stream
    demonstrably passed through the whole day - a day with nothing before it may have started mid-day."""
    return (
        ev.rows > 0
        and ev.prev_id is not None
        and ev.next_id is not None
        and ev.prev_id + 1 == ev.min_id
        and ev.max_id + 1 == ev.next_id
        and ev.rows == ev.max_id - ev.min_id + 1
    )


# Each part is a ts_us range on constants, so all of it uses the (symbol, ts_us) index.
DAY_EVIDENCE_SQL = """
SELECT d.rows_, d.min_id, d.max_id,
       p.agg_trade_id AS prev_id, n.agg_trade_id AS next_id, p.ts_us AS prev_ts_us, n.ts_us AS next_ts_us
FROM (SELECT count(*) AS rows_, min(agg_trade_id) AS min_id, max(agg_trade_id) AS max_id
      FROM raw.binance_agg_trades
      WHERE symbol = %(symbol)s AND ts_us >= %(lo_us)s AND ts_us < %(hi_us)s) d
LEFT JOIN LATERAL (SELECT agg_trade_id, ts_us FROM raw.binance_agg_trades
                   WHERE symbol = %(symbol)s AND ts_us < %(lo_us)s
                   ORDER BY ts_us DESC, agg_trade_id DESC LIMIT 1) p ON true
LEFT JOIN LATERAL (SELECT agg_trade_id, ts_us FROM raw.binance_agg_trades
                   WHERE symbol = %(symbol)s AND ts_us >= %(hi_us)s
                   ORDER BY ts_us, agg_trade_id LIMIT 1) n ON true
"""


def gather_day(conn: psycopg.Connection, symbol: str, day: date) -> DayEvidence:
    """Read the day's evidence. Uses gold.day_window, so checks and builds share ONE day boundary."""
    w = day_window(day)
    row = conn.execute(
        DAY_EVIDENCE_SQL, {"symbol": symbol, "lo_us": w["lo_us"], "hi_us": w["hi_us"]}
    ).fetchone()
    return DayEvidence(day, *row)


def validate_day(dsn: str, symbol: str, day: date) -> tuple[DayEvidence, list[CheckResult]]:
    """The three day checks for (symbol, day). Returns the evidence and the verdicts."""
    try:
        with psycopg.connect(dsn) as conn:
            ev = gather_day(conn, symbol, day)
    except psycopg.Error as exc:
        first_line = str(exc).splitlines()[0]
        if isinstance(exc, psycopg.errors.UndefinedTable):
            raise PermanentError(f"{first_line} - {DDL_HINT} and sql/ddl/02_raw_binance.sql") from exc
        if isinstance(exc, psycopg.OperationalError):
            raise TransientError(f"database unavailable: {first_line}") from exc
        raise PermanentError(f"database error: {first_line}") from exc
    results = check_day(f"{symbol}/{day}", ev)
    logger.info(
        "%s %s: %s rows, ids %s..%s, previous %s, next %s -> %s",
        symbol,
        day,
        ev.rows,
        ev.min_id,
        ev.max_id,
        ev.prev_id,
        ev.next_id,
        ", ".join(f"{r.check} {r.status}" for r in results),
    )
    for r in results:  # passing, but the operator should know history has a hole next to this day
        if "coverage gap" in r.observed:
            logger.warning("%s %s %s: %s", symbol, day, r.check, r.observed)
    return ev, results


def format_summary(run_id: str, results: list[CheckResult]) -> str:
    """Plain-text table, one row per check."""
    header = ("check", "status", "observed", "expected")
    # a failed `warn` check is marked, so the reader sees at once that it did not block (T077)
    rows = [
        (
            r.check,
            f"{r.status} (warn)" if r.status == FAIL and r.severity == SEVERITY_WARN else r.status,
            r.observed,
            r.expected,
        )
        for r in results
    ]
    widths = [max(len(str(x)) for x in col) for col in zip(header, *rows, strict=True)]

    def line(cells) -> str:
        return "  ".join(str(c).ljust(w) for c, w in zip(cells, widths, strict=True)).rstrip()

    target = results[0].target if results else "?"
    return "\n".join(
        [
            f"validate {target} - run {run_id}",
            line(header),
            line(["-" * w for w in widths]),
            *(line(r) for r in rows),
        ]
    )


# ---- quality gate (T077): the checks in quality/checks.yml, for one built day ------------------
#
#   load_checks()      file -> CheckSpec list          a bad file stops the gate before any query
#   gather_check()     one query -> one row            database
#   decide_check()     row -> CheckResult              pure
#   record_checks()    every verdict -> meta.check_results, COMMITTED before the gate may raise
#   blocking()         which verdicts fail the run     pure
#
# The rule throughout is fail-closed: NULL, a wrong-shaped answer, a query that can't run and an
# empty check file are never a pass.
@dataclass(frozen=True)
class CheckSpec:
    name: str
    severity: str
    sql: str
    params: dict[str, Any] = field(default_factory=dict)


def load_checks(path: Path = CHECKS_FILE) -> list[CheckSpec]:
    """Read and validate the check file. Any mistake in it is a PermanentError naming the check."""
    try:
        doc = yaml.safe_load(path.read_text(encoding="utf-8"))
    except (OSError, yaml.YAMLError) as exc:
        raise PermanentError(f"cannot read {path}: {exc}") from exc
    entries = doc.get("checks") if isinstance(doc, dict) else None
    if not isinstance(entries, list) or not entries:
        raise PermanentError(f"{path}: no checks defined - an empty gate would pass everything")
    built_in = {"symbol", "day", *day_window(date(2024, 1, 1))}
    specs: list[CheckSpec] = []
    for n, entry in enumerate(entries, start=1):
        if not isinstance(entry, dict):
            raise PermanentError(f"{path}: check #{n} is not a mapping")
        where = f"{path}: check #{n} ({entry.get('name', 'unnamed')})"
        if unknown := entry.keys() - {"name", "severity", "sql", "params"}:
            raise PermanentError(f"{where}: unknown key(s) {sorted(unknown)}")
        for key in ("name", "severity", "sql"):
            if not isinstance(entry.get(key), str) or not entry[key].strip():
                raise PermanentError(f"{where}: '{key}' is missing or empty")
        if entry["severity"] not in (SEVERITY_ERROR, SEVERITY_WARN):
            raise PermanentError(f"{where}: severity {entry['severity']!r} is not 'error' or 'warn'")
        if entry["name"] in {s.name for s in specs}:
            raise PermanentError(f"{where}: duplicate name")
        params = entry.get("params") or {}
        if not isinstance(params, dict) or params.keys() & built_in:
            raise PermanentError(
                f"{where}: params must be a mapping that does not redefine {sorted(built_in)}"
            )
        specs.append(CheckSpec(entry["name"], entry["severity"], entry["sql"], params))
    return specs


def decide_check(spec: CheckSpec, target: str, rows: list[tuple]) -> CheckResult:
    """Turn a query's answer into a verdict. Only a real boolean true is a PASS."""
    if len(rows) != 1 or len(rows[0]) != 3:
        shape = f"{len(rows)} row(s)" + (f" of {len(rows[0])} column(s)" if rows else "")
        return CheckResult(
            spec.name, target, ERROR, shape, "1 row of 3: observed, expected, passed", spec.severity
        )
    observed, expected, passed = rows[0]
    if passed is not None and not isinstance(passed, bool):
        return CheckResult(
            spec.name, target, ERROR, f"passed = {passed!r}", "passed: true, false or NULL", spec.severity
        )
    status = PASS if passed is True else FAIL

    def text(value: Any) -> str:
        return "NULL" if value is None else str(value)

    return CheckResult(spec.name, target, status, text(observed), text(expected), spec.severity)


def blocking(results: Iterable[CheckResult]) -> list[CheckResult]:
    """The verdicts that must fail the run: a failed `error` check, or ANY check that couldn't run."""
    return [r for r in results if r.status == ERROR or (r.status != PASS and r.severity == SEVERITY_ERROR)]


def gather_check(conn: psycopg.Connection, spec: CheckSpec, target: str, params: dict) -> CheckResult:
    """Run one check in its own savepoint, so a broken query can't take the other checks with it."""
    try:
        with conn.transaction():
            rows = conn.execute(spec.sql, {**params, **spec.params}).fetchall()
    except psycopg.OperationalError:
        raise  # the database went away: that is about the connection, not this check - retry the gate
    except psycopg.Error as exc:
        first_line = str(exc).splitlines()[0]
        return CheckResult(spec.name, target, ERROR, first_line, "a query that runs", spec.severity)
    return decide_check(spec, target, rows)


BUILD_SQL = """
SELECT built_at, serving_built_at FROM meta.gold_partitions
WHERE table_name = 'fact_trade' AND symbol = %(symbol)s AND day = %(day)s
"""
RECORD_CHECK_SQL = """
INSERT INTO meta.check_results
       (run_id, day, symbol, check_name, severity, status, observed, expected, built_at)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
"""


def run_quality_gate(
    dsn: str, symbol: str, day: date, run_id: str, checks_file: Path = CHECKS_FILE
) -> list[CheckResult]:
    """Run every check for (symbol, day), record every verdict, return them. The caller decides whether
    to fail, with blocking(). All checks run even after one fails: a repair needs the whole picture."""
    specs = load_checks(checks_file)
    params = {"symbol": symbol, "day": day, **day_window(day)}
    target = f"{symbol}/{day}"
    try:
        with psycopg.connect(dsn) as conn:
            # one snapshot for all checks, and SQL that lives in a config file cannot write
            conn.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
            conn.read_only = True
            with conn.transaction():
                row = conn.execute(BUILD_SQL, params).fetchone()  # which build these checks see (T083)
                built_at = row[0] if row else None
                results = [gather_check(conn, spec, target, params) for spec in specs]
        with psycopg.connect(dsn) as conn, conn.cursor() as cur:  # commits on leaving the block
            cur.executemany(
                RECORD_CHECK_SQL,
                [
                    (run_id, day, symbol, r.check, r.severity, r.status, r.observed, r.expected, built_at)
                    for r in results
                ],
            )
    except psycopg.Error as exc:
        first_line = str(exc).splitlines()[0]
        if isinstance(exc, psycopg.OperationalError):
            raise TransientError(f"database unavailable: {first_line}") from exc
        raise PermanentError(f"cannot record check results: {first_line} - run: make up") from exc
    for r in results:
        if r.status == PASS:
            logger.info("%s %s PASS: %s", target, r.check, r.observed)
        else:
            level = logging.ERROR if blocking([r]) else logging.WARNING
            logger.log(
                level,
                "%s %s %s [%s]: observed %s, expected %s",
                target,
                r.check,
                r.status,
                r.severity,
                r.observed,
                r.expected,
            )
    return results


# ---- the gate's verdicts as an alert (T081) ------------------------------------------------------
RUNBOOK = "docs/runbook.md"  # one "## <check name>" section per check; a test keeps the two in step


def format_alert(results: Iterable[CheckResult]) -> str:
    """Per verdict: which check, expected and observed, and where to read what to do next."""
    return "\n".join(
        f"check: {r.check} ({r.severity}{', could not run' if r.status == ERROR else ''})\n"
        f"expected {r.expected} \u00b7 observed {r.observed}\n"
        f"next: {RUNBOOK}#{r.check}"
        for r in results
    )


VERDICTS_SQL = """
SELECT check_name, symbol || '/' || day, status, observed, expected, severity
FROM meta.check_results
WHERE run_id = %(run_id)s
  AND checked_at = (SELECT max(checked_at) FROM meta.check_results
                    WHERE run_id = %(run_id)s AND checked_at >= %(since)s)
ORDER BY id
"""


def run_verdicts(dsn: str, run_id: str, since: datetime) -> list[CheckResult]:
    """The newest gate evaluation of a run, if there is one after `since` (when the gate task started).

    Without `since`, a gate that broke before judging anything would be reported with the verdicts of
    an earlier evaluation: clearing a task keeps the run_id.
    """
    try:
        with psycopg.connect(dsn, connect_timeout=5) as conn:
            return [CheckResult(*r) for r in conn.execute(VERDICTS_SQL, {"run_id": run_id, "since": since})]
    except psycopg.Error as exc:
        raise TransientError(f"cannot read meta.check_results: {str(exc).splitlines()[0]}") from exc


# ---- publish (T083): let readers see a build, if and only if the gate has passed THAT build --------
BUILD_VERDICTS_SQL = """
SELECT check_name, symbol || '/' || day, status, observed, expected, severity
FROM meta.check_results
WHERE day = %(day)s AND symbol = %(symbol)s
  AND checked_at = (SELECT max(checked_at) FROM meta.check_results
                    WHERE day = %(day)s AND symbol = %(symbol)s AND built_at = %(built_at)s)
ORDER BY id
"""
# In one transaction, so readers go from the old version to the new one in a single step.
PUBLISH_SQL = (
    """DELETE FROM gold.fact_trade_previous
       WHERE symbol = %(symbol)s AND trade_time >= %(day_start)s AND trade_time < %(day_end)s""",
    """DELETE FROM gold.fact_market_minute_previous
       WHERE symbol = %(symbol)s AND minute_utc >= %(day_start)s AND minute_utc < %(day_end)s""",
    """UPDATE meta.gold_partitions SET serving_built_at = built_at
       WHERE symbol = %(symbol)s AND day = %(day)s""",
)


def publish_day(dsn: str, symbol: str, day: date) -> str:
    """Publish the build of (symbol, day) that is in gold now. Returns what happened.

    It does not trust the caller to have run the gate: clearing one Airflow task, or a typed command,
    can start it at any time. It looks for the gate's verdict on exactly this build.
    """
    params = {"symbol": symbol, "day": day, **day_window(day)}
    try:
        with psycopg.connect(dsn) as conn, psycopg.ClientCursor(conn) as cur:
            cur.execute(LOCK_SQL, params)  # the build's lock: no rebuild can slip in between
            row = cur.execute(BUILD_SQL, params).fetchone()
            if row is None:
                raise PermanentError(f"{symbol} {day}: nothing to publish - the day has not been built")
            built_at, serving = row
            if serving == built_at:
                return "already published"
            verdicts = [
                CheckResult(*r) for r in cur.execute(BUILD_VERDICTS_SQL, {**params, "built_at": built_at})
            ]
            if not verdicts:
                raise PermanentError(f"{symbol} {day}: NOT published - the gate has not judged this build")
            if failed := [r.check for r in blocking(verdicts)]:
                raise PermanentError(
                    f"{symbol} {day}: NOT published - the gate blocked it: {', '.join(failed)}"
                )
            for statement in PUBLISH_SQL:
                cur.execute(statement, params)
    except psycopg.Error as exc:
        first_line = str(exc).splitlines()[0]
        if isinstance(exc, psycopg.OperationalError):
            raise TransientError(f"database unavailable: {first_line}") from exc
        raise PermanentError(f"cannot publish: {first_line} - run: make gold") from exc
    outcome = "published" if serving is None else "published, replacing the previous version"
    logger.info("%s %s: %s", symbol, day, outcome)
    return outcome
