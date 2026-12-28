"""T066: build one UTC day of one symbol into the gold facts - incremental across days,
a full recomputation within the day.

    uv run warehouse build-gold --day 2024-12-31 [--symbol BTCUSDT]
    uv run warehouse build-gold --start 2024-12-01 --end 2024-12-31 [--symbol BTCUSDT]   (T068)

    uv run warehouse find-dirty-days [--symbol S] [--start D] [--end D]                 (T082)

One transaction:
  0. lock         one build per (symbol, day) at a time
  1. input gate   staging must hold the day, with no hole in its trade ids
  2. fact_trade           delete the day, rebuild it from staging   (sql/gold/build/fact_trade_day.sql)
                          impossible trades go to quarantine.trade_rejects instead (T080)
  3. fact_market_minute   delete the day, rebuild it from (2)       (sql/gold/build/fact_market_minute_day.sql)
  4. audit        gold + rejects must equal staging, to the last digit (else: rollback, nothing changes)
  5. record       meta.gold_partitions: what this build used and produced
  COMMIT makes the new version visible to the quality gate, not to readers: they use mart.*, which
  keeps serving the previous version until `warehouse publish` (T083).

Contrast with A1's staging load: staging is append-only, so there ON CONFLICT DO NOTHING plus a
forward-only watermark is right. A gold row is a CALCULATION whose inputs can grow (a late trade)
or be corrected, so here the day is replaced, never skipped or incremented.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal
from pathlib import Path
from time import monotonic

import psycopg

from warehouse.errors import PermanentError, TransientError

logger = logging.getLogger(__name__)

# repo_root/sql/gold/build (works with the editable install `uv sync` creates)
BUILD_DIR = Path(__file__).resolve().parents[2] / "sql" / "gold" / "build"
MODELS = ("fact_trade", "fact_market_minute")  # build order matters: minutes are built from trades

LOCK_SQL = "SELECT pg_advisory_xact_lock(hashtext('build-gold:' || %(symbol)s || ':' || %(day)s::text))"

# Input gate. Aggregate trade ids are gapless per symbol (verified in A1), so a complete day has
# count = max - min + 1. It cannot see trades missing at the day's two EDGES; validate covers those.
STAGING_SQL = """
SELECT count(*)                                       AS rows_,
       coalesce(sum(qty), 0)                          AS qty,
       coalesce(sum(price * qty), 0)                  AS quote,
       coalesce(sum(last_trade_id - first_trade_id + 1), 0) AS fills,
       min(agg_trade_id)                              AS min_id,
       max(agg_trade_id)                              AS max_id
FROM raw.binance_agg_trades
WHERE symbol = %(symbol)s AND ts_us >= %(lo_us)s AND ts_us < %(hi_us)s
"""

# Audit: the same four totals, read back from what the transaction has just written.
GOLD_TRADE_SQL = """
SELECT count(*), coalesce(sum(qty), 0), coalesce(sum(quote_qty), 0), coalesce(sum(fill_count), 0),
       count(*) FILTER (WHERE instrument_key = -1)
FROM gold.fact_trade f JOIN gold.dim_venue v ON v.venue_code = 'binance' AND f.venue_key = v.venue_key
WHERE f.symbol = %(symbol)s AND f.trade_time >= %(day_start)s AND f.trade_time < %(day_end)s
"""
GOLD_MINUTE_SQL = """
SELECT count(*), coalesce(sum(agg_trade_rows), 0), coalesce(sum(volume), 0),
       coalesce(sum(quote_volume), 0), coalesce(sum(trade_count), 0),
       count(*) FILTER (WHERE instrument_key = -1)
FROM gold.fact_market_minute m JOIN gold.dim_venue v ON v.venue_code = 'binance' AND m.venue_key = v.venue_key
WHERE m.symbol = %(symbol)s AND m.minute_utc >= %(day_start)s AND m.minute_utc < %(day_end)s
"""

REJECTS_SQL = """
SELECT count(*), coalesce(sum(qty), 0), coalesce(sum(price * qty), 0),
       coalesce(sum(last_trade_id - first_trade_id + 1), 0)
FROM quarantine.trade_rejects
WHERE symbol = %(symbol)s AND ts_us >= %(lo_us)s AND ts_us < %(hi_us)s
"""

SNAPSHOT_SQL = "SELECT last_page_id FROM meta.snapshot_state WHERE source = 'binance_exchangeinfo'"

# A state table (one row = the latest build of a partition), so here DO UPDATE is the right
# conflict action - unlike staging, where an existing row must never change.
RECORD_SQL = """
INSERT INTO meta.gold_partitions
       (table_name, day, symbol, status, built_at, run_id, staging_rows, staging_qty,
        staging_quote, snapshot_page_id, output_rows, unknown_instrument_rows)
VALUES (%(table_name)s, %(day)s, %(symbol)s, 'built', now(), %(run_id)s, %(staging_rows)s, %(staging_qty)s,
        %(staging_quote)s, %(snapshot_page_id)s, %(output_rows)s, %(unknown_rows)s)
ON CONFLICT (table_name, day, symbol) DO UPDATE
SET status = 'built', built_at = now(), run_id = EXCLUDED.run_id,
    staging_rows = EXCLUDED.staging_rows, staging_qty = EXCLUDED.staging_qty,
    staging_quote = EXCLUDED.staging_quote,
    snapshot_page_id = EXCLUDED.snapshot_page_id, output_rows = EXCLUDED.output_rows,
    unknown_instrument_rows = EXCLUDED.unknown_instrument_rows
"""


@dataclass(frozen=True)
class BuildResult:
    day: date
    symbol: str
    trades: int
    minutes: int
    qty: Decimal
    unknown_instrument_trades: int
    rejects: int = 0


def day_window(day: date) -> dict:
    """[day, day + 1) in UTC, as timestamptz (for gold) and as microseconds (for staging's ts_us)."""
    start = datetime.combine(day, time(0), tzinfo=UTC)
    end = start + timedelta(days=1)
    epoch = datetime(1970, 1, 1, tzinfo=UTC)

    def to_us(t: datetime) -> int:  # exact integer microseconds, no float on the way
        return (t - epoch) // timedelta(microseconds=1)

    return {"day_start": start, "day_end": end, "lo_us": to_us(start), "hi_us": to_us(end)}


def _run_model(cur: psycopg.ClientCursor, model: str, params: dict) -> list[str]:
    """Execute one model file (DELETE + INSERT) and return each statement's status, e.g. 'INSERT 0 1440'."""
    cur.execute((BUILD_DIR / f"{model}_day.sql").read_text(encoding="utf-8"), params)
    statuses = []
    while True:
        statuses.append(cur.statusmessage)
        if not cur.nextset():
            return statuses


def build_day(conn: psycopg.Connection, day: date, symbol: str, run_id: str) -> BuildResult:
    """Build one (day, symbol) into both gold facts. One transaction: all of it, or none."""
    params = {"day": day, "symbol": symbol, "run_id": run_id, **day_window(day)}
    # ClientCursor binds parameters client-side, which allows a model file to hold two statements.
    with conn.transaction(), psycopg.ClientCursor(conn) as cur:
        cur.execute(LOCK_SQL, params)

        # 1. input gate: refuse to publish an incomplete day
        cur.execute(STAGING_SQL, params)
        s_rows, s_qty, s_quote, s_fills, min_id, max_id = cur.fetchone()
        if s_rows == 0:
            raise PermanentError(f"{symbol} {day}: no trades in staging - load or backfill the day first")
        if s_rows != max_id - min_id + 1:
            raise PermanentError(
                f"{symbol} {day}: staging has {max_id - min_id + 1 - s_rows} missing trade id(s) between "
                f"{min_id} and {max_id} - refusing to publish an incomplete day (backfill it first)"
            )

        # 2 + 3. the two models, in dependency order
        for model in MODELS:
            logger.info("%s %s %s: %s", symbol, day, model, ", ".join(_run_model(cur, model, params)))

        # 4. audit before publish
        cur.execute(GOLD_TRADE_SQL, params)
        t_rows, t_qty, t_quote, t_fills, t_unknown = cur.fetchone()
        cur.execute(GOLD_MINUTE_SQL, params)
        m_count, m_rows, m_qty, m_quote, m_fills, m_unknown = cur.fetchone()
        cur.execute(REJECTS_SQL, params)
        rejects = cur.fetchone()
        staging = (s_rows, s_qty, s_quote, s_fills)
        # what gold must hold: everything in staging that was not set aside
        accepted = tuple(s - r for s, r in zip(staging, rejects, strict=True))
        failed = [
            name
            for name, got in (
                ("fact_trade", (t_rows, t_qty, t_quote, t_fills)),
                ("fact_market_minute", (m_rows, m_qty, m_quote, m_fills)),
            )
            if got != accepted
        ]
        if failed:
            raise PermanentError(
                f"{symbol} {day}: audit FAILED for {', '.join(failed)} - day not published. "
                f"staging rows/qty/quote/fills = {staging}, rejects = {rejects}, fact_trade = {(t_rows, t_qty, t_quote, t_fills)}, "
                f"fact_market_minute = {(m_rows, m_qty, m_quote, m_fills)}"
            )
        if rejects[0]:
            logger.warning(
                "%s %s: %s trade(s) kept out of gold, see quarantine.trade_rejects", symbol, day, rejects[0]
            )
        # A trade with no instrument version yet is not lost - it is kept on -1 and the day can be
        # rebuilt once the snapshot arrives. So: warn and record, don't block.
        if t_unknown:
            logger.warning("%s %s: %s trade(s) on the unknown instrument (-1)", symbol, day, t_unknown)

        # 5. record what was used and produced
        cur.execute(SNAPSHOT_SQL)
        snap = cur.fetchone()
        common = {
            **params,
            "staging_rows": s_rows,
            "staging_qty": s_qty,
            "staging_quote": s_quote,
            "snapshot_page_id": snap[0] if snap else None,
        }
        for table_name, output_rows, unknown in (
            ("fact_trade", t_rows, t_unknown),
            ("fact_market_minute", m_count, m_unknown),
        ):
            cur.execute(
                RECORD_SQL,
                {**common, "table_name": table_name, "output_rows": output_rows, "unknown_rows": unknown},
            )

    return BuildResult(day, symbol, t_rows, m_count, t_qty, t_unknown, rejects[0])


# Pre-flight for a range: which days have NO staging trades at all? Each day's test is a ts_us
# range on constants, so it uses the (symbol, ts_us) index (docs/optimisation.md).
MISSING_DAYS_SQL = """
SELECT d::date
FROM generate_series(%(start)s::date, %(end)s::date, interval '1 day') AS d
WHERE NOT EXISTS (
    SELECT 1 FROM raw.binance_agg_trades r
    WHERE r.symbol = %(symbol)s
      AND r.ts_us >= (extract(epoch FROM d::timestamp) * 1000000)::bigint
      AND r.ts_us <  (extract(epoch FROM d::timestamp + interval '1 day') * 1000000)::bigint
)
ORDER BY 1
"""


def run_build_gold(dsn: str, start: date, end: date, symbol: str, run_id: str) -> list[BuildResult]:
    """Build every UTC day in [start, end] (inclusive), oldest first, ONE TRANSACTION PER DAY.

    A failure on day N stops the run: days before N stay published, day N rolls back, later days
    are not attempted. Re-running the same range is safe - each day is replaced, never appended.
    `--day D` is the range [D, D].
    """
    if end < start:
        raise PermanentError(f"--end {end} is before --start {start}")
    days = [start + timedelta(days=i) for i in range((end - start).days + 1)]
    results: list[BuildResult] = []
    try:
        # autocommit: each build_day's conn.transaction() is a real BEGIN/COMMIT, not a savepoint
        with psycopg.connect(dsn, autocommit=True) as conn:
            # refuse to START if any day has no staging trades: a skipped day would be a silent hole
            # in gold (the same rule as `backfill`, T039)
            missing = [
                r[0] for r in conn.execute(MISSING_DAYS_SQL, {"start": start, "end": end, "symbol": symbol})
            ]
            if missing:
                shown = ", ".join(str(d) for d in missing[:10]) + (" ..." if len(missing) > 10 else "")
                raise PermanentError(
                    f"{symbol}: {len(missing)} of {len(days)} day(s) have no trades in staging: {shown} - "
                    "refusing to start; load or backfill them first, or narrow the range"
                )
            for day in days:
                t0 = monotonic()
                r = build_day(conn, day, symbol, run_id)
                results.append(r)
                logger.info(
                    "%s %s: %s trades in -> %s trades + %s minutes out, %s on unknown instrument (%.1fs)",
                    symbol,
                    day,
                    r.trades + r.rejects,  # = staging rows read: the audit guarantees it
                    r.trades,
                    r.minutes,
                    r.unknown_instrument_trades,
                    monotonic() - t0,
                )
    except psycopg.Error as exc:
        first = str(exc).splitlines()[0]
        if isinstance(exc, psycopg.errors.UndefinedTable):
            raise PermanentError(f"{first} - run: make up && make gold") from exc
        if isinstance(exc, psycopg.OperationalError):
            raise TransientError(f"database unavailable: {first}") from exc
        raise PermanentError(f"database error: {first}") from exc  # e.g. a named CHECK on a gold table
    finally:
        if len(days) > 1 or not results:
            logger.info(
                "%s build-gold %s..%s: %s of %s day(s) published, %s trades, %s minutes",
                symbol,
                start,
                end,
                len(results),
                len(days),
                sum(r.trades for r in results),
                sum(r.minutes for r in results),
            )
    return results


# ---- T082: which published days would come out differently if they were built again? ---------------
#
# A build records what it USED (meta.gold_partitions). This compares that with what is there NOW:
#   late facts        more rows in staging than the build read
#   lost rows         fewer rows: staging is damaged, and gold may be the better copy
#   corrected values  same number of rows, different total qty or value
#   late dimension    an instrument version covering the day, from a snapshot the build had not seen
#
# It compares CONTENT, never timestamps. loaded_at is the START of the loading transaction, so a slow
# load can commit after the build and still look older than it (the T064 blind spot).
DIRTY_SQL = """
SELECT p.day, p.symbol, p.built_at, p.status,
       p.staging_rows, s.rows_,
       (s.qty <> p.staging_qty OR s.quote <> coalesce(p.staging_quote, s.quote)) AS values_differ,
       EXISTS (SELECT 1 FROM gold.dim_instrument d JOIN gold.dim_venue v USING (venue_key)
               WHERE v.venue_code = 'binance' AND d.symbol = p.symbol
                 AND d.valid_from < (p.day + 1)::timestamp AT TIME ZONE 'UTC'
                 AND d.valid_to   >  p.day::timestamp      AT TIME ZONE 'UTC'
                 AND d.snapshot_page_id > coalesce(p.snapshot_page_id, 0)) AS late_dimension
FROM meta.gold_partitions p
CROSS JOIN LATERAL (
    SELECT count(*) AS rows_, coalesce(sum(qty), 0) AS qty, coalesce(sum(price * qty), 0) AS quote
    FROM raw.binance_agg_trades r
    WHERE r.symbol = p.symbol
      AND r.ts_us >= (extract(epoch FROM p.day::timestamp) * 1000000)::bigint
      AND r.ts_us <  (extract(epoch FROM p.day::timestamp + interval '1 day') * 1000000)::bigint
) s
WHERE p.table_name = 'fact_trade'            -- both tables of a day are built together, from this input
  AND (%(symbol)s::text IS NULL OR p.symbol = %(symbol)s)
  AND p.day >= coalesce(%(start)s::date, '-infinity') AND p.day <= coalesce(%(end)s::date, 'infinity')
ORDER BY p.symbol, p.day
"""

# built_at must still be the one that was judged: a rebuild that finished meanwhile is not dirty.
MARK_SQL = """
UPDATE meta.gold_partitions SET status = %s
WHERE day = %s AND symbol = %s AND built_at = %s AND status <> %s
"""


@dataclass(frozen=True)
class PublishedDay:
    day: date
    symbol: str
    built_at: datetime
    status: str
    rows_at_build: int
    rows_now: int
    values_differ: bool
    late_dimension: bool

    @property
    def lost_rows(self) -> bool:
        return self.rows_now < self.rows_at_build

    @property
    def reasons(self) -> list[str]:
        """Why a rebuild would change this day. Empty = clean."""
        out = []
        diff = self.rows_now - self.rows_at_build
        if diff > 0:
            out.append(f"{diff:,} trade(s) arrived after the build")
        elif diff < 0:
            out.append(f"{-diff:,} trade(s) are gone from staging")
        elif self.values_differ:
            out.append("same trades, corrected values")
        if self.late_dimension:
            out.append("a newer instrument version covers this day")
        return out


def find_dirty_days(
    dsn: str, symbol: str | None = None, start: date | None = None, end: date | None = None
) -> tuple[int, list[PublishedDay]]:
    """Compare every published day in the range with its inputs, and set its status to match.

    Returns (days checked, dirty days). It rebuilds nothing: that is for the caller to decide.
    """
    try:
        with psycopg.connect(dsn) as conn:
            days = [
                PublishedDay(*row)
                for row in conn.execute(DIRTY_SQL, {"symbol": symbol, "start": start, "end": end})
            ]
            for d in days:
                mark_day(conn, d)
    except psycopg.Error as exc:
        first = str(exc).splitlines()[0]
        if isinstance(exc, psycopg.OperationalError):
            raise TransientError(f"database unavailable: {first}") from exc
        raise PermanentError(f"cannot compare published days: {first} - run: make up && make gold") from exc
    dirty = [d for d in days if d.reasons]
    logger.info("%s published day(s) checked, %s dirty", len(days), len(dirty))
    return len(days), dirty


def mark_day(conn: psycopg.Connection, d: PublishedDay) -> None:
    status = "dirty" if d.reasons else "built"
    if status != d.status:
        conn.execute(MARK_SQL, (status, d.day, d.symbol, d.built_at, status))


def format_dirty_days(checked: int, dirty: list[PublishedDay]) -> str:
    """What is dirty, why, and the commands that repair it (consecutive days as one range)."""
    if not dirty:
        return f"{checked} published day(s) checked: all match their inputs"
    lines = [f"{len(dirty)} of {checked} published day(s) are dirty", ""]
    lines += [f"{d.day}  {d.symbol:10s}  {'; '.join(d.reasons)}" for d in dirty]
    ranges: list[list[PublishedDay]] = []
    for d in dirty:
        last = ranges[-1][-1] if ranges else None
        if last and (last.symbol, last.day + timedelta(days=1), last.lost_rows) == (
            d.symbol,
            d.day,
            d.lost_rows,
        ):
            ranges[-1].append(d)
        else:
            ranges.append([d])
    lines += ["", "To repair:"]
    for r in ranges:
        span = f"--start {r[0].day} --end {r[-1].day} --symbol {r[0].symbol}"
        if r[0].lost_rows:  # rebuilding gold now would copy the damage, or refuse
            lines.append(
                f"  uv run warehouse backfill {span}      # first: reload staging from the daily files"
            )
        lines.append(f"  uv run warehouse build-gold {span}")
        for d in r:
            which = f"--day {d.day} --symbol {d.symbol}"
            lines.append(f"  uv run warehouse quality-gate {which} && uv run warehouse publish {which}")
    return "\n".join(lines)
