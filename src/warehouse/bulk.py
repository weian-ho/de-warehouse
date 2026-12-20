"""Load one already-downloaded Binance daily aggTrades zip into Postgres.

Python port of the load() function in sql/analytical/load_binance.sh.
Same behaviour, same tables, same result:

    bash                                         python (this file)
    psql -c "TRUNCATE stage"                     TRUNCATE stage            -+
    unzip -p | awk (drop header) | \\copy         stream zip -> COPY stage   |  ONE transaction
    INSERT INTO target                           INSERT INTO target        -+
      SELECT sym, s.*, csv, batch FROM stage       SELECT sym, s.*, csv, batch FROM stage

Timestamps are loaded exactly as Binance sent them (ts_raw), like the bash
version: the raw layer keeps the source value. Normalising ms -> us happens
later (transform.normalise_ts_to_us, used from T030).
"""

import csv
import hashlib
import io
import logging
import os
import time
import zipfile
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from decimal import InvalidOperation
from itertools import islice
from pathlib import Path
from typing import IO

import psycopg
import requests
from psycopg import sql

from warehouse.errors import PermanentError, TransientError, WarehouseError
from warehouse.load import DEFAULT_TARGET, INSERT_SQL, parse_trade
from warehouse.transform import parse_bool
from warehouse.validate import day_proven_by_staging, gather_day

logger = logging.getLogger(__name__)

N_FIELDS = 8  # agg_trade_id, price, qty, first_id, last_id, ts, is_buyer_maker, is_best_match


def _table(name: str) -> sql.Identifier:
    """'raw.agg_trades' -> safely quoted "raw"."agg_trades"."""
    return sql.Identifier(*name.split("."))


def symbol_from_filename(path: Path) -> str:
    """'BTCUSDT-aggTrades-2025-01-01.zip' -> 'BTCUSDT'."""
    symbol, kind, *_ = path.stem.split("-")
    if kind != "aggTrades":
        raise PermanentError(f"not an aggTrades file: {path.name}")
    return symbol


def iter_csv_rows(raw: IO[bytes], source: str) -> Iterator[list[str | None]]:
    """Yield CSV rows one at a time (memory stays flat).

    Same rules as the bash version:
      * drop line 1 only if it does not start with a digit (the awk line)
      * an empty field becomes NULL, as `\\copy ... WITH (FORMAT csv)` does
    """
    reader = csv.reader(io.TextIOWrapper(raw, encoding="utf-8", newline=""))
    for line_no, rec in enumerate(reader, start=1):
        if line_no == 1 and not rec[0][:1].isdigit():
            logger.info("%s: header row detected, skipping", source)
            continue
        if len(rec) != N_FIELDS:
            raise PermanentError(f"{source} line {line_no}: expected {N_FIELDS} fields, got {len(rec)}")
        yield [value if value != "" else None for value in rec]


def _copy_and_insert(
    zf: zipfile.ZipFile, symbol: str, dsn: str, batch_id: int, target: str, stage: str
) -> tuple[str, int, int]:
    """TRUNCATE stage, COPY the CSV into it, INSERT into target. Returns (csv_name, copied, inserted)."""
    csv_name = zf.namelist()[0]  # bash: unzip -Z1 "$zip" | head -1

    # `with connect(...)`: COMMIT if the block finishes, ROLLBACK on any exception.
    # So TRUNCATE + COPY + INSERT succeed together or not at all.
    with psycopg.connect(dsn) as conn, conn.cursor() as cur, zf.open(csv_name) as raw:
        cur.execute(sql.SQL("TRUNCATE {}").format(_table(stage)))

        copied = 0
        with cur.copy(sql.SQL("COPY {} FROM STDIN").format(_table(stage))) as copy:
            for rec in iter_csv_rows(raw, csv_name):
                copy.write_row(rec)
                copied += 1

        cur.execute(
            sql.SQL("INSERT INTO {} SELECT %s, s.*, %s, %s FROM {} s").format(_table(target), _table(stage)),
            (symbol, csv_name, batch_id),
        )
        inserted = cur.rowcount

    return csv_name, copied, inserted


def load_zip(
    zip_path: Path,
    dsn: str,
    batch_id: int = 1,
    target: str = "raw.agg_trades",
    stage: str = "raw.agg_trades_stage",
) -> int:
    """Load one zip via the stage table, in a single transaction. Returns rows inserted."""
    symbol = symbol_from_filename(zip_path)

    try:
        with zipfile.ZipFile(zip_path) as zf:
            csv_name, copied, inserted = _copy_and_insert(zf, symbol, dsn, batch_id, target, stage)
    except psycopg.errors.UndefinedTable as exc:
        first_line = str(exc).splitlines()[0]  # e.g. relation "raw.x" does not exist
        raise PermanentError(
            f"{first_line} - run sql/analytical/00_setup.sql or check --table/--stage"
        ) from exc
    except (psycopg.DataError, psycopg.IntegrityError) as exc:
        # DataError:      bad value, e.g. 'maybe' in a boolean column, or a number too large
        # IntegrityError: a constraint broke, e.g. NULL in a NOT NULL column
        # Either way the file is bad and retrying won't help.
        raise PermanentError(f"{zip_path.name}: Postgres rejected the data: {exc}") from exc
    except psycopg.OperationalError as exc:
        # database down / connection dropped: may work if we try again later
        raise TransientError(f"database unavailable: {exc}") from exc

    if inserted != copied:  # cheap self-check: stage and target must agree
        raise PermanentError(f"{csv_name}: copied {copied} rows but inserted {inserted}")
    logger.info("loaded %s rows from %s into %s (batch %s)", inserted, csv_name, target, batch_id)
    return inserted


BULK_SOURCE = "binance_bulk"
# repo-root data/binance, wherever the command runs from (T073; the CLI default used to be cwd-relative)
DEFAULT_DATA_DIR = Path(__file__).resolve().parents[2] / "data" / "binance"
CHUNK_ROWS = 50_000  # rows per executemany: keeps memory flat on million-row days


@dataclass(frozen=True)
class BackfillDay:
    day: date
    file: str
    offered: int
    inserted: int


def day_files(data_dir: Path, symbol: str, start: date, end: date) -> list[tuple[date, Path]]:
    """Every day in [start, end] (inclusive) with its zip. Refuses up front if any file is missing."""
    if end < start:
        raise PermanentError(f"--end {end} is before --start {start}")
    days = [start + timedelta(days=i) for i in range((end - start).days + 1)]
    files = [(d, data_dir / f"{symbol}-aggTrades-{d.isoformat()}.zip") for d in days]
    missing = [p.name for _, p in files if not p.is_file()]
    if missing:
        raise PermanentError(
            f"{len(missing)} file(s) missing in {data_dir}: {', '.join(missing)} "
            "- refusing to start, a skipped day would be a silent gap"
        )
    return files


def iter_raw_rows(zip_path: Path, symbol: str) -> Iterator[tuple]:
    """Zip -> CSV rows -> AggTrade (same parse_trade as REST) -> tuples in INSERT_SQL column order."""
    with zipfile.ZipFile(zip_path) as zf:
        csv_name = zf.namelist()[0]
        with zf.open(csv_name) as raw:
            for n, rec in enumerate(iter_csv_rows(raw, csv_name), start=1):
                agg_id, price, qty, first_id, last_id, ts, maker, best = rec
                try:
                    t = parse_trade(
                        symbol,
                        {
                            "a": int(agg_id),
                            "p": price,
                            "q": qty,
                            "f": int(first_id),
                            "l": int(last_id),
                            "T": int(ts),
                            "m": parse_bool(maker),
                            "M": parse_bool(best),
                        },
                    )
                except (KeyError, ValueError, TypeError, InvalidOperation) as exc:
                    raise PermanentError(f"{csv_name} data row {n}: {exc}") from exc
                yield (
                    t.symbol,
                    t.agg_trade_id,
                    t.price,
                    t.qty,
                    t.first_trade_id,
                    t.last_trade_id,
                    t.ts_us,
                    t.is_buyer_maker,
                    t.is_best_match,
                    BULK_SOURCE,
                    None,
                )


def _chunks(rows: Iterator[tuple], size: int) -> Iterator[list[tuple]]:
    while chunk := list(islice(rows, size)):
        yield chunk


def backfill_day(conn: psycopg.Connection, zip_path: Path, symbol: str) -> tuple[int, int]:
    """Load one day in ONE transaction: the whole day commits, or none of it. Returns (offered, inserted)."""
    stmt = INSERT_SQL.format(table=_table(DEFAULT_TARGET))
    offered = inserted = 0
    with conn.transaction(), conn.cursor() as cur:
        for chunk in _chunks(iter_raw_rows(zip_path, symbol), CHUNK_ROWS):
            cur.executemany(stmt, chunk)
            offered += len(chunk)
            inserted += cur.rowcount  # conflicts (already-loaded trades) count 0
    return offered, inserted


def run_backfill(dsn: str, symbol: str, start: date, end: date, data_dir: Path) -> list[BackfillDay]:
    """Backfill [start, end] day by day. Never touches the watermark: that belongs to the REST tail."""
    files = day_files(data_dir, symbol, start, end)  # every file present, or nothing starts
    results: list[BackfillDay] = []
    try:
        with psycopg.connect(dsn) as conn:
            for day, path in files:
                t0 = time.monotonic()
                offered, inserted = backfill_day(conn, path, symbol)
                results.append(BackfillDay(day, path.name, offered, inserted))
                logger.info(
                    "%s %s: %s rows offered, %s new in %s (%.1fs)",
                    symbol,
                    day,
                    offered,
                    inserted,
                    DEFAULT_TARGET,
                    time.monotonic() - t0,
                )
    except psycopg.Error as exc:
        first = str(exc).splitlines()[0]
        if isinstance(exc, psycopg.errors.UndefinedTable):
            raise PermanentError(f"{first} - run sql/ddl/02_raw_binance.sql") from exc
        if isinstance(exc, psycopg.OperationalError):
            raise TransientError(f"database unavailable: {first}") from exc
        raise PermanentError(f"database error: {first}") from exc
    finally:
        if results:
            logger.info(
                "%s backfill: %s of %s days done, %s rows offered, %s new",
                symbol,
                len(results),
                len(files),
                sum(r.offered for r in results),
                sum(r.inserted for r in results),
            )
    return results


# ---- T073: download one day, and make sure a day is in staging --------------------------------
# A missing daily file means "not published yet" for a recent day but "never" for an old one.
# Only code that knows the day can tell which, so the classification lives here, not in the caller.
PUBLISH_GRACE = timedelta(hours=48)  # after day + 1 + this, a missing file is permanent
DOWNLOAD_TIMEOUT = (3.05, 60)  # (connect, read) seconds; a day file is tens of MB


def bulk_url(base_url: str, symbol: str, day: date) -> str:
    return (
        f"{base_url.rstrip('/')}/data/spot/daily/aggTrades/{symbol}/{symbol}-aggTrades-{day.isoformat()}.zip"
    )


def missing_file_error(symbol: str, day: date, now: datetime) -> WarehouseError:
    """404/403 for a day file -> TransientError while it may still be published, else PermanentError.

    `now` is wall-clock time on purpose: the question is "is it late YET?", which is about the present,
    not about which day to process (that comes from the data interval and is passed in as `day`).
    """
    due = datetime.combine(day + timedelta(days=1), datetime.min.time(), tzinfo=UTC) + PUBLISH_GRACE
    if now < due:
        return TransientError(
            f"{symbol} {day}: daily file not published yet (treated as late after {due:%Y-%m-%d %H:%M} UTC)"
        )
    return PermanentError(f"{symbol} {day}: no daily file, and it was due by {due:%Y-%m-%d %H:%M} UTC")


def _get(session: requests.Session, url: str, symbol: str, day: date, now: datetime, stream: bool = False):
    """One GET, classified like client._send_once: transient, missing (by age), or permanent."""
    try:
        resp = session.get(url, timeout=DOWNLOAD_TIMEOUT, stream=stream)
    except (requests.ConnectionError, requests.Timeout) as exc:
        raise TransientError(f"{url}: {type(exc).__name__}") from exc
    if resp.status_code in (403, 404):  # S3-style hosts answer 403 for a key that does not exist
        raise missing_file_error(symbol, day, now)
    if resp.status_code == 429 or resp.status_code >= 500:
        raise TransientError(f"{url}: HTTP {resp.status_code}")
    if resp.status_code >= 400:
        raise PermanentError(f"{url}: HTTP {resp.status_code}")
    return resp


def download_day(
    base_url: str,
    symbol: str,
    day: date,
    data_dir: Path = DEFAULT_DATA_DIR,
    now: datetime | None = None,
    session: requests.Session | None = None,
) -> Path:
    """Download {symbol}-aggTrades-{day}.zip into data_dir after checking its published sha256.

    A file is only ever renamed to its final name AFTER the checksum matched, so a zip that exists
    under its real name is complete (day_files() and backfill can trust is_file()).
    """
    target = data_dir / f"{symbol}-aggTrades-{day.isoformat()}.zip"
    if target.is_file():
        logger.info("%s already downloaded", target.name)
        return target
    now = now or datetime.now(UTC)
    url = bulk_url(base_url, symbol, day)
    own_session = session is None
    session = session or requests.Session()
    part = target.with_name(target.name + ".part")
    try:
        checksum_text = _get(session, url + ".CHECKSUM", symbol, day, now).text
        expected = checksum_text.split()[0].lower() if checksum_text.split() else ""
        if len(expected) != 64:
            raise TransientError(f"{url}.CHECKSUM: unexpected content {checksum_text[:80]!r}")
        data_dir.mkdir(parents=True, exist_ok=True)
        digest = hashlib.sha256()
        with _get(session, url, symbol, day, now, stream=True) as resp, part.open("wb") as fh:
            for block in resp.iter_content(chunk_size=1 << 20):
                fh.write(block)
                digest.update(block)
        if digest.hexdigest() != expected:
            raise TransientError(f"{target.name}: sha256 mismatch - download corrupted, will fetch again")
        os.replace(part, target)  # atomic on the same filesystem
        target.with_name(target.name + ".CHECKSUM").write_text(checksum_text, encoding="utf-8")
    except requests.RequestException as exc:  # a stream cut off part-way
        raise TransientError(f"{url}: {type(exc).__name__}: {exc}") from exc
    finally:
        part.unlink(missing_ok=True)
        if own_session:
            session.close()
    logger.info("downloaded %s (%s bytes, sha256 ok)", target.name, target.stat().st_size)
    return target


def ensure_day(
    dsn: str,
    symbol: str,
    day: date,
    base_url: str,
    data_dir: Path = DEFAULT_DATA_DIR,
    now: datetime | None = None,
) -> str:
    """Make sure `day` has ARRIVED in staging. Returns how: 'staging' or 'bulk'.

    1. If staging already holds the day with BOTH neighbours joined up, the REST tail has passed
       through it completely: nothing to do.
    2. Otherwise load the day's bulk file (ON CONFLICT DO NOTHING fills holes, never duplicates).
    3. A file that is not published yet raises TransientError - the caller's retry is the poll.
    Correctness is NOT judged here: validate_day does that, fail-closed, afterwards.
    """
    try:
        with psycopg.connect(dsn) as conn:
            ev = gather_day(conn, symbol, day)
        if day_proven_by_staging(ev):
            logger.info(
                "%s %s: already complete in staging (%s trades, ids %s..%s)",
                symbol,
                day,
                ev.rows,
                ev.min_id,
                ev.max_id,
            )
            return "staging"
        logger.info(
            "%s %s: not proven by staging (%s rows, previous %s, next %s) - loading the daily file",
            symbol,
            day,
            ev.rows,
            ev.prev_id,
            ev.next_id,
        )
        path = download_day(base_url, symbol, day, data_dir, now)
        with psycopg.connect(dsn) as conn:
            offered, inserted = backfill_day(conn, path, symbol)
    except psycopg.Error as exc:
        first = str(exc).splitlines()[0]
        if isinstance(exc, psycopg.errors.UndefinedTable):
            raise PermanentError(f"{first} - run sql/ddl/02_raw_binance.sql") from exc
        if isinstance(exc, psycopg.OperationalError):
            raise TransientError(f"database unavailable: {first}") from exc
        raise PermanentError(f"database error: {first}") from exc
    logger.info(
        "%s %s: daily file loaded, %s rows offered, %s new in %s",
        symbol,
        day,
        offered,
        inserted,
        DEFAULT_TARGET,
    )
    return "bulk"
