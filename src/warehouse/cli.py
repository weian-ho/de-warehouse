"""Command-line entry point: the only module that wires everything together.

uv run warehouse show-config
uv run warehouse bulk <zip> [--batch-id N] [--table schema.table]
uv run warehouse agg-trades [--symbol S] [--from-id N] [--max-pages N]
uv run warehouse extract [--symbol S] [--from-id N] [--max-pages N] [--stop-at-id N]
uv run warehouse exchangeinfo
uv run warehouse ingest [--symbol S] [--from-id N] [--max-pages N] [--stop-at-id N]
uv run warehouse load --run-id RUN [--symbol S] [--table schema.table] [--no-watermark]
uv run warehouse validate [--symbol S] [--run-id RUN]
uv run warehouse backfill --start YYYY-MM-DD --end YYYY-MM-DD [--symbol S] [--data-dir DIR]
uv run warehouse load-instruments [--page-id N]
uv run warehouse build-gold --day D | --start D --end D [--symbol S]
uv run warehouse quality-gate --day D [--symbol S]
uv run warehouse publish --day D [--symbol S]
uv run warehouse find-dirty-days [--symbol S] [--start D] [--end D]
"""

import argparse
import logging
import sys
from contextlib import nullcontext
from datetime import date
from pathlib import Path

from pydantic import ValidationError

from warehouse.bulk import DEFAULT_DATA_DIR, load_zip, run_backfill
from warehouse.client import BinanceClient
from warehouse.config import Settings, get_settings
from warehouse.errors import PermanentError, WarehouseError
from warehouse.extract import run_exchange_info, run_extract
from warehouse.gold import find_dirty_days, format_dirty_days, run_build_gold
from warehouse.load import LoadResult, load_run
from warehouse.log import new_run_id, setup_logging
from warehouse.runs import Run, record_run
from warehouse.scd2 import run_scd2
from warehouse.validate import (
    FAIL,
    blocking,
    format_summary,
    publish_day,
    run_quality_gate,
    validate_run,
)

logger = logging.getLogger(__name__)

# commands that change or judge warehouse data leave a row in meta.pipeline_runs (T078)
RECORDED = {
    "extract",
    "exchangeinfo",
    "ingest",
    "load",
    "backfill",
    "load-instruments",
    "build-gold",
    "quality-gate",
    "find-dirty-days",
    "publish",
}
ALL_SYMBOLS = {"exchangeinfo", "load-instruments", "find-dirty-days"}


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="warehouse")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("show-config", help="print loaded settings (password masked)")

    bulk = sub.add_parser("bulk", help="load one downloaded Binance aggTrades zip")
    bulk.add_argument("zip_path", type=Path)
    bulk.add_argument("--batch-id", type=int, default=1, help="batch number, as in the bash script")
    bulk.add_argument("--table", default="raw.agg_trades", help="target schema.table")
    bulk.add_argument("--stage", default="raw.agg_trades_stage", help="staging schema.table")

    agg = sub.add_parser("agg-trades", help="page through REST aggTrades and log each page (no database)")
    agg.add_argument("--symbol", default=None, help="default: first symbol in config.yaml")
    agg.add_argument("--from-id", type=int, default=None, help="default: newest trade id - 2500")
    agg.add_argument("--max-pages", type=int, default=3, help="stop after this many pages")

    ext = sub.add_parser("extract", help="land aggTrades pages in bronze, starting from the watermark")
    ext.add_argument("--symbol", default=None, help="default: first symbol in config.yaml")
    ext.add_argument("--from-id", type=int, default=None, help="override the watermark and start here")
    ext.add_argument("--max-pages", type=int, default=100, help="cap on pages per run (default 100)")
    ext.add_argument("--stop-at-id", type=int, default=None, help="stop after this trade id (inclusive)")

    sub.add_parser("exchangeinfo", help="land one exchangeInfo snapshot per configured symbol in bronze")

    ing = sub.add_parser(
        "ingest", help="extract to bronze, then load that run into raw (moves the watermark)"
    )
    ing.add_argument("--symbol", default=None, help="default: first symbol in config.yaml")
    ing.add_argument("--from-id", type=int, default=None, help="override the watermark and start here")
    ing.add_argument("--max-pages", type=int, default=100, help="cap on pages per run (default 100)")
    ing.add_argument("--stop-at-id", type=int, default=None, help="stop after this trade id (inclusive)")

    ld = sub.add_parser("load", help="re-load one run's pages from bronze into raw (no API calls)")
    ld.add_argument("--run-id", required=True, help="run_id of the extract run to load")
    ld.add_argument("--symbol", default=None, help="default: first symbol in config.yaml")
    ld.add_argument("--table", default="raw.binance_agg_trades", help="target schema.table")
    ld.add_argument("--no-watermark", action="store_true", help="side load: do not touch the watermark")
    val = sub.add_parser(
        "validate", help="freshness, volume and schema checks for one ingest run"
    )  ##we want to recognise this subcommand
    val.add_argument(
        "--symbol", default=None, help="default: first symbol in config.yaml"
    )  ##allow we specify it in the command line
    val.add_argument("--run-id", default=None, help="default: the latest aggTrades run for the symbol")
    bf = sub.add_parser("backfill", help="load downloaded daily bulk zips into raw.binance_agg_trades")
    bf.add_argument("--symbol", default=None, help="default: first symbol in config.yaml")
    bf.add_argument("--start", type=date.fromisoformat, required=True, help="first day, YYYY-MM-DD")
    bf.add_argument("--end", type=date.fromisoformat, required=True, help="last day (inclusive), YYYY-MM-DD")
    bf.add_argument(
        "--data-dir", type=Path, default=DEFAULT_DATA_DIR, help="where the zips are (default: data/binance)"
    )
    li = sub.add_parser(
        "load-instruments", help="apply exchangeInfo snapshots in bronze to gold.dim_instrument (SCD2)"
    )
    li.add_argument(
        "--page-id", type=int, default=None, help="one bronze page; default: every pending snapshot"
    )
    bg = sub.add_parser("build-gold", help="rebuild UTC days of gold.fact_trade and gold.fact_market_minute")
    when = bg.add_mutually_exclusive_group(required=True)
    when.add_argument("--day", type=date.fromisoformat, help="one UTC day, YYYY-MM-DD")
    when.add_argument("--start", type=date.fromisoformat, help="first UTC day of a range (with --end)")
    bg.add_argument("--end", type=date.fromisoformat, help="last UTC day of the range, inclusive")
    bg.add_argument("--symbol", default=None, help="default: first symbol in config.yaml")
    qg = sub.add_parser("quality-gate", help="run quality/checks.yml for one built day; exit 1 if it blocks")
    qg.add_argument("--day", type=date.fromisoformat, required=True, help="one UTC day, YYYY-MM-DD")
    qg.add_argument("--symbol", default=None, help="default: first symbol in config.yaml")
    pb = sub.add_parser(
        "publish", help="let readers of mart.* see a built day; refuses unless its gate passed"
    )
    pb.add_argument("--day", type=date.fromisoformat, required=True, help="one UTC day, YYYY-MM-DD")
    pb.add_argument("--symbol", default=None, help="default: first symbol in config.yaml")
    dd = sub.add_parser("find-dirty-days", help="published days whose inputs have changed; exit 1 if any")
    dd.add_argument("--symbol", default=None, help="default: all symbols")
    dd.add_argument("--start", type=date.fromisoformat, default=None, help="first UTC day (default: all)")
    dd.add_argument("--end", type=date.fromisoformat, default=None, help="last UTC day, inclusive")
    return parser


def run_ingest(
    settings: Settings,
    symbol: str,
    run_id: str,
    from_id: int | None = None,
    max_pages: int = 100,
    stop_at_id: int | None = None,
) -> LoadResult:
    """extract (T029) then load (T030) under one run_id. Shared by the CLI and the Airflow DAG (T073).

    If extract fails part-way (429s exhausted, 418, outage), the pages it already
    landed are still loaded before the error is reported, so the watermark keeps
    the progress and the next run continues from there.
    """
    dsn = settings.dsn.get_secret_value()
    extract_error: WarehouseError | None = None
    with BinanceClient(settings.base_url, settings.http, settings.page_limit) as client:
        try:
            run_extract(
                client,
                dsn,
                symbol,
                run_id,
                from_id=from_id,
                max_pages=max_pages,
                stop_at_id=stop_at_id,
            )
        except WarehouseError as exc:
            extract_error = exc
            logger.warning("extract stopped early (%s); loading the pages that did land", exc)
    result = load_run(dsn, run_id, symbol)
    if extract_error is not None:
        raise extract_error
    return result


def show_agg_trades(settings: Settings, symbol: str, from_id: int | None, max_pages: int) -> None:
    """T028 demo: fetch a few pages through the client and log them. Writes nothing."""
    with BinanceClient(settings.base_url, settings.http, settings.page_limit) as client:
        if from_id is None:
            from_id = client.latest_agg_trade_id(symbol) - 2500
            logger.info("no --from-id given; starting 2500 trades back at %s", from_id)
        for n, page in enumerate(client.iter_agg_trades(symbol, from_id), start=1):
            if n == 1:
                logger.info("first row as Binance sent it: %s", page.rows[0])
            if n >= max_pages:
                logger.info("reached --max-pages=%s; stopping (no further requests are sent)", max_pages)
                break


def recorder(settings: Settings, args: argparse.Namespace, run_id: str):
    """record_run() for the commands in RECORDED, a do-nothing stand-in for the others."""
    if args.command not in RECORDED:
        return nullcontext(Run())
    return record_run(
        settings.dsn.get_secret_value(),
        run_id=run_id,
        task=args.command,
        day=getattr(args, "day", None),  # a --start/--end range has no single day
        symbol=None if args.command in ALL_SYMBOLS else args.symbol or settings.symbols[0],
    )


def dispatch(args: argparse.Namespace, settings: Settings, run_id: str, run: Run) -> int:
    """Run one command and report its row counts to `run`. Returns the exit code."""
    if args.command == "show-config":
        print(settings.model_dump_json(indent=2))
        print("dsn:", settings.dsn)  # prints ********** - proof the secret stays hidden
    elif args.command == "bulk":
        load_zip(
            args.zip_path,
            settings.dsn.get_secret_value(),
            batch_id=args.batch_id,
            target=args.table,
            stage=args.stage,
        )
    elif args.command == "agg-trades":
        show_agg_trades(settings, args.symbol or settings.symbols[0], args.from_id, args.max_pages)
    elif args.command == "extract":
        with BinanceClient(settings.base_url, settings.http, settings.page_limit) as client:
            run_extract(
                client,
                settings.dsn.get_secret_value(),
                args.symbol or settings.symbols[0],
                run_id,
                from_id=args.from_id,
                max_pages=args.max_pages,
                stop_at_id=args.stop_at_id,
            )
    elif args.command == "exchangeinfo":
        with BinanceClient(settings.base_url, settings.http, settings.page_limit) as client:
            run.rows(
                wrote=run_exchange_info(client, settings.dsn.get_secret_value(), settings.symbols, run_id)
            )
    elif args.command == "ingest":
        loaded = run_ingest(
            settings,
            args.symbol or settings.symbols[0],
            run_id,
            from_id=args.from_id,
            max_pages=args.max_pages,
            stop_at_id=args.stop_at_id,
        )
        run.rows(read=loaded.offered, wrote=loaded.inserted)
    elif args.command == "load":
        loaded = load_run(
            settings.dsn.get_secret_value(),
            args.run_id,
            args.symbol or settings.symbols[0],
            target=args.table,
            advance_watermark=not args.no_watermark,
        )
        run.rows(read=loaded.offered, wrote=loaded.inserted)
    elif args.command == "backfill":
        days = run_backfill(
            settings.dsn.get_secret_value(),
            args.symbol or settings.symbols[0],
            args.start,
            args.end,
            args.data_dir,
        )
        run.rows(read=sum(d.offered for d in days), wrote=sum(d.inserted for d in days))
    elif args.command == "load-instruments":
        applied = [r for r in run_scd2(settings.dsn.get_secret_value(), args.page_id) if not r.skipped]
        run.rows(read=sum(r.symbols for r in applied), wrote=sum(r.new + r.changed for r in applied))

    elif args.command == "build-gold":
        if args.day is not None:
            if args.end is not None:
                raise PermanentError("--end goes with --start, not with --day")
            start = end = args.day
        elif args.end is None:
            raise PermanentError("--start needs --end")
        else:
            start, end = args.start, args.end
        built = run_build_gold(
            settings.dsn.get_secret_value(), start, end, args.symbol or settings.symbols[0], run_id
        )
        trades = sum(r.trades for r in built)
        run.rows(read=trades, wrote=trades + sum(r.minutes for r in built))

    elif args.command == "quality-gate":
        results = run_quality_gate(
            settings.dsn.get_secret_value(), args.symbol or settings.symbols[0], args.day, run_id
        )
        print(format_summary(run_id, results))
        if blocked := [r.check for r in blocking(results)]:
            raise PermanentError(f"quality gate blocked by {', '.join(blocked)}")

    elif args.command == "publish":
        symbol = args.symbol or settings.symbols[0]
        print(f"{symbol} {args.day}: {publish_day(settings.dsn.get_secret_value(), symbol, args.day)}")

    elif args.command == "find-dirty-days":
        checked, dirty = find_dirty_days(settings.dsn.get_secret_value(), args.symbol, args.start, args.end)
        run.rows(read=checked, wrote=len(dirty))
        print(format_dirty_days(checked, dirty))
        return 1 if dirty else 0

    elif args.command == "validate":
        used_run, results = validate_run(
            settings.dsn.get_secret_value(), args.symbol or settings.symbols[0], args.run_id
        )
        print(format_summary(used_run, results))
        failed = [r.check for r in results if r.status == FAIL]
        if failed:
            logger.error("command=validate: failed checks %s", failed)
            return 1
    return 0


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)

    try:
        settings = get_settings()
    except ValidationError as exc:
        # include_input=False: never echo the values back - they may contain passwords
        print("Configuration error - check .env and config.yaml:", file=sys.stderr)
        for err in exc.errors(include_input=False, include_url=False):
            field = ".".join(str(part) for part in err["loc"])
            print(f"  {field}: {err['msg']}", file=sys.stderr)
        return 2

    run_id = new_run_id()
    setup_logging(run_id, settings.log_level)
    logger.info("command=%s started", args.command)

    try:
        with recorder(settings, args, run_id) as run:
            code = dispatch(args, settings, run_id, run)
    except WarehouseError as exc:
        logger.error("command=%s failed: %s", args.command, exc)
        return 1

    if code == 0:
        logger.info("command=%s finished", args.command)
    return code


if __name__ == "__main__":
    sys.exit(main())
