import argparse
import logging
import sys
from pathlib import Path

import httpx

from pipeline import warehouse
from pipeline.export import ExportError, check_small_cells, write_csv
from pipeline.ingest import IngestError, ingest, load_pending
from pipeline.secrets import secret
from pipeline.state import StateDirError, exclusive, resolve_state_dir


def main(argv=None) -> int:
    logging.basicConfig(level=logging.INFO)
    logging.getLogger("snowflake.connector").setLevel(logging.WARNING)

    parser = argparse.ArgumentParser()
    subcommands = parser.add_subparsers(dest="command", required=True)
    ingest_parser = subcommands.add_parser("ingest")
    ingest_parser.add_argument(
        "--full",
        action="store_true",
        help="ignore the load_dt watermark and pull every record; an interrupted full run "
        "resumes from its checkpoint (delete whd_checkpoint.json in the state dir to start from zero)",
    )
    ingest_parser.add_argument(
        "--state-dir",
        type=Path,
        default=None,
        help="checkpoint and page files; default $PIPELINE_STATE_DIR (absolute, provisioned volume with its marker), else ./state",
    )
    ingest_parser.add_argument("--page-pause", type=float, default=3.0)
    ingest_parser.add_argument(
        "--defer-load",
        action="store_true",
        help="no-op, kept so existing commands still parse: ingest always writes every page "
        "to disk first and loads them in one COPY at the end (ADR 0005)",
    )
    ingest_parser.add_argument(
        "--empty-exit-code",
        type=int,
        default=None,
        help="exit with this code when the run fetched and loaded nothing (a quiet week), so a "
        "scheduler can skip what follows; default: exit 0",
    )
    load = subcommands.add_parser(
        "load", help="load every page file in the state dir that Snowflake has not loaded yet"
    )
    load.add_argument(
        "--state-dir",
        type=Path,
        default=None,
        help="checkpoint and page files; default $PIPELINE_STATE_DIR (absolute, provisioned volume with its marker), else ./state",
    )
    export = subcommands.add_parser(
        "export",
        help="write agg_industry_state_year to <state dir>/exports/ as the CSV for the "
        "Tableau Public chart; refuses (exit 5) if a small cell carries figures",
    )
    export.add_argument(
        "--state-dir",
        type=Path,
        default=None,
        help="checkpoint and page files; default $PIPELINE_STATE_DIR (absolute, provisioned volume with its marker), else ./state",
    )
    args = parser.parse_args(argv)

    try:
        args.state_dir = resolve_state_dir(args.state_dir)
        with exclusive(args.state_dir):
            return _dispatch(args)
    except (StateDirError, ExportError) as error:
        print(error, file=sys.stderr)
        return error.exit_code


def _dispatch(args: argparse.Namespace) -> int:

    if args.command == "export":
        conn = warehouse.connect()
        try:
            header, rows = warehouse.fetch_aggregate(conn)
        finally:
            conn.close()
        check_small_cells(header, rows)
        path = args.state_dir / "exports" / "agg_industry_state_year.csv"
        write_csv(header, rows, path)
        print(f"rows={len(rows)} path={path}")
        return 0

    if args.command == "load":
        conn = warehouse.connect()
        try:
            files, loaded = load_pending(warehouse.Snowflake(conn), args.state_dir)
        finally:
            conn.close()
        print(f"files={files} newly_loaded_rows={loaded}")
        return 0

    api_key = secret("DOL_API_KEY")
    conn = warehouse.connect()
    try:
        with httpx.Client(timeout=120) as client:
            outcome = ingest(
                client,
                warehouse.Snowflake(conn),
                api_key=api_key,
                state_dir=args.state_dir,
                full=args.full,
                page_pause=args.page_pause,
            )
    except IngestError as error:
        print(error, file=sys.stderr)
        return 2
    finally:
        conn.close()

    # whd_weekly's ping_ok sends this last stdout line (the BashOperator's XCom) as the ping body.
    print(
        f"pages={outcome.pages} fetched={outcome.fetched} loaded={outcome.loaded} "
        f"since={outcome.since or 'full'}"
    )
    if args.empty_exit_code is not None and outcome.quiet:
        return args.empty_exit_code
    return 0
