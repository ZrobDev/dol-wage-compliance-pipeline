import argparse
import logging
import os
import sys
from pathlib import Path

import httpx

from pipeline import state, warehouse
from pipeline.export import ExportError, export, google_sheet
from pipeline.ingest import IngestError, ingest, load_pending
from pipeline.secrets import secret
from pipeline.state import StateDirError


def main(argv=None) -> int:
    logging.basicConfig(level=logging.INFO)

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
        "to disk first and loads them in one pass at the end (ADR 0005)",
    )
    ingest_parser.add_argument(
        "--empty-exit-code",
        type=int,
        default=None,
        help="exit with this code when the run fetched and loaded nothing (a quiet week), so a "
        "scheduler can skip what follows; default: exit 0",
    )
    load = subcommands.add_parser(
        "load", help="load every page file in the state dir that the warehouse has not loaded yet"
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
        "Tableau Public chart, and to the Google Sheet when WHD_SHEET_ID is set; refuses "
        "(exit 5) if a small cell carries figures",
    )
    export.add_argument(
        "--state-dir",
        type=Path,
        default=None,
        help="checkpoint and page files; default $PIPELINE_STATE_DIR (absolute, provisioned volume with its marker), else ./state",
    )
    args = parser.parse_args(argv)

    try:
        with state.open(args.state_dir) as sd:
            return _dispatch(args, sd)
    except (StateDirError, ExportError) as error:
        print(error, file=sys.stderr)
        return error.exit_code


def _dispatch(args: argparse.Namespace, sd: state.StateDir) -> int:
    # The adapter opens the file for each call and closes it again (ADR 0006).
    store = warehouse.DuckDB(sd.warehouse)

    if args.command == "export":
        path = sd.path / "exports" / "agg_industry_state_year.csv"
        sheet_id = os.environ.get("WHD_SHEET_ID", "").strip()
        sheet = google_sheet(sheet_id, secret("GOOGLE_SA_KEY")) if sheet_id else None
        rows = export(store, path, sheet)
        print(f"rows={rows} path={path} sheet={'written' if sheet else 'off'}")
        return 0

    if args.command == "load":
        files, loaded = load_pending(store, sd)
        print(f"files={files} newly_loaded_rows={loaded}")
        return 0

    api_key = secret("DOL_API_KEY")
    try:
        with httpx.Client(timeout=120) as client:
            outcome = ingest(
                client,
                store,
                api_key=api_key,
                state=sd,
                full=args.full,
                page_pause=args.page_pause,
            )
    except IngestError as error:
        print(error, file=sys.stderr)
        return 2

    # whd_weekly's ping_ok sends this last stdout line (the BashOperator's XCom) as the ping body.
    print(
        f"pages={outcome.pages} fetched={outcome.fetched} loaded={outcome.loaded} "
        f"since={outcome.since or 'full'}"
    )
    if args.empty_exit_code is not None and outcome.quiet:
        return args.empty_exit_code
    return 0
