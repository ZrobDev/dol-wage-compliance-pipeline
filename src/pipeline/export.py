"""The public aggregate behind the Tableau Public chart, as a CSV and a Google Sheet.

ADR 0002: aggregates only, small cells withheld. ADR 0006: Tableau Public refreshes on its own
only from Google Sheets (every 24 hours), so the Sheet is what keeps the chart current.
"""

import csv
import json
import os
import tempfile
import time
from collections.abc import Callable
from decimal import Decimal
from pathlib import Path

import httpx
from google.auth import crypt, jwt

EXIT_UNSAFE = 5
SMALL_CELL = 3  # same threshold as dbt/models/marts/agg_industry_state_year.sql
MEASURES = ("case_violations", "employees_due_back_wages", "back_wages_agreed", "cmp_assessed")
SHEETS = "https://sheets.googleapis.com/v4/spreadsheets"
SCOPE = "https://www.googleapis.com/auth/spreadsheets"
TAB = "agg_industry_state_year"  # the Sheet's tab must carry this name

Sheet = Callable[[list[str], list[tuple]], None]


class ExportError(Exception):
    exit_code = EXIT_UNSAFE


def check_small_cells(header: list[str], rows: list[tuple]) -> None:
    """Re-check the small-cell rule on the exact rows being published; the dbt test may not have run."""
    col = {name: i for i, name in enumerate(header)}
    missing = {"cases", "is_suppressed", *MEASURES} - col.keys()
    if missing:
        raise ExportError(f"export refused: columns missing from the aggregate: {sorted(missing)}")
    for row in rows:
        suppressed = row[col["is_suppressed"]]
        if (row[col["cases"]] < SMALL_CELL) != suppressed:
            raise ExportError(f"export refused: cell {row[:4]} has is_suppressed={suppressed}")
        if suppressed and any(row[col[m]] is not None for m in MEASURES):
            raise ExportError(f"export refused: suppressed cell {row[:4]} carries a measure")


def write_csv(header: list[str], rows: list[tuple], path: Path) -> None:
    """Write via a temp file and rename, so a failed run leaves the previous file intact."""
    path.parent.mkdir(exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.")
    try:
        with os.fdopen(fd, "w", newline="") as handle:
            writer = csv.writer(handle)
            writer.writerow(header)
            writer.writerows(rows)
        os.replace(tmp, path)
    except BaseException:
        Path(tmp).unlink(missing_ok=True)
        raise


def sheet_token(client: httpx.Client, key_json: str) -> str:
    """Trade a service-account key for an access token (OAuth 2.0 JWT bearer grant)."""
    info = json.loads(key_json)
    now = int(time.time())
    claims = {
        "iss": info["client_email"],
        "scope": SCOPE,
        "aud": info["token_uri"],
        "iat": now,
        "exp": now + 600,
    }
    assertion = jwt.encode(crypt.RSASigner.from_service_account_info(info), claims).decode()
    response = client.post(
        info["token_uri"],
        data={"grant_type": "urn:ietf:params:oauth:grant-type:jwt-bearer", "assertion": assertion},
    )
    response.raise_for_status()
    return response.json()["access_token"]


def _cell(value):
    if value is None:
        return ""
    return float(value) if isinstance(value, Decimal) else value


def write_sheet(
    client: httpx.Client, token: str, sheet_id: str, header: list[str], rows: list[tuple]
) -> None:
    """Replace the tab's rows in one write, padded with empty rows down to the old length.

    One PUT, never a clear: a clear is a second call, and a failure between the two would leave
    an empty Sheet that Tableau Public publishes; a clear that starts below the grid's last row
    is also an error. An empty string sets a cell to empty (Sheets API, ValueRange).
    """
    url = f"{SHEETS}/{sheet_id}/values"
    auth = {"Authorization": f"Bearer {token}"}
    current = client.get(f"{url}/{TAB}!A:A", headers=auth)
    current.raise_for_status()
    old_length = len(current.json().get("values", []))
    values = [header, *([_cell(v) for v in row] for row in rows)]
    values += [[""] * len(header)] * max(0, old_length - len(values))
    client.put(
        f"{url}/{TAB}!A1", params={"valueInputOption": "RAW"}, json={"values": values}, headers=auth
    ).raise_for_status()


def google_sheet(sheet_id: str, key_json: str) -> Sheet:
    """The Sheet as an export destination."""

    def write(header: list[str], rows: list[tuple]) -> None:
        with httpx.Client(timeout=60) as client:
            write_sheet(client, sheet_token(client, key_json), sheet_id, header, rows)

    return write


def export(source, path: Path, sheet: Sheet | None = None) -> int:
    """Read the aggregate, check every small cell, then write the CSV and the Sheet.

    The only way to write either. `source` is the warehouse adapter (`warehouse.DuckDB`).
    Return the number of rows written.
    """
    header, rows = source.aggregate()
    check_small_cells(header, rows)
    write_csv(header, rows, path)
    if sheet is not None:
        sheet(header, rows)
    return len(rows)
