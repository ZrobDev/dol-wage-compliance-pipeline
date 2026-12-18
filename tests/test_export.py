import csv
import json
from decimal import Decimal

import duckdb
import httpx
import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from google.auth import jwt

from pipeline import cli, export, state
from pipeline.export import EXIT_UNSAFE
from pipeline.state import EXIT_LOCKED, StateDir

HEADER = [
    "sector_code",
    "sector_name",
    "state_code",
    "fiscal_year",
    "cases",
    "is_suppressed",
    "case_violations",
    "employees_due_back_wages",
    "back_wages_agreed",
    "cmp_assessed",
]
SMALL = ("44-45", "Retail Trade", "PA", 1984, 1, True, None, None, None, None)
BIG = ("23", "Construction, Inc. & Sons", "TX", 2020, 7, False, 12, 30, Decimal("1234.56"), 0)


# The mart's column types as dbt builds them on DuckDB: sums of DECIMAL(18, 2) are DECIMAL(38, 2).
def seed_mart(tmp_path, rows):
    """Build marts.agg_industry_state_year in the state dir's real DuckDB file."""
    types = ["VARCHAR", "VARCHAR", "VARCHAR", "INTEGER", "BIGINT", "BOOLEAN", "BIGINT", "BIGINT"]
    types += ["DECIMAL(38, 2)", "DECIMAL(38, 2)"]
    path = StateDir(tmp_path).warehouse
    path.parent.mkdir(parents=True)
    with duckdb.connect(str(path)) as conn:
        conn.execute("CREATE SCHEMA marts")
        columns = ", ".join(f"{name} {kind}" for name, kind in zip(HEADER, types, strict=True))
        conn.execute(f"CREATE TABLE marts.agg_industry_state_year ({columns})")
        conn.executemany(
            f"INSERT INTO marts.agg_industry_state_year VALUES ({', '.join('?' * len(HEADER))})",
            rows,
        )


@pytest.fixture(autouse=True)
def no_sheet(monkeypatch):
    """No test here reaches Google: the Sheet is off unless a test turns it on."""
    monkeypatch.delenv("WHD_SHEET_ID", raising=False)


def out(tmp_path):
    return tmp_path / "exports" / "agg_industry_state_year.csv"


def test_export_writes_the_chart_csv_with_small_cells_blank(tmp_path, monkeypatch):
    seed_mart(tmp_path, [SMALL, BIG])
    assert cli.main(["export", "--state-dir", str(tmp_path)]) == 0
    with out(tmp_path).open(newline="") as handle:
        assert list(csv.reader(handle)) == [
            HEADER,
            # Publish order: sector_code, state_code, fiscal_year (warehouse.DuckDB.aggregate).
            [
                "23",
                "Construction, Inc. & Sons",
                "TX",
                "2020",
                "7",
                "False",
                "12",
                "30",
                "1234.56",
                "0.00",
            ],
            ["44-45", "Retail Trade", "PA", "1984", "1", "True", "", "", "", ""],
        ]


SMALL_NOT_SUPPRESSED = ("44-45", "Retail Trade", "PA", 1984, 2, False, 1, 1, Decimal(10), 0)
SUPPRESSED_WITH_FIGURE = (
    "44-45",
    "Retail Trade",
    "PA",
    1984,
    1,
    True,
    None,
    None,
    Decimal(10),
    None,
)
BIG_SUPPRESSED = ("23", "Construction", "TX", 2020, 7, True, None, None, None, None)


@pytest.mark.parametrize(
    "bad",
    [
        pytest.param(SMALL_NOT_SUPPRESSED, id="small-not-suppressed"),
        pytest.param(SUPPRESSED_WITH_FIGURE, id="suppressed-with-figure"),
        pytest.param(BIG_SUPPRESSED, id="big-suppressed"),
    ],
)
def test_export_refuses_a_row_that_breaks_the_small_cell_rule(tmp_path, monkeypatch, capsys, bad):
    out(tmp_path).parent.mkdir()
    out(tmp_path).write_text("previous export\n")
    seed_mart(tmp_path, [BIG, bad])
    assert cli.main(["export", "--state-dir", str(tmp_path)]) == EXIT_UNSAFE
    assert "export refused" in capsys.readouterr().err
    assert out(tmp_path).read_text() == "previous export\n"
    assert [p.name for p in out(tmp_path).parent.iterdir()] == ["agg_industry_state_year.csv"]


def test_export_exits_locked_before_connecting(tmp_path, monkeypatch):
    monkeypatch.setattr(
        cli.warehouse, "DuckDB", lambda path: pytest.fail("opened the warehouse while locked")
    )
    with state.open(tmp_path):
        assert cli.main(["export", "--state-dir", str(tmp_path)]) == EXIT_LOCKED


def test_refused_export_sends_nothing_to_the_sheet(tmp_path, monkeypatch):
    calls = []
    monkeypatch.setenv("WHD_SHEET_ID", "sheet-id")
    monkeypatch.setenv("GOOGLE_SA_KEY", "{}")
    monkeypatch.setattr(cli, "google_sheet", lambda *a: lambda *b: calls.append(b))
    seed_mart(tmp_path, [BIG, SMALL_NOT_SUPPRESSED])
    assert cli.main(["export", "--state-dir", str(tmp_path)]) == EXIT_UNSAFE
    assert calls == []


def test_export_writes_the_sheet_when_configured(tmp_path, monkeypatch, capsys):
    calls = []
    monkeypatch.setenv("WHD_SHEET_ID", "sheet-id")
    monkeypatch.setenv("GOOGLE_SA_KEY", "key-json")
    monkeypatch.setattr(
        cli, "google_sheet", lambda sheet_id, key: lambda h, r: calls.append((sheet_id, key, h, r))
    )
    seed_mart(tmp_path, [SMALL, BIG])
    assert cli.main(["export", "--state-dir", str(tmp_path)]) == 0
    assert [(c[0], c[1], c[2], len(c[3])) for c in calls] == [("sheet-id", "key-json", HEADER, 2)]
    assert out(tmp_path).exists()
    assert capsys.readouterr().out.strip().endswith("sheet=written")


def sheets_api(responses):
    """A fake Google: answers each request in turn and records it."""
    seen = []

    def handle(request):
        seen.append(request)
        status, body = responses[len(seen) - 1]
        return httpx.Response(status, json=body)

    return httpx.Client(transport=httpx.MockTransport(handle)), seen


def test_write_sheet_replaces_every_row_in_one_put():
    old_column = {"values": [["sector_code"], ["11"], ["21"], ["22"], ["23"], ["31-33"]]}
    client, seen = sheets_api([(200, old_column), (200, {})])
    export.write_sheet(client, "tok", "sid", HEADER, [BIG, SMALL])
    read, put = seen
    assert read.method == "GET"
    assert read.url.path == "/v4/spreadsheets/sid/values/agg_industry_state_year!A:A"
    assert put.method == "PUT"
    assert put.url.path == "/v4/spreadsheets/sid/values/agg_industry_state_year!A1"
    assert put.url.params["valueInputOption"] == "RAW"
    assert put.headers["authorization"] == "Bearer tok"
    values = json.loads(put.content)["values"]
    assert values[0] == HEADER
    assert values[1] == [
        "23",
        "Construction, Inc. & Sons",
        "TX",
        2020,
        7,
        False,
        12,
        30,
        1234.56,
        0,
    ]
    assert values[2] == ["44-45", "Retail Trade", "PA", 1984, 1, True, "", "", "", ""]
    # Six old rows, three new: the rest are blanked in the same write, never by a second call.
    assert values[3:] == [[""] * len(HEADER)] * 3


def test_write_sheet_on_an_empty_tab_sends_no_padding():
    client, seen = sheets_api([(200, {}), (200, {})])
    export.write_sheet(client, "tok", "sid", HEADER, [BIG])
    assert len(json.loads(seen[1].content)["values"]) == 2


def test_failed_write_is_the_only_write():
    client, seen = sheets_api([(200, {}), (500, {})])
    with pytest.raises(httpx.HTTPStatusError):
        export.write_sheet(client, "tok", "sid", HEADER, [BIG])
    assert [r.method for r in seen] == ["GET", "PUT"]


def test_sheet_token_exchanges_a_signed_assertion():
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    pem = key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    ).decode()
    info = {
        "client_email": "sa@example.iam.gserviceaccount.com",
        "private_key": pem,
        "private_key_id": "kid",
        "token_uri": "https://oauth2.example/token",
    }
    client, seen = sheets_api([(200, {"access_token": "tok"})])
    assert export.sheet_token(client, json.dumps(info)) == "tok"
    (request,) = seen
    form = dict(httpx.QueryParams(request.content.decode()))
    assert form["grant_type"] == "urn:ietf:params:oauth:grant-type:jwt-bearer"
    claims = jwt.decode(
        form["assertion"],
        certs=key.public_key().public_bytes(
            serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo
        ),
        audience=info["token_uri"],
    )
    assert claims["iss"] == info["client_email"]
    assert claims["scope"] == "https://www.googleapis.com/auth/spreadsheets"
