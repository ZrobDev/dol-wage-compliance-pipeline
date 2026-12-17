"""The DuckDB adapter for `ingest.Warehouse`, tested on a real database file (ADR 0006)."""

import gzip
from pathlib import Path

import duckdb
import pytest

from pipeline.state import StateDir
from pipeline.warehouse import DuckDB


def rows(start, count, load_dt="2026-01-01T00:00:00"):
    return [{"case_id": i, "load_dt": load_dt} for i in range(start, start + count)]


@pytest.fixture
def sd(tmp_path):
    return StateDir(tmp_path)


def loaded_names(db):
    with duckdb.connect(str(db.path), read_only=True) as conn:
        return sorted(
            name for (name,) in conn.execute("SELECT name FROM raw.loaded_files").fetchall()
        )


def raw_count(db):
    with duckdb.connect(str(db.path), read_only=True) as conn:
        return conn.execute("SELECT count(*) FROM raw.whd_enforcement").fetchone()[0]


def test_watermark_is_none_before_the_first_load(sd):
    db = DuckDB(sd.warehouse)
    assert db.watermark() is None
    assert not db.path.exists()  # reading the watermark creates nothing


def test_load_counts_rows_and_keeps_the_payload(sd):
    db = DuckDB(sd.warehouse)
    pages = [sd.write_page(None, 0, rows(0, 2)), sd.write_page(None, 2, rows(2, 1))]
    assert db.load(pages) == 3
    with duckdb.connect(str(db.path), read_only=True) as conn:
        got = conn.execute(
            "SELECT json_extract_string(payload, 'case_id'), source_file, file_row "
            "FROM raw.whd_enforcement ORDER BY source_file, file_row"
        ).fetchall()
    assert got == [("0", pages[0].name, 1), ("1", pages[0].name, 2), ("2", pages[1].name, 1)]


def test_reloading_the_same_files_loads_nothing(sd):
    db = DuckDB(sd.warehouse)
    pages = [sd.write_page(None, 0, rows(0, 2))]
    assert db.load(pages) == 2
    assert db.load(pages) == 0
    assert raw_count(db) == 2


def test_a_changed_page_gets_a_new_name_and_loads(sd):
    db = DuckDB(sd.warehouse)
    db.load([sd.write_page(None, 0, rows(0, 2))])
    changed = sd.write_page(None, 0, rows(0, 2, load_dt="2026-02-01T00:00:00"))
    assert db.load([changed]) == 2
    assert raw_count(db) == 4


def test_a_failed_load_loads_nothing(sd):
    db = DuckDB(sd.warehouse)
    good = sd.write_page(None, 0, rows(0, 2))
    bad = sd.path / "pages" / "whd_full_00000002_000000000000.json.gz"
    bad.write_bytes(gzip.compress(b"[{not json"))
    with pytest.raises(duckdb.Error):
        db.load([good, bad])
    db.load([])  # creates the tables if the failed run never got that far
    assert loaded_names(db) == []
    assert raw_count(db) == 0


def test_watermark_is_the_newest_load_dt_in_the_api_filter_format(sd):
    db = DuckDB(sd.warehouse)
    db.load(
        [
            sd.write_page(None, 0, rows(0, 1, load_dt="2026-11-03T00:18:04")),
            sd.write_page(None, 1, rows(1, 1, load_dt="2025-01-01T00:00:00")),
        ]
    )
    assert db.watermark() == "2026-11-03T00:18:04"


def test_aggregate_reads_the_mart_in_publish_order(sd):
    db = DuckDB(sd.warehouse)
    db.path.parent.mkdir(parents=True, exist_ok=True)
    with duckdb.connect(str(db.path)) as conn:
        conn.execute("CREATE SCHEMA marts")
        conn.execute(
            "CREATE TABLE marts.agg_industry_state_year AS SELECT * FROM (VALUES "
            "('23', 'TX', 2020, 7), ('11', 'CA', 2021, 4), ('11', 'CA', 2019, 5)) "
            "AS t(sector_code, state_code, fiscal_year, cases)"
        )
    header, got = db.aggregate()
    assert header == ["sector_code", "state_code", "fiscal_year", "cases"]
    assert got == [("11", "CA", 2019, 5), ("11", "CA", 2021, 4), ("23", "TX", 2020, 7)]


def test_dbt_profile_leaves_temp_directory_to_duckdb():
    # dbt-duckdb re-applies `settings` on every node; once a spill has used the temp directory,
    # DuckDB refuses to set it again, even to the same path, and every later node fails.
    import yaml

    profile = yaml.safe_load((Path(__file__).parents[1] / "dbt/profiles.yml").read_text())
    for name, target in profile["whd"]["outputs"].items():
        assert "temp_directory" not in target.get("settings", {}), name
