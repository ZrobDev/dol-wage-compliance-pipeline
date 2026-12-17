from pathlib import Path

import duckdb

_RAW_DDL = (
    "CREATE SCHEMA IF NOT EXISTS raw",
    (
        "CREATE TABLE IF NOT EXISTS raw.whd_enforcement (payload JSON, source_file VARCHAR, "
        "file_row BIGINT, loaded_at TIMESTAMP DEFAULT current_timestamp)"
    ),
    # Stands in for COPY's load history: page names are content-hashed, so a name seen before
    # is the same data, and changed data arrives under a new name (ADR 0005, ADR 0006).
    (
        "CREATE TABLE IF NOT EXISTS raw.loaded_files (name VARCHAR PRIMARY KEY, rows BIGINT, "
        "loaded_at TIMESTAMP DEFAULT current_timestamp)"
    ),
)


class DuckDB:
    """The production adapter for `ingest.Warehouse` since the Snowflake trial ended (ADR 0006).

    It holds only the file's path. Each call opens the file and closes it again: DuckDB allows
    one read-write process per file, so ingest must never hold it while dbt needs it, and
    nothing stays open through a fetch that can run for hours.
    """

    def __init__(self, path: Path) -> None:
        self.path = path

    def _connect(self, read_only: bool = False) -> duckdb.DuckDBPyConnection:
        # An explicit limit, so DuckDB spills to disk inside the container's memory instead of
        # sizing itself to the host's RAM and getting OOM-killed. dbt/profiles.yml sets the same.
        # The spill goes to DuckDB's default, whd.duckdb.tmp beside the file on the state volume.
        config = {"memory_limit": "1GB"}
        return duckdb.connect(str(self.path), read_only=read_only, config=config)

    def watermark(self) -> str | None:
        if not self.path.exists():
            return None
        with self._connect(read_only=True) as conn:
            try:
                row = conn.execute(
                    "SELECT strftime(max(try_cast(json_extract_string(payload, 'load_dt') "
                    "AS TIMESTAMP)), '%Y-%m-%dT%H:%M:%S') FROM raw.whd_enforcement"
                ).fetchone()
            except duckdb.CatalogException:
                return None
        return row[0] if row else None

    def load(self, page_files: list[Path]) -> int:
        """Load the page files not loaded before, in one transaction; return the rows loaded."""
        self.path.parent.mkdir(parents=True, exist_ok=True)
        rows = 0
        with self._connect() as conn:
            for statement in _RAW_DDL:
                conn.execute(statement)
            conn.execute("BEGIN")
            try:
                for path in page_files:
                    if conn.execute(
                        "SELECT 1 FROM raw.loaded_files WHERE name = ?", [path.name]
                    ).fetchone():
                        continue
                    conn.execute(
                        "INSERT INTO raw.whd_enforcement (payload, source_file, file_row) "
                        "SELECT json, ?, row_number() OVER () "
                        "FROM read_json_objects(?, format = 'array')",
                        [path.name, str(path.resolve())],
                    )
                    (count,) = conn.execute(
                        "SELECT count(*) FROM raw.whd_enforcement WHERE source_file = ?",
                        [path.name],
                    ).fetchone()
                    conn.execute(
                        "INSERT INTO raw.loaded_files (name, rows) VALUES (?, ?)",
                        [path.name, count],
                    )
                    rows += count
                conn.execute("COMMIT")
            except BaseException:
                conn.execute("ROLLBACK")
                raise
        return rows

    def aggregate(self) -> tuple[list[str], list[tuple]]:
        with self._connect(read_only=True) as conn:
            cursor = conn.execute(
                "SELECT * FROM marts.agg_industry_state_year "
                "ORDER BY sector_code, state_code, fiscal_year"
            )
            return [column[0] for column in cursor.description], cursor.fetchall()
