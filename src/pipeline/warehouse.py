from pathlib import Path

import duckdb
import snowflake.connector
from cryptography.hazmat.primitives import serialization

from pipeline.secrets import secret


def connect():
    private_key = serialization.load_pem_private_key(
        secret("SNOWFLAKE_PRIVATE_KEY").encode(), password=None
    )
    return snowflake.connector.connect(
        account=secret("SNOWFLAKE_ACCOUNT"),
        user=secret("SNOWFLAKE_USER"),
        private_key=private_key.private_bytes(
            serialization.Encoding.DER,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        ),
        authenticator="SNOWFLAKE_JWT",
        role="WHD_PIPELINE",
        warehouse="WHD_WH",
        database="WHD",
        schema="RAW",
    )


def fetch_aggregate(conn) -> tuple[list[str], list[tuple]]:
    with conn.cursor() as cursor:
        cursor.execute(
            "SELECT * FROM WHD.MARTS.AGG_INDUSTRY_STATE_YEAR "
            "ORDER BY sector_code, state_code, fiscal_year"
        )
        header = [column[0].lower() for column in cursor.description]
        return header, cursor.fetchall()


class Snowflake:
    """The production adapter for `ingest.Warehouse`. The caller opens and closes the connection."""

    def __init__(self, conn) -> None:
        self.conn = conn

    def watermark(self) -> str | None:
        with self.conn.cursor() as cursor:
            cursor.execute(
                "SELECT TO_VARCHAR(MAX(payload:load_dt::TIMESTAMP_NTZ), "
                "'YYYY-MM-DD\"T\"HH24:MI:SS') FROM WHD.RAW.WHD_ENFORCEMENT"
            )
            row = cursor.fetchone()
        return row[0] if row else None

    def load(self, page_files: list[Path]) -> int:
        """PUT the page files to the stage, then COPY them in as few statements as possible.

        PUT runs on the client and needs no warehouse; only COPY wakes WHD_WH, so loading many
        pages in one COPY costs about a minute of warehouse time instead of one wake per page.
        Safe to rerun: PUT keeps a file that is already staged (re-uploading would change its
        checksum and COPY would treat it as new), and COPY's load history then skips it.
        """
        rows = 0
        with self.conn.cursor() as cursor:
            for path in page_files:
                absolute_path = path.resolve().as_posix().replace("'", "\\'")
                cursor.execute(
                    f"PUT 'file://{absolute_path}' @WHD.RAW.WHD_STAGE/whd/ "
                    "AUTO_COMPRESS=FALSE SOURCE_COMPRESSION=GZIP OVERWRITE=FALSE"
                )
            for start in range(0, len(page_files), 1000):  # COPY accepts at most 1,000 FILES
                names = ", ".join(f"'{path.name}'" for path in page_files[start : start + 1000])
                cursor.execute(
                    "COPY INTO WHD.RAW.WHD_ENFORCEMENT (payload, source_file, file_row) "
                    "FROM (SELECT $1, METADATA$FILENAME, METADATA$FILE_ROW_NUMBER "
                    "FROM @WHD.RAW.WHD_STAGE/whd/) "
                    f"FILES = ({names}) "
                    "FILE_FORMAT = (TYPE = JSON STRIP_OUTER_ARRAY = TRUE COMPRESSION = GZIP) "
                    "FORCE = FALSE"
                )
                columns = [column.name.lower() for column in cursor.description]
                if "rows_loaded" in columns:  # with nothing new to load, COPY returns only a status
                    index = columns.index("rows_loaded")
                    rows += sum(int(row[index]) for row in cursor.fetchall())
        return rows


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
