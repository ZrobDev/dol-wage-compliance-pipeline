from pathlib import Path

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
