# 0006: DuckDB replaces Snowflake after the trial

- Status: accepted; built in M3
- Date: 2026-12-17
- Supersedes: ADR 0001

## Context

The pipeline ran on a Snowflake trial account. The trial ended in December 2026. The last weekly run that reached Snowflake was 2026-12-14. Per Snowflake's documentation, an expired trial account is suspended: you can still log in, but you can't run a warehouse, load data or query. Reactivating it means adding a credit card and moving to a paid account.

There were three options:
- **Pay for Snowflake.** At the measured rates this stays inside the 2-credit cap of ADR 0001, but it is a recurring bill for a portfolio project.
- **Freeze.** Keep the code and stop the runs.
- **Replace the warehouse** with a free one.

The source is small (about 370,000 cases, loaded about quarterly), so it doesn't need a cloud warehouse.

## Decision

- **Warehouse: DuckDB.** It is one database file on a durable volume on the homelab host, never in a container's writable layer (the same rule as ADR 0004).
  - The file sits inside the state directory, at `warehouse/whd.duckdb`. It inherits what ADR 0004 already proves there: the durable volume, the marker check, and the one-writer lock. A sibling location would have needed a second mount, marker and deploy contract. (Amended before the build; the first draft put it beside.)
- **A DuckDB adapter at the existing `Warehouse` seam** (`watermark`, `load`).
  - **Load history.** COPY's load history is replaced by a `loaded_files` table keyed on the page file name. Names are content-hashed, so the ADR 0005 rule carries over unchanged: an identical page is skipped and changed data loads.
  - **Connection lifetime.** DuckDB allows one read-write process per file. The adapter opens a connection for each operation and closes it afterwards, so ingest never holds the file while dbt needs it.
  - **Tests.** The in-memory test adapter stays, so the seam keeps two adapters.
- **dbt on `dbt-duckdb`.** The staging models are ported from Snowflake's VARIANT syntax to DuckDB's JSON functions. The marts and the dbt tests stay.
- **RAW is reloaded from the page files** on the state volume with `pipeline load`. No 6-hour API backfill is needed while those files are kept.
- **Tableau Public refreshes from a Google Sheet.**
  - `pipeline export` writes the checked aggregate to the Sheet through a service account. Tableau Public refreshes automatically only from Google Sheets.
  - ADR 0002 is unchanged: only aggregates leave, and the small-cell check runs before any write.
- **The Snowflake adapter, `dbt-snowflake`, the connector and `infra/snowflake/` are deleted** when the DuckDB adapter lands. Git history and ADR 0001 keep the record.
- **Dependencies.** The new pins (`duckdb`, `dbt-duckdb`, the Sheets client) are chosen when M3 is built, at least two weeks old (`AGENTS.md`).

## Consequences

- No warehouse bill. The cost incident behind ADR 0005 can't recur. The one-pass load stays anyway, because it is also the simplest load path.
- One writer at a time now applies to the warehouse as well as the state directory. The DAG already runs one run at a time (`max_active_runs=1`), and ingest and dbt run in sequence.
- Anyone who wants Snowflake back writes a Snowflake adapter at the same seam. M6 plans that as an overlay for a company deployment.
- Until M3 ships, the weekly DAG and its healthchecks.io checks stay paused (`infra/airflow/README.md`).
