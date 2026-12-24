# dol-wage-compliance-pipeline

A data pipeline over the U.S. Department of Labor Wage and Hour Division (WHD) enforcement data. It answers three questions: which industries and states see wage-law violations, how much back pay is owed, and how that changes over time.

**Status: M1 and M2 done; M3 in progress.** The Snowflake trial ended in December 2026 and the account is suspended. Since 2026-12-17 the warehouse is DuckDB on the homelab, with no warehouse bill (ADR 0006): a full API backfill rebuilt RAW, and the full-load numbers below matched exactly.
- **Data loaded:** every WHD enforcement case (370,964 cases, FY2005 onward), in DuckDB on the homelab.
- **Models:** a deduplicated staging layer and a star schema, 41 dbt tests.
- **Public output:** one public aggregate and [one chart on Tableau Public](https://public.tableau.com/views/BackwagesowedbyindustryDOLWHD/BackwagesowedbyindustryDOLWHD).
- **Orchestration:** a weekly Airflow DAG on a homelab Docker host runs the incremental ingest and every dbt model, with alerts on healthchecks.io (`infra/airflow/`). It ran on Snowflake through 2026-12-14 and on DuckDB from 2026-12-17.

## Architecture

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/architecture/architecture-dark.png">
  <img alt="Architecture: the DOL WHD API feeds the pipeline CLI on a homelab Docker host, which writes page files to a state volume and COPYs them into Snowflake RAW; Airflow runs the ingest and, through Cosmos, dbt, which builds the public aggregate; a manual export writes the CSV that is uploaded to Tableau Public. Doppler supplies secrets and Airflow pings healthchecks.io." src="docs/architecture/architecture.png">
</picture>

The diagram shows the Snowflake build that ran until the trial ended; the flow below is the DuckDB build that replaces it (ADR 0006). Only RAW and the dbt adapter changed.

Source: `docs/architecture/architecture.src.html`, built with the [stack-diagram](https://github.com/caru-ini/stack-diagram) skill. Icons: svgl, gilbarbara/logos, Lucide, DopplerHQ; brand logos are their owners' trademarks.

```
Airflow 3 + Cosmos  (weekly DAG on a homelab Docker host; secrets from Doppler as /run/secrets; pings healthchecks.io)
DOL WHD API  (key in the query string, 6 MB response cap, ~10 requests per 15 min)
  -> pipeline ingest   Python + httpx: 1,500-row pages, backoff on 429, 502, 503 and 504, resumable checkpoint,
                       load_dt watermark, key redaction; every page to disk, then one load pass
  -> DuckDB RAW        whd.duckdb in the state directory: one JSON column (append-only), and
                       raw.loaded_files, so a page already loaded is skipped
  -> dbt staging       base_whd__enforcement (newest version per case)
                       stg_whd__cases, stg_whd__case_acts (27 acts unpivoted)
  -> dbt marts         dim_industry, dim_state, dim_date, fct_compliance_actions (case x act)
                       agg_industry_state_year  (public: aggregates only, small cells suppressed)
  -> pipeline export   the checked aggregate to a CSV and a Google Sheet
  -> Tableau Public    re-reads the Sheet every 24 hours
```

Decisions are recorded in `docs/adr/`:
- **0001:** Snowflake as the warehouse, loaded through an internal stage.
- **0002:** the public export holds aggregates only, under a small-cell rule.
- **0003:** a thin ingest CLI now, with orchestration in M2.
- **0004:** a durable state directory (`PIPELINE_STATE_DIR`) for the checkpoint and page files, with one writer at a time.
- **0005:** ingest loads in one pass; the per-page COPY is gone.
- **0006:** DuckDB replaces Snowflake after the trial ended; the file lives in the state directory.

## What the data says about itself

Measured on the full load:
- **Unmapped NAICS codes: 3.04% of cases.** Mostly WHD's own `09xxx` codes, which are not valid NAICS, plus missing codes. They are kept as `UNMAPPED`, not hidden.
- **Per-act rows add up to the case totals in 99.27% of cases.** The act rows never sum above the case total, which is consistent with acts that don't overlap (it can't prove it: an overlap could hide under uncategorized violations). In the other 2,690 cases (0.73%), the case total is higher: the source records violations that no act column carries, mostly in findings ending 2020–2022. The test `assert_case_acts_reconcile_violations` warns on them; a count well above 2,690 would point to an unpivot bug.
- **Some cases concluded after FY2005 have findings periods that ended as early as 1984.** `dim_date` therefore starts in 1980. One record has a findings end date in the year 3021, after the record was even published; staging nulls any findings date later than the record's `load_dt`.
- **Small-cell rule:** a sector × state × year cell with fewer than 3 cases publishes its case count only. 31.4% (6,343 of 20,191) of cells are suppressed.

## Cost

Measured while the Snowflake trial ran. From M3 the warehouse is DuckDB on the homelab, so there is no warehouse bill (ADR 0006).

Snowflake Standard on AWS us-east-1, at $2.00 per credit, with an XS warehouse that suspends after 60 seconds.

| Run | Credits | Dollars |
|---|---|---|
| One full `dbt build` (8 models, 2 seeds, 41 tests; 23 s) | ~0.02 (estimate) | ~$0.05 |
| Bulk load of the full backfill (248 files, one pass; 2 min 10 s) | ~0.05 (estimate) | ~$0.10 |
| Monthly caps (resource monitors) | 2 for the pipeline warehouse, 3 for the account | $4 / $6 |

Measured on the resource monitor: the bulk load, three full builds, the checks and the export together used 0.18 credits ($0.36), about 11 minutes of XS time. The monitor can't split one run from the next, so the per-run figures are runtime × 1 credit per hour, plus the 60-second suspend tail.

Loading a backfill one page per COPY kept the warehouse awake about a third of the time, and nearly used up the monthly cap in two hours. `pipeline ingest` now always loads all pages in one pass (ADR 0005); `--defer-load` is kept as a no-op.

## Running it

Prerequisites:
- [uv](https://docs.astral.sh/uv/) (Python 3.13 is pinned in `.python-version`).
- A free DOL API key from the [DOL Open Data Portal](https://dataportal.dol.gov/).
- `DOL_API_KEY`, injected by a secrets manager, for `ingest` only. `load`, `dbt build` and `export` read the local DuckDB file and need no credentials; `export` also writes the Google Sheet when `WHD_SHEET_ID` and `GOOGLE_SA_KEY` are set (`infra/airflow/README.md`).

```
uv run pytest                                    # offline, no credentials
doppler run -p data-projects -c prd -- uv run pipeline ingest --full   # first backfill (~6 h, bound by the API quota)
doppler run -p data-projects -c prd -- uv run pipeline ingest          # later runs: only records past the load_dt watermark
uv run pipeline load                             # load any page files on disk that DuckDB lacks
uv run dbt build --project-dir dbt --profiles-dir dbt   # every model and test, on state/warehouse/whd.duckdb
```

The checkpoint, the page files and the DuckDB file live in `./state` by default. Under Airflow, set `PIPELINE_STATE_DIR` to the mounted volume, which must already exist and carry the `.whd-state-volume` marker (ADR 0004, `infra/airflow/README.md`), so the state survives container restarts. Only one `ingest` or `load` runs per state directory at a time: a second one exits with code 3.

CI runs ruff, pytest, `dbt parse`, gitleaks, zizmor, semgrep and trivy on every pull request. None of these need credentials.

## Chart

[Back wages owed by industry (DOL WHD)](https://public.tableau.com/views/BackwagesowedbyindustryDOLWHD/BackwagesowedbyindustryDOLWHD) on Tableau Public.

The chart reads `agg_industry_state_year` (sector × state × fiscal year, small cells suppressed). Suppressed cells are filtered out of the chart; they carry no figures anyway. Tableau Public has no publishing API and refreshes automatically only from Google Sheets, every 24 hours. So after a weekly run that loaded new rows (DOL loads about quarterly), the DAG's `export` task writes the checked aggregate to a Google Sheet. Once the workbook's data source is that Sheet (`infra/airflow/README.md`, Google Sheet export, step 6), the chart picks it up on Tableau Public's next daily refresh; until then it reads an uploaded CSV. By hand, or without a Sheet:

```bash
uv run pipeline export   # rows=… path=state/exports/agg_industry_state_year.csv
```

Without a Sheet, replace the data source in Tableau Public's web editor with that file, and check that the status bar shows more than 0 marks before Publish. The export refuses to write anything (exit 5) if any cell breaks the small-cell rule, and a failed run leaves the previous CSV in place.

## Milestones

| Milestone | Scope | Status |
|---|---|---|
| M1 | One source, then warehouse raw, then dbt staging and marts with tests and docs, then one chart. Runs locally. | done |
| M2 | Orchestration with Airflow 3 and Cosmos on the homelab: a weekly DAG over `pipeline ingest` and the dbt models (`infra/airflow/`). | done |
| M3 | A free warehouse (ADR 0006): DuckDB behind the `Warehouse` seam, `dbt-duckdb`, RAW rebuilt by a full API backfill, and the export written to a Google Sheet that Tableau Public refreshes from. Runs on the homelab Docker host. | in progress: DuckDB live since 2026-12-17, the Snowflake code deleted, and the export writes the Google Sheet; left: point the Tableau workbook at the Sheet |
| M4 | Kubernetes: k3s on a Proxmox VM built by Terraform, Airflow's Helm chart, Argo CD, and External Secrets from Doppler. | |
| M5 | Supply chain: the image on GHCR, a Trivy scan, a cosign signature, and a kind smoke test in CI. | |
| M6 | Metrics (Prometheus, Grafana), and an overlay for a managed cluster, S3 and a company warehouse. | |

The export and the Tableau chart shipped with M1 and M2; the dbt docs site, once planned with them, is still open. The old M3 (Snowflake auth in CI, an S3 landing zone, least-privilege roles, a network policy) was dropped with Snowflake.

Parked until M3 is done: a second source, BLS QCEW, joined through a ZIP-to-county crosswalk.

## Secrets

No secret lives in this repo. Keys are read from a secrets manager at run time, and `.env` files are git-ignored.

## License

MIT. See `LICENSE`.
