# 0005: Ingest loads in one pass; the per-page COPY is gone

- Status: accepted
- Date: 2026-11-29
- Supersedes in part: ADR 0001, the per-page loader in Consequences

## Context

Until now, `pipeline ingest` had two ways to load:
- **Per page (the default).** A `COPY ... FORCE = TRUE` ran after every fetched page.
- **One pass (`--defer-load`).** Every page was written to disk, then the pending page files were loaded in one COPY at the end.

Each COPY wakes the XS warehouse for its 60-second minimum. On the 6-hour backfill, per-page loading kept it awake about a third of the time and used 0.93 of the 2-credit monthly cap in two hours (retro 2026-11-13). After that, every real caller passed `--defer-load`: the weekly DAG, the backfill runbook and the AGENTS.md rule. Only the default still did the expensive thing.

ADR 0001 gave the per-page loader's reason: with `FORCE = TRUE`, a resumed or repeated page always lands. Since ADR 0004 that guarantee no longer needs a COPY per page. An interrupted run leaves its page files on the durable state directory, and the next `ingest` or `pipeline load` loads them in one pass, while content-hashed names make sure changed data always loads.

## Decision

- **One load path.** `ingest` writes every page file, then loads every pending page file in one pass (`COPY ... FORCE = FALSE`, at most 1,000 files per statement). This also happens after an API error, so pages fetched before the failure still load.
- **`--defer-load` stays as a no-op.** It is still accepted, so the DAG command, the runbook and the AGENTS.md rule keep working as written.
- **Exit code 1 no longer means `loaded < fetched`.** That rule held only for per-page loading. COPY's load history skips re-fetched identical pages, and the run also loads pages left over from earlier runs, so the loaded count can be lower or higher than the fetched count. A failed COPY raises.

## Consequences

- No caller can wake the warehouse once per page by leaving a flag off.
- A row reaches `RAW` only at the end of the run, not page by page. For a 6-hour backfill that means nothing lands until the last page. The page files on disk are the record of progress.
- `FORCE = TRUE` is no longer used anywhere. A page that changed gets a new content-hashed name, so it always loads. An identical page is skipped, which is correct because raw is append-only and staging keeps the newest row per case.
- Do not bring back a per-page load to get earlier visibility in Snowflake. That is the cost incident above.
