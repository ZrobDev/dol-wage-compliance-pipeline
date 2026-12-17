# Retros

One file per session, newest first, written by the `retro` skill and committed by the operator. Each retro carries its own verification loop and owed actions; read the newest one first.

## Index
- 2026-12-17 [m3-duckdb-live](2026-12-17-m3-duckdb-live.md) — docs/m3-duckdb-live, 00fe117..b80d566 (#44–#48) — a one-page smoke passed and the full-load dbt build failed three ways; build on full-size data before docs say it works
- 2026-12-15 [gate-root-and-nested-paths](2026-12-15-gate-root-and-nested-paths.md) — fix/gate-root-and-nested-paths, 538e7d1..00fe117 (#40–#42) — `**/x` in `gate.yaml` misses the root and `x/**` misses subfolders; list both forms and test both
- 2026-12-12 [main-ruleset-gate](2026-12-12-main-ruleset-gate.md) — main, ba990db..538e7d1 (#36–#39) — "applied" was reported before the ruleset existed; read the live state first
- 2026-12-02 [retro-apply-and-graduation](2026-12-02-retro-apply-and-graduation.md) — main via #35, c3572bd..ba990db — a substring edit hit a table row quoting `Status: pending`; match whole lines
- 2026-12-02 [state-dir-and-diagram](2026-12-02-state-dir-and-diagram.md) — main via #33/#34, efeb21b..c3572bd — a test moved to a new interface lost asserts again; grep the replacement for each one
- 2026-11-29 [apply-deploy-agents-fix](2026-11-29-apply-deploy-agents-fix.md) — docs/agents-defer-load-no-op, 0c1a70c..efeb21b (#32) — "deploy done" was only the Tailscale re-auth; check the host sha before writing deployed
- 2026-11-29 [ingest-one-load-path](2026-11-29-ingest-one-load-path.md) — refactor/ingest-one-load-path, 1458ee5..0c1a70c (#31) — a test moved to a new interface lost asserts; diff old vs new before deleting
- 2026-11-20 [pipeline-export-tableau](2026-11-20-pipeline-export-tableau.md) — main, 3a93b0b..1458ee5 (#28–#30) — Tableau Public refreshes only from Google Sheets; the chart is re-exported by hand
- 2026-11-20 [whd-weekly-hardening](2026-11-20-whd-weekly-hardening.md) — main, a340319..3a93b0b (#19–#27) — a 204 fix made a broken filter look like a quiet week; a canary closes it
- 2026-11-14 [m2-airflow-secrets](2026-11-14-m2-airflow-secrets.md) — main, 0aa8d91..a340319 — `--plain | wc -c` reads one byte over the stored length; use the JSON length
- 2026-11-13 [m1-close-out](2026-11-13-m1-close-out.md) — main, 39f1f70..0aa8d91 — a graduated rule that still bit (push to a merged PR) needs enforcement, not restating
- 2026-11-13 [m1-thin-slice](2026-11-13-m1-thin-slice.md) — main + #9/#10, 4f16163..39f1f70 — one COPY per page burned half the monthly credits; backfills load in one pass
- 2026-11-12 [handoff-m1](2026-11-12-handoff-m1.md) — free-form M1 handoff

## Graduated
Rules from this repo that passed the two-project-or-one-hour test and now live in the maintainer's global lessons file.
- 2026-11-13 `before a backfill, multiply loads by the minimum billed wake time and compare with the monitor quota` — [m1-thin-slice](2026-11-13-m1-thin-slice.md)
- 2026-11-20 `before stacking a PR, deleteBranchOnMerge prints true and each base is main before merge` — [whd-weekly-hardening](2026-11-20-whd-weekly-hardening.md)
- 2026-12-02 `with context-mode active, read files over ~4 KB in slices; a ctx_search pointer is not a result` — [state-dir-and-diagram](2026-12-02-state-dir-and-diagram.md)
- 2026-12-12 `when the operator reports a step as done, merged or applied, read the live state before the step that depends on it` — [main-ruleset-gate](2026-12-12-main-ruleset-gate.md)
