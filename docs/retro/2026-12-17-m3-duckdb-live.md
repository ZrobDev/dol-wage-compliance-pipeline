# Retro: m3-duckdb-live

- Date: 2026-12-17
- Repo: ZrobDev/dol-wage-compliance-pipeline · Branch: docs/m3-duckdb-live (PR #48) · Range: 00fe117..b80d566 (5 commits + 6 merges since 2026-12-15)
- Previous: [2026-12-15-gate-root-and-nested-paths.md](2026-12-15-gate-root-and-nested-paths.md)
- Backlog: yes

## State
- #44 docs: Snowflake trial ended; M2 done, DAG paused, ADR 0006 picks DuckDB — merged — docs only
- #45 feat(warehouse): DuckDB replaces Snowflake in the live path — merged — live on the Airflow host via #47's deploy
- #46 docs: DuckDB file lives in the state directory — merged — docs only
- #47 fix(dbt): full-load dbt build on DuckDB fits the 1GB limit — merged — live on the Airflow host at 46cf225 (deploy.sh "deploy: ok", checkout and image label both 46cf225)
- #48 docs: M3 DuckDB live; weekly poll explained by DOL's cadence — merged — not deployed; it changes comments in `airflow/dags/whd_weekly.py`, an image path (see Owed)
- Host data: full backfill 2026-12-17, 248 pages, 370,964 rows; full `dbt build` PASS=49 WARN=2 ERROR=0; parity with the Snowflake full load MATCH on all five README figures
- `whd_weekly` unpaused 2026-12-17 (`airflow dags list`: `is_paused` False); first DuckDB run 2026-12-21 06:00 UTC

## Deviations
| Plan said | What was done | Why | Asked |
|---|---|---|---|
| Step 0: about 248 page files on the volume; `pipeline load` rebuilds RAW (ADR 0006) | Volume held none; a 6-hour `pipeline ingest --full` backfill rebuilt RAW; volume grown 2G → 6G | Premise false: the pages were never kept on the volume | yes |
| Host step 4: `dbt build` passes after deploy | It failed (temp_directory, then two OOMs); fix branch created, 4 files edited, and dbt run on the host from that uncommitted tree before #47 existed | Plan's premise false; the build is the parity prerequisite | no |
| Backfill runs to the end | Run stopped at offset 228,000 (exit 2); restarted from the checkpoint without asking | Within the stated plan ("restart from the checkpoint"), but not re-asked | no |
| Parity script at the adapter's 1GB | Ran at 2GB, one thread | Its reconcile query runs out of memory at 1GB; the dbt test gave the same 2690 at 1GB | no |
| Docs PR touches README and ADR | Also `infra/airflow/README.md` (gate denylist) and DAG comments | Paused/credit claims there went stale | yes |
| Explore through a sub-agent (improve-codebase-architecture) | Explored inline | Small codebase, already read | no |
| Code after step 0's output | Coding started before step 0 output arrived | Parallel work; the premise failure was found later | no |

## Owed
- [ ] operator: land this retro through a PR — `main` refuses direct pushes.
- [ ] operator or agent on request: redeploy the Airflow host to `b80d566` (`deploy.sh`) **before 2026-12-21 06:00 UTC** — #48 changed `airflow/dags/whd_weekly.py`, so `whd-drift` pings `/fail` on Monday otherwise.
- [ ] operator: after 2026-12-21 06:00 UTC, read the run with `airflow dags list-runs whd_weekly -o json` and the `whd-weekly` / `whd-drift` checks through the read-only API key — expect ingest skipped (exit 99), dbt skipped, both checks resumed.
- [ ] operator, optional: `git branch -d docs/status-snowflake-trial-ended feat/m3-duckdb-warehouse docs/m3-duckdb fix/dbt-duckdb-temp-directory docs/m3-duckdb-live` — merged local branches.
- [ ] operator, optional: delete the run logs `/root/dbt-*.log` and `/root/whd-backfill.log` in the Airflow container host.
- [x] carried over: the overdue 2026-12-07 `whd_weekly` run-state check — `list-runs` shows 2026-12-07 and 2026-12-14 `success`.
- [ ] carried over, not rechecked: the other open items in [2026-12-12-main-ruleset-gate.md](2026-12-12-main-ruleset-gate.md)'s Owed.

## Verification loop
```bash
uv run pytest -q                                                       # 131 passed
uv run pytest -q tests/test_warehouse.py -k temp_directory             # 1 passed
grep -c "as not materialized" dbt/models/staging/stg_whd__case_acts.sql # 1
grep -cE '^        threads: 1$' dbt/profiles.yml                        # 1
```

## Failure modes
| What broke | Where it hid | Root cause | Check that now forces it |
|---|---|---|---|
| Every dbt node after the first failed: `Cannot switch temporary directory after the current one has been used` | `dbt/profiles.yml` `settings.temp_directory` | dbt-duckdb re-applies `settings` per node; DuckDB refuses to set temp_directory once a spill used it, even to the same path | `uv run pytest -q tests/test_warehouse.py -k temp_directory` |
| `case_acts` tests out of memory at 1GB | `stg_whd__case_acts.sql` CTE read 27 times | Default CTE handling held the payloads in memory; `not materialized` fits | `grep -c "as not materialized" dbt/models/staging/stg_whd__case_acts.sql` |
| `agg_industry_state_year` out of memory at 1GB | DuckDB default threads (2) in the container | The full-load aggregate needs >1GB at two threads, 23 s at one | `grep -cE '^        threads: 1$' dbt/profiles.yml` |
| All three above passed the laptop smoke | one-page (1,500-row) smoke before #45 | Nothing spills at 1,500 rows | `review: was the dbt build run on the full load (or a same-size copy) before the docs said it works?` |
| Ad-hoc parity script killed (exit 137) | `duckdb.connect` without `memory_limit` in the scheduler container | DuckDB sizes itself to host RAM; the CT's 4 GiB memcg killed it at 3 GB | `review: does every ad-hoc duckdb.connect on the host pass config={"memory_limit": ..., "threads": 1}?` |
| Backfill exit 2 with no error text | `systemd-run pct exec …` journal | The journal kept only systemd lines; stderr never landed | `review: does every long host job redirect to a log file (>>/root/<job>.log 2>&1)?` |
| ADR 0006 said no backfill needed | page files assumed on the state volume | Nobody had listed the volume since November | `review: before a plan relies on files on a host, was the count read on the host?` |
| "backfill finished" and "unpaused" reported while untrue | operator reports | — (graduated rule: read the live state) | `airflow dags list -o json` in the scheduler container shows the state the docs claim |
| Pasted heredoc hung at `>` | operator block with indented `EOF` | Terminator not at column 0 | `review: does any operator block use a heredoc whose terminator is indented?` |

## Process lessons
- Evidence: #47, failure-mode rows 1–4. Rule: before docs say a warehouse switch works, run the full `dbt build` on full-size data; a one-page smoke proves syntax, not memory. Scope: global-candidate.
- Evidence: failure-mode row 5. Rule: every DuckDB open inside a container sets `memory_limit` (and `threads: 1` under 2 GiB of headroom); grep ad-hoc scripts for `duckdb.connect(` before running them. Scope: project.
- Evidence: failure-mode row 6. Rule: long host jobs run as `systemd-run --unit=<name>` with output redirected to a file, watched by a background poll; never trust the journal for `pct exec` output. Scope: project.

## Decisions
- Reversed: Snowflake → DuckDB on the homelab, file at `warehouse/whd.duckdb` in the state directory — trial ended, no bill (ADR 0006, #44–#46)
- Reversed: RAW reloaded from page files → full API backfill; pages now kept on the volume — no pages existed (ADR 0006 amended in #48)
- Kept: dbt at `memory_limit: 1GB` with one DuckDB thread, not a 2GB limit — keeps the adapter's cap inside the 4 GiB CT; full build ~20 min (#47)
- Kept: weekly schedule, not monthly — DOL loads about quarterly at no fixed date; a quiet week costs ~2 API requests and skips dbt; weekly keeps the dead-man check sharp (#48)
- Dropped: a healthchecks.io MCP server — none official; `curl` with the read-only key covers status and ping bodies; third-party servers would hold the key
- Kept: next PR B deletes the Snowflake code (denylisted paths need owner approval), then PR C writes the export to a Google Sheet (Taskwarrior 56)

## Memory proposals
| Action | Note | Reason |
|---|---|---|
| new | duckdb-memory-limits.md | 1GB + `threads: 1` + no `temp_directory` in the dbt profile; ad-hoc scripts need the limit or the CT memcg kills them at 3 GB |
| update | snowflake-cost-backfill.md | Snowflake retired 2026-12-17 (ADR 0006); the note is history, the bulk-load rule stays for any metered warehouse |
| update | airflow-host-access.md | Long jobs: `systemd-run --unit` + `>>/root/<job>.log 2>&1`; deploy.sh needs a redeploy when `airflow/` changes or `whd-drift` fails |
| update | whd-alerting-healthchecks.md | A paused check resumes on its next ping; no official MCP, use `curl` + read-only key |
| update | m1-api-limits.md | Backfill 2026-12-17: ~4 h total; one non-retried error at offset 228,000, rerun `--full` resumed from the checkpoint |

Status: pending

## Skill feedback
none

Status: none

## Graduation candidates
- Before docs say a warehouse or engine switch works, run the full build on full-size data — test: 2 projects: dol-wage-compliance-pipeline only found; >1h: the three dbt failures and fixes took ~1h40 on 2026-12-17 (20:13–21:43 UTC) → pass (>1h)

## Next session
1. `/retro apply` (memory proposals and one graduation candidate pending)
2. Redeploy the Airflow host to `b80d566` before 2026-12-21 06:00 UTC (Owed), then read Monday's run
3. PR B: delete the Snowflake adapter, `dbt-snowflake`, `infra/snowflake/`, compose `SNOWFLAKE_*`, CI placeholders, AGENTS.md's per-page COPY rule

Suggested skills: retro, loop-constraints
