# Retro: pipeline-export-tableau

- Date: 2026-11-20
- Repo: ZrobDev/dol-wage-compliance-pipeline · Branch: main (PRs #28–#30) · Range: 3a93b0b..1458ee5 (7 commits since 2026-11-20)
- Previous: [2026-11-20-whd-weekly-hardening.md](2026-11-20-whd-weekly-hardening.md)
- Backlog: no

## State
Checked at the end of the session:
- #28 docs(retro): whd-weekly hardening — merged by the operator — docs
- #29 retro apply; `ssh <host>` replaces the SSH alias in `infra/airflow/README.md` and `deploy.sh:4`; the routine row 6 check no longer pings — merged — docs
- #30 `pipeline export` (`src/pipeline/export.py`, `warehouse.fetch_aggregate`), exit 5 on a small-cell breach — merged — deployed on the Airflow host: checkout and image label `1458ee5`, `list-import-errors` `[]`
- Live export on the laptop: `rows=20191`; same header and row set as the M1 CSV; 6,343 suppressed cells, 0 with figures, 369,574 cases (full table)
- `whd_weekly` unpaused (operator); `is_paused=False`, next run 2026-11-23 06:00 UTC
- healthchecks.io: `whd-weekly` up, `whd-drift` up. The last `whd-weekly` ping came from this session's audit probe, not from a run
- Retro apply: 3 memory notes applied; the stacked-PR rule graduated to the global lessons file and both workstation twins (omarchy #125, fedora #88, merged)

## Deviations
| Plan said | What was done | Why | Asked |
|---|---|---|---|
| Plan `yes-i-would-like-shiny-axolotl.md`: two unsafe test cases | Three: "big but suppressed" added | `check_small_cells` checks both directions of `cases < 3 == is_suppressed` | no (reported in #30) |
| `check_small_cells` checks the rule | Also refuses when a required column is missing | A renamed column would otherwise raise a `KeyError` with no context | no (reported after) |
| Taskwarrior task in "this project" | `learning.data-stack` with tag `+dol-wage` | No Taskwarrior project for this repo exists | no (reported after) |
| Owed: fix `infra/airflow/README.md:73` | Also `infra/airflow/deploy.sh:4`, the same alias in a comment | Same leak; `deploy.sh` is outside `IMAGE_PATHS`, so no drift | no (reported in #29) |
| Retro-apply edits land on the retro branch | New branch `docs/retro-apply-whd` from `origin/main` | #28 merged mid-session; pushing to a merged PR's branch strands commits | no (reported after) |

## Owed
- [ ] operator, after a weekly run that loads rows (about quarterly): `doppler run -p data-projects -c prd -- uv run pipeline export`, then replace the data source in Tableau Public's web editor and check marks > 0 before Publish — keeps the chart current
- [ ] operator, optional: delete and recreate both healthchecks.io checks with the same slugs, schedule and grace — retires the UUID ping URLs exposed in a screenshot on 2026-11-20 (carried over)
- [ ] operator: commit `docs/retro/NOTES.md` (header only, untracked) with this retro, or the next `/retro note` creates it again
- [ ] operator: Taskwarrior task 56 (`+dol-wage`) — the Google Sheets sync spike; its answer decides whether a Sheets bridge gets planned

## Verification loop
```bash
uv run pytest -q                                                                   # 75 passed
uv run pipeline export --help | head -1                                            # usage: pipeline export [-h] [--state-dir STATE_DIR]
k=$(doppler secrets get HC_API_KEY_RO -p data-projects -c prd --plain | tr -d '\n'); curl -sS -H "X-Api-Key: $k" https://healthchecks.io/api/v3/checks/ | jq -r '.checks[] | "\(.slug) \(.status) \(.last_ping)"'; unset k   # both up; after 2026-11-23 06:00 UTC, whd-weekly last_ping on that date
ssh -n <airflow-host> 'cd /opt/dol-wage-compliance-pipeline && git rev-parse --short HEAD'   # equals git rev-parse --short origin/main (1458ee5 at retro time)
ssh -n <airflow-host> 'cd /opt/dol-wage-compliance-pipeline/infra/airflow && doppler run -- docker compose exec -T airflow-scheduler airflow dags details whd_weekly -o json 2>/dev/null | tail -1' | jq '.[0].is_paused'   # false
```

## Failure modes
| What broke | Where it hid | Root cause | Check that now forces it |
|---|---|---|---|
| The staleness audit sent a real success ping to `whd-weekly` | Retro 2026-11-20 whd-weekly-hardening, failure-mode row 6 | The check curled the ping URL; healthchecks.io has no dry run | `grep -c 'never in a routine audit' docs/retro/2026-11-20-whd-weekly-hardening.md` → 1 |
| The #30 PR body said "no image change", but `src/` is an image path; merging without a deploy would have tripped `whd-drift` | PR body, Merge risk | The risk line was written from memory, not from the diff against `whd_ping.IMAGE_PATHS` | `git diff --name-only origin/main...HEAD \| grep -cE '^(src\|dbt\|airflow)/\|^(pyproject.toml\|uv.lock\|.python-version)$\|^infra/airflow/(Dockerfile\|requirements-airflow.txt)$'` → non-zero means the body says "redeploy after merge" |
| The operator typed `deploy.sh` in the laptop's fish: `Unknown command` | Chat, after #30 merged | The instruction named the script ("run `deploy.sh`") without its full command line or terminal; a recurrence of the graduated one-terminal rule | `review: does every operator instruction carry the full command line in a block that names its terminal?` |
| The gitleaks gate reported a leak on every file | Agent shell, gate run | `-q` is not a flag on this gitleaks build, so it exited non-zero; the exit code was read as "leak" | `gitleaks dir <file>` → `no leaks found` (exit 0) |

## Process lessons
- Evidence: failure-mode row 2, #30. Rule: before writing a PR's merge risk, list the changed paths against `whd_ping.IMAGE_PATHS`; any hit means the body says "run `deploy.sh` after merge". Scope: project.
- Evidence: failure-mode row 1. Rule: before running a verification command that talks to an external service, check whether it writes (a ping, a POST, a send); routine checks only read, and writes are marked first-deploy-only. Scope: global-candidate.
- Evidence: failure-mode row 4. Rule: when a gate reports a hit on every input, rerun one file without extra flags before treating it as real. Scope: project.

## Decisions
- Kept: Tableau Public hosts the chart; refresh is manual through `pipeline export` — Tableau Public has no publishing API and refreshes automatically only from Google Sheets (Tableau Public FAQ) (grilling Q1, plan `yes-i-would-like-shiny-axolotl.md`)
- Dropped: the n8n Tableau node for the refresh — it calls the Tableau Server/Cloud REST API, which Tableau Public does not offer (n8n.io/integrations/tableau)
- Kept: "n8n gets nothing from this pipeline" — a Sheets bridge would need Google or n8n credentials; deferred to a spike (Taskwarrior 56) (grilling Q1, Q5)
- Kept: the export runs only on the laptop, with no DAG task — the upload is manual and happens in a browser (grilling Q4)
- Kept: the export re-checks the ADR 0002 small-cell rule on the rows it writes and refuses with exit 5 — the one public output should not rely on dbt tests alone (grilling Q3)

## Memory proposals
| Action | Note | Reason |
|---|---|---|
| new | tableau-public-refresh.md | Tableau Public: no publishing API; automatic refresh only from Google Sheets (24h); the n8n Tableau node is Server/Cloud only. Refresh with `pipeline export` plus a re-upload; the Sheets spike is Taskwarrior 56 |

Status: applied 2026-11-29

## Skill feedback
none

Status: applied 2026-11-29 (no rows)

## Graduation candidates
- Before running a verification command against an external service, check whether it writes; routine checks only read — test: 1 project (no other retro or memory names a check with a side effect), no incident over 1h → fails test

## Next session
1. `/retro apply` (one memory proposal pending)
2. Verification loop
3. After the 2026-11-23 06:00 UTC run: read the `whd-weekly` ping body and `WAREHOUSE_METERING_HISTORY` for the run; if it loaded rows, run `pipeline export` and re-upload

Suggested skills: retro
