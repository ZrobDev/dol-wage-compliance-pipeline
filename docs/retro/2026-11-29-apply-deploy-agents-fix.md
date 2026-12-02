# Retro: apply-deploy-agents-fix

- Date: 2026-11-29
- Repo: ZrobDev/dol-wage-compliance-pipeline · Branch: docs/agents-defer-load-no-op (PR #32) · Range: 0c1a70c..efeb21b (1 commit + merge since 2026-11-29)
- Previous: [2026-11-29-ingest-one-load-path.md](2026-11-29-ingest-one-load-path.md)
- Backlog: no

## State
Checked at the end of the session:
- #31 refactor(ingest): one load path — merged 0c1a70c — **live on the Airflow host**: `deploy.sh` printed `deploy: ok 0c1a70c`; host `HEAD` and the scheduler's `org.opencontainers.image.revision` label both read `0c1a70c`; `whd_weekly` is unpaused, next run 2026-11-30 06:00 UTC
- #32 docs: AGENTS.md `--defer-load` rule, plus the 2026-11-20 and 2026-11-29 retros — merged efeb21b — docs only; no deploy needed, because the drift check compares only `IMAGE_PATHS` (`airflow/dags/whd_ping.py:17`)
- `/retro apply` for the 2026-11-20 and 2026-11-29 retros: both memory proposals applied (`snowflake-cost-backfill.md` updated, `tableau-public-refresh.md` new), one Honcho conclusion each
- healthchecks.io (API, read-only): `whd-weekly` up, `whd-drift` up, both last pinged 2026-11-23
- `warehouse.Snowflake` still has not run against Snowflake; the 2026-11-30 run is its first

## Deviations
| Plan said | What was done | Why | Asked |
|---|---|---|---|
| `/retro apply` Step 6.5: present Skill feedback rows and stop | Marked both empty Skill feedback tables `applied 2026-11-29 (no rows)` | With no rows nothing ever marks them applied, and the SessionStart hook keeps flagging the file | no (reported after) |
| Owed: operator runs `deploy.sh` | Agent ran it over SSH | Operator reported it done; the host still read `1458ee5`, containers up 9 days | yes |
| Fix the `AGENTS.md` rule | Also committed the four uncommitted retro files in the same PR | Clears the 2026-11-29 Owed "commit this retro" item | yes |

## Owed
- [ ] operator, after 2026-11-30 06:00 UTC: read the `whd-weekly` ping body; if `loaded=` > 0, `uv run pipeline export` and re-upload to Tableau Public (carried from 2026-11-20)
- [ ] operator, optional: drop the no-op `--defer-load` from `airflow/dags/whd_weekly.py:35`, `infra/airflow/README.md:3,138,143` and `README.md:63`. It touches `airflow/`, so it needs a deploy
- [ ] carried over: the 2026-11-20 retro's healthchecks.io UUID rotation and Taskwarrior 56

## Verification loop
```bash
uv run pytest -q                                                       # 79 passed
git merge-base --is-ancestor 8973d7f origin/main && echo ok            # ok
git grep -n 'uses `pipeline ingest --defer-load`' -- AGENTS.md         # no output, exit 1
grep -c '^Status: pending' docs/retro/2026-11-20-pipeline-export-tableau.md docs/retro/2026-11-29-ingest-one-load-path.md   # both :0
ssh -n -o ConnectTimeout=10 <airflow-host> 'cd /opt/dol-wage-compliance-pipeline && git rev-parse --short HEAD'   # 0c1a70c, or a later sha that touched IMAGE_PATHS
k=$(doppler secrets get HC_API_KEY_RO -p data-projects -c prd --plain | tr -d '\n'); curl -sS -H "X-Api-Key: $k" https://healthchecks.io/api/v3/checks/ | jq -r '.checks[] | "\(.slug) \(.status) \(.last_ping)"'; unset k   # both up; last_ping 2026-11-30 or later
```

## Failure modes
| What broke | Where it hid | Root cause | Check that now forces it |
|---|---|---|---|
| Agent guessed the SSH alias (`airflow`) and got a DNS failure | Verification loop line `ssh -n <airflow-host>` | A public retro must redact host aliases, and no private note held the real one | `review: does the project memory dir hold a note naming the Airflow host's SSH alias?` (memory proposal below) |
| Operator said "done" on the deploy; the host was still `1458ee5` | Owed item that put the Tailscale browser check and `deploy.sh` on one line | The prerequisite (Tailscale re-auth) was taken as the whole step | `ssh -n <airflow-host> 'cd /opt/dol-wage-compliance-pipeline && git rev-parse --short HEAD'` equals the deploy target before writing "deployed" |
| Empty Skill feedback tables stayed `Status: pending` after apply | Both earlier retros, line 72 | `/retro apply` Step 6.5 only marks a table applied after filing rows; with `none` there is nothing to file | `grep -c '^Status: pending' docs/retro/*.md` → 0 after an apply |

## Process lessons
- Evidence: failure-mode row 2. Rule: when the operator reports a host step done, run that step's own check (here, the sha compare) before building on it; an Owed line names one action and gives its expected output. Scope: project.
- Evidence: failure-mode row 1. Rule: a host alias a public retro redacts goes into a private memory note in the same session it is redacted. Scope: project.

## Decisions
- Kept: `--defer-load` stays in the DAG and infra docs as a harmless no-op. Removing it touches `airflow/` and forces a deploy for no behaviour change (#32 body)
- Kept: retros reach `main` through a docs PR with the change they describe, not as loose operator commits (#32, operator choice)
- Kept: a docs-only merge needs no deploy, because `whd-drift` ignores anything outside `IMAGE_PATHS` (`airflow/dags/whd_ping.py:15`)

## Memory proposals
| Action | Note | Reason |
|---|---|---|
| new | airflow-host-ssh.md | The Airflow host's SSH alias lives in the operator's SSH config (retros write `<airflow-host>`); Tailscale SSH check mode needs a browser re-auth, after which `ssh -n` works; verify a deploy by `HEAD` plus the scheduler's image revision label |

Status: applied 2026-12-02 (merged into existing `airflow-host-access.md` instead of a new `airflow-host-ssh.md`; one Honcho conclusion)

## Skill feedback
| Skill | Repo | What the agent did | What it should have done | Evidence | Issue |
|---|---|---|---|---|---|
| retro | ZrobDev/agent-skills | A retro with `## Skill feedback` = `none` keeps `Status: pending` after `/retro apply`, because Step 6.5 marks a table applied only after filing rows; the SessionStart hook keeps listing the file under "pending tables" | Step 2 writes `Status: none` for an empty table (or Step 6.5 marks an empty table applied), and the hook ignores it | `docs/retro/2026-11-20-pipeline-export-tableau.md` and `2026-11-29-ingest-one-load-path.md` line 72 read `Status: pending` after both memory tables were applied this session | https://github.com/ZrobDev/agent-skills/issues/8 |

Status: applied 2026-12-02 (issue #8; the `skill-feedback` label was created first, with operator approval)

## Graduation candidates
none

## Next session
1. `/retro apply`: one memory proposal and one skill-feedback row
2. Verification loop; after 2026-11-30 06:00 UTC, confirm `whd-drift` is up and both last pings are 2026-11-30
3. Read the 2026-11-30 `whd-weekly` ping body; if `loaded=` > 0, `pipeline export` and re-upload

Suggested skills: retro
