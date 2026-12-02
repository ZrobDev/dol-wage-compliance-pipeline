# Retro: retro-apply-and-graduation

- Date: 2026-12-02
- Repo: ZrobDev/dol-wage-compliance-pipeline · Branch: main (via #35 docs/retro-2026-12-02-apply) · Range: c3572bd..ba990db (1 commit + 1 merge since 2026-12-02)
- Previous: [2026-12-02-state-dir-and-diagram.md](2026-12-02-state-dir-and-diagram.md)
- Backlog: no

## State
Checked at the end of the session:
- **#35 docs(retro): 2026-11-29 and 2026-12-02 retros, applied:** merged as ba990db. Docs only, so no deploy; the Airflow container still runs c3572bd, which is correct.
- **`/retro apply` on the 2026-11-29 and 2026-12-02 retros:** done. No `Status: pending` line was left in either.
  - Both verification loops passed: 90 tests, the container `HEAD` was c3572bd, and both healthchecks were up with last pings on 2026-11-30.
  - The 2026-11-29 memory proposal was folded into the existing `airflow-host-access.md`, with one Honcho conclusion.
  - The 2026-11-29 skill-feedback row was filed as ZrobDev/agent-skills#8 (open), after the `skill-feedback` label was created on that repo.
- **Graduated:** the context-mode read-in-slices check went into the global `lessons.md` and its two chezmoi twins, via ZrobDev/omarchy-workstation-setup#153 and ZrobDev/fedora-workstation-setup#98 (both merged). The live file equals the chezmoi payload, and `chezmoi status` does not list it.
- **The 2026-11-30 `whd_weekly` run:** success, with `ingest` skipped (exit 99, no new rows) and `ping_ok` success. Nothing to export or re-upload for it. `warehouse.Snowflake` therefore still has not loaded anything.

## Deviations
| Plan said | What was done | Why | Asked |
|---|---|---|---|
| 2026-11-29 memory proposal: new `airflow-host-ssh.md` | Folded its one missing fact (the deploy is verified by the host `HEAD` plus the scheduler image's revision label) into the existing `airflow-host-access.md` | The 2026-12-02 note already covered the rest | yes |
| Step 6.5: `gh issue create -l skill-feedback` | Created the `skill-feedback` label on ZrobDev/agent-skills first | The label did not exist, and the create failed | yes |
| Owed (operator): read the 2026-11-30 `whd-weekly` ping body | The agent read the run's task states on the Airflow container instead | The task states answer the same question (`ingest` skipped means no rows), read-only | no (reported after) |
| Graduation: whisper-transcript's retro proposes the same rule | Graduated once, from this repo, citing all three projects; whisper-transcript's own apply should decline it | Avoids a duplicate line in `lessons.md` | yes |

## Owed
- [ ] operator, after 2026-12-07 06:00 UTC: run the run-state check in the Verification loop. If `ingest` reads `success`, run `uv run pipeline export` and re-upload to Tableau Public.
- [ ] operator: at whisper-transcript's `/retro apply`, decline the context-mode graduation; it is already in `lessons.md` (#153, #98).
- [ ] operator, optional: delete the merged local branches with `git branch -d docs/retro-2026-12-02-apply` here and `git branch -d docs/lesson-context-mode-reads` in both workstation repos.
- [ ] operator, optional: `infra/airflow/README.md` § Verify says "all six names", but seven secrets are mounted. It's a one-line PR, and `infra/**` is gated.
- [ ] carried over: the healthchecks.io UUID rotation and Taskwarrior 56 from the 2026-11-20 retro.

## Verification loop
```bash
uv run pytest -q                                                    # 90 passed
git merge-base --is-ancestor 6ad6417 origin/main && echo ok         # ok
grep -lx 'Status: pending' docs/retro/*.md                          # only this retro, until its apply
grep -c 'ctx_search. pointer is not a result' "$HOME/.claude/rules/common/lessons.md"   # 1
gh label list -R ZrobDev/agent-skills --search skill-feedback --json name --jq length    # 1
# In the Airflow container (memory airflow-host-access); docker exec, not docker compose:
docker exec "$(docker ps --format '{{.Names}}' | grep -m1 scheduler)" airflow tasks states-for-dag-run whd_weekly 'scheduled__2026-12-07T06:00:00+00:00' | grep -E 'ingest|ping_ok'   # ping_ok success; ingest skipped (no rows) or success (export owed)
k=$(doppler secrets get HC_API_KEY_RO -p data-projects -c prd --plain | tr -d '\n'); curl -sS -H "X-Api-Key: $k" https://healthchecks.io/api/v3/checks/ | jq -r '.checks[] | "\(.slug) \(.status) \(.last_ping)"'; unset k   # both up; after 2026-12-07 06:00 UTC, last pings 2026-12-07
```

## Failure modes
| What broke | Where it hid | Root cause | Check that now forces it |
|---|---|---|---|
| Reads of the two 6–8 KB retros came back as context-mode `ctx_search` pointers, again at session start | bare `Read` and `cat` of `docs/retro/*.md` | The 2026-12-02 lesson was still project scope, so nothing global carried it | `grep -c 'ctx_search. pointer is not a result' "$HOME/.claude/rules/common/lessons.md"   # 1` (graduated this session) |
| Marking the 2026-11-29 skill-feedback table applied rewrote the row's own text instead of the status line | a Python `t.index('Status: pending', i)` after `## Skill feedback` | The row quotes `` `Status: pending` `` in its text, so a substring search found the row before the status line | `grep -c 'keeps .Status: pending. after' docs/retro/2026-11-29-apply-deploy-agents-fix.md   # 1` |
| `gh issue create -l skill-feedback` failed: `could not add label: 'skill-feedback' not found` | `/retro apply` Step 6.5, the first issue ever filed on ZrobDev/agent-skills | The skill assumes the label exists | `gh label list -R ZrobDev/agent-skills --search skill-feedback --json name --jq length   # 1` |
| `docker compose exec` / `ps` on the Airflow container failed: `required variable SNOWFLAKE_ACCOUNT is missing a value` | the read-only run-state check | Compose interpolates every variable before any subcommand, and those values come only from `doppler run` | `review: does every read-only Airflow CLI call use docker exec on the scheduler container, not docker compose?` (memory proposal below) |

## Process lessons
- Evidence: Failure-mode row 2. Rule: a scripted edit to a retro matches whole lines (`grep -nx 'Status: pending'`, or `"\nStatus: pending\n"`), never a substring a table row can quote, and greps the result before moving on. Scope: project.
- Evidence: the 2026-11-30 run check. Rule: answer "did the weekly run load rows?" from `airflow tasks states-for-dag-run`; `ingest` skipped means no rows, without the ping body. Scope: project.

## Decisions
- Kept: the 2026-11-29 memory proposal lives in `airflow-host-access.md`, not a second host note (operator)
- Kept: the context-mode rule graduates once, from this repo, with three-project evidence; whisper-transcript declines its own copy (operator)
- Kept: `skill-feedback` is now a label on ZrobDev/agent-skills, created for issue #8 (operator)

## Memory proposals
| Action | Note | Reason |
|---|---|---|
| update | airflow-host-access.md | Add: `docker compose` fails interpolation without `doppler run`, so read-only CLI calls use `docker exec <scheduler container> airflow …`; `airflow tasks states-for-dag-run whd_weekly scheduled__<date>T06:00:00+00:00` answers whether a weekly run loaded rows (`ingest` skipped = none) |

Status: applied 2026-12-02 (memory note updated; one Honcho conclusion)

## Skill feedback
| Skill | Repo | What the agent did | What it should have done | Evidence | Issue |
|---|---|---|---|---|---|
| retro | ZrobDev/agent-skills | Step 6.5 ran `gh issue create -l skill-feedback` on a repo with no such label; the create failed and needed an extra operator decision | Step 6.5 ensures the label first (`gh label create skill-feedback -R <repo> --force`, which is idempotent) or says so in its instructions | This session: `could not add label: 'skill-feedback' not found`; ZrobDev/agent-skills#8 was filed only after the label was created || https://github.com/ZrobDev/agent-skills/issues/9 |

Status: applied 2026-12-02 (issue #9)

## Graduation candidates
- `a scripted edit to a markdown file matches whole lines, never a substring a table row can quote` — test: only this repo, no second project found → fails test

## Next session
1. `/retro apply`: one memory update and one skill-feedback row
2. Verification loop; after 2026-12-07 06:00 UTC, the run-state check and the healthchecks line
3. If the 2026-12-07 `ingest` reads `success`: `uv run pipeline export` and re-upload to Tableau Public

Suggested skills: retro
