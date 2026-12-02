# Retro: state-dir-and-diagram

- Date: 2026-12-02
- Repo: ZrobDev/dol-wage-compliance-pipeline · Branch: main (via #33 docs/architecture-diagram, #34 refactor/state-dir-module) · Range: efeb21b..c3572bd (2 commits + 2 merges since 2026-11-29)
- Previous: [2026-11-29-apply-deploy-agents-fix.md](2026-11-29-apply-deploy-agents-fix.md)
- Backlog: no

## State
Checked at the end of the session:
- **#33 docs: architecture diagram; README reflects M2:** merged as f8a6f2c. Docs only, so no deploy is needed.
  - The diagram is in `docs/architecture/` (draft source plus light and dark PNGs).
  - The README shows the diagram, says M2 is in progress and drops `--defer-load`.
  - `.gitignore` now excludes the locally installed skill dirs.
- **#34 refactor(state): StateDir owns the page files and checkpoint:** merged as c3572bd. **It is live on the Airflow host.**
  - `deploy.sh` printed `deploy: ok c3572bd`.
  - On the host, `grep -c defer-load` over the DAG printed `0`.
  - `pipeline load` in the scheduler printed `files=0 newly_loaded_rows=0`, and `load exit=0`.
- **Not done:** `/retro apply` for the 2026-11-29 retro. Its memory proposal and its skill-feedback row are still pending.

## Deviations
| Plan said | What was done | Why | Asked |
|---|---|---|---|
| The architecture skill writes an HTML report to `$TMPDIR` and opens it | The candidates went into the plan file instead | Plan mode allows writing only the plan file | no |
| The skill spawns a sub-agent to explore | Read the ~650 lines of `src/` inline | The scope is small | no |
| The diagram has GitHub (CI and drift) and the Postgres metadata DB | Both nodes were dropped | Every side of the Airflow node already had an edge; adding them crossed arrows | yes (after the local commit, before the push) |
| Run `loop-constraints` right after plan approval | Ran it only before the A1 commit; PR 1 was already committed locally | Missed at approval | no (see Failure modes) |
| PR 2 includes `infra/airflow/README.md` | Included | It is on the `gate.yaml` denylist (`infra/**`) | yes |
| One format test is the only test that names files | Two tests name files: the format test and `test_resume_reads_a_checkpoint_the_host_volume_holds` | The review found the read side of the format had no test | no |
| The redeploy runs per the runbook, `ssh <host> …/deploy.sh` | Run from the Proxmox host's root shell into the Airflow container (memory `airflow-host-access`) | `<host>` was resolved to the Proxmox host, where the file does not exist | yes (the operator ran the corrected block) |

## Owed
- [ ] operator: commit `docs/retro/` (README index, the 2026-11-29 apply-deploy retro, this retro) through a PR. This unblocks the SessionStart hook reading them from `main`.
- [ ] operator, after 2026-12-07 06:00 UTC: read the `whd-weekly` ping body. If `loaded=` > 0, run `uv run pipeline export` and re-upload to Tableau Public. The same check for the 2026-11-30 run, carried from 2026-11-29, is unconfirmed.
- [ ] carried over: the healthchecks.io UUID rotation and Taskwarrior 56 from the 2026-11-20 retro.

## Verification loop
```bash
uv run pytest -q                                                    # 90 passed
uv run pytest -q tests/test_state.py -k host_volume                 # 3 passed
git merge-base --is-ancestor e95c979 origin/main && echo ok         # ok
git grep -n defer-load -- airflow infra README.md                   # only the README cost note (ADR 0005 no-op)
# In the Airflow container (memory airflow-host-access):
cd /opt/dol-wage-compliance-pipeline && git rev-parse --short HEAD  # c3572bd, or a later sha that touched IMAGE_PATHS
k=$(doppler secrets get HC_API_KEY_RO -p data-projects -c prd --plain | tr -d '\n'); curl -sS -H "X-Api-Key: $k" https://healthchecks.io/api/v3/checks/ | jq -r '.checks[] | "\(.slug) \(.status) \(.last_ping)"'; unset k   # both up; after 2026-12-07 06:00 UTC, both last pings are 2026-12-07
```

## Failure modes
| What broke | Where it hid | Root cause | Check that now forces it |
|---|---|---|---|
| The deploy block `ssh <host> …/deploy.sh` was run on the Proxmox host and failed with "No such file or directory" | `infra/airflow/README.md` § Deploy (`<host>` placeholder); the agent's operator block | The agent passed the placeholder through without resolving which machine it names. The checkout lives in the Airflow container, not on the Proxmox host. | `review: does every host block name the machine (Proxmox host or Airflow container) and use the container-entry command from memory airflow-host-access?` |
| The path gate ran only before the second commit. PR 1 was committed before `gate.yaml` was read, and the `infra/**` hit surfaced late. | The session's plan-approval step | `loop-constraints` was not invoked after ExitPlanMode | `review: was loop-constraints invoked right after plan approval, with gate.yaml checked against the plan's file list before the first write?` |
| The re-routed resume-log test matched any timestamp. No test read a hand-written checkpoint, so a change to the read side of the on-disk format went untested. | `tests/test_state.py` during Move 2 | Tests moved to a new interface lost assertions. This is the same failure as the 2026-11-29 retro's lesson. | `uv run pytest -q tests/test_state.py -k host_volume   # 3 passed` |

## Process lessons
- Evidence: Failure-mode row 3, and the 2026-11-29 ingest-one-load-path lesson. Rule: before deleting a test that moves to a new interface, list its asserts and grep the replacement for each one. Scope: project (second time in this repo).
- Evidence: #34, Moves 1 and 2. Rule: in a refactor, first make the old functions delegate and run the **unmodified** suite, then re-route the tests. Check with `git diff origin/main -- tests | grep -c '^-[^-]'` printing 0 at the gate. Scope: global-candidate.
- Evidence: this session, where many Read and Bash results came back as a context-mode `ctx_search` stub. Rule: when a result is a stub, re-read with `offset`/`limit`, or write the output to the scratchpad and Read it in parts. Never act on a truncated result. Scope: global-candidate.

## Decisions
- Kept: the `Warehouse` port (two adapters) stays as is. The WHD API wrapper (A2) was rejected as speculative, because `httpx.Client` is already the seam. (plan, improve-codebase-architecture)
- Kept: `StateDir` and `state.open()` own the state directory's layout, the resume rule and the lock. The on-disk format is byte-identical for the live volume, so no migration is needed. (#34)
- Kept: the CLI's `--defer-load` flag and its test stay as a no-op (ADR 0005). Only the DAG, the README and the Airflow runbook stopped passing it.
- Kept: the diagram omits GitHub and Postgres. CI is described in the README text, and Postgres is an Airflow internal. (operator)

## Memory proposals
| Action | Note | Reason |
|---|---|---|
| new | airflow-host-access.md | Already written on 2026-12-02: the deploy host is the Airflow container, entered from the Proxmox host's root shell. On apply, add the Honcho conclusion only. |

Status: applied 2026-12-02 (Honcho conclusion only; shared with the 2026-11-29 proposal)

## Skill feedback
| Skill | Repo | What the agent did | What it should have done | Evidence | Issue |
|---|---|---|---|---|---|
| none | | | | | |

Status: applied 2026-12-02 (no rows)

## Graduation candidates
- `before deleting a test moved to a new interface, grep the replacement for each of its asserts` — test: only this repo (2026-11-29 and 2026-12-02) → fails test
- `in a refactor, run the unmodified suite against delegating old functions before re-routing tests` — test: one project, no incident → fails test
- `a ctx_search stub is not a result; re-read in parts` — test: 3 projects (omarchy-workstation-setup `docs/retro/2026-12-02-plugin-pin-bump.md`, whisper-transcript `docs/retro/2026-12-02-retro-apply-superwhisper-report.md`, this repo) → passed; graduated 2026-12-02 at `/retro apply`

## Next session
1. `/retro apply` on the 2026-11-29 apply-deploy retro (one memory proposal, one skill-feedback row), then on this one.
2. Run the verification loop. After 2026-12-07 06:00 UTC, confirm that both checks are up with last pings on 2026-12-07.
3. Read the 2026-12-07 `whd-weekly` ping body. If `loaded=` > 0, run `pipeline export` and re-upload.
4. Optional: `infra/airflow/README.md` § Verify says "all six names", but seven secrets are mounted (`whd_ping_base` was added later). This is a one-line docs PR, and `infra/**` is gated.

Suggested skills: retro
