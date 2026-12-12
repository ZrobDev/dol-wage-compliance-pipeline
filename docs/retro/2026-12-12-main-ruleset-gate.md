# Retro: main-ruleset-gate

- Date: 2026-12-12
- Repo: ZrobDev/dol-wage-compliance-pipeline · Branch: main · Range: ba990db..538e7d1 (2 commits + 2 merges since 2026-12-02)
- Previous: [2026-12-02-retro-apply-and-graduation.md](2026-12-02-retro-apply-and-graduation.md)
- Backlog: no

## State
- Ruleset `main-protection` (id 29375764) — active on `main` since 2026-12-12, applied by the operator. Requires a PR, 0 approvals, resolved threads, branch up to date and `checks`; merge or squash only. No bypass. The live ruleset equals `.github/rulesets/main-protection.json`.
- #37 `ci: record the main-protection ruleset` — merged (538e7d1). No deploy needed.
- #38 throwaway, green — closed unmerged, branch deleted — read `CLEAN`.
- #39 throwaway, one failing test — closed unmerged, branch deleted — read `BLOCKED`. The run had 1 failed and 90 passed.
- #36 `docs(retro)` — merged 2026-12-02 (0492dcc), after the previous retro's range.
- Plan Phase 1: done for this repo and for `agent-skills`. The other three repos were not checked this session.

## Deviations
Plan: `docs/retro/2026-12-12-hard-gates-and-plan-day-plan.md` in ZrobDev/home, Phase 1. Method: `docs/retro/2026-12-12-main-ruleset-gate.md` in ZrobDev/agent-skills.

| Plan said | What was done | Why | Asked |
|---|---|---|---|
| A throwaway PR with a failing check cannot be merged | Read GitHub's merge status and compared it with a green PR; no merge was attempted | Same method as `agent-skills`: an attempt on a faulty ruleset would land the broken test | no |
| One red and one green PR, then close the red one | #37 was meant to be the green one but was merged before the ruleset was live, so #38 was opened as the green one, then closed and its branch deleted | The proof needs an open green PR while the ruleset is active | no (announced the turn before) |
| Ruleset: no deletion, no force-push, PR, checks, up to date, no bypass | The copy also requires resolved threads, dismisses stale approvals and turns off rebase merges | The operator asked for a copy that changes only the check names | yes |
| (premise) every PR gets the required check | #35 never got a `checks` run; `checks` was required anyway | #35 was opened during a GitHub Webhooks and Actions incident, and `ci.yml` has no filters | no (reported before the apply) |

## Owed
- [ ] operator: land this retro through a PR; a direct push to `main` is now refused.
- [ ] operator: Phase 1 in `vps-claude-setup`, `n8n-automation`, then `omarchy-workstation-setup`, one session each — closes Phase 1. Skip any already done.
- [ ] operator, optional: `git branch -d ci/main-protection-ruleset` — merged local branch.
- [ ] operator, carried over and now due: the 2026-12-07 `whd_weekly` run-state check in the [previous retro](2026-12-02-retro-apply-and-graduation.md)'s Verification loop. If `ingest` reads `success`, run `uv run pipeline export` and re-upload to Tableau Public.
- [ ] carried over, not rechecked: the other open items in the previous retro's Owed (whisper-transcript graduation, `infra/airflow/README.md` secret count, healthchecks.io UUID rotation, Taskwarrior 56).

## Verification loop
```bash
gh api repos/ZrobDev/dol-wage-compliance-pipeline/rulesets/29375764 --jq .enforcement      # active
gh api repos/ZrobDev/dol-wage-compliance-pipeline/rules/branches/main --jq length          # 4
diff <(gh api repos/ZrobDev/dol-wage-compliance-pipeline/rulesets/29375764 | jq -S '{name,target,enforcement,bypass_actors,conditions,rules}') <(jq -S . .github/rulesets/main-protection.json) && echo same   # same
gh pr view 39 --json state,mergedAt --jq '"\(.state) \(.mergedAt)"'                        # CLOSED null
uv run pytest -q                                                                           # 90 passed
```

## Failure modes
| What broke | Where it hid | Root cause | Check that now forces it |
|---|---|---|---|
| The operator reported the ruleset as applied; GitHub had none, and `main` was still unprotected | The report itself; #37 was merged, which looks like progress | Not confirmed. Merging #37 only stores the file, which GitHub does not read | `gh api repos/ZrobDev/dol-wage-compliance-pipeline/rules/branches/main --jq length` prints 4, not 0, before any proof PR is opened |
| #35 was merged with no CI run at all | Merged PR list; a PR with no checks shows nothing red | Opened 17:28 UTC on 2026-12-02, inside GitHub's "Incident with Webhooks and Actions" (16:26 to 20:51 UTC), the likely cause | `gh pr view <n> --json statusCheckRollup --jq '.statusCheckRollup \| length'` prints at least 1; on 0, close and reopen the PR. The ruleset now blocks the merge |
| Two read-only status calls were denied | The global deny rule `Bash(gh api *merge*)` | The rule matches text: `gh api` and, later in the same command, `mergeStateStatus`. Confirmed by the hook message on the second call; the first matches the same pattern | `review: is every gh api call in its own Bash call, with no "merge" text after it?` |
| The plan, the method retro and the retro template came back as `ctx_search` pointers | `cat` and `sed` on files over 4 KB | A graduated lesson was not followed; it names Read with offset and limit | `grep -c 'ctx_search. pointer is not a result' "$HOME/.claude/rules/common/lessons.md"` prints 1; follow it from the first read |

## Process lessons
- Evidence: failure row 1; also this repo's 2026-11-29 retro (deploy) and agent-skills 2026-12-12 failure row 2 (#27). Rule: when the operator says "done", "merged" or "applied", read the live state with one command before the step that depends on it. Scope: global-candidate.
- Evidence: #38 and #39. Rule: to prove a merge gate, open both PRs after the ruleset is live, differing in one line; `CLEAN` against `BLOCKED` is the proof. Keep the ruleset PR out of it, since it can be merged first. Scope: project.
- Evidence: failure row 3. Rule: read `mergeStateStatus` with `gh pr view` in its own call, never next to a `gh api` call. Scope: project.

## Decisions
- Kept: the agent prepares the ruleset file and the operator applies it, even after the "applied" report proved wrong (plan, Phase 1).
- Kept: `.github/rulesets/main-protection.json` is a record that GitHub does not read; a change there must also be applied to ruleset 29375764 (#37).
- Kept: `checks` is the only required check; it is the only job in `ci.yml`, which runs on every `pull_request` with no filters (plan, Phase 1).

## Memory proposals
| Action | Note | Reason |
|---|---|---|
| new | main-protection-ruleset.md | `main` takes changes only through a PR with a green `checks` run; a PR whose run never started needs a close and reopen; editing the JSON does not change ruleset 29375764 |

Status: applied 2026-12-12 (memory note created; one Honcho conclusion)

## Skill feedback
| Skill | Repo | What the agent did | What it should have done | Evidence | Issue |
|---|---|---|---|---|---|
| none | | | | | |

Status: none

## Graduation candidates
- When the operator reports a step as done, read the live state with one command before the step that depends on it — test: 2 projects: dol-wage-compliance-pipeline (2026-11-29 deploy, 2026-12-12 ruleset), agent-skills (2026-12-12, cleanup ran while #27 was open) → pass

## Next session
1. `/retro apply`: one memory proposal and one graduation candidate
2. Run the verification loop above
3. The overdue 2026-12-07 `whd_weekly` check (Owed)

Suggested skills: retro
