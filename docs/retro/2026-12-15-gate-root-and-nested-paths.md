# Retro: gate-root-and-nested-paths

- Date: 2026-12-15
- Repo: ZrobDev/dol-wage-compliance-pipeline · Branch: fix/gate-root-and-nested-paths (PR #42) · Range: 538e7d1..00fe117 (3 commits + 3 merges since 2026-12-12)
- Previous: [2026-12-12-main-ruleset-gate.md](2026-12-12-main-ruleset-gate.md)
- Backlog: no

## State
- #42 `fix(gate): deny protected paths at the root and in subfolders` — merged by the operator (00fe117) after a green `checks` run and Codex's +1 on 3c77431. All 9 new patterns read back from `origin/main`; CI on `main` passed. No deploy needed.
- `tests/test_gate.py` — new, 32 cases. The full suite went from 90 to 122.
- #40, #41 `docs(retro)` — merged 2026-12-12; they land the previous retro and its apply.

## Deviations
none

## Owed
- [ ] operator: land this retro through a PR — `main` refuses direct pushes.
- [ ] operator, optional: `git branch -d fix/gate-root-and-nested-paths` — merged local branch.
- [ ] operator, carried over and overdue: the 2026-12-07 `whd_weekly` run-state check, not done this session. The steps are in the [previous retro](2026-12-12-main-ruleset-gate.md)'s Owed.
- [ ] carried over, not rechecked: the other open items in the previous retro's Owed.

## Verification loop
```bash
uv run pytest -q tests/test_gate.py   # 32 passed
uv run pytest -q                      # 122 passed
grep -cE '^  - "(\.env|\.env\.\*|secrets/\*\*|credentials/\*\*|\*_key\*|\*_secret\*|\*\.p8|\*\.pem|\*\*/\.terraform/\*\*)"$' gate.yaml   # 9
```

## Failure modes
| What broke | Where it hid | Root cause | Check that now forces it |
|---|---|---|---|
| The path gate let a root `.env`, `key.p8` and six other protected names through, and a nested `.terraform/` | `gate.yaml` since 0fb292e; a gate that misses a path prints nothing. No tracked file matched the missing patterns | The entries read like gitignore globs, but the gate uses Python's `fnmatch` on the whole path: `**/x` needs a slash before x, and `x/**` starts at the root | `uv run pytest -q tests/test_gate.py` |
| The newest retro, the retro template and the retro index came back truncated, and each was read a second time | `cat` and `sed` on files over 4 KB | The graduated lesson on bounded reads was not followed, the second session in a row. The previous retro's check only proves that the rule exists | `review: was the first read of every docs/retro and skill file a Read with limit 45 or less?` |

## Process lessons
- Evidence: failure row 1. Rule: a new `gate.yaml` entry that is not tied to one place gets a root form, a nested form and a sample path in `PROTECTED`, and `uv run pytest -q tests/test_gate.py` fails before the pattern is added. Scope: project.
- Evidence: `tests/test_gate.py`; removing `"*.p8"` failed exactly one case. Rule: sample paths in a denylist test are written out, never derived from the list, and each matches one entry family only (`rsa_key.p8` would also match `*_key*` and hide a missing `*.p8`). Scope: project.

## Decisions
- Kept: the older `**/*_key*`, `**/*_secret*`, `**/*.p8` and `**/*.pem`, although `*` in `fnmatch` crosses `/` and the new root forms already match at any depth — the task was additions only (#42).
- Kept: `state/**`, `.github/workflows/**`, `infra/**`, `gate.yaml` and `loop-constraints.md` as root-only entries — each names one place (#42).
- Kept: `gate.yaml` lists itself, so every edit to it stops for the owner; this one was approved in advance (#42).

## Memory proposals
| Action | Note | Reason |
|---|---|---|
| none | | the comment in `gate.yaml` and the test already record the rule |

Status: none

## Skill feedback
| Skill | Repo | What the agent did | What it should have done | Evidence | Issue |
|---|---|---|---|---|---|
| none | | | | | |

Status: none

## Graduation candidates
none

## Next session
1. Run the verification loop above
2. The overdue 2026-12-07 `whd_weekly` check (Owed)

Suggested skills: none
