# Test Reduction Policy

> - **Status:** Active — standing rules for reducing the test corpus. The 2026-09-27 baseline is evidence, not a deletion target.
> - **Use this when:** deciding whether a test can be deleted or merged, or starting a new coverage-backed reduction sweep
> - **Canonical for:** the delete/merge safety rules and the retained-test boundaries
> - **Not canonical for:** verification command ownership (see [`testing.md`](testing.md)), product/runtime contracts, or the history of past campaigns (git history, `docs/archive/`)
> - **Then inspect:** [`testing.md`](testing.md), the candidate test file, and the owning source or contract doc
> - **Last updated:** 2026-12-07 (baseline tables moved to snapshots/test-reduction-baseline-2026-09-27.md)

Coverage data is a **signal only**. Delete or merge a test only when the asserted behavior is
duplicated, obsolete, or already enforced by a static guardrail. Everything else defaults to
retained. Do not delete from this document's own authority: start a new sweep with fresh evidence.

## Baseline conclusions

- **Coverage is a signal only; there is no bulk target.** The three zero-coverage `src/` files are bootstrap shims (`src/ship/desktop_app/__main__.py`, `src/ship/desktop_app/cli.py`, `src/source_discovery.py`), not coverage gaps.
- **The merge hypothesis is dead.** The `table-heavy` bucket was 5 files / 816 lines (0.5% of test lines); no bulk parameterised-table reduction exists.
- **Mock-heavy is not restatement.** `mock-bound` is 95 files / 22% of lines, exercising real behaviour through injected doubles; do not use it as a deletion signal.
- **The corpus is not dominated by restatement.** 212,502 test lines support 5,452 behavioural cases; reduction stays test-by-test against the safety rules below.
- **The 2026-09-28 clone re-sweep found no further safe reductions** beyond local-fixture extraction; methods are in [`measurement-methods.md`](measurement-methods.md).

The measured counts, line-total reconciliation, bucket table, and per-file findings are in
[`snapshots/test-reduction-baseline-2026-09-27.md`](snapshots/test-reduction-baseline-2026-09-27.md).

## Retained Python Boundaries

- Remaining soak-report tests are retained unless a future slice proves a concrete duplicate; current coverage-gap, staging, advisory, and warning-gate tests protect distinct persisted report output and route-facing contracts.
- Pipeline, discovery, source-sync, and packaged-adjacent tests often cover cross-component contracts. Do not delete them just because they are slow or share covered lines; first prove that a narrower seam test plus an existing smoke/release gate covers the same failure mode.
- Bridge conflict-adjudication, packaged-runtime, source-sync, and release-adjacent tests default to keep because their value is compatibility and integration failure detection, not unique line coverage.

## Frontend JS Triage

### Keep despite zero unique file-level coverage

Keep tests that assert persisted data compatibility, payload compatibility, bridge/runtime sequencing, or user-facing behavior even when they share all executed source lines with other files:

- `tests/frontend/unit/local-data-tracking.test.mjs`
- `tests/frontend/unit/local-data-runtime-contract.test.mjs`
- `tests/frontend/unit/saved-runtime-controllers.test.mjs`
- `tests/frontend/unit/jobs-feed-startup.test.mjs`
- `tests/frontend/unit/jobs-feed-bootstrap-confirm.test.mjs`
- `tests/frontend/unit/task-run-view-model.test.mjs`
- `tests/frontend/unit/admin-ops-controller.test.mjs`
- `tests/frontend/unit/admin-registry-controller.test.mjs`
- `tests/frontend/unit/admin-source-policy-review-controller.test.mjs`
- `tests/frontend/unit/live-task-observability.test.mjs`

### Move or keep as tooling policy

These tests exercise repo tooling or harness behavior rather than frontend product UI. Keep them if the tool remains supported; otherwise move policy checks to the owning tool guardrail:

- `tests/frontend/unit/mcp-playwright-server.test.mjs`
- `tests/frontend/unit/playwright-smoke-runtime.test.mjs`
- `tests/frontend/unit/perf-counters.test.mjs`
- `tests/frontend/unit/perf-marks.test.mjs`
- `tests/frontend/unit/startup-metrics-effects.test.mjs`

### Do not re-triage from snapshot deletion

`tests/frontend/unit/jobs-html.test.mjs` is **not** a snapshot file. Its snapshot-style checks over
retired visual structure were removed in 2026, but the file now holds 14 behavioural DOM/contract
assertions (update copy, toolbar status row, table/card alignment, desktop guard classes). Judge
it on its current contents, not on the retired snapshot framing.

Frontend smoke and packaged desktop scripts are release/runtime gates; do not judge them by unit
coverage.

## Where Consolidated Coverage Lives

The pre-2026-09-26 campaign moved duplicated coverage into these owners. They are the reason the
corpus is not larger; do not re-merge or re-split them:

| Concern | Owner |
|---|---|
| Source-text / import / retired-shape policy checks | `tools/repo_health/suite_contract_policy.py` (runs in `npm run lint:repo-guardrails`) |
| City/location noise canonicalization | `tests/jobs/adapters/parsers/test_location.py` + `tests/fixtures/city_regression_corpus.json` |
| Per-test-file line ceilings | `tools/repo_health/test_line_budget_baseline.json` |
| New wall-clock assertions in tests, including values carried through payload fields, dicts, averages, and module-local helpers | `tools/repo_health/timing_assertion_policy.py` (+ empty `timing_assertion_baseline.json`), enforced with `# timing-ok:` markers |
| Area line budgets | `tools/repo_health/loc_baseline.json` |

## Safety Rules

- Do not remove compatibility tests for persisted local data, bridge payloads, release manifests, packaged desktop flows, or source-sync formats without a replacement contract test.
- Prefer merging duplicated parametrized cases over deleting edge-case data.
- If a test only scans source text for architecture policy, migrate it to repo guardrails or delete it; do not keep expanding pytest for repository policy.
- If a test protects a retired behavior, delete it unless the code still accepts that behavior as an intentional compatibility surface.
- Before any new reduction campaign, refresh collection counts and coverage-context evidence. Treat this document's baseline as a starting point, not an evergreen deletion queue.
- After any test deletion, re-run `python tools/repo_health/loc_budget.py --update` **after staging the deletion**. The ratchet compares the index against the baseline, so updating before staging records the pre-deletion count and the pre-commit gate fails on a stale baseline.
