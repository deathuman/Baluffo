# Admin Run Diagnostics Follow-ups Plan

> - **Class:** enhance-stable
> - **Trigger:** the 0.3.071 Admin drawer names the run whose feed survived on a
>   failed fetch, while its Copy button's payload still carries only the short
>   failure text; the drawer's warning-only failure line has no test; and the
>   admin shell has 25 bytes of headroom, so the payload work must stay in the
>   lazy Ops chunk
> - **Verified against:** `5438c3c4` (payload builder, renderers, copy controller,
>   bundle budget test, and the doc that owns the 295 KiB rule read from the tree)
> - **Status:** Planned — P1–P3 not started

## Scope

Close the three gaps left after the preserved-run failure line shipped, without
adding weight to the Admin first paint:

1. the bounded diagnostics copy payload names the preserved run, not only the
   screen;
2. the drawer's 0-failed-source line is pinned by a test, the way the run row's
   version already is;
3. the admin shell's remaining headroom is measured, recorded where the next
   author reads it, and held by the payload slice choosing the lazy chunk.

In scope: `frontend/admin/render/ops-shared.js`,
`frontend/admin/render/ops-history.js`,
`tests/frontend/unit/ops-preserved-run-failure-line.test.mjs`,
`tests/frontend/unit/admin-ops-run-detail-drawer.test.mjs`,
`docs/admin-bridge-api.md`, `docs/architecture-ai-map.md`, `docs/CHANGELOG.md`
(the user-facing bullet, under the version section open at the time), and
`docs/INDEX.md`.

Not in scope: the bridge fetch report or its summary sidecar (they already carry
`preservedPreviousOutput`, `preservedRunId`, `preservedRunStartedAt`,
`preservedRunFinishedAt` — `docs/admin-bridge-api.md`), the on-screen sentence or
its placement, the copy controller (`frontend/admin/app/ops/health-actions.js`
serializes whatever it is handed), shell byte reclamation, and the fetcher,
discovery or history-trend cards: the retired follow-up record left them out
deliberately, because only the drawer line and the run row's failed cell answer
the question today.

## What ships today (verified)

| # | Fact | Where |
|---|---|---|
| 1 | The copy payload is `buildTaskRunDiagnostics(row, { rowArea, runView })`; it carries `warningSummary`, `failureSummary` and `remediationHint`, and no preserved-run field | `frontend/shared/task-run-view-model.js:736`, fields at `:782–790` |
| 2 | That builder is an **admin-shell input**, not lazy code — the build reports it among the largest shell inputs when the shell overflows — so the new field must not go there | `scripts/build_desktop_frontend.mjs:197` (overflow report); shell rule at `docs/architecture-ai-map.md:135` |
| 3 | The row view already computes the sentence in the lazy chunk and builds the payload there | `frontend/admin/render/ops-history.js:371–383`, `:438`, `:447` |
| 4 | The drawer's failure line is `[detail.failureSummary, preservedFailure]` joined with `" | "`; the warning has its own block | `frontend/admin/render/ops-run-detail.js:315–320` |
| 5 | The Copy button lives in the drawer markup (`__runDetailHtml`), not the history markup, and its delegated handler hands the row view's `diagnosticsPayload` to the controller, which `JSON.stringify`s it to the clipboard unchanged | `frontend/admin/render/ops-run-detail.js:336`; `frontend/admin/render/ops-history.js:539–576`; `frontend/admin/app/ops/health-actions.js:181–195`; wired at `frontend/admin/app/ops/health-render.js:147`; the harness that clicks it is `tests/frontend/unit/admin-ops-run-detail-drawer.test.mjs:52–77` |
| 6 | `formatPreservedPreviousRun` owns the gate (failed **fetch**, `preservedPreviousOutput === true`, non-empty `preservedRunId`) and the sentence; an unparseable start stamp is dropped from the sentence | `frontend/admin/render/ops-shared.js:22–37` |
| 7 | The new test file has 5 cases (180 lines) and no 0-failed-source drawer case; the file ceiling is 400 lines | `tests/frontend/unit/ops-preserved-run-failure-line.test.mjs`; `tools/repo_health/test_line_budget_baseline.json` |
| 8 | The admin shell is 302,055 B of its 302,080-byte hard ceiling (**25 B** left); the budget is asserted, never raised | measured with `node scripts/build_desktop_frontend.mjs --root <dir>`; `tests/frontend/unit/desktop-frontend-bundle.test.mjs:69–72`; ceiling pinned at `tools/repo_health/frontend_structure_guardrails.mjs:217–226` |

## Work

### P1 — the copy payload names the preserved run

Decisions:

- **The chunk owns the field.** Compose it where the row already has the summary
  and the derived `taskType`/`status`, and spread it over the built payload:
  `diagnosticsPayload: { ...buildTaskRunDiagnostics(row, { rowArea, runView }), preservedRun }`.
  Never inside `frontend/shared/task-run-view-model.js`; P3 checks the shell bytes
  did not move.
- **One gate owner.** Extract `preservedRunIdentity(summary, { taskType, status })`
  in `ops-shared.js` returning `{ runId, startedAt, finishedAt } | null`, and make
  `formatPreservedPreviousRun` format that result. The screen sentence and the
  payload then cannot disagree about *which* run is named, and the strict-boolean
  / fetch-only / failed-only rules stay in one place.
- **One stamp rule.** `startedAt` and `finishedAt` are the trimmed summary values
  **normalized to `""` when `Date.parse` rejects them**, exactly the rule the
  sentence uses when it drops an unparseable start. A payload stamp the screen
  suppressed would be the disagreement the helper exists to prevent; consumers
  receive ISO strings or `""`, never `"unknown"` and never a localized date.
- **`preservedRun: null` when the gate fails.** A completed run, a pipeline run or
  a discovery run gets `null`, not an absent key, so a consumer can distinguish
  "no preserved run" from "field missing in an older build". The unnamed
  preserve is the case a consumer is most likely to misread: with
  `preservedPreviousOutput: true` and an empty `preservedRunId` the field is
  `null` too, because naming the empty run's own identity would be a lie. That
  case is pinned by a payload case, not left to the sentence's behaviour.
- **Keep `version: 1`.** The field is additive and optional; consumers that ignore
  it are unchanged.

Record the contract in `docs/admin-bridge-api.md`: the field name `preservedRun`,
its shape `{ runId, startedAt, finishedAt } | null`, raw ISO strings with `""` for
an absent or unparseable stamp, and the unnamed-preserve rule above. The plan is
closed at the end of the work, so the doc is where the contract has to survive.
Also update that doc's existing copy-payload sentence, which says the bounded
payload keeps only the short failure text, and add a changelog bullet under the
open version section saying the Copy button now includes the preserved run.

### P2 — pin the drawer's warning-only failure line

- **The drawer case** goes in `tests/frontend/unit/ops-preserved-run-failure-line.test.mjs`:
  `analysis.failureSummary === ""`, a `warningSummary`, and the preserved
  sentence. The failure div is exactly the sentence (no leading `" | "`) and the
  warning renders in its own block, not doubled into the failure line. This is a
  **pin**, not a failing-first case: the current code already renders it.
- **The payload cases** go in the same file and are failing-first: the row's
  `diagnosticsPayload.preservedRun` names the run for a failed fetch, and is
  `null` for a completed fetch, a failed pipeline run and a failed discovery run.
- **The copy-through case** extends the existing drawer harness
  (`tests/frontend/unit/admin-ops-run-detail-drawer.test.mjs:52–77`), which
  already builds `__runDetailHtml` and clicks a real copy button through the
  detail host. Assert the captured payload carries `preservedRun`; the history
  markup carries no copy button (`data-ops-run-diagnostics-copy`), so a
  history-row click would prove nothing. The case lives in that file, not with
  the other two, because that harness already owns the delegated drawer click.

Decision: do **not** unify the row and drawer joins. The row shows failure text,
otherwise preserved-then-warning, in one tooltip; the drawer shows failure plus the
sentence, with the warning in its own block. They are different presentations of
one sentence, and a shared join would need a surface flag. The sentence stays the
single owner; each join is pinned by a test.

### P3 — record the shell headroom and hold it

- Add the **rule and the measure command** to `docs/architecture-ai-map.md:135`,
  beside the 295 KiB ceiling: build each page from its root HTML with
  `node scripts/build_desktop_frontend.mjs --root <tmp>` and read
  `pages[].shellBytes`, and put new shell weight behind a dynamic import. Keep the
  current figure out of that routing doc (dated evidence belongs in `snapshots/`
  or this plan's open-items row 3).
- Verify P1/P2 add **zero** shell bytes: record the `admin` `shellBytes` at the
  slice's start in this plan's open-items row 3 (replacing the `5438c3c4`
  figure) and quote it in the P1 commit message, then run
  `node --test tests/frontend/unit/desktop-frontend-bundle.test.mjs` and require
  the same figure. If it moved, the change reached a shell module and belongs in
  `frontend/admin/render/*` instead. If another change lands first, re-measure at
  the slice's start rather than comparing against this plan's number.
- No reclamation slice now. Trigger for one: the first feature that genuinely
  needs shell bytes; then move a named module behind a dynamic import, using the
  build's overflow report to pick it.

## Open items

| # | Item | Where it will be handled | Pinned by | Status |
|---|---|---|---|---|
| 1 | Payload names the preserved run | `ops-shared.js` `preservedRunIdentity`; `ops-history.js:438` payload spread | payload cases + drawer copy-through | Open |
| 2 | Drawer 0-failed-source line | `ops-run-detail.js:315` (unchanged code, new pin) | new drawer case | Open |
| 3 | Shell headroom recorded and held | `docs/architecture-ai-map.md:135`; bundle test | `desktop-frontend-bundle.test.mjs` | Open |

## Verification

```bash
npm run test:frontend:unit
node --test tests/frontend/unit/ops-preserved-run-failure-line.test.mjs
node --test tests/frontend/unit/admin-ops-run-detail-drawer.test.mjs
node --test tests/frontend/unit/desktop-frontend-bundle.test.mjs   # admin shellBytes unchanged from the slice's start
python -m pytest tests/test_release_docs.py tests/test_plan_lifecycle_tripwires.py -q
```

P1 is done when the copied JSON names the run for a failed fetch and carries
`null` on every other run. P2 is done when the payload and copy-through cases fail
before the implementation and pass after, and the drawer pin passes on both trees.
P3 is done when the bundle test reports the same admin `shellBytes` as at the
slice's start and the architecture map states the rule and the measure command.

## Risks

- The payload grows by one small object; it is already bounded by
  `DIAGNOSTIC_LIST_LIMIT`, so the clipboard text stays bounded.
- A future author adding the field to `buildTaskRunDiagnostics` instead of the
  chunk spends shell bytes the shell does not have — the bundle test's margin is
  the guard, and P3's doc line says where the field belongs.
- The copy-through case depends on the drawer's delegated copy listener; if that
  wiring moves, the test names the failure rather than silently passing on a
  payload built but never copied.
