# Admin Storage UI Consolidation Plan

> - **Class:** cleanup
> - **Trigger:** the shipped simplification
>   ([`admin-storage-ui-simplification-plan.md`](admin-storage-ui-simplification-plan.md),
>   S1–S4) closed the controls but left two size views, three space scopes and four
>   status lines on the open panel, and it still renders a sentence saying
>   auto-reclaim has to be armed by hand when it arms itself
> - **Verified against:** `914f6be2` (markup, controller, renderers, and the reclaim
>   startup chain read from the tree); S1–S5 implemented in the working tree
> - **Status:** Implemented — S1–S6 landed, pending a visual review of the rendered panel

## Scope

Make the open Database storage panel read as one section: one card answering "how
big is this, and is it healthy", one place where progress and state appear, and the
risky operations still one disclosure away. No behaviour is removed and no new
action is invented.

In scope: `admin.html`, `frontend/admin/app/storage-breakdown.js`,
`frontend/admin/render/storage-{tables,diagnostic,reclaim-dialog}.js`,
`styles/admin.css`, and the frontend unit tests that pin their markup and copy.

Not in scope: routes, request or response shapes (`/ops/storage-health`,
`/ops/storage-diagnostic`, `/ops/storage-maintenance/*`, `/ops/storage-rebuild`,
`/ops/storage-reclaim`), controller polling budgets (S6 adds one status read of the
existing reclaim route to the Action Center's full poll), retention / compaction /
rebuild / delete semantics, the reclaim policy, thresholds or verdicts, and every
file under `src/`. No slice here changes a measured number.

## What ships today (verified)

Twelve surfaces, read from `admin.html:91–193` and their renderers:

| # | Surface | Where | Reads as | Disposition |
|---|---|---|---|---|
| 1 | Panel and summary status | `admin.html:91`, `:98` | Disclosure plus one `role="status"` line | Keep; the only collapsed signal |
| 2 | Refresh / Quick check | `admin.html:103`, `:104` | Primary row | Keep |
| 3 | Retained-copy line | `admin.html:106`; `renderStorageRetainedCopyHtml` at `storage-tables.js:427` | "Retained copy 412 MB — rollback available under Advanced" | Keep; it must stay outside Advanced |
| 4 | Advanced | `admin.html:107–137` | Four labelled groups: Cleanup, Rebuild, Rollback copy, Audit | Keep; reorder, no new controls |
| 5 | Reclaim health line | `admin.html:140`; `renderStorageReclaimHealthHtml` in `render/storage-reclaim.js` | WAL / verdict sentence | Merge into the card verdict |
| 6 | Shrink the feed database | `admin.html:141–154` | Rehearse / Run / Stop, above every other block | Move into Advanced (S4) |
| 7 | Reclaim modal | `admin.html:155–164` | Live run dialog | Keep unchanged |
| 8 | Maintenance preview / progress | `admin.html:165`, `:166` | Cleanup preview and phase line | Keep in the body |
| 9 | Rebuild block | `admin.html:167–175` | Own heading, own status, own protection note | Keep; one state home |
| 10 | Write lock | `admin.html:176` | Holder and duration | Fold into the card facts |
| 11 | Tables body | `admin.html:177` → `storage-tables.js:471` | "Space at a glance" (`:542`): Database size, Allocated space, "Free space", Last checked, Integrity, largest tables, Technical details | Becomes the card (S1) |
| 12 | "Checks and results" | `admin.html:180–191`, heading `:183`; `renderStorageDiagnosticHtml` in `storage-diagnostic.js` | Second heading, second status, quick card "Space used by saved rows" (`renderQuickSpace` at `:178`) | Merge the report into the card, delete the duplicate heading |

Two collisions the merge has to resolve, not repeat:

- **"Free space" means the SQLite freelist in the card** (`freelistBytes` in the
  card stats) **and the disk in the shrink preview / verdict** (`freeDiskBytes`).
  Both are legitimate; the same words for different quantities are not. The card
  keeps the freelist as **Reusable space**, and disk headroom belongs to the shrink
  section alone, where a disk question is actually being asked.
- **Three scopes share one word, "size"**: the file (`databaseBytes`), page
  allocation (`allocatedBytes`), and sampled row text (the quick-check estimate).
  Each number keeps one label and one home; the card states which is which once,
  under Technical details.

## Settled decisions

Three questions that were open in the previous pass are closed. Each is recorded
with the evidence that decided it, because the next reader will otherwise re-open
it.

### 1. Run maintenance stays in Advanced; no "clean up now" is invented

The pass behind **Run maintenance** is the store's own post-serve maintenance path
exposed for an explicit click (`start_storage_maintenance`, documented at
`src/bridge/storage_health.py:336`; the store runs the same path once after serving,
`src/storage/baluffo_store.py:1158`). Its unique value is "now", and its **Stop** is
the only abort for a running compaction
(`POST /ops/storage-maintenance/cancel`). Moving it out of Advanced would either
duplicate Preview cleanup beside it or re-expose an irreversible compaction as a
primary action — the exact shape S1–S4 removed.

There is no shipped "clean up now" operation to link to. The only manual cleanup
actions are the three already behind Advanced: Preview cleanup (read-only), Run
maintenance (deletes older saved feed versions, then compacts), and Stop. This plan
adds no fourth.

**Therefore:** the Cleanup group keeps its three controls, gains a one-sentence
statement of what Run maintenance deletes and what it cannot interrupt, and stays
inside Advanced. The primary row remains Refresh and Quick check.

### 2. Audit tables stay on screen

`renderStorageTablesHtml` renders every measured table with a human label from
`TABLE_LABELS` and the raw table name in `data-table-name`
(`storage-tables.js:3–15`, `:471`). It is the only place an operator can match a
number to a table they will see in `sqlite3`, a support thread, or a schema note.
Technical details and Export JSON are second exits, not replacements: the details
disclosure carries method, budget, completeness and capture time, and the JSON
carries the full audit.

**Therefore:** the merged card keeps the table with raw names on screen. The full
audit keeps its exact-allocation tables and its Export JSON. Raw names are not
translated into friendlier prose and are not hidden behind a disclosure.

### 3. Auto-reclaim arms itself; no user action

The shipped chain does not need an arming click:

- `_schedule_reclaim_startup_checks` (`src/bridge/admin_entrypoint_runtime.py:142`)
  schedules the check when the bridge starts serving.
- It calls `maintain_auto` (`src/bridge/storage_reclaim_triggers.py:120`) after
  roughly 60 s, which runs a rehearsal (`follow_up=True`).
- The rehearsal's result reaches `auto_arm_decision`
  (`src/storage/reclaim_policy.py:219`) through `_ask_after_rehearsal`
  (`storage_reclaim_triggers.py:363`); a qualifying rehearsal arms the host and
  `autoArm` is written when the run settles (`src/bridge/storage_reclaim.py`).
- An idle probe re-checks every 3 h, and a failed rehearsal is retried after 24 h.
- Arming **is** the measurement: every automatic start is still gated by the bloat
  verdict and every safety blocker (`auto_start_summary`,
  `reclaim_policy.py:166`).

`BALUFFO_RECLAIM_AUTO_ENABLED=0` blocks even the rehearsal and `=1` forces the
switch (`auto_reclaim_switch` at `storage_reclaim.py:157`, `auto_reclaim_enabled`
at `:180`); both are operator overrides, not prerequisites.

**The only defect was copy.** `storage-reclaim-dialog.js:103` rendered
*"Auto-reclaim is not armed yet: a rehearsal has to measure this host first."* for
`reason === "not-armed"`, which reads as a task for the operator. The truthful
sentence is that Baluffo is still measuring this host and rehearses on its own
after startup. **Landed:** the line now names that rehearsal and says no action is
needed, and `tests/frontend/unit/admin-storage-reclaim-dialog.test.mjs:254` asserts
the new wording instead of the old one. The chain itself is unchanged.

## Target shape

Three blocks, top to bottom, inside the panel body.

### Header row (unchanged position)

Refresh, Quick check, the retained-copy line, and the Advanced disclosure. One
sentence of context above them; nothing else.

### One `Storage` card

Replaces "Space at a glance" (`storage-tables.js:542`) and "Checks and results"
(`admin.html:183`). Order:

1. **Verdict line**: one short sentence and one pill. Sources in priority order: a
   running rebuild or maintenance, then the reclaim verdict
   (`renderStorageReclaimHealthHtml`), then the snapshot kind. This is the only
   health claim in the panel; the collapsed summary uses the same function so the
   two cannot disagree.
2. **Stats row**: Database size, Reusable space (freelist), Last checked, Integrity,
   Write lock. Disk free appears only in the shrink section.
3. **Largest tables**: existing rows, raw table names, share bars, notices.
   Unchanged renderer, new parent.
4. **Quick-check report**: the "Space used by saved rows" card with its
   current-versus-older bar, rendered on demand inside the card under its own
   subheading. No second top-level heading, no second "Not run" status: the card's
   status line carries `Checking…` / `Check complete` / `Partial results`.
5. **Technical details**: method, budget, completeness, capture time, and the
   quick-check generation tables. Everything an expert wants, one click deep,
   nothing repeated above.

### Advanced (collapsed)

Four groups, in the order of consequence:

1. **Cleanup** — Preview cleanup relabelled "See what cleanup would remove" (route
   and payload unchanged), then Run maintenance, then Stop. One line states that
   Run maintenance deletes older saved feed versions and then compacts, and that
   compaction cannot be interrupted.
2. **Shrink** — the whole `admin-storage-reclaim-panel` moves here (Rehearse / Run /
   Stop plus the `admin-storage-reclaim-dialog` note). The reclaim modal does not
   move and is unaffected: it is driven by the live run payload, not by the panel's
   location. A live run also renders in the panel body (status plus Stop): a
   desktop run has no modal, so closing Advanced would otherwise hide its only
   progress and its only Stop. The panel carries no second heading: the group
   label names it and its status sits on the group row.
3. **Rebuild** — Rebuild current feed, Stop rebuild, Roll back, Delete old database,
   with the rebuild block's state moved next to the controls that cause it.
4. **Audit** — Full storage audit, Cancel, Export JSON. No group note: the
   header sentence already says the full audit measures exact allocation, and the
   empty audit body repeats it beside the button.

The Advanced hint names all four ("Cleanup, shrink, rebuild, rollback, delete, and
the full audit") so the moved shrink control stays discoverable while collapsed.

## Slices

Each slice is independently shippable, UI and its tests only, with the previous
slices' markup in place.

### S1 — one card, one verdict

**Files:** `admin.html`, `frontend/admin/render/storage-tables.js`,
`frontend/admin/render/storage-diagnostic.js`,
`frontend/admin/app/storage-breakdown.js`, `styles/admin.css`,
`tests/frontend/unit/admin-storage-tables-render.test.mjs`,
`admin-storage-tables-controller.test.mjs`.

Remove the "Checks and results" section wrapper and its status span; render the
quick-check report into a region inside the card. Rename "Free space" to "Reusable
space" and add the disk / freelist distinction note. Fold the write-lock line into
the stats row. Keep every id in the panel's ref map working.

**Acceptance:** a loaded panel has one heading above the stats and one pill; Quick
check fills the card instead of a second section; no number is lost; the duplicate
"Not run" status is gone;
`node --test tests/frontend/unit/admin-storage-tables-render.test.mjs` passes with
the updated copy.

### S2 — Advanced reorganized around consequence

**Files:** `admin.html`, `styles/admin.css`,
`tests/frontend/unit/admin-storage-tables-controller.test.mjs`.

Reorder the four groups to Cleanup, Shrink (placeholder until S4), Rebuild, Audit;
add the one-sentence cleanup explanation; rewrite the Advanced hint. No control is
added or removed in this slice.

**Acceptance:** all existing ids resolve; group order matches the target; no
mutating control is outside Advanced.

**Landed:** the groups read Cleanup, Shrink, Rebuild, Audit; Rebuild absorbed the
old separate Rollback copy group, and Cleanup states the delete / interrupt
boundary. The Shrink group took the real `admin-storage-reclaim-panel` in the same
change: a placeholder with no control would have shipped a bare group label, so
S4 below records only the copy fix, which had already landed.

### S3 — cleanup area speaks like the operation

**Files:** `admin.html`, the frontend unit test that pins the maintenance labels.

Relabel Preview cleanup to "See what cleanup would remove"; state the delete /
interrupt boundary once, in the group; keep the preview and progress renderers
unchanged.

**Acceptance:** the preview route is still the only thing that button calls; Run
maintenance still starts the same pass; Stop still cancels by run id; the progress
line still shows without opening Advanced.

**Landed:** the button reads *See what cleanup would remove*; the preview and
progress renderers are unchanged, and the group still states the delete /
interrupt boundary once.

### S4 — shrink moves into Advanced, and the auto-reclaim sentence is corrected

**Files:** `admin.html`, `frontend/admin/render/storage-reclaim-dialog.js`,
`styles/admin.css`, `tests/frontend/unit/admin-storage-reclaim-dialog.test.mjs`.

Move the `admin-storage-reclaim-panel` section into Advanced's Shrink group, keeping
`-dialog`, `-rehearse-btn`, `-run-btn`,
`-stop-btn`, and the modal where it is. Replace the `not-armed` copy at `:103` with:
*"Auto-reclaim is on its way: Baluffo measures this host after startup and arms
itself when the copy qualifies. No action needed."* Keep the existing tone rules:
the `armed` and `kill-switch` branches are unchanged.

**Landed:** the sentence is corrected, and the panel move landed with S2 so the
group never shipped empty; the modal stayed in the body. A later fresh-eyes pass
removed the panel's own `Shrink the feed database` heading, so the group label is
the only name for it. A follow-up removed the duplicate group-row status; the
dialog's status line is now the panel's single source.

**Acceptance:** closed Advanced shows no shrink control; the reclaim modal still
opens and stops a run; the panel renders the new sentence and the test asserts the
new wording and the absence of "not armed yet"; no `src/` file changes.

### S5 — audit, empty states, and words that still point at moved controls

**Files:** `admin.html`, `frontend/admin/render/storage-{tables,diagnostic}.js`,
`frontend/admin/app/storage-breakdown.js`, `styles/admin.css`, the render tests.

Sweep the strings: empty states that say "Run Quick check to fill this panel" point
at the card; the Advanced note describes all four groups rather than only the audit;
"Technical details" says what it holds; the audit tables keep raw names and the
export stays. Delete any status line made redundant by S1 and any CSS rule left with
no node.

**Acceptance:** no empty state references a control that is not visible or a panel
that no longer exists; every state the old panel showed (not run, running, partial,
failed, complete, held, cancelled) is reachable in the new markup;
`node --test tests/frontend/unit/admin-storage-tables-render.test.mjs
tests/frontend/unit/admin-css-guards.test.mjs` passes.

**Landed:** the quick-check idle state points at the card above it, the redundant
audit group note is gone, the table snapshot's disclosure names what it holds, and
the orphaned legacy table/diagnostic rules (including the whole `max-width: 700px`
block) are gone. The reclaim regression review added a
body-level live line with its own Stop, asserted by
`tests/frontend/unit/admin-storage-reclaim-live-line.test.mjs`. Maintenance and
rebuild use the same shape: their status text stays in the panel body and each
has its own body-level Stop, rendered from the same state as the Advanced one.

### S6 — terminal-run outcome

**Files:** `admin.html`, `frontend/admin/app/storage-breakdown.js`,
`frontend/admin/app/storage-reclaim-panel.js`,
`frontend/admin/render/storage-reclaim-dialog.js`,
`frontend/admin/app/action-center.js`, `styles/admin.css`, and the storage /
Action Center unit tests.

The collapsed summary keeps the last finished reclaim or maintenance result until
its **Dismiss** button is pressed. The result lives in one `localStorage` slot
(`baluffo_storage_outcome_v1`), so a reload paints it again instead of burying it;
a restored result is not toasted a second time, and Dismiss removes the slot. The
slot also names the install that produced the result: the health payload's stable
`installId` (kept in `baluffo-install-id.json` under the data directory, so two
deployments mounted at the same absolute path stay distinct) plus the data
directory, resolved from `dataDir` or its `databasePath` parent. When both sides
carry an id it decides; otherwise the path does, so a first health reading
from another install drops the slot, because the browser origin is shared and the
pill must never present another install's run as this one's. A run
this page saw active and then terminal also emits a toast. The Action Center adds a
`storage_run` row for a maintenance failure or a reclaim that failed, was
interrupted by a restart, or was superseded by a database write, using the
maintenance record already in `/ops/storage-health` and one status read of the
existing `/ops/storage-reclaim` route in its existing 30 s storage poll. A hidden
reclaim modal or closed Advanced therefore cannot hide the outcome. A terminal
status first loaded on a page is not announced as a new finish, and a stopped run
is the operator's own action, so it is not promoted.

**Acceptance:** a finished maintenance or reclaim result stays in the collapsed
summary through a reload until Dismiss; Dismiss also clears it for the next load; a
repeat terminal read does not toast twice; a run that finishes while the panel is
closed is recorded from the Action Center's poll; a failed, interrupted or
superseded reclaim and a failed maintenance add a `storage_run` Action Center row
whose Review opens storage and Advanced; no `src/` file changes.

**Landed:** the summary's Dismiss button is
`admin-storage-tables-outcome-dismiss-btn`; the reclaim controller reports only
running→terminal transitions; maintenance reads the same transition from
`runtimeRetention`; the Action Center's new signal is pinned by
`tests/frontend/unit/admin-action-center-storage-signals.test.mjs` and
`admin-action-center-signals.test.mjs`, and the terminal outcome — including its
reload and Dismiss persistence — by `admin-storage-outcome.test.mjs` and the
maintenance controller test. A page reloaded during a live reclaim never opens the
panel, so the Action Center's full poll feeds its `/ops/storage-reclaim` payload to
the breakdown (`acceptStorageReclaim`); the panel tracks the run, settles it, and
paints the summary without rendering its closed body or starting its own 3 s
follow-up poll, which would only duplicate that read.

## Invariants

- **Stable ids, except the redundant shrink status.** `admin-storage-tables`, `-tables-status`,
  `-tables-refresh-btn`, `-quick-check-btn`, `-retained-copy`, `-advanced`,
  `-maintenance-preview-btn`, `-maintenance-btn`, `-maintenance-cancel-btn`,
  `-rebuild-btn`, `-rebuild-cancel-btn`, `-rebuild-rollback-btn`,
  `-rebuild-backup-delete-btn`, `-diagnostic-btn`, `-diagnostic-cancel-btn`,
  `-diagnostic-export-btn`, `-maintenance-status`, `-reclaim-health`,
  `-reclaim-panel`, `-reclaim-dialog`, `-reclaim-rehearse-btn`,
  `-reclaim-run-btn`, `-reclaim-stop-btn`, `-reclaim-modal`,
  `-maintenance-preview`, `-maintenance-progress`, `-rebuild`, `-write-lock`,
  `-tables-body`, `-diagnostic`, `-diagnostic-status`, `-diagnostic-body`,
  `-tables-outcome-dismiss-btn`.
- **The shrink panel owns its status.** The Shrink group row has no status
  element; `-reclaim-dialog` renders the only reclaim status. The body-level
  live line still mirrors the running status while Advanced is closed.
- **No route or shape moves.** Every control calls what it calls today. S6 adds one
  read of the existing `/ops/storage-reclaim` route to the Action Center's existing
  full poll; no route handler, payload, or controller budget changes.
- **Progress is visible while Advanced is closed.** A running maintenance, rebuild
  or reclaim run shows in the body and the summary without opening Advanced; Stop
  is reachable in the body for the run that owns it. The full audit is the
  exception: its progress and its Cancel stay together in Advanced, because its
  progress is not body-level either.
- **The modal is location-independent.** It renders from the live payload and keeps
  `hidden`-toggling, not a native `<dialog>`.
- **Raw table names stay.** No label replaces them.
- **The retained copy is never only inside Advanced.**
- **One pill, one verdict, one progress treatment.**
- **One terminal outcome.** The collapsed summary holds one result — the last
  finished reclaim or maintenance run — until Dismiss or the next finished run. A
  terminal status loaded from history is not announced as a new finish.

## Risks

- **Moving nodes breaks refs.** The controller resolves elements once into `refs`;
  all moves here are static markup changes with unchanged ids, and no runtime
  relocation is planned. A slice that moves a node dynamically would have to
  re-query, which this plan avoids.
- **Tests pin strings, not structure.** S1 and S4 change copy that existing tests
  assert (`admin-storage-reclaim-dialog.test.mjs:254`, the tables render tests).
  Update them in the same slice; do not weaken the assertions.
- **Collapsing shrink hides the only manual disk-free action.** Mitigated by the
  Advanced hint naming shrink and by the reclaim verdict remaining on the card.
- **Two size questions still exist.** Merging the views is not the same as merging
  the scopes; the card must say file, allocated, reusable and sampled-row space
  each exactly once, or the merge will read as a contradiction.

## Non-goals

No new cleanup or "clean up now" action; no backend, route, schema or policy
change; no change to what any check measures; no new charts, tiles or persisted UI
preferences; no redesign of the reclaim modal; no doc change beyond this plan and
its index row.

## Acceptance for the whole plan

On a loaded Admin page: one storage card, one verdict, Refresh and Quick check in
the header row, all mutating controls and shrink under Advanced, raw audit tables
and Export JSON intact, retained copy visible, every run's progress and Stop visible
without opening Advanced, and the auto-reclaim line no longer asks the operator to
arm anything. A finished maintenance or reclaim result stays in the collapsed
summary through a reload until Dismiss, and a failed, interrupted or superseded run
also appears as a `storage_run` row in the Action Center. Frontend unit tests for the touched renderers pass; no Python test
changes because no Python file changes.
