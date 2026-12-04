# Fetch Failure Follow-Ups Plan

> - **Class:** shipped-defect
> - **Trigger:** the eight follow-ups named when the preserved-run-identity work landed (`9e952c05`) are being picked up; `0.3.071` is the current, still-untagged version (the newest tag is `v0.3.070`), so the code they describe ships in that version and §8's notes are still editable
> - **Status:** Partly landed. Batch A (§1, §5, §6) and Batch B (§2, §3, §7) are
>   implemented; §4 and §8 are still planned. Each landed item is recorded under
>   *Batch A landed* and *Batch B landed* below
> - **Verified against:** 1baaa711
> - **Use this when:** picking up any of the eight fetch-failure follow-ups, or deciding whether one is still worth doing
> - **Canonical for:** the eight items' scope, their sequencing, and the two decisions a reader would otherwise get wrong — §3 is a live-tree guard, not the fixture test, and §8 writes into the untagged `0.3.071` section and regenerates `release-notes.md` from it rather than parking the bullet in `[Unreleased]`
> - **Not canonical for:** the failed-report payload shape (see [`../fetcher-runtime-contracts.md`](../fetcher-runtime-contracts.md) and [`../DATA_CONTRACT.md`](../DATA_CONTRACT.md)), the Admin route contract (see [`../admin-bridge-api.md`](../admin-bridge-api.md)), or release procedure (see [`../RELEASE.md`](../RELEASE.md))
> - **Then inspect:** [`../fetcher-runtime-contracts.md`](../fetcher-runtime-contracts.md), [`../DATA_CONTRACT.md`](../DATA_CONTRACT.md), [`../admin-bridge-api.md`](../admin-bridge-api.md), [`../testing.md`](../testing.md)
> - **Last updated:** 2026-12-04 (Batch B measured on the working tree above `1baaa711`: §2 records `json`/`lightJson` per file as each lands and the availability pair per call, and normalization narrows both payloads to the two stored write flags; earlier, Batch A measured on the working tree above `550d3d30`: §6's leak was 12 of 15 tests, not 3, and §5's corrupt report does not raise)

## Why these eight, and why now

The preserved-run-identity work fixed one thing: a failed fetch no longer loses the run
whose output it kept. Every item below is a follow-up that commit left behind, and none
of them can change what the feed contains. Only §2 changes what a failed report claims
about the feed — §7 changes only what the CLI prints about it — which is why §2 is the one
item with a truthfulness defect rather than a gap.

Nothing here is urgent in the sense of a user losing data. §2 is the only item that
reports something false today; the rest are missing evidence, duplicated scaffolding, or a
test that leans on a global cleanup instead of owning its own.

## Queue

| # | Item | Batch | Primary files |
|---|---|---|---|
| 1 | One shared pipeline-setup double | A | `tests/helpers/`, `tests/test_jobs_fetcher.py`, `tests/test_pipeline_failure_report.py` |
| 5 | Log the dropped identity read | A | `src/jobs/finalize_failure_report.py` |
| 6 | Close the health store in the rehearsal test | A | `tests/bridge/test_storage_reclaim_rehearsal.py` |
| 2 | Truthful `outputs.changed` on a failed finalize | B | `src/jobs/pipeline_finalize.py`, `src/jobs/finalize_failure_report.py`, `src/jobs/pipeline_runtime_summary.py` |
| 3 | A live-tree guard for the failure report | B | `tests/test_failure_report_contract_guardrail.py`, `scripts/static_ratchet_gate.py` |
| 7 | Name the preserved run on the failure line | B | `src/jobs/pipeline_cli.py` |
| 4 | Admin shows the preserved run | C | `frontend/shared/task-run-view-model.js`, `docs/admin-bridge-api.md` |
| 8 | The `0.3.071` note for what shipped | C | `docs/CHANGELOG.md`, `release-notes.md` |

Batch A moves no reported payload and no UI. Batch B changes product output and must land
with its tests. Batch C is a surface plus the release note, and §8 is written last so it
describes what §1–§7 actually shipped.

### Batch A landed

| # | Where it landed | Pinned by |
|---|---|---|
| 1 | `tests/helpers/pipeline_setup.py` `make_pipeline_setup`; `_pipeline_setup_stub` delegates to it and `_failure_report_setup` is gone | `tests/test_jobs_fetcher.py`, `tests/test_pipeline_failure_report.py`, `tests/test_pipeline_finalize_terminal_harness.py` |
| 5 | `_read_preserved_identity` prints a bounded `preserved_identity_read_failed` warning to stderr and still writes the report | the raising-reader and corrupt-record (prints-nothing) cases in `tests/test_pipeline_failure_report.py` |
| 6 | an autouse `_close_rehearsal_stores_each_test` fixture in `tests/bridge/test_storage_reclaim_rehearsal.py` closes after every test in the module | that suite, plus the case that hands its store to the teardown, whose own assertion fails if that close is dropped |

### Batch B landed

| # | Where it landed | Pinned by |
|---|---|---|
| 2 | `PipelineTaskRuntime.written_outputs`; `_write_output_rows` records each file as it lands and `build_failed_pipeline_report_payload` emits the completed payload's four `outputs.changed` flags | the recording case and the completed-payload shape in `tests/test_pipeline_finalize_terminal_harness.py`, and the two failure-report cases below |
| 3 | `tests/test_failure_report_contract_guardrail.py`, registered in `RATCHET_MODULES`; the active progress report keeps its all-false literal with a comment saying why | that module's frozen key sets plus its dropped-key case, and `tests/test_static_ratchet_gate.py` |
| 7 | `_print_failure_summary` prints the composed `_preserved_output_state(...)` text; `_published_output_preserved` is gone | `tests/test_pipeline_cli_failure_summary.py` (the preserved-run line and both `unknown` cases) |

## 1. One shared pipeline-setup double

**Before Batch A.** Two doubles stood in for `PipelineRunSetup`:

- `tests/test_jobs_fetcher.py` `_pipeline_setup_stub` — a `SimpleNamespace` with every
  field the dataclass declared, ending in a guard that failed when `PipelineRunSetup`
  gained a field the stub did not set.
- `tests/test_pipeline_failure_report.py` `_failure_report_setup` — a second
  `SimpleNamespace` with seven of those fields and no guard.

The second double was the one that drifts: a new field it does not set failed inside
whichever guard read it first, which is the failure the first double's guard exists to
prevent.

**Change.** Add `tests/helpers/pipeline_setup.py` with
`make_pipeline_setup(tmp_path=None, *, paths=None, **overrides)` — a `Path` expands with
`build_pipeline_paths`, an existing paths object is used as-is — modelled on
`tests/helpers/pipeline_service_factory.py` (one `make_*(**overrides)` function, `__all__`,
and a module docstring that names the seam). The factory carries the full field map and the
`fields(PipelineRunSetup)` coverage guard, and both call sites become thin calls:
`_pipeline_setup_stub` keeps its name and delegates with `tmp_path`, `_failure_report_setup`
is deleted with its call sites calling the factory as `make_pipeline_setup(paths=paths, task_runtime=…)`.

**Gate.** `python -m pytest tests/test_jobs_fetcher.py tests/test_pipeline_failure_report.py tests/test_pipeline_finalize_terminal_harness.py -q -p no:randomly --basetemp=.tmp/pytest/setup-factory`

**Risk and rollback.** The guard is the only thing standing between a new dataclass field
and a `SimpleNamespace` `AttributeError` in an unrelated guard, so it must move with the
factory, not be dropped. Keep one test that calls the factory with no overrides and asserts
the guard runs, then revert the factory and the two call sites together — the change is
test-only and has no runtime surface.

**Done when.** Neither test module declares a setup `SimpleNamespace` of its own, the
coverage guard lives in the factory, and the three suites pass unchanged.

**Landed (Batch A).** `tests/helpers/pipeline_setup.py` `make_pipeline_setup` carries the
field map and the guard; `_pipeline_setup_stub` delegates to it and `_failure_report_setup`
is gone. Its default paths are real `build_pipeline_paths(tmp_path)` rather than a bare
`SimpleNamespace`, and the shared clock is `2026-07-17T08:00:00+00:00`.

## 2. Truthful `outputs.changed` on a failed finalize

**Today.** The success payload reports what it wrote: `src/jobs/pipeline_finalize.py:902`
copies `wrote_json`/`wrote_light_json` from `src/jobs/finalize_reports.py:112` and the two
availability flags from `:751`, and a test pins that four-key shape at
`tests/test_pipeline_finalize_terminal_harness.py:505`. The failure builder hard-codes two
keys, both false: `src/jobs/finalize_failure_report.py:282`.

That is wrong for exactly the window it claims to describe. `publishedOutputUnchanged` is
already false once the run enters `writing_outputs`, and both write calls run inside the same
lock block (`src/jobs/pipeline_finalize.py:734` and `:751`), so a crash after `jobs.json` was
replaced produces a report that says the feed did not change while saying the output was not
preserved — and the feed on disk is the new one. No doc owns the field today: the failed-payload
section of `docs/DATA_CONTRACT.md` (~line 1786) does not mention `outputs.changed` at all,
which is how the two payloads could drift apart unnoticed.

`src/jobs/pipeline_runtime_writers.py:623` hard-codes the same flags, and there it is
**correct**: an active run has not written the feed yet, and its progress report must never
claim it did. Leave it alone and record why in a comment there, so a later reader does not
"fix" the one place that is already truthful.

**Change.** Record the writes on the runtime object both paths already share: add
`written_outputs: dict[str, bool]` to `PipelineTaskRuntime`
(`src/jobs/pipeline_runtime_summary.py`), record json/lightJson **inside**
`_write_output_rows` as each file lands (the `record_written` sink it accepts) and the two
availability flags after `_write_availability_artifacts`, then read it in
`build_failed_pipeline_report_payload` with `getattr(task_runtime, "written_outputs", {})` and
emit the same four keys the success payload emits.

Returning the flags from `_write_output_rows` and passing them forward is not an option: the
writer is called from the pipeline's failure handler with `setup` only, so the runtime object is
the one handle both paths share — which is why the writer takes a per-file sink instead of
returning a pair once both files are written. `_normalize_outputs`
(`src/jobs/common/contracts_fetch_report.py:149`) keeps two keys for **both** payloads and
stays unchanged on purpose — the two payloads agree with each other and the bridge view narrows
both equally, so §4's sentence does not depend on the availability flags. The setup-crash path (`setup=None`) has no runtime and no writes by construction: it
keeps the literal all-false, which is honest there — write that down so nobody "fixes" it into
a `getattr` on `None`. Add one sentence to the failed-payload section of
`docs/DATA_CONTRACT.md`.

**Gate.** `python -m pytest tests/test_pipeline_failure_report.py tests/test_pipeline_finalize_terminal_harness.py tests/test_fetch_count_semantics.py -q -p no:randomly --basetemp=.tmp/pytest/failure-changed`, plus one case in `tests/test_pipeline_failure_report.py` next to the writing-outputs test at `:350`: a run that fails after the writes reports `changed.json is True`, and one that fails before them still reports `changed.json` and `changed.lightJson` false (the
stored shape; the availability pair never reaches the artifact).

**Risk and rollback.** A test that asserts the failure payload's `changed` is all-false would
now encode the defect; find it and invert it rather than adding an exception. `json` and
`lightJson` are recorded per file, so a crash between them is attributed. One bound stays
honest: the availability pair is recorded after its own call, so a crash between the two files
of that pair flips both together — a lower bound on precision, not a wrong answer, and
normalization drops the pair from both payloads so nothing reads it. Roll back by returning
the literal.

**Done when.** A failed run's `outputs.changed` has the same four keys as a successful one
before normalization — both narrow to the same two write flags — and its `json`/`lightJson`
match what the run actually replaced, the active progress report still says false, and the
new tests fail against the old literal.

**Landed (Batch B).** `PipelineTaskRuntime.written_outputs` is recorded per file inside
`_write_output_rows`, `build_failed_pipeline_report_payload` reads it, and
`tests/test_pipeline_failure_report.py` pins both directions: a failure after `jobs.json`
was replaced reports `changed.json` true and one before the writes reports false.
`tests/test_pipeline_finalize_terminal_harness.py` pins the recording itself, so a writer
that stops reporting (or reports after the pair instead of per file) fails. Normalization
narrows both terminal payloads to the two write flags the bridge view reads, so the
availability pair is recorded after its own call and emitted by both payloads, then narrowed
equally.

## 3. A live-tree guard for the failure report

**Today.** `scripts/static_ratchet_gate.py:43` lists the modules the pre-push hook runs when
the push is not a full-CI run, and its docstring (lines 29–31) states the rule: only modules
that read the checked-out tree belong there, because a module driving its guard against a temp
fixture is a functional test of that guard.

So the original wording of this item — add the pipeline failure tests to that set — is
**wrong as stated**: `tests/test_pipeline_failure_report.py` builds every case from `tmp_path`,
so it is exactly the shape the gate excludes. The functional tests stay in the suite.

**Change.** Add `tests/test_failure_report_contract_guardrail.py`, a live-tree scan that
parses `src/jobs/finalize_failure_report.py` with `ast` and compares the failed payload's own
literal `summary` and `changed` key sets against a frozen list in the guard. A key that
disappears from the writer fails the push; a key added on purpose updates the frozen list in
the same commit, which is what makes this a ratchet on the file §2 edits.

Do not build it on the doc sentence at `docs/fetcher-runtime-contracts.md:37` (three keys,
not a list) or on parity with the success payload: the success keys are assembled by
`build_pipeline_summary` (`src/jobs/reporting_summary.py:73`), a twelve-parameter builder
that returns ~40 keys, and the failure summary is deliberately a subset — so a parity
assertion is either unimplementable or false. Parity is a separate item if it is ever wanted,
with that builder named as the owner.

Register the module in `RATCHET_MODULES` in the same commit. Keep the gate's ~16 s budget:
the new module must stay under a second.

**Gate.** `npm run test:py:ratchets`, then the module alone against the tree.

**Risk and rollback.** The frozen list is the whole check, so an added key fails until the
list is updated — intended friction, not a defect to route around. If the module proves
brittle, delete it rather than weakening it to a substring of the whole file.

**Done when.** The ratchet gate runs the new module, the module fails when a frozen key
disappears from the writer, and `test:py` (full-CI mode) still selects it as part of the
suite.

**Landed (Batch B).** `tests/test_failure_report_contract_guardrail.py` reads the writer
with `ast`, freezes the failed payload's summary and `outputs.changed` literal key sets, and
is registered in `RATCHET_MODULES`; its dropped-key case proves a shrinking payload fails
the comparison rather than being absorbed by it.

## 4. Admin shows the preserved run

**Today.** The bridge already carries it: `src/bridge/fetch_report_summary.py:62` passes
`preservedPreviousOutput`, `preservedRunId`, `preservedRunStartedAt` and
`preservedRunFinishedAt` through the summary view, so `/ops/fetch-report?view=summary` has the
keys and **no bridge payload change is needed**.

Nothing shows them: `frontend/` contains no reference to any of the four keys, so a failed run
says "Final output (deduped): 0" and never whose feed survived. The obvious place, the stat
grid, is the wrong one: `renderStatGrid` (`frontend/admin/render/ops-run-detail.js:160`) reads
`detail.summaryCounts`, which the view model fills with `compactSummaryCounts`
(`frontend/shared/task-run-view-model.js:703`) through the `TASK_RUN_SUMMARY_COUNT_KEYS`
whitelist (`:26`), and the grid is capped at `STAT_LIMIT = 8` (`ops-run-detail.js:57`).
Editing only the renderer would render nothing; widening the whitelist would evict a cell from
an already full grid.

**Change.** Compose one sentence in the view model and let the renderer show it where a failed
run already shows its failure line. `deriveFailureSummary`
(`frontend/shared/task-run-view-model.js`, called from `buildTaskRunView`) receives the raw
terminal summary — `buildTaskRunView` takes `getSummary(safeRow)` at `:589`, not the compacted
counts — so it can
append `Preserved previous output: run <id> started <time>` when
`preservedPreviousOutput === true`, `run <id>` when only the id is there, and nothing
otherwise. `frontend/admin/render/ops-run-detail.js` already renders `detail.failureSummary`,
so there is no renderer change, no whitelist change and no eviction. Add one line to the
fetch-report bullet in `docs/admin-bridge-api.md:271` naming the four keys and that a failed
run may carry them; `docs/DATA_CONTRACT.md:1784` already documents them.

**Gate.** `npm run test:frontend:unit`, with cases beside the existing `failureSummary`
assertion in `tests/frontend/unit/task-run-view-model.test.mjs` for: preserved true with a
start time, preserved true with only an id, and preserved false/absent (no sentence).

**Risk and rollback.** The failure line is shared by every task type, so the sentence must be
built only for a fetch run and only when the flag is true; a live run has
`preservedPreviousOutput` absent and gets nothing. Roll back by removing the branch and the
doc line together.

**Done when.** A failed run's failure line names the preserved run, a live run's line is
unchanged, and the unit suite covers all three states.

## 5. Log the dropped identity read

**Before Batch A.** `_read_preserved_identity` in `src/jobs/finalize_failure_report.py` is the
setup-crash path: it reads the previous terminal report so the new failure can still name the
run whose output it kept. A corrupt report does not raise — `read_preserved_run_identity`
tolerates it, because the bounded prefix read, `decode_json_span`, and `read_json_object`
each swallow a decode error — so it answers `{}` and the reader returns `None` with no trace.
A read that *raises* is swallowed the same way by `except Exception: return None`. The
failure report matters more than the identity, so the write stays unconditional; the gap is
that nothing is left behind when the identity is the thing that went missing.

The module already has the shape to extend: the report-write failure at the end of
`write_pipeline_failure_report` prints one bounded `[jobs_fetcher] ERROR ...` line to stderr
(`src/jobs/finalize_failure_report.py:432`).

**Change.** Print one bounded `[jobs_fetcher] WARN preserved_identity_read_failed type=<ExcType> report=<path>`
line to stderr before returning `None`, reusing `_bounded_failure_reason` for the path text.
Keep the write unconditional and the return value unchanged.

**Gate.** `python -m pytest tests/test_pipeline_failure_report.py -q -p no:randomly --basetemp=.tmp/pytest/identity-log`, plus two cases: a corrupt report at `paths.report_path` with `setup=None` still writes the failure report and prints nothing (`capfd`), and a read that raises still writes it while `capfd` sees the warning.

**Risk and rollback.** Verbosity in a loop is the risk; this path runs once per failed run,
so one line is bounded. Do not promote the truncated read to an error — the failure report
must still land.

**Done when.** A read that raises warns once and still writes the report, a corrupt record
still writes it with no preserved claim and prints nothing, and the healthy case prints
nothing (the healthy read, the tolerated record and the warning count are each pinned in
`tests/test_pipeline_failure_report.py`).

**Still open (not this item).** A record that is present but unparseable still yields no
identity and no trace: the reader answers `{}` for both "no file" and "cannot parse".
Distinguishing the two is a reader change with its own contract, so it stays out of this
diagnostic line.

## 6. Close the health store a rehearsal opens

**Before Batch A.** Every rehearsal opens a store the test never asks for: `_compute_verdict`
(`src/bridge/storage_reclaim.py:345`) and `_rehearse` (`:1075`) call
`storage_health.get_storage_store`, which caches the store per data dir
(`src/bridge/storage_health.py:404`). Three tests also open it themselves (lines 245, 309,
486), and their `finally` blocks (lines 123, 168, 222, 267) close only
`storage_reclaim.close_storage_reclaim_jobs()` and `close_storage_rebuild_jobs()`.
`close_storage_stores()` exists at `src/bridge/storage_health.py:1122`.

It is not contained after the test: the autouse fixture at `tests/conftest.py:107` closes
open stores **before** the next test starts — `storage_health.close_storage_stores()` at
`:122` runs before `yield` — so the store stays open for the rest of its own run, and the
last test of a session leaks outright. Only three of the fifteen tests would be covered by
closing in those blocks, because the other twelve open one through the rehearsal itself.

**Change.** Close after every test in the module: a `_close_rehearsal_stores()` helper wired
as an autouse fixture (`yield`, then the helper), so a test run alone is contained too.

**Gate.** `python -m pytest tests/bridge/test_storage_reclaim_rehearsal.py -q -p no:randomly --basetemp=.tmp/pytest/rehearsal-close`

**Risk and rollback.** A close placed before an assert that reads the store would turn a leak
into a failure; the helper runs after every test body has finished, and the assertion case
captures `store._closed` before it. Roll back by deleting the fixture — behaviour returns to
today's, with the next test's fixture closing the store instead.

**Done when.** Every rehearsal test in the module is followed by a close, and that is
asserted rather than inferred: one case runs a rehearsal, asserts the store the job opened
is still open (`store._closed is False`), hands it to the module teardown, and the teardown
fails if it stops closing what it was handed.

## 7. Name the preserved run on the failure line

**Today.** The success line already names it: `_preserved_output_state` in
`src/jobs/pipeline_cli.py` formats `yes (run <id> started <time>)`. The failure line does
not — `_print_failure_summary` prints `Published output preserved: yes|no|unknown` and the
report path, and `_failure_summary_from_report` has the whole report in hand, including
`preservedRunId`, but passes only the boolean through.

So the one situation where a user most needs to know whose feed survived — the run failed —
is the one that does not say.

**Change.** Pass the composed value, not the summary dict: `_failure_summary_from_report`
already holds the report's `summary`, so it passes `_failure_preserved_output_state(summary)`
into `_print_failure_summary`, which prints it where the boolean is printed today, and
`_print_pipeline_failure`'s no-report branch passes `unknown`. Keep the `Published output
preserved:` prefix.

**Gate.** `python -m pytest tests/test_pipeline_cli_failure_summary.py -q -p no:randomly --basetemp=.tmp/pytest/cli-preserved`, plus one case: a failed run whose report carries a preserved identity prints the run id, and the unwritable-report case still prints `unknown`.

**Risk and rollback.** `docs/fetcher-runtime-contracts.md:37` already promises this — "A
failed run that left the feed untouched also names the run whose output it kept
(`summary.preservedRunId` ...)" — so the CLI is violating a documented contract, not missing
a doc, and no doc edit is needed unless the printed shape changes that sentence. Roll back by
restoring the boolean value.

**Done when.** The failure line names the preserved run, the unknown case is unchanged, and
the promise at `docs/fetcher-runtime-contracts.md:37` holds.

**Landed (Batch B).** `_print_failure_summary` prints the composed
`_failure_preserved_output_state(summary)` text, so a failure names the run and its start exactly as
the completed line does; the no-report branch still prints `unknown`, and
`_published_output_preserved` is deleted rather than left unused.

## 8. The `0.3.071` note for what shipped

**Today.** `src/app_version.py:7` declares `0.3.071`, and the newest tag is `v0.3.070`, so
`0.3.071` is the current version and still untagged. `docs/CHANGELOG.md:51` holds its section
(`## [0.3.071] - 2026-12-03`) below the empty `[Unreleased]` at line 49 and above `0.3.070`.
`release-notes.md` is generated from that section: `tools/repo_health/release_docs_policy.py:268`
fails when its top heading is not `get_app_version()` or when it carries an `[Unreleased]` block.

The preserved-run identity is in no release bullet. It is documented for maintainers
(`docs/fetcher-runtime-contracts.md:37` for the CLI line, `docs/DATA_CONTRACT.md:1784` for the
payload keys), and the section already describes the failed-report and terminal-summary work
around it (its `### Fixed` heading is at `docs/CHANGELOG.md:53` and its bullets start at
55), but not the identity chain itself.

**Change.** Append bullets to the `## [0.3.071]` section, one per item shipping in it: the
preserved-run identity on a failed fetch (§7's line), `outputs.changed` telling the truth after
a commit failure (§2), the Admin failure line (§4), and the failure line naming the run (§7).
Then run
`python scripts/extract_release_notes.py` so `release-notes.md` and the section stay
byte-identical. Keep each bullet under 1,200 characters, in user language, without repo paths —
the shape budget is enforced on the top versioned section.

**Check the tag before writing.** If `v0.3.071` exists by the time this runs, its notes are
frozen: put the bullets under `[Unreleased]` instead and let the next bump move them. The tag
decides, not this plan.

**Gate.** `python -m pytest tests/test_release_docs.py -q -p no:randomly --basetemp=.tmp/pytest/release-docs`

**Risk and rollback.** A bullet in the wrong section claims a shipped release fixed
something it did not, which is why the tag is checked first. Roll back by deleting the bullets
and re-running the extractor — the artifact is generated, so the rollback is one command.

**Done when.** The `0.3.071` section describes the shipped items in user language,
`release-notes.md` is byte-identical to it, and the release-docs suite passes.

## Order, batching, and the point to stop

1. **Batch A** — §1, §5, §6. No reported payload and no UI moves; §5 adds one diagnostic
   line to the failure writer. One `test(...)`/`fix(jobs)` commit each, or one commit for §1
   and §6 together.
2. **Batch B** — §2, then §3, then §7. All three change what a failed run reports (or
   prints); each item's **Gate** line runs before its commit, and the batch ends with the
   four suites those gates name.
3. **Batch C** — §4, then §8. The failure line and the note that describes it.

`npm run lint:precommit:changed` before each commit. Nothing here needs the packaged lanes,
the desktop app, or a container: no item touches shipped packaging code.

**Stop when** every item's "Done when" holds. Do not add a preserved-run line to the fetcher
card, the jobs feed, or the history trends as part of §4 — one surface answers the question,
and a second is a new decision, not this plan.

## Out of scope

- Making `pipeline_runtime_writers.py:623` presence-aware. An active run has written nothing;
  the literal is correct there.
- Any schema, route, or persisted-state change: no item touches `DB_VERSION`,
  `BACKUP_SCHEMA_VERSION`, or a migration.
- Publishing, tagging, or bumping the version. §8 edits the untagged `0.3.071` section and
  regenerates `release-notes.md` from it; it creates no tag and moves no version.
- Adding the functional failure tests to the push gate. §3 records why that is the wrong
  instrument.
- Success/failure `summary` parity. The failure summary is a deliberate subset built by hand,
  the success one by `build_pipeline_summary` (`src/jobs/reporting_summary.py:73`); making
  them equal is a new contract, not a follow-up.

## The gate for the whole plan

`npm run test:py:extended` green at the end, with each item's own **Gate** line already run
before its commit. Nothing here needs the packaged lanes, the desktop app, or a container.
