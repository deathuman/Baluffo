# Startup Probe Architecture

> - **Status:** Active
> - **Use this when:** changing packaged startup timing, probe orchestration, launcher timing, or startup metrics
> - **Canonical for:** startup measurement ownership, event flow, command surface, and runtime-vs-probe boundaries
> - **Not canonical for:** general testing guidance or release sequencing
> - **Then inspect:** `src/ship/startup_telemetry.py`, `src/ship/desktop_app/{launcher_flow,launcher_diagnostics,launcher_recovery,startup_ready,startup_watchdog}.py`, `src/ship/desktop_app/{launcher,startup}.py`, `src/ship/desktop_app/browser.py`, `src/ship/startup_probe_policy.py`, `src/packaged_desktop_smoke.py`, and `src/ship/packaged_smoke/{common,startup_metrics,orchestrator,build_env,runtime,rehearsals,rehearsal_*}.py`
> - **Last updated:** 2026-12-07 (measurement chronicle moved to snapshots/startup-performance-2026-10.md; build and runtime rules kept)

This document is the single source of truth for Baluffo's packaged startup measurement architecture. Keep probe policy and startup-flow explanations here instead of repeating them in command docs or release notes.

## Canonical Commands

Use these repo-native entrypoints for packaged startup timing:

- `npm run perf:startup:cold`
- `npm run perf:startup:warm`
- `npm run perf:startup:pair`
- `npm run perf:startup:admin:cold`
- `npm run perf:startup:admin:warm`
- `npm run perf:startup:admin:pair`
- `npm run perf:startup:jobs:cold`
- `npm run perf:startup:jobs:warm`
- `npm run perf:startup:jobs:pair`

The unqualified startup aliases keep measuring the Jobs page for compatibility, and the `perf:startup:jobs:*` names are the explicit form of the same three probes. Release preflight (`release:preflight:packaged`) and `.github/workflows/build-portable-exe.yml` call the underlying `probe:desktop:startup:jobs:cold` form directly, and `tools/repo_health/release_docs_policy.py` asserts that form stays in `docs/RELEASE.md` — so do not rewrite a release checklist to the `perf:*` alias. Use the `perf:startup:admin:*` aliases when validating the Admin non-blocking startup flow. The lower-level `probe:desktop:startup:*` commands exist, but docs should prefer the `perf:*` names unless a release checklist specifically needs the probe form.

## Ownership Boundaries

Baluffo's startup measurement stack has three layers:

1. **Runtime telemetry**
   - Lives in shipped code.
   - Owns startup event append/read helpers, URL readiness probes, and browser/page startup metric transport.
   - Always records launcher and child-runtime phases for desktop launches (see
     [Desktop-lite startup tracing](#desktop-lite-startup-tracing)); browser/page
     metrics stay probe-gated.
   - Primary code: `src/ship/startup_telemetry.py`, bridge startup-metric storage, browser-side startup metric hooks.

2. **Desktop launcher runtime**
   - Lives in shipped code.
   - Owns site/bridge launch ordering, browser launch acceptance, handoff, reveal detection, and runtime readiness.
   - Should depend on small telemetry helpers, not probe-policy decisions.
   - Primary code: `src/ship/desktop_app/{launcher_flow,launcher_diagnostics,launcher_recovery,startup_ready,startup_watchdog}.py`, `src/ship/desktop_app/{launcher,startup}.py`, `src/ship/desktop_app/browser.py`.

3. **Startup probe policy + analysis**
   - Probe-only logic.
   - Owns required event sets, strict managed-browser policy, probe failure categorization, and startup summary refinement.
   - Should not leak into normal desktop behavior beyond simple config flags passed into the launcher/runtime.
   - Primary code: `src/ship/startup_probe_policy.py`, `src/ship/startup_profile.py`, `src/packaged_desktop_smoke.py`, and `src/ship/packaged_smoke/{common,startup_metrics,orchestrator,build_env,runtime,rehearsals,rehearsal_*}.py`.

## Desktop-Lite Startup Tracing

A field stall is only diagnosable if the child runtimes report where they are, so
shipped desktop launches write `desktop_*` phase rows into
`desktop-startup-metrics.jsonl` without any probe flag:

- `startup_telemetry.desktop_startup_trace_enabled()` gates child-runtime tracing.
  It is on for `BALUFFO_STARTUP_PROBE=1`, for
  `BALUFFO_DESKTOP_STARTUP_TRACE=1`, and by default for a desktop launch
  (`BALUFFO_DESKTOP_MODE=1` with `BALUFFO_DATA_DIR`).
- `BALUFFO_DESKTOP_STARTUP_TRACE_DISABLED=1` turns it off again; the probe flag
  still wins, so probe runs never lose evidence.
- The journal rotates once at `STARTUP_METRIC_MAX_BYTES` (24 MiB) to
  `desktop-startup-metrics.jsonl.1`, best effort, so always-on tracing cannot
  grow the runtime data directory without a bound.
- Browser/page events (`jobs_*`, `saved_*`, `admin_*`) remain probe-gated; the
  launcher's handoff signals consume them when present.

Bridge phase events emitted on the desktop-shipped path:

| Event | Emitted by | Meaning |
| --- | --- | --- |
| `desktop_bridge_child_start` | `runtime_launcher.run_bridge_server` | Bridge child process entered the launcher shim. |
| `desktop_bridge_entrypoint_start` | `runtime_launcher.run_bridge_server` | Layout resolve, repair, startup check, and quarantine finished; `bootMs` is the shim cost. |
| `desktop_bridge_configured` | `admin_bridge.main` | Runtime paths configured; carries `databaseBytes`, `walBytes`, and `storageMaintenanceDeferred`. |
| `desktop_bridge_sync_config_refreshed` | `admin_bridge.main` | Sync config load finished. |
| `desktop_bridge_registry_ready` | `admin_bridge.main` | `ensure_active_registry()` finished. |
| `desktop_bridge_api_built` | `admin_bridge.main` | Bridge API object built. |
| `desktop_bridge_socket_bound` | `bridge/server/httpd.py` | Listener bound; the port answers connection attempts from here. |
| `desktop_bridge_accept_loop_started` | `bridge/server/httpd.py` | Requests are served from here; `on_started` work runs on its own thread. |
| `desktop_bridge_first_request_served` | `bridge/server/httpd.py` | First accepted connection after bind. |
| `desktop_bridge_started_hooks_started` / `_finished` | `bridge/server/httpd.py` | Post-bind startup work bracket; `_finished` carries `elapsedMs`. |
| `desktop_bridge_first_paint_barrier_opened` | `bridge/startup_work_budget.py` | The first-paint work budget was satisfied, so heavy startup work may begin. Carries `reason` (`request-quiet`, `budget-expired`, or `wait-timeout`), `waitedMs` since bind, `acceptedRequests`, and the configured `quietMs`/`budgetMs`. |
| `desktop_bridge_startup_work_admitted` | `admin_entrypoint_runtime.finish_bridge_startup_hooks` | The post-bind startup chain was released by the budget; carries `admission` and the barrier's `reason`/`waitedMs`. A `reason` of `wait-timeout` means the budget, not the page, admitted it. |
| `desktop_bridge_deferred_startup_work_started` / `_finished` | `bridge/startup_work_budget.py` | One queued background item; `label` names it (`availability_overdue_catchup`, `startup_sync_pull`), `_finished` carries `durationMs`, `ok`, and `error`. |
| `desktop_bridge_startup_step_started` / `_finished` | `admin_task_runtime.on_bridge_started` | One row per startup step, with `step` and (on finish) `durationMs`. A step that never returns leaves its `_started` row as the tail. The first step, `compaction_hold_seed`, also carries `seededFromActiveTask`, `held`, `holdChanged`, `activeTaskCount`, `activeTaskTypes`, and `activeRunIds` on its `_finished` row. |
| `desktop_bridge_storage_maintenance_resumed` / `_resume_failed` | `admin_entrypoint_runtime.finish_bridge_startup_hooks` | SQLite maintenance released after the post-bind startup work; carries `stores` and `scheduled`, or `error` when the release failed. "Released" is not "rebuilt": a released VACUUM is still held while a task row is active (`held-active-task`, released by the last task's terminal transition) and then waits for a quiet write path, reporting `skipped-busy` until one arrives (see [`storage-contract.md`](storage-contract.md#maintenance-scheduling-rules)). The held state itself is reported as `storageMaintenanceDeferred` on `desktop_bridge_configured` and as `deferred` in `/ops/storage-health`. |

Layout/site startup events outside the bridge child:

| Event | Emitted by | Meaning |
| --- | --- | --- |
| `desktop_launch_jobs_report_gate` | `runtime_launcher.quarantine_stale_jobs_row_artifacts` | The jobs success gate ran because row artifacts existed. `reader` is `summary-sidecar` (sidecar plus an 8 kB run-identity prefix) or `full-report` (the fallback that parses the whole report); the row also carries `process` (`site` or `bridge`, the launch half that consulted the gate), `success`, `durationMs`, `reportRunId`, `reportFinishedAt`, and `reportMetadataOk`/`feedArtifactsOk`. Emitted once per startup that consults the gate, in both the site and bridge processes. Packaged smoke fails the run when any row reports `full-report` (record-only mode does not relax it), and also when only one process journals either this row or the skipped row below, or when the rows carry no `process`, so a half that stops reporting cannot hide a sidecar regression. The jobs-pipeline fixture seeds a matching sidecar so the fixture itself takes the fast path; that lane requires a reader row from both processes, since a skip there would mean the fixture never exercised the sidecar. |
| `desktop_launch_jobs_report_gate_skipped` | `runtime_launcher.quarantine_stale_jobs_row_artifacts` | The process checked a data dir and found no jobs row artifacts to read. Carries `process`, `dataDir`, `reason` (`no_artifacts`, or `restored_false_quarantined_runtime_artifacts` when a false quarantine was undone), and `restored`. Emitted from the same call site as the gate row, so a start with nothing to read still journals one row per process and data dir; the smoke counts it as that half reporting, which is what separates "no artifacts to read" from a journal that stopped. |
| `jobs_row_artifact_quarantine_failed` | `runtime_launcher.safe_quarantine_stale_jobs_row_artifacts` | The quarantine raised (caught `RuntimeError`/`OSError`/`shutil.Error`/`TypeError`/`ValueError`) and the launch continued without it. Carries `process`, `dataDir`, and `error`. Packaged smoke fails the run as scenario `jobs-row-artifact-quarantine` (step `jobs-row-artifact-quarantine`) listing every crashed half with its own recorded error, rather than reporting those halves as missing gate rows; `--profile-record-only` does not relax it. |

`desktop_bridge_startup_step_*` steps are `compaction_hold_seed`,
`runtime_evidence_journal_cleanup`, `registry_journal_compaction`,
`stale_task_cleanup`, `startup_sync_schedule`, and `pipeline_schedule_polling`.
The whole chain is expected in the low hundreds of milliseconds; a step that
reports seconds is a stall, not normal work. `startup_sync_schedule` used to be
the outlier at 12–14 s: the sync run's lifecycle transition mirrored the bounded
`taskRuns` projection into SQLite one commit per row (~90 ms each on a mature
runtime database). It now mirrors in a single transaction, and the step itself
only queues the pull behind the first-paint budget: its `_finished` row carries
`queued` and `deferredLabel`, and the pull starts later as a
`desktop_bridge_deferred_startup_work_started` row labelled `startup_sync_pull`.
That keeps the task start's lifecycle write and the pull's registry merge out of
the bridge's readiness window. The step measures ~0.2 s — see
[`storage-contract.md`](storage-contract.md#migration-safety). Note that page
first render never waits on this chain: the jobs page paints from the startup
snapshot as soon as the site serves it, and the bridge steps run on their own
thread behind the accept loop.

`compaction_hold_seed` runs before every other step (and before the post-bind
maintenance release) and re-derives the rebuild hold from the task lifecycle
ledger. Its `_finished` row is the startup-journal answer to "was a rebuild held
because a task was already running when this bridge started?":
`seededFromActiveTask` is true when the ledger had an active row,
`activeTaskTypes`/`activeRunIds` name it, and `held` is the resulting hold state.
Without that row a launch-time held rebuild is only visible later as
`compaction.status: "held-active-task"` in `/ops/storage-health`.

## Packaged Spawn And Feed Rules

The spawn window runs from `desktop_bridge_process_started` to
`desktop_bridge_child_start`: `Popen` returns in ~2 ms and the rest is the frozen
child's PyInstaller boot and import chain. Three build rules keep it bounded:

- The portable build excludes `setuptools` and `_distutils_hack`, removing the
  `pyi_rth_setuptools` hook that imported `setuptools` before the entry script
  while nothing else in the graph needed it.
- `run_bridge_server` runs `runpy.run_path` on the ship version's
  `admin_bridge.py`, so the bridge stack imports from disk. `build_bundle`
  precompiles `app/versions/<version>/src/**` into `UNCHECKED_HASH` `__pycache__`
  after deleting any cache copied from the developer checkout. Version sources
  are immutable once built, so unchecked hashes are safe here, and the generated
  bytecode keeps `co_filename` relative to the version root.
- Deferred imports keep their shape: names that answer a root attribute stay in
  `src.bridge.admin_root_lazy_exports.LAZY_ROOT_EXPORTS`, and names tests patch on
  the importing module stay real module-level callables resolved through that
  module's `_deferred()` helper. Do not turn either into a function-body import.

`desktop_bridge_spawn_parallel_with_site` (mode `parallel`) records that the
launcher spawns the bridge immediately after the site instead of waiting for
`desktop_site_ready`. The port-race retry terminates both children before
respawning, so a retried launch still runs exactly one bridge.
`BALUFFO_STARTUP_PARALLEL_BRIDGE=0` restores the serial path, also reachable
through `desktop_bridge_spawn_deferred_until_site_ready`. The window still waits
on the bridge's readiness gate, not on the site, so the readiness poll interval
is the remaining gap in that stage.

`jobs_cold_start_required` reads a bounded 256 KB decompressed prefix of
`jobs-unified-light.json.gz` / `jobs-unified.json.gz` under `gzip.open`, decides
from the opening token (`[` or `{"jobs": [`), and falls back to the full parse
when the prefix cannot settle the answer. It runs in the launcher, the site child
and the bridge child; keep it bounded.

The 2026-10-18 spawn profile (phase costs, disk-import and bytecode numbers) and
the 2026-10-19 parallel/feed table are in
[`snapshots/startup-performance-2026-10.md`](snapshots/startup-performance-2026-10.md).

## Window Gate And Serve-First Startup

The desktop window no longer waits for the bridge's full startup chain. The two
launch ceilings behind that behavior are `STARTUP_HANDOFF_GRACE_TIMEOUT_S` (20 s,
the `browser_handoff_failed` path) and `READY_TIMEOUT_S` (25 s, the strict bridge
gate); a launch near 20 s already sits where the watchdog gives up.

- The launcher waits `BRIDGE_GATE_TIMEOUT_S` (4 s) after spawning the bridge. A
  bridge that reaches `startupReady` inside that budget behaves exactly as before
  and emits `desktop_bridge_ready_before_window`.
- If the gate expires, the launcher emits `desktop_bridge_gate_deferred` and opens
  the window anyway, then emits `desktop_window_open_bridge_deferred`. The page
  starts its own bridge bootstrap retries (`DESKTOP_BOOTSTRAP_RETRY_WINDOW_MS`,
  25 s) and shows bridge state instead of an empty page; readiness is completed in
  the background by `publish_success_marker_when_ready_async`.
- `config.startup_probe` or `BALUFFO_DESKTOP_STRICT_STARTUP=1` restores the old
  block-until-ready behavior (`READY_TIMEOUT_S`) and on timeout writes
  `desktop-bridge-startup-timeout.txt` plus raises
  `DesktopStartupReadyTimeout`.
- Readiness classification distinguishes `bridge_unbound` (nothing listening) from
  `bridge_bound_not_accepting` (the port completes TCP handshakes but the health
  endpoint does not answer), and a classified timeout carries the newest
  `desktop_bridge_*` phase rows as `startupPhases` in the exception payload.
- Both timeout paths render those phases through
  `format_startup_timeout_diagnostics`: the strict launcher gate, and the
  background success-marker worker that outlives a deferred window
  (`desktop_bridge_startup_timeout`, also recorded in the startup journal).

The bridge serves before its post-bind startup work: `on_started` runs on
`baluffo-bridge-on-started` after the accept loop starts, so a slow journal,
stale-task, or sync-scheduling step delays those side effects, not the page. It
also no longer *competes* with the first page: see the work budget below.

## First-Paint Work Budget

Heavy startup work is admitted through `bridge/startup_work_budget.py` instead of
starting the moment the API object exists. Before the budget, the overdue
availability catch-up forked ten workers at API construction (pre-listen), and
the post-bind hook chain began immediately, so those parses and store writes ran
while the page issued its first request burst and the request threads queued
behind them.

The acceptance rule is deliberately simple: the accept loop already sees every
arrival, so it feeds the cumulative `acceptedCount` to the budget, and the
barrier opens once the count has stalled for `quietMs` (350 ms, above the accept
loop's 0.25 s poll) — or once `budgetMs` (2 s) elapses, whichever comes first. The
second rule is what keeps a launch with no page (headless, container smoke) from
stalling. A connection with no request also counts as an arrival: the budget
tracks clients, not parsed routes.

Admission has two consequences:

- Queue work runs after the barrier. `availability_overdue_catchup` is the
  current occupant; it is serialized on `baluffo-startup-work`, so the heavy
  lifecycle/registry parse happens once and never in parallel with itself.
- The post-bind startup chain waits for the barrier before its first step, bounded
  by the same budget. Its journal rows therefore start later than
  `desktop_bridge_socket_bound` *by design*; `desktop_bridge_startup_work_admitted`
  records which side of the barrier released it.

The downloaded portable artifact's digest follows the same rule from the other
direction: it is warmed in the background when the API is built, and a status
poll waits for it for at most `ARTIFACT_VERIFY_BUDGET_MS` (200 ms) before
answering from the last known status. An unverified artifact is never claimed,
and the install gate still verifies fully before staging.

`BALUFFO_STARTUP_WORK_BUDGET_MS` overrides the budget for diagnostics: `0`
admits heavy work at bind (the pre-budget behavior, useful as a control run) and a
large value holds it back longer.

These costs and gaps are measured and deliberately still open; revisit them on the named
trigger, not as general cleanup:

- `prepare_bridge_runtime` calls `ensure_active_registry()` before the listener binds, so
  the compressed source registry is parsed once on the startup thread (the
  `desktop_bridge_registry_ready` phase). Revisit if that phase grows or the registry
  artifact does.
- The remaining launch-cost variance is the site/bridge spawn path, not any post-bind
  step; re-measure it when the next portable rebuild ships.
- The startup sync worker's own start is in the bridge log (`sync_task_started`) but has
  no startup-metrics row; the `startup_sync_schedule` step duration is the recorded proxy.
  Add the row only when the metrics schema has room for it.

## What Stays in the Shipped Package

Do **not** remove startup telemetry from the regular package entirely.

The packaged startup probes are only trustworthy because they measure the real shipped app path. That means the following stay in product code:

- launcher startup trace events
- browser/page startup metric hooks
- bridge persistence for startup metrics
- runtime URL readiness probing

What should stay out of the normal launcher path:

- strict startup-probe browser selection policy
- startup-probe required event lists
- probe-only pass/fail classification
- packaged-smoke artifact/report orchestration

Keep `src/packaged_desktop_smoke.py` as the CLI and root patch surface. Put concrete packaged-smoke helper changes in `src/ship/packaged_smoke/{common,startup_metrics,orchestrator,build_env,runtime,rehearsals,rehearsal_*}.py` unless the command surface itself needs to change.

## Event Flow

The packaged startup measurement path is:

1. The desktop launcher emits runtime startup events.
2. Browser pages emit startup metrics once `startupProbe=1` enables the browser-side transport.
3. The bridge stores those browser-origin metrics under the runtime data directory.
4. Jobs startup profiles wait for `jobs_auth_ready`, `jobs_first_render`, and `jobs_first_interactive`; Admin startup profiles use `admin_ready`, `admin_first_interactive`, and `admin_ops_health_first_render` for the visible Operations Health path.
5. Packaged smoke collects startup metrics from the runtime data and bridge endpoints.
6. Startup profile analysis renders the stage timings and summary report. The summary also carries `jobsReportGate` (`quarantineFailureCount`, `quarantineFailureProcesses`) so a release report states whether the gate wrapper crashed and in which halves, even when the smoke failure payload is the only other place that error appears.

When `desktop_bridge_ready_before_window` is present, startup profile analysis splits the pre-window segment into `Site Ready -> Bridge Ready` and `Bridge Ready -> Window Created`. Older or incomplete traces without that event fall back to the legacy `Site Ready -> Window Created` stage. A deferred launch instead records `desktop_window_open_bridge_deferred`, which marks the window as opened before bridge readiness by design.

Important event families:

- launcher/runtime events: `desktop_*`
- browser/page events: `jobs_*`, `saved_*`, `admin_*`
- report outputs: `startup-profile-summary.json`, packaged smoke `report.json`

## Page Clock, Page Spans, And Probe Attempts

Page rows carry three clocks, and only one of them is trustworthy for ordering:

- `ts` is the **bridge arrival** time. A queued startup-metric POST can delay it by
  hundreds of milliseconds, so it must not order page events.
- `browserCreatedAtMs` is the older per-emit wall clock. Rows written before the
  page clock existed still fall back to it.
- `payload.pageTsMs` is `performance.timeOrigin + performance.now()` at emit time:
  epoch milliseconds, directly comparable with the launcher's `ts`. The bridge
  promotes it to the row's top-level `browserTsMs`, which is what
  `startup_profile` already preferred for placement. `jobs` and `admin` startups
  stamp it on every row (`frontend/*/app/runtime/effects.js` via the shared
  `pageClockMs` helper), and probe-origin rows stamp `browserCreatedAtMs` from the
  same clock in `probes/startup-probe.js`.

Without that page clock a page event lands at page-boot time on the launch
timeline, and a stage whose end precedes its start is clamped to zero. The summary
therefore also carries an additive `pageStages` block (`Page Boot -> Local Data
Ready`, `Local Data Ready -> First Render`, `Fetch-Report Probe`,
`Fetch-Report Probe -> First-Run Gate`, `Local Data Ready -> Auth Ready`,
`Page Boot -> First Interactive`). Those spans read page events only, keep
`negativeGap`, and are printed under `Page-clock spans:`; they are evidence, not
gates (the launch stage table and its thresholds are unchanged).

`classification` is first chosen from the launch stage table (the slowest stage
marked `slow`, else the slowest stage overall). A page span may **re-attribute**
that verdict when its interval *covers the blamed stage's whole interval* on the
same clock and is longer: the summary then names the span (`jobs report probe
delayed` rather than `local auth bootstrap delayed` for the stage that merely
neighbours the wait) and records the evidence in an additive `bottleneck` object
(`source`: `page` / `launch`, `key`, `label`, `startEvent`, `endEvent`,
`durationMs`, and for a page span `covers`: the stage key it replaced).

Every page profile carries both fields -- `jobs`, `admin`, and the `desktop-probe*`
pages -- so a consumer can rely on `pageStages` and `bottleneck` being present. A
probe page emits no page-boot or local-data events, so its spans report
`status: unavailable` and its bottleneck stays `launch`: the empty evidence is
stated rather than absent.

Three guards keep the refinement from inventing work:

- Only the **tightest** covering span wins. `Local Data Ready -> First Render`
  (806 ms in a cold launch) covers the same interval as the 805 ms report probe
  inside it, and the narrower span is the one that names real work.
- A span that **starts at the blamed stage's own start event** is that stage
  re-measured, not evidence about it, so it never wins.
- A span whose end precedes its start (`negativeGap`) owns no time, and the `ok` /
  `metrics incomplete` / `insufficient data` verdicts are never overridden -- a page
  span re-attributes a named cause, it does not create one. The page total
  (`Page Boot -> First Interactive`) is excluded for the same reason the launch
  total is: it would name the whole page for any stage inside it.

The jobs page also emits `jobs_report_probe_start`, one
`jobs_report_probe_candidate` per attempted URL (`url`, `status`, `ok`, `ms`), and
`jobs_report_probe_done` (`ms`, `found`, `candidateCount`) around
`fetchJobsReport`. The report probe sits on the first-render path, and before this
span that wait was absorbed into the launch total with no owner.

`ms` alone cannot say whether the listener answered late or the answer sat in the
browser, so each candidate row also carries `visibility`
(`document.visibilityState`), `resourceStartMs`, `resourceResponseStartMs`,
`resourceResponseEndMs`, and `resourceConnectMs` from the browser's own Resource
Timing entry (`null` when it is unavailable, or when the row is written before the
body finished). A row whose `ms` is large while the site trace shows a
single-digit `durationMs`/`flushMs` is a browser-side wait, not a site defect.

`wait_for_url` records `desktop_url_probe_attempt` for **every** attempt
(`attempt`, `ok`, `status`, `durationMs`, `sinceStartMs`, `error`), not only the
first failure. A first attempt that blocks 500 ms inside `getresponse()` and then
succeeds is a different defect from a listener that was not bound, and the old
trace could not tell them apart.

Two rules keep the probe from billing a client-side stall to the site (both held
by `tests/test_startup_probe_readiness.py`):

- The loopback probe bounds **only** the connect (`connectMs`) with
  `LOOPBACK_PROBE_CONNECT_TIMEOUT_S` (100 ms) and keeps the full request budget for
  the answer, so a stalled first connect is retried instead of reported as a slow
  site.
- `launch_desktop_app` starts `warm_loopback_connect` on a side thread right after
  the site child spawns, so the process's first loopback connect (image and filter
  evaluation in a freshly written executable) is paid before the probe needs it.
  `desktop_site_connect_warmed` marks when that connection landed.

Site responses are traced on both sides of the write: `desktop_site_request_complete`
stops when the handler has written the body, and `desktop_site_request_flushed`
(`durationMs`, `flushMs`) stops after the response was flushed to the socket. When
a page row reports a long `ms` for a request whose `flushMs` is `0`, the delay is
in the browser's delivery of that response -- check `visibility`, the resource
timing fields, and the page's own timer rows (`jobs_auth_ready` fires on schedule
in those runs) before touching the site server.

## Page Build And Split Rules

### Bundled ship pages

A ship build rewrites each version's `admin.html`, `jobs.html` and `saved.html`
to load one hashed esbuild asset each (`scripts/build_desktop_frontend.mjs`, run
by `scripts/desktop_frontend_bundle.py` before the version folder is hashed).
The packaged site answers one request per module, so a page is one asset instead
of a per-module graph. The hashed name prevents a stale asset, and the unbundled
modules stay
on disk for development and `runtime-bootstrap` repairs. `early-data.js` stays a
separate classic script on the bundled jobs page; the container build inlines it
because it has no module files to request.

### The build enforces the split

`PAGE_BUDGETS` carries each page's shell budget and declared lazy surfaces, and
the build refuses before writing any asset when:

- the shell — the entry plus the static chunks the HTML preloads — is over
  `shellMaxBytes` (Admin 295 KiB hard ceiling, Jobs 235 KiB, Saved 216 KiB), or
- a declared lazy surface is in no lazy chunk, which is the shape a static import
  takes: the module moves back into the shell and disappears from the chunk's
  inputs.

The check reads the esbuild metafile, names the surface or the exact overage, and
writes nothing on failure, so a packaged page keeps working. New first-paint
weight goes behind a dynamic import; raising a ceiling is a visible edit to the
budget table, never the first response to an overflow. The container build uses
the same `SHELL_BUDGETS`/`lazySurfaces` rule, and only static chunks get a
`modulepreload`; preloading a lazy chunk would put its bytes back on first paint.

### Admin: shell plus lazy Ops and deferred markup

Admin's entry is the shell (page chrome, bridge badge, stored-profile overview,
action center); the Ops surface (health controller, five tab panels, renderers)
is reached through a dynamic import in `frontend/admin/app/ops/lazy.js`. The
shell imports render leaves (`render/overview.js`, `render/logs.js`,
`render/sources.js`), not the `render.js` barrel, which would drag the Ops
renderers back onto the boot path. `createLazyAdminOpsController` buffers only
the calls that shape the first paint and replays the last call per method when
the chunk lands; the chunk loads on `opsController.start()`, called right after
`markAdminStartupBootstrapSettled()`, with a 1.5 s fallback.

`#admin-discovery-section` and `#admin-sync-section` carry `admin-deferred`
(`content-visibility: hidden`); `revealDeferredSections` in
`runtime/deferred-sections.js`, called at the end of `bootAdminPage`, removes the
class in the frame after the first paint. Nodes, cached refs and listeners exist
the whole time, `contain-intrinsic-size` keeps scroll height stable for that
frame, and the reveal re-seats the discovery log to its tail because a hidden
subtree reports `scrollHeight` 0. Ops stays in the first layout because it starts
inside the viewport.

### Jobs: shell plus two deferred surfaces

The jobs entry keeps the cached-snapshot path, feed controller, filters, events
and list rendering. The pipeline controller (status poll, run trigger) loads
through `frontend/jobs/app/runtime/lazy-pipeline.js`; its facade returns a status
watch immediately and starts polling when the chunk lands, and a run click that
arrives while the chunk is in flight runs the pipeline instead of being dropped.
The desktop update surface (`desktop-update-surface.js`) starts from
`markStartupRendered` once the feed has painted rows, with a 1.5 s boot fallback
so an empty or slow feed still mounts the panel.

## Local-Data, Hoist, And Layout Rules

### One local-data client per runtime

The three runtimes (plain browser, container, packaged desktop) share page
modules but compose their own local-data boot:

- `frontend/shared/local-data/bridge-client.js` — bridge API, bootstrap retry and
  auth-state publication.
- `frontend/shared/local-data/desktop-client.js` — bridge client plus
  `desktop/lifecycle-session.js` (heartbeat, close signal, active-work close
  veto), handed in as `startLifecycle` / `onDesktopSessionLost`.
- `app-client.container.js` and `app-client.desktop.js` — the two shipped
  compositions; neither imports the other runtime's client.
- `frontend/<page>/page-entry.js` — the page body, naming no runtime;
  `frontend/<page>/index.js` — the development entry that composes it with the
  dispatcher.

Each builder passes the composition as a synthetic entry (`pageEntrySource`,
esbuild `stdin`), so a shipped artifact is one composition plus one body.
`app-client.js` is development-only. `assertContainerComposition` and
`assertDesktopComposition` read the metafile of every page and fail the build if a
page reaches the other runtime's modules (`app-client.js`, `browser-client.js`,
`desktop-client.js`, `lifecycle-session.js`, `indexeddb-adapter.js`);
`frontend_structure_guardrails.mjs` checks the same boundary in source.

### Hoist and first-render request order

`jobs.html` loads `frontend/jobs/early-data.js` as a classic script ahead of the
module entry, starting `data/jobs-unified-startup.json` and, in the desktop app,
`data/jobs-fetch-report.json` while the browser fetches the boot modules. Since
0.3.034 the first render waits for the full feed
(`data/jobs-unified-light.json`); the snapshot is a preloaded fallback for a
missing or unreadable feed. `data-source.js` takes each hoisted response with
`take(url)` and otherwise fetches on the caller's clock, so the hoist is an
optimisation with no correctness role: an unused, consumed, failed or stale-URL
hoist falls back. Trace adoption as `hoisted: true`; on a hoisted row `ms` is
only the hand-off from boot, so read `resourceResponseStartMs` /
`resourceResponseEndMs` for the network window.

The report is not on the first-render path: `initJobsFeed` starts the probe and
loads the feed, and the first-run gate is evaluated when the report lands, so a
page with rows never waits. A late bootstrap request runs behind the rendered
rows (`late: true`, `rowsRendered` on `jobs_first_run_gate_evaluated`, plus
`jobs_first_run_gate_applied_late`), and the empty `first_run_bootstrap` modal is
skipped there. A page with neither a full feed nor a snapshot still awaits the
report, because there the verdict is the first paint.

The container jobs page cannot keep the classic tag, so the build inlines
`early-data.js` into `jobs.html` with the same dataset contract. The build
refuses to ship the jobs page without the hoist (`inlineEarlyDataScript` throws
when the classic tag is gone), and the desktop-only update surface is replaced by
an inert stub in the same build.

### Chunking verdicts

Shipping one asset per container page means a surface reached only after first
paint is parsed before it unless the build splits it. Admin's Ops split pays
(the shell avoids the Ops surface and preloads its static shared chunk); Jobs
stays one asset in the container because the pipeline controller is small and the
first row does not move, while the desktop build splits it into two lazy chunks.
Do not lift the modules shared across pages into cross-page chunks: the measured
three-entry build made every page larger and added requests, and with
`STATIC_CACHE_CONTROL` revalidation the saving only arrives on a second page. The
three budgets were set against the per-page build, so adopting shared chunks
would mean raising all three ceilings. Reducing shared module weight is a
bundle-size job: `selectors.js` stays the documented entry point and exposes the
combined `UI_TOKENS` the token-contract test walks, while page modules import
only their `frontend/shared/ui/tokens/` tables; the profile dialog shares one
frame/mount helper.

### First layout and glyph rules

The jobs page paints rows before it binds anything: boot does the DOM cache, list
delegation, URL-state read and feed call, and `markStartupRendered` releases
`startBootFollowUp` (1.5 s fallback) for filters, handlers and auth. The render
syncs filter values (`applyStateToFilters`), so the visible selects are correct in
the first paint; auth re-renders saved/seen marks behind the rows.

Most of the first layout is cold-renderer work, not expensive CSS. The rule that
paid was font resolution: controls inherit the page font in `jobs.css`,
`admin.css` and `saved.css`, scoped by each page's body class, because UA
defaults made every button and option resolve Arial at eight sizes alongside the
page's Segoe UI. Keep that rule; a different family buys nothing.

UI glyphs are drawn, not typed: Segoe UI lacks `✓ ✔ ✕ ✖ ▶ ▸ ▾ ◆ ★ ⚠ ⏰ ❌ 📋 🔄 ☑ ＋`.
The saved tick is a 24x24 `currentColor` path (`renderCheckIcon` in
`ui-helpers.js`) emitted as inline `<svg>` by `JobRow.js` and `tracking-ui.js`;
the admin disclosure marker is a rotated `border-top` triangle. A fullwidth `＋`
in the save button used to pull in Microsoft YaHei and cost 40% of the row
layout. `tests/frontend/unit/glyph-font-coverage.test.mjs` pins the missing set,
the border triangle and the shared tick path. User-supplied text may still fall
back; that is data, not UI.

The bundled-page chronicle, build A/B tables, layout ablations and glyph
measurements are in
[`snapshots/startup-performance-2026-10.md`](snapshots/startup-performance-2026-10.md).

## Startup Baseline And Clocks

### Current baseline

The last recorded packaged baseline (portable `0.3.024`, 2026-10-22, one
machine) is a
cold jobs `Launch -> First Usable UI` median of 1,542 ms (runs 1,596 / 1,542 /
1,406), warm jobs 1,447 ms, and cold admin 1,326 ms. All seven probe runs passed
every stage threshold; they classify as `desktop bridge startup delayed` because
bridge readiness is the slowest stage, not because a budget was exceeded. The
page is no longer where the time is: `Page Boot -> First Interactive` was 36-81
ms, and `Site Ready -> Bridge Ready` plus `Bridge Ready -> Window Created` are
the two stages still worth watching (~1.1 s of the ~1.5 s total). The repository
is on the 0.3.076 line; this is the last recorded end-to-end baseline, not a
current-release measurement.

Read those medians as the state of this tree, not a distribution: n is 2-3 per
scenario on one machine, the same build ranged 1.37-2.00 s to the window across
sessions, and "cold" means a fresh runtime data directory, not a cold OS file
cache.

### Spawn clock

The reported clock matters as much as the number. A probe's `Launch -> ...`
stages begin at `desktop_launch_start`, after the PyInstaller bootloader,
interpreter start and launcher import preamble, so the probe never charges that
work to a stage; every real launch pays it.
`tools/measurements/desktop/spawn_startup.py` measures it directly: it starts the
portable EXE, timestamps immediately before `Popen`, tails the startup journal in
an isolated data dir, and kills the tree once the page reports interactive.
Launcher rows use `ts - spawn`; page rows use `browserTsMs` (falling back to
`payload.pageTsMs`) because their `ts` is the bridge arrival time, and the tool
reports that arrival separately (`firstInteractiveArrivalMs`). `run_packaged_smoke`
attaches `startupProfile.spawnClock` to `report.json` and
`startup-profile-summary.json`; the arithmetic lives in
`src/ship/startup_spawn_clock.py` and is shared with the tool, so the two reports
cannot disagree about which clock a row belongs to. On Linux an AppImage cannot
report an observed paint: the journal records
`desktop_shell_window_shown_inferred`, and the report labels it
(`windowShownClock: launcher-inferred`, `windowShownObserved: false`) rather than
presenting it as measured; that lane is advisory because no Linux baseline
exists.

Run it with `python tools/measurements/desktop/spawn_startup.py --runs 2
--modes cold,warm` (add `--page admin --probe` for the admin probe, or `--exe`
for a portable artifact). Packaged smoke probes write under
`.tmp/packaged-desktop-smoke/` (or `.tmp/packaged-desktop-smoke-pair/`); the tool
writes `spawn-startup.json`, `spawn-startup.md` and per-run logs under
`.tmp/spawn-startup/` (both scratch, not committed). `render_startup_summary`
also prints the block under `Spawn clock:`.

The 2026-10-22 probe stage table, spawn-clock scenarios and the diagnosis of the
old 20 s launch are in
[`snapshots/startup-performance-2026-10.md`](snapshots/startup-performance-2026-10.md).

## Startup Metric Schema

Startup diagnostics are retained as JSONL rows in `data/desktop-startup-metrics.jsonl` under the configured runtime data directory. The same rows are exposed by `GET /desktop-local-data/startup-metrics?limit=` and captured by packaged smoke as `startup-metrics.json`.

Rows are versioned support artifacts:

- `schemaVersion`: currently `1`.
- `ts`: bridge/runtime timestamp for the row.
- `event`: stable event name; this remains the compatibility key for required-event checks and startup summaries.
- `category`: support-oriented grouping derived from `event`.
- `fields`: runtime launcher trace details for `desktop_*` events written by shipped startup telemetry.
- `payload`: browser/page metric details for bridge POST rows from `jobs_*`, `saved_*`, and `admin_*` pages.
- `browserTsMs`: optional top-level browser-created timestamp preserved from `browserCreatedAtMs`.

Current categories are `launch`, `browser`, `port_retry`, `bridge`, `site`, `window`, `handoff`, `recovery`, `shutdown`, `page`, `probe`, and `unknown`. Categories are additive diagnostics only; do not use them to replace stable event names.

## Artifact and Reporting Rules

- Use repo-local artifact roots only:
  - `.tmp/packaged-desktop-smoke/`
  - `.tmp/packaged-desktop-smoke-pair/`
  - `data/packaged-desktop-smoke-report.json`
- Do not introduce `%LOCALAPPDATA%\Temp` dependencies for startup perf workflows.
- Keep report shape and event names stable unless compatibility work is intentional and verified across runtime, smoke runner, and tests.
- `startupProfile.spawnClock` is additive: `marks` names the clock each row used,
  `firstInteractiveClock` says whether `firstInteractiveMs` came from the page
  clock or the bridge arrival, `firstInteractiveArrivalMs` keeps the arrival when
  both exist, and `complete` is false when a mark is missing. No stage threshold
  reads the block.

## Drift Control Rules

When changing startup measurement code:

- Update this document first if the ownership boundary changes.
- Prefer importing shared startup helpers over copying event groups or probe classifications into another file.
- Prefer one canonical doc link from `docs/testing.md`, `CONTRIBUTING.md`, and release/process docs over repeated prose.
- Keep helper names aligned with the concepts above:
  - `startup_telemetry`
  - `desktop launcher runtime`
  - `startup probe policy`
