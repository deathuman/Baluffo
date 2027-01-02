# Consolidated open work

> - **Class:** mixed — shipped-defect, enhance-stable, and cleanup items; each item names its source plan and class.
> - **Trigger:** each item states its own actionability condition; none is blocked on this file.
> - **Verified against:** `d937e64b`
> - **Status:** Active — open work consolidated from five retired plan docs on 2027-01-02; done work, history and status logs were dropped.

Only still-open work from the five retired plans is kept. Every item names the source plan it came from.

## Source plan: `admin-action-center-0-3-062-remediation-plan.md`

### 1. Settle the container-side browser death cause (S2.5) — shipped-defect

- **Open:** The 0.3.062 container browser probe died 1.3 s after launch. The pool-state fixes
  landed, but the container-side cause is not settled. Read-only host evidence is still needed
  (cgroup v2 `memory.max`/`memory.events` OOM counters, `/dev/shm` size, Docker logs for
  `chrome_crashpad`/GPU launch failures, and host kernel OOM records). Forensics are now recorded
  by the probe and the follow-up is also tracked as operator-run B3 in
  [`admin-warnings-0-3-064-remediation-plan.md`](admin-warnings-0-3-064-remediation-plan.md).
  Do not add Chromium flags, memory limits, or Playwright upgrades before that evidence.
- **Files / code:** `src/jobs/browser_fallback_pool.py`, `src/jobs/browser_death_forensics.py`,
  `src/bridge/ops_api_health.py`, `src/shared/browser_launch_args.py`, `/ops/browser-probe`.
- **Why it matters:** The browser lane can still die before page creation in the container,
  taking every fallback in a run with it; fixes without the cause would be guesses.

### 2. Decide busy-WAL severity threshold — shipped-defect

- **Open:** Decide whether a busy WAL checkpoint stays a warning, or becomes critical once
  `walBytes` exceeds what the container disk can absorb. Current code keeps a busy or errored
  checkpoint as a warning while live WAL is at or above the threshold and reserves critical for a
  real integrity failure; that severity policy has not been decided.
- **Files / code:** `src/bridge/ops_health.py`, `frontend/admin/app/action-center.js`,
  `tests/admin/test_admin_bridge_ops_health.py`.
- **Why it matters:** A large WAL is a disk-usage risk; the alert must show the right urgency
  without returning to the false "integrity check failed" signal.

### 3. Fix empty `lastPull`/`lastPush` objects in the sync summary projection — cleanup

- **Open:** `/sync/status` summary returns `runtime.lastPull` and `runtime.lastPush` as empty
  objects even when `lastPullAt` and `lastResult` are set, because the summary projection reads
  nested objects while sync runtime state stores flat fields. Trace the runtime state and fix the
  projection if a consumer needs the nested result/finishedAt/error values. It is cosmetic for
  Action Center, which reads `lastResult`/`lastError`.
- **Files / code:** `src/bridge/routes/get_sync.py` (`_sync_status_summary_payload`),
  `src/bridge/sync_state.py`, `src/bridge/registry_sync_summary.py`.
- **Why it matters:** Summary clients currently see timestamps but blank nested result details;
  recording it avoids re-deriving the same gap.

## Source plan: `optional-playwright-browser-download-plan.md`

### 4. Stop embedding the Playwright browser cache in portable builds — enhance-stable

- **Open:** The portable build still requires and embeds exactly one
  `chromium_headless_shell-*` under `_internal/playwright/driver/package/.local-browsers`.
  Change the packaging invariant to embed no browser cache, keep Playwright Python and driver
  support files (`browsers.json`, `node.exe`, `cli.js`), and add a pre-zip guard that rejects any
  `.local-browsers` payload.
- **Files / code:** `scripts/build_portable_exe.py` (`validate_playwright_browser_payload` and
  the cache-copy path), `tests/test_build_portable_exe.py`,
  `tests/test_build_portable_exe_cache.py`; `docs/RELEASE.md` and `docs/testing.md` still describe
  the embedded shell.
- **Why it matters:** The portable ZIP and every update carry a large duplicate browser cache;
  moving it out is the point of the plan.

### 5. Build the optional browser-payload installer — enhance-stable

- **Open:** Add a browser-payload service that reads the required revision from packaged
  `browsers.json`, stores downloads under `ship/data/playwright-browsers/`, and invokes the
  packaged Playwright driver installation for `chromium-headless-shell`. Treat
  `chromium_headless_shell-<revision>` as the success marker, allow Playwright-created
  `ffmpeg-*` and `winldd-*` siblings, reject full Chromium/Firefox/WebKit in the app-owned cache,
  and persist retryable failures and non-secret install logs under `ship/data/browser-payload/`.
- **Files / code:** new ship/browser-payload module, `src/ship/desktop_app/`,
  `src/ship/runtime_launcher.py`, `scripts/build_portable_exe.py` driver-file packaging.
- **Why it matters:** Browser support must be installable after first start without adding a
  custom CDN or extraction path.

### 6. Point Playwright at the data-owned cache and degrade cleanly — enhance-stable

- **Open:** Set `PLAYWRIGHT_BROWSERS_PATH` to `ship/data/playwright-browsers/` before any
  Playwright launch or child task process. When the payload is missing or failed, keep browser
  fallback disabled with a clear actionable message while normal startup, jobs browsing, saved
  jobs, sync, updates, and non-browser fetch paths continue to work.
- **Files / code:** task/desktop launch environment (`src/ship/desktop_app/`,
  `src/jobs/` pipeline launch), `src/jobs/browser_fallback_pool.py`; current tree has no
  `PLAYWRIGHT_BROWSERS_PATH` wiring or payload service.
- **Why it matters:** Without the cache path Playwright misses the data-owned browser; without
  graceful degradation a missing payload could break fetches that do not need a browser.

### 7. Add browser-payload bridge routes and preference state — enhance-stable

- **Open:** Add `GET /app/browser-payload-status`, `POST /app/download-browser-payload`, and
  `POST /app/browser-payload-preference`. Return the stable status shape
  `{status, requiredBrowser, revision, cacheRootKind, promptDisabled, lastError}` with statuses
  `missing`, `downloading`, `available`, `failed`; persist `promptDisabled` (`Don't ask again`)
  and retryable failure details.
- **Files / code:** bridge route module under `src/bridge/routes/` and its route registration,
  browser-payload service, `src/bridge/sync_state.py`-style persisted preference storage or the
  data-local preference file under `ship/data/browser-payload/`, `docs/admin-bridge-api.md` and
  route inventory docs/tests.
- **Why it matters:** The desktop UI needs a stable API to report availability, start the
  download, and remember the user's choice.

### 8. Add the first-start browser-support banner — enhance-stable

- **Open:** Show a nonblocking first-start banner when the payload is missing, with
  `Download browser support`, `Skip for now` (current session only), and `Don't ask again`
  (persisted) actions. Explain the tradeoffs: smaller ZIP and faster updates versus requiring
  internet, browser files under `ship/data`, browser fallback being unavailable until install,
  and possible retry after a failed download.
- **Files / code:** Admin/desktop frontend shell banner component and existing lazy UI entry
  points; the routes in item 7.
- **Why it matters:** Users need an explicit choice about optional browser support instead of a
  silent fallback failure.

### 9. Test the optional payload path and update the docs — enhance-stable

- **Open:** Add unit tests for revision resolution, status transitions, installer command and
  environment, allowed siblings, failure-log persistence, and `promptDisabled`; update build
  tests to reject `.local-browsers` and inspect generated ZIPs; add route/frontend banner tests;
  add packaged smoke with no browser cache and a mocked installer; keep a manual or optional
  real-installer network gate. Update `docs/RELEASE.md`, `docs/testing.md`,
  `docs/TROUBLESHOOTING.md`, and `docs/scraping-pipeline.md`.
- **Files / code:** `tests/test_build_portable_exe.py`,
  `tests/test_build_portable_exe_cache.py`, new route/frontend/smoke tests, packaged smoke
  scripts, and the four docs above.
- **Why it matters:** CI must prove the optional path without a large network download, and the
  docs currently still require the embedded browser cache.

## Source plan: `post-0.2.0-desktop-runtime-ram-reduction-plan.md`

### 10. Re-measure before implementing the site-process fold — cleanup

- **Open:** Run `npm run perf:complete` and confirm the site child process still sits near
  42–44 MiB against the current cold-start budget. The last complete benchmark is 2026-05-14
  (about 232 MiB Baluffo cold and 192 MiB warm); reopen implementation only if the site process
  is still near that footprint.
- **Files / code:** `package.json` (`perf:complete`), `docs/measurement-methods.md`; no code
  change until the measurement exists.
- **Why it matters:** The 42–44 MiB figure is a stale hypothesis until re-measured, and the plan
  is deferred on risk, not on a scheduled release.

### 11. Fold the static site server into the desktop launcher process — cleanup

- **Open:** Extract static site serving from `src/ship/runtime_launcher.py` into a focused leaf
  helper and run it inside the desktop launcher process by default. Keep the existing
  `__child_site__` path for compatibility, orphan-reclaim tests, stale sessions, and rollback,
  and add an escape hatch that forces the old child-process site mode. Preserve the site URL,
  site port, startup metrics, packaged sync contract, and release smoke coverage.
- **Files / code:** `src/ship/runtime_launcher.py` (`_DesktopSiteServer`, `run_site_server`),
  `src/ship/desktop_app/process.py` (`build_child_command` still emits `__child_site__`),
  `src/ship/desktop_app/launcher.py` (dispatches `__child_site__` to `run_site_server`),
  `src/ship/desktop_app/launcher_flow.py` (writes `sitePid`).
- **Why it matters:** Removes one packaged `Baluffo.exe` child process from the normal desktop
  runtime and is the remaining credible site-memory lever.

### 12. Close the fold-in loopholes and validate — cleanup

- **Open:** Close the listed loopholes with the fold-in: cleanup must distinguish process
  termination from in-process server shutdown; retry logic needs `.poll()`-like semantics for an
  in-process site handle; startup probe metrics must receive explicit `data_dir` and
  `startup_probe` inputs instead of process environment; stale reclaim must handle both old
  child-owned and future launcher-owned `sitePid`; measure launcher import weight; keep
  orphan-reclaim, update/sync rehearsals, startup probes, and packaged smoke covered. Validate
  with `python -m py_compile ...`, the focused pytest paths, and `npm run perf:complete`; revert
  the default to child-process site mode if RAM does not improve or launcher stability
  regresses.
- **Files / code:** `src/ship/desktop_app/_linux.py`, `src/ship/desktop_app/_windows.py`,
  `src/ship/desktop_app/launcher_flow.py`, `src/dev_admin_supervisor.py`,
  `src/ship/runtime_launcher.py`, desktop/packaged desktop tests.
- **Why it matters:** Each loophole fails silently and can break cleanup, startup probes,
  stale-session recovery, or erase the memory saving through import weight.

## Source plan: `source-registry-sqlite-cutover-plan.md`

### 13. Observe one normal live fetch or pipeline cycle after the cutover — cleanup

- **Open:** The live seed and flip ran on 2026-12-12 under `sourceRegistry=sqlite` at
  `3,085 / 873 / 0 / 2`. No repository record since then confirms that one normal fetch or
  pipeline cycle completed and published a new registry generation on the deployed app. Observe
  `/registry/summary?view=exact` and `/ops/health` after the next normal cycle (or record the
  already-observed generation and run id if it has happened) before closing out the cutover.
- **Files / code:** no code change; deployed `/registry/summary?view=exact`, `/ops/health`,
  `docs/storage-contract.md`; operator observation.
- **Why it matters:** Proves the post-cutover write and publish path works end to end on the
  host before the cutover is considered closed.

### 14. Run the route-truth gate and apply the separate 13-row registry slice — cleanup

- **Open:** `tools/phase1_route_truth_check.py` has not run against `0.3.080`, so the separate
  13-row repoint apply stays blocked. Live tombstones were 2 at the last observation, so the
  Ashby weekend clear is still pending. Run the route-truth gate against `0.3.080` (or the
  current image); after it passes, apply the 13 rows with
  `tools/container_registry_slice.py --from-rows ... --apply` and the expected count gates in a
  separate window. Take a host-level `/data` backup before applying. Do not mix it into a
  cutover or generation-cleanup window.
- **Files / code:** `tools/phase1_route_truth_check.py`,
  `tools/container_registry_slice.py`, `tools/container_registry_routes.py`
  (`MANUAL_ADD_FIX_VERSION = "0.3.080"`), `docs/scraping-pipeline.md`.
- **Why it matters:** The manual-add route fixes for EU Lever and custom-domain Teamtailor must
  be live-verified before changing the registry; the 13 repoint rows remain unapplied.

### 15. Reconcile and finish source-registry old-generation cleanup — cleanup

- **Open:** The separate cleanup plan
  [`source-registry-generation-cleanup-plan.md`](source-registry-generation-cleanup-plan.md)
  remains proposed: no live read-only measurement, preview, approval, or manual delete has run.
  Before approving any cleanup, reconcile a conflict: every registry publish currently calls
  `cleanup_old_generations()` through `src/bridge/registry_service.py` and
  `src/source_registry_publish.py`; that function keeps only the current generation and deletes
  up to four oldest old generations per call. The `0.3.112` startup authority move also calls
  it. This automatic current-only cleanup conflicts with the separate plan's proposed keep rule
  (current, cutover seed, pre-cutover/previous generations) and its instruction not to call the
  function. Decide the keep policy, measure what remains, then run a preview and approved
  offline cleanup or remove the stale plan.
- **Files / code:** `src/storage/source_registry_runtime.py:527`
  (`cleanup_old_generations`, `DEFAULT_GENERATION_DELETE_CAP`),
  `src/bridge/registry_service.py:1714`, `src/source_registry_publish.py:282` and `:621`,
  `docs/plans/source-registry-generation-cleanup-plan.md`.
- **Why it matters:** Old generations hold full registry copies and consume database space, but
  automatic publish cleanup may already delete the rollback generations the cleanup plan expects
  to preserve.

## Source plan: `static-zero-kept-cooldown-plan.md`

### 16. Approve the cooldown decision and add the policy leaf — enhance-stable

- **Open:** Approve one cooldown cohort/duration (recommended: 30 days for static boards with
  ≥3 consecutive zero-kept runs and non-`legit_empty` classification; alternatives: 14 days, or
  narrower `health=broken`). Then add `src/jobs/static_zero_kept_policy.py` with the predicate
  `should_skip_static_zero_kept_source`, exclusion report builder, summary builder, and constants
  `ZERO_KEPT_COOLDOWN_MIN_STREAK = 3`, `ZERO_KEPT_COOLDOWN_DAYS = 30`, plus the kill switch
  `BALUFFO_ZERO_KEPT_COOLDOWN` and force list
  `BALUFFO_ZERO_KEPT_COOLDOWN_FORCE_SOURCES`. The current 7-day `no_jobs` recheck window,
  12-hour empty-source revalidation, 3-run/180-minute zero-kept quarantine, and 24-run retirement
  are related mechanisms but none is this 30-day selection cooldown.
- **Files / code:** new `src/jobs/static_zero_kept_policy.py`; uses
  `src/shared/source_counter_aliases.read_counter`, `state_source_records.build_excluded_source_report`,
  and the persisted state fields `lastKeptCount`, `consecutiveZeroKept`,
  `zeroKeptClassification`, `failureBucket`, and last-attempt timestamps.
- **Why it matters:** The 2026-11-03 baseline measured 1,563 boards with ≥3 consecutive zero-kept
  runs consuming 51.13M ms (53.6% of source work); the cooldown saves that work without deleting
  or hiding boards. Constants remain unapproved, so the decision blocks implementation.

### 17. Wire the cooldown into selection and runtime reporting — enhance-stable

- **Open:** Add `apply_zero_kept_static_exclusions(...)` beside the existing selectors in
  `src/jobs/pipeline_loader_selection.py` and call it from `src/jobs/pipeline_run_setup.py`
  after the incremental, cadence, and circuit-breaker exclusions. Extend `source_reports`,
  update `runtime_payload["selectedSourceCount"]`, add
  `runtime_payload["zeroKeptCooldown"]` summary (`enabled`, `minStreak`, `days`, `skippedCount`),
  and include the skipped count in the `applying_exclusions` progress payload.
- **Files / code:** `src/jobs/pipeline_loader_selection.py`,
  `src/jobs/pipeline_run_setup.py`, selection tests,
  `src/jobs/state_source_records.py` excluded-report path.
- **Why it matters:** Selection is where the expensive re-download is avoided; the runtime
  summary makes the skip visible and auditable.

### 18. Preserve the cooldown clock and exclusion semantics — enhance-stable

- **Open:** Add `zero_kept_cooldown` to `NON_FETCH_SKIP_REASONS` in
  `src/jobs/state_incremental.py` so `refresh_next_eligible_check_at` does not advance the
  freshness deadline. Verify `lastSeenInFetchAt` remains the last real attempt when
  `state_source_state.py` copies report fields for an excluded row, and do not extend
  `apply_excluded_source_state` for this reason. Build the excluded row with
  `exclusionReason = "zero_kept_cooldown"`, `status = "excluded"`, zero counts/duration, and
  additive evidence `consecutiveZeroKept`, `zeroKeptClassification`, `lastSeenInFetchAt`, and
  `zeroKeptCooldownUntil`. Do not add a new persisted state key.
- **Files / code:** `src/jobs/state_incremental.py`, `src/jobs/state_source_records.py`,
  `src/jobs/state_source_state.py`, state/selection tests.
- **Why it matters:** A skip must not teach the state that the board was fetched; without this,
  the cooldown clock advances and the board may never expire or recheck.

### 19. Audit exclusion reporting and failure accounting — enhance-stable

- **Open:** Audit `EXPECTED_FETCH_EXCLUSION_REASONS` in
  `src/bridge/task_failure_attempts.py` so a `zero_kept_cooldown` exclusion is not counted as a
  hard failure, and confirm the existing Jobs/Admin excluded-source surface renders the reason
  without a new component. Keep the report normalized with existing additive fields only.
- **Files / code:** `src/bridge/task_failure_attempts.py`,
  `src/jobs/pipeline_run_setup.py`, excluded-source rendering/tests.
- **Why it matters:** The 1,563 skipped boards must remain visible and must not inflate
  hard-failure alerts or hide source-health detail.

### 20. Add tests and run the box acceptance cycle — enhance-stable

- **Open:** Add `tests/test_jobs_zero_kept_static_cooldown.py` and extend the pipeline
  incremental tests for streak 2/3, kept-job reset, `legit_empty`/`no_openings` exceptions, 29-day
  skip vs 31-day run, missing timestamps, force refresh, kill switch, force-source env, provider
  exclusion, second-selection day-10/day-31 behavior, and a kept success clearing the condition.
  Then run a box acceptance cycle: expected selection drops from 2,539 to roughly 976, fetch wall
  moves from 2h29m toward 1h10–1h30, output stays within 1% of 39,562, and the forced/kill-switch
  controls work.
- **Files / code:** `tests/test_jobs_zero_kept_static_cooldown.py`,
  `tests/test_jobs_fetcher_pipeline_incremental.py`,
  `tests/test_state_incremental_empty_streak.py`,
  `tests/test_jobs_dynamic_static_suppression.py`; external container/box run.
- **Why it matters:** Proves the cooldown saves the measured work and does not drop collections
  or trap boards permanently.
