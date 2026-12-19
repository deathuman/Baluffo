## [0.3.100] - 2026-12-19

### Added

- Read-only source quality scores: every registered source now gets a 0-100 score, a band, and ordered reasons. Registered source rows carry `qualityScore`, `qualityBand`, `qualityReasons`, and `qualityUpdatedAt`. `/ops/health` exposes top-level `sourceQuality`; `/ops/dashboard-health` exposes top-level `sourceQuality` and `kpis.sourceQuality` in full, summary, and active-run-deferred summary views. The payload holds `computedAt`, `formulaVersion`, `totalSources`, band counts, and a severity-sorted source list with `id`, `name`, `score`, `band`, `reasons`, and `updatedAt`. Scores persist in `source-quality-scores.json` in the runtime data directory and are included in runtime backups. An absent score file returns `{}`. Scores are advisory only and never retire, approve, or demote a source.
- Quality formula: `source-quality-v1` starts at 100 and subtracts additive penalties. Fresh yield: no fetch history -10, last run kept 0 jobs -22, kept 1-4 jobs -8. Last successful fetch: never -12, older than 14 days -25, older than 7 days -16, older than 2 days -8. Recent reliability over the newest 10 non-excluded runs: failure rate x 30 (cap 30), timeout rate x 15 (cap 15, timeouts also count as failures), with any nonzero failure, timeout, or duplicate count giving at least a 1-point penalty.
- Quality signals and bands: HTTP 200 with zero jobs -18 (-28 when the zero-job streak is 3 or more), past-jobs page -15, duplicate or conflict share `min(25, round(40 x share))`, dead-listing share `min(50, round(50 x share))` with a floor of 25 when the latest run is a dead listing with zero kept jobs, and zero published rows -10. The score is clamped to 0-100. Bands: `good` at 75 or more, `watch` from 55 to 74, `weak` from 30 to 54, and `dead` below 30 or when the latest run is a dead listing with zero kept jobs. Reasons are ordered by the largest penalty first.
- Build identity version: `/ops/health`, `/ops/health?view=ready`, and `/ops/dashboard-health` (full, summary, and active-run-deferred summary) now include `version` in the `build` object next to `commit` and `builtAt`. The value comes from `BALUFFO_BUILD_VERSION`, then packaged `build-info.json`, then the running app version. Packaged ship bundles write the app version into `build-info.json`. Missing container build arguments still report empty strings, not placeholders.

### Changed

- Source quality refresh: scores refresh automatically after every Jobs pipeline terminal state and every discovery run that completes, cancels, stalls, or closes out. Completion refresh runs after auto-sync and registry reconciliation, so newly approved or reconciled rows get current scores. Quality refresh failures are logged and never fail a pipeline or discovery run.
- Fetch task state lock: the fetch task writer now copies a short live-state snapshot while holding the task lock and builds, normalizes, and writes the task payload outside the lock. This removes long `task_state_lock_busy` waits while keeping task payloads consistent and writer order intact.
- Source quality inputs: scores accept both `httpStatus` and `lastHttpStatus`, treat missing HTTP status as unknown instead of HTTP 200, ignore excluded source-state rows so cached skips and HTTP 304 checks do not look like zero-job runs, and recognize the audited weak static past-jobs pages. The registry quality lookup is cached by file signature, and the Admin status cell shows a compact quality chip with reasons in its tooltip.
- Admin source quality chip: registry source rows now also carry `qualityLabel` and `qualityTitle` so the Admin chip label and tooltip keep the quality reasons and update time while the desktop admin shell stays within its byte budget.

### Fixed

- Operations health identity: the build version is now available in every health payload that exposes the build object, so packaged, desktop, and container views can report the release version with the commit and build time.
- Task state lock contention: slow task payload construction and disk output no longer hold `task_state_lock` and block other task state readers and writers.
- Source quality accuracy: excluded cache skips no longer create false zero-yield reasons, missing HTTP status no longer counts as HTTP 200, report `httpStatus` rows are parsed, and weak static past-jobs pages are detected even without a generic weak-signal flag.

### Notes

- No data format changed for feeds, saved jobs, notes, or synced rows. The new score file is additive and included in runtime backups. Existing published rows and registry entries stay unchanged; quality scores are read-only and never retire, approve, or demote a source. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.
