# Changelog

> All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and Baluffo desktop releases use the project-specific release ordering documented in
[`RELEASE.md`](RELEASE.md).

Sections below are written for the people who use the app, not for its maintainers:
say what changed for them and what it means, in plain language. The repository
guardrail enforces a shape budget on the **top versioned section only** — at most
2,000 words and no single bullet over 1,200 characters — and prints an advisory,
non-blocking note when implementation detail (code filenames, repo paths, loader
ids, dunder attributes) leaks in.

### This file is a release log, not a history

It carries **the most recent 5 released versions plus `[Unreleased]`**, and nothing older. Sections evicted by that clamp move to [`CHANGELOG-ARCHIVE.md`](CHANGELOG-ARCHIVE.md); the archive stays empty until a later bump evicts the oldest section.

Older history is **not lost — `git log` is the source of truth** for it. Clamping
this file exists because a 153-section changelog had become a version ledger nobody
read, and because keeping it current meant restating past entries every time the
version moved. A change is described once, in the release that actually shipped it.

Five rules the guardrail enforces so this cannot quietly regress:

- **At most 5 versioned sections**, plus `[Unreleased]`.
- **The oldest section is archived, not deleted.** When a bump pushes the file past
  five sections, the evicted section moves to [`CHANGELOG-ARCHIVE.md`](CHANGELOG-ARCHIVE.md)
  instead of disappearing, so the clamp keeps the text and still leaves the file short.
- **No bullet appears in two sections.** A change is claimed by exactly one release,
  so a release can never claim to have fixed something an earlier one already fixed.
- **A versioned section that never shipped may not queue below the last tagged release.**
  One or two versions are allowed to wait untagged above the newest tag -- the in-flight
  version between a bump and its release, and the release that just shipped, because
  Baluffo publishes by version string (the GHCR image tag comes from the app-version
  declaration, not from a git tag), so a real release can exist with no git tag at all. But an older
  section whose version was skipped and then superseded by a release that did get tagged
  describes a release nobody can install, and the notes generated for the next tag would
  leave its changes unread. Roll those changes into the section being released, or delete
  that section: `git log` keeps the history. The cross-channel checkpoint in
  [`RELEASE.md`](RELEASE.md) is the decision this rule refuses to let go unmade.
- **`[Unreleased]` sits above the versioned sections.** In-progress changes accumulate at
  the top of the file, directly above the section a release rolls up, so a reader meets
  them in the order they happened.

---

## [Unreleased]

## [0.3.110] - 2026-12-22

### Action Center source outcomes

- "Source outcomes need review" card gate: the Action Center card now opens only when hard failed sources are at least 3% of the run's sources, rounded up, and the last successful fetch is within 12 hours. A run with 1,000 sources needs 30 hard failed sources; 29 opens nothing. A run with 1,180 sources needs 36; 35 opens nothing.
- Non-hard outcomes stay as details: zero jobs kept, skipped or excluded, zero-kept sources to review, browser fallback and empty page counts stay as detail lines under the card and never open it.
- Active fetch keeps the last result: while a fetch is running, the card keeps showing the last completed fetch result. The fetch KPI summary carries the last completed run's source outcomes and browser fallback demand while a fetch is active; run-level browser health, environment-blocked flags and queue counts stay tied to the live run. A new private fetch snapshot file beside the other fetch report files keeps that last completed summary, and a failed or canceled fetch does not erase it.
- Clearer fallback wording: when the card opens from a ratio-only fetch summary with no outcome breakdown, its line now reads "3% or more of sources had fetch errors." instead of a rounded percentage, matching the inclusive 3% gate.
- Unchanged: the pipeline fetch warning still uses the same 3% hard-error rule and is separate from the Action Center gate. The card's buttons, four-hour dismiss, line order and other copy stay the same.

### Notes

- No public feed, saved-job, note or synced-row data format changed. The new private fetch snapshot file is stored beside the other fetch report files and is not served publicly. No new screens, Operations rows or user-facing fields are added. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.

## [0.3.109] - 2026-12-22

### Admin runs and sweep status

- Active sweep in Admin: while an availability sweep runs, Admin shows it in Current Runs directly under its pipeline row. The sweep row shows planned, checked, closed and left counts, plus the current check rate and an estimated time left. The ETA is shown only while the sweep is active, and the sweep activity row now records its pipeline parent so it can be placed under the right pipeline.
- Status route returns the sweep: a status request for a sweep id now returns HTTP 200 with the sweep run id, state (`in_progress`, `completed` or the stopped state), active flag, planned, checked, closed and left counts, stop reason, pipeline run id, mode and timestamps. While the sweep runs it reports live check counts. Before this fix the same request returned 404.
- Sweep row in History: `/ops/history` now includes the active sweep row with `active: true`, its parent pipeline run id and its progress counts. The active row is merged with recent run history without duplicates, so the sweep appears once while it runs and once after it finishes.
- Wider Type column: the Admin Runs/History Type column is wide enough to show the full "Availability sweep" label without ellipsis, and the table's minimum width was raised to match. No other new screens, Runs/Operations rows or user-facing fields were added.
- One sweep child per pipeline: when task state and active history both describe the same sweep, pipeline child rows now dedupe by task type and run id. The pipeline lists the sweep child once instead of twice.
- Local live-shape rehearsal: on a 120-row isolated data folder with the real sweep, lifecycle, feed and history, a status request returned 200. During the run the status route and Admin row showed `state: in_progress`, `status: running`, `plannedCount: 120`, `checkedCount: 8`, `closedCount: 1`, `leftCount: 112`, and rendered progress `Checking job availability (7%) | planned 120 | checked 8 | closed 1 | left 112 | ETA ~10s left at 727/min`. The Pipeline row rendered directly above the Availability sweep row. After finish the state was `completed` / `succeeded` with 120 checked, 1 closed, 0 left, and History held one sweep row.

### Notes

- No data format changed for public feeds, saved jobs, notes or synced rows. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.

## [0.3.108] - 2026-12-22

### Non-game cleanup

- Shared non-game rule: one rule now decides which job rows are clearly non-game, doubtful, or game-dev at risk. Source filters and the old-row cleanup use the same rule. It reads the job title, company, job link, source and sector, and uses look-alike guards so names like Rebellion, Motive, Caesars, Unity and Condé Nast do not match by accident.
- Every source filtered: Google Sheets rows, including the `google_sheets` sources, now go through the same game filter as every other source, so sheet rows with no game signal are dropped and rows whose sheet sector is Game stay. All parser paths also give the filter the job link, source and sector when they are available.
- Cleanup after publish and at sweep end: after a pipeline publish (after availability projection and before the sweep starts) and at the end of the availability sweep, the app runs a dry run first and writes the counts to the log, then removes clearly non-game rows from the published feed and SQLite together in one step. Doubtful rows and game-dev at-risk rows always stay. A failed apply rolls back and reports the leftover rows, and the next publish or sweep retries them. There is no row cap and no host command. The dry run writes no feed rows, and no new screens, Operations rows or user-facing fields are added.
- Local live-shape rehearsal: on 30,196 rows from the v2 dry-run shape, the dry run found 22,802 clearly non-game rows, 3,529 doubtful rows and 3,865 game-dev at-risk rows. Apply removed 22,802 rows, kept 7,394 rows and left 0 leftovers. A second pass removed 0 rows, SQLite and the JSON feed matched at 7,394 rows, and all 901 `sector=Game` rows stayed. The first live cleanup should report about 22,802 rows removed and 0 leftovers. This has not yet been measured on the host.

### Notes

- No data format changed for public feeds, saved jobs, notes or synced rows. No new screens, Operations rows or user-facing fields are added. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.

## [0.3.107] - 2026-12-22

### Availability sweep

- Validator reuse and timings: the availability validator now reuses one HTTP client across checks instead of creating a new client for each request, resolves DNS once per redirect hop, and records time spent in each check stage plus timeout and error counts in the sweep log. The 1-second per-host pacing, 12-second timeout, redirect, security and response-size limits stay unchanged.
- Earlier feed commits: the sweep now commits the first confirmed closed row immediately and keeps in-flight checks running. On the first batch, if no closure occurs, it commits after 250 checked rows. Later closure commits wait for 250 ready rows or 120 seconds since the last commit, with at least 30 seconds between commits, and bulk commits stay at 4,000 rows. The end of the pool still flushes remaining rows, and each commit updates the feed with one rewrite. A one-read target map resolves standard and saved custom rows together, and feed export reuses rows already read.
- Measured adaptive concurrency: when no worker count is set, the sweep starts at 4 workers and checks a 60-second window after at least 20 checks. It adds 2 workers while checks per second rise by at least 10% and four health gates pass: admin route p95 at most 1 second across the four polled routes, zero new accept stalls, timeout and error rate rise at most 2 points, and CPU below 70% of one core. A failed step drops back one step and freezes the ceiling with the reason recorded (`adminHealth`, `timeoutRate`, `cpu` or `throughputPlateau`). An explicit worker count stays fixed. The pool ceiling is 16, and reaching it is not a failure.
- Failed checks leave evidence: if preparing a row or running a check fails, the sweep now writes an explicit `check_failed` result and checkpoint instead of silently marking the row done. An unresolved row scope skips the lifecycle write.
- Real sample projection: on a 200-URL read-only sample from published job links (one URL per host, not a full-host run), 4, 8, 12 and 16 workers gave 3.555, 4.464, 4.801 and 5.057 checks per second, projecting 3.12, 2.49, 2.31 and 2.19 hours for a 39,943-row pool.
- Local live-shape rehearsal: on 39,943 rows with 4,026 known-dead rows first and replayed network waits at 0.02 scale, the old code took 311.97 s and the new code 270.16 s (1.15x). Both checked 39,943 rows, closed 4,026 and left 0. Live rows stayed intact (35,917), closed rows were absent from JSON and SQLite, and the new code made 11 feed rewrites across 11 commits (old code: 10). The controller stepped 4 to 6 workers, then dropped to 4 and froze on `throughputPlateau`. At unscaled waits, the first closure committed in 4.45 s after 1 check, and the closed row was gone from JSON and SQLite (39,942 rows each). Every-second polling recorded zero accept stalls, zero SQLite busy delta, zero browser-fallback demand, and admin route p95 at most 576 ms. The 1-second per-host pacing stays; measured pace wait was 2.6 s on the sample and 0.2 s in the rehearsal (0.93% shared-host rows), so pacing was not the main limit.
- Documentation: DATA_CONTRACT.md and admin-bridge-api.md now record the commit rule, target map, rolling rate definition, health gates, frozen ceiling, `check_failed` evidence and the measured sample and rehearsal numbers.

### Notes

- The sweep still runs after pipeline publish. No new screens, Operations rows or user-facing fields are added. No data format changes for public feeds, saved jobs, notes or synced rows. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.

## [0.3.106] - 2026-12-21

### Availability sweep

- Whole-pool sweep without fixed caps: an availability sweep now plans and checks its entire eligible pool in priority order, with rows that already have a 404/410 checkpoint first, then saved and oldest-first rotation. The fixed limits are gone: the 1,000-check total cap, the 25-checks-per-domain cap, the 20,000-entry checkpoint cap and the 500-entry shadow-result cap. Rows are no longer deferred behind a cap.
- Resumable sweep progress: a new private progress file, `jobs-availability-sweep-progress.json`, records the planned pool, the rows already checked, the rows still pending, the planned, checked, closed and left counts, and the reason work stopped. Progress is saved before checks start and after every committed batch. If a sweep stops for a pipeline finalize, app shutdown, an apply failure or a sweep failure, the next pipeline publication or bridge startup resumes the pending rows instead of starting over or dropping rows. A completed sweep is not repeated.
- Honest sweep counts and stop reasons: the existing Operations row and the sweep logs now show planned, checked, closed and left counts. Left is 0 for a completed sweep; otherwise it reports the exact rows left and the stop reason: `finalize_pending`, `shutdown`, `apply_failed` or `sweep_failed`. While a long batch runs, the Operations row refreshes its in-flight counts every 30 seconds; the saved progress still advances only when a batch commits. A validator error now records a failed-check result instead of silently counting the row as checked.
- Kept sweep limits: every remaining limit protects a measured resource or safety bound, not the amount of work. Per check: a 12.0-second request timeout, a 1.0-second minimum between checks of the same host, 4 redirect hops (clamp 8), a 500,000-byte response body cap that matches the page parser, and 1 browser fallback per validator. Sweep concurrency defaults to 4 workers (clamp 1-8), and every planned row still runs in the same sweep.
- Measured sweep bounds: results apply in batches of 4,000 checks per commit, which is transaction and resume granularity, not a work cap. On a 40,000-row local rehearsal with stubbed network, 500-row batches reached 16,022 checked in 280 seconds across 32 commits, while 4,000-row batches finished all 40,000 in 145.0 seconds across 10 commits. The 30-second Operations heartbeat keeps a long batch (about 17 minutes at the worst-case 4 checks per second) below the 10-minute stalled threshold and the 1-hour reaper lease. Shutdown waits up to 15 seconds (one 12-second request timeout plus margin) for in-flight checks and the final progress write; if that runs out, the last saved progress resumes on the next start.

### Notes

- No data format changed for public feeds, saved jobs, notes or synced rows. The new private progress file is stored beside the other availability files and is not served publicly. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.
