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

## [0.3.105] - 2026-12-21

### Availability sweep

- Known 404/410 rows are rechecked first: the availability sweep now checks rows that already have a 404/410 checkpoint before unchecked rows, including saved custom URLs with a definitive checkpoint. Dead rows no longer wait behind every unchecked row.
- A 404 or 410 after a redirect counts as closed: when a job URL redirects to another page that answers 404 or 410, the row now counts as definitively closed instead of staying unverified. Other redirect results still never close a row.
- Faster sweep that keeps up: the sweep runs availability checks in parallel and saves their results, checkpoints and feed changes in one step per sweep instead of rewriting the feed for each check. Per-domain pacing no longer blocks other domains while one waits, so the sweep finishes fast enough to keep up with the feed.

### Action Center

- "Source outcomes need review" warning: the warning now shows a short lead line, then one plain fact per line in groups: hard errors, zero jobs kept, skipped or excluded, other zero-kept sources that need review, and browser fallback. The counts, the Review / Retry failed / Dismiss buttons and the four-hour dismiss stay the same, and the lines stay readable on a phone.
- Hard-error warning at 3 percent: the Action Center warning and the pipeline fetch warning now fire when hard failed sources reach 3 percent of the sources in the last fetch, rounded up (36 of 1,180). One isolated hard error no longer triggers either warning.

### Notes

- No data format changed for feeds, saved jobs, notes or synced rows. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.

## [0.3.104] - 2026-12-20

### Fixed

- Container availability enforcement: the runtime image now sets `BALUFFO_AVAILABILITY_DIRECT_ENFORCE=1` by default (`40baa0ed`), so the first availability sweep runs with `sweepCoverage.mode = enforced` and closes dead rows instead of leaving them published. The container lost enforcement on 2026-11-01 in `a6adb2cd`, which dropped the `web.environment` block while restoring the store manifest. 4,029 published rows currently have a definitive 404/410. The local and test shadow defaults stay unchanged, and there is no UI change and no new Runs row.
- Validation: two new tests cover the Dockerfile default flowing through container availability wiring and a published JSON+SQLite feed row closing on a definitive 404/410 under enforcement. The test LOC baseline was updated for the new tests, and a local run from source closed a real 404 row and removed it from JSON and SQLite.

### Notes

- No data format changed: feeds, saved jobs, notes and synced rows read and write the same as in 0.3.103. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.

## [0.3.103] - 2026-12-20

### Fixed

- Startup sheet cleanup: rows whose URL fields already hold the verified target URL no longer fail verification with a false "pages still carries the old URL" error. Cleanup ignores the target when it builds the old-URL set for every URL fix and row shape, so it can clean the sheet metadata, verify clean, and keep both target rows with their new URL. Genuine old URLs still fail verification.

### Release process and docs

- Local rehearsal before release: release rules and testing guidance now require unit tests for every change and a real local run from source in an isolated data folder for pipeline, fetch, startup cleanup, finalize, and UI changes before release. The Umbrel host is used only for checks after release. The testing guide adds exact local rehearsal commands for the web app, pipeline, fetch, and startup/sheet cleanup, with output checks and pass criteria.
- Guidance updates: AI guidance now treats focused checks as the first step before local rehearsal, uses one logical change per commit, and keeps small locally tested releases. Local setup, contribution, README, PR template, Copilot instructions, docs index, and triage skills now match the local rehearsal and post-release Umbrel rules.
- Container build guard: `.state` handoff notes are now classified as non-shipped and excluded from container build path filters, so state-only commits do not trigger a container rebuild or fail the published-version gate. A regression test covers the classification and path parity.
- Release records: recorded the 0.3.102 release verification and the state-push follow-up, including the green checks after the guardrail update.

### Notes

- No data format changed for feeds, saved jobs, notes, or synced rows. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.
