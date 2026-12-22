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

## [0.3.111] - 2026-12-22

### Jobs page

- Ten jobs per page: the Jobs list now shows 10 jobs on every page on every screen size. Before, tall filter controls could shrink the page to as few as four rows.
- Empty chips hidden: a job row no longer shows an empty "Unknown" contract chip or type chip. The row keeps its cells and stored values. A company labelled "Unknown" or "Unknown company" now shows a blank company instead of placeholder text.
- Remote jobs: a remote-only job with no city or country now shows "Remote" as its location. Remote jobs that have a city or country keep them.

### Locations and countries

- Workday locations: Workday location slugs now split into city and country, for example Singapore, Palo Alto and Tokyo. Country-and-city forms, multi-word slugs and slugs with several hyphens are parsed, and a listing that only gives a location count uses the location in its link.
- City names that match countries: a city whose name matches a country, such as Singapore, stays a city. A city with an explicit country keeps its city name.
- City and state countries: a city followed by a state code resolves to the right country. "Jackson, MS" resolves to United States, while a lone "MS" stays Montserrat and a lone "NA" stays NA. "British Columbia, CA" keeps Canada instead of resolving to the United States.
- Standard country codes: countries are stored as standard two-letter codes and shown as names; a blank country stays blank. Country names and aliases from the country list resolve to their codes. Saved Jobs keep their existing country labels.

### Job text cleanup

- Company names: company names drop the trailing "_Careers" suffix, so "Tencent_Careers" shows as "Tencent". Curated board names stay unchanged.
- Title slashes: one-sided spaces around a slash in a job title are balanced, so "Artist/ 3D" becomes "Artist / 3D". Compact titles such as "C++/C#" stay compact, and titles with even spacing stay unchanged.
- Location slug guard: location slug parsing now skips URL fragments and very long slugs. Slug parsing stops at 80 characters or 8 separators; at the limit the raw location text is kept unchanged. Two pipeline runs stalled in this path before the guard: 114 of 1,693 sources after 10 minutes, then 51 of 1,693 after 5 minutes.

### Notes

- No new screens, routes or user-facing fields were added. Public feed, saved-job, note and synced-row shapes are unchanged; some location, country, company and title values are cleaner as described above. Browser checks ran on a local 9,782-row feed, not the live host, and the Umbrel host and container were not touched. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.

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
