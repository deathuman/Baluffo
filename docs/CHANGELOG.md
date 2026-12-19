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

## [0.3.101] - 2026-12-19

### Data quality and locations

- Data quality check timeout and partial results: the published-feed check now has 120 seconds instead of 30, reports progress while it reads the feed, and returns the counts collected before a timeout as a warning instead of discarding them as a failed check. A live-scale 39,573-row check completes and reports its progress.
- Startup backup metric: when startup work is deferred, the automatic runtime backup now records its real duration and result fields in the startup timing instead of only a queued placeholder.
- Location false positives: the junk-location audit now keeps real cities and company-named places instead of flagging them as noise. It covers multi-word cities and Vietnamese names such as Hà Nội, Hồ Chí Minh, Vũng Tàu and Quảng Ngãi.
- Pipe duplicates and fragments: locations such as "City | City" collapse to one clean place, prose and broken fragments are dropped, and valid rows stay unchanged across repeated runs.
- UK to GB and multi-city rows: "UK" is saved as country code GB everywhere, and multi-city rows keep each valid location instead of being dropped or collapsed.

### Backups and restore

- Admin token removal: sheet cleanup and backup restore no longer require `BALUFFO_ADMIN_TOKEN`. Confirmation, busy refusal, checksum and database checks stay in place, and the token variable and prompt are gone from the Admin UI, docs, compose files and tests.
- One kept automatic backup: automatic runtime backups now keep only the newest copy instead of 7 daily and 4 weekly copies. The Admin backup list marks the kept copy, and a backup being restored is protected from cleanup. Pre-change backups older than 30 days are still removed once they have been applied.
- Restore from a backup file: a fresh install or any Admin session can upload a backup file. The app shows version, creation date, file count, database rows, saved jobs and attachments, asks for confirmation, refuses while a task, pipeline, rebuild or reclaim is active, verifies SHA-256 checksums and SQLite integrity, restores app files, database and local user data, and rolls back if the install fails.
- Kept backup download: the kept backup streams as a ZIP download from the Admin Storage panel and `/ops/backups/download`, including from the desktop app, without loading the whole archive into memory.
- Backup age warning: `/ops/health`, `/ops/health?view=ready` and Admin Storage show when the backup was made, its age and a warning after 48 hours, plus a warning when no automatic backup exists.

### Saved Jobs

- Attachments in backups and exports: automatic runtime backups and Saved Jobs export/import bundles include attachment files and attachment records by default. The desktop export route now defaults to including files.
- Pre-import copies and confirmation: before importing a Saved Jobs backup, the app shows what is in the file and what will change and asks for confirmation. It first saves a timestamped copy of current saved jobs, attachments and activity, keeps the last 5 copies per profile, lists them in Saved Jobs → Utilities, and cancels the import if the copy cannot be saved.

### Source reporting and retirement

- Honest zero and 304 rows: a source whose detail status is ok or excluded, or that returns 304 not modified, no longer becomes an error. On the 2,013-row live report, hard errors fall from 1,467 to 601, with 432 zero-jobs-kept, 521 skipped or excluded and 459 healthy sources.
- Dead listing split: dead listing pages are now reported as `dead_listing_page` instead of being mixed into `no_jobs`. On the live report, 496 dead-listing rows get their own label, and each row keeps its detail result for later checks. A nested site-changed detail result also no longer sends a source to the parser regression queue.
- Chronic zero-kept retirement: static sources that never kept a job and reach 24 consecutive zero-kept runs retire automatically to pending. A zero-kept run no longer resets their failure count. In the live audit 795 of 797 active chronic `no_jobs` rows qualify; the 2 rows that kept jobs before are left on the normal path.
- Browser fallback queue: the queue is built after retirement, so retired rows leave it. The live-sized queue drops from 15 to 8 rows. A fallback failure counts only when the row is an error and its detail is not ok, so counted failures drop from 7 to 4 and the 3 ok rows are no longer called failed.
- Split fetch counts and wording: report summary, source health, `/ops/fetch-kpis`, the pipeline warning and the Action Center now show hard errors, zero-jobs-kept sources and skipped or excluded rows separately. The warning and Action Center no longer say all 1,467 sources failed. Retry is offered only when there is a retryable hard error, and a blocked fallback row with detail ok is not called failed.

### Notes

- No data format changed for feeds, saved jobs, notes or synced rows. Existing automatic backups are reduced to the newest one on the next cleanup, and the Saved Jobs pre-import copies stay local to each profile. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.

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

## [0.3.099] - 2026-12-19

### Added

- Automatic daily backups: the app now backs up its runtime data by itself once a day, at startup or after a successful pipeline run. Each backup includes the app database, registry, runtime state, schedule configuration and local user data, with a hashed manifest and build details. SQLite data is copied through the online backup API and checked before the backup is kept.
- Backup retention: automatic backups keep the newest 7 daily backups and 4 weekly backups, so recent recovery points stay available without filling the disk. Applied pre-change backups older than 30 days are pruned automatically.
- Backup list and restore API: administrators can list automatic backups and restore a verified backup through the bridge API. Restore requires explicit confirmation, refuses while a task, pipeline or storage rebuild or reclaim is active, verifies the manifest SHA-256 checksums and SQLite integrity, and restores both app files and local user data.
- Admin backup controls: the Admin Storage panel now shows available automatic backups with their details and offers a guarded restore action, including clear status while a restore is prepared or refused.

### Changed

- Retirement backups: backups taken before retiring data now use the verified SQLite online backup API instead of copying the database file directly, with an integrity check before the backup is accepted.
- Task history cleanup: terminal task cleanup now runs on every cleanup tick, even when no active row is stale, so finished task rows do not wait for an unrelated stale task before being compacted.

### Fixed

- Orphan task rows: terminal orphan progress rows are now closed, and orphan crash rows are kept for 24 hours so they remain visible for troubleshooting before cleanup. Terminal task history is trimmed to the 240-row cap, and trimmed terminal rows are also removed from the SQLite task history while active rows and event-only rows are kept. This stops orphan progress from staying stuck on screen and prevents task history from growing without limit.

### Notes

- No data format changed for feeds, saved jobs, notes or synced rows. The first automatic backup runs at the next startup or after the next successful pipeline, and existing task history is compacted on the next cleanup tick. Backups are restored only through the guarded admin action with explicit confirmation. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.

## [0.3.098] - 2026-12-19

### Added

- Location lookup: added a shared tracked city-country lookup used by Google Sheets rows and by scraped provider and static rows. It covers common game-industry cities, regions, aliases and country codes, so a city-only row fills a country only when the lookup or the location text justifies it.

### Changed

- Location parsing: cleaned parsing across Google Sheets and provider, static, social and structured source adapters. The parser handles `City, Country`, `City, State, Country`, `City, ST`, hybrid and onsite and remote qualifiers, and rejects company names, careers-page text, site navigation and other non-location text.
- Location rules: US state and Canadian province codes now win over unrelated city-country guesses in a `City, ST` pair (for example Paris, TX; Dublin, OH; Athens, GA; Cambridge, MA; Troy, MI; and Richmond, BC), while explicit country matches such as Delft, NL and Vancouver, CA still resolve to the country.
- Remote rules: a pure Remote value no longer stores "Remote" as a city or country. It leaves city and country blank, sets work type Remote, and uses the summary "Remote". Country-qualified Remote values keep the justified country and show "Remote, US" or a similar summary. Hybrid and onsite values keep their real city.
- Unknown and placeholder cleanup: "Unknown" and "N/A" no longer appear as country values or in summaries, and "Remote" is no longer stored as a city or country. Pure Remote rows keep a "Remote" or country-qualified summary. A blank stays blank, and the cleanup no longer invents a country for an unresolved city.

### Fixed

- Published feed cleanup: finalization now re-cleans location fields for every published row on each run, including rows refreshed during the final commit. The cleanup is idempotent: a second run leaves the same rows unchanged. On a copy of the live snapshot of 39,280 rows, the first run corrected 5,547 rows and a second run corrected none. Unknown countries went from 29 to 0, Remote pseudo-countries from 262 to 0, empty summaries from 3,764 to 2,948, and "Remote, US" summaries rose from 0 to 1,436.
- Adapter location fixes: BambooHR summaries use the normalized country, Teamtailor JSON-LD keeps Delft in the Netherlands, Djinni remote rows stop using "Remote" as a country, static detail pages no longer invent Japan for Tokyo or "Unknown" for missing countries, and social, Google Sheets and static card parsers use the shared location rules.
- Location noise: page text, company and studio names, navigation words and platform words that leaked into cities are removed or blanked more consistently, while valid multi-city values, compound city names and regional names stay intact.
- Regression coverage: added lookup, parser, adapter and finalization tests for the shared lookup contract, state-code collisions, Remote country handling, blank and Unknown rules, and idempotent cleanup of a dirty published snapshot.

### Notes

- No data format changed: feeds, saved jobs, notes and synced rows read and write the same as in 0.3.097. Existing published rows are cleaned automatically on the next run, and later runs keep the cleaned result. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.

## [0.3.097] - 2026-12-19

### Added

- Registry cleanup: a dry-run pending cleanup planner now classifies weak static pages as dead or blocked, empty but healthy, or past-jobs pages that need a fresh card or browser probe. It also reports same-studio multi-page chains and if two rows should merge, and a `--reprobe` option can run the card extractor and browser fallback and save the probe results.
- Registry startup: the automatic pending cleanup now runs at startup on JSON registries without a host command. It retires 45 dead or blocked weak pages, merges 161 duplicate rows from same-studio URL chains, and reduces the pending bucket from about 1,429 rows to about 1,223 rows. It backs up first, verifies the read-back, restores on failure, records tombstones and a completion marker, and is a no-op on later starts.
- Registry startup: the app now re-probes the 41 past-jobs weak static targets by itself after the startup cleanup. It uses the card extractor with browser fallback, probes at most 8 targets per startup within a 10-second budget and a 3-second limit per page, skips rows probed in the last 24 hours, auto-approves a fresh jobs result with no weak signal and no active-provider-host duplicate, retires zero-job or dead or blocked pages, and leaves failed or unclear rows unchanged. Each result, action and reason is recorded in the runtime state file and in Operations startup metrics.

### Changed

- Registry identity: static rows hosted on an applicant-tracking provider site now share the provider board identity of that tenant, so a static careers page and its native provider row count as one board while separate tenants on a shared provider host stay separate.
- Registry cleanup: shared applicant-tracking roots no longer form false same-studio chains, so unrelated studios hosted on the same provider domain are not grouped or merged together.
- Registry approval: fresh-probe auto-approval now requires real jobs, no weak signal and no active provider-host duplicate. Weak gamedevmap rows stay in review, weak evidence stays after a positive probe, and a static pending page on an active provider host stays pending.
- Registry cleanup: merging duplicate pending rows now carries `deferCount` across, so repeated deferral history is not lost. Cleanup classification also handles oversized numeric values in audit rows without failing.
- Registry startup verification: a merge is rejected if the kept canonical row is missing or tombstoned, and the merge count now counts only chains that actually removed a row.
- Registry startup: host duplicate checks apply only to static pending rows against active provider rows. Two static pages on different paths of one host, or two provider tenants on a shared host, are not treated as duplicates.

### Fixed

- Registry: the pending cleanup and its automatic re-probe now handle the audited weak static pages and duplicate chains by themselves at startup, so no manual cleanup command is needed. The first startup probes the oldest pending targets; weak rows that still show a weak signal stay pending, zero-job or dead pages retire, and failed probes stay unchanged and retry after the 24-hour skip window.

### Notes

- No data format changed: feeds, saved jobs, notes and synced rows read and write the same as in 0.3.096. On the first start after the update, the one-time cleanup migration runs once on JSON registries, then the bounded weak-page re-probe continues on later starts. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.
