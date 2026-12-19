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

### Added

- Backup recovery: automatic backups now keep only the latest one, show its kept time and age with a 48-hour warning in Admin and `/ops/health`, stream the kept archive to the device, and accept an uploaded backup on a fresh install after previewing version, date, files and row counts and confirming the restore.

### Changed

- Admin token removal: `POST /registry/sheet-cleanup` and `POST /ops/backups/restore` no longer require `BALUFFO_ADMIN_TOKEN`; their other safeguards stay in place, and the variable is removed from docs, compose files, env examples and tests.
- Saved Jobs backups: automatic runtime backups and Saved Jobs export/import bundles include attachment files and `attachments.json` by default. Imports preview and confirm what will change and save a timestamped pre-import copy of saved jobs and attachments first, keeping the last 5 copies per profile and showing them in Saved Jobs → Utilities.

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

## [0.3.096] - 2026-12-18

### Changed

- Registry and Admin: each logical registry operation now shares one read and save cache instead of loading the same registry several times. Slow reads and reconciliation retries run outside the registry write lock, so concurrent operations no longer wait on each other; saved rows and conflict decisions stay the same. This speeds up Admin registry actions, discovery updates, startup seed checks, automatic sheet cleanup, retirement checks and sync summaries.
- Tests: provider test data now includes partial family failure details so partial-family diagnostics stay covered, and the packaged runtime-pins smoke now uses a job-detail URL for its sample job so the zero-entry loader check accepts it.

### Fixed

- Jobs: most loaders now report an error instead of success when they process zero entries. Static sources with no jobs and no confirmed-empty result, crawler runs with no jobs, and real content adapters that return no entries now fail clearly, so an empty or broken source is not shown as healthy.
- Jobs: social feeds and custom script loaders keep their existing exemption from the zero-entry failure rule because they filter their own rows or keep the old contract. Other content adapters still fail when they process no entries.
- Jobs: dead listing pages always report an error. Plugin, generic and shared static flows set the same error status and message, and the registry and health views show the same broken reason instead of a dead page looking successful or healthy somewhere.
- Jobs: stale success, healthy and last-fetch-kept-jobs fields on a dead listing are now replaced in every view. Reports, registry rows and health rows use one normalizer, so a dead listing shows error, broken and dead listing page consistently.
- Jobs: dead listing rows with an old last kept count now use the current kept count to decide the page is empty. Health, registry and state views all show the dead-listing error and zero kept count, even when an old count remains on the row.
- Jobs: task updates now copy the task and run state while holding the task lock, then release that lock before writing task files. Slow disk writes no longer hold up the rest of the pipeline, and concurrent writes stay ordered.
- Workable: boards that answer with HTTP 429 Too Many Requests now get a per-board cooldown and are skipped on the next run while other boards in the same family keep running. Diagnostics show a partial family status when some boards fail or cool down, while the family can still finish with jobs from healthy boards and the failed boards stay visible.
- Workable: the cooldown skip reason is now the same for "Too Many Requests" and "HTTP 429" error messages, and the reason is saved with source state so it survives a restart. Operators see the same explanation before and after a reload.
- Static sources: browser fallback now follows one policy. The 403 fallback stays, sources in cooldown are skipped, and the browser never starts for DNS errors, TLS certificate errors, HTTP 5xx responses or JSON API URLs. A single 403 or 429 failure can no longer retire a source by itself.
- Static sources: browser fallback now uses the configured cooldown duration instead of a fixed default, and a multi-page source run allows only one browser fallback. Later pages in the same run skip the browser with a clear reason.
- Static sources: the one-browser-attempt rule for a source run now also covers the rendered page-data capture path and uses one common check across all fallback paths. After any path uses the browser, later pages and paths in that run skip it.
- Sources: HTTP 5xx detection now uses one shared check for browser fallback, retirement decisions and failure classification. Common real messages such as "Request failed with 500", "HTTPError: 502" and "upstream returned 503" are recognized as server failures, so they do not start the browser or receive the wrong failure class.
- Sources: the shared HTTP 5xx check also recognizes more response shapes, including "HTTP response 500", "upstream: 503" and "Error 500", so these errors are handled the same way by fallback, retirement and failure classification.
- Sources: static plugins that return real jobs no longer fail when they omit plugin metadata. A plugin with jobs reports success; a plugin with no jobs still reports an error.
- Sources: astragon's duplicate apex listing is retired in favor of its canonical www row, and Critical Reflex moves from its generic static page to its BambooHR board. The default registry and a one-time startup migration apply this change; the migration backs up state first, verifies the read-back, restores on failure, refuses corrupt or conflicting storage, records tombstones and a completion marker, and is a no-op after it succeeds.
- Registry migration: the astragon and Critical Reflex startup fix now runs through the same shared migration engine as the Riot Games and 11 Bit Studios cutover. Backup, read-back verification, restore on failure, tombstones, markers and repeated-run safety now use one code path.

### Notes

- No data format changed: feeds, saved jobs, notes and synced rows read and write the same as in 0.3.095. The registry data fix runs once at startup for existing JSON registries and is skipped after it succeeds. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.
