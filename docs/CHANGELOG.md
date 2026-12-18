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

## [0.3.095] - 2026-12-18

### Added

- Operations: each completed Jobs pipeline or standalone jobs fetch now runs a data-quality check on the published jobs feed. It counts non-job titles, junk locations, hostname company names, duplicate rows, blank countries, Unknown countries, and empty location summaries, with counts, percentages and up to three examples for each issue. The check records one row in Operations History, and the latest result is available as `dataQuality` in the health payloads. A feed with no issues is clean; issues below the bad limits finish with warnings; a severe issue at or above 5% of rows, or a metadata issue at or above 25% of rows, marks the check bad; a failed or timed-out check is recorded as failed.

### Fixed

- Sources: Riot Games now uses its canonical Greenhouse board and 11 Bit Studios uses its canonical Recruitee board in the default registry. The legacy static career-page rows for both studios are retired and recorded with a pointer to the replacement board. Existing JSON registries receive the change once at startup through a backup-first migration that verifies the read-back, restores on failure, refuses corrupt or conflicting storage, records a completion marker, and leaves later manual edits alone. No host command is needed.
- Jobs: the automatic startup sheet cleanup now loads and plans the registry once, shares metadata reads between active and pending rows, saves only changed sheet fields, and checks its deadline during planning. A save whose read-back check finishes after the deadline is kept instead of restored, and its Operations timeout row is corrected to show the completed result. A registry with 317 sheet-tagged rows now finishes inside the 15 second limit. Regression tests cover that slow path and a failed metadata write that keeps the old state.

### Notes

- No data format changed: feeds, saved jobs, notes and synced rows read and write the same as in 0.3.094. On the first start after the update, the one-time source registry migration runs before sheet cleanup; the first completed pipeline or fetch run writes the new data-quality sidecar. Health payloads gain the optional `dataQuality` field. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.

## [0.3.094] - 2026-12-18

### Fixed

- Jobs: the automatic startup sheet cleanup now finishes inside its 15 second limit on a large registry with about 4,000 rows and 461 sheet-tagged rows. It prepares the matching lookup once, copies only changed rows, and applies the result under one write lock. It still backs up first, checks the read-back, restores the backup on failure, writes nothing on a no-op, and records one Operations Activity row when rows change.
- Admin: a failed or timed-out automatic sheet cleanup now records one failed Operations Activity row, so the failure is visible in Operations. If the deadline passes after the save or the read-back check, the backup is restored.
- Jobs: the remaining junk feed rows are rejected at parse, cleanup, duplicate-check and page-gating time. This covers cookie and legal rows, talent-community and apply or navigation links, news and menu titles, non-English menu text, and raw web addresses. Real jobs survive, including titles that contain "API", job links under section paths, and German Personio, Valve and CyberAgent listings.
- Jobs: location values that contain page or site text, summaries, navigation, or invalid short country codes are blanked during parsing and final cleanup instead of being kept as a city or location.
- Jobs: Game Jobs rows recover the studio name from the job description or fall back to "Unknown" when the company label is only a generic studio description, such as "Mobile Games Studio", "AAA Studio" or "Unannounced Game".

### Changed

- Release checks: ordinary fix commits on a released version no longer need a version bump. The version number and changelog change only in the release commit. The version check still protects an already-bumped version that has not been tagged yet.
- Tests: added regression tests for live-sized startup cleanup, cleanup failure and timeout visibility, backup restore after a late timeout, junk title and link rejection, location cleanup, Game Jobs studio recovery, existing live bad rows, and the version gate rule.

### Notes

- No data format changed: feeds, saved jobs, notes and synced rows read and write the same as in 0.3.093. Once this build is running, the next app start runs the startup sheet cleanup by itself, and the next normal refresh clears the remaining junk rows, locations and studio labels. No host command is needed. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.

## [0.3.093] - 2026-12-17

### Fixed

- Jobs: BambooHR boards that redirect to BambooHR's own marketing site no longer add non-job rows. The parser accepts only real job links on customer boards, rejects BambooHR's own site, and ignores navigation, signup, login and marketing pages. A malformed BambooHR API response now reports an error instead of an empty board.
- Jobs: BambooHR API rows now read the alternate location fields, turn the location type into Onsite, Remote or Hybrid, fill the work type, and use the board's site name instead of its hostname as the company.
- Jobs: the Game Jobs board now reads its full RSS feed instead of only the three homepage cards. It parses the title, company, location and contract type, recovers the company from the description when needed, keeps game art roles, and marks a failed feed read as an error so a short outage cannot remove existing rows.
- Jobs: company names that are only an applicant-tracking hostname, such as a studio's BambooHR address, are repaired to a readable studio name. Duplicate rows now prefer the readable company name.
- Jobs: a cleanup pass at the end of each refresh drops known non-job rows from BambooHR marketing pages and Game Jobs navigation or tagline cards, and repairs hostname company names. The availability pass marks existing non-job rows unavailable, so a normal refresh clears them without a host command.
- Jobs: the static noise filter now rejects these non-job provider rows before they reach the feed.

### Changed

- Tests: added regression tests for non-job row cleanup, hostname company repair, BambooHR link and API parsing, the Game Jobs RSS feed, and the finalize cleanup pass.

### Notes

- No data format changed: feeds, saved jobs, notes and synced rows read and write the same as in 0.3.092. Existing bad rows clear on the next normal refresh after the update; no host command is needed. The page count near 8,965 is the feed size divided by four rows per page, not a separate source of 8,965 jobs. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.

## [0.3.092] - 2026-12-17

### Fixed

- Sources: active static sources that duplicate a provider board now retire after repeated failures even when their quarantine has expired. Retired sources also keep their retirement reason when a later zero-job check hides them again.
- Sources: Workable boards are fetched one at a time with a short gap, and the app waits when Workable asks it to retry. A run now reports how many boards failed and how many hit the rate limit instead of calling the whole provider clean.
- Sources: browser fallback starts and launches have time limits, so a hung browser start no longer blocks a fetch run, and a failed start releases its driver lock.
- Sources: static scrapes with retries now get enough child-process time for every attempt instead of being cut off after the first pass.
- Google Sheets: when one Google CSV address refuses access, the app tries the other public Google CSV addresses before giving up. The Jobs page fallback also tries the alternate address and reads headings such as Studio and Job Title.
- Discovery: seed sources for 8i, Triotech, High Moon Studios and Halo now use verified career pages, and discovery accepts real two-character tenant names such as `8i`. Seed rows also use the six verified career-page repairs for Offroad Games, Rebellion, MagicLab, ZeniMax Online Studios, AppLovin and Heart Machine.
- Admin: added a sheet cleanup action that reports which source rows would change before anything is written, applies only when the expected active and pending row counts match, backs up the data first, verifies the result, and restores the backup on failure. It removes dead-sheet metadata and outdated sheet labels, applies verified URL fixes, and skips a fix when the target already belongs to an existing or shared board. The offline cleanup tool uses the same locked cleanup core, and the admin route still requires the admin token and stays dry-run by default.
- Admin: the app now runs the same sheet cleanup by itself once at startup when the registry uses JSON storage, with expected counts computed from the live rows instead of a saved snapshot. It does nothing and writes nothing when there are no rows to clean, holds a hard time limit so a failure cannot block startup, and records one Operations Activity entry with the row counts only when rows change. Duplicate URL fixes for Offroad Games, Rebellion and AppLovin are skipped and their URLs stay unchanged; the Robot Squid URL also stays unchanged.

### Changed

- Discovery: the retired game-studio directory sheet is removed. The sheet directory stage now runs only when a sheet ID and tab ID are configured, and seed rows no longer carry Google Sheet links or old sheet labels.
- Discovery: seed rows now use the current curated-seed labels for discovery method and evidence instead of the retired sheet labels.
- Admin and storage: registry summaries now count hidden pending sources from the saved row metadata, so the summary matches the real rows. Missing review-state files are created empty on startup, and existing review-state files are left untouched.
- Tests: the retirement regression test now checks the 557 static failure rows directly, so the suite passes on machines without Playwright installed.

### Notes

- No data format changed: feeds, saved jobs, notes and synced rows read and write the same as in 0.3.091. The startup sheet cleanup runs once when the registry uses JSON storage, stores a backup beside the registry data only when rows change, and leaves a no-op untouched; the admin sheet cleanup action remains optional and dry-run by default. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.
