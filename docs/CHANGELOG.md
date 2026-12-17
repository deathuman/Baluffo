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

## [0.3.091] - 2026-12-16

### Changed

- Sources: the app now retires stuck static sources by itself at the start of every fetch run, before it fetches anything. An active static source retires when it has failed at least 7 times in a row and its quarantine has been open for at least 24 hours. This is the same retirement rule as 0.3.090, now applied automatically, so the one-time manual retirement step from the 0.3.090 notes is no longer needed. A retired source moves to hidden pending with its failure evidence, a normal approve restores it, and discovery cannot add it back in the same run.
- Fetch report: a run now reports the sources it retires, with counts and source IDs in the report summary, the summary file, the command-line output and failed-run reports. A failed run keeps the retirements that happened at startup visible instead of hiding them. The existing retirement command still works and uses the same rule as the app.

### Notes

- No data format changed: feeds, saved jobs, notes and synced rows read and write the same as in 0.3.090. The fetch report adds optional retirement count and source ID fields for sources retired at startup, and retired rows use the existing hidden pending bucket. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.

## [0.3.090] - 2026-12-15

### Added

- One-time retirement tool: a checked command retires the active sources that are already stuck at seven or more consecutive failures. It prints the plan first, requires the expected count before writing, backs up the state and registry files, and reads the result back. Use it only for the existing stuck rows; new failures use the automatic retirement rule.

### Changed

- Admin: on phone-width screens (520px and narrower), Operations History run rows show as stacked cards. Each value has its own label (Type, Status, Duration, Progress / Summary, Failed, Finished, Actions), rows grow to fit their text, and older-run rows no longer shrink inside the scrolling list. Before, the squeezed five-column layout with a fixed row height clipped or blanked values, especially with larger text.
- Sources: a source that keeps failing after a long quarantine now leaves the active pool. The rule is general: the effective quarantine must be at least 24 hours and the source must fail once more than its failure threshold. Static sources use six failures and seven days, so they retire at seven consecutive failures; the default provider rule stays at three failures and three hours and never retires. A retired source moves to hidden pending with its reason and failure evidence, and a normal approve restores it. Discovery cannot silently re-add it in the same run.
- Fetch report: a fetch run now reports real source coverage next to the existing totals. The active registry rows reconcile to fetched ok + failed + skipped by policy + pre-filtered, with skip reasons grouped and per-adapter counts included. Provider detail rows now keep their source identity, so rows fetched inside a provider family and provider-derived static rows count in the right bucket. Existing report fields and the Admin screens stay compatible.

### Fixed

- Pipeline: a static source skipped by the 12-hour empty-result window no longer has its next eligible check pushed forward by that skip. The window now expires on schedule, so a source that looked empty is checked again at the right time instead of waiting through repeated skip extensions. The 12-hour rule stays because the live run saved about 17.7 minutes of source fetch time while only 19 of 1,109 refetched empty rows regained jobs.

### Notes

- No data format changed: feeds, saved jobs, notes and synced rows read and write the same as in 0.3.089. The fetch report adds optional coverage and retirement fields, and retired rows use the existing hidden pending bucket. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.

## [0.3.089] - 2026-12-15

### Changed

- Discovery: a finished run's report counts now follow the live registry view on every step that can move the split. The stored report is refreshed after discovery ends, after the fetch stage, and after the safe conflict automation, so it matches the app summary instead of keeping an older active and pending tally.
- Discovery: Admin live progress and the terminal report check read only the head of the discovery report instead of loading the whole file, and the full report download reuses a cached response for an unchanged report. Report files also put progress, outputs and failure details before the long candidate list, so a bounded read keeps them even when the report is large.
- Discovery: terminal cleanup skips full report work when the counts already match the registry or the run is still active. Report history cleanup no longer opens every stored file to find duplicates, so large histories stay quick to prune.
- Discovery: the jobs pipeline stops with a clear failure when discovery auto-approval or registry finalization fails. Before, it could wait out the ten-minute timeout before reporting the failure.
- Registry: the sources table cursor from a compact page response now uses the bucket-prefixed form the route expects, so the next page loads correctly. Discovery completion, pending restage and pending update now start the automatic registry sync push.
- Sync: a manual sync pull or push is refused while the jobs pipeline is running, with a clear message. The pipeline's own sync push is still allowed.
- Container: the container pipeline status now reports stalled and quiet child status, the same as the desktop bridge, so Admin shows the same warning in both deployments.
- Release checks: quarantine and date parsing helpers accept an optional current time, so their tests run against a fixed time. Normal calls still read the real clock as before.

### Fixed

- Pipeline: a source whose last fetch failed is no longer skipped as fresh by the incremental cache. It stays on the retry, circuit-breaker and quarantine path, so a failed board is not hidden as an empty source.
- Pipeline: a Scrapy group whose child boards all failed now marks the group as an error and retries it on the next run, instead of reporting an empty success and skipping it.
- Pipeline: if recording the pipeline finish fails, the active run and abort state are still cleared, so the next run is not blocked behind a stuck pipeline.
- Pipeline: a finished fetch report stamps its completion time after the lifecycle outputs and matches the task state, source policy and health baseline. The fetch source state is written before the terminal report, and the report is published before history backups, so readers never act on stale or half-finished evidence.
- Lifecycle: a running fetch or discovery row whose report has already finished is closed from that report as succeeded or failed, not marked orphaned. A child row of a live pipeline also stays with its parent until the parent closes it.
- Jobs: posted dates are filled in for more providers. GameJobs and Workday relative times such as "2 hours ago" become real dates; Google Sheets reads Added, Date Added, Date Posted and Published columns; Breezy reads published dates from its JSON feed; Pinpoint uses its published, posted or opened date instead of the deadline; and dates with a "UTC" suffix or a day-first form now parse correctly.
- Jobs: the lightweight feed keeps the fetched and first-seen timestamps, so freshness information is not dropped from the light feed.

### Notes

- No data format changed: feeds, saved jobs, notes and synced rows read and write the same as in 0.3.088. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.
