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

## [0.3.115] - 2026-12-29

### Fetch pages and leftover reporting

- Provider page caps removed: SmartRecruiters, Workday, Dayforce, Phenom, Djinni, GameJobs, 8bitplay, GrackleHQ and Epic Games now read pages to their natural end (reported total, short page, no new rows or no next link) instead of stopping at a fixed page cap. Fetch report source rows now record pages fetched, total reported, collected count, whether pagination stopped early, pages not fetched and remaining count.
- Partial pagination reported honestly: a page walk that fails or stops early in GameJobs, 8bitplay, GrackleHQ or Djinni now marks the source as truncated and counts one unfetched page. Dayforce stalled-offset cuts and the Workday no-total 5,000-posting safety ceiling count one unfetched page too.
- Static detail caps and queued tail: static fetches now report capped detail links, detail pages deferred by the time slice and queued tail work. Detail links cut by a count cap are collected across all listing pages and saved as a tail, then drained oldest-first on later runs ahead of new links. The tail processed each run is counted. The bounded external-host detail fanout and nested detail link guards stay, and the links they prune are counted.
- Leftover totals per source and per run: fetch reports now include a per-source leftover block and a run-wide leftover total with remaining count, cleared this run, estimated runs to clear, oldest waiting age, queued tail remaining, provider remainder, pages not fetched and capped links. A source with no queued tail or known provider remainder falls back to its unfetched pages, so a failed walk is not reported as zero leftover.
- Discovery leftover backlog and oldest waiting age: pattern probe and pending re-probe now publish the oldest waiting time and wait age, plus a summary leftover section with remaining count, cleared this run, estimated runs to clear and oldest age for each queue and combined. Deferred pattern rows count as leftover, so the estimate does not show zero while rows still wait.

### Providers and locations

- FindGameJobs report category pages: the hiring report page now links discipline pages instead of job rows, so the parser follows those category links, reads the job cards and fills locations from the detail page job data. Card location lines are used as a fallback, and a failed category fetch is reported as an error.
- Static source locations: findgamejobs, hrmos, gamejobs.work and Giant Squid listings that publish no location now fill city, country and location summary from their detail pages. Unknown locations stay blank.
- Location validation fixes: Japanese prose and bare role words are no longer accepted as locations, Giant Squid jobs are identified by their Cargo job set, and location cleanup events report per-reason and per-source counts that match the removed rows.

### Data quality

- Remote-only rows: rows with no city or country that show as Remote no longer count as blank country in the data quality report.
- Failed-check hosts on unverified rows: an unverified availability row keeps its source and now records the host whose direct check failed, and sweep timing events report per-host timeout and error counts.
- Deleted feed rows logging: sweep feed writes log the deleted row ids and status counts, and batch commits report deleted rows so rows removed in place are no longer hidden.
- Refresh after publish: sweep batch commits and non-game cleanup now refresh the latest data-quality and publish-integrity view, so health no longer shows stale pre-sweep results. Data quality runs are serialized so an older check cannot overwrite a newer result.
- Summary counts match published rows: the pipeline summary now uses the published rows after the sector gate, so the final output count and other row-derived summary counts match the rows written to the feed.

### Fetch redirects

- Same-site HTTPS to HTTP redirects: static fetches now follow a redirect that downgrades to HTTP when the source and target share the same site, including www, apex and sibling subdomains. Cross-site downgrades, credentials, bad schemes and redirect loops stay refused, and reports classify the allowed downgrade as a same-site non-migration.

### Source seed

- Ashby boards in the seed: ten curated Ashby boards now ship in the active source seed: Bigger Games, Battle Creek Games, Day[9]'s Game Studio, Endgame, FS Studio, Improbable, Joyteractive, TapBlaze, Voldex Games and Voodoo.

### Storage and Saved Jobs

- Schema-v1 quarantine reader removed: the app no longer reads the old schema-v1 jobs availability identity quarantine file, since installed copies have no v1 file. Older or unknown schema files are ignored on read and left unchanged, and the schema-v2 read and write path stays.
- Saved Jobs Export Backup download: the backup button now downloads the export file in the same tab through a blob link instead of opening a new tab. A neutral download-requested toast shows when the download starts, and an error toast shows if it fails.

### Notes

- No new screens, routes or user-facing fields were added. Public feed, saved-job, note and synced-row shapes stay unchanged except for cleaner job data and the report counters and leftover fields described above. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins. Browser checks and local rehearsals ran in isolated data folders, not on the Umbrel host; the Umbrel host and container were not touched.

## [0.3.114] - 2026-12-27

### Job data quality

- Rows missing from the published feed: finalize now records the canonical availability id of every lifecycle entry touched by a published row and closes any of those entries that is missing from the feed, with a tombstone and a reason. Before, an entry updated through a stored availability alias could stay active and available outside the published feed.
- Remote applicant locations: JSON-LD job postings that list remote applicant location requirements now show as remote.
- Non-job pages rejected: RSS feeds, search facet pages and interview pages are no longer kept as job rows.
- Location letters: location cleanup now normalizes non-decomposing letters and handles the city lookups that were missing.
- Compact location slugs: three-letter country codes and country-only compact slugs now decode to the right city and country.
- Country-bearing primary locations: when a location line carries a country, that part is preferred as the primary location, and title-based locations with blank fields now parse.
- HRMOS Japanese locations: HRMOS listings now parse Japanese title and address locations.
- Location junk guard: canonical city and country-code summaries now pass the junk guard.
- Guardrail order and remote summary: the location guardrail now runs before deduplication, and a remote summary survives deduplication unchanged.
- Three-letter country codes: ISO3 country codes must be uppercase to be accepted.

### Fetch and provider reliability

- Workable board results kept: when the Workable family reaches its time ceiling, it stops progress callbacks and keeps every board result already collected. The outer source ceiling no longer abandons the family and discards per-board details, and every board still gets a diagnostics row with its timeout or outcome.
- Scrapy crawl envelopes: a no-entries or robots-denied crawl now exits with code 0 after writing a valid failed envelope, because those are valid outcomes, not runner crashes. Parse and validation failures still exit with code 1, and the parent accepts any valid envelope without adding subprocess or stderr errors.
- Career detail pages: generic career detail pages are fetched over plain HTTP first, and one browser retry is scheduled only when the plain page has no title. This cut the Disney run from about 1,294 browser requests and a timeout to 10 jobs in 14.13 seconds with 119 browser requests.
- GrackleHQ timeout: the per-request floor for GrackleHQ is now 30 seconds, based on a measured full run of 59.57 seconds, 40 pages and 524 jobs with a slowest page of 2.48 seconds. Larger caller timeouts are not capped.
- Safe static redirects: static listing fetches now follow redirects between same-owner subdomains, such as arte.tv jobs to jobs.arte.tv and portal.pixelfederation.com to career.pixelfederation.com. Cross-owner, HTTPS downgrade, credential, non-HTTP and loop redirects are still refused.
- Static listing retirement: a static board is retired only after a live control probe and a target probe. A control failure skips every static candidate, a 2xx answer keeps the board active, only 404 or 410 is terminal, and other errors stay transient.

### Availability sweep

- Sweep cleanup while finalize waits: a sweep that yields to a pending pipeline finalize no longer runs the non-game feed cleanup in its terminal path. Before, that cleanup republished the still-published old SQLite generation and exported it over the fresh JSON feed from fetch finalization, discarding the fetch output before the pipeline feed projection could publish it. The pass now waits for the pipeline post-publish cleanup, and a test covers the skipped and resumed paths.

### Removed code and shared helpers (no user-visible change)

- Shared provider family reporting: the JSON-feed runner now uses the shared provider family status and partial failure summary helpers, and the duplicate private copies are removed.
- Shared Admin storage helpers: the nine repeated Admin storage formatting helpers now live in one lazy shared module with the same labels, escaping and markup.
- Direct helper imports: Jobs imports its filter options and URL sanitizer directly, and static listing code calls the listing parser, detail link and Kojima listing helpers directly. Their facade re-exports are removed.
- Pipeline fetch profile: the duplicate ten-line container fetch profile copy is removed from the bridge pipeline service; one owner remains.
- Retired remote snapshot writer: the old monolithic v2 snapshot writer and its orphaned HTTP error are removed. The v2 read path and the v3 sharded writer stay.
- Retired standalone scripts: the unused standalone runtime database reclaimer, old release data-quality report, old static coverage sweep and curated refresh generator scripts are deleted. The shipped owners for retention, quality checks and coverage tools stay. A dead curated seed sweep test is removed too.
- Storage lookups: atomic save helpers, reader, journal and retry lookups now resolve through their owning storage modules, and registry paths come from one path builder bound at the coordinating boundary.
- Registry startup: startup is now the only owner of the SQLite authority move and stops with a persisted write refusal if the move is refused or fails. A confirmed warm SQLite startup reads stored metadata before the runtime store and skips the registry write lock. Registry snapshots are read from one validated published generation, discovery prepares from that authority snapshot, and manual source-check tombstones are read through the registry service with fail-closed reads.
- Retired JSON-only startup paths: the JSON-only startup seed migration and automatic pending re-probe lane are removed; startup now relies on shipped defaults and the SQLite authority move.
- Retired sheet cleanup: the unused JSON-only manual sheet-cleanup route, admin handler and offline command are removed, and automatic sheet cleanup is retired. Shared pending policy, authority safeguards and startup checks stay.
- Bridge cleanup: unused Ops and Discovery callbacks, the legacy task importer and the task history managers are removed. The live stale-report guard stays and is bound directly.
- Desktop update facade: the unused desktop update re-export module is removed from the code and packaging lists. Updates still use the real update modules and the kept updater helper.

### Documentation (no runtime change)

- Storage contract: the storage contract now matches SQLite-only source-registry authority, so failures and export drift no longer claim a rollback to JSON.
- Desktop update docstring: the desktop update manifest helper docstring now says it imports only the standard library and optional cryptography, and that callers import the manifest module directly.

### Notes

- No new screens, routes or user-facing fields were added. Public feed, saved-job, note and synced-row shapes stay unchanged except for cleaner job data and the lifecycle closure described above. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins. Browser checks and local rehearsals ran in isolated data folders, not on the Umbrel host; the Umbrel host and container were not touched.

## [0.3.113] - 2026-12-25

### Fixed

- Breezy progress callback: Provider progress reporting now works for the Breezy HTML board runner. The runner accepts the provider progress callback, so a Breezy fetch no longer stops with a TypeError.
- Tombstoned overdue rows: Publish integrity checks and startup repair no longer report a mismatch for active verification-overdue rows that already have a valid tombstone. The check records the ignored rows with a reason and leaves them restorable, while overdue rows without a valid tombstone still count as a mismatch.

### Changed

- Test stability (test-only, no runtime behaviour change): Detail ordering and workspace cleanup in the detail tests are more stable.
- Test stability (test-only, no runtime behaviour change): Tests avoid clock reads when no background workers exist.
- Test stability (test-only, no runtime behaviour change): Workspace teardown stays fast when no workers are active.
- Test stability (test-only, no runtime behaviour change): A test now waits once for a persistently lingering background worker.
- Release closeout state (no runtime behaviour change): The 0.3.112 release closeout record is saved in the release state notes.
- Compatibility gate docs (docs-only, no runtime behaviour change): The contributor instructions in AGENTS.md now include the compatibility decision gate.

### Notes

- No new features and no UI changes. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.

## [0.3.112] - 2026-12-25

### Discovery

- Dead sheet and zero-row parse failures: A saved sheet directory that still names the retired game studios sheet is dropped. A configured sheet that parses zero rows now shows as a parse failure in the discovery report with its reason, instead of being left out of the report.
- Recommendation lists match their counts: Every duplicate, browser-probe, reject, hidden and deferred candidate stays in its review lane instead of being trimmed at eight. Each recommendation count total now equals the list length.
- Approval counts show real moves: The approved count in the summary and runtime auto-approval fields now counts only rows that actually moved from pending to active in the run. The count updates again after terminal reconciliation, and the live candidate count is derived from the report's candidate states instead of a stale maximum.

### Provider boards

- Per-board results: When a provider family hits an error, the boards that answered keep their results instead of the whole family failing. Each board reports its error in per-board diagnostics.
- Per-board limits, timing and retries: Workable, BambooHR and Workday family runners now run each board under its own time limit, based on measured board times and the retry budget. Every board detail row records its start, finish, duration and outcome, and reports progress while it runs. A board that runs out of time is marked timed out, can retry on the next run, and does not stop sibling boards. Provider errors retry automatically until the existing circuit breaker parks them.
- Automatic retirement: A provider board that keeps failing now tracks its failure streak across runs. After 24 hours of tracked failures and a final probe through the real fetch path, the board retires with the existing reason and evidence instead of staying active forever.

### Feed publish and dedupe

- Publish count check: Every bridge feed publish now checks that the feed rows, the published SQLite rows and the feed-state row count agree. A mismatch logs a warning, records a storage diagnostic and adds all three counts to pipeline warnings and data-quality details. The shared export reads the published SQLite rows, and a failed export still runs the check. Cleanup leftovers are reported, and a SQLite feed with rows but no published generation fails loudly.
- Removed non-game rows close and get a tombstone: Non-game cleanup now closes the lifecycle row and writes a tombstone for every row it removes, including rows with no earlier lifecycle entry or availability id (the id comes from the source job id or the canonical URL). If the closure fails, the feed change rolls back. A second cleanup run removes nothing.
- Merged-away rows close their lifecycle rows: Rows that dedupe merges out of the feed no longer leave an available lifecycle row behind, so a later availability sweep does not restore a job with no feed row. Seeded rows merged away by dedupe are closed too, using availability ids captured before the merge.
- SmartRecruiters postings: Fetch now reads the posting's active flag, posting id and body hash, and keeps that evidence through cleanup and source bundles. A live posting now wins as the merge base over an expired repost, so an old repost cannot overwrite the live posting date.
- Duplicate merge rules: Duplicate rows now merge on provider posting identity or on a SmartRecruiters body hash plus title and company. A shared SmartRecruiters body with matching title/location or title/company counts as a monitor merge instead of a blocking identity conflict. Same-body pairs from other sources still block, and Google Sheets category guards and title/company-alone rows stay separate.
- Distinct source count: The source bundle count now counts distinct normalized sources across the full source bundle instead of evidence entries or a stale stored count.

### Pending pool

- Parked and review pending counts: Pending registry counts now split into parked rows (no job signal or dead) and rows waiting for review. Reports, registry summaries, empty summaries, and sync live-task and run-history counts all use the same rule.
- Auto-approval on same-run probes: A healthy static candidate with a positive discovery probe now lifts a stored conflict or retirement veto in the same run, instead of waiting for the next re-probe pass.
- Clear reason on every waiting row: Every pending row that is not approved now stores why it is waiting: weak signal, duplicate, routing conflict, no jobs, error, deferral, or disabled auto-approval. Existing reasons are kept.
- Dead listings skip discovery: A dead listing fetch outcome with zero kept jobs is recorded in the discovery probe-failure store right away and reported in the fetch run, so the next discovery run skips the dead board. Quarantine reads only the current run's source reports, and flushing keeps active quarantines ahead of newer plain failure records when the store is over quota.
- Same-run evidence: A pending row with the same probe timestamp now gets the same-run probe marker only when this run actually probed the queued row, so an unchanged start-of-run snapshot is not stamped or approved.

### Lifecycle, tombstones and sweep

- One lifecycle owner: Every lifecycle closure and tombstone write now goes through one paired path, so the lifecycle and tombstone stores cannot disagree. On rollback the owner restores existing tombstones, verifies publish integrity only after the paired lifecycle commit, and counts tombstones for archived files.
- Startup repair: On startup the app runs a one-time, backed-up, idempotent repair that closes active lifecycle rows missing from the published database and reconciles tombstones. A second run finds nothing to change and writes nothing.
- Reconciliation reporting: Publish and cleanup integrity checks and the fetch report now report lifecycle, tombstone and published-database disagreement counts.
- Sweep commits and ETA: The availability sweep now uses an in-place incremental SQLite update with backup and restore, a background commit worker, a coalescing feed exporter and incremental caches. Sweep rate counts are scoped to the current window, which improves the ETA shown while the sweep runs.
- Stale sweep progress ignored: A saved sweep plan resumes only when its creation time and plan id set match the current plan. Otherwise the sweep starts a fresh run over the full plan.
- Tombstone write safety: Tombstone writes now normalize entries and drop malformed ones. In a sweep batch, a row whose tombstone has no usable canonical row is skipped with one diagnostic instead of aborting the batch, while valid closures and live rows still apply.

### Limits, truncation and backlog

- Measured discovery limits: The pattern probe threshold and per-run probe counts are replaced by a measured evidence score of 14 and time slices: a 60-second pattern probe slice and a 30-second pending re-probe slice. Both passes report waiting, done and estimated runs to clear.
- Fetch pagination budget: Fixed six-page pagination caps are replaced by measured time slices: a 10-second follow slice and a 120-second extension ceiling, based on a 7-page listing that took 9,454 ms and a 141-second listing. Detail pages cut off by the time slice are saved as next-run tail work. Fetch reports now record pages fetched, total reported, collected, pagination truncated, pages not fetched and capped external detail links for each source.
- Backlog and pagination fixes: Pattern backlog counts only unattempted rows, so waiting falls across runs. Fresh rows are excluded from startup re-probe waiting. Explicit count caps still apply when the time slice is zero. Failed discovered pagination pages are counted. Stored detail-tail pages are used before rediscovered links. Plugin fetch counts stay on early exits.

### Source registry

- SQLite is the only registry authority: SQLite is now the only home of the source registry. The JSON files are a one-way export written after every SQLite publish. If an export drifts from the stored generation, the app repairs the export and never changes authority. No live path can switch the registry back to JSON.
- First-start move with a backup: When startup finds legacy JSON authority with a newer JSON export, the startup registry move to SQLite runs once. It backs up the JSON files, saves the JSON state as a new SQLite generation with older SQLite tombstones merged in, switches authority to SQLite and verifies digest parity. The move is logged once and a second start does nothing. If the move fails, startup stops without writing legacy seed files.
- Readers and tools: Registry readers and coverage tools now use SQLite authority and the current generation. Offline JSON writers refuse to run while SQLite is the authority, and the pending re-probe step no longer runs on non-JSON authority.
- Startup seed fix: Bridge startup with a fresh empty data folder, or with only JSON exports and no SQLite file, now seeds once from JSON without recursion. Tombstones in a JSON export survive the seed into SQLite.
- Registry summary counts: SQLite registry summaries now include hidden, deferred and duplicate pending counts, with zero values in an empty summary, so Ops Health and the Admin summary agree with JSON state. An older stored summary without these keys now recomputes them from its stored generation.

### Admin

- Source table counts and paging: Source bucket headings show exact counts, the pending heading shows showing, hidden and deferred counts, and each bucket has Load more with cursor paging that appends rows without duplicates and keeps selection and scroll. The Source Discovery badge shows an exact count, and hidden and deferred pending rows now count in the compact registry summary.
- Probe evidence status: Source status chips now use probe evidence: ok, healthy or success shows ok; 4xx, 5xx or failed shows error. Rows without a decisive probe status keep the probed warning fallback.
- Paging after reloads: A Load more response is discarded after a reload, page replacement or filter change has moved past its page. Copy about hidden zero-job rows now counts only real zero-job rows.
- Filter buttons: Source filter buttons again carry their UI handles, so filter clicks work in the Admin page.
- Action Center storage diagnostic: The Action Center now names the failed storage diagnostic in plain words with its code, surface and key details. Review opens the error detail in the card and moves focus to it.
- Source outcomes warning: The Source outcomes warning is collapsed into details and a failed-source list.
- Desktop Admin shell size: The Action Center renderer, storage diagnostic detail and failed-source list now load from the existing lazy source-outcomes chunk, keeping the desktop Admin shell under its 295 KiB limit with no visible change.

### Notes

- No new screens, routes or user-facing fields were added. Public feed, saved-job, note and synced-row shapes stay unchanged except for cleaner job data and the counts and reasons described above. Startup performs the registry move to SQLite on first start with a backup, and the lifecycle repair writes a backup before it changes anything. Atomic-save temporary files now use one naming scheme, the container gateway uses unique temporary files, and startup removes stale temporary files left by an interrupted write; portable builds clean their build work folder and old portable ZIPs after a successful build. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins. Browser checks and local rehearsals ran in isolated data folders, not on the Umbrel host; the Umbrel host and container were not touched.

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
