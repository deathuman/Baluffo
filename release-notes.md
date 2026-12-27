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
