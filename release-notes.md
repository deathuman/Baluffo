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
