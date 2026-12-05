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

## [0.3.072] - 2026-12-05

### Fixed

- A source that asks for the browser is no longer fetched over plain HTTP. A browser-requested start page now renders in the bundled browser instead of being downloaded by the plain HTTP downloader with every browser counter at zero, and a crawl whose page never renders fails the packaged lane instead of passing.
- When the crawler cannot load its browser module, the source is recorded as `browser_unavailable` with no pages fetched and stays out of the browser fallback queue, instead of being downloaded as static HTML and reported as a site failure that re-queues it for the browser it never got.
- The Linux container image builds again. The browser component used by the packaged browser checks needed a system library the image was not installing, so container builds had been stopping before they produced an image.
- The crawler runs one Scrapy source tree. The packaged runtime-pins lane now runs the same active version tree the app runs instead of the `ship/app/runtime-bootstrap` copy, and startup repair no longer fills a version tree's crawler sources from that copy; the copy keeps only the files the runtime-bootstrap mirror owns, so a repair can no longer mix two builds' crawler code, and a version tree that loses its Scrapy runner now fails its health check and rolls back at startup instead of reporting healthy, and the startup heals restore the runner from the source checkout or the frozen payload the same way.

### Changed

- A release now waits for every kind of build before it appears. The Windows files, the Linux AppImage and the container image all have to finish before the release is published, so a release can no longer go public with only its Windows files when the Linux build failed.

### Notes

- The same-origin Linux container, GHCR multi-arch image publishing, wildcard browser CORS allow headers, and desktop localhost bridge compatibility all stay as they are. A mismatched Scrapy or Playwright install is refused like any other missing browser, and no feed, saved job, note, or synced row changes format.

## [0.3.071] - 2026-12-03

### Fixed

- Admin no longer prints a running fetch's in-progress total as final output. The run row, the drawer's stat grid, the fetcher card, the run tooltip and the history trends all showed a live run's running total as "final output (deduped)"; the figure now stays a running total until the run closes, and the same payload reports a final only once it has settled.
- A finished fetch reports the same final count in its summary and in its detail row. The number resolves in one order everywhere: the deduplicated count first, then the legacy final alias, then the unique-output alias, then a positive raw count, with an explicit zero kept as a real answer instead of being read as missing.
- A run that carries rows from an earlier run reports them beside its raw count instead of as "Final output: 0 (deduped)". The detail tooltip and the fetcher card had the mirror-image problem, one printing a raw total as the deduplicated final and the other showing a seeded run as zero final output, and a run's rows that still need review are reported separately rather than folded into either number.
- Source statuses are counted once for the terminal report and the live Ops summary. Only ok, error and excluded rows enter a bucket, so a running or blank row no longer counts as successful and the two surfaces no longer report different totals for the same run.
- A fetch that fails during setup, during source execution or during finalization now leaves a terminal report naming the reason instead of an orphaned fetch. A crash before finalization is named a pipeline failure rather than a finalization failure.
- When that failure report itself cannot be written, the original pipeline error is kept instead of being replaced by the write failure.
- A terminal fetch summary stays truthful when its sidecar report is missing or stale: a matching terminal task artifact now owns the completed-fetch heartbeat ordering, with a bounded fallback to the report prefix when the sidecar is absent or stale.
- Portable builds publish atomically. The release ZIP, the build-cache entry and the "latest" mirror are each staged beside their destination, checked, then moved into place, so a failed or interrupted build can no longer leave a missing or truncated archive. A run that crashes mid-publication is recovered on the next build, and two builds starting at once queue behind a lock instead of interleaving their staging folders.
- Portable builds no longer include generated Playwright browser-cache `debug.log` files, so the ZIP and extracted app no longer carry a multi-megabyte diagnostic log that was never used at runtime.
- The packaged first-run smoke now proves the crawler libraries, not only the desktop app. The lane runs the executable's child-script mode against the portable's own `ship/app/runtime-bootstrap` runner, launches the bundled Chromium to render a local page, and fails the release unless the bundle carries Scrapy 2.20.0 and Playwright 1.65.3 and the rendered page executes its JavaScript instead of only downloading it.
- A fetch report now carries the crawler's `playwright/*` counters and its Scrapy version, so a browser request that falls back to a plain download shows up in the report as zeroed counters with whether the browser was requested and enabled, instead of looking clean.
- A failed fetch now records the run whose output it kept, so the next run can still say whose jobs it carried forward instead of losing that link. The identity is read from a bounded prefix of the previous terminal report — a report that was cut short can still name the run — and from the summary sidecar when that report is missing; when neither record names the run it kept, it stays empty rather than naming a run that does not exist.
- A fetch that fails after it already replaced the feed no longer reports that the feed was untouched. The failed report's changed-output flags now follow the files that actually landed, so a crash between the full report and its light copy is attributed instead of hidden, and a failure before any write still reports both as unchanged.
- Admin's drawer failure line and the run row's failed cell for a failed fetch now name the earlier run whose feed survived, beside the failed-source count they already showed, so a failed run no longer leaves you guessing whose jobs are still on screen. Only a failed fetch gets the sentence, so a completed run that carried an earlier feed forward gains no failure line.
- A fetch that fails now prints the preserved run and its start time on its terminal line, matching what its report already recorded, instead of a bare yes or no. A failure whose report cannot be written still prints unknown, and one that kept nothing still prints no.
- Copying a failed fetch's diagnostics now includes the earlier run whose feed survived, not only the failure line. The copied report names that run with its start and finish times, drops a timestamp it cannot read instead of printing unknown, and carries no run for a completed fetch, a failed pipeline run or a failed discovery run.

### Changed

- The fetcher now installs Scrapy 2.20.0 and the resolver stack that release brings, Playwright 1.65.3 with the browser build it expects, and Pydantic 2.14.4 with pydantic-core 2.50.5. The browser-scraping bridge stays at 0.0.46, which still resolves against Scrapy 2.20.0.

### Notes

- The same window carries maintainer tooling work: Ruff 0.17.6 for linting, coverage 7.18.0 pinned beside pytest, and one pinned test-tool list every CI lane installs instead of resolving whatever is latest. Structural tests now refuse to delete local build output that tracked docs still cite, the checkpoint log is written with LF endings, and a few documentation corrections landed. None of it changes app behaviour.
- Two limits stand, and this release does not fix them: the portable app runs Scrapy sources from its own `ship/app/runtime-bootstrap` layout, not from the outer `_internal` layout the launcher defaults to, and turning on browser fetching still serves the page over plain HTTP, though the fetch report now exposes the `playwright/*` counters and whether the browser was requested and enabled, which makes the fallback visible. Treat a source that needs a rendered page as static until a fix lands.
- The same-origin Linux container, GHCR multi-arch image publishing, wildcard browser CORS allow headers, and desktop localhost bridge compatibility all stay as they are. No feed, saved job, note, or synced row changes format.

## [0.3.070] - 2026-11-26

### Fixed

- A maintenance pass started from Admin no longer reports the previous pass's start time. The task row was seeded from the last retention result, so a pass requested hours after the previous one showed a duration of hours and sorted below newer rows instead of appearing as the few seconds it took.

### Notes

- Alongside the maintenance-status fix, this release carries the provider-coverage, Admin diagnostics, storage, and support-bundle work merged since 0.3.069. The same-origin Linux container, GHCR multi-arch image publishing, wildcard browser CORS allow headers, and desktop localhost bridge compatibility stay as they are. No feed, saved job, note, or synced row changes format.

## [0.3.069] - 2026-11-25

> This is a rollup release: it gathers everything that reached `main` after
> 0.3.068 — the Admin reporting fixes first planned for this version, the
> storage, discovery and container-browser work that followed, and the desktop
> update-lock fixes.

### Fixed

- The probe-wave line in Admin no longer reads as a current all-clear. It showed a "clean" chip from whatever receipt was on disk, and the live container's came from a wave 16 days old, so a lane nobody had exercised looked verified. The row now prints when that wave finished and warns on a receipt older than a week or one with no finish time; a fresh wave still reads clean.
- A large database now gets the integrity check it used to defer forever. Above 64 MiB the live check was skipped for size, so "healthy" only meant writes were succeeding and nothing had ever read the file back. It is now verified in the background once a day, and the storage panel says when that last happened — or that it never has. A failed check marks the store unhealthy with the database's own error.
- A source whose browser fallback attempt was refused or blocked now records why. The row already said "browser fallback unavailable (cooldown active)" but not what closed the lane, so a run-wide cooldown read as an unexplained refusal; the cause is captured at the moment of the refusal and kept per attempt, so neither a later recovery nor a second failure in the same run rewrites it. A source that only recommended fallback, or whose page rendered with no jobs, is not stamped.
- Admin's fetch duration reports the middle of recent runs instead of their average. One long run, or a group of quick aborts, could move an average far from how long a run usually takes — the live container read about 50 minutes while its runs took around 2.5 hours. The card headlines the median, with the 90th percentile and the number of runs behind it underneath, so the figure can be checked rather than trusted.
- Admin's 7-day fetch success figure no longer turns an empty week into a total failure. With no run in the window it showed 0.0%, the same reading as a week where every run failed; the card now says the week was not measured and names the empty window, while a real 0.0% still means runs happened and all of them failed.
- Storage maintenance, a current-feed rebuild and a reclaim copy now appear as their own rows in Admin's Current Runs, with the state and age of the work instead of running invisibly. Starting a fetch, discovery, sync or pipeline while a rebuild or reclaim copy owns the database is refused, naming the running copy, and a second rebuild, compaction or retention pass is held or refused while a copy is being written, so nothing deletes rows out from under it. A reclaim copy also outlives the page that started it.
- Stale task rows are now closed by the lifecycle reaper. A row whose owning process is gone no longer sits active forever; it is finished through the same transitions a normal completion uses, so Admin stops showing work that nothing is running.
- Discovery results now reach the source registry through the registry's own merge instead of a direct pending-file write. A run that fails after discovery no longer loses the pending rows it found: they are restaged through the same merge, a board an admin deleted during the run cannot be resurrected, and a run can fill blank display fields without overwriting a fresher value another process owns. Conflicts and dropped rows are recorded in the run report.
- A registry merge that cannot get the lock is no longer dropped. The report waits in a retry queue drained on the next bridge start and when a discovery run finishes; the queue is capped at 25 entries and 2 MiB uncompressed, gzip-backed, with age and attempt limits and a marker so a crash mid-merge charges only the entry it was working on.
- Discovery counters in Admin are now stamped with when the shown values last moved, not when the run last touched them. A running pass that finds nothing new no longer makes unchanged counts look freshly updated, and a quiet stretch no longer makes them look stalled.
- Desktop update state writes are serialized across processes. A stale download-progress update can no longer overwrite a newer install status, so a completed install cannot fall back to "downloading".
- The desktop update, source registry and job-feed reconciliation locks now keep their lock file empty until the lock itself is taken. Writing a placeholder byte before locking put it inside the range the current holder had locked, so on Windows a waiting writer could crash with a permission error instead of waiting.
- The storage panel keeps its last complete table-size reading when a new one times out, reconciles capped table sizes so the rows still add up, and drops entries for tables that belonged to a database file that has since been replaced. Admin's health summary is also invalidated when the database is rewritten, so it cannot report health from before a rebuild.
- Container Chromium launches no longer trade one crash for another. Forcing the GPU path in-process replaced a GPU-helper crash with a browser crash on the first page, so the zygote is now bypassed only on root or container Linux; desktop Linux keeps its zygote and the sandbox it carries.

### Changed

- Admin's dashboard summary now reads storage and browser health directly, and ops diagnostics can probe the browser lane on demand instead of waiting for a run to exercise it.
- The Action Center names the recommended, attempted and failed browser-fallback source counts separately, and splits failures into environment-blocked and other causes, so "failed" no longer carries two different scopes.

### Notes

- This release is a rollup: Admin reporting and storage maintenance, the discovery registry merge and its retry queue, discovery counter stamps, the container browser launch fix, and the desktop update, registry and reconciliation locks. The same-origin Linux container, GHCR multi-arch image publishing, wildcard browser CORS allow headers, and desktop localhost bridge compatibility all stay as they are. No feed, saved job, note, or synced row changes format.

## [0.3.068] - 2026-11-19

> This is a desktop rollup: it includes the changes that reached the container
> channel as 0.3.067, so a desktop install upgrading from 0.3.066 receives them
> in one step.

### Fixed

- Source sync now prunes the shard files a push replaces. The cleanup step reads the repository's manifest history, and that read discarded any response that was a list, so every push reported the retention window as unavailable and deleted nothing; replaced shards accumulated on the remote indefinitely. The history now arrives intact, so superseded shards are removed while the generations a pull may still be reading are kept.
- Admin stops reporting a WAL checkpoint that already succeeded. The storage warning followed the last maintenance record, and only a later maintenance attempt rewrote that record, so a database whose write-ahead log had been emptied by a vacuum, a rebuild or a bulk-delete checkpoint kept showing "WAL checkpoint could not finish" next to a log that no longer existed. The warning now follows the log's live size: it clears once the file is back under the checkpoint threshold, and it stays up when either the size or the threshold is missing, because an unmeasured file is not a fixed one.
- The storage panel quotes the sizes currently on disk instead of the sizes recorded before the last attempt, naming that attempt's own reading only when the two disagree. A resolved checkpoint no longer reads as a gigabyte log beside the database it was folded into.
- A checkpoint that completes outside the scheduled maintenance pass now updates the maintenance record: the bulk-delete and bulk-insert passes, a backup, an install, and a vacuum that leaves the log empty. The panel can no longer show a busy attempt that already finished, and the record carries the age of that attempt, shown as "just now" for anything under a minute instead of rounding to "0m ago".
- The Jobs page can rebuild a missing feed again. After an earlier successful full run, a lost or unreadable local feed left the page showing "Local jobs feed is missing or unreadable" because the repair request was refused as already completed. That request now rebuilds the feed when the local one is missing or unreadable, and still refuses to replace a feed the app can serve.

### Changed

- A browser failure that happens before any page opens now reads as "context creation" instead of being blamed on navigation, so a browser that never reached a page is described as one.
- When Admin cannot capture the browser's own error log, it says so: it names the module it looked for and the installed Playwright version, instead of showing an empty log file that reads like a browser with nothing to report.

### Notes

- Release preflight's packaged sync rehearsal now drives the atomic Git commit path a real push uses — branch head, blobs, tree, commit and ref update — instead of only the older single-file writes, so a rehearsal can no longer pass while the shipped push path goes untested.
- This release changes how source sync cleans up replaced shard files. The same-origin Linux container, GHCR multi-arch image publishing, wildcard browser CORS allow headers, and desktop localhost bridge compatibility all stay as they are, and no feed, saved job, note, or synced row changes.
- Release preflight now runs `npm run test:frontend:packaged:jobs-feed-recovery`, which seeds a completed pipeline and a successful report with no feed, then requires the real packaged Jobs page to rebuild the feed instead of dead-ending on the missing-feed error.
- This release also changes how Admin reports storage maintenance and how the Jobs page recovers a missing feed. The same-origin Linux container, GHCR multi-arch image publishing, wildcard browser CORS allow headers, and desktop localhost bridge compatibility all stay as they are, and no saved job, note, or sync behaves differently.
