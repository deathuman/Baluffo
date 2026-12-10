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

## [0.3.079] - 2026-12-10

### Added

- A verified registration path for the source registry. A board repoint is published only when the current generation was read whole, a backup was written, and the new generation was read back. The tool refuses a short read, a read error, or a count mismatch before it writes.
- A registry scoreboard and plan view. Every candidate lands in register, review, skip, no route, or duplicate, so the decisions of a coverage run are visible before a write.
- Static listing pages that carry an ATS signature now route to the native provider adapter, so their openings come from the provider's own board instead of the listing page.
- A fetch-report delta report that counts failure classes and prints a line when a class doubles since the previous run.

### Changed

- The static-failure tool can park sources that keep failing and can plan a recheck for parked and no-jobs rows, so a dead board stops using every run.
- The container registration slice checks the route it inferred against the planned route and the read-back counts before it writes.

### Notes

- The same-origin Linux container, GHCR multi-arch image publishing, desktop localhost bridge compatibility and the rule against wildcard browser CORS allow headers for arbitrary external origins stay as they are. No feed, saved job, note or synced row changes format.

## [0.3.078] - 2026-12-10

### Changed

- The container image now carries the source-registry SQLite cutover tool, so an operator can seed and flip the registry offline from the deployed image. The tool reads the registry through the app's own loader and refuses to run when a bucket file is missing, the authority is not JSON, or the expected counts do not match.

### Notes

- This release keeps the same-origin Linux container, GHCR multi-arch image publishing, desktop localhost bridge compatibility and the rule against wildcard browser CORS allow headers for arbitrary external origins unchanged. No feed, saved job, note or synced row changes format.

## [0.3.077] - 2026-12-08

### Fixed

- A fetch whose fetched-rows file is damaged no longer publishes a successful-looking feed that is missing rows. The run fails, the previous feed stays published, and the damaged file stays on disk as evidence instead of being deleted.
- One source's unexpected failure no longer ends a whole fetch. A loader, normalizer, profiler or worker that raises an error now fails only its own source and names the error type in the report, so the remaining boards still run; an out-of-memory condition still stops the run rather than being written down as one source's failure.
- A very large listing is no longer downloaded into memory before the size cap applies. The cap is now enforced while the response is streamed, so an outlier host can no longer push a fetch run's memory use to the size of its whole page.
- Loading the source registry no longer writes it back. A page load that normalized the registry could replace a save that landed while it read; normalization now only shapes the returned view, and the next explicit change persists it.
- A source registry file that exists but cannot be read is moved into a quarantine folder beside it before defaults are written, instead of being taken for a fresh install and overwritten, and the remaining registry files are checked the same way before a change rewrites them.
- Registry and report writes are flushed to disk before the file is replaced, so a crash or power loss cannot leave the newest save missing.
- When a discovery data file is missing, malformed, or holds no rows, startup prints one line naming the file before it falls back to the built-in list, so a broken registration file no longer looks the same as an empty one.
- The known duplicate-URL baseline is read from the data folder in force when it is used, so a packaged install whose data folder is re-rooted at startup reads the folder it is actually using instead of the one from import time.

### Changed

- The container image finds the jemalloc allocator at build time and preloads it from one stable path, so the arm64 image runs the same allocator as amd64 instead of quietly falling back to the system one.
- A local container build no longer copies editor, agent, attachment and cache folders from the checkout into the image.
- A release refuses a tag whose version disagrees with the app version before any build starts, so a mistyped tag cannot publish assets and notes that describe a different release.
- A recovery release of a version that has aged out of the changelog's five-section window now reads that version's notes from the changelog archive, so its assets can still be rebuilt and described from its own notes.
- The published-version check treats a registry authorization refusal as inconclusive rather than as proof that a version is unpublished, so its strict mode fails instead of letting a lookup the registry would not answer pass as a green check.

### Notes

- The same-origin Linux container, GHCR multi-arch image publishing, desktop localhost bridge compatibility and the rule against wildcard browser CORS allow headers for arbitrary external origins all stay as they are. No feed, saved job, note or synced row changes format.

## [0.3.076] - 2026-12-06

> Desktop rollup: this section restates the desktop-facing changes from 0.3.072–0.3.074, which shipped to the container channel without a desktop release, together with the changes in 0.3.076.

### Fixed

- A source that asks for the browser is no longer fetched over plain HTTP. A browser-requested start page now renders in the bundled browser instead of being downloaded by the plain HTTP downloader with every browser counter at zero, and a crawl whose page never renders fails the packaged lane instead of passing.
- When the crawler cannot load its browser module, the source is recorded as `browser_unavailable` with no pages fetched and stays out of the browser fallback queue, instead of being downloaded as static HTML and reported as a site failure that re-queues it for the browser it never got.
- The crawler runs one Scrapy source tree. The packaged runtime-pins lane now runs the same active version tree the app runs instead of the `ship/app/runtime-bootstrap` copy, and startup repair no longer fills a version tree's crawler sources from that copy; the copy keeps only the files the runtime-bootstrap mirror owns, so a repair can no longer mix two builds' crawler code, and a version tree that loses its Scrapy runner now fails its health check and rolls back at startup instead of reporting healthy.
- Startup events no longer overwrite each other when the launcher, the app and the browser write at the same time. Appends to the startup journal are serialized across those processes, so the readiness row is written whole instead of occasionally containing a partial row.

### Changed

- Every desktop release file is now named from one checked-in list: the portable ZIP, the ship recovery ZIP, the Windows and Linux update manifests and the Linux AppImage. The Windows channel workflow writes the ship recovery ZIP itself, and the release workflow still uploads and verifies all five assets together, so a rename cannot leave one build step writing or uploading an older name.
- A release now waits for every kind of build before it appears. The Windows files, the Linux AppImage and the container image all have to finish before the release is published, so a release can no longer go public with only its Windows files when another build failed.
- The Umbrel app-store entry for an update now describes the update being installed instead of the previous release, so installing Baluffo through the private app store shows what changed in the version on offer.
- The container image no longer ships the repository's development tooling apart from the one import the running app reads, so only that import can still change it.

### Notes

- The same-origin Linux container, GHCR multi-arch image publishing, wildcard browser CORS allow headers, and desktop localhost bridge compatibility all stay as they are. A mismatched Scrapy or Playwright install is refused like any other missing browser, and no feed, saved job, note, or synced row changes format.
- The Linux container image builds again. The browser component used by the packaged browser checks needed a system library the image was not installing; that fix is container-only and does not change desktop behavior.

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
