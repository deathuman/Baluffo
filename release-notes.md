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

### Changed

- The fetcher now installs Scrapy 2.20.0 and the resolver stack that release brings, Playwright 1.65.3 with the browser build it expects, and Pydantic 2.14.4 with pydantic-core 2.50.5. The browser-scraping bridge stays at 0.0.46, which still resolves against Scrapy 2.20.0.

### Notes

- The same window carries maintainer tooling work: Ruff 0.17.6 for linting, coverage 7.18.0 pinned beside pytest, and one pinned test-tool list every CI lane installs instead of resolving whatever is latest. Structural tests now refuse to delete local build output that tracked docs still cite, the checkpoint log is written with LF endings, and a few documentation corrections landed. None of it changes app behaviour.
- Two limits stand, and this release does not fix them: the portable app runs Scrapy sources from its own `ship/app/runtime-bootstrap` layout, not from the outer `_internal` layout the launcher defaults to, and turning on browser fetching still serves the page over plain HTTP, though the fetch report now exposes the `playwright/*` counters and whether the browser was requested and enabled, which makes the fallback visible. Treat a source that needs a rendered page as static until a fix lands.
- The same-origin Linux container, GHCR multi-arch image publishing, wildcard browser CORS allow headers, and desktop localhost bridge compatibility all stay as they are. No feed, saved job, note, or synced row changes format.
