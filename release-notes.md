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
