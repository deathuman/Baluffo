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
