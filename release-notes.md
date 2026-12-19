## [0.3.097] - 2026-12-19

### Added

- Registry cleanup: a dry-run pending cleanup planner now classifies weak static pages as dead or blocked, empty but healthy, or past-jobs pages that need a fresh card or browser probe. It also reports same-studio multi-page chains and if two rows should merge, and a `--reprobe` option can run the card extractor and browser fallback and save the probe results.
- Registry startup: the automatic pending cleanup now runs at startup on JSON registries without a host command. It retires 45 dead or blocked weak pages, merges 161 duplicate rows from same-studio URL chains, and reduces the pending bucket from about 1,429 rows to about 1,223 rows. It backs up first, verifies the read-back, restores on failure, records tombstones and a completion marker, and is a no-op on later starts.
- Registry startup: the app now re-probes the 41 past-jobs weak static targets by itself after the startup cleanup. It uses the card extractor with browser fallback, probes at most 8 targets per startup within a 10-second budget and a 3-second limit per page, skips rows probed in the last 24 hours, auto-approves a fresh jobs result with no weak signal and no active-provider-host duplicate, retires zero-job or dead or blocked pages, and leaves failed or unclear rows unchanged. Each result, action and reason is recorded in the runtime state file and in Operations startup metrics.

### Changed

- Registry identity: static rows hosted on an applicant-tracking provider site now share the provider board identity of that tenant, so a static careers page and its native provider row count as one board while separate tenants on a shared provider host stay separate.
- Registry cleanup: shared applicant-tracking roots no longer form false same-studio chains, so unrelated studios hosted on the same provider domain are not grouped or merged together.
- Registry approval: fresh-probe auto-approval now requires real jobs, no weak signal and no active provider-host duplicate. Weak gamedevmap rows stay in review, weak evidence stays after a positive probe, and a static pending page on an active provider host stays pending.
- Registry cleanup: merging duplicate pending rows now carries `deferCount` across, so repeated deferral history is not lost. Cleanup classification also handles oversized numeric values in audit rows without failing.
- Registry startup verification: a merge is rejected if the kept canonical row is missing or tombstoned, and the merge count now counts only chains that actually removed a row.
- Registry startup: host duplicate checks apply only to static pending rows against active provider rows. Two static pages on different paths of one host, or two provider tenants on a shared host, are not treated as duplicates.

### Fixed

- Registry: the pending cleanup and its automatic re-probe now handle the audited weak static pages and duplicate chains by themselves at startup, so no manual cleanup command is needed. The first startup probes the oldest pending targets; weak rows that still show a weak signal stay pending, zero-job or dead pages retire, and failed probes stay unchanged and retry after the 24-hour skip window.

### Notes

- No data format changed: feeds, saved jobs, notes and synced rows read and write the same as in 0.3.096. On the first start after the update, the one-time cleanup migration runs once on JSON registries, then the bounded weak-page re-probe continues on later starts. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.
