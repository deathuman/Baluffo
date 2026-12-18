## [0.3.095] - 2026-12-18

### Added

- Operations: each completed Jobs pipeline or standalone jobs fetch now runs a data-quality check on the published jobs feed. It counts non-job titles, junk locations, hostname company names, duplicate rows, blank countries, Unknown countries, and empty location summaries, with counts, percentages and up to three examples for each issue. The check records one row in Operations History, and the latest result is available as `dataQuality` in the health payloads. A feed with no issues is clean; issues below the bad limits finish with warnings; a severe issue at or above 5% of rows, or a metadata issue at or above 25% of rows, marks the check bad; a failed or timed-out check is recorded as failed.

### Fixed

- Sources: Riot Games now uses its canonical Greenhouse board and 11 Bit Studios uses its canonical Recruitee board in the default registry. The legacy static career-page rows for both studios are retired and recorded with a pointer to the replacement board. Existing JSON registries receive the change once at startup through a backup-first migration that verifies the read-back, restores on failure, refuses corrupt or conflicting storage, records a completion marker, and leaves later manual edits alone. No host command is needed.
- Jobs: the automatic startup sheet cleanup now loads and plans the registry once, shares metadata reads between active and pending rows, saves only changed sheet fields, and checks its deadline during planning. A save whose read-back check finishes after the deadline is kept instead of restored, and its Operations timeout row is corrected to show the completed result. A registry with 317 sheet-tagged rows now finishes inside the 15 second limit. Regression tests cover that slow path and a failed metadata write that keeps the old state.

### Notes

- No data format changed: feeds, saved jobs, notes and synced rows read and write the same as in 0.3.094. On the first start after the update, the one-time source registry migration runs before sheet cleanup; the first completed pipeline or fetch run writes the new data-quality sidecar. Health payloads gain the optional `dataQuality` field. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.
