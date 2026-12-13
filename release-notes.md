## [0.3.083] - 2026-12-13

### Changed

- Discovery stops probing a source after its pattern-probe budget is used, so a large site cannot consume the whole run.
- A completed read that finds no postings is recorded as a zero-extraction outcome, not as a fetch failure.
- Fetch reports keep a result for each board, so one board's outcome cannot hide another board's result.
- A registry write now checks active and pending boards for the same board identity and skips the duplicate before writing.
- Pending review groups duplicate chains with their evidence, and one action can approve or reject the chain.
- No threshold, probe budget or quality limit was changed for these rules.

### Notes

- Format compatibility is unchanged for feeds, saved jobs, notes and synced data. The desktop localhost bridge compatibility and the same-origin Linux container continue to behave as before. GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.
