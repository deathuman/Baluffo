## [0.3.087] - 2026-12-14

### Changed

- Jobs: a new djinni.co source reads the game-development directory from its JSON-LD listing, so those openings join the feed.
- Admin: the operations history rows on a phone keep their values. Two source-card rules no longer hide the run name, status, time and detail as blank strips.
- Discovery: the run report, the log line and the fetch stats count the registry rows the app shows. A run that ends after the safe conflict automation now reports the same active and pending counts as the registry tab.
- Discovery: a pending row that cannot make a request is settled once with its reason instead of costing a probe every 24 hours. A row that fails the same HTTP way twice settles, and a first block waits 48 hours before the next try. Known bad shapes are no longer stored: Larian gets a Greenhouse API URL and CrazyGames uses its Recruitee host.

### Notes

- No data format changed: feeds, saved jobs, notes and synced rows read and write the same as in 0.3.086. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.
