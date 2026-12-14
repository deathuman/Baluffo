## [0.3.086] - 2026-12-14

### Changed

- Discovery: a pending board is now checked again once its last check is more than a day old. Before, the app trusted one check from the day the board was found, so a board that was empty or unreachable then stayed pending for weeks even after it started to advertise jobs.
- Discovery: a board that answers with a block (403, 429, 451) or a network error is not retried for 24 hours. A busy server no longer costs a check on every run.
- Discovery: a board that was parked because a duplicate was suspected now only waits behind that duplicate. When the fresh check shows jobs and nothing else objects it can go live; when a real duplicate of a live board exists it stays pending for review.
- Discovery: each run re-checks at most 40 of the oldest pending rows, so one run never walks the whole pending list. The limit is the `pendingReprobePerRun` setting.

### Notes

- No data format changed: feeds, saved jobs, notes and synced rows read and write the same as in 0.3.085. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.
