## [0.3.081] - 2026-12-12

### Fixed

- Workday boards that answer "too many requests" now wait and retry instead of dropping the board for that run. The wait follows the delay the board sends, with an 8-second floor and a 120-second cap.
- A Workday board that returns no openings now says how many rows it read and why it dropped them, instead of showing an empty result with no reason.

### Changed

- Workday fetching reads the provider's own job API first and falls back to the board page, so a page change does not lose the openings.

### Notes

- No feed, saved job, note or synced row changes format. The same-origin Linux container, GHCR multi-arch image publishing and desktop localhost bridge compatibility stay as they are, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.
