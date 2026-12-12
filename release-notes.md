## [0.3.081] - 2026-12-12

> This section also carries 0.3.080, 0.3.079 and 0.3.078. Those three releases
> shipped through the container image without a git tag, so their notes are
> folded in here instead of queueing below the last tagged release.

### Added

- A new `tools/source_registry_tombstone_clear.py` tool clears one named source-registry tombstone by hand. It writes a backup, publishes a fresh generation and reads it back, so a retired board can return without a ledger edit.
- A verified registration path for the source registry. A board repoint is published only when the current generation was read whole, a backup was written, and the new generation was read back. The tool refuses a short read, a read error, or a count mismatch before it writes.
- A registry scoreboard and plan view. Every candidate lands in register, review, skip, no route, or duplicate, so the decisions of a coverage run are visible before a write.
- Static listing pages that carry an ATS signature now route to the native provider adapter, so their openings come from the provider's own board instead of the listing page.
- A fetch-report delta report that counts failure classes and prints a line when a class doubles since the previous run.

### Fixed

- Workday boards that answer "too many requests" now wait and retry instead of dropping the board for that run. The wait follows the delay the board sends, keeps the 8-second wait when it sends none, and never exceeds 120 seconds.
- A Workday board whose postings were all filtered out now says how many rows it read and why it dropped them, instead of showing an empty result with no reason.
- Adding a source by hand now uses the correct Lever route for an EU board. A board on `jobs.eu.lever.co/<account>` is read from `api.eu.lever.co` instead of the global endpoint that answers 404 for it.
- Adding a source by hand now recognises the two measured Teamtailor custom domains, `careers.codewizards.io/jobs` and `careers.fingersoft.com/jobs`, as Teamtailor boards instead of generic websites.

### Changed

- The container Admin page now shows a running storage maintenance pass in Current Runs, so an automatic cleanup is visible while it runs and not only after it ends.
- Storage maintenance no longer holds the desktop exit guard, so the window can close while a bounded cleanup pass runs, and the next launch repeats it. Storage rebuild and storage reclaim still hold the guard, because an explicit copy can run for hours.
- meowwolf is retired as a games source, and its static row is removed from the seed. Its Workday board carries no game roles.
- Workday fetching reads the provider's own job API first and falls back to the board page, so a page change does not lose the openings.
- The static-failure tool can park sources that keep failing and can plan a recheck for parked and no-jobs rows, so a dead board stops using every run.
- The container registration slice checks the route it inferred against the planned route and the read-back counts before it writes.
- The container image now carries the source-registry SQLite cutover tool, so an operator can seed and flip the registry offline from the deployed image. The tool reads the registry through the app's own loader and refuses to run when a bucket file is missing, the authority is not JSON, or the expected counts do not match.

### Notes

- No feed, saved job, note or synced row changes format. The same-origin Linux container, GHCR multi-arch image publishing and desktop localhost bridge compatibility stay as they are, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.
