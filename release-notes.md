## [0.3.105] - 2026-12-21

### Availability sweep

- Known 404/410 rows are rechecked first: the availability sweep now checks rows that already have a 404/410 checkpoint before unchecked rows, including saved custom URLs with a definitive checkpoint. Dead rows no longer wait behind every unchecked row.
- A 404 or 410 after a redirect counts as closed: when a job URL redirects to another page that answers 404 or 410, the row now counts as definitively closed instead of staying unverified. Other redirect results still never close a row.
- Faster sweep that keeps up: the sweep runs availability checks in parallel and saves their results, checkpoints and feed changes in one step per sweep instead of rewriting the feed for each check. Per-domain pacing no longer blocks other domains while one waits, so the sweep finishes fast enough to keep up with the feed.

### Action Center

- "Source outcomes need review" warning: the warning now shows a short lead line, then one plain fact per line in groups: hard errors, zero jobs kept, skipped or excluded, other zero-kept sources that need review, and browser fallback. The counts, the Review / Retry failed / Dismiss buttons and the four-hour dismiss stay the same, and the lines stay readable on a phone.
- Hard-error warning at 3 percent: the Action Center warning and the pipeline fetch warning now fire when hard failed sources reach 3 percent of the sources in the last fetch, rounded up (36 of 1,180). One isolated hard error no longer triggers either warning.

### Notes

- No data format changed for feeds, saved jobs, notes or synced rows. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.
