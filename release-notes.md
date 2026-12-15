## [0.3.089] - 2026-12-15

### Changed

- Discovery: a finished run's report counts now follow the live registry view on every step that can move the split. The stored report is refreshed after discovery ends, after the fetch stage, and after the safe conflict automation, so it matches the app summary instead of keeping an older active and pending tally.
- Discovery: Admin live progress and the terminal report check read only the head of the discovery report instead of loading the whole file, and the full report download reuses a cached response for an unchanged report. Report files also put progress, outputs and failure details before the long candidate list, so a bounded read keeps them even when the report is large.
- Discovery: terminal cleanup skips full report work when the counts already match the registry or the run is still active. Report history cleanup no longer opens every stored file to find duplicates, so large histories stay quick to prune.
- Discovery: the jobs pipeline stops with a clear failure when discovery auto-approval or registry finalization fails. Before, it could wait out the ten-minute timeout before reporting the failure.
- Registry: the sources table cursor from a compact page response now uses the bucket-prefixed form the route expects, so the next page loads correctly. Discovery completion, pending restage and pending update now start the automatic registry sync push.
- Sync: a manual sync pull or push is refused while the jobs pipeline is running, with a clear message. The pipeline's own sync push is still allowed.
- Container: the container pipeline status now reports stalled and quiet child status, the same as the desktop bridge, so Admin shows the same warning in both deployments.
- Release checks: quarantine and date parsing helpers accept an optional current time, so their tests run against a fixed time. Normal calls still read the real clock as before.

### Fixed

- Pipeline: a source whose last fetch failed is no longer skipped as fresh by the incremental cache. It stays on the retry, circuit-breaker and quarantine path, so a failed board is not hidden as an empty source.
- Pipeline: a Scrapy group whose child boards all failed now marks the group as an error and retries it on the next run, instead of reporting an empty success and skipping it.
- Pipeline: if recording the pipeline finish fails, the active run and abort state are still cleared, so the next run is not blocked behind a stuck pipeline.
- Pipeline: a finished fetch report stamps its completion time after the lifecycle outputs and matches the task state, source policy and health baseline. The fetch source state is written before the terminal report, and the report is published before history backups, so readers never act on stale or half-finished evidence.
- Lifecycle: a running fetch or discovery row whose report has already finished is closed from that report as succeeded or failed, not marked orphaned. A child row of a live pipeline also stays with its parent until the parent closes it.
- Jobs: posted dates are filled in for more providers. GameJobs and Workday relative times such as "2 hours ago" become real dates; Google Sheets reads Added, Date Added, Date Posted and Published columns; Breezy reads published dates from its JSON feed; Pinpoint uses its published, posted or opened date instead of the deadline; and dates with a "UTC" suffix or a day-first form now parse correctly.
- Jobs: the lightweight feed keeps the fetched and first-seen timestamps, so freshness information is not dropped from the light feed.

### Notes

- No data format changed: feeds, saved jobs, notes and synced rows read and write the same as in 0.3.088. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.
