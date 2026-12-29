# Changelog archive

Sections evicted from [`CHANGELOG.md`](CHANGELOG.md) by the five-released-section
clamp live here, oldest first: each new eviction is appended at the bottom. The clamp
keeps the install-facing file short; this archive keeps the evicted text instead of
deleting it.

The archive starts at **0.3.033**. Anything older stays in `git log`, which remains
the source of truth for that history, exactly as the changelog header says.

Do not edit a section after it lands here. New releases are added by
`python scripts/bump_version.py <next>`, which appends the evicted section.

## [0.3.033] - 2026-11-03

> This is a desktop rollup: it combines the changes that shipped to the container
> channel as 0.3.030, 0.3.031, and 0.3.032 with the performance work below, so a
> desktop install upgrading from 0.3.028 receives the whole set in one step.

### Added

- Umbrel users can again install and update Baluffo through Deathuman's private
  community app store. The store entry uses the same container image as other
  self-hosted deployments.

### Fixed

- The Admin page no longer stalls on its first call after a slow moment. Its startup request
  was cut off after 0.75 seconds while a healthy answer can take about a second, so the page
  fell back to "data delayed; retrying" on every navigation; it now waits up to three seconds,
  roughly triple the slowest answer measured on the box.
- The Ops tab badges no longer spend minutes recalculating while a run is active. The counts are
  read from the last completed scan and refreshed in the background, and a second copy of that
  work cannot start while one is already running; before any scan has finished the badges show
  as computing instead of holding the page.
- The source table reloads instantly after its first open. Building it used to re-normalize every
  registry row and re-derive the conflict groups on each open even when the registry had not
  changed; repeated opens now reuse that result until a registry or source-state file changes,
  and a registry with no removed sources no longer re-fingerprints every row's listing URL just
  to prove none match.
- Ops fetch statistics stay responsive during a run. The parts that only change when a fetch
  finishes are reused for up to 15 seconds, while the active-run status, alerts, and response
  timestamp are still read fresh, so an open Ops tab no longer pays about a second of history
  and registry scanning on every refresh.
- On installs that keep the registry in the app database, summary counts are reused until the
  registry actually changes, instead of rescanning it on every Admin and Ops poll.
- The Admin page no longer flips between "Bridge Reconnecting" and connected while the app is
  working normally. A slow storage-health read was being reported as the bridge going offline,
  which also put the page's connection banner on screen; that read now answers from a short-lived
  cached reading instead of waiting, and a single failed one is no longer treated as a lost
  connection.
- A storage-health request that cannot finish in time is answered with the last good reading,
  marked as possibly out of date for up to five minutes, instead of an error, so the Admin page
  keeps its storage numbers through a slow moment.
- The connection badge returns to its real state when a short reconnect finishes, instead of
  staying on "Bridge Reconnecting" with nothing behind it.
- A run can no longer sit silently for hours while another part of the app holds the job-feed update lock.
  While it waits, the log names the process holding the lock, and the run now ends with a recorded error
  after 20 minutes instead of waiting indefinitely; the limit can be adjusted in the container environment.
- A run that has finished collecting jobs can no longer sit on "Running fetch" for
  hours while it merges the results. If merging stops making progress, the run now
  ends with a recorded error instead of waiting indefinitely, and each phase is
  written to the log as it starts so a slow run can be told apart from a stuck one.
- A source that has stopped making progress is now given up on after 60 seconds of failed
  attempts, instead of holding the run for up to ten minutes. Runs finish sooner in the slow case,
  and no board that was still producing jobs is affected.

### Notes

- Distribution surfaces are unchanged. Each behaves as it did in 0.3.032:
  the same-origin Linux container,
  GHCR multi-arch image publishing,
  wildcard browser CORS allow headers,
  desktop localhost bridge compatibility.

## [0.3.038] - 2026-11-05

> This is a desktop rollup: it combines the changes that shipped to the container
> channel as 0.3.035, 0.3.036, and 0.3.037 with the performance work below, so a
> desktop install upgrading from 0.3.033 receives the whole set in one step.

### Fixed

- The Jobs page no longer waits on a full jobs-feed parse when its startup
  snapshot has to be rebuilt; the bridge reads only the rows that snapshot
  needs.
- Jobs sources that need a browser fallback now keep the rendered page instead of
  falling back to the original static shell, so dynamic boards can recover rather
  than reporting an empty or failed source.
- Opening the Ops tab no longer re-parses the task-lifecycle ledger twice per
  poll; the JSON read is cached against the artifact's file signature and
  refreshed by the bridge's own writes. The health response also hands its
  already-loaded task rows to the schedule summary instead of reading the ledger
  again, and a cached poll skips the stale-task repair scan.
- The registry-conflicts background refresh no longer parses the whole jobs
  feed. With the feed in SQLite it reads only the conflict sources through the
  `job_sources` index; otherwise it reads at most the first 10,000 rows of the
  JSON artifact. A truncated prefix is dropped and the conflicts are kept for
  review rather than suppressing boards on an incomplete job set. The Registry
  conflicts tab shows which path the refresh used, the rows read, and whether
  a prefix was discarded. A SQLite generation older than the newest source-state
  run raises a `sqlite_jobs_feed_stale` warning so stale job evidence is not
  mistaken for a completed suppression check.
- Availability changes written back to the jobs feed no longer read that feed
  twice.
- Source Policy review actions and the panel refresh no longer time out on a large registry.
  Review-only actions skip loading the full registry, and the conflict list is reused while the
  underlying registry and source data have not changed.
- Registry Conflicts no longer times out when its saved list is out of date. The panel shows the
  last saved list, or a short "building" message when there is none, while a fresh copy is
  assembled in the background, then updates itself.
- Closing the desktop window while a new page is still loading no longer shuts the app down
  mid-navigation; the pending close is cancelled when the replacement page boots.
- The Admin action center no longer raises its attention chip for a source probe that used its
  full time budget but settled, and reports page failures as outcome counts instead.

### Notes

- Distribution behavior is unchanged: the same-origin Linux container,
  GHCR multi-arch image publishing, wildcard browser CORS allow headers, and
  desktop localhost bridge compatibility all work as before.

## [0.3.039] - 2026-11-07

### Added

- The Admin Action Center now reports a failed browser-fallback probe, naming the stage, error type, sources needing browser fallback, and when the failure last happened. The item can be dismissed or copied into diagnostics.
- Ops fetcher diagnostics load only when their disclosure is opened, and reuse the same metrics request as the Dedup tab. An opened panel shows browser-fallback health and static deadline cuts.
- A completed Jobs pipeline now reports fetch-source failures and oversized sync snapshots as warnings instead of a clean run. The Jobs page says how many sources failed without treating the run as an error.

### Fixed

- Static fetches share one absolute source deadline across retries, redirect hops, and page batches, and each HTTP request has a hard total timeout, so a slow or trickling server cannot outlive its budget. A source that kept jobs stays a healthy partial result when a deadline cuts it; a source that kept none is reported as failed.
- Static deadline rows now preserve which clock fired (`request cap`, `source budget`, or `page-batch deadline`) in the fetch report and Ops view instead of collapsing to one generic timeout.
- The Jobs cache repairs a missing database index without discarding seen-job history, and a blocked database upgrade reports an error instead of hanging or silently clearing the cache.
- The browser fallback pool records the original launch or navigation error before the circuit breaker normalizes it, probes the browser after an environment-level failure, and closes a failed pool under the same lock before restarting.
- The Jobs page no longer labels a fetch-only warning as a source-sync problem; error, sync, and fetch outcomes keep their own messages.
- A run that cannot acquire the feed reconciliation lock now records the lock path, holder process, and wait limit in its failed report, so the timeout remains diagnosable after the live process is gone.
- A cached Ops summary refreshes when its browser-health, probe, or page-fetch sidecar changes, instead of serving the stale receipt until the cache expires.
- The Source Policy Review panel no longer times out or flips the bridge status to Reconnecting while its recommendations load on a large registry.
- Closing the desktop window now finishes cleanup within the five-second packaged target. The app waits two seconds for the bridge to settle, then stops even if the browser wrapper is still exiting, instead of waiting up to 20 seconds for a startup handoff after the window has closed.

### Notes

- Distribution compatibility is unchanged: the same-origin Linux container,
  GHCR multi-arch image publishing, wildcard browser CORS allow headers, and
  desktop localhost bridge compatibility continue to work as before.

## [0.3.040] - 2026-11-07

### Added

- Packaged desktop and container builds now record the commit and build time, and Ops Health and Admin show which build is running so an operator can confirm the deployed artifact without opening a shell.
- Container upgrades can be checked end to end with the new promote command: it restarts the compose stack and waits until Ops Health reports the expected version and commit.

### Fixed

- A fetch that finished reading exactly as its deadline fired no longer reports a timeout; only a request whose body was actually interrupted is treated as failed.
- A timed-out async fetch now cancels the request on its event loop instead of leaving it running after the caller has moved on.

### Changed

- Admin's first paint is now held to a hard 295 KiB budget. New first-paint weight must load on demand; the build fails instead of quietly growing the shell again.

### Notes

- Compatibility is unchanged across the same-origin Linux container, GHCR multi-arch image publishing, wildcard browser CORS allow headers, and desktop localhost bridge compatibility.

## [0.3.043] - 2026-11-09

### Added

- Ops can now inspect a legacy browser-fallback queue before it is read: a new diagnostic reports pages listed more than once, which copy will be kept, and parser-error rows that are not eligible for browser retry. It is read-only and never changes the queue.
- Admin now shows a per-table breakdown of the runtime database, so where a growing store spends its space is visible without opening a shell.

### Changed

- Browser fallback queue entries now say whether fallback was attempted, whether it supplied content, and why it was not attempted. A run-wide cooldown is recorded separately, so one breaker refusal is no longer mistaken for a refusal of every queued source.
- The runtime database now keeps only the newest 30 fetch runs and 30 days of per-source fetch detail, and compacts itself after pruning, so a long-lived install no longer accumulates every fetch report it has ever written. The compaction is bounded by time and free disk space and reports its outcome in storage health.

### Fixed

- Browser fallback queue rows now deduplicate by canonical page across source IDs, and `parse_error` rows outside the documented static-queue classification allowlist are excluded from new writes and legacy queue reads.
- Admin's runtime storage panel now loads once when startup hydration finishes instead of firing a second read, so it no longer stalls the panel when the bridge is still finishing startup work.
- Browser fallback can now reopen during a long fetch. When the cooldown refuses a fallback request, the app checks whether a browser can render again and, if it can, retries that request immediately instead of leaving every later source refused until the 30-minute window ends. The check runs at most once a minute, so a browser that is still broken is not relaunched for every source that asks for fallback.

- Static fetch diagnostics no longer count sources excluded before evaluation as zero-kept
  review entries. A targeted `--only-sources` run had reported every unselected loader as
  blank residue, turning one evaluated source into more than 1,600 phantom reviews.
- Game-role detection now keeps lighting artists, QA/test roles and narrative writer titles
  that were previously dropped, recovering roles from Housemarque, KRAFTON India, 2K Vegas,
  Scape, JustPlay, Beamdog, 2K and Cloud Chamber while still rejecting technical, content and
  marketing writers.
- SmartRecruiters boards that were registered with only a compact source identifier now fetch
  correctly, and their postings link back to the right company.
- Kojima Productions, Raven Software/Activision and Eidos Montreal cross-postings now merge into
  one entry with both source links, instead of showing the same opening twice.
- Distinct Epic, Riot and Scopely postings with different requisitions or work arrangements no
  longer collapse into one entry.
- Epic job links and Greenhouse job-detail links now count as provider identity, so distinct
  provider job IDs cannot merge solely on title and location.

- After a browser health probe confirms Chromium can launch and render, browser fallback reopens for the next run instead of keeping a stale cooldown from one failed page navigation.
- Browser fallback no longer queues static fetch failures a browser cannot repair, including DNS resolution, certificate/TLS validation, and exhausted time or failure budgets. Existing fallback queues are filtered when read, so those rows stop running after updating.
- Ops no longer repeats the app version in the health header; the header shows the running build separately.

### Notes

- Distribution compatibility is unchanged: the same-origin Linux container, GHCR multi-arch image publishing, wildcard browser CORS allow headers, and desktop localhost bridge compatibility remain supported.

## [0.3.048] - 2026-11-10

> This desktop rollup includes the fixes published to the container channel as
> 0.3.044 through 0.3.047, plus the desktop and Admin changes below.

### Changed

- Admin now uses the active fetch's live report while work is running, so progress and
  failure details update instead of showing the last published report.
- Admin loads its storage details only when they are used, and the storage read is bounded.
  The panel stays responsive while a fetch is running and shows the last good sizes when the
  disk is slow.
- Source maintenance now recognizes career boards served by supported ATS providers and can
  refresh or retire changed static sources only after the evidence and a working control pass.

### Fixed

- Finalizing a fetch preserves lock priority and finished rows if reconciliation is briefly
  busy, so a lock timeout no longer discards completed work.
- A failed availability update restores the same startup feed files that existed before the
  attempt, instead of leaving a new file behind.
- Linux browser fallback keeps Chromium's GPU work in-process, so browser fallback can render
  on hosts that block the GPU helper.
- Packaged desktop builds no longer exceed the startup size limit after the storage-panel
  change.

### Notes

- Existing jobs, saved jobs and notes are kept. The same-origin Linux container,
  GHCR multi-arch image publishing, wildcard browser CORS allow headers, and
  desktop localhost bridge compatibility all continue to work.

## [0.3.063] - 2026-11-15

> This is a desktop rollup: it includes the guarded delete that shipped to the container
> channel as 0.3.062, so a desktop install upgrading from 0.3.061 receives it in one step.

### Changed

- Deleting the retained pre-rebuild database now requires explicit confirmation and a fresh database check. The completed rebuild's generation must still match its counts and hashes, or, if a newer feed has superseded and removed it, the current published feed must match its own stored counts and hashes. A mismatch keeps the rollback copy in place, and Admin refreshes the freed-space summary after a successful delete.
- Automatic database storage reclaim now arms itself instead of waiting to be switched on. After upgrading, a host that never set `BALUFFO_RECLAIM_AUTO_ENABLED` runs one rehearsal — a validated copy that is measured and then discarded, never installed — and, when that measurement shows the free-space margin is adequate, automatic shrinking may start on its own once a run is safe: the database reads as bloated, the copy fits in free space, and no task or compaction is running. The Runtime Database Storage panel now says why automatic starts are allowed, and Rehearse, Run and Stop work as before. To opt out, set `BALUFFO_RECLAIM_AUTO_ENABLED=0` and restart the bridge: that blocks the arming rehearsal and every automatic start, while the manual controls keep working.

### Fixed

- Container images now record the commit and build time they were built from, so `/ops/health` reports the identity of the running image instead of the placeholder `unknown`; a local build without a stamp reports empty strings rather than a value nobody can check.
- The one-time delete of a retained pre-rebuild database now runs as a background storage-rebuild job. Admin starts it, can leave the page open, and polls the existing storage-rebuild status until validation and unlink finish; a duplicate start reuses the active run. Validation failure is terminal and keeps the backup. If the bridge restarts after the file was unlinked but before the delete journal was written, the next status read records the completed deletion without touching the live database or any other file.

### Notes

- The background-delete and reconciliation changes keep the same-origin Linux container, GHCR multi-arch image publishing, wildcard browser CORS allow headers, and desktop localhost bridge compatibility unchanged. Existing feeds, saved jobs, notes, and compatibility exports are preserved; the delete remains explicitly confirmed and feed-validated.
- Self-arming changes only when automatic reclaim may start, never what it does: a run still validates the database before installing anything, keeps the retained copy, and refuses every safety blocker. A host with `BALUFFO_RECLAIM_AUTO_ENABLED=0` behaves exactly as before, and every host can still rehearse or run by hand.
- The guarded delete keeps the same-origin Linux container, GHCR multi-arch image publishing, wildcard browser CORS allow headers, and desktop localhost bridge compatibility unchanged. Existing feeds, saved jobs, notes, and compatibility exports are preserved; the rollback copy is removed only after the operator confirms deletion.

## [0.3.064] - 2026-11-17

### Fixed

- Release builds type-check against the Playwright version the shipped lockfile pins. The desktop and Linux packages are built again from a release whose gates pass; nothing else in this release changes behaviour from 0.3.063.

### Notes

- The same-origin Linux container, GHCR multi-arch image publishing, wildcard browser CORS allow headers, and desktop localhost bridge compatibility are unchanged. Existing feeds, saved jobs, notes, and compatibility exports are preserved.

## [0.3.065] - 2026-11-17

### Added

- A desktop update that fails its startup check now has a **Repair install** action in the update panel. It restores the retained copy of the previous install or, when no usable copy is left, downloads the signed release again and rebuilds the install from it. Saved jobs, notes, attachments and other local data are kept, and the app reopens when the repair finishes.

### Fixed

- A desktop update that fails its startup check now stops the app it just launched before rolling back, then reads the restored install back from disk. If `ship\app\current.txt` or any file from the previous install is missing, the update reports a failed restore and keeps the rollback snapshot instead of leaving a half-restored folder that still answers some requests and then fails on the next module it loads. The updater also reports a specific restore failure rather than ending quietly in a failed state.
- Automatic database storage reclaim now actually arms itself. 0.3.063 described the self-arming rehearsal, but the pre-flight refused that first automatic measurement, so a host that never set `BALUFFO_RECLAIM_AUTO_ENABLED` stayed unarmed. The rehearsal now runs at startup from the configured data directory, and an adequate measurement starts the first automatic shrink once a run is safe. Setting `BALUFFO_RECLAIM_AUTO_ENABLED=0` still blocks the arming rehearsal and every automatic start, and Rehearse, Run and Stop keep working.
- Closing a completed repair result now keeps the panel closed on later launches. The panel reopened on every start because the dismissal lived only in the page; the dismissal is remembered, a newer repair result still opens, and the update check resumes after a dismissal so the repaired state clears instead of making every later launch look repaired.

### Notes

- The same-origin Linux container, GHCR multi-arch image publishing, wildcard browser CORS allow headers, and desktop localhost bridge compatibility are unchanged. Existing feeds, saved jobs, notes, and compatibility exports are preserved; a failed update keeps the previous install intact and relaunches it.
- Release preflight now runs `npm run test:frontend:packaged:update-path-rehearsal`, which updates an installed copy from a version that reports 0.0.9 and requires the relaunched bridge to answer `/ops/health` with `startupReady: true` over a complete installed tree, not just a reachable process.
- Release preflight now also runs `npm run test:frontend:packaged:update-rollback-rehearsal`, which publishes a target version the build cannot report so the real readiness check fails, then requires the rollback to stop the relaunched app, restore every previous install file, and bring the previous app back with `startupReady: true`.
- Release preflight now runs `npm run test:frontend:packaged:update-repair-rehearsal` and `npm run test:frontend:packaged:update-reextract-rehearsal`, which prove both repair paths against a packaged install: the retained-snapshot restore, and a verified download-and-rebuild that keeps `ship/data`.
- Release preflight now runs `npm run test:frontend:packaged:admin-reclaim-startup`, which starts a packaged install with an unarmed, bloated runtime and no browser, and fails unless the startup rehearsal arms automatic reclaim and a real automatic run begins without a Rehearse click.
- The dependency security gate now accepts the dev-only `knip` → `picomatch` ReDoS advisory chain by package until 2026-12-17, because no patched `picomatch` release exists yet and the chain is reachable only through the deadcode tooling, not the app, desktop package, or container image. Named advisories still need their own accepted id, and the acceptance expires on that date.

## [0.3.066] - 2026-11-18

### Notes

- Release preflight now runs the JavaScript dead-code scan, so an unused export fails the local preflight instead of passing it and then blocking the `main` or release-tag push.
- This release changes repository tooling only. The same-origin Linux container, GHCR multi-arch image publishing, wildcard browser CORS allow headers, and desktop localhost bridge compatibility are unchanged, and no app behavior, job feed, saved job, or note is affected.

## [0.3.068] - 2026-11-19

> This is a desktop rollup: it includes the changes that reached the container
> channel as 0.3.067, so a desktop install upgrading from 0.3.066 receives them
> in one step.

### Fixed

- Source sync now prunes the shard files a push replaces. The cleanup step reads the repository's manifest history, and that read discarded any response that was a list, so every push reported the retention window as unavailable and deleted nothing; replaced shards accumulated on the remote indefinitely. The history now arrives intact, so superseded shards are removed while the generations a pull may still be reading are kept.
- Admin stops reporting a WAL checkpoint that already succeeded. The storage warning followed the last maintenance record, and only a later maintenance attempt rewrote that record, so a database whose write-ahead log had been emptied by a vacuum, a rebuild or a bulk-delete checkpoint kept showing "WAL checkpoint could not finish" next to a log that no longer existed. The warning now follows the log's live size: it clears once the file is back under the checkpoint threshold, and it stays up when either the size or the threshold is missing, because an unmeasured file is not a fixed one.
- The storage panel quotes the sizes currently on disk instead of the sizes recorded before the last attempt, naming that attempt's own reading only when the two disagree. A resolved checkpoint no longer reads as a gigabyte log beside the database it was folded into.
- A checkpoint that completes outside the scheduled maintenance pass now updates the maintenance record: the bulk-delete and bulk-insert passes, a backup, an install, and a vacuum that leaves the log empty. The panel can no longer show a busy attempt that already finished, and the record carries the age of that attempt, shown as "just now" for anything under a minute instead of rounding to "0m ago".
- The Jobs page can rebuild a missing feed again. After an earlier successful full run, a lost or unreadable local feed left the page showing "Local jobs feed is missing or unreadable" because the repair request was refused as already completed. That request now rebuilds the feed when the local one is missing or unreadable, and still refuses to replace a feed the app can serve.

### Changed

- A browser failure that happens before any page opens now reads as "context creation" instead of being blamed on navigation, so a browser that never reached a page is described as one.
- When Admin cannot capture the browser's own error log, it says so: it names the module it looked for and the installed Playwright version, instead of showing an empty log file that reads like a browser with nothing to report.

### Notes

- Release preflight's packaged sync rehearsal now drives the atomic Git commit path a real push uses — branch head, blobs, tree, commit and ref update — instead of only the older single-file writes, so a rehearsal can no longer pass while the shipped push path goes untested.
- This release changes how source sync cleans up replaced shard files. The same-origin Linux container, GHCR multi-arch image publishing, wildcard browser CORS allow headers, and desktop localhost bridge compatibility all stay as they are, and no feed, saved job, note, or synced row changes.
- Release preflight now runs `npm run test:frontend:packaged:jobs-feed-recovery`, which seeds a completed pipeline and a successful report with no feed, then requires the real packaged Jobs page to rebuild the feed instead of dead-ending on the missing-feed error.
- This release also changes how Admin reports storage maintenance and how the Jobs page recovers a missing feed. The same-origin Linux container, GHCR multi-arch image publishing, wildcard browser CORS allow headers, and desktop localhost bridge compatibility all stay as they are, and no saved job, note, or sync behaves differently.

## [0.3.069] - 2026-11-25

> This is a rollup release: it gathers everything that reached `main` after
> 0.3.068 — the Admin reporting fixes first planned for this version, the
> storage, discovery and container-browser work that followed, and the desktop
> update-lock fixes.

### Fixed

- The probe-wave line in Admin no longer reads as a current all-clear. It showed a "clean" chip from whatever receipt was on disk, and the live container's came from a wave 16 days old, so a lane nobody had exercised looked verified. The row now prints when that wave finished and warns on a receipt older than a week or one with no finish time; a fresh wave still reads clean.
- A large database now gets the integrity check it used to defer forever. Above 64 MiB the live check was skipped for size, so "healthy" only meant writes were succeeding and nothing had ever read the file back. It is now verified in the background once a day, and the storage panel says when that last happened — or that it never has. A failed check marks the store unhealthy with the database's own error.
- A source whose browser fallback attempt was refused or blocked now records why. The row already said "browser fallback unavailable (cooldown active)" but not what closed the lane, so a run-wide cooldown read as an unexplained refusal; the cause is captured at the moment of the refusal and kept per attempt, so neither a later recovery nor a second failure in the same run rewrites it. A source that only recommended fallback, or whose page rendered with no jobs, is not stamped.
- Admin's fetch duration reports the middle of recent runs instead of their average. One long run, or a group of quick aborts, could move an average far from how long a run usually takes — the live container read about 50 minutes while its runs took around 2.5 hours. The card headlines the median, with the 90th percentile and the number of runs behind it underneath, so the figure can be checked rather than trusted.
- Admin's 7-day fetch success figure no longer turns an empty week into a total failure. With no run in the window it showed 0.0%, the same reading as a week where every run failed; the card now says the week was not measured and names the empty window, while a real 0.0% still means runs happened and all of them failed.
- Storage maintenance, a current-feed rebuild and a reclaim copy now appear as their own rows in Admin's Current Runs, with the state and age of the work instead of running invisibly. Starting a fetch, discovery, sync or pipeline while a rebuild or reclaim copy owns the database is refused, naming the running copy, and a second rebuild, compaction or retention pass is held or refused while a copy is being written, so nothing deletes rows out from under it. A reclaim copy also outlives the page that started it.
- Stale task rows are now closed by the lifecycle reaper. A row whose owning process is gone no longer sits active forever; it is finished through the same transitions a normal completion uses, so Admin stops showing work that nothing is running.
- Discovery results now reach the source registry through the registry's own merge instead of a direct pending-file write. A run that fails after discovery no longer loses the pending rows it found: they are restaged through the same merge, a board an admin deleted during the run cannot be resurrected, and a run can fill blank display fields without overwriting a fresher value another process owns. Conflicts and dropped rows are recorded in the run report.
- A registry merge that cannot get the lock is no longer dropped. The report waits in a retry queue drained on the next bridge start and when a discovery run finishes; the queue is capped at 25 entries and 2 MiB uncompressed, gzip-backed, with age and attempt limits and a marker so a crash mid-merge charges only the entry it was working on.
- Discovery counters in Admin are now stamped with when the shown values last moved, not when the run last touched them. A running pass that finds nothing new no longer makes unchanged counts look freshly updated, and a quiet stretch no longer makes them look stalled.
- Desktop update state writes are serialized across processes. A stale download-progress update can no longer overwrite a newer install status, so a completed install cannot fall back to "downloading".
- The desktop update, source registry and job-feed reconciliation locks now keep their lock file empty until the lock itself is taken. Writing a placeholder byte before locking put it inside the range the current holder had locked, so on Windows a waiting writer could crash with a permission error instead of waiting.
- The storage panel keeps its last complete table-size reading when a new one times out, reconciles capped table sizes so the rows still add up, and drops entries for tables that belonged to a database file that has since been replaced. Admin's health summary is also invalidated when the database is rewritten, so it cannot report health from before a rebuild.
- Container Chromium launches no longer trade one crash for another. Forcing the GPU path in-process replaced a GPU-helper crash with a browser crash on the first page, so the zygote is now bypassed only on root or container Linux; desktop Linux keeps its zygote and the sandbox it carries.

### Changed

- Admin's dashboard summary now reads storage and browser health directly, and ops diagnostics can probe the browser lane on demand instead of waiting for a run to exercise it.
- The Action Center names the recommended, attempted and failed browser-fallback source counts separately, and splits failures into environment-blocked and other causes, so "failed" no longer carries two different scopes.

### Notes

- This release is a rollup: Admin reporting and storage maintenance, the discovery registry merge and its retry queue, discovery counter stamps, the container browser launch fix, and the desktop update, registry and reconciliation locks. The same-origin Linux container, GHCR multi-arch image publishing, wildcard browser CORS allow headers, and desktop localhost bridge compatibility all stay as they are. No feed, saved job, note, or synced row changes format.

## [0.3.070] - 2026-11-26

### Fixed

- A maintenance pass started from Admin no longer reports the previous pass's start time. The task row was seeded from the last retention result, so a pass requested hours after the previous one showed a duration of hours and sorted below newer rows instead of appearing as the few seconds it took.

### Notes

- Alongside the maintenance-status fix, this release carries the provider-coverage, Admin diagnostics, storage, and support-bundle work merged since 0.3.069. The same-origin Linux container, GHCR multi-arch image publishing, wildcard browser CORS allow headers, and desktop localhost bridge compatibility stay as they are. No feed, saved job, note, or synced row changes format.

## [0.3.071] - 2026-12-03

### Fixed

- Admin no longer prints a running fetch's in-progress total as final output. The run row, the drawer's stat grid, the fetcher card, the run tooltip and the history trends all showed a live run's running total as "final output (deduped)"; the figure now stays a running total until the run closes, and the same payload reports a final only once it has settled.
- A finished fetch reports the same final count in its summary and in its detail row. The number resolves in one order everywhere: the deduplicated count first, then the legacy final alias, then the unique-output alias, then a positive raw count, with an explicit zero kept as a real answer instead of being read as missing.
- A run that carries rows from an earlier run reports them beside its raw count instead of as "Final output: 0 (deduped)". The detail tooltip and the fetcher card had the mirror-image problem, one printing a raw total as the deduplicated final and the other showing a seeded run as zero final output, and a run's rows that still need review are reported separately rather than folded into either number.
- Source statuses are counted once for the terminal report and the live Ops summary. Only ok, error and excluded rows enter a bucket, so a running or blank row no longer counts as successful and the two surfaces no longer report different totals for the same run.
- A fetch that fails during setup, during source execution or during finalization now leaves a terminal report naming the reason instead of an orphaned fetch. A crash before finalization is named a pipeline failure rather than a finalization failure.
- When that failure report itself cannot be written, the original pipeline error is kept instead of being replaced by the write failure.
- A terminal fetch summary stays truthful when its sidecar report is missing or stale: a matching terminal task artifact now owns the completed-fetch heartbeat ordering, with a bounded fallback to the report prefix when the sidecar is absent or stale.
- Portable builds publish atomically. The release ZIP, the build-cache entry and the "latest" mirror are each staged beside their destination, checked, then moved into place, so a failed or interrupted build can no longer leave a missing or truncated archive. A run that crashes mid-publication is recovered on the next build, and two builds starting at once queue behind a lock instead of interleaving their staging folders.
- Portable builds no longer include generated Playwright browser-cache `debug.log` files, so the ZIP and extracted app no longer carry a multi-megabyte diagnostic log that was never used at runtime.
- The packaged first-run smoke now proves the crawler libraries, not only the desktop app. The lane runs the executable's child-script mode against the portable's own `ship/app/runtime-bootstrap` runner, launches the bundled Chromium to render a local page, and fails the release unless the bundle carries Scrapy 2.20.0 and Playwright 1.65.3 and the rendered page executes its JavaScript instead of only downloading it.
- A fetch report now carries the crawler's `playwright/*` counters and its Scrapy version, so a browser request that falls back to a plain download shows up in the report as zeroed counters with whether the browser was requested and enabled, instead of looking clean.
- A failed fetch now records the run whose output it kept, so the next run can still say whose jobs it carried forward instead of losing that link. The identity is read from a bounded prefix of the previous terminal report — a report that was cut short can still name the run — and from the summary sidecar when that report is missing; when neither record names the run it kept, it stays empty rather than naming a run that does not exist.
- A fetch that fails after it already replaced the feed no longer reports that the feed was untouched. The failed report's changed-output flags now follow the files that actually landed, so a crash between the full report and its light copy is attributed instead of hidden, and a failure before any write still reports both as unchanged.
- Admin's drawer failure line and the run row's failed cell for a failed fetch now name the earlier run whose feed survived, beside the failed-source count they already showed, so a failed run no longer leaves you guessing whose jobs are still on screen. Only a failed fetch gets the sentence, so a completed run that carried an earlier feed forward gains no failure line.
- A fetch that fails now prints the preserved run and its start time on its terminal line, matching what its report already recorded, instead of a bare yes or no. A failure whose report cannot be written still prints unknown, and one that kept nothing still prints no.
- Copying a failed fetch's diagnostics now includes the earlier run whose feed survived, not only the failure line. The copied report names that run with its start and finish times, drops a timestamp it cannot read instead of printing unknown, and carries no run for a completed fetch, a failed pipeline run or a failed discovery run.

### Changed

- The fetcher now installs Scrapy 2.20.0 and the resolver stack that release brings, Playwright 1.65.3 with the browser build it expects, and Pydantic 2.14.4 with pydantic-core 2.50.5. The browser-scraping bridge stays at 0.0.46, which still resolves against Scrapy 2.20.0.

### Notes

- The same window carries maintainer tooling work: Ruff 0.17.6 for linting, coverage 7.18.0 pinned beside pytest, and one pinned test-tool list every CI lane installs instead of resolving whatever is latest. Structural tests now refuse to delete local build output that tracked docs still cite, the checkpoint log is written with LF endings, and a few documentation corrections landed. None of it changes app behaviour.
- Two limits stand, and this release does not fix them: the portable app runs Scrapy sources from its own `ship/app/runtime-bootstrap` layout, not from the outer `_internal` layout the launcher defaults to, and turning on browser fetching still serves the page over plain HTTP, though the fetch report now exposes the `playwright/*` counters and whether the browser was requested and enabled, which makes the fallback visible. Treat a source that needs a rendered page as static until a fix lands.
- The same-origin Linux container, GHCR multi-arch image publishing, wildcard browser CORS allow headers, and desktop localhost bridge compatibility all stay as they are. No feed, saved job, note, or synced row changes format.

## [0.3.076] - 2026-12-06

> Desktop rollup: this section restates the desktop-facing changes from 0.3.072–0.3.074, which shipped to the container channel without a desktop release, together with the changes in 0.3.076.

### Fixed

- A source that asks for the browser is no longer fetched over plain HTTP. A browser-requested start page now renders in the bundled browser instead of being downloaded by the plain HTTP downloader with every browser counter at zero, and a crawl whose page never renders fails the packaged lane instead of passing.
- When the crawler cannot load its browser module, the source is recorded as `browser_unavailable` with no pages fetched and stays out of the browser fallback queue, instead of being downloaded as static HTML and reported as a site failure that re-queues it for the browser it never got.
- The crawler runs one Scrapy source tree. The packaged runtime-pins lane now runs the same active version tree the app runs instead of the `ship/app/runtime-bootstrap` copy, and startup repair no longer fills a version tree's crawler sources from that copy; the copy keeps only the files the runtime-bootstrap mirror owns, so a repair can no longer mix two builds' crawler code, and a version tree that loses its Scrapy runner now fails its health check and rolls back at startup instead of reporting healthy.
- Startup events no longer overwrite each other when the launcher, the app and the browser write at the same time. Appends to the startup journal are serialized across those processes, so the readiness row is written whole instead of occasionally containing a partial row.

### Changed

- Every desktop release file is now named from one checked-in list: the portable ZIP, the ship recovery ZIP, the Windows and Linux update manifests and the Linux AppImage. The Windows channel workflow writes the ship recovery ZIP itself, and the release workflow still uploads and verifies all five assets together, so a rename cannot leave one build step writing or uploading an older name.
- A release now waits for every kind of build before it appears. The Windows files, the Linux AppImage and the container image all have to finish before the release is published, so a release can no longer go public with only its Windows files when another build failed.
- The Umbrel app-store entry for an update now describes the update being installed instead of the previous release, so installing Baluffo through the private app store shows what changed in the version on offer.
- The container image no longer ships the repository's development tooling apart from the one import the running app reads, so only that import can still change it.

### Notes

- The same-origin Linux container, GHCR multi-arch image publishing, wildcard browser CORS allow headers, and desktop localhost bridge compatibility all stay as they are. A mismatched Scrapy or Playwright install is refused like any other missing browser, and no feed, saved job, note, or synced row changes format.
- The Linux container image builds again. The browser component used by the packaged browser checks needed a system library the image was not installing; that fix is container-only and does not change desktop behavior.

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

## [0.3.082] - 2026-12-12

### Changed

- This release carries the 0.3.081 changes under a new version string, so the Umbrel store offers them. The 0.3.081 image was rebuilt as `0.3.081` after it had already been published, and an install that already reports 0.3.081 is never offered that same version again. The code and the behaviour you see are the same as 0.3.081; only the version string and the image are new.

### Notes

- Compatibility is unchanged. Feeds, saved jobs, notes and synced rows keep their format. The desktop localhost bridge compatibility and the same-origin Linux container behave as before, GHCR multi-arch image publishing is unchanged, and no wildcard browser CORS allow headers go to arbitrary external origins.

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

## [0.3.084] - 2026-12-13

### Changed

- This release carries the 0.3.083 changes under a new version string, with no application code change. The 0.3.083 arm64 image build failed, so the `:latest` image tag stayed on 0.3.082. The code and the behaviour you see are the same as 0.3.083; only the version string and the image are new.
- The container image now builds each platform on its own native runner and joins the two images into one multi-architecture index. This is the first release built that way. The image contents and the runtime behaviour are the same.

### Notes

- No data format changed: feeds, saved jobs, notes and synced rows read and write the same as in 0.3.083. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.

## [0.3.085] - 2026-12-14

### Changed

- Admin registry: the sources list now pages through every pending row. Before, it stopped at 500 rows per bucket, so 277 pending rows could not be read at all. Each page keeps the same shape, and the response carries the total count.
- A manual approve is now as strong as an automatic one. The load-time duplicate demote used to protect only rows that the discovery run approved, so the same decision made by a person was demoted in the very publish that made it. A row whose board host is already served by another active provider row is still demoted, exactly as before.
- Discovery: a guessed careers path (`/careers`, `/jobs`, `/join-us` and the same family) is now checked once before it is probed. A path that answers 404, 410, a block, or a redirect to another host is dropped and remembered instead of probed, and a path that already settled never comes back.
- Discovery: a page on a platform profile (itch.io, LinkedIn, Facebook, Instagram, X, YouTube, Behance, ArtStation, GitHub Pages, Notion, Linktree, Google Sites) is never queued as a studio board. Measured on 500 saved browser-queue rows: the probe failing share fell from 6.56% to 0.91% and all 22 recovered boards were kept.

### Notes

- No data format changed: feeds, saved jobs, notes and synced rows read and write the same as in 0.3.084. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.

## [0.3.086] - 2026-12-14

### Changed

- Discovery: a pending board is now checked again once its last check is more than a day old. Before, the app trusted one check from the day the board was found, so a board that was empty or unreachable then stayed pending for weeks even after it started to advertise jobs.
- Discovery: a board that answers with a block (403, 429, 451) or a network error is not retried for 24 hours. A busy server no longer costs a check on every run.
- Discovery: a board that was parked because a duplicate was suspected now only waits behind that duplicate. When the fresh check shows jobs and nothing else objects it can go live; when a real duplicate of a live board exists it stays pending for review.
- Discovery: each run re-checks at most 40 of the oldest pending rows, so one run never walks the whole pending list. The limit is the `pendingReprobePerRun` setting.

### Notes

- No data format changed: feeds, saved jobs, notes and synced rows read and write the same as in 0.3.085. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.

## [0.3.087] - 2026-12-14

### Changed

- Jobs: a new djinni.co source reads the game-development directory from its JSON-LD listing, so those openings join the feed.
- Admin: the operations history rows on a phone keep their values. Two source-card rules no longer hide the run name, status, time and detail as blank strips.
- Discovery: the run report, the log line and the fetch stats count the registry rows the app shows. A run that ends after the safe conflict automation now reports the same active and pending counts as the registry tab.
- Discovery: a pending row that cannot make a request is settled once with its reason instead of costing a probe every 24 hours. A row that fails the same HTTP way twice settles, and a first block waits 48 hours before the next try. Known bad shapes are no longer stored: Larian gets a Greenhouse API URL and CrazyGames uses its Recruitee host.

### Notes

- No data format changed: feeds, saved jobs, notes and synced rows read and write the same as in 0.3.086. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.

## [0.3.088] - 2026-12-14

### Changed

- Discovery: a source that read its board from the seed's own URL, from a directory feed, or from a GameDevMap recovery or rendered page now keeps that evidence label. Before, the merge dropped the label, so the row lost the recorded reason it was found.
- Discovery: the active and pending counts in a finished run's report now come from the same live view the app summary reads, taken when the run ends. If the split moves after the publish, the report no longer keeps a different tally.
- Release notes: the notes on the release and in the Umbrel app store now come from the changelog section of the version being shipped, and the check compares the text of the notes, not only the heading. An update can no longer offer an empty or older note.
- Release checks: two checks that failed at random now fail only for a real cause, so a red build means a real problem. One shared its fake clock with other threads in the same test process; the other read a list of active watchers that another test could leave set.

### Notes

- No data format changed: feeds, saved jobs, notes and synced rows read and write the same as in 0.3.087. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.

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

## [0.3.090] - 2026-12-15

### Added

- One-time retirement tool: a checked command retires the active sources that are already stuck at seven or more consecutive failures. It prints the plan first, requires the expected count before writing, backs up the state and registry files, and reads the result back. Use it only for the existing stuck rows; new failures use the automatic retirement rule.

### Changed

- Admin: on phone-width screens (520px and narrower), Operations History run rows show as stacked cards. Each value has its own label (Type, Status, Duration, Progress / Summary, Failed, Finished, Actions), rows grow to fit their text, and older-run rows no longer shrink inside the scrolling list. Before, the squeezed five-column layout with a fixed row height clipped or blanked values, especially with larger text.
- Sources: a source that keeps failing after a long quarantine now leaves the active pool. The rule is general: the effective quarantine must be at least 24 hours and the source must fail once more than its failure threshold. Static sources use six failures and seven days, so they retire at seven consecutive failures; the default provider rule stays at three failures and three hours and never retires. A retired source moves to hidden pending with its reason and failure evidence, and a normal approve restores it. Discovery cannot silently re-add it in the same run.
- Fetch report: a fetch run now reports real source coverage next to the existing totals. The active registry rows reconcile to fetched ok + failed + skipped by policy + pre-filtered, with skip reasons grouped and per-adapter counts included. Provider detail rows now keep their source identity, so rows fetched inside a provider family and provider-derived static rows count in the right bucket. Existing report fields and the Admin screens stay compatible.

### Fixed

- Pipeline: a static source skipped by the 12-hour empty-result window no longer has its next eligible check pushed forward by that skip. The window now expires on schedule, so a source that looked empty is checked again at the right time instead of waiting through repeated skip extensions. The 12-hour rule stays because the live run saved about 17.7 minutes of source fetch time while only 19 of 1,109 refetched empty rows regained jobs.

### Notes

- No data format changed: feeds, saved jobs, notes and synced rows read and write the same as in 0.3.089. The fetch report adds optional coverage and retirement fields, and retired rows use the existing hidden pending bucket. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.

## [0.3.091] - 2026-12-16

### Changed

- Sources: the app now retires stuck static sources by itself at the start of every fetch run, before it fetches anything. An active static source retires when it has failed at least 7 times in a row and its quarantine has been open for at least 24 hours. This is the same retirement rule as 0.3.090, now applied automatically, so the one-time manual retirement step from the 0.3.090 notes is no longer needed. A retired source moves to hidden pending with its failure evidence, a normal approve restores it, and discovery cannot add it back in the same run.
- Fetch report: a run now reports the sources it retires, with counts and source IDs in the report summary, the summary file, the command-line output and failed-run reports. A failed run keeps the retirements that happened at startup visible instead of hiding them. The existing retirement command still works and uses the same rule as the app.

### Notes

- No data format changed: feeds, saved jobs, notes and synced rows read and write the same as in 0.3.090. The fetch report adds optional retirement count and source ID fields for sources retired at startup, and retired rows use the existing hidden pending bucket. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.

## [0.3.092] - 2026-12-17

### Fixed

- Sources: active static sources that duplicate a provider board now retire after repeated failures even when their quarantine has expired. Retired sources also keep their retirement reason when a later zero-job check hides them again.
- Sources: Workable boards are fetched one at a time with a short gap, and the app waits when Workable asks it to retry. A run now reports how many boards failed and how many hit the rate limit instead of calling the whole provider clean.
- Sources: browser fallback starts and launches have time limits, so a hung browser start no longer blocks a fetch run, and a failed start releases its driver lock.
- Sources: static scrapes with retries now get enough child-process time for every attempt instead of being cut off after the first pass.
- Google Sheets: when one Google CSV address refuses access, the app tries the other public Google CSV addresses before giving up. The Jobs page fallback also tries the alternate address and reads headings such as Studio and Job Title.
- Discovery: seed sources for 8i, Triotech, High Moon Studios and Halo now use verified career pages, and discovery accepts real two-character tenant names such as `8i`. Seed rows also use the six verified career-page repairs for Offroad Games, Rebellion, MagicLab, ZeniMax Online Studios, AppLovin and Heart Machine.
- Admin: added a sheet cleanup action that reports which source rows would change before anything is written, applies only when the expected active and pending row counts match, backs up the data first, verifies the result, and restores the backup on failure. It removes dead-sheet metadata and outdated sheet labels, applies verified URL fixes, and skips a fix when the target already belongs to an existing or shared board. The offline cleanup tool uses the same locked cleanup core, and the admin route stays dry-run by default (it no longer requires an admin token since the Unreleased token removal).
- Admin: the app now runs the same sheet cleanup by itself once at startup when the registry uses JSON storage, with expected counts computed from the live rows instead of a saved snapshot. It does nothing and writes nothing when there are no rows to clean, holds a hard time limit so a failure cannot block startup, and records one Operations Activity entry with the row counts only when rows change. Duplicate URL fixes for Offroad Games, Rebellion and AppLovin are skipped and their URLs stay unchanged; the Robot Squid URL also stays unchanged.

### Changed

- Discovery: the retired game-studio directory sheet is removed. The sheet directory stage now runs only when a sheet ID and tab ID are configured, and seed rows no longer carry Google Sheet links or old sheet labels.
- Discovery: seed rows now use the current curated-seed labels for discovery method and evidence instead of the retired sheet labels.
- Admin and storage: registry summaries now count hidden pending sources from the saved row metadata, so the summary matches the real rows. Missing review-state files are created empty on startup, and existing review-state files are left untouched.
- Tests: the retirement regression test now checks the 557 static failure rows directly, so the suite passes on machines without Playwright installed.

### Notes

- No data format changed: feeds, saved jobs, notes and synced rows read and write the same as in 0.3.091. The startup sheet cleanup runs once when the registry uses JSON storage, stores a backup beside the registry data only when rows change, and leaves a no-op untouched; the admin sheet cleanup action remains optional and dry-run by default. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.

## [0.3.093] - 2026-12-17

### Fixed

- Jobs: BambooHR boards that redirect to BambooHR's own marketing site no longer add non-job rows. The parser accepts only real job links on customer boards, rejects BambooHR's own site, and ignores navigation, signup, login and marketing pages. A malformed BambooHR API response now reports an error instead of an empty board.
- Jobs: BambooHR API rows now read the alternate location fields, turn the location type into Onsite, Remote or Hybrid, fill the work type, and use the board's site name instead of its hostname as the company.
- Jobs: the Game Jobs board now reads its full RSS feed instead of only the three homepage cards. It parses the title, company, location and contract type, recovers the company from the description when needed, keeps game art roles, and marks a failed feed read as an error so a short outage cannot remove existing rows.
- Jobs: company names that are only an applicant-tracking hostname, such as a studio's BambooHR address, are repaired to a readable studio name. Duplicate rows now prefer the readable company name.
- Jobs: a cleanup pass at the end of each refresh drops known non-job rows from BambooHR marketing pages and Game Jobs navigation or tagline cards, and repairs hostname company names. The availability pass marks existing non-job rows unavailable, so a normal refresh clears them without a host command.
- Jobs: the static noise filter now rejects these non-job provider rows before they reach the feed.

### Changed

- Tests: added regression tests for non-job row cleanup, hostname company repair, BambooHR link and API parsing, the Game Jobs RSS feed, and the finalize cleanup pass.

### Notes

- No data format changed: feeds, saved jobs, notes and synced rows read and write the same as in 0.3.092. Existing bad rows clear on the next normal refresh after the update; no host command is needed. The page count near 8,965 is the feed size divided by four rows per page, not a separate source of 8,965 jobs. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.

## [0.3.094] - 2026-12-18

### Fixed

- Jobs: the automatic startup sheet cleanup now finishes inside its 15 second limit on a large registry with about 4,000 rows and 461 sheet-tagged rows. It prepares the matching lookup once, copies only changed rows, and applies the result under one write lock. It still backs up first, checks the read-back, restores the backup on failure, writes nothing on a no-op, and records one Operations Activity row when rows change.
- Admin: a failed or timed-out automatic sheet cleanup now records one failed Operations Activity row, so the failure is visible in Operations. If the deadline passes after the save or the read-back check, the backup is restored.
- Jobs: the remaining junk feed rows are rejected at parse, cleanup, duplicate-check and page-gating time. This covers cookie and legal rows, talent-community and apply or navigation links, news and menu titles, non-English menu text, and raw web addresses. Real jobs survive, including titles that contain "API", job links under section paths, and German Personio, Valve and CyberAgent listings.
- Jobs: location values that contain page or site text, summaries, navigation, or invalid short country codes are blanked during parsing and final cleanup instead of being kept as a city or location.
- Jobs: Game Jobs rows recover the studio name from the job description or fall back to "Unknown" when the company label is only a generic studio description, such as "Mobile Games Studio", "AAA Studio" or "Unannounced Game".

### Changed

- Release checks: ordinary fix commits on a released version no longer need a version bump. The version number and changelog change only in the release commit. The version check still protects an already-bumped version that has not been tagged yet.
- Tests: added regression tests for live-sized startup cleanup, cleanup failure and timeout visibility, backup restore after a late timeout, junk title and link rejection, location cleanup, Game Jobs studio recovery, existing live bad rows, and the version gate rule.

### Notes

- No data format changed: feeds, saved jobs, notes and synced rows read and write the same as in 0.3.093. Once this build is running, the next app start runs the startup sheet cleanup by itself, and the next normal refresh clears the remaining junk rows, locations and studio labels. No host command is needed. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.

## [0.3.095] - 2026-12-18

### Added

- Operations: each completed Jobs pipeline or standalone jobs fetch now runs a data-quality check on the published jobs feed. It counts non-job titles, junk locations, hostname company names, duplicate rows, blank countries, Unknown countries, and empty location summaries, with counts, percentages and up to three examples for each issue. The check records one row in Operations History, and the latest result is available as `dataQuality` in the health payloads. A feed with no issues is clean; issues below the bad limits finish with warnings; a severe issue at or above 5% of rows, or a metadata issue at or above 25% of rows, marks the check bad; a failed or timed-out check is recorded as failed.

### Fixed

- Sources: Riot Games now uses its canonical Greenhouse board and 11 Bit Studios uses its canonical Recruitee board in the default registry. The legacy static career-page rows for both studios are retired and recorded with a pointer to the replacement board. Existing JSON registries receive the change once at startup through a backup-first migration that verifies the read-back, restores on failure, refuses corrupt or conflicting storage, records a completion marker, and leaves later manual edits alone. No host command is needed.
- Jobs: the automatic startup sheet cleanup now loads and plans the registry once, shares metadata reads between active and pending rows, saves only changed sheet fields, and checks its deadline during planning. A save whose read-back check finishes after the deadline is kept instead of restored, and its Operations timeout row is corrected to show the completed result. A registry with 317 sheet-tagged rows now finishes inside the 15 second limit. Regression tests cover that slow path and a failed metadata write that keeps the old state.

### Notes

- No data format changed: feeds, saved jobs, notes and synced rows read and write the same as in 0.3.094. On the first start after the update, the one-time source registry migration runs before sheet cleanup; the first completed pipeline or fetch run writes the new data-quality sidecar. Health payloads gain the optional `dataQuality` field. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.

## [0.3.096] - 2026-12-18

### Changed

- Registry and Admin: each logical registry operation now shares one read and save cache instead of loading the same registry several times. Slow reads and reconciliation retries run outside the registry write lock, so concurrent operations no longer wait on each other; saved rows and conflict decisions stay the same. This speeds up Admin registry actions, discovery updates, startup seed checks, automatic sheet cleanup, retirement checks and sync summaries.
- Tests: provider test data now includes partial family failure details so partial-family diagnostics stay covered, and the packaged runtime-pins smoke now uses a job-detail URL for its sample job so the zero-entry loader check accepts it.

### Fixed

- Jobs: most loaders now report an error instead of success when they process zero entries. Static sources with no jobs and no confirmed-empty result, crawler runs with no jobs, and real content adapters that return no entries now fail clearly, so an empty or broken source is not shown as healthy.
- Jobs: social feeds and custom script loaders keep their existing exemption from the zero-entry failure rule because they filter their own rows or keep the old contract. Other content adapters still fail when they process no entries.
- Jobs: dead listing pages always report an error. Plugin, generic and shared static flows set the same error status and message, and the registry and health views show the same broken reason instead of a dead page looking successful or healthy somewhere.
- Jobs: stale success, healthy and last-fetch-kept-jobs fields on a dead listing are now replaced in every view. Reports, registry rows and health rows use one normalizer, so a dead listing shows error, broken and dead listing page consistently.
- Jobs: dead listing rows with an old last kept count now use the current kept count to decide the page is empty. Health, registry and state views all show the dead-listing error and zero kept count, even when an old count remains on the row.
- Jobs: task updates now copy the task and run state while holding the task lock, then release that lock before writing task files. Slow disk writes no longer hold up the rest of the pipeline, and concurrent writes stay ordered.
- Workable: boards that answer with HTTP 429 Too Many Requests now get a per-board cooldown and are skipped on the next run while other boards in the same family keep running. Diagnostics show a partial family status when some boards fail or cool down, while the family can still finish with jobs from healthy boards and the failed boards stay visible.
- Workable: the cooldown skip reason is now the same for "Too Many Requests" and "HTTP 429" error messages, and the reason is saved with source state so it survives a restart. Operators see the same explanation before and after a reload.
- Static sources: browser fallback now follows one policy. The 403 fallback stays, sources in cooldown are skipped, and the browser never starts for DNS errors, TLS certificate errors, HTTP 5xx responses or JSON API URLs. A single 403 or 429 failure can no longer retire a source by itself.
- Static sources: browser fallback now uses the configured cooldown duration instead of a fixed default, and a multi-page source run allows only one browser fallback. Later pages in the same run skip the browser with a clear reason.
- Static sources: the one-browser-attempt rule for a source run now also covers the rendered page-data capture path and uses one common check across all fallback paths. After any path uses the browser, later pages and paths in that run skip it.
- Sources: HTTP 5xx detection now uses one shared check for browser fallback, retirement decisions and failure classification. Common real messages such as "Request failed with 500", "HTTPError: 502" and "upstream returned 503" are recognized as server failures, so they do not start the browser or receive the wrong failure class.
- Sources: the shared HTTP 5xx check also recognizes more response shapes, including "HTTP response 500", "upstream: 503" and "Error 500", so these errors are handled the same way by fallback, retirement and failure classification.
- Sources: static plugins that return real jobs no longer fail when they omit plugin metadata. A plugin with jobs reports success; a plugin with no jobs still reports an error.
- Sources: astragon's duplicate apex listing is retired in favor of its canonical www row, and Critical Reflex moves from its generic static page to its BambooHR board. The default registry and a one-time startup migration apply this change; the migration backs up state first, verifies the read-back, restores on failure, refuses corrupt or conflicting storage, records tombstones and a completion marker, and is a no-op after it succeeds.
- Registry migration: the astragon and Critical Reflex startup fix now runs through the same shared migration engine as the Riot Games and 11 Bit Studios cutover. Backup, read-back verification, restore on failure, tombstones, markers and repeated-run safety now use one code path.

### Notes

- No data format changed: feeds, saved jobs, notes and synced rows read and write the same as in 0.3.095. The registry data fix runs once at startup for existing JSON registries and is skipped after it succeeds. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.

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

## [0.3.098] - 2026-12-19

### Added

- Location lookup: added a shared tracked city-country lookup used by Google Sheets rows and by scraped provider and static rows. It covers common game-industry cities, regions, aliases and country codes, so a city-only row fills a country only when the lookup or the location text justifies it.

### Changed

- Location parsing: cleaned parsing across Google Sheets and provider, static, social and structured source adapters. The parser handles `City, Country`, `City, State, Country`, `City, ST`, hybrid and onsite and remote qualifiers, and rejects company names, careers-page text, site navigation and other non-location text.
- Location rules: US state and Canadian province codes now win over unrelated city-country guesses in a `City, ST` pair (for example Paris, TX; Dublin, OH; Athens, GA; Cambridge, MA; Troy, MI; and Richmond, BC), while explicit country matches such as Delft, NL and Vancouver, CA still resolve to the country.
- Remote rules: a pure Remote value no longer stores "Remote" as a city or country. It leaves city and country blank, sets work type Remote, and uses the summary "Remote". Country-qualified Remote values keep the justified country and show "Remote, US" or a similar summary. Hybrid and onsite values keep their real city.
- Unknown and placeholder cleanup: "Unknown" and "N/A" no longer appear as country values or in summaries, and "Remote" is no longer stored as a city or country. Pure Remote rows keep a "Remote" or country-qualified summary. A blank stays blank, and the cleanup no longer invents a country for an unresolved city.

### Fixed

- Published feed cleanup: finalization now re-cleans location fields for every published row on each run, including rows refreshed during the final commit. The cleanup is idempotent: a second run leaves the same rows unchanged. On a copy of the live snapshot of 39,280 rows, the first run corrected 5,547 rows and a second run corrected none. Unknown countries went from 29 to 0, Remote pseudo-countries from 262 to 0, empty summaries from 3,764 to 2,948, and "Remote, US" summaries rose from 0 to 1,436.
- Adapter location fixes: BambooHR summaries use the normalized country, Teamtailor JSON-LD keeps Delft in the Netherlands, Djinni remote rows stop using "Remote" as a country, static detail pages no longer invent Japan for Tokyo or "Unknown" for missing countries, and social, Google Sheets and static card parsers use the shared location rules.
- Location noise: page text, company and studio names, navigation words and platform words that leaked into cities are removed or blanked more consistently, while valid multi-city values, compound city names and regional names stay intact.
- Regression coverage: added lookup, parser, adapter and finalization tests for the shared lookup contract, state-code collisions, Remote country handling, blank and Unknown rules, and idempotent cleanup of a dirty published snapshot.

### Notes

- No data format changed: feeds, saved jobs, notes and synced rows read and write the same as in 0.3.097. Existing published rows are cleaned automatically on the next run, and later runs keep the cleaned result. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.

## [0.3.099] - 2026-12-19

### Added

- Automatic daily backups: the app now backs up its runtime data by itself once a day, at startup or after a successful pipeline run. Each backup includes the app database, registry, runtime state, schedule configuration and local user data, with a hashed manifest and build details. SQLite data is copied through the online backup API and checked before the backup is kept.
- Backup retention: automatic backups keep the newest 7 daily backups and 4 weekly backups, so recent recovery points stay available without filling the disk. Applied pre-change backups older than 30 days are pruned automatically.
- Backup list and restore API: administrators can list automatic backups and restore a verified backup through the bridge API. Restore requires explicit confirmation, refuses while a task, pipeline or storage rebuild or reclaim is active, verifies the manifest SHA-256 checksums and SQLite integrity, and restores both app files and local user data.
- Admin backup controls: the Admin Storage panel now shows available automatic backups with their details and offers a guarded restore action, including clear status while a restore is prepared or refused.

### Changed

- Retirement backups: backups taken before retiring data now use the verified SQLite online backup API instead of copying the database file directly, with an integrity check before the backup is accepted.
- Task history cleanup: terminal task cleanup now runs on every cleanup tick, even when no active row is stale, so finished task rows do not wait for an unrelated stale task before being compacted.

### Fixed

- Orphan task rows: terminal orphan progress rows are now closed, and orphan crash rows are kept for 24 hours so they remain visible for troubleshooting before cleanup. Terminal task history is trimmed to the 240-row cap, and trimmed terminal rows are also removed from the SQLite task history while active rows and event-only rows are kept. This stops orphan progress from staying stuck on screen and prevents task history from growing without limit.

### Notes

- No data format changed for feeds, saved jobs, notes or synced rows. The first automatic backup runs at the next startup or after the next successful pipeline, and existing task history is compacted on the next cleanup tick. Backups are restored only through the guarded admin action with explicit confirmation. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.

## [0.3.100] - 2026-12-19

### Added

- Read-only source quality scores: every registered source now gets a 0-100 score, a band, and ordered reasons. Registered source rows carry `qualityScore`, `qualityBand`, `qualityReasons`, and `qualityUpdatedAt`. `/ops/health` exposes top-level `sourceQuality`; `/ops/dashboard-health` exposes top-level `sourceQuality` and `kpis.sourceQuality` in full, summary, and active-run-deferred summary views. The payload holds `computedAt`, `formulaVersion`, `totalSources`, band counts, and a severity-sorted source list with `id`, `name`, `score`, `band`, `reasons`, and `updatedAt`. Scores persist in `source-quality-scores.json` in the runtime data directory and are included in runtime backups. An absent score file returns `{}`. Scores are advisory only and never retire, approve, or demote a source.
- Quality formula: `source-quality-v1` starts at 100 and subtracts additive penalties. Fresh yield: no fetch history -10, last run kept 0 jobs -22, kept 1-4 jobs -8. Last successful fetch: never -12, older than 14 days -25, older than 7 days -16, older than 2 days -8. Recent reliability over the newest 10 non-excluded runs: failure rate x 30 (cap 30), timeout rate x 15 (cap 15, timeouts also count as failures), with any nonzero failure, timeout, or duplicate count giving at least a 1-point penalty.
- Quality signals and bands: HTTP 200 with zero jobs -18 (-28 when the zero-job streak is 3 or more), past-jobs page -15, duplicate or conflict share `min(25, round(40 x share))`, dead-listing share `min(50, round(50 x share))` with a floor of 25 when the latest run is a dead listing with zero kept jobs, and zero published rows -10. The score is clamped to 0-100. Bands: `good` at 75 or more, `watch` from 55 to 74, `weak` from 30 to 54, and `dead` below 30 or when the latest run is a dead listing with zero kept jobs. Reasons are ordered by the largest penalty first.
- Build identity version: `/ops/health`, `/ops/health?view=ready`, and `/ops/dashboard-health` (full, summary, and active-run-deferred summary) now include `version` in the `build` object next to `commit` and `builtAt`. The value comes from `BALUFFO_BUILD_VERSION`, then packaged `build-info.json`, then the running app version. Packaged ship bundles write the app version into `build-info.json`. Missing container build arguments still report empty strings, not placeholders.

### Changed

- Source quality refresh: scores refresh automatically after every Jobs pipeline terminal state and every discovery run that completes, cancels, stalls, or closes out. Completion refresh runs after auto-sync and registry reconciliation, so newly approved or reconciled rows get current scores. Quality refresh failures are logged and never fail a pipeline or discovery run.
- Fetch task state lock: the fetch task writer now copies a short live-state snapshot while holding the task lock and builds, normalizes, and writes the task payload outside the lock. This removes long `task_state_lock_busy` waits while keeping task payloads consistent and writer order intact.
- Source quality inputs: scores accept both `httpStatus` and `lastHttpStatus`, treat missing HTTP status as unknown instead of HTTP 200, ignore excluded source-state rows so cached skips and HTTP 304 checks do not look like zero-job runs, and recognize the audited weak static past-jobs pages. The registry quality lookup is cached by file signature, and the Admin status cell shows a compact quality chip with reasons in its tooltip.
- Admin source quality chip: registry source rows now also carry `qualityLabel` and `qualityTitle` so the Admin chip label and tooltip keep the quality reasons and update time while the desktop admin shell stays within its byte budget.

### Fixed

- Operations health identity: the build version is now available in every health payload that exposes the build object, so packaged, desktop, and container views can report the release version with the commit and build time.
- Task state lock contention: slow task payload construction and disk output no longer hold `task_state_lock` and block other task state readers and writers.
- Source quality accuracy: excluded cache skips no longer create false zero-yield reasons, missing HTTP status no longer counts as HTTP 200, report `httpStatus` rows are parsed, and weak static past-jobs pages are detected even without a generic weak-signal flag.

### Notes

- No data format changed for feeds, saved jobs, notes, or synced rows. The new score file is additive and included in runtime backups. Existing published rows and registry entries stay unchanged; quality scores are read-only and never retire, approve, or demote a source. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.

## [0.3.101] - 2026-12-19

### Data quality and locations

- Data quality check timeout and partial results: the published-feed check now has 120 seconds instead of 30, reports progress while it reads the feed, and returns the counts collected before a timeout as a warning instead of discarding them as a failed check. A live-scale 39,573-row check completes and reports its progress.
- Startup backup metric: when startup work is deferred, the automatic runtime backup now records its real duration and result fields in the startup timing instead of only a queued placeholder.
- Location false positives: the junk-location audit now keeps real cities and company-named places instead of flagging them as noise. It covers multi-word cities and Vietnamese names such as Hà Nội, Hồ Chí Minh, Vũng Tàu and Quảng Ngãi.
- Pipe duplicates and fragments: locations such as "City | City" collapse to one clean place, prose and broken fragments are dropped, and valid rows stay unchanged across repeated runs.
- UK to GB and multi-city rows: "UK" is saved as country code GB everywhere, and multi-city rows keep each valid location instead of being dropped or collapsed.

### Backups and restore

- Admin token removal: sheet cleanup and backup restore no longer require `BALUFFO_ADMIN_TOKEN`. Confirmation, busy refusal, checksum and database checks stay in place, and the token variable and prompt are gone from the Admin UI, docs, compose files and tests.
- One kept automatic backup: automatic runtime backups now keep only the newest copy instead of 7 daily and 4 weekly copies. The Admin backup list marks the kept copy, and a backup being restored is protected from cleanup. Pre-change backups older than 30 days are still removed once they have been applied.
- Restore from a backup file: a fresh install or any Admin session can upload a backup file. The app shows version, creation date, file count, database rows, saved jobs and attachments, asks for confirmation, refuses while a task, pipeline, rebuild or reclaim is active, verifies SHA-256 checksums and SQLite integrity, restores app files, database and local user data, and rolls back if the install fails.
- Kept backup download: the kept backup streams as a ZIP download from the Admin Storage panel and `/ops/backups/download`, including from the desktop app, without loading the whole archive into memory.
- Backup age warning: `/ops/health`, `/ops/health?view=ready` and Admin Storage show when the backup was made, its age and a warning after 48 hours, plus a warning when no automatic backup exists.

### Saved Jobs

- Attachments in backups and exports: automatic runtime backups and Saved Jobs export/import bundles include attachment files and attachment records by default. The desktop export route now defaults to including files.
- Pre-import copies and confirmation: before importing a Saved Jobs backup, the app shows what is in the file and what will change and asks for confirmation. It first saves a timestamped copy of current saved jobs, attachments and activity, keeps the last 5 copies per profile, lists them in Saved Jobs → Utilities, and cancels the import if the copy cannot be saved.

### Source reporting and retirement

- Honest zero and 304 rows: a source whose detail status is ok or excluded, or that returns 304 not modified, no longer becomes an error. On the 2,013-row live report, hard errors fall from 1,467 to 601, with 432 zero-jobs-kept, 521 skipped or excluded and 459 healthy sources.
- Dead listing split: dead listing pages are now reported as `dead_listing_page` instead of being mixed into `no_jobs`. On the live report, 496 dead-listing rows get their own label, and each row keeps its detail result for later checks. A nested site-changed detail result also no longer sends a source to the parser regression queue.
- Chronic zero-kept retirement: static sources that never kept a job and reach 24 consecutive zero-kept runs retire automatically to pending. A zero-kept run no longer resets their failure count. In the live audit 795 of 797 active chronic `no_jobs` rows qualify; the 2 rows that kept jobs before are left on the normal path.
- Browser fallback queue: the queue is built after retirement, so retired rows leave it. The live-sized queue drops from 15 to 8 rows. A fallback failure counts only when the row is an error and its detail is not ok, so counted failures drop from 7 to 4 and the 3 ok rows are no longer called failed.
- Split fetch counts and wording: report summary, source health, `/ops/fetch-kpis`, the pipeline warning and the Action Center now show hard errors, zero-jobs-kept sources and skipped or excluded rows separately. The warning and Action Center no longer say all 1,467 sources failed. Retry is offered only when there is a retryable hard error, and a blocked fallback row with detail ok is not called failed.

### Notes

- No data format changed for feeds, saved jobs, notes or synced rows. Existing automatic backups are reduced to the newest one on the next cleanup, and the Saved Jobs pre-import copies stay local to each profile. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.

## [0.3.102] - 2026-12-20

### Non-job filtering

- NetEase career-blog links: editorial article links with `/top-content/` paths are rejected by URL in rendered cards, static lanes, detail links and finalize, while real hiring slugs are kept (including `/blog/we-are-hiring`, `/blog/jobs`, `/press/join-our-team` and `/careers/news/join-us`). The editorial-title guard rejects how-to, tips-for and how-leaders headlines without dropping role titles.
- Shared classifier: fetch and finalize now use the same non-job classifier, and finalize reports removals per group in `nonJobRowsRemovedByGroup` alongside `nonJobRowsRemoved`. Fixed `is_non_job_provider_row` so it catches live non-job rows instead of matching none.
- Adapter fixes: Wolf Haus Games no longer imports PC Gamer, Polygon and GamingTrend articles; Linktree keeps only real job links and repairs the company name and title prefix on the 17 real Linktree jobs; CyberAgent event and seminar pages are rejected unless they are real job openings.
- Static and social cleanup: shared static lanes remove site chrome, legal pages, language switchers, social links, photos, numeric and placeholder links across all sources. LinkedIn `/feed/update/` posts and share links are rejected.
- Job PDFs: real single-opening job PDFs stay and get clean titles and locations; guide PDFs and other non-job PDFs are rejected.
- Finalize cleanup: finalization removes already-published non-job rows for every group, including rows carried from the previous feed, reports the removals and stays idempotent: a second pass removes 0 rows and keeps real jobs. On a live-sized 39,573-row verification set, 656 non-job rows were removed and 38,917 rows stayed.
- Most Recent sorting: dated rows now come first, newest posted date first, and rows with a blank posted date come after them instead of being hidden. Fetched time no longer stands in for a missing posted date.

### Storage and integrity

- Cleanup time budget warning: the time budget now counts only cleanup's own run time, not time spent waiting behind a running pipeline, so the false Action Center warning is gone. The warning still fires when storage growth exceeds the budget or the cleanup run itself overruns.
- Incomplete integrity check: an integrity check that cannot finish within its 120-second budget is reported as `incomplete` instead of a failed check, and no longer looks like a storage failure.

### Notes

- No data format changed for feeds, saved jobs, notes or synced rows. Existing published rows are cleaned on the next finalize run. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.

## [0.3.103] - 2026-12-20

### Fixed

- Startup sheet cleanup: rows whose URL fields already hold the verified target URL no longer fail verification with a false "pages still carries the old URL" error. Cleanup ignores the target when it builds the old-URL set for every URL fix and row shape, so it can clean the sheet metadata, verify clean, and keep both target rows with their new URL. Genuine old URLs still fail verification.

### Release process and docs

- Local rehearsal before release: release rules and testing guidance now require unit tests for every change and a real local run from source in an isolated data folder for pipeline, fetch, startup cleanup, finalize, and UI changes before release. The Umbrel host is used only for checks after release. The testing guide adds exact local rehearsal commands for the web app, pipeline, fetch, and startup/sheet cleanup, with output checks and pass criteria.
- Guidance updates: AI guidance now treats focused checks as the first step before local rehearsal, uses one logical change per commit, and keeps small locally tested releases. Local setup, contribution, README, PR template, Copilot instructions, docs index, and triage skills now match the local rehearsal and post-release Umbrel rules.
- Container build guard: `.state` handoff notes are now classified as non-shipped and excluded from container build path filters, so state-only commits do not trigger a container rebuild or fail the published-version gate. A regression test covers the classification and path parity.
- Release records: recorded the 0.3.102 release verification and the state-push follow-up, including the green checks after the guardrail update.

### Notes

- No data format changed for feeds, saved jobs, notes, or synced rows. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.

## [0.3.104] - 2026-12-20

### Fixed

- Container availability enforcement: the runtime image now sets `BALUFFO_AVAILABILITY_DIRECT_ENFORCE=1` by default (`40baa0ed`), so the first availability sweep runs with `sweepCoverage.mode = enforced` and closes dead rows instead of leaving them published. The container lost enforcement on 2026-11-01 in `a6adb2cd`, which dropped the `web.environment` block while restoring the store manifest. 4,029 published rows currently have a definitive 404/410. The local and test shadow defaults stay unchanged, and there is no UI change and no new Runs row.
- Validation: two new tests cover the Dockerfile default flowing through container availability wiring and a published JSON+SQLite feed row closing on a definitive 404/410 under enforcement. The test LOC baseline was updated for the new tests, and a local run from source closed a real 404 row and removed it from JSON and SQLite.

### Notes

- No data format changed: feeds, saved jobs, notes and synced rows read and write the same as in 0.3.103. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.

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

## [0.3.106] - 2026-12-21

### Availability sweep

- Whole-pool sweep without fixed caps: an availability sweep now plans and checks its entire eligible pool in priority order, with rows that already have a 404/410 checkpoint first, then saved and oldest-first rotation. The fixed limits are gone: the 1,000-check total cap, the 25-checks-per-domain cap, the 20,000-entry checkpoint cap and the 500-entry shadow-result cap. Rows are no longer deferred behind a cap.
- Resumable sweep progress: a new private progress file, `jobs-availability-sweep-progress.json`, records the planned pool, the rows already checked, the rows still pending, the planned, checked, closed and left counts, and the reason work stopped. Progress is saved before checks start and after every committed batch. If a sweep stops for a pipeline finalize, app shutdown, an apply failure or a sweep failure, the next pipeline publication or bridge startup resumes the pending rows instead of starting over or dropping rows. A completed sweep is not repeated.
- Honest sweep counts and stop reasons: the existing Operations row and the sweep logs now show planned, checked, closed and left counts. Left is 0 for a completed sweep; otherwise it reports the exact rows left and the stop reason: `finalize_pending`, `shutdown`, `apply_failed` or `sweep_failed`. While a long batch runs, the Operations row refreshes its in-flight counts every 30 seconds; the saved progress still advances only when a batch commits. A validator error now records a failed-check result instead of silently counting the row as checked.
- Kept sweep limits: every remaining limit protects a measured resource or safety bound, not the amount of work. Per check: a 12.0-second request timeout, a 1.0-second minimum between checks of the same host, 4 redirect hops (clamp 8), a 500,000-byte response body cap that matches the page parser, and 1 browser fallback per validator. Sweep concurrency defaults to 4 workers (clamp 1-8), and every planned row still runs in the same sweep.
- Measured sweep bounds: results apply in batches of 4,000 checks per commit, which is transaction and resume granularity, not a work cap. On a 40,000-row local rehearsal with stubbed network, 500-row batches reached 16,022 checked in 280 seconds across 32 commits, while 4,000-row batches finished all 40,000 in 145.0 seconds across 10 commits. The 30-second Operations heartbeat keeps a long batch (about 17 minutes at the worst-case 4 checks per second) below the 10-minute stalled threshold and the 1-hour reaper lease. Shutdown waits up to 15 seconds (one 12-second request timeout plus margin) for in-flight checks and the final progress write; if that runs out, the last saved progress resumes on the next start.

### Notes

- No data format changed for public feeds, saved jobs, notes or synced rows. The new private progress file is stored beside the other availability files and is not served publicly. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.

## [0.3.107] - 2026-12-22

### Availability sweep

- Validator reuse and timings: the availability validator now reuses one HTTP client across checks instead of creating a new client for each request, resolves DNS once per redirect hop, and records time spent in each check stage plus timeout and error counts in the sweep log. The 1-second per-host pacing, 12-second timeout, redirect, security and response-size limits stay unchanged.
- Earlier feed commits: the sweep now commits the first confirmed closed row immediately and keeps in-flight checks running. On the first batch, if no closure occurs, it commits after 250 checked rows. Later closure commits wait for 250 ready rows or 120 seconds since the last commit, with at least 30 seconds between commits, and bulk commits stay at 4,000 rows. The end of the pool still flushes remaining rows, and each commit updates the feed with one rewrite. A one-read target map resolves standard and saved custom rows together, and feed export reuses rows already read.
- Measured adaptive concurrency: when no worker count is set, the sweep starts at 4 workers and checks a 60-second window after at least 20 checks. It adds 2 workers while checks per second rise by at least 10% and four health gates pass: admin route p95 at most 1 second across the four polled routes, zero new accept stalls, timeout and error rate rise at most 2 points, and CPU below 70% of one core. A failed step drops back one step and freezes the ceiling with the reason recorded (`adminHealth`, `timeoutRate`, `cpu` or `throughputPlateau`). An explicit worker count stays fixed. The pool ceiling is 16, and reaching it is not a failure.
- Failed checks leave evidence: if preparing a row or running a check fails, the sweep now writes an explicit `check_failed` result and checkpoint instead of silently marking the row done. An unresolved row scope skips the lifecycle write.
- Real sample projection: on a 200-URL read-only sample from published job links (one URL per host, not a full-host run), 4, 8, 12 and 16 workers gave 3.555, 4.464, 4.801 and 5.057 checks per second, projecting 3.12, 2.49, 2.31 and 2.19 hours for a 39,943-row pool.
- Local live-shape rehearsal: on 39,943 rows with 4,026 known-dead rows first and replayed network waits at 0.02 scale, the old code took 311.97 s and the new code 270.16 s (1.15x). Both checked 39,943 rows, closed 4,026 and left 0. Live rows stayed intact (35,917), closed rows were absent from JSON and SQLite, and the new code made 11 feed rewrites across 11 commits (old code: 10). The controller stepped 4 to 6 workers, then dropped to 4 and froze on `throughputPlateau`. At unscaled waits, the first closure committed in 4.45 s after 1 check, and the closed row was gone from JSON and SQLite (39,942 rows each). Every-second polling recorded zero accept stalls, zero SQLite busy delta, zero browser-fallback demand, and admin route p95 at most 576 ms. The 1-second per-host pacing stays; measured pace wait was 2.6 s on the sample and 0.2 s in the rehearsal (0.93% shared-host rows), so pacing was not the main limit.
- Documentation: DATA_CONTRACT.md and admin-bridge-api.md now record the commit rule, target map, rolling rate definition, health gates, frozen ceiling, `check_failed` evidence and the measured sample and rehearsal numbers.

### Notes

- The sweep still runs after pipeline publish. No new screens, Operations rows or user-facing fields are added. No data format changes for public feeds, saved jobs, notes or synced rows. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.

## [0.3.108] - 2026-12-22

### Non-game cleanup

- Shared non-game rule: one rule now decides which job rows are clearly non-game, doubtful, or game-dev at risk. Source filters and the old-row cleanup use the same rule. It reads the job title, company, job link, source and sector, and uses look-alike guards so names like Rebellion, Motive, Caesars, Unity and Condé Nast do not match by accident.
- Every source filtered: Google Sheets rows, including the `google_sheets` sources, now go through the same game filter as every other source, so sheet rows with no game signal are dropped and rows whose sheet sector is Game stay. All parser paths also give the filter the job link, source and sector when they are available.
- Cleanup after publish and at sweep end: after a pipeline publish (after availability projection and before the sweep starts) and at the end of the availability sweep, the app runs a dry run first and writes the counts to the log, then removes clearly non-game rows from the published feed and SQLite together in one step. Doubtful rows and game-dev at-risk rows always stay. A failed apply rolls back and reports the leftover rows, and the next publish or sweep retries them. There is no row cap and no host command. The dry run writes no feed rows, and no new screens, Operations rows or user-facing fields are added.
- Local live-shape rehearsal: on 30,196 rows from the v2 dry-run shape, the dry run found 22,802 clearly non-game rows, 3,529 doubtful rows and 3,865 game-dev at-risk rows. Apply removed 22,802 rows, kept 7,394 rows and left 0 leftovers. A second pass removed 0 rows, SQLite and the JSON feed matched at 7,394 rows, and all 901 `sector=Game` rows stayed. The first live cleanup should report about 22,802 rows removed and 0 leftovers. This has not yet been measured on the host.

### Notes

- No data format changed for public feeds, saved jobs, notes or synced rows. No new screens, Operations rows or user-facing fields are added. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.

## [0.3.109] - 2026-12-22

### Admin runs and sweep status

- Active sweep in Admin: while an availability sweep runs, Admin shows it in Current Runs directly under its pipeline row. The sweep row shows planned, checked, closed and left counts, plus the current check rate and an estimated time left. The ETA is shown only while the sweep is active, and the sweep activity row now records its pipeline parent so it can be placed under the right pipeline.
- Status route returns the sweep: a status request for a sweep id now returns HTTP 200 with the sweep run id, state (`in_progress`, `completed` or the stopped state), active flag, planned, checked, closed and left counts, stop reason, pipeline run id, mode and timestamps. While the sweep runs it reports live check counts. Before this fix the same request returned 404.
- Sweep row in History: `/ops/history` now includes the active sweep row with `active: true`, its parent pipeline run id and its progress counts. The active row is merged with recent run history without duplicates, so the sweep appears once while it runs and once after it finishes.
- Wider Type column: the Admin Runs/History Type column is wide enough to show the full "Availability sweep" label without ellipsis, and the table's minimum width was raised to match. No other new screens, Runs/Operations rows or user-facing fields were added.
- One sweep child per pipeline: when task state and active history both describe the same sweep, pipeline child rows now dedupe by task type and run id. The pipeline lists the sweep child once instead of twice.
- Local live-shape rehearsal: on a 120-row isolated data folder with the real sweep, lifecycle, feed and history, a status request returned 200. During the run the status route and Admin row showed `state: in_progress`, `status: running`, `plannedCount: 120`, `checkedCount: 8`, `closedCount: 1`, `leftCount: 112`, and rendered progress `Checking job availability (7%) | planned 120 | checked 8 | closed 1 | left 112 | ETA ~10s left at 727/min`. The Pipeline row rendered directly above the Availability sweep row. After finish the state was `completed` / `succeeded` with 120 checked, 1 closed, 0 left, and History held one sweep row.

### Notes

- No data format changed for public feeds, saved jobs, notes or synced rows. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.

## [0.3.110] - 2026-12-22

### Action Center source outcomes

- "Source outcomes need review" card gate: the Action Center card now opens only when hard failed sources are at least 3% of the run's sources, rounded up, and the last successful fetch is within 12 hours. A run with 1,000 sources needs 30 hard failed sources; 29 opens nothing. A run with 1,180 sources needs 36; 35 opens nothing.
- Non-hard outcomes stay as details: zero jobs kept, skipped or excluded, zero-kept sources to review, browser fallback and empty page counts stay as detail lines under the card and never open it.
- Active fetch keeps the last result: while a fetch is running, the card keeps showing the last completed fetch result. The fetch KPI summary carries the last completed run's source outcomes and browser fallback demand while a fetch is active; run-level browser health, environment-blocked flags and queue counts stay tied to the live run. A new private fetch snapshot file beside the other fetch report files keeps that last completed summary, and a failed or canceled fetch does not erase it.
- Clearer fallback wording: when the card opens from a ratio-only fetch summary with no outcome breakdown, its line now reads "3% or more of sources had fetch errors." instead of a rounded percentage, matching the inclusive 3% gate.
- Unchanged: the pipeline fetch warning still uses the same 3% hard-error rule and is separate from the Action Center gate. The card's buttons, four-hour dismiss, line order and other copy stay the same.

### Notes

- No public feed, saved-job, note or synced-row data format changed. The new private fetch snapshot file is stored beside the other fetch report files and is not served publicly. No new screens, Operations rows or user-facing fields are added. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.
