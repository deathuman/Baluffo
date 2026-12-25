## [0.3.112] - 2026-12-25

### Discovery

- Dead sheet and zero-row parse failures: A saved sheet directory that still names the retired game studios sheet is dropped. A configured sheet that parses zero rows now shows as a parse failure in the discovery report with its reason, instead of being left out of the report.
- Recommendation lists match their counts: Every duplicate, browser-probe, reject, hidden and deferred candidate stays in its review lane instead of being trimmed at eight. Each recommendation count total now equals the list length.
- Approval counts show real moves: The approved count in the summary and runtime auto-approval fields now counts only rows that actually moved from pending to active in the run. The count updates again after terminal reconciliation, and the live candidate count is derived from the report's candidate states instead of a stale maximum.

### Provider boards

- Per-board results: When a provider family hits an error, the boards that answered keep their results instead of the whole family failing. Each board reports its error in per-board diagnostics.
- Per-board limits, timing and retries: Workable, BambooHR and Workday family runners now run each board under its own time limit, based on measured board times and the retry budget. Every board detail row records its start, finish, duration and outcome, and reports progress while it runs. A board that runs out of time is marked timed out, can retry on the next run, and does not stop sibling boards. Provider errors retry automatically until the existing circuit breaker parks them.
- Automatic retirement: A provider board that keeps failing now tracks its failure streak across runs. After 24 hours of tracked failures and a final probe through the real fetch path, the board retires with the existing reason and evidence instead of staying active forever.

### Feed publish and dedupe

- Publish count check: Every bridge feed publish now checks that the feed rows, the published SQLite rows and the feed-state row count agree. A mismatch logs a warning, records a storage diagnostic and adds all three counts to pipeline warnings and data-quality details. The shared export reads the published SQLite rows, and a failed export still runs the check. Cleanup leftovers are reported, and a SQLite feed with rows but no published generation fails loudly.
- Removed non-game rows close and get a tombstone: Non-game cleanup now closes the lifecycle row and writes a tombstone for every row it removes, including rows with no earlier lifecycle entry or availability id (the id comes from the source job id or the canonical URL). If the closure fails, the feed change rolls back. A second cleanup run removes nothing.
- Merged-away rows close their lifecycle rows: Rows that dedupe merges out of the feed no longer leave an available lifecycle row behind, so a later availability sweep does not restore a job with no feed row. Seeded rows merged away by dedupe are closed too, using availability ids captured before the merge.
- SmartRecruiters postings: Fetch now reads the posting's active flag, posting id and body hash, and keeps that evidence through cleanup and source bundles. A live posting now wins as the merge base over an expired repost, so an old repost cannot overwrite the live posting date.
- Duplicate merge rules: Duplicate rows now merge on provider posting identity or on a SmartRecruiters body hash plus title and company. A shared SmartRecruiters body with matching title/location or title/company counts as a monitor merge instead of a blocking identity conflict. Same-body pairs from other sources still block, and Google Sheets category guards and title/company-alone rows stay separate.
- Distinct source count: The source bundle count now counts distinct normalized sources across the full source bundle instead of evidence entries or a stale stored count.

### Pending pool

- Parked and review pending counts: Pending registry counts now split into parked rows (no job signal or dead) and rows waiting for review. Reports, registry summaries, empty summaries, and sync live-task and run-history counts all use the same rule.
- Auto-approval on same-run probes: A healthy static candidate with a positive discovery probe now lifts a stored conflict or retirement veto in the same run, instead of waiting for the next re-probe pass.
- Clear reason on every waiting row: Every pending row that is not approved now stores why it is waiting: weak signal, duplicate, routing conflict, no jobs, error, deferral, or disabled auto-approval. Existing reasons are kept.
- Dead listings skip discovery: A dead listing fetch outcome with zero kept jobs is recorded in the discovery probe-failure store right away and reported in the fetch run, so the next discovery run skips the dead board. Quarantine reads only the current run's source reports, and flushing keeps active quarantines ahead of newer plain failure records when the store is over quota.
- Same-run evidence: A pending row with the same probe timestamp now gets the same-run probe marker only when this run actually probed the queued row, so an unchanged start-of-run snapshot is not stamped or approved.

### Lifecycle, tombstones and sweep

- One lifecycle owner: Every lifecycle closure and tombstone write now goes through one paired path, so the lifecycle and tombstone stores cannot disagree. On rollback the owner restores existing tombstones, verifies publish integrity only after the paired lifecycle commit, and counts tombstones for archived files.
- Startup repair: On startup the app runs a one-time, backed-up, idempotent repair that closes active lifecycle rows missing from the published database and reconciles tombstones. A second run finds nothing to change and writes nothing.
- Reconciliation reporting: Publish and cleanup integrity checks and the fetch report now report lifecycle, tombstone and published-database disagreement counts.
- Sweep commits and ETA: The availability sweep now uses an in-place incremental SQLite update with backup and restore, a background commit worker, a coalescing feed exporter and incremental caches. Sweep rate counts are scoped to the current window, which improves the ETA shown while the sweep runs.
- Stale sweep progress ignored: A saved sweep plan resumes only when its creation time and plan id set match the current plan. Otherwise the sweep starts a fresh run over the full plan.
- Tombstone write safety: Tombstone writes now normalize entries and drop malformed ones. In a sweep batch, a row whose tombstone has no usable canonical row is skipped with one diagnostic instead of aborting the batch, while valid closures and live rows still apply.

### Limits, truncation and backlog

- Measured discovery limits: The pattern probe threshold and per-run probe counts are replaced by a measured evidence score of 14 and time slices: a 60-second pattern probe slice and a 30-second pending re-probe slice. Both passes report waiting, done and estimated runs to clear.
- Fetch pagination budget: Fixed six-page pagination caps are replaced by measured time slices: a 10-second follow slice and a 120-second extension ceiling, based on a 7-page listing that took 9,454 ms and a 141-second listing. Detail pages cut off by the time slice are saved as next-run tail work. Fetch reports now record pages fetched, total reported, collected, pagination truncated, pages not fetched and capped external detail links for each source.
- Backlog and pagination fixes: Pattern backlog counts only unattempted rows, so waiting falls across runs. Fresh rows are excluded from startup re-probe waiting. Explicit count caps still apply when the time slice is zero. Failed discovered pagination pages are counted. Stored detail-tail pages are used before rediscovered links. Plugin fetch counts stay on early exits.

### Source registry

- SQLite is the only registry authority: SQLite is now the only home of the source registry. The JSON files are a one-way export written after every SQLite publish. If an export drifts from the stored generation, the app repairs the export and never changes authority. No live path can switch the registry back to JSON.
- First-start move with a backup: When startup finds legacy JSON authority with a newer JSON export, the startup registry move to SQLite runs once. It backs up the JSON files, saves the JSON state as a new SQLite generation with older SQLite tombstones merged in, switches authority to SQLite and verifies digest parity. The move is logged once and a second start does nothing. If the move fails, startup stops without writing legacy seed files.
- Readers and tools: Registry readers and coverage tools now use SQLite authority and the current generation. Offline JSON writers refuse to run while SQLite is the authority, and the pending re-probe step no longer runs on non-JSON authority.
- Startup seed fix: Bridge startup with a fresh empty data folder, or with only JSON exports and no SQLite file, now seeds once from JSON without recursion. Tombstones in a JSON export survive the seed into SQLite.
- Registry summary counts: SQLite registry summaries now include hidden, deferred and duplicate pending counts, with zero values in an empty summary, so Ops Health and the Admin summary agree with JSON state. An older stored summary without these keys now recomputes them from its stored generation.

### Admin

- Source table counts and paging: Source bucket headings show exact counts, the pending heading shows showing, hidden and deferred counts, and each bucket has Load more with cursor paging that appends rows without duplicates and keeps selection and scroll. The Source Discovery badge shows an exact count, and hidden and deferred pending rows now count in the compact registry summary.
- Probe evidence status: Source status chips now use probe evidence: ok, healthy or success shows ok; 4xx, 5xx or failed shows error. Rows without a decisive probe status keep the probed warning fallback.
- Paging after reloads: A Load more response is discarded after a reload, page replacement or filter change has moved past its page. Copy about hidden zero-job rows now counts only real zero-job rows.
- Filter buttons: Source filter buttons again carry their UI handles, so filter clicks work in the Admin page.
- Action Center storage diagnostic: The Action Center now names the failed storage diagnostic in plain words with its code, surface and key details. Review opens the error detail in the card and moves focus to it.
- Source outcomes warning: The Source outcomes warning is collapsed into details and a failed-source list.
- Desktop Admin shell size: The Action Center renderer, storage diagnostic detail and failed-source list now load from the existing lazy source-outcomes chunk, keeping the desktop Admin shell under its 295 KiB limit with no visible change.

### Notes

- No new screens, routes or user-facing fields were added. Public feed, saved-job, note and synced-row shapes stay unchanged except for cleaner job data and the counts and reasons described above. Startup performs the registry move to SQLite on first start with a backup, and the lifecycle repair writes a backup before it changes anything. Atomic-save temporary files now use one naming scheme, the container gateway uses unique temporary files, and startup removes stale temporary files left by an interrupted write; portable builds clean their build work folder and old portable ZIPs after a successful build. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins. Browser checks and local rehearsals ran in isolated data folders, not on the Umbrel host; the Umbrel host and container were not touched.
