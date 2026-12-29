# Storage Contract

> - **Status:** Active
> - **Use this when:** implementing or validating runtime SQLite/WAL storage, storage authority migration, compatibility exports, evidence archives, or source-sync sharding
> - **Canonical for:** target storage authority boundaries, SQLite connection and transaction discipline, migration safety, export and rollback behavior, and hot-path size budgets
> - **Not canonical for:** current endpoint payload fields, current JSON artifact schemas, source-sync v2 schema details, or Jobs frontend row fields
> - **Then inspect:** [`sync-contract.md`](sync-contract.md), [`DATA_CONTRACT.md`](DATA_CONTRACT.md), [`admin-bridge-api.md`](admin-bridge-api.md), [`fetcher-runtime-contracts.md`](fetcher-runtime-contracts.md), [`LOCAL_SETUP.md`](LOCAL_SETUP.md), and archived rollout history in [`archive/runtime-storage-and-sync-architecture-plan.md`](archive/runtime-storage-and-sync-architecture-plan.md) only when historical provenance is needed
> - **Last updated:** 2026-12-07 (cleanup evidence moved to snapshots/generation-cleanup-levers-2026-11-12.md; tuning rules kept)

This document defines the current runtime storage contract. The archived rollout plan records sequencing and closeout evidence; this active contract owns the invariants future code must preserve.

## Scope

Runtime storage covers bridge-owned hot state, terminal compatibility exports, registry/source-sync payloads, and filesystem-backed evidence archives.
Desktop packaging resolves this under the desktop data root; container deployments resolve it under `/data`.

The target shape is:

```text
SQLite/WAL local runtime database for hot state
+ compact compatibility JSON exports
+ registry-only bounded journal recovery
+ sharded GitHub source-sync snapshots
+ bounded filesystem-backed evidence archives
```

The Jobs frontend boot path remains static JSON plus IndexedDB. Desktop local user data remains JSON-backed through the existing local-data contract. BaluffoSync remains source-registry sync, not a job feed and not a remote database.

Availability runtime artifacts remain bounded filesystem compatibility/evidence state:

- `jobs-lifecycle-state.json` owns exact identity aliases, verification counters, closure origin, and transition IDs.
- `jobs-availability-history.json` is a compact 30-day UI projection, loaded only when history filters need it.
- `jobs-availability-priority.json` schema v2 is bridge-written input containing only exact identity, canonical public link, priority, and `canonical` / `custom_saved` scope.
- `jobs-availability-sweep-plan.json` is the full rotation plan written each pipeline finalization: it has no fixed total or per-domain cap and selects every eligible row in priority order (definitive 404/410 checkpoints first, then saved and oldest-first rotation). `deferredCount` is 0 and `degradedCoverage` is false unless the planner ever defers a row.
- `jobs-availability-sweep-progress.json` records the durable sweep wave: run and pipeline ids, mode, plan/wave/start/finish timestamps, planned/checked/closed/left counts, `leftReason`, `completedIds`, and `pendingIds`. It is written before work starts and after each committed batch. A sweep stopped for finalize priority, shutdown, apply failure, or sweep failure records the exact left rows and resumes those pending ids on the next pipeline publication or bridge startup; a completed wave is not repeated. A graceful shutdown commits already-completed checks from the open batch first; the Operations row heartbeats in-flight counts every 30 s while the durable ledger advances only on commit.
- `jobs-availability-shadow-results.json` retains one compact classification per checked `availabilityId` (deduplicated, not count-capped) and never stores HTML, headers, authenticated state, or raw errors.
- `jobs-availability-direct-checkpoints.json` privately retains one compact latest-check row per checked `availabilityId` (deduplicated, not count-capped). It advances rotation with definitive 404/410 closures first, then saved-first and oldest-first, across scheduled runs; it is not a public feed, lifecycle authority, or user-owned status store.
- `jobs-availability-identity-quarantine.json` schema v2 privately retains at most 2,000 contaminated legacy identities or unresolved exact-identity candidate groups for 30 days; older or unknown schema versions are ignored on read and left untouched. Rows contain only compact lifecycle evidence, hashed source-alias evidence, bounded counts, exact replacement IDs, and canonical URL fingerprints. Top-level row/truncation counts expose retention pressure. It is excluded from public feeds/history/bundles and must return 404 from static serving.
- `local-user-data/jobs-custom-availability-state.json` is the private bridge-owned lifecycle ledger for monitored custom Saved URLs; it never publishes into canonical feeds, history, reconciliation, or public coverage.
- Saved attention/reports remain profile-owned inside `local-user-data`; `systemActivityAt` is separate from user/application activity sorting.

## Authority Split

| Category | Target authority | Compatibility/export surface | Notes |
|---|---|---|---|
| Current task liveness | SQLite `task_runs` after M3 cutover | `/ops/task-state?view=summary` hot-path projection; `/ops/task-state` full diagnostic projection | JSON lifecycle files remain compatibility exports and rollback fallback. |
| Live task events | SQLite `task_events` after M3 cutover | `/ops/task-live/<taskType>` | Recent bounded event windows only. |
| Sync runs/history | SQLite `sync_runs` after M3 cutover | Existing history/task summaries | Includes sync size and shard metrics. |
| Fetch source progress | SQLite `source_runs` after M4 cutover | `jobs-fetch-tasks.json` compatibility while needed | SQLite keeps compact source rows; full source details are archive-owned and hydrated for the full fetch-report view. Older terminal runs are pruned by bounded, repeating runtime retention. |
| Jobs feed | SQLite `jobs` and `job_sources` server-side after M5 cutover | `jobs-unified-light.json` permanent export | Frontend continues static JSON plus IndexedDB. |
| Full fetch/dedup/source evidence | Filesystem archive plus JSON manifest | Lazy detail/export APIs | Not SQLite. Enforce retention budgets. |
| Source registry | SQLite `source_registry_rows`, `source_registry_tombstones`, and `source_registry_state` after M6 cutover | Active/pending/rejected/tombstone JSON exports plus sharded source-sync export | Route payloads remain shape-compatible. Once `sourceRegistry=sqlite`, SQLite remains authoritative: read, write, verification, or export failures are diagnosed without switching to JSON, and missing or divergent JSON exports are repaired from the published generation when possible. |
| Bridge diagnostics | Bounded JSONL or SQLite table | Support artifact | Diagnostics are not lifecycle authority. |
| Desktop local user data | Existing JSON files | `LOCAL_DATA_RUNTIME_METHODS` | No SQLite migration. |

## SQLite Runtime Store

The database lives under the configured data directory on the same volume as runtime artifacts, for example:

```text
data/baluffo-runtime.db
```

In the container runtime, this is `/data/baluffo-runtime.db`. It must not live under `_out/`, versioned app folders, or Docker image layers.

The Admin quick storage check must stay bounded on large databases: current-generation
`job_sources` and `jobs` counts come from `job_feed_state`, stored row bytes are sampled
with sequential rowid windows, and the quick path must never group `job_sources` or `jobs`.
Full per-generation source-row and allocation counts belong to the explicit exact diagnostic.

SQLite uses Python stdlib `sqlite3`. No new Python or Node dependency is allowed for the runtime store. Packaged builds must keep `sqlite3` in the main PyInstaller hidden imports.

Connection initialization must apply and verify:

```sql
PRAGMA journal_mode=WAL;
PRAGMA synchronous=NORMAL;
PRAGMA busy_timeout=30000;
PRAGMA foreign_keys=ON;
```

All writes use `BEGIN IMMEDIATE`:

```python
connection.execute("BEGIN IMMEDIATE")
try:
    # writes
    connection.commit()
except Exception:
    connection.rollback()
    raise
```

Store rules:

- Keep one bridge/runtime write-owner abstraction. Narrow helpers must not open ad hoc SQLite write connections.
- Retry `SQLITE_BUSY` with bounded exponential backoff and a total deadline.
- Bound the wait for the in-process write lock too
  (`BALUFFO_STORAGE_WRITE_LOCK_TIMEOUT_MS`, default `300000`). `busy_timeout`
  covers SQLite's own contention; it does not cover a holder inside this process
  (a VACUUM, or a callback that blocked), and an unbounded wait there parks every
  later writer with no error and a task that never leaves `running`. On timeout
  the write raises `BaluffoStoreError`, marks the store unhealthy, and journals a
  `sqliteSlowWrite` row with `operation == "write_lock_timeout"`.
- Slow-write rows carry per-transaction `callbackMs` (statement/DELETE work),
  `deleteMs` for cleanup deletes, `commitMs` (including any inline
  auto-checkpoint), WAL size before/after plus signed growth, and
  `checkpointMs` on explicit checkpoint operations. Generation cleanup labels
  its batches `cleanup-delete:job_sources`, `cleanup-delete:jobs`, or
  `cleanup-delete:job_feed_generation_stats` so a production pass can attribute
  holds without ad hoc profiling. SQLite cannot time its inline auto-checkpoint
  separately; that cost is inside `commitMs`.
- Bulk writes default to 500 rows per transaction.
- Migrations are idempotent and tracked in a migration table.
- Startup verifies schema version, WAL mode, foreign keys, and `quick_check`.
- There is no operator-facing backup or download of the runtime database. Recovery is the current-feed rebuild below: it validates its staged copy before installing it, retains the pre-swap file as `<db>.pre-rebuild`, and `Roll back` restores that file. A store lost outside a rebuild is repopulated by a fresh jobs fetch, and profile/saved-job data is exported separately.
- WAL checkpointing is required only at controlled points: after large terminal writes, explicit maintenance, rebuild preparation, and clean shutdown. Do not checkpoint on hot heartbeats.
- Background maintenance (`baluffo-sqlite-wal-maintenance`,
  `baluffo-sqlite-compaction-maintenance`) takes the store write lock for its whole
  run, so it must never land on a startup write path.

## Maintenance Scheduling Rules

WAL checkpoint and VACUUM scheduling is threshold-driven and asynchronous:

- `write()` schedules a checkpoint when the WAL exceeds
  `wal_checkpoint_threshold_bytes` and a VACUUM when the freelist exceeds both
  `vacuum_freelist_threshold_bytes` and the effective freelist ratio. Background
  WAL scheduling is single-in-flight, and PASSIVE scheduling has a
  `wal_checkpoint_cooldown_s` (60 seconds) guard: a checkpoint can leave the WAL
  file at the journal-size limit even after SQLite has checkpointed its frames,
  so the cooldown prevents every later write from scheduling another PASSIVE
  checkpoint. A WAL that crosses `wal_truncate_threshold_bytes` schedules
  TRUNCATE regardless of the cooldown. Explicit close and maintenance checkpoints
  still run directly.
- The effective ratio is size-aware: below `vacuum_large_database_bytes`
  (512 MiB) it is `vacuum_freelist_ratio` (0.20), at or above it is the larger
  `vacuum_large_database_ratio` (0.35). A VACUUM rewrites the whole file, so its
  lock hold grows with the database while the space it reclaims does not; a
  multi-gigabyte database must therefore be more free before a rebuild is worth
  the lock. The applied ratio is reported in the maintenance record and both
  configured ratios are in `health()["compaction"]`
  (`freelistRatio`, `largeDatabaseFreelistRatio`).
- **A running task holds the rebuild outright.** The bridge holds background
  VACUUMs while any row in the task lifecycle ledger is active: `AdminTaskLifecycle`
  applies the hold before a `start_run` write and re-derives it after every
  transition (`start_run`, `finish_run`, `fail_run`, `cancel_run`, `orphan_run`),
  and `admin_task_runtime.on_bridge_started` seeds it from the ledger before the
  startup steps, so a task that was already running when the bridge started is
  covered. The startup and periodic heartbeat/owner-lease reaper re-derive the
  hold after orphaning stale active rows through the lifecycle transitions, which
  write under the lifecycle lock, so a crashed task cannot keep VACUUMs held and
  a tick cannot rewrite the ledger over a live transition. That
  seed is the first startup step (`compaction_hold_seed`); its
  `desktop_bridge_startup_step_finished` row carries `seededFromActiveTask`,
  `held`, `activeTaskTypes`, and `activeRunIds`, so a launch-time held rebuild is
  visible in the startup journal as well as in `/ops/storage-health`. While held,
  a due rebuild records `compaction.status ==
  "held-active-task"` and runs no VACUUM — it does not wait for the idle window
  either, because the release re-schedules it. The hold exists because write
  silence cannot tell a finished task from a slow source: a fetch that pauses
  between two sources looks idle. Holding before the start write matters because
  that write itself can cross the freelist threshold. Storage rows
  (`storage_maintenance`, `storage_rebuild`, `storage_reclaim`) are exempt from
  this hold: each storage worker checks the gate itself, and a row that held it
  would refuse the work the row reports. A fetch or sync row still holds it, so a
  storage worker that starts mid-task still refuses or aborts through its own
  check.
- **The hold carries its own ledger.** `compaction.hold` in
  `/ops/storage-health` reports `held`, `heldSince` (the earliest holding run's
  `startedAt`, so a bridge restart re-derives the age instead of resetting it),
  `heldForS`, `heldBy` (`runIds`, `taskTypes`, `stage`, `stageLabel`, and `etaS`
  from the run's own progress ratio), the size `baseline`, `debt` (growth since
  that baseline, split into database and WAL; a large database that has not
  grown is not a debt), the `budget`
  (`BALUFFO_STORAGE_HOLD_BUDGET_S`, default 900 s;
  `BALUFFO_STORAGE_HOLD_BUDGET_BYTES`, default 256 MiB), and
  `exceeded`/`overBudget`. The baseline is captured when the hold is taken; a
  store opened during the hold is baselined on its first read and
  `baseline.capturedAt` says so, which labels a post-restart debt instead of
  presenting it as the run's whole cost. The ledger is read live on a cached
  health payload too, like `writeLock`, because elapsed time and file growth
  change on every poll.
- **A VACUUM only starts once the write path is quiet.** This is the second gate,
  and it still applies after the last task finishes and the hold is released: the
  release schedules the rebuild, and the rebuild then waits out the window. The
  worker waits for `vacuum_idle_s` (30 s) without a write attempt, checking every
  `vacuum_idle_poll_s` (5 s) and giving up after `vacuum_idle_max_wait_s`
  (600 s). The required window is size-aware like the ratio: databases at or above
  `vacuum_large_database_bytes` must be quiet for `vacuum_large_database_idle_s`
  (120 s) instead, because a bursty fetch can leave a 30 s gap between sources
  while it is still writing. Past the same size boundary the rebuild is the
  compact-copy rewrite described below, not an in-place VACUUM. Giving up records
  `compaction.status == "skipped-busy"` with `idleForS`, the applied window
  (`effectiveIdleGateS`, alongside the configured `idleGateS`), and the sizes that
  asked for it, and runs no VACUUM; the next write schedules it again, so a busy
  session keeps its writes unblocked and a quiet one still reclaims. Reads do not
  reset the idle clock — a page that polls the bridge must not be able to postpone
  compaction forever. WAL checkpointing is not gated: a checkpoint holds the write
  lock only for its own duration.
- `health()["compaction"]["space"]` is a read-only size-gate report, not a
  scheduling signal. It reports `allocatedBytes`, `freelistBytes`,
  `observedFreelistRatio`, `effectiveFreelistRatio`, `vacuumDueBySize`,
  `vacuumBlockedBy` (`freelist-bytes` or `freelist-ratio`), and
  `largeAllocatedLowFreelist`. The flag explains a rebuild that is suppressed by
  the existing ratio gate; it never authorizes or starts a VACUUM.
- A **deferred** store (`BaluffoStore(defer_maintenance=True)`, or
  `set_storage_maintenance_deferred(True)`) still records the decision but starts
  no maintenance thread. The record is
  `walMaintenance.status == "deferred"` / `compaction.status == "deferred"` with
  the sizes that triggered it, so the skipped work stays visible in
  `/ops/storage-health`.
- The bridge defers maintenance from `admin_bridge.main()` until
  `on_bridge_serving` finishes the post-bind startup steps, then calls
  `storage_health.resume_storage_maintenance()`. Each store runs its deferred work
  at most once per process, on one background thread after
  `DEFAULT_POST_SERVE_MAINTENANCE_GRACE_S` (5 s), so the first page load is not
  queued behind a VACUUM. Later writes schedule maintenance normally. Every pass
  on the bridge's runtime store mirrors one `storage_maintenance` task row
  through the store's retention observer, so an automatic pass reaches Admin
  Current Runs and Recent Runs the same way a fetch does; a pass the compaction
  hold refuses starts no work and writes no row. The row is owned by
  `bridge_thread`, so a restart reaps it. The row holds neither the bridge's
  owner-session exit nor the desktop window's close confirmation: the pass is
  bounded housekeeping and the next serve repeats it. `storage_rebuild` and
  `storage_reclaim` hold both, because an explicit copy that can run for hours
  must not be killed mid-run. An exit during the compact copy leaves its
  staging file beside the database; the original database stays unchanged and
  the next pass rebuilds the copy.
- A store that is asked to resume with nothing over threshold records
  `"not-needed"`.
- A VACUUM runs its own `PRAGMA wal_checkpoint(TRUNCATE)` before and after the
  rewrite without going through `checkpoint_required`, so a successful VACUUM
  that leaves the WAL below the checkpoint threshold rewrites the record as
  `status: "not-needed"` / `mode: "TRUNCATE"` / `detail: "wal-cleared"` with the
  reason suffixed `:wal-cleared`. Without that, a datable `busy` record outlives
  the WAL it described and the panel keeps quoting a checkpoint that already
  succeeded.
- **Runtime retention repeats after serving.** Each store runs a bounded
  `source_runs` retention pass through the post-serve maintenance thread, then
  schedules the next pass (`DEFAULT_RUNTIME_RETENTION_INTERVAL_S`, 6 hours). A
  pass that reports `truncated` is followed up after
  `DEFAULT_RUNTIME_RETENTION_FOLLOWUP_S` (30 seconds) until the backlog drains,
  so a long-running container keeps cleaning instead of stopping after one
  startup pass. A current-feed rebuild holds retention and compaction for its
  copy's duration: a pending follow-up is cancelled and the deferred pass runs
  once the copy settles, so a follow-up delete cannot make the install
  `superseded`. The newest `BALUFFO_RUNTIME_RETENTION_KEEP_RUNS` fetch runs
  (default `30`) and all active runs are retained; every older terminal run is
  deleted in batches, including a recent run beyond the count cap, so growth is
  bounded even when fetches arrive faster than the age cutoff. The age cutoff
  `BALUFFO_RUNTIME_RETENTION_DAYS` (default `30`) still governs old
  `task_events` and terminal `sync_runs`, and deletion is capped at
  `BALUFFO_RUNTIME_RETENTION_MAX_RUNS` per pass (default `200`), with separate
  bounded row caps
  (`BALUFFO_RUNTIME_RETENTION_MAX_EVENT_ROWS` / `_MAX_SYNC_RUNS`).
  `BALUFFO_RUNTIME_RETENTION_COMPACT_ROWS` bounds the archive-payload
  compaction pass. The status is reported live in `health()["runtimeRetention"]`:
  `status`, `phase`, `stage`, `elapsedMs`, `processedRunCount`/`totalRunCount`,
  deletion counters, `truncated`, `timerScheduled`, and `nextRunInS`. A pass that
  hit a cap and queued another pass exposes `followUpScheduled`/`followUpInS`
  with `completionState: "follow-up-scheduled"` and `fullyComplete: false`, so
  its per-pass completion is not presented as final. A failed pass that queued a
  retry uses `retryScheduled`/`retryInS`. Saved-version progress distinguishes
  `processedGenerationCount` from `deletedGenerationCount`, and
  `deletedGenerationRowCount` tracks the rows removed by generation deletion. A
  pass held by an active task reports `held-active-task` and is re-scheduled when the hold
  is released.
- **Jobs feed generations are pruned by the same post-serve pass.** The current
  published generation is always kept; up to four older `jobs`/`job_sources`
  generations are deleted per bounded pass, and a pass that hits the cap keeps
  the 30-second follow-up scheduled until the backlog drains. This is separate
  from source-run retention: without it, every successful feed publish leaves a
  full historical copy in SQLite. Each generation is removed in bounded
  `job_sources` and `jobs` batches, one transaction per batch, so a large
  generation does not hold the write lock for the whole cleanup. Deletes default
  to 1,000 rows per transaction; `job_sources` selects rowids first, so a job with
  many source rows cannot make one batch larger than the row cap. The cleanup
  runs under `BaluffoStore.bulk_delete_mode()`: the writer uses an 80 MiB
  `wal_autocheckpoint`, while the normal 64 MiB background WAL scheduler and
  compaction scheduler are suppressed. One TRUNCATE checkpoint runs on exit, so
  the WAL cannot remain at the 64 MiB trigger. Each cleanup delete transaction
  temporarily sets `secure_delete=FAST` and restores the writer's prior value
  before releasing the lock; unrelated runtime writes therefore keep the normal
  policy. FAST still overwrites deleted cell headers but leaves more of the old
  public job payload recoverable than `secure_delete=ON`; foreign keys and
  `synchronous=NORMAL` remain enabled. Each staged generation records its jobs
  and source-row counts in `job_feed_generation_stats`; cleanup reports
  `totalGenerationCount`/`processedGenerationCount` and
  `totalGenerationRowCount`/`deletedGenerationRowCount` under `jobGenerations`,
  with the generation count repeated at the top level. Generations without a
  stats row are not counted; cleanup continues with `generationRowCountKnown=false`
  and the generation count remains available, and cleanup preview reports sample
  lower bounds for those generations. A new pass starts with an empty
  `jobGenerations` and `truncated=false`. A pass the scheduler has accepted but whose
  worker has not published a phase yet reports itself (`status: running`,
  `phase: starting`, `startedAt` at the request time, counters zeroed), never the
  previous pass's result, so a task row read from that moment cannot inherit the old
  pass's duration. `/ops/storage-health` returns that pass
  result under `runtimeRetention`, plus scheduling fields, so it describes the last
  pass: `truncated` (surfaced as `completionState: "follow-up-scheduled"`) is a
  cap-bound pass, `processed > deleted` means candidates were examined and kept, and
  `generationRowCountKnown: false` makes the totals lower bounds. Compaction starts only after the
  generation backlog is drained, because a rebuild during another deletion
  batch only skips as busy.
- **Source-registry generations are full snapshots.** Each
  `SourceRegistryRuntimeStore.replace_state()` call writes a new
  `registry_generation` with a complete copy of the active, pending, and rejected
  rows. Earlier generations stay until cleanup runs. The existing
  `cleanup_old_generations()` keeps only the current generation and deletes up
  to four older generations per call; it has no keep argument. It is not a safe
  cleanup policy: it can remove the cutover seed and the rollback generations. It
  runs from the source-registry publish path (`src/bridge/registry_service.py:1144`)
  and after the read-back in `tools/coverage_registry_apply.py:577`, not from the
  post-serve retention pass, so a publish or that tool's apply can run it during a
  planned cleanup. A planned cleanup must use an explicit keep list, must not call
  that function, and must stop both callers for its window.
- **Full source details are written once.** The fetch closeout writes the
  per-source `details` to `artifacts/fetch/<run>/source-details.json.gz` and
  stores only the compact row in SQLite. The full `/ops/fetch-report` view
  rehydrates details from that archive; summary/live views stay compact. A
  retention compaction pass strips legacy duplicated `details` from SQLite only
  when the row's `evidenceRefs` names a `sourceDetailsArchive`, so it cannot
  discard the only copy. Compaction starts only after the retention backlog is
  drained, avoiding a repeated `skipped-busy` loop. A drained pass retries a due
  rebuild even when it deleted nothing, so a rebuild previously skipped for free
  space or a busy writer is not stranded until the next fetch.
- `close()` still checkpoints passively, because shutdown is a controlled point.
- **Post-retention shrink uses a compact copy, not an in-place VACUUM.** Freeing
  pages is not shrinking the file: after a retention pass deletes rows, the
  database keeps its size until it is rebuilt. Above
  `vacuum_large_database_bytes` the store therefore rewrites it with `VACUUM INTO`
  into a sibling staging file while writers keep running, validates the copy with
  `quick_check`, and swaps it in under the write and read locks. The step is
  bounded twice: it refuses to start when the free space cannot hold the live
  bytes plus a 64 MiB margin (`status == "skipped-no-space"` with
  `freeBytes`/`requiredBytes`), and a `compaction_budget_s`
  (`BALUFFO_STORAGE_COMPACTION_BUDGET_S`, default 900 s; `0` disables the deadline)
  timer interrupts the copy (`status == "budget-exceeded"`). A copy that a committed write superseded is
  discarded instead of installed (`status == "superseded"`), because installing
  it would drop that write. The record carries `method == "vacuum-into"`,
  `beforeBytes`, `afterBytes`, `reclaimedBytes`, and `budgetMs`; the original file
  stays in place until the copy validates, so a bounded-out or failed run costs
  the staging file only.

### Current-feed rebuild (one maintenance window)

Deleting several hundred historical generations in bounded batches is safe but
not fast: the measured live rate is roughly 7.3k rows/min over ~139M rows, so a
full drain needs weeks. `POST /ops/storage-rebuild` is the one-shot alternative.
It builds a fresh database in a sibling staging file with every non-feed table
copied verbatim and only the published generation of `jobs` / `job_sources`,
then installs it under the store locks. The VACUUM gate, cleanup cap, batch size
and retention schedule are unchanged; this is an explicit Admin action, not a
replacement for them.

- The rebuild first asks the running retention pass to stop at its next batch
  boundary and waits for it to leave the write path. Retention writes would
  otherwise make the swap superseded.
- Task starts are refused while the copy is `running` or `cancelling`: every
  route that starts a task row answers `409 storage-rebuild-running` with the
  live rebuild record. A fetch, discovery, sync or pipeline started mid-copy
  would commit a write and make the install `superseded`, wasting the whole
  copy. The copy also holds retention and compaction for its duration:
  acquiring the hold is atomic with compaction start, and `vacuum` and its
  compact-copy path use the same gate, so a truncated pass's 30 s follow-up
  cannot delete rows mid-copy and a post-serve compaction cannot swap the live
  file. A compaction already running when the rebuild starts fails the rebuild
  before it copies. The rebuild's own controls stay available.
- The staging copy is built read-only against the live database. Free space is
  checked first: at least 1% of the live file (clamped to 256 MiB-3 GiB) plus a
  64 MiB margin must be free, which is the measured 1-3 GB planning envelope for
  a 226 GB source.
- Before installation the copy must pass `quick_check`, `foreign_key_check`,
  per-table row-count comparison, and the published feed contract: the
  `job_feed_state` pointer, job/source counts, and recomputed row/source hashes
  must match. A mismatch leaves the live database untouched and removes the
  staging file.
- The store checkpoints the WAL with `TRUNCATE`, hardlinks the live file to
  `<db>.pre-rebuild`, then atomically replaces the live path. The rollback copy
  costs no extra disk and is unlinked only after a delete guard re-validates the
  live database: an explicit `Delete old database`, or the `deleting-backup`
  phase of a reclaim run that has passed `verifying`. A store write that
  commits between the copy snapshot and the swap makes the install return
  `superseded`; the staging file is discarded rather than dropping that write.
- `Admin -> Database storage -> Rebuild current feed` shows the live phase,
  verified hashes, reclaimed bytes and the retained copy. `Roll back` restores
  the old database and consumes the backup. `Delete old database` requires
  explicit confirmation and the reviewed backup byte count, then re-verifies
  `quick_check == ok` and no foreign-key violations. It validates the completed
  run's generation with matching counts and hashes when that generation is
  still retained; if a newer feed has superseded and removed it, it instead
  validates the current published feed's counts and hashes against the stored
  rows. Only then does it unlink the duplicate and make rollback unavailable.
- Progress and the crash journal are written to `<db>.rebuild.json` at every
  phase (`running`, `staged`, `backup-created`, `complete`, `failed`,
  `rolled-back`). The journal is evidence only: a restart never resumes or
  repeats a rebuild by itself, and `/ops/storage-rebuild` reads it beside the
  retained backup so the outcome survives a bridge restart.
- A delete's own record is settled the same way, with one live-worker exception:
  a journaled `running` delete is reported as a failed attempt only when no
  worker in this process still owns its run id. A second rebuild job built for
  the same data dir (a reload, a second bridge view) therefore leaves a
  `running` delete alone while its worker is alive, instead of telling the
  operator it failed while it is still validating or unlinking. Liveness is per
  process and matched by run id, so a worker that is gone — including every
  worker after a bridge restart — still settles on the next status read.
- For the approval-gated preflight, independent validation, and rollback
  sequence, see [`plans/current-feed-full-rebuild-plan.md`](plans/current-feed-full-rebuild-plan.md).
- The automatic form of this window is `/ops/storage-reclaim`; its routes are listed in
  [`admin-bridge-api.md`](admin-bridge-api.md) and its rules are in the subsection below.

### Automatic reclaim

One journaled run decides the file is bloated, copies and verifies the current feed, and
deletes the retained copy, driving the rebuild phases through `deleting-backup`.

- **Verdict.** `reclaimable / databaseBytes` must clear `BALUFFO_RECLAIM_MIN_RATIO_PCT`
  (default 10) *and* the absolute 512 MiB floor. `reclaimable` is a bounded payload
  sample of every non-current generation plus the exact freelist; it never subtracts
  payload from `tableSizes`, because allocated pages include the current generation and
  its indexes. A database with no published generation reports `no-current-generation`
  instead of a ratio, because every row would otherwise count as history.
- **Blockers are explicit.** `active-task`, `compaction-running`, `backup-exists`,
  `free-space`, `store-unavailable`, and `sample-unavailable` refuse every start;
  `cooldown` and `auto-disabled` refuse only automatic starts. The verdict always reports
  them, so a skipped automatic run is explainable.
- **The journal is `<db>.reclaim.json`.** It records the run, its copy digests, and the
  arming and cooldown source. A restart never resumes a run; the next start settles it,
  and the rebuild journal is not its recovery path.
- **Triggers** are the compaction closeout, one check 60 s after startup maintenance
  resumes, and an idle probe every 3 h; a failed rehearsal is retried after 24 h. They
  pass `auto: true`, so the verdict, every blocker, and the cooldown still apply; a
  running retention pass coalesces them into one re-check capped at two hours.
- **Cooldown** is `BALUFFO_RECLAIM_MIN_INTERVAL_HOURS` (default 168) after a completed
  reclaim, one hour after a failed, cancelled, interrupted, or superseded one.
- **It arms itself.** A host with no recorded arm rehearses once and arms from what that
  rehearsal measured. `BALUFFO_RECLAIM_AUTO_ENABLED` is a kill switch: `0` disables
  automatic starts and the rehearsal, `1` treats automatic starts as armed (the verdict
  and every blocker still apply), and any unrecognised value is **off** — a typo must
  never read as consent. Manual controls work in every state.
- **Full disk** resolves in a fixed order (orphan staging files, then the measured gate,
  then giving up the retained copy by click only). The final step stays manual: the
  panel's **Delete old database** click, under the same byte guard.
- **Container vs desktop.** A container run takes a bridge hold
  (`409 storage-reclaim-running` on task starts) and blocks mutations with its modal. The
  hold is released by the run's terminal phase (`terminal`), at bridge shutdown
  (`shutdown`), after 60 s without a heartbeat (`watchdog`), or at the 8 h ceiling
  (`ttl`); a desktop run renders inline and unheld.
- **Auto-reclaim needs no arming click.** The dialog's `not-armed` line says Baluffo
  measures the host, rehearses after startup, and arms itself; no operator action is
  offered or needed.

### Generation-cleanup tuning rules (measured 2026-11-12)

These rules are the outcome; the subset benchmark table (110/108 MB copies,
20,000 `job_sources`, about 40,000 `jobs`, 300 s budget, `busyErrors=0`) is
preserved in
[`snapshots/generation-cleanup-levers-2026-11-12.md`](snapshots/generation-cleanup-levers-2026-11-12.md).

- **Checkpoint scheduling and `secure_delete` are the levers.** Raising the
  writer cache from 32 MiB to 64 MiB did not improve cleanup (3,479.3 vs 3,392.6
  rows/minute), and dropping `idx_job_sources_generation_job` regressed the
  matched workload (4,436.6 -> 2,753.6 rows/minute) and hit the 300 s cap. Keep
  the index.
- **Keep the 1,000-row batch under `BaluffoStore.bulk_delete_mode()`**: 80 MiB
  WAL auto-checkpoint, no duplicate 64 MiB background checkpoint while deleting,
  one final TRUNCATE. The measured maximum hold stayed under one second; do not
  raise the batch without re-measuring the hold.
- **`secure_delete=FAST` per delete transaction**, restoring the writer's prior
  policy before releasing the lock. `OFF` measured faster (417,827 rows/minute)
  but leaves more deleted payload recoverable; keep FAST unless the data
  classification changes.
- **Do not force table-size sampling during retention.** The live 211 GB store
  reports a partial sample of 1.0-1.5 s every 5 s; on the matched subset skipping
  it improved throughput 3.8% (2,829.9 -> 2,936.4 rows/minute) and cut maximum
  hold from 29.7 s to 20.5 s. Serve cached or omitted sizes during retention.
- **The final TRUNCATE checkpoint is the noisy component** (2.2-8.3 s across
  runs), so inclusive rows/minute varies (130,435-417,536; median 309,516) while
  the delete loop is faster. Do not read that variance as per-transaction
  scoping: a paired connection-scoped run took the same 8.381 s.
- **A full 211 GB confirmation is still required.** The subset and local
  store-path measurements are evidence, not that confirmation; drain the live
  retention backlog first.
- Do not retry the cache-size or index-drop levers unless the delete SQL, batch
  size, schema, or underlying storage changes.

Deferral exists because an early rebuild at launch pushed desktop starts into
the 25 s readiness deadline; the 1.44 GB freelist incident and its measurements
are in the snapshot.

### Storage health payload

`GET /ops/storage-health` exposes the storage health payload. It must include migration version, WAL mode, foreign-key state, last write error, busy count/rate, `quick_check` status, and current authority mode per surface. `compaction.running` marks a live rebuild and `compaction.interruptible` is always `false`: a compact-copy rewrite or in-place VACUUM must finish its own terminal path before the store can safely continue.

`walMaintenance.passiveCheckpoint` carries process-lifetime counters for successful PASSIVE checkpoints only: `count`, `waitMsTotal`, `holdMsTotal`, `waitMsMax`, `holdMsMax`, `waitMsLast`, and `holdMsLast`. A return with `busy != 0` is a retryable attempt and is excluded, as are TRUNCATE attempts; the counters reset when the bridge process restarts. `walMaintenance.passiveCheckpointBusyRetries` separately counts PASSIVE attempts that were actually retried after a busy result; a terminal busy attempt with no remaining retry is not counted, and this counter does not alter the successful-only timings. The record is current, not a one-way latch: every path that completes a checkpoint writes it (`checkpoint_required` for the bulk-delete/bulk-insert TRUNCATE, a backup and an install), and a `vacuum` that empties the WAL records `status: "not-needed"` with `detail: "wal-cleared"`. `attemptAgeS` carries the age of the record's own `attemptedAt` so a consumer can date it without parsing the timestamp.

`integrityCheck` carries the verification a store above the 64 MiB quick-check cap needs, because that cap defers the live check forever at container size: `status` (`ok`, `failed`, `incomplete`, `never`), `checkedAt`, `ageSeconds`, `result`, `error`, and `running`. It runs SQLite's full `PRAGMA integrity_check` on its own connection, once per interval, inside a hard budget, and never on the request path. `quickCheck` and `quickCheckDeferred` keep their existing meaning, so a deferred live check can no longer stand in for "never verified". A `failed` result latches `healthy: false` with `unhealthyReason.code: integrity_check`; an `incomplete` run records the attempt and does not latch.

The read is bounded, because a diagnostic must answer while maintenance holds the
write lock:

- Writer-only pragmas use a short lock timeout and fall back to the values
  captured while the writer was idle (`walModeSource`/`foreignKeysSource` =
  `cached-busy`, `healthLockBusy: true`); the payload is cached per data dir for
  a few seconds (`healthSource`, `healthCacheAgeMs`) and `healthTiming` reports
  the cost.
- Table-size sampling installs a SQLite progress handler and reads column lengths
  instead of materializing payloads, so one oversized row cannot hold the
  single-flight read past its budget; an interrupted sample with no complete
  snapshot is returned as `tableSizes.status == "partial"` rather than as an
  unavailable panel.
- A timed-out refresh never replaces the last complete snapshot: the route keeps
  returning it with its original `capturedAt` and retries on the short
  partial-cache cadence, so a sampler that stays over budget does not re-render
  the panel as partial every poll. A complete sample replaces it immediately.
- A capped breakdown still reconciles: tables beyond the cap are pooled into
  `otherBytes`, so the listed rows plus `otherBytes` account for
  `allocatedBytes`; a sampled estimate that overshoots the file clamps
  `otherBytes` to zero rather than going negative.
- A successful compaction, current-feed rebuild install, or rollback clears the
  cached breakdown and the retained complete snapshot and bumps the store's
  database-file generation; the bridge stops serving the short-lived health
  payload once that generation moves, so the next poll measures the new file
  rather than reporting pre-reclaim sizes for the rest of the cache window. A
  payload assembled while a rewrite lands is not cached. If that read cannot
  finish, the route reports stalled rather than reusing the invalidated payload.
- A read that cannot run at all reports `healthStalled: true` and
  `healthSource: "unavailable"` while leaving `healthy` at its last known value:
  a diagnostic that did not run is not evidence of corruption and must not raise
  the Admin storage alert.
- It also reports `walMaintenance` and `compaction` status records (including
  `deferred`, `skipped-busy`, `held-active-task`, and `postServeRun`, plus the
  gate settings `idleGateS`/`idleMaxWaitS`, `largeDatabaseIdleS`,
  `heldByActiveTask`, and `lastWriteAgoS`) so skipped, held, or failed
  maintenance is diagnosable without the bridge log.
- Admin renders `tableSizes` in a Runtime Database Storage panel beside Stored
  Profiles Overview; it reads the route once after startup by joining the serial
  startup bridge lane, so the read waits behind the bootstrap heavy loads instead
  of racing them; it refreshes on an explicit Refresh click and defers while the
  active-work gate is held. While an explicit maintenance pass is running and the
  gate is clear, the panel adds one bounded status poll: 3 s for the first two
  minutes, 15 s after that, stopping when the pass ends or after 30 minutes. It
  never schedules that poll while active work holds the gate.

### Storage diagnostics and maintenance routes

The unbounded exact follow-up is a separate, explicit background job, not part of the health route: `POST /ops/storage-diagnostic` starts one read-only worker per data dir, `GET /ops/storage-diagnostic` reports its phase/progress/result, and `POST /ops/storage-diagnostic/cancel` asks one run to stop through SQLite's progress handler. The cancel body must carry that run's `runId`; a missing or stale token is rejected with `stale: true` and cannot stop a newer diagnostic. When `dbstat` is present it reports exact per-table and per-index allocated bytes; when it is absent the result says `tableSizes.status == "unavailable"` and never substitutes the bounded rowid sample. Independently of allocation support, it groups `job_sources` by `feed_generation` and reports exact row counts, payload JSON bytes (`length(CAST(payload_json AS BLOB))`), and stored-text bytes. The job measures aggregates only; it does not return row payloads or become an arbitrary SQL surface. A completed job is held in process memory for Admin until the bridge restarts or a new run replaces it. Admin can save the completed result as a JSON file for an incident. The export is generated client-side from the completed `storageDiagnostic` payload: it adds only `kind: "baluffo.storage-diagnostic"`, `schemaVersion`, and `exportedAt`, preserves the exact table and generation totals unchanged, and does not trigger another scan or add a bridge route.

The same route accepts `mode: "quick"` for a bounded first look. It reads page counters and current feed state, reads the current `jobs` count from `job_feed_state`, and samples stored row bytes for the current and older generations; it never groups `job_sources`, groups `jobs`, or runs `dbstat`. The row-byte estimate measures every table's current-generation rows through the generation-leading index first, then spends only the remaining budget on whole-table sequential rowid windows, so a multi-hundred-gigabyte store answers without a full scan and a slow older-row sample cannot hide another table's current figures. It excludes indexes and is marked partial when a sample deadline expires. `rowBytesProbe.currentComplete` and `totalComplete` state whether every table's current measurement and full current/older measurement completed; a partial current sum may be present while either flag is false, and `currentShare` is omitted until the total comparison is complete. The quick result is aggregate-only, read-only, cancellable through the same progress handler, and held in the same in-process job. It is a diagnosis, not a cleanup authorization: old generations are removed by the post-serve retention pass after the current generation is established.

Before that destructive action, Admin can call the read-only `GET /ops/storage-maintenance/preview`. It uses the same generation selector and delete cap as the pass, keeps the current generation out of the candidate list, and reports per-version job/source row counts, bounded payload-byte estimates, the current-feed protection flag, free disk space, and reusable SQLite pages. It never writes generation stats or schedules retention; payload bytes are estimates and actual file shrinkage still depends on compaction. The preview uses cached generation stats first; missing legacy counts get one shared two-second deadline and fall back to bounded-sample lower bounds when interrupted. Admin allows 45 seconds with an in-progress state, and the container gateway uses its existing 60-second heavy-route budget.

Admin also exposes that cleanup as an explicit **Run maintenance** action in the Runtime Database Storage panel. `POST /ops/storage-maintenance` starts one forced, bounded pass through the same scheduler, keeps the current generation, and refuses to schedule while an active task holds compaction or while a rebuild or reclaim copy is running: retention's deletes would make the copy's install gate reject the rebuild as superseded. The route only hands the pass to the background worker; it does not wait, and a pass that hits a cap leaves the normal 30-second follow-up in place. The response reports `started`, `alreadyRunning`, and the current `runtimeRetention`/`compaction` records so an operator can tell a new pass from a held or already-running one. While the pass runs, `runtimeRetention` carries `phase`, `stage`, `elapsedMs`, `processedRunCount`/`totalRunCount`, and deletion counters; those fields advance before the pass completes. Admin polls `/ops/storage-health` for them and stops when `running` is false.

A running pass can be stopped with `POST /ops/storage-maintenance/cancel`. The cancel body must carry the active `runtimeRetention.runId`; a missing token or one from an older pass is rejected with `stale: true` and leaves the newer pass running. Cancellation is checked only at bounded batch and phase boundaries, so the current SQLite transaction, bulk-delete pragmas, and WAL restoration finish normally; no new batch starts. A pass that is scheduled but has not entered its worker yet reports `starting: true` with `running: true`; a stop requested then is honored before the first mutation. The status moves to `cancelling` and then `cancelled`, with the counters reached so far. Already deleted rows stay deleted, and a cancelled pass does not schedule a follow-up or start compaction. The Admin **Stop maintenance** button appears only while `runtimeRetention.running` is true and is disabled once stopping is requested. Compaction is not cancellable: while `compaction.running` is true, Admin labels the control **Stop feed cleanup**, keeps it available only for the retention pass, and reports that compaction cannot be safely interrupted. When retention is not running, the control is hidden and the panel reports the compaction state instead.

The payload also carries `writeLock`, refreshed from the live store even when
the rest is cached or stalled: `held`, `threadName`, `threadId`,
`threadNativeId`, `operation`, `depth`, `acquiredAt`, and `heldMs`. Admin's
Runtime Database Storage panel shows the holder, operation, and held duration,
with explicit fallbacks for "No write lock held" and an unavailable field.

### Admin storage panel shape

The panel is the operator surface for the routes above; its layout is a contract, not
styling:

- **Closed on every Admin load.** The panel's own health read starts on first open; until
  any snapshot arrives (Action Center payload or a maintenance poll), the collapsed
  summary reads `Open to load`. Expansion is never persisted.
- One card answers "how big is this, and is it healthy": database size, reusable space
  (the SQLite freelist — disk headroom belongs only to the shrink section), last check,
  integrity, write lock, the largest tables, and the on-demand quick-check estimate. Raw
  table names stay on screen so a number can be matched to `sqlite3` or a support thread.
- Refresh and Quick check are the only primary controls. Every mutating or measuring
  control sits behind one Advanced disclosure grouped Cleanup, Shrink, Rebuild, Audit,
  and each control's tooltip states what the click costs.
- Collapsing Advanced hides no state: the retained copy is announced in the body, and a
  running maintenance, rebuild, or reclaim shows its own progress line and Stop there.
- **Run maintenance and Stop stay.** The pass is the store's own post-serve path, so the
  control's unique value is "now", not "at all" — and its Stop is the only abort for a
  running compaction short of a bridge restart.
- One terminal outcome stays in the collapsed summary through a reload until Dismiss or
  the next finished run; a failed, interrupted, or superseded run also becomes a
  `storage_run` Action Center row. The outcome is keyed to install id and data directory,
  so a shared browser origin cannot show another install's result.

## Migration Safety

Milestone 1 is skeleton-only. It must not shadow-write lifecycle, sync, source-run, or jobs data.

Each later authority migration follows this surface-by-surface sequence:

1. JSON remains read authority.
2. Writes are mirrored into SQLite.
3. SQLite projection is compared with the existing JSON/API compatibility shape.
4. Cutover state advances only after the required consecutive matching packaged runs.
5. Reads switch to SQLite while compatibility exports continue.

Cutover and rollback state must be persisted, not just held in memory.

Rollback triggers include failed migration, failed `quick_check` or integrity check, repeated busy timeout, or projection mismatch. On rollback for a surface that supports it, reads stay on or return to the JSON path, the store is marked unhealthy, and the SQLite file is retained for diagnosis. Runtime code must not auto-delete the database. The source registry is not a rollback surface once `sourceRegistry=sqlite`: SQLite remains authoritative, and registry read, write, verification, or export failures are diagnosed without switching it to JSON.

Milestone 3 cutover is complete for `taskRuns`, `taskEvents`, and `syncRuns`: new stores seed those authority modes as `sqlite`, while projection mismatches or SQLite read/write failures persistently roll the affected surface back to `json`.

Every lifecycle save mirrors the bounded `taskRuns` projection into SQLite in **one transaction** (`TaskRuntimeStore.upsert_task_runs`), not one commit per row. The projection is bounded by `task_row_limit` (240), so per-row commits cost a full WAL commit each — ~90 ms apiece on a mature runtime database, which made a single lifecycle transition take ~15 s and held the bridge's `startup_sync_schedule` startup step for that long. The batched upsert keeps the same rows and the same terminal-immutability guard (in the `ON CONFLICT` update predicate, with the synthetic `event_only` placeholder exception) with one commit; the parity comparison still runs against the JSON projection afterwards. An explicit lifecycle terminal repair or `start_run(restart=True)` passes an override through the batch so a terminal row can be corrected or replaced without leaving the projection on the old state.

Milestone 4 cutover is complete for `sourceRuns`: new stores seed `sourceRuns=sqlite`, terminal bridge-started fetch reports mirror source rows into `source_runs`, and source-run read/write/parity failures persistently roll the surface back to `json`.

Milestone 5 cutover is complete for `jobsFeed`: new stores seed `jobsFeed=sqlite`, bridge-managed terminal fetch closeout and direct availability reconciliation publish canonical rows through generation-scoped SQLite tables, then regenerate the private full JSON plus public light/startup projections. Pipeline finalization, bootstrap promotion/rollback, and bridge reconciliation share a re-entrant cross-process data-directory lock. Finalization performs its pre-compute lifecycle refresh/direct-live merge without the lock and holds it only for the authoritative feed/lifecycle commit; dedupe, lifecycle computation, quality audits, report construction, and non-feed artifacts run outside it. Writers wait through contention, reload lifecycle authority after acquiring the lock, and direct transitions recheck evidence freshness before mutation. Direct reconciliation restores the exact previous generation and both plain/gzip physical projections on lifecycle/export failure. Jobs-feed failures retain SQLite generations for diagnosis.

Fetch finalization computes a canonical content hash before staging anything. The projection keeps every published field, nested source bundle, and row order, but omits the observation timestamps (`lastSeenAt`, `fetchedAt`) and the availability timestamps (`availabilityCheckedAt`, `availabilityVerifiedAt`, `availabilityUnavailableAt`, and the nested evidence `checkedAt`). If that hash equals the current published generation's canonical hash, the run records `jobs_feed_content_unchanged` and returns success without calling `stage_feed`, publishing a generation, or exporting the SQLite generation. The JSON written by finalization keeps its newer volatile timestamps. The retention cap, generation cleanup, and VACUUM gate are unchanged.

Milestone 6 cutover is complete for `sourceRegistry`: new stores seed `sourceRegistry=sqlite`, registry active/pending/rejected rows and tombstones publish through generation-scoped SQLite tables, and successful authoritative publishes regenerate compatibility JSON/gzip exports. Once `sourceRegistry=sqlite`, SQLite remains authoritative. Registry read, write, verification, or export failures are diagnosed without switching the registry to JSON. Missing or divergent JSON exports are repaired from the published generation when possible, and a direct edit to an export cannot supersede it. A guarded initial seed or a refused pre-cutover migration is separate from rollback: a SQLite store with no published generation seeds the first generation from the JSON exports under the registry write lock, and the one-time pre-cutover move switches to SQLite only after its guards pass and never sets `sourceRegistry` to `json`.

## Compatibility Exports

Supported projections and temporary private JSON handoffs remain generated until their owning surfaces are separately retired.

Rules:

- Runtime evidence files are canonical JSON or gzip JSON artifacts, not journal-overlay artifacts.
- Registry journaling is registry-only and bounded.
- `jobs-unified-light.json` is the sole supported public Jobs feed; `jobs-unified-startup.json` is its bounded same-generation boot cache.
- Do not add cache hashes inside `jobs-unified-light.json` rows. Use sidecar metadata or bridge metadata.
- `jobs-unified.json` is deprecated/internal and must not be served or consumed by frontend code. It remains temporarily for pipeline-to-bridge ingestion, direct CLI output, and JSON fallback rollback. Delete it only after pipeline generations reach SQLite without a public-path handoff, direct CLI has an explicit alternative output, and rollback uses retained SQLite generations.
- CSV generation, publication, launcher handling, and report size/output fields are removed; there is no on-demand replacement.
- After M6, `source-registry-active.json`, `source-registry-pending.json`, `source-registry-rejected.json`, and `source-registry-tombstones.json` remain compatibility/debug exports. When `sourceRegistry=sqlite`, bridge-owned registry routes publish SQLite first, then regenerate those exports. Once a SQLite generation exists, direct CLI or manual writes to those JSON exports are drift: they cannot supersede the stored generation, a bridge registry read repairs the exports from it when possible, and the authority mode remains `sqlite`.
- Registry reads do not persist normalization. `load_state()` normalizes and reports the drift (including the auto-heal report), and the next explicit mutation persists it; a read-modify-write without the writer lock could replace a mutation that landed between the read and the write. The only writes a read path may perform are first-install default seeding (only when the read status is `absent`, never to replace a readable empty registry), corruption repair (quarantine the unreadable active file, then reseed defaults), and the first SQLite generation seeded from the JSON exports; each takes the registry write lock and re-checks inside it.
- Corrupt is not absent. The loader stays forgiving for readers (a bad file resolves to the committed seed), but the writer that would seed defaults asks for the read status: only `absent` seeds. An `unreadable` or `invalid` live file has its base candidates, journal and lean metadata sidecar moved to `data/source-registry-quarantine/` first, with a `source_registry_active_corrupt` storage diagnostic naming the copies; `persist_state()` applies the same quarantine to a corrupt pending or rejected file (`source_registry_state_corrupt`) before a mutation rewrites it. If quarantine itself fails, `SourceRegistryCorruptError` is raised and the live file is left untouched. The live registry is never clobbered to recover from corruption.
- Registry replaces are durable. Temp files are fsynced before `os.replace` and the parent directory after it (journal appends flush and fsync), so a power loss cannot leave the new name pointing at unwritten blocks. When a replace cannot proceed, the fallback moves the existing target aside to `target.<pid>.<ns>.bak`, retries, restores the backup on failure and deletes it on success — it never unlinks the only copy.
- Full fetch/dedup/source evidence moves to filesystem-backed archives with a JSON manifest, not SQLite.
- After M4, bridge-started terminal `jobs-fetch-report.json` is a compact compatibility/debug export with lean source rows and `sourceRuns.sourceDetailsArchive` refs; it drops `sourceFamilies` rows that duplicate child source rows (it keeps childless families such as excluded sources), keeps `workItems` lean, and removes the write-only dedup-key lists from `summary`. SQLite keeps every source field except `details`, which the archive owns, so the full fetch-report view still hydrates and `source_audit_sweep` rebuilds its child rows from the archive. Compaction applies to every bridge-started terminal report in `sourceRuns=sqlite`, including runs with no source details (no archive is written then). Direct CLI or old full reports remain valid JSON fallback.

## Source Sync

The source-sync write contract is a committed v3 manifest plus immutable shard payloads. The v2 monolith remains a read fallback only when no trusted committed v3 manifest exists. The committed manifest must not point at shards before every referenced shard exists and validates.

Push protocol contract:

1. Read the last committed manifest if present.
2. Build shards from the current registry projection.
3. Push only changed immutable shard paths.
4. Validate pushed shards by hash and read-back where needed.
5. Update the committed manifest only after all referenced shards validate.
6. Leave the old committed manifest untouched if shard push fails.
7. Garbage-collect old unreferenced shard objects only after a successful commit, with path-prefix validation and a per-run deletion cap.
8. Report garbage-collection warnings after a successful commit without rolling the commit back.

Pull protocol contract:

- Read only the committed v3 manifest.
- Validate schema, content hash, shard list, and per-shard SHA-256.
- Fall back to v2 monolithic `source-sync.json` only when v3 is absent.

Push sync results, task summaries, and push/preview timing history keep legacy size fields (`sizeBytes`, `maxSnapshotSizeBytes`, `sizeWarning`) and add authoritative v3 pressure fields: `snapshotFormat`, `shardCount`, `changedShardCount`, `shardsPushedBytes`, `shardsReadBytes`, `totalShardBytes`, `manifestSizeBytes`, `shardCapBytes`, and `shardHashes`. Pull timing history additionally records `shardReadDurationMs`. `storageMetrics.sourceSyncSnapshots` records `snapshotCount`, `sizeBytes` statistics, `maxSnapshotSizeBytes`, `latestSizeBytes`, `latestSizeWarning`, `latestWouldChange`, and the shard subset `snapshotFormat`, `shardCount`, `changedShardCount`, `shardsPushedBytes`, `manifestSizeBytes`, `shardCapBytes`, and `shardHashes`; it does not record `shardsReadBytes`, `totalShardBytes`, or `shardReadDurationMs`.

Source sync must not include jobs, fetch reports, local source-policy review state, or evidence archives.

## Evidence Archives

Evidence archives are filesystem-backed and tracked by:

```text
data/evidence-archive-manifest.json
```

Default policy:

- total archive budget: 500 MiB
- per-run compressed debug archive warning: 25 MiB
- default retention window: 90 days
- never evict current active-run evidence
- evict unpinned oldest first, then largest non-pinned archives if still over budget

Compatibility exports such as `jobs-unified-light.json` are not debug archives.

After M4, terminal source `details` for bridge-started fetches are written to gzip archives and referenced from both `source_runs.evidence_ref_json` (surfaced as `evidenceRefs` in source-run JSON rows) and the compact fetch report. `/ops/fetch-report` hydrates details from SQLite/archive while `sourceRuns=sqlite`; rollback to JSON leaves the compact or full report available for diagnosis. The compact export is a compatibility/debug artifact, not the diagnostic store: families with child rows are not duplicated into it (childless excluded families are kept, and `sourceRuns.familyRowCount` exposes the expected family total), `workItems` keep only identity/outcome fields, and the bridge records the before/after byte counts on its `fetch_report_compacted` diagnostic so the size contract is observable.

## Size Budgets

Hot-path payload growth must be impossible by test.

| Payload | Suggested budget |
|---|---:|
| single task row | 32 KiB |
| task history row | 64 KiB |
| live task summary | 256 KiB |
| compact fetch report | 1 MiB |
| `/ops/task-state?view=summary` response | 256 KiB |
| `/ops/fetch-report?view=summary` and `/ops/fetch-report?view=live` response | 64 KiB |
| `/registry/conflicts?view=summary` response | 256 KiB |
| `/ops/task-live/fetch` response | 1 MiB unless paginated |
| per sync shard | 5-10 MiB |
| compressed debug archive | warning at 25 MiB |

Summary-route budgets cover compute time as well as response size. Admin startup and active/final-state routes must avoid full registry normalization, JSON parity checks, work-item expansion, full fetch-report parsing, and full conflict-card/evidence construction. This applies while `sourceRegistry=sqlite` and while a legacy or pre-cutover store still uses `sourceRegistry=json`; JSON-mode summaries may use lightweight artifact counts/fingerprints instead of exact normalized registry state. `/registry/conflicts?view=summary` may return `summaryStatus: "pending"` when exact conflict counts are not already cached.

## Benchmark Contract

For every milestone that changes runtime storage authority:

- Capture a JSON-baseline run before migration.
- Capture an equivalent shadow or authoritative run with the same source set and comparable artifact sizes.
- Full discovery/fetch wall-clock time must not regress by more than 5% without an explicit acceptance note.
- Admin live progress route latency must not regress by more than 10% without a root-cause note.
- Large artifact rewrites must decrease for the migrated surface or the tradeoff must be documented.
- `storageMetrics` must show equal or lower hot artifact bytes, registry journal bytes, and source-sync pressure for migrated surfaces unless a migration note explains otherwise.
- Compatibility exports must remain byte-contract compatible where existing frontend or docs require them.
