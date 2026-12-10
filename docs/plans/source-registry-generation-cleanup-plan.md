# Source-Registry Generation Cleanup Plan

> - **Class:** cleanup
> - **Trigger:** the cutover is complete, the live generation snapshot is recorded read-only, and the user approves the exact delete preview.
> - **Verified against:** `920bdba0` (pushed tip) and the local live replica `baluffo-live-repro` (image `0.3.077`), read-only, 2026-12-10.
> - **Status:** Proposed; blocked until the cutover completes and the live snapshot is measured. No rows have been deleted.

## Scope

The SQLite cutover leaves every published generation in the database. A generation is a
full snapshot of the source registry: active, pending, and rejected rows, plus
tombstones. The current generation is the only one the app reads. The older generations
are full copies that support rollback and audit, but nothing removes them on a schedule.

This plan measures the retained data, proposes a keep rule, and gives the ordered steps.
It does not delete anything. The cleanup is separate from the cutover and from the
13-row registry apply.

In scope: `source_registry_rows` and `source_registry_tombstones` for non-kept
generations. Out of scope: `source_registry_state`, `storage_authority_modes`, `jobs`,
`job_sources`, `sources`, `source_runs`, `task_runs`, the served JSON exports, backups,
and the 13-row apply.

The host was not touched. The numbers below are from the local live replica
`baluffo-live-repro` (image `ghcr.io/deathuman/baluffo:0.3.077`), opened `mode=ro` with
`PRAGMA query_only=ON` on 2026-12-10. The same read-only check must run on the host
after the cutover. The live set decides the exact delete list.

## Measured baseline (local live replica)

| Item | Value |
|---|---|
| Database | `236,650,496` B (225.7 MiB); WAL `5,681,512` B (5.4 MiB) |
| Free pages | `0`; page size `4,096` B |
| Free disk | `1,007,848,042,496` B (1.01 TB) |
| Current generation | `registry_20261210T124355196070000_009cd0ac56ac` |
| Current state | `3,081` active / `875` pending / `0` rejected; tombstones `0` |
| Published | `2026-12-10T12:43:55Z`; reason `discovery_auto_approval` |
| Generations | `5` |
| Registry rows | `19,723`; current `3,956`; older `15,767` (79.9%) |
| Payload | `65,127,678` B (62.1 MiB); `13.0–13.05` MB per generation |

| Generation (UTC) | Rows | Active | Pending | State hash | Age | Role | Keep? |
|---|---:|---:|---:|---|---:|---|---|
| 2026-12-10 08:53:20 | 3,934 | 3,059 | 875 | `9e82f04f784e…` | 10.28 h | Local pre-cutover counts | yes |
| 2026-12-10 09:07:12 | 3,942 | 3,067 | 875 | `5f20274d6aae…` | 10.05 h | Discovery | floor |
| 2026-12-10 10:28:13 | 3,942 | 3,067 | 875 | `5f20274d6aae…` | 8.70 h | Cutover seed | yes |
| 2026-12-10 10:30:20 | 3,949 | 3,074 | 875 | `4be5203407b0…` | 8.66 h | Previous (pipeline) | yes |
| 2026-12-10 12:43:55 | 3,956 | 3,081 | 875 | `44f1a965df71…` | 6.44 h | Current | yes |

The five generations span 3.8 hours. The local run is a seed and a pipeline burst, not
a steady cadence; a fixed 7-day window would keep many more full snapshots than the
four to six needed for rollback. The 09:07 and 10:28 generations have the same state
hash (`5f20274d6aae…`); the seed at 10:28 preserves that state, so 09:07 is redundant
once it reaches the 12-hour floor. The 08:53 generation has the pre-cutover counts
(`3,059 / 875 / 0`) but its state hash is `9e82f04f784e…`, not the live preflight
`b9901217…`. Treat it as a local count baseline; the live `--seed` generation is the
authoritative pre-cutover baseline.

Evidence: `_out/generation-measure.json`. The measurement script is
`_out/measure_generations.py`.

## Keep rule

Keep the union of:

1. The current generation.
2. The cutover seed generation from `--seed` (the exact pre-cutover state).
3. The local pre-cutover-count baseline when it differs from the seed. On live the
   seed is authoritative; in the local proxy the count baseline is `08:53`.
4. The newest two predecessors of the current generation.
5. The generation named in the latest verified backup.
6. Any generation younger than 12 hours, so a same-day rollback does not depend on a
   backup restore.

Delete a generation only when all of these are true:

- It is outside the keep union.
- It is at least 12 hours old, measured from the generation token and its row
  `updated_at`.
- A read-only preview lists its exact ID, rows, payload bytes, and delete reason.
- A verified SQLite backup exists and opens read-only.
- The user approved the exact preview.
- The pass has at most 4 generations and 20,000 rows.

Never delete the current, seed, pre-cutover, or backup generation, or a generation
younger than 12 hours. If the keep union plus the 12-hour floor is larger than 6
generations, stop and review; do not force a delete.

At measurement the keep union is all five generations, because `09:07` is 10.05 hours
old. A preview now deletes 0 rows; that is the correct first result. After `21:07Z` on
2026-12-10, when `09:07` reaches 12 hours, the keep set is the four generations `08:53`,
`10:28`, `10:30`, and `12:43`: `15,781` rows and `52,107,791` B of payload. The delete
set is `09:07`: `3,942` rows and `13,019,887` B. Its state hash equals the seed's, so no
unique state is lost.

Do not call `SourceRegistryRuntimeStore.cleanup_old_generations()`. It keeps only the
current generation and deletes up to four older generations per call; it has no keep
argument (`src/storage/source_registry_runtime.py:458`, pinned by
`tests/storage/test_source_registry_runtime.py:125`). It would remove the seed and the
rollback generations. A publish path can call it after a write
(`src/bridge/registry_service.py:1144`), and `tools/coverage_registry_apply.py:577` calls
it after its read-back, so stop the app, and do not run that tool's apply, during the
cleanup.

The database file will stay near 236.7 MB after a delete; the pages become free for
reuse. Do not promise a file reduction. The app's compaction policy can shrink the file
later under its own gates.

## Live measurement

After the cutover, with authority `sqlite` and no active task, run the cutover plan's
exact read-only check with `EXPECTED_AUTHORITY=sqlite`; it opens the database `mode=ro`,
sets `PRAGMA query_only=ON`, and checks the counts, hashes, and `orphanRowCount`. Then
read the per-generation detail:

```sql
SELECT registry_generation,
       COUNT(*) AS rows,
       MIN(updated_at) AS first_updated,
       MAX(updated_at) AS last_updated,
       SUM(LENGTH(payload_json)) AS payload_bytes
FROM source_registry_rows
GROUP BY registry_generation
ORDER BY last_updated DESC;

SELECT registry_generation, COUNT(*) AS tombstones
FROM source_registry_tombstones
GROUP BY registry_generation;
```

Also record `source_registry_state` (pointer, counts, hashes, `published_at`), the
database and WAL sizes, `PRAGMA page_count`, `page_size`, `freelist_count`, and free
disk. Save the result as host evidence. Do not write, and do not copy the database by
hand. Stop if the authority is not `sqlite`, the pointer is empty, a task holds the
store, or the counts or hashes do not match.

The live snapshot is blocked until the cutover. If the live database has only the seed
and one or two newer generations, the first preview may delete nothing. That is a valid
result; do not force a cleanup.

## Ordered steps

| # | Step | Gate |
|---|---|---|
| 0 | Wait for the cutover and an idle window. | Authority `sqlite`; no fetch, pipeline, discovery, sync, rebuild, retention, or compaction running. The 13-row apply is not in this window. |
| 1 | Run the read-only measurement. | `mode=ro`; `PRAGMA query_only=ON`; kept state hash and counts match; evidence saved. |
| 2 | Build the preview with a stdlib-only script. | Applies the keep rule; lists every generation with keep or delete and the expected rows and bytes. No writes. |
| 3 | Approve the preview. | The current, seed, pre-cutover, and backup generations are present; no delete is younger than 12 h; at most 4 generations and 20,000 rows; free disk is at least 3× the database plus WAL plus 256 MiB. The user approves the exact IDs. |
| 4 | Back up the database. | Stop the app; SQLite backup API to a path outside `/data`; SHA-256; open read-only; `quick_check` returns `ok`; the state row and current/seed generations are present. |
| 5 | Delete offline in one transaction. | App stopped; `BEGIN IMMEDIATE`; delete tombstones, then rows, for each approved generation; `changes()` equals the preview; the state row is unchanged; commit. Roll back on any mismatch. |
| 6 | Verify. | `PRAGMA quick_check` is `ok`; state hash, pointer, and counts unchanged; kept counts match; deleted generations have 0 rows; app `/app/ready` is healthy; exact summary matches; one normal fetch or pipeline publishes a new generation. |
| 7 | Record and close. | Save the preview, result, and backup hash to host evidence. When the user accepts the rule, move it to `docs/storage-contract.md` and delete this plan. |
| 8 | Do not run a manual shrink in the first cleanup. | The app's normal compaction policy may shrink the file on its own under its own gates. A manual `VACUUM INTO` copy needs separate approval, a second backup, and a maintenance window. |

Step 5 must not call `cleanup_old_generations()`. It must not touch any table other than
`source_registry_rows` and `source_registry_tombstones`. A registry publish and
`tools/coverage_registry_apply.py --apply` must not run between the backup and the
delete.

## Stop conditions

Stop and report; do not delete, retry with a writable open, or normalize the failure.

- Authority is not `sqlite`, or `current_generation` is empty.
- A fetch, pipeline, discovery, sync, rebuild, retention, or compaction task is active,
  or the store write lock is held.
- The backup fails `quick_check`, does not open read-only, or its hash differs.
- The preview misses the current, seed, pre-cutover, or backup generation.
- A delete candidate is younger than 12 hours.
- The pass exceeds 4 generations or 20,000 rows.
- The state hash, pointer, or counts change before the delete.
- Free disk is below 3× database plus WAL plus 256 MiB.
- A kept generation's count changes, or `quick_check` fails after the delete.
- The deployed image or schema differs from the cutover image and migration `009`.

## Rollback

The cleanup does not change the current state. If the app fails, stop it and restore the
pre-cleanup database backup. The kept previous and seed generations support a pointer
rollback on a scratch copy; do not write the pointer on live without a separate plan.
Do not run `cleanup_old_generations()` or the 13-row apply as recovery. Keep the
pre-cleanup backup for at least 7 days and until one successful fetch or pipeline cycle
after the cleanup.

## Open items

| Item | Status | Next step |
|---|---|---|
| Live retention snapshot | Blocked: the host was not touched and the cutover is pending. | Run the read-only measurement after the cutover. |
| Keep rule | Proposed. | User approval, then preview the exact live set. |
| Cleanup script | Not written. | Add a stdlib preview/apply script with a 5-generation fixture, a 12-hour floor test, and a test that refuses to delete the current or seed generation. |
| Pre-cleanup backup | Not taken. | Take it in step 4 before any delete. |
| Existing cleanup function | Verified: keeps only the current generation; deletes up to 4 per call. | Do not call it; stop publishes during the cleanup. |
| Durable rule | Proposed here. | Move the accepted rule to `docs/storage-contract.md`, then delete this plan. |
| 13-row apply | Separate; blocked on `0.3.080` route truth. | Do not mix it into the cleanup window. |
