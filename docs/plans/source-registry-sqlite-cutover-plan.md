# Source-Registry SQLite Cutover Plan

> - **Class:** cleanup
> - **Trigger:** the user approves the cutover and the live fetch/pipeline window is idle
> - **Verified against:** `d89ffa7b`
> - **Status:** Locally rehearsed end to end on 2026-12-10. The tool and this plan are committed at `0.3.078`; the `0.3.078` image is not built. A local check image built from the dirty `0.3.077` tree contains the tool and serves SQLite on a byte-verified copy of the local volume (see below); it is not a release or live-flip artifact. No live change was made.

## Scope

Move the live container's `sourceRegistry` authority from JSON to SQLite. This plan
does not change live: the 2026-12-10 local run below is a functional rehearsal on a
copy, not a live write.

The JSON client review is complete. The 13-row registry apply stays separate: it is
blocked until a build with Phase 1 route truth is deployed. This plan does not seed
that apply and does not use `coverage_registry_apply.py` as a bootstrap tool.

## Preflight snapshot (2026-12-09, read-only)

| Item | Value |
|---|---|
| Bridge | `http://192.168.50.61:8877`, appVersion `0.3.077` |
| Cutover image | not built; `0.3.077` does not contain the seed tool |
| Authority | `sourceRegistry=json` (`/registry/summary?view=exact`, `/ops/storage-health`) |
| Migration | `009` |
| Exact counts | `3,059` active / `875` pending / `0` rejected |
| Exact state hash | `b9901217be10367ded772aa1a12732f9624f80a9d99e001592452988ec8d69e5` |
| Tombstones | `0` |
| Hidden / deferred / duplicate pending | `32` / `122` / `14` |
| Database | `171,216,896` B (163.3 MiB); WAL `4,128,272` B |
| Free disk | `1,696,388,621,312` B of `3,854,034,135,040` B (1.54 TiB) |
| `source_registry_state` | 1 row; `current_generation` is not exposed by the API |
| `source_registry_rows` | about `1,953` rows, sampled by the table-size report |
| `source_registry_tombstones` | 0 |
| Storage health | healthy; integrity check passed `2026-12-09T09:04:34.740991Z` |
| Active work | pipeline `pipeline_6912426560`, fetch `fetch_bc07226a95` |

The API cannot answer the generation question. `GET /registry/summary?view=exact`
hard-codes `generation: ""` on the JSON path, and no route exposes
`source_registry_state`. The `1,953` row figure is a sampled estimate, not an exact
count.

`1,953` also matches `1,879` active + `74` pending, the stale served export. That is
strong evidence that the sampled rows are an old generation seeded from the export,
not the live `3,059 / 875 / 0` state. The exact check decides. Do not assume it.

The served JSON export is a published snapshot, not live truth. A mutation does not
refresh it. Never use its `1,879` rows as a count gate.

## Exact host-side read-only generation check

Run this on the Umbrel host. It opens the database with `mode=ro`, sets
`PRAGMA query_only=ON`, reads only, and exits `1` when any of its ten encoded gates
fails. The busy, version, quick-check, live-truth, rehearsal, and backup gates are
separate manual checks. The container image has no `sqlite3` command-line tool, so
use the host's Python 3. The same script runs in a one-off container with the data
volume mounted; that is how the 2026-12-10 local run executed it. Add
`quickCheckOk` when the script runs inside the container; the local check reports it
as an eleventh gate.

```bash
ssh umbrel@192.168.50.61 'EXPECTED_AUTHORITY=json python3 -' <<'PY'
import hashlib, json, os, sqlite3, sys
from pathlib import Path

DATA = Path("/home/umbrel/umbrel/app-data/deathuman-baluffo/data")
DB = DATA / "baluffo-runtime.db"
EXPECTED_AUTHORITY = os.environ.get("EXPECTED_AUTHORITY", "json")
EXPECTED = {"active": 3059, "pending": 875, "rejected": 0, "tombstones": 0}
EXPECTED_STATE_HASH = "b9901217be10367ded772aa1a12732f9624f80a9d99e001592452988ec8d69e5"
EXPECTED_MIGRATION = "009"

def dumps(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))

def sha(value):
    return hashlib.sha256(dumps(value).encode("utf-8")).hexdigest()

conn = sqlite3.connect(f"file:{DB}?mode=ro", uri=True)
conn.row_factory = sqlite3.Row
conn.execute("PRAGMA query_only = ON")

row = conn.execute("SELECT * FROM source_registry_state WHERE id = 1").fetchone()
state_row = dict(row) if row else {}
generation = str(state_row.get("current_generation") or "")

rows = conn.execute(
    "SELECT bucket, payload_json FROM source_registry_rows "
    "WHERE registry_generation = ? "
    "ORDER BY CASE bucket WHEN 'active' THEN 0 WHEN 'pending' THEN 1 ELSE 2 END, row_ordinal",
    (generation,),
).fetchall()
state = {"active": [], "pending": [], "rejected": []}
for item in rows:
    state[item["bucket"]].append(json.loads(item["payload_json"] or "{}"))

tomb_rows = conn.execute(
    "SELECT tombstone_key, payload_json FROM source_registry_tombstones "
    "WHERE registry_generation = ? ORDER BY row_ordinal",
    (generation,),
).fetchall()
tombstones = {
    item["tombstone_key"]: json.loads(item["payload_json"] or "{}") for item in tomb_rows
}
tombstone_hash = sha(
    [{"key": key, "payload": tombstones[key]} for key in sorted(tombstones, key=str.lower)]
)

declared = {
    "active": int(state_row.get("active_count") or 0),
    "pending": int(state_row.get("pending_count") or 0),
    "rejected": int(state_row.get("rejected_count") or 0),
    "tombstones": int(state_row.get("tombstone_count") or 0),
}
actual = {
    "active": len(state["active"]),
    "pending": len(state["pending"]),
    "rejected": len(state["rejected"]),
    "tombstones": len(tombstones),
}
state_hash = sha(state)
authority_row = conn.execute(
    "SELECT mode FROM storage_authority_modes WHERE surface = 'sourceRegistry'"
).fetchone()
migration_row = conn.execute(
    "SELECT version FROM schema_migrations ORDER BY version DESC LIMIT 1"
).fetchone()
orphan_rows = conn.execute(
    "SELECT COUNT(*) FROM source_registry_rows WHERE registry_generation != ?", (generation,)
).fetchone()[0]
db_bytes = DB.stat().st_size
wal_path = Path(str(DB) + "-wal")
wal_bytes = wal_path.stat().st_size if wal_path.exists() else 0
stat = os.statvfs(str(DATA))
conn.close()

gates = {
    "authorityIsExpected": bool(authority_row) and authority_row["mode"] == EXPECTED_AUTHORITY,
    "migrationIsExpected": bool(migration_row) and migration_row["version"] == EXPECTED_MIGRATION,
    "generationIsPresent": bool(generation),
    "declaredCountsMatchRows": declared == actual,
    "declaredStateHashMatchesRows": state_row.get("state_hash") == state_hash,
    "stateHashMatchesLive": state_hash == EXPECTED_STATE_HASH,
    "declaredTombstoneHashMatchesRows": state_row.get("tombstone_hash") == tombstone_hash,
    "countsMatchLive": actual == EXPECTED,
    "orphanRowsOnlyWhenGenerationExists": not (not generation and orphan_rows),
    "spaceOk": stat.f_bavail * stat.f_frsize >= (db_bytes + wal_bytes) * 3 + 268435456,
}
failures = [name for name, ok in gates.items() if not ok]

print(json.dumps({
    "database": str(DB),
    "databaseBytes": db_bytes,
    "walBytes": wal_bytes,
    "freeDiskBytes": stat.f_bavail * stat.f_frsize,
    "migration": migration_row["version"] if migration_row else "",
    "authority": authority_row["mode"] if authority_row else "",
    "generation": generation,
    "declared": declared,
    "actual": actual,
    "orphanRowCount": orphan_rows,
    "declaredStateHash": state_row.get("state_hash", ""),
    "recomputedStateHash": state_hash,
    "declaredTombstoneHash": state_row.get("tombstone_hash", ""),
    "recomputedTombstoneHash": tombstone_hash,
    "gates": gates,
    "stopReasons": failures,
}, indent=2))
sys.exit(1 if failures else 0)
PY
```

The hash recipe matches `src/shared/json_io.py:json_dumps` and
`src/storage/source_registry_runtime.py:source_registry_state_hash`, so the
recomputed value is directly comparable to the live exact hash. Change `json` to
`sqlite` for the post-flip run; on the host the variable must stay inside the quoted
SSH command so the remote shell receives it, and in a container pass it with `-e`.

If the read-only open fails, stop. Do not retry with a writable connection and do
not copy the file by hand. `orphanRowCount` is informational when a generation
exists: old generations are retained for rollback. It is a stop only when the
pointer is empty. If the live truth changed since this snapshot, update `EXPECTED`
and `EXPECTED_STATE_HASH` from the new exact summary and record why.

## Local end-to-end result (2026-12-10)

The full local reproduction of the live data ran the cutover, not the host. It used
container `baluffo-live-repro`, volume `baluffo-live-repro`, image
`ghcr.io/deathuman/baluffo:0.3.077`, migration `009`, and the cutover tool bind-mounted
at `/app/tools/source_registry_sqlite_seed.py` so the deployed app code ran unmodified.
The tool now lives at `scripts/source_registry_sqlite_seed.py`, because `.dockerignore`
keeps `tools/**` out of the image. This proves behavior; the image check below shows
the image ships the tool and serves SQLite.

| Step | Result |
|---|---|
| Backup | SQLite backup API; `174,616,576` B; SHA-256 `5aa57a797f8b…`; `quick_check` `ok`; 8 registry files copied |
| Live-like reset | `sourceRegistry=json`; exact check `3,067 / 875 / 0`, hash `5f20274d…`, `11/11` encoded gates |
| Seed | generation `registry_20261210T102813777436000_647cbd7e4235`; same counts and hash; 8 registry files unchanged |
| Flip | `sourceRegistry=sqlite`; `11/11` gates before and after (`json`, then `sqlite`; ten plan gates plus `quickCheckOk`) |
| App boot | exact summary `sqlite` at `3,067 / 875 / 0`, hash `5f20274d…`; storage healthy; no rollback diagnostic |
| Pipeline | `pipeline_ccb2ff4687` completed in `7m25s`; discovery approved 7 sources; generation `registry_20261210T103020715555000_2d5085374b57`; `3,074 / 875 / 0`, hash `4be52034…`; `11/11` gates |
| Rollback | `sourceRegistry=json`; app served `3,074 / 875 / 0`, hash `4be52034…`; no parity diagnostic |
| Re-flip | `sqlite`; final exact summary, health, and `11/11` gates match the rollback state |

The JSON exports tracked writes made under SQLite authority, so the rollback served
current data. The pipeline write ran before the rollback drill; after the re-flip
the exact summary, health, and full gate check matched the same state.

A later default discovery run on the running `0.3.077` container
(`discovery_89e2cc8b82`, 2026-12-10) advanced the pointer from
`registry_20261210T103020715555000_2d5085374b57` to
`registry_20261210T124355196070000_009cd0ac56ac` at `3,081 / 875 / 0`, hash
`44f1a965…`, reason `discovery_auto_approval`. The authority row stayed `sqlite` with
reason `source_registry_cutover` and the same `updated_at` from the flip; the report
recorded finalization `completed` and auto-approval `approvedCount` `7`; the exact
summary read `sqlite`; health was green with no failed or `sourceRegistry` diagnostic;
and the rollback/error log scan found 0 lines. Evidence is `cycle-evidence.json` in
`_out/sqlite-cutover-e2e/`.

At the earlier gate check, old generations were retained (`orphanRowCount` `11,818`;
database `218,685,440` B); after the discovery cycle the database was `236,650,496` B.
The backup was taken while the local volume's default authority was `sqlite` (the
new-install default); the volume was then reset to `json` to exercise the
existing-install path. A live backup must be taken with authority `json` and checked
against gate 3. Evidence is in `_out/sqlite-cutover-e2e/`. The live deployment was
not touched: it remains `json` at `3,059 / 875 / 0`, hash `b9901217…`.

## Local cutover-image check (2026-12-10)

Built locally from the dirty working tree at `d89ffa7b`, before the `0.3.078`
commit. Besides the tool (then untracked at `scripts/source_registry_sqlite_seed.py`),
the tree had seven modified shipped paths:
`src/fetcher_metrics.py`, `src/jobs/state_incremental.py`,
`src/jobs/state_source_records.py`, `src/jobs/state_source_state.py`,
`src/jobs/adapters/ats_signature_routing.py`,
`src/jobs/adapters/static_runtime_support.py`, and `tools/coverage_board_identity.py`.
The image is a check artifact: it is not a release candidate and must not be used for
the live flip. It is locally tagged, not pushed, and not published.

| Item | Value |
|---|---|
| Image | `baluffo-cutover:local-20261210` |
| Image ID | `sha256:1abf1c42…` |
| Build commit stamp | `d89ffa7ba434bd31472ecaee7c243ae058471205` |
| Tool path | `/app/scripts/source_registry_sqlite_seed.py`; imports and `--help` succeed |
| Data copy | volume `baluffo-cutover-imagecheck`, copied while the service was stopped; 85 files, 0 SHA-256 mismatches, `319,141,482` B on both sides |
| Boot | `BALUFFO_SYNC_DISABLE=1` so the copy is not mutated; `sourceRegistry` read as `sqlite`; no error-level log line. Sync behavior was not exercised. |
| Exact summary | `3,074 / 875 / 0`, tombstones `0`, hidden/deferred/duplicate `32 / 122 / 14`, hash `4be52034…` |
| Health | `ok: true`; every authority mode `sqlite`; `storage.diagnostics` empty |
| `--verify-only` | exit `0`; generation `registry_20261210T103020715555000_2d5085374b57`; declared and recomputed counts and hashes match |

The tool moved from `tools/` to `scripts/` so the image can carry it: `.dockerignore`
excludes `tools/**`, and `tests/test_container_image_exclusions.py` pins that tree to
the one rule file `src/` imports. The earlier rehearsal used the same code at the old
path under `/app`; this check imported and ran the tool from `/app/scripts`. It ran
`--help` and read-only `--verify-only`, not `--seed` or `--flip`; those ran in the
earlier rehearsal from a mounted copy of the same code. The image reports `0.3.077`;
the committed version is `0.3.078`, so this image is not the release artifact.

The tool and its test are committed at `0.3.078`, so a clean-context build
(`scripts/docker_build_clean_context.py`, which uses `git archive`) includes them.
The `0.3.078` image is not built yet. The copy volume and check container were removed after the run;
the durable evidence is `imagecheck-summary.json`, `imagecheck-health.json`, and
`imagecheck-verify-only.json` in `_out/sqlite-cutover-e2e/`; the 85-file comparison was
taken during the run.

## Stop conditions

Stop and report. Do not flip authority, seed, delete rows, or retry with a different
open mode when any of these fail.

1. **Busy gate.** `/ops/storage-health` must report `ok: true`,
   `storage.healthy: true`, `compaction.heldByActiveTask: false`,
   `runtimeRetention.running: false`, `compaction.running: false`,
   `writeLock.held: false`; `/ops/storage-rebuild` must report `status: "idle"`.
   No fetch, pipeline, discovery, or sync task may be active. `pipeline_6912426560`
   and `fetch_bc07226a95` must be terminal.
2. **Version gate.** Pin one expected version for the step you are running. The
   read-only preflight on the current deployment expects `0.3.077`. The seed and
   flip expect the cutover image recorded in this plan. The build commit must match
   that image. `0.3.077` does not contain the seed tool. The tool is committed at
   `0.3.078`, but that image is not built. The local check image
   `baluffo-cutover:local-20261210` has the tool, but it was built from the dirty
   pre-commit tree at `d89ffa7b` and reports `0.3.077`; do not use it for the live
   run. Pin the built `0.3.078` image here once it exists. Do not mix
   versions. The 2026-12-10 local rehearsal mixed them on purpose (deployed code plus
   a bind-mounted tool); treat that as a functional rehearsal, not a gate-2 pass.
3. **Authority gate.** `storage_authority_modes.sourceRegistry` must be `json`.
   `sqlite` means a cutover already happened; inspect it, do not seed over it.
   `shadow` or `disabled` is a stop.
4. **Schema gate.** The highest `schema_migrations.version` must be `009`. Lower
   means pending migrations; higher means the code is older than the schema.
5. **Integrity gate.** The storage health integrity result must be `ok` for the
   current boot, and `PRAGMA quick_check` must return `ok`. A failed check stops the
   cutover; keep the database for diagnosis.
6. **Space gate.** Free bytes must be at least three times the database plus WAL
   size, plus 256 MiB. The current `1.54 TiB` passes; a drop below the gate stops.
7. **Generation gate.** With `current_generation` non-empty, the declared counts
   must equal the rows read for that generation, the declared state and tombstone
   hashes must equal the recomputed hashes, and both counts and state hash must
   equal the live exact summary. Any mismatch stops the cutover: republish or
   inspect the generation first.
8. **Empty-pointer gate.** With `current_generation` empty and any row in
   `source_registry_rows`, stop. Those rows are unpublished generations. Record
   every `registry_generation` and its counts, then decide to retain or delete them
   after a backup. Never let the first read auto-seed on top of them.
9. **Stale-seed gate.** A generation of `1,879 / 74 / 0` is the stale export seed,
   not live truth. Its hash cannot equal `b9901217…`. Stop and reseed from the
   journal-aware live state.
10. **Live-truth gate.** Immediately before the flip, re-read
    `/registry/summary?view=exact`. It must still be `3,059 / 875 / 0`, tombstone
    `0`, hash `b9901217…`, hidden `32`, deferred `122`, duplicate `14`. A changed
    count invalidates the earlier snapshot; repeat the host check.
11. **Rehearsal gate.** A scratch copy must produce exactly `3,059 / 875 / 0`,
    tombstone `0`, hash `b9901217…`, and a `sqlite` read that does not roll back to
    JSON. A mismatch stops before the live write.
12. **Backup gate.** A SQLite backup-API copy of the live database, plus copies of
    the registry JSON exports and sidecars, must exist and open read-only. A
    missing or unreadable backup stops the cutover.

## Ordered stages

### 0. Wait for the window

Wait for `pipeline_6912426560` and `fetch_bc07226a95` to reach a terminal state,
then repeat every API preflight. The cutover image must already be deployed with
authority still `json`; re-run the host check on it. Do not start while storage is
held.

### 1. Run the exact generation check

Run the script above with `EXPECTED_AUTHORITY=json`. Keep its JSON output as
evidence. This decides one of three paths:

- **Valid live generation:** counts, hashes, and tombstones all match. Record the
  generation. Skip the rehearsal and seed (stages 5 and 6). Build the image
  (stage 2), stop (stage 3), back up (stage 4), then flip (stage 7).
- **Stale or empty pointer:** stop at gate 7 or 8. Build the image (stage 2), stop
  (stage 3), back up (stage 4), rehearse (stage 5), seed (stage 6), then flip
  (stage 7).
- **Any other failure:** stop and fix the cause. Do not normalize a failure into a
  cutover.

### 2. Build the cutover image and seed tool

This is a prerequisite build, not part of this plan update. The tool lives at
`scripts/source_registry_sqlite_seed.py` and is committed at `0.3.078` (added
2026-12-10; `tools/**` is excluded from the image). No released image contains it:
`0.3.077` does not, and the `0.3.078` image is not built. `0.3.078` is the cutover
version; pin its built image in gate 2.

The tool must:

- read the state through `RegistryService.load_state()`, which applies the
  `.jsonl` journal and normalization; never parse `source-registry-active.json`
  directly;
- refuse `--seed` unless all three bucket files (or their `.gz`/`.jsonl` forms)
  exist, parse, and are readable. `load_state()` can write default active rows when
  that file is absent, so this check must run first;
- refuse `--seed` when `sourceRegistry` is not `json`, so the first read cannot
  auto-seed in place of the explicit seed;
- record the SHA-256 of every registry JSON file before and after the seed, and stop
  if any changed;
- write only `source_registry_rows`, `source_registry_tombstones`, and
  `source_registry_state` through `SourceRegistryRuntimeStore.replace_state()` on
  `--seed`; a separate `--flip` step is the only path that changes
  `storage_authority_modes`;
- not write the compatibility exports and not touch the JSON files;
- close the store cleanly before exit, so a one-off container cannot leave a
  maintenance thread holding `/data`;
- run with the deployed app code and the `/data` volume, never from a host
  checkout that differs from the deployed version. Use a one-off container from
  the cutover image while the app is stopped:

      docker run --rm -i \
        -v /home/umbrel/umbrel/app-data/deathuman-baluffo/data:/data \
        "$CUTOVER_IMAGE" \
        python -m scripts.source_registry_sqlite_seed --data-dir /data --seed \
          --expect-active 3059 --expect-pending 875 \
          --expect-rejected 0 --expect-tombstones 0

  The `--expect-*` values are refusal guards, not targets: replace them with the
  exact counts re-read in stage 0 immediately before the seed.

  Do not mix the tool with the 13-row apply;
- print the generation, counts, hashes, and the declared-versus-actual report;
- have a `--verify-only` mode that opens the database read-only, reads the
  generation back, and recomputes the hash without writing.

The existing `coverage_registry_apply.py` is not this tool: it refuses JSON
authority and its no-generation seed reads the raw exports. Do not modify it for
this purpose.

### 3. Stop the service

Stop the web service in the Umbrel UI, or with `docker compose stop web` from the
app directory. Keep it stopped until stage 7 finishes. All later reads and writes
see one frozen data directory.

### 4. Back up the live state

Using the backup API, write `baluffo-runtime.db` to a path outside `/data`.
Record SHA-256 and sizes. Copy the active, pending, rejected, and tombstone JSON
exports with their `.gz` and `.jsonl` sidecars. Open the backup read-only and
confirm `quick_check` is `ok`.

### 5. Rehearse on the backup

Copy the database backup and the runtime registry files with their sidecars into a
scratch directory. `RegistryService.load_state()` only runs the JSON-versus-SQLite
parity check when those files exist; without them the rehearsal can pass trivially.
Point the scratch service and the seed tool at the scratch directory with
`--data-dir`; never at `/data`. On the scratch copy only:

1. Run the seed tool with `--seed`; the scratch authority is still `json`.
2. Set `sourceRegistry=sqlite` with the tool's `--flip` step, scratch path only.
3. Run the read-only check with `EXPECTED_AUTHORITY=sqlite`.
4. Call `RegistryService.load_state()` against the scratch paths and confirm it
   returns `3,059 / 875 / 0`, keeps `sourceRegistry=sqlite`, and does not emit
   `source_registry_json_sqlite_mismatch`.

Gate 11 must pass before any live seed.

### 6. Seed the live database

With the service stopped, run the cutover image's seed tool against the live data
directory with `--expect-active`, `--expect-pending`, `--expect-rejected`, and
`--expect-tombstones` set to the exact counts re-read in stage 0; the preflight values
were `3059 / 875 / 0 / 0`. Do not run this from `0.3.077`; that image has no seed
tool. Then run the exact check with `EXPECTED_AUTHORITY=json`; gate 7 must pass with
the new generation. The compatibility exports must be byte-identical to the backup. If
they changed, stop and restore them before continuing.

### 7. Flip and verify

With the service still stopped, run the tool's `--flip` step in the same
cutover-image container. It calls `BaluffoStore.set_authority_mode("sourceRegistry",
"sqlite", reason="source_registry_cutover")` and does nothing else. Start the same
cutover image, then verify:

- the exact check passes with `EXPECTED_AUTHORITY=sqlite`;
- `/registry/summary?view=exact` reports `3,059 / 875 / 0`, tombstone `0`, hash
  `b9901217…`, and `authorityMode: "sqlite"`. That route hard-codes an empty
  `generation`; read the pointer from `source_registry_state` or the tool's
  `--verify-only`;
- `/ops/storage-health` is healthy and reports `sourceRegistry: sqlite`;
- the generation pointer is the same before and after one read;
- no `source_registry_sqlite_read_failed`,
  `source_registry_json_sqlite_mismatch`, or other rollback diagnostic appears.

Observe one normal fetch/pipeline cycle before closing the window. Do not run the
13-row apply in this window. Do not delete old generations until the user approves
a separate cleanup.

## Risks and controls

| Risk | Control |
|---|---|
| First read auto-seeds from stale exports | Seed explicitly; stop on empty pointer with rows; gate 7 |
| An old generation is the pointer | Compare counts and hash to live exact; gate 7 |
| `1,879 / 74 / 0` stale seed looks plausible | Exact hash gate; the stale hash cannot equal `b9901217…` |
| The served export is read as live state | Use the journal-aware loader only; export is not a count gate |
| A plain file copy loses the WAL | SQLite backup API only |
| A fetch writes during the seed | Stop the service; busy gate; offline seed |
| Version drift changes normalization | One cutover image; re-run the read-only check if its version changes |
| A read rolls back to JSON after the flip | Rehearsal gate; rollback diagnostics; post-flip checks |
| Old generations consume space | Leave them; plan a separate cleanup after approval |
| The 13-row apply is mixed into the cutover | Keep it in a separate, later build with Phase 1 route truth |

## Rollback

Set `sourceRegistry=json` through `BaluffoStore.set_authority_mode`, restart, and
verify the exact JSON counts and hash. Restore the JSON exports only if they differ
from the backup. Keep the SQLite database and every generation for diagnosis. Do not
delete the database, and do not run the 13-row apply as part of a rollback.

## Open items

- Build the `0.3.078` cutover image from the committed tool; `0.3.077` does not contain it and no `0.3.078` image exists yet. The local `0.3.077` check image is not for the live flip.
- The live exact generation pointer is still unknown; the local pointer is `registry_20261210T124355196070000_009cd0ac56ac`.
- The live idle window is still open; the local pipeline finished `2026-12-10T10:36:46Z`.
- The 13-row apply remains blocked on a build with Phase 1 route truth.
