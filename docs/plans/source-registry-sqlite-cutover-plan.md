# Source-Registry SQLite Cutover Plan

> - **Class:** cleanup
> - **Trigger:** the operator opens one offline window on the deployed app. The local work needs no host access.
> - **Verified against:** `79abc23d` (local `main`, `0.3.080`); the deployed build is `07d24371` (`0.3.080`).
> - **Status:** Active -- the live cutover ran on 2026-12-12 10:29Z. The app reads `sourceRegistry=sqlite` at `3,085 / 873 / 0 / 2` (state hash `b2a3d56e…`, tombstone hash `a017c868…`), generation `registry_20261212T102918989472000_ba9225e7663f`. Remaining: one normal pipeline cycle, the separate 13-row apply, and the proposed generation cleanup.

## Scope

Move the `sourceRegistry` authority from JSON to SQLite on the deployed app.

| Part | Where | State |
|---|---|---|
| Build the cutover image; rehearse seed, flip, verify, and boot on a copy | This machine | Done for `0.3.080` |
| Seed and flip the deployed data directory | One offline window on the deployed app | Done 2026-12-12 10:29Z |

Everything that can run locally runs locally. The deployed data directory is the only
thing this machine does not have, and the plan does not wait on it. The agent does not
open a host session, load an image on the host, or run a remote check.

The deployed `0.3.080` image carried
`scripts/source_registry_sqlite_seed.py`, so the window did not need a new release.
The seed script was retired from `main` after the 2026-12-12 cutover; it remains in
the `0.3.080` image and git history, and the remaining open work does not use it. A
release push alone does not run the seed or the flip.

The 13-row registry apply stays separate. `tools/phase1_route_truth_check.py` has not
run against `0.3.080`.

## Local-only rule

- Run every check, seed, flip, and boot against a local data directory.
- Use a byte-verified copy of a real data directory, never a hand-copied database file.
- Do not open a session to the deployed host for the local work.
- Do not load, retag, or copy the cutover image to the host.

The window (stages 6 to 12) does use `docker run` on the deployed host. That is the
operator's work. The agent does not run it, and no local result depends on it.

## Last observed deployed snapshot (reference, not a gate)

Read-only observations from 2026-12-11 21:24Z and 2026-12-12 01:25Z. They show the
expected shape. This plan does not re-measure them, and the operator reads the exact
summary in the window. This table is the single owner of these values; the check block
takes its expected values from the caller.

| Item | Value |
|---|---|
| App | `0.3.080`, build `07d24371` |
| Authority | `sourceRegistry=json`; migration `009` |
| Exact counts | `3,085` active / `873` pending / `0` rejected |
| Exact state hash | `b2a3d56ef475e855221e4373ad52e614cd999da7aaa30c1d5fc27f9e0441f792` |
| Tombstones | `2`; hash `a017c86815d904d07f326001fa7698de631a7cbe612c002db502dd0f38b13b47` |
| Hidden / deferred / duplicate pending | `32` / `122` / `14` |
| SQLite pointer | `registry_20261207T002236010213000_853606f49805`, `1,879 / 74 / 0 / 0` |
| Database (at 01:25Z) | `339,615,744` B; WAL `28,872` B; compacted later to `216,190,976` B with WAL `0` |

## Window result (2026-12-12)

The window ran with the deployed `0.3.080` image. The app was stopped with `docker
stop deathuman-baluffo_web_1`; `docker compose stop web` failed because Umbrel's
compose file needs its runtime env.

| Step | Result |
|---|---|
| Backup | `216,190,976` B; SHA-256 `35e0a445afa09817ea7c23b1b554f1f4a951b2e1340c862cdf2b0695cab26d30`; `quick_check ok`; 8 registry files copied; `/home/umbrel/baluffo-backups/cutover-0.3.080-20261212T102856Z` |
| Seed | generation `registry_20261212T102918989472000_ba9225e7663f`; `3,085 / 873 / 0 / 2`; state hash `b2a3d56e…`; tombstone hash `a017c868…`; declared, recomputed, and loaded values match; 8 registry files unchanged |
| Verify (`json`) | exit `0`; same generation, counts, and hashes |
| Flip | authority `sqlite` (reason `source_registry_cutover`); same generation |
| Verify (`sqlite`) | exit `0`; same generation, counts, and hashes |
| App start | `/ops/health?view=ready` healthy, `0.3.080`, `07d24371`; exact summary `sqlite` at `3,085 / 873 / 0 / 2`; storage healthy; all authority modes `sqlite` |
| Read-only gates | 11/11 pass, `stopReasons []`; `orphanRowCount 1,953`; database `236,363,776` B, WAL `309,032` B; evidence `_out/cutover-0.3.080-check/host-exact-check-20261212T1032Z.json` |
| Diagnostics | 0 `source_registry_sqlite_read_failed`, `source_registry_json_sqlite_mismatch`, or rollback lines |

The app served a startup sync pull (`sync_6a1684a42a`, 44.5 s) in its first
minute. The exact summary returned `504` while that pull held the store, then `200`
with the values above.

## Why the old SQLite rows were not live

The SQLite registry was a stale seed. It was published on 2026-05-31 at
`1,930 / 133 / 0`, and the authority was demoted to JSON about 1.1 s later on
`source_registry_json_sqlite_mismatch`. The 2026-12-07 generation is not live
either. A flip without a seed would serve the 2026-12-07 rows, so the seed comes
first. The served JSON export is a published snapshot, not live truth: a mutation
does not refresh it, so never use its rows as a count gate.

## Local rehearsal (done)

### Cutover image `0.3.080`

Built from a clean `git archive` of `79abc23d` with `BALUFFO_BUILD_COMMIT` and
`BALUFFO_BUILT_AT` set: image `sha256:9d7bda4c…`, `2,354,703,162` B, created
`2026-12-11T21:33:54Z`. The tool is at
`/app/scripts/source_registry_sqlite_seed.py`; it imports and `--help` succeeds.
`/ops/health?view=ready` reports app version `0.3.080` and build commit `79abc23d…`.

The image also carries the two local Workday commits `205a8395` and `79abc23d`,
which are not on `origin/main`. They change the Workday fetch wait only; the registry
code is identical to the deployed build. Do not add other local changes to this image.

### Rehearsal on a byte-verified copy

Copy of the local `baluffo-live-repro` volume: 86 files, 0 SHA-256 mismatches,
`342,978,831` B. The image booted with `BALUFFO_SYNC_DISABLE=1`.

| Step | Result |
|---|---|
| Boot before | exact summary `sqlite` at `3,081 / 875 / 0`, hash `44f1a965…`; health green |
| Authority reset to `json` | reason `cutover_080_check_reset` |
| `--seed --expect-active 3081 --expect-pending 875 --expect-rejected 0 --expect-tombstones 0` | generation `registry_20261211T214502654648000_46a7bbdcd795`; `3,081 / 875 / 0 / 0`; state hash `44f1a965…`; tombstone hash `4f53cda1…`; declared, recomputed, and loaded values all match; 8 registry files unchanged |
| `--verify-only` | exit `0`; authority `json`; same generation, counts, and hashes |
| `--flip` | authority `sqlite` (reason `source_registry_cutover`); same generation |
| `--verify-only` | exit `0`; authority `sqlite`; same generation, counts, and hashes |
| Boot after | exact summary `sqlite` at `3,081 / 875 / 0`, hash `44f1a965…`; health green; no rollback or error line |

The check container and the copy volume were removed. Evidence is
`_out/cutover-0.3.080-check/` (`copy-check.txt`, `image-id.txt`, `verify-before.json`,
`seed.json`, `verify-post-seed.json`, `flip.json`, `verify-post-flip.json`,
`boot-before-*.json`, `boot-after-*.json`).

A second local data directory, `_out/sqlite-cutover-e2e`, is a `0.3.077` replica at
`sqlite`, generation `registry_20261210T090712503924000_d66e6b16a00a`,
`3,067 / 875 / 0`, state hash `5f20274d6aae…`, empty tombstone hash `4f53cda1…`.
The example command below runs against it and exits `0`.

### Historical `0.3.077` run (2026-12-10)

A full local end-to-end ran on `baluffo-live-repro`: seed, flip, boot, a pipeline
cycle (`pipeline_ccb2ff4687`), a rollback drill, and a re-flip, with all gates
passing at each step. It proved the pipeline write path and the rollback path. It is
history, not a current gate. The `0.3.077` and `0.3.078` images are stale; do not
use them. Evidence is in `_out/sqlite-cutover-e2e/`.

## Exact read-only check (local)

Run this against a local data directory. It opens the database `mode=ro`, sets
`PRAGMA query_only=ON`, reads only, and exits `1` when any of its eleven gates fails.
The caller supplies the expected counts and hashes; the block has no live constants of
its own. The hash recipe matches `src/shared/json_io.py:json_dumps` and
`src/storage/source_registry_runtime.py:source_registry_state_hash`, so a change to
either shows up as a gate failure here.

This block checks expected values and space. `--verify-only` checks the write path
(authority, migration, generation present, declared versus recomputed). Run both.

```bash
DATA_DIR=_out/sqlite-cutover-e2e
EXPECTED_AUTHORITY=sqlite \
EXPECTED_COUNTS='{"active": 3067, "pending": 875, "rejected": 0, "tombstones": 0}' \
EXPECTED_STATE_HASH=5f20274d6aaeef0a79b75ff13dbf98f1d06fa291efd7f9f09ceb825d5b971a47 \
EXPECTED_TOMBSTONE_HASH=4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945 \
python - "$DATA_DIR" <<'PY'
import hashlib, json, os, shutil, sqlite3, sys
from pathlib import Path

DATA = Path(sys.argv[1]).resolve()
DB = DATA / "baluffo-runtime.db"
EXPECTED_AUTHORITY = os.environ.get("EXPECTED_AUTHORITY", "json")
try:
    EXPECTED = json.loads(os.environ["EXPECTED_COUNTS"])
    EXPECTED_STATE_HASH = os.environ["EXPECTED_STATE_HASH"]
    EXPECTED_TOMBSTONE_HASH = os.environ["EXPECTED_TOMBSTONE_HASH"]
except KeyError as exc:
    raise SystemExit(f"set {exc.args[0]} to the values under test")
EXPECTED_MIGRATION = "009"

def dumps(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))

def sha(value):
    return hashlib.sha256(dumps(value).encode("utf-8")).hexdigest()

conn = sqlite3.connect(DB.as_uri() + "?mode=ro", uri=True)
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
free_bytes = shutil.disk_usage(str(DATA)).free
conn.close()

gates = {
    "authorityIsExpected": bool(authority_row) and authority_row["mode"] == EXPECTED_AUTHORITY,
    "migrationIsExpected": bool(migration_row) and migration_row["version"] == EXPECTED_MIGRATION,
    "generationIsPresent": bool(generation),
    "declaredCountsMatchRows": declared == actual,
    "declaredStateHashMatchesRows": state_row.get("state_hash") == state_hash,
    "stateHashMatchesLive": state_hash == EXPECTED_STATE_HASH,
    "declaredTombstoneHashMatchesRows": state_row.get("tombstone_hash") == tombstone_hash,
    "tombstoneHashMatchesLive": tombstone_hash == EXPECTED_TOMBSTONE_HASH,
    "countsMatchLive": actual == EXPECTED,
    "orphanRowsOnlyWhenGenerationExists": not (not generation and orphan_rows),
    "spaceOk": free_bytes >= (db_bytes + wal_bytes) * 3 + 268435456,
}
failures = [name for name, ok in gates.items() if not ok]

print(json.dumps({
    "database": str(DB),
    "databaseBytes": db_bytes,
    "walBytes": wal_bytes,
    "freeDiskBytes": free_bytes,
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

The example passes against `_out/sqlite-cutover-e2e`. For another copy, set
`EXPECTED_COUNTS`, `EXPECTED_STATE_HASH`, and `EXPECTED_TOMBSTONE_HASH` to that copy's
values (for the `0.3.080` rehearsal copy: `3,081 / 875 / 0 / 0`, state hash
`44f1a965df71…`, tombstone hash `4f53cda1…`). The deployed snapshot values are in the
table above. Inside the image, add `quickCheckOk` as a twelfth gate.

`orphanRowCount` is informational when a generation exists: old generations are
retained for rollback. It is a stop only when the pointer is empty. If the read-only
open fails, stop. Do not retry with a writable connection and do not copy the
database by hand.

## Gates

1. **Busy gate (window).** `/ops/storage-health` reports `ok: true`,
   `storage.healthy: true`, `busyCount: 0`, `writeLock.held: false`,
   `compaction.running: false`, and `runtimeRetention.status`
   `nothing-to-compact` or `completed`; `/ops/storage-rebuild` reports
   `status: "idle"`. No fetch, pipeline, discovery, or sync task is active:
   `/ops/task-state?view=summary` reports `tasks: []` and pipeline `active: false`,
   and `/sync/status` shows no running sync.
2. **Version gate (local and window).** The local image is `baluffo-cutover:0.3.080`
   from `79abc23d`; `/ops/health?view=ready` must report `0.3.080` and
   `build.commit 79abc23d`. The deployed image must report `0.3.080` and
   `build.commit 07d24371`, and the seed tool must import from it. A different build
   commit is a stop. The `0.3.077` and `0.3.078` images are stale; do not use them.
3. **Authority gate (both).** `storage_authority_modes.sourceRegistry` must be `json`
   before the seed. `sqlite` means a cutover already happened; inspect it, do not seed
   over it. `shadow` or `disabled` is a stop.
4. **Schema gate (both).** The highest `schema_migrations.version` must be `009`.
   Lower means pending migrations; higher means the code is older than the schema.
5. **Integrity gate (both).** Local: `PRAGMA quick_check` returns `ok`; a fresh boot
   reports `integrityCheck.status: "never"`, which is not a failure. Window: the
   storage health integrity result is `ok` for the current boot, and `PRAGMA
   quick_check` returns `ok`. A failed check stops the cutover; keep the database for
   diagnosis.
6. **Space gate (both).** Free bytes must be at least three times the database plus
   WAL size, plus 256 MiB. For the `342,978,831` B rehearsal copy that is about
   `1.3` GB (`1.2` GiB); the check prints the current value. A value below the gate
   stops.
7. **Generation gate (both).** With `current_generation` non-empty, the declared
   counts must equal the rows read for that generation, and the declared state and
   tombstone hashes must equal the recomputed hashes. An internal mismatch stops the
   cutover: republish or inspect the generation first. Local: the counts and hashes
   must equal the values passed to the check. Window: they must also equal the exact
   summary read at the start of the window. The 2026-12-07 generation
   (`1,879 / 74 / 0 / 0`) is a stale seed, not live truth: record it, seed, and do not
   flip before the seed.
8. **Empty-pointer gate (both).** With `current_generation` empty and any row in
   `source_registry_rows`, stop. Those rows are unpublished generations. Record every
   `registry_generation` and its counts, then decide to retain or delete them after a
   backup. Never let the first read auto-seed on top of them.
9. **Stale-seed gate (both).** `1,879 / 74 / 0 / 0` is the stale 2026-12-07
   generation, and it matches the stale served export. `1,930 / 133 / 0` is the older
   2026-05-31 seed. Neither is live truth, and neither hash can equal `b2a3d56e…`.
   Stop and reseed from the journal-aware live state.
10. **Live-truth gate (window only).** Immediately before the flip, re-read
    `/registry/summary?view=exact`. It must match the snapshot read at the start of
    the window: counts, tombstone count and hash, state hash, hidden, deferred, and
    duplicate. A changed value invalidates the window snapshot; stop and restart the
    window. This plan fixes no live constants for the operator.
11. **Rehearsal gate (local).** A scratch copy must produce exactly the counts, state
    hash, and tombstone hash of that copy, and a `sqlite` read that does not roll back
    to JSON. A mismatch stops before any seed.
12. **Backup gate (window).** A SQLite backup-API copy of the deployed database, plus
    copies of the registry JSON exports and sidecars, must exist and open read-only. A
    missing or unreadable backup stops the cutover.

## Ordered stages

> The seed tool referenced by the completed stages below was retired from `main`
> after the 2026-12-12 window; it remains in the `0.3.080` image and git history.

### Local (done; repeat after any image or code change)

0. Build the image from a clean `git archive` of local `HEAD` with the build stamp;
   check the image ID, version, commit, and that the tool imports. No host load and
   no release tag.
1. Make a byte-verified copy of a real data directory; record the file count, total
   bytes, and SHA-256 mismatches (must be 0).
2. Run the exact check against the copy with that copy's expected values.
3. If the copy is at `sqlite`, reset it to `json` before seeding; `--seed` refuses
   under `sqlite`. Run this in a local container against the copy:

       docker run --rm -v "$PWD/_out/sqlite-cutover-e2e:/data" baluffo-cutover:0.3.080 \
         python -c "from src.storage.baluffo_store import BaluffoStore as S; \
       s = S('/data'); s.set_authority_mode('sourceRegistry', 'json', reason='cutover_check_reset'); s.close()"

4. Run `--seed` with the copy's counts, `--verify-only`, `--flip`, and
   `--verify-only`, all with `--data-dir` pointing at the copy.
5. Boot the image on the flipped copy and check `/ops/health?view=ready`, the exact
   summary, and the logs for rollback lines. Save the evidence in `_out/` and remove
   the copy.

Gate 11 must pass before any seed.

### Window (operator; one offline window on the deployed app -- done 2026-12-12)

6. Confirm the deployed image: `/ops/health?view=ready` reports `0.3.080` and
   `07d24371`, and the tool imports:
   `docker run --rm <image> python -m scripts.source_registry_sqlite_seed --help`.
   No new release is needed.
7. Wait for idle (gate 1). Read `/registry/summary?view=exact` and record it as the
   window snapshot.
8. Stop the web service in the Umbrel UI (or `docker compose stop web` from the app
   directory). Write a backup with the SQLite backup API to a path outside `/data`;
   record SHA-256 and sizes; copy the registry JSON exports and their `.gz` and
   `.jsonl` sidecars; open the backup read-only and confirm `quick_check` is `ok`.
9. Seed with the counts from step 7, in a one-off container from the deployed image
   with the data volume mounted:

       docker run --rm -v /home/umbrel/umbrel/app-data/deathuman-baluffo/data:/data \
         <image> python -m scripts.source_registry_sqlite_seed --data-dir /data --seed \
           --expect-active <n> --expect-pending <n> \
           --expect-rejected <n> --expect-tombstones <n>

10. Run `--verify-only` in the same one-off container with authority still `json`.
    It checks the generation,
    counts, and hashes; the exact check adds space and the expected values. The
    compatibility exports must match the backup byte for byte.
11. Run `--flip`, then `--verify-only` with authority `sqlite`, in the same
    one-off container. Start the app and
    check `/registry/summary?view=exact` (counts, tombstone count and hash, state
    hash, `authorityMode: sqlite`) and `/ops/storage-health` (healthy, `sqlite`), with
    no `source_registry_sqlite_read_failed`,
    `source_registry_json_sqlite_mismatch`, or other rollback line.
12. Observe one normal fetch or pipeline cycle before closing the window. Do not run
    the 13-row apply in this window. Do not delete old generations until the user
    approves a separate cleanup; see the
    [generation cleanup plan](source-registry-generation-cleanup-plan.md).

Steps 6 to 12 are the only ones that need the deployed data directory. They are the
operator's. The plan does not wait on them, and no local work depends on their result.

## Invariant: SQLite is the only authority

SQLite is the only place the source registry lives. The JSON files
(`source-registry-active.json`, `source-registry-pending.json`,
`source-registry-rejected.json`, `source-registry-tombstones.json`) are a one-way
export written by the app after each SQLite publish. A difference between an
export and the stored generation repairs the export and never changes authority.
No live code path may set `storage_authority_modes.sourceRegistry` to `json`.
When the app starts with legacy JSON authority and an export newer than the stored
generation, it performs one logged move: back up the JSON files, publish the JSON
state as a new SQLite generation with the stale SQLite tombstones unioned in,
switch authority to `sqlite`, and verify digest parity. A second start is a no-op.

## Risks and controls

| Risk | Control |
|---|---|
| A local check is read as deployed truth | Local copies carry their own expected values; the operator re-reads the exact summary in the window |
| First read auto-seeds from stale exports | Seed explicitly; gate 8; gate 7 |
| An old generation is the pointer | Compare counts and hash to the copy or the window summary; gate 7 |
| `1,930 / 133 / 0` or `1,879 / 74 / 0` stale generation looks plausible | Exact hash gate; neither hash can equal `b2a3d56e…` |
| A flip serves the stale 2026-12-07 generation (`1,879 / 74 / 0`) | Seed from the journal-aware JSON state first; gates 7 and 9; post-flip exact summary |
| The served export is read as live state | Use the journal-aware loader only; export is not a count gate |
| A plain file copy loses the WAL | SQLite backup API only |
| A fetch writes during the seed | Stop the service in the window; busy gate; offline seed |
| The deployed image is not the local rehearsal build | Registry code is identical; confirm version, commit, and tool import in gate 2 |
| A SQLite read or write fails after the cutover | Authority stays `sqlite`; an explicit unhealthy state and diagnostic are recorded; a JSON mismatch repairs the export |
| Old generations consume space | Leave them; the proposed [generation cleanup plan](source-registry-generation-cleanup-plan.md) measures the need and previews an explicit keep rule after the cutover |
| The 13-row apply is mixed into the cutover | Keep it separate; run the route truth gate on `0.3.080` first |

## Rollback

Do not set `sourceRegistry=json`; no live code path may do that and the runtime
refuses it. To recover, stop the app and restore the SQLite database backup and the
matching JSON export backup together, then restart on `sqlite` authority and verify
the exact counts and hashes. Keep the failed SQLite database and every generation
for diagnosis. Do not delete the database, and do not run the 13-row apply as part
of a rollback.

## Open items

- The live seed and flip ran on 2026-12-12. The app serves `sqlite` from the new
  generation; the old 2026-12-07 generation stays for rollback (`orphanRowCount
  1,953`). One normal fetch or pipeline cycle remains to observe before closeout.
- The deployed `0.3.080` carried the tool, so the window needed no release. Release
  `0.3.081` is prepared locally for the two Workday commits and is not pushed.
- No host access, image archive, or remote check is part of this plan. The earlier
  `_out/host-cutover/` archive and its scripts are unused; keep or delete them, but do
  not treat them as a prerequisite.
- The app now performs a one-time startup move from legacy JSON authority to SQLite
  when the stored generation is older than the export. It backs up the JSON files,
  unions the stale SQLite tombstones, verifies digest parity, and logs the move once;
  a second start is a no-op. The earlier host-command flip window is no longer
  required.
- The old-generation cleanup is proposed in
  [`source-registry-generation-cleanup-plan.md`](source-registry-generation-cleanup-plan.md).
  It is blocked until this cutover completes and a read-only snapshot exists; it does
  not delete anything yet.
- The 13-row apply remains separate and blocked. `0.3.080` is live and carries the
  manual-add fix, but `tools/phase1_route_truth_check.py` has not run against it. The
  live tombstones were `2` at the last observation, so the Ashby weekend clear is
  still pending. Run the gate, then apply in a separate window. Do not apply during
  the cutover.
