# Source-Registry SQLite Cutover Plan

> - **Class:** cleanup
> - **Trigger:** the user approves the cutover and the live fetch/pipeline window is idle
> - **Verified against:** `79abc23d` (`0.3.080`, the rebuilt cutover image); the pushed tip is `07d24371` (`0.3.080`).
> - **Status:** The tool and the full seed/flip rehearsal passed on `0.3.078` on 2026-12-10. The cutover image was rebuilt from current `main` (`79abc23d`) as `baluffo-cutover:0.3.080` on 2026-12-11. It booted on a byte-verified copy and ran its own `--seed` and `--flip`; the counts and hashes match (see "Rebuilt 0.3.080 image"). The `0.3.078` image is stale; do not use it. No release or live change was made.
> - **Current state (2026-12-11 21:24Z):** `origin/main` is `07d24371` at `0.3.080`; local `main` is `79abc23d`, two Workday commits ahead. The host runs `0.3.080` at `3,085` active / `873` pending / `0` rejected / `2` tombstones, state hash `b2a3d56e…`, tombstone hash `a017c868…`, authority `json`. The image archive is in `_out/host-cutover/`; its size and hash are in "Moving the clean image to the host without a release".

## Scope

Move the live container's `sourceRegistry` authority from JSON to SQLite. This plan
does not change live: the 2026-12-10 and 2026-12-11 local runs below are functional
rehearsals on copies, not live writes.

The JSON client review is complete. The 13-row registry apply stays separate. The
manual-add fix ships in `0.3.080`, and the host runs it, but the route truth gate has
not run. This plan does not seed that apply and does not use
`coverage_registry_apply.py` as a bootstrap tool.

## Preflight snapshot (API 2026-12-11 21:24Z; SQLite pointer 2026-12-12 01:25Z, read-only)

| Item | Value |
|---|---|
| Bridge | `http://192.168.50.61:8877`, appVersion `0.3.080` |
| Cutover image | `baluffo-cutover:0.3.080`, built from `79abc23d` (see "Rebuilt 0.3.080 image") |
| Authority | `sourceRegistry=json` (`/registry/summary?view=exact`, `/ops/storage-health`) |
| Migration | `009` |
| Exact counts | `3,085` active / `873` pending / `0` rejected |
| Exact state hash | `b2a3d56ef475e855221e4373ad52e614cd999da7aaa30c1d5fc27f9e0441f792` |
| Tombstones | `2`; hash `a017c86815d904d07f326001fa7698de631a7cbe612c002db502dd0f38b13b47` |
| Hidden / deferred / duplicate pending | `32` / `122` / `14` |
| Database | `207,568,896` B (197.9 MiB); WAL `1,454,392` B |
| Free disk | not exposed by the API; the exact check records it in stage 0 |
| `source_registry_state` | 1 row; pointer `registry_20261207T002236010213000_853606f49805` (host check below); the API does not expose `current_generation` |
| `source_registry_rows` | stale 2026-12-07 seed; confirmed `1,879` active / `74` pending / `0` rejected on 2026-12-12 01:25Z. Not live truth |
| `source_registry_tombstones` | 0 in the stale seed; live JSON has 2 |
| Storage health | healthy; integrity check passed `2026-12-11T14:46:00Z`; `quick_check` deferred (database over the 64 MiB threshold) |
| Active work | none: `/ops/task-state` reports `tasks: []`; pipeline idle; storage rebuild idle; write lock free; compaction not running |

The API cannot answer the generation question. `GET /registry/summary?view=exact`
hard-codes `generation: ""` on the JSON path, and no route exposes
`source_registry_state`.

The live SQLite registry is a stale seed. It was published on 2026-05-31 at
`1,930 / 133 / 0`, and the authority was demoted to JSON about 1.1 s after the
seed on `source_registry_json_sqlite_mismatch`. The later generation
`registry_20261207T002236010213000_853606f49805` (ID time `2026-12-07T00:22:36Z`)
is not live either.

The host read-only check ran on 2026-12-12 01:25Z, after the fetch ended. It
confirms the stale pointer: generation
`registry_20261207T002236010213000_853606f49805` holds `1,879 / 74 / 0 / 0`,
state hash `91b90608…`, and the empty-tombstone hash `4f53cda1…`. The declared
counts and hashes match its rows, the authority is `json`, migration is `009`,
orphans are `0`, and space passes. Live truth is `3,085 / 873 / 0 / 2` with
`b2a3d56e…` / `a017c868…`, so only gates 6, 8, and 9 fail
(`stateHashMatchesLive`, `tombstoneHashMatchesLive`, `countsMatchLive`). The
database was `339,615,744` B with WAL `28,872` B; free disk was `1,705,193,917,440`
B. A compaction shortly after the check reclaimed `123,461,632` B and left
`216,190,976` B with WAL `0`. A flip without the seed would serve the 2026-12-07
seed, so the expected path is "stale pointer" below, not a valid live generation. Evidence:
`_out/cutover-0.3.080-check/host-exact-check-20261212T012535Z.json`.

The served JSON export is a published snapshot, not live truth. A mutation does not
refresh it. Never use its `1,879 / 74 / 0` rows as a count gate.

## Exact host-side read-only generation check

Run this on the Umbrel host. SSH by key works as `umbrel` with
`-i ~/.ssh/umbrel_baluffo_readonly_ed25519 -o IdentitiesOnly=yes`; the default key
is not accepted. Plain `docker` works because that user is in the `docker` group,
so no stage needs `sudo` (see Open items). It opens the database with `mode=ro`, sets
`PRAGMA query_only=ON`, reads only, and exits `1` when any of its eleven encoded
gates fails. The busy, version, quick-check, live-truth, rehearsal, and backup gates are
separate manual checks. The container image has no `sqlite3` command-line tool, so
use the host's Python 3. The same script runs in a one-off container with the data
volume mounted; that is how the 2026-12-10 local run executed it. Add
`quickCheckOk` when the script runs inside the container; the local check reports it
as a twelfth gate.

```bash
ssh -i ~/.ssh/umbrel_baluffo_readonly_ed25519 -o IdentitiesOnly=yes \
  umbrel@192.168.50.61 'EXPECTED_AUTHORITY=json python3 -' <<'PY'
import hashlib, json, os, sqlite3, sys
from pathlib import Path

DATA = Path("/home/umbrel/umbrel/app-data/deathuman-baluffo/data")
DB = DATA / "baluffo-runtime.db"
EXPECTED_AUTHORITY = os.environ.get("EXPECTED_AUTHORITY", "json")
EXPECTED = {"active": 3085, "pending": 873, "rejected": 0, "tombstones": 2}
EXPECTED_STATE_HASH = "b2a3d56ef475e855221e4373ad52e614cd999da7aaa30c1d5fc27f9e0441f792"
EXPECTED_TOMBSTONE_HASH = "a017c86815d904d07f326001fa7698de631a7cbe612c002db502dd0f38b13b47"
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
    "tombstoneHashMatchesLive": tombstone_hash == EXPECTED_TOMBSTONE_HASH,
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
pointer is empty. If the live truth changed since this snapshot, update `EXPECTED`,
`EXPECTED_STATE_HASH`, and `EXPECTED_TOMBSTONE_HASH` from the new exact summary and
record why.

## Local end-to-end result (2026-12-10)

> Historical: this run used the `0.3.077` image. It is kept as the rollback and
> pipeline evidence; the current cutover image is the `0.3.080` rebuild below.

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
not touched; its 2026-12-11 state is the preflight snapshot above.

## Image checks

### Previous 0.3.078 image (superseded)

The dirty `baluffo-cutover:local-20261210` check image and the clean
`baluffo-cutover:0.3.078` image are superseded by the 0.3.080 rebuild below. The
clean 0.3.078 image booted on a byte-verified copy and ran its own seed, flip, and
post-flip boot; the counts and hashes matched. Evidence is `_out/sqlite-cutover-e2e/`.
Neither image is a cutover artifact; do not use either.

### Rebuilt 0.3.080 image (2026-12-11)

The earlier `0.3.078` image is superseded. This is the cutover image for the live
`0.3.080` host.

`baluffo-cutover:0.3.080` was built from a clean `git archive` of `79abc23d` with
`BALUFFO_BUILD_COMMIT` and `BALUFFO_BUILT_AT` set (image
`sha256:9d7bda4ce6d50bac41d9a1130c5e04946a371e741fa574a8d2cadf6313d65961`;
`2,354,703,162` B; created `2026-12-11T21:33:54Z`; build time
`2026-12-11T21:31:36Z`). The tool is at
`/app/scripts/source_registry_sqlite_seed.py`; it imports and `--help` succeeds. The
image reports app version `0.3.080` and build commit `79abc23d…`.

The image booted on a byte-verified copy of the local `baluffo-live-repro` volume
(86 files, 0 SHA-256 mismatches, `342,978,831` B) with `BALUFFO_SYNC_DISABLE=1`:
exact summary `sqlite` at `3,081 / 875 / 0`, hash `44f1a965…`, health green, no
rollback diagnostic. Its read-only `--verify-only` passed on generation
`registry_20261210T124355196070000_009cd0ac56ac`.

On that copy it then ran its own seed and flip:

| Step | Result |
|---|---|
| Authority reset to `json` | `set_authority_mode('sourceRegistry', 'json', reason='cutover_080_check_reset')` |
| `--seed --expect-active 3081 --expect-pending 875 --expect-rejected 0 --expect-tombstones 0` | generation `registry_20261211T214502654648000_46a7bbdcd795` (reason `source_registry_sqlite_seed`); `3,081 / 875 / 0 / 0`; state hash `44f1a965…`; tombstone hash `4f53cda1…`; declared, recomputed, and loaded matches all true; 8 registry files unchanged |
| `--verify-only` after the seed | exit `0`; authority `json`; same generation, counts, and hashes |
| `--flip` | authority `sqlite` (reason `source_registry_cutover`); same generation |
| `--verify-only` after the flip | exit `0`; authority `sqlite`; same generation, counts, and hashes |
| App boot on the flip copy | exact summary `sqlite` at `3,081 / 875 / 0`, hash `44f1a965…`; health green; no rollback or error line |

The check container and copy volume were removed. Evidence is
`_out/cutover-0.3.080-check/` (`copy-check.txt`, `image-id.txt`,
`verify-before.json`, `seed.json`, `verify-post-seed.json`, `flip.json`,
`verify-post-flip.json`, `boot-before-*.json`, `boot-after-*.json`). The image ID
and archive hash are in "Moving the clean image to the host without a release".

The two Workday commits `205a8395` and `79abc23d` are in this image and are not on
`origin/main`. They change the Workday fetch wait only. If they are not deployed
before the cutover, the flip also ships them; do not add any other local change.

## Stop conditions

Stop and report when an internal consistency, busy, version, authority, schema,
integrity, space, empty-pointer, rehearsal, or backup gate fails. Do not flip
authority, seed, delete rows, or retry with a different open mode in that case. A
live-truth mismatch at the generation gate is the known stale-pointer path: record
it, then run the rehearsal and seed in stages 5 and 6. Do not flip on it.

1. **Busy gate.** `/ops/storage-health` must report `ok: true`,
   `storage.healthy: true`, `busyCount: 0`, `writeLock.held: false`,
   `compaction.running: false`, and `runtimeRetention.status` `nothing-to-compact`
   or `completed`; `/ops/storage-rebuild` must report `status: "idle"`. No fetch,
   pipeline, discovery, or sync task may be active: `/ops/task-state?view=summary`
   must report `tasks: []` and pipeline `active: false`, and `/sync/status` must not
   show a running sync.
2. **Version gate.** Pin one expected version for the step you are running. The
   live release is `0.3.080` at `07d24371`; the cutover image is `0.3.080` at
   `79abc23d`. Check `/app/ready` for `appVersion: "0.3.080"`. The running host
   before the cutover reports `build.commit 07d24371`; the cutover image reports
   `build.commit 79abc23d`. Check the image stamp with `host-load-and-check.sh`
   before the stop, and again at `/ops/health?view=ready` after stage 7 starts. The
   cutover image is `baluffo-cutover:0.3.080`, built from `79abc23d` on 2026-12-11.
   It carries the two local Workday commits `205a8395` and `79abc23d`, which are not
   on `origin/main`; they change the Workday fetch wait only, not the registry seed
   or normalization. Do not add any other local change to it. The `0.3.078` image
   and the dirty `baluffo-cutover:local-20261210` image are stale; do not use them.
   Keep the host on `0.3.080`; do not install another update in the window. If the
   image's build commit is not `79abc23d`, stop.
3. **Authority gate.** `storage_authority_modes.sourceRegistry` must be `json`.
   `sqlite` means a cutover already happened; inspect it, do not seed over it.
   `shadow` or `disabled` is a stop.
4. **Schema gate.** The highest `schema_migrations.version` must be `009`. Lower
   means pending migrations; higher means the code is older than the schema.
5. **Integrity gate.** The storage health integrity result must be `ok` for the
   current boot, and `PRAGMA quick_check` must return `ok`. A failed check stops the
   cutover; keep the database for diagnosis.
6. **Space gate.** Free bytes must be at least three times the database plus WAL
   size, plus 256 MiB. At the 2026-12-11 snapshot that is `895,505,320` B (about
   854 MiB); the host check records the current value. A drop below the gate stops.
7. **Generation gate.** With `current_generation` non-empty, the declared counts
   must equal the rows read for that generation, and the declared state and tombstone
   hashes must equal the recomputed hashes. An internal mismatch stops the cutover:
   republish or inspect the generation first. The counts, state hash, and tombstone
   hash must also equal the live exact summary. On 2026-12-12 they do not, because
   the live pointer is the stale 2026-12-07 generation
   `registry_20261207T002236010213000_853606f49805` (`1,879 / 74 / 0 / 0`); that is
   the known stale-pointer path, not an internal failure. Record it and go to
   stage 5; do not flip.
8. **Empty-pointer gate.** With `current_generation` empty and any row in
   `source_registry_rows`, stop. Those rows are unpublished generations. Record
   every `registry_generation` and its counts, then decide to retain or delete them
   after a backup. Never let the first read auto-seed on top of them.
9. **Stale-seed gate.** `1,879 / 74 / 0 / 0` is the live pointer generation
   `registry_20261207T002236010213000_853606f49805`, and it matches the stale served
   export. `1,930 / 133 / 0` is the older 2026-05-31 seed. Neither is live truth.
   Their hashes cannot equal `b2a3d56e…`. Stop and reseed from the journal-aware live
   state.
10. **Live-truth gate.** Immediately before the flip, re-read
    `/registry/summary?view=exact`. It must still be `3,085 / 873 / 0`, tombstone
    count `2`, tombstone hash `a017c868…`, state hash `b2a3d56e…`, hidden `32`,
    deferred `122`, duplicate `14`. A changed count or hash invalidates the earlier
    snapshot; repeat the host check.
11. **Rehearsal gate.** A scratch copy must produce exactly `3,085 / 873 / 0`,
    tombstone `2`, state hash `b2a3d56e…`, tombstone hash `a017c868…`, and a `sqlite`
    read that does not roll back to JSON. A mismatch stops before the live write.
12. **Backup gate.** A SQLite backup-API copy of the live database, plus copies of
    the registry JSON exports and sidecars, must exist and open read-only. A
    missing or unreadable backup stops the cutover.

## Ordered stages

### 0. Wait for the window

Confirm the host still runs `0.3.080` and keep it there for the window. Load and
check the `baluffo-cutover:0.3.080` image while the app still runs `0.3.080`. Wait
until `/ops/task-state?view=summary` reports no tasks, pipeline is idle, the storage
rebuild is idle, and the write lock is free; repeat every API preflight. The cutover
image must be loaded on the host; the running app changes to it only in stage 7,
with authority still `json` before the flip. See "Moving the clean image to the
host without a release" for the transfer path. Do not start while storage is held.

### 1. Run the exact generation check

Run the script above with `EXPECTED_AUTHORITY=json`. Keep its JSON output as
evidence. The host check on 2026-12-12 01:25Z returned the stale-pointer path:
script gates 6, 8, and 9 fail on the counts, state hash, and tombstone hash. This
decides one of three paths:

- **Valid live generation:** counts, hashes, and tombstones all match. Record the
  generation. Skip the rehearsal and seed (stages 5 and 6). Build the image
  (stage 2), stop (stage 3), back up (stage 4), then flip (stage 7).
- **Stale or empty pointer:** stop at script gate 6, 8, or 9. Build the image (stage 2), stop
  (stage 3), back up (stage 4), rehearse (stage 5), seed (stage 6), then flip
  (stage 7).
- **Any other failure:** stop and fix the cause. Do not normalize a failure into a
  cutover.

### 2. Build the cutover image and seed tool

The tool lives at `scripts/source_registry_sqlite_seed.py` and is committed at
`0.3.078` (added 2026-12-10; `tools/**` is excluded from the image). The cutover
image was rebuilt from current `main` (`79abc23d`) as `baluffo-cutover:0.3.080` on
2026-12-11. It ships the tool, booted on a local volume copy, and ran its own
`--seed` and `--flip` on a fresh JSON-authority copy; see "Rebuilt 0.3.080 image".
It is not released. Pin `baluffo-cutover:0.3.080` in gate 2. The `0.3.078` image is
stale; do not use it.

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
- run with the cutover image's code and the `/data` volume, never from a host
  checkout. The cutover image is current `main` (`79abc23d`); the live release is
  `07d24371`. The only difference is the two Workday fetch commits named in gate 2.
  Use a one-off container from the cutover image while the app is stopped:

      docker run --rm -i \
        -v /home/umbrel/umbrel/app-data/deathuman-baluffo/data:/data \
        "$CUTOVER_IMAGE" \
        python -m scripts.source_registry_sqlite_seed --data-dir /data --seed \
          --expect-active 3085 --expect-pending 873 \
          --expect-rejected 0 --expect-tombstones 2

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
   returns `3,085 / 873 / 0`, tombstone `2`, keeps `sourceRegistry=sqlite`, and does
   not emit `source_registry_json_sqlite_mismatch`.

Gate 11 must pass before any live seed.

### 6. Seed the live database

With the service stopped, run the cutover image's seed tool against the live data
directory with `--expect-active`, `--expect-pending`, `--expect-rejected`, and
`--expect-tombstones` set to the exact counts re-read in stage 0; the preflight values
were `3085 / 873 / 0 / 2`. Use only `baluffo-cutover:0.3.080`; the `0.3.078` image
is stale. Then run the exact check with `EXPECTED_AUTHORITY=json`; all gates, including
the live-truth gates, must pass with the new generation. The compatibility exports must be byte-identical to the backup. If
they changed, stop and restore them before continuing.

### 7. Flip and verify

With the service still stopped, run the tool's `--flip` step in the same
cutover-image container. It calls `BaluffoStore.set_authority_mode("sourceRegistry",
"sqlite", reason="source_registry_cutover")` and does nothing else. Start the same
cutover image, then verify:

- the exact check passes with `EXPECTED_AUTHORITY=sqlite`;
- `/registry/summary?view=exact` reports `3,085 / 873 / 0`, tombstone count `2`,
  tombstone hash `a017c868…`, state hash `b2a3d56e…`, and `authorityMode:
  "sqlite"`. That route hard-codes an empty `generation`; read the pointer from
  `source_registry_state` or the tool's `--verify-only`;
- `/ops/storage-health` is healthy and reports `sourceRegistry: sqlite`;
- the generation pointer is the same before and after one read;
- no `source_registry_sqlite_read_failed`,
  `source_registry_json_sqlite_mismatch`, or other rollback diagnostic appears.

Observe one normal fetch/pipeline cycle before closing the window. Do not run the
13-row apply in this window. Do not delete old generations until the user approves
a separate cleanup; see the
[generation cleanup plan](source-registry-generation-cleanup-plan.md).

## Risks and controls

| Risk | Control |
|---|---|
| First read auto-seeds from stale exports | Seed explicitly; stop on empty pointer with rows; gate 7 |
| An old generation is the pointer | Compare counts and hash to live exact; gate 7 |
| `1,930 / 133 / 0` or `1,879 / 74 / 0` stale generation looks plausible | Exact hash gate; neither hash can equal `b2a3d56e…` |
| A flip serves the stale 2026-12-07 generation (`1,879 / 74 / 0`) | Seed from the journal-aware JSON state first; manual gates 7 and 9; post-flip exact summary |
| The served export is read as live state | Use the journal-aware loader only; export is not a count gate |
| A plain file copy loses the WAL | SQLite backup API only |
| A fetch writes during the seed | Stop the service; busy gate; offline seed |
| Version drift changes normalization | One cutover image; re-run the read-only check if its version changes |
| A read rolls back to JSON after the flip | Rehearsal gate; rollback diagnostics; post-flip checks |
| Old generations consume space | Leave them; the proposed [generation cleanup plan](source-registry-generation-cleanup-plan.md) measures the live need and previews an explicit keep rule after the cutover |
| The 13-row apply is mixed into the cutover | Keep it separate; run the route truth gate on `0.3.080` first |

## Rollback

Set `sourceRegistry=json` through `BaluffoStore.set_authority_mode`, restart, and
verify the exact JSON counts `3,085 / 873 / 0`, state hash `b2a3d56e…`, tombstone
count `2`, and tombstone hash `a017c868…`. Restore the JSON exports only if they
differ from the backup. Keep the SQLite database and every generation for diagnosis. Do not
delete the database, and do not run the 13-row apply as part of a rollback.

## Open items

- Host access is open. SSH by key works as `umbrel`, and plain `docker` works because that user is in the `docker` group, so no stage uses `sudo`; `sudo` itself still asks for the Umbrel login password. The group membership is session-scoped: after a reboot, run `sudo usermod -aG docker umbrel` again and open a new SSH session. The bridge API alone cannot run the stopped-service steps.
- Load the rebuilt `0.3.080` cutover image (`baluffo-cutover:0.3.080`, commit `79abc23d`) on the host; it is not released. It is exported to `_out/host-cutover/` with the host scripts (see below). Its seed and flip passed on a fresh JSON-authority copy; the `0.3.078` image is stale and must not be used.
- The live SQLite pointer is the stale 2026-12-07 generation (`1,879 / 74 / 0 / 0`), confirmed by the host read-only check on 2026-12-12 01:25Z (see the preflight snapshot). It is not live truth; script gates 6, 8, and 9 fail.
- The window was idle when the check ran: fetch `fetch_9bccb709f5` ended about 01:24Z, and the exact summary was unchanged at 01:20Z and 01:26Z (`3,085 / 873 / 0 / 2`, hashes `b2a3d56e…` / `a017c868…`), so the 21:24Z constants hold. A sync push started at 01:25:58Z, so re-check the window in stage 0 before the seed.
- The old-generation cleanup is proposed in [`source-registry-generation-cleanup-plan.md`](source-registry-generation-cleanup-plan.md). It is blocked until this cutover completes and a live read-only snapshot is recorded; it does not delete anything yet.
- The 13-row apply remains separate and blocked. `0.3.080` is live and carries the manual-add fix, but `tools/phase1_route_truth_check.py` has not run against it. Live tombstones are `2`, so the Ashby weekend clear is still pending. Run the gate, then apply in a separate window. Do not apply during the cutover.

### Moving the clean image to the host without a release

The image is local only, and the export is done. `_out/host-cutover/` holds the
`docker save` archive `baluffo-cutover-0.3.080.tar` (652,479,488 B; SHA-256
`53b401a582e3c65169ff255cec808a2cea46abaaf8601f9a4a4cfac579d835c6`), its
`.sha256`, `host-load-and-check.sh`, and `HOST-COMMANDS.md`. The archive re-loaded locally as the same image
(`sha256:9d7bda4c…`), and the load script passed. The directory is not tracked by
git; keep a copy until the cutover is done.

Copy the archive and scripts to the host, check the archive hash, and load it with
`docker load`. Then check the image ID and the build stamp
(`BALUFFO_BUILD_COMMIT=79abc23d…`) on the host; `host-load-and-check.sh` does both.
No registry push or release tag is needed. The loaded image runs the one-off seed
and flip commands and the app before and after the flip. Loading and checking the
image does not change the running app: the host stays on `0.3.080` until the
cutover. Keep the `0.3.080` release image for rollback.
