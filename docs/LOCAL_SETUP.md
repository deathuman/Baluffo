# Local Setup

> - **Status:** Active
> - **Use this when:** you need the current local-first storage model, sign-in behavior, backup flow, or the smallest command set
> - **Canonical for:** browser-local vs desktop-local behavior, local-data routing, and local runtime setup
> - **Not canonical for:** release sequencing or the full verification matrix
> - **Then inspect:** [`DATA_CONTRACT.md`](DATA_CONTRACT.md), [`admin-bridge-api.md`](admin-bridge-api.md), [`testing.md`](testing.md), and [`RELEASE.md`](RELEASE.md) as needed
> - **Last updated:** 2026-12-20

## Local-first modes

| Mode | Runtime | Storage owner |
|------|---------|---------------|
| Browser pages | Static site only | Browser `localStorage` + IndexedDB |
| Desktop / launcher | Local site + local bridge | Bridge-backed file store under the configured data root |

## Storage model

### Browser-local mode
- Profiles/session live in `localStorage`.
- Saved jobs, notes, and attachment metadata live in IndexedDB database `baluffo_jobs_local`.
- Browser mode is local-only and does not require the bridge.

### Desktop-local mode
- Repo/source profiles live in `data/local-user-data/profiles.json`.
- Windows packaged profiles live in `%APPDATA%\Baluffo\local-user-data\profiles.json`.
- Linux packaged profiles live in `~/.local/share/Baluffo/local-user-data/profiles.json`.
- Current sessions and per-user data live under the same configured `local-user-data` root.
- Desktop pages read/write local data through `/desktop-local-data/*`, not browser IndexedDB/localStorage.
- Windows packaged desktop keeps session/browser transient state under `%LOCALAPPDATA%\Baluffo\`. Linux uses `~/.cache/Baluffo/`. Legacy packaged `ship\data\` is copied into the data root on first launch when no completed migration report exists.

## Code routing

- `src/local_data_store.py` is the stable desktop local-data store surface; implementation belongs in `src/local_data_store_{shared,profiles,saved_jobs,attachments,backup}.py`.
- `frontend/shared/local-data/desktop-client.js` is the stable shared desktop-local runtime root; implementation belongs in `frontend/shared/local-data/desktop/{api,lifecycle,navigation,state}.js`.
- `frontend/local-data/services.js` remains a transitional local-data boundary. Feature slices should continue to call their own slice `services.js`, not import the shared desktop runtime directly.

## Sign-in behavior

- Guest browsing works in Jobs, but seen/saved persistence requires signing in.
- Browser mode can create or re-use a local profile in-browser.
- Desktop mode loads existing local profiles first through `GET /desktop-local-data/profiles`.
- If desktop profile loading fails, the flow is explicit `Retry` / `Create new profile` / `Cancel`; it does not silently guess an existing profile from blind text entry.

## Backup and restore

- `Saved Jobs` supports `Export Backup` and `Import Backup`.
- Backups are profile-scoped.
- `Include attachments` is on by default and includes attachment file contents; turning it off exports notes + attachment metadata only.
- Before an import replaces Saved Jobs data, the app previews the current and incoming counts, asks for confirmation, and saves a timestamped pre-import copy of `saved-jobs.json`, `attachments.json`, activity history and `attachment-files/` under `<data dir>/saved-jobs-pre-import-copies/`. The last 5 copies per profile are kept and listed in Saved Jobs → Utilities.
- Automatic runtime backups run at most once per UTC day at bridge startup and after a successful jobs pipeline, under `<data dir>/backups/runtime-backup-<timestamp>/`. Each contains a SQLite online-backup copy of `baluffo-runtime.db` verified with `PRAGMA quick_check`, registry JSON and metadata, runtime state and `jobs-pipeline-schedule-config.json`, `local-user-data/` (including Saved Jobs attachments by default), and a `manifest.json` with `createdAt`, `appVersion`, `build.commit` and SHA-256/byte size for every file.
- Retention keeps only the one latest automatic runtime backup; a new automatic backup replaces the previous one. A backup being written or restored is protected from deletion. Pre-change retirement backups older than 30 days are pruned only when their manifest records that the guarded change was applied.
- `Admin → Database storage → Runtime backups` shows which automatic backup is kept, when it was made, its age and a warning when it is older than 48 hours. It can stream the kept backup to the device (`GET /ops/backups/download?backupId=`), restore a stored backup (`POST /ops/backups/restore`), or validate and restore an uploaded archive on a fresh install (`POST /ops/backups/restore-upload`). Restore requires explicit confirmation, checks the archive, manifest and SQLite `quick_check` in staging first, and is refused while a task, pipeline, or storage rebuild/reclaim is active. Neither cleanup nor restore routes need an admin token. A store lost outside a backup can still be repopulated by `Admin → Database storage → Rebuild current feed` + `Roll back`, or by a fresh jobs fetch.

## Local admin behavior

- `Admin` shows local profiles and storage totals from the bridge-backed local data store.
- Admin overview and wipe actions are local bridge actions; there is no separate Admin PIN flow.
- On a first desktop run, Admin may show non-dismissible guidance to run Jobs Fetcher until the first successful fetch completes.

## Minimum commands

| Goal | Command |
|------|---------|
| Start local site | `python tools/dev_site_server.py --port 8080 --directory .` |
| Start local bridge (second terminal, isolated data folder) | `python src/admin_bridge.py --port 8877 --data-dir _out/local-rehearsal/web` |
| Run jobs pipeline locally | `npm run dev:pipeline` |
| Rehearse the pipeline with an isolated output folder | `python -m src.jobs.pipeline --output-dir _out/local-rehearsal/pipeline --force-refresh-all --quiet` |
| Full build | `npm run build` |
| Developer Python lane | `npm run test:py` |
| Frontend smoke lane | `npm run test:smoke` |
| Full verification | `npm run verify` |
| Build Linux AppImage | `npm run build:linux` |
| Python tests (Linux) | `npm run test:py:linux` |
| Frontend tests (Linux) | `npm run test:frontend:linux` |

For pipeline, fetch, startup cleanup, finalize, or UI changes, unit tests are not enough: run the real task locally from source with an isolated data folder before release and check the real output. Exact commands and pass criteria are in [`testing.md`](testing.md) (Local rehearsal before release). No live-data copy is needed; a real fetch gets real jobs. The Umbrel host is post-release verification only, never a test bench.

## Related docs

- [`DATA_CONTRACT.md`](DATA_CONTRACT.md) - canonical local-data row, backup, and runtime contract shapes
- [`admin-bridge-api.md`](admin-bridge-api.md) — current localhost route surface
- [`testing.md`](testing.md) — canonical verification matrix
- [`RELEASE.md`](RELEASE.md) — packaging, updater, and release workflow
- [`AI_ASSISTANT_GUIDE.md`](AI_ASSISTANT_GUIDE.md) — task routing and edit boundaries
