# Baluffo Codebase Architecture and File Structure (2026-12-27)

Final state: local `main` at `d93983f7` (2026-12-28), after the gate decisions, thin-module removal, report recording and last static facade back-import fix summarised in §0. Sections 1-10 are the baseline architecture audit measured at `81a4e959` (release 0.3.114; tag `v0.3.114`) unless marked "Final (2026-12-28)"; §0 records the final outcome and final counts at `d93983f7`.
Original baseline note: measured read-only on `81a4e959`; uncommitted working-tree changes that appeared during baseline report writing were not made by that task (see §10).
Line counts are real `wc -l` counts over tracked files on the working tree.
Generated/vendored folders are excluded: `node_modules/`, `.venv/`, `dist/`, `.container-frontend/`, `data/`, `_out/`, caches (`.mypy_cache/`, `.ruff_cache/`, `__pycache__/`).
Untracked `tools/coverage_pool_audit.py` and two stray modified frontend tests are ignored per request.
Previous report: `_out/codebase-architecture-2026-12-25.md` (snapshot `8e8d302e`, release 0.3.112).

---

## 0. Final Outcome at `d93983f7` (2026-12-28)

Local `main` is at `d93983f7` (`Import rendered-card helper directly in static listing rows`), after the six requested pushed commits below: four gate/removal commits, the report recording commit and the last static facade back-import fix. Ten earlier commits between the `81a4e959` baseline and `e967da17` (`62617512` through `dcd220b9`) added product/data-quality changes and two shared-helper cleanups (`80215fb0`, `dcd220b9`); final counts include them.

### 0.1 Six pushed commits

| Commit | What it changed |
|---|---|
| `e967da17` | **Use shared leftover-runs estimate in pending reprobe and reporting.** Replaced local leftover-runs math in `src/jobs/pipeline_source_results.py`, `src/source_discovery/pending_reprobe.py` and `src/source_discovery/reporting_progress.py` with `estimated_runs_to_clear` from `src/shared/fetch_report_progress.py`; ratcheted the LOC baseline. 4 files, +7/-20. |
| `e2b8d75c` | **Remove legacy generation row counting from storage cleanup (L3).** Dropped legacy generation row-count helpers and the deadline count path from `src/storage/baluffo_store.py` and `src/storage/job_runtime.py`; cleanup preview now uses cached generation stats or sample lower bounds, and metadata reports unknown row counts when stats are missing. Updated `docs/storage-contract.md`, storage tests and LOC baseline. 6 files, +34/-250. |
| `c978b652` | **Remove legacy frontend compatibility branches (L4).** Removed six legacy branches: bootstrap marker handling (`feed-bootstrap-marker.js`, `feed.js`), summary-only fetcher and discovery progress derivation (`admin/domain/progress.js`), runId-less run dedupe (`admin/domain/runs.js`), legacy seen-row pk rebuild (`jobs/app/cache.js`), legacy hold-time fallback (`admin/app/action-center.js`), and the deprecated desktop version hydrate alias (`shared/app-version.js`). **Kept** the `execCommand` clipboard fallback in `frontend/admin/app/action-center.js:860-885` for plain-HTTP browser access. Updated frontend tests, `knip.jsonc` and LOC baseline. 16 files, +99/-237. |
| `0055df30` | **Record compatibility gate decisions in complexity report.** Added the 2026-12-28 keep/remove decisions to the gate table and recommendations in `_out/codebase-complexity-2026-12-27.md`. 1 file, +374. |
| `98ecd675` | **Record final compatibility and thin-module outcomes in reports.** Added the final outcome sections, gate decisions, final counts and remaining cut lists to `_out/codebase-architecture-2026-12-27.md` and `_out/codebase-complexity-2026-12-27.md`. 2 files, +561/-12. |
| `d93983f7` | **Import rendered-card helper directly in static listing rows.** Removed the last static facade back-import in `src/jobs/adapters/static_listing_rows.py`: `_append_rendered_card_rows` now calls top-level `extract_rendered_card_jobs`, imported from `src.jobs.adapters.plugins.static._rendered_cards`; the `from src.jobs.adapters import static_listing as _sl` back-import is gone. Retargeted the patch points in five static test files and updated the LOC baseline. 7 files, +23/-18. |

### 0.2 Gate decisions and what was done

| Item | Final outcome |
|---|---|
| **L3** | **Removed** in `e2b8d75c`: legacy generation counts and deadline count path are gone; docs, tests and LOC baseline updated. |
| **L4** | **Removed** in `c978b652`: all six legacy frontend branches listed above. Exception kept on purpose: `execCommand` clipboard fallback in `frontend/admin/app/action-center.js` for non-secure plain-HTTP LAN access (`192.168.50.61:8877`). |
| **L1** | **Kept** because old queue names still exist. `LEGACY_BROWSER_FALLBACK_QUEUE_FILENAME` remains in `src/jobs/common/browser_fallback_queue_diagnostics.py:21` and `src/bridge/routes/get_ops_diagnostics.py:22,200`, with tests. |
| **Seven thin re-export modules** | **Removed** in `b8ba6640`: `source_row_urls.py`, `source_registry_probe_endpoint.py`, `registry_conflict_adjudication.py`, `pipeline_stage_source_execution.py`, `desktop_update_constants.py`, `state_lifecycle.py`, `reporting_dedup_evidence.py` (386 lines total). Definitions moved to real owners: `urls_from_row` and `with_probe_endpoint` -> `source_registry_identity.py`; `start_registry_conflict_adjudication` and job state -> `registry_conflict_adjudication_run.py`; `SourceExecutionStageConfig` -> `pipeline_source_loop.py`; desktop update constants -> `desktop_update_manifest.py`; `state_lifecycle` callers/tests -> `state_lifecycle_*` leaves; `reporting_dedup_evidence` callers/tests -> `dedup_evidence_bundle_report.py` and `dedup_evidence_audit_gate_payload.py`. Callers and tests import the real modules; no aliases were kept; no source import of a removed module remains. Guardrails, `ruff.toml`, bundle lists, docs and LOC baseline updated. 119 files, +515/-690. |
| **Last static facade back-import** | **Removed** in `d93983f7`: `src/jobs/adapters/static_listing_rows.py` imports `extract_rendered_card_jobs` directly from `src.jobs.adapters.plugins.static._rendered_cards`; no `static_listing` back-import remains. Five test files re-point their patch targets. |
| **L2** | **Removed** on 2026-12-29: schema-v1 availability identity quarantine reads are dropped; old or unknown schema files are ignored on read and left untouched. |
| **L5, Gate C, D1, D2, E** | **Not removed; they remain on the cut list** with the gate statuses in §9 and the complexity report. |

### 0.3 Final counts at `d93983f7`

`python tools/repo_health/loc_budget.py --report` at `d93983f7` (tracked source extensions; docs/data excluded):

| Area | Lines |
|---|---:|
| `src/` | 264,420 |
| `tests/` | 380,899 |
| `frontend/` | 57,633 |
| `tools/` | 52,142 |
| `scripts/` | 29,404 |
| `styles/` | 12,282 |
| `<root>` | 2,116 |
| `probes/` | 758 |
| **Tree total** | **799,654** |

File and test counts (`git ls-files` on `b8ba6640`; static AST/regex; unchanged by `d93983f7`):
- `src/`: 760 tracked files (736 Python; includes 2 data JSON files). All-file `wc -l`: 270,960 (at `b8ba6640`; `d93983f7` removes one source line).
- `tests/`: 1,738 tracked files (1,306 Python, 350 JS/MJS, 82 others/fixtures), 380,899 source lines at `d93983f7` (all-file `wc -l`: 382,284 at `b8ba6640`). Static test shape: **9,202** Python `def test*` functions, **18** `Test*` classes, **1,778** JS `test()`/`it()` calls.
- `docs/`: 177 tracked files (not line-counted).
- **Final `src/` line count: 264,420; final `tests/` line count: 380,899; final tree line count: 799,654** (LOC budget source lines at `d93983f7`).
- Verification actually run for the removal work: focused Python tests **493 passed** over changed test files; after final import/format cleanup, **53** availability/bootstrap/store-shape tests and **38** desktop-update tests passed. The removal push passed the full pre-push gate (full precommit gate, vulture, mypy 2.3.1, eslint, repo guardrails, LOC baseline, complexity, `knip`, and **104** static ratchet tests). For the back-import fix (`d93983f7`), **65** focused static tests passed over the five changed test files, and the push passed the same full pre-push gate. No full test suite was run; no UI/browser or host/installed-machine check was made.

### 0.4 Earlier findings: fixed and remaining

| Earlier finding | Final status |
|---|---|
| Seven thin re-export modules remained (386 lines) | **Fixed:** all seven removed in `b8ba6640`; definitions moved into real owners, no aliases, no source import remains. |
| L3 legacy generation counts remained | **Fixed:** removed in `e2b8d75c`. |
| L4 six frontend legacy branches remained | **Fixed:** removed in `c978b652`; the non-secure `execCommand` clipboard fallback is kept intentionally. |
| Leftover-runs near-duplicate math | **Fixed:** shared `estimated_runs_to_clear` helper added in `dcd220b9` and used by pending reprobe/reporting in `e967da17`. |
| Duplicate desktop process helpers and storage job close helpers | **Fixed:** shared in `80215fb0` (`src/ship/process_scope.py`, `src/bridge/storage_job_registry.py`). |
| L1 legacy queue filename | **Remains, kept:** old queue names still exist. |
| L2 schema-v1 availability identity quarantine | **Fixed:** removed on 2026-12-29; old/unknown schema files are ignored and preserved. |
| L5, Gate C, D1, D2, E | **Remain** on the cut list (see §9). |
| Last static facade back-import | **Fixed:** removed in `d93983f7`; `src/jobs/adapters/static_listing_rows.py` imports `extract_rendered_card_jobs` directly from `src.jobs.adapters.plugins.static._rendered_cards` and no longer imports `static_listing as _sl`. Five test patch points retargeted. |
| Largest classes/functions unsplit; large files remain | **Remains:** no architecture split; final files include `baluffo_store.py` 3,114, `job_availability_service.py` 3,238, `task_launch_jobs_feed.py` 2,090. |
| Exact helper duplicates beyond fixed pairs | **Fixed in `cd3aa6f6`:** remeasured HEAD before the cut was 20 groups / 450 lines / 237 removable (the `81a4e959` baseline was 24 / 530 / 277; the report's 18 / 389 / 195 excluded the 3-copy int clamp and `_registrable_host`). Removed 19 groups; 1 group / 35 lines / 29 removable remains: the 3-copy int clamp (`safe_int` = `_clamped_int` = `coerce_int`), kept because signatures/defaults/keyword contract differ and `safe_int` is an injected callable. |
| Import graph/cycles, lazy export tables, C901 baseline cleanup, vulture 60 candidates, 18 unreferenced JS exports, env-name audit | **Partly fixed (`c224267b`, `a4565b73`, `6af52556`, `091cb7e4`, `83153986`):** 3 stale C901 keys were removed (each measures complexity 1; baseline 123 -> 120 entries); 18 unreferenced JS exports were verified, 17 resolved (16 export keywords removed; `stubPrompt` symbol removed), 1 kept (`runAdminActiveFetchBrowserProof` documented at `docs/testing.md:836`). Import cycles are recounted under the approved rule in §11 (17 lazy-import SCCs, 0 top-level-only cycles). Dead-code cuts and the rebuilt vulture whitelist are recorded in §10 and §11. Lazy export tables and env-name audit remain baseline findings. |
| Local DB authority check only; no host/installed-machine audit | **Remains:** host/Umbrel/installed machines still unchecked. |

**Remaining cut list after `d93983f7` (L2 removed on 2026-12-29): L1, L5, Gate C, D1, D2, E**, plus the still-open findings in §9 and the complexity report.

---

## 1. What Changed Most

Between the 2026-12-25 report and this snapshot, 66 commits landed on `main` (244 files, +8,994 / -12,694 lines). Of these:
- 50 commits from `8d3df910` to `1c86b439` (208 files, +6,353 / -12,494) are the refactoring programme (pieces 01-26, decisions D0-D15) plus data-quality and fetch fixes.
- 11 commits after `1c86b439` (56 files, +2,607 / -255) add provider pagination counters, honest tail/leftover reporting, a static redirect rule, an availability sweep fix and the 0.3.114 release.

The refactor deleted 10 `src/` modules (5,359 lines), 5 tools (802 lines), and 11 test files. It added `frontend/admin/render/storage-format.js` (59 lines) and 7 test files. `src/` dropped from 773 files / 274,095 lines to 763 files / 270,188 lines.

Main behaviour and structure changes:
- **Registry startup and authority.** Startup is now the only owner of the JSON-to-SQLite registry move (`src/bridge/admin_task_runtime.py:426,602`). A refused or failed move persists a refusal marker (`.source-registry-write-refused`) and stops startup; registry writes are blocked until cleared (`src/source_registry_write_lock.py:25,81-89,113-116`, `src/bridge/admin_task_runtime.py:350-386`). A confirmed SQLite startup reads stored metadata before taking the write lock.
- **Consistent registry reads.** A pinned-generation snapshot reader returns raw buckets and tombstones for one SQLite generation (`src/source_registry_authority_apply.py:224`). Discovery prepares its runtime registry from that authority snapshot (`src/source_discovery/orchestrator_generation.py:350`). Manual source checks load tombstones through the registry service with fail-closed reads (`src/admin_bridge.py:173`, `src/bridge/admin_registry_api.py:448`).
- **Retired JSON-only paths.** The startup JSON seed sync, automatic pending re-probe, manual/automatic sheet cleanup, legacy task importer, task history managers, unused Ops/Discovery callbacks and the desktop update facade are removed. `docs/DATA_CONTRACT.md` and `docs/storage-contract.md` are updated.
- **Registry rollback wording corrected.** `docs/storage-contract.md:52,603,615` now says that once `sourceRegistry=sqlite`, SQLite remains authoritative and failures do not switch the registry to JSON. The code already refuses registry rollback to JSON (`src/bridge/admin_task_lifecycle.py:117-122`, `src/bridge/sync_service.py:274-279`, `src/source_registry_publish.py:530`). A pre-cutover `sourceRegistry=json` mode is still supported (`src/source_registry_publish.py:133`, `src/bridge/registry_service.py:338`). Other surfaces still roll back to JSON (`docs/storage-contract.md:603`).
- **Shared Admin storage renderer.** Nine identical formatting helpers moved into `frontend/admin/render/storage-format.js` and are imported by `storage-tables.js:11` and `storage-diagnostic.js:12`.
- **Static helper imports.** Six of the seven `static_listing` facade back-imports were removed by pieces 11; the last one at `src/jobs/adapters/static_listing_rows.py` (rendered-card helper) remained at this snapshot and was removed later in `d93983f7`.
- **Pagination and leftover reporting (after `1c86b439`).** Provider pagination counters and static/discovery leftover fields were added across adapters, `src/jobs/reporting_summary.py`, `src/jobs/pipeline_source_results.py`, `src/source_discovery/orchestrator_finalize.py` and `src/source_discovery/pattern_probe_budget.py`. Only 3 new functions are 40 lines or more; no new function above 200 lines was added.

---

## 2. Architecture Overview

Baluffo is a local-first game-jobs aggregator with four surfaces: a static ES-module web frontend, a Python backend, a Windows/Linux packaged desktop launcher, and a same-origin container deployment.

**Main parts**

- **Data collection pipeline** (`src/jobs_fetcher.py` -> `src/jobs/`). Fetches jobs from source boards through adapters (`src/jobs/adapters/`: static, provider API, social, community/Google Sheets). It normalizes, deduplicates, canonicalizes locations, applies non-game/non-job filters, reconciles lifecycle and availability, finalizes the run, writes the current feed to SQLite, and exports JSON. Main CLI entry: `src/jobs_fetcher.py` (thin facade) and `src/jobs/pipeline.py`.
- **Source discovery** (`src/source_discovery.py` -> `src/source_discovery/`). Probes candidate boards (provider APIs, static boards, web search, GamesMap/GameProg, sheet directory), scores candidates, recovers browser/directory pages, reports backlog/leftover counts, and prepares probes from the registry authority snapshot (`orchestrator_generation.py:350`). The orchestrator (`orchestrator*.py`) drives generation, probing, and finalize.
- **Source registry** (`src/source_registry*.py`, bridge `registry_service.py`). Holds active, pending, rejected rows and tombstones. **SQLite is the single authority** (`source_registry_rows`, `source_registry_tombstones`, `source_registry_state`); JSON files and sharded source-sync snapshots are one-way exports written after a verified SQLite publish (`source_registry_publish.py`). Once `sourceRegistry=sqlite`, failures are diagnosed and exports are repaired from the published generation; they do not switch the registry to JSON. The one-time move from a pre-cutover JSON store runs once at startup and commits a write-refusal marker if it fails. Registry identity is **host + tenant**, case-insensitive.
- **Admin bridge and API** (`src/admin_bridge.py` -> `src/bridge/`). A local HTTP bridge on port 8877 that starts/stops tasks (fetch, discovery, sync, pipeline), serves the ops, registry, discovery, sync, fetch-report and local-data APIs, and manages storage health/rebuild/reclaim. Routes live in `src/bridge/routes/` (`get_*.py`, `post_routes_*.py`); services are thin coordinators over mixin leaves. The launcher `src/dev_admin_supervisor.py` starts site + bridge + owned browser session. In containers `src/container_gateway.py` is the public same-origin gateway and `src/container_server.py` runs the internal bridge worker.
- **Storage layers** (`src/storage/`). One SQLite/WAL runtime DB (`data/baluffo-runtime.db`, `/data` in container) holds hot state: `task_runs`, `task_events`, `sync_runs`, `source_runs`, `jobs`, `job_sources`, registry tables, maintenance records. `BaluffoStore` (`baluffo_store.py`) is the write owner. Compact JSON exports remain compatibility surfaces (`jobs-unified-light.json` is the public Jobs projection, `jobs-unified-startup.json` the boot cache). Full fetch/dedup evidence lives in filesystem archives. Desktop local user data stays JSON under `data/local-user-data/`. Browser mode uses IndexedDB/localStorage.
- **Feed publishing** (`src/jobs/pipeline_finalize.py`, `feed_publish_integrity.py`, `src/bridge/task_launch_jobs_feed.py`). Finalize validates lifecycle/availability identity, writes the feed generation into SQLite and exports static JSON. `jobs-unified.json` remains a deprecated/internal pipeline-to-bridge handoff, direct CLI output and JSON rollback path (`docs/storage-contract.md:627`).
- **Desktop admin web frontend** (`frontend/`). Vanilla JS ES modules, no framework. Three pages: Jobs (`jobs.html`), Saved (`saved.html`), Admin (`admin.html`), each with `index.js -> app.js -> app/runtime.js -> page modules`. Shared code in `frontend/shared/`; Admin storage rendering shares `frontend/admin/render/storage-format.js`. Browser fallback in `frontend/local-data/` (IndexedDB).
- **Packaged desktop app** (`src/ship/`, `packaging/`, `scripts/build_portable_exe.py`, `scripts/build_portable_linux.py`). Runtime launcher (`runtime_launcher.py`, `desktop_app/`) boots the site, bridge and browser; updater (`desktop_update*.py`, `desktop_updater*.py`) handles desktop releases; `packaged_smoke/` rehearses the packaged build. The old `src/ship/desktop_update.py` re-export module is gone; callers used the leaf modules directly.
- **Tooling and scripts** (`scripts/`, `tools/`). Build, packaging, release, performance measurement, soak reports, security audits, coverage measurement, and repo guardrails. Five unreferenced/retired tools were deleted: `tools/storage/reclaim_runtime_db.py` (292), `tools/coverage_refresh_curated.py` (178), `tools/coverage_static_sweep.py` (147), `tools/measurements/pipeline/release_data_quality_report.py` (114), `tools/source_registry_sheet_cleanup.py` (71).

**What calls what (short path)**

- Page HTML -> `frontend/<page>/app.js` -> runtime -> bridge HTTP (`frontend/shared/api-client.js`) -> `src/bridge/routes/*` -> bridge services -> `src/jobs/` (fetch/pipeline), `src/source_discovery/` (discovery), `source_sync*.py` (sync), `src/storage/` (SQLite + exports).
- Desktop: `dev_admin_supervisor.py` / packaged `launcher` -> static site server + `admin_bridge.py` -> same bridge.
- Container: `container_gateway.py` -> static assets + proxies API to internal `container_server.py` -> bridge server handler.
- Startup: `admin_bridge` -> `admin_task_runtime.on_bridge_started` (`admin_task_runtime.py:571`) -> compaction hold, registry authority move (`:602`), journal compaction, lifecycle cleanup, backup, sync/pipeline schedules. Removed startup steps: JSON seed sync, pending auto re-probe, sheet cleanup.

**Data ownership**

- SQLite runtime store owns hot task, feed, registry, source-run and storage state. Local read-only check of `data/baluffo-runtime.db`: 16 tables, six `storage_authority_modes` rows (`jobsFeed`, `sourceRegistry`, `sourceRuns`, `syncRuns`, `taskEvents`, `taskRuns`), all `sqlite`, reason `default-sqlite-authority`; `source_registry_state` has 1 row; registry rows and tombstones are empty. The Umbrel host and other installed machines were not checked.
- Source registry: SQLite owns; JSON is a one-way export. Pre-cutover JSON stores can still use `sourceRegistry=json`; once SQLite, no rollback to JSON.
- Lifecycle ledger and availability tombstones (`jobs-lifecycle-state.json` etc.) are filesystem artifacts; `src/jobs/lifecycle_removal_owner.py` is the single owner for paired lifecycle-removal + tombstone writes.
- Fetch/dedup evidence: filesystem archive.
- Desktop saved/profile data: JSON under `local-user-data/`.

**Main entry points**

`src/jobs_fetcher.py`, `src/source_discovery.py`, `src/dev_admin_supervisor.py`, `src/admin_bridge.py`, `src/container_gateway.py`, `src/container_server.py`, `src/packaged_desktop_smoke.py`, and `scripts/build_portable_exe.py`, `scripts/build_portable_linux.py`, `scripts/build_ship_bundle.py`.

---

## 3. Architecture Rules That Matter Today

- **Single source-registry authority.** SQLite is the only registry authority; JSON exports never override it. A publish/export mismatch repairs the export and never flips the authority mode (`src/source_registry_publish.py`). Once `sourceRegistry=sqlite`, registry rollback to JSON is refused (`src/bridge/admin_task_lifecycle.py:117-122`, `src/bridge/sync_service.py:274-279`), matching `docs/storage-contract.md:52,603,615`.
- **Startup move is single-owner and fail-closed.** `admin_task_runtime._run_startup_sqlite_authority_move` (`admin_task_runtime.py:426`) is the only startup caller of `move_json_authority_to_sqlite`; a refusal or failure calls `refuse_source_registry_writes` (`admin_task_runtime.py:363`), which writes the `.source-registry-write-refused` marker (`source_registry_write_lock.py:29-31,81-89`), then raises `SourceRegistryAuthorityMoveRefusedError` (`admin_task_runtime.py:368-372`). `ensure_source_registry_writes_allowed` blocks later registry writes by raising `SourceRegistryWriteRefusedError` (`source_registry_write_lock.py:113-116`). `clear_source_registry_write_refusal` removes the in-process and on-disk refusal (`source_registry_write_lock.py:92-99`).
- **Registry reads use one pinned generation.** `_read_published_generation_snapshot` reads current generation, buckets and tombstones, then rechecks the generation (`src/source_registry_authority_apply.py:224-243`). Discovery prepares from that snapshot (`orchestrator_generation.py:350`); manual source-check tombstones go through the service (`admin_registry_api.py:448`, `admin_entrypoint_services.py:705`).
- **Lifecycle/tombstone single owner.** `src/jobs/lifecycle_removal_owner.py` (692 lines) owns the matching rule, tombstone sync rule, and paired file commit for every lifecycle removal or closure. Low-level helpers (`availability_tombstones`, `state_lifecycle_normalization`) stay primitive.
- **Publish checks.** `source_registry_publish.publish_state_and_export` verifies the SQLite projection hash against the stored generation before writing exports (`\"source registry projection mismatch\"`), requires an existing runtime store, and guards the one-time JSON-to-SQLite move with digest parity checks. Feed finalize performs an exact identity preflight before publication and aborts before changing feed or lifecycle artifacts if violations remain.
- **Pre-cutover vs rollback.** `docs/storage-contract.md:615` describes the guarded first seed and pre-cutover move that only switches toward SQLite. `docs/storage-contract.md:627` says `jobs-unified.json` stays temporarily for pipeline-to-bridge ingestion, CLI output and JSON fallback rollback until three conditions are met (SQLite pipeline generations, a CLI alternative, SQLite generation rollback).
- **Frontend shell size limit.** First paint for Admin has a hard ceiling of 295 KiB (`ADMIN_SHELL_HARD_CEILING_BYTES` in `scripts/build_desktop_frontend.mjs`). New weight goes behind a dynamic import; the build fails on overflow.
- **Repo guardrail tools.** `tools/repo_health/repo_guardrails.py` runs grouped checks: `docs, workflow, compat, routes, frontend, repo-root, test-shape, timing, fixtures, line-budget, loc, eol, release, registry, bundle, duplication, dead-code`. Duplicate-body gate is enforcing (`DUP_GATE_ENFORCING = True`, line 117). Pre-commit hooks add ruff, gitleaks, pip-audit; pre-push adds mypy, eslint, vulture. Route leaves use narrow capability protocols. Root compatibility surfaces keep their exported names and monkeypatch seams.
- **Root-entry rule.** `src/admin_bridge.py`, `src/jobs_fetcher.py`, `src/source_discovery.py`, `src/source_registry.py`, `src/source_sync.py`, `src/local_data_store.py`, `src/packaged_desktop_smoke.py`, `src/ship/desktop_updater.py` are thin compatibility/entry surfaces; new logic belongs in package leaves. `src/ship/desktop_update.py` was removed.
- **Current public contracts stay.** `jobs-unified-light.json` and `jobs-unified-startup.json`, route payloads, saved-job/note shapes and source-registry JSON export names are current product surfaces, not legacy shims. `jobs-unified.json` is deprecated/internal (`docs/storage-contract.md:627`).

---

## 4. Top-Level Folders

| Folder | Purpose |
|---|---|
| `src/` | Python backend: pipeline, discovery, bridge, registry, storage, desktop ship, shared utilities. Entry scripts sit at `src/` root. |
| `frontend/` | Vanilla JS ES modules for Jobs, Saved, Admin, shared UI/data, browser local-data fallback. |
| `scripts/` | Build, packaging, release, performance, soak, audit, and environment scripts. |
| `tools/` | Repo guardrails, coverage measurement/delivery tools, benchmarks, storage/release tools, MCP helpers. |
| `tests/` | Python and frontend tests, fixtures, helpers. |
| `docs/` | Canonical contracts, guides, plans, archive (not line-counted here; 177 tracked files). |
| `styles/` | Shared and per-page CSS. |
| `packaging/` | Linux AppImage assets and desktop release metadata. |
| `probes/` | Development/testing browser and startup probes. |
| `data/` | Runtime/source-run outputs and local data (generated; excluded). |
| `deathuman-baluffo/` | Umbrel community app store metadata. |
| `*.html`, `theme.js` | Page entry documents (`jobs.html`, `saved.html`, `admin.html`, `index.html`) and theme toggle. |
| `.github/`, `.githooks/`, `.agents/`, `.state/`, `.vscode/` | CI workflows, git hooks, AI workflow skills, thread state, editor config. |
| `dist/`, `.container-frontend/`, `node_modules/`, `.venv/`, `_out/` | Generated/ignored (excluded). |

---

## 5. Area Totals (measured at `81a4e959` baseline; final LOC totals below)

| Area | Files | Lines | Change from 2026-12-25 |
|---|---:|---:|---|
| `src/` (incl. 2 data JSON files) | 763 | 270,188 | -10 files, -3,907 lines |
| `frontend/` | 299 | 57,758 | +1 file, -39 lines |
| `scripts/` | 84 | 29,577 | 0 files, -3 lines |
| `tools/` | 127 | 55,434 | -5 files, -816 lines |
| `tests/` | 1,722 | 380,638 | -4 files, +996 lines |
| `styles/` | 5 | 12,282 | 0 |
| Root HTML + theme | 5 | 1,161 | 0 |
| **Grand total (measured)** | **3,005** | **807,038** | **-18 files, -3,769 lines** |

`docs/` has 177 tracked files (not line-counted). The `src/` total includes `curated_coverage_boards.json` (5,837) and `discovery_seed_catalog.json` (36).

**Final LOC gate baseline at `d93983f7` (source extensions only):** `src/` 264,420; `tests/` 380,899; `frontend/` 57,633; `tools/` 52,142; `scripts/` 29,404; `styles/` 12,282; `<root>` 2,116; `probes/` 758; **tree total 799,654**. Final tracked file counts: `src/` 760 (736 Python), `tests/` 1,738 (1,306 Python, 350 JS/MJS, 82 others/fixtures). The table above is the `81a4e959` all-file baseline.

### `src/` breakdown by directory

| Directory | Files | Lines | Role |
|---|---:|---:|---|
| `src/` (direct root `.py` + 2 JSON) | 85 | 35,673 | Entrypoints, registry, sync, local-data-store, container, config, benchmark helpers. Most logic lives in package subdirs. |
| `src/bridge/` (all subdirs incl. `routes/`, `server/`) | 168 | 67,975 | Admin bridge services, routes, HTTP server, task lifecycle, ops, registry service, job availability. Was 177 / 73,387; 9 bridge files deleted (seed sync, pending re-probe, sheet cleanup x3, task history x2, legacy lifecycle, data-fixes sync). |
| `src/jobs/` (all subdirs) | 252 | 89,419 | Pipeline, adapters, plugins, parsers, common helpers, lifecycle, dedup, reporting. Was 88,177 (+1,242). |
| `src/source_discovery/` | 100 | 31,473 | Discovery orchestrator, probe, recovery, web search, GamesMap/GameProg, reporting. Was 31,149 (+324). |
| `src/ship/` + `desktop_app/` + `packaged_smoke/` | 83 | 26,331 | Desktop launcher, updater, startup, packaged smoke rehearsals. Was 84 / 26,563; `desktop_update.py` removed (232 lines). |
| `src/storage/` + `migrations/` | 24 | 10,931 | SQLite store, runtime stores, rebuild/reclaim, diagnostics, migrations. Was 10,894 (+37). |
| `src/shared/` | 39 | 6,776 | Shared utilities: HTTP, process memory, fetch-report normalization, failure class, JSON. Was 6,715 (+61). |
| `src/scrapers/` + `spiders/` + `providers/` | 9 | 1,297 | Scrapy runner, spiders, providers. Was 1,273 (+24). |
| `src/core/` | 3 | 313 | Pydantic schemas and contracts. Same. |

### `frontend/` breakdown by directory

| Directory | Files | Lines | Role |
|---|---:|---:|---|
| `frontend/admin/` (+ `render/`, `app/`, `app/ops/`, `app/registry/`, `app/runtime/`, `app/discovery/`, `app/fetcher/`, `domain/`) | 129 | 28,992 | Admin console: registry, ops, health, storage, discovery, sync, fetcher UIs. `render/storage-format.js` (59) added. |
| `frontend/jobs/` (+ `app/`, `app/runtime/`, `domain/`, `state-sync/`) | 62 | 11,379 | Jobs page: feed, filters, pipeline controller, desktop update UI. |
| `frontend/saved/` (+ `app/`, `app/runtime/`, `state-sync/`) | 38 | 7,240 | Saved jobs: tracking, notes, attachments, custom jobs, rendering. |
| `frontend/shared/` (+ `local-data/`, `local-data/desktop/`, `ui/`, `ui/tokens/`, `components/`, `data/`, `config/`) | 52 | 7,066 | API client, state hub, local-data runtime, desktop client, UI tokens/components, shared formatting. |
| `frontend/local-data/` | 18 | 3,081 | Browser IndexedDB/localStorage adapter, backup, auth, job utils. |

---

## 6. Files Over ~400 Lines (individually; `81a4e959` baseline)

Counts: `src/` 236 files >=400 lines (187,440 lines); `frontend/` 34; `scripts/` 26; `tools/` 56; `tests/` 227. The lists below cover the largest files; the remaining 400-499-line `src/` files are grouped in §7.

### 6.1 `src/` files >= 800 lines (largest first)

| Lines | File | Purpose |
|---:|---|---|
| 5837 | `src/curated_coverage_boards.json` | Curated coverage board data (JSON). |
| 3145 | `src/storage/baluffo_store.py` | SQLite/WAL runtime store: schema, write owner, maintenance, health, rebuild helpers. |
| 3104 | `src/bridge/job_availability_service.py` | Direct-link availability checks, shadow/enforced projection, sweep orchestration. |
| 1982 | `src/bridge/task_launch_jobs_feed.py` | Jobs-feed task launch, pipeline task glue, feed mirror/rollback. |
| 1976 | `src/storage/job_runtime.py` | Jobs feed/job_sources runtime store operations and generation handling. |
| 1971 | `src/ship/packaged_smoke/rehearsal_update.py` | Packaged update rehearsal. |
| 1792 | `src/source_discovery/gamedevmap_active_dry_run.py` | Active GamesMap dry-run. |
| 1765 | `src/bridge/registry_service.py` | Registry canonical state, tombstones, persistence/publish coordination. |
| 1594 | `src/jobs/common/non_job_rows.py` | Non-job row filtering rules. |
| 1580 | `src/jobs/adapters/parsers/location.py` | Location parser. |
| 1579 | `src/jobs/non_game_rule.py` | Non-game role filter rules. |
| 1545 | `src/jobs/adapters/location_rules.py` | Adapter location extraction rules. |
| 1535 | `src/jobs/pipeline_finalize.py` | Pipeline finalize coordinator and compat surface. |
| 1470 | `src/bridge/storage_rebuild.py` | Current-feed rebuild orchestration and journal. |
| 1466 | `src/jobs/adapters/provider_structured_listing.py` | Structured provider listing adapter core. |
| 1454 | `src/bridge/pipeline_service_stages.py` | Pipeline service stage execution mixin. |
| 1450 | `src/bridge/routes/post_routes_admin.py` | Admin POST route family. |
| 1384 | `src/bridge/storage_reclaim.py` | Automatic reclaim run, journal, terminal handling. |
| 1346 | `src/source_discovery/orchestrator_generation.py` | Discovery generation orchestration. |
| 1342 | `src/ship/packaged_smoke/rehearsal_browser.py` | Packaged browser rehearsal. |
| 1338 | `src/ship/desktop_updater_install.py` | Updater install step. |
| 1336 | `src/jobs/adapters/static_listing_runner.py` | Static listing runner. |
| 1333 | `src/jobs/pipeline_source_results.py` | Per-source result handling. |
| 1294 | `src/source_discovery/probe.py` | Probe core. |
| 1291 | `src/container_gateway.py` | Container public same-origin gateway. |
| 1266 | `src/bridge/ops_health.py` | Ops health aggregation. |
| 1252 | `src/source_discovery/directory_page_recovery.py` | Directory page recovery. |
| 1245 | `src/bridge/discovery_service_registry.py` | Discovery service registry/audit mixin. |
| 1235 | `src/jobs/adapters/plugins/provider_api/json_feed.py` | JSON feed provider adapter. |
| 1229 | `src/jobs/state_source_records.py` | Source-state record persistence. |
| 1210 | `src/bridge/storage_health.py` | Storage health payload and diagnostics assembly. |
| 1203 | `src/ship/packaged_smoke/orchestrator.py` | Packaged smoke orchestrator. |
| 1203 | `src/jobs/pipeline_source_loop.py` | Source execution loop. |
| 1202 | `src/jobs/adapters/plugins/static/_rendered_cards.py` | Static rendered-card extraction. |
| 1200 | `src/ship/runtime_launcher.py` | Desktop runtime launcher. |
| 1200 | `src/bridge/source_quality.py` | Source quality evaluation and reporting. |
| 1197 | `src/source_sync_shard.py` | Source-sync sharding. |
| 1194 | `src/jobs/adapters/parsers/json_payloads.py` | JSON payload parsing. |
| 1189 | `src/bridge/sync_service.py` | Source-registry sync service. |
| 1182 | `src/jobs/fetch_failure_retirement.py` | Fetch failure retirement/cooldown logic. |
| 1182 | `src/bridge/lifecycle_cleanup.py` | Bridge lifecycle cleanup/reaper tasks. |
| 1181 | `src/fetch_incremental_sanity_benchmark.py` | Incremental fetch sanity benchmark. |
| 1180 | `src/bridge/ops_task_fetch_live.py` | Live fetch task projection for ops. |
| 1143 | `src/jobs/browser_fallback_pool.py` | Browser fallback worker pool. |
| 1128 | `src/ship/desktop_update_service.py` | Desktop update service. |
| 1084 | `src/ship/desktop_update_state.py` | Desktop update state. |
| 1075 | `src/bridge/admin_entrypoint_services.py` | Cached bridge service builders. |
| 1033 | `src/source_discovery/provider_migration_advisory.py` | Provider migration advisory. |
| 1027 | `src/ship/startup_profile.py` | Startup profiling. |
| 1005 | `src/jobs/page_gating.py` | Page gating/quality gating. |
| 987 | `src/bridge/admin_task_runtime.py` | Task runtime helpers, report waits, startup/registry move flow. |
| 965 | `src/jobs/adapters/static_runtime_support.py` | Static adapter runtime support. |
| 962 | `src/storage/current_feed_rebuild.py` | Current-feed rebuild staging, validation, swap and rollback. |
| 962 | `src/jobs/adapters/static_listing_rows.py` | Static listing row shaping. |
| 960 | `src/source_discovery/orchestrator_finalize.py` | Discovery finalize and leftover backlog report. |
| 957 | `src/storage/db_storage_diagnostic.py` | Exact/quick DB storage diagnostics worker and payloads. |
| 935 | `src/jobs/pipeline_run_setup.py` | Pipeline run setup. |
| 927 | `src/source_registry_authority_apply.py` | Registry authority apply and pinned-generation snapshot read. |
| 916 | `src/jobs/adapters/community/__init__.py` | Community (Google Sheets/Djinni) adapter. |
| 911 | `src/jobs/availability_identity.py` | Availability exact identity derivation. |
| 906 | `src/jobs/text_utils.py` | Text normalization helpers. |
| 896 | `src/ship/desktop_app/_windows.py` | Windows desktop helpers. |
| 886 | `src/jobs/pipeline_runtime_writers.py` | Pipeline runtime writer helpers. |
| 880 | `src/jobs/adapters/plugins/static/_runner.py` | Static plugin runner. |
| 872 | `src/ship/desktop_app/_linux.py` | Linux desktop helpers. |
| 870 | `src/ship/desktop_app/launcher_flow.py` | Launcher flow. |
| 869 | `src/bridge/task_launch_api_bootstrap.py` | Task launch API bootstrap. |
| 853 | `src/jobs/transport.py` | HTTP transport with TLS/batching. |
| 847 | `src/source_discovery/config.py` | Discovery configuration. |
| 840 | `src/jobs/common/exact_category_titles.py` | Exact category-title rules. |
| 830 | `src/jobs/common/dedup_evidence_bundle.py` | Dedup evidence bundling. |
| 824 | `src/storage/source_runtime.py` | Fetch source-run runtime store rows and queries. |
| 818 | `src/jobs/adapters/static_scrapy.py` | Scrapy-backed static adapter. |
| 817 | `src/source_audit_sweep.py` | Source audit sweep. |
| 805 | `src/ship/packaged_smoke/rehearsal_sync.py` | Packaged sync rehearsal. |
| 799 | `src/storage/task_runtime.py` | Task-run/task-event runtime store rows. |

`src/` files between 500 and 799 lines number 104 more (179 total >=500). Examples: `reporting_summary.py` 784; `source_registry_auto_approval.py` 757; `lifecycle_removal_owner.py` 692; `source_registry_publish.py` 663; `source_registry_io_load.py` 631.

### 6.2 `frontend/` files >= 400 lines (34 files)

| Lines | File | Purpose |
|---:|---|---|
| 1901 | `frontend/admin/app/storage-breakdown.js` | Admin storage breakdown controller (unchanged since 2026-12-25). |
| 1092 | `frontend/admin/app/action-center.js` | Action Center controller (polling, evaluation, dismissal). |
| 1033 | `frontend/jobs/app/runtime/pipeline-controller.js` | Jobs pipeline controller. |
| 982 | `frontend/admin/render/ops-history.js` | Ops history renderer. |
| 894 | `frontend/admin/render/ops-summary-dedup.js` | Ops summary dedup renderer. |
| 857 | `frontend/shared/task-run-view-model.js` | Shared task-run view model. |
| 822 | `frontend/admin/render/storage-tables.js` | Storage tables renderer (was 870; imports `storage-format.js`). |
| 772 | `frontend/admin/app/ops/health.js` | Admin ops health controller. |
| 768 | `frontend/admin/render/source-policy-review.js` | Source-policy review renderer. |
| 740 | `frontend/jobs/app/desktop-update-controller.js` | Jobs desktop-update controller. |
| 714 | `frontend/admin/app/runtime/composition.js` | Admin runtime composition root. |
| 702 | `frontend/admin/app/registry/discovery-render.js` | Discovery render in registry. |
| 589 | `frontend/jobs/app/pipeline.js` | Jobs pipeline logic. |
| 584 | `frontend/saved/app/runtime/render-controller.js` | Saved render controller. |
| 581 | `frontend/saved/app/runtime/mutations.js` | Saved data mutations. |
| 556 | `frontend/admin/app/live-task.js` | Admin live-task handling. |
| 553 | `frontend/saved/app/tracking-ui.js` | Saved tracking UI. |
| 552 | `frontend/local-data/profile-name-dialog.js` | Browser profile-name dialog. |
| 525 | `frontend/shared/task-progress.js` | Shared task progress. |
| 513 | `frontend/local-data/saved-jobs.js` | Browser saved-jobs IndexedDB API. |
| 507 | `frontend/shared/local-data/desktop/api.js` | Desktop local-data API. |
| 491 | `frontend/jobs/app/desktop-update-model.js` | Desktop-update model. |
| 491 | `frontend/admin/domain/progress.js` | Admin progress domain. |
| 476 | `frontend/admin/render/storage-diagnostic.js` | Storage diagnostic renderer (was 523; imports `storage-format.js`). |
| 464 | `frontend/admin/app/ops/health-actions.js` | Health actions. |
| 456 | `frontend/saved/app/runtime/boot.js` | Saved page boot. |
| 449 | `frontend/shared/types.js` | Shared type helpers. |
| 448 | `frontend/jobs/app/runtime/filters-ui.js` | Jobs filters UI. |
| 437 | `frontend/admin/app/action-center-source-outcomes.js` | Action Center source outcomes. |
| 432 | `frontend/admin/app/storage-reclaim-panel.js` | Storage reclaim panel. |
| 421 | `frontend/shared/ui/release-notes-dialog.js` | Release notes dialog. |
| 420 | `frontend/admin/domain/sources.js` | Admin sources domain. |
| 418 | `frontend/jobs/domain/query.js` | Jobs query domain. |
| 411 | `frontend/local-data/backup-service.js` | Browser backup service. |

### 6.3 `scripts/` files >= 400 lines (26 files)

Largest: `source_policy_soak_report.py` 1,767; `build_portable_exe.py` 1,674; `source_policy_soak_report_sections.py` 1,447; `perf_pipeline_stages.py` 1,305; `source_policy_soak_report_links.py` 1,200; `rehearse_pipeline_flow.py` 853; `build_ship_bundle.py` 841; `precommit_gate.py` 794; `perf_complete_profiles.py` 754; `perf_complete.py` 749; `perf_admin_flows.py` 678; `toolbelt_check.py` 636; `jobs_yield_gate.py` 569; `ai_env_check.py` 559; `perf_complete_bench.py` 535; `ui_review_harness.mjs` 534; `backup_e2e_validate.py` 519; `build_desktop_frontend.mjs` 492; `provider_migration_staging_refresh.py` 474; `source_policy_soak_report_evidence.py` 470; `source_policy_soak_report_cleanup.py` 463; `measure_container_jobs_boot.mjs` 458; `build_container_frontend.mjs` 458; `container_reachability_probe.py` 455; `source_registry_sqlite_seed.py` 448; `admin_active_fetch_browser_proof.mjs` 404. `scripts/archive/` still has the 3 documented retired scripts.

### 6.4 `tools/` files >= 400 lines (56 files)

Largest: `tools/repo_health/workflow_policy.py` 2,104; `tools/repo_health/release_docs_policy.py` 1,857; `tools/repo_health/suite_contract_policy.py` 1,616; `tools/repo_health/repo_guardrails.py` 1,572; `tools/repo_health/bridge_route_inventory.py` 1,298; `tools/coverage_drain.py` 1,203; `tools/measurements/corpus/ab.py` 1,129; `tools/measurements/corpus/replay_check.py` 1,088; `tools/measurements/corpus/run_fetch.py` 1,027; `tools/registry_cleanup_plan.py` 1,004; `tools/measurements/discovery/lane_parity.py` 993; `tools/measurements/corpus/capture.py` 962; `tools/measurements/corpus/truncation.py` 906; `tools/provider_revalidation_smoke.py` 878; `tools/measurements/pipeline/generation_cleanup_profile.py` 877; `tools/measurements/pipeline/cpu_attribution.py` 864; `tools/measurements/pipeline/revalidation_study.py` 861; `tools/coverage_verify.py` 854; `tools/coverage_source_refresh.py` 821; `tools/measurements/corpus/store.py` 771; `tools/verify_release.py` 769; `tools/coverage_audit.py` 762; then the 400-799 group. `tools/repo_health/` has 45 files / 18,780 lines.

### 6.5 `tests/` files >= 400 lines

227 test files are >=400 lines. Largest: `tests/frontend/smoke.spec.js` 1,285; `tests/bridge/test_job_availability_sweep.py` 1,257; `tests/helpers/pipeline_store_shapes.py` 1,232; `tests/test_runtime_launcher.py` 1,085; `tests/frontend/unit/jobs-feed-startup.test.mjs` 1,068; `tests/test_source_sync.py` 991; `tests/source_discovery/test_active_audit_runtime.py` 966; `tests/frontend/unit/jobs-desktop-update.test.mjs` 943; `tests/bridge/test_registry_conflicts.py` 935; `tests/jobs_static/test_detail_fallback.py` 928.

---

## 7. Everything Else Grouped by Directory (`81a4e959` baseline; some listed files were later removed — see §0)

### `src/` remaining files (under 400 lines and 400-499 group)

- **`src/` direct root** (85 files incl. 2 JSON). Removed since 2026-12-25: `src/ship/desktop_update.py` (232). Notable: `source_sync_shard_model.py` 219, `source_registry_probe_endpoint.py` 52 (thin), `reference_read_view.py` 107, `source_registry_read_view.py` 107, `source_registry_io_journal.py` 501, `source_registry_io_paths.py` 468, `source_registry_io_save.py` 456, `source_registry_io_load.py` 631, `source_registry_state.py` 467, `source_registry_write_lock.py` 195, `source_registry_authority_apply.py` 927, `source_registry_publish.py` 663, `source_registry_auto_approval.py` 757, `source_registry_pending_cleanup.py` 635, `source_registry_policy.py` 690. Two data JSON: `curated_coverage_boards.json` 5,837, `discovery_seed_catalog.json` 36.
- **`src/bridge/`** (168 files incl. routes/server). Deleted modules: `source_registry_data_fixes_sync.py` (40), `source_registry_seed_sync.py` (1,587), `source_registry_pending_auto_reprobe.py` (1,036), `source_registry_sheet_cleanup.py` (1,230), `source_registry_sheet_cleanup_automatic.py` (474), `source_registry_sheet_cleanup_repoint.py` (208), `admin_task_history.py` (112), `task_history.py` (133), `task_lifecycle_legacy.py` (307). Remaining notable: `registry_conflict_adjudication.py` 98 (thin coordinator), `source_row_urls.py` 44 (thin), `task_lifecycle_core.py` 481, `task_lifecycle_runs.py` 459, `admin_task_lifecycle.py`, `task_abort_service.py` 649, `runtime_backup.py` 784, `runtime_restore.py` 693, `server/handler.py` 597, `server/static_files.py` 491, `server/runtime_state.py` 466, routes (`get_*.py`, `post_routes_{admin,local_data,update}.py`), `source_registry_write_lock.py` lives at `src/` root.
- **`src/jobs/`** (252 files). Adapters under `adapters/` (static/provider/social/community), `adapters/plugins/static/` (45 registered plugins + `_runner.py` 880, `_rendered_cards.py` 1,202), `adapters/plugins/provider_api/` (12 files), `adapters/parsers/` (7), `adapters/social_parser/`, `adapters/plugins/social/`, `common/` (48 files). Top-level leaves include `state_lifecycle.py` 38 (thin coordinator), `pipeline_stage_source_execution.py` 39 (thin), `reporting_dedup_evidence.py` 12 (thin), `reporting_summary.py` 784, `pipeline_source_results.py` 1,333, `pipeline_run_setup.py` 935, `finalize_*.py` leaves, `lifecycle_removal_owner.py` 692.
- **`src/source_discovery/`** (100 files). New/changed: `pattern_probe_budget.py` 230 (+49), `pending_reprobe.py` 656 (+33), `reporting_progress.py` 648 (+39), `redirect_classification.py` (+29), `orchestrator_finalize.py` 960 (+156), `orchestrator_probe.py` 700 (+15), `schemas.py` (+1). Entry surfaces unchanged.
- **`src/ship/`** (83 files). Removed `src/ship/desktop_update.py`; leaves remain (`desktop_update_{shared,state,service}.py` 601/1,084/1,128; `desktop_updater_{ui,release,install}.py`), `desktop_app/` helpers, `packaged_smoke/`. `src/ship/desktop_app/_compat.py` remains 9 lines. Guardrail inventory `tools/repo_health/desktop_update_facade_inventory.py` still names `src.ship.desktop_update` in its watched-module set; tests reference it as fixture text (`tests/test_desktop_update_facade_inventory.py`), not as a live import.
- **`src/shared/`** (39 files): `fetch_report_normalization*.py` family, `json_io.py`, `json_extract.py`, `tls_https.py`, `http_server_capacity.py`, `availability_report.py`, `zero_extraction.py`, `source_counter_aliases.py`, `timing_counters.py`, `runtime_bootstrap.py`, `utils.py`, `regex.py`, `text_utils.py`, `playwright_stats.py`.
- **`src/scrapers/`** (9 files, runner.py 549, spiders/providers); **`src/core/`** (3 files, `schemas.py` 313).
- **400-499 `src/` files** (not listed above): 57 files including `page_fetch_lifecycle_sidecar.py` 497, `ops_task_discovery_live.py` 496, `ops_api_task_state.py` 493, `server/static_files.py` 491, `state_lifecycle_normalization.py` 487, `pipeline_service_children.py` 487, `finalize_failure_report.py` 485, `post_routes_local_data.py` 485, `contracts_source_health.py` 484, `get_admin_ops_tab_counts.py` 482, `task_lifecycle_core.py` 481, `state_lifecycle_orchestration.py` 473, `feed_reconciliation_lock.py` 472, `active_audit_batch_runtime.py` 471, `state_incremental.py` 470, `source_registry_io_paths.py` 468, `source_registry_state.py` 467, `static_detail_heuristics_parse.py` 467, `server/runtime_state.py` 466, `canonicalize_google_sheets_provider.py` 465, `static_listing_flow.py` 463, `admin_registry_api.py` 460, `task_lifecycle_runs.py` 459, `task_failure_attempts.py` 458, `source_registry_io_save.py` 456, `homepage_analysis_child.py` 456, `get_ops_status.py` 455, `static/sheet_studios.py` 454, `orchestrator.py` 452, `probe_failure_memory.py` 449, `state_source_state.py` 447, `get_fetch_report.py` 446, `html_extractor.py` 446, `dover_runner.py` 445, `contracts_fetch_report.py` 441, `smartrecruiters_identity.py` 438, `pipeline_loader_selection.py` 437, `dev_admin_supervisor.py` 435, `get_discovery.py` 434, `pipeline_service_types.py` 426.

### `frontend/` remaining files

- `frontend/admin/`: entry (`admin.js`/`app.js`, `index.js`, `page-entry.js`), `render/` (now includes `storage-format.js`), `domain/`, `app/` (fetcher, discovery, sync, inspector, live-task, action-center, storage panels, bulk actions), `app/ops/`, `app/registry/`, `app/runtime/`, `app/discovery/`, `app/fetcher/`, `state-sync/index.js`.
- `frontend/jobs/`: entry, `runtime.js`, `render.js`, `services.js`, `actions.js`, `data-source.js`, `state.js`, `domain/` (`query.js`, `feed.js`, `view.js`), `app/` (feed, filters, cache, pipeline, sources, countries, parsing-utils, saved-views, desktop-update-*), `app/runtime/` (18 modules).
- `frontend/saved/`: entry, `render.js`, `services.js`, `actions.js`, `zip-utils.js`, `app/` (`notes`, `attachments`, `activity`, `tracking-ui`, `admin-bridge-state`, `view-state`, `view-model`, `data-source`), `app/runtime/` (15 modules).
- `frontend/shared/`: `api-client.js`, `state-hub.js`, `app-version.js`, `app-boot.js`, perf marks/counters, format/text utils, auth helpers, `live-task`, `task-progress`, `task-run-view-model`, `types.js`, lifecycle badges, `last-jobs-url`, `admin-bridge-button`, `ui/`, `components/`, `data/`, `config/`, `local-data/` (+ `desktop/`).
- `frontend/local-data/`: browser IndexedDB adapter slices (`indexeddb-adapter`, `saved-jobs`, `profile-name-dialog`, `backup-service`, `services`, `storage-gateway`, `tracking`, `job-utils`, `auth`, `activity`, `admin-overview`, `profile-session`, `phase`, `constants`, `runtime-contract`).

### `styles/` (5 files, 12,282 lines)

`admin.css` (5,656), `components.css` (2,614), `saved.css` (2,437), `jobs.css` (1,269), `base.css` (306).

### `scripts/` remaining (58 files under 400)

Build/packaging (6), frontend/config builds (4), release/version (6), pre-commit/gates (5), security/quality audits (5), performance (22), UI/container probes (5), source-policy/discovery/backup/tooling (8), contributor tools (2: `ai_env_check.py` 559, `toolbelt_check.py` 636), and `scripts/archive/` (3 documented retired scripts, kept out of active routing).

### `tools/` remaining (127 files total)

- **`tools/repo_health/` (45 files, 18,780 lines)**: guardrails and analyzers — `repo_guardrails.py`, `workflow_policy.py`, `release_docs_policy.py`, `suite_contract_policy.py`, `bridge_route_inventory.py`, `rule_list_policy.py`, `frontend_structure_guardrails.mjs`, `timing_assertion_policy.py`, `source_registry_duplicate_url_policy.py`, `dead_branch_policy.py`, `container_version_policy.py`, `policy_wiring_policy.py`, `duplicate_body_policy.py`, `workflow_syntax_policy.py`, `eol_contract_policy.py`, `task_run_owner_policy.py`, `release_artifacts_policy.py`, `loc_budget.py`, `generate_system_map.py`, `inventory_common.py`, `suppression_inventory.py`, `source_registry_preflight.py`, `bridge_api_field_inventory.py`, `desktop_updater_root_dependency_inventory.py`, `update_manager_*_inventory.py`, `desktop_update_*_inventory.py`, `bin/` analyzers, profiles and baselines.
- **Coverage/delivery tools (~20 files)**: `coverage_drain.py` 1,203, `coverage_verify.py` 854, `coverage_audit.py` 762, `coverage_source_refresh.py` 821, `coverage_register.py` 716, `coverage_registry_apply.py` 599, `coverage_probe.py` 699, `coverage_board_identity.py` 587, `coverage_retire.py` 484, `coverage_scoreboard.py` 315, `coverage_listing_discovery.py` 232, `coverage_classifier_candidates.py` 200, `coverage_freshness_replay.py` 146, `coverage_render_probe.py` 122, `coverage_registration_rule.py` 122, `coverage_boards.py` 232, `registry_cleanup_plan.py` 1,004, `provider_revalidation_smoke.py` 878, `source_bundle_reconcile.py` 240, `source_registry_tombstone_clear.py` 230, `fetch_failure_delta.py` 120, `park_static_failures.py` 413, `phase1_route_truth_check.py` 383, `out_retention.py` 509, `out_citations.py` 281, `container_registry_slice.py` 719, `container_registry_routes.py` 162. Deleted: `coverage_refresh_curated.py`, `coverage_static_sweep.py`, `source_registry_sheet_cleanup.py`.
- **`tools/measurements/` (~50 files)**: corpus harness, pipeline profiles (now without `release_data_quality_report.py`), discovery, sources, desktop, probes.
- **Other tools**: `verify_release.py` 769, `release_publish_plan.py` 141, `release/promote_container.py` 124, `check_checkpoint_tags.py` 458, `check_release_version.py` 110, `pin_recovery_version.py` 75, `resolve_release_assets.py` 81, `dev_site_server.py` 72, `smoke_test_appimage.sh` 214, `storage/proof_backup_delete_restart.py` 522, `mcp/` helpers, `security/` allowlists. Deleted: `tools/storage/reclaim_runtime_db.py`, `tools/source_registry_sheet_cleanup.py`.

---

## 8. Tests Layout

**Final at `d93983f7`:** **1,738 files**, **380,899 source lines** (LOC budget; all-file `wc -l`: 382,284 at `b8ba6640`): 1,306 Python, 350 JS/MJS, 82 others/fixtures. Static shape (unchanged by `d93983f7`): **9,202** Python `def test*` functions, **18** `Test*` classes, **1,778** JS `test()`/`it()` calls. Focused tests and gates ran for the removal work and the back-import fix (see §0); the full suite was not run.

The layout below is the `81a4e959` baseline:

Total: **1,722 files, 380,638 lines** (1,301 Python, 350 JS/MJS, 71 others/fixtures). Was 1,726 / 379,642. 7 new test files, 11 deleted, 95 modified.

| Area | Files | Lines |
|---|---:|---:|
| `tests/` root files | 568 | 122,735 |
| `tests/frontend/unit/` | 328 | 64,307 |
| `tests/bridge/` | 208 | 57,789 |
| `tests/source_discovery/` | 115 | 31,202 |
| `tests/jobs_static/` | 81 | 22,670 |
| `tests/tools/` | 80 | 19,029 |
| `tests/admin/` | 58 | 15,323 |
| `tests/storage/` | 39 | 7,499 |
| `tests/jobs/` (root 34 + adapters 20) | 54 | 11,211 |
| `tests/packaged_desktop/` | 26 | 7,068 |
| `tests/desktop_app/` | 31 | 6,636 |
| `tests/frontend/` (root) | 19 | 5,434 |
| `tests/helpers/` | 40 | 5,312 |
| `tests/fixtures/` (+ subdirs) | 70 | 3,738 |
| `tests/frontend/helpers/` | 2 | 481 |
| `tests/frontend/fixtures/` | 1 | 2 |
| `tests/shared/` | 2 | 202 |

Static test shape (no test suite was run, per instructions): 9,181 Python `def test*` functions (was 9,158; parametrization expands at run time); 18 `Test*` classes; 1,778 JS `test()`/`it()` calls. Skip markers: 31 marker lines in 23 files; 7 test functions decorated skip; 2 module-level skip files. Slow markers: 22 files use slow markers (30 marker sites); 140 test functions are slow-marked (129 in 17 module-level slow files + 11 per-test decorators). Actually run-time skipped and slow results were not measured.

---

## 9. Files Worth Watching or Cutting Next

Final at `d93983f7`:
- All seven thin re-export modules are gone; no source import of a removed module remains. The last static facade back-import was removed in `d93983f7`: `src/jobs/adapters/static_listing_rows.py` imports `extract_rendered_card_jobs` directly from `src/jobs/adapters/plugins/static/_rendered_cards.py`; no static facade back-import remains.
- No architecture split of the largest classes/functions landed. Large files remain: `baluffo_store.py` 3,114 lines, `job_availability_service.py` 3,238, `task_launch_jobs_feed.py` 2,090, `job_runtime.py` 1,812, `pipeline_finalize.py` 1,533. Splits remain blocked where test-patch seams and re-exports live.
- **Remaining compatibility cut list: L1, L5, Gate C, D1, D2, E.** L2 (schema-v1 availability identity quarantine) was removed on 2026-12-29; old or unknown schema files are ignored on read and left untouched. L1 is kept because old queue names still exist (`LEGACY_BROWSER_FALLBACK_QUEUE_FILENAME`). L5 (`BALUFFO_AVAILABILITY_DIRECT_ENFORCE`) stays as a safety exception until shadow mode is retired. Gate C (pre-cutover `sourceRegistry=json`) stays until an installed-machine audit shows no old JSON-authority store. D1 (jobsFeed rollback) stays as a safety exception. D2 (`jobs-unified.json` handoff) stays until the three contract conditions are met. E (residual `admin-task-state.json` binding/cleanup/tolerance) stays while old installs may hold the file.
- Exact helper duplication was closed in `cd3aa6f6`: remeasured HEAD before the cut was 20 groups / 450 lines / 237 removable; 19 groups were removed. One group / 35 lines / 29 removable remains: the 3-copy int clamp (`safe_int` = `_clamped_int` = `coerce_int`), kept because signatures, defaults and keyword contract differ. See `_out/codebase-complexity-2026-12-27.md` §3.5 and §6.1.
- Watch the startup refusal marker (`.source-registry-write-refused`) and the refusal release path; startup stops on a failed/refused registry move (`src/bridge/admin_task_runtime.py:363`, `src/source_registry_write_lock.py:81`). That is intended safety behavior, but it is a new operational state on installed machines.
- The frozen `admin-task-state.json` artifact is still bound, read/pruned in lifecycle cleanup and cleared on reset (`src/admin_bridge.py:187`, `src/bridge/lifecycle_cleanup.py:910,936,982,1057,1077`), although the legacy importer is deleted. Treat it as a gated compatibility surface (E) before removal.

---

## 10. Measurement Notes

**Final update (2026-12-28, `d93983f7`).** The four pushed commits (`e967da17`, `e2b8d75c`, `c978b652`, `0055df30`), the seven-module removal (`b8ba6640`), the report recording commit (`98ecd675`) and the last static facade back-import fix (`d93983f7`) are on `main`. Final line counts come from `python tools/repo_health/loc_budget.py --report` on `d93983f7`; file and static test counts come from `git ls-files`, `wc -l`, AST and regex checks on `b8ba6640` (file counts and static test shape are unchanged by `d93983f7`). The removal push and the back-import fix push each passed the full pre-push gate, and focused Python tests passed as recorded in §0.3. No full suite, UI/browser check, or live host/installed-machine check was run. This report commit changes only the two report files; the three pre-existing working-tree changes (`M tests/frontend/unit/action-center-render.test.mjs`, `M tests/frontend/unit/action-center-storage-diagnostics.test.mjs`, `?? tools/coverage_pool_audit.py`) were left untouched. The baseline notes below describe the `81a4e959` read-only audit.

- Measured with `git ls-files` plus `wc -l` on the working tree at `main` `81a4e959`. No tracked file was edited, staged, or committed. Only ignored files under `_out/` were written; measurement scripts were deleted after the run.
- `src/` total includes the two tracked data JSON files; source-only total is about 264.3k lines.
- Excluded: generated/vendored/ignored folders (`node_modules`, `.venv`, `dist`, `.container-frontend`, `data`, `_out`, caches), docs line counts, and the untracked `tools/coverage_pool_audit.py`.
- At task start, two modified frontend tests (`tests/frontend/unit/action-center-render.test.mjs`, `tests/frontend/unit/action-center-storage-diagnostics.test.mjs`) and untracked `tools/coverage_pool_audit.py` were ignored and not read. During report writing, five more tracked files showed uncommitted edits from outside this task (`git diff --stat`: +290/-29; `src/bridge/data_quality_service.py`, `src/bridge/job_availability_service.py`, `src/bridge/task_launch_jobs_feed.py`, `tests/bridge/test_job_availability_sweep.py`, `tests/bridge/test_job_availability_sweep_flow_store_shapes.py`; mtimes 15:26-15:31). They were left untouched and are excluded from the committed-`81a4e959` numbers. The Umbrel host, live container and other installed machines were not checked.
- Hotspot counts, duplicate counts, C901 results, vulture results, static test counts and legacy checks are detailed with methods in `_out/codebase-complexity-2026-12-27.md`.

**Closeout update (2026-12-28, `cd3aa6f6`, `c224267b`, `a4565b73`).** Duplicate helpers were remeasured at HEAD before the cut (20 groups / 450 lines / 237 removable), then reduced to 1 group / 35 lines / 29 removable after `cd3aa6f6`; the remaining group is the three-copy int clamp kept for its differing signatures and callable contract. The three stale C901 keys were removed in `c224267b` (each measures complexity 1; baseline 123 -> 120 entries; `python scripts/check_complexity_baseline.py` passes). Of the 18 unreferenced JS exports, 17 were resolved in `a4565b73` and `runAdminActiveFetchBrowserProof` stays exported because `docs/testing.md:836` documents it as an import entry. LOC baselines were ratcheted with the changes (`src` 264187, `tests` 381062). Focused tests, the full non-slow suite and the pre-push gate results are in the push report.

**Closeout update (2026-12-29, `6af52556`, `091cb7e4`, `83153986`).** Dead-code cuts from the 2026-12-28 triage: three unwired manual CLIs removed with their tests (`src/adapter_audit.py` 381 lines, `src/release_repeatability.py` 301, `src/ashby_registry_refresh.py` 425) after moving `CURATED_ASHBY_ROWS` into `data/defaults/source-registry-active.seed.json` (1879 -> 1887 rows, pinned by `tests/source_discovery/test_curated_ashby_seed_rows.py`); the clearly dead symbols (`desktop_app/cli.py`, contract classes, reclaim/gamedevmap helpers, smoke path constants) and seven `source_sync.py` facade wrappers removed; and `whitelist.py` rebuilt from 544 entry lines (526 bare) to 427 deduplicated, individually commented false-positive entries covering the 600 remaining vulture findings. Vulture with the gate whitelist reports 0 findings; `src/` LOC baseline is 263,004. Import cycles were measured with the new tool in §11.

---

## 11. Import Cycles under the Approved Rule (2026-12-29)

**Approved rule (Andrea, 2026-12-29).** `TYPE_CHECKING` imports (`if TYPE_CHECKING:`) do not count as cycle edges. For `from pkg import sub`, when `pkg.sub` is a module the only dependency is on the `pkg.sub` submodule, not also on the parent `pkg` package. Function-local imports still count as edges. Reported separately: cycles that remain when every function-local lazy import is removed (top-level-only cycles).

**Tool.** `python tools/repo_health/import_cycles.py` (`tools/repo_health/import_cycles.py`) measures the approved rule. `--raw` restores the old raw AST graph (TYPE_CHECKING included and parent-package plus submodule edges) for before/after comparison; `--json` emits the SCC lists. Tests: `tests/tools/test_import_cycles.py`.

**Recount.** Scanned 731 importable `src/` modules at HEAD after the dead-code cuts.

| Graph | Cycles (SCCs) | Sizes | Top-level-only |
|---|---:|---|---:|
| Raw baseline at triage `74f5b66c` (2026-12-28) | 14 | 48, 27, 26, 17, 5, 5, 5, 3, 2, 2, 2, 2, 2, 2 | not measured |
| Raw at HEAD (`--raw`) | 14 | 48, 27, 25, 17, 5, 5, 5, 3, 2, 2, 2, 2, 2, 2 | n/a |
| Approved rule (default) | 17 | 18, 17, 15, 6, 5, 5, 5, 3, 2, 2, 2, 2, 2, 2, 2, 2, 2 | 0 |

**What changed.**
- The raw 14 do not disappear; excluding TYPE_CHECKING and parent-package edges splits the three largest raw SCCs into smaller cycles instead of forming one cycle per raw SCC.
  - raw 48 (`source_discovery`) -> approved 15 (`browser_recovery`/`probe`/`web_search` family) + 6 (`gamedevmap*` family); the remaining 27 modules become acyclic.
  - raw 27 (`jobs/adapters`) -> four 2-cycles (`social.register`/`social`, `static_listing_flow`/`static_listing_plugin`, `static_listing_pagination`/`static_runtime_support`, `_feed_postings`/`_runner`); the remaining 19 modules become acyclic.
  - raw 25 (`bridge` + `source_registry`) -> 18 (`registry_conflicts*` + `registry_tombstones` + `source_registry`, `source_registry_authority_apply`, `source_registry_read_view`) + 2 (`storage_health`/`storage_rebuild`); 5 modules become acyclic. Raw cycle 3 is 25 at HEAD, not the triage baseline's 26, because `cd3aa6f6` removed `registry_conflicts_row_path.py`'s import of `registry_conflicts_row_core` (it now imports `source_registry_policy`).
  - raw 17 (`desktop_app`) stays 17; raw 5, 5, 5, 3 stay unchanged; six raw 2-cycles stay; two new 2-cycles appear from the splits above.
- **No top-level-only cycles remain** (0). Every approved-rule cycle contains at least one function-local lazy import; many are deliberate to avoid a startup/runtime cycle or to keep startup import cost down. There is no cycle that must be broken immediately.

**Real remaining cycles under the approved rule (17):**

| # | Size | Modules |
|---:|---:|---|
| 1 | 18 | `src.bridge.registry_conflicts`, `src.bridge.registry_conflicts_automation`, `src.bridge.registry_conflicts_automation_eligibility`, `src.bridge.registry_conflicts_automation_provider`, `src.bridge.registry_conflicts_automation_static`, `src.bridge.registry_conflicts_automation_triage`, `src.bridge.registry_conflicts_demotions`, `src.bridge.registry_conflicts_row`, `src.bridge.registry_conflicts_row_adjudication`, `src.bridge.registry_conflicts_row_audit`, `src.bridge.registry_conflicts_row_core`, `src.bridge.registry_conflicts_row_identity`, `src.bridge.registry_conflicts_row_source_state`, `src.bridge.registry_conflicts_summary`, `src.bridge.registry_tombstones`, `src.source_registry`, `src.source_registry_authority_apply`, `src.source_registry_read_view` |
| 2 | 17 | `src.ship.desktop_app`, `src.ship.desktop_app._compat`, `src.ship.desktop_app._linux`, `src.ship.desktop_app._windows`, `src.ship.desktop_app.browser`, `src.ship.desktop_app.config`, `src.ship.desktop_app.launcher`, `src.ship.desktop_app.launcher_diagnostics`, `src.ship.desktop_app.launcher_flow`, `src.ship.desktop_app.launcher_recovery`, `src.ship.desktop_app.process`, `src.ship.desktop_app.session`, `src.ship.desktop_app.startup`, `src.ship.desktop_app.startup_ready`, `src.ship.desktop_app.startup_watchdog`, `src.ship.desktop_update_shared`, `src.ship.desktop_update_state` |
| 3 | 15 | `src.source_discovery.browser_recovery`, `src.source_discovery.directory_page_recovery`, `src.source_discovery.page_analysis`, `src.source_discovery.page_outcomes`, `src.source_discovery.probe`, `src.source_discovery.probe_runtime`, `src.source_discovery.static_candidates`, `src.source_discovery.web_browser_recovery`, `src.source_discovery.web_page_job_stage`, `src.source_discovery.web_page_outcomes`, `src.source_discovery.web_search`, `src.source_discovery.web_search_audit_signature`, `src.source_discovery.web_search_candidates`, `src.source_discovery.web_search_config`, `src.source_discovery.web_search_scan` |
| 4 | 6 | `src.source_discovery.gamedevmap`, `src.source_discovery.gamedevmap_active_batch_plumbing`, `src.source_discovery.gamedevmap_active_dry_run`, `src.source_discovery.gamedevmap_artifact_store`, `src.source_discovery.gamedevmap_recovery_comparison`, `src.source_discovery.gamedevmap_recovery_queue` |
| 5 | 5 | `src.jobs.finalize_availability`, `src.jobs.finalize_failure_report`, `src.jobs.finalize_output`, `src.jobs.finalize_reports`, `src.jobs.pipeline_finalize` |
| 6 | 5 | `src.source_sync_snapshot`, `src.source_sync_snapshot_push`, `src.source_sync_snapshot_push_retry`, `src.source_sync_snapshot_remote`, `src.source_sync_snapshot_shard_metadata` |
| 7 | 5 | `src.storage.baluffo_store`, `src.storage.current_feed_rebuild`, `src.storage.job_runtime`, `src.storage.runtime_retention`, `src.storage.source_runtime` |
| 8 | 3 | `src.source_registry_io_journal`, `src.source_registry_io_load`, `src.source_registry_io_paths` |
| 9 | 2 | `src.bridge.storage_health`, `src.bridge.storage_rebuild` |
| 10 | 2 | `src.bridge.task_launch_api`, `src.bridge.task_launch_api_bootstrap` |
| 11 | 2 | `src.jobs.adapters.plugins.social.register`, `src.jobs.adapters.social` |
| 12 | 2 | `src.jobs.adapters.plugins.static._feed_postings`, `src.jobs.adapters.plugins.static._runner` |
| 13 | 2 | `src.jobs.adapters.static_listing_flow`, `src.jobs.adapters.static_listing_plugin` |
| 14 | 2 | `src.jobs.adapters.static_listing_pagination`, `src.jobs.adapters.static_runtime_support` |
| 15 | 2 | `src.jobs.common.contracts_fetch_report`, `src.jobs.common.contracts_source_health` |
| 16 | 2 | `src.ship.desktop_updater_install`, `src.ship.desktop_updater_install_appimage` |
| 17 | 2 | `src.source_registry_canonicalize`, `src.source_registry_state` |
