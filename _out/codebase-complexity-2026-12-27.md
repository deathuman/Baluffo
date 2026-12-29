# Baluffo Codebase Complexity, Duplication, Legacy and Test Shape (2026-12-27)

Final state: local `main` at `d93983f7` (2026-12-28), after the gate decisions, implementations, report recording and last static facade back-import fix summarised in §0. The detailed measurements in §1-§3 and the baseline table in §4 describe the `81a4e959` snapshot (release 0.3.114; tag `v0.3.114`) unless marked "Final (2026-12-28)"; §0 records the final outcome, final counts and what is still open.
Baseline: `_out/codebase-complexity-2026-12-25.md` (snapshot `8d3df910`, 2026-12-25), `_out/codebase-architecture-2026-12-25.md` (`8e8d302e`), `_out/codebase-complexity-verification-2026-12-25.md`.
Where useful, the old snapshot was extracted read-only to a temp folder and re-measured with the same script, so old-versus-new numbers are apples to apples.
The working tree had three pre-existing changes that were ignored: `M tests/frontend/unit/action-center-render.test.mjs`, `M tests/frontend/unit/action-center-storage-diagnostics.test.mjs`, `?? tools/coverage_pool_audit.py`. During report writing, five more files changed on disk outside this task (mtimes 15:26-15:31; `src/bridge/data_quality_service.py`, `src/bridge/job_availability_service.py`, `src/bridge/task_launch_jobs_feed.py`, `tests/bridge/test_job_availability_sweep.py`, `tests/bridge/test_job_availability_sweep_flow_store_shapes.py`, +290/-29 according to `git diff --stat`). Those files were not edited, staged, or reverted by this task; all numbers below describe the committed `81a4e959` state measured before those edits.
No test suite was run, no UI was viewed, and the Umbrel host or other installed machines were not checked.

---

## 0. Final Outcome at `d93983f7` (2026-12-28)

Local `main` is at `d93983f7` (`Import rendered-card helper directly in static listing rows`), after the six requested pushed commits below: four gate/removal commits, the report recording commit and the last static facade back-import fix. Ten earlier commits between the `81a4e959` baseline and `e967da17` (`62617512` through `dcd220b9`) added product/data-quality changes and two shared-helper cleanups (`80215fb0`, `dcd220b9`); final counts include them.

### 0.1 Six pushed commits

| Commit | What it changed |
|---|---|
| `e967da17` | **Use shared leftover-runs estimate in pending reprobe and reporting.** Replaced local leftover-runs math in `src/jobs/pipeline_source_results.py`, `src/source_discovery/pending_reprobe.py` and `src/source_discovery/reporting_progress.py` with `estimated_runs_to_clear` from `src/shared/fetch_report_progress.py`; ratcheted the LOC baseline. 4 files, +7/-20. |
| `e2b8d75c` | **Remove legacy generation row counting from storage cleanup (L3).** Dropped legacy generation row-count helpers and the deadline count path from `src/storage/baluffo_store.py` and `src/storage/job_runtime.py`; cleanup preview now uses cached generation stats or sample lower bounds, and metadata reports unknown row counts when stats are missing. Updated `docs/storage-contract.md`, storage tests and LOC baseline. 6 files, +34/-250. |
| `c978b652` | **Remove legacy frontend compatibility branches (L4).** Removed six legacy branches: bootstrap marker handling, summary-only fetcher and discovery progress derivation (`admin/domain/progress.js`), runId-less run dedupe (`admin/domain/runs.js`), legacy seen-row pk rebuild (`jobs/app/cache.js`), legacy hold-time fallback (`admin/app/action-center.js`), and the deprecated desktop version hydrate alias (`shared/app-version.js`). **Kept** the `execCommand` clipboard fallback in `frontend/admin/app/action-center.js:860-885` for plain-HTTP browser access. Updated frontend tests, `knip.jsonc` and LOC baseline. 16 files, +99/-237. |
| `0055df30` | **Record compatibility gate decisions in complexity report.** Added the 2026-12-28 keep/remove decisions to the gate table and recommendations in this report. 1 file, +374. |
| `98ecd675` | **Record final compatibility and thin-module outcomes in reports.** Added the final outcome sections, gate decisions, final counts and remaining cut lists to `_out/codebase-architecture-2026-12-27.md` and this report. 2 files, +561/-12. |
| `d93983f7` | **Import rendered-card helper directly in static listing rows.** Removed the last static facade back-import in `src/jobs/adapters/static_listing_rows.py`: `_append_rendered_card_rows` now calls top-level `extract_rendered_card_jobs`, imported from `src.jobs.adapters.plugins.static._rendered_cards`; the `from src.jobs.adapters import static_listing as _sl` back-import is gone. Retargeted the patch points in five static test files and updated the LOC baseline. 7 files, +23/-18. |

### 0.2 Gate decisions and what was done

| Item | Final outcome |
|---|---|
| **L3** | **Removed** in `e2b8d75c`: legacy generation counts and deadline count path are gone; docs, tests and LOC baseline updated. |
| **L4** | **Removed** in `c978b652`: all six legacy frontend branches listed above. Exception kept on purpose: `execCommand` clipboard fallback in `frontend/admin/app/action-center.js:860-885` for non-secure plain-HTTP LAN access (`192.168.50.61:8877`). |
| **L1** | **Kept** because old queue names still exist. `LEGACY_BROWSER_FALLBACK_QUEUE_FILENAME` remains in `src/jobs/common/browser_fallback_queue_diagnostics.py:21` and `src/bridge/routes/get_ops_diagnostics.py:22,200`, with tests. |
| **Seven thin re-export modules** | **Removed** in `b8ba6640`: `source_row_urls.py`, `source_registry_probe_endpoint.py`, `registry_conflict_adjudication.py`, `pipeline_stage_source_execution.py`, `desktop_update_constants.py`, `state_lifecycle.py`, `reporting_dedup_evidence.py` (386 lines total). Definitions moved to real owners: `urls_from_row` and `with_probe_endpoint` -> `source_registry_identity.py`; `start_registry_conflict_adjudication` and job state -> `registry_conflict_adjudication_run.py`; `SourceExecutionStageConfig` -> `pipeline_source_loop.py`; desktop update constants -> `desktop_update_manifest.py`; `state_lifecycle` callers/tests -> `state_lifecycle_*` leaves; `reporting_dedup_evidence` callers/tests -> `dedup_evidence_bundle_report.py` and `dedup_evidence_audit_gate_payload.py`. Callers and tests import the real modules; no aliases were kept; no source import of a removed module remains. Guardrails, `ruff.toml`, bundle lists, docs and LOC baseline updated. 119 files, +515/-690. |
| **Last static facade back-import** | **Removed** in `d93983f7`: `src/jobs/adapters/static_listing_rows.py` imports `extract_rendered_card_jobs` directly from `src.jobs.adapters.plugins.static._rendered_cards`; no `static_listing` back-import remains. Five test files re-point their patch targets. |
| **L5, Gate C, D1, D2, E** | **Not removed; they remain on the cut list** with the gate statuses in §3.7 and §6.1. L2 was removed on 2026-12-29. |

### 0.3 Final counts and test counts at `d93983f7`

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

- **Final `src/` line count: 264,420; final `tests/` line count: 380,899; final tree line count: 799,654** (LOC budget source lines at `d93983f7`). `src/` has 760 tracked files (736 Python); all-file `wc -l` at `b8ba6640` is 270,960 (one source line removed in `d93983f7`). `tests/` has 1,738 tracked files (1,306 Python, 350 JS/MJS, 82 others/fixtures); all-file `wc -l` at `b8ba6640` is 382,284.
- Static test shape at `b8ba6640` (unchanged by `d93983f7`): **9,202** Python `def test*` functions (baseline 9,181), **18** `Test*` classes, **1,778** JS `test()`/`it()` calls. Parametrization increases collected tests at run time; these are static counts.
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
| L5, Gate C, D1, D2, E | **Remain** on the cut list (see §6.1). |
| Last static facade back-import | **Fixed:** removed in `d93983f7`; `src/jobs/adapters/static_listing_rows.py` imports `extract_rendered_card_jobs` directly from `src.jobs.adapters.plugins.static._rendered_cards` and no longer imports `static_listing as _sl`. Five test patch points retargeted. |
| Largest classes/functions unsplit; large files remain | **Remains:** no architecture split; final files include `baluffo_store.py` 3,114, `job_availability_service.py` 3,238, `task_launch_jobs_feed.py` 2,090. |
| Exact helper duplicates beyond fixed pairs | **Fixed in `cd3aa6f6`:** remeasured HEAD before the cut was 20 groups / 450 lines / 237 removable (the `81a4e959` baseline was 24 / 530 / 277; the report's 18 / 389 / 195 excluded the 3-copy int clamp and `_registrable_host`). Removed 19 groups; 1 group / 35 lines / 29 removable remains: the 3-copy int clamp (`safe_int` = `_clamped_int` = `coerce_int`), kept because signatures/defaults/keyword contract differ and `safe_int` is an injected callable. |
| Import graph/cycles, lazy export tables, C901 baseline cleanup, vulture 60 candidates, 18 unreferenced JS exports, env-name audit | **Partly fixed (`c224267b`, `a4565b73`):** 3 stale C901 keys were removed (each measures complexity 1; baseline 123 -> 120 entries); 18 unreferenced JS exports were verified, 17 resolved (16 export keywords removed; `stubPrompt` symbol removed), 1 kept (`runAdminActiveFetchBrowserProof` documented at `docs/testing.md:836`). Import graph, lazy tables, vulture 60 and env-name audit remain baseline findings. |
| Local DB authority check only; no host/installed-machine audit | **Remains:** host/Umbrel/installed machines still unchecked. |

**Remaining cut list after `d93983f7` (L2 removed on 2026-12-29): L1, L5, Gate C, D1, D2, E**, plus the still-open findings in §6.1.

---

## 1. Headline Findings (baseline at `81a4e959`; final status in §0)

1. **The refactor removed a lot of code and left the large units intact.** The refactor window (`8d3df910..1c86b439`) deleted 10 `src/` modules (5,359 lines), 5 tools (802 lines), and 11 test files. `src/` went from 773 files / 274,095 lines to 763 files / 270,188 lines (-3,907). But the biggest units were not split: `BaluffoStore` class 2,826 lines (unchanged), `JobAvailabilityService` class 2,798 (was 2,785), and `finalize_pipeline_run` 649 lines (was 639; still #1 function).
2. **Exact helper duplication is closed except one contract-different group.** At the `81a4e959` baseline `src/` Python exact duplicate groups were 26 -> 24, lines across copies 607 -> 530, one-copy removable 316 -> 277 (rule confirmed on the old snapshot). Remeasured at HEAD before the closeout cut: 20 groups / 450 / 237; after `cd3aa6f6`: **1 group / 35 / 29**, the 3-copy int clamp (`safe_int` = `_clamped_int` = `coerce_int`) kept because signatures, defaults and keyword contract differ and `safe_int` is an injected callable. The Admin storage renderer dedup landed: `storage-tables.js` 870 -> 822, `storage-diagnostic.js` 523 -> 476, plus `frontend/admin/render/storage-format.js` (59) = -36 lines across the pair.
3. **Complexity gate held; stale keys removed.** At `81a4e959` Ruff C901 (threshold >10) reported 79 functions (>10, was 78). The 123-entry baseline had 3 stale keys, which `c224267b` removed; baseline is now **120 entries**, 0 functions above baseline, and each removed function measures complexity 1 with `max-complexity=0` (`register.py::_run_x`, `_rendered_cards.py::_pick_title`, `availability_identity.py::prepare_availability_identities`). Other baseline metrics remain as recorded below.
4. **The import graph improved in two places.** Cycles 16 -> 15 (one 5-cycle and one 2-cycle removed; largest cycles 48/27/26). Zero-fan-in files: 75 now (78 in the earlier report; 77/12,918 on the old snapshot with the same script), 75/12,695 now. Six of seven `static_listing` facade back-imports were gone at this snapshot; the last one was removed later in `d93983f7`. Lazy bridge export tables remain unchanged.
5. **The refactor added little new complexity, but it added new registry safety code.** Only 3 new functions are 40 lines or more (largest 79, 68, 51), versus 30 removed functions of 40+ lines. New registry code grew: `source_registry_write_lock.py` 120 -> 195, `source_registry_authority_apply.py` 853 -> 927, `source_registry_io_paths.py` 412 -> 468. Startup now halts and writes a persisted refusal marker (`.source-registry-write-refused`) when the JSON-to-SQLite move fails or is refused.
6. **Legacy and compatibility surfaces are mostly still there, and most need a gate answer.** Cut C narrowed: registry rollback is refused in code and corrected in `docs/storage-contract.md`, but pre-cutover `sourceRegistry=json` support remains (19 `src` files mention `authority_mode`), and other surfaces still roll back (`docs/storage-contract.md:603`). Cut D (jobsFeed rollback, `jobs-unified.json`) is unchanged. Cut E lost the legacy task importer but keeps the frozen `admin-task-state.json` binding, cleanup and `ok`/`error` tolerance. L1 lost `LEGACY_EVIDENCE_TYPE_MAP` but keeps the legacy browser-fallback-queue filename. L2-L5 were unchanged at that snapshot; L2 was later removed on 2026-12-29. Seven of eight thin re-export modules remain (386 lines).
7. **Test counts grew slightly; shape is static only.** 1,301 Python test files (was 1,305), 9,181 Python `test_*` functions (was 9,158), 350 JS/MJS test files, 1,778 JS `test()`/`it()` calls. 31 skip-marker lines in 23 files; 30 slow-marker sites in 22 files. No passed/skipped/duration numbers exist because no suite was run.

---

## 2. What Changed Since 2026-12-25

| Range | Commits | Files | +Lines | -Lines |
|---|---:|---:|---:|---:|
| `8d3df910..HEAD` (2026-12-25 report -> now) | 61 | 241 | +8,897 | -12,686 |
| `8d3df910..1c86b439` (refactor and fixes) | 50 | 208 | +6,353 | -12,494 |
| `1c86b439..HEAD` (pagination/leftover + release) | 11 | 56 | +2,607 | -255 |
| `8e8d302e..8d3df910` (architecture report -> complexity report) | - | 5 | +98 | -9 |

Commits after `1c86b439` (11): pagination counters and honest tail/leftover reporting for provider, static and discovery fetch paths (`63249bf3` ... `01be376d`), same-site HTTPS-to-HTTP static redirects (`81a4e959`), availability sweep skip while finalize is pending (`52ee434d`), desktop update docstring (`44b87c1c`), 0.3.114 release and state closeout (`58dbe68b`, `66891ac7`).

**Deleted files in `8d3df910..HEAD`**
- `src/` 10 files, 5,359 lines: `source_registry_seed_sync.py` 1,587; `source_registry_sheet_cleanup.py` 1,230; `source_registry_pending_auto_reprobe.py` 1,036; `source_registry_sheet_cleanup_automatic.py` 474; `task_lifecycle_legacy.py` 307; `desktop_update.py` 232; `source_registry_sheet_cleanup_repoint.py` 208; `task_history.py` 133; `admin_task_history.py` 112; `source_registry_data_fixes_sync.py` 40. All under `src/bridge/` except `src/ship/desktop_update.py`. No remaining references in `src/`, `tests/`, `scripts/`, `tools/` (text grep empty); `desktop_update` appears only in archive docs and facade-inventory test fixtures/guards.
- `tools/` 5 files, 802 lines: `storage/reclaim_runtime_db.py` 292; `coverage_refresh_curated.py` 178; `coverage_static_sweep.py` 147; `measurements/pipeline/release_data_quality_report.py` 114; `source_registry_sheet_cleanup.py` 71.
- `tests/` 11 files. **Added**: `frontend/admin/render/storage-format.js` (59), `.state/STATE-release-0.3.114.md`, and 7 tests: `tests/bridge/test_finalize_alias_lifecycle.py`, `test_finalize_pending_sweep_cleanup.py`, `test_registry_read_snapshot.py`, `test_verification_overdue_publish_integrity.py`, `tests/jobs_static/test_scrapy_static_envelope_errors.py`, `tests/test_jobs_fetcher_pipeline_provider_family_reporting.py`, `tests/test_provider_board_family_details.py`.
- No new `src/` file was added in this range.

**Verified refactor changes relevant to this report**
- Startup is the only owner of the JSON-to-SQLite move (`src/bridge/admin_task_runtime.py:426,602`) and fails closed with a write-refusal marker (`admin_task_runtime.py:350-386`; `source_registry_write_lock.py:25,81-89,113-116`).
- Pinned-generation registry snapshot read (`source_registry_authority_apply.py:224`); discovery prepares from authority (`orchestrator_generation.py:350`); manual source-check tombstones go through the registry service (`admin_registry_api.py:448`).
- Registry rollback to JSON after SQLite is refused (`admin_task_lifecycle.py:117-122`, `sync_service.py:274-279`, `source_registry_publish.py:530`) and the contract now says so (`docs/storage-contract.md:52,603,615`).
- `whitelist.py`: +10 / -5 lines. Added entries: `entry_type`, `OPS_HISTORY_PATH`, `ACTIVE_SEED_PATH`, `PENDING_SEED_PATH`, `clear_source_registry_write_refusal`, `_fetch_json_feed_payload`. Removed: `reconcile_lifecycle_from_legacy`, `migrate_legacy_task_state_to_lifecycle`, `find_repoint_duplicate`.
- `docs/architecture-ai-map.md` updated in `408e6dc0`, `49710782`, `1c86b439`; `docs/DATA_CONTRACT.md` seed-sync section removed.

---

## 3. Measurements Now

### 3.1 File and function sizes (`src/` Python, AST)

Method: parse `src/**/*.py`, count every `FunctionDef`/`AsyncFunctionDef` (including methods and nested functions). Function span = `end_lineno - lineno + 1` (includes decorators only if AST lineno covers them; same script as 2026-12-25). Old values were reproduced exactly on the extracted `8d3df910` snapshot.

| Metric | 2026-12-25 (`8d3df910`) | 2026-12-27 (`81a4e959`) | Change |
|---|---:|---:|---:|
| `src/` Python files | 749 | 739 | -10 |
| Functions (all) | 10,267 | 10,120 | -147 |
| Median function lines | 12 | 12 | 0 |
| Functions >=100 lines | 187 (31,133 lines) | 190 (31,489 lines) | +3 / +356 |
| Functions >=200 lines | 40 (11,595 lines) | 40 (11,620 lines) | 0 / +25 |
| Functions >=400 lines | 6 (3,185 lines) | 6 (3,193 lines) | 0 / +8 |

Other areas (same AST method, current only): tests 14,567 functions; tools 1,725; scripts 894. `src/` data JSON files add 5,873 lines.

**Largest functions (`src/`)**

| Lines | Old | Function | File |
|---:|---:|---|---|
| 649 | 639 | `finalize_pipeline_run` | `src/jobs/pipeline_finalize.py` |
| 630 | 630 | `launch_desktop_app` | `src/ship/desktop_app/launcher_flow.py` |
| 534 | 534 | `build_dedup_evidence` | `src/jobs/dedup_evidence_bundle_report.py` |
| 527 | 525 | `prepare_pipeline_run` | `src/jobs/pipeline_run_setup.py` |
| 441 | 441 | `summarize_startup_metrics` | `src/ship/startup_profile.py` |
| 412 | 416 | `_dispatch_post` | `src/bridge/routes/post_routes_admin.py` |
| 377 | 377 | `run_packaged_smoke` | `src/ship/packaged_smoke/orchestrator.py` |
| 355 | 352 | `finalize_run` | `src/source_discovery/orchestrator_finalize.py` |
| 314 | 314 | `run_packaged_desktop_lifecycle_rehearsal` | `src/ship/packaged_smoke/rehearsal_browser.py` |
| 313 | 313 | `_fetch_pages_batched_async` | `src/jobs/adapters/http_batch.py` |
| 295 | 295 | `finish_active_audit_batch` | `src/source_discovery/active_audit_batch_runtime.py` |
| 294 | 294 | `watch_browser_session` | `src/bridge/startup_watchdog.py` |
| 292 | 292 | `build_dedup_audit_gate` | `src/jobs/dedup_evidence_audit_gate_payload.py` |
| 272 | 272 | `build_bridge_api` | `src/bridge/bootstrap.py` |
| 269 | 269 | `run_desktop_update_rehearsal` | `src/ship/packaged_smoke/rehearsal_update.py` |
| 257 | 257 | `trigger_discovery_task` | `src/bridge/discovery_service_launch.py` |
| 256 | 256 | `launch_browser_for_url` | `src/bridge/browser.py` |
| 254 | 254 | `rebuild_current_feed_database` | `src/storage/current_feed_rebuild.py` |

**Largest classes (`src/`)**

| Lines | Old | Class | File |
|---:|---:|---|---|
| 2,826 | 2,826 | `BaluffoStore` | `src/storage/baluffo_store.py` |
| 2,798 | 2,785 | `JobAvailabilityService` | `src/bridge/job_availability_service.py` |
| 1,623 | 1,623 | `JobRuntimeStore` | `src/storage/job_runtime.py` |
| 1,605 | 1,571 | `RegistryService` | `src/bridge/registry_service.py` |
| 1,299 | 1,299 | `_PipelineServiceStageMixin` | `src/bridge/pipeline_service_stages.py` |
| 1,188 | 1,188 | `StorageRebuildJob` | `src/bridge/storage_rebuild.py` |
| 1,177 | 1,129 | `StaticFetchRunner` | `src/jobs/adapters/static_listing_runner.py` |
| 1,154 | 1,154 | `DiscoveryServiceRegistryMixin` | `src/bridge/discovery_service_registry.py` |
| 1,013 | 1,013 | `SyncService` | `src/bridge/sync_service.py` |
| 1,011 | 1,011 | `DesktopUpdateService` | `src/ship/desktop_update_service.py` |
| 935 | 935 | `BrowserFallbackPool` | `src/jobs/browser_fallback_pool.py` |
| 812 | 812 | `TaskLaunchApiBootstrapMixin` | `src/bridge/task_launch_api_bootstrap.py` |
| 811 | 811 | `StorageReclaimJob` | `src/bridge/storage_reclaim.py` |
| 695 | 695 | `_PipelineServiceControlMixin` | `src/bridge/pipeline_service_stages.py` |

**New and removed functions (by path+name, old snapshot vs now)**
- New >=40 lines: 3. `_fetch_json_feed_payload_with_meta` 79 (`src/jobs/adapters/plugins/provider_api/json_feed.py:280`), `_build_leftover_summary` 68 (`src/source_discovery/orchestrator_finalize.py:478`), `build_fetch_leftover_summary` 51 (`src/jobs/reporting_summary.py:237`).
- Removed >=40 lines: 30, almost all in the deleted bridge modules (e.g. `run_pending_auto_reprobe` 184, `_run_startup_seed_sync` 88, `_record_activity` 84, `_apply_attempt` 82, `_plan_state` 74, `_merge_legacy_history_entry_locked` 64).

### 3.2 Largest files and churn

Line counts are `wc -l` current vs old snapshot. Churn is `git log --since='90 days ago'` (1,091 commits in the window) counts of commits touching the file.

| Current lines | Old lines | Delta | Churn 90d | File |
|---:|---:|---:|---:|---|
| 3,145 | 3,108 | +37 | 35 | `src/storage/baluffo_store.py` |
| 3,104 | 3,091 | +13 | 19 | `src/bridge/job_availability_service.py` |
| 1,982 | 1,982 | 0 | 22 | `src/bridge/task_launch_jobs_feed.py` |
| 1,976 | 1,976 | 0 | 16 | `src/storage/job_runtime.py` |
| 1,901 | 1,901 | 0 | 30 | `frontend/admin/app/storage-breakdown.js` (byte-unchanged) |
| 1,765 | 1,728 | +37 | 15 | `src/bridge/registry_service.py` |
| 1,580 | 1,457 | +123 | 15 | `src/jobs/adapters/parsers/location.py` |
| 1,535 | 1,475 | +60 | 34 | `src/jobs/pipeline_finalize.py` |
| 1,466 | 1,436 | +30 | - | `src/jobs/adapters/provider_structured_listing.py` |
| 1,450 | 1,525 | -75 | 22 | `src/bridge/routes/post_routes_admin.py` |
| 1,336 | 1,259 | +77 | 23 | `src/jobs/adapters/static_listing_runner.py` |
| 1,333 | 1,224 | +109 | 24 | `src/jobs/pipeline_source_results.py` |
| 1,235 | 1,147 | +88 | 17 | `src/jobs/adapters/plugins/provider_api/json_feed.py` |
| 1,229 | 1,222 | +7 | 23 | `src/jobs/state_source_records.py` |
| 960 | 804 | +156 | 16 | `src/source_discovery/orchestrator_finalize.py` |
| 916 | 819 | +97 | 11 | `src/jobs/adapters/community/__init__.py` |
| 784 | 731 | +53 | - | `src/jobs/reporting_summary.py` |
| 681 | 619 | +62 | - | `src/jobs/adapters/static_listing_traversal.py` |
| 550 | 506 | +44 | - | `src/jobs/adapters/plugins/provider_api/dayforce.py` |
| 230 | 181 | +49 | - | `src/source_discovery/pattern_probe_budget.py` |
| 987 | 1,120 | -133 | 21 | `src/bridge/admin_task_runtime.py` |
| 927 | 853 | +74 | - | `src/source_registry_authority_apply.py` |
| 663 | 651 | +12 | - | `src/source_registry_publish.py` |
| 468 | 412 | +56 | - | `src/source_registry_io_paths.py` |
| 195 | 120 | +75 | - | `src/source_registry_write_lock.py` |
| 175 | 194 | -19 | - | `src/source_registry_io.py` |
| 456 | 475 | -19 | - | `src/source_registry_io_save.py` |
| 501 | 497 | +4 | - | `src/source_registry_io_journal.py` |
| 631 | 631 | 0 | - | `src/source_registry_io_load.py` |
| 223 | 235 | -12 | - | `src/source_registry.py` |
| 617 | 633 | -16 | - | `src/admin_bridge.py` |
| 398 | 398 | 0 | - | `src/jobs_fetcher.py` |
| 280 / 42 / 62 | same | 0 | - | `src/bridge/__init__.py` / `src/source_discovery/__init__.py` / `src/ship/__init__.py` (lazy export tables) |
| 822 | 870 | -48 | - | `frontend/admin/render/storage-tables.js` |
| 476 | 523 | -47 | - | `frontend/admin/render/storage-diagnostic.js` |

Other churn leaders (commit touches): `frontend/admin/app/storage-breakdown.js` 30; `src/jobs/pipeline_finalize.py` 34; `src/jobs/pipeline_source_results.py` 24; `frontend/admin/app/action-center.js` 24; `src/jobs/state_source_records.py` 23; `src/jobs/adapters/static_listing_runner.py` 23; `src/bridge/task_launch_jobs_feed.py` 22; `src/bridge/routes/post_routes_admin.py` 22; `src/bridge/storage_health.py` 21; `src/bridge/admin_task_runtime.py` 21; `src/jobs/adapters/parsers/location.py` 15; `src/source_discovery/orchestrator_finalize.py` 16.

Top churn x current lines: `styles/admin.css` 169,680 (30 x 5,656); `baluffo_store.py` 110,075; `tools/repo_health/workflow_policy.py` 82,056 (39 x 2,104); `tools/repo_health/release_docs_policy.py` 64,995 (35 x 1,857); `src/curated_coverage_boards.json` 64,207 (11 x 5,837); `job_availability_service.py` 58,976; `storage-breakdown.js` 57,030; `tools/repo_health/repo_guardrails.py` 55,020 (35 x 1,572); `pipeline_finalize.py` 52,190. `tools/repo_health/loc_budget.py`/loc baseline was touched 829 times by churn-overlap tracking in the earlier run (not a code file).

### 3.3 Cyclomatic complexity (Ruff C901)

Command: `python -m ruff check src --select C901 --config 'lint.mccabe.max-complexity=1' --output-format json` (Ruff 0.17.6, Windows). Every row with a complexity number is compared; paths normalized to `src/...`. Comparison rule: the earlier baseline key is `file::function`.

- Current functions >10: **79** (old snapshot: 78).
- Closeout (`c224267b`, 2026-12-28): baseline entries **120** after removing 3 stale keys from the 123-entry `81a4e959` baseline: `register.py::_run_x`, `_rendered_cards.py::_pick_title`, `availability_identity.py::prepare_availability_identities`. All three still exist and measure complexity 1 with Ruff C901 `max-complexity=0`; the baseline schema requires entries >10, so they are removed and `python scripts/check_complexity_baseline.py` passes.
- Baseline entries now above their old value: **0**. Baseline entries now lower than recorded: 51 (e.g. `_dispatch_post` 48 -> 47, `dayforce` 12 -> 11). So the baseline still covers every current >10 function.
- New >10 function: `src/bridge/source_check_api.py::trigger_source_check` 11 (baseline already lists it at 11).

Top current C901 values:

| C901 | Function | File |
|---:|---|---|
| 57 | `_fetch_pages_batched_async` | `src/jobs/adapters/http_batch.py` |
| 47 | `_dispatch_post` | `src/bridge/routes/post_routes_admin.py` |
| 41 | `watch_browser_session` | `src/bridge/startup_watchdog.py` |
| 32 | `check_static_source` | `src/jobs/adapters/static_listing_runner.py` |
| 32 | `launch_desktop_app` | `src/ship/desktop_app/launcher_flow.py` |
| 29 | `handle_post` | `src/bridge/routes/post_routes_local_data.py` |
| 25 | `summarize_startup_metrics` | `src/ship/startup_profile.py` |
| 25 | `__post_init__` | `src/bridge/api.py` |
| 22 | `run_bounded_probe_batch_async` | `src/bridge/probe_runtime.py` |
| 22 | `run_packaged_smoke` | `src/ship/packaged_smoke/orchestrator.py` |
| 21 | `rebuild_current_feed_database` | `src/storage/current_feed_rebuild.py` |
| 21 | `_run_scrapy` | `src/scrapers/runner.py` |

### 3.4 Import graph (`src/` Python)

Static AST import graph (same resolver as the 2026-12-25 report; dynamic imports and lazy `__getattr__` tables are not followed).

- Nodes: 739 `src/` Python files. **15 cycles** (old snapshot: 16), sizes: `[48, 27, 26, 17, 5, 5, 5, 3, 3, 2, 2, 2, 2, 2, 2]`. One 5-cycle and one 2-cycle disappeared; a 25-cycle became 26. The 48-cycle (pipeline <-> bridge/jobs helpers) and 27-cycle remain.
- Reachable from `src/container_entrypoint.py`: 592 of 739 files. The earlier report used 602 of 749 with a slightly different resolver; exact longest chain and reachability depth were not recomputed.
- Zero-fan-in files (no incoming import from any `src/` file): **75 files / 12,695 lines**. 2026-12-25 report: 78 / 13,177; the same script on the old snapshot returns 77 / 12,918, and the differences are the removed modules (`data_fixes_sync.py`, `desktop_update.py`) plus a stale resolver detail, so no new zero-fan-in file appeared. Categories checked: 45 static adapter plugins (loaded by registry table), thin re-export modules, lazy bridge `__init__` exports, and CLI/entry helper modules loaded by path.
- Fan-in top 10 (number of importing files): `src/jobs/text_utils.py` 184; `src/shared/utils.py` 130; `src/models.py` 98; `src/shared/json_shapes.py` 95; `src/source_registry.py` 63; `src/shared/coerce.py` 63; `src/jobs/common/config.py` 56; `src/html_parsers.py` 49; `src/shared/json_io.py` 48; `src/jobs/adapters/plugins/static/_runner.py` 47. Hubs barely moved from 2026-12-25.
- Fan-out top: `src/jobs/pipeline_finalize.py` 49; `src/jobs/pipeline_run_setup.py` 38; `src/source_discovery/gamedevmap_active_dry_run.py` 36; `src/jobs_fetcher.py` 35; `src/admin_bridge.py` 34; `src/source_discovery/web_search_candidates.py` 31.
- Lazy export tables still hide imports from the graph: `src/bridge/__init__.py` 280 lines, `src/source_discovery/__init__.py` 42, `src/ship/__init__.py` 62 (all unchanged).

### 3.5 Duplication (exact AST rule)

Rule (confirmed against the 2026-12-25 report by re-running on the old snapshot): top-level functions only; docstring stripped; compare the body text after stripping the `def` line; body >=5 lines (or >=6 variant); the group line count is the full un-stripped function spans summed across copies; removable = total lines minus the smallest copy per group. Methods are counted separately with the same rule.

| Scope | Groups | Lines in all copies | Removable (one copy per group) |
|---|---:|---:|---:|
| `src/` functions >=5 lines, old | 26 | 607 | 316 |
| `src/` functions >=5 lines, closeout (2026-12-28) | **1** | **35** | **29** |
| `src/` functions >=6 lines, old | 15 | 439 | 220 |
| `src/` functions >=6 lines, now | **13** | **362** | **181** |
| `src/` methods >=5 lines | 5 | 109 | 58 (unchanged) |
| Repo-wide (src+tests+tools+scripts) >=5 lines, now | 78 | 1,815 | 1,016 |
| Repo-wide test-only groups, now | 44 | - | - (earlier report: 41 groups) |

Removed since 2026-12-25: 2 groups, both in `json_feed.py` against `lifecycle.py`: `_partial_failure_summary` = `provider_partial_failure_summary` (42 lines) and `_family_status` = `provider_family_status` (35 lines).

**Closeout measurement (2026-12-28, `cd3aa6f6`).** With the rule above, HEAD before the cut measured **20 groups / 450 lines / 237 removable** (the 24-group baseline minus the 4 groups already fixed earlier). After removing 19 groups the measurement is **1 group / 35 lines / 29 removable**. The earlier `b8ba6640` citation of 18 groups / 389 lines / 195 removable excluded the 3-copy int clamp (35 / 29) and the `_registrable_host` pair (26 / 13); this cut removed `_registrable_host` and left the clamp group because its signatures, defaults and keyword contract differ.

The following table is the `81a4e959` baseline of 24 exact duplicate groups (span per copy, group size in lines, members); only the 3-copy int clamp row remains after `cd3aa6f6`:

| Lines each | Files in group | Members |
|---:|---:|---|
| 40 | 2 | `desktop_app/_linux.py::_stale_runtime_reclaim_result` = `desktop_app/_windows.py::_stale_runtime_reclaim_result` |
| 38 | 2 | `plugins/social/register.py::_int_value` = `jobs/adapters/social.py::_coerce_int` |
| 38 | 2 | `bridge/registry_conflicts_row_path.py::_family_tokens` = `source_registry_policy.py::_family_tokens` |
| 36 | 2 | `bridge/registry_conflicts_row_path.py::_is_careerish_path` = `source_registry_policy.py::_is_careerish_path` |
| 35 | 3 | `bridge/report_normalizer.py::safe_int` = `shared/fetch_report_normalization_primitives.py::_clamped_int` = `shared/utils.py::coerce_int` |
| 34 | 2 | `local_data_store_shared.py::_write_atomic` = `ship/update_manager_state.py::_write_atomic` |
| 30 | 2 | `desktop_app/process.py::_isolate_src_package_modules` = `runtime_launcher.py::_isolated_src_package` |
| 26 | 2 | `adapters/static_cookie_retry.py::_registrable_host` = `jobs/common/browser_headers.py::_registrable_host` |
| 24 | 2 | `jobs/feed_reconciliation_lock.py::_release_file_lock` = `source_registry_write_lock.py::_release` |
| 23 | 2 | `fetch_source_ledger.py::_wall_clock_ms` = `fetcher_metrics.py::wall_clock_duration_ms` |
| 22 | 2 | `desktop_app/process.py::_patched_syspath` = `runtime_launcher.py::_patched_syspath` |
| 20 | 2 | `plugins/static/cdprojektred.py::_parse_html` = `plugins/static/remedy.py::_parse_html` |
| 20 | 2 | `plugins/social/register.py::_social_subsource_entry` = `jobs/adapters/social.py::_social_subsource_entry` |
| 20 | 2 | `bridge/registry_conflicts_row_path.py::_static_url_host_paths` = `source_registry_policy.py::_source_url_host_paths` |
| 14 | 2 | `desktop_app/process.py::_pushd` = `runtime_launcher.py::_pushd` |
| 14 | 2 | `bridge/storage_rebuild.py::close_storage_rebuild_jobs` = `bridge/storage_reclaim.py::close_storage_reclaim_jobs` |
| 12 | 2 | `source_registry_state.py::_first_text` = `source_sync_snapshot.py::_snapshot_transition_text` |
| 12 | 2 | `source_discovery/candidate_review.py::_as_bool` = `provider_migration_advisory.py::_as_bool` |
| 12 | 2 | `desktop_update_service.py::_as_bytes_dict` = `desktop_update_shared.py::_as_bytes_dict` |
| 12 | 2 | `jobs/common/contracts_redundant_static_proposals.py::_identity_key` = `contracts_source_policy_recommendations.py::_source_pair_key` |
| 12 | 2 | `jobs/common/contracts_redundant_static_proposals.py::_float_confidence` = `contracts_source_policy_recommendations.py::_float_confidence` |
| 12 | 2 | `plugins/static/larian.py::_parse_html` = `plugins/static/supercell.py::_parse_html` |
| 12 | 2 | `container_gateway.py::_coerce_port` = `container_server.py::_coerce_port` |
| 12 | 2 | `bridge/storage_health.py::_env_int` = `source_discovery/config.py::env_int` |

Near-duplicates (not in the exact count; found during the change review):
- New leftover-runs estimate math: `src/jobs/reporting_summary.py:266-272` (`if remaining <= 0: runs = 0; elif cleared > 0: runs = max(1, (remaining + cleared - 1) // cleared); else: runs = None`) and `src/source_discovery/orchestrator_finalize.py:422-426` (`_leftover_runs_for`) implement the same formula.
- Repeated same-name helpers counted by the earlier report are still present: `_now_iso` in 16 files (was 18), `parse_args` in 18, `can_handle` in 22, `_parse_html` in 20 files.

JS: `frontend/admin/render/storage-format.js` (59 lines) was extracted from `storage-tables.js` and `storage-diagnostic.js` (combined 1,393 -> 1,357 including the shared file). The largest JS function spans were re-measured with the same brace/regex masker for 8 controllers and match the earlier values: 714, 676, 667, 657, 610, 579, 553, 551. `frontend/admin/app/storage-breakdown.js` is byte-unchanged, so its prior single-controller span (1,690 lines) stands. Unverified estimates: no JS AST was used, so JS span numbers are regex-based estimates, not exact AST counts.

### 3.6 Dead or unused code

- **Vulture enforce run:** `python -m vulture whitelist.py src --min-confidence=80` exits 0. Without the whitelist there are 4 unused-variable hits at 100% confidence: `newurl` (`src/jobs/adapters/provider_structured_listing.py:121`), `exc_type` (`src/storage/baluffo_store.py:555`), and the newly whitelisted callback/protocol parameters `entry_type` (`src/bridge/sync_service.py:1036`, `src/bridge/sync_task_flow.py:40`). The two `entry_type` sites are the only new vulture findings; the whitelist diff adds them.
- **Vulture at 60% confidence:** 618 output lines (old snapshot: 603): 509 variables, 58 functions, 22 methods, 23 attributes, 6 classes. A separate check looked at the 86 function/method/class candidates whose names are not quoted/exported by convention and searched all tracked text files for the identifier outside the defining file: **0** had zero outside references (a rough substring check, not call-site analysis).
- **Unreferenced tools/scripts:** 127 tools and 84 scripts scanned by basename against the repo; **0** unreferenced (old: 4 tools deleted; 5 tools total deleted).
- **JS exports (closeout 2026-12-28, `a4565b73`):** Checked 18 unreferenced exports at HEAD (12 in `tests/frontend/smoke-bridge-runtime.js`, 3 in `tests/frontend/helpers/packaged-smoke-shared.mjs`, `tests/frontend/playwright-helpers.js::stubPrompt`, `scripts/build_desktop_frontend.mjs::assertPageBundleBudget`, `scripts/admin_active_fetch_browser_proof.mjs::runAdminActiveFetchBrowserProof`). Resolved 17: removed 16 export keywords and removed the unused `stubPrompt` symbol. Kept `runAdminActiveFetchBrowserProof` exported because `docs/testing.md:836` documents it as an import entry. Post-change static scan of tracked code files finds 1 zero-reference exported symbol (`runAdminActiveFetchBrowserProof`). The `81a4e959` baseline was 665 JS/MJS files, 909 exported symbols, 18 unreferenced (0 in `frontend/`).
- **Environment names:** 155 distinct `BALUFFO_*` names in `src/` (earlier report: 154; text scan, not only `os.environ` reads); 208 across tracked text; 53 appear only outside `src/`.
- **Deleted modules with no callers:** the 10 refactor-deleted `src/` modules and 5 tools have no references left in `src/`, `tests/`, `scripts/`, `tools/`.
- **Remaining zero-fan-in code (75 files, 12,695 lines):** mostly intentional plugin/lazy/thin surfaces; the earlier finding (no large orphan feature module) still holds from the categories checked. Exact per-file categories were spot-checked, not audited line by line.

### 3.7 Legacy and compatibility shims still left

Gate wording follows `AGENTS.md:65-89`. **Gate decisions were given by Andrea on 2026-12-28 and the gated work was carried out in `e967da17`, `e2b8d75c`, `c978b652`, `0055df30`, `b8ba6640` and `d93983f7` (last static facade back-import); the final outcomes were recorded in `98ecd675`.** Final outcomes are shown below; original recommendations are kept for history where useful. Remaining cut list: **L1, L5, Gate C, D1, D2, E**; L2 was removed on 2026-12-29.

| Surface | Checked evidence | Gate status and recommendation |
|---|---|---|
| **Registry rollback to JSON / pre-cutover JSON mode** (earlier Cut C) | Rollback is refused once SQLite: `src/bridge/admin_task_lifecycle.py:117-122`, `src/bridge/sync_service.py:274-279`, `src/source_registry_publish.py:530`. Docs corrected: `docs/storage-contract.md:52,603,615`; other surfaces still roll back to JSON at `:603`. Pre-cutover `sourceRegistry=json` still supported (`src/source_registry_publish.py:133` default json; `src/bridge/registry_service.py:338`; 19 `src` files mention `authority_mode`). | **Decision (2026-12-28, Gate C): Keep temporarily** until an installed-machine audit shows that no old JSON-authority store remains. Then **Remove**. Original recommendation: Keep temporarily for the pre-cutover JSON read/move path, then Remove. Registry rollback itself is already refused, not kept. |
| **jobsFeed SQLite rollback / JSON fallback** (Cut D) | `src/bridge/task_launch_jobs_feed.py:436,445`; `src/bridge/task_launch_api_contexts.py:196-206`. | **Decision (2026-12-28, Gate D1): Keep as safety exception.** Original recommendation: Keep as safety exception for rollback. |
| **`jobs-unified.json` handoff** (Cut D) | 24 matches in 20 `src` files; 10 matches in 6 scripts; 283 matches in 62 tests. Contract condition: `docs/storage-contract.md:627` (SQLite pipeline generations, CLI alternative, SQLite generation rollback). | **Decision (2026-12-28, Gate D2): Keep temporarily** until the three conditions in `docs/storage-contract.md:627` are met. Then **Remove**. |
| **L1: legacy evidence/queue fields** | `LEGACY_EVIDENCE_TYPE_MAP` is gone. `LEGACY_BROWSER_FALLBACK_QUEUE_FILENAME` remains: `src/jobs/common/browser_fallback_queue_diagnostics.py:21`; `src/bridge/routes/get_ops_diagnostics.py:22,200`; tests. | **Final (2026-12-28, L1): Kept** because old queue names still exist. The old evidence-type map is already gone. Original recommendation: Remove if operator data has no old queue names. L1 stays on the remaining cut list. |
| **L2: schema-v1 availability identity quarantine** | Schema-v2 read/write path only; `docs/storage-contract.md:38`; `src/jobs/availability_identity.py` drops schema-v1 reads, and existing old/unknown-schema files are ignored and left untouched. | **Final (2026-12-29, L2): Removed.** Schema-v1 read support removed; schema-v2 read/write kept; tests, docs and LOC baseline updated. Original decision: Keep temporarily while old files may exist. |
| **L3: legacy generation counts** | `src/storage/job_runtime.py` legacy helpers and `src/storage/baluffo_store.py` deadline count path removed. Cleanup preview uses cached generation stats or sample lower bounds; metadata reports unknown row counts when stats are missing (`docs/storage-contract.md` updated). | **Final (2026-12-28, L3): Removed** in `e2b8d75c`. Original recommendation: Keep temporarily until the retention window passes. |
| **L4: frontend legacy branches (6)** | Removed in `c978b652`: bootstrap marker handling (`feed-bootstrap-marker.js`, `feed.js`), summary-only fetcher/discovery progress derivation (`admin/domain/progress.js`), runId-less run dedupe (`admin/domain/runs.js`), legacy seen-row pk rebuild (`jobs/app/cache.js`), legacy hold-time fallback (`admin/app/action-center.js`), deprecated desktop version hydrate alias (`shared/app-version.js`). | **Final (2026-12-28, L4): Removed** all six branches. Exception kept on purpose: `execCommand` clipboard fallback in `frontend/admin/app/action-center.js:860-885` for plain-HTTP browser access (`192.168.50.61:8877`). |
| **L5: `BALUFFO_AVAILABILITY_DIRECT_ENFORCE` rollout flag** | `src/bridge/admin_entrypoint_services.py:193`, `src/bridge/api.py:623`, `src/jobs/availability_schedule.py:133,141`, `src/ship/desktop_app/launcher_flow.py:58`; `Dockerfile:46`. | **Decision (2026-12-28, L5): Keep as safety exception** until shadow mode is retired. |
| **E (residual): frozen `admin-task-state.json` artifact** (Cut E) | Legacy importer mixin deleted. Residual: constants/binding `src/admin_bridge.py:187`, `src/bridge/admin_entrypoint_runtime.py:262`; cleanup reads/prunes `src/bridge/lifecycle_cleanup.py:910,936,982`, resets/clears `:1057,1077`; backup `src/bridge/runtime_backup.py:61`; seed `src/bridge/runtime_seed.py:101`; comments no longer call it liveness authority (`src/bridge/ops_api_core.py:391`, `src/bridge/run_history_api.py:73`, `src/bridge/session.py:554`); `ok`/`error` statuses still accepted at `src/bridge/task_abort_service.py:328`. 8 `src` files / 14 test files mention it. | **Decision (2026-12-28, Gate E): Keep temporarily** while old installs may hold the file. Later remove the binding, cleanup branches and old status tolerance together. |
| **Thin re-export modules (7 of 8)** | Removed in `b8ba6640`: `src/bridge/source_row_urls.py` (44), `src/source_registry_probe_endpoint.py` (52), `src/bridge/registry_conflict_adjudication.py` (98), `src/jobs/pipeline_stage_source_execution.py` (39), `src/ship/desktop_update_constants.py` (103), `src/jobs/state_lifecycle.py` (38), `src/jobs/reporting_dedup_evidence.py` (12); 386 lines total. Definitions moved to real owners: `urls_from_row`/`with_probe_endpoint` -> `source_registry_identity.py`; `start_registry_conflict_adjudication` and job state -> `registry_conflict_adjudication_run.py`; `SourceExecutionStageConfig` -> `pipeline_source_loop.py`; desktop update constants -> `desktop_update_manifest.py`; `state_lifecycle` callers/tests -> `state_lifecycle_*` leaves; `reporting_dedup_evidence` -> `dedup_evidence_bundle_report.py`/`dedup_evidence_audit_gate_payload.py`. No aliases; no source import remains. | **Final (2026-12-28, thin re-export modules): Removed all seven** in `b8ba6640` (119 files, +515/-690; docs, guardrails, bundle lists, `ruff.toml` and LOC baseline updated). |
| **Last static facade back-import** | Removed in `d93983f7`: `src/jobs/adapters/static_listing_rows.py` now imports `extract_rendered_card_jobs` directly from `src/jobs/adapters/plugins/static/_rendered_cards.py`; the `from src.jobs.adapters import static_listing as _sl` back-import is gone. Patch points in five static test files moved to `static_listing_rows`; LOC baseline updated. | **Final (2026-12-28): Removed** in `d93983f7` (7 files, +23/-18; **65** focused static tests passed; full pre-push gate passed). |
| **`_compat.py` 9 lines** | `src/ship/desktop_app/_compat.py` (9 lines). | Keep; tiny, unchanged. |
| **Current JSON exports and API payloads** | `jobs-unified-light.json`, `jobs-unified-startup.json`, Admin/Jobs route payloads, saved/profile shapes. | Current product contracts, not legacy. Keep. |
| **Local DB authority rows** | Read-only check of `data/baluffo-runtime.db`: 6 rows in `storage_authority_modes`, all `sqlite`, `default-sqlite-authority`; 16 tables; `source_registry_state` 1 row; registry rows and tombstones 0. | No legacy authority mode locally. Host/Umbrel and installed machines not checked. |

**Remaining cut list after `d93983f7` (L2 removed on 2026-12-29): L1, L5, Gate C, D1, D2, E.** The older evidence in the table above for L5, Gate C, D1, D2, E and the local DB check remains unchanged; the last static facade back-import is fixed in `d93983f7`.

### 3.8 Test suite shape (final static counts at `b8ba6640`; line count at `d93983f7`)

**Final static counts at `b8ba6640` (unchanged by `d93983f7`):** 1,738 files (1,306 Python, 350 JS/MJS, 82 others/fixtures), **9,202** Python `def test*` functions, **18** `Test*` classes, **1,778** JS `test()`/`it()` calls. `tests/` has **380,899 lines** in the LOC budget at `d93983f7` (all-file `wc -l` 382,284 at `b8ba6640`). Focused tests and gates ran for the removal work and the back-import fix (see §0.3); the full suite was not run, so passed/skipped/duration totals for the whole suite are still not measured.

The baseline (`81a4e959`) method and counts follow: `git ls-files tests`, `wc -l`, AST scan for `def test*` and `Test*` classes and decorators, regex scan for `@pytest.mark.skip*`/`skipif` and slow markers, regex scan for JS `test(`/`it(`. Counts are static, not collected or executed. The earlier report's process notes cite a single-session lock in `tests/conftest.py`; no test run was attempted for the baseline.

- Files: 1,722 total / 380,638 lines (was 1,726 / 379,642): 1,301 Python, 350 JS/MJS, 71 others (fixtures/helpers/data).
- Python: 9,181 `def test*` functions (was 9,158; parametrization increases collected tests at run time; helper functions named `test*` can be included in this static count); 18 `Test*` classes. JS: 1,778 `test()`/`it()` calls (static).
- Largest test files: `tests/frontend/smoke.spec.js` 1,285; `tests/bridge/test_job_availability_sweep.py` 1,257; `tests/helpers/pipeline_store_shapes.py` 1,232; `tests/test_runtime_launcher.py` 1,085; `tests/frontend/unit/jobs-feed-startup.test.mjs` 1,068; `tests/test_source_sync.py` 991; `tests/source_discovery/test_active_audit_runtime.py` 966; `tests/frontend/unit/jobs-desktop-update.test.mjs` 943; `tests/bridge/test_registry_conflicts.py` 935; `tests/jobs_static/test_detail_fallback.py` 928.
- Skip markers: 31 marker lines in 23 files (same count as 2026-12-25); 7 test functions decorated skip; 2 module-level skip files. Actual skipped-at-run count: not measured.
- Slow markers: 30 marker sites in 22 files; 17 files carry module-level slow marking (129 test functions inside those files); 12 functions carry a slow decorator. The union is 140 slow-marked test functions (129 + 11 outside the slow files, since one decorator sits in a slow-marked file). That count is a static estimate; run-time slow durations were not measured. The 17 module-level slow files are all under `tests/packaged_desktop/`: `test_browser_rehearsal_failure_boundaries.py` (4), `test_embedded_runtime_probe_failure_boundary.py` (2), `test_portable_build_and_env.py` (27), `test_rehearsal_browser_job.py` (3), `test_rehearsal_browser_launch.py` (5), `test_rehearsal_completion.py` (11), `test_rehearsal_lifecycle.py` (4), `test_rehearsal_orphan_reclaim.py` (4), `test_rehearsal_runtime_wait.py` (4), `test_rehearsal_sync.py` (6), `test_rehearsal_update.py` (17), `test_runtime_probe_classification.py` (4), `test_runtime_reports.py` (5), `test_runtime_wait.py` (14), `test_startup_profile_parsing.py` (15), `test_sync_rehearsal_failure_boundary.py` (2), `test_update_rehearsal_failure_boundary.py` (2); numbers in parentheses are static `test*` function counts per file.
- New API/regression tests added by the refactor/release: `test_finalize_alias_lifecycle.py`, `test_finalize_pending_sweep_cleanup.py`, `test_registry_read_snapshot.py`, `test_verification_overdue_publish_integrity.py`, `test_scrapy_static_envelope_errors.py`, `test_jobs_fetcher_pipeline_provider_family_reporting.py`, `test_provider_board_family_details.py`.
- Existing `tests/test_desktop_update_facade_inventory.py` and `tools/repo_health/desktop_update_facade_inventory.py` still exist; the guard's watched-module set still names `desktop_update`, while no live import of `src.ship.desktop_update` remains (fixture text only).

---

## 4. Earlier Findings Check (one by one)

### 4.1 Final status after 2026-12-28 work

| Earlier finding | Final status |
|---|---|
| Seven thin re-export modules remained (386 lines) | **Fixed:** all seven removed in `b8ba6640`; definitions moved into real owners, no aliases, no source import remains. |
| L3 legacy generation counts remained | **Fixed:** removed in `e2b8d75c`. |
| L4 six frontend legacy branches remained | **Fixed:** removed in `c978b652`; the non-secure `execCommand` clipboard fallback is kept intentionally. |
| Leftover-runs near-duplicate math | **Fixed:** shared `estimated_runs_to_clear` helper added in `dcd220b9` and used by pending reprobe/reporting in `e967da17`. |
| Duplicate desktop process helpers and storage job close helpers | **Fixed:** shared in `80215fb0` (`src/ship/process_scope.py`, `src/bridge/storage_job_registry.py`). |
| L1 legacy queue filename | **Remains, kept:** old queue names still exist. |
| L2 schema-v1 availability identity quarantine | **Fixed:** removed on 2026-12-29; old/unknown schema files are ignored and preserved. |
| L5, Gate C, D1, D2, E | **Remain** on the cut list (see §6.1). |
| Last static facade back-import | **Fixed:** removed in `d93983f7`; `src/jobs/adapters/static_listing_rows.py` imports `extract_rendered_card_jobs` directly from `src.jobs.adapters.plugins.static._rendered_cards` and no longer imports `static_listing as _sl`. Five test patch points retargeted. |
| Largest classes/functions unsplit; large files remain | **Remains:** no architecture split; final files include `baluffo_store.py` 3,114, `job_availability_service.py` 3,238, `task_launch_jobs_feed.py` 2,090. |
| Exact helper duplicates beyond fixed pairs | **Fixed in `cd3aa6f6`:** remeasured HEAD before the cut was 20 groups / 450 lines / 237 removable (the `81a4e959` baseline was 24 / 530 / 277; the report's 18 / 389 / 195 excluded the 3-copy int clamp and `_registrable_host`). Removed 19 groups; 1 group / 35 lines / 29 removable remains: the 3-copy int clamp (`safe_int` = `_clamped_int` = `coerce_int`), kept because signatures/defaults/keyword contract differ and `safe_int` is an injected callable. |
| Import graph/cycles, lazy export tables, C901 baseline cleanup, vulture 60 candidates, 18 unreferenced JS exports, env-name audit | **Partly fixed (`c224267b`, `a4565b73`):** 3 stale C901 keys were removed (each measures complexity 1; baseline 123 -> 120 entries); 18 unreferenced JS exports were verified, 17 resolved (16 export keywords removed; `stubPrompt` symbol removed), 1 kept (`runAdminActiveFetchBrowserProof` documented at `docs/testing.md:836`). Import graph, lazy tables, vulture 60 and env-name audit remain baseline findings. |
| Local DB authority check only; no host/installed-machine audit | **Remains:** host/Umbrel/installed machines still unchecked. |

**The table below is the `81a4e959` baseline check** and should be read with §0 and §4.1 for final status.

| Earlier finding (2026-12-25) | State now | Evidence |
|---|---|---|
| `BaluffoStore` / `JobAvailabilityService` / top files dominate; no splits landed | **Remains** | `baluffo_store.py` 3,145 (+37); `job_availability_service.py` 3,104 (+13); `task_launch_jobs_feed.py` 1,982; `job_runtime.py` 1,976. Largest classes unchanged at top. |
| Largest functions unchanged or worse | **Remains; small shifts** | `finalize_pipeline_run` 649 (was 639; +10); `prepare_pipeline_run` 527 (+2); `finalize_run` 355 (+3); `_dispatch_post` 412 (-4); `dayforce` C901 12 -> 11. |
| C901 count near 78 and 3 stale baseline keys | **Fixed stale keys; count 79 >10** | `c224267b` removed all 3 stale keys (each measured complexity 1; baseline 123 -> 120 entries); current C901 >10 count is 79, 0 over baseline; `trigger_source_check` 11 newly >10 and already in baseline; `_dispatch_post` 48 -> 47. |
| 16 import cycles and hubs (`text_utils`, `shared/utils`, `models`) | **Partly improved; hubs remain** | 15 cycles (one 5-cycle and one 2-cycle removed; 48/27 remain); fan-in 184/130/98/95/63/63/56/49/48/47. Lazy `__init__` tables 280/42/62 unchanged from earlier. |
| Exact `src/` duplicates 26 groups / 607 / 316 | **Closed to 1 / 35 / 29** | `81a4e959` had 24 / 530 / 277 after 2 `json_feed` groups were removed; HEAD before closeout measured 20 / 450 / 237; `cd3aa6f6` removed 19 groups, leaving the 3-copy int clamp (35 / 29). Methods 5/109/58 unchanged. |
| Admin storage renderer duplicated between tables and diagnostic | **Fixed** | `storage-format.js` 59 added; `storage-tables.js` 870 -> 822; `storage-diagnostic.js` 523 -> 476; combined 1,393 -> 1,357. |
| Duplicate static `_parse_html` pairs | **Remains** | `cdprojektred.py` = `remedy.py` (20 lines); `larian.py` = `supercell.py` (12 lines) in the exact list. |
| Duplicate desktop process helpers (`_pushd`, `_patched_syspath`, `_isolate_src_package_modules`/`_isolated_src_package`) | **Remains** | Exact list: 14, 22, 30 lines; total 66 lines across `desktop_app/process.py` and `runtime_launcher.py` (33 removable). |
| `close_storage_*_jobs`, `_now_iso` x18, `parse_args` x18, `can_handle` x22, `_parse_html` x20 | **Remains, slightly reduced** | `close_storage_rebuild_jobs` = `close_storage_reclaim_jobs` 14 lines; `_now_iso` now in 16 files; `parse_args` 18; `can_handle` 22; `_parse_html` 20. |
| Vulture 80 with whitelist passes; 4 unused variables without | **Remains, 2 new whitelisted params** | Whitelist exits 0; without: `newurl` (`provider_structured_listing.py:121`), `exc_type` (`baluffo_store.py:555`), `entry_type` (`sync_service.py:1036`, `sync_task_flow.py:40`); whitelist adds `entry_type` etc. |
| Vulture 60 candidates (~603 lines) mostly referenced | **Similar (618 lines)** | 509 vars, 58 funcs, 22 methods, 23 attrs, 6 classes; 86 func/method/class candidate names, 0 with zero outside-text references (coarse check). |
| Zero-fan-in 78 files / 13,177 lines | **75 / 12,695** | Old snapshot with same script: 77 / 12,918; no new zero-fan-in file; removed `data_fixes_sync.py` and `desktop_update.py`; 45 static plugins etc. |
| Unreferenced tools (4 tools) and tool bloat | **Fixed** | 0 unreferenced basenames across 127 tools and 84 scripts; 5 tools / 802 lines deleted; 7 extra tools referenced by scripts/tests. |
| 18 unreferenced JS exports (0 in `frontend/`) | **Fixed: 17 resolved, 1 kept** | `a4565b73` removed 16 export keywords and the unused `stubPrompt` symbol; `runAdminActiveFetchBrowserProof` stays exported because `docs/testing.md:836` documents it as an import entry. Post-change static code scan finds 1 zero-reference exported symbol (the documented one). |
| Env names 154 in `src/` | **155** | Text scan; 208 in all tracked text; 53 only outside `src/`. |
| `src/ship/desktop_update.py` facade / 8 thin modules | **Partly fixed** | `desktop_update.py` (232) and `data_fixes_sync.py` (40) deleted; 7 thin modules remain (386 lines) with ref counts in 3.7. |
| Doc drift: architecture map listed merged `fetcher_compat_{exports,runtime}.py` as live | **Fixed** | Current `docs/architecture-ai-map.md` mentions the merged modules only in "merged from" notes (`:185`); `docs/adapter-plugin-inventory.md:84` notes them as merged; docs updated in `408e6dc0`, `49710782`, `1c86b439`. |
| Legacy L1: evidence map / legacy queue filename | **Partly fixed** | `LEGACY_EVIDENCE_TYPE_MAP` gone; `LEGACY_BROWSER_FALLBACK_QUEUE_FILENAME` remains (`browser_fallback_queue_diagnostics.py:21`, `get_ops_diagnostics.py:22,200`, tests). Decision 2026-12-28: Remove if operator data has no old queue names. |
| Legacy L2: availability schema-v1 quarantine read | **Fixed** | Removed on 2026-12-29: schema-v1 reads are dropped; old/unknown-schema files are ignored and left untouched. Original evidence: `docs/storage-contract.md:38`; `availability_identity.py:839,851,884`; writer at `:892`. Decision 2026-12-28: Keep temporarily while old files may exist. |
| Legacy L3: legacy generation counts | **Unchanged** | `job_runtime.py:1313,1656,1680`. Decision 2026-12-28: Remove if nothing breaks. |
| Legacy L4: 6 frontend legacy branches | **Unchanged** | All 6 locations listed in 3.7; same files/lines as 2026-12-25. Decision 2026-12-28: Remove. |
| Legacy L5: `BALUFFO_AVAILABILITY_DIRECT_ENFORCE` rollout flag | **Unchanged** | `admin_entrypoint_services.py:193`, `api.py:623`, `availability_schedule.py:133,141`, `launcher_flow.py:58`; `Dockerfile:46`. Decision 2026-12-28: Keep as safety exception until shadow mode is retired. |
| Cut C: registry rollback safe exception + `sourceRegistry=json` fallback | **Narrowed: rollback refused in code + docs; pre-cutover JSON mode remains** | Guards at `admin_task_lifecycle.py:117-122`, `sync_service.py:274-279`, `source_registry_publish.py:530`; docs `storage-contract.md:52,603,615`; JSON mode default at `source_registry_publish.py:133`, 19 `authority_mode` mentions; other surfaces' rollback is described at `storage-contract.md:603`. Decision 2026-12-28 (Gate C): Keep temporarily until an installed-machine audit shows that no old JSON-authority store remains. Then Remove. |
| Cut D: jobsFeed rollback + `jobs-unified.json` | **Unchanged** | `task_launch_jobs_feed.py:436,445`; `task_launch_api_contexts.py:196-206`; 24/20 src, 10/6 scripts, 283/62 tests; contract `storage-contract.md:627`. Decision 2026-12-28: D1 Keep as safety exception; D2 Keep temporarily until the three conditions in `storage-contract.md:627` are met, then Remove. |
| Cut E: legacy admin task state | **Partly fixed; residual frozen artifact** | Importer mixin deleted; residual binding/cleanup/reset/backup/seed and `ok`/`error` tolerance listed in 3.7; 8 src / 14 test files mention `admin-task-state.json`; comments no longer call it liveness authority (`ops_api_core.py:391`, `run_history_api.py:73`, `session.py:554`). Decision 2026-12-28 (Gate E): Keep temporarily while old installs may hold the file. Later remove the binding, cleanup branches and old status tolerance together. |
| Legacy `sourceRegistry` startup seed / pending auto-reprobe / sheet cleanup / task history modules | **Fixed** | All deleted (10 `src` files, 5,359 lines); no refs in src/tests/scripts/tools; `docs/DATA_CONTRACT.md` seed-sync section removed. |
| Cut H thin modules | **7 of 8 remain** | 386 lines total; `source_row_urls.py` 44/2 refs and `source_registry_probe_endpoint.py` 52/4 refs are smallest. Decision 2026-12-28: Remove all seven. |
| Dead module refs in archive docs | **Archive-only; no live refs** | `desktop_update` appears only in archive docs and facade-inventory test fixtures/guards. |
| `_compat.py` smoke compat and current JSON exports | **Unchanged; keep** | 9-line `_compat.py`; current JSON exports/routes are current contracts. |
| Local DB authority rows | **All SQLite locally** | 6 rows `sqlite`/`default-sqlite-authority`; 16 tables; registry state 1 row; rows/tombstones 0. Host not checked. |
| Test suite counts/skips/slow | **Slightly larger; static only** | 1,301 py test files (was 1,305), 9,181 test funcs (was 9,158), 350 JS test files, 1,778 JS test calls; 31 skip-marker lines / 23 files; 30 slow-marker sites / 22 files / 140 slow-marked funcs (estimate); no suite run. |

---

## 5. New Hotspots or Risks the Refactor Added (baseline at `81a4e959`; final status in §0)

- **Startup can now halt on a registry move failure and persist a refusal marker.** `refuse_source_registry_writes` writes `.source-registry-write-refused` (`source_registry_write_lock.py:81-89`), `_halt_startup_authority_move` logs and raises `SourceRegistryAuthorityMoveRefusedError` (`admin_task_runtime.py:350-386`), and later startup returns use `persisted_refusal` (`admin_task_runtime.py:426-435`). This is intended fail-closed behavior, but it is a new operational state on disk. `clear_source_registry_write_refusal` (`source_registry_write_lock.py:92-99`) is the only clearer; no operator CLI path was checked. Tests were not run here.
- **Registry safety modules grew.** `source_registry_write_lock.py` 120 -> 195 (+75), `source_registry_authority_apply.py` 853 -> 927 (+74), `source_registry_io_paths.py` 412 -> 468 (+56), `registry_service.py` 1,728 -> 1,765 (+37), `source_registry_publish.py` +12, `admin_task_runtime.py` -133 (removed seed-sync flow; size fell). New helper surface is small and mostly below 40 lines.
- **Only 3 new functions >=40 lines** (vs 30 removed), largest `_fetch_json_feed_payload_with_meta` 79 at `json_feed.py:280`, `_build_leftover_summary` 68, `build_fetch_leftover_summary` 51. New >10 C901 only `trigger_source_check` 11 (within baseline).
- **Files that grew most after the refactor**: `orchestrator_finalize.py` +156, `location.py` +123, `pipeline_source_results.py` +109, `community/__init__.py` +97, `json_feed.py` +88, `static_listing_runner.py` +77, `static_listing_traversal.py` +62, `pipeline_finalize.py` +60, `reporting_summary.py` +53, `pattern_probe_budget.py` +49, `dayforce.py` +44. Most growth is pagination/leftover-reporting logic added after `1c86b439`. No unit-size gate was crossed; `finalize_pipeline_run` is the only top function that grew (+10).
- **New near-duplicate math (fixed in final work)**: leftover-run estimate in `reporting_summary.py:266-272` and `orchestrator_finalize.py:422-426` computed the same formula. Shared `estimated_runs_to_clear` helper added in `dcd220b9` and used by pending reprobe/reporting in `e967da17` (§0.4).
- **Whitelist noise increased**: two new unused-parameter entries `entry_type` in callback signatures (`sync_service.py:1036`, `sync_task_flow.py:40`); `whitelist.py` +10/-5. The whitelist also adds the new refusal-clear function and path constants; it removes three deleted legacy-function names.
- **Frozen admin-task-state artifact remains** after the legacy importer was deleted; `lifecycle_cleanup.py` still reads/prunes it (`:910,936,982`) and resets it (`:1057,1077`). Treat as gated residue, not an active new feature.
- **Test growth**: +7 test files; new snapshot/read/refusal coverage tests (`test_registry_read_snapshot.py`, `test_finalize_pending_sweep_cleanup.py`, `test_finalize_alias_lifecycle.py`, `test_verification_overdue_publish_integrity.py`); total test lines +996. No runtime result was measured here.

---

## 6. Worth Cutting or Deduplicating Next (short list)

### 6.1 Final remaining list at `d93983f7`

**Remaining cut list: L1, L5, Gate C, D1, D2, E.** L2 was removed on 2026-12-29: schema-v1 availability identity quarantine reads are dropped, and old or unknown schema files are ignored on read and left untouched.

1. **L1** — kept because old queue names still exist: `LEGACY_BROWSER_FALLBACK_QUEUE_FILENAME` remains in `src/jobs/common/browser_fallback_queue_diagnostics.py:21` and `src/bridge/routes/get_ops_diagnostics.py:22,200` (tests too). Remove later only after operator data has no old queue names.
2. **L5** — keep `BALUFFO_AVAILABILITY_DIRECT_ENFORCE` as a safety exception until shadow mode is retired (`admin_entrypoint_services.py`, `api.py`, `availability_schedule.py`, `launcher_flow.py`, `Dockerfile`).
3. **Gate C** — keep pre-cutover `sourceRegistry=json` temporarily until an installed-machine audit shows no old JSON-authority store remains; rollback after SQLite is already refused.
4. **D1** — keep jobsFeed SQLite rollback as a safety exception.
5. **D2** — keep `jobs-unified.json` handoff temporarily until the three conditions in `docs/storage-contract.md:627` are met.
6. **E** — keep the frozen `admin-task-state.json` binding, cleanup branches and `ok`/`error` tolerance temporarily while old installs may hold the file; remove them together later.
8. **Still-open non-gate findings:** largest classes/functions unsplit (`baluffo_store.py` 3,114 lines, `job_availability_service.py` 3,238, `task_launch_jobs_feed.py` 2,090); one exact helper duplicate group remains (`safe_int` = `_clamped_int` = `coerce_int`, 35 lines / 29 removable, left because signatures/defaults/keyword contract differ); import cycles/hubs and lazy export tables; vulture 60 candidates; `runAdminActiveFetchBrowserProof` stays exported because documented (`docs/testing.md:836`); host/Umbrel/live installed-machine audit; UI/browser and timing checks not run.
9. **Done in the final work (no longer on the cut list):** all seven thin re-export modules removed (`b8ba6640`), L3 removed (`e2b8d75c`), L4 six legacy frontend branches removed with the non-secure `execCommand` clipboard fallback kept (`c978b652`), leftover-runs math shared (`dcd220b9`, `e967da17`), desktop process scope and storage job close helpers shared (`80215fb0`), last static facade back-import removed (`d93983f7`).

### 6.2 Baseline short list (81a4e959; superseded by 6.1 where different)

1. **Exact private helper groups in `src/` (resolved in `cd3aa6f6` except one).** The `81a4e959` baseline had 24 groups / 277 removable lines; HEAD before closeout measured 20 / 450 / 237 and `cd3aa6f6` removed 19 groups. The low-risk pairs listed here (desktop process helpers 30 + 22 + 14 = 66 lines; storage close 14; static plugin `_parse_html` pairs 20 and 12; container port coercion 12; storage health env_int 12; desktop update bytes dict 12) were removed. Remaining: 3-copy int clamp (`safe_int` = `_clamped_int` = `coerce_int`, 35 lines / 29 removable), left because signatures, defaults and keyword contract differ.
2. **Consolidate the leftover-runs estimate helper** (`reporting_summary.py:266-272` and `orchestrator_finalize.py:422-426`); small, new, and identical arithmetic. Verify the None/0 edge behavior stays the same.
3. **Remove the last static facade back-import** (`src/jobs/adapters/static_listing_rows.py:739`) — **done in `d93983f7`**: import the rendered-card helper directly from `_rendered_cards` (or its leaf) and move any test patch target. Internal; no public contract.
4. **Gate decisions recorded 2026-12-28 (3.7):**
   - Gate C (pre-cutover `sourceRegistry=json` mode): Keep temporarily until an installed-machine audit shows that no old JSON-authority store remains. Then Remove.
   - Gate D1 (jobsFeed rollback): Keep as safety exception.
   - Gate D2 (`jobs-unified.json`): Keep temporarily until the three conditions in `docs/storage-contract.md:627` are met. Then Remove.
   - Gate E (residual `admin-task-state.json` binding/cleanup/tolerance): Keep temporarily while old installs may hold the file. Later remove the binding, cleanup branches and old status tolerance together.
   - L1: Remove if operator data has no old queue names. The old evidence-type map is already gone.
   - L2: Removed on 2026-12-29 (original decision: keep temporarily while old files may exist).
   - L3: Remove if nothing breaks.
   - L4: Remove the six frontend legacy branches.
   - L5: Keep as safety exception until shadow mode is retired.
   - 7 thin re-export modules (386 lines): Remove all seven.
5. **Do not split yet, but watch:** `finalize_pipeline_run` 649, `BaluffoStore` 2,826, `JobAvailabilityService` 2,798, `RegistryService` 1,605, `StaticFetchRunner` 1,177, and grown coordinators (`orchestrator_finalize.py`, `location.py`, `pipeline_source_results.py`). They are the top risk units; splits stay blocked while test-patch seams and compat re-exports live there. Add new behavior in leaves instead of growing these.
6. **Keep under review:** repeated same-name utilities (`_now_iso` 16 files, `parse_args` 18, `can_handle` 22, `_parse_html` 20); JS exports were cleaned in `a4565b73` (17 of 18 resolved; `runAdminActiveFetchBrowserProof` stays exported because documented at `docs/testing.md:836`).

Gate decisions were recorded by Andrea on 2026-12-28 in the 3.7 table. This report itself made no code or compatibility change; each removal is tracked as a separate change under `AGENTS.md:65-89`.

---

## 7. Limitations

**Final update (2026-12-28, `d93983f7`).** Focused Python tests and full precommit/pre-push gates ran for the removal work and the back-import fix and passed as recorded in §0.3; **no full test suite, UI/browser check, timing run, or live host/installed-machine check was run**. Final line counts were measured on `d93983f7`; file and static test shape counts were measured on `b8ba6640` and are unchanged by `d93983f7`; the complexity audit metrics not touched by the gate work (import graph, vulture, JS export counts, C901 count/stale keys beyond the passing baseline gate, full duplicate-group recount) were not fully re-audited and retain the `81a4e959` baseline values. The report recording commit (`98ecd675`) and this report update change only the two report files; the three pre-existing working-tree changes (`M tests/frontend/unit/action-center-render.test.mjs`, `M tests/frontend/unit/action-center-storage-diagnostics.test.mjs`, `?? tools/coverage_pool_audit.py`) were left untouched. The baseline limitations below describe the `81a4e959` audit.

- **No test suite was run for the baseline audit** (per request and the single-session lock note in `tests/conftest.py`). All test counts, skip counts, slow counts, and duplicate/typing checks are static; passed/skipped/duration numbers are not measured.
- **No UI or browser check was done.** Frontend JS function spans are regex-based estimates; 8 controller spans were re-measured and match the earlier values; `storage-breakdown.js` is byte-unchanged so its prior 1,690 single-controller span is carried forward, not re-measured.
- **No live host/container/installed-machine check.** Only a read-only query of the local `data/baluffo-runtime.db` was run (16 tables; 6 SQLite authority rows). The Umbrel host at 0.3.114 was not queried.
- **Import graph is static AST only** (same resolver as 2026-12-25, slightly different reachability count from the earlier report: 592 current). Dynamic imports, lazy `__getattr__` tables and `importlib` usage are not followed. Longest chain was not recomputed.
- **Old-vs-new comparisons were reproduced on an extracted `8d3df910` snapshot** wherever marked; two sub-metrics differ slightly from the published 2026-12-25 report because of the script version (zero-fan-in 77/12,918 on the old snapshot vs reported 78/13,177; repo-wide exact duplicates on the old snapshot 77 groups / 1,825 lines / 1,027 removable vs 78 / 1,815 / 1,016 now), and both values are stated where relevant.
- **Vulture 60 zero-reference check is a text substring check**, not call-site/control-flow analysis; 60%-confidence counts are noisy by design.
- **Line-saving estimates** for duplicate groups are the measured removable copies under the stated AST rule; actual savings after moving helpers depend on imports and test seams, so treat non-measured savings as estimates.
- **Working tree changes were not made by this task.** At the start there were three pre-existing changes (`M tests/frontend/unit/action-center-render.test.mjs`, `M tests/frontend/unit/action-center-storage-diagnostics.test.mjs`, `?? tools/coverage_pool_audit.py`), ignored and not read. During report writing, five more tracked files showed uncommitted modifications (`src/bridge/data_quality_service.py`, `src/bridge/job_availability_service.py`, `src/bridge/task_launch_jobs_feed.py`, `tests/bridge/test_job_availability_sweep.py`, `tests/bridge/test_job_availability_sweep_flow_store_shapes.py`, +290/-29) with mtimes 15:26-15:31; they came from outside this task, were left untouched, and are excluded from the committed-HEAD `81a4e959` measurements reported here. Only gitignored files under `_out/` were written; temporary measurement scripts and the extracted old snapshot were removed after the reports.

**Closeout update (2026-12-28, `cd3aa6f6`, `c224267b`, `a4565b73`).** Duplicate helpers measured 20 groups / 450 lines / 237 removable at HEAD before the cut, then 1 group / 35 / 29 after `cd3aa6f6`; the remaining group is the three-copy int clamp kept for its differing signatures and callable contract. The three stale C901 keys were removed in `c224267b` (each measures complexity 1; baseline 123 -> 120 entries; `python scripts/check_complexity_baseline.py` passes). Of the 18 unreferenced JS exports, 17 were resolved in `a4565b73`; `runAdminActiveFetchBrowserProof` stays exported because `docs/testing.md:836` documents it as an import entry. LOC baselines were ratcheted with the changes (`src` 264187, `tests` 381062). Focused Python tests passed, including the retargeted atomic-write test seam; the full non-slow suite and pre-push gate results are in the push report.
