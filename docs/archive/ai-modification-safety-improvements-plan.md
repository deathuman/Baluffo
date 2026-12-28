# AI Modification Safety Improvements Plan

> - **Status:** Archived plan with closeout
> - **Use this when:** reviewing why AI boundary markers, dedup/conflict/task-launch splits, Admin Ops partitioning, discovery stage labels, and packaged desktop side-effect labels were added; or understanding the risk audit patterns that informed these changes
> - **Canonical for:** historical scope, sequencing rationale, completed implementation record, and deferred follow-ups
> - **Not canonical for:** current endpoint payloads, data schemas, runtime behavior, release requirements, or subsystem ownership
> - **Then inspect:** [`../AI_ASSISTANT_GUIDE.md`](../AI_ASSISTANT_GUIDE.md), [`../architecture-ai-map.md`](../architecture-ai-map.md), [`../admin-bridge-api.md`](../admin-bridge-api.md), [`../DATA_CONTRACT.md`](../DATA_CONTRACT.md), [`../storage-contract.md`](../storage-contract.md), and [`../testing.md`](../testing.md)
> - **Archived:** 2026-05-27

## Closeout

All nine implementation sections are complete. The four discrete builder splits
(§4–§6), the Admin Ops render partition (§7), the discovery/adapter stage labels
(§8), and the packaged desktop side-effect labels (§9) shipped to `main` between
2026-05-13 and 2026-05-27.

AI boundary markers (§1) now live on all nine compatibility roots and GET/POST
route dispatch files. The route contract inventory (§2) is checked by
`npm run lint:repo-guardrails routes`. Typed payload contracts (§3) cover task
launch, task-state, dedup evidence, audit gate, provider/static disagreement,
and fetcher metrics in both Python `TypedDict` and frontend JSDoc typedefs.

Four typed-contract candidates from §3 were deferred as follow-ups:
registry conflict card rows, safe-automation result rows, source-policy
recommendation/review rows, and desktop-local-data route payloads. All four
are deferrable — the registry conflict card (deeply nested, 25+ fields)
would be the largest single addition. The normalize functions and existing
Pydantic schemas serve as informal schema documentation in the interim.

The static-listing plugin fast-path extraction (§8) was deferred — marker
comments remain as architectural guidance.

Open Questions resolved:
- Route inventory lives in `tools/repo_health/bridge_route_inventory.py`
  (Python data module, checked by guardrail).
- `frontend/shared/types.js` stayed as a single unified JSDoc typedef file.
- `TypedDict` and Pydantic are used pragmatically: Pydantic for core data
  contracts (`src/core/schemas.py`), `TypedDict` for bridge boundary
  payloads, JSDoc for frontend shapes.

All acceptance criteria are met: compatibility roots remain thin, route
changes have clear frontend caller lists and verification lanes, large
report builders are split without changing output shape, no new dependencies
were introduced, and no public payload or persisted data contract was
changed unintentionally.

## Summary

Baluffo already has strong docs-first routing, compatibility-surface warnings, and targeted verification lanes. The remaining AI modification risk is concentrated in places where the code is correct but difficult to reason about safely:

```text
thin compatibility roots
+ handwritten route strings
+ dict-shaped payload contracts
+ large report/policy builders
+ long-running task lifecycle and storage authority flows
+ packaged desktop/update side effects
```

The goal of this plan is to make those boundaries easier to identify, type, search, and verify without changing product behavior and without adding dependencies.

## Current Repo Check

The audit found these recurring high-risk patterns.

### Compatibility Roots And Monkeypatch Surfaces

Files such as [`../../src/admin_bridge.py`](../../src/admin_bridge.py), [`../../src/jobs_fetcher.py`](../../src/jobs_fetcher.py), [`../../src/source_sync.py`](../../src/source_sync.py), [`../../src/source_discovery.py`](../../src/source_discovery.py), [`../../src/local_data_store.py`](../../src/local_data_store.py), [`../../src/packaged_desktop_smoke.py`](../../src/packaged_desktop_smoke.py), and [`../../src/ship/desktop_updater.py`](../../src/ship/desktop_updater.py) intentionally expose stable names while implementation lives in leaf modules.

Risk: an AI agent may treat the root file as the owning implementation, inline behavior into it, delete a patch seam, or import it from a narrow helper and create circular or compatibility failures.

Current good signals:

- [`../AI_ASSISTANT_GUIDE.md`](../AI_ASSISTANT_GUIDE.md) and [`../architecture-ai-map.md`](../architecture-ai-map.md) already identify many thin surfaces.
- [`../../src/jobs/common/__init__.py`](../../src/jobs/common/__init__.py) clearly states that it is a package marker only.

Remaining gap: the warning is mostly prose. The root files themselves do not consistently expose a compact "edit here instead" header or a machine-checkable boundary list.

### Bridge Routes And Frontend Payload Builders

Bridge route contracts span Python route handlers and vanilla JS callers:

- GET routes: [`../../src/bridge/routes/get_routes.py`](../../src/bridge/routes/get_routes.py)
- POST route family: [`../../src/bridge/routes/post_routes.py`](../../src/bridge/routes/post_routes.py), [`../../src/bridge/routes/post_routes_admin.py`](../../src/bridge/routes/post_routes_admin.py), [`../../src/bridge/routes/post_routes_local_data.py`](../../src/bridge/routes/post_routes_local_data.py), [`../../src/bridge/routes/post_routes_update.py`](../../src/bridge/routes/post_routes_update.py)
- Frontend API client: [`../../frontend/shared/api-client.js`](../../frontend/shared/api-client.js)
- Admin fetch task caller: [`../../frontend/admin/app/fetcher.js`](../../frontend/admin/app/fetcher.js)
- Jobs pipeline status caller: [`../../frontend/jobs/app/runtime/pipeline-controller.js`](../../frontend/jobs/app/runtime/pipeline-controller.js)
- Desktop local-data client: [`../../frontend/shared/local-data/desktop/api.js`](../../frontend/shared/local-data/desktop/api.js)

Risk: route path, request shape, response shape, busy-state, task-start, and log-polling behavior can drift independently. Some local-data frontend calls use relative route fragments under a prefixed base URL, so literal full-route searches can miss them.

Current good signals:

- [`../admin-bridge-api.md`](../admin-bridge-api.md) documents endpoint intent.
- `frontend/shared/api-client.js` centralizes many bridge fetch semantics.

Remaining gap: route names and payload types are not executable enough. There is no small, shared inventory that maps route path -> Python handler -> frontend caller -> verification lane.

### Task Launch, Lifecycle, And Storage Authority

[`../../src/bridge/task_launch_api.py`](../../src/bridge/task_launch_api.py) owns several concerns in one class:

- fetch preset payload parsing and CLI argument construction
- background fetch process launch
- active-run response behavior
- fetch lifecycle heartbeat and terminal closeout
- source-run SQLite mirroring and rollback
- jobs-feed SQLite mirroring and compatibility exports
- fetch-report archive and compaction

Risk: small changes can accidentally affect task liveness, current-run projection, report closeout, storage rollback, or frontend busy-state behavior.

Current good signals:

- [`../storage-contract.md`](../storage-contract.md) documents authority modes, rollback, WAL discipline, and export behavior.
- [`../admin-bridge-api.md`](../admin-bridge-api.md) documents task-state and task-live expectations.

Remaining gap: code boundaries are still named around implementation details rather than the compatibility decisions future editors must preserve.

### Large Evidence And Policy Builders

The largest high-risk report/policy files are:

- [`../../src/jobs/common/dedup_evidence_bundle_report.py`](../../src/jobs/common/dedup_evidence_bundle_report.py)
- [`../../src/bridge/registry_conflicts.py`](../../src/bridge/registry_conflicts.py)
- [`../../frontend/admin/render/ops-summary.js`](../../frontend/admin/render/ops-summary.js)

Risk: these files combine policy classification, diagnostic sampling, output shaping, and UI presentation. Most payloads are `dict[str, Any]`, `Mapping[str, Any]`, or generic JS objects, so renaming fields or changing semantics is easy to do without a type-level signal.

Current good signals:

- [`../DATA_CONTRACT.md`](../DATA_CONTRACT.md) documents many payload fields.
- [`../../src/core/schemas.py`](../../src/core/schemas.py) validates core job, saved-job, local-data, backup, and manifest rows.
- [`../../frontend/shared/types.js`](../../frontend/shared/types.js) documents core frontend job and saved-job shapes.

Remaining gap: dedup evidence, registry conflict rows, live task payloads, and Admin/Ops render inputs are not yet covered by small typed contracts.

### Source Discovery And Static Adapter Flows

High-risk discovery and static adapter flow files include:

- [`../../src/source_discovery/gamedevmap_active_dry_run.py`](../../src/source_discovery/gamedevmap_active_dry_run.py)
- [`../../src/source_discovery/web_search_candidates.py`](../../src/source_discovery/web_search_candidates.py)
- [`../../src/jobs/adapters/static_listing.py`](../../src/jobs/adapters/static_listing.py)

Risk: these modules coordinate staged audits, recovery artifacts, browser/HTTP fallback, probe evidence, candidate generation, and source-row shaping. AI agents can change a helper that looks local but affects source-policy evidence or discovery yield.

Current good signals:

- [`../scraping-pipeline.md`](../scraping-pipeline.md) and [`../adapter-plugin-inventory.md`](../adapter-plugin-inventory.md) route subsystem ownership.
- Static plugin migration work is already tracked separately in [`../archive/static-plugin-simple-runner-migration-plan.md`](../archive/static-plugin-simple-runner-migration-plan.md).

Remaining gap: stage-result shapes are mostly dict-shaped, and the long flow files do not consistently advertise which helpers are pure classifiers, mutating artifact writers, or external-network/runtime stages.

### Packaged Desktop And Updater Surfaces

High-risk packaged/release surfaces include:

- [`../../src/ship/desktop_app/_windows.py`](../../src/ship/desktop_app/_windows.py)
- [`../../src/ship/desktop_updater_install.py`](../../src/ship/desktop_updater_install.py)
- [`../../src/packaged_desktop_smoke.py`](../../src/packaged_desktop_smoke.py)
- [`../RELEASE.md`](../RELEASE.md)
- [`../testing.md`](../testing.md)

Risk: these files touch process ownership, Windows APIs, rollback snapshots, update handoff, relaunch verification, and release-critical smoke paths.

Current good signals:

- [`../testing.md`](../testing.md) lists the packaged rehearsal lanes.
- [`../RELEASE.md`](../RELEASE.md) documents update and rollback requirements.

Remaining gap: risky code paths are protected by tests and docs, but the code can still look like ordinary helper logic to an AI agent unless the local names and comments make side effects obvious.

## Goals

1. Make high-risk edit boundaries obvious from file names, local headers, and index routing.
2. Reduce route and payload drift between Python bridge code, frontend callers, and docs.
3. Add lightweight typing to dict-shaped contracts where it most improves edit safety.
4. Split the largest policy/report builders into named ownership slices without changing output shape.
5. Make long-running task lifecycle and storage authority changes easier to verify in narrow lanes.
6. Preserve current product behavior, public payload keys, persisted data, and compatibility exports.
7. Keep improvements dependency-free and compatible with the existing Python and vanilla JS stack.

## Non-Goals

- Do not add new Python or Node dependencies.
- Do not convert the frontend to TypeScript, React, Vite, or another framework.
- Do not remove compatibility roots unless a separate compatibility plan covers every caller and test patch seam.
- Do not change endpoint paths, payload field names, or persisted data shapes as part of a structural cleanup.
- Do not broaden this into source-policy behavior changes, dedup policy changes, storage migration work, or packaged release work.
- Do not use automated formatting or broad refactors that obscure behavior-preserving intent.

## Implementation Plan

### 1. Add Local AI Boundary Markers

Completed 2026-05-26 for the first safety slice. The highest-risk
compatibility roots and GET/POST route surfaces now carry compact local
AI-boundary headers. Keep future marker maintenance concise and focused on
ownership, caller searches, and the narrowest verification lane.

Add compact headers to the highest-risk compatibility roots and route surfaces:

- [`../../src/admin_bridge.py`](../../src/admin_bridge.py)
- [`../../src/jobs_fetcher.py`](../../src/jobs_fetcher.py)
- [`../../src/source_sync.py`](../../src/source_sync.py)
- [`../../src/source_discovery.py`](../../src/source_discovery.py)
- [`../../src/local_data_store.py`](../../src/local_data_store.py)
- [`../../src/packaged_desktop_smoke.py`](../../src/packaged_desktop_smoke.py)
- [`../../src/ship/desktop_updater.py`](../../src/ship/desktop_updater.py)
- [`../../src/bridge/routes/get_routes.py`](../../src/bridge/routes/get_routes.py)
- [`../../src/bridge/routes/post_routes.py`](../../src/bridge/routes/post_routes.py)

Each marker should state:

- what the file is allowed to own
- where new implementation logic should go instead
- what callers or frontend payload builders to search before changing signatures
- the narrowest relevant verification lane

Keep the marker short. It should prevent wrong edits, not duplicate the architecture map.

### 2. Maintain The Route Contract Inventory

Completed 2026-05-13. The dependency-free route inventory now lives in
`tools/repo_health/bridge_route_inventory.py`, and `npm run lint:repo-guardrails`
runs the `routes` group to catch handler/inventory/API-doc drift. Keep this
section as maintenance guidance for future route edits, not as new-build work.

The inventory should map:

- HTTP method
- route path
- Python handler module
- primary frontend caller or caller family
- contract doc owner
- focused verification lane

Current focus:

- `/tasks/run-fetcher`
- `/tasks/run-jobs-pipeline`
- `/tasks/run-jobs-pipeline-status`
- `/ops/task-state`
- `/ops/task-live/<taskType>`
- `/ops/fetch-report`
- `/ops/fetch-report/sources`
- `/registry/conflicts`
- `/registry/conflicts/auto-demote-safe`
- `/registry/conflicts/check-sources`
- `/desktop-local-data/*`
- `/sync/*`

Keep exceptions explicit for low-value diagnostics: internal routes should carry
an inventory rationale rather than being forced into the public API reference.

### 3. Add Lightweight Typed Payload Contracts

Started 2026-05-26 for the first safety slice. Shared live-task/task-state
Python `TypedDict` contracts and frontend JSDoc typedefs now cover the first
bridge/frontend boundaries. Continue this section incrementally; do not convert
the advisory contracts into runtime validation unless a narrower behavior plan
requires it.

Continued 2026-05-26 with advisory dedup evidence and audit-gate Python
contracts plus matching Admin/Ops JSDoc contracts. The full dedup builder split
remains pending.

Add narrow typing where it reduces accidental field drift. Prefer `TypedDict`, dataclasses, existing Pydantic schemas, and JSDoc typedefs.

Candidate Python contracts:

- fetch task start request and response
- current task-state route row
- live task payload, event, work item, and progress shapes
- dedup audit gate detail rows
- provider/static disagreement rows
- registry conflict card and safe-automation result rows
- source-policy recommendation/review rows where Admin/Ops renders them

Candidate frontend contracts:

- Admin/Ops fetch report metrics input
- dedup evidence and audit gate input
- registry conflict card input
- task-live/task-state input
- desktop-local-data route payloads

Use the new types at boundary helper signatures first. Do not attempt to type every internal helper in the same slice.

### 4. Split Dedup Evidence Ownership

Completed 2026-05-26. The 3,653-line coordinator was split into five leaf modules
behind the two stable public entrypoints (`build_dedup_evidence`, `build_dedup_audit_gate`),
which remain in the coordinator file. A shared bundle module (`dedup_evidence_bundle.py`)
prevents circular imports and hosts the pure computation layer.

New modules under `src/jobs/common/`:

- `dedup_evidence_bundle.py` — shared low-risk computation helpers (source classes,
  URL parsing, identity analysis, tokenization, constant enums)
- `dedup_evidence_google_sheets.py` — Google Sheets role-bucket audit helpers
- `dedup_evidence_provider_static.py` — provider/static disagreement helpers
- `dedup_evidence_merge.py` — merge-example and non-primary merge gate helpers
- `dedup_evidence_audit_gate.py` — final audit-gate detail assembly helpers

The coordinator file (`reporting_dedup_evidence.py`) dropped from 3,653 lines to
1,133 lines and retains only the two public entrypoints, `_job_summary`, and the
review queue / cause helpers that need cross-module summary fields.

Acceptance guard verified: the final `dedupEvidence` payload remains byte-contract
compatible (123 dedup tests, 181 admin tests, 310 bridge tests all pass).

Refactor [`../../src/jobs/common/dedup_evidence_bundle_report.py`](../../src/jobs/common/dedup_evidence_bundle_report.py) behind the existing public entrypoints:

- keep `build_dedup_evidence(...)` stable
- keep `build_dedup_audit_gate(...)` stable
- extract provider/static disagreement helpers
- extract Google Sheets role-bucket audit helpers
- extract merge-example and non-primary merge gate helpers
- extract final audit-gate detail assembly helpers

Acceptance guard: the final `dedupEvidence` payload remains byte-contract compatible except for intentionally documented additive fields.

### 5. Split Registry Conflict Ownership

Completed 2026-05-26. The 3,600-line coordinator was split into four leaf modules
behind the three stable public entrypoints (`derive_registry_conflict_queue`,
`load_registry_conflicts_payload`, `apply_registry_conflict_safe_demotions`).

New modules under `src/bridge/`:

- `registry_conflicts_row.py` — all constants, row classification, URL/identity
  analysis, source state merge, adjudication helpers, audit builders, and
  `_compare_registry_rows`
- `registry_conflicts_automation.py` — conflict triage/review, all 11
  `_analyze_*` safe automation functions, blocker/eligibility helpers
- `registry_conflicts_demotions.py` — safe demotion state management and
  mutation targets (`_apply_*_targets`)
- `registry_conflicts_summary.py` — summary/cache payload assembly including
  `summarize_registry_conflicts_payload` and cache helpers

The coordinator file (`registry_conflicts.py`) dropped from 3,600 lines to 446
lines and retains only the three public entrypoints. All SAFE_AUTO_DEMOTE_*
constants are defined in module 1 and re-exported by the coordinator.

Import DAG (no cycles): coordinator → modules 1/2/3; module 2 → module 1;
module 3 → module 1/2; module 4 → module 1.

Acceptance guard verified: 77 registry conflict + 310 bridge + 181 admin tests
all pass. `/registry/conflicts` and `/registry/conflicts/auto-demote-safe`
routes preserve existing payload shape and reversible behavior.

Refactor [`../../src/bridge/registry_conflicts.py`](../../src/bridge/registry_conflicts.py) behind the existing public entrypoints:

- keep `derive_registry_conflict_queue(...)` stable
- keep `load_registry_conflicts_payload(...)` stable
- keep `apply_registry_conflict_safe_demotions(...)` stable
- extract conflict row normalization and family-card comparison
- extract safe automation eligibility analysis
- extract safe automation mutation/apply helpers
- extract report/audit payload assembly

Acceptance guard: `/registry/conflicts` and `/registry/conflicts/auto-demote-safe` keep their existing route payload shape and reversible behavior.

### 6. Narrow Task Launch Responsibilities

Completed 2026-05-26. The 2,861-line coordinator was split into five leaf modules
behind the two stable public entrypoints (`start_fetcher_task`,
`start_jobs_bootstrap_task`). Coordinated alongside §4 and §5 completion.

New modules under `src/bridge/`:

- `task_launch_fetcher_args.py` — fetcher CLI argument parsing
- `task_launch_source_runs.py` — source-run SQLite mirror, rollback, archive
- `task_launch_jobs_feed.py` — jobs-feed SQLite mirror and export
- `task_launch_bootstrap_storage.py` — bootstrap storage snapshot/restore
- `task_launch_fetch_lifecycle.py` — fetch lifecycle watch with context object

The coordinator dropped from 2,861 to ~2,300 lines and retains the two public
entrypoints, `run_background_script`, packaged smoke helpers, and bootstrap
lifecycle watch.

All modules use leaf-owned context objects (no coordinator import) and the
import DAG is cycle-free.

Acceptance guard verified: 310 bridge tests + 181 admin tests + 28 task
launch tests all pass.  `suite_contract_policy.py` updated to assert
architecture in both coordinator and leaf modules.

### 7. Partition Admin Ops Rendering

Completed 2026-05-26. The 2,099-line `ops-summary.js` coordinator was split
into three leaf modules behind the five stable public entrypoints.

New modules under `frontend/admin/render/`:

- `ops-summary-dedup.js` — dedup gate, audit, review, dedup-lists
- `ops-summary-provider-static.js` — provider/static disagreement rows
- `ops-summary-source-policy.js` — source-health/coverage/cleanup

The coordinator dropped from 2,099 to 798 lines and retains all five
exports plus generic section builders.  All payload-specific formatters
live in leaf modules.

Acceptance guard verified: `npm run test:frontend:unit` → 567 frontend
unit tests pass (0 failures).  Import DAG cycle-free.

### 8. Label Discovery And Static Adapter Flow Stages

Completed 2026-05-26 for the first safety slice.  AI boundary markers
(pure / mutation / network / orchestration / registry) added to all ~144
functions across the three highest-risk discovery and static-adapter
files.  Three small, stateless leaf modules extracted where the helper
groups have no dependency on the orchestrator:

New modules under `src/source_discovery/`:

- `gamedevmap_rejection.py` — rejection row formatting helpers
- `gamedevmap_rerun.py` — rerun selection/prune helpers
- `web_search_config.py` — web-search config reader helpers

The static-listing plugin fast-path extraction was deferred — a subtle
runtime issue with plugin registry resolution surfaced during testing.
Marker comments remain as architectural guidance for future extraction.

Acceptance guard verified: 629 discovery + static-adapter tests pass.
Ruff, gitleaks, line-budget, and all repo guardrails pass.

### 9. Add Packaged Desktop Risk Labels And Verification Hooks

Completed 2026-05-27. Side-effect labels added to three files: `_windows.py` (6
process ownership and stale runtime reclaim comments), `_linux.py` (6 mirror
comments with platform-appropriate wording), and `desktop_updater_install.py`
(1 install mutation comment).  Only truly non-obvious side effects commented;
functions with clear names (e.g. `_windows_api_terminate_process_by_pid`,
`_copy_install_snapshot`, `_verify_target_startup`) left unlabeled.

Verification via `npm run lint:repo-guardrails` (all 9 groups pass); relevant
rehearsal lanes are `npm run test:frontend:packaged:orphan-reclaim-rehearsal`,
`npm run test:frontend:packaged:browser-job-rehearsal`, and
`npm run test:frontend:packaged:update-rehearsal`.

For packaged desktop and updater code, prefer explicit side-effect names over generic helper names:

- process ownership
- rollback snapshot
- install mutation
- relaunch verification
- stale runtime reclaim
- startup readiness proof

Add local comments only where Windows API or updater side effects are non-obvious.

Acceptance guard: changes to these files use the relevant packaged rehearsal lane from [`../testing.md`](../testing.md).

## Suggested Sequencing

1. Route contract inventory and local AI boundary markers.
2. Typed payload contracts for task-live/task-state and `/tasks/run-fetcher`.
3. Dedup evidence split. **Done 2026-05-26.**
4. Registry conflict split. **Done 2026-05-26.**
5. Task launch extraction. **Done 2026-05-26.**
6. Admin Ops render partition. **Done 2026-05-26.**
7. Discovery/static stage labels and limited extraction. **Done 2026-05-26.**
8. Packaged desktop local labels and side-effect naming cleanup. **Done 2026-05-27.**

This order makes later refactors safer by first improving searchability and route/payload visibility.

## Verification Matrix

| Change area | Minimum verification |
|---|---|
| Docs-only update to this plan | No code tests required; inspect links and index entry |
| AI boundary comments only | `npm run lint:repo-guardrails` if comments affect guarded files |
| Route inventory or route contract tests | focused route inventory test plus `python -m pytest tests/admin/ -q` when bridge routes move |
| `/tasks/run-fetcher` payload or launch parsing | `python -m pytest tests/admin/test_admin_bridge_task_launch.py -q` and nearest frontend unit test |
| Task-state/task-live payload typing | `python -m pytest tests/admin/ -q` plus `npm run test:frontend:unit` when frontend view models change |
| Dedup evidence split | focused dedup tests under `tests/test_jobs_dedup_*.py` and fetch report normalization tests | **Verified 2026-05-26: 123 dedup tests, 181 admin tests, 310 bridge tests all pass.** |
| Registry conflict split | focused registry conflict/Admin route tests under `tests/admin/` |
| Admin Ops rendering split | `npm run test:frontend:unit` |
| Static adapter/discovery flow stage extraction | nearest `tests/jobs_static/` or `tests/source_discovery/` slice |
| Packaged desktop/updater naming or flow changes | matching packaged rehearsal lane from [`../testing.md`](../testing.md) | **Done 2026-05-27: side-effect labels added to `_windows.py`, `_linux.py`, `desktop_updater_install.py`.** |

For compatibility root changes, run `npm run test:refactor:changed`.

## Acceptance Criteria

- Future AI/human maintainers can identify the owning file for a high-risk edit in one or two searches.
- Route changes have an obvious frontend caller list and focused verification lane.
- New high-risk payload fields are represented in docs and at least one typed boundary.
- Large report builders are smaller without changing public payload shape.
- Compatibility roots remain thin and documented.
- No new dependencies are introduced.
- No persisted data contract, public job text, route path, release behavior, or compatibility export changes unintentionally.

## Open Questions (resolved)

- **Route inventory format:** Resolved — lives in `tools/repo_health/bridge_route_inventory.py` (Python data module, checked by `npm run lint:repo-guardrails routes`).
- **types.js split:** Resolved — kept as a single unified JSDoc typedef file under `frontend/shared/types.js`.
- **TypedDict vs Pydantic:** Resolved — both used pragmatically: Pydantic for core data contracts (`src/core/schemas.py`), `TypedDict` for bridge boundary payloads, JSDoc for frontend shapes.

## Notes

This plan is a safety and maintainability plan. It should not be used as permission to change behavior in dedup, registry automation, discovery, storage authority, or packaged update flows. Behavior changes need their own narrower plan or task.

The archive preserves the full risk audit, implementation record, and deferred follow-up tracking. For current AI editing guidance, start with [`docs/AI_ASSISTANT_GUIDE.md`](../AI_ASSISTANT_GUIDE.md) and [`docs/architecture-ai-map.md`](../architecture-ai-map.md).
