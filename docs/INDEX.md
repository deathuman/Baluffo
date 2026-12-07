# Documentation Index

> - **Status:** Active
> - **Use this when:** choosing the smallest authoritative doc set for a coding, debugging, or maintenance task
> - **Canonical for:** wiki routing, doc discovery, and the default AI read path
> - **Not canonical for:** payload details, route contracts, or subsystem implementation behavior
> - **Then inspect:** [`AI_ASSISTANT_GUIDE.md`](AI_ASSISTANT_GUIDE.md), [`architecture-ai-map.md`](architecture-ai-map.md), and one matching contract or workflow doc
> - **Last updated:** 2026-12-07 (added fetch-report-diagnostics.md; replaced per-file plan/snapshot/archive tables with folder routing)

Use this page as the wiki home: start here, load the minimum active docs you need, and use git history for old cleanup and refactor detail. This page routes; it does not record evidence or history. Dated records live in [`snapshots/`](snapshots/) and are cited by the doc that owns the topic; generated artifacts live in `_out/` and are never documentation.

For AI coding tasks, start with [`AI_ASSISTANT_GUIDE.md`](AI_ASSISTANT_GUIDE.md) and add [`architecture-ai-map.md`](architecture-ai-map.md) only when you need file routing, ownership, or compatibility-surface classification.

## Start Here

| Document | Role | Use it when |
|----------|------|-------------|
| [`README.md`](../README.md) | Product overview | You need the product summary, top-level structure, and quick start |
| [`AI_ASSISTANT_GUIDE.md`](AI_ASSISTANT_GUIDE.md) | **AI entrypoint** | You are an AI coder and need read order, guardrails, and edit routing |
| [`AI_CODER_SETUP.md`](AI_CODER_SETUP.md) | AI environment setup | You are preparing Windows, WSL, or Linux tooling for AI-assisted work |
| [`architecture-ai-map.md`](architecture-ai-map.md) | **Architecture map** | You need system boundaries, task-to-file routing, and compatibility surfaces |
| [`../AGENTS.md`](../AGENTS.md) | Workflow guardrails | You need repo-specific editing discipline and validation habits |
| [`../.agents/skills/`](../.agents/skills/) | Repo-local workflow skills | You need the Baluffo workflow skills for a named recurring task |

## Compatibility Surfaces

Compatibility roots are entrypoints or shims only. The root-to-leaf routing table is owned by [`architecture-ai-map.md`](architecture-ai-map.md). This index intentionally does not duplicate that table.

## Canonical Contracts

| Document | Authority | Canonical for |
|----------|-----------|---------------|
| [`DATA_CONTRACT.md`](DATA_CONTRACT.md) | **Canonical contract** | Data structures across pipeline, bridge, frontend, and local saved data |
| [`fetch-report-diagnostics.md`](fetch-report-diagnostics.md) | **Canonical contract** | Fetch-report diagnostic breakdowns, coverage/review artifacts, quality-gate counters, and size guardrails |
| [`admin-bridge-api.md`](admin-bridge-api.md) | **Canonical contract** | Admin Bridge endpoints and request/response routing |
| [`fetcher-runtime-contracts.md`](fetcher-runtime-contracts.md) | **Canonical contract** | Fetcher presets, runtime files, and fetch execution |
| [`sync-contract.md`](sync-contract.md) | **Canonical contract** | Source-sync snapshot shape and release-path notes |
| [`storage-contract.md`](storage-contract.md) | **Canonical contract** | Storage authority boundaries, SQLite/WAL discipline, and migrations |
| [`game-studios-sheet.md`](game-studios-sheet.md) | Narrow contract | Google Sheet input for the game-studios directory funnel |

## Subsystem Deep Dives

| Document | Scope | Use it when |
|----------|-------|-------------|
| [`testing.md`](testing.md) | Verification strategy | You need the narrowest relevant tests, fixtures, or test-to-source mapping |
| [`startup-probe-architecture.md`](startup-probe-architecture.md) | Startup architecture | You are changing packaged startup timing, launcher traces, or probe policy |
| [`scraping-pipeline.md`](scraping-pipeline.md) | Scraping and browser fallback | You are working on adapters, the browser queue, extraction, or discovery probes |
| [`adapter-plugin-inventory.md`](adapter-plugin-inventory.md) | Source adapter inventory | You are adding or changing a source family, plugin, or loader path |
| [`LOCAL_SETUP.md`](LOCAL_SETUP.md) | Local runtime and setup | You need storage modes, sign-in semantics, backup/restore, or local-data routing |
| [`measurement-methods.md`](measurement-methods.md) | Measurement methods | You are making or checking a performance, LOC, dead-code, or duplication claim |
| [`WSL_SETUP.md`](WSL_SETUP.md) | WSL development environment | You are running Baluffo from WSL2 or need WSL daily commands |

## Operational / Process Docs

| Document | Scope | Use it when |
|----------|-------|-------------|
| [`DOCS_WORKFLOW.md`](DOCS_WORKFLOW.md) | Documentation maintenance | You are deciding where docs belong, updating docs, or adding a page |
| [`RELEASE.md`](RELEASE.md) | Build and release | You are changing packaging, versioning, release flow, or artifacts |
| [`TROUBLESHOOTING.md`](TROUBLESHOOTING.md) | Debugging help | You are investigating a known issue or a common failure mode |
| [`source-policy-runbook.md`](source-policy-runbook.md) | Operator runbook | You are validating discovery, fetch, soak, or source-policy readiness |
| [`environments.md`](environments.md) | Environments | You are choosing source-sync auth, staging/production separation, or write policy |
| [`test-reduction-policy.md`](test-reduction-policy.md) | Test reduction | You are deciding whether a test can be deleted or merged |
| [`CHANGELOG.md`](CHANGELOG.md) | Release log | You need the newest release notes and the unreleased section |
| [`../tools/mcp/INDEX.md`](../tools/mcp/INDEX.md) | MCP tooling index | You are choosing which MCP tooling doc to load |
| [`../tools/mcp/SERENA.md`](../tools/mcp/SERENA.md) | Serena setup | You are setting up the required Serena workflow |
| [`../tools/mcp/BASIC_MEMORY.md`](../tools/mcp/BASIC_MEMORY.md) | Basic Memory setup | You are setting up or maintaining continuity memory |
| [`COMMIT_TEMPLATE.md`](COMMIT_TEMPLATE.md) | Commit template | You are committing and want the repo's message template |
| [`plans/refactor-charter-template.md`](plans/refactor-charter-template.md) | Planning template | You are drafting a structured refactor proposal |

## Plans

Plans are temporary records, not reference pages: open work, deferred work, and closeouts awaiting deletion live in [`plans/`](plans/), one file per effort with its status line first. Load the folder only when the task is to work a plan, and delete a plan when its work lands.

## Quick Routing by Goal

| Your Goal | Start Here | Then Load |
|-----------|------------|-----------|
| Understand the repo quickly | [`AI_ASSISTANT_GUIDE.md`](AI_ASSISTANT_GUIDE.md) | [`architecture-ai-map.md`](architecture-ai-map.md) only if you need task-to-files routing |
| Change frontend behavior | [`AI_ASSISTANT_GUIDE.md`](AI_ASSISTANT_GUIDE.md) | [`architecture-ai-map.md`](architecture-ai-map.md), then the owning source files |
| Change bridge/API behavior | [`architecture-ai-map.md`](architecture-ai-map.md) | [`admin-bridge-api.md`](admin-bridge-api.md) |
| Change payload or schema shape | [`DATA_CONTRACT.md`](DATA_CONTRACT.md) | The related tests and owning runtime docs |
| Configure the recurring Jobs pipeline | [`admin-bridge-api.md`](admin-bridge-api.md) | [`DATA_CONTRACT.md`](DATA_CONTRACT.md), [`testing.md`](testing.md) |
| Add or refine task abort support | [`admin-bridge-api.md`](admin-bridge-api.md) | [`DATA_CONTRACT.md`](DATA_CONTRACT.md), [`storage-contract.md`](storage-contract.md), [`testing.md`](testing.md) |
| Run the right tests | [`testing.md`](testing.md) | [`architecture-ai-map.md`](architecture-ai-map.md) only if you need source ownership |
| Package or release | [`RELEASE.md`](RELEASE.md) | [`testing.md`](testing.md) |
| Update docs | [`DOCS_WORKFLOW.md`](DOCS_WORKFLOW.md) | This index, then the owning authoritative doc |
| Validate provider/static source policy | [`source-policy-runbook.md`](source-policy-runbook.md) | [`scraping-pipeline.md`](scraping-pipeline.md), [`DATA_CONTRACT.md`](DATA_CONTRACT.md) |
| Operate a container deployment | [`RELEASE.md`](RELEASE.md) | [`TROUBLESHOOTING.md`](TROUBLESHOOTING.md), [`admin-bridge-api.md`](admin-bridge-api.md), [`storage-contract.md`](storage-contract.md) |
| Fix Google Sheets title or company leaks | [`DATA_CONTRACT.md`](DATA_CONTRACT.md) | [`scraping-pipeline.md`](scraping-pipeline.md), [`testing.md`](testing.md) |
| Improve provider discovery coverage | [`scraping-pipeline.md`](scraping-pipeline.md) | [`source-policy-runbook.md`](source-policy-runbook.md), [`adapter-plugin-inventory.md`](adapter-plugin-inventory.md) |
| Diagnose desktop startup readiness | [`startup-probe-architecture.md`](startup-probe-architecture.md) | [`architecture-ai-map.md`](architecture-ai-map.md), [`storage-contract.md`](storage-contract.md) |
| Pick up deferred plan work | [`plans/`](plans/) | The plan file for that effort |

## Recommended AI read sequence

For most coding tasks, load only this minimal set:

1. [`AI_ASSISTANT_GUIDE.md`](AI_ASSISTANT_GUIDE.md)
2. [`architecture-ai-map.md`](architecture-ai-map.md) when you need file routing or subsystem boundaries
3. One canonical contract or workflow doc relevant to the task
4. [`testing.md`](testing.md) when you need verification commands, fixtures, or test layout
5. One subsystem deep dive only if needed

## Archive

Historical archive detail is intentionally trimmed for this personal project: [`archive/README.md`](archive/README.md) lists what was retired, and dated records stay in [`snapshots/`](snapshots/). Load either only when a task explicitly needs historical material, not for current behavior; git history holds the detail.
