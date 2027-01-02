# AI Assistant Guide - Baluffo Repository

> - **Status:** Active
> - **Use this when:** starting a code task, choosing edit boundaries, or finding the right subsystem
> - **Canonical for:** task routing, minimal read order, common repo misconceptions, and AI editing rules
> - **Not canonical for:** data contracts, endpoint payloads, or deep subsystem ownership detail
> - **Then inspect:** [`architecture-ai-map.md`](architecture-ai-map.md) for task-to-files routing, plus one matching contract or workflow doc
> - **Last updated:** 2027-01-02 (folded AI coder setup into navigation tooling and Serena sections)

Read this first. Then load only the smallest additional docs needed.

## What this repo is

Baluffo is a local-first game jobs aggregator with four main surfaces:

1. Frontend: plain HTML/CSS/JS ES modules (`jobs.html`, `saved.html`, `admin.html`)
2. Backend: Python for fetching, discovery, sync, and the local HTTP bridge
3. Desktop: Windows packaging/runtime that launches the site and bridge locally
4. Container: one same-origin UI/API service for self-hosted LAN deployments

This is not a React/Vite app and not a cloud backend.

## Read order

1. This guide
2. [`architecture-ai-map.md`](architecture-ai-map.md) only when you need task-to-files routing, ownership detail, or compatibility-surface classification
3. One matching contract or workflow doc:
   - [`DATA_CONTRACT.md`](DATA_CONTRACT.md)
   - [`admin-bridge-api.md`](admin-bridge-api.md)
   - [`fetcher-runtime-contracts.md`](fetcher-runtime-contracts.md)
   - [`testing.md`](testing.md)
   - [`LOCAL_SETUP.md`](LOCAL_SETUP.md)
4. [`AGENTS.md`](../AGENTS.md) only for repo guardrails and prompt-routing rules

Do not load archive docs by default. Retired cleanup/refactor detail now lives primarily in git history; the active routing docs are the primary source for current ownership.

## Docs-First Boundaries

Baluffo is docs-first, not docs-only. Start with the smallest authoritative doc set, then read code for executable detail, verification, or when the docs do not own the question.

Canonical docs are authoritative only for the surface they declare. Use routing docs for edit location, contract docs for stable payload or API shape, workflow docs for maintenance process, and the codebase for implementation detail outside those declared surfaces.

If Serena memory and repo docs ever diverge, the repo docs stay canonical.

After a long live-hotfix or release patch cycle, pause before continuing direct improvements. Check whether repo docs, Basic Memory, and local skills now encode the new workflow lessons; if the latest public desktop release is behind container-proven `main`, decide whether a desktop rollup release should be planned before more feature work. After a public shared desktop/container release, update stale `current-focus` memory, push the curated BaluffoMemory repo, and verify local release skills still point agents at the current release closeout checklist.

Baluffo-specific Codex skills are project-scoped under `.agents/skills/`. Keep Baluffo workflow skills there so they travel with this repository instead of installing them as user-global skills.

## Common Wrong Assumptions

| Wrong assumption | Reality |
|------------------|---------|
| Frontend is React/Vue | Vanilla ES modules, no framework |
| `src/admin_bridge.py` is the place for new logic | Prefer `src/bridge/*.py`; `src/admin_bridge.py` stays a thin compatibility surface |
| `src/bridge/routes/get_routes.py` owns GET route behavior | It is now a thin public delegator; add or change GET route behavior in the matching `src/bridge/routes/get_*.py` leaf |
| Bridge route leaves should type against `BridgeApi` | Route leaves use narrow capability protocols; repo guardrails block reintroducing full `BridgeApi` imports in route/server modules |
| `src/source_discovery.py` owns discovery implementation | It is a thin CLI surface over `src/source_discovery/*` |
| `src/jobs_fetcher.py` is where new pipeline logic belongs | Treat it as a thin CLI facade; new pipeline logic belongs in `src/jobs/*` |
| Desktop local data uses browser `localStorage` directly | Desktop mode uses the bridge-backed file store under `data/local-user-data/` |
| Container mode is the same as desktop mode | Container mode uses bridge-backed local data but disables desktop lifecycle, updater, host-browser open behavior, and `?desktop=1` navigation params |
| Bridge changes only need backend tests | Verify both Python backend and frontend/runtime callers as needed |
| UI selectors can be guessed | Use the per-surface tables under `frontend/shared/ui/tokens/` |
| Endpoint payloads can be assumed | Check [`admin-bridge-api.md`](admin-bridge-api.md) first |
| Dedup/reporting pressure has no known hotspot | The dedup evidence and lifecycle coordinators plus `registry_conflicts.py` were split into leaf modules (2026-05 through 2026-08-20), and the thin dedup/lifecycle coordinator modules were later removed; callers import the leaves directly |
| A local `_as_int` / `_safe_int` / `_coerce_int` is safer than the shared helper | `src/shared/utils.py` owns integer coercion. Use `int_or_default(value, default)`; do not re-implement it. 21 local copies were deleted in favour of it, and every one of them was missing `except OverflowError`, so `float("inf")` escaped as an uncaught `OverflowError` (`int(float("inf"))` raises `OverflowError`, which is **not** a `ValueError`) |
| A registry row means the board delivers openings | Registration is not delivery. A board delivers only when a fetch run keeps a non-zero count of its openings — measure from a real isolated fetch (local-only); see the `baluffo-coverage-delivery` skill |
| An adapter absent from the fetch report is missing | Prove absence in `DEFAULT_SOURCE_LOADER_NAMES`, `registry_entries(<adapter>)`, and `adapterTimings` first — the report samples and omits families that never dispatched. Workday was "missing" while present in all three |
| A zero from the discovery probe means the board has no jobs | The probe signal is positive-only; a zero means nothing at all. Absence requires the rendered path or a real fetch, with a known-good control board in the same run |
| A board's registry id or studio label identifies it | Identity is **host + tenant**, compared case-insensitively; the registry lowercases path segments. Keying on the id string or studio label suppressed 64 curated boards as cross-tenant "duplicates" |

## Focused Checks Before Local Rehearsal

These are the focused unit and syntax checks to run first. They are not the whole verification, and they are never release proof for pipeline, fetch, startup cleanup, finalize, or UI changes: those paths also require the real local run from source in an isolated data folder described in [`testing.md`](testing.md) (`Local rehearsal before release`). Unit tests always run for every change.

| Change area | Focused check |
|-------------|----------------|
| Frontend syntax/wiring | `node --check frontend/jobs/app.js`; then run the real web app rehearsal for UI changes |
| Bridge changes | Start with the focused route/service tests, then `python -m pytest tests/admin/ -q`; run route inventory/guardrails when route ownership moves, and run the real web app rehearsal for visible route/UI changes |
| Container changes | `python -m pytest tests/bridge/test_container_runtime.py -q` plus targeted frontend unit checks from [`testing.md`](testing.md); then run the changed path locally from source |
| Pipeline/fetcher | `python -m pytest tests/test_jobs_fetcher_*.py -q`; then run the real pipeline or fetch rehearsal with `--output-dir` |
| Jobs helper consolidation | For `_as_list`, `_as_dict`, and `_as_dict_rows`, first verify the jobs copies still share identical list/dict/drop-non-dicts semantics; bridge `_as_dict` helpers are not identical |
| Integer coercion | `python -m pytest tests/test_shared_utils_coercion.py -q` — covers nan/inf/Decimal/bool/str handling and holds the no-new-unsafe-helper ratchet |
| Duplicated function bodies | `python tools/repo_health/repo_guardrails.py --group duplication` (blocking; `DUP_GATE_ENFORCING` in `repo_guardrails.py` is `True`) |
| Tracked-source line budget | `python tools/repo_health/repo_guardrails.py --group loc` — fails on any area growing past `loc_baseline.json` **and** on any shrink left un-ratcheted; use `python tools/repo_health/loc_budget.py --report` for the area table, `--update` to ratchet after an intentional reduction |
| Linux Python tests | `npm run test:py:linux` |
| Linux frontend tests (local-only; no workflow runs it) | `npm run test:frontend:linux` |
| Full verification | `npm run verify` |
| Coverage/delivery claims | Load `.agents/skills/baluffo-coverage-delivery/SKILL.md`, then measure with a real isolated fetch — local-only, tens of minutes |
| Pipeline, fetch, startup cleanup, finalize, or UI change | Focused check above, then the real local rehearsal in [`testing.md`](testing.md) (`Local rehearsal before release`) with an isolated data folder and real output checked; unit tests alone are not enough |

## Codex In-App Browser Visual QA

Use Codex's built-in Browser plugin and in-app browser for Baluffo visual QA, screenshots, interaction, console/network inspection, and Developer-mode/CDP debugging. Do not configure Chrome DevTools MCP, `@playwright/mcp`, or standalone Playwright automation for Codex browser inspection in this repo.

For visual inspection in the Codex in-app browser, use the bridge-backed desktop runtime instead of a bare static server. From the repo root:

```powershell
python tools/dev_site_server.py --port 8080 --directory .
python src/admin_bridge.py --port 8877 --data-dir _out/local-rehearsal/web
```

Then navigate the in-app browser to the page with the desktop bridge parameters:

```text
http://127.0.0.1:8080/saved.html?desktop=1&bridgePort=8877&bridgeHost=127.0.0.1
```

If the in-app browser shows `ERR_CONNECTION_REFUSED` for `127.0.0.1:8080`, the site process is not running. If Saved loads but shows profile restore/sign-in instead of saved rows, the admin bridge on `8877` is not running or the page was opened without the desktop query parameters. Confirm both ports before debugging UI code:

```powershell
Test-NetConnection 127.0.0.1 -Port 8080
Test-NetConnection 127.0.0.1 -Port 8877
```

## Repository Navigation Tooling

These are contributor-local helpers for AI-assisted repo work. They are not Baluffo runtime,
packaging, release, Python, Node, CI, or pre-commit dependencies.

Start with the environment smoke check when setup, drift, or IDE behavior is suspect:

```bash
python scripts/ai_env_check.py --smoke                   # add --json for machine-readable output
python scripts/ai_env_check.py --smoke --check-updates # also check Serena against PyPI
```

It reports Python, Node, npm, Serena, both Basic Memory launch shapes (it warns when
`uvx basic-memory@latest` and the PATH install disagree), lockfiles, local dependency
folders, the `.venv` interpreter, Git hooks, the toolbelt, Playwright, and WSL path
problems. Check, install, or smoke-test the contributor toolbelt when it is missing or stale:

```bash
python scripts/toolbelt_check.py
python scripts/toolbelt_check.py --install
python scripts/toolbelt_check.py --smoke
```

Default to the narrowest deterministic tool:

- Use Serena for symbol-aware code reads/edits inside the repo: `get_symbols_overview` before opening an unfamiliar file, `find_symbol` for a known definition, and `find_referencing_symbols` before changing a signature. If the tools are unavailable, say so once and fall back to `rg`.
- Use `rg` for text search and `fd` for file discovery before falling back to shell-native search.
- Use `ast-grep` for structural code queries, `jq`/`yq` for structured data, and `bat` for targeted line previews.
- Use `tokei` for a one-command codebase composition overview.
- Avoid broad repo packers, context generators, and token telemetry tools by default; they can increase token waste and drift when a targeted search would answer the question.

| Tool | Default use | Boundary |
|------|-------------|----------|
| Serena | Symbol-aware navigation, references, declarations, diagnostics, and refactor support | Required code-intelligence MCP; keep contributor-local install current; repo docs and source remain canonical |
| `rg` | Fast deterministic text search | Default text-search primitive for agents |
| `fd` | Fast file discovery | Prefer over `find` for agent and human repo navigation |
| `bat` | Focused previews with line numbers and ranges | Use after the relevant file or region is known |
| `jq` | Focused JSON inspection | Prefer before reading full config or data files |
| `yq` | Focused YAML/TOML/XML inspection (jq syntax) | Prefer before reading full config or data files |
| `ast-grep` | Syntax-aware structural search for Python, JS/TS, HTML, JSON, and YAML | Use when code shape matters more than exact text |
| `tokei` | Codebase line-count and composition stats | One-command overview of language/code distribution |
| `git grep` | Git-tracked-file-only search | Use when ignored or untracked files must be excluded |

Optional task-specific helper:

| Tool | Use it when | Boundary |
|------|-------------|----------|
| `mlr` | You need focused CSV/TSV/JSONL filtering, sorting, or column inspection | Install only for tabular-data tasks; do not make it a session-start requirement |

Do not use broad repo packers or context generators such as `repomix`, `gitingest`, or `code2prompt` by default. Do not use token/cost telemetry tools such as `ccusage` or `scc` as a substitute for targeted repo inspection. Use them only when the task explicitly needs a bounded context bundle or usage audit.

Linux (apt-based) toolbelt install:

```bash
sudo apt install -y ripgrep fd-find bat jq yq tokei
mkdir -p ~/.local/bin
ln -sf $(which fdfind) ~/.local/bin/fd
ln -sf $(which batcat) ~/.local/bin/bat
npm install -g @ast-grep/cli
```

Ensure `~/.local/bin` is in your PATH.

macOS (Homebrew) toolbelt install:

```bash
brew install ripgrep fd bat jq yq ast-grep tokei
```

Optional Windows toolbelt install, with package IDs checked through `winget search` on 2026-06-01:

```powershell
winget install -e --id BurntSushi.ripgrep.MSVC
winget install -e --id sharkdp.fd
winget install -e --id sharkdp.bat
winget install -e --id jqlang.jq
winget install -e --id MikeFarah.yq
winget install -e --id ast-grep.ast-grep
winget install -e --id XAMPPRocky.Tokei
```

Verify availability after install, restarting the shell first if a newly installed command is not found:

```bash
rg --version && fd --version && bat --version && jq --version && yq --version
ast-grep --version && tokei --version
python scripts/toolbelt_check.py --smoke
```

Fresh clone setup (Windows native or WSL) from the repo root installs dependencies and hooks:

```bash
npm ci
python -m pip install -r requirements-lock.txt
python -m pip install -r requirements-test.txt
python scripts/install_git_hooks.py
```

Use the Windows clone (`C:\Users\Andrea\Documents\GitHubRepository\Baluffo`) for
Windows packaging, desktop smoke, and IDE work. Use the WSL clone (`~/code/Baluffo`)
for TUI tools and Linux validation; activate its venv (`source .venv/bin/activate`)
and avoid day-to-day work from `/mnt/c/...`. If `winget` installs a tool but direct
commands still fail, restart the shell first; the checker searches known Winget
package directories. With `uv` in WSL, sync instead:

```bash
uv pip sync requirements-lock.txt
uv pip install -r requirements-test.txt
```

Baluffo-specific examples:

```bash
rg -n "desktop-local-data" frontend src tests
fd -e py tests src
ast-grep --lang py --pattern '$OBJ.$METHOD($$$ARGS)' src tests
jq '.scripts | keys' package.json
yq '.repos[].hooks[].id' .pre-commit-config.yaml
bat --style=numbers --line-range 60:110 docs/AI_ASSISTANT_GUIDE.md
git grep -n "desktop-local-data" -- frontend src tests
tokei src/ frontend/ --sort=code
python tools/repo_health/generate_system_map.py --output .tmp/system-map.json
```

Optional tabular-data example when `mlr` is installed:

```bash
mlr --icsv head -n 5 tests/fixtures/gamedevmap_data.csv
```

`tools/repo_health/generate_system_map.py` is an optional broad-orientation helper for AI coders. Use it only when you need a compact generated view of page surfaces, task flows, bridge routes, runtime evidence files, and high-risk areas. Its output is advisory; `AGENTS.md`, this guide, `architecture-ai-map.md`, contract docs, source, and tests remain canonical.

## Serena Session Preflight (for new client sessions)

Serena is the required code-intelligence MCP. Clients launch it through `uvx`, so the
check is that `uvx` resolves it; there is no global `uv tool install` step:

```bash
uvx -p 3.13 --from "serena-agent@latest" serena --version
```

`uvx` resolves `serena-agent@latest` on each launch, so an update is the next client
launch. Follow [`../tools/mcp/SERENA.md`](../tools/mcp/SERENA.md) for client
registration and repo-local health checks.

When starting a new Codex/OpenCode assistant session against this repo:

1. Confirm Serena MCP tools are available to the client.
2. Run Serena `get_current_config`.
3. If it reports no active project, run `activate_project` for `Baluffo`.
4. Re-run `get_current_config` and verify `typescript` + `python` appear in language list.
5. Run a fast JS symbol overview check in one file to ensure tooling is healthy.
6. If setup drift is suspected, run `python scripts/ai_env_check.py --smoke --check-updates`.

This keeps language indexing from being a blocker before touching code.

### Continuity Closeout

Before ending a session that wrote Basic Memory notes, run `python scripts/ai_env_check.py` and confirm
the `memory_vault` line reads `clean and pushed`. A `WARN` there means notes were written but never
committed or pushed — they are invisible to every other machine and a routine `git clean` destroys them.
See [`../tools/mcp/BASIC_MEMORY.md`](../tools/mcp/BASIC_MEMORY.md) for the full closeout checklist.

See [`testing.md`](testing.md) for the full verification matrix.

## AI Editing Rules

- Load minimal context; start narrow.
- Prefer leaf modules over composition roots.
- `src/jobs/common/__init__.py` is a package marker only.
- `_runtime.facade()` is retired and should not be recreated.
- Thin compatibility surfaces include their exported names and monkeypatch/root patch seams, not only their file boundaries or line budgets.
- Update implementation, schemas, tests, and docs together when contracts or workflow move.
- When the task is documentation maintenance or doc ownership, follow [`DOCS_WORKFLOW.md`](DOCS_WORKFLOW.md).
- Archive notes and git history are supporting context, not default routing sources.

### AI Operating Boundaries

- Use Serena for repo/code navigation and symbol-aware inspection; use Basic Memory only for continuity, handoff, recurring gotchas, current focus, and stale-memory correction.
- At the start of any non-trivial Baluffo task, search/read relevant Basic Memory notes for current focus, recent handoffs, recurring gotchas, or stale-memory corrections before planning edits.
- At closeout, decide whether to update Basic Memory. Update it when the task changes future-session context, creates or resolves a recurring gotcha, changes current focus, records a durable decision, or corrects stale memory.
- Verify memory claims against repo files before acting, and do not let external memory override source, tests, docs, or `AGENTS.md`.
- Do not add a new MCP, tool, or plugin until the failure mode is clear and the existing Serena/Basic Memory setup is insufficient.
- Keep narrow tasks narrow; do not broaden a bug fix into a refactor or cross more than one subsystem boundary without a short edit plan.
- One logical change per commit: code, its tests, and matching docs stay together, and the diff is reviewed before committing. Do not bundle unrelated fixes or features into the same commit or release.
- Release in small batches. Each batch is tested locally on its own and released on its own; do not dump a large batch into one release.
- Unit tests always run for every change.
- For any pipeline, fetch, startup cleanup, finalize, or UI change, run the real task locally from source with an isolated data folder and check the real output before release. Focused unit tests and the narrowest check are not sufficient for those paths. No copy of live data is needed: a real fetch gets real jobs. See [`testing.md`](testing.md) (`Local rehearsal before release`).
- The Umbrel host is never a test bench. Use it only for the deployed check after release.
- No new feature, screen, Runs/Operations row, field, or other visible change without Andrea's explicit approval.
- Keep the thread's `.state/STATE-<thread>.md` current at milestones, copying the shape from `.agents/STATE.template.md`.
- Do not create a parallel workflow unless the old workflow is removed or intentionally preserved as compatibility.
- For implementation changes, run the focused unit tests plus any required real local rehearsal from [`testing.md`](testing.md) before claiming completion. "Narrowest" means the smallest useful first check, not the whole verification. If verification cannot run, state why and name the next command.
- Do not claim a behavior is fixed from inspection alone when a relevant test or syntax check exists, and do not hide partial failures behind a broad success summary.
