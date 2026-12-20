# Contributing to Baluffo

## Quick start for contributors

1. **Start here:** Read [`docs/AI_ASSISTANT_GUIDE.md`](docs/AI_ASSISTANT_GUIDE.md) - the primary entry point for all code work
2. **Run setup:** For AI-assisted repo work, install `uv`, install Serena and Basic Memory, and configure Codex CLI or OpenCode using [`tools/mcp/SERENA.md`](tools/mcp/SERENA.md) and [`tools/mcp/BASIC_MEMORY.md`](tools/mcp/BASIC_MEMORY.md). Optionally install the local AI CLI toolbelt documented in [`docs/AI_ASSISTANT_GUIDE.md`](docs/AI_ASSISTANT_GUIDE.md). Then run `npm install && npm run setup:hooks`
3. **Make changes:** Create a branch, edit code, add tests
4. **Verify:** Unit tests always run for every change, and changed pipeline, fetch, startup cleanup, finalize, or UI paths also need a real local run:
   - `npm run test:py` - Python/backend unit tests
   - `npm run test:unit` - Frontend unit tests
   - For pipeline, fetch, startup cleanup, finalize, or UI changes, run the real task locally from source with an isolated data folder and check the real output before release; see [`docs/testing.md`](docs/testing.md) (Local rehearsal before release). Unit tests are not enough for these paths, and no live-data copy is needed.
   - `npm run verify` - Full verification for risky or broad changes
   - `npm run security:python` - Python dependency vulnerability audit after dependency changes
   - `npm run perf:py:timing` - Perf timing lane for slow-test visibility
   - `npm run perf:discovery:benchmark` / `npm run perf:startup:cold` - Discovery or packaged-startup perf checks when you touch those paths
   - For packaged startup architecture and command ownership, use [`docs/startup-probe-architecture.md`](docs/startup-probe-architecture.md)
5. **Refresh docs:** If commands, contracts, routing, edit boundaries, or process guidance changed, update the owning docs in the same change and use [`docs/DOCS_WORKFLOW.md`](docs/DOCS_WORKFLOW.md) for doc ownership and maintenance rules
6. **Lint:** `npm run lint:precommit:changed` before committing or pushing

## Process notes

- Update docs when commands, contracts, or routing change
- Add tests for new features in `tests/`
- Keep PRs focused and describe your changes clearly
- Run unit tests for every change; for pipeline, fetch, startup cleanup, finalize, or UI changes, also complete the real local rehearsal from `docs/testing.md` before release
- One logical change per commit, reviewed before committing; release in small batches, each tested locally and released on its own
- Do not add a new feature, screen, Runs/Operations row, field, or visible change without Andrea's explicit approval
- Never use the Umbrel host as a pre-release test bench; host checks happen after release only
- The pre-commit gate includes `gitleaks`; PRs and pushes fail when tracked or staged content appears to contain secrets
- Keep real local and release secrets out of tracked files; use `baluffo.config.local.json`, ignored packaged sync config files, environment variables, or GitHub encrypted secrets as appropriate
- Dependency vulnerability findings fail CI unless an entry in `tools/security/pip-audit-allowlist.json` has an advisory id, package, reason, owner, and unexpired review date
- Keep perf artifacts in repo-local paths such as `.tmp/` and `_out/`; avoid new workflows that depend on `%LOCALAPPDATA%\\Temp`
- Set the commit template once per checkout: `git config commit.template "$(git rev-parse --show-toplevel)/docs/COMMIT_TEMPLATE.md"`. Its commented `Release-tag:` trailer explains when that line is valid.

## Docs reference

- [README.md](README.md) - product overview
- [docs/AI_ASSISTANT_GUIDE.md](docs/AI_ASSISTANT_GUIDE.md) - AI coder entry point
- [docs/DOCS_WORKFLOW.md](docs/DOCS_WORKFLOW.md) - documentation discovery and maintenance workflow
- [docs/testing.md](docs/testing.md) - test layout and run commands
- [docs/LOCAL_SETUP.md](docs/LOCAL_SETUP.md) - setup/runtime commands
