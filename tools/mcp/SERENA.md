# Serena MCP for Baluffo

> Required AI development tooling for this repo. Codex CLI and OpenCode are the two first-class client paths.

## What This Owns

Use this guide when you are setting up Serena for Baluffo repo work.

- Serena is the required AI dev tool for this repo's normal coding workflow.
- This is a contributor-workflow standard only. It is not part of Baluffo runtime, packaging, release, or CI.
- The repo docs stay canonical if Serena memory and repo docs ever diverge.
- `.serena/` is local-only state and must stay untracked.

For Codex browser inspection, use the built-in in-app Browser and Developer mode; do not add Chrome DevTools MCP or `@playwright/mcp` for Baluffo. The repo-local Playwright MCP in [PLAYWRIGHT.md](PLAYWRIGHT.md) is retained only as a deprecated fallback for non-Codex clients.

## Install Serena

Follow Serena's official `uv`-managed install path rather than marketplace installs. The baseline is
`uvx`, not a global `uv tool install`: every first-class client below launches Serena through `uvx`,
which resolves the package on demand and never puts a `serena` executable on `PATH`.

1. Install `uv`, which provides `uvx`: <https://docs.astral.sh/uv/getting-started/installation/>
2. Confirm `uvx` resolves Serena:

```powershell
uvx -p 3.13 --from "serena-agent@latest" serena --version
```

If that command is not found, restart your shell so `uvx` is on `PATH`. No global `uv tool install`
and no `serena.exe` on `PATH` are part of this repo's baseline; a leftover `uv tool install` is
optional and nothing here launches it.

Run one-off Serena CLI commands through the same `uvx` prefix for the same reason:

```powershell
$env:PYTHONIOENCODING = "utf-8"; uvx -p 3.13 --from "serena-agent@latest" serena project health-check
```

Set `PYTHONIOENCODING=utf-8` for Serena CLI runs on Windows. `project health-check` finishes its
work and then exits non-zero only because the ✅ in its success line cannot be encoded in the
console's default cp1252 code page. The setting is required when the output is piped or redirected
too (`| Tee-Object`, `> log.txt`), where Python encodes stdout with the locale code page instead of
the console's UTF-8 writer. On bash/WSL the equivalent prefix is `PYTHONIOENCODING=utf-8 uvx ...`.

The `serena-agent@latest` reference re-resolves on every launch, so updating is the next launch, not
a separate command. Normal repo checks report the resolved version and never auto-upgrade it. If a
long-running client keeps serving an older release, restart that client session so it opens a fresh
MCP stdio transport and a fresh `uvx` resolution.

### Certified Local Baseline

This setup was validated on Windows with:

- latest `serena-agent` release resolved at setup time by `uvx`
- Python 3.13
- Language-server backend with `python` and `typescript`

Upstream references:
- Serena upstream: <https://github.com/oraios/serena>
- OpenAI Docs MCP / Codex MCP setup: <https://developers.openai.com/learn/docs-mcp>
- Codex CLI getting started: <https://help.openai.com/en/articles/11096431-openai-codex-ci-getting-started>

## First-Class Clients

### Codex CLI

Codex is a first-class client for this repo through a Baluffo-specific profile. The base Codex configuration intentionally has no Serena entry, so Serena does not start in unrelated workspaces.

```powershell
codex --profile baluffo
```

The profile lives at `$env:CODEX_HOME\baluffo.config.toml` and resolves the latest Serena release from `uvx`:

```toml
[mcp_servers.serena]
command = "uvx"
args = ["-p", "3.13", "--from", "serena-agent@latest", "serena", "start-mcp-server", "--context", "ide", "--project-from-cwd"]
```

Do not run `codex mcp add serena` from this repo: that command writes the user-global Codex configuration and would restore unwanted startup in other workspaces. Starting Codex with `--profile baluffo` loads this profile's Serena registration, while the unpinned package reference resolves the latest available Serena release. The profile must contain the `mcp_servers.serena` block above and use `--project-from-cwd`, so Codex and OpenCode both activate the current workspace instead of relying on a stale registered project.

### OpenCode

OpenCode is the other first-class client for this repo.
Baluffo already commits an `opencode.json` reference config that launches Serena through `uvx`.
Use Serena's generic `ide` context here; upstream Serena does not publish an OpenCode-specific context today.

Current repo launch shape (OpenCode v2 native `mcp.servers`):

```json
{
  "mcp": {
    "servers": {
      "serena": {
        "type": "local",
        "command": ["uvx", "-p", "3.13", "--from", "serena-agent@latest", "serena", "start-mcp-server", "--context", "ide", "--project-from-cwd"]
      }
    }
  }
}
```

OpenCode v2 also still accepts the V1 `mcp.<name>` shape with `"enabled": true`, but the tracked
file uses the native V2 shape with `mcp.servers` and no `enabled` key.
Confirm `uvx` resolves Serena (see [Install Serena](#install-serena)), then run OpenCode from the
repo root so it can use the committed repo config.
The launcher resolves Serena through `uvx`, so it needs `uvx` on `PATH` rather than a `serena`
tool install; a stale `serena.exe` install is not required.
If OpenCode cannot start Serena, restart your shell/session so `uvx` is resolvable, or override the
command in machine-local client configuration. Do not commit absolute
`serena.exe` paths to `opencode.json`; the tracked file stays portable across machines.

Verified on OpenCode v2.0.18 (2026-09-28): the first MCP query for a directory the background
service has not loaded yet can report `No MCP servers configured` while the location is still
starting its servers. Repeat `opencode mcp list` after a moment, or run `opencode reload`, before
treating the servers as missing.

## Baluffo Local Project Setup

After installing Serena, create the repo-local project config from the repo root:

```powershell
$env:PYTHONIOENCODING = "utf-8"
uvx -p 3.13 --from "serena-agent@latest" serena project create --language python --language typescript
uvx -p 3.13 --from "serena-agent@latest" serena project health-check
```

This creates `.serena/project.yml` as local-only state for this clone.
Do not commit `.serena/`.

Baluffo should use both `python` and `typescript` in Serena project config.
There is no separate JavaScript Serena language key; use `typescript` for JavaScript and TypeScript files.

Serena's managed TypeScript language-server flow requires Node.js and npm.
Those are already present on this machine, so no extra repo dependency step is needed.

## Setup Health Check

Use this section to verify the current clone and client session after installing Serena.

### Expected Codex Session State

- Serena MCP tools loaded successfully after starting Codex with the `baluffo` profile.
- The Serena project was visible as `Baluffo`, but the session still needed an explicit project activation on first use.
- One-time Serena onboarding had not been completed yet for this clone; after onboarding, `check_onboarding_performed` reported 5 project memories.

### Verification Commands

Use these checks when you want to confirm the local Serena setup is actually working:

```powershell
Get-Content "$env:CODEX_HOME\baluffo.config.toml"
$env:PYTHONIOENCODING = "utf-8"
uvx -p 3.13 --from "serena-agent@latest" serena project health-check
```

Expected working results in this repo:

- The profile contains a live Serena MCP registration using the unpinned `uvx` command.
- `serena project health-check` passes successfully and exits `0` with `PYTHONIOENCODING=utf-8`
  set; without it a cp1252 console fails to print the ✅ success line after the checks pass.
- The health check started both configured language servers:
  - Python via Pyright
  - TypeScript via `typescript-language-server`
- Serena reports the version resolved by the current unpinned package reference.
- `python scripts/ai_env_check.py` reports `serena` as `OK` with a `via uvx` detail.
- The repo-local Serena health-check log was written under `.serena/logs/health-checks/`.

### Verified Repo-Local Project State

- `.serena/project.yml` exists and is configured for `python` and `typescript`.
- `.serena/project.local.yml` exists for local-only overrides.
- `.serena/` remains local-only state and must stay untracked.

## Secondary Client Examples

Cursor, Cline, and Windsurf are supported examples, but they are not the repo's primary standard.
Each one registers the same `uvx` launch shape as the first-class clients.

### Cursor

```json
{
  "name": "baluffo-serena",
  "command": "uvx",
  "args": ["-p", "3.13", "--from", "serena-agent@latest", "serena", "start-mcp-server", "--context", "ide", "--project-from-cwd"],
  "env": {}
}
```

### Cline

Cline is a supported secondary client, not a repo primary standard. It reads **user-scope** MCP settings only — there is no project-scope `.cline/mcp.json` yet ([cline#13596](https://github.com/cline/cline/issues/13596)) — and the live settings file on CLI/desktop builds is `~/.cline/data/settings/cline_mcp_settings.json` (the `~/.cline/mcp.json` path in Cline's docs is stale per [cline#11671](https://github.com/cline/cline/issues/11671)). Register Serena there:

```json
{
  "mcpServers": {
    "serena": {
      "command": "uvx",
      "args": ["-p", "3.13", "--from", "serena-agent@latest", "serena", "start-mcp-server", "--context", "ide", "--project-from-cwd"],
      "disabled": false,
      "autoApprove": []
    }
  }
}
```

- The `uvx` form matches `.agents/mcp.json` and works even when `serena` is not installed as a `uv tool` on `PATH`.
- Start Cline from the Baluffo repo root so `--project-from-cwd` activates the repo project, then run the same `get_current_config` / `activate_project project="Baluffo"` bootstrap as above.
- Because Cline registration is user-scope, Serena also becomes available in unrelated workspaces opened in Cline. Toggle the server off in Cline's MCP panel when working outside Baluffo (the same trade-off accepted for the Freebuff Desktop user-scope config documented in [INDEX.md](INDEX.md)).

### Windsurf

Use the same command and args:

```json
{
  "mcpServers": {
    "baluffo-serena": {
      "command": "uvx",
      "args": ["-p", "3.13", "--from", "serena-agent@latest", "serena", "start-mcp-server", "--context", "ide", "--project-from-cwd"]
    }
  }
}
```

## Fresh Session Bootstrap (No Guesswork)

When a Codex/OpenCode session is restarted, start Codex with the `baluffo` profile and run OpenCode from the Baluffo repo root so Serena can activate the current project.
Use this exact sequence once per new session:

1. Start Codex with the Baluffo profile so its project-level Serena registration is loaded:

```powershell
codex --profile baluffo
```

2. In the Serena toolset, confirm active project state:

```python
mcp__serena__.get_current_config
```

3. If the response is `Error: No active project...`, activate the repo project explicitly:

```python
mcp__serena__.activate_project project="Baluffo"
```

4. Re-run the config check and verify both required languages are loaded:

```python
mcp__serena__.get_current_config
```

Expected snippet:

- Active project: `Baluffo`
- Programming languages: `typescript, python`

5. Run a one-shot JavaScript symbol check to verify TS tooling:

```python
mcp__serena__.get_symbols_overview relative_path="frontend/admin/actions.js" depth=1
```

Expected: symbol list should include `ADMIN_ACTIONS` and `createAdminDispatcher`.

6. Optional declaration check on a known symbol:

```python
mcp__serena__.find_symbol name_path_pattern="createAdminDispatcher" relative_path="frontend/admin/actions.js" include_body=true
```

If any step fails, continue with the existing health and install checks; avoid repeating ad-hoc discovery in a loop.

### Stale Registered Project Cleanup

If Serena tries to activate an old temporary worktree path instead of the current Baluffo clone,
inspect `$env:USERPROFILE\.serena\serena_config.yml` and remove any stale path under the global
`projects:` list. The only Baluffo project entry should point to:

```text
C:\Users\Andrea\Documents\GitHubRepository\Baluffo
```

## Repo Rules

- Start with [AI_ASSISTANT_GUIDE.md](../../docs/AI_ASSISTANT_GUIDE.md) and [INDEX.md](../../docs/INDEX.md) before relying on Serena memory.
- Use Serena to accelerate symbol-aware navigation, cross-file reasoning, and refactors; use the repo's normal shell/file tools for small direct edits and verification.
- If Serena memory and repo docs disagree, repo docs win.
- Do not commit `.serena/`.

### Usage Boundary

- Use Serena for code intelligence, symbol-aware navigation, cross-file reasoning, and refactor support.
- Do not treat Serena memory as canonical when it conflicts with repo docs or source.
- Use direct file/shell tools for small deterministic edits and verification when that is simpler.
- Do not loop through repeated Serena discovery calls when a direct file path or contract doc already answers the question.
