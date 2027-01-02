# Tools

This directory contains standalone analysis and measurement tools that are separate from:
- Build/orchestration scripts in `scripts/`
- Product code in `src/`
- Frontend code in `frontend/`

## Directory Structure

```
tools/
  mcp/               # Required Serena and Basic Memory setup plus deprecated local MCP fallback
  repo_health/       # Repository guardrails and health checks
  storage/           # Runtime SQLite maintenance and restart-settlement proof
```

## Categories

### `repo_health/`
Repository policy guardrails and health checks, including `repo_guardrails.py`,
`source_registry_preflight.py`, and `generate_system_map.py`.

Run with: `npm run lint:repo-guardrails`

### Live provider revalidation smoke
`tools/provider_revalidation_smoke.py` proves one registered provider feed earns a validator from
its own full read, and then revalidates with it. It runs two phases against an isolated state file:
a forced full read must leave `lastHttpEtag` / `lastHttpLastModified` in
`jobs-source-state.json`, and a second run with that state aged into the provider's stable window
must be decided `revalidate_only`, fetch no listing body, and be recorded as
`cache_not_modified_304`.

```bash
python tools/provider_revalidation_smoke.py --adapter greenhouse --source atariinc
python tools/provider_revalidation_smoke.py --adapter lever --list
```

Output goes under `_out/provider-revalidation-smoke/<adapter>-<board>/`; the tool refuses a path
inside `data/` because that is live state. It drives the one provider loader, the shipped transport
and the real state writer, but skips dedup, availability and output assembly. A feed that publishes
no `ETag` / `Last-Modified` fails on that cause alone. Exit 0 means the tag was stored, the decision
was revalidation, and the second run answered 304 without fetching the listing.

`--all` sweeps every feed the adapter registers instead of one. Each feed gets its own isolated
state directory under `_out/provider-revalidation-smoke/<adapter>-sweep/`, and is classified by what
its own conditional read proved: `honours` (304, no body), `ignores` (a validator is published but
`If-None-Match` is answered with a body), `probe_refused` (the probe was rejected, e.g. HEAD 405),
`no_probe` (the runner never sends `If-None-Match`), `no_validator`, `read_failed`, or
`inconclusive` (the policy did not reach `revalidate_only`). Per-feed summaries and `sweep.json`
are written beside the state. Exit 1 means some feed publishes a validator and then ignores it; a
refused probe is reported, never failed, because a rejected HEAD says nothing about the tag.

```bash
python tools/provider_revalidation_smoke.py --adapter lever --all
```

### Jobs source-bundle reconciliation
`tools/source_bundle_reconcile.py` handles carried provenance mismatches: a row's
`sourceBundle` entry can point at a job that survived as a separate row after a dedupe guard
rejected the pair. The command fingerprints each bundle entry's `jobLink` against every row's
primary `jobLink`, reports movable and ambiguous entries, and only writes with `--apply`. Apply
backs up the feed, updates `sourceBundleCount` on both rows, and preserves row order and IDs.
It supports JSON, gzip JSON, JSONL, and gzip JSONL; dry-run is the default.

```bash
python tools/source_bundle_reconcile.py --feed <feed>
python tools/source_bundle_reconcile.py --feed <feed> --apply
```

Exit 0 means clean or fully applied, 1 means a dry run found movable mismatches, and 2 means
invalid input, a live-data refusal, or ambiguous target rows. A feed under `data/` needs
`--allow-live-data` before `--apply` will rewrite it.

### Release verification
`tools/verify_release.py` runs the public closeout checks for one tag in one command: the GitHub
release is published rather than draft or prerelease; no stale draft release duplicates its
tag; every asset the contract requires is uploaded; both platform update manifests verify
against the committed Ed25519 public key and declare the uploaded asset's digest and size; and
GHCR's `v<version>` tag is a multi-arch index whose `linux/amd64` and `linux/arm64` configs both
name the tagged commit. It reads registry metadata instead of pulling the image, so it needs
neither Docker nor the `gh` CLI.

```bash
python tools/verify_release.py                 # the version in src/app_version.py
python tools/verify_release.py --tag v0.3.027  # an older release
```

Exit 0 means every check passed, 1 means a release defect, and 2 means the tool could not look
for one. Set `GITHUB_TOKEN` or `GH_TOKEN` to lift the unauthenticated GitHub API rate limit;
the token also makes draft releases visible, so the duplicate-draft check is skipped with a note
without one. Nothing is written to disk and no token is printed.

### `mcp/`
Repo AI tooling guidance plus a deprecated local MCP fallback for editor-assisted workflows.
Use `tools/mcp/INDEX.md` as the MCP tooling entrypoint.
Use `tools/mcp/SERENA.md` for the required Serena setup used by Codex CLI and OpenCode.
Use `tools/mcp/BASIC_MEMORY.md` for the required Basic Memory continuity setup used by Codex CLI and OpenCode.
Use Codex's built-in in-app Browser and Developer mode for Codex browser inspection; do not add Chrome DevTools MCP or `@playwright/mcp` for Baluffo. The local Playwright server entrypoint is retained only as a deprecated non-Codex fallback at `tools/mcp/playwright-server.cjs`, with setup notes in `tools/mcp/PLAYWRIGHT.md`.

## Quick Reference

| Task | Tool Location |
|------|---------------|
| Browse MCP tooling docs | `tools/mcp/INDEX.md` |
| Set up required Serena MCP tooling | `tools/mcp/SERENA.md` |
| Set up required Basic Memory continuity | `tools/mcp/BASIC_MEMORY.md` |
| Use Codex browser inspection | `docs/AI_ASSISTANT_GUIDE.md` / Codex in-app Browser Developer mode |
| Run the deprecated non-Codex Playwright MCP fallback | `tools/mcp/PLAYWRIGHT.md` / `node tools/mcp/playwright-server.cjs` |
| Reconcile carried source-bundle provenance | `python tools/source_bundle_reconcile.py --feed <feed> [--apply]` |
| Serve the checkout for a dev live check without browser caching | `python tools/dev_site_server.py --port 8080 --directory .` |
| Verify a published release (assets, signed manifests, GHCR) | `python tools/verify_release.py [--tag v<version>]` |
| Re-prove the backup-delete restart settlement against a real bridge | `python tools/storage/proof_backup_delete_restart.py --json _out/restart-proof.json` |
| Live-check provider ETag capture + 304 revalidation | `python tools/provider_revalidation_smoke.py --adapter <adapter> --source <board>` |
| Sweep an adapter for feeds that ignore If-None-Match | `python tools/provider_revalidation_smoke.py --adapter <adapter> --all` |
