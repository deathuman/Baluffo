# Release Guide

This is the authoritative release document for Baluffo.

## Distribution Channels

Baluffo ships through three distribution channels:

- Ship bundle: the canonical zip-first release channel built around a versioned `app\versions\<version>` layout, PowerShell launchers, and the updater/recovery flow.
- Portable EXE: a Windows desktop wrapper built with `PyInstaller` and the desktop launcher runtime that embeds the ship bundle under `ship\` and uses the ship bundle as its runtime payload.
- Container / Umbrel: a Linux container published to `ghcr.io/deathuman/baluffo`
  for same-origin HTTP service deployments and private Umbrel community app-store
  installs.

Important rules:

- The ship bundle is the canonical update channel.
- The portable EXE is a packaged distribution built on top of the ship bundle, not a separate updater model.
- The container channel is service-style deployment. It does not use the desktop updater, desktop session lifecycle, host-browser open behavior, or packaged desktop data migration.
- Persistent runtime data must remain outside versioned app folders. Windows packaged desktop defaults to `%APPDATA%\Baluffo\`; `ship\data\` is only the legacy packaged migration source.
  Container runtime data defaults to `/data`.

## Cross-Channel Release Checkpoint

Before publishing a desktop release after a run of container/Umbrel-only patches, compare the latest public desktop tag with current `main`. If shared fixes accumulated since that tag, write a desktop-facing rollup changelog entry and use a new release identity rather than tagging a narrow container patch whose notes understate the desktop-visible change set.

For example, when the latest public desktop release is behind `main`, the release owner should explicitly decide whether the next release is:

- a desktop rollup release with full packaged preflight, tag, signed manifest, and GitHub release assets;
- a container-only patch with no desktop tag; or
- a deferred desktop release, with the gap recorded in Basic Memory or the release handoff.

The decision is now failed rather than remembered. `tools/repo_health/release_docs_policy.py`
fails the docs guardrail when a versioned changelog section is stranded *below the last
tagged release* — that is, when an untagged section is strictly older than the newest
versioned section that carries a `v<version>` tag, because that section describes a release
nobody can ship. The git tag is deliberately *not* the only release marker here: Baluffo
publishes by version string (the GHCR image tag comes from `src/app_version.py`, not a git
tag), so a real release can exist untagged — `0.3.018` shipped on GHCR with no
`v0.3.018` tag — and both the in-flight version and the release just shipped are allowed to
wait untagged above the newest tag. A strand below the newest tag is what `0.3.016` was when
`0.3.017` released. The check reads the local tag list (offline, like the container version
gate) and declines to judge a shallow or `--no-tags` checkout, which holds no trustworthy
tag list.

Do not move or recreate an existing desktop tag to fix release-note scope. Bump forward and keep the old tag as historical evidence.

## Versioning Policy

This policy applies to all three distribution channels: the portable/ship desktop bundle, the Linux AppImage, and the container image.

Every release must track these versions explicitly:

- `app_version`: end-user release version, using Baluffo's public release ordering
- `updater_version`: capability version of `src/ship/update_manager.py`
- `data_schema_version`: version of persisted data expectations and migrations
- `manifest_schema_version`: version of the update manifest contract
- The default `app_version` used by local build/package workflows is defined in `src/app_version.py`.
- Git tags should use the `v<app_version>` form.
- The public release history should follow the same `app_version` line; updater/schema versions are documented separately and should not introduce a second public version family.
- GitHub release notes must be generated from the matching versioned section of `docs/CHANGELOG.md`; `Unreleased` may sit above tagged releases, but the versioned section remains the single release-note source of truth.

Baluffo release ordering (train-agnostic, implemented in `src/baluffo_version.py`):

- The first two segments compare numerically, so a higher minor is newer regardless of the last segment.
- The final dotted segment is Baluffo-specific:
  - first digit = release-major within that train
  - remaining digits = sub-increment within that release-major
- Examples (patch rank shown alongside the full comparison key):
  - `0.2.3` => patch rank `(3, 0)`, key `(0, 2, 3, 0, 1)`
  - `0.2.25` => patch rank `(2, 5)`, key `(0, 2, 2, 5, 2)`
  - `0.2.83` => patch rank `(8, 3)`, key `(0, 2, 8, 3, 2)`
  - `0.2.152` => patch rank `(1, 52)`, key `(0, 2, 1, 52, 3)`
  - `0.3.0` => patch rank `(0, 0)`, key `(0, 3, 0, 0, 1)`
- Two consequences worth internalising before picking a version:
  - `0.2.3` is newer than `0.2.25` through `0.2.29`, because a single-digit release-major outranks a two-digit one.
  - `0.3.0` is newer than **every** `0.2.x`, because the minor segment decides first. A version is not "bigger" because its last segment has more digits: `0.2.200` parses to key `(0, 2, 2, 0, 3)` and is *older* than the already-published `0.2.25`.
- `v0.1.31` is the historical compatibility bridge release that both the older semver clients and the newer Baluffo-order clients must accept; the desktop updater, downgrade checks, recovery selection, and release tooling must all use the same ordering.

Compatibility rules:

- Patch and minor upgrades are allowed by default if checksum/signature validation, startup health checks, and declared migrations pass.
- Major upgrades require explicit migration sign-off, a documented migration plan, rollback criteria, and a successful staging rehearsal.
- Downgrades are blocked by default and only allowed when `rollback_allowed=true`, the target version passes health checks, and the data rollback path has been validated.

Updater and manifest rules:

- The ship bundle update contract remains `docs/update-manifest.schema.json`.
- The portable desktop in-app update contract is `docs/desktop-update-manifest.schema.json`.
- `src/ship/update_manager.py` remains the canonical updater API compatibility facade; operator CLI entrypoints use `python -m src.ship.update_manager_cli`, and implementation belongs in the `src/ship/update_manager_*.py` leaves.
- `src/ship/desktop_updater.py` remains the stable helper executable and test patch surface; helper implementation belongs in `src/ship/desktop_updater_{ui,release,install}.py`.
- Desktop update manifests are generated by `scripts/build_desktop_update_release.py` and must include the portable ZIP, optional ship recovery ZIP, release notes URL, version floors, and rollback policy.
- Desktop update manifests are signed with Ed25519 using `BALUFFO_DESKTOP_UPDATE_PRIVATE_KEY_B64` and `BALUFFO_DESKTOP_UPDATE_KEY_ID`, and are verified at runtime against the embedded public-key set. `scripts/build_desktop_update_release.py` now refuses to sign unless the private key derives the committed public key for that key id (`packaging/desktop-update-public-keys.json`), so a wrong secret fails before any upload and the immutable tag is never published with a signature no client can verify. `--allow-uncommitted-key` / `BALUFFO_DESKTOP_UPDATE_ALLOW_UNCOMMITTED_KEY=1` is for non-release CI builds only; release and recovery lanes stay fail-closed.
- The canonical signed-release path is the `Release` workflow (`.github/workflows/release.yml`): a tag or a recovery dispatch runs the desktop and Linux channels, which read the desktop update signing values from GitHub repository secrets. One publication job stages the five assets on a **draft** release, confirms all five are attached in the `uploaded` state (and that every asset this run rebuilt matches its local size), and only then undrafts it. The body PATCH sends the draft's tag name and then re-checks that the release still answers to it: a body-only PATCH detaches a draft's tag to `untagged-<hash>`, which made v0.3.076's publish rerun fail with `release not found`. A failed upload inside that job therefore leaves the release a draft rather than a public partial release. A failed channel skips the job entirely: a fresh tag then has no release, and a recovery of an already-published release makes no writes; it verifies the five assets and reports them, and cannot make the release atomic retroactively. The five asset names live in one contract, `.github/release-assets.json`, which the three build scripts, both channel workflows, the Linux update rehearsal, the confirmation and `tools/verify_release.py` read. Local shells are not expected to have that private key unless explicitly configured for emergency/manual release work.
- Release secrets must stay in GitHub encrypted secrets or local environment variables. Do not commit `packaging\github-app-sync-config.json`, `packaging\github-app-sync-config.localkey.json`, `baluffo.config.local.json`, private key PEMs, desktop update signing keys, or copied release secret values.
- Desktop release selection must ignore GitHub drafts and prereleases and compare Baluffo release versions with the shared Baluffo-specific ordering, not lexically.
- The packaged desktop updater must download only the portable ZIP, preserve the resolved external data root, hand off runtime mutation to a temp-copied `BaluffoUpdater.exe`, and require both `/ops/health.startupReady == true` and `%APPDATA%\Baluffo\updater\post-install-success.json` before finalizing success on Windows packaged installs. During migration from older helpers that do not understand `dataDir`, the target app may also write a transition-only `ship\data\updater\post-install-success.json` marker for legacy source-helper verification.

Migration and retention rules:

- Each declared migration must provide `apply`, `verify`, and `rollback`.
- Data backup must be created before migrations run.
- On migration or startup-health failure, data restore and version rollback must complete automatically.
- When an update attempt creates a data backup, the automated updater retains one data backup after successful completion; older `data-backup-*.zip` files are pruned then.
- Recovery of an interrupted install finishes that same attempt and prunes only when the interrupted attempt recorded a backup reference. An AppImage update swaps one file without creating a data backup, so it leaves existing backups untouched.
- App-version retention remains a manual release-owner target, not an updater action: keep the last `N=3` app versions for rollback. The updater does not prune `app/versions`.

## Build Procedures

### Ship Bundle

Preferred build command:

```powershell
npm run build:ship-bundle
```

Direct Python entrypoint for operator/debug use:

```powershell
python scripts/build_ship_bundle.py --bundle-version <version>
```

Default output:

- `dist\baluffo-ship`

Bundle layout:

- `app\versions\<version>`: immutable app payload
- `app\current.txt`: active version pointer
- `app\update-state.json`: updater state
- `app\staging`: temporary update extraction area
- `data\`: persistent runtime and user data
- `data\backups`: pre-migration snapshots
- `data\migration-reports`: migration apply/verify/rollback reports

Release preparation:

1. Build the target version.
2. Verify the bundle contains launcher scripts and seeded runtime defaults, not repo-local runtime JSON/CSV/log state.
3. Create the update artifact zip containing `app\versions\<targetVersion>`.
4. Compute the artifact `sha256`.
5. Sign the manifest:

```powershell
$env:BALUFFO_UPDATE_SIGNING_KEY="replace-with-release-key"
python -m src.ship.update_manager_cli sign-manifest --version 1.2.4 --sha256 <artifact_sha256>
```

Ship-bundle update/apply path:

```powershell
$env:BALUFFO_UPDATE_SIGNING_KEY="replace-with-release-key"
.\apply-update.ps1 -BundleZip .\baluffo-update.zip -Manifest .\update-manifest.json
```

What the updater does:

1. Validates manifest structure.
2. Validates artifact checksum and signature.
3. Extracts into `app\staging\<version>`.
4. Creates a data backup.
5. Runs migrations (`apply` then `verify`).
6. Runs startup health checks on the target version.
7. Atomically switches `app\current.txt`.

Recovery and diagnostics:

```powershell
.\run-all.ps1 -RecoverPrevious
.\run-all.ps1 -CreateSupportBundle
```

Release-note extraction:

```powershell
python scripts/extract_release_notes.py --version <version> --changelog docs/CHANGELOG.md --output release-notes.md
```

### Portable EXE

Prerequisites:

```powershell
python -m pip install -r requirements-lock.txt
```

Preferred build command:

```powershell
npm run build:portable-exe -- --bundle-version <version>
```

Direct Python entrypoint for operator/debug use:

```powershell
python scripts/build_portable_exe.py --bundle-version <version>
```

Both entrypoints publish atomically: the cache entry, the release ZIP, and the latest mirror are staged in hidden siblings, validated, and renamed into place, so a failed build leaves those previous artifacts intact and a build interrupted mid-swap is recovered by the next one. Concurrent builds serialize on a build lock instead of interleaving output.

Default icon:

- Portable EXE builds use the checked-in root `favicon.ico` for both `Baluffo.exe` and `BaluffoUpdater.exe`.

Optional icon override:

```powershell
python scripts/build_portable_exe.py --bundle-version <version> --icon C:\path\to\Baluffo.ico
```

Current environment baseline:

- Use Python 3.13.x for ship bundle and portable EXE build/test workflows in this repo.
- Use `python` commands consistently so shell/tooling behavior matches local and CI execution.

Default outputs:

- `dist\baluffo-portable`
- `dist\baluffo-portable-<version>.zip`

Portable layout:

- `Baluffo.exe`: desktop entrypoint
- `ship\`: embedded ship bundle
- `%APPDATA%\Baluffo\`: Windows packaged runtime and user data
- `%APPDATA%\Baluffo\local-user-data\`: desktop-specific saved jobs, notes, activity, attachments, and profile data
- `%LOCALAPPDATA%\Baluffo\`: desktop session, browser profile, and transient local state
- `%LOCALAPPDATA%\Baluffo\cache\`: cache directory
- `ship\data\`: legacy packaged data source copied to `%APPDATA%\Baluffo\` on first Windows packaged launch when no completed migration report exists
- `_internal\playwright\driver\package\.local-browsers\`: exactly one `chromium_headless_shell-<revision>` directory matching packaged Playwright `browsers.json`, with no generated `debug.log` files

Runtime notes:

- The executable starts the local static site and admin bridge in the background.
- Desktop runtime waits for `jobs.html` and `/ops/health` readiness before opening the window.
- Child processes shut down with the desktop window.
- Desktop local data uses the bridge-backed file store instead of browser-local IndexedDB/localStorage.
- The shipped `packaging\github-app-sync-config.json` must stay portable in the artifact (`embedded` or an explicitly approved `passphrase` flow), never `machine`.

Portable desktop in-app update flow:

- Baluffo performs one fresh, silent desktop update check on Jobs-page startup and when the user clicks `Check for updates`; non-forced internal checks may still reuse the manifest cache.
- Update state lives under the resolved data root: `%APPDATA%\Baluffo\updater\` for Windows packaged installs and `$XDG_DATA_HOME/Baluffo/updater/` (default `~/.local/share/Baluffo/updater/`) for a packaged Linux AppImage.
- The jobs-page desktop UI must surface `Check for updates`, `Download`, `Install and restart`, install-progress, and failure/retry states.
- Background download failures must remain visible in the Jobs-page updater panel, using the persisted updater `lastError` and a retry download action instead of reverting to the generic available-update CTA.
- The updater downloads the artifact its platform installs from the selected GitHub release -- the portable ZIP on Windows, the AppImage on Linux -- and never overwrites the resolved data root from the downloaded artifact.
- Each platform is described by one signed manifest asset: `baluffo-desktop-update-manifest.json` (Windows, built by the `windows` job of the `Release` workflow) and `baluffo-desktop-update-manifest-linux.json` (Linux, built by its `linux` job). Both use the same schema and signing key; only `portable_artifact` differs, and a client only ever reads its own platform's asset. Each channel builds its own platform's file and one job publishes both, so the two channel jobs never have to agree on one.
- Install handoff writes `install-plan.json`, copies the updater helper to a temp path outside the install root, and closes the running app before the helper mutates the runtime. On Windows that helper is `BaluffoUpdater.exe`; on Linux it is the `baluffo-updater` binary shipped in the AppImage, copied out of the read-only mount before the swap.
- The install plan carries `artifactKind`, `targetArtifactPath`, and `relaunchArgs` so the helper knows a Windows install replaces a directory tree while a Linux install replaces the running AppImage file and relaunches it with the same launch mode (`--appimage-extract-and-run` when that is how it was started).
- A Linux AppImage update needs a writable folder: the helper stages the new build beside the current one, renames it into place, and keeps the previous file as a rollback until the new build reports readiness. The preflight refuses, with a clear message, an AppImage in a folder the user cannot write to.
- Install handoff liveness checks must work without optional `psutil`; the Windows fallback uses process handles, not `os.kill(pid, 0)`.
- Handoff failures before helper launch write `%APPDATA%\Baluffo\updater\handoff-diagnostics.json` on Windows packaged installs with non-secret verifier predicates.
- The helper owns extraction (Windows), file replacement (Linux), rollback snapshotting, optional migrations, target relaunch, and rollback-on-failure.
- First-launch success requires desktop session state, `baluffo-bridge` health in desktop mode, `startupReady == true`, the target app version, and a fresh `updater/post-install-success.json` in the resolved data root. `ship\data\updater\post-install-success.json` is compatibility-only for old source helpers with legacy handoff artifacts.
- The Windows channel must produce the portable ZIP, ship recovery ZIP, and Windows desktop manifest; the Linux channel must produce the AppImage and the Linux desktop manifest. The `Release` workflow publishes them together with the release notes, and either manifest without its artifact leaves that platform unable to update.
- Desktop update status may include cached stable GitHub release-note history as `releaseNotesHistory`; the scalar latest-release `releaseNotes*` fields remain the compatibility contract.
- Releases that require the fixed source-side handoff checker must set `min_desktop_updater_version` to `2.0.1` or newer; do not move or replace an already published release tag to recover affected installs.

### Container / Umbrel

Prerequisites:

```bash
docker buildx version
```

Local build command:

```bash
docker build -t ghcr.io/deathuman/baluffo:local .
```

Prefer the normal live-workspace build above. On Windows workspaces where Docker context transfer fails on `.venv` reparse points or other live-tree artifacts, build committed `HEAD` from a clean `git archive` context instead:

```bash
python scripts/docker_build_clean_context.py --tag ghcr.io/deathuman/baluffo:local
```

The helper is a fallback for release-parity smoke builds. It does not include uncommitted changes; commit first or use the normal `docker build .` path when testing local edits.

Local run command:

```bash
docker run --rm -p 8877:8080 -v baluffo-data:/data ghcr.io/deathuman/baluffo:local
```

Runtime notes:

- The container starts `python -m src.container_entrypoint --host 0.0.0.0 --port 8080 --data-dir /data`.
- The container exposes one same-origin UI/API service on port `8080`.
- `frontend-runtime-config.js` is generated dynamically with `bridge.sameOrigin: true`, `runtime.mode: "container"`, and `runtime.localDataMode: "bridge"`.
- Persistent runtime state belongs under `/data`, including `baluffo-runtime.db`.
- Desktop-only routes, updater behavior, owner-session lifecycle, and host-browser open behavior are disabled in container mode.
- Playwright Chromium is baked into the image for deterministic first run.
- The image excludes the repository's development tooling (`tools/`) except the one rule file the running app imports; the release guards keep the exclusion and that carve-out equal.
- Official GHCR publishes generate `packaging/github-app-sync-config.json` inside the image from GitHub Actions BuildKit secrets, using the same portable encrypted `embedded` sync config model as desktop packages.
- Pull request and local container builds without sync build secrets still build, but `/sync/status` remains misconfigured until a publish build embeds the packaged GitHub App config.
- The `.dockerignore` file must keep local secrets, sync config, local profiles, DBs, logs, `_out`, fetched artifacts, docs, tests, and repo tooling (apart from the one rule file the app imports) out of the image context.

The GitHub workflow `.github/workflows/build-container.yml` publishes the public multi-arch image `ghcr.io/deathuman/baluffo` for `linux/amd64` and `linux/arm64`. Each platform is built on a runner of that platform (`ubuntu-latest` for amd64, `ubuntu-24.04-arm` for arm64), pushed by digest, and the two digests are joined into one index by the workflow's `merge` job. No build step runs under QEMU: emulating the arm64 leg killed the 2026-12-13 build when qemu user-mode translation hit an instruction it cannot decode inside Playwright's Chromium download.
Docs, tests, repo-process-only changes, and Umbrel store metadata are path-filtered out of the container workflow, so they should not republish the current app-version or `latest` GHCR tags. The release-only version bump helper is filtered out too. Bumping `src/app_version.py` still triggers the image build for a release. A `v*` tag builds the image through the `Release` workflow's `container` job, which runs alongside the desktop channels; only the release publication waits for all three, so the image tags go live before the release does. A manual `workflow_dispatch` run of the container workflow still publishes normally. A `main` push and a release tag both publish the bare `<version>` tag the Umbrel listing pins, and a `v*` tag also carries `v<version>`, so one build produces both identities; a `workflow_dispatch` on any other branch publishes only its `sha-` tag, so a probe build cannot overwrite the store pin. `latest` follows `main` only.

Umbrel store metadata lives in [`umbrel-app-store.yml`](../umbrel-app-store.yml)
and [`deathuman-baluffo/`](../deathuman-baluffo/). The Compose file uses
`app_proxy` with `APP_PORT: 8080` and `PROXY_AUTH_ADD: "false"`, and mounts
`${APP_DATA_DIR}/data:/data`. Umbrel binds the manifest's `port: 8877` through
`app_proxy`; do not add a `web` service `ports: "8877:8080"` mapping.

Self-hosted container deployments that expose the port on a LAN are unauthenticated for anyone who can reach it: UI, Admin, and local-data routes included. Do not expose the port to the Internet, public Wi-Fi, or broad VPN peers. The container service is still browser same-origin and must not emit wildcard CORS allow headers for arbitrary external origins. The embedded source-sync config follows the existing desktop packaging deterrence model and should use the same least-privilege GitHub App allowlist.

Container ship checklist:

1. Run `python scripts/bump_version.py <next>` to move `src/app_version.py`,
   `deathuman-baluffo/umbrel-app.yml`, `deathuman-baluffo/docker-compose.yml`,
   `docs/CHANGELOG.md`, and `dist/baluffo-ship/app/current.txt` to the same patch
   version. Before writing, the command compares the version every present
   artifact declares and refuses to run when they disagree — a half-applied
   earlier bump would otherwise leave release notes or the store entry on an
   older version; pass `--allow-drift` to rewrite them all deliberately. The
   same command renders the user-facing categories of the new changelog section
   into `deathuman-baluffo/umbrel-app.yml`'s `releaseNotes`, so the private app
   store describes the release it serves instead of the previous one.
2. Run the focused tests for the changed runtime surface, then the broader frontend/refactor/lint gates requested by the release plan.
3. Build locally with `docker build -t ghcr.io/deathuman/baluffo:local .`; on Windows context-transfer failures, commit first and use `python scripts/docker_build_clean_context.py --tag ghcr.io/deathuman/baluffo:local`. A plain local build carries no build stamp, so `/ops/health.build` reports empty strings; add `--build-arg BALUFFO_BUILD_COMMIT=$(git rev-parse HEAD) --build-arg BALUFFO_BUILT_AT=$(date -u +%Y-%m-%dT%H:%M:%SZ)` when the smoke has to prove the commit.
4. Smoke the local image with a fresh `/data` mount: `/ops/health`, UI load, same-origin runtime config, no wildcard CORS, disabled desktop-only routes, profile/job persistence, and source-sync status expectations for the build type.
5. Push `main`, then verify normal main checks and `Build Container` are green when the change touches image-relevant paths. For docs/test/process-only changes, the container workflow may be intentionally skipped.
6. Confirm `ghcr.io/deathuman/baluffo:<version>` exists with `linux/amd64` and `linux/arm64` manifests, and record the multi-arch digest.
7. Smoke the published image far enough to prove `/sync/status.config.ready == true`, `credentialsPackaged == true`, and `missing == []` for official publishes.
8. Deploy the published image to a host and verify the live app before declaring
   shipped. For Umbrel, update or reinstall Baluffo through the private app store
   and verify the proxied LAN app on port `8877`.
9. Prove the host is running the published image rather than the previous one with
   `npm run release:promote:container -- --expected-version <version> --expected-commit <sha>`
   (add `--dry-run` to print the compose commands first). It pulls and recreates the
   Compose project, then polls `/ops/health` until `appVersion` and `build.commit`
   match, and exits non-zero on timeout with the last health payload. A host can sit
   one image behind while every local check is green, so "the UI loads" is not
   evidence that the deployed image is the one just published.

If a live deployment smoke exposes a blocker after an image has published, ship a new patch version instead of reusing the failed image identity. Do not move or recreate desktop release tags for container-only recovery.

A released version whose bare `<version>` tag resolves to a different build than its `v<version>` index is repaired without moving the git tag or rebuilding anything: alias the bare tag and the commit tag to the index the release already published, `docker buildx imagetools create -t ghcr.io/deathuman/baluffo:<version> -t ghcr.io/deathuman/baluffo:sha-<commit> ghcr.io/deathuman/baluffo:v<version>` (after `docker login ghcr.io` with package write; `<commit>` is the first 7 characters of the tagged commit, the form `tools/verify_release.py` looks for first). Both tags then resolve to one multi-arch index, which is what the store and `tools/verify_release.py` read. A new release does this by itself: `Release`'s publish job runs the same alias after the release is public, and fails if the three tags do not end on one index. The dispatch-only `Alias Release Image` workflow runs it for a release that shipped before that step existed (as `v0.3.085` did). A `workflow_dispatch` of `Build Container` cannot stand in for a version tagged before the workflow published the bare tag, because a dispatch runs the workflow file from the ref it is given and that file publishes only `v<version>`; `0.3.076` is one such release, with the bare tag from a `main` push and the `v` tag from the release build.

#### Shipped-code version gate

The `release` repo guardrail (`container_version_policy.py`) fails when container-affecting commits land on `main` after the most recent version bump without either advancing the version or declaring explicit release-tag intent. The `0.2.140` reuse trap it prevents: a version was bumped once and a host updated to it, then container-affecting commits kept landing under the same version string — every `main` push republished the same `0.2.140`/`latest` tags with newer code, so the tag stopped describing the release it was published with while every install pinned to that version had no reason to re-pull.

How to satisfy the gate:

- Bump the version in the same commit batch as the container-affecting code (`python scripts/bump_version.py <next>`), or
- Declare release-tag intent in a commit message with a `Release-tag: vX.Y.Z` line (or a `release(vX.Y.Z):` / `chore(release):` subject) naming a version strictly newer than the current one — or naming the current version itself while it is still untagged.

Intent is read from **shipped commits only**. A `Release-tag:` line on a `docs/` or `tests/` commit, or on a `tools/` commit outside the runtime leaf, does not discharge the window, because that is exactly the message-only authorization the gate exists to refuse. When the bump lands first and the shipped work follows it, close the window by putting the line on a commit that itself touches a shipped path — while the version is untagged, `Release-tag: v<current>` is valid intent and republishing that tag is inert. Nothing needs to be rewritten: the window is discharged by any shipped commit in it, not only the last one. Once the version is tagged the line stops counting; from then on the version has to move. Enable the commented trailer with `git config commit.template "$(git rev-parse --show-toplevel)/docs/COMMIT_TEMPLATE.md"`; the template lives at [`COMMIT_TEMPLATE.md`](COMMIT_TEMPLATE.md).

The same placement rule applies to the bump that replaces intent once the version is tagged, and so does the ordering: a bump only closes a window it **comes after**. Bumping first moves the anchor to the new bump, the shipped commits land in that fresh window, and the gate fails again against the new version — so commit the bump together with the shipped code, or after it.

The window the gate evaluates is the commits after the last commit that changed `src/app_version.py`. Any shipped commit (everything except `docs/`, `tests/`, `.github/`, root docs/identity files, and `tools/` other than the runtime leaf `SHIPPED_OVERRIDES` names) in that window triggers the failure unless the window carries a bump or an explicit intent declaration. The lint CI checkout fetches full history (`fetch-depth: 0`) so the gate evaluates the real window on every push/PR. CI coverage is split: `lint.yml` runs this offline window gate, while `build-container.yml` runs the online `check_published_version.py --strict` registry check and not the window gate.

**Tag the tip, not an intermediate commit.** A tag is what flips the gate from intent to ancestry: once `vX.Y.Z` exists, every shipped commit *after* it counts as an overwrite of a published image and `Release-tag:` intent stops counting. So `v0.3.069` must sit on the commit that carries all of the window's shipped work — `HEAD` at release time — not on an earlier commit such as `19db1f42`, which would leave the shipped commits that follow it failing the gate.

#### Amending a version bump into an existing commit is a catch-22

The gate reads committed history only. When you try to `git commit --amend` a version bump into the tip commit, HEAD at gate time is still the pre-amend commit (shipped code, no bump, no intent), so the gate fails inside the amend's own pre-commit hook and the amend silently aborts — while the git command itself may report success because the hook consumed the failure. Always verify the amended commit's tree actually contains the bump (`git show HEAD:src/app_version.py`) before assuming an amend landed.

The clean pattern to add a version bump to already-made commits:

1. `git reset --soft <last commit that carries a valid bump/intent>` — the tip before the shipped-code commits.
2. Recommit the staged stack as one commit that carries the bump (`python scripts/bump_version.py <next>` before staging, or as part of the same staged set).
3. At commit time the gate window is empty (HEAD already carries the previous bump), and at push time HEAD carries the new bump, so both gates pass.

This collapses the intervening commits into one; only do it with unpushed commits. If the commits are already pushed, bump forward in a new commit instead of rewriting history.

### Linux AppImage

Prerequisites:

```bash
python -m pip install -r requirements-lock.txt
# appimagetool is auto-fetched from GitHub Releases and cached at _out/appimagetool/
```

Preferred build command:

```bash
npm run build:linux
```

Direct Python entrypoint for operator/debug use:

```bash
python scripts/build_portable_linux.py
```

Default icon:

- AppImage builds use the checked-in `packaging/baluffo.png` (converted from `favicon.ico`).

Default output:

- `dist/Baluffo-{version}-x86_64.AppImage`

AppDir layout before appimagetool packaging:

- `dist/baluffo-linux/baluffo` — ELF executable
- `dist/baluffo-linux/_internal/` — Python runtime and dependencies
- `dist/baluffo-linux/ship/` — embedded ship bundle with `.sh` launcher scripts

Key differences from the Windows portable EXE build:

| Aspect | Windows | Linux |
|--------|---------|-------|
| PyInstaller flags | `--windowed --onedir` | `--onedir` (no `--windowed`) |
| Entry point | Same `desktop_app/__main__.py` | Same, with `_linux.py` platform dispatch |
| Updater | Separate `BaluffoUpdater.exe` (`--onefile`) | Folded into main binary |
| Output binary | `Baluffo.exe` | `baluffo` (ELF) |
| Icon | `favicon.ico` | `packaging/baluffo.png` |
| Launcher scripts | `.ps1` in `ship/` | `.sh` in `ship/` |
| Distribution format | `.zip` | `.AppImage` |
| CI runner | `windows-2022` | `ubuntu-latest` |
| Channel workflow | `.github/workflows/build-portable-exe.yml`, called by `Release` | `.github/workflows/build-linux.yml`, called by `Release` |

Runtime notes:

- The AppImage is self-contained and runs on any glibc-compatible Linux distribution.
- Desktop runtime starts the local static site and admin bridge in the background, same as Windows.
- No separate updater binary; the updater logic is folded into the main ELF binary.
- On headless systems (no `$DISPLAY` or `$WAYLAND_DISPLAY`), the launcher runs in service-only mode.
- Playwright Chromium is deferred until upstream v1.61; AppRun sets `PLAYWRIGHT_SYSTEM_CHROMIUM=1`, relying on system `chromium-browser` for frontend smoke tests.

Linux AppImage smoke test:

```bash
bash tools/smoke_test_appimage.sh
```

This launches the AppImage in headless mode, polls the bridge and site HTTP endpoints, verifies responses, then stops the app with `SIGTERM` and requires its teardown: the site and bridge must stop answering and no `__child_site__`/`__child_bridge__` process may survive. That gate exists because an app that leaves its servers behind keeps the next launch off the default ports, so a green smoke run would otherwise hide a broken quit.

The same CI lane records the AppImage's click-to-interactive startup figures with
`tools/measurements/desktop/spawn_startup.py` and uploads `spawn-startup.json`/`.md` as the
`spawn-startup-appimage-<version>` artifact. The Linux launcher cannot observe a window paint, so the
report labels its window mark `launcher-inferred`; the step is advisory (`continue-on-error`) until a
Linux baseline exists, and should not be read as a release gate.

AppImage execution notes:

- Direct execution requires FUSE: `sudo apt install libfuse2` on Ubuntu 24.04+. Use `--appimage-extract-and-run` as a FUSE-free workaround.
- CI workflows use `--appimage-extract-and-run` to avoid FUSE dependencies on runner images.
- The AppImage bundles the `baluffo-updater` helper at its root. In-app updates replace the AppImage file itself, so the AppImage must live in a folder the user can write to; the update preflight refuses a read-only location with a clear message instead of failing mid-install.
- The Linux update manifest is signed by this workflow and published by `Release` (`baluffo-desktop-update-manifest-linux.json`). It names the AppImage in `portable_artifact`; the client picks it by platform, so the Windows manifest is untouched.
- `build-linux` also runs `npm run test:frontend:packaged:update-rehearsal:appimage`: a second build acts as the update target and the running AppImage updates itself against a locally served, locally signed release. See the packaged AppImage update rehearsal contract in [testing.md](testing.md).

## Verification Checklist

### Shared Release Gates

Before any release:

1. Record `app_version`, `updater_version`, `data_schema_version`, and `manifest_schema_version`.
2. Run the canonical release preflight on the exact commit you plan to push or tag:
   - `npm run release:preflight`
   This is `release:preflight:fast` followed by `release:preflight:packaged`. The fast half (`lint:precommit`, `lint:deadcode:js`, `test:py:extended`, `test:frontend:unit`, `security:js`, `check:published-version`) is independent of the packaged build, so a packaged-lane failure can be fixed and resumed with `npm run release:preflight:packaged` alone; rerun `build:portable-exe:prepare` first only when the fix changes what goes into the EXE. `release:preflight` remains the one command for a complete pass.
   This includes the pre-commit `gitleaks` scan through the existing lint lane.
   Local preflight does not fully exercise GitHub secret-backed packaged sync config generation unless a valid non-secret test PEM path or env value is provided for that run. Treat packaged sync private-key handling as uncovered until the local lane or the release CI lane has executed that path.
3. If you need to debug a failing lane individually, rerun the underlying command directly:
   - `npm run lint:precommit`
   - `npm run test:py:extended`
   - `npm run test:frontend:unit`
   - `npm run security:js`
   - `npm run test:frontend:packaged`
   - `npm run test:frontend:packaged:update-panel-gate`
   - `npm run test:frontend:packaged:admin-startup`
   - `npm run test:frontend:packaged:admin-reclaim-startup`
   - `npm run test:frontend:packaged:fetch-evidence`
   - `npm run test:frontend:packaged:sync-rehearsal`
   - `npm run test:frontend:packaged:update-rehearsal`
   - `npm run test:frontend:packaged:update-repair-rehearsal`
   - `npm run test:frontend:packaged:update-reextract-rehearsal`
   - `npm run test:frontend:packaged:orphan-reclaim-rehearsal`
   - `npm run test:frontend:packaged:browser-job-rehearsal`
   - `npm run test:frontend:packaged:desktop-lifecycle-rehearsal`
   - `npm run test:frontend:packaged:active-task-close-rehearsal`
   - `npm run test:frontend:packaged:task-abort-schedule-rehearsal`
   - `npm run test:frontend:packaged:first-run`
   - `npm run test:frontend:packaged:jobs-feed-recovery`
   - `npm run test:frontend:packaged:admin-active-run`
   - `npm run test:frontend:packaged:jobs-pipeline`
    - `npm run probe:desktop:startup:jobs:cold`
    - Linux lanes:
      - `npm run test:py:linux`
      - `npm run test:frontend:linux`
      - `npm run build:linux`
      - `bash tools/smoke_test_appimage.sh`
    For CI release failures, inspect artifacts before inferring root cause:
   - `gh run view <run-id> --log-failed`
   - `gh run download <run-id> --dir .tmp/release-run-<run-id>`
   - Inspect the packaged smoke report JSON first when a packaged desktop lane fails.
4. Validate any declared migrations and rollback behavior.
5. Rehearse the release on a staging machine before publish.

### Shared Desktop + Container Public Closeout

When one version is intended to be both the public desktop release and the container release:

1. Confirm `main`, `origin/main`, `src/app_version.py`, `docs/CHANGELOG.md`, and release metadata all name the same version, and confirm the target tag/release does not already exist.
2. Run `npm run release:preflight` on the exact commit to tag, then confirm the repo is still clean. If a packaged lane fails after the fast half passed, fix it and rerun `npm run release:preflight:packaged`.
3. Build local desktop artifacts for the same version: `npm run build:portable-exe -- --bundle-version <version>` and `npm run build:ship-bundle -- --bundle-version <version>`, then verify the portable ZIP embeds `app/current.txt == <version>` and `APP_VERSION = "<version>"`; the ship recovery ZIP is written by the Windows channel workflow's compression step, not by the local build.
4. Create an annotated `v<version>` tag only after local gates and artifact checks pass, push only that tag, and watch the one `Release` workflow it starts: a `validate` job first checks the tag against `src/app_version.py` (it runs the checker from the ref the workflow was dispatched on and reads the tag's own file with `git show <tag>:src/app_version.py`, because an archived tag can predate the checker), then its `windows`, `linux`, and `container` jobs build in parallel and its `publish` job runs only after all three have succeeded. The publish job creates the release as a **draft**, uploads the five channel assets, confirms all five are attached in the `uploaded` state and that every asset this run rebuilt matches its local size, and undrafts only after every check passes. A failed upload inside the job therefore leaves the release a draft instead of a public release with 3 of 5 assets. A failed channel skips the job: a fresh tag then has no release, and a recovery leaves the existing release as it was. Pushing the tag now runs the same pre-push gate as `main` (`lint:precommit:ci` plus `lint:deadcode:js`), so a green local run is still the only thing standing between you and a published release — the tag push is not a bypass.

Steps 5–8 are one command once the tag workflows have finished: `python tools/verify_release.py --tag v<version>`. It fails on a draft or prerelease, a stale draft release at the same tag, a missing asset, a manifest whose signature does not verify against the committed public key, an artifact URL, digest or size that disagrees with the uploaded asset, a tag that is not annotated or that disagrees with the local tag, a `v<version>` image that is not a `linux/amd64` plus `linux/arm64` OCI index labelled with the tagged commit, a bare `<version>` tag that is not the same multi-arch index as `v<version>` (Umbrel runs the bare tag, so checking only `v<version>` could pass while the store served older bits), and — when verifying this tree's own version — an Umbrel pin in `deathuman-baluffo/` that disagrees with the release. A historical `--tag` notes both instead of failing, because a past release cannot be made to match today's tree. It prints the final index digest and the per-platform digests for step 10. Run the checks below by hand only to explain a failure.

5. Verify the GitHub release is published, not draft, not prerelease, that release notes came from the matching `docs/CHANGELOG.md` version section, and that no stale draft release shares the tag. If the publish job failed, the release is a draft (or absent) and is invisible to clients; inspect it with `gh api repos/<owner>/<repo>/releases/<id>` (`"draft": true`), fix the failing channel or artifact, and re-run the `Release` workflow — the publish job reuses the draft, re-uploads with `--clobber`, re-confirms all five assets, and only then undrafts. Do not undraft a draft by hand: the five-asset confirmation is the release guarantee. Without `GITHUB_TOKEN` or `GH_TOKEN`, drafts are invisible to `verify_release.py`; list them with `gh api --paginate repos/<owner>/<repo>/releases --jq '.[] | select(.draft) | {id, tag_name, created_at}'`. Delete a stale draft only with explicit user approval (`gh api -X DELETE repos/<owner>/<repo>/releases/<id>`); never delete the published release, and deleting a draft does not delete its tag.
6. Verify release assets: portable ZIP, ship ZIP, desktop update manifest, Linux AppImage, and `baluffo-desktop-update-manifest-linux.json` when the Linux workflow publishes it.
7. Download `baluffo-desktop-update-manifest.json` (and the Linux manifest) and confirm its version, channel, schema, key id, signature, minimum updater version, rollback flag, portable artifact URL, checksum, and size match the release asset.
8. Reconfirm GHCR `ghcr.io/deathuman/baluffo:<version>` after tag-side workflows finish, recording the final index digest and `linux/amd64` plus `linux/arm64` platforms.
9. If a host deployment is in scope, reconfirm it on the shipped version with `/app/ready`, `/ops/health`, `/tasks/run-jobs-pipeline-status`, `/ops/task-state?view=summary`, and `/sync/status?view=summary`.
10. Record commit, tag, release URL, workflow run ids, asset names/sizes, manifest evidence, GHCR digest/platforms, deployment endpoint status, and residual risks in Basic Memory, and update `current-focus` when the release state changed.
11. Commit and push the curated BaluffoMemory repo as part of this closeout, not after it. Commit unrelated uncommitted notes as a curated backlog instead of deferring them; stop for the user only when a file is ambiguous, secret-bearing, or not a continuity note. Follow the [Git-Backed Closeout Checklist](../tools/mcp/BASIC_MEMORY.md), then require `python scripts/ai_env_check.py` to report `OK    memory_vault  BaluffoMemory clean and pushed`; a failed push is reported with the pending status and exact retry command, and is not closeout.

### Protecting Repo-Local Runtime Data During Release Prep

Runtime-owned `data/` files are rewritten by the app during normal local use, so they are **not** release content: never stage them in a release commit.

`scripts/precommit_gate.py` excludes this set from its changed-mode collection, so an ordinary commit is no longer blocked by their working-tree churn. Seven of the eight are **untracked** — they were deliberately untracked so a stale multi-megabyte ledger can never be committed or shipped — and only the tombstones file is still tracked, because it is canonical registry state that must survive:

- untracked: `data/desktop-startup-metrics.jsonl`, `data/jobs-fetch-tasks.json`, `data/jobs-lifecycle-state.json`, `data/jobs-source-state.json`, `data/jobs-success-cache.json`, `data/source-discovery-candidates.json`, `data/source-discovery-report.json`
- tracked: `data/source-registry-tombstones.json.gz`

`data/jobs-fetch-report.json` is also excluded when present, and is untracked in this repo.

CI scopes the same gate with `--exclude-root data`, so both paths agree. `tools/repo_health/workflow_policy.py` holds both declared sets and fails if a runtime artifact is re-tracked (`test_runtime_owned_untracked_data_files_stay_untracked`) or if a genuinely tracked one is dropped from `EXCLUDED_FILES` (`test_runtime_owned_data_files_are_tracked`).

When a release commit must be built from a clean tree, preserve local runtime state rather than discarding it:

1. Stash only the runtime files before release prep:
   `git stash push -m "pre-release local runtime data v<version>" -- data/`
2. Do the release work on the clean tree.
3. Restore afterwards with `git stash pop`, then verify each file matches the preserved blob:
   `git rev-parse "stash@{0}:<path>"` against `git hash-object -- <path>`.
4. Expect those files to stay dirty afterwards. Dirty runtime data is the normal local state, not a failed restore.

### Recovering A Release Without Moving Its Tag

Release tags are immutable. When a tagged workflow fails and the fix belongs on `main`, rebuild the release assets from `main` while keeping the original tag and commit:

```powershell
gh workflow run release.yml --ref main `
  -f release_tag=v<version> -f bundle_version=<version> -f channels=linux-only
```

- `--ref main` dispatches from the **fixed** `main`, not the tag, so the recovery run uses current workflow code. Dispatching without it checks out the tag's original commit and reproduces the same failure.
- `release_tag` targets the existing release; nothing is deleted, moved, or recreated.
- `bundle_version` must match the tag's version or the published asset names will disagree with the release.
- `channels=linux-only` rebuilds the Linux AppImage and Linux manifest and skips the Windows rebuild; use `channels=all` when the Windows assets also need rebuilding. Neither rebuilds the container image: it belongs to the tag, and container-side fixes ship as a new patch version.
- The rebuilt assets carry `main`'s fixed code at the tag's version: each channel pins `APP_VERSION` to `bundle_version`, so the AppImage, its manifest and the update rehearsal all agree with the release they are attached to.
- The pin reads the version's release notes from `docs/CHANGELOG.md`, falling back to `docs/CHANGELOG-ARCHIVE.md`, so an older published tag whose section has left the clamped changelog (for example `v0.3.070`) can still be recovered.

A `channels=linux-only` recovery of an already-published release rebuilds the Linux assets, but the publish job then makes **no writes**: the release is public and already holds all five contract assets, so the run verifies them and prints the 5/5 evidence. It therefore cannot validate the draft create/poll/undraft fix — the create and its five-read poll need a release that does not exist yet, while a release left as a draft exercises only the PATCH, upload and undraft half. A public release that is missing an asset fails the publish job instead of receiving new bytes; publish such a fix as a new patch version.

A failed publish no longer leaves a public partial release: while the release is a draft, rerunning the workflow (or the failed `publish` job) reuses that draft, re-uploads the rebuilt assets with `--clobber`, re-runs the five-asset confirmation and only then undrafts. **A job rerun is not limited to the failed job**: GitHub also reruns the jobs that depend on it, so a channel rerun reaches `publish` even when nothing about the release changed. The publish job therefore asks `tools/release_publish_plan.py` first and treats a public release as read-only: it skips a public release that already holds all five assets, and fails one that is missing an asset instead of repairing it silently. An already-published release cannot be made atomic retroactively — its bytes are not replaced after publication; ship the fix as a new patch version. Never publish a draft by hand before all five assets are attached; a duplicate draft and published release sharing a tag is refused by the stage step and reported by `verify_release.py`.

Verify the recovered release with `python tools/verify_release.py --tag v<version> --skip-image`: it checks the tag, every asset and both signed manifests, and skips the GHCR image because a recovery does not rebuild it. After the run completes, re-verify the published assets against the refreshed desktop update manifest: version, channel, schema, key id, signature, `portable_artifact` and `ship_recovery_artifact` URLs, checksums, and sizes.

`docs/RELEASE.md` forbids moving or recreating tags for both desktop and container recovery; container-side fixes ship as a **new patch version** instead.

### Checkpoint Recovery: `last-known-good` and `rollback-<date>`

`last-known-good` and `rollback-YYYY-MM-DD` are movable **source-sync checkpoint**
tags, not release tags. The `source-sync-checkpoints` workflow force-updates both
to the commit whose `validate-source-sync` run succeeded on `main`; unlike a `v*`
release tag, they are expected to move. The date is the UTC validation date, so
the newest pair normally equals current `main`. That is normal, not a recovery
point: `last-known-good` is not a stable last-known-good app release, and it can
already contain the source-sync change you want to undo.

Validate before relying on either tag:

```bash
python tools/check_checkpoint_tags.py
```

The default run fetches `origin` and compares the local tags with the remote
ones; `--no-fetch` inspects without fetching, and `--local` is for offline work.
It fails when a tag is missing or malformed, when local and remote targets
differ, when a checkpoint is not an ancestor of `origin/main`, or when the newest
rollback tag does not name the same commit as `last-known-good`. A stale
`docs/checkpoint-tag-moves.json` is a warning; `--require-log` makes it a
failure for a strict check.

Pick the dated checkpoint from before the regression. The newest pair normally
equals current `main`, so it cannot show what a recovery would undo. This
example uses the 2026-11-25 checkpoint:

```bash
git diff rollback-2026-11-25..origin/main -- <path>
```

Recover on a branch without moving `main`:

```bash
git switch --create recovery/checkpoint-2026-11-25 rollback-2026-11-25
git diff origin/main..HEAD -- <path>
git restore --source=rollback-2026-11-25 -- <path>
```

The equivalent `last-known-good` flow is the same; use it only when that moving
tag points at the checkpoint you want:

```bash
git diff last-known-good..origin/main -- <path>
git switch --create recovery/checkpoint-last-known-good last-known-good
git diff origin/main..HEAD -- <path>
git restore --source=last-known-good -- <path>
```

Replace `2026-11-25` with the date before the regression. Quote a placeholder
name such as `"rollback-YYYY-MM-DD"` in a shell: the angle brackets are
redirection syntax otherwise. `last-known-good` works in the same commands when
it points at the checkpoint you want; use `rollback-<date>` when you need a
specific older point, because `last-known-good` moves.

Rewinding `main` is a separate, destructive decision: prefer reverting the bad
commits, and force-push `main` to a checkpoint only with explicit approval.
Checkpoint recovery must never move a `v*` release tag.

Record a move after the workflow or a recovery changes the pair:

```bash
python tools/check_checkpoint_tags.py --record \
  --reason "validated main checkpoint advanced for <context>"
```

Commit the updated `docs/checkpoint-tag-moves.json` with the recovery note. This
log is a deliberate recovery snapshot, not an automatic journal: the workflow
moves the tags, and the log changes only when you run `--record` and commit it.
Record the pair before and after a recovery; do not read the log as every
automatic checkpoint move. It keeps the current pair and every recorded
`from`/`to`, so the previous pointer survives the next move.

### A Live Container Tag Is Mutable Until The Next Bump

Tags are immutable for *release assets*. A **published container tag is not**: GHCR lets any
`Build Container` run overwrite `ghcr.io/deathuman/baluffo:<version>` in place, and the workflow fires on
any push touching shipped code while the version in `src/app_version.py` is unchanged.

This is not hypothetical. On 2026-10-01, pushing the Q4/Q5 CSS deletion (`3f33e089`) republished the
already-released `0.3.001` tag and moved it from `sha256:f6fa5b37` to `sha256:0d0f194c`. Nothing failed, no
lane went red, and the `v0.3.001` **release assets** (built earlier, at `af63e63b`) do not contain the
change — so the GitHub release and the container now hold **different code under one version string**.

The version gate did not catch it, by construction. `container_version_policy.py` evaluated the window
anchored at the last version bump, and `evaluate_window` returned clean if **any** shipped commit in that
window declared release-tag intent:

```python
if any(_has_valid_release_tag_intent(commit, current_version) for commit in shipped):
    return []
```

One intent line discharged the whole window, and the window only reset at a bump. So once a commit declared
`Release-tag: v<next>` while `<current>` was still published, **every later shipped push republished the live
tag silently** — and because an install can only compare version strings, none of those republishes ever
told an existing install to update. That gate is fixed; see below.

- **Shipped code is not landable on `main` while the current version tag is published**, unless the same
  commit bumps the version. Either bump `src/app_version.py` in that commit, or keep the change on a branch
  and release it by tagging. Non-shipped work (`.github/`, `tests/`, `docs/`, and `tools/` outside the runtime leaf) is always safe.
- **The build itself refuses an already-published version.** `build-container.yml` runs
  `python scripts/check_published_version.py --strict` on branch pushes before Buildx, so a shipped
  push under an unchanged, already-published version fails instead of overwriting the tag — including a
  version that was never tagged locally, which is the case the offline gate cannot see.
- **Check the digest after pushing shipped code**, not only before a release:
  `python scripts/check_published_version.py --version <current>`. Run before the push it is a pre-flight
  warning; run after, it is a report about a fact that already exists.
- **Record the digest a version actually ends on.** `0.3.001` shipped as `f6fa5b37` and now resolves to
  `0d0f194c`; both are true at different times and only the second is current.

This is now **enforced**. `check_container_shipped_code_version_gate` computes whether the current version
carries a git release tag and, when it does, drops the shipped commits that are ancestors of that tag (they
are inside the published image already) and then fails on whatever shipped code remains — intent included. A
`Release-tag: v<next>` line no longer authorises overwriting a published `v<current>`; the version has to
actually move. The remedy is in the failure message: bump in a commit that itself touches a shipped path —
together with the shipped code or after it — or branch and release by tagging. Bumping *before* the shipped
commits does not close the window: it only opens a new one that those commits then fail.

Enforcement starts at the commit, not after it. The local pre-commit hook used to skip this gate, and even
skipping it would not have helped: the window only contains commits that already exist, so the commit being
created was invisible to it. `scripts/precommit_gate.py` now runs
`check_pending_shipped_code_version_gate`, which reads the **index** — the staged paths and the staged
`src/app_version.py` — and fails when shipped paths are staged against a released version. A bump staged in
the same commit passes, because it opens a new window. The window check stays a pre-push and CI gate, and is
what catches a commit made with hooks disabled.

Two deliberate limits:

- **The git tag is the release marker, not a GHCR query.** That keeps the gate offline and deterministic in
  pre-commit and pre-push, where a network call would add two round-trips and fail without a registry — and
  because `AGENTS.md` bans `--no-verify`, a flaky gate means stuck commits rather than a bypass. The cost is
  that a version that reached GHCR without ever being tagged reads as unreleased to this offline gate.
  `build-container.yml` closes that case with the online strict check on branch pushes, so the image still
  cannot be republished under a version an install may already run.
- **Republishing is allowed only until GHCR has the version.** The offline gate stays permissive inside a
  bump-to-tag window; the online strict check in `build-container.yml` is what ends it. Once the image is on
  GHCR the version string is installable and an install only updates when that string moves, so a further
  shipped push must bump instead of overwriting the tag.

`package.json` and `package-lock.json` are both in `NON_SHIPPED_PATTERNS` for the related reason that a
dev-dependency bump should not rebuild a published image at all — see `NON_SHIPPED_PATTERNS` in
`tools/repo_health/container_version_policy.py`. The lockfile was registered first and the manifest that
produces it was not, so a grouped Dependabot bump of `eslint` and `knip` was still counted as shipped code
and still failed `check_container_shipped_code_version_gate` against a released tag (PR #12). A routine
toolchain bump must need neither a version bump nor release-tag intent to land.

The exclusion is path-level and therefore only as sound as the manifest it covers, so
`test_package_json_declares_no_runtime_dependencies` asserts that `package.json` carries no runtime
`dependencies` section. Dev deps install into the image's build stage only — `Dockerfile` runs `npm ci` in
a frontend stage and copies forward just the built `.container-frontend` bundle — so the file can change the
image digest (`.dockerignore` keeps it in the image) without changing what the app does. If a runtime
dependency is ever added, both files must leave `NON_SHIPPED_PATTERNS` and the `paths` filter in
`.github/workflows/build-container.yml` together, which
`test_container_workflow_paths_ignore_stays_aligned_with_guardrail` then enforces.

### Ship Bundle Verification

1. Build the ship bundle for the target version.
2. Confirm launcher scripts exist in the bundle root.
3. Confirm `app\versions\<app_version>\packaging\github-app-sync-config.template.json` exists.
4. Confirm each version page loads one build-time bundle -- `admin.html` → `frontend/admin/admin.<hash>.js`, `jobs.html` → `frontend/jobs/jobs.<hash>.js`, `saved.html` → `frontend/saved/saved.<hash>.js` -- and that `app\version-hashes.json` lists each asset and its rewritten page.
5. Confirm `data\` contains seeded defaults, including `data\defaults\source-registry-*.seed.json`, not repo-local runtime registry artifacts such as `source-registry-active.json`, `source-registry-pending.json`, or `source-approval-state.json`.
6. Validate the manifest against `docs/update-manifest.schema.json`.
7. Apply the update on staging with `.\apply-update.ps1`.
8. Confirm:
   - `app\update-state.json` ends in `ready`
   - `app\current.txt` points to the target version
   - persisted user/runtime data remains intact
   - support bundle generation works

### Portable EXE Verification

1. Build the cache-backed portable EXE for the target version.
2. Confirm:
   - `dist\baluffo-portable\Baluffo.exe` exists
   - `dist\baluffo-portable-<version>.zip` exists
   - `_out\latest\build\portable\Baluffo.exe` was refreshed from the same portable output
   - the embedded `ship\` bundle exists
   - the embedded Playwright browser payload contains only the required `chromium_headless_shell-*` cache, not full Chromium, Firefox, WebKit, ffmpeg, winldd, or other local cache siblings
   - the packaged updater rehearsal source runtime exercises install handoff with optional `psutil` removed
3. Run packaged desktop smoke validation:

```powershell
npm run test:frontend:packaged
npm run test:frontend:packaged:sync-rehearsal
npm run test:frontend:packaged:orphan-reclaim-rehearsal
npm run test:frontend:packaged:browser-job-rehearsal
npm run test:frontend:packaged:desktop-lifecycle-rehearsal
npm run test:frontend:packaged:active-task-close-rehearsal
npm run test:frontend:packaged:task-abort-schedule-rehearsal
npm run test:frontend:packaged:first-run
npm run test:frontend:packaged:jobs-feed-recovery
npm run test:frontend:packaged:admin-reclaim-startup
npm run test:frontend:packaged:admin-active-run
npm run test:frontend:packaged:jobs-pipeline
npm run test:frontend:packaged:update-rehearsal
npm run test:frontend:packaged:update-path-rehearsal
npm run test:frontend:packaged:update-rollback-rehearsal
npm run test:frontend:packaged:update-repair-rehearsal
npm run test:frontend:packaged:update-reextract-rehearsal
npm run probe:desktop:startup:jobs:cold
```

The `npm run test:frontend:packaged:update-path-rehearsal` lane rehearses the same helper-driven update from an install that reports an older version, and additionally requires the relaunched bridge to answer `/ops/health` with `startupReady: true` over a complete installed tree: every file in the target archive must exist after the install and `ship\app\current.txt` must name the target version, so an update that leaves a partial tree fails the lane even when the running process still answers.
The `npm run test:frontend:packaged:update-rollback-rehearsal` lane forces the same real helper-driven update to fail its readiness check: its signed manifest publishes the next patch version while the archive is the real build, so the relaunched app boots and answers health but can never report the version the helper requires, and the helper records the failure and runs the real rollback. The lane fails unless the helper reports `installStage: rolled_back` with `rollbackVerified: true`, the relaunched app's pid was stopped before the restore (`rollbackStoppedPid`, `rollbackStopVerified`), every previous install file and `shippp\current.txt` came back on disk, and the restarted previous app answers `/ops/health` with `startupReady: true`.
The `npm run test:frontend:packaged:update-repair-rehearsal` lane seeds a terminal `rollback_failed` install with a retained snapshot, posts the panel repair route, and requires the launcher to close, the real helper to restore every previous file and delete the snapshot, and the repaired app to reopen with the seeded local data.
The `npm run test:frontend:packaged:update-reextract-rehearsal` lane seeds the same terminal failure with no usable snapshot, caches the signed manifest for the build's own version, and requires the helper to download, verify, extract, and install that release ZIP while preserving `ship/data`.
The `npm run test:frontend:packaged:update-rehearsal` lane uses a locally generated, self-signed manifest. As a release-closeout step, additionally validate the updater end-to-end against the real published manifest and assets (signed by the release key) once the GitHub release is live, so the signed publish path — not only the local rehearsal — is confirmed accepted by the updater.

These packaged smoke commands validate the direct `dist\baluffo-portable\Baluffo.exe` artifact. Normal release and perf lanes reuse the same content-addressed portable build when its fingerprint is current; cold startup coverage gets a fresh runtime data/profile state rather than a rebuilt executable. Local portable builds also mirror the successful output to `_out\latest\build\portable\Baluffo.exe` so the familiar latest path does not remain stale after `npm run build:portable-exe`.
The first-run packaged smoke is deterministic: it opens Jobs from a cold isolated runtime, lets the real Jobs UI start the bootstrap route with `BALUFFO_PACKAGED_SMOKE_BOOTSTRAP_MODE=controlled-heartbeat-success`, avoids live Google Sheets, keeps the backend active past a smoke-shortened UI timeout boundary with fresh task-live heartbeats, asserts the running report/task state, renders the promoted one-row feed, verifies no duplicate post-success bootstrap starts, and captures computed-style checked light/dark popup artifacts. It also proves the packaged bundle's pins at runtime: the lane runs the executable's child-script mode against the portable's own active version tree runner, launches the bundled Chromium through the shipped `ship/runtime_pins_probe.py`, waits for the page's `/js-proof` response (status included) before closing the browser, and fails the release unless Scrapy is 2.20.0, Playwright is 1.65.3, the rendered page executes its JavaScript, the crawl actually fetched the page, and the fetch report carries the `playwright/*` counters with `browserRequested`/`browserEnabled`/`browserFallbackReason`.
The Jobs missing-feed recovery packaged smoke seeds a completed pipeline row and a successful fetch report with no feed at all, then requires the real Jobs page to start `/tasks/run-jobs-bootstrap`, keep the missing-feed error off screen, and render the promoted row from the rebuilt static feed. It is the regression gate for a past pipeline run making a lost feed unrepairable.
The Jobs-page packaged smoke is now a terminal-success gate: it must launch the Jobs pipeline, observe visible running progress, and then reach a non-error terminal state. It uses a smoke-only stub-success pipeline mode so the lane stays deterministic and does not run the full real discovery/fetch/sync workload.
The task-abort/scheduler packaged rehearsal drives the shipped bridge through `POST /tasks/run-jobs-bootstrap`, `POST /tasks/abort`, and `POST /tasks/jobs-pipeline-schedule`, then verifies canceled lifecycle evidence with `user_abort_requested` and one scheduled pipeline terminal success in smoke-only `stub-success` mode.
The packaged sync rehearsal gate validates the shipped `github-app-sync-config.json` inside the artifact, fails if it is machine-derived, and then drives `/sync/test` against a local fake GitHub App endpoint so the release gate exercises packaged auth/read portability without hitting real GitHub.
The updater rehearsal gate exercises the real packaged `N -> N+1` helper-driven install path, including portable ZIP download staging, relaunch verification, and preservation of the resolved local-data root.
The orphan-reclaim rehearsal gate seeds stale packaged `site` / `bridge` children plus stale desktop session state, relaunches the packaged app on the same ports, and fails unless startup metrics prove the launcher reclaimed both stale children instead of retrying or silently degrading.
The browser-job rehearsal gate forces managed Chromium app-mode launch, requires early browser job-attachment telemetry, and then kills only `Baluffo.exe` to prove the attached/live browser PID exits before any smoke cleanup backstop runs.
The desktop lifecycle rehearsal gate blocks desktop lifecycle POST/beacon traffic from a controlled page while non-health page traffic continues, proves the owner session does not false-idle-close past a short smoke-only timeout, then proves real page/window shutdown releases the launcher, browser proof PID, and desktop ports.
The active-task close rehearsal gate starts a deterministic active bootstrap task, accepts the real desktop close confirmation through smoke-only CDP, and fails if the launcher reopens the browser or enters the fatal active-work path instead of exiting and releasing child processes.

Optional additional cache-backed smoke validation:

```powershell
npm run probe:desktop:startup:cold
```

Release preflight already includes `npm run probe:desktop:startup:jobs:cold` as the separate cold Jobs startup threshold gate. That probe is startup-profile coverage only; first-run bootstrap timeout/recovery correctness belongs to `npm run test:frontend:packaged:first-run`. Its `startup-profile-summary.json` also carries a `spawnClock` block (spawn -> launcher start, window shown, first interactive), so every preflight report records the click-to-window figure beside the stage table. For a warmer startup path, use `npm run probe:desktop:startup:warm`.
For the canonical startup measurement architecture and the preferred `perf:startup:*` command surface, see [`startup-probe-architecture.md`](startup-probe-architecture.md).

4. Confirm desktop startup, bridge readiness, the full packaged smoke, and the Jobs-page no-Admin pipeline smoke all pass in the smoke output.
   - The Jobs-page smoke should not be considered passed if the backend pipeline enters `stage=error` or reports a non-empty `error` after startup.
5. If sync credentials are packaged, confirm the packaged runtime still resolves the expected sync config and smoke remains green.

### Local Preflight vs CI Gate Coverage

`npm run release:preflight` composes two independently runnable halves. `release:preflight:fast` runs the all-files pre-commit gate, the knip JavaScript dead-code scan, the extended Python suite, frontend unit tests, the npm dependency security audit, and the published-version check. `release:preflight:packaged` runs the portable EXE build, the packaged smoke and rehearsal lanes above (including `admin-startup`, `admin-reclaim-startup`, `admin-active-run` and `fetch-evidence`), and the cold Jobs startup probe. Run the fast half while iterating; after a packaged-lane failure, rerun `release:preflight:packaged` alone, and rerun `build:portable-exe:prepare` first only when the fix changes packaged inputs. It intentionally does not run every release gate:

- `npm run typecheck:py` (mypy) is not part of `release:preflight`, but it is not unowned locally: it is a `stages: [pre-push]` hook selected by `PRE_PUSH_HOOK_IDS` in `scripts/precommit_gate.py`, and `run_changed` (the commit path) runs it too, so a type error fails the **commit** rather than surfacing seconds later at push. It therefore stops a push to `main` or to a `v*` release tag before it reaches the remote; feature branches and `rollback-*` tags are deliberately ungated.
- `npm run lint:deadcode:js` (knip) **is** part of `release:preflight:fast`, placed directly after the pre-commit gate. It costs about 2s, and it is the one gate that could otherwise fail a push for a reason no other preflight lane sees: it is not a `.pre-commit-config.yaml` hook and not in `PRE_PUSH_HOOK_IDS`, so a dead export reached `main` through a green preflight before `.githooks/pre-push` gained its direct call. Preflight and the push hook run the identical script, so the same dead export now fails locally, before the push, rather than after it.
- The container Jobs boot performance gate (`jobs-boot-perf.yml`) builds and runs the real container; it is deliberately not part of local preflight because preflight has no live container.
- `eslint` has one definition: `.pre-commit-config.yaml` declares it `stages: [pre-push]` with `entry: npm run lint:js`, and `scripts/precommit_gate.py` selects that stage explicitly. The hook used to carry its own `npx eslint . --ignore-pattern ...` line whose patterns were already a strict subset of `eslint.config.js`, so it could drift away from the config it shadowed; it now calls the same npm script everything else uses. It is enforced by the commit hook (`lint:precommit:changed`), by `lint:precommit:ci` in CI, on `main` and `v*` tag pushes, and by preflight. The only bypass is `--no-verify`, which is forbidden.

`npm run check:published-version` (lane 4 of preflight) queries GHCR for the current `APP_VERSION` and warns when that version is already published. It exists because the container version gate validates release *intent* but is deliberately offline — it cannot see whether the version it is asking you to publish has already shipped, which is the 0.2.140 reuse trap in another disguise. It is warn-only by default (republishing inside an open release window is sometimes intentional); `--strict` turns an already-published version into a failure. A registry that refuses the lookup (401/403) is reported as inconclusive and also fails `--strict`: an authorization problem is not evidence the tag is free to push. A network failure degrades to a "verify manually" notice rather than breaking preflight, and it is intentionally **not** part of the always-on `repo_guardrails` set so that gate stays fast and offline.

Do not read "preflight passed" as "all gates passed"; the tag-push workflows run the remaining lanes.

#### Local Preflight vs Tag Workflow: Known Divergences

`release:preflight` and the tag workflow's `Run release gates` step are **not** the same command set, and a green preflight does not predict a green tag run. The concrete differences:

| Lane | `release:preflight` | `release.yml` `windows` job's release gates | Enforced elsewhere |
| --- | --- | --- | --- |
| `npm run lint:precommit` (all-files gate) | yes | no | `lint.yml` runs `lint:precommit:ci`; the pre-push hook runs it on `main` and `v*` tags |
| `npm run security:js` | yes | no | `lint.yml` |
| `npm run check:published-version` | yes | no | `build-container.yml` runs it with `--strict` on branch pushes, before the image is built |
| Portable prepare (`--skip-zip`) | yes | yes | — |
| `test:frontend:unit`, `test:py:extended` | yes | yes | `test.yml` also runs both |
| Packaged smoke + rehearsal lanes (15 at tag time, 20 in preflight) | yes | yes | **nowhere else — preflight/tag-time only, by decision** |
| `npm run probe:desktop:startup:jobs:cold` | yes | yes | — |
| `npm run lint:deadcode:js` | yes | no | `lint.yml`, plus the pre-push hook on `main` and `v*` tags |
| `npm run typecheck:py` | no | no | `lint.yml`, plus the commit hook and the pre-push hook on `main` and `v*` tags |

Two rows deserve a note:

- **`check:published-version` now has an automated home.** The manual preflight keeps it warn-only, but `build-container.yml` runs it with `--strict` on branch pushes, before QEMU, Buildx or the image build. A container-affecting push under a version GHCR already serves therefore fails the build instead of overwriting the tag: `deathuman-baluffo/umbrel-app.yml` still names the version an existing install already runs, so nothing would tell that install to update. Tag pushes and manual dispatches are exempt because they are the deliberate release and recovery paths, and a registry outage still degrades to a skip rather than blocking every build.
- **The tag workflow runs 15 packaged desktop lanes; local preflight runs 20.** The tag's `Run release gates` step has 19 commands in total, 15 of them packaged. Preflight adds `admin-reclaim-startup` and the update path/rollback/repair/reextract rehearsals. The tag-time set is a deliberate trade-off, not an oversight: these are the slowest and most environment-sensitive lanes (measured `Run release gates` at 17m26s in CI), and the cost of running them on every push was judged higher than the benefit. The accepted consequence is that a regression in packaged desktop behaviour can reach `main` and is only caught by the next tag's release gate. If a packaged regression ever ships, that is where to look first.
- **`build-linux` adds two gates the table's Windows lane omits.** It runs `npm run typecheck:py` (the Linux mypy pass that caught the 0.3.071 `winerror` fixture) and the AppImage update rehearsal; `build-container.yml` runs its own `check:published-version --strict`. A green `windows` job in `Release` therefore does not cover the Linux or container channels.

The Windows release runner needs **both** Playwright runtimes installed, because the frontend unit lane imports `@playwright/test` while the portable builder imports Python Playwright, and each resolves a different browser revision. `build-portable-exe.yml` installs both and fails fast naming a missing cache entry; a workflow that installs only one will hang the unit lane rather than fail it.

Before running `python scripts/bump_version.py <version>`, author the release compatibility phrases into the `[Unreleased]` changelog section. `repo_guardrails` does not require a "compatibility sentence": `test_release_docs_cover_the_current_public_release_line` asserts four literal substrings — `same-origin Linux container`, `GHCR multi-arch image publishing`, `wildcard browser CORS allow headers`, `desktop localhost bridge compatibility` — inside the new `## [<app_version>] - <date>` section, which must also carry a Keep-a-Changelog `###` subsection and at least one `- ` bullet. Bumping prose-free `[Unreleased]` content therefore fails `release:preflight` on the docs guardrail.

`test_top_release_notes_stay_user_readable` additionally bounds the shape of that top section — at most 2,000 words and no bullet over 1,200 characters — and prints a non-blocking advisory when implementation detail leaks in. It never scans historical sections.

The same release commit is also where the changelog's **clamp** is applied. `docs/CHANGELOG.md` holds only the newest 5 released versions plus `[Unreleased]`; `git log` is the source of truth for anything older. `test_changelog_clamps_released_sections` fails once a sixth released section appears, so adding the new `## [<app_version>]` section means dropping the oldest one in the same commit — otherwise `release:preflight` fails on the docs guardrail.

**The version bump and the note render belong to the release commit, made after every fix is in — never to an ordinary fix commit.** That one command renders `release-notes.md` and the Umbrel `releaseNotes` from the changelog section it moves, so a bump taken before the fixes makes the note and the release disagree: the 0.3.087 listing told an install that nothing had changed while the image carried four changes, and `test_release_notes_artifact_matches_current_version` now fails on that mismatch.

Bumping straight from one released section to the next (as 0.3.004 and 0.3.005 did) is also how a change ends up described twice. `test_no_change_is_claimed_by_two_release_sections` fails when the same bullet appears in two release sections, because it makes each of them appear to ship a change only one of them did. Fold the unreleased sections into the new one and keep each change described once. The single exception is a deliberate **rollup** release that restates an earlier release's notes for users skipping versions: it may duplicate bullets provided it declares that in a blockquote under its heading, exactly as `## [0.3.001]` does.

### Container / Umbrel Verification

Container builds use the checked-in `Dockerfile` and run:

```powershell
python -m src.container_entrypoint --host 0.0.0.0 --port 8080 --data-dir /data
```

Runtime contract:

- The container exposes one HTTP service on port `8080` inside the container.
- UI, static assets, runtime data, and bridge API routes are served same-origin.
- Official container images build generated frontend bundles with `npm run build:container-frontend`; hashed bundle assets are immutable/gzip-capable.
- Desktop ship builds bundle every page with `scripts/build_desktop_frontend.mjs` into that page's module folder (`app\versions\<version>\frontend\jobs\jobs.<hash>.js`, `...\frontend\admin\admin.<hash>.js`, `...\frontend\saved\saved.<hash>.js`) and rewrite that version's `admin.html`, `jobs.html` and `saved.html` to load one asset each, before the version folder is hashed. Admin's and Jobs' entries are shells only: esbuild splitting puts Admin's Ops surface in `frontend\admin\chunks\admin-<hash>.js` (imported after the bootstrap settles) and Jobs' pipeline controller plus desktop update panel in `frontend\jobs\chunks\jobs-<hash>.js` (imported once the feed has rows), and the chunks each entry imports statically are preloaded from that page. The unbundled modules stay on disk; serving a checkout directly (`python scripts/serve_static_site.py`) still uses checked-in unbundled modules.
- Static `/data` serving is allowlisted to public runtime reports, registry/discovery exports, contracts, and defaults; user profile and attachment data stays behind bridge routes.
- `frontend-runtime-config.js` is generated dynamically with `bridge.sameOrigin: true`, `runtime.mode: "container"`, and `runtime.localDataMode: "bridge"`.
- `/data` is the only persistent runtime volume and owns profiles, saved jobs, attachments, reports, logs, source registries, and `baluffo-runtime.db`.
- Desktop-only routes return HTTP 409 with `not available in container mode`.
- Playwright Chromium is baked into the image for deterministic first run.

The public image target is:

```text
ghcr.io/deathuman/baluffo
```

The GHCR workflow builds `linux/amd64` and `linux/arm64` with Docker buildx, one native runner per platform, and joins the two digests into one index. Pull request builds validate the image without pushing; default-branch pushes and the `Release` workflow's `container` job publish to GHCR. Docs, tests, and repo-process-only branch/PR changes are path-filtered out so they do not republish the current app-version or `latest` tags. A `v*` tag builds the image through `release.yml`'s `container` job, which runs alongside the Windows and Linux channels -- only the release publication waits for all three -- and manual `workflow_dispatch` publishes are not skipped by those path filters.

### Umbrel Community App Store

The repository also serves as a community app store. Add `https://github.com/deathuman/Baluffo` in Umbrel's app-store interface, then install the `deathuman-baluffo` package. Its manifest version and container image tag must match the released Baluffo version. The compose service routes through Umbrel's `app_proxy` to the web service on port `8080` with proxy authentication disabled, mounts `${APP_DATA_DIR}/data` at `/data`, and declares host-facing port `8877` in the manifest. Its `releaseNotes` are regenerated from the user-facing categories of the newest `docs/CHANGELOG.md` section by `python scripts/bump_version.py <next>` (the compatibility `### Notes` stay in the changelog); do not hand-edit them, because a store entry written by hand leaves the listing describing a release the install already has.

The normal push and pull-request container workflow filters `umbrel-app-store.yml`, `deathuman-baluffo/**`, and `scripts/bump_version.py`, so store metadata-only edits do not start an image build. A release version bump also changes `src/app_version.py`, which remains a shipped path and triggers the required image build. Tag pushes and manual workflow dispatch remain explicit build paths.

Raw LAN exposure is a supported deployment choice for this channel. Anyone who can reach the host port can access Baluffo UI, Admin, and local-data routes, so do not expose the port to the Internet, public Wi-Fi, or broad VPN peers. The container service is still browser same-origin and must not emit wildcard CORS allow headers for arbitrary external origins.

When a host deployment is in scope, live smoke is required before closeout. Verify:

1. `/ops/health.appVersion` matches the shipped version, `startupReady == true`, and the pipeline is idle unless the smoke is intentionally running.
2. `admin.html` and `jobs.html` return HTTP 200 with fresh cache-busted frontend modules.
3. `/registry/summary` and `/registry/sources?buckets=active,pending,rejected&includeHiddenPending=1` match the latest terminal discovery report's `runtime.registryFinalization` counts.
4. `/sync/status.config.ready == true`, `credentialsPackaged == true`, and `missing == []`.
5. The jobs data feed loads and its count matches the completed pipeline `finalOutputCount` after a pipeline smoke.
6. A manual or scheduled Jobs pipeline terminalizes cleanly, leaves `/ops/task-state?view=summary.count == 0`, writes fetch/discovery evidence under `/data`, and does not fail through an absolute safety-cap timeout.

Record the final commit SHA, workflow run ids, GHCR digest/platforms, deployed version, registry/sync/jobs/pipeline smoke results, and residual risk in Basic Memory.

### Post-Release / Incident Checks

If a tagged release workflow fails:

1. Inspect failed logs and downloaded artifacts before changing code.
2. Confirm whether GitHub release assets, notes, or manifests were published.
3. Do not move, delete, or recreate the release tag without explicit user approval.
4. If tag movement is approved, recreate the annotated tag on the fixed release commit and force-push only that tag.
5. Watch the fresh release workflow and re-check assets, release notes, manifest publication, and rollback availability.

After release:

1. Confirm healthy steady state for the shipped channel.
2. Keep the previous ship-bundle version available for rollback.
3. For a failed ship-bundle rollout, recover with `.\run-all.ps1 -RecoverPrevious` and capture diagnostics with `.\run-all.ps1 -CreateSupportBundle`.
4. If a release secret may have leaked, rotate it before any cleanup work. Run a manual full-history `gitleaks git` audit to classify findings, and only rewrite Git history or tags after an explicit separate approval.
