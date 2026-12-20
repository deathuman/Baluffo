# 0.3.102 live state

- **Release:** `0.3.102`; release commit `a77f4348fc022e5a9ba20d68ede5c584149ea55f`; annotated tag `v0.3.102` (tag object `f2bfa8612ff0272ed0e8d3f8b1244214fe750364`).
- **Release URL:** https://github.com/deathuman/Baluffo/releases/tag/v0.3.102 (published 2026-12-20T06:07:10Z; latest, not draft, not prerelease; 5 assets; notes match `docs/CHANGELOG.md` and `release-notes.md`).
- **Release workflow:** `50586338429` attempt 2 passed all jobs: validate, Linux AppImage, Windows portable, amd64 and arm64 container builds, multi-arch publish, publish. Attempt 1 failed only Linux smoke when the GitHub runner received a shutdown signal during teardown; the failed-job rerun passed.
- **Main checks:** `Lint` `50586019227`, `Tests` `50586019236`, `Build Container` `50586019281`, `validate-source-sync` `50586019305`, `Jobs Container Boot Perf` `50586019264` and `Push on main` `50586018803` completed success on `a77f4348`.
- **Preflight/tests:** Full `npm run release:preflight` exit 0 on `a77f4348` (fast and packaged); pytest `10632 passed, 17 skipped in 303.40s (0:05:03)`; lint pre-commit, complexity baseline and LOC budget passed.
- **Verification:** `GITHUB_TOKEN="$(gh auth token)" python tools/verify_release.py --tag v0.3.102` passed all 41/41 checks (no duplicate draft, 5 assets, signed manifests, annotated tag, Umbrel pin, image tags and labels).
- **GHCR index:** `sha256:0d8c8a5a82fb86d4c67405831b522ca7f5cbb9055b7b26e783489e3d30c977b1`.
- **GHCR linux/amd64:** `sha256:22fb0ee7ba5098619929199116b797dd3ded8b8e36f3f574cd5bf7d219e0c7f9`.
- **GHCR linux/arm64:** `sha256:fa86ccf7f34cd3c355abf8c0a264e8dd27000dbe96bed142ea9be976956572d8`.
- **Release assets (5, uploaded):** `Baluffo-0.3.102-x86_64.AppImage` (141490680), `baluffo-desktop-update-manifest-linux.json` (777), `baluffo-desktop-update-manifest.json` (1044), `baluffo-portable-0.3.102.zip` (240750423), `baluffo-ship-0.3.102.zip` (8889499).
- **Changed since 0.3.101, in plain words:** NetEase `/top-content/` article links are rejected by URL while hiring slugs stay; the shared non-job classifier runs in fetch and finalize with per-group cleanup stats and fixed `is_non_job_provider_row`; Wolf Haus, Linktree and CyberAgent adapter fixes; static chrome, legal, language, social, LinkedIn feed/share and PDF cleanup; idempotent finalize cleanup of published and preserved rows; honest Most Recent blank-date sorting; cleanup time-budget warning no longer counts pipeline wait and incomplete integrity reports as incomplete.
- **Host checks (run on host, not local repo):** the existing Umbrel host was not updated in this task; live host checks remain for the host owner.
- **Unchanged:** release version, tag and release were not changed after publish; no source changed after the release commit; `tools/coverage_pool_audit.py` was not touched.
