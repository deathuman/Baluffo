# 0.3.101 live state

- **Release:** `0.3.101`; release commit `e23c54d2d25a8e0ff4e5a5b75f3995cf767e6da0`; annotated tag `v0.3.101`.
- **Release URL:** https://github.com/deathuman/Baluffo/releases/tag/v0.3.101 (published 2026-12-19T23:15:29Z; latest, not draft, not prerelease; 5 assets).
- **Release workflow:** `50550962123` passed all jobs: validate, Linux AppImage, Windows portable, amd64 and arm64 container builds, multi-arch publish, publish.
- **Checks:** `verify_release.py` passed 41/41; release preflight exit 0; `test:py:extended` 10529 passed, 17 skipped; lint pre-commit, complexity baseline and LOC budget passed.
- **GHCR index:** `sha256:6e6d66890f5d85204c82dd0562b33bcdfe294bf0cb81b758a1f82ee7cdcbc260`.
- **GHCR linux/amd64:** `sha256:0832f05419cc0eeca1253d15d9ebe07c027d29325a1a289845373d36a6d54ab9`.
- **GHCR linux/arm64:** `sha256:6a3327aa1d53777db3fcb0fcb898450249945d1d902ea541ab1a238c9ce2434c`.
- **Changed since 0.3.100, in plain words:**
  - Source reporting now separates honest zero and 304 rows from errors. On the 2,013-row live-sized check: `failedSources=603`, hard errors `601`, retryable hard errors `105`, zero-jobs-kept `432`, skipped or excluded `521`; 459 healthy kept-job sources.
  - `dead_listing_page` is split from `no_jobs` (496 rows on the live-sized check). Static sources with 24 consecutive zero-kept runs and no history of keeping jobs retire automatically; about 795 chronic zero-kept sources are expected to retire on the next live pipeline run.
  - The browser fallback queue is built after retirement: on the live-sized check it falls from 15 to 8 rows, and counted fallback failures fall from 7 to 4.
  - Automatic runtime backups keep one backup, the newest, protected while being restored; Admin shows its age and warns after 48 hours.
  - `BALUFFO_ADMIN_TOKEN` is removed from sheet cleanup and backup restore; the other safeguards stay.
  - A fresh install can restore from an uploaded backup file after preview and confirmation, with busy refusal; the kept backup can be downloaded as a streamed ZIP.
  - Saved Jobs backups and exports include attachment files and records; imports ask for confirmation and save timestamped pre-import copies, keeping the last 5 per profile.
- **Host checks after update (run on the host, not from this local repo):** run the pipeline, then read `/ops/fetch-kpis` and the Action Center numbers for the split counts and wording; confirm the backup panel shows one backup with its age.
- **Unchanged:** release version, tag and release were not changed after publish; no source changed after the release commit; `tools/coverage_pool_audit.py` was not touched; Umbrel host was not updated.
