## [0.3.082] - 2026-12-12

### Changed

- This release carries the 0.3.081 changes under a new version string, so the Umbrel store offers them. The 0.3.081 image was rebuilt as `0.3.081` after it had already been published, and an install that already reports 0.3.081 is never offered that same version again. The code and the behaviour you see are the same as 0.3.081; only the version string and the image are new.

### Notes

- Compatibility is unchanged. Feeds, saved jobs, notes and synced rows keep their format. The desktop localhost bridge compatibility and the same-origin Linux container behave as before, GHCR multi-arch image publishing is unchanged, and no wildcard browser CORS allow headers go to arbitrary external origins.
