## [0.3.078] - 2026-12-10

### Changed

- The container image now carries the source-registry SQLite cutover tool, so an operator can seed and flip the registry offline from the deployed image. The tool reads the registry through the app's own loader and refuses to run when a bucket file is missing, the authority is not JSON, or the expected counts do not match.

### Notes

- This release keeps the same-origin Linux container, GHCR multi-arch image publishing, desktop localhost bridge compatibility and the rule against wildcard browser CORS allow headers for arbitrary external origins unchanged. No feed, saved job, note or synced row changes format.
