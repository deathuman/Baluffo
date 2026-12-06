## [0.3.074] - 2026-12-06

### Changed

- The Windows ship recovery ZIP is written by the release workflow again, as it was before 0.3.073. A local desktop build produces the portable ZIP and leaves the recovery ZIP to the publish step, which still uploads and verifies all five assets together.

### Notes

- Beyond the ship recovery ZIP, no user-facing surface changes: the same-origin Linux container, GHCR multi-arch image publishing, wildcard browser CORS allow headers and desktop localhost bridge compatibility behave exactly as in 0.3.073.
