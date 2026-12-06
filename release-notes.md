## [0.3.074] - 2026-12-06

### Changed

- The Windows ship recovery ZIP is written by the Windows channel workflow again, as it was before 0.3.073. A local desktop build produces the portable ZIP, the Windows channel workflow compresses the recovery ZIP under the release contract's name, and the release workflow still uploads and verifies all five assets together.

### Notes

- Beyond the ship recovery ZIP, no user-facing surface changes: the same-origin Linux container, GHCR multi-arch image publishing, wildcard browser CORS allow headers and desktop localhost bridge compatibility behave exactly as in 0.3.073.
