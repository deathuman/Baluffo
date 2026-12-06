## [0.3.076] - 2026-12-06

### Changed

- The Umbrel app-store entry for an update now describes the update being installed instead of the previous release, so installing Baluffo through the private app store shows what changed in the version on offer.
- The container image no longer ships the repository's development tooling apart from the one import the running app reads, so only that import can still change it.

### Notes

- No app behavior changes: the same-origin Linux container, GHCR multi-arch image publishing, wildcard browser CORS allow headers and desktop localhost bridge compatibility behave exactly as in 0.3.074.
