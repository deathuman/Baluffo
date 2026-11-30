## [0.3.070] - 2026-11-26

### Fixed

- A maintenance pass started from Admin no longer reports the previous pass's start time. The task row was seeded from the last retention result, so a pass requested hours after the previous one showed a duration of hours and sorted below newer rows instead of appearing as the few seconds it took.

### Notes

- Alongside the maintenance-status fix, this release carries the provider-coverage, Admin diagnostics, storage, and support-bundle work merged since 0.3.069. The same-origin Linux container, GHCR multi-arch image publishing, wildcard browser CORS allow headers, and desktop localhost bridge compatibility stay as they are. No feed, saved job, note, or synced row changes format.
