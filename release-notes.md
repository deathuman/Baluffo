## [0.3.104] - 2026-12-20

### Fixed

- Container availability enforcement: the runtime image now sets `BALUFFO_AVAILABILITY_DIRECT_ENFORCE=1` by default (`40baa0ed`), so the first availability sweep runs with `sweepCoverage.mode = enforced` and closes dead rows instead of leaving them published. The container lost enforcement on 2026-11-01 in `a6adb2cd`, which dropped the `web.environment` block while restoring the store manifest. 4,029 published rows currently have a definitive 404/410. The local and test shadow defaults stay unchanged, and there is no UI change and no new Runs row.
- Validation: two new tests cover the Dockerfile default flowing through container availability wiring and a published JSON+SQLite feed row closing on a definitive 404/410 under enforcement. The test LOC baseline was updated for the new tests, and a local run from source closed a real 404 row and removed it from JSON and SQLite.

### Notes

- No data format changed: feeds, saved jobs, notes and synced rows read and write the same as in 0.3.103. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.
