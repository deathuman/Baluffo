## [0.3.113] - 2026-12-25

### Fixed

- Breezy progress callback: Provider progress reporting now works for the Breezy HTML board runner. The runner accepts the provider progress callback, so a Breezy fetch no longer stops with a TypeError.
- Tombstoned overdue rows: Publish integrity checks and startup repair no longer report a mismatch for active verification-overdue rows that already have a valid tombstone. The check records the ignored rows with a reason and leaves them restorable, while overdue rows without a valid tombstone still count as a mismatch.

### Changed

- Test stability (test-only, no runtime behaviour change): Detail ordering and workspace cleanup in the detail tests are more stable.
- Test stability (test-only, no runtime behaviour change): Tests avoid clock reads when no background workers exist.
- Test stability (test-only, no runtime behaviour change): Workspace teardown stays fast when no workers are active.
- Test stability (test-only, no runtime behaviour change): A test now waits once for a persistently lingering background worker.
- Release closeout state (no runtime behaviour change): The 0.3.112 release closeout record is saved in the release state notes.
- Compatibility gate docs (docs-only, no runtime behaviour change): The contributor instructions in AGENTS.md now include the compatibility decision gate.

### Notes

- No new features and no UI changes. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.
