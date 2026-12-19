## [0.3.099] - 2026-12-19

### Added

- Automatic daily backups: the app now backs up its runtime data by itself once a day, at startup or after a successful pipeline run. Each backup includes the app database, registry, runtime state, schedule configuration and local user data, with a hashed manifest and build details. SQLite data is copied through the online backup API and checked before the backup is kept.
- Backup retention: automatic backups keep the newest 7 daily backups and 4 weekly backups, so recent recovery points stay available without filling the disk. Applied pre-change backups older than 30 days are pruned automatically.
- Backup list and restore API: administrators can list automatic backups and restore a verified backup through the bridge API. Restore requires an admin token and explicit confirmation, refuses while a task, pipeline or storage rebuild or reclaim is active, verifies the manifest SHA-256 checksums and SQLite integrity, and restores both app files and local user data.
- Admin backup controls: the Admin Storage panel now shows available automatic backups with their details and offers a guarded restore action, including clear status while a restore is prepared or refused.

### Changed

- Retirement backups: backups taken before retiring data now use the verified SQLite online backup API instead of copying the database file directly, with an integrity check before the backup is accepted.
- Task history cleanup: terminal task cleanup now runs on every cleanup tick, even when no active row is stale, so finished task rows do not wait for an unrelated stale task before being compacted.

### Fixed

- Orphan task rows: terminal orphan progress rows are now closed, and orphan crash rows are kept for 24 hours so they remain visible for troubleshooting before cleanup. Terminal task history is trimmed to the 240-row cap, and trimmed terminal rows are also removed from the SQLite task history while active rows and event-only rows are kept. This stops orphan progress from staying stuck on screen and prevents task history from growing without limit.

### Notes

- No data format changed for feeds, saved jobs, notes or synced rows. The first automatic backup runs at the next startup or after the next successful pipeline, and existing task history is compacted on the next cleanup tick. Backups are restored only through the guarded admin action with explicit confirmation. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.
