## [0.3.101] - 2026-12-19

### Data quality and locations

- Data quality check timeout and partial results: the published-feed check now has 120 seconds instead of 30, reports progress while it reads the feed, and returns the counts collected before a timeout as a warning instead of discarding them as a failed check. A live-scale 39,573-row check completes and reports its progress.
- Startup backup metric: when startup work is deferred, the automatic runtime backup now records its real duration and result fields in the startup timing instead of only a queued placeholder.
- Location false positives: the junk-location audit now keeps real cities and company-named places instead of flagging them as noise. It covers multi-word cities and Vietnamese names such as Hà Nội, Hồ Chí Minh, Vũng Tàu and Quảng Ngãi.
- Pipe duplicates and fragments: locations such as "City | City" collapse to one clean place, prose and broken fragments are dropped, and valid rows stay unchanged across repeated runs.
- UK to GB and multi-city rows: "UK" is saved as country code GB everywhere, and multi-city rows keep each valid location instead of being dropped or collapsed.

### Backups and restore

- Admin token removal: sheet cleanup and backup restore no longer require `BALUFFO_ADMIN_TOKEN`. Confirmation, busy refusal, checksum and database checks stay in place, and the token variable and prompt are gone from the Admin UI, docs, compose files and tests.
- One kept automatic backup: automatic runtime backups now keep only the newest copy instead of 7 daily and 4 weekly copies. The Admin backup list marks the kept copy, and a backup being restored is protected from cleanup. Pre-change backups older than 30 days are still removed once they have been applied.
- Restore from a backup file: a fresh install or any Admin session can upload a backup file. The app shows version, creation date, file count, database rows, saved jobs and attachments, asks for confirmation, refuses while a task, pipeline, rebuild or reclaim is active, verifies SHA-256 checksums and SQLite integrity, restores app files, database and local user data, and rolls back if the install fails.
- Kept backup download: the kept backup streams as a ZIP download from the Admin Storage panel and `/ops/backups/download`, including from the desktop app, without loading the whole archive into memory.
- Backup age warning: `/ops/health`, `/ops/health?view=ready` and Admin Storage show when the backup was made, its age and a warning after 48 hours, plus a warning when no automatic backup exists.

### Saved Jobs

- Attachments in backups and exports: automatic runtime backups and Saved Jobs export/import bundles include attachment files and attachment records by default. The desktop export route now defaults to including files.
- Pre-import copies and confirmation: before importing a Saved Jobs backup, the app shows what is in the file and what will change and asks for confirmation. It first saves a timestamped copy of current saved jobs, attachments and activity, keeps the last 5 copies per profile, lists them in Saved Jobs → Utilities, and cancels the import if the copy cannot be saved.

### Source reporting and retirement

- Honest zero and 304 rows: a source whose detail status is ok or excluded, or that returns 304 not modified, no longer becomes an error. On the 2,013-row live report, hard errors fall from 1,467 to 601, with 432 zero-jobs-kept, 521 skipped or excluded and 459 healthy sources.
- Dead listing split: dead listing pages are now reported as `dead_listing_page` instead of being mixed into `no_jobs`. On the live report, 496 dead-listing rows get their own label, and each row keeps its detail result for later checks. A nested site-changed detail result also no longer sends a source to the parser regression queue.
- Chronic zero-kept retirement: static sources that never kept a job and reach 24 consecutive zero-kept runs retire automatically to pending. A zero-kept run no longer resets their failure count. In the live audit 795 of 797 active chronic `no_jobs` rows qualify; the 2 rows that kept jobs before are left on the normal path.
- Browser fallback queue: the queue is built after retirement, so retired rows leave it. The live-sized queue drops from 15 to 8 rows. A fallback failure counts only when the row is an error and its detail is not ok, so counted failures drop from 7 to 4 and the 3 ok rows are no longer called failed.
- Split fetch counts and wording: report summary, source health, `/ops/fetch-kpis`, the pipeline warning and the Action Center now show hard errors, zero-jobs-kept sources and skipped or excluded rows separately. The warning and Action Center no longer say all 1,467 sources failed. Retry is offered only when there is a retryable hard error, and a blocked fallback row with detail ok is not called failed.

### Notes

- No data format changed for feeds, saved jobs, notes or synced rows. Existing automatic backups are reduced to the newest one on the next cleanup, and the Saved Jobs pre-import copies stay local to each profile. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.
