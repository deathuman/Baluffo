## [0.3.094] - 2026-12-18

### Fixed

- Jobs: the automatic startup sheet cleanup now finishes inside its 15 second limit on a large registry with about 4,000 rows and 461 sheet-tagged rows. It prepares the matching lookup once, copies only changed rows, and applies the result under one write lock. It still backs up first, checks the read-back, restores the backup on failure, writes nothing on a no-op, and records one Operations Activity row when rows change.
- Admin: a failed or timed-out automatic sheet cleanup now records one failed Operations Activity row, so the failure is visible in Operations. If the deadline passes after the save or the read-back check, the backup is restored.
- Jobs: the remaining junk feed rows are rejected at parse, cleanup, duplicate-check and page-gating time. This covers cookie and legal rows, talent-community and apply or navigation links, news and menu titles, non-English menu text, and raw web addresses. Real jobs survive, including titles that contain "API", job links under section paths, and German Personio, Valve and CyberAgent listings.
- Jobs: location values that contain page or site text, summaries, navigation, or invalid short country codes are blanked during parsing and final cleanup instead of being kept as a city or location.
- Jobs: Game Jobs rows recover the studio name from the job description or fall back to "Unknown" when the company label is only a generic studio description, such as "Mobile Games Studio", "AAA Studio" or "Unannounced Game".

### Changed

- Release checks: ordinary fix commits on a released version no longer need a version bump. The version number and changelog change only in the release commit. The version check still protects an already-bumped version that has not been tagged yet.
- Tests: added regression tests for live-sized startup cleanup, cleanup failure and timeout visibility, backup restore after a late timeout, junk title and link rejection, location cleanup, Game Jobs studio recovery, existing live bad rows, and the version gate rule.

### Notes

- No data format changed: feeds, saved jobs, notes and synced rows read and write the same as in 0.3.093. Once this build is running, the next app start runs the startup sheet cleanup by itself, and the next normal refresh clears the remaining junk rows, locations and studio labels. No host command is needed. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.
