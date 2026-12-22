## [0.3.108] - 2026-12-22

### Non-game cleanup

- Shared non-game rule: one rule now decides which job rows are clearly non-game, doubtful, or game-dev at risk. Source filters and the old-row cleanup use the same rule. It reads the job title, company, job link, source and sector, and uses look-alike guards so names like Rebellion, Motive, Caesars, Unity and Condé Nast do not match by accident.
- Every source filtered: Google Sheets rows, including the `google_sheets` sources, now go through the same game filter as every other source, so sheet rows with no game signal are dropped and rows whose sheet sector is Game stay. All parser paths also give the filter the job link, source and sector when they are available.
- Cleanup after publish and at sweep end: after a pipeline publish (after availability projection and before the sweep starts) and at the end of the availability sweep, the app runs a dry run first and writes the counts to the log, then removes clearly non-game rows from the published feed and SQLite together in one step. Doubtful rows and game-dev at-risk rows always stay. A failed apply rolls back and reports the leftover rows, and the next publish or sweep retries them. There is no row cap and no host command. The dry run writes no feed rows, and no new screens, Operations rows or user-facing fields are added.
- Local live-shape rehearsal: on 30,196 rows from the v2 dry-run shape, the dry run found 22,802 clearly non-game rows, 3,529 doubtful rows and 3,865 game-dev at-risk rows. Apply removed 22,802 rows, kept 7,394 rows and left 0 leftovers. A second pass removed 0 rows, SQLite and the JSON feed matched at 7,394 rows, and all 901 `sector=Game` rows stayed. The first live cleanup should report about 22,802 rows removed and 0 leftovers. This has not yet been measured on the host.

### Notes

- No data format changed for public feeds, saved jobs, notes or synced rows. No new screens, Operations rows or user-facing fields are added. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.
