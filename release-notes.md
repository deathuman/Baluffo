## [0.3.092] - 2026-12-17

### Fixed

- Sources: active static sources that duplicate a provider board now retire after repeated failures even when their quarantine has expired. Retired sources also keep their retirement reason when a later zero-job check hides them again.
- Sources: Workable boards are fetched one at a time with a short gap, and the app waits when Workable asks it to retry. A run now reports how many boards failed and how many hit the rate limit instead of calling the whole provider clean.
- Sources: browser fallback starts and launches have time limits, so a hung browser start no longer blocks a fetch run, and a failed start releases its driver lock.
- Sources: static scrapes with retries now get enough child-process time for every attempt instead of being cut off after the first pass.
- Google Sheets: when one Google CSV address refuses access, the app tries the other public Google CSV addresses before giving up. The Jobs page fallback also tries the alternate address and reads headings such as Studio and Job Title.
- Discovery: seed sources for 8i, Triotech, High Moon Studios and Halo now use verified career pages, and discovery accepts real two-character tenant names such as `8i`. Seed rows also use the six verified career-page repairs for Offroad Games, Rebellion, MagicLab, ZeniMax Online Studios, AppLovin and Heart Machine.
- Admin: added a sheet cleanup action that reports which source rows would change before anything is written, applies only when the expected active and pending row counts match, backs up the data first, verifies the result, and restores the backup on failure. It removes dead-sheet metadata and outdated sheet labels, applies verified URL fixes, and skips a fix when the target already belongs to an existing or shared board. The offline cleanup tool uses the same locked cleanup core, and the admin route still requires the admin token and stays dry-run by default.
- Admin: the app now runs the same sheet cleanup by itself once at startup when the registry uses JSON storage, with expected counts computed from the live rows instead of a saved snapshot. It does nothing and writes nothing when there are no rows to clean, holds a hard time limit so a failure cannot block startup, and records one Operations Activity entry with the row counts only when rows change. Duplicate URL fixes for Offroad Games, Rebellion and AppLovin are skipped and their URLs stay unchanged; the Robot Squid URL also stays unchanged.

### Changed

- Discovery: the retired game-studio directory sheet is removed. The sheet directory stage now runs only when a sheet ID and tab ID are configured, and seed rows no longer carry Google Sheet links or old sheet labels.
- Discovery: seed rows now use the current curated-seed labels for discovery method and evidence instead of the retired sheet labels.
- Admin and storage: registry summaries now count hidden pending sources from the saved row metadata, so the summary matches the real rows. Missing review-state files are created empty on startup, and existing review-state files are left untouched.
- Tests: the retirement regression test now checks the 557 static failure rows directly, so the suite passes on machines without Playwright installed.

### Notes

- No data format changed: feeds, saved jobs, notes and synced rows read and write the same as in 0.3.091. The startup sheet cleanup runs once when the registry uses JSON storage, stores a backup beside the registry data only when rows change, and leaves a no-op untouched; the admin sheet cleanup action remains optional and dry-run by default. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.
