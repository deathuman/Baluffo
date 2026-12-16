## [0.3.090] - 2026-12-15

### Added

- One-time retirement tool: a checked command retires the active sources that are already stuck at seven or more consecutive failures. It prints the plan first, requires the expected count before writing, backs up the state and registry files, and reads the result back. Use it only for the existing stuck rows; new failures use the automatic retirement rule.

### Changed

- Admin: on phone-width screens (520px and narrower), Operations History run rows show as stacked cards. Each value has its own label (Type, Status, Duration, Progress / Summary, Failed, Finished, Actions), rows grow to fit their text, and older-run rows no longer shrink inside the scrolling list. Before, the squeezed five-column layout with a fixed row height clipped or blanked values, especially with larger text.
- Sources: a source that keeps failing after a long quarantine now leaves the active pool. The rule is general: the effective quarantine must be at least 24 hours and the source must fail once more than its failure threshold. Static sources use six failures and seven days, so they retire at seven consecutive failures; the default provider rule stays at three failures and three hours and never retires. A retired source moves to hidden pending with its reason and failure evidence, and a normal approve restores it. Discovery cannot silently re-add it in the same run.
- Fetch report: a fetch run now reports real source coverage next to the existing totals. The active registry rows reconcile to fetched ok + failed + skipped by policy + pre-filtered, with skip reasons grouped and per-adapter counts included. Provider detail rows now keep their source identity, so rows fetched inside a provider family and provider-derived static rows count in the right bucket. Existing report fields and the Admin screens stay compatible.

### Fixed

- Pipeline: a static source skipped by the 12-hour empty-result window no longer has its next eligible check pushed forward by that skip. The window now expires on schedule, so a source that looked empty is checked again at the right time instead of waiting through repeated skip extensions. The 12-hour rule stays because the live run saved about 17.7 minutes of source fetch time while only 19 of 1,109 refetched empty rows regained jobs.

### Notes

- No data format changed: feeds, saved jobs, notes and synced rows read and write the same as in 0.3.089. The fetch report adds optional coverage and retirement fields, and retired rows use the existing hidden pending bucket. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.
