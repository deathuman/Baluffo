## [0.3.091] - 2026-12-16

### Changed

- Sources: the app now retires stuck static sources by itself at the start of every fetch run, before it fetches anything. An active static source retires when it has failed at least 7 times in a row and its quarantine has been open for at least 24 hours. This is the same retirement rule as 0.3.090, now applied automatically, so the one-time manual retirement step from the 0.3.090 notes is no longer needed. A retired source moves to hidden pending with its failure evidence, a normal approve restores it, and discovery cannot add it back in the same run.
- Fetch report: a run now reports the sources it retires, with counts and source IDs in the report summary, the summary file, the command-line output and failed-run reports. A failed run keeps the retirements that happened at startup visible instead of hiding them. The existing retirement command still works and uses the same rule as the app.

### Notes

- No data format changed: feeds, saved jobs, notes and synced rows read and write the same as in 0.3.090. The fetch report adds optional retirement count and source ID fields for sources retired at startup, and retired rows use the existing hidden pending bucket. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.
