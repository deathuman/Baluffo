## [0.3.080] - 2026-12-11

### Fixed

- Adding a source by hand now uses the correct Lever route for an EU board. A board on `jobs.eu.lever.co/<account>` is read from `api.eu.lever.co` instead of the global endpoint that answers 404 for it.
- Adding a source by hand now recognises the two measured Teamtailor custom domains, `careers.codewizards.io/jobs` and `careers.fingersoft.com/jobs`, as Teamtailor boards instead of generic websites.

### Notes

- The release keeps its compatibility surfaces: the same-origin Linux container, GHCR multi-arch image publishing, and desktop localhost bridge compatibility. It does not add wildcard browser CORS allow headers for arbitrary external origins, and no feed, saved job, note or synced row changes format.
