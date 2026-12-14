## [0.3.085] - 2026-12-14

### Changed

- Admin registry: the sources list now pages through every pending row. Before, it stopped at 500 rows per bucket, so 277 pending rows could not be read at all. Each page keeps the same shape, and the response carries the total count.
- A manual approve is now as strong as an automatic one. The load-time duplicate demote used to protect only rows that the discovery run approved, so the same decision made by a person was demoted in the very publish that made it. A row whose board host is already served by another active provider row is still demoted, exactly as before.
- Discovery: a guessed careers path (`/careers`, `/jobs`, `/join-us` and the same family) is now checked once before it is probed. A path that answers 404, 410, a block, or a redirect to another host is dropped and remembered instead of probed, and a path that already settled never comes back.
- Discovery: a page on a platform profile (itch.io, LinkedIn, Facebook, Instagram, X, YouTube, Behance, ArtStation, GitHub Pages, Notion, Linktree, Google Sites) is never queued as a studio board. Measured on 500 saved browser-queue rows: the probe failing share fell from 6.56% to 0.91% and all 22 recovered boards were kept.

### Notes

- No data format changed: feeds, saved jobs, notes and synced rows read and write the same as in 0.3.084. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.
