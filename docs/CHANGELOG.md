# Changelog

> All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and Baluffo desktop releases use the project-specific release ordering documented in
[`RELEASE.md`](RELEASE.md).

Sections below are written for the people who use the app, not for its maintainers:
say what changed for them and what it means, in plain language. The repository
guardrail enforces a shape budget on the **top versioned section only** — at most
2,000 words and no single bullet over 1,200 characters — and prints an advisory,
non-blocking note when implementation detail (code filenames, repo paths, loader
ids, dunder attributes) leaks in.

### This file is a release log, not a history

It carries **the most recent 5 released versions plus `[Unreleased]`**, and nothing older. Sections evicted by that clamp move to [`CHANGELOG-ARCHIVE.md`](CHANGELOG-ARCHIVE.md); the archive stays empty until a later bump evicts the oldest section.

Older history is **not lost — `git log` is the source of truth** for it. Clamping
this file exists because a 153-section changelog had become a version ledger nobody
read, and because keeping it current meant restating past entries every time the
version moved. A change is described once, in the release that actually shipped it.

Five rules the guardrail enforces so this cannot quietly regress:

- **At most 5 versioned sections**, plus `[Unreleased]`.
- **The oldest section is archived, not deleted.** When a bump pushes the file past
  five sections, the evicted section moves to [`CHANGELOG-ARCHIVE.md`](CHANGELOG-ARCHIVE.md)
  instead of disappearing, so the clamp keeps the text and still leaves the file short.
- **No bullet appears in two sections.** A change is claimed by exactly one release,
  so a release can never claim to have fixed something an earlier one already fixed.
- **A versioned section that never shipped may not queue below the last tagged release.**
  One or two versions are allowed to wait untagged above the newest tag -- the in-flight
  version between a bump and its release, and the release that just shipped, because
  Baluffo publishes by version string (the GHCR image tag comes from the app-version
  declaration, not from a git tag), so a real release can exist with no git tag at all. But an older
  section whose version was skipped and then superseded by a release that did get tagged
  describes a release nobody can install, and the notes generated for the next tag would
  leave its changes unread. Roll those changes into the section being released, or delete
  that section: `git log` keeps the history. The cross-channel checkpoint in
  [`RELEASE.md`](RELEASE.md) is the decision this rule refuses to let go unmade.
- **`[Unreleased]` sits above the versioned sections.** In-progress changes accumulate at
  the top of the file, directly above the section a release rolls up, so a reader meets
  them in the order they happened.

---

## [Unreleased]

## [0.3.087] - 2026-12-14

### Changed

- Jobs: a new djinni.co source reads the game-development directory from its JSON-LD listing, so those openings join the feed.
- Admin: the operations history rows on a phone keep their values. Two source-card rules no longer hide the run name, status, time and detail as blank strips.
- Discovery: the run report, the log line and the fetch stats count the registry rows the app shows. A run that ends after the safe conflict automation now reports the same active and pending counts as the registry tab.
- Discovery: a pending row that cannot make a request is settled once with its reason instead of costing a probe every 24 hours. A row that fails the same HTTP way twice settles, and a first block waits 48 hours before the next try. Known bad shapes are no longer stored: Larian gets a Greenhouse API URL and CrazyGames uses its Recruitee host.

### Notes

- No data format changed: feeds, saved jobs, notes and synced rows read and write the same as in 0.3.086. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.

## [0.3.086] - 2026-12-14

### Changed

- Discovery: a pending board is now checked again once its last check is more than a day old. Before, the app trusted one check from the day the board was found, so a board that was empty or unreachable then stayed pending for weeks even after it started to advertise jobs.
- Discovery: a board that answers with a block (403, 429, 451) or a network error is not retried for 24 hours. A busy server no longer costs a check on every run.
- Discovery: a board that was parked because a duplicate was suspected now only waits behind that duplicate. When the fresh check shows jobs and nothing else objects it can go live; when a real duplicate of a live board exists it stays pending for review.
- Discovery: each run re-checks at most 40 of the oldest pending rows, so one run never walks the whole pending list. The limit is the `pendingReprobePerRun` setting.

### Notes

- No data format changed: feeds, saved jobs, notes and synced rows read and write the same as in 0.3.085. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.



## [0.3.085] - 2026-12-14

### Changed

- Admin registry: the sources list now pages through every pending row. Before, it stopped at 500 rows per bucket, so 277 pending rows could not be read at all. Each page keeps the same shape, and the response carries the total count.
- A manual approve is now as strong as an automatic one. The load-time duplicate demote used to protect only rows that the discovery run approved, so the same decision made by a person was demoted in the very publish that made it. A row whose board host is already served by another active provider row is still demoted, exactly as before.
- Discovery: a guessed careers path (`/careers`, `/jobs`, `/join-us` and the same family) is now checked once before it is probed. A path that answers 404, 410, a block, or a redirect to another host is dropped and remembered instead of probed, and a path that already settled never comes back.
- Discovery: a page on a platform profile (itch.io, LinkedIn, Facebook, Instagram, X, YouTube, Behance, ArtStation, GitHub Pages, Notion, Linktree, Google Sites) is never queued as a studio board. Measured on 500 saved browser-queue rows: the probe failing share fell from 6.56% to 0.91% and all 22 recovered boards were kept.

### Notes

- No data format changed: feeds, saved jobs, notes and synced rows read and write the same as in 0.3.084. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.

## [0.3.084] - 2026-12-13

### Changed

- This release carries the 0.3.083 changes under a new version string, with no application code change. The 0.3.083 arm64 image build failed, so the `:latest` image tag stayed on 0.3.082. The code and the behaviour you see are the same as 0.3.083; only the version string and the image are new.
- The container image now builds each platform on its own native runner and joins the two images into one multi-architecture index. This is the first release built that way. The image contents and the runtime behaviour are the same.

### Notes

- No data format changed: feeds, saved jobs, notes and synced rows read and write the same as in 0.3.083. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.

## [0.3.083] - 2026-12-13

### Changed

- Discovery stops probing a source after its pattern-probe budget is used, so a large site cannot consume the whole run.
- A completed read that finds no postings is recorded as a zero-extraction outcome, not as a fetch failure.
- Fetch reports keep a result for each board, so one board's outcome cannot hide another board's result.
- A registry write now checks active and pending boards for the same board identity and skips the duplicate before writing.
- Pending review groups duplicate chains with their evidence, and one action can approve or reject the chain.
- No threshold, probe budget or quality limit was changed for these rules.

### Notes

- Format compatibility is unchanged for feeds, saved jobs, notes and synced data. The desktop localhost bridge compatibility and the same-origin Linux container continue to behave as before. GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.
