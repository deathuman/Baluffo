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

## [0.3.082] - 2026-12-12

### Changed

- This release carries the 0.3.081 changes under a new version string, so the Umbrel store offers them. The 0.3.081 image was rebuilt as `0.3.081` after it had already been published, and an install that already reports 0.3.081 is never offered that same version again. The code and the behaviour you see are the same as 0.3.081; only the version string and the image are new.

### Notes

- Compatibility is unchanged. Feeds, saved jobs, notes and synced rows keep their format. The desktop localhost bridge compatibility and the same-origin Linux container behave as before, GHCR multi-arch image publishing is unchanged, and no wildcard browser CORS allow headers go to arbitrary external origins.

## [0.3.081] - 2026-12-12

> This section also carries 0.3.080, 0.3.079 and 0.3.078. Those three releases
> shipped through the container image without a git tag, so their notes are
> folded in here instead of queueing below the last tagged release.

### Added

- A new `tools/source_registry_tombstone_clear.py` tool clears one named source-registry tombstone by hand. It writes a backup, publishes a fresh generation and reads it back, so a retired board can return without a ledger edit.
- A verified registration path for the source registry. A board repoint is published only when the current generation was read whole, a backup was written, and the new generation was read back. The tool refuses a short read, a read error, or a count mismatch before it writes.
- A registry scoreboard and plan view. Every candidate lands in register, review, skip, no route, or duplicate, so the decisions of a coverage run are visible before a write.
- Static listing pages that carry an ATS signature now route to the native provider adapter, so their openings come from the provider's own board instead of the listing page.
- A fetch-report delta report that counts failure classes and prints a line when a class doubles since the previous run.

### Fixed

- Workday boards that answer "too many requests" now wait and retry instead of dropping the board for that run. The wait follows the delay the board sends, keeps the 8-second wait when it sends none, and never exceeds 120 seconds.
- A Workday board whose postings were all filtered out now says how many rows it read and why it dropped them, instead of showing an empty result with no reason.
- Adding a source by hand now uses the correct Lever route for an EU board. A board on `jobs.eu.lever.co/<account>` is read from `api.eu.lever.co` instead of the global endpoint that answers 404 for it.
- Adding a source by hand now recognises the two measured Teamtailor custom domains, `careers.codewizards.io/jobs` and `careers.fingersoft.com/jobs`, as Teamtailor boards instead of generic websites.

### Changed

- The container Admin page now shows a running storage maintenance pass in Current Runs, so an automatic cleanup is visible while it runs and not only after it ends.
- Storage maintenance no longer holds the desktop exit guard, so the window can close while a bounded cleanup pass runs, and the next launch repeats it. Storage rebuild and storage reclaim still hold the guard, because an explicit copy can run for hours.
- meowwolf is retired as a games source, and its static row is removed from the seed. Its Workday board carries no game roles.
- Workday fetching reads the provider's own job API first and falls back to the board page, so a page change does not lose the openings.
- The static-failure tool can park sources that keep failing and can plan a recheck for parked and no-jobs rows, so a dead board stops using every run.
- The container registration slice checks the route it inferred against the planned route and the read-back counts before it writes.
- The container image now carries the source-registry SQLite cutover tool, so an operator can seed and flip the registry offline from the deployed image. The tool reads the registry through the app's own loader and refuses to run when a bucket file is missing, the authority is not JSON, or the expected counts do not match.

### Notes

- No feed, saved job, note or synced row changes format. The same-origin Linux container, GHCR multi-arch image publishing and desktop localhost bridge compatibility stay as they are, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.

## [0.3.077] - 2026-12-08

### Fixed

- A fetch whose fetched-rows file is damaged no longer publishes a successful-looking feed that is missing rows. The run fails, the previous feed stays published, and the damaged file stays on disk as evidence instead of being deleted.
- One source's unexpected failure no longer ends a whole fetch. A loader, normalizer, profiler or worker that raises an error now fails only its own source and names the error type in the report, so the remaining boards still run; an out-of-memory condition still stops the run rather than being written down as one source's failure.
- A very large listing is no longer downloaded into memory before the size cap applies. The cap is now enforced while the response is streamed, so an outlier host can no longer push a fetch run's memory use to the size of its whole page.
- Loading the source registry no longer writes it back. A page load that normalized the registry could replace a save that landed while it read; normalization now only shapes the returned view, and the next explicit change persists it.
- A source registry file that exists but cannot be read is moved into a quarantine folder beside it before defaults are written, instead of being taken for a fresh install and overwritten, and the remaining registry files are checked the same way before a change rewrites them.
- Registry and report writes are flushed to disk before the file is replaced, so a crash or power loss cannot leave the newest save missing.
- When a discovery data file is missing, malformed, or holds no rows, startup prints one line naming the file before it falls back to the built-in list, so a broken registration file no longer looks the same as an empty one.
- The known duplicate-URL baseline is read from the data folder in force when it is used, so a packaged install whose data folder is re-rooted at startup reads the folder it is actually using instead of the one from import time.

### Changed

- The container image finds the jemalloc allocator at build time and preloads it from one stable path, so the arm64 image runs the same allocator as amd64 instead of quietly falling back to the system one.
- A local container build no longer copies editor, agent, attachment and cache folders from the checkout into the image.
- A release refuses a tag whose version disagrees with the app version before any build starts, so a mistyped tag cannot publish assets and notes that describe a different release.
- A recovery release of a version that has aged out of the changelog's five-section window now reads that version's notes from the changelog archive, so its assets can still be rebuilt and described from its own notes.
- The published-version check treats a registry authorization refusal as inconclusive rather than as proof that a version is unpublished, so its strict mode fails instead of letting a lookup the registry would not answer pass as a green check.

### Notes

- The same-origin Linux container, GHCR multi-arch image publishing, desktop localhost bridge compatibility and the rule against wildcard browser CORS allow headers for arbitrary external origins all stay as they are. No feed, saved job, note or synced row changes format.
