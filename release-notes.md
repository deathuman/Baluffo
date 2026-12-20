## [0.3.103] - 2026-12-20

### Fixed

- Startup sheet cleanup: rows whose URL fields already hold the verified target URL no longer fail verification with a false "pages still carries the old URL" error. Cleanup ignores the target when it builds the old-URL set for every URL fix and row shape, so it can clean the sheet metadata, verify clean, and keep both target rows with their new URL. Genuine old URLs still fail verification.

### Release process and docs

- Local rehearsal before release: release rules and testing guidance now require unit tests for every change and a real local run from source in an isolated data folder for pipeline, fetch, startup cleanup, finalize, and UI changes before release. The Umbrel host is used only for checks after release. The testing guide adds exact local rehearsal commands for the web app, pipeline, fetch, and startup/sheet cleanup, with output checks and pass criteria.
- Guidance updates: AI guidance now treats focused checks as the first step before local rehearsal, uses one logical change per commit, and keeps small locally tested releases. Local setup, contribution, README, PR template, Copilot instructions, docs index, and triage skills now match the local rehearsal and post-release Umbrel rules.
- Container build guard: `.state` handoff notes are now classified as non-shipped and excluded from container build path filters, so state-only commits do not trigger a container rebuild or fail the published-version gate. A regression test covers the classification and path parity.
- Release records: recorded the 0.3.102 release verification and the state-push follow-up, including the green checks after the guardrail update.

### Notes

- No data format changed for feeds, saved jobs, notes, or synced rows. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.
