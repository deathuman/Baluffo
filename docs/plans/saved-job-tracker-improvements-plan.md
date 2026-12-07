# Saved Jobs Deferred Backlog

> - **Status:** Deferred until saved-page lists outgrow a flat Stage-grouped list — item 2 only; items 1, 3, and 4 are decided and closed
> - **Class:** enhance-stable
> - **Trigger:** item 2 only, and only if saved-page lists get large enough that a flat list plus Stage grouping stops being enough
> - **Verified against:** 0.3.006
> - **Use this when:** deciding whether a deferred Saved Jobs decision has become active again
> - **Canonical for:** item 2's restart criteria and candidates
> - **Not canonical for:** saved-job row shape, backup payload shape, version-bump discipline, the tracking-bag and soft-delete prohibitions, bridge route contracts, or current UI behavior. Those live in [`../DATA_CONTRACT.md`](../DATA_CONTRACT.md) §2 and are canonical over this file.
> - **Then inspect:** [`../DATA_CONTRACT.md`](../DATA_CONTRACT.md), [`../../frontend/saved/app/view-model.js`](../../frontend/saved/app/view-model.js), [`../../frontend/local-data/tracking.js`](../../frontend/local-data/tracking.js), and [`../testing.md`](../testing.md)
> - **Last updated:** 2026-12-07 (reduced to the one open item; shipped and declined items removed)

Saved Job Tracker v1 shipped and is complete. The split tracking model
(`pipelinePhase` plus `outcomeStatus`, with `applicationStatus` as a derived compatibility
mirror) and its persisted shapes are owned by [`../DATA_CONTRACT.md`](../DATA_CONTRACT.md) §2.
Items 1 and 4 were declined; their prohibitions (no `tracking` bag, no `deletedAt` soft
delete) are owned by [`../DATA_CONTRACT.md`](../DATA_CONTRACT.md) §2.5, not restated here.

## Open: additional grouping modes

`Stage` grouping is implemented and default-off. Candidates, to revisit only if usage
shows list-management pain: **company**, **reminder week**, **source status**.

Restart only when saved-page lists are large enough that a flat list plus Stage grouping is
not enough, the mode has a specific workflow benefit rather than being another way to slice
the same data, and it can consume `buildSavedJobViewModel()` and `groupSavedJobViews()`
without rederiving tracking or lifecycle rules.
