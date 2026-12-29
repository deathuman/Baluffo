# Baluffo Data Contracts

> - **Status:** Active
> - **Use this when:** changing payload shape, schema fields, saved-job structure, discovery output shape, or UI interaction handles
> - **Canonical for:** data contracts between pipeline, bridge, frontend, and local user data flows; fetch-report diagnostics are owned by [`fetch-report-diagnostics.md`](fetch-report-diagnostics.md)
> - **Not canonical for:** subsystem ownership or route wiring
> - **Then inspect:** `src/core/schemas.py`, `src/core/contracts.py`, the owning `src/jobs/common/contracts_{runtime,source_reports,task_state,fetch_report}.py` modules, relevant tests, and the owning runtime and UI docs; update the owning contract doc and the Pydantic schemas when a shape changes
> - **Last updated:** 2026-12-07 (fetch-report diagnostics moved to fetch-report-diagnostics.md; duplicate §9 removed)

This document serves as the absolute boundary and source of truth for the data structures it owns, passed
between the Python pipeline (`src/jobs/`) and the Vanilla JS frontend (`frontend/`). Fetch-report diagnostics
are owned by [`fetch-report-diagnostics.md`](fetch-report-diagnostics.md).

**CRITICAL:** The frontend expects `camelCase` keys in all `data/*.json` files. The Python backend maps these explicitly through the owning `src/jobs/common/contracts_{runtime,source_reports,task_state,fetch_report}.py` modules.

**Runtime source of truth:** jobs pipeline contract normalization is owned directly by `src/jobs/common/contracts_runtime.py`, `contracts_source_reports.py`, `contracts_task_state.py`, and `contracts_fetch_report.py`; the removed `src/jobs/common/contracts.py` re-export shim is not a stable surface. `src/core/schemas.py` defines the Pydantic validation models used at pipeline, bridge, and local-data boundaries. SQLite `jobs` / `job_sources` is the bridge-managed feed authority. `jobs-unified-light.json` is the supported public Jobs projection and `jobs-unified-startup.json` is its bounded boot cache. `jobs-unified.json` remains a deprecated private pipeline/rollback handoff and is not publicly served; CSV has no output contract. Bridge local-data routes keep save-input validation compatibility-lenient and validate persisted/output rows separately. New fields or contract changes require updating the owning contract doc and the Pydantic schemas in `src/core/schemas.py`.

## 1. CanonicalJob
Represents a single job posting retrieved from the external sources.

| Field | Type | Description |
|---|---|---|
| `id` | `string` / `number` | A unique identifier, often auto-incremented by the pipeline or derived. |
| `title` | `string` | The title of the job opening. |
| `company` | `string` | The studio or employer name. |
| `city` | `string` | The geographic city or empty if purely remote. |
| `country` | `string` | The localized or ISO country name; `Unknown` is a missing-country placeholder, not contamination. |
| `workType` | `string` | One of `Remote`, `Hybrid`, `Onsite`. |
| `contractType` | `string` | One of `Full-time`, `Internship`, `Temporary`, `Unknown`. |
| `jobLink` | `string` | The canonical URL to apply for the job. |
| `sector` | `string` | The industry sector, e.g., `Game` or `Tech`. |
| `profession` | `string` | The normalized profession key (e.g. `3d-artist`, `gameplay`, `tools`). |
| `companyType` | `string` | The type of company (e.g. `Game`, `Tech`). |
| `description` | `string` | Fallback description text. |
| `source` | `string` | Name of the scraper/board (e.g. `google_sheets_tech`, `greenhouse_static`). |
| `sourceJobId` | `string` | The ID of the job according to the originating ATS / board. |
| `fetchedAt` | `string` (ISO 8601) | When the pipeline successfully fetched this row. |
| `postedAt` | `string` (ISO 8601) | When the employer originally posted the role (if available). |
| `status` | `string` | The job status (e.g. `active`, `likely_removed`, `archived`). |
| `firstSeenAt` | `string` (ISO 8601) | When this pipeline first discovered the job. |
| `lastSeenAt` | `string` (ISO 8601) | The last pipeline run this job was detected as active. |
| `removedAt` | `string` (ISO 8601) | When the pipeline detected a 404 or removal. |
| `lifecycleEvent` | `string` | Additive row-level lifecycle evidence: currently `reappeared`, `preserved`, or empty. |
| `lifecycleReason` | `string` | Additive lifecycle reason when `lifecycleEvent` is present: currently `source_failed`, `source_skipped`, or empty. |
| `availabilityId` | `string` | Stable lifecycle identity derived from an exact provider/source ID or canonical URL identity. Recorded aliases preserve it across dedup-winner and URL changes; fuzzy title/company recovery is forbidden. |
| `availabilityStatus` | `string` | Canonical state: `available`, `verification_overdue`, or `unavailable`. First-party UI uses this field. |
| `availabilityCheckedAt` | `string` (ISO 8601) | Latest attempted source or direct verification. |
| `availabilityVerifiedAt` | `string` (ISO 8601) | Latest trustworthy live or closed confirmation. |
| `availabilityUnavailableAt` | `string` (ISO 8601) | First timestamp for the current unavailable transition. |
| `availabilityEvidence` | `Object` | Bounded `{kind, confidence, checkedAt, source, httpStatus?}` evidence. Raw HTML, response headers, authenticated state, and sensitive errors are forbidden. |
| `dedupKey` | `string` | A unique content hash used for deduplication. |
| `qualityScore` | `number` | The heuristic health of the job details [0-100]. |
| `focusScore` | `number` | Deprecated/internal score [0-100]. |
| `sourceBundleCount` | `number` | The number of exact duplicates collapsed into this canonical row. |
| `sourceBundle` | `Array<Object>` | Stable capped sample of raw ATS payload from duplicate rows. When `sourceBundleCount` exceeds the array length, the row has additional duplicate evidence omitted from the artifact for size safety. |
| `locations` | `Array<Object>` | Normalized structured location evidence for roles that expose multiple or richer location entries. |
| `locationSummary` | `string` | Human-readable summary derived from `locations` or legacy city/country fields. |
| `adapter` | `string` | The Python adapter module used (e.g., `static`, `social`, `csv`). |
| `studio` | `string` | The underlying pipeline configuration studio group. |

Country values are normalized through `src/jobs/normalizers.py` (`normalize_country`): US state
abbreviations that are not also ISO 3166-1 alpha-2 codes (e.g. `WA`, `TX`, `NY`) resolve to `US`,
while non-Latin UI noise in the country field (e.g. `東京`, `首頁`) resolves to `Unknown`. Country
acceptance is governed by `data/contracts/country_acceptance.json` (currently version 3), which
lists accepted exact labels and alias-to-canonical mappings; values outside the contract are
treated as unaccepted for filter/validation purposes without changing persisted row semantics.

`jobs-lifecycle-state.json` stores the lifecycle ledger keyed by stable exact identity aliases. Each row keeps the
same lifecycle fields (`status`, `firstSeenAt`, `lastSeenAt`, `removedAt`, `lifecycleEvent`,
`lifecycleReason`) plus enough canonical identity to reconstruct a saved-job key for read-only
Saved-page overlays: `title`, `company`, `city`, `country`, `jobLink`, `source`, `sourceJobId`,
and `postedAt`, plus consecutive verification failures, closure origin, latest/pending evidence,
aliases, and an idempotent transition identifier. This ledger is runtime state, not a user-editable
Saved-job contract. Seeded previous-output rows are cache/dedup inputs only: they do not refresh
`lastSeenAt` and do not count as current-run observations. A monitorable carried row without a prior
exact lifecycle match receives an `available` lifecycle entry with bounded unknown `carried_seed`
evidence while preserving its prior `firstSeenAt` and `lastSeenAt`; normal trustworthy source
evidence is then applied without treating that initialization as verification.

Before lifecycle projection, publication performs an exact identity preflight over the deduplicated
rows. An existing identity is retained only for one current canonical URL fingerprint, and a
`(source, sourceJobId)` alias is reusable only when it does not span multiple current URL
fingerprints. Conflicts fall back to deterministic URL-backed identities. Title, company, location,
and dedup keys are never recovery evidence. Every monitorable published row must have an identity,
`available` status, and bounded evidence, and no identity may span multiple URL fingerprints.
Candidates that still lack an exact identity after this repair—such as a reused source alias with no
valid public URL—are excluded from both publication and the current-run observation set. They
degrade availability health but do not block valid rows. Any remaining violation in the accepted set
aborts publication before feed or lifecycle artifacts are changed.

Because deterministic assignments can reveal collisions that were not visible among pre-existing
candidate IDs, preflight performs a second exact pass. URL-bearing members of a newly contaminated
group receive URL-backed identities; URL-less members are quarantined and excluded from both
publication and observations. The contaminated legacy ID and lifecycle evidence are never reused.

`jobs-availability-identity-quarantine.json` is a private schema-v2 identity-repair artifact.
Older or unknown schema versions are ignored on read and left untouched. It retains at most 2,000
contaminated legacy identities or unresolved candidate groups for 30 days with compact prior
lifecycle evidence, hashed source-alias evidence, candidate counts, replacement identities, and URL
fingerprints only; it never stores raw URLs or job text. `rowCount` and `truncatedCount` expose
bounded retention pressure.
Quarantined status, closure evidence, tombstones, and transition IDs are not transferred across an
ambiguous one-to-many repair, and the artifact is never publicly served or copied to history.

The supported public `jobs-unified-light.json` projection and its startup cache contain only
`availabilityStatus="available"` rows. The deprecated private full JSON uses the same canonical row
schema while it remains a pipeline handoff and rollback artifact.
`jobs-availability-tombstones.json` is a private schema-v1 recovery artifact keyed only by exact
`availabilityId`. It retains the complete canonical `OUTPUT_FIELDS` row while lifecycle state is
unavailable or verification-overdue, is pruned on reappearance or lifecycle expiry, and is never
served as public data or copied into public history. A direct reopening without a valid matching
tombstone fails closed instead of publishing a partial canonical row.
`jobs-availability-history.json` is the compact, lazily loaded 30-day projection for unavailable
and verification-overdue rows. Compatibility `status` remains: available and overdue are `active`,
while unavailable continues through `likely_removed` / `archived` retention.

Saved rows persist `availabilityId`, profile-owned `availabilityAttention`, and `systemActivityAt`.
They do not own canonical source status. Each distinct transition can create at most one unread alert
per profile even when multiple Saved rows share its exact identity. Matching rows still receive their
own bounded attention state, while the profile timeline records the transition once. Terminal outcomes
get timeline/badge updates without an unread alert. Automated
events never mutate application phase/outcome or `lastActivityAt`. A profile-local unavailable report is
stored in `availabilityAttention.localReport` and mirrored to the legacy boolean `hiddenByReport` for
compatibility. Reported rows remain visible in Saved `all` and availability-attention views so the user
can see the `Reported unavailable` state, clear it, or use the confirmation Undo action; definitive live
availability evidence may restore the report automatically. Backup schema v4 carries attention,
acknowledgements, reports, and system activity; import remains tolerant of schemas v1-v4.
After a committed identity repair, non-custom Saved rows are rebound only when their stored canonical
URL fingerprint selects exactly one replacement. Otherwise the contaminated identity is cleared and
the row becomes unmonitored. Current availability events and report-hidden state tied to the old ID
are cleared, while application tracking and historical timeline activity are preserved. Custom Saved
URL identities are not part of this migration.

First-party Jobs and Saved surfaces use `availabilityStatus` and the bounded evidence fields above.
Legacy lifecycle labels remain compatibility fallbacks only when an older published row has no
availability projection.

Availability task results may include additive `applied`. It is `false` in shadow mode and when a
newer lifecycle check was committed while the direct request was in flight; stale evidence is
returned for diagnostics but cannot overwrite newer state or auto-restore a profile-local report.
Concurrent requests for the same `availabilityId` reuse the active task run.
Canonical direct transitions hold one re-entrant, cross-process reconciliation transaction across
SQLite or JSON feed publication, lifecycle, history, and tombstone writes. Pipeline finalization and
bootstrap promotion use the same data-directory lock. Pipeline and direct writers reload lifecycle
state after acquiring it; a direct writer also rechecks evidence freshness before applying a transition.
Any failure restores all physical plain/gzip projections plus captured authority state before another
publication may proceed; Saved projection and report restoration occur only after that commit. Lock
contention waits for the active transaction instead of failing after a platform-specific retry limit.
Missing private JSON authority is a task failure, never a successful lifecycle-only write.

`jobs-availability-priority.json` schema v2 contains bridge-owned rows with
`availabilityId`, canonical public `jobLink`, `priority`, and `scope`. `scope` is either
`canonical` or `custom_saved`. Custom saved jobs derive an exact URL-backed identity after removing
fragments and known tracking parameters; invalid, authenticated, local, or non-HTTP(S) URLs remain
unmonitored. Their direct lifecycle is stored privately under `local-user-data` and is never joined
into canonical feeds, public availability history, reconciliation, or public coverage metrics.
Static browser mode can display published availability but does not render check/report mutations.

`jobs-availability-direct-checkpoints.json` is a private schema-v1 rotation checkpoint containing
only exact `availabilityId`, latest direct-check timestamp, classification kind, and confidence.
It keeps one latest row per checked identity (no count cap), is never publicly served, and must
not be treated as canonical lifecycle state. The sweep plan selects rows whose latest checkpoint
is a definitive `direct_closed` (404/410) before rows without one, then keeps saved-first and
oldest-first rotation, and plans the whole eligible pool with no fixed total or per-domain cap.
Sweep summaries may expose additive `directCheckedWithinSevenDaysCount`,
`directCheckedWithinSevenDaysCoverage`, and `directHealthTargetMet` fields derived from it.

`jobs-availability-sweep-progress.json` is the private, durable sweep resumable ledger. It carries
`schemaVersion`, `state` (`in_progress`, `stopped`, or `completed`), `runId`, `pipelineRunId`,
`planCreatedAt`, `waveStartedAt`, `startedAt`, `updatedAt`, `finishedAt`, `mode`, `plannedCount`,
`checkedCount`, `closedCount`, `leftCount`, `leftReason`, `completedIds`, and `pendingIds`. It is
written before checks start and after every committed batch; `completedIds` advance only after the
batch's evidence, checkpoints, lifecycle, and feed commit succeeds. A graceful shutdown stop
commits the already-completed checks in the open batch before recording what is left; a
finalize-pending or failed stop leaves the open batch pending because the lock is needed or apply
failed. A stopped or interrupted sweep keeps its completed count and resumes the pending ids (plus
any new plan ids) in priority order on the next pipeline publication or bridge startup. The sweep
`availability_sweep` Operations row and the availability sweep log events show planned, checked,
closed, and left counts; left is 0 for a completed wave or carries the stop reason
(`finalize_pending`, `shutdown`, `apply_failed`, `sweep_failed`). While a batch is open, the
Operations row heartbeats every 30 s with in-flight checked counts so a live-length batch stays
visibly running; the durable ledger still advances only on commit. A validator, target-prepare, or
worker failure is recorded as `check_failed` evidence (at least a checkpoint row; an unresolved
row never writes a lifecycle key), never silently counted as checked with no row evidence.

Sweep commit rules: the first definitive `direct_closed` result that closes an available row
commits immediately, with only ready results (in-flight checks continue). Without a closure, the
first commit falls back to 250 ready rows. After that, a waiting closure commits when at least 250
ready rows exist or 120 s have passed since the last commit, with a 30 s minimum gap; bulk commits
stay at 4,000 rows, and pool-end and stop flush remain. Each commit calls one feed rewrite and
holds the apply and feed locks only during apply/commit. Batch and terminal log events include
commit sub-phase times, scheduler idle, rolling checks/s (the interval since the prior commit),
timeout/error counts, validator phase times, host distribution, and `failuresByHost` (per-host
`timeoutCount` / `errorCount`). Unverified row evidence keeps the row's `source` and adds
`failedHost` for the host of the failed check; old evidence keys and shapes remain valid. Every row-changing sweep batch
commit, post-sweep cleanup and post-pipeline cleanup refreshes data quality and publish integrity
on the current feed with a unique publish run id, a 30 s check timeout, and a new `data_quality`
Operations row; `jobs-data-quality-latest.json` then matches the feed generation and row count.
When a sweep feed write deletes rows, it logs an info `availability_sweep_feed_rows_deleted` event
with `deletedCount`, sorted `deletedIds` and `statusCounts` by availability status; each
`availability_sweep_batch_committed` event also includes `deletedRows`. The sweep resolves canonical
lifecycle rows and custom-saved manifest rows once into an `availabilityId` target map; commit
still reloads the authoritative latest state and checks staleness. `max_concurrent=None` is auto:
start at 4 workers, size the pool to
the measured ceiling of 16, and step +2 after each 60 s window (at least 20 checks) while
throughput rises at least 10% over the prior window and health holds. Health requires admin route
p95 <=1000 ms for `/ops/task-state`, `/ops/dashboard-health?view=summary`, `/ops/fetch-kpis`, and
`/ops/health`, zero new accept stalls, timeout/error rate rise <=2 points, and bridge process CPU
<70% of one core. The first failed step drops back one step, freezes the ceiling, and records
`adminHealth`, `timeoutRate`, `cpu`, or `throughputPlateau` (the 16-worker pool cap is not a failure
reason); explicit `max_concurrent` stays fixed.
On a real read-only 200-URL sample (one check per distinct host), concurrency 4/8/12/16 measured
3.555/4.464/4.801/5.057 checks/s. That projects the 39,943-row pool at about
3.12/2.49/2.31/2.19 h (measured sample, not a host run). A local live-shape rehearsal with
replayed waits (39,943 rows, 4,026 known-dead first, 0.02 latency scale for both code versions)
finished baseline in 311.97 s and new in 270.16 s (1.15x), with 11 commits and 11 feed rewrites;
the controller stepped 4->6, then dropped to 4 and froze on `throughputPlateau`. At unscaled
waits, the first closure committed in 4.45 s at 1 check and left both JSON and SQLite feeds.
Every-second admin polling recorded zero accept stalls, zero SQLite busy delta, zero browser
fallback demand (`browserFallbackDemand` attempts 0; fallback health ok), and admin route p95 max
576 ms.

#### Kept availability sweep constraints

There is no fixed check count, per-domain cap, checkpoint cap, or shadow-result cap. Each remaining
bound protects a measured resource or safety limit; none leaves sweep rows unfinished:

| Constraint | Value | Why kept |
|---|---|---|
| Direct request timeout | 12.0 s per request | One stalled host cannot hold a concurrency slot indefinitely; a timed-out check records `direct_unverified` and the sweep continues. |
| Per-domain pacing | 1.0 s minimum between checks of the same hostname | Polite request pacing (the 0.3.105 domain-lock fix keeps waiting for one host from blocking other hosts). Kept after measurement: on the 200-URL real sample at concurrency 4, total pace wait was 2.6 s (0.013 s per check), and the 39,943-row replay recorded 0.2 s of cumulative pace wait (0.93% shared-host rows, spread across 4 hosts), so pacing was not the main limit. |
| Redirect hops | 4 (constructor clamp 0-8) | Bounds redirect loops; a check beyond the limit records `direct_unverified` and the row still completes. |
| Browser fallback | 1 use per validator instance | Browser rendering is expensive; only one ambiguous check can use it, and refused demand is counted. |
| Response body cap | 500,000 bytes | Matches the page-parser bound (`_page_signals` also caps at 500,000 chars), preventing unbounded response memory. |
| Sweep concurrency | Auto: start 4, step +2 per 60 s window to pool ceiling 16; explicit 1-16 fixed | Auto bounds parallel requests and bridge CPU/SQLite pressure while using measured headroom; every planned row still runs in the same sweep. Health gates freeze a step back with a recorded reason. Real 200-URL calibration: 4/8/12/16 gave 3.555/4.464/4.801/5.057 checks/s; the live-shape rehearsal stepped 4->6, then dropped to 4 on `throughputPlateau`. |
| Apply batch | Bulk 4,000; first closure immediate; first fallback 250; later closure 250 ready rows or 120 s (30 s minimum gap) | Transaction/resume granularity, not a work cap. Early closure commits remove known-dead rows in minutes; coalescing prevents one feed rewrite per row. Each commit does one feed rewrite. Local 40,000-row rehearsal measured 4,000-row batches at 145.0 s (10 commits) versus 500-row batches at 16,022 checked after 280 s (32 commits). |
| Operations heartbeat | 30 s | Keeps a long live batch (4,000 checks at ~4-5 checks/s is ~13-17 min) below the frontend 10-minute stalled threshold and the 1-hour reaper lease without writing durable progress before commit. Closure commits also refresh the row counts directly. |
| Shutdown join | 15 s | One 12 s request timeout plus margin so in-flight checks and the final batch/progress write can land on shutdown; if the join expires, the last committed progress ledger resumes on the next start. |

`GET /desktop-local-data/availability-overlay?uid=` returns at most 2,000 Saved projections joined
by exact `availabilityId`. Rows contain `jobKey`, `availabilityId`, current availability timestamps,
status, and compact evidence. The response never exposes custom URLs or the private custom ledger.
Saved lookup may use only an explicit persisted `jobKey` for legacy data; title/company key
regeneration is forbidden.

### 1.1 Fetch report dedup evidence

Completed fetch reports may include top-level `dedupEvidence`. This section is read-only
diagnostics built after deduplication from final canonical rows, `sourceBundle`, and dedup stats.
It does not change merge policy, job lifecycle retention, source selection, registry state, or any
source-policy behavior. Admin/Ops may surface it to help operators inspect whether merged jobs look
trustworthy before user-facing lifecycle labels are expanded.

| Field | Type | Description |
|---|---|---|
| `schemaVersion` | `number` | Dedup evidence payload version. |
| `mergedCount` | `number` | Count of input rows merged away during deduplication. |
| `collisionSamplesCount` | `number` | Count of stored merge collision samples from the dedup pass. |
| `mergeReasonCounts` | `Object` | Counts for `primaryUrl`, `secondaryKey`, `knownMirrorPair`, `socialKey`, `sparseIdentity`, and `unknown`. |
| `currentRunMergeExamples` | `Array<Object>` | Stable capped current-run merge samples from the latest dedup pass, including non-blocking known mirror pairs and unresolved fresh merge blockers. |
| `currentRunMergeExamplesByReason` | `Object` | Stable capped current-run merge samples grouped by `secondaryKey`, `sparseIdentity`, `knownMirrorPair`, `primaryUrl`, and `unknown` for blocker triage. |
| `googleSheetsGenericRoleGuardBlockedCount` | `number` | Count of Google Sheets generic role/category merge attempts blocked by the existing different-primary-URL guard. |
| `googleSheetsGenericRoleGuardBlockedReasonCounts` | `Object` | Report-only split of guard-blocked attempts by `secondaryKey` and `sparseIdentity`. |
| `googleSheetsGenericRoleGuardBlockedSamples` | `Array<Object>` | Capped report-only samples of Google Sheets generic role/category rows that would otherwise have merged by weak identity despite different concrete primary URLs. |
| `sourceBundleCollisionCount` | `number` | Final canonical rows carrying `sourceBundleCount > 1`, including rows whose bundle evidence was carried forward from previous output. |
| `currentRunSourceBundleCollisionCount` | `number` | Source-bundle collision rows created or touched by current-run merges. |
| `carriedSourceBundleCollisionCount` | `number` | Source-bundle collision rows carried from seeded previous output and not touched by current-run merges. |
| `currentRunHighRiskReviewQueueCount` | `number` | High-risk review queue causes from current-run bundle evidence. |
| `carriedHighRiskReviewQueueCount` | `number` | High-risk review queue causes from carried historical bundle evidence. |
| `sourceBundleComposition` | `Object` | Count of bundle entries by source class: `provider`, `static`, `social`, and `other`. |
| `riskReasonCounts` | `Object` | Aggregate risky-row counts by risk reason before sample capping. |
| `outlierReasonCounts` | `Object` | Aggregate source-bundle outlier counts by diagnostic reason before sample capping. |
| `identityShapeCounts` | `Object` | Aggregate source-bundle URL/source identity shape counts before sample capping. |
| `identityQualityCounts` | `Object` | Aggregate source-bundle identity-quality counts before sample capping. |
| `nonProviderIdentityProvenanceCounts` | `Object` | Aggregate non-provider source identity provenance counts before sample capping. |
| `googleSheetsBundleShapeCounts` | `Object` | Aggregate Google Sheets bundle granularity counts before sample capping. |
| `googleSheetsRoleBucketAuditCounts` | `Object` | Aggregate Google Sheets role-bucket audit counts before sample capping. |
| `googleSheetsRoleBucketAudit` | `Object` | Compact lifecycle-readiness audit summary for Google Sheets role-bucket blockers, including current-run, carried, guard-blocked, same-primary-URL, parser/category, unresolved counts, classification counts, and capped examples. |
| `googleSheetsBucketIntentCounts` | `Object` | Aggregate Google Sheets bucket-intent diagnostic counts before sample capping. |
| `googleSheetsWeakGroupingAuditCounts` | `Object` | Aggregate Google Sheets weak title/company grouping audit counts before sample capping. |
| `reviewQueueCounts` | `Object` | Aggregate advisory dedup review queue counts by recommended review action before sample capping. |
| `reviewQueueCauseCounts` | `Object` | Aggregate advisory dedup review counts by suspected root cause before sample capping. |
| `currentRunBlockingReviewQueueCauseCounts` | `Object` | Current-run blocker-only review queue counts by suspected root cause. |
| `carriedBlockingReviewQueueCauseCounts` | `Object` | Carried blocker-family review queue counts by suspected root cause; these warn instead of blocking lifecycle UX by themselves. |
| `currentRunMonitorReviewQueueCauseCounts` | `Object` | Current-run monitor-only review queue counts by suspected root cause. |
| `carriedMonitorReviewQueueCauseCounts` | `Object` | Carried monitor-only review queue counts by suspected root cause. |
| `dedupAuditGate` | `Object` | Read-only lifecycle-readiness gate derived from current-run merges, carried source-bundle collisions and provenance mismatches, review queue causes, provider/static disagreement, and Google Sheets guard status. |
| `providerStaticDisagreementCounts` | `Object` | Dedicated counts for provider/static disagreement rows: `total`, `currentRun`, and `carried`. |
| `providerStaticDisagreementGateCounts` | `Object` | Dedicated blocker-vs-warning counts for provider/static disagreement rows after carried-safe URL-variant downgrades, carried location-pollution/location-variant downgrades, and local dedup review-state overrides. |
| `providerStaticDisagreementClassificationCounts` | `Object` | Dedicated provider/static disagreement counts by review classification. |
| `providerStaticDisagreementExamples` | `Array<Object>` | Stable capped sample of provider/static disagreement rows for manual review. |
| `providerStaticTitleCompanyCollisionCounts` | `Object` | Dedicated counts for provider/static disagreements classified as `title_company_collision`: `total`, `currentRun`, and `carried`. |
| `providerStaticTitleCompanyCollisionAuditCounts` | `Object` | Dedicated audit counts for carried title/company collision rows: `carried_location_pollution`, `carried_location_variant`, `carried_provider_identity_location_conflict`, `possible_real_multi_location_conflict`, `not_carried`, and `unknown`. |
| `providerStaticTitleCompanyCollisionExamples` | `Array<Object>` | Stable capped sample of title/company collision rows independent of the general provider/static disagreement cap. |
| `carriedBundleExamples` | `Array<Object>` | Stable capped sample of historical carried source-bundle rows that may need review or metadata rebuilding. |
| `carriedSourceBundleProvenanceMismatchCount` | `number` | Count of carried `sourceBundle` entries whose normalized `jobLink` belongs to a different surviving row. |
| `carriedSourceBundleProvenanceMismatchMovableCount` | `number` | Subset of provenance mismatches with exactly one surviving target row; these are the entries `--apply` moves. |
| `carriedSourceBundleProvenanceMismatchAmbiguousCount` | `number` | Subset of provenance mismatches whose normalized link matches more than one surviving row; reported, never auto-moved. |
| `carriedSourceBundleProvenanceMismatchExamples` | `Array<Object>` | Stable capped sample of provenance mismatches with source/target row identity, entry evidence, and ambiguous candidates. |
| `carriedBundleReconciliationRecommendation` | `Object` | Optional report-only recommendation to rebuild carried source-bundle metadata in a separate explicit maintenance run. |
| `reviewQueue` | `Array<Object>` | Stable capped sample of source-bundle rows that should be reviewed before lifecycle UX or dedup behavior changes. |
| `topMergedJobs` | `Array<Object>` | Stable capped sample of canonical rows with the largest `sourceBundleCount`. |
| `topSourceBundleOutliers` | `Array<Object>` | Stable capped sample of carried source-bundle outliers, sorted like `topMergedJobs`. |
| `locationDivergenceExamples` | `Array<Object>` | Stable capped sample of source-bundle rows with more than one meaningful location. |
| `riskyMergeExamples` | `Array<Object>` | Stable capped sample of merged rows that need review because evidence is weak or conflicting. |
| `riskyMergeExampleCount` | `number` | Total risky examples before sample capping. |

Sample rows include `id`, `dedupKey`, `title`, `company`, `jobLink`, `locationSummary`,
`sourceBundleCount`, `sourceClasses`, and `sources`. Outlier rows may also include
`outlierReason`, `distinctLocationCount`, `sampleLocations`, `uniqueJobLinkCount`,
`sharedPrimaryUrl`, `sharedUrlHost`, `sharedUrlPath`, `uniqueUrlHostCount`,
`uniqueUrlPathPrefixCount`, `urlHostDiversity`, `urlPathPrefixDiversity`,
`providerSourceJobIdCount`, `hasStrongIdentity`, `dominantSourceClass`,
`identityShape`, `titleShape`, `identityCaveats`, `titleCompanyPollutionSignals`,
`nonProviderIdentityProvenance`, `nonProviderIdentityEvidence`, `googleSheetsBundleShape`,
`googleSheetsBundleEvidence`, `googleSheetsRoleBucketAudit`,
`googleSheetsRoleBucketAuditEvidence`, `googleSheetsBucketIntent`,
`googleSheetsBucketIntentEvidence`, `googleSheetsWeakGroupingAudit`,
`googleSheetsWeakGroupingEvidence`, `suspectedCause`, and `causeEvidence`.
Risky rows also include `riskReasons`, currently including values such as
`same_title_company_different_location`,
`provider_static_duplicate_disagreement`, `missing_provider_ids`, and
`weak_title_company_only_evidence`.

Provider/static disagreement examples include `title`, `company`, `dedupKey`,
`bundleEvidenceOrigin`, `sourceBundleCount`, provider/static source names, provider/static source
job IDs when present, provider/static URLs, provider/static URL host/path-prefix samples,
`identityQuality`, `sharedIdentifierTokens`, `distinctLocationCount`, `sampleLocations`,
`disagreementClassification`, `disagreementClassificationEvidence`, `collisionReviewHint`, and
`disagreementEvidence`. Rows may also include `concreteSharedIdentifierTokens`,
`providerStaticOnly`, `disagreementGateDisposition`, `disagreementGateEvidence`,
`operatorReviewRecommendation`, `operatorReviewReason`, `dedupReviewStatus`,
`dedupReviewNote`, `dedupReviewUpdatedAt`, and `dedupReviewUpdatedBy`.
`operatorReviewRecommendation` values are `safe_duplicate`, `real_blocker`, and
`needs_review`; these are Admin presentation hints only and do not change review-state
actions. Classification values are `same_job_different_urls`,
`provider_redirect_or_canonical_url`, `static_parser_url_variant`, `title_company_collision`,
`stale_carried_bundle`, and `needs_manual_review`. They expose cases where provider and static
bundle entries do not share a primary URL, so operators can review whether the bundle is a safe
duplicate or a carried historical collision before lifecycle labels rely on it.
Provider/static URL variants are only auto-safe when backed by concrete shared job identity;
same host, company slug, career/listing words, or capped display samples are not sufficient.
Greenhouse public job URLs normalize `boards.greenhouse.io/{board}/jobs/{id}` and
`job-boards.greenhouse.io/{board}/jobs/{id}` to the same job identity. Static detail pages may
promote a single explicit Greenhouse apply CTA to `jobLink`; ambiguous multiple apply targets and
open/general application CTAs must remain on the static detail URL for review.
SmartRecruiters provider/static rows may also be downgraded to an auto-safe warning when both
sides are same-board job-detail URLs, the final title exposes a strong slash-separated title alias,
and the row has a single effective location; this is intentionally narrower than fuzzy
cross-language title matching.
`providerStaticTitleCompanyCollisionExamples` is a separate capped sample of only
`title_company_collision` rows so lifecycle gate blockers are visible even when the general
provider/static disagreement sample is filled by other classifications. `collisionReviewHint`
values are `different_locations_same_title_company`,
`same_location_different_provider_static_urls`, `provider_static_location_missing`,
`multiple_sources_need_manual_review`, and `unknown`.
Rows may also include `carriedLocationPollutionAudit` and `carriedLocationPollutionEvidence`.
Audit values are `carried_location_pollution`, `carried_location_variant`,
`carried_provider_identity_location_conflict`, `possible_real_multi_location_conflict`,
`not_carried`, and `unknown`.
`carried_location_variant` covers carried title/company rows whose location labels normalize to
the same city and whose provider/static sides share strong URL or identifier evidence. This audit
`carried_provider_identity_location_conflict` covers carried rows with polluted location labels,
multiple remaining plausible labels, and shared provider/static job identity evidence. This audit
is report-only and exists to distinguish real carried multi-location conflict from polluted,
equivalent, or provider-identity-backed carried location metadata before lifecycle readiness is
decided.

Outlier reason values are diagnostic only:
`multi_location_strong_identity`, `location_divergence_without_strong_identity`,
`provider_static_disagreement`, `large_other_source_bundle`,
`sparse_title_company_bundle`, and `unknown`. They help distinguish likely multi-location
postings, provider/static disagreement, large carried bundles dominated by unclassified source
rows, and weak title/company-only evidence. They do not change merge policy.

Identity shape values are diagnostic only: `shared_job_detail_url`,
`shared_listing_or_category_url`, `many_unique_urls_same_title`, `provider_id_backed`,
`missing_url_and_ids`, and `mixed_or_unknown_identity`. A shared URL is not automatically safe:
`identityCaveats` may mark shared listing/category URLs, category-like titles, open-application
titles, other-source dominance, many unique URLs with the same title, or missing URL/provider-id
evidence. These fields exist to decide whether dedup behavior needs a later investigation; they do
not change dedup or lifecycle behavior.

Review queue rows are advisory samples derived from the same final canonical rows and include
`recommendedReviewAction`. Current action values are `review_many_urls_same_title`,
`review_listing_url_bundle`, `review_category_title_bundle`,
`review_open_application_bundle`, `review_provider_static_disagreement`, and `monitor`.
Only non-monitor rows are included in the capped `reviewQueue` sample. The queue is not persisted
review state and does not provide merge, unmerge, cleanup, lifecycle, source-policy, or registry
controls.

`dedupAuditGate` is the compact operator gate for deciding whether read-only lifecycle UX can
proceed. Its `status` is `pass`, `warning`, or `blocked`; `lifecycleUxReady` is true only when
there are no blocker causes. It includes current-run and carried collision counts, current-run and
carried high-risk review counts, `providerStaticDisagreementCount`,
`providerStaticDisagreementCurrentRunCount`, `providerStaticDisagreementCarriedCount`,
`providerStaticDisagreementBlockedCount`, `providerStaticDisagreementWarningCount`,
`googleSheetsGenericRoleGuardActive`, `carriedCollisionLikelyHistoricalCount`,
`reviewQueueCauseCounts`, origin-split blocker/monitor cause counts,
`currentRunNonPrimaryMergeCounts`, `blockers`, `warnings`, `blockerDetails`,
`warningDetails`, and capped `examples`. `blockerDetails` and `warningDetails` are
operator-facing summaries with `key`, `label`, `count`, `whyBlocked`, `nextAction`, `counts`,
and capped `examples`; they explain the actionable gate families without replacing the stable
raw `blockers` and `warnings` arrays. Carried historical
source-bundle collisions may warn without blocking, while current-run non-primary merges,
current-run high-risk causes, and provider/static disagreement block lifecycle readiness until
reviewed. Narrow current-run `knownMirrorPair` merges are excluded from the fresh non-primary merge
blocker count when they match the reviewed-safe `gracklehq` plus Guerrilla `gamesjobsdirect`
mirror pattern; this is not a generic secondary-key relaxation. This gate is advisory only and
does not add lifecycle labels or change dedup behavior.
When `carriedBundleReconciliationRecommendation.recommendedAction` is
`rebuild_carried_source_bundle_metadata`, it is a report-only recommendation for a separate
explicit maintenance run; this fetch report does not rewrite historical bundle metadata. Use
`python tools/source_bundle_reconcile.py --feed <feed>` to preview and `--apply` to move carried
entries whose normalized job link belongs to another surviving row; the command is dry-run by
default and preserves row order and IDs. The post-dedupe `dedupEvidence` pass uses the same
planner: a nonzero `carriedSourceBundleProvenanceMismatchCount` emits a warning-only
`carried_source_bundle_provenance_mismatch_present` audit-gate entry and also keeps the
recommendation report-only. Carried
provider/static title/company collisions audited as `carried_location_pollution` or
`carried_location_variant` or `carried_provider_identity_location_conflict` may warn without
blocking, while current-run disagreement and carried unresolved provider/static conflict continue
to block lifecycle readiness.

Suspected cause values are diagnostic only: `category_or_department_bucket`,
`open_application_family`, `listing_page_bundle`, `spreadsheet_role_bucket_needs_review`,
`google_sheets_role_bucket_needs_review`, `parser_or_directory_text_pollution`,
`provider_static_disagreement`,
`likely_legitimate_multi_role_family`, and `unknown`.
`causeEvidence` is a compact list of the identity shape, title shape, outlier reason, dominant
source class, caveats, and title/company pollution signals that led to the suspected cause. These
fields prioritize human review; they do not persist review decisions or change dedup behavior.

Identity quality values are diagnostic only: `provider_id_strong`, `shared_detail_url_strong`,
`shared_listing_url_weak`, `many_urls_same_host_weak`, `many_urls_many_hosts_weak`,
`other_source_id_untrusted`, `missing_identity`, and `unknown`. `identityQualityEvidence`
records compact counts and URL/source facts such as provider IDs, non-provider source IDs, URL
count, host count, path-prefix count, dominant source class, and shared URL shape. These fields
separate provider-grade identity from weaker non-provider URL/source identity for audit only.

Non-provider identity provenance values are diagnostic only: `google_sheets_row_identity`,
`url_derived_identity`, `category_or_directory_identity`, `opaque_other_source_identity`,
`mixed_non_provider_identity`, `none`, and `unknown`. `nonProviderIdentityEvidence` records compact
source ID and source-name facts such as dominant source name, source count, non-provider source ID
count, source ID shape samples, source ID prefix count, URL host count, and URL path-prefix count.
These fields explain where weak non-provider identity evidence appears to come from; they do not
promote those IDs to provider-grade dedup identity.

Google Sheets bundle shape values are diagnostic only: `role_category_bucket`,
`company_role_family`, `single_location_many_urls`, `multi_location_many_urls`,
`spreadsheet_row_collision`, `not_google_sheets`, and `unknown`. `googleSheetsBundleEvidence`
records compact bundle facts such as source count, unique URL count, URL host/path-prefix counts,
sample URL paths, source ID shapes, title/location shape, and role-bucket caveats. These fields
explain spreadsheet bundle granularity; they do not change dedup behavior and do not make Google
Sheets row IDs provider-grade identity.

Google Sheets role-bucket audit values are diagnostic only:
`likely_spreadsheet_category_bucket`, `role_family_needs_manual_review`,
`job_detail_urls_same_role`, `listing_or_search_url_bucket`,
`parser_normalized_role_title`, `not_google_sheets_role_bucket`, and `unknown`.
`googleSheetsRoleBucketAuditEvidence` records compact source, URL path, title token, source ID
shape, location, and pollution facts. These fields explain spreadsheet role-bucket provenance;
they do not change dedup identity strength or merge policy.

`googleSheetsRoleBucketAudit` is an additive summary for lifecycle-readiness triage. It reports
total/current-run/carried role-bucket counts, Google Sheets generic role/category guard-blocked
attempts with different concrete primary URLs, allowed same-primary-URL cases, likely historical
collisions, likely parser/category buckets, unresolved current-run role buckets, classification
counts, and capped examples. Example classifications are `fixed_by_generic_role_guard`,
`allowed_same_primary_url`, `historical_carried_bundle`, `unresolved_current_run_role_bucket`,
`parser_or_sheet_category_noise`, and `needs_narrow_dedup_guard`. The summary does not add review
actions or change dedup output behavior; it only clarifies whether high-risk Google Sheets evidence
is current-run blocker pressure or carried historical warning evidence.

Google Sheets bucket-intent values are diagnostic only:
`likely_spreadsheet_taxonomy_bucket`, `possible_role_family`,
`weak_title_company_grouping`, `listing_or_search_bucket`, `parser_normalized_bucket`,
`not_google_sheets_bucket`, and `unknown`. `googleSheetsBucketIntentEvidence` records compact
source count, unique URL count, URL host/path-prefix count, location count, title/company token
counts, URL path shape, generic role-bucket title markers, and pollution signals. These fields
help operators distinguish likely intentional spreadsheet taxonomy buckets from plausible role
families and weak title/company grouping; they do not change dedup identity strength or merge
policy.

Google Sheets weak grouping audit values are diagnostic only:
`role_bucket_detail_url_grouping`, `role_bucket_listing_grouping`,
`single_token_title_many_urls`, `two_token_title_many_urls`, `concrete_title_many_urls`,
`parser_pollution_grouping`, `not_weak_google_sheets_grouping`, and `unknown`.
`googleSheetsWeakGroupingEvidence` records compact source count, unique URL count, URL
host/path-prefix count, Google Sheets row-id count and span, title/company token counts,
location count, URL path shape, title tokens, path tokens, source ID samples, and pollution
signals. These fields help explain whether weak Google Sheets title/company grouping looks like
intentional spreadsheet bucketing, plausible role-family grouping, parser pollution, or a row-id
cluster that needs manual review. They do not change dedup behavior or lifecycle labels.

`mergedCount` and `mergeReasonCounts` describe the current dedup pass. They can be zero while
`sourceBundleCollisionCount` is nonzero because canonical rows may carry forward historical
`sourceBundle` evidence from earlier runs. `currentRunMergeExamples` is a separate advisory sample
surface for the latest merge pass so fresh blockers are still visible when broader carried-bundle
diagnostics dominate the capped review samples. `currentRunMergeExamplesByReason` groups that same
row shape into capped `secondaryKey`, `sparseIdentity`, `knownMirrorPair`, `primaryUrl`, and
`unknown` buckets so operators can distinguish broad identity-key blockers from reviewed mirror
pairs.

## 2. Desktop Local Data

Desktop local data is file-backed under the configured data root. Repo/source runs default to `data/local-user-data/`; Windows packaged desktop defaults to `%APPDATA%\Baluffo\local-user-data\`. Legacy packaged `ship\data\local-user-data\` is a first-launch migration source only. `src/local_data_store.py` remains the stable import surface, while persisted row shapes are defined by the dedicated local-data schemas in `src/core/schemas.py`.

### 2.1 Persisted saved-job row

This is the canonical stored/output row shape returned by desktop local-data GET routes and used inside backup payloads.

| Field | Type | Description |
|---|---|---|
| `profileId` | `string` | Owning local profile ID. |
| `jobKey` | `string` | Primary key `job_<hash>` derived from normalized job identity. |
| `title` | `string` | Job title. |
| `company` | `string` | Company or studio name. |
| `sector` | `string` | Normalized sector value. |
| `companyType` | `string` | Company type such as `Game` or `Tech`. |
| `city` | `string` | City display text. |
| `country` | `string` | Country display text. |
| `workType` | `string` | `Remote`, `Hybrid`, `Onsite`, or similar display value. |
| `contractType` | `string` | Contract label such as `Full-time`, `Internship`, or `Unknown`. |
| `jobLink` | `string` | Sanitized application URL. |
| `profession` | `string` | Profession key or display label. |
| `isCustom` | `boolean` | True for user-created local rows. |
| `customSourceLabel` | `string` | User-facing badge/source label for custom rows. |
| `reminderAt` | `string` (ISO 8601) | Optional reminder timestamp. |
| `contactedAt` | `string` (ISO 8601) | Optional contacted timestamp. |
| `updatedBy` | `string` | Optional user/editor marker. |
| `pipelinePhase` | `string` | Canonical phase: `bookmark`, `applied`, `screening`, `assignment`, `interview_1`, `interview_2`, `final`, or `offer`. |
| `outcomeStatus` | `string` | Canonical outcome: `active`, `rejected`, `withdrawn`, `ghosted`, `closed`, or `accepted`. |
| `applicationStatus` | `string` | Legacy compatibility mirror derived from `pipelinePhase` and `outcomeStatus`; new code must not read this as source of truth. |
| `phaseTimestamps` | `object<string, string>` | Current valid phase-to-timestamp map for pipeline phases only; `bookmark` is always present after normalization. Backward override transitions clear timestamps for phases after the restored phase. |
| `outcomeTimestamps` | `object<string, string>` | Outcome-to-timestamp map for terminal outcomes. |
| `notes` | `string` | Freeform local notes. |
| `attachmentsCount` | `number` | Current count of persisted local attachments for the row. |
| `savedAt` | `string` (ISO 8601) | Bookmark/create timestamp. |
| `updatedAt` | `string` (ISO 8601) | Last mutation timestamp. |
| `contentUpdatedAt` | `string` (ISO 8601) | Last saved-job content/edit timestamp. |
| `trackingUpdatedAt` | `string` (ISO 8601) | Last phase/outcome tracking timestamp. |
| `notesUpdatedAt` | `string` (ISO 8601) | Last notes timestamp, empty when notes have not been edited. |
| `lastActivityAt` | `string` (ISO 8601) | Latest activity row timestamp touching this saved job. |

`/desktop-local-data/saved-jobs/save` remains compatibility-lenient: the POST input validator still accepts legacy fields such as `snapshot`, `status`, `attachments`, `signature`, and `keySalt` through `SavedJobSchema`. Those fields are accepted for input compatibility, but they are not the canonical persisted/output row contract.

### 2.2 Persisted activity row

| Field | Type | Description |
|---|---|---|
| `id` | `string` | Activity row ID, currently `log_<random>`. |
| `profileId` | `string` | Owning local profile ID. |
| `type` | `string` | Event type such as `job_saved`, `status_changed`, or attachment events. |
| `jobKey` | `string` | Related saved-job key when present. |
| `title` | `string` | Job title snapshot for history display. |
| `company` | `string` | Company snapshot for history display. |
| `createdAt` | `string` (ISO 8601) | Event timestamp. |
| `details` | `object` | Event-specific metadata. |

Tracking activity details remain additive and backward-compatible. `phase_reverted` rows keep the generic phase/status fields and may also include `revertedFromPhase`, `restoredPhase`, `removedPhaseTimestampFor`, and `restoredPhaseTimestamp`. `outcome_reverted` rows keep the generic outcome/status fields and may also include `revertedFromOutcome`, `restoredOutcome`, and `restoredOutcomeTimestamp`.

### 2.3 Persisted attachment row

| Field | Type | Description |
|---|---|---|
| `id` | `string` | Attachment ID, currently `att_<random>` or imported ID. |
| `profileId` | `string` | Owning local profile ID. |
| `jobKey` | `string` | Related saved-job key. |
| `name` | `string` | Original attachment filename. |
| `type` | `string` | MIME type. |
| `size` | `number` | Attachment size in bytes. |
| `createdAt` | `string` (ISO 8601) | Attachment creation/import timestamp. |
| `path` | `string` | Relative on-disk filename under the user attachment directory. |

Saved-job removal is intentionally row-scoped. `removeSavedJobForUser` hard-removes the
saved-job row and does not delete attachment rows for the same `profileId` + `jobKey`.
The Saved page confirmation/Undo flow restores the removed saved-job snapshot with the
same `jobKey`, so any preserved attachment rows become visible again after Undo. File or
metadata cleanup must go through the explicit attachment delete surface, not saved-job
remove.

### 2.4 Backup export/import payload v4

Desktop backup export writes schema version `4` and remains profile-scoped. Importers accept v1, v2, v3, and v4 payloads; legacy saved-job rows are normalized into split `pipelinePhase`/`outcomeStatus` tracking on import. Schema v4 carries availability attention, acknowledgements, reports, and system activity.

| Field | Type | Description |
|---|---|---|
| `version` | `number` | Always `4` for the current writer. |
| `schemaVersion` | `number` | Always `4` for the current writer. |
| `exportedAt` | `string` (ISO 8601) | Export timestamp. |
| `includesFiles` | `boolean` | Whether attachment file contents were embedded. |
| `counts.savedJobs` | `number` | Count of exported saved-job rows. |
| `counts.customJobs` | `number` | Count of exported custom saved-job rows. |
| `counts.historyEvents` | `number` | Count of exported activity rows. |
| `counts.attachments` | `number` | Count of exported attachment rows. |
| `counts.sourcePolicyReviewPairs` | `number` | Count of exported local source-policy review-state pairs. |
| `counts.sourcePolicyRecommendationPairs` | `number` | Count of exported source-policy recommendation pairs. |
| `profile` | `object` | Profile metadata with `id`, `name`, and `email`. |
| `savedJobs` | `Array<LocalSavedJobRow>` | Saved-job rows using the canonical persisted shape above. |
| `attachments` | `Array<LocalDataBackupAttachment>` | Attachment metadata rows; each row may include `blobDataUrl` when `includesFiles` is true. |
| `activityLog` | `Array<LocalDataActivityRow>` | Activity/history rows. |
| `sourcePolicy` | `object` | Optional desktop bridge-backed source-policy portability payload. |

`blobDataUrl` is additive inside backup attachment rows. It is only populated when the caller exports with files included, and importers must remain tolerant of metadata-only backups without file contents.

Desktop bridge-backed backups may include additive `sourcePolicy.reviewState`,
`sourcePolicy.recommendations`, and `sourcePolicy.warnings`. `reviewState` is the normalized
`source-policy-review-state.json` artifact, `recommendations` is the normalized
`source-policy-recommendations.json` artifact, and `warnings` contains non-fatal portability
diagnostics. Missing artifacts export as normalized empty artifacts. Malformed artifacts do not
fail export/import; they are skipped or exported empty with warnings. This source-policy backup
payload is explicit local backup/import portability only: source-policy review state, including
`force_pause`, must not be included in `source-sync.json`, active/pending/rejected registry
buckets, tombstones, or remote sync payloads.

### 2.5 Version-bump discipline

The shapes in §2.1–§2.4 are only half the contract. These are the rules for *when* the versions
move, and they were previously recorded only in a retired plan:

- **Update this document** when saved-row fields, backup payloads, activity details, or local-data route payloads change. The implementation and its tests are canonical over any prose summary.
- **Update Pydantic schemas** in `src/core/schemas.py` when desktop payload schemas change.
- **Update frontend typedefs** in `frontend/shared/types.js` when frontend-facing shapes change.
- **Bump `DB_VERSION` only when IndexedDB migration behavior changes** — not for a field addition that needs no migration.
- **Bump `BACKUP_SCHEMA_VERSION` only when the export/import shape changes in a way new clients should distinguish.**
- **Keep backup import tolerant** across older versions. v1/v2/v3 rows normalize into split `pipelinePhase`/`outcomeStatus` tracking on import.
- **Keep `applicationStatus` as a derived compatibility mirror** until compatibility callers are intentionally removed.

Two rules are about not leaking storage semantics into tracking, and `src/local_data_store_tracking.py` keeps both — pinned by the fixtures in `tests/test_local_data_store_tracking.py`:

- **Source lifecycle is read-only overlay data.** Do not persist it as user-owned tracking state, and do not infer user outcomes from it. Match lifecycle rows by generated job key, not fuzzy title/company matching.
- **Do not add a flexible `tracking` bag opportunistically.** `applicationStatus` is a compatibility mirror precisely because a loose bag became an untyped dumping ground; new split-model work belongs in `pipelinePhase`/`outcomeStatus`.

The saved-job removal policy is also fixed, and it outlived the plan that decided it:

- **No soft delete.** Removal is hard delete plus immediate Undo; attachments are
  preserved unless explicitly deleted. A trash/restore/audit design must cover saved keys,
  counts, filters, subscriptions, backup/import, activity, attachment listing, and hard
  cleanup together, so `deletedAt` must not be added to saved rows as a field-only change.
  (`deletedAt` in `src/bridge/registry_tombstones.py` belongs to the source-registry
  tombstone system — a different feature sharing the field name, not half-built saved-job
  soft delete.)

### 2.6 Stable JS runtime contract

The canonical browser/desktop local-data runtime surface is defined by `frontend/local-data/runtime-contract.js`. `window.JobAppLocalData` in desktop mode must satisfy `LOCAL_DATA_RUNTIME_METHODS` exactly.

Stable method groups:

- Auth/session: `isReady`, `getCurrentUser`, `onAuthStateChanged`, `signIn`, `signOut`
- Saved jobs and tracking: `saveJobForUser`, `removeSavedJobForUser`, `getSavedJobKeys`, `subscribeSavedJobs`, `generateJobKey`, `canTransitionPhase`, `updateApplicationStatus`, `updateApplicationTracking`, `updateJobNotes`
- Attachments: `buildAttachmentPath`, `listAttachmentsForJob`, `addAttachmentForJob`, `getAttachmentBlob`, `getAttachmentOpenUrl`, `getAttachmentDownloadUrl`, `deleteAttachmentForJob`
- Activity/backup/admin: `listActivityForUser`, `exportProfileData`, `getBackupExportUrl`, `importProfileData`, `getAdminOverview`, `wipeAccountAdmin`

---

## 3. UI Interaction Contract (`data-ui`)

To decouple UI logic from presentation/styling, Baluffo uses `data-ui` attributes as the "canonical handles" for all interactive elements.

### The Strategy
1. **Registry**: All `data-ui` tokens MUST be registered in `frontend/shared/ui/tokens/` -- one
   table per surface (`global`, `jobs`, `saved`, `admin`), because each page bundles only the
   tables it resolves. `frontend/shared/ui/selectors.js` is the aggregate entry point.
2. **HTML Implementation**: Elements in `.html` templates should include the attribute: `data-ui="token-name"`.
3. **JS selection**: Use the `ui(token)` helper from `frontend/shared/ui/tokens/ui.js` (re-exported by `selectors.js`) to query elements: `document.querySelector(ui(GLOBAL_TOKENS.myToken))`.

### Guidelines for AI Agents
- **NEVER** use class names or IDs for querying if a `data-ui` attribute is available.
- If you add a new interactive element, add a corresponding token to the matching table under `frontend/shared/ui/tokens/` and apply it via `data-ui`.

---

## 4. Workspace HUD Contract (`LATEST_MANIFEST.json`)

The orchestrator generates a machine-readable HUD in `_out/LATEST_MANIFEST.json` after every run. AI agents SHOULD read this file first to understand the current workspace state.

### Schema (v1)
```json
{
  "last_run_id": "string (YYYYMMDD_HHMMSS)",
  "last_run_time": "string (timestamp)",
  "status": "string (success|failure)",
  "summary": "string (human-readable status)",
  "src_hash": "string (SHA256 of src/)",
  "artifacts_root": "string (path to run directory)",
  "artifacts": {
    "exe": "string (path to portable exe artifact)",
    "ship": "string (path to ship bundle artifact)",
    "smoke_report": "string (relative path to report.json)",
    "py_tests_status": "string (not_run|passed|failed)",
    "node_tests_status": "string (not_run|passed|failed)",
    "py_tests_ok": "boolean",
    "node_tests_ok": "boolean"
  }
}
```

`py_tests_ok` and `node_tests_ok` remain legacy HUD booleans. New code and AI agents should prefer `py_tests_status` and `node_tests_status` when present so `not_run` is distinguishable from `failed`.

---

## 5. Source Registry and Sync

Baluffo's source registry has tracked seed defaults plus local runtime bucket files.
The seed files are reviewable defaults bundled with the app; runtime files are local
operational state and are ignored by Git. After the M6 runtime-storage cutover,
bridge-owned registry authority is SQLite when `sourceRegistry=sqlite`; the files
below remain compatibility/debug exports and JSON fallback inputs.

| File | Purpose |
|---|---|
| `data/defaults/source-registry-active.seed.json` | Tracked default active source registry |
| `data/defaults/source-registry-pending.seed.json` | Tracked default pending source registry |
| `data/source-registry-active.json` | Ignored runtime active sources ready for fetch/sync; overrides the seed when present |
| `data/source-registry-pending.json` | Ignored runtime pending sources in the probe/standby pool; overrides the seed when present |
| `data/source-approval-state.json` | Ignored runtime approval counters and timestamps |
| `data/source-registry-rejected.json` | Local rejected sources; a normal registry bucket, not a delete sentinel |
| `data/source-registry-tombstones.json` | Local delete ledger keyed by `source_identity()` |

When `sourceRegistry=json`, registry reads use the runtime active/pending file when
it exists, then the tracked seed file, then the in-code fallback. When
`sourceRegistry=sqlite`, registry GET routes, POST mutations, tombstone load/save,
and the discovery worker's registry publish through generation-scoped SQLite rows
first and regenerate the active/pending/rejected/tombstone exports afterward.
The worker always stages its pending rows through that publish, whether or not
auto-approval is enabled, so a disabled run still reaches the authority instead
of writing `data/source-registry-pending.json` directly. Before that write, and
before a migration import, manual add, or approval promotes a row, the shared
`src/source_registry_board_identity.py` check compares board identity: adapter
plus tenant (path or subdomain), with Ashby/Greenhouse/Lever/Workable API and
board URL forms folded together. Static identity is the canonical page URL, so
scheme, `www`, fragment, trailing slash and tracking-query variants collapse but
two different career pages stay distinct; the same tenant on two adapters and
two tenants on one adapter also stay distinct. A new row that matches an active
or pending row is not written: discovery and migration reports carry
`registryWriteDedupe` counters and the matched source id/state, Admin approval
returns `duplicateCount`/`duplicates`, and manual add returns the match. Existing
duplicate rows are never deleted, merged, or rewritten by this check. Registry mutations are
whole-state read-modify-writes, so the bridge POST routes and the discovery
worker both hold `data/.source-registry-write.lock` across the read and the
publish; the worker merges its pending rows and approval delta into the current
authority state, so a discovery approval and a concurrent admin demotion both
survive instead of the later write replacing the other's snapshot. The pending
table is still flat, but `/registry/sources?view=table` annotates each pending
row with `duplicateChain` and `probeEvidence` additively. A chain groups rows by
`same_root_domain` for static pages or `same_adapter_tenant` for provider rows;
members remain separate rows, exact-board duplicates carry
`approvalBlocked=true` / `approvalBlockReason="exact_duplicate"`, and chain
approve/reject use `/registry/approve-chain` and `/registry/reject-chain` with
the derived `chainId`. The same summary carries `pendingChainCount`,
`pendingChainRowCount`, `pendingExactDuplicateCount`,
`pendingWithoutFetchEvidenceCount`, `hiddenPendingCount` and
`deferredPendingCount`. `probeEvidence` reports the last probe/fetch
time, status, error, posting count and row provenance (`discovery`, `migration`,
`admin` or `unknown`); the posting count is from the last recorded evidence,
not a lifetime high-water mark. `neverFetched=true` means no attempt was
recorded. Old
payloads without these fields keep working; a row without `probeEvidence`
simply omits the evidence line, and a row without `duplicateChain` shows no
chain actions. A run never
replaces the authority's identity, routing, display or lifecycle fields: `id`, a
non-blank `adapter`, URL fields, `name`/`studio`/`company`, and the registry
state/approval/hide fields stay with the current row, as do
`migration*`/`selectedStatic*`/`adminBackfillOwned`/`providerCoverage*` link
metadata and `enabledByDefault`/`remoteFriendly`/`nlPriority` policy flags. The
run owns fresh observations: when its `lastProbedAt` is newer than the current
row's, `jobsFound`, `sampleCount`, `lastProbedAt`, probe status/error/validation
fields, and the run's evidence/ranking fields are carried onto the existing row.
A failed probe carries its error/status but not its zero count. A run may fill a
blank display/routing field (`name`, `studio`, `company`, URL fields, `pages`),
but never overwrite a non-blank one; `adapter` stays with the authority. The one run-owned lifecycle
exception is the repeated-zero-job hide (`candidateState="hidden"`,
`hiddenFromDefault=true`, `pendingReason="repeated_zero_jobs"`), which applies
to an existing pending row too so a source cannot stay visible merely because it
was staged earlier. The hide reuses the policy's transition fields: it may fill
blank `stateChangedAt`/`stateChangedBy`/`lastDemotedAt`, but it preserves existing
values and never rewrites the authority's `deferCount` or non-hide fields. If that
authority publish fails, the terminal report carries
the exact rows it would have staged in `runtime.registryFinalization.pendingRows`
(`status: "failed"`); the bridge's terminal reconciliation restages new rows and
carries the same observation updates onto existing rows, persists them through
the registry authority, and only then runs auto-approval, so pending candidates
and their fresh evidence are not lost when auto-approval is off. New rows are
recorded as `pendingRestagedCount`/`pendingRestagedAt`; carried field updates as
`pendingUpdatedCount`/`pendingUpdatedAt`. Both publish paths also report
`pendingMergeAudit` (merge counters, including `fieldConflicts`) and, when
conflicts exist, a bounded `pendingMergeConflicts` sample of the non-blank run
values the authority kept; the count remains exact when the sample is capped.
Auto-approval holds a row for review when its merge recorded a routing-field
conflict (`careersUrl`, `url`, `listing_url`, `board_url`, `api_url`, `feed_url`,
`endpointUrl`, `finalUrl`, or `pages`). The gate uses the complete routing-conflict
set, not the bounded sample. Observation-only changes remain eligible, and
display-only conflicts such as `name` do not block approval. Run rows dropped
because their identity is already active or rejected are compared read-only with
the placed row. Fill-only conflicts there increment `activeFieldConflicts` and
produce a bounded `activeMergeConflicts` sample; the comparison never mutates the
active or rejected row.
The pre-publish `running` report also carries the same `pendingRows`; if it is
still `running` after five minutes, the bridge treats the publish as crashed,
restages the rows, and rewrites `registryFinalization.status` to `failed` (and
`autoApproval.status` when it was running) with
`error: "stale_running_report_recovered"`. Reconciliation retry entries are capped
at a fixed count (currently 25) and an uncompressed serialized byte budget
(currently 2 MiB) that bounds the queued snapshots' parse cost: recording a new
entry evicts the oldest queued run other than the one being recorded and logs
`discovery_registry_reconciliation_retry_evicted` with
`reason: "queue_limit"` or `reason: "byte_budget"`. The entry being recorded is
never evicted, so a single report larger than the budget is still kept, because
it is the repair the queue exists for, and is logged as
`discovery_registry_reconciliation_retry_oversized` with `entryBytes` and
`budgetBytes`.
Each entry stores only the report fields the drain reads: timestamps, the
approved/live summary counts, the projected `runtime.autoApproval` and
`runtime.registryFinalization` fields, `runtime.lifecycle.heartbeatAt`, and the
candidates the drain may act on. Every kept candidate is stored whole: the drain
stages a cap-deferred row into the active registry, so the stored copy must carry
every field that row writes. The file is gzip-backed (`_GZIP_REGISTRY_NAMES`), so
the queue is written to `source-registry-reconcile-retry.json.gz` and read back
through the same `save_json_atomic`/`load_json_object` path; the byte budget is
measured on the uncompressed serialized payload (the drain's parse cost), not the
gzip size. A candidate already stored verbatim in its pending row is not
duplicated: the entry lists its identity in `pendingCandidateIds` and the drain
restores the candidate copy from `pendingRows`, so report-side evidence such as
a probe error still reaches auto-approval. A
drain charges only the entries it reaches, and writes their attempt counters and
resolved removals once, after the pass, so a queue of large snapshots is not
reparsed and rewritten per retry. The small
`source-registry-reconcile-retry-inflight.json` marker names the entry being
reconciled: a bridge that dies mid-reconcile charges that one entry
on the next drain instead of spending an attempt on every queued report, and the
marker is cleared when the drain completes. Entries a crashed drain had already
finished keep the counts the last completed pass wrote, and a retry re-recorded
with a newer snapshot while the pass runs is neither charged nor cleared: the
drain only writes entries it read. Unrelated candidates, `failures` and task
progress are not persisted. Seed files are never mutated. Direct CLI JSON writes or JSON/SQLite
drift trigger JSON fallback/rollback rather than silent SQLite overwrite.

Pending-row field ownership:

| Field group | Owner | Merge rule |
|---|---|---|
| `id` | Authority/identity | Never changed by a run |
| `jobsFound`, `sampleCount`, `lastProbedAt`, `lastProbeStatus`, `lastProbeError`, `lastStatus`, `lastValidationStatus`, `ok`, `httpStatus`, `lastCheckedAt`, `coverageAuditOpenings`, `confidence`, `evidenceScore`, `evidenceTypes`, `score`, `rankScore`, `rankReasons`, `reasons`, `weakSignal`, `deferred`, `deferReason`, `promotionLane`, `promotionReason` | Run observation | Carried when the run's `lastProbedAt` is newer; failed-probe counts are not carried |
| `name`, `studio`, `company`, `careersUrl`, `url`, `listing_url`, `board_url`, `api_url`, `feed_url`, `endpointUrl`, `finalUrl`, `pages` | Authority (admin/sync/manual) | Current non-blank value wins; a run may fill a blank value |
| `adapter` | Authority (routing) | Current wins, even when blank |
| `registryState`, `candidateState`, `pendingReason`, `stateChangedAt`, `stateChangedBy`, `lastPromotedAt`, `lastDemotedAt`, `approvedAt`, `approvedBy`, `liveAt`, `quarantinedAt`, `quarantineReason`, `hiddenFromDefault`, `deferCount` | Authority/lifecycle | Current wins; the repeated-zero-job hide may set the hide fields and fill blank transition timestamps, but never rewrites `deferCount` or an existing timestamp/actor |
| `enabledByDefault`, `remoteFriendly`, `nlPriority` | Authority/policy | Current wins |
| `migrationSourceIdentity`, `migrationSourceName`, `migrationConfidence`, `migrationReasons`, `migrationLinkedAt`, `migrationLinkedBy`, `selectedStaticSourceId`, `selectedStaticSourceName`, `staticSourceId`, `providerSourceId`, `adminBackfillOwned`, `providerCoverage*` | Admin link metadata | Current wins |

### Provider cutover seeds

The tracked active seed contains the canonical `greenhouse:slug:riotgames` row
for Riot Games (board `riotgames`), the canonical active
`recruitee:api_url:https://11bitstudios.recruitee.com/api/offers/` row for 11 Bit
Studios, and no legacy static Riot or 11 Bit rows. It also includes the single
canonical astragon `www` row and the Critical Reflex BambooHR row. The tracked
seeds are first-install defaults; runtime active/pending registry files override
them locally.

Bridge startup does not run JSON-only seed migrations, data-fix imports or
automatic pending reprobe. The start-up SQLite authority move owns registry
authority changes; its refusal, backup and verification safeguards remain in
force.

### Canonical registry row

Registry rows are normalized around these canonical fields:

| Field | Type | Description |
|---|---|---|
| `id` | `string` | Canonical source identity derived from `source_identity()` |
| `registryState` | `string` | One of `active`, `pending`, or `rejected` |
| `pendingReason` | `string` | Why the row is pending or rejected; empty for active rows |
| `stateChangedAt` | `string` (ISO 8601) | Timestamp of the last transition into the current registry state |
| `stateChangedBy` | `string` | Actor or route that performed the transition |
| `lastPromotedAt` | `string` (ISO 8601) | Last time the row was promoted into `active` |
| `lastDemotedAt` | `string` (ISO 8601) | Last time the row was demoted into `pending` or `rejected` |
| `hiddenFromDefault` | `boolean` | Optional pending-row flag for recoverable rows hidden from default review views. Cleared on promotion to `active`, because `is_hidden_from_default` reads it and an enabled active row that also sets it is inert |
| `duplicateOfSourceId` | `string` | Optional pointer to the active winner when a duplicate-family row is demoted. Set only by the duplicate-URL policy: it is read as "this row is a duplicate" by the registry summaries (`duplicatePendingCount`), the source-policy soak report (`duplicate_static_row`), and candidate review, so it must not be used for other kinds of demotion |
| `conflictFamilyKey` | `string` | Optional conflict-family key recorded on a row demoted by safe conflict auto-demotion. Inert: nothing gates on it, so it records which family moved the row without changing any count or filter |
| `supersededBySourceId` | `string` | Optional pointer to the row a conflict-demoted row lost to. Inert, and cleared when the row is re-promoted, because a restored row is its family's survivor again |

Legacy lifecycle fields such as `candidateState`, `approvedAt`, `approvedBy`, `liveAt`, `quarantinedAt`, and `quarantineReason` remain populated for compatibility, but they should be treated as compatibility mirrors rather than the canonical source of truth.

### Registry conflict live evidence

`/registry/conflicts` may include additive live source-check evidence on conflict cards and
rows. When the latest adjudication covers every row in a conflict family and each probe
completed, bridge read-time conflict ranking may use `liveJobsFound` for the effective
winner and safe-automation decision. The stored registry value is preserved as
`registryJobsFound`; `jobsFound` on that read-time row becomes the effective count used
by the conflict card. Cards include `effectiveWinnerSource="live_adjudication"` when
completed live evidence changes the winner, otherwise `effectiveWinnerSource="registry"`.

These fields are read-time diagnostics and must not mutate registry bucket files,
source-state files, sync snapshots, tombstones, saved jobs, or source URLs by themselves.
If adjudication is missing, partial, running, or failed, conflict ranking falls back to
registry counts.

`data/registry-conflict-adjudication.json` also acts as the local progress artifact
while `/registry/conflicts/check-sources` is running. Running payloads keep
`families: []` and expose only additive diagnostic fields: `heartbeatAt`,
`taskProgress`, and `progress`. `taskProgress` carries UI-level phase data
(`active`, `phaseKey`, `phaseLabel`, `mode`, `ratio`, `counts`, `targetLabel`,
`targetUrl`, and `updatedAt`). `progress` carries registry-specific counters,
the current family/source being checked, `lastProgressAt`, and a capped
`recentEvents` list. Terminal success or failure writes `active: false` and may
include full `families`; running progress must not drive winner overrides,
safe automation, demotion, sync, or registry row mutation.

### Sync snapshot (v3 sharded writes; v2 monolith read fallback)

Remote sync snapshot writes are now v3-only: a schema-v3 committed manifest plus immutable gzip shards for `active` and `pending` rows. The v2 monolith remains a read-only fallback when no trusted committed v3 manifest exists. The canonical snapshot row shape is documented in [`sync-contract.md`](sync-contract.md).

The legacy v2 monolith shape is retained only for reading older snapshots:

| Field | Type | Description |
|---|---|---|
| `schemaVersion` | `number` | `2` for legacy v2 monolith payloads; `3` for the committed manifest |
| `generatedAt` | `string` (ISO 8601) | Snapshot build time |
| `source` | `object` | Snapshot origin metadata |
| `active` | `Array<Object>` | Active registry rows |
| `pending` | `Array<Object>` | Pending registry rows |

`rejected` rows are intentionally excluded from remote snapshot writes: only `active` and `pending` rows are sharded, so rejected rows stay local-only. Snapshot readers still accept legacy v1 input and infer the transition metadata needed to merge into the canonical model. Tombstones are never included in remote snapshots.

### Admin/Ops probe lifecycle receipt

A GameDevMap active audit publishes its probe wave's own receipt as `gamedevmap-audit-receipt.json`
beside `gamedevmap-active-source-dry-run.json`, because the artifact it summarizes runs to tens of MB
and an operator watching Ops health cannot pay for that parse. The file is a read-only projection of
the artifact's `summary.probeLifecycle` (`fetchesStarted`, `fetchesBoundedOut` — the fetches that
outlived their per-call bound and kept running — `fetchesOutstandingAtExit`,
`clientFetchesOutstandingAtExit`, `clientsRetiredByBatch`, `clientsRetiredByLastFetch`,
`clientsUnclosed`, `maxClientCloseDeferredMs`, `poolThreadsAliveNow`, `deadlineExits`) plus the run's
`runId` and timestamps. `/ops/health` may include it as additive `kpis.probeLifecycle` and
`/ops/discovery-audit-artifacts` projects it per row. It is diagnostics only: it must not feed queue
decisions, source verdicts, promotion, demotion, or freshness, and a missing receipt reads as absent
rather than as a clean wave.

### Discovery known-dead board memo

A GameDevMap active audit writes `gamedevmap-known-dead-boards.json` beside
`gamedevmap-active-source-dry-run.json`: the provider boards a previous run settled with a **404/410
from the board's own listing endpoint** (`api.lever.co/<account>`,
`boards-api.greenhouse.io/<slug>`). Its purpose is to stop re-probing the same dead boards on every
full re-audit, so it is the one discovery side file that may affect what a run fetches.

| Field | Type | Description |
|---|---|---|
| `schemaVersion` | `number` | `1` |
| `updatedAt` | `string` (ISO 8601) | When the file was last written |
| `ttlDays` | `number` | The `BALUFFO_DISCOVERY_KNOWN_DEAD_DAYS` value in force when written (default `7`) |
| `boards` | `Object<string, Object>` | Keyed by **provider host + tenant**; each entry has `firstSeenAt`, `lastSeenAt` and `hits` |

Rules a reader can rely on: only `404`/`410` from an authoritative provider endpoint is recorded (a
timeout, a `429` or a 5xx is not); identity is host + tenant, never a studio label, row URL or registry
id; entries older than `ttlDays` are ignored on read and pruned on write; a missing, unreadable or
corrupt file means **no suppression**, never an error. A skipped candidate still produces a rejection
row (`known dead board (memoized <iso>): <key>`), so artifact counts and `probeFailures` read exactly
as a live 404 would. The memo never promotes, demotes or registers anything, and it is not
authoritative: deleting it costs probe time, never correctness.

### Discovery homepage-analysis worker receipt

A GameDevMap active audit may run one batch's homepage analysis in a worker process, so that phase
overlaps the next batch's fetch instead of extending the run. The artifact's own `homepage_analysis`
phase receipt then measures the parent's time inside the collect -- the wait it could not hide and
the decode -- so the run publishes `gamedevmap-analysis-worker-receipt.json` beside
`gamedevmap-active-source-dry-run.json` with the worker's own numbers. It carries the run's `runId`, timestamps and `sourceArtifact` name
plus `homepageAnalysisChild`:

| Field | Type | Description |
|---|---|---|
| `mode` | `string` | `child` while the transport is still live for later batches, `inline` when it is retired or was never enabled |
| `enabled` | `boolean` | Whether the worker was requested (`BALUFFO_DISCOVERY_HOMEPAGE_ANALYSIS_CHILD`, on by default) |
| `disabledReason` | `string` | Why it is not carrying batches (`disabled-by-env`, `frozen-runtime`, `analysis-not-picklable`, a spawn failure, a retired worker's cause); empty while it is live |
| `batches` | `Array<Object>` | Per batch: `index`, `transport` (`child`/`inline`/`fallback`), `fellBack`, `beginMs`, `handoffMs`, `handoffBytes`, `childWallMs`, `childCpuMs`, `waitMs`, `decodeMs`, `collectMs` |
| `summary` | `object` | The run's split: `calls`, `offloaded`, `inlined`, `fallbacks`, `childWallS`, `childCpuS`, `parentWaitS`, `parentHandoffS`, `parentInlineS`, `handoffBytes` |

It is diagnostics only, like the probe-lifecycle receipt: it must not feed queue decisions, source
verdicts, promotion, demotion, or freshness. A run with no batches writes no file; an in-process run
writes one that says `inline` and its reason, so an absent file is never read as "the worker ran".

### Admin/Ops registry sync confidence

`/ops/health` may include additive `kpis.registrySync` for Admin/Ops observability. It is derived from existing local registry buckets, tombstones, sync runtime state, and sync run history; it must not be copied into source rows or used to auto-promote, demote, reject, tombstone, hide, delete, or merge sources.

| Field | Type | Description |
|---|---|---|
| `activeCount` | `number` | Local active registry rows. |
| `pendingCount` | `number` | Local pending registry rows. |
| `rejectedCount` | `number` | Local rejected rows; these stay local-only for sync. |
| `tombstoneCount` | `number` | Local tombstone records; these are never serialized remotely. |
| `hiddenPendingCount` | `number` | Pending rows hidden from default review views. |
| `deferredPendingCount` | `number` | Pending rows with deferred/backlog markers. |
| `duplicatePendingCount` | `number` | Pending rows marked as duplicate variants. |
| `summaryExact` | `boolean` | `true` when counts came from normalized registry rows; `false` when they are lightweight storage snapshot counts. |
| `countBasis` | `string` | Count source, usually `normalized` for exact/full state loads or `storage` for cheap snapshot routes. |
| `lastSyncAt` | `string` | Latest known pull/push/sync-run timestamp, or empty when unavailable. |
| `lastSyncStatus` | `string` | Latest sync result such as `ok`, `error`, `remote_conflict`, `rate_limited`, or `never`. |
| `remoteActiveCount` | `number` | Active count from the latest sync summary when available. |
| `remotePendingCount` | `number` | Pending count from the latest sync summary when available. |
| `pulledCount` | `number` | Latest observed pull operation/count from existing sync history. |
| `pushedCount` | `number` | Latest observed push operation/count from existing sync history. |
| `ignoredRejectedCount` | `number` | Rejected local rows intentionally ignored by remote sync. |
| `ignoredTombstonedCount` | `number` | Tombstones intentionally ignored by remote sync. |
| `conflictCount` | `number` | Latest detected remote conflict indicator count. |
| `localOnlyCount` | `number` | Local-only rejected plus tombstoned rows. |
| `remoteOnlyCount` | `number` | Remote-only row count when existing sync diagnostics provide it; otherwise `0`. |
| `invalidRowsCount` | `number` | Invalid non-object rows found while deriving local bucket counts. |

---

## 6. Runtime Configuration

### Frontend Config
The `frontend-runtime-config.js` is generated by `scripts/build_frontend_runtime_config.py`. It bridges the gap between Python-side configuration and the browser.

### Bridge Config
The Admin Bridge (`src/admin_bridge.py`) follows a strict precedence:
1. CLI Arguments
2. Environment Variables (`BALUFFO_*`)
3. `baluffo.config.local.json` (machine-local overrides)
4. `baluffo.config.json` (committed defaults)

`baluffo.config.json` is the committed app/runtime configuration owner. Tooling-specific
configuration such as `opencode.json` remains separate; do not move MCP/editor keys into
the runtime config or runtime keys into tool config.

---

## 7. Configuration Schema

### baluffo.config.json

| Key | Default | Description |
|-----|---------|-------------|
| **bridge.host** | `"127.0.0.1"` | Admin bridge listen host |
| **bridge.port** | `8877` | Admin bridge listen port |
| **bridge.log_format** | `"human"` | Log format (`human` or `jsonl`) |
| **bridge.log_level** | `"info"` | Log level (`info` or `debug`) |
| **bridge.quiet_requests** | `false` | Suppress request logging |
| **storage.data_dir** | `"data"` | Runtime data directory for repo/source runs; Windows packaged desktop defaults to `%APPDATA%\Baluffo\` unless `--data-dir` or `BALUFFO_DATA_DIR` is set |
| **storage.source_discovery_config_path** | `"data/source-discovery-config.json"` | Source discovery settings path |
| **storage.source_discovery_log_path** | `"data/source-discovery.log"` | Source discovery log path |
| **storage.social_sources_config_path** | `"data/social-sources-config.json"` | Social source settings path |
| **security.github_app_enabled_default** | `true` | GitHub App sync enabled by default |
| **sync.packaged_config_path** | `"packaging/github-app-sync-config.json"` | GitHub App sync config |
| **sync.local_enabled_default** | `true` | Source sync enabled by default |
| **sync.default_repo** | `""` | Default sync repo (e.g. `owner/repo`) |
| **sync.default_branch** | `"main"` | Default sync branch |
| **sync.default_path** | `"baluffo/source-sync.json"` | Default sync file path |
| **sync.build_key_derivation_default** | `"embedded"` | Key derivation mode |
| **desktop.site_port** | `8080` | Local site port |
| **desktop.bridge_port** | `8877` | Desktop mode bridge port |
| **desktop.bridge_host** | `"127.0.0.1"` | Desktop mode bridge host |
| **desktop.open_path** | `"jobs.html"` | Desktop startup page |
| **desktop.title** | `"Baluffo"` | Desktop window title |

**Config precedence:** CLI args → Environment (`BALUFFO_*`) → `baluffo.config.local.json` → `baluffo.config.json` → code defaults

**Machine-local overrides:** Use `baluffo.config.local.json` for settings that must not be committed.

---

## 8. Source discovery contract

Source discovery writes `data/source-discovery-report.json` and `data/source-discovery-candidates.json`. Treat the following as stable until a dedicated plan.

**Pydantic validation:** Report summary shape is defined and validated at the discovery output boundary. See **src/source_discovery/schemas.py** for `DiscoveryReportSummarySchema` and `DiscoveryReportSchema`. The orchestrator validates the summary with `DiscoveryReportSummarySchema.model_validate(report["summary"])` before writing the report; invalid shape raises `ValidationError`. The snapshot test `test_discovery_report_snapshot_contract` also validates the summary so the contract is enforced in CI.

### Stable public APIs (`src/source_discovery`)

Do not change signatures or remove without a dedicated plan:

- `run_discovery(...)`
- `discover_gamesmap_candidates(...)`
- `probe_candidate(...)`, `async_probe_candidate(...)`, `validate_candidate_for_probe(...)`
- `parse_gamesmap_detail_page(...)`, `parse_gamesmap_index_entries(...)`, `build_static_candidate_from_page(...)`

`src/source_discovery/orchestrator.py` remains the public run surface and test patch seam for `run_discovery(...)`; helper modules such as `orchestrator_runtime.py`, `orchestrator_generation.py`, `orchestrator_probe.py`, and `orchestrator_finalize.py` are implementation detail behind that contract. Gamesmap helper ownership now lives in `gamesmap_{cache,parsing,candidates}.py`, discovery reporting/helper ownership lives in `reporting_{progress,candidates,backlog}.py`, and web-search helper ownership lives in `web_search_{fetch,extract,candidates}.py`, with `gamesmap.py`, `reporting.py`, and `web_search.py` kept as stable import surfaces.

### Data contracts

- **source-discovery-report.json** and **source-discovery-candidates.json** must remain shape-compatible.
- **source-discovery-report.json** now includes top-level `runId` for lifecycle evidence. The matching lifecycle row in `data/admin-task-lifecycle.json` owns discovery identity and liveness while the task is active.
- **Per-run evidence history:** `source-discovery-report.json` is a single-slot artifact, so every changed write snapshots terminal payloads (truthy `finishedAt`) into per-run history slots under `data/discovery-report-history/source-discovery-report-<runid-digest>-<UTC-stamp>.json.gz` — the run component is a hex digest of the runId (never the raw runId text), so a hostile payload cannot shape the filename; one slot per run, newest wins for repeated terminal writes of the same run, retention keeps the newest 48. A later run can never displace an earlier run's evidence (the same invariant as `data/fetch-report-history/` for `jobs-fetch-report.json`; shared implementation in `src/report_history_slots.py`). History files are best-effort and never block a report write.
- **GameDevMap audit metadata** may appear as top-level `gamedevmapAuditSummary` and `summary.gamedevmapAudit`. These are additive report diagnostics for the resumable GameDevMap audit/cache path, including cache hit, timing, active split, recovered/browser counts, artifact size, and failure buckets. `gamedevmap.activeAuditEnabled` is no longer a supported source-discovery input; enabled GameDevMap discovery uses active-audit artifact rows. These fields are not candidate registry fields and must not be copied into active, pending, or rejected source rows. `summary.browserQueueDrain` publishes the same run's bounded saved browser-queue drain wave (queue, status, stop reason, processed and attempted rows, pages rendered, fetch failures, probe candidates and probe failures, `failingShare`, boards found, `hostedProfileSkipped`, `settledGuessSkipped`, `derivedPathVerified` and `derivedPathDropped` — the guard rules that keep platform-profile pages, already-settled guessed paths and unverified derived paths out of the lane — and elapsed milliseconds). The browser lane records the same counters in the GameDevMap artifact's `browserRecovery`, together with a bounded `derivedPathSettled` key list and `derivedPathDropReasons`, so a later run skips a derived path the verification fetch already dropped. Like the audit metadata around it, it is an additive diagnostic and never a registry field.
- **Directory audit metadata** may appear as top-level `directoryAuditSummaries` and `summary.directoryAudits` when enabled Gameprog, Gamesmap, sheet-directory, or web-search audits run or reuse a fresh artifact in the current process. Gameprog, Gamesmap, sheet-directory, and the combined seed-careers/web-search audit run by default when their stages are enabled. `activeAuditEnabled` is no longer a supported source-discovery input; enabled Gameprog, Gamesmap, sheet-directory, and web-search stages use audit-artifact rows. HTTP recovery lanes also run by default for Gameprog, Gamesmap, sheet-directory, and web-search unless the owning `activeAuditRecoveryEnabled=false` setting is set. `activeAuditRecoveryUrlLimit` defaults to `6` for these adapters, invalid or non-positive values fall back to `6`, and resolved values are included in audit signatures so budget changes rebuild artifacts. These additive diagnostics include cache hit, completion, audit duration, candidate/failure counts, timing totals, artifact size, top failure buckets, adapter-owned boundary counts, HTTP recovery counts (`recoveryFetchAttempts`, `recoveryPagesFetched`, `recoveredProviderCandidates`, `recoveredStaticCandidates`, `recoveryFailures`) when an adapter recovery lane runs, web-search-only link/query sample diagnostics, and web-search browser-recovery counts. Recovery misses also appear in the adapter's own `failures` rows with `stage: "recovery_fetch"`, the probed `url`, the fetch `error`, and `recoveryUrlSource` / `recoveryUrlPath` provenance, so `failureCounts` / `failureErrorCounts` and the discovery report can explain them; the audit ledger bounds the sample rows to the adapter's `sample_limit` while counting every miss. `recoveryFailures` remains the count of those rows, and `recoveryFailures` equal to the adapter's `failures` count is expected when the only misses are recovery probes. A failure whose page the browser stage later re-read successfully is kept but flagged `resolvedByBrowser: true`; the artifact also records `resolvedByBrowserUrls` (every rescued URL, not just the sampled rows), `summary.failuresResolvedByBrowser`, and `browserRecovery.resolvedFetchCount`. Only `browser_recovery_fetch_failed` candidates count as rescued — a `js_shell` candidate came from a page that answered, so its browser success is not a rescue. `/ops/task-failure-attempts` buckets these rows as `browser_resolved` expected negatives rather than actionable errors. They are not candidate registry fields and must not be copied into active, pending, or rejected source rows.
- **Report summary** must retain: counts, stage maps (`generatedCountByStage`, `survivedDedupeCountByStage`, `probedCountByStage`, `queuedCountByStage`), `lossAccounting`, `adapterCounts`, `methodCounts`, and `failuresResolvedByBrowser` — the run's total of every published audit summary's rescue count, so `failedProbeCount` and the rescued split read side by side without opening an adapter artifact. It is a plain total: a run whose audits recorded no rescues reports `0`, and the per-adapter numbers stay in `summary.directoryAudits` / `summary.gamedevmapAudit`.
- **Pattern probe time slice and backlog:** `patternProviderProbeThreshold` defaults to the measured `14` (all pattern rows in the 2026-12-23 dump scored 14), `patternProbeTimeBudgetSeconds` defaults to `60` (measured 287 ms/probe), and `patternProbeBudgetPerRun` defaults to `0` (no fixed count cap; legacy `250` migrates to `0`). Rows are rotated never-attempted-first from `source-discovery-pattern-probe-state.json`; rows the slice leaves over stay queued for the next run. `summary.patternProbeBacklog` publishes `waiting` (rows with no attempt record yet), `doneThisRun`, `estimatedRunsToClear`, `oldestWaitingAt`, `oldestAgeSeconds`, `oldestDeferredAt`, `oldestDeferredAgeSeconds`, `deferredByTimeSlice`, `timeBudgetSeconds`, `timeSliceElapsedMs` and `timeSliceExhausted`. `oldestDeferredAt` is the oldest rotation stamp (last attempt, else first seen) among rows the slice left over.
- **Stale pending re-probe:** every discovery run re-probes pending rows whose stored probe evidence is older than 24 hours inside `pendingReprobeTimeBudgetSeconds` (default `30`, measured 287 ms/probe, about 104 probes/run), oldest evidence first. `pendingReprobePerRun` defaults to `0` (no fixed count cap; legacy `40` migrates to `0`); an explicit count is honored only when set. The fresh result is written back onto the row with `probeEvidenceSource: "pending_reprobe"` and `reprobeEvidenceAt`; that stamp is what lets a stored conflict-demote reason only lose a tie instead of vetoing the row for good. A row whose last probe ended in a block (`403`, `429`, `451`) or a transport error less than 24 hours ago is not retried; repeated failures settle after backoff. `summary.pendingReprobe` publishes the run's counters: `reprobed`, `approved` (read back from the published registry state), `keptPending`, `skippedSettled`, `waiting`, `queuedForNextRun`, `doneThisRun`, `estimatedRunsToClear`, `oldestWaitingAt`, `oldestAgeSeconds`, `deferredByTimeSlice`, `timeBudgetSeconds`, `timeSliceElapsedMs` and `timeSliceExhausted`. It is an additive diagnostic and never a registry field. The wave's per-request timeout is capped at half the slice budget so one 40-row wave's batch deadline fits the 30 s slice.
- **Discovery leftover section:** `summary.leftover` aggregates both queues with `remainingCount`, `clearedThisRun`, `estimatedRunsToClear`, `oldestAgeSeconds` and `byQueue` (`patternProbe` and `pendingReprobe`, each with the same counters plus `oldestWaitingAt`). For `patternProbe`, `remainingCount` is the larger of the slice's deferred row count and never-attempted waiting count (also when every row already has an older attempt record) and `oldestWaitingAt` is the oldest deferred row's rotation stamp; `estimatedRunsToClear` is `ceil(remainingCount / clearedThisRun)`. `summary.patternProbeEstimatedRunsToClear` and `summary.patternProbeBacklog.estimatedRunsToClear` use that same remaining count, so they do not report zero while deferred rows remain. Report-only; no screen or Operations row uses it.
- **Runtime lifecycle metadata:** discovery/fetch runtime may include `runtime.lifecycle.owner`, `runtime.lifecycle.ownerPid`, and `runtime.lifecycle.heartbeatAt`. These fields are additive and used by the bridge to project or reattach Current Runs without mutating terminal report truth.
- **Candidates file semantics:** `data/source-discovery-candidates.json` is the persisted discovery review queue. It may contain both queued candidates and deferred review rows; consumers must use `deferred` / `deferReason` instead of assuming every row is queue-ready.
- **M5 review snapshot:** `data/m5-strategic-backlog.json` is a derived review artifact built from discovery output. It is additive and must not replace `data/source-discovery-candidates.json` as the canonical discovery ledger.
- **Additive candidate metadata** may include lifecycle and ranking fields such as `candidateState`, `rankScore`, `rankReasons`, `promotionLane`, `approvedAt`, `approvedBy`, `liveAt`, `quarantinedAt`, `quarantineReason`, `deferCount`, `firstDeferredAt`, and `lastDeferredAt`.
- **Discovery review metadata** is derived observability only. Candidate rows may include additive review fields such as `sourceIdentity`, `duplicateOfActiveSource`, `duplicateOfPendingSource`, `providerDetected`, `providerFamily`, `lastProbeStatus`, `lastProbeError`, `browserFallbackRecommended`, and `promotionRecommendation`. Reports may include top-level `candidateReview` with recommendation counts and compact ranked candidate lanes. These fields help Admin review candidates and must not trigger automatic promote, hide, reject, tombstone, provider migration, or source deletion behavior by themselves.
- **Provider migration advisory metadata** is also derived observability only. Candidate rows may include additive advisory fields such as `currentAdapter`, `currentUrl`, `detectedProviderFamily`, `detectedProviderUrl`, `detectedProviderId`, `existingProviderSourceId`, `existingProviderSourceState`, `staticSourceState`, `migrationConfidence`, `migrationReasons`, and `recommendedAction`. `candidateReview.providerMigration` may group compact read-only lanes for provider migration candidates, already-covered static sources, add-provider-source candidates, unsupported providers, needs-probe rows, and keep-static / insufficient-evidence rows. The source-policy soak report may compute fallback staging diagnostics from current discovery candidates when the discovery report lacks `candidateReview.providerMigration`; fields such as `stagingDiagnosticsSource`, `computedStageableProviderCandidateCount`, `computedWouldStageProviderCandidateCount`, and `computedStagingBlockerCounts` are read-only "would stage" evidence and do not mean registry rows were written. These fields must not add, promote, hide, reject, tombstone, delete, sync, or migrate source rows.
- **Automatic provider candidate staging** may create provider-backed discovery candidates from strong static/generic provider evidence without Admin action. While a row is only in the discovery candidate stream it uses `candidateState="staged_provider_candidate"` plus advisory fields such as `createdFromAdvisory`, `migrationSourceIdentity`, `migrationReasons`, and `migrationConfidence`; it must not claim `registryState="pending"` until written to `data/source-registry-pending.json`. Pending provider rows use `pendingReason="provider_migration_candidate"` and remain subject to the existing probe and discovery auto-approval policy. Static source rows remain unchanged by staging.
- **Provider coverage validation** is provider-fetch-only evidence. A staged provider row is considered `validated_provider` after its own provider adapter fetch succeeds with `keptCount > 0`; static `jobsFound`, static fetch output, Scrapy/static, community, social, and generic rows must not validate provider coverage. Validation proves only that the provider source is real and usable. It must not delete, hide, reject, tombstone, skip, replace, or mark the original static source redundant.
- **Hidden pending rows** remain recoverable pending rows. `candidateState="hidden"` / `hiddenFromDefault=true` means default review views may omit them; explicit review views may request them.
- **Candidates** and **failures** objects must retain the fields asserted in `test_discovery_report_snapshot_contract`.
- Any contract change requires: updated snapshot fixture (`tests/fixtures/source_discovery_report_snapshot.json`), doc update, and a focused PR.

---

## 9. Admin task progress contract

### Admin task lifecycle ledger

`data/admin-task-lifecycle.json` is the canonical Admin task lifecycle ledger for fetch, discovery, sync, and jobs pipeline runs.

Ledger payload shape:

- `schemaVersion`: integer ledger schema version.
- `updatedAt`: ISO timestamp for the last ledger write.
- `rows`: array of task lifecycle rows.

Each lifecycle row keeps:

- `schemaVersion`, `runId`, `taskType`, `parentRunId`, `parentTaskType`
- `status`: one of `queued`, `running`, `succeeded`, `failed`, `canceled`, `orphaned`
- `stage`, `startedAt`, `heartbeatAt`, `finishedAt`, `terminalReason`
- `ownerKind`, `ownerPid`
- `progress`, `summary`

Lifecycle invariants:

- `queued` and `running` rows must have empty `finishedAt`.
- `succeeded`, `failed`, `canceled`, and `orphaned` rows must have non-empty `finishedAt`.
- Reports may enrich `progress` and `summary`, but `admin-task-lifecycle.json` owns active-vs-terminal state. Lifecycle writes compact retained rows so historical hot payload collections do not remain in the ledger; read-only lifecycle access does not rewrite existing files.
- Reaper cleanup compacts terminal history on every tick without an operator command. Terminal orphan rows (`status: "orphaned"` or `terminalReason: "owner_inactive_without_terminal_report"`) are kept for 24 hours as crash evidence, with inactive progress, then pruned. Terminal rows are capped at 240, and SQLite `task_runs` deletes terminal rows that are no longer in the retained ledger (event-only placeholders stay for their task events).
- `admin-task-state.json` and `admin-run-history.json` are legacy artifacts and must not be treated as lifecycle authority. Remaining maintenance tooling may still touch them: startup cleanup, reset, runtime backup, the fetcher-metrics CLI and update-manager recovery. The legacy history manager and lifecycle importer were removed, so no runtime task path reads or writes them as lifecycle authority.
- Production bridge startup must not import lifecycle rows from legacy history/state files. The legacy lifecycle importer was removed; rows that exist only in those legacy files are not imported into the lifecycle ledger.
- Terminal report evidence with `finishedAt` wins over stale active progress, task-state heartbeat, or copied live metadata during lifecycle projection.
- Live task projection must not use `admin-task-state.json` as liveness authority or progress evidence. Lifecycle rows decide active/terminal state; report/task evidence files supply display progress. As of 2026-08-24 the bridge no longer reads `admin-task-state.json` at runtime at all (stale-report classification and live-evidence checks use lifecycle/report signals only); cleanup and reset tooling may still touch it as a legacy artifact, but no lifecycle path imports rows from it.
- Fetch, discovery, sync, and pipeline lifecycle state is written to `admin-task-lifecycle.json`; `admin-run-history.json` is not updated by normal task launch/completion flows.

Fetcher and discovery reports may include a shared `taskProgress` object for the admin loading bars. This is the preferred progress contract for the frontend.

Discovery `taskProgress.counts` may include additive subtask diagnostics while a stage is running. GameDevMap active-audit discovery reports use `subtaskKey="gamedevmap_active_audit"` plus `activeAudit*` counters such as completed/total URLs, batch, phase, homepage fetch, recovery fetch, recovery analysis, candidate, and failure counts. These fields are display-only progress diagnostics and must not drive registry, candidate, dedupe, or source-health decisions.

Sync `taskProgress.counts` may include additive sharded-push diagnostics while `phaseKey="remote_write"`: `shardCount`, `changedShardCount`, `completedShardCount`, `verifiedShardCount`, `currentShardIndex`, `currentShardLabel`, `shardsPushedBytes`, `totalShardBytes`, `manifestCommitted`, and `gcDeletedCount`. These fields are display-only heartbeat/progress diagnostics; the source-sync manifest, shard payloads, and final sync result metrics remain the authority for committed remote state.

### Stable fields

| Field | Type | Description |
|---|---|---|
| `active` | `boolean` | True while the task should render as in progress. |
| `phaseKey` | `string` | Stable machine-readable phase token such as `executing_sources`, `finalizing_sources`, or `probing_candidates`. |
| `phaseLabel` | `string` | Human-readable phase label shown in the admin UI. |
| `mode` | `string` | Either `indeterminate` or `determinate`. |
| `ratio` | `number` | `0..1` progress ratio when `mode` is `determinate`; ignored otherwise. |
| `counts` | `object` | Display-only task metrics used to enrich the label, not to redefine primary progress semantics. |
| `countsUpdatedAt` | `string` | ISO timestamp of the last time the shown `counts` values actually moved. `updatedAt` is rewritten on the report cadence and proves only that the writer ran; this field stays put while counters freeze, so the admin quiet cue and `compute_pipeline_child_quiet_info` can report "still working - counts unchanged" for a hung-but-writing worker instead of a fresh heartbeat. |

Fetch `taskProgress.counts.runningSourceNames` is the only count value that may remain an array. It is a bounded `string[]` of current source names for Admin/JOBS active fetch rendering; all other count fields stay scalar compatibility values. Running aggregate sources may also expose scalar aggregate-tail fields such as `etaBasis`, `activeAggregateSourceName`, `activeAggregateCompleted`, `activeAggregateTotal`, `activeAggregateRunning`, `activeAggregateQueued`, `activeAggregateError`, `activeAggregateRatePerMinute`, and `activeAggregateEstimatedRemainingMs`; when `etaBasis` is `aggregate`, `estimatedRemainingMs` is based on aggregate progress rather than top-level source count.

### Frontend contract

- Controllers consume `taskProgress` and pass raw report state plus optional log-derived phase hints into the domain layer.
- The domain layer is responsible for mapping `taskProgress` into the rendered progress view.
- The shared progress renderer only renders the derived view model; it must not infer phases or ratios from raw report counters.
- Raw report counters remain useful for details, but the primary loading-bar state comes from `taskProgress`.
- `/ops/task-live/<taskType>` is the detailed Admin Ops live task contract for fetch, discovery, and sync. Its `recentEvents` rows are normalized by `src/shared/live_task.py` and include `schemaVersion`, `event`, `timestamp`, `level`, `taskType`, `runId`, `workItemId`, `phaseKey`, and `message`.
- The live task `event` token is additive and stable for diagnostics. It uses an explicit row `event` when present, then `phaseKey`, then `live_task_event`; existing consumers should continue to rely on the compatibility fields they already read.
- Do not introduce task-specific parallel live event formats for fetch, discovery, or sync. Extend `taskProgress`, `workItems`, and `recentEvents` through the shared normalizers.

### Lifecycle identity contract

- `runId` is the only lifecycle identity for long-running admin tasks.
- Fetch evidence surfaces:
  - `data/jobs-fetch-report.json`
  - `data/jobs-fetch-tasks.json`
- Discovery evidence surfaces:
  - `data/source-discovery-report.json`
- `data/admin-run-history.json` is a legacy history artifact keyed by `runId`. It is not read or written by normal lifecycle projection or task flows.
- `data/jobs-fetch-tasks.json` now carries top-level `runId`, `startedAt`, `finishedAt`, and `heartbeatAt`.
- Completed-fetch heartbeat ordering is owned by the fetch runtime contract: when a matching terminal `jobs-fetch-tasks.json` exists, `/ops/task-live/fetch` uses its final `heartbeatAt` even when report finalization writes a later `finishedAt` or `runtime.lifecycle.heartbeatAt`. The later report timestamp remains visible through `finishedAt`; see `docs/fetcher-runtime-contracts.md` for the matching rule.
- Fetch report runtime may include `runtime.lifecycle.owner`, `runtime.lifecycle.ownerPid`, and `runtime.lifecycle.heartbeatAt`.
- When a pipeline child wait observes a registered process exit before a terminal report, the lifecycle summary persists the observation as `summary.processReturnCode` and, for a signal termination, `summary.processSignal`. Absent fields mean no process exit was observed; they are not synthesized from a heartbeat-lease closeout.
- Any new task-lifecycle artifact must preserve `runId` end to end instead of relying on timestamps.
- User abort intent for `fetch`, `discovery`, and `pipeline` is stored in the lifecycle row before termination. While abort is in progress the row remains active with `status: "running"`, `stage: "aborting"` or `stage: "abort_pending_sync"`, `summary.abortRequestedAt`, `summary.abortReason`, and `taskProgress.phaseKey: "aborting"`.
- Terminal user-aborted rows use `status: "canceled"` / route `status: "canceled"`, `terminalReason: "user_abort_requested"`, inactive task progress, and canceled report evidence. Once a lifecycle row is terminal, normal success/failure/cancel/orphan writers must not change its status, timestamps, summary, or progress; `repair_terminal_run` is the explicit operator override, requires an existing terminal row and a `repairReason`, and records that reason on the row. `start_run` is idempotent for an existing active run (it returns that row unchanged) and rejects terminal reuse with `ValueError` unless `restart=True` is passed; an explicit restart replaces the terminal row with a fresh active attempt, clearing `finishedAt` and `terminalReason`.
- Bridge startup and a periodic reaper tick reap stale active lifecycle rows through a heartbeat/owner lease: `ownerKind` `pipeline`/`bridge_thread` cannot survive a restart (the startup pass reaps them; a periodic tick judges them by pid and heartbeat because they are live in the running process), a dead `ownerPid` is orphaned, and any active row whose `heartbeatAt` (or `startedAt` when absent) is older than one hour is orphaned even when its PID is alive (a `sync` row instead uses a 15-minute stall cap because its heartbeat is progress-gated: it beats only while the sync worker reports progress, so a wedged pull or push stops beating and is reaped; a `discovery` row uses a 30-minute cap for the same reason — the bridge watcher beats only when `taskProgress.counts` advances (the progress contract: counters and stage keys, never timestamps that are rewritten on a cadence), and when the cap trips the watcher aborts the still-live owner through the process registry; the row is failed with `terminalReason: "stalled"` only once that owner is gone, otherwise it stays non-terminal with `stage: "stalled"` and its heartbeat pinned to the last progress time so `trigger_discovery_task` refuses a duplicate start and the reaper's lease can orphan it (the reaper terminates a still-live discovery owner before writing the orphaned row and records `summary.ownerAbort` too) — either way the failed run leaves no second writer for the report and registry files, and the row and repaired report carry `summary.ownerAbort` with the abort outcome), and a row with no heartbeat, no start time, and no PID has no lease evidence and is orphaned too. A stale child is not evidence about its parent, so the reaper has no general child→parent closeout; the parent's own heartbeat lease closes it. The exception is a parent with no owner metadata: a stale child closes it (`child_owner_stale`), and that closeout stops at the parent and does not cascade to its other children, while a parent stale on its own evidence still closes them (`parent_owner_stale`). Reaped rows get `terminalReason: "owner_inactive_without_terminal_report"`, `summary.error`, and `summary.orphanReason` (`owner_kind_restart`, `owner_pid_dead`, `heartbeat_lease_expired`, `parent_owner_stale`, or `child_owner_stale`); the reaper re-derives the compaction hold so it is released when the last active row is gone. Bridge and periodic-reaper callers terminalize those rows through the lifecycle service transitions (`orphan_run`/`cancel_run`), which write under the lifecycle lock, so a tick never rewrites the ledger from its own snapshot over a live task transition.
- Abort repair may overwrite finished fetch/discovery evidence only after abort intent is authoritative. If matching non-canceled terminal evidence existed before abort intent was recorded, normal terminal finalization owns that child/run; for pipeline aborts the parent may still become `canceled` while the already-terminal child remains in its original terminal state.

### Jobs pipeline schedule contract

`data/jobs-pipeline-schedule-config.json` is a bridge-owned runtime settings file for the recurring full Jobs pipeline schedule. It is not a lifecycle artifact and does not create a separate task type.

Persisted shape:

- `schemaVersion`: `1`.
- `enabled`: boolean, default `false`.
- `intervalHours`: whole number from `1` through `168`, default `24`.

`GET /tasks/jobs-pipeline-schedule` returns `{ok, savedConfig, status}`. `POST /tasks/jobs-pipeline-schedule` accepts `{enabled, intervalHours}`, persists the normalized config, rejects invalid intervals with `400`, and immediately re-evaluates due state. `status` includes `enabled`, `pending`, `due`, `nextRunAt`, `lastPipelineFinishedAt`, `lastTriggerRunId`, and `lastTriggerError`. `/ops/health.schedule.pipeline` mirrors the same status plus `intervalHours` and a display note. Existing `/ops/health.schedule.fetcher` and `/ops/health.schedule.discovery` fields remain present.

Scheduled pipeline launches reuse the normal pipeline lifecycle with `taskType: "pipeline"` and a generated pipeline `runId`; there is no schedule-specific lifecycle row. Missed intervals collapse into one pending scheduled run, and disabling the schedule clears pending work without canceling an already active pipeline.

### Lifecycle cleanup

- For a clean post-migration debug baseline, use:
  - `python scripts/reset_admin_task_lifecycle.py --data-dir data`
- This command resets only current lifecycle/debug artifacts and keeps `admin-run-history.json` in the current runId-only shape.

---

## 10. Fetch report diagnostics

Fetch-report diagnostic fields are owned by
[`fetch-report-diagnostics.md`](fetch-report-diagnostics.md): `appVersion`,
`summary.needsReviewBreakdown`, raw-kept versus final output, success counters,
`loss.canonicalDropReasons`, quality-gate counters, size guardrails, provider
coverage/overlap blocks, browser fallback and death forensics, source-policy and
dedup review state, registry hygiene, and repair-candidate review.

Read that doc when changing the fetch report or a diagnostic consumer. Canonical
job rows and runtime contracts stay in this document.

### Fetch leftover and truncation accounting

Every fetch report source row carries `pagesFetched`, `totalReported`, `collected`,
`collectedCount`, `paginationTruncated`, `paginationPagesNotFetched`,
`paginationRemainingCount`, `detailCandidatesCapped`, `detailTailRemaining`,
`detailTailClearedThisRun`, `detailTailSince`, `externalDetailLinksCapped`,
`detailPagesDeferredByTimeSlice` and a per-source `leftover` block (`remainingCount`,
`clearedThisRun`, `estimatedRunsToClear`, `oldestAgeSeconds`, `oldestWaitingAt`,
`detailTailRemaining`, `detailTailClearedThisRun`, `providerRemainingCount`,
`paginationPagesNotFetched`, `detailCandidatesCapped`, `externalDetailLinksCapped`).
Provider board detail rows carry `pagesFetched`, `totalReported`, `collectedCount`,
`paginationTruncated`, `paginationPagesNotFetched` and `paginationRemainingCount`;
the source row aggregates them and the static detail stats. Top-level
`report.leftover` sums all source leftovers (`remainingCount`, `clearedThisRun`,
`estimatedRunsToClear`, `oldestAgeSeconds`, `sourcesWithRemainingCount`,
`detailTailRemaining`, `providerRemainingCount`, `paginationPagesNotFetched`,
`detailCandidatesCapped`, `externalDetailLinksCapped`). Static count-cut detail links
(`detail_candidates_capped`) are collected across all listing pages of a source
into `lastDetailTail` with one oldest `lastDetailTailSince` (read from the state
row keyed by the source's detail metrics key). Later runs promote that pending
tail ahead of newly discovered detail links, hold pending tail URLs before new
links, and count the tail links processed as `detailTailClearedThisRun`. SmartRecruiters,
Workday, Dayforce, Phenom, Djinni, GameJobs, 8bitplay, GrackleHQ and Epic Games
paginate to their natural end (reported total, short page, no new rows, or no next
link), not a fixed page cap. Report-only: no UI screen or Operations row uses these
fields. When a source has no queued tail or known provider posting remainder, its `leftover.remainingCount` falls back to `paginationPagesNotFetched` so a failed or truncated page walk is never reported as zero leftover. Community partial walks (GameJobs, 8bitplay, GrackleHQ, Djinni) mark `paginationTruncated` and one unfetched page when a later page fails after earlier rows were kept; Dayforce stalled-offset cuts and the Workday no-total 5,000-posting safety ceiling count one unfetched page. The static external-host detail fanout guard (8 external links when a listing has more than 2 external hosts) and the plugin nested artifact guard (12 nested detail links per provisional row) remain bounded traversal guards, not page caps; pruned links are counted in `externalDetailLinksCapped` and `detailCandidatesCapped`.

---

## 11. Social experiment report contract

The fetch report may include a top-level `socialSummary` block for the M6 social/community pilot.

### Purpose

This block is additive and exists so the jobs fetch report, bridge ops health, and manual review artifact can describe the same measured experiment.

### Definitions

- `official-board origin` means first-party company boards and structured ATS/company-page ingestion only.
- `not official-board origin` means community sheets, aggregators, repost feeds, and social sources.
- `uniqueKeptCount` is measured post-dedup on final canonical output rows.
- `officialBoardOverlapCount` means a canonical job appears in both social and official-board origin paths.

### Fetch report shape

| Field | Type | Description |
|---|---|---|
| `pilotWindowStartAt` | `string` | Start of the measured pilot window. |
| `pilotWindowEndAt` | `string` | End of the measured pilot window. |
| `scheduledRunCount` | `number` | Number of scheduled fetch runs included in the pilot window. |
| `keptCount` | `number` | Total social rows kept in the run window. |
| `uniqueKeptCount` | `number` | Kept social jobs whose final canonical row is unique to social after dedup. |
| `officialBoardOverlapCount` | `number` | Kept social jobs that also appear in official-board ingestion paths. |
| `duplicateCount` | `number` | Kept social rows removed as duplicates. |
| `duplicateRate` | `number` | `duplicateCount / keptCount` for the run window. |
| `lowConfidenceDropped` | `number` | Social rows dropped because confidence was below threshold. |
| `sampleSize` | `number` | Reviewed social sample size, or `0` when no review data exists. |
| `reviewedCount` | `number` | Rows in the review artifact that have a true/false positive judgment. |
| `falsePositiveCount` | `number` | Reviewed rows marked as false positive. |
| `falsePositiveRate` | `number` | `falsePositiveCount / reviewedCount` for the reviewed sample. |
| `reviewArtifactPath` | `string` | Path to `data/social-experiment-review.json` or the run-local equivalent. |
| `channels` | `object` | Per-channel summaries for `reddit` and `mastodon`. |

### Review artifact

- The pipeline writes a deterministic candidate sample to `data/social-experiment-review.json`.
- The sample is stable-sorted by canonical job id or dedup key, then truncated to the first 50 eligible social-kept rows.
- Human review fills in `reviewDecision` and `reviewNotes` for the candidate rows.
- If no review data exists yet, the report should emit `sampleSize = 0`, `reviewedCount = 0`, `falsePositiveCount = 0`, and `falsePositiveRate = 0`.

### Bridge visibility

The bridge ops health payload mirrors a compact `kpis.socialExperiment` view from the fetch report so operators can review the experiment without reading the raw report file.

---

## 12. Fetch regression reconciliation contract

The fetch report may include a top-level `healthSummary` reconciliation pair for the parser-regression lane.

### Fields

| Field | Type | Description |
|---|---|---|
| `siteChangedDiagnosedCount` | `number` | Number of top-level source rows diagnosed as `site_changed`. |
| `parserRegressionQueueCount` | `number` | Number of rows written to `jobs-parser-regression-queue.json`. |

### Queue artifact

- The canonical parser-regression artifact path is exposed at `outputs.parserRegressionQueue`.
- `listingChanged` remains the source/report field; the queue artifact projects it as `listingFingerprintChanged` for review readability.
- For normalized fetch-report rows, static sources diagnosed as `site_changed` preserve `listingUrl`, `pages`, and `sourceId` so the regression lane can recover `oldUrl` even when detail payloads are empty.
- For normalized fetch-report rows, aggregate provider sources diagnosed as `site_changed` preserve `providerUrl` so `greenhouse_boards` and `workable_sources` can still enter the regression lane when no listing URL surface exists.
- Admission to the lane is diagnosis-driven from the top-level source row. URL/status/fingerprint fields are enrichment and ordering data only.
