# Fetch Report Diagnostics

> - **Status:** Active
> - **Use this when:** changing fetch-report diagnostic fields, zero-kept or needs-review breakdowns, source loss reasons, quality-gate counters, or report size guardrails
> - **Canonical for:** fetch-report diagnostic breakdowns, coverage and review artifacts, and their field semantics
> - **Not canonical for:** canonical job row shape, Desktop Local Data, and runtime configuration (see `DATA_CONTRACT.md`); bridge routes are in `admin-bridge-api.md`
> - **Then inspect:** `src/jobs/common/contracts_fetch_report.py`, `src/jobs/reporting_board_results.py`, `src/jobs/reporting_breakdowns.py`, `src/jobs/reporting_summary.py`, `src/jobs/finalize_reports.py`, `scripts/jobs_artifact_quality_gate.py`, `tests/fixtures/jobs_fetch_report_snapshot.json`, and `DATA_CONTRACT.md`
> - **Last updated:** 2026-12-12 (added per-board result and health fields)

This document owns the fetch-report diagnostic breakdown and review fields, split out of [`DATA_CONTRACT.md`](DATA_CONTRACT.md) so the canonical data-contract page stays routable. Canonical job rows and runtime contracts stay in `DATA_CONTRACT.md`; route wiring stays in [`admin-bridge-api.md`](admin-bridge-api.md).

## Diagnostic breakdown contract

`appVersion` is the build identity of the app that wrote the report (`src/app_version.py`, honoring `BALUFFO_APP_VERSION_OVERRIDE`). It is a bounded string (64 chars) written by every fetch-report writer, so an artifact — and a ledger entry derived from it — can be tied to a build. Re-normalizing an existing report preserves its recorded value instead of restamping it; artifacts written before this field read as an empty string.

`summary.needsReviewBreakdown` is the shaped zero-kept static diagnostic view. It does not promise to equal every raw `needs_review` marker in `sources`. Rows excluded before evaluation (`status: "excluded"`, including `only_sources_filter` and `disabled_by_default:*`) are never counted as zero-kept findings: an excluded row was not fetched.

**Raw kept versus final output.** `summary.rawKeptCount` (additive alias `summary.sourceKeptCount`) counts rows kept from this run's sources; per-source `keptCount` is that same pre-dedup measure for one source. `summary.canonicalKept` is the pre-dedup canonical pool and can exceed source-kept rows by `summary.seededCanonicalCount`, which records carried/seeded rows from existing output. Terminal `summary.outputCount`, `summary.finalOutput`, and `summary.uniqueOutputCount` count deduplicated published rows; during an active task `summary.outputBasis` is `raw_kept`, `summary.rawKeptCount` excludes the `summary.seededCanonicalCount` carried rows, and the active payload publishes no `finalOutput` alias (active shapers strip any legacy final alias from both summary and counts) — the deduplicated answer exists only at terminal closeout. `summary.dedupMerged`/`mergedCount` records rows removed by dedup, and `summary.outputBasis` names which measure a payload is carrying (`raw_kept` during an active task, `deduplicated` in a terminal report). These values intentionally differ — for example 1,056 raw kept rows can produce 658 final jobs, and a seeded run can show 23 source-kept + 87 seeded rows -> 87 final jobs — and must not be presented as the same "output" count. Admin labels them `raw kept N (pre-dedup)` and `final output M (deduped)`, adding the seeded split when present. Readers resolve final output as the first positive `finalOutputCount`, `finalOutput`, or `uniqueOutputCount`, and only then a terminal `outputCount` from a payload that does not declare `outputBasis: raw_kept`; a raw-basis payload with no final alias stays raw and publishes no final output (a legacy `outputCount` 12 beside `finalOutputCount` 9 publishes 9).

`summary.okCleanSources` and `summary.okWithWarningSources` are additive counters over source-report rows whose `status` remains `ok`. They distinguish clean successful sources from successful sources carrying warning/error diagnostic text without changing source status semantics.

Source rows may include `loss.canonicalDropReasons` for rows rejected before canonical output. The stable reasons include structural drops (`missing_title`, `missing_company`, `missing_job_link`, `invalid_url`, `invalid_payload`) and sanitizer drops (`non_job_static_page`, `google_sheets_category_row`, `sector_gate_filtered`). The `sector_gate_filtered` reason is additive when the `BALUFFO_STRICT_GAME_ONLY=1` environment variable is set; it records rows dropped by the opt-in sector-gate output filter. All drop-reason diagnostics are additive report visibility only and do not add fields to canonical/private or supported light JSON rows.

**Extraction failure is not a drop reason.** A row whose title or company could not be recovered is a
*repair* case, not a removal case. Baluffo is a job-finding app, so a likely-live job must not
disappear because the parser picked the wrong column or a repair step came up empty. Drop only on
proven grounds — dead, removed, unavailable, no-openings, invalid payload, or structurally
unusable. When a likely-live row still carries a source-category title or an unidentifiable company
after correct parsing and reasonable repair, it **fails a quality gate** rather than shipping with
a placeholder. The gate reports source, company, location, job link, detected host, parsed-column
evidence, and resolved link so the row is actionable.

Two corollaries that are easy to get backwards:

- **A short title is not a category leak.** Real roles like `Animator` exist and must survive;
  they fail only on source evidence that the title is actually a category label such as `Art` or
  `Animation`. Never ban by length.
- **`Unknown company` is unacceptable when evidence exists** — a resolved redirect target, a
  provider URL, a sibling posting row, or trusted page metadata. It is also unacceptable to *guess*
  from weak evidence: generic hosts, bare careers landing pages, and ambiguous marketing pages need
  structured provider/path evidence. Unknown beats wrong.

The quality-gate counters (`exactCategoryTitleLeaks`, `staticContainerTitleLeaks`) are produced by
`scripts/jobs_artifact_quality_gate.py`. A category-like title must not mask a specific detail-page
title either: a static listing titled `Art` whose detail page says `Rockstar` ships `Rockstar`.

Google Sheets source detail stats may also include additive title-hydration diagnostics: `title_hydration_candidates`, `title_hydration_feed_fetches`, `title_hydration_cache_hits`, `title_hydration_repaired`, `title_hydration_missed`, `title_hydration_errors`, and `title_hydration_ms`. Redirect diagnostics may include `redirect_transport_failures`, `redirect_short_circuits`, and `redirect_unreachable_hosts`; a short circuit preserves the original redirect URL after repeated transport-only failures on the same host. These describe fetch/repair attempts and do not add canonical job output fields.

`summary.sizeGuardrails` is an additive output-size diagnostic. Unified JSON files are compact serialized; report/debug JSON remains pretty-printed. Readers must tolerate missing retired CSV size/output fields.

| Field | Type | Description |
|---|---|---|
| `json.bytes` | `number` | Current `jobs-unified.json` byte size. |
| `json.limitBytes` | `number` | Full JSON warning limit, currently `80_000_000`. |
| `json.exceeded` | `boolean` | True when the full JSON byte size is over its limit. |
| `lightJson.bytes` | `number` | Current `jobs-unified-light.json` byte size. |
| `lightJson.limitBytes` | `number` | Light JSON warning limit, currently `60_000_000`. |
| `lightJson.exceeded` | `boolean` | True when the light JSON byte size is over its limit. |
`summary.sizeGuardrailExceeded` remains the aggregate compatibility flag and is true when any `summary.sizeGuardrails.*.exceeded` value is true.

`summary.coverageScope` and `runtime.coverageScope` are additive fetch-report metadata. The first-run bootstrap route writes `"bootstrap_sheets"` to both fields for sheet-limited output; normal full fetch/pipeline reports should omit the field or replace it with their own full-coverage scope. Bootstrap-scoped reports must not be used as full-fetch output-drop or reliability baselines.

`failureBucket` classifies why a source collected nothing. `details_broken` is the listing-live / details-dead split, distinct from `js_required`: a board can serve 200 with real server-rendered roles while every individual detail URL fails. It is stamped only when the evidence supports that reading, so readers must not infer it from a stale or absent counter.

`failureClass` is the retry-oriented companion to `failureBucket` and is additive on every source row. It answers one question — can re-running the same URL plausibly change the outcome? — with a small stable vocabulary: `dead_board` (404/410), `site_changed`, `redirect_loop`, `invalid_url`, `ats_misregistered`, `blocked` (401/403 or a challenge page), `rate_limited` (429), `server_error` (5xx), `timeout`, `network`, `no_jobs`, `unknown`. The first five are deterministic: Retry skips them. Everything else, including an absent or unrecognised class, is retried, because dropping a recoverable source is the more expensive mistake. A row that succeeded and kept jobs carries `""` even when its `error` text holds a partial per-board failure, and `excluded` rows carry `""` because they were not fetched. Writers stamp it at the end of source result assembly from the per-page `details` entries plus the aggregated `error` text; an explicit HTTP outcome outvotes "nothing found", so a dead URL whose only detail row says `no jobs extracted` is still `dead_board`. Readers seeing a row without the field (a report written before it existed) backfill it from the same fields.

Unexpected adapter exceptions are per-source errors. The loader and canonicalizer boundaries catch every `Exception`, not a fixed tuple of "expected" types: a known operation failure keeps its existing message, and anything else becomes `unexpected <ExceptionType>: <message>` on that source's error row. The type prefix is what distinguishes an adapter bug from a timeout when triaging a run, and it is the reason one board's `KeyError` or `AttributeError` cannot end the whole fetch. `BaseException` (keyboard interrupt, a timeout at the run level) still aborts.

`has_details_broken_signal` fires only when **all** of these hold: details were actually visited (≥1), candidates or listing links ≥3, detail-fetch failures ≥80% of visited, no browser-fallback recommendation, and the source is not empty-confirmed. The `detail_fetch_failed` counter is stamped at the traversal detail-error site (`_record_detail_fetch_error`) and initialized in the entry report; the context builder reads both the `detail_fetch_failed` and `detailFetchFailedCount` spellings.

Two consequences that are easy to get wrong:

- **The listing-level zero-kept classification runs on the source report, not the detail evidence.** Without the explicit projection, a rows-flow shape (rendered cards re-verified against their detail URLs, first detail 500 aborting the source before any counter landed) stamps a detail failure while the source-level bucket stays `js_required`. `_apply_static_detail_evidence_to_report` projects `candidateLinksFound` / `detailPagesVisited` / `detailFetchFailedCount` / `listingJobsFound` onto the source-level report, nonzero-only, and stamps `details_broken` when the signal fires.
- **`listingJobsFound` must be stamped before the per-row verification loop.** An abort on row 1 means the post-return counters never see the live board's remaining cards.
- **Static deadline exits stay attributable.** A static source/detail row stopped by a deadline carries an additive `deadlineKind`: `request_cap` for the per-request hard timeout, `source_budget` for the per-source clock (including pagination extensions), or `batch_deadline` for the whole-page-batch deadline. `error` keeps its existing deadline text (`time_budget_exceeded` for request/page-batch caps, `time budget exceeded (Ns)` for the source budget) for existing consumers; the kind is projected from the detail row onto the source report and preserved by fetch-report normalization.

`details_broken` is in the zero-kept guard's broken-prior-bucket set: a details-broken prior read is not clean-zero evidence. Adapter-stamped classifications (`anti_bot`, `site_changed`, `timeout`, `parse`, `dead_listing`, `empty`, `ok_no_jobs`) keep their own buckets, and a strong classification takes precedence.

Do **not** add `needs_review` to the guard's diagnosis refusal set. The trusted-empty page's own diagnosis is the `needs_review` fall-through, so refusing it breaks every marker promotion. This was measured, not assumed, and the resulting bucket-based hardening is the actual fix.

### Parser drop accounting

Greenhouse, Workday and the JSON-feed providers (Ashby, Lever, Workable, SmartRecruiters, Recruitee, Pinpoint) filter rows before the pipeline sees them, and may carry additive parser accounting on their per-board `details` entries: `rawCount` (rows the API returned), `droppedCount`, and `dropReasons` (nonzero counts keyed by the adapter's own reason). On such a detail row, `fetchedCount` is the raw row count, so `fetchedCount == rawCount`; `keptCount` is what survived parsing.

A provider family rolls those fields up onto its source row, nonzero-only: `rawCount` and `droppedCount` are sums over its boards, and `dropReasons` merges the reason counts. The source row's `fetchedCount` is raised to the summed `rawCount` — never lowered — so it answers the same question a board's detail row answers: how many rows the source returned. A family whose boards were all filtered therefore reads `fetchedCount=25, keptCount=0` with `rawCount=25`/`droppedCount=25`, not `fetchedCount=0` beside a detail entry that says 25. The family's `loss` block keeps describing the loader-to-output flow and deliberately does **not** follow the raised `fetchedCount`: the loader returned no rows, so `loss.rawFetched` stays `0` — the parser's drops happened before it. Raising it would also make `has_all_rows_canonical_dropped` true — claiming canonicalisation dropped rows it never saw, and short-circuiting the zero-kept diagnosis through that guard. The crawl-level `summary.rawFetched`/`summary.canonicalDropped` do follow the raised family count, so they include the parser's filtered rows. The coverage harness still classifies the filtered shape as `filtered_empty`, distinct from `fetched_empty` (asked, no rows) and `not_selected` (never asked). `filtered_empty` is a harness state, not a report field.

### Source health triage

Per-source health counters are canonical-only on every surface (see the alias-collapse
migration recorded in [`DATA_CONTRACT.md` §2.5](DATA_CONTRACT.md#25-version-bump-discipline)): `lastKeptCount`,
`consecutiveZeroKept`, and `consecutiveFailures` are the only stored and emitted
names since Phase 5 (2026-09-10). The legacy spellings (`lastJobsKept`,
`zeroJobStreak`, `failureCount`) are read for legacy input compatibility and
normalized away — readers must not rely on them in persisted state or in bridge
payloads.

Zero extraction is its own outcome. A row that completed a read but kept no postings
is not counted as a fetch failure: the source-state writer records
`lastZeroExtractionAt`, `lastZeroExtractionReason`, and `zeroExtractionCount`, leaves
`consecutiveFailures` at 0, and clears any failure quarantine. The report rows keep
their existing `status`, `error`, and HTTP fields. `summary.zeroExtractionSources`
and `sourceHealth.zeroExtractionSources` count these rows, `zeroExtractionByReason`
splits them by extraction bucket, and `fetchFailedSources` is the failed-source count
minus zero-extraction errors, so the run shows "0 jobs" and "fetch broken" separately.
Request failures (DNS, TLS, timeout, auth, rate limit, 404/410, redirects, 5xx, HTTP
999) keep the existing failure counters and breaker behavior.

### Per-board results

A provider family loader fetches many registry boards. Its `sources` row remains the family
aggregate, unchanged for existing readers. Top-level `boardResults` adds one flat row per board
detail, and top-level `boardHealth` derives from those rows. The split is fair because the adapter
already builds one entry report per board before that board's request: the entry's status, counts,
error, duration, and HTTP fields describe that request, not the family.

Board rows carry `parentSource`, `resultScope="board"`, and a stable `boardKey`. Their state is
written under the board's registry name, so the 7-day circuit breaker and source health judge that
board alone. Provider family loaders are exempt from the family-level breaker; a quarantined board
is skipped inside the runner and reports `exclusionReason="cache_circuit_breaker_active"` while its
siblings still fetch. `summary.boardOutcomeCounts` is additive and counts `boardsTotal`,
`boardsFetched`, `boardsWithPostings`, `boardsZeroExtraction` (with
`boardsZeroExtractionByReason`), `boardsFailed` (with `boardsFailedByReason`), `boardsExcluded`, and
`boardsSkippedByBreaker`.

Fetch reports and normalized bridge fetch-report payloads may include top-level `sourceHealth`.
This additive field is derived from existing `sources` rows and is for Admin/Ops visibility only;
it must not be copied into source registry rows or used to auto-promote, demote, hide,
tombstone, suppress, reject, or delete sources.

| Field | Type | Description |
|---|---|---|
| `totalSources` | `number` | Count of meaningful source report rows. |
| `okSources` | `number` | Rows with `status="ok"`. |
| `failedSources` | `number` | Rows with `status="error"`. |
| `excludedSources` | `number` | Rows with `status="excluded"`. |
| `skippedSources` | `number` | Excluded rows with an operational `exclusionReason`. |
| `dynamicRedundantStaticSources` | `number` | Static rows skipped at runtime because a linked provider has repeated validated coverage. |
| `zeroKeptSources` | `number` | Non-excluded rows with `keptCount=0`. |
| `zeroExtractionSources` | `number` | Non-excluded zero-kept rows with no request failure; a completed read that yielded nothing. |
| `zeroExtractionByReason` | `object` | Counts of `zeroExtractionSources` keyed by extraction reason (`js_required`, `parser_empty`, `needs_review`, `no_openings`, `zero_extraction`). A mass detail-fetch failure (`details_broken`) is not zero extraction. |
| `fetchFailedSources` | `number` | Failed rows that are not zero-extraction rows; the request-failure count. |
| `zeroKeptNeedsReviewSources` | `number` | Zero-kept rows not classified as a known legitimate empty/no-openings result. |
| `zeroKeptNeedsReviewNonFailedSources` | `number` | The subset of `zeroKeptNeedsReviewSources` with `status!=error`, separating review work from actual failed sources. |
| `browserFallbackRecommendedSources` | `number` | Rows with `browserFallbackRecommended=true`. |
| `browserFallbackAttemptedSources` | `number` | Unique source report rows with at least one browser-fallback call, including calls the breaker refused. Not a page or call count. |
| `browserFallbackFailedSources` | `number` | Those source rows whose fallback calls returned no HTML, including refusals. |
| `browserFallbackEnvironmentBlockedSources` | `number` | Attempted rows whose browser fallback returned the run-level `environment blocked` error. |
| `browserFallbackLastRefusalReason` | `string` | Why the last fallback attempt was refused (`cooldown_active`); empty when the last attempt was served. Never overwrites `browserFallbackLastError`, which is the cause recorded for the row's own attempt. |
| `browserFallbackLastRefusedAt` | `string` | Timestamp of the last refusal. |
| `browserFallbackRunLastError` | `string` | **Run-level**: the environment error that closed the breaker, stamped on rows that recommended or attempted fallback. The cause belongs to the run, not the row, which is why the field is `Run`-prefixed. |
| `browserFallbackRunRefusalReason` | `string` | **Run-level**: the run's last refusal reason, on the same rows. |
| `sourcesNeedingAttention` | `array` | Compact top rows with failure, browser-fallback, or zero-kept review signals. |
| `zeroKeptNeedsReview` | `array` | Compact zero-kept rows that need operator review. |
| `browserFallbackRecommended` | `array` | Compact rows recommended for browser fallback. |
| `dynamicRedundantStatic` | `array` | Compact runtime-only static suppression rows, including the provider that covered the static source. |
| `slowestSources` | `array` | Compact source rows sorted by `durationMs` descending. |
| `topProductiveSources` | `array` | Compact source rows sorted by `keptCount` descending. |
| `topFailureBuckets` | `array` | `{key,count,examples}` rows derived from source `failureBucket`. |
| `topClassifications` | `array` | `{key,count,examples}` rows derived from source `classification`. |

`browserFallbackLastError` is the cause recorded for the row's own fallback attempt when that
attempt failed at the lane — refused by the cooldown, blocked by the run's preflight, or unable to
launch — and it is carried on that row and its compact source-health projection. A row whose
browser rendered a page with no jobs in it does not carry it: that empty is a finding about the
board, not about the lane. A row that only recommends fallback and was never tried does not carry
it either: it has no attempt to explain, and the run-level `browserFallbackRunLastError` still
describes the run. This is what makes a refusal attributable from the row itself:
`browserFallbackAttemptError` names the cooldown, and this field names the cause beside it. The
static listing lane records the cause on the attempt result and writes it beside the attempt
error, so two different environment failures in one run leave each refused row quoting the cause
that was live for its own call. A row whose lane recorded no cause stays empty; the run's last
failure is last-wins, so it is not evidence about a different attempt. The cause is captured when
the failure is recorded, not read from the breaker at report time: a render that succeeds later in
the same run clears the breaker's live error (the lane recovered), and that must not erase the
reason an earlier row was refused. The per-attempt cause lives on the report row and is not
persisted into the next run's breaker state.

Compact source-health rows use only existing source-report fields: `name`, `adapter`, `status`,
`keptCount`, `fetchedCount`, `durationMs`, `failureBucket`, `classification`,
`zeroKeptClassification`, `browserFallbackRecommended`, `error`, and `exclusionReason`.
Runtime-only dynamic redundant-static rows may also include additive diagnostics:
`coveredByProviderSourceId`, `coveredByProviderAdapter`, `providerCoverageStatus`,
`providerCoverageConsecutiveSuccesses`, `providerCoverageLatestKeptCount`, and
`migrationSourceIdentity`. These diagnostics are not registry fields.

`failureBucket="no_openings"` and `zeroKeptClassification="legit_empty"` require
explicit empty-state evidence, such as `emptyConfirmed`, `classification="empty_confirmed"`,
or an explicit no-openings extractor hint. A source with fetched/raw rows that all drop
during canonicalization, for example because every row is missing `jobLink`, remains
`needs_review` instead of being treated as a legitimate empty/no-openings source.

### Browser fallback queue provenance

The browser fallback queue (`jobs-browser-fallback-queue.json`) carries additive per-row
provenance alongside its existing source, page, classification, and reason fields. Its
row count is a count of unique canonical queue pages, not source rows: `build_browser_fallback_queue`
deduplicates by canonical page, so several source rows can contribute one queue page.
`browserFallbackAttempted` and `browserFallbackUsed` are the actual per-row outcomes;
`browserFallbackProvenance` is `attempted_used`, `attempted_not_used`, `not_attempted`, or
`used_without_attempt`. `browserFallbackAttemptError` and `browserFallbackSkippedReason` copy the
row's recorded evidence. For a row with no attempt, `browserFallbackNotAttemptedReason` is the
row's skip reason when present, otherwise `run_<reason>` for a run-level refusal (for example
`run_cooldown_active`), `run_browser_fallback_error`, or `not_recorded` when no evidence exists.
`browserFallbackRunRefusalReason` and `browserFallbackRunLastError` are copied from the report-level
run stamps: they describe the run and are not per-row refusals.

A legacy queue can also repeat one canonical page under more than one source ID, and can
carry `parse_error` rows the static queue allowlist does not name. The queue reader collapses
both silently — the first eligible row per page wins and non-allowlisted rows are skipped — so
`/ops/browser-fallback-queue` reports the unfiltered artifact shape. `duplicatePageCount` and
`duplicateRowCount` count every repeated page; `eligibleDuplicatePageCount` and
`readerCollapsedRowCount` count only the collapse that changes what the next run retries, so a
`parse_error` + `timeout` pair is visible without being mistaken for a double retry.
`readerKeptSourceId` names the copy the reader keeps — the row's `sourceId`, or the
`scrapy_static:<sha1(page)[:12]>` identity the reader derives when a legacy row carries none —
and `parseErrorRowCount` counts the non-allowlisted parser rows. `issueCount` counts each repeated
page once and each parser row outside a repeated page once, so one page is never reported as two
issues. The diagnostic is read-only and never rewrites the queue.

### Provider coverage validation

Fetch reports, normalized bridge payloads, `/ops/health` KPI payloads, and fetcher metrics may
include top-level `providerCoverage`. This additive field is derived from existing source-state
rows for staged/provider-migration provider sources. It is read-only diagnostic evidence for a
later redundant-static decision; it must not mutate static sources, `REDUNDANT_STATIC_IF_PROVIDER`,
source registry rows, tombstones, sync state, saved jobs, or local user data.

Provider coverage fields may also appear additively on source-state rows for provider-family rows
that include provider-migration metadata such as `migrationSourceIdentity`. Non-provider families,
including static, `scrapy_static`, community, social, and generic rows, must not update provider
coverage fields.

| Field | Type | Description |
|---|---|---|
| `providerCoverageStatus` | `string` | One of `untested`, `probing`, `validated_provider`, `unstable_provider`, `failed_provider`, or `needs_review`. |
| `providerCoverageFirstSuccessAt` | `string` | First provider-fetch success timestamp for this staged provider source. |
| `providerCoverageLastSuccessAt` | `string` | Latest provider-fetch success timestamp for this staged provider source. |
| `providerCoverageSuccessCount` | `number` | Total provider-fetch successes with `keptCount > 0`. |
| `providerCoverageConsecutiveSuccesses` | `number` | Consecutive provider-fetch successes with `keptCount > 0`. |
| `providerCoverageConsecutiveFailures` | `number` | Consecutive provider-fetch failures. Excluded/cache-skip rows preserve this value. |
| `providerCoverageLatestKeptCount` | `number` | Latest provider-fetch kept count from a real provider attempt. |
| `providerCoverageLatestError` | `string` | Latest provider-fetch error for failed/unstable provider rows. |
| `providerCoverageSourceBundleOverlapCount` | `number` | Optional diagnostic count of output rows whose source bundle references this provider source. |
| `providerReplacementReadiness` | `string` | Diagnostic only: `none`, `candidate`, or `ready_later`. `ready_later` means repeated provider success may be reviewed in a future explicit redundant-static slice; it does not mutate static sources. |
| `migrationSourceIdentity` | `string` | Static/generic source identity that produced the provider migration evidence. |
| `migrationSourceName` | `string` | Optional static/generic source display name linked by provider staging or explicit Admin migration identity backfill. |
| `migrationConfidence` | `number` | Optional confidence score from explicit Admin migration identity backfill evidence. |
| `migrationReasons` | `Array<string>` | Optional evidence tokens recorded by explicit Admin migration identity backfill. |
| `migrationLinkedAt` | `string` | Timestamp for explicit Admin migration identity backfill. |
| `migrationLinkedBy` | `string` | Actor that wrote the migration identity link. Admin backfill uses `admin_provider_link_backfill`; clear is allowed only for links owned by that actor. |
| `migrationLinkSource` | `string` | Optional source of the Admin backfill recommendation, such as `provider_coverage_link_backfill`. |

`providerCoverage` summary payload:

| Field | Type | Description |
|---|---|---|
| `totalProviderCandidates` | `number` | Count of provider-migration source-state rows with coverage status. |
| `statusCounts` | `object` | Counts by `providerCoverageStatus`. |
| `probingProviders` | `Array<Object>` | Compact staged/provider rows that are untested or probing. |
| `validatedProviders` | `Array<Object>` | Compact staged/provider rows validated by provider fetch evidence. |
| `unstableOrFailedProviders` | `Array<Object>` | Compact staged/provider rows with provider failures. |
| `needsReviewProviders` | `Array<Object>` | Compact provider rows that fetched successfully but kept zero jobs. |
| `readyLaterProviders` | `Array<Object>` | Compact rows with diagnostic `providerReplacementReadiness="ready_later"`. No source mutation is implied. |

### Provider coverage gaps

The source-policy soak report may include `sections.providerCoverageGaps`. This section is
read-only advisory evidence derived from discovery candidates, active/pending/rejected registry
rows, fetch report source rows, and source-state provider coverage. It must not mutate registry
rows, source sync, loader selection, provider validation, dynamic static suppression, source-policy
review state, or `REDUNDANT_STATIC_IF_PROVIDER`.

Section payload:

| Field | Type | Description |
|---|---|---|
| `bucketCounts` | `object` | Counts by provider coverage gap bucket. |
| `totalGapCount` | `number` | Total examples counted across gap buckets. |
| `unsupportedProviderDetected` | `object` | Count and capped examples for unsupported ATS families such as Oracle HCM. |
| `providerDetectedNeedsProbe` | `object` | Count and capped examples for provider-shaped rows that still need probing. |
| `stagedProviderNotFetched` | `object` | Count and capped examples for pending provider migration candidates with no fetch evidence. |
| `fetchedButNotValidated` | `object` | Count and capped examples for fetched provider migration candidates that are not `validated_provider`. |
| `validatedProviderMissingMigrationSourceIdentity` | `object` | Count and capped examples for successful per-provider fetches that cannot link back to a static/generic source; aggregate provider loader rows without a per-provider identity are excluded. |
| `staticStillActiveDespiteValidatedProvider` | `object` | Count and capped examples for active static rows linked to validated providers without current suppression evidence. |

Bucket objects include `count` and `examples`. Example rows are compact diagnostics and may include
source/provider identities and names, blocker reason, detected provider family/url/id, current
adapter, registry bucket/state, latest fetch status, kept count, provider coverage status,
consecutive success count, and `migrationSourceIdentity`.

### Provider coverage next action

The source-policy soak report may include `sections.providerCoverageNextAction`. This section is a
single read-only triage recommendation for AI/operator workflows. It is derived from
`providerMigrationActivation`, `providerCoverageGaps`, and `providerCoverageLinkBackfill`; it must
not mutate discovery artifacts, registry rows, source sync, Admin review state, migration identity
links, loader selection, or runtime fetch behavior.

Section payload:

| Field | Type | Description |
|---|---|---|
| `action` | `string` | One of `refresh_discovery_staging_evidence`, `fetch_staged_provider_candidates`, `debug_provider_validation`, `review_one_migration_link`, `resolve_link_ambiguity`, `plan_unsupported_provider_family`, or `none`. |
| `priority` | `number` | Numeric priority where `1` is the highest triage action and `0` means no action is recommended. |
| `rationale` | `string` | Concise explanation for why this action was selected from the current evidence. |
| `evidenceCounts` | `object` | Compact counts that explain the decision, including staging source/counts, pending/fetched/validated counts, review/blocked link counts, and provider coverage gap counts. |
| `safeLocalCommands` | `Array<string>` | Optional local evidence-refresh commands the AI/operator may run against ignored runtime artifacts. These commands do not imply committed artifact changes. For `refresh_discovery_staging_evidence`, the preferred command is the focused `scripts/provider_migration_staging_refresh.py --apply-pending` path, which updates only provider-migration discovery diagnostics/candidates/pending rows; full discovery remains a fallback when candidate artifacts are missing or malformed. |
| `requiresHumanApproval` | `boolean` | `true` only when the next step would require an explicit Admin or registry mutation, such as applying one migration identity link. |
| `blockedBy` | `Array<string>` | Machine-readable blockers or approval requirements that explain why the action cannot proceed as an automatic mutation. |

When `action="fetch_staged_provider_candidates"`, `evidenceCounts` may include
`pendingProviderMigrationAdapters` and `pendingProviderMigrationSourceLoaders`. The recommended
fetch command must use `--include-pending-provider-migration`; that flag is validation-only and
makes pending provider migration rows fetchable in memory without approving, promoting, syncing,
hiding, rejecting, suppressing, or applying migration links.

When `action="debug_provider_validation"`, `evidenceCounts.providerValidationDiagnostics` may break
pending provider migration rows into `zeroKeptFetched`, `fetchError`, `notFetched`,
`missingDetailEvidence`, and `validated`. The safe command should stay targeted to the pending
provider loaders and may add `--force-refresh-all`; it remains validation-only and does not mutate
registry/Admin state.

`review_one_migration_link` may only be selected when at least one
`providerCoverageLinkBackfill.reviewCandidates[]` row has `apiEligible=true`. Only actionable
blocked link candidates may select `resolve_link_ambiguity`; provider-shaped self-link diagnostics
must not drive the next action by themselves.

### Provider coverage link backfill review surface

Fetch reports, normalized bridge payloads, `/ops/health` KPI payloads, and fetcher metrics may
include top-level `providerCoverageLinkBackfill`. This section is report-only and derived from
current provider coverage, discovery candidates, source-state evidence, and current soak data. It
does not mutate source registry rows, source sync, or migration identity links.

The section may expose both actionable and blocked review queues:

| Field | Type | Description |
|---|---|---|
| `candidateLinkCount` | `number` | Total provider/static candidate links found for the backfill review surface. |
| `reviewCandidates` | `Array<Object>` | Review-surface rows. Only rows with `apiEligible=true` expose apply actions in Admin. |
| `blockedCount` | `number` | Count of candidate links that are not yet reviewable. |
| `blockedReasonCounts` | `object` | Aggregate blocker counts across blocked candidates. |
| `disambiguationBlockerCounts` | `object` | Aggregate lower-level blocker counts across blocked candidates, grouped by `disambiguationBlockers`. |
| `blockedCandidates` | `Array<Object>` | Read-only blocked candidate rows with blocker reasons, disambiguation blockers, and evidence. |
| `actionableBlockedCount` | `number` | Count of blocked candidates that still need operator or report-disambiguation work. |
| `nonActionableBlockedCount` | `number` | Count of blocked candidates retained only as diagnostics. |
| `actionableBlockedCandidates` | `Array<Object>` | Blocked candidates allowed to drive `resolve_link_ambiguity`. |
| `nonActionableBlockedCandidates` | `Array<Object>` | Blocked candidates that must not drive the next action by themselves. |
| `actionableBlockedReasonCounts` | `object` | Aggregate actionability reasons for actionable blocked candidates. |
| `nonActionableBlockedReasonCounts` | `object` | Aggregate actionability reasons for diagnostic blocked candidates. |
| `blockedExamples` | `Array<Object>` | Capped stable sample of blocked candidates for read-only rendering. |
| `disambiguationBlockedExamples` | `Array<Object>` | Capped stable sample of blocked candidates used to explain the lower-level disambiguation blocker split. |
| `linkedCandidates` | `Array<Object>` | Already-linked provider/static rows shown for read-only visibility. |

`candidateLinkCount` may be non-zero even when `reviewCandidates` is empty. In that case, the
blocked-candidate surface explains why the review queue is empty. High-level `blockedReasonCounts`
capture the queue blocker, while `disambiguationBlockerCounts` explain the lower-level evidence gap
for each blocked candidate.

Provider-to-provider or provider-shaped self-links are blocked diagnostics, not actionable review
rows. They may appear under `blockedCandidates` and `nonActionableBlockedCandidates` with blockers
such as `provider_shaped_self_link` or `provider_shaped_static_identity` and `apiEligible=false`,
but they must not appear in `reviewCandidates` as applyable rows or drive `resolve_link_ambiguity`
by themselves.

Blocked candidate rows may include source-state evidence fields such as `lastStatus`,
`lastKeptCount`, `lastSuccessfulAt`, `lastFetchedAt`, `providerCoverageStatus`,
`providerCoverageConsecutiveSuccesses`, `providerCoverageLatestKeptCount`,
`providerReplacementReadiness`, `evidenceScore`, and `evidenceReasons`. The lower-level
`disambiguationBlockers` taxonomy keeps the distinction between missing source-state history
(`no_source_state_history`), unhealthy source-state (`source_state_not_ok`), insufficient provider
success history (`insufficient_provider_success_history`), multiple static candidates with equal
history (`multiple_static_candidates_with_equal_history`), and static-only evidence
(`static_only_evidence_present`).

Provider/static rows only graduate into `reviewCandidates` when the source-state status is
`validated_provider` and the consecutive-success count reaches the review threshold. Rows that
have source-state history but are not yet validated stay in the blocked surface.

Dynamic redundant-static suppression is a reversible runtime skip layered on top of provider
coverage. One successful provider fetch validates provider usability. Two or more consecutive
successful provider fetches may cause the matching static loader to emit an excluded source report
with `exclusionReason="dynamic_redundant_provider"` during normal default fetches. Explicit source
selection bypasses this skip. This must not mutate source registry rows, tombstones, sync state,
saved/local data, or `REDUNDANT_STATIC_IF_PROVIDER`.

Fetch reports, normalized bridge payloads, `/ops/health` KPI payloads, and fetcher metrics may
include top-level `staticSuppressionPolicy`. This runtime-only summary records eligible
provider/static pairs and whether the current run suppressed, warning-suppressed, or paused each
pair. Current loader-selection decisions use only the latest prior `jobs-fetch-report.json`
`staticSuppressionPolicy`, falling back to prior `providerStaticOverlap`; current-run evidence is
written for the next run. Missing prior evidence does not block suppression. Prior
`insufficient_history` suppresses with a warning. Prior `needs_review`, `provider_unstable`,
`staticOnlyCount > 0`, or `auditReasons` containing `static_only_jobs_detected` pauses suppression
and lets the static source run normally.

| Field | Type | Description |
|---|---|---|
| `eligibleCount` | `number` | Provider/static pairs meeting base runtime suppression eligibility. |
| `suppressedCount` | `number` | Eligible pairs skipped with `exclusionReason="dynamic_redundant_provider"`. |
| `pausedCount` | `number` | Eligible pairs allowed to run because prior audit evidence may be unsafe. |
| `warningCount` | `number` | Eligible pairs skipped while recording non-blocking warning evidence. |
| `suppressedPairs` | `Array<Object>` | Compact suppressed pair rows. |
| `pausedPairs` | `Array<Object>` | Compact paused pair rows. |
| `warningPairs` | `Array<Object>` | Compact warning-suppressed pair rows. |

Pair rows include `staticSourceId`, `staticSourceName`, `providerSourceId`,
`providerSourceName`, `decision`, `reason`, `lastAuditStatus`, `auditReasons`,
`staticOnlyCount`, `overlapCount`, `providerCoverageStatus`,
`providerCoverageConsecutiveSuccesses`, and `providerCoverageLatestKeptCount`.

### Provider/static overlap audit

Fetch reports, normalized bridge payloads, `/ops/health` KPI payloads, and fetcher metrics may
include top-level `providerStaticOverlap`. This additive field is read-only diagnostics derived
from dynamic redundant-static source rows, provider coverage state, prior static source-state
counts, and current output `sourceBundle` evidence when available. The audit must not force-run
suppressed static sources or mutate static registry rows. The latest prior audit is advisory
evidence for the next run's runtime suppression policy; it never creates permanent redundancy
rules and never deletes, hides, rejects, demotes, or tombstones static sources.

| Field | Type | Description |
|---|---|---|
| `suppressedStaticCount` | `number` | Static source rows skipped at runtime with `exclusionReason="dynamic_redundant_provider"`. |
| `auditedPairCount` | `number` | Count of provider/static pairs included in the audit. |
| `safePairCount` | `number` | Pairs with repeated validated provider coverage and no static-only contradiction. |
| `needsReviewPairCount` | `number` | Pairs with provider instability, static-only evidence, or malformed/incomplete evidence. |
| `insufficientHistoryPairCount` | `number` | Pairs lacking prior static kept-count or overlap evidence. |
| `staticOnlyJobCount` | `number` | Current output rows whose `sourceBundle` references the static source but not the covering provider. |
| `providerOnlyJobCount` | `number` | Current output rows whose `sourceBundle` references the covering provider but not the static source. |
| `overlapJobCount` | `number` | Current output rows whose `sourceBundle` references both static and provider sources. |
| `pairs` | `Array<Object>` | Compact pair rows with static/provider identities, coverage fields, counts, `auditStatus`, and `auditReasons`. |

`auditStatus` values are `safe`, `needs_review`, `insufficient_history`, `provider_unstable`,
and `not_audited`. `safe` means only that the current reversible suppression appears supported by
available evidence. Static cleanup, deletion, hiding, or permanent redundancy rules remain a later
explicit evidence-backed milestone.

### Redundant static proposals

Fetch reports, normalized bridge payloads, `/ops/health` KPI payloads, and fetcher metrics may
include top-level `redundantStaticProposals`. This additive field is read-only advisory diagnostics
derived only from existing `staticSuppressionPolicy`, `providerStaticOverlap`, and
`providerCoverage` evidence. It is not a loader-selection input, does not change runtime
suppression eligibility, does not create source report rows, and must not mutate source registry
rows, tombstones, sync state, saved/local data, or `REDUNDANT_STATIC_IF_PROVIDER`.

Proposal candidates are only evaluated provider/static pairs already present in the current
suppression policy or overlap audit. Unlinked static registry rows with no evaluated provider/static
pair produce no proposal. `keep_static` means a provider/static pair was evaluated and the evidence
does not support treating the static source as redundant; it is not a broad static registry scan.

`redundantStaticProposals` summary payload:

| Field | Type | Description |
|---|---|---|
| `totalProposalCount` | `number` | Count of evidence-backed proposal rows. |
| `safeRedundantCount` | `number` | Rows proposing `safe_redundant_static`. |
| `keepStaticCount` | `number` | Rows proposing `keep_static`. |
| `needsMoreHistoryCount` | `number` | Rows proposing `needs_more_history`. |
| `needsReviewCount` | `number` | Rows proposing `needs_review`. |
| `providerUnstableCount` | `number` | Rows proposing `provider_unstable`. |
| `staticOnlyDetectedCount` | `number` | Rows proposing `static_only_jobs_detected`. |
| `proposals` | `Array<Object>` | Compact advisory proposal rows. |

Proposal rows include `staticSourceId`, `staticSourceName`, `providerSourceId`,
`providerSourceName`, `proposal`, `confidence`, `reasons`, `recommendedAction`,
`destructiveActionAllowed`, `lastAuditStatus`, `providerCoverageStatus`,
`providerCoverageConsecutiveSuccesses`, `providerCoverageLatestKeptCount`, `staticOnlyCount`, and
`overlapCount`. `confidence` is a number from `0.0` to `1.0`.
`destructiveActionAllowed` is always `false`.

`proposal` values are `safe_redundant_static`, `keep_static`, `needs_more_history`,
`needs_review`, `provider_unstable`, and `static_only_jobs_detected`. `recommendedAction` values are
`keep_runtime_suppression`, `keep_static_active`, `collect_more_history`, `review_pair`, and
`pause_suppression`. These are diagnostic recommendations only. `safe_redundant_static` does not
mean delete, hide, reject, demote, tombstone, or permanently suppress a source; static cleanup and
permanent rules remain later explicit evidence-backed milestones.

### Conservative static cleanup proposals

The source-policy soak report may include
`sections.conservativeStaticCleanupProposals`. This section is report-only and is derived from
`source-policy-recommendations.json`, current suppression/overlap evidence, source-sync
cleanliness, and effective runtime registry rows. It does not mutate registry rows, seed defaults,
tombstones, rejected rows, source sync, or `REDUNDANT_STATIC_IF_PROVIDER`.

Cleanup proposal rows use `recommendedAction="move_static_to_hidden_pending"`,
`destructiveActionAllowed=false`, and `requiresExplicitAdminAction=true`. They are only proposals
for a later explicit Admin action; no current report may hide, demote, reject, tombstone, delete, or
permanently suppress a source.

Rows include the provider/static identity, clean-run counters, static-only evidence counters,
source-sync cleanliness, suppression evidence status, evidence reasons, and blockers. A pair is
proposal-eligible only when repeated stable-safe evidence exists, source-sync is clean, static-only
evidence is absent, the static source is currently active/static, and dynamic suppression has been
observed or its absence is explained by suppression-eligibility diagnostics.

The section may also include additive summary fields:

- `proposalGeneratedAt`: ISO timestamp for the proposal artifact used for the report
- `proposalReportRunId`: fetch run id used to anchor the proposal evidence
- `proposalFreshnessStatus`: `fresh` or `stale` depending on the proposal artifact age
- `proposalFreshnessAgeSeconds`: age of the proposal artifact at report time
- `proposalStaleThresholdSeconds`: configured staleness threshold for proposal evidence
- `proposalReadinessHash`: stable hash over the proposal freshness/readiness inputs
- `staleCount`: number of proposal rows that are stale rather than actionable
- `blockedReasonCounts`: aggregate blocker counts across blocked candidates
- `proposalReadyExamples`: capped stable sample of proposal-ready rows
- `blockedExamples`: capped stable sample of blocked rows

Each row may include `proposalDisposition="proposal_ready"` or `proposalDisposition="blocked"` to
simplify read-only rendering. Rows also carry additive readiness evidence:

- `proposalReadiness`: `actionable`, `stale`, or `blocked`
- `proposalReadinessReason`: short explanation for the readiness state
- `proposalReadinessEvidence`: compact evidence tokens for auditing and rendering

`proposalCount=0` is not failure by itself; blocked candidates, stale proposal evidence, and their
blocker counts are the evidence to inspect before any later reversible cleanup action is
considered. Proposal freshness only explains whether a row is still actionable. It does not
authorize the later reversible cleanup action on its own.

### Static registry scope conflicts

The source-policy soak report may include `sections.staticRegistryScopeConflicts`. This section is
report-only and scans effective active static registry rows for pages whose host differs from the
row's listing host. It cross-checks those off-listing hosts against other active source/provider
coverage and may include kept-output host evidence from `jobs-unified.json` when present.

Rows are diagnostics and proposals only. They must not mutate seed defaults, runtime registries,
tombstones, rejected rows, source sync, suppression rules, timeout settings, fetch behavior, or
`REDUNDANT_STATIC_IF_PROVIDER`.

Section payload:

| Field | Type | Description |
|---|---|---|
| `summary` | `object` | Aggregate counts for scanned static rows and conflict classifications. |
| `conflicts` | `Array<Object>` | Static scope conflict proposal rows. |
| `patchProposals` | `Array<Object>` | Dry-run patch proposal rows for review-only safe-looking conflicts. |
| `examples` | `Array<Object>` | Capped stable sample for Markdown/operator review. |

Conflict rows include `sourceId`, `sourceName`, `adapter`, `listingHost`,
`offListingHosts`, `offListingHostPages`, `coveredOffListingHosts`,
`uncoveredOffListingHosts`, `coverageRows`, `keptOutputHostBreakdown`, `classification`,
`recommendedAction`, `reasons`, `destructiveActionAllowed`, `requiresExplicitAdminAction`, and
`behaviorChangeAllowed`.

`classification` values are `shadowed_cross_host`, `needs_split_source`,
`manual_scope_review`, and `zero_kept_review`. Recommended actions are
`narrow_static_scope_after_review`, `create_or_link_source_after_review`, and
`review_scope_manually`. `destructiveActionAllowed` and `behaviorChangeAllowed` are always
`false`; `requiresExplicitAdminAction` is always `true`.

`patchProposals` may include rows only for `shadowed_cross_host` conflicts whose off-listing hosts
are all covered by other active registry rows. Patch proposals include `sourceId`, `sourceName`,
`proposedAction="narrow_static_scope"`, `removePages`, `keepPages`, `preserveFields`,
`applyAllowed`, `requiresExplicitAdminAction`, `destructiveActionAllowed`, and
`behaviorChangeAllowed`. `applyAllowed`, `destructiveActionAllowed`, and `behaviorChangeAllowed`
are always `false`; proposal rows are dry-run review evidence only.

The soak report CLI may expose an explicit `--apply-static-scope-proposal SOURCE_ID` maintenance
mode. That mode is not part of normal report generation: it requires an exact source id, only
accepts a matching dry-run `shadowed_cross_host` proposal, updates only the local runtime active
registry row's `pages`, preserves source identity fields, and writes
`static-scope-apply-audit.json` under the requested output directory. It must not apply
`zero_kept_review`, `needs_split_source`, or `manual_scope_review` rows and must not edit seed
defaults, source sync, tombstones, rejected rows, timeout settings, or fetch behavior.

### Source-policy recommendation artifact

Completed fetch runs may update `data/source-policy-recommendations.json`, or the same filename
under the active pipeline output directory. This generated local artifact accumulates bounded
history from completed-run `redundantStaticProposals` so provider/static evidence can be reviewed
over time. It is not an input to loader selection, runtime suppression, registry sync, source
cleanup, or any Admin action, and it must not mutate source registries, tombstones, sync state,
saved/local data, static sources, or `REDUNDANT_STATIC_IF_PROVIDER`.

Artifact payload:

| Field | Type | Description |
|---|---|---|
| `schemaVersion` | `string` | Artifact contract version. |
| `updatedAt` | `string` | Latest completed fetch timestamp used to update the artifact. |
| `summary` | `object` | Aggregate counts for current recommendation rows. |
| `pairs` | `Array<Object>` | Evidence-backed provider/static recommendation rows. |

Summary fields are `totalPairs`, `stableSafeCount`, `needsReviewCount`,
`staticOnlyDetectedCount`, `unstableProviderCount`, and `moreHistoryCount`.

Pair rows include `staticSourceId`, `staticSourceName`, `providerSourceId`,
`providerSourceName`, `currentRecommendation`, `currentRecommendedAction`, `confidence`,
`firstSeenAt`, `lastSeenAt`, `safeRunCount`, `consecutiveSafeRunCount`,
`needsReviewRunCount`, `staticOnlyDetectedRunCount`, `providerUnstableRunCount`,
`needsMoreHistoryRunCount`, `lastProposal`, `lastAuditStatus`, `destructiveActionAllowed`, and
`history`. `history` retains at most the latest 10 observations per pair.
`destructiveActionAllowed` is always `false`.

History rows include `observedAt`, `proposal`, `recommendedAction`, `confidence`,
`lastAuditStatus`, `providerCoverageStatus`, `providerCoverageConsecutiveSuccesses`,
`providerCoverageLatestKeptCount`, `staticOnlyCount`, `overlapCount`, and `reasons`.

`currentRecommendation` values are `stable_safe_redundant`, `needs_review`,
`static_only_detected`, `needs_more_history`, and `keep_static`. `stable_safe_redundant` means the
artifact has observed repeated safe runtime-suppression evidence; it does not mean delete, hide,
reject, demote, tombstone, permanently suppress, or otherwise modify a source. Permanent
source-policy actions remain later explicit evidence-backed milestones.

Fetch reports may include top-level `sourcePolicyRecommendationExport` with `status`,
`artifactPath`, `reviewStatePath`, `updatedPairCount`, `reviewStatePairCount`,
`manualForcePausedCount`, and optional `warning` / `reviewStateWarning`, plus
`outputs.sourcePolicyRecommendations` and `outputs.sourcePolicyReviewState`. Corrupt, malformed, or
missing prior artifacts must not fail the fetch; they are treated as empty prior evidence and
surfaced through the export diagnostic when useful.

### Source-policy review state artifact

Admin may update `data/source-policy-review-state.json`, or the same filename under the active
pipeline output directory, to record local review state for source-policy recommendations. This
artifact is local, reversible, and non-destructive. It must not delete, hide, reject, demote,
tombstone, or mutate source rows; it must not mutate registry sync state or
`REDUNDANT_STATIC_IF_PROVIDER`; and it must not create permanent redundancy rules.
It may be preserved by explicit desktop local-data backup/import, but remains local-only for
source sync. No remote machine should inherit `force_pause` or other review state through
`source-sync.json`.

Artifact payload:

| Field | Type | Description |
|---|---|---|
| `schemaVersion` | `string` | Review-state contract version. |
| `updatedAt` | `string` | Last Admin action timestamp. |
| `summary` | `object` | Counts for local review and override state. |
| `pairs` | `object` | Map keyed by normalized static/provider identity. |

Pair rows include `staticSourceId`, `staticSourceName`, `providerSourceId`,
`providerSourceName`, `reviewState`, `manualSuppressionOverride`, `snoozedUntil`, `notes`,
`updatedAt`, and `updatedBy`. `reviewState` values are `new`, `acknowledged`, `reviewed`, and
`snoozed`. `manualSuppressionOverride` values are `none` and `force_pause`; there is no
`force_suppress` or allow-suppression override.

`acknowledged`, `reviewed`, and `snoozed` affect Admin/Ops visibility only. `snoozedUntil` is
local UI/review metadata and does not change loader selection. `force_pause` is the only runtime
override: during default fetches it conservatively pauses dynamic static suppression for the
matching provider/static pair so the static source runs normally. Clearing the override returns the
pair to normal `staticSuppressionPolicy` behavior.

### Dedup review state artifact

Admin may update `data/dedup-review-state.json`, or the same filename under the active pipeline
output directory, to record local review decisions for provider/static disagreement rows surfaced
through `dedupEvidence`. This artifact is local, reversible, and read-only with respect to dedup
behavior: it does not rewrite `jobs-unified.json`, does not change dedup merge rules, does not
add lifecycle labels, and does not mutate registries, sync state, tombstones, or
`REDUNDANT_STATIC_IF_PROVIDER`.

Artifact payload:

| Field | Type | Description |
|---|---|---|
| `schemaVersion` | `string` | Review-state contract version. |
| `updatedAt` | `string` | Last Admin action timestamp. |
| `summary` | `object` | Counts for local disagreement review state. |
| `pairs` | `object` | Map keyed by normalized disagreement identity. |

Pair rows include `reviewKey`, `title`, `company`, `dedupKey`, `bundleEvidenceOrigin`,
`disagreementClassification`, `providerSourceJobIds`, `staticSourceJobIds`, `providerSources`,
`staticSources`, `providerUrls`, `staticUrls`, `sharedIdentifierTokens`, `distinctLocationCount`,
`sampleLocations`, `identityQuality`, `carriedLocationPollutionAudit`, `reviewStatus`,
`reviewedAt`, `reviewedBy`, and `reviewNote`.

`reviewStatus` values are:

- `reviewed_safe`: downgrade that exact disagreement row from gate blocker to warning
- `confirmed_blocking`: keep that exact disagreement row blocking while recording operator review

Clearing a review removes the pair from the local artifact and restores default gate behavior.
Ops health and Admin fetch/report surfaces expose a read-only dedup review-state summary block
with the artifact path, any missing/malformed read warning, the total reviewed pair count, the
`reviewed_safe` count, the `confirmed_blocking` count, and the remaining unresolved blocking
count derived from the merged review evidence. This is operator-visible evidence, not a hidden
implementation detail.
Read-only gate fields such as `disagreementGateDisposition`, `disagreementGateEvidence`,
`providerStaticDisagreementGateCounts`, and `dedupAuditGate` may reflect this local review state in
saved fetch reports and bridge read-time payloads.

### Job lifecycle summary

Fetch reports and normalized bridge fetch-report payloads may include top-level `lifecycleSummary`.
This additive field is derived during final jobs lifecycle application. It explains why missing
previously-seen jobs were or were not transitioned, and must not be used to mutate saved jobs,
local user data, source registry rows, tombstones, sync state, or source-family configuration.

| Field | Type | Description |
|---|---|---|
| `activeCount` | `number` | Tracked lifecycle rows currently active after the run. |
| `newCount` | `number` | Jobs first seen in this run. |
| `carriedInitializedCount` | `number` | Monitorable carried seed rows initialized without being observed or verified. |
| `reappearedCount` | `number` | Previously removed or archived jobs seen again and restored to active. |
| `likelyRemovedCount` | `number` | Tracked lifecycle rows currently marked `likely_removed`. |
| `archivedCount` | `number` | Tracked lifecycle rows currently archived. |
| `preservedBecauseSourceFailedCount` | `number` | Missing jobs preserved because their source failed or timed out. |
| `preservedBecauseSourceSkippedCount` | `number` | Missing jobs preserved because their source was skipped, excluded, not selected, or needed review/browser fallback. |
| `eligibleMissingSourceCount` | `number` | Source rows with trustworthy missing-job evidence in the run. |
| `ineligibleMissingSourceCount` | `number` | Source rows present but not eligible to mark jobs removed. |
| `guestJunkDrainedCount` | `number` | Junk-provenance rows drained to `unavailable` via the origin-aware guest-junk guard while their source failed (evidence kind `guest_junk_provenance`, `availabilityClosureOrigin: "guest_junk_provenance"`). Additive, observability-only; the underlying transitions use the same terminal row state as the missing-job path. |
| `activeJunkClassRowCount` | `number` | Post-pass invariant monitor (2026-09-14): lifecycle entries that are both `active` and junk-class under the origin-aware guard's shapes, counted store-wide after all transitions. A healthy pipeline reports 0 — nonzero is the regression flag for the widget-embed harvest class. Kill-switch-independent (counts even when `BALUFFO_GUEST_JUNK_GUARD=off`). Additive, observability-only. |

Fetch reports, both report normalizers, the compact fetch-report sidecar, and
`/ops/fetch-report?view=summary` preserve the bounded top-level `availabilitySummary`,
`availabilityHealth`, `sourceDirectConflicts` (at most 100 rows), row-free `sweepCoverage`, and
`shadowClassifierCounts` fields. `sweepCoverage.mode` is `"enforced"` when
`BALUFFO_AVAILABILITY_DIRECT_ENFORCE` is truthy (`1`/`true`/`yes`/`on`) at report-build time and
`"shadow"` otherwise; `availabilityHealth.shadowClassifier` is `true` only while that flag is
unset. `availabilitySummary` includes candidate and accepted monitorable
counts, repaired and contaminated identity counts, rejected-row and rejection-reason counts,
quarantine size/truncation counts, and post-filter unresolved identity counts. Rejected candidates
degrade coverage; an unresolved accepted-set identity violation fails publication.
Normalized output metadata has no CSV or changed-CSV compatibility keys.

Completed reports include `runtime.finalizationTiming` elapsed milliseconds for the truthful
indeterminate phases `deduplicating`, `reconciling_identities`, `applying_lifecycle`,
`running_quality_audits`, and `writing_outputs`, plus the report-assembly tail segments
`tailTimingSummaryMs`, `tailSummaryPayloadMs`, `tailDedupEvidenceMs`, `tailReportNormalizeMs`,
`tailSourceStateMs`, `tailProviderOverlapMs`, and `tailHealthSummaryMs`. The last phase timer stops
when `writing_outputs` exits, so those segments cover the work between the phase exit and the
terminal report write. `tailAssemblyMs` is wall time from the tail start to just before that write,
including gaps between segments; it is not their sum. `tailReportWriteMs` and
`tailTerminalWritesMs` follow the write, so they are reported only on the `finalizeTail` log line
along with `tailAllMs` (the whole tail, write and terminal artifacts included). Together these make
a wide gap between the last `fetch/<phase>` ledger entry and `feed_projection` attributable.
Active task state publishes each phase before work starts and refreshes a bounded heartbeat during
long synchronous work; no finalization percentage or ETA is inferred. Any pipeline exception writes
a terminal `status="error"` report with `taskProgress.phaseKey="failed"`, a bounded stable
`summary.errorCode`, available phase timings, and truthful `publishedOutputUnchanged` evidence before
the child exits (process-level `SystemExit`, `KeyboardInterrupt` and a SIGKILL/OOM unwind nothing and
cannot write one); a pre-finalize crash carries `summary.errorCode="pipeline_failed"` and the
`Pipeline failed` label, while a finalize failure keeps `pipeline_finalization_failed` and
`Finalization failed`. Lifecycle cleanup's
`owner_inactive_without_terminal_report` therefore remains crash/corruption fallback only (a process
that dies without unwinding, such as SIGKILL or the OOM killer). A finalization
failure caused by the reconciliation lock deadline keeps its attribution: `summary.errorCode` is
`reconciliation_lock_timeout`, `summary.errorReason` carries the full bounded timeout message
(including the holder pid/cmdline and the lock path), and `summary.lockPath`,
`summary.lockTimeoutSeconds`, `summary.lockHolderPid`, and `summary.lockHolderCommand` carry the
same facts as scalars so they survive task-row compaction. The holder operation, thread, and acquisition time are additive `summary.lockHolderOperation`, `summary.lockHolderThread`, and `summary.lockHolderAcquiredAt`. Finalization announces a publication-priority marker before waiting for the lock, retries one default 600-second acquisition (the configured lock-timeout env override is honored), and preserves the finished rows in `jobs-fetch-candidate.json` if both attempts lose; that failure adds `summary.candidateArtifact`, `summary.candidateCount`, and `summary.publicationPending=true` instead of silently discarding the run.
A failure that leaves the published feed untouched (`summary.publishedOutputUnchanged` is true
because the run failed before `writing_outputs`) also names the run whose output it preserved:
`summary.preservedPreviousOutput=true` with `summary.preservedRunId`,
`summary.preservedRunStartedAt`, and `summary.preservedRunFinishedAt`, so the next run can still
say whose feed it carried forward after the failure report replaced the earlier success.
A failed report's `outputs.changed` says what the run actually replaced: `json` and
`lightJson` are recorded as each file lands, so a crash after `jobs.json` was committed
cannot claim the feed did not change while the same report says the output was not
preserved. Normalization narrows a failed payload's four emitted flags to those two write
flags, exactly as it narrows the completed payload. `summary.publishedOutputUnchanged`
stays phase-derived and conservative: it is false for any failure inside `writing_outputs`,
so `outputs.changed` is the per-file truth and the two can differ before a write lands.

| Field | Type | Description |
|---|---|---|
| `byShape` | `object` | Counts and examples by diagnostic shape. |
| `topByWallTime` | `array` | Slowest included static rows. |
| `topByFrequency` | `array` | Shapes ordered by frequency and duration. |
| `rawMarkerCount` | `number` | Count of source rows where `classification`, `failureBucket`, or `zeroKeptClassification` is `needs_review`. |
| `includedCount` | `number` | Count of rows included in the shaped zero-kept static breakdown. |

### Browser-fallback demand counters

`runtime.browserFallbackDemand` is an allowlisted block: absent input normalizes to a
zeroed block rather than being omitted. It counts wrapped `try_playwright` calls per fetch
run, where attempts = refused + pages, and pages normally equals
servedWithHtml + servedEmpty. A call, a page attempt, and a source row are deliberately
separate dimensions: one source can issue several fallback calls, and a refused call never
reaches a page.

| Field | Type | Description |
|---|---|---|
| `attempts` | `number` | Every wrapped fallback call, including calls refused before the browser. |
| `refused` | `number` | Calls the circuit breaker refused while in cooldown. |
| `pages` | `number` | Calls that passed the breaker and reached the browser lane; a page attempt can still launch-fail or render empty. |
| `servedWithHtml` | `number` | Page attempts that returned HTML. |
| `servedEmpty` | `number` | Attempts that returned no HTML; the sum of the two fields below. |
| `servedEmptyEnvironment` | `number` | Empty because the browser could not run (the environment-failure kind, and the only kind that opens the cooldown). |
| `servedEmptyPage` | `number` | Empty because the rendered page held no jobs (a fact about the board, not the browser). |

`runtime.browserFallbackQueueCount` is the number of rows in
`jobs-browser-fallback-queue.json` after canonical-page deduplication. It is a page count,
not a source count; the audit report exposes it as `browserFallbackQueuePages` together with
the call, page-attempt, and unique-source-row counters.

The two split fields are additive and were absent before v0.3.014; a report written without
them normalizes both to `0`. Splitting `servedEmpty` is what makes the refused population
readable — 716 of 843 attempts were refused in the v8 replay and nothing said whether that
was a closed breaker or a missing browser.

### Browser environment-blocked preflight

`runtime.browserFallbackEnvironmentBlocked` is a boolean (normalized to `false` when absent).
Before sources execute, the fetch run probes the browser once and retries once. If neither
probe can launch and render, the flag is `true`, `runtime.browserFallbackHealth` carries the
failed probe's stage and error, and both browser lanes return
`browser fallback unavailable (environment blocked)` without calling the pool or breaker.
This keeps `browserFallbackDemand.attempts` and `pages` at `0`: the run did not ask the
browser for anything, so it must not look like refused demand. The flag and demand counters are carried
in `jobs-fetch-report-summary.json`; the sidecar also carries
`browserFallbackEnvironmentBlockedSources` (from `sourceHealth` or the runtime rollup). The
KPI exposes them as `kpis.browserFallbackEnvironmentBlocked` and
`kpis.browserFallbackEnvironmentBlockedSources`, and a failed or blocked browser probe
adds a `browser_fallback_health` warning alert so the fetch KPI does not report healthy.

### Browser-death forensics

`runtime.browserFallbackHealth.forensics` is additive, allowlisted, and bounded. It is
populated by the health probe when browser forensics are enabled (the default; set
`BALUFFO_BROWSER_FORENSICS=0` to disable). It records read-only container evidence for the
OOM-versus-crash question; unavailable reads carry `available: false` and a `reason` rather
than failing the health probe.

| Field | Type | Description |
|---|---|---|
| `available` | `boolean` | At least one source produced evidence. |
| `capturedAt` | `string` | Timestamp of the after-probe snapshot. |
| `cgroup.memoryMaxBytes` | `number` | cgroup memory limit; `0` when `memoryMax` is `max`/unlimited. |
| `cgroup.memoryMax` | `string` | Raw `memory.max` value (`max` or bytes). |
| `cgroup.memoryCurrentBytes` / `memoryPeakBytes` | `number` | Current and peak cgroup usage. |
| `cgroup.eventsBefore` / `eventsAfter` | `object` | `memory.events` counters, including `oom`/`oom_kill`. |
| `cgroup.eventsDelta` | `object` | Counter movement across the probe. |
| `cgroup.oomKilledDuringProbe` | `boolean` | True when `oom_kill` moved during the probe: direct cgroup-OOM evidence. |
| `cgroup.oomKillObserved` | `boolean` | True when the after-snapshot still carries a nonzero `oom_kill` (including a pre-probe OOM). |
| `shm.sizeBytes` / `freeBytes` / `usedBytes` / `freePercent` | `number` | `/dev/shm` capacity and availability at the after snapshot. |
| `browserStderr.source` | `string` | `chromium_stderr` for the pipe-backed raw-stderr sink; `chromium_log_file` only when the Playwright driver hook is unavailable. |
| `browserStderr.tail` | `string` | At most 8 KiB of the latest raw browser stderr tail, truncated when more was emitted. |
| `browserStderr.driver.active` / `reason` / `module` / `playwrightVersion` | `boolean` / `string` | Whether the pipe-backed driver hook engaged; when it did not, `reason` is `driver-hook-unavailable` and `module` names the transport module probed (`playwright._impl.transport` or `playwright._impl._transport`), with the installed Playwright version. An empty `chromium_log_file` tail is attributable with these fields. |
| `disconnect.observed` / `duringProbe` / `intentional` | `boolean` | Whether Chromium emitted `disconnected`, whether the probe was active, and whether the close was intentional. |
| `disconnect.at` / `count` | `string` / `number` | First disconnect timestamp and count for the current browser. |

The block never changes reactor policy, browser flags, or source outcomes. A nonzero
`oomKilledDuringProbe` is the only field that directly proves a kernel cgroup kill; a clean
delta points at `/dev/shm`, a Chromium crash, or the GPU/crashpad path instead. The raw-stderr
sink is a pipe with a reader thread that keeps only the latest 8 KiB, so crashpad/GPU lines
survive without letting the browser block on a full pipe or growing the report. When a death
triggers the pool's relaunch, the death block is captured before the live disconnect snapshot
is reset and the raw-stderr sink is closed, so the later health probe still carries the death's
stderr, disconnect signal, and cgroup evidence.

### Advisory registry hygiene audit

Runtime payloads may include the additive `runtime.registryHygieneAudit` block. It generalizes the
existing `registryAssetPageAudit` monitor with bounded, read-only evidence for configured asset pages,
canonical-URL duplicate candidates, repeated unreachable source state, and host drift between a row's
identity URL and its configured fetch URLs. It never demotes, deletes, hides, or rewrites a registry
row, and a nonzero count is a review signal rather than an automatic failure.

| Field | Type | Description |
|---|---|---|
| `sourceCount` | `number` | Exact number of registry rows with at least one advisory finding; the returned `sources` list is capped separately. |
| `assetPageCount` | `number` | Exact number of configured asset URLs across flagged rows. |
| `duplicateGroupCount` | `number` | Exact number of canonical-URL groups with two or more rows. |
| `duplicateRowCount` | `number` | Exact number of rows participating in duplicate groups. |
| `knownCollisionGroupCount` | `number` | Duplicate groups already grandfathered in `data/defaults/source-registry-known-url-collisions.json`. |
| `uncoveredDuplicateGroupCount` | `number` | Duplicate groups with no reviewed-collision baseline entry. These are the actionable new-drift signal. |
| `uncoveredDuplicateRowCount` | `number` | Rows participating in uncovered duplicate groups. |
| `unreachablePageCount` | `number` | Rows with at least two consecutive permanent HTTP 404/410, not-found, DNS/TLS, or connection failures in prior source state. |
| `definitionlessRowCount` | `number` | Static rows with neither `listing_url` nor a non-empty `pages` list. Such a row has no fetchable page, so it contributes nothing while reporting ok. `careersUrl` alone does not satisfy it, matching the commit-time definition guard. |
| `repairCandidateCount` | `number` | Rows promoted to a dead-domain repair candidate by the repeated-evidence rule below. |
| `repairCandidateMinFailures` | `number` | Failure-count branch threshold, currently `3`. |
| `repairCandidateMinOutageDays` | `number` | Outage-duration branch threshold, currently `7`. |
| `repairCandidateMaxObservationAgeDays` | `number` | Maximum age of the last observation for a promotion to count, currently `30`. |
| `hostDriftCount` | `number` | Rows with at least one configured fetch URL on a different host than the row identity URL; advisory because provider/redirect relationships can be legitimate. |
| `sources` | `array` | At most 20 flagged rows, each with `registryState`, `flags`, per-category counts, and up to three sample URLs per category. |

`flags` is a bounded allowlist of `asset_pages`, `definitionless_row`, `duplicate_candidate`,
`host_drift_candidate`, `unreachable_page`, and `repair_candidate`. Counts stay exact when the source
and sample lists are capped. Provenance and repeated evidence are still required before any
host-drift or unreachable finding becomes a registry repair.

`sources` is capped at 20 and ordered by **severity first, id second** — `repair_candidate`,
`unreachable_page`, `definitionless_row`, `duplicate_candidate`, `host_drift_candidate`, then
`asset_pages`. Ordering by id alone let a count be reported for a finding whose only row fell outside
the sample: a live registry with exactly one definition-less row reported `1` and listed no row at
all. Counts stay exact regardless of the cap.

`unreachable_page` requires at least two consecutive failures in prior source state and permanent
HTTP 404/410, not-found, DNS/TLS, or connection evidence, so a single transient error never flags.
Static rows are matched to source state by registry id (with or without the `static_source::` loader
prefix) and provider rows by registry `name`.

### Repair candidates

`repair_candidate` is the dead-domain signal for a human-approved repair workflow. It is strictly
stronger than `unreachable_page` and still read-only: promotion means a row is *ready for a human to
decide* whether to repoint, demote, or retire it, and never that anything is mutated automatically.

A row is promoted when it has permanent-error evidence **and** repetition in *either* form **and** a
recent observation:

- **Repetition, either form.** `consecutiveFailures >= 3` **or** `outageDays >= 7`, where
  `outageDays` is measured from `lastSuccessAt`. The two are alternatives, not a conjunction: the
  failure counter is reset by the success applier and stops incrementing while a source is
  circuit-broken or cadence-skipped, so a source dead for five months can sit at two recorded
  failures. Requiring both would miss exactly the dead domains this signal exists to find.
- **A recent observation.** `observationAgeDays <= 30`, measured from the last failure while failing
  and otherwise the last run. Without this the promotion would fire on ancient bookkeeping — a source
  last checked months ago is unproven, not dead. `-1` means no observation timestamp was recorded at
  all, and never promotes.

Each promoted row carries its provenance: `consecutiveFailures`, `outageDays`, `observationAgeDays`,
`unreachableEvidence` (`http_404`, `http_410`, `not_found`, `dns_or_tls`, or `connection`), and
`lastErrorSample` (the recorded error, verbatim, bounded to 200 characters).

Source-state entries whose URL no longer matches any active registry row are deliberately not
promoted. A retired or repointed board leaves a dead state record behind, and there is nothing left to
repair — those entries are stale bookkeeping, not candidates.

### Human repair review

`data/registry-repair-review.json` records what a human decided about a finding. It is the **approval
gate only** and is deliberately not a mutation path: reading it annotates the report, and nothing in
it — or in the audit that reads it — writes, demotes, deletes, repoints, or tombstones a registry row.
Applying an approved repair remains a separate operator action through the existing sanctioned
registry transition paths. Recording `repair_approved` stores intent; it does not execute it.

Decisions are recorded per `(sourceId, findingKind)` pair, because one row can carry several
independent findings and approving a dead-domain repair says nothing about a duplicate-URL collision on
the same row. Dispositions are a closed set: `acknowledged` (looked at, no action needed),
`repair_approved` (a specific repair approved), `snoozed` (deferred). `approvedAction` is a closed set
of `repoint`, `retire`, `reclassify` and is dropped unless the decision is `repair_approved`.

| Field | Type | Description |
|---|---|---|
| `reviewedFindingCount` | `number` | Flagged rows carrying a recorded, still-matching decision. |
| `staleReviewCount` | `number` | Rows where a decision exists but its evidence fingerprint no longer matches. |
| `reviewState` | `string` | Per-row: `new`, the recorded disposition, or `stale`. |
| `approvedAction` | `string` | Per-row recorded intent; empty unless a matching `repair_approved` decision exists. |
| `reviewStaleReason` | `string` | Why a decision was rejected as stale. |

**Evidence fingerprint binding** is what makes the gate mean anything. Each decision is bound to a
fingerprint of *what the defect is*: the source id, finding kind, registry state, classified failure
mode, and the affected URLs. A decision is honored only while that fingerprint still matches, and a
mismatch surfaces as `stale` so the finding visibly returns to the operator's queue instead of
inheriting an approval made about something else. A decision recorded without a fingerprint never
matches, because it cannot be traced to any specific defect.

The fingerprint deliberately **excludes** `consecutiveFailures`, `outageDays`, and
`observationAgeDays`. Those climb on a source that stays broken; including them would silently
invalidate a standing review after one more run and train the operator to re-approve forever, which
is worse than having no review at all. A source that keeps failing the same way on the same URL stays
reviewed; a source repointed elsewhere, or failing with a different error class, requires a new
decision.

A missing or malformed artifact degrades to "nothing reviewed" with a warning code rather than an
exception, matching the source-policy review reader: a corrupt gate must never look like an approval.

`uncoveredDuplicateGroupCount` is the field to alert on. The commit-time guardrail
(`tools/repo_health/source_registry_duplicate_url_policy.py`) checks the committed seed, while this
runtime block audits the live registry that the pipeline actually fetches, so a nonzero uncovered
count can mean the live registry drifted from the seed rather than that a twin was newly introduced.
Reconcile the two views before treating it as a regression. When the reviewed-collision baseline
cannot be loaded, every duplicate is reported as uncovered so drift is never masked.
