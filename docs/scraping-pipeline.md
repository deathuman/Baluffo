# Scraping Pipeline and Playwright

Overview of the jobs scraping flow, where Playwright is used, and how to compare job counts before and after changes.

## 1) Scraping flow

```text
Discovery (source_discovery)
  -> probe candidates (static/generic_static get optional Playwright fallback on 403/timeout/challenge)
  -> source-discovery-report.json, source-discovery-candidates.json
  -> m5-strategic-backlog.json (derived review snapshot)
  -> pending registry / sync

Pipeline (jobs/pipeline.py -> pipeline_run_setup.py -> pipeline_execution_flow.py -> pipeline_stage_source_execution.py -> pipeline_source_{loop,results,progress}.py -> pipeline_finalize.py, with finalization implementation split across the sibling `finalize_{locations,lifecycle,reports,output,availability}.py` leaves)
  -> keep seeded prior-output rows separate from rows observed in this run
  -> execute_loader per source (static, scrapy_static, provider APIs, etc.)
  -> Static adapter: listing fetch with optional try_playwright fallback (403/timeout or JS shell + no jobs)
  -> jobs-fetch-report.json, per-source classifications
  -> build_browser_fallback_queue -> jobs-browser-fallback-queue.json
  -> exact identity preflight; URL-less conflicting candidates are privately quarantined and excluded
  -> apply source-scoped availability transitions and publish active-only feed + 30-day history
  -> plan a saved-first/oldest-first direct-link sweep under fixed traffic limits

Direct-link classification is conservative: `404` / `410` are definitive closure only for the checked
posting identity, supported ATS detail pages require provider-specific visible or structured live
evidence, and generic semantic closure requires two matching checks at least 24 hours apart. Redirects
must preserve the exact provider posting identity and provider tenant before destination actions can
prove the checked job live. Script/template text, unrelated visible closure copy, arbitrary `200`
pages, career search/listing
redirects, login/cookie pages, blocking, timeouts, and `5xx` responses never provide definitive live or
closed evidence. Browser fallback uses the same classifier.

Identity exclusion is conservative and exact: a row is removed only when it has monitorable source
or URL evidence but cannot receive a collision-safe identity after source-alias and canonical-URL
repair. Excluded rows do not count as observations or lifecycle verification, never use fuzzy
title/company recovery, and appear only as bounded hashed groups in the private quarantine. Valid
rows continue to publication with degraded coverage reported.

Scrapy path (for scrapy_static sources from browser queue)
  -> registry_entries("scrapy_static") = _scrapy_static_registry_from_browser_queue()
  -> run_scrapy_static_source (static_scrapy.py) invokes scrapers/runner.py with use_browser=True
  -> Runner: Scrapy-Playwright when use_browser; a requested browser that cannot load is refused as browser_unavailable, never fetched over plain HTTP
  -> GenericCareersSpider with meta["playwright"] = True when use_browser
  -> Envelope (jobs, details, stats) back to pipeline; results feed jobs-unified.json
```

- Discovery: Candidates that fail probe (403, timeout, challenge-like HTML) can be retried with Playwright so more sources pass and enter the queue.
- GameDevMap discovery: the default GameDevMap adapter uses the same resumable active-source audit engine as `python src/source_discovery.py --gamedevmap-active-dry-run`. `gamedevmap.activeAuditEnabled` is no longer a supported input; enabled GameDevMap discovery uses the active-audit path instead of the old direct CSV/cache scan. It batches eligible homepages, recovers likely same-site careers URLs in two waves, probes inferred provider/static candidates with bounded concurrency, and writes progress to `data/gamedevmap-active-source-dry-run.json`. Wave 1 is `/careers`, `/jobs`, and every job-ish link the homepage itself carries; wave 2 is four alternative path guesses (`/join-us`, `/work-with-us`, `/company/careers`, `/about/careers`) and runs only for homepages wave 1 could **not read** — a host that answered has said what it has, while a host that answered 403/5xx/timeout has not been heard from and still earns the other spellings (measured: −85% of wave-2 requests for one `zero_jobs` candidate and no active board across two full 3,000-studio runs; see [`snapshots/discovery-recovery-secondary-wave-2026-10-12.md`](snapshots/discovery-recovery-secondary-wave-2026-10-12.md)). A provider board a run settled with a 404/410 from its own listing endpoint is remembered in `data/gamedevmap-known-dead-boards.json` (7-day `BALUFFO_DISCOVERY_KNOWN_DEAD_DAYS` bound) so a full re-audit does not re-probe it; the ledger is keyed by host + tenant, never by studio label, and a skipped candidate still records a probe failure. Default discovery reuses fresh audit artifacts and feeds validated `jobsFound > 0` rows through the normal candidate/pending/auto-approval flow; static sources do not bypass the admin auto-approve setting. Validated GameDevMap static rows can use the GameDevMap-specific `validatedStaticQueueCap` / `validatedStaticDomainCap` override while still respecting dedupe, tombstones, pending, and auto-approval. The final discovery report includes `gamedevmapAuditSummary` with cache, timing, active split, recovered/browser counts, artifact size, and top failure buckets.
- GameDevMap audit maintenance: the audit artifact includes batch timings plus aggregated failure counts/samples. Use `--gamedevmap-dry-run-batch-size`, `--gamedevmap-dry-run-max-batches`, `--gamedevmap-dry-run-reset`, and `--gamedevmap-dry-run-rerun-reasons` for explicit audit maintenance. Use `--gamedevmap-dry-run-compare-artifact path/to/previous.json` to classify recovered active sources that disappeared between audit runs.
- GameDevMap homepage analysis: the audit splits each batch into a head (prepare rows, fetch the batch's studio homepages, hand the analysis off) and a tail (the analysis result and every phase it feeds: recovery waves, merge, probe). When a worker process is available, the analysis runs there and the loop starts the **next** batch's head before this batch's tail, so a phase worth ~17% of an arm's wall (`docs/snapshots/discovery-homepage-analysis-cost-2026-10-27.md`) is hidden behind the next fetch instead of extending the run — measured shipped at **−126.5 s** and **−94.0 s** per arm, output-identical on fixed inputs, in `docs/snapshots/discovery-homepage-analysis-overlap-2026-10-27.md`. The transport is per-run and any failure retires it for the rest of the run, which falls back to analyzing that batch — and every later one — in-process, so the audit cannot lose a batch to the boundary; a frozen runtime never uses it. `BALUFFO_DISCOVERY_HOMEPAGE_ANALYSIS_CHILD=0` retires it for a run without a code change. Where the analysis ran, and what the worker itself cost, is published per batch in the receipt beside the artifact (`gamedevmap-analysis-worker-receipt.json`, [`DATA_CONTRACT.md`](DATA_CONTRACT.md)): the artifact's own `homepage_analysis` phase receipt measures only the parent's collect, so the worker's wall and CPU, the hand-off and the wait are read from that receipt rather than inferred from the phase's own number.
- GameDevMap browser recovery: GameDevMap discovery stays HTTP-only, but every normal run also drains a bounded wave of the saved `browserRecoveryCandidates` from the audit artifact through the existing Playwright fallback helper, continues from the artifact's `processedKeys`, and merges validated `jobsFound > 0` recoveries back into the same artifact and into that run's candidate stream. The wave is one policy for the lane, not a per-source exception: `browserQueueDrainPerRun` (default 100; 0 disables), `browserQueueDrainTimeoutSeconds` (15), `browserQueueDrainConcurrency` (2), `browserQueueDrainBatchSize` (20), `browserQueueDrainMaxConsecutiveFailures` (5) and `browserQueueDrainWallClockSeconds` (120). Its counters, including `failingShare`, are published as `summary.browserQueueDrain`; `--gamedevmap-browser-recovery` still runs an unbounded CLI wave. Three guard rules keep bad probes out of that lane, each with its own counter: a hosted profile host (`itch.io`, LinkedIn, Facebook, Instagram, X, YouTube, Behance, ArtStation, `github.io`, Notion, Linktree, Google Sites and the same class; table in `src/source_discovery/hosted_profile_hosts.py`) is never queued as a static board (`hostedProfileSkipped`); a guessed path already settled by a 404/410, a zero-job board or the probe-failure quarantine never comes back (`settledGuessSkipped`); and every other derived path (`/careers`, `/jobs`, `/join-us`, `/work-with-us` and the same family) is fetched once before it can be probed — a 404/410, a block, another 4xx or a redirect to another host drops it and remembers the key, while a real page keeps it (`derivedPathVerified` / `derivedPathDropped`).
- Gameprog/Gamesmap directory audits: enabled Gameprog/Gamesmap adapters use HTTP-only directory audit artifacts by default. `activeAuditEnabled`, adapter `cachePath`, and legacy `cacheTtlMinutes` are no longer supported source-discovery inputs. Gameprog and Gamesmap are enabled by default; Gamesmap can be forced off via `gamesmap.enabled=false` or forced on with `--gamesmap-enabled`. Audit scans run bounded same-site careers recovery on homepage misses before falling back to the legacy weak website-only candidate behavior; set `activeAuditRecoveryEnabled=false` to disable this recovery within the audit path. `activeAuditRecoveryUrlLimit` defaults to `6` recovery URLs per wave, and changing it invalidates the audit signature. The second wave is four more spellings of the first wave's guess (`/join-us`, `/work-with-us`, `/company/careers`, `/about/careers`) and carries the same gate the GameDevMap audit uses: it runs only where the first wave left the question open. A generated guess that *answered* has read the site's careers page, and a host whose every generated guess returned 404/410 has said those paths do not exist; both settle the host. Only a host that could not be read at all (DNS, timeout, 403, 5xx) — or one whose only job-ish pages are the pages its own homepage links — still earns the other spellings. Recovery fetch misses are audit diagnostics, not normal adapter failures, but they are *published* diagnostics: each miss is a `stage: "recovery_fetch"` row in the adapter's failure channel with its URL, error, `recoveryUrlSource` (`generated_common_path` or `html_jobish_link`) and `recoveryUrlPath`, so the discovery report and `/ops/task-failure-attempts` can explain them. The adapters still return the same provider/static/failure rows and route candidates through the normal discovery queue. The final discovery report includes `directoryAuditSummaries` / `summary.directoryAudits` only for audits that ran or reused a fresh artifact in the current process, exposing cache hit, duration, artifact size, timing totals, top failure buckets, adapter boundary counts, and recovery counts such as `recoveryFetchAttempts`, recovered provider/static candidates, recovery failures, and `browserRecoveryCandidates`. Recovery progress logs report reads and failures separately ("read 97/601 pages, 504 failed"); the fetch lane's own line counts finished attempts and says "processed", not "fetched".
- Sheet-directory audit: enabled sheet-directory discovery uses the shared directory audit artifact. `sheetDirectory.activeAuditEnabled` is no longer a supported input; enabled sheet-directory discovery uses the audit path. The audit records CSV fetch/parse/candidate timings, selected CSV URL, row counts, candidate counts, and failure buckets, then feeds the same provider/static/failure rows into the normal discovery queue. Sheet-directory audits run HTTP-only same-site careers recovery for static sheet rows by default; set `sheetDirectory.activeAuditRecoveryEnabled=false` to disable recovery within the audit path. `sheetDirectory.activeAuditRecoveryUrlLimit` defaults to `6` recovery URLs per wave and is part of the audit signature.
- Seed-careers/web-search audit: enabled seed-careers and web-search stages write/reuse `data/web-search-discovery-audit.json` by default. `webSearch.activeAuditEnabled` is no longer a supported input; enabled seed-careers and web-search stages use the audit path. `webSearch.maxQueries`, `webSearch.maxLinksPerQuery`, and `webSearch.activeAuditRecoveryUrlLimit` tune cached web-search audit work; changing them invalidates the audit signature. The HTTP audit records search/page-fetch timings, sub-stage counts, candidate counts, link diagnostics, bounded query/failure samples, browser-recovery candidates, and failure buckets, then feeds the same provider/static/failure rows into the normal discovery queue. Web-derived audits run HTTP-only same-site careers recovery for successful no-candidate pages by default; set `webSearch.activeAuditRecoveryEnabled=false` to disable recovery. Page-fetch failures and JS-shell pages continue to use existing failure/browser-recovery diagnostics. Use `--web-search-browser-recovery` to process only saved `browserRecoveryCandidates` with the optional browser helper; recovered `jobsFound > 0` rows are written back to the audit artifact as prevalidated candidates for a later normal discovery run.
- M5 review snapshot: Discovery also writes `data/m5-strategic-backlog.json` as a derived review artifact. It is built from the canonical discovery ledger and should not be treated as the source of truth for discovery state.
- Static adapter: Only the listing page fetch per source can use Playwright fallback; detail pages stay HTTP. If the pipeline has Playwright available, it injects `try_playwright` into static loaders.
  Static extraction also runs a shared job-page gate so ordinary pages are rejected as `dead_listing_page` instead of becoming synthetic jobs or generic empty misses.
  Static listing and detail HTTP fetches follow a bounded same-site redirect chain (301/302/303/307/308, at most four HTTP requests — the initial read plus at most three redirects — `_MAX_STATIC_REDIRECT_HOPS`), with the listing fetch looping in the runner and cached detail fetches going through `StaticHtmlFetcher.fetch_html_cached`. A hop stays same-site when its host is on the same registrable domain (eTLD+1, so www and bare host count as one site); ports are ignored by that comparison, and HTTP-to-HTTPS upgrades and same-site HTTPS-to-HTTP downgrades are followed. Targets on another registrable domain (including cross-site downgrades), credentialed URLs, and non-HTTP(S) schemes are refused as `Unsafe static redirect`, with the classification (`platform_migration`, `site_gone_or_moved`, `insecure_downgrade`, …) appended as diagnosis only — a recognised ATS target is still refused. A `Location` resolving to the current URL or to any URL already visited in the chain is `Static redirect loop`, and a chain that would need a fifth HTTP request is `Static redirect chain exceeded`. A refusal classified `site_gone_or_moved` is terminal for the source: the row is recorded as `site_changed` with terminal reason `redirect_site_gone`, the remaining listing pages are not processed, and no detail traversal starts, so a board that moved off-site is never read through the new host's career pages. Visited hop URLs are cached with the final body, so a later detail fetch for one reuses it. The opt-in `BALUFFO_STATIC_COOKIE_RETRY` / `BALUFFO_STATIC_COOKIE_RETRY_HOSTS` lane may retry an allowlisted host's same-URL bounce once while carrying the `Set-Cookie` it returned (the cookie-jar lane is capped at six attempts, two more than the ordinary chain; the async listing lane re-issues the same request so the shared client's cookie store carries the bounce); other hosts keep the plain loop error.
  Redirect refusals are not browser-fallback eligible: the fallback predicate admits only HTTP status, network, and timeout failures, so a cross-site, credentialed, or non-HTTP(S) redirect fails the source as an error instead of being rendered. The listing-page fallback itself still runs only for 403/timeout (and the configured 429 anti-bot retry), or for a JS shell whose static HTML yields no jobs.
  Template or malformed detail links, such as `{{...}}`, known placeholder tokens, and listing-page self-links, are skipped as non-job diagnostics before detail fetch so they do not become source-level fetch errors.
  Browser fallback uses the rendered HTML as the source result: a successful render is returned even when the original static shell was non-empty, and only that rendered HTML can supply an empty-page confirmation. Refused, cooled-down, or failed fallback attempts remain diagnostics and do not replace a successful render.
- Dynamic redundant-static suppression: provider coverage validation and static suppression use separate thresholds. One provider success validates that the provider source is real and usable; two consecutive provider successes may skip the linked static source at runtime during normal default fetches with `exclusionReason="dynamic_redundant_provider"`. Suppression can only emit that excluded row when the linked static source is part of the selected/default loader set for the current fetch; a provider can be `ready_later` while suppression remains `0` if the linked static source was not selected. The soak report's `suppressionEligibility.selectionReason`, linked-static fields, and loader identity fields explain this state without force-selecting sources, including cases where a static row is filtered before loader generation by redundant-static rules. For validation only, `python src/jobs_fetcher.py --force-refresh-all --include-linked-static-validation` can include ready linked static rows filtered solely by redundant-static rules so the existing suppression path can emit `dynamic_redundant_provider`; normal default runs remain unchanged. Incremental freshness skips such as `skip_fresh` do not count as provider successes. Explicit `--only-sources` static selection bypasses this skip. Static source rows and `REDUNDANT_STATIC_IF_PROVIDER` are not mutated, and the static source runs again automatically if provider coverage becomes failed, unstable, or needs review.
- Static suppression safety policy: loader selection uses only the latest prior `jobs-fetch-report.json` evidence. Prior `staticSuppressionPolicy` is preferred, with prior `providerStaticOverlap` as fallback. Safe or missing prior evidence allows suppression, `insufficient_history` allows suppression with a warning, and prior `needs_review`, `provider_unstable`, static-only jobs, or `static_only_jobs_detected` pauses suppression so the static source runs normally. Current-run policy and overlap evidence are written for the next run.
- Provider/static overlap audit: completed fetch reports may include read-only `providerStaticOverlap` diagnostics for dynamically suppressed static rows and policy-tracked pairs. The audit uses existing source-state and current `sourceBundle` evidence when available; it does not mutate registry rows or create permanent redundancy rules. Static cleanup remains a separate explicit evidence-backed milestone.
- Redundant static proposals: completed fetch reports may include read-only `redundantStaticProposals` derived from existing `staticSuppressionPolicy`, `providerStaticOverlap`, and `providerCoverage` evidence. Proposals are advisory diagnostics for evaluated provider/static pairs only; they do not change runtime suppression, do not scan unlinked static registry rows, do not create source rows, and do not permit deletion, hiding, demotion, rejection, tombstoning, or permanent source cleanup.
- Dedup evidence: completed fetch reports may include read-only `dedupEvidence` diagnostics built from final canonical rows, `sourceBundle`, and dedup stats. Current-run `mergedCount` / `mergeReasonCounts` can be zero while `sourceBundleCollisionCount` remains nonzero because canonical rows may carry forward historical bundle evidence. `currentRunSourceBundleCollisionCount` and `carriedSourceBundleCollisionCount` split fresh merge evidence from seeded prior-output bundle metadata; carried metadata can emit a report-only `rebuild_carried_source_bundle_metadata` recommendation, but normal fetches do not rewrite it. The same post-dedupe pass fingerprints carried `sourceBundle` links against final rows and reports `carriedSourceBundleProvenanceMismatchCount` with capped examples; movable entries can be repaired later with `tools/source_bundle_reconcile.py`, and any nonzero count is warning-only in the audit gate. This section explains source-bundle outliers, outlier reason counts, URL/source identity shape counts, identity-quality counts, non-provider identity provenance counts, Google Sheets bundle shape/audit/intent/weak-grouping counts, risk reason counts, source-class composition, and risky merge examples such as same title/company across different meaningful locations or weak title/company-only evidence. Outlier reasons distinguish likely multi-location strong-identity bundles, location divergence without strong identity, provider/static disagreement, large unclassified source bundles, and sparse title/company-only bundles. Identity shapes distinguish shared job-detail URLs from shared listing/category URLs, many unique URLs with the same title, provider-ID-backed rows, and missing URL/provider-ID evidence. Identity quality separates provider-grade IDs and shared detail URLs from weaker listing URLs, many-URL non-provider bundles, untrusted non-provider source IDs, and missing identity. Non-provider provenance distinguishes spreadsheet row identity, URL-derived identity, category/directory identity, opaque other-source identity, mixed non-provider identity, and missing provenance. Google Sheets diagnostics distinguish role/category buckets, company role families, single-location or multi-location many-URL bundles, spreadsheet row collisions, job-detail-looking role groups, listing/search buckets, parser-normalized titles, likely spreadsheet category buckets, possible role families, weak title/company grouping, and weak-grouping evidence such as Google Sheets row-id span, URL host/path-prefix diversity, source-id samples, and title/path tokens. `googleSheetsGenericRoleGuardBlockedCount` and `googleSheetsGenericRoleGuardBlockedSamples` expose report-only attempts blocked by the existing Google Sheets generic role/category different-primary-URL guard, and `googleSheetsRoleBucketAudit` summarizes whether role-bucket evidence is fixed by that guard, allowed because the primary URL matches, carried historical evidence, parser/category noise, unresolved current-run pressure, or a candidate for a narrow future guard. Shared URL evidence is not automatically safe when it looks like a listing/category page or carries category/open-application title caveats, but same-primary-URL Google Sheets merges are not lifecycle blockers by themselves; non-provider source IDs remain audit evidence only, not provider-grade dedup identity. `providerStaticDisagreementCounts`, `providerStaticDisagreementGateCounts`, `providerStaticDisagreementClassificationCounts`, and `providerStaticDisagreementExamples` expose provider/static bundles whose primary URLs disagree, including current-vs-carried origin, source names, source IDs, URLs, URL hosts/prefixes, compact disagreement evidence, advisory classifications such as same job with different URLs, canonical/redirect URL, static parser URL variant, title/company collision, stale carried bundle, or manual review needed, plus row-level gate disposition and local review metadata when present. `providerStaticTitleCompanyCollisionCounts` and `providerStaticTitleCompanyCollisionExamples` separately expose all capped title/company collision blockers with shared-token, location, URL, and `collisionReviewHint` evidence so they are not hidden by the broader provider/static sample cap. Carried title/company collisions may also include `carriedLocationPollutionAudit`, `carriedLocationPollutionEvidence`, and aggregate `providerStaticTitleCompanyCollisionAuditCounts` so operators can distinguish real multi-location conflict from polluted carried location metadata such as role tokens that leaked into `locations`, from equivalent city-label variants backed by shared provider/static URL or identifier evidence, or from provider-identity-backed carried location conflicts where polluted labels coexist with multiple plausible carried locations; this is report-only and does not rewrite `jobs-unified.json`. `reviewQueueCounts`, `reviewQueueCauseCounts`, and `reviewQueue` provide capped, advisory samples and suspected root causes for operators to inspect before lifecycle UX or dedup behavior changes. `currentRunMergeExamples` is a separate capped surface for the latest dedup pass so fresh blockers are still visible even when carried examples dominate the broader advisory samples, and `currentRunMergeExamplesByReason` groups those samples into `secondaryKey`, `sparseIdentity`, `knownMirrorPair`, `primaryUrl`, and `unknown` buckets for current-run blocker triage. `dedupAuditGate` summarizes whether read-only lifecycle UX can proceed: current-run non-primary merges, unresolved current-run high-risk causes, and unresolved provider/static disagreement block readiness; carried historical source-bundle collisions and carried high-risk causes warn without automatically changing merge behavior. Narrow current-run `knownMirrorPair` merges are treated as reviewed-safe only for the observed `gracklehq` plus Guerrilla `gamesjobsdirect` mirror pattern; this is not a generic secondary-key relaxation. Carried provider/static title/company collisions audited as `carried_location_pollution`, `carried_location_variant`, or `carried_provider_identity_location_conflict`, carried reviewed-safe disagreements, and narrow carried auto-safe URL variants warn by default, while carried unresolved provider/static conflicts remain blocking until reviewed or revalidated. Cause classification distinguishes category/department buckets, open-application families, listing-page bundles, spreadsheet role buckets needing review, Google Sheets role-bucket audits needing review, non-provider URL identity needing review, parser/directory text pollution, provider/static disagreement, likely legitimate multi-role families, and unknown cases. These diagnostics do not change dedup decisions, lifecycle retention, source selection, or source-policy behavior.
- Manual dedup review actions: Admin may record local review state in `dedup-review-state.json` for provider/static disagreement rows surfaced through `dedupEvidence`. `reviewed_safe` downgrades that exact disagreement row from gate blocker to warning, while `confirmed_blocking` preserves blocker state and records operator review. Clearing the review restores default gate behavior. This local artifact is audit evidence only: it does not rewrite `jobs-unified.json`, does not change dedup merge rules, does not add lifecycle labels, and does not mutate registries, sync state, or `REDUNDANT_STATIC_IF_PROVIDER`.
- Read-only lifecycle UX: once `dedupAuditGate.lifecycleUxReady=true`, Jobs and Saved may show conservative lifecycle labels from the existing lifecycle/source-health evidence. `New` remains the user-seen badge on Jobs, not a pipeline lifecycle event. Row-level lifecycle evidence currently uses `lifecycleEvent` (`reappeared`, `preserved`, or empty) and `lifecycleReason` (`source_failed`, `source_skipped`, or empty). `Recently removed` still comes from `status="likely_removed"` plus `removedAt`. The first user-facing slice exposes Jobs filters for `Reappeared`, `Recently removed`, and `Preserved because source failed` only. `Preserved because source skipped` remains operational-only in v1. Saved reads these labels through a live overlay from `jobs-unified*.json` plus `jobs-lifecycle-state.json`, not by expanding persisted saved-job rows.
- Google Sheets generic role buckets: sparse/secondary dedup may enrich known variants, but Google Sheets rows with generic role/category titles such as `Product-management`, `Program-management`, `Programming`, or `Localization` are not weak-identity merged when both rows have different concrete primary URLs. Same-primary-URL merges still work, and provider/static sparse enrichment remains governed by the normal primary, secondary, social, and sparse identity rules. Guard-blocked attempts are reported as audit evidence only and do not create review actions.
- Source-policy recommendation export: completed fetches may update `source-policy-recommendations.json` in the active output directory. This generated review artifact keeps the latest 10 proposal observations per evaluated provider/static pair and can mark repeated safe evidence as `stable_safe_redundant`, but it does not apply recommendations, alter loader selection, mutate registries or sync state, or make any permanent source-policy change.
- Manual source-policy actions: Admin can record local review state in `source-policy-review-state.json` for evaluated provider/static recommendation pairs. Acknowledged, reviewed, and snoozed states are Admin/Ops visibility only. The only runtime override is `force_pause`, which conservatively pauses dynamic static suppression for that pair; clearing it returns to normal `staticSuppressionPolicy` behavior. There is no force-suppress action, no permanent redundancy rule, and no source row, tombstone, sync state, saved/local data, or `REDUNDANT_STATIC_IF_PROVIDER` mutation.
- Manual migration identity backfill: Admin may explicitly link an existing active/pending supported provider row to an existing static/generic source by writing `migrationSourceIdentity` and Admin-owned link metadata onto the provider row. This is reversible only for links owned by `admin_provider_link_backfill`, does not modify the static row, does not create a permanent redundancy rule, does not mutate `REDUNDANT_STATIC_IF_PROVIDER`, and has no force-suppress behavior. Admin UI controls expose one reviewed apply/clear action at a time; they do not auto-apply, bulk apply, or perform source cleanup.
- Browser fallback queue: Sources classified as `blocked_or_challenge`, `anti_bot_or_challenge`, `rate_limited`, or `needs_review` with `browserFallbackRecommended: true` (and adapter `scrapy_static`) are written to `jobs-browser-fallback-queue.json`. The next pipeline run uses that list as the scrapy_static registry and runs them with Scrapy-Playwright (`use_browser=True`).

### Discovery probe batches: what bounds a wave

Four properties of the probe wave are contracts rather than tuning knobs; each was bought with a false
failure, a starved host or a closed client.

**The deadline is sized for the work, not for one request.** `probe_row_timeout_units`
(`probe.py:892`) bounds what one candidate may legitimately spend, in units of `timeout_s`: an ordinary
adapter tries each probe URL once per timeout-retry attempt, and a Workday board with a listing URL
probes through one structured POST with `retries=2`, a 1 s backoff and its own timeout retry.
`run_bounded_probe_batch_async` multiplies that ceiling into
`row_work_s = requests_per_row × timeout_s`, then
`row_work_s × rows / effective_concurrency + row_work_s`. The probe-aware entry passes the wave's
maximum; the parameter defaults to 1, so a caller that knows nothing about probe rows keeps the
previous bound. Sized for a single request, the same wave completed 0 of 5 valid rows; sized for its
rows, 5 of 5. The cost is deliberate: a dripping row's cutoff grows from `timeout_s` to
`requests_per_row × timeout_s` — bounded, not unbounded.

**The deadline divides by the lanes the wave can actually use.** A candidate holds its family bucket
permit before a total permit, so a provider- or static-only wave runs at that family's cap, not at
`total`. `effective_concurrency` is `min(total, Σ min(family cap, rows in family), rows)`, because
dividing by `total` overstates realizable throughput and manufactures deadline failures on a
family-saturated wave.

**A host permit is taken before a total permit.** Both orderings complete the same work at the same
caps, but total-first lets one slow host's queue hold every total lane while fast hosts wait. On a
grouped fixture (one slow host at 0.2 s/job, three fast, `total_cap=6`, `per_host_cap=2`) fast-host
mean wall falls 0.819 s → 0.000 s under host-ready ordering while total wall stays ~1.24 s, because
the slow host still bounds it. That is fairness; no stage-level speedup is claimed for it.

**A batch retires its shared client only when nothing can still enter it.**
`_InFlightFetches.retire_when_idle(..., defer_if_pool_active=True)` defers the close while the count
is zero but a pool thread may be about to enter, so a fetch past its per-call bound no longer reads a
closed client. A genuinely idle batch still closes immediately; the force-close poll that follows
(100 ms) narrows the remaining window rather than eliminating it.

The receipts for all of this are projected, never re-derived: `probeLifecycle` and its sibling
`pageFetchLifecycle` are described in [`admin-bridge-api.md`](admin-bridge-api.md). Two rules are
easy to get wrong — a page batch has a **total** deadline, so `fetchesBoundedOut` is not a page-batch
signal, and a receipt counts at the worker's real enter and leave, so a cache hit is not a cancelled
fetch.

### Known unmeasured costs in the discovery lane

Recorded so a later pass neither re-derives them nor mistakes them for measured wins. **None is
authorized, scheduled or priced.**

| Cost | Where it is | What a claim needs first |
|---|---|---|
| Double serialization on every artifact write | `stamp_artifact_size` (`audit_ledger.py:140`) dumps the artifact to measure its bytes, then `save_json_atomic` serializes it again — one extra full pass per non-cache audit | a byte count that needs no full dump (an incremental serializer, or the writer's own size), proving the stamped value unchanged, then wall/CPU on an isolated large fixture |
| Compare-then-rewrite reads the whole artifact first | `save_json_atomic`'s plain-JSON branch loads and deep-compares the existing file before serializing: read and write both touch the whole artifact | evidence that the comparison protects a property a cheaper mtime/size/digest check cannot, with the no-op write kept for identical payloads |
| Whole-run TTL freshness | `run_directory_audit` reuses an artifact only when `artifact_is_fresh` (`audit_ledger.py:170`) passes for the entire run, so any staleness re-runs every stage — the only whole-run lever here | whether per-stage freshness is a valid contract at all; candidate identity, dedupe and summary aggregation may make a partial refresh incorrect, so this is a behaviour change needing its own review |

The first two sit under `save_json_atomic`, shared with the registry, runtime evidence and every
sidecar: a change there inherits the registry write-policy gates and must not be bundled with an
artifact-specific one. The per-poll `sha256` this inventory also carried is closed above 5 MiB by the
`stat` fingerprint ([`admin-bridge-api.md`](admin-bridge-api.md)); below that threshold the digest is
cheap enough to keep.

## Row-segment rehydration is fail-closed

Fetched rows are streamed to a sidecar instead of held in memory, and a carried seed is streamed
to `<output>.rows.jsonl.gz`. Rehydration joins those two segments and decides whether the run
succeeded, so both reads fail the run rather than returning a partial list. A malformed fetched
line, a fetched count that disagrees with what the writer appended (a truncated file), a damaged
seed sidecar, or a seed the run counted but the sidecar cannot reproduce all raise
`RowSegmentRehydrationError`. `run_pipeline` then writes its terminal failure report and
re-raises, so finalize never publishes a truncated feed and the previously published output stays
live. The fetched sidecar is deleted only after both segments verify and is retained on failure as
evidence; the next run truncates it before writing.

## Static source triage

- Preserve registry rows when a static source is no longer viable. Move unsupported static entries to hidden pending with an explicit `pendingReason` instead of deleting them.
- LinkedIn profile/search/post pages and generic third-party aggregators are not viable static career boards. They should stay out of default active fetches unless a supported provider/social adapter owns them.
- Provider-hosted pages should be migrated to an existing provider adapter only when the repo already supports that provider and the source row has enough local evidence to map it safely. Otherwise, hide the static row and document the unsupported provider family as future work.

### Page-controlled URL joins must go through `safe_page_urljoin`

`safe_page_urljoin` in `static_runtime_support.py` is the single guarded join helper for any href
that came out of a fetched page. A page-controlled href that cannot parse returns `""` and is
skipped like any non-link text. Apply it at **every** page-controlled seam: rendered cards,
`blizzard`, `frontier`, `nintendo_csod`, `ncsoft`, the runner, feed postings, and the
detail-heuristics filter's joins.

An unguarded `urljoin` on a page-controlled href raises `ValueError`, and the pipeline records
that exception as the source's **entire** failure — one poisoned link kills a healthy board. Real
carriers have been Zoho Recruit careers pages embedding unrendered template hrefs such as
``https://'+$ESAPI.encoder().encodeForHTMLAttribute(data['website'])+'`` (the brackets make
`urljoin` raise), and a board that is itself Zoho-backed inherits the same template. The URL
shapes that cannot parse are not links; they can never crash a source through these seams.

### The "Invalid IPv6 URL" failure class

A recurring `ValueError` surfaced on ~8 static sources whose URLs parse fine under stdlib
`urlsplit` and which probe healthy over plain HTTPS (Zwift 200s, Take-Two 200s). The exception is
raised **inside the fetch stack** — URL assembly or proxy/env handling — not by the sites, and not
by a malformed URL. One related variant reads `` 'cdn_template_directory' does not appear to be an
IPv4 or IPv6 address ``.

Treat it as a crash-path defect to be fixed at the seam (see `safe_page_urljoin` above), not as
evidence the boards are dead. Do not re-diagnose these boards as genuinely unreachable: spot-checks
against the live sites are what distinguish the two.

### A dead static row parks; it does not retry every run

Static listing rows use a longer repeated-failure gate than provider loaders
(`static_circuit_breaker_policy` in `src/jobs/state_source_records.py`): **6
consecutive failures, 7 days**. The provider values (3 failures, 180 min) suit a
loader whose failure is usually a throttle, but a static board that 404s or
redirects off-site is not fixed by a fetch 11 hours later. The 2026-12-09 run
(`fetch_a7225e7489`) is the measured case: 526 failed static rows, 494 of them at
6-10 consecutive failures, 23% of source worker time.

A parked row is never hidden. It is reported as `excluded` with
`circuit_breaker_active_until:<iso>`, exactly like a provider row. The configured
`--circuit-breaker-failures` / `--circuit-breaker-cooldown-minutes` stay a floor, so
a stricter policy wins and `0` still disables the gate. Manual recovery uses
`--ignore-circuit-breaker`.

Rows that already carry the failures before this policy ships can be stamped ahead
of the next run with `tools/park_static_failures.py` (dry run by default; `--apply`
requires `--expect-count`, and it backs up the state file first).

### Route truth: the EU Lever host and a custom-domain Teamtailor tenant

Two board routes are not derivable from the URL shape alone, and both were measured on
the 2026-12-09 repoint set.

- **Lever runs two deployments.** `jobs.eu.lever.co/<account>` is served by
  `api.eu.lever.co/v0/postings/<account>`, and `api.lever.co` answers 404 "Document not
  found" for the same account (Quantic Dream). `ats_signature_routing.lever_api_url`
  picks the host from the board URL, `coverage_verify.list_url_for` keeps a row's
  explicit `api_url` first, and `api.eu.lever.co` folds onto `jobs.eu.lever.co` in
  `coverage_board_identity`.
- **A Teamtailor custom domain does not name its tenant.** `careers.codewizards.io/jobs`
  is `codewizards.teamtailor.com`; reading the first path segment gave tenant `jobs`.
  The mapper accepts an explicit tenant and skips chrome segments, and
  `candidate_identities` folds the custom domain and the board subdomain into one board.
  The `/sources/manual` path routes the measured custom domains listed in
  `src/source_discovery/provider_inference.py`; a new custom domain is added to that
  measured table after its page proves the Teamtailor signature.

`coverage_verify` also proves a SmartRecruiters tenant exists before it trusts an empty
board: the API answers `200 []` for any company id, real or invented.

### The container registry write path

`tools/container_registry_slice.py --from-rows <proposed.json>` builds a slice from the
repoint rows and prints the plan. It adds through `POST /sources/manual`, checks the
returned adapter, tenant and primary endpoint against the planned route, and only then
calls `POST /registry/approve`. A mismatch is deleted and never approved. The plan counts
are gated with `--expect-additions` and `--expect-retirements`; the read-back checks exact
counts, `stateHash`, the visible route and `--expect-approved`. The plan prints the
app version and refuses any build below `MANUAL_ADD_FIX_VERSION`
(`tools/container_registry_routes.py`) when the slice needs route truth.
0.3.079 builds `api.lever.co` for an EU Lever board and adds a custom-domain
Teamtailor URL as `static`; the 0.3.079 route fix covers the static runner's
`extract_ats_route`, not the `/sources/manual` path this slice uses. The manual-add path
now resolves the EU Lever deployment and the measured Teamtailor custom domains, and
the fix ships in the release named by `MANUAL_ADD_FIX_VERSION`. Run the gate below on
that image before `--apply`.

Before `--apply`, run the gate. It starts the fix-version image by default; pass
`--image` to test another build:

```bash
python tools/phase1_route_truth_check.py \
  --rows _out/fetch_a7225e7489-repoint-proposed.json \
  --pull
```

It starts the image on a throwaway data directory and posts the plan's three
route-truth rows to `/sources/manual`, plus US Lever and canonical Teamtailor controls.
It checks each response with the same `route_problems` and source-id gates the apply
uses. It never mounts live `/data`, never approves a row, and never retires one. Exit 0
is the gate. On the 0.3.079 image the EU Lever probe returned `api.lever.co`, Codewizards
returned a static row, and Fingersoft returned the existing static row; the controls
passed. A tool-side or SQLite apply path would need its own route check.

The served `source-registry-*.json` files are a published export,
not a live backup; take a host-level `/data` backup before `--apply`.

### A zero-kept board gets a recheck window, not a retry every run

`no_jobs` is retryable, so a board that answered and kept nothing returned on every run —
227 of the 526 failed rows in `fetch_a7225e7489`. `apply_successful_source_state` stamps
`nextCheckAt` (7 days) on a zero-kept success, `apply_errored_source_state` clears it,
and the incremental decision returns `skip_fresh` with `no_jobs_recheck_due_later`. The
pipeline reports that as `excluded`, so the skip stays visible. Backfill existing rows
with `tools/park_static_failures.py --schedule-no-jobs`; list parked rows due for a
recheck with `--list-due --due-after-days 30`.

### A failure-class spike is named before 526 rows are read

`tools/fetch_failure_delta.py` counts `failureClass` on the failed rows only. A
successful zero-kept row carries `no_jobs` too, but it is a coverage result, not a
failure, so it is not counted. The first run records the baseline in
`_out/fetch-failure-class-history.json` without alarms. A later run prints `ALARM` when a
class doubles, or appears with at least 3 rows; `--fail-on-alarm` exits 1 for a gate.

`tools/coverage_scoreboard.py` ranks sources by kept openings across one or more
reports, names the sources that answered `ok` and kept zero in every report read, and
rolls the result up by adapter. It is read-only.

### Do not read `lastStatus: excluded` as "found nothing"

In `static_listing_flow._handle_skip_and_revalidation`, `excluded` means **not fetched this run** —
a cache `skip_fresh`/`cooldown_skip`, an HTTP 304, or `structured_migration_promoted`. It never
means the source yielded nothing. Corroborating tells for a non-fetch are `lastDurationMs: 0` and a
`lastFingerprint` equal to the SHA-1 of the empty string (`da39a3ee…`).

So neither `lastKeptCount: 0` nor a probe count of 0 is evidence of a collection failure, and a
same-host job-ish link count cannot settle it either — that counter is a heuristic that cannot tell
a posting from a category page, so it over-counts badly. **Only a real fetch settles what a source
collects**, and probe counts and actual collection have been observed to disagree. Isolate it:

```bash
python src/jobs_fetcher.py --only-sources static_source::<id> --ignore-circuit-breaker --force-refresh-all --output-dir <dir>
```

Omitting `--output-dir` writes stub state into live `data/`. Always isolate.

### A kept static board asks before it downloads

A static board that kept jobs and has not been read for the listing window (180 min) takes the cheap
question first: the flow sends a HEAD on the listing URL. The validator is usually already on the
row, because the full read stores the `ETag` / `Last-Modified` its own listing response carried —
so the board's first expired window can ask conditionally instead of spending that window on a
blind HEAD that could only learn a tag the read had already fetched. The HEAD still seeds
`lastHttpEtag` / `lastHttpLastModified` where a read learned nothing (a custom fetch seam, a
browser-rendered read, a board that publishes no validator). Either way later runs send
`If-None-Match` / `If-Modified-Since`, and a 304 completes the source as `excluded` with
`exclusionReason: cache_not_modified_304` — no listing fetch, parse, detail traversal or browser
fallback.

A board that kept **nothing** takes the same question once its empty window (12 h) has expired —
`cacheDecisionReason: static_empty_revalidate_due`. That cohort is roughly a third of summed fetch
duration, and a board with no jobs can only reproduce that zero by downloading the same document
again. Two conditions keep it honest: a board whose last run failed stays on `run_now`, because a
304 would clear the failure without ever fetching it, and a board with **no validator** must
already have met `DEFAULT_INCREMENTAL_EMPTY_SOURCE_MIN_ZERO_RUNS` zero-kept runs (one empty run is
not evidence, so that run still reads in full). A board whose own empty read stored a validator
already has that evidence: its first due check is a HEAD, and a 304 is the confirmation a second
full read would have bought, so it starts the empty window instead of being followed by that read.

A 304 refreshes the success clock, so an unchanged board waits out a window instead of re-asking on
the next run: `apply_excluded_source_state` matches the `cache_not_modified_304` spelling both flows
write, not just the bare `not_modified_304` token, and the reason stored on the row
(`not_modified_304`, then the skip's own `static_revalidated_fresh`) is what holds it. A board that
still has jobs sleeps for the listing window (180 min) as `static_revalidated_fresh`, then spends
one HEAD when that expires. A zero-kept board — one whose streak qualifies, or one whose probe
answered 304 — sleeps for its empty window (12 h) as `static_empty_fresh` instead; the zero streak
is what tells the two apart, because a 304 is not a zero read. Neither skip moves
`nextEligibleCheckAt` — a skip is not a check — so the window, not the run cadence, decides when
the probe happens. Plain freshness skips (`skip_fresh`, `cache_within_freshness_window`) still
leave the success clock alone.

**Skips are observable, not gated.** A skipped source reports its own decision (`skip_fresh`,
`cooldown_skip`, `skip_revalidate`), and `tools/coverage_drain.py` buckets it as `not_selected` —
deliberately separable from `fetched_empty`, so "never asked" is never confused with "asked and
empty". Nothing *fails* a run that skips sources, though: "every source runs every run" is met in
practice rather than enforced, and a full acceptance run holding it (2,056 of 2,056 resolved, zero
`excluded`, 2026-09-24) is an observation about that run, not a gate. A no-skip assertion in the
acceptance path is proposed and not scheduled; until one exists, read `not_selected` yourself before
quoting a run as complete.

**Multi-page boards ask per page.** A 304 on page 1 says nothing about the pages behind it, so a
board with more than one configured listing page stores one validator per page in
`lastHttpPageValidators` and probes each page on a due run with its own `ETag`/`Last-Modified`
(page 1 falls back to the singular pair a single-page board keeps); the source completes without
a read only when every page answers 304. A partial answer — one page 200s — falls through to the
full read, and still stores the tags the probe observed, so the changed page's new validator is
the one asked next time. The sweep stops at the first page that answers 200 **while holding a
validator**: the read is certain from then on, so the pages behind it are not asked and keep their
tags — a board whose page 2 always answers with a fresh ETag (measured on EA) pays for two HEADs,
not six, before its read. Retirement is per page: a page that answers 200 without a tag loses its
entry while the others keep theirs, and an errored page says nothing and keeps its stored tag.

A page with no validator cannot answer `If-None-Match`, but it can answer `If-Modified-Since`: the
sweep sends the clock of the read that is waiting to be replaced (`_read_clock_since`), so an
unchanged page still answers 304 and is skipped. The date is **ours**, not the server's — a request
header only, never stored as a validator, and a host that ignores it simply answers 200 and the page
is read as before. On the measured population 145 of 1 312 tagless pages (11%) answered 304 this
way; the rest answered 200, which is why this rides a HEAD the sweep was already going to spend and
does **not** justify giving a tagless board a probe of its own: as a new request it costs more than
the reads it avoids ([snapshot](snapshots/fetch-pipeline-revalidation-population-2026-10-25.md)).
Pages without a tag are therefore still swept at most once a week (`lastHttpPageSeedAt`), which
still discovers a board that starts publishing one; a multi-page read that sees a tagless page
starts that clock itself, because a HEAD over the same page could only rediscover what the read
just saw. A tagless board is read in full in between, as before. Static-asset URLs in a row's `pages` list
are filtered out before probing — the same filter the read applies — so a bundle URL cannot hold a
skip open forever. The map is bounded to 24 pages per source and survives the state whitelist; a
board that drops back to one page stores an empty map.

One shape deliberately keeps the full read:

- **`rendered_cards` hosts.** Their listing is a JS shell, so an unchanged document says nothing
  about the rows the page renders; a 304 would silently freeze them.

A board that publishes no validator still fetches in full, as does a multi-page board whose pages
have none to send. The same 200 also drops a validator the board stopped publishing. `apply_conditional_revalidate_result`, shared
by this flow and `provider_revalidate_not_modified`, copies the tags a probe response carries and,
on a 2xx that is not a 304, marks any tag it omitted with `clearHttpEtag` (or
`clearHttpLastModified`); `_copy_report_fields` then removes the stored value instead of retaining
it. A 304 is exempt because servers often echo no headers on one, and an errored probe says nothing
about the board's validators — so neither can retire a tag.

Static boards earn their validator from the read too. The cached fetch (`fetch_html_cached`) and
the runner's listing fetches take an optional `capture_headers` sink, and the flow records a 2xx's
tags through `apply_full_read_response_headers` for a single-page board's pair, and per page in
`lastHttpPageValidators` for a multi-page board. The async listing seam carries the sink in a
`RequestConfig`; a seam that does not declare one is called exactly as before and captures
nothing. Only configured listing pages are watched — a discovered pagination page or a detail
page is never asked conditionally. A read that observes a page without a tag retires that page's
entry (and page 1's singular pair) exactly like the 200 probe, while a page that did not answer
keeps the tag it had.

Provider feeds earn their validator from the full read too. Some publish `ETag` / `Last-Modified`
only on the GET that carries the rows, never on a conditional HEAD, so the tag that would enable
revalidation was previously discarded with the response body: such a feed could never satisfy
`provider_stable_revalidate` and re-read in full every stable window. `fetch_with_retries` now takes
an optional `capture_headers` sink, and each provider runner passes one and hands the captured
response to `apply_full_read_response_headers`, which records a 2xx's validators on the entry
report through the same `apply_conditional_revalidate_result` path the probe uses. A capture that
never happened — a custom fetcher seam or a test double — leaves the report untouched, so absence of
capture does not retire a stored tag. In a paginated JSON feed only the first response may set one:
a later page's tag describes that page, not the listing.

**A validator is asked about only while the server honours the question.** A server that holds
the document a tag identifies must answer 304; answering 200 while echoing that same tag is the
unambiguous opposite — the conditional header did nothing. `conditional_probe_ignored` recognises
exactly that shape, but one echo is only an observation: a CDN can answer a HEAD from a cache miss
and still echo the tag it holds. It is recorded as `httpProbeEchoAt` / `lastHttpProbeEchoAt`, and
only a **second consecutive ask** that echoes promotes it to the retirement stamp
(`lastHttpProbeIgnoredAt`); a changed copy or a 304 in between resets the streak. On the measured
population that is not academic: of 90 boards that echoed on the first ask, 14 answered 304 or a
changed tag on the next one, so a single observation would have written off boards that do honour
the header. A different tag is an honest
change and a tagless answer is ambiguous (many servers omit the header on a HEAD), so neither
retires anything. The date is evidence only when no tag was asked about:
`If-None-Match` and `If-Modified-Since` usually travel together, and a *different* ETag with an
unchanged `Last-Modified` is an ordinary edit inside one second, which the date cannot see — of 89
live probes that looked like echoes, 14 had exactly that shape, so the tag decides whenever one was
sent. Measured on the live population (941 boards holding a validator), asking each board twice with
the tag its own HEAD publishes: 76 (8.1%) echoed on both asks and so retire, and a due cycle then
skips 77 HEADs — the sweep stops at the first 200, so it is nearly always one page per board — about
37 s of request time at a 0.49 s mean. While the stamp is under a week old
(`probe_retirement_active`, `PROBE_RETIRE_RECHECK_S`), the static sweep starts no HEAD at all and
`provider_revalidate_not_modified` returns without one: the board is read directly, instead of
paying a request that can only answer 200. The verdict is board-level rather than per page because
one page that ignores the question already makes a 304 from every page impossible. It is also
reversible: a week later the question is asked once more, and a 304 clears the stamp
(`clearHttpProbeIgnored`) and gives the probe back, so a server that starts honouring the header
is never written off permanently.

**A validator that does not survive its own read is not a validator.** A board can answer the
question and still never 304: some recompute the tag per request — a session nonce, a compressed
copy's mtime — so the conditional HEAD's 200 carries one tag and the full read seconds later
carries another. The probe records the pair it saw (`httpProbeSentEtag` / `httpProbeEtag`, with
`httpProbeAsked` marking that a conditional question was asked at all), and
`apply_full_read_response_headers` compares it with the read's own capture — the one function the
static sweep and every provider adapter go through. Only a **third** value counts: two frontends
with different tags answer with the tag that was asked about and then do 304 from their other edge,
so retiring those would cost more reads than the HEAD it saves. As with an echo, one window is an
observation (`httpProbeUnstableAt` / `lastHttpProbeUnstableAt`) and a second consecutive one sets
the retirement stamp; a 304, a stable pair, or a read that publishes nothing clears the streak. On
the measured cohort of 84 pages that had answered 200 without echoing, 25 recompute their validator
per response — 22 a fresh tag every time, 3 a moving `Last-Modified` — which the retirement now
skips at about 17 s of HEADs per due cycle. The class's other 4 withhold the tag from HEAD
altogether (only their GET publishes one) and need a conditional read, not a retired probe.

`tests/test_provider_api_plugins.py` drives this end to end for Greenhouse: the full read stores the
GET's tag, the next decision inside the stable window comes back `provider_stable_revalidate`, and a
GET that stops publishing a tag marks it for removal. The same cycle can be run live against any
registered feed with
`python tools/provider_revalidation_smoke.py --adapter <adapter> --source <board>`, or across every
feed an adapter registers with `--all`, which classifies each feed and exits non-zero only for one
that publishes a validator and then answers the conditional probe with a body. Both write only
under `_out/`.

### CloakBrowser was evaluated and rejected — do not re-propose it

**Decision (product decision, 2026-10-01): reject. Do not revisit without new evidence.**

An enhanced-browser A/B design was carried for months behind a "parked, revisit if the pooled
browser fallback proves insufficient" status, which left it looking like an open question. It is
closed. CloakBrowser **increases failed sources**, which is disqualifying under the pooled
fallback's own quality checks — a fallback that turns passing sources into failing ones loses even
when it recovers some blocked pages. That is why the runtime repeatedly came back to stock
Playwright rather than carrying the integration.

I have no benchmark artifact for this verdict, so it is recorded as a product decision with its
reason rather than dressed up as a measurement. If someone later produces numbers, the decision is
what the numbers must beat.

Two constraints are durable regardless of that verdict:

- **Licensing forbids bundling.** The wrapper is MIT, but the compiled browser binary carries a
  separate Binary License that forbids redistribution, bundling, repackaging, or embedding in a
  third-party product without separate OEM/SaaS licensing. It could never ship in the portable
  ZIP even if it worked.
- **Scope is deliberately narrow.** If it is ever evaluated again, only existing browser-fallback
  lanes: admin source check, discovery browser recovery, static listing fallback, and the
  Scrapy-Playwright browser queue. Never provider APIs, ordinary HTTP fetches, dedup, no-openings
  evidence, saved jobs, or sync.

### JSON-LD blocks parse raw first

`parse_jobpostings_from_html` parses each `ld+json` block as raw text first and only
falls back to `html.unescape` when the raw block is not valid JSON; string values are
deep-unescaped once after parsing. Entity-encoded quotes (`&quot;`) in a description
therefore can no longer invalidate the block and push the row onto the URL-slug fallback,
which is how `8351271 …` titles once reached the feed. When the fallback is used, a
leading numeric id is stripped from the slug-derived title.

### Registry retirement rules

Two rules govern whether a source row may be removed, and both were learned by nearly getting the
wrong answer. `tools/coverage_drain.py` is what keeps them: the demotion provenance is pinned in
`tests/bridge/test_registry_conflict_demotion_provenance.py`, and the coverage reading that stops a
whole studio family being pruned is pinned in `tests/test_source_registry_preflight_board_coverage.py`.

**A demote reason decides staleness.** A row absent from the active set is only a *stale seed copy*
when the store demoted it for a superseded reason. Retry-state reasons mean the opposite — the row
is deliberately still retrying:

| Demote reason | Meaning | Disposition |
|---|---|---|
`registry_conflict_*_auto_demote` | parked loser of a reconciliation | prune where a live replacement is verified |
`sheet_directory` / `seed` / `provider_migration_candidate` | superseded | prune |
`fetch_failure_demote` | retry state | **keep** — a failed fetch is not a retirement |
`hidden:repeated_zero_jobs` | parked, deliberately retryable | **keep** |

**A conflict demotion can take out a whole studio family.** In one measured pass, 33 prune
candidates had *no* active row on any adapter, because the conflict demotion had removed their
entire studio family and left the studio with zero coverage — often as whole clusters of one board's
URL variants. Pruning those would have retired live studios on the strength of a stale seed copy.
The check that catches it is coverage, not provenance: **before pruning a row, confirm some other
active row covers that studio on some adapter.** A provider-backed row often qualifies even when its
canonical URL is the provider endpoint rather than the careers page, so a same-board URL check alone
undercounts the available replacement.

That asymmetry is also why a raw URL comparison misreads twins: a provider row's canonical URL never
equals the careers page it supersedes, so `www`/apex/`http`/`:443`/trailing-slash normalization is
necessary but not sufficient.

**A provider row replaces a static fallback only on delivery evidence.** Before an automation
removes or demotes an active static row, the replacement provider identity must show a real fetch:
`lastStatus: ok` with `lastKeptCount > 0`. `excluded`, cache skips, HTTP 304, and a zero-kept run are
no evidence — not disproof — and a probe `jobsFound` count never substitutes. The guard blocks with
`provider_missing_delivery_evidence` (`_has_delivery_evidence` in `registry_conflicts_row_core.py`).

### A narrower gate that empties out admits everything

`add_detail_link` is the detail predicate for the detail-traversal lane, but it is only a
*narrower*. `static_listing_runner.py` narrows to probable links **only when that set is
non-empty**, so an empty candidate set means every link passes through unfiltered.

This is why an under-reporting predicate can coexist with correct collection. The rendered-card
lane (`extract_rendered_card_jobs`) emits a job from a job-like anchor without consulting the detail
predicate at all, so a board can be fully collected while the probe's detail count reads zero — the
number is wrong without anything being lost.

Four lanes reach detail extraction, and a per-source opt-in reaches only two of them. Before
concluding that a missing count means missing jobs, identify which lane produced the rows and
whether it consults the predicate at all.

### Sheet adapters: candidate order decides the columns

Google Sheets can be fetched through several endpoints, and they are **not** equivalent.
`google_sheet_candidate_urls()` tries them in order: direct `export?format=csv`, then `gviz`, then
`pub`, then two `allorigins` mirrors.

`gviz` flattens a sheet's multi-row instruction block into the header row, producing headers like
`… Job Category` and `… Title`. A matcher that accepts the first header *containing* `job` then picks
`Job Category` as the title column and never reaches the real `Title` column — so source categories
(`Art`, `Design`, `Animation`, `Product-management`) get copied straight into `RawJob.title` and can
survive to the shipped feed. Direct export preserves the real header row.

Two rules follow, and both are structural rather than sheet-specific. They live in
`src/jobs/adapters/community/google_sheets.py` and are pinned by
`tests/test_jobs_fetcher_google_sheets.py`:

- **A non-empty parse is not a correct parse.** Judge candidates by parsed *shape*, not by whether
  they returned rows. Do not globally remove an endpoint either — some sheets only work through
  `gviz`.
- **Prefer an exact `title` / `job title` header, and treat `job category`, `overall category`,
  `company category`, `category`, and `function` as category candidates, not title candidates.**
  Support sheets whose real title header genuinely is `Job`. Guard the adjacent-column shape where
  `Job Category` is followed by `Title` and assert the title column wins.

A 401/403 is an answer, not a retry. `fetch_with_retries` takes `is_unauthorized_sheet_error` as
a non-retriable predicate, so that rung costs one request instead of three. Access denial is
endpoint-specific, not a verdict on the sheet: Google can answer 401 on `export?format=csv` while
`gviz` or `pub` returns 200 for the same public sheet (`google_sheets_1er2oaxo` does this). A
401/403 from `export` therefore ends only that rung and the ladder continues to `gviz` CSV (and
then `pub`). Only when all three direct endpoints (`export`, `gviz`, `pub`) refuse access does the
ladder stop, before the allorigins mirrors, because no proxy can add credentials.
`pub?output=csv` 401s for any sheet not published to the web, which is the normal state of a
link-shared sheet (the default jobs sheet returns 200 on export and gviz and 401 on pub), so its
401 ends only that rung.

A category-like listing title must not mask a specific detail-page title either. Static detail
fallback stays in scope for that, while preserving dead/no-openings detection before any repair.

### Redirect self-mappings must not cache as success

`PooledRedirectResolver` can store `original_url -> original_url` when resolution fails or times
out. Source-state seeding then treats that self-mapping as a cache hit, so a later run skips
retrying a redirect that is by then resolvable — and the board stays broken across runs with no error
surfacing. One observed default Sheets state held 465 such Grackle self-mappings.

Persist a redirect cache entry only when `resolved_url != original_url`. Track self-resolved and
failed redirects separately, retry stale self-mappings on later runs under bounded concurrency, and
keep the diagnostics additive (new counters belong in `docs/DATA_CONTRACT.md`).

## 2) Where Playwright is used

| Point | Location | When |
|-------|----------|------|
| Source check (admin) | `src/bridge/source_check_http.py` (`try_fetch_with_playwright`), `source_check_fetch.py` | Admin source check (`trigger_source_check`); optional browser fallback when HTTP fails or page is challenge-like. |
| Discovery probe | `src/source_discovery/probe.py` | Optional fallback for static / generic_static when probe fails with 403, timeout, or challenge-like response; concurrency limited. A candidate is probed through its provider endpoint first, then one sibling board-page URL built from the same provider key — and a `404`/`410` from the endpoint ends the probe for the adapters whose endpoint answers authoritatively (`_AUTHORITATIVE_BOARD_ENDPOINTS`: greenhouse, lever), because the sibling addresses the same board. Workable is excluded on a measured counterexample (its widget API 404s for a board the page still serves); timeouts, 403s and 5xx keep the sibling request. See [`snapshots/discovery-probe-board-absence-2026-10-12.md`](snapshots/discovery-probe-board-absence-2026-10-12.md). A URL that fails by **timing out** is retried once rather than on the shared ladder's twice (`probe.probe_timeout_attempts`), because a timeout spends a whole request budget per attempt — two waits plus backoff instead of three plus backoff is what a hanging board can cost its batch; 429/5xx/reset failures fail in milliseconds and keep the full ladder. See [`snapshots/discovery-probe-timeout-ladder-2026-10-12.md`](snapshots/discovery-probe-timeout-ladder-2026-10-12.md). A probe batch takes each candidate's **per-family permit before its place in the shared total** (`probe_concurrency_defaults`: total 40, static 16, provider 40, teamtailor 15), so a saturated family's queue cannot hold a lane another family could be using; measured on the audit's 3,038 candidates as **47.6 → 36.8 s** over three paired runs, with the provider family probing at 24.0 of its 40 permitted lanes instead of 20.1. See [`snapshots/discovery-probe-permit-order-2026-10-12.md`](snapshots/discovery-probe-permit-order-2026-10-12.md). |
| Static adapter listing | `src/jobs/adapters/static.py` (root surface) and `src/jobs/adapters/static_{runtime,listing,detail,sources}.py` | Optional fallback for the listing page only: on 403/timeout from `fetch_html_cached`, or when HTML looks like a JS shell and no job data is extracted; `try_playwright` is injected by pipeline when Playwright is available. |
| Scrapy-Playwright | `src/scrapers/runner.py`, `src/scrapers/spiders/generic_careers.py` | When scrapy_static sources are run from the browser queue, runner passes `use_browser=True`; if scrapy-playwright is installed, requests are handled by Playwright and the spider sets `meta["playwright"] = True`. If scrapy-playwright is missing, the source is refused as `browser_unavailable` with zero pages fetched, so it is never downloaded over plain HTTP. |

All Playwright use is optional: discovery and pipeline run without Playwright if it is not installed.

Direct job-link validation is a separate bounded path in `src/jobs/availability_validator.py`.
It follows safe public redirects, never authenticates, paces each domain, and treats 403/429,
anti-bot pages, timeouts, 5xx, and network failures as unknown. Definitive 404/410 or supported
provider closure signals may close only after direct enforcement is promoted. Ambiguous semantic
closure requires two matching checks at least 24 hours apart. A successful redirect or direct URL
that lands on an exact generic root, `/careers`, or `/jobs` page is ambiguous rather than proof that
the original detail posting is live. Provider/detail pages require a provider-family application
action tied to the checked posting; global apply text and unrelated recommended-job actions are not
live evidence. Bounded
JSON-LD is parsed structurally: a `JobPosting` token alone is never live evidence, and structured
evidence must match the checked posting by canonical URL or `@id` and be non-expired. Browser
fallback uses the identical classifier. The default rollout is shadow mode;
set `BALUFFO_AVAILABILITY_DIRECT_ENFORCE=1` only after the reviewed promotion gate is satisfied.

Finalization now publishes five explicit indeterminate phases before starting their work:
`deduplicating`, `reconciling_identities`, `applying_lifecycle`, `running_quality_audits`, and
`writing_outputs`. A bounded heartbeat keeps active task evidence fresh during long synchronous
phases, and completed reports retain per-phase elapsed milliseconds without fabricating progress or
an ETA. The identity phase uses only exact current canonical URL fingerprints and unambiguous source
IDs. Contaminated one-to-many legacy identities are split into URL-backed identities and recorded in
the private bounded quarantine; their lifecycle evidence is not guessed onto replacements. Carried
monitorable seed rows are initialized with unknown `carried_seed` evidence without refreshing their
seen timestamps or counting as observations. The final feed-integrity gate rejects any monitorable
row missing availability state/evidence or any identity spanning multiple URL fingerprints.

## 3) Before and after job count comparison

To see how much the job count changed after scraping improvements:

1. Total public jobs: `data/jobs-unified-light.json` - count the top-level array length (or `keptCount` / output count from the pipeline summary).
2. Browser fallback queue size: `data/jobs-browser-fallback-queue.json` - number of unique canonical pages (queue rows), not source rows; one source can contribute several pages.
3. Per-source status: `data/jobs-fetch-report.json` - for each source: `status`, `fetchedCount`, `keptCount`, `classification`, `error`. Compare counts of `blocked_or_challenge`, `needs_review`, and `ok` / `ok_with_jobs` before and after.
4. Discovery: `data/source-discovery-report.json` - `summary.lossAccounting`, probe failed / low_evidence_skipped; Playwright probe fallback aims to reduce those.

Suggested comparison:

- Before a run: note `len(jobs-unified-light.json)`, the size of `jobs-browser-fallback-queue.json`, and the number of sources with `classification` in `{blocked_or_challenge, anti_bot_or_challenge, rate_limited, needs_review}` in the last fetch report.
- After a run (with Playwright fallbacks and Scrapy-Playwright enabled): compare the same metrics. Higher unified count, a smaller browser queue, and fewer blocked / needs_review sources indicate improvement.

See also: `docs/DATA_CONTRACT.md` for report shapes and `docs/architecture-ai-map.md` for static adapter and Scrapy path. Saved jobs, local-user data, and active bridge/frontend payload fields remain compatibility boundaries. Internal jobs-fetcher shims such as `state_source_state.py` are not stable product surfaces; simplify, collapse, or delete them when a slice updates callers and keeps current fetch/report behavior covered by tests. (`pipeline_runtime.py`, `static_helpers.py`, `src/jobs/common/contracts.py`, and `src/jobs/reporting.py` have already been removed.)

## 4) Running the pipeline

- Recommended (full fetcher): From repo root, set `PYTHONPATH` to the repo root and run the jobs fetcher module:
  `python src/jobs_fetcher.py` (optionally with `--ignore-circuit-breaker`). This runs all default source loaders including static and scrapy_static.
- npm script: `npm run dev:pipeline` runs the current `src/jobs/pipeline.py` entrypoint with `PYTHONPATH` set to the current directory so that `src` resolves; runtime setup, source execution, task-state helpers, and late-stage report assembly are internal jobs-fetcher implementation details that may be collapsed when the replacement keeps the same active fetch behavior.
- Isolation: every fetch probe writes into `--output-dir _out/coverage/<slice>`, and discovery runs set `BALUFFO_DATA_DIR`; omitting both writes stub state into the checkout's `data/`. The portable install's data root is read-only evidence — inspect its reports and feeds, never aim repo fetch tooling at it. After a test run, `git status data/` must show no `gameprog-*`, `gamesmap-*`, or `*-discovery-audit.json` artifacts.
- Shipped-artifact gate: after a full run, validate the generated feed with `python scripts/jobs_artifact_quality_gate.py <output-dir> --json`. The gate blocks exact source-category titles such as `Art` and `Design`, blocks high-confidence non-city values that would pollute the City dropdown, warns on structured compound city labels that are display-only and cannot be split into same-country city options, blocks `Unknown company` rows when strong company evidence still exists on the resolved link or same Grackle bundle, and downgrades generic-host survivors to warnings with examples.

## 5) Runtime evidence soak report

Use the source-policy soak report after normal discovery/fetch/Admin usage to summarize whether provider migration, provider coverage, dynamic static suppression, overlap audit, recommendations, review overrides, backup portability, and source-sync cleanliness still agree:

```bash
python scripts/source_policy_soak_report.py --data-dir data --out-dir _out
```

To include an explicit desktop backup payload in the portability check:

```bash
python scripts/source_policy_soak_report.py --data-dir data --out-dir _out --backup-payload path/to/baluffo-backup.json
```

The command writes `_out/source-policy-soak-report.json` and `_out/source-policy-soak-report.md`. It is read-only outside `_out/`: it does not run fetch/discovery, apply recommendations, change loader selection, mutate registries, mutate `REDUNDANT_STATIC_IF_PROVIDER`, or source-sync local review state. Missing first-run artifacts are reported as warnings instead of failures. Failed status is reserved for contract violations such as source-policy review state or recommendation payloads appearing in `source-sync.json`.

The report also includes provider migration activation diagnostics: advisory action counts, staged and pending provider-migration candidates, fetched/validated pending candidates, duplicate/unsupported/insufficient/probe buckets, and active providers that lack `migrationSourceIdentity`. Activation gates are warnings only; they explain why provider staging or validation is dormant without changing runtime suppression, source sync, or registry behavior.

Provider migration staging records blocker diagnostics for every evaluated advisory candidate. Discovery reports expose stageable/staged/skipped counts, blocker buckets such as duplicate active/pending provider, unsupported provider, insufficient evidence, needs probe, provider-row build failure, identity collision, and adapter mismatch, plus compact blocker examples. Strong provider evidence from static-like rows can stage a provider candidate into pending review, but this remains non-destructive: it does not auto-promote, delete, hide, reject, demote, tombstone, mutate static rows, mutate `REDUNDANT_STATIC_IF_PROVIDER`, or apply source-policy cleanup.

The soak report also includes read-only `providerCoverageGaps` buckets for unsupported provider detections, provider-shaped rows that need probing, staged provider candidates without fetch evidence, fetched-but-not-validated candidates, successful provider fetches missing `migrationSourceIdentity`, and active static rows that remain unsuppressed despite validated provider evidence. The section is advisory only and does not change source rows, loader selection, source sync, provider validation, dynamic suppression, or `REDUNDANT_STATIC_IF_PROVIDER`. For the operator workflow behind these buckets see [`source-policy-runbook.md`](source-policy-runbook.md) and [`adapter-plugin-inventory.md`](adapter-plugin-inventory.md); the historical provider-coverage plan is archived at [`archive/provider-discovery-coverage-gap-plan.md`](archive/provider-discovery-coverage-gap-plan.md).

Coverage-improvement follow-ups are recorded as dated evidence under
[`snapshots/`](snapshots/) and [`notes/`](notes/) rather than in a standing plan — see
[`DOCS_WORKFLOW.md`](DOCS_WORKFLOW.md) for why plans are temporary ledgers.

The soak report also includes provider coverage link backfill diagnostics. These identify active provider rows that lack `migrationSourceIdentity` but appear to cover static/generic sources through exact redundant-static rules or provider-migration advisory evidence. Ambiguous matches are grouped by provider with each candidate static URL, host, match reason, confidence, blocker, registry state, and source-state history so review can see why a single static source was or was not selected. Exact provider-migration advisory identity remains the strongest disambiguator; source-state history can only resolve a link when one active, non-hidden, non-duplicate static has useful successful history and alternatives are weaker pending/hidden/duplicate/no-history rows. The report can also resolve safe registry-backed ambiguity by preferring real static registry rows over provider-shaped rows, active static rows over pending rows for the same normalized URL, and static rows with positive source-state history over no-history alternatives. Provider-shaped self-links remain non-actionable diagnostics and do not drive `resolve_link_ambiguity` by themselves. Company-name-only matches are intentionally ignored, and host-only matches without provider-id/rule evidence remain diagnostic. Medium-confidence source-state links are emitted as review-only `needs_review` candidates with an `apiEligible` flag and a ready `apply_migration_identity_link` payload for deliberate manual use; high-confidence exact links keep `backfill_migration_identity_candidate`. The report section is advisory only: it may show high-confidence backfill candidates, source-state-resolved medium-confidence candidates, ambiguous static matches, and blocker examples, but it never calls the API, writes `migrationSourceIdentity`, or changes registry rows.

Admin can expose those review candidates in the Source Policy Review panel and apply or clear one migration identity link at a time through the explicit migration-link bridge action. Medium-confidence candidates require human judgment before applying. The action writes only admin-owned link metadata to the selected provider row, and clear removes only links owned by `admin_provider_link_backfill`; static rows remain unchanged. Admin also keeps linked migration identities visible from current active/pending provider registry state, even when a fresh soak report has moved them out of review candidates and into already-linked evidence, so an admin-owned link remains clearable. One validated provider fetch may not be enough for suppression: dynamic static suppression still requires repeated successful provider fetches. There is no bulk apply, no auto apply, no force-suppress action, no permanent redundancy rule, and no delete/hide/reject/demote/tombstone behavior.

To validate the consecutive-success path manually without waiting for the normal freshness window, apply one reviewed migration identity link, then run two provider-refreshing fetches with the existing force-refresh flag before the soak report:

```bash
python src/jobs_fetcher.py --force-refresh-all --include-linked-static-validation
python src/jobs_fetcher.py --force-refresh-all --include-linked-static-validation
python scripts/source_policy_soak_report.py --data-dir data --out-dir _out
```

Use this only as an operator validation path. It does not lower the runtime threshold, does not make cache skips count as successes, does not mutate registry rows or `REDUNDANT_STATIC_IF_PROVIDER`, and does not change normal default fetch behavior.

For the operator checklist that ties discovery, fetch, soak, Admin migration-link review, forced-refresh validation, source-sync cleanliness, and release-readiness checks together, use [`source-policy-runbook.md`](source-policy-runbook.md).
