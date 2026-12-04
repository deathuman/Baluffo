# Fetcher Runtime and Admin Contracts

> - **Status:** Active
> - **Use this when:** changing jobs fetcher CLI flags, admin fetch presets, runtime files, or source-state and circuit-breaker behavior
> - **Canonical for:** fetcher runtime options, admin preset wiring, and fetch-run artifacts consumed by admin flows
> - **Not canonical for:** full jobs pipeline ownership or broad testing strategy
> - **Then inspect:** `src/jobs_fetcher.py`, `src/jobs/fetcher_compat_{exports,runtime}.py`, `src/jobs/pipeline*.py`, `src/jobs/state*.py`, and [`testing.md`](testing.md)
> - **Last updated:** 2026-12-02 (loss funnel and preserved run identity)

## CLI runtime options

- `--max-workers` (default `16`): max concurrent source loaders.
- `--max-per-domain` (default `3`): max concurrent requests per host for the regular fetch limiter. Static fetches use a separate fixed gate of `6` per host (`DEFAULT_STATIC_FETCH_MAX_PER_DOMAIN`), so this flag does not narrow them.
- `--fetch-strategy` (default `auto`): accepted transport preference (`auto`, `http`, `browser`); in this runtime `browser` still uses the HTTP path, with Playwright reached through the browser-fallback policy below.
- `--adapter-http-concurrency` (default `48`): async HTTP client connection pool size.
- `--static-detail-concurrency` (default `10`): static detail-page fetch concurrency per source before per-domain limiting.
- `--skip-successful-sources`: incremental mode, skips sources recently successful within TTL.
- `--source-ttl-minutes` (default `360`): TTL window for incremental skip.
- `--respect-source-cadence`: applies hot/cold cadence skip based on source-state recency.
- `--hot-source-cadence-minutes` (default `15`): cadence for recently changed sources.
- `--cold-source-cadence-minutes` (default `60`): cadence for stable sources.
- `--only-sources`: comma-separated list of source loader names to run.
- `--no-seed-existing-output`: for targeted `--only-sources` runs, prevents carrying existing output into the new feed. This is required for first-run sheet bootstrap staging.
- `--no-preserve-previous-on-empty`: do not preserve previous output if the current run yields no jobs.
- `--force-refresh-all`: bypass incremental freshness skips and source revalidation so all sources run fully.
- `--google-sheets-redirect-concurrency`: max concurrent redirect resolutions for supported Google Sheets redirect links.
- `--circuit-breaker-failures` (default `3`): consecutive failures to trigger quarantine.
- `--circuit-breaker-zero-kept` (default `3`): consecutive zero-kept runs required before a source is temporarily quarantined.
- `--browser-fallback-max-workers`: max concurrent browser fallback workers; defaults to `--max-workers` when omitted, and `0` disables the Playwright browser fallback pool entirely.
- `--circuit-breaker-cooldown-minutes` (default `180`): quarantine duration.
- `--browser-fallback-cooldown-minutes` (default `30`): short-lived cooldown applied after an environment-level Playwright/browser failure. The run starts with a browser preflight: one health probe, retried once. A rendering probe clears a cooldown carried in from an earlier run; two failures set `runtime.browserFallbackEnvironmentBlocked` and make both browser lanes return an environment-blocked error without touching the pool or breaker, so the rest of the run spends no cooldown refusals. During a run, a refused fallback call still triggers a browser health probe at most once every `60s`, and a probe that renders clears the cooldown so that same call is retried. A browser that stays broken is therefore relaunched at most once a minute, and the end-of-run probe still runs and writes `runtime.browserFallbackHealth`. Separately, a death-marked fetch spends one immediate health probe after its replacement launches (one recovery probe per pool run); if that probe still cannot render, the fetch returns the environment error immediately without spending the second relaunch, and a successful acquisition resets the two-relaunch death budget so two early deaths do not close the lane for the rest of the run.
- `--ignore-circuit-breaker`: force run quarantined sources.
- `--social-enabled`: include social-source loaders (Reddit/X/Mastodon) in this run.
- `--social-config-path`: path to social source config JSON.
- `--social-lookback-minutes` (default `30`): recency window used by social source polling.
- `--quiet`: suppress per-source progress logs.
- Exit codes and the terminal line: a completed run prints `Jobs fetch completed. ...` and exits `0`; a run that finishes with no output (or an invalid `--only-sources` selection) exits `2`; a run that raises prints one `Jobs fetch failed. Error code: ... Published output preserved: ... Report: ...` line and exits `1` instead of ending in a bare traceback. `Published output preserved: yes` means the persisted failure report's `summary.publishedOutputUnchanged` is true; `unknown` means the report could not be written. A failed run that left the feed untouched also names the run whose output it kept (`summary.preservedRunId` with its started/finished times), so the next run can still say whose feed it carried forward.

## Source scheduling

- Loaders are **submitted** longest-expected-work first, using the previous run's `lastDurationMs` plus `lastDetailPagesVisited * 25` from source state. **Results are appended** in the canonical selection order, which is what dedup first-wins sees; scheduling must never change which duplicate payload survives a merge.
- The schedule is why a known-slow board starts at t=0 rather than after every static source: the 2026-10-23 full run spent its final 4.4 min on `workday_sources` (277 s) and `gracklehq` (250 s) with only 2–3 of 12 lanes busy, because they had been queued behind all 2,508 static sources.
- A result that arrives out of canonical order is buffered until its turn. The buffer is capped at `max(256, maxWorkers * 16)`; past the cap the lowest buffered index is appended early, which is the only path where append order can deviate.
- Static sources carry a per-source time budget (`static_source_time_budget_s`, 90 s by default). The budget is checked before each listing page batch and each rendered-card detail verification; exceeding it ends that lane and records `time_budget_exceeded` instead of letting one board run multiple times its allowance. Discovered pagination can add a bounded extension to the deadline. The same absolute deadline is passed through retries and static page batches, and each HTTP request has a hard total timeout, so a socket that trickles data cannot re-arm its read timeout indefinitely. Every hard-deadline exit — request deadline, page-batch deadline, or the budget guard — records a deadline error in the source report: the canonical `time_budget_exceeded` token for the request/page-batch caps, and the existing `time budget exceeded (Ns)` message for the source budget. The additive `deadlineKind` field names the clock that fired (`request_cap`, `source_budget`, or `batch_deadline`), so the deadline stays attributable in a live run. The same clock is handed into the rendered-card parse itself (`extract_rendered_card_jobs`), because a pure parse has no network to interrupt: a block above 200 KB is a page wrapper rather than a card, so each anchor is read from a bounded 2 KB window around it (wide enough to keep the sibling markup that usually carries a card's title or location), a block's text lines are derived once per block instead of once per anchor, and the anchor loop raises `time_budget_exceeded` at the deadline. Without that, one 7.78 MB detail page (a 6.58 MB block holding 6,065 anchors) held a live run for 3,999,782 ms — and a later one for 15.6 M ms — against the 90 s budget, while `listingFetch` stayed at 1.3 s and no browser fallback or retry ran. A separate failure-only budget (`static_failure_budget_s`, 60 s by default) bounds failed attempts while the source has kept no jobs; it is not part of the source deadline and stops applying once the source has kept a job.
- Above every adapter budget, the fetch stage enforces a last-resort per-source ceiling (`BALUFFO_FETCH_SOURCE_CEILING_S`, 900 s by default; `0` disables it). A source whose loader has not returned inside that wall clock is abandoned and recorded as `status: error` with `classification: timeout`, `failureBucket: timeout` and `deadlineKind: source_ceiling`, so one wedged page cannot hold a 2,036-source run open. This is abandonment, not cancellation: Python cannot kill the daemon worker, so a CPU-bound loader may keep running and its late result is dropped. It receives a per-source snapshot of source state rather than the shared mapping, so a late state write cannot reach the persisted rows; once the ceiling marker is set, its late progress, heartbeat, and gate-wait bookkeeping are ignored. Source-state persistence still applies only the canonical reports completed in the run. The source keeps its slot — the timeout report is appended in canonical order and counts as completed.

### Redirect hops and the source budget

- A static redirect continues the same source attempt; it does not start a new budget. The shared fetch request carries one absolute `source_deadline_monotonic`, and the ordinary hop chain and cookie-jar retry lane pass that clock into every hop and retry rather than resetting to the configured per-request timeout.
- The ordinary chain is capped at four HTTP requests: the initial read plus at most three redirects. A loop or a further redirect is reported as a redirect-chain failure. The opt-in cookie-jar retry lane is separate and capped at six attempts.
- A hop may start only while at least `1 s` remains. Its timeout is capped by the remaining source clock — the ordinary retry loop carries the exact fractional remainder, while the cookie-jar lane rounds the remainder up to a whole second — so time spent on a slow first hop leaves less for the redirect target. If the first hop leaves less than `1 s`, the target is refused before a request is made.
- Redirect work therefore counts against the same source start, including redirect handling and the target read. A cached redirect target may still return without another request.
- Deadline attribution is unchanged across hops: the source report keeps the canonical `time_budget_exceeded` token for request/page-batch caps (or `time budget exceeded (Ns)` for the source budget), while `deadlineKind` names the clock that fired. The real-socket coverage lives in `tests/jobs_static/test_static_trickle_deadline.py`.

## Admin presets (`/tasks/run-fetcher`)

- `default`: full run with explicit runtime defaults.
- `incremental`: enables `--skip-successful-sources` and sets the TTL window.
- `retry_failed`: resolves failed sources from latest report, keeps deterministic ordering, filters unknown source names, and drops rows whose `failureClass` is deterministic — `dead_board` (404/410), `site_changed`, `redirect_loop`, `invalid_url` and `ats_misregistered` reproduce the same outcome on a re-run, so queueing them only inflates the failure count. `blocked`, `rate_limited`, `timeout`, `network`, `server_error`, `no_jobs` and unclassified rows stay in the list. It writes the filtered list newline-delimited to `.jobs-fetch-retry-sources.txt` beside the fetch report, and runs with `--ignore-circuit-breaker` plus `--only-sources-file` when the report has failed sources. The names are never joined into argv: a full-catalogue retry is ~38k characters, past the Windows 32,767-character CreateProcess limit, where the launch died with `[WinError 206]`. The fetcher fails the run if the file is missing or lists nothing rather than silently widening to every source.
- `force_full`: full run with `--ignore-circuit-breaker`.
- `uncapped`: aggressive admin run that bypasses freshness skips, cadence skips, and circuit-breaker quarantine and avoids admin-imposed source/concurrency narrowing while still keeping hard transport safety.

Quiet mode is never implicit in a preset: `--quiet` is passed only when the request payload sets `quiet: true`.

A fetch launch that fails before the child starts records `terminal_reason: launch_failed` and writes the failure shell to `jobs-fetch-report.launch-failure.json`. `jobs-fetch-report.json` is restored to the last good report, so a failed launch cannot replace published fetch evidence with a one-source stub that hides the real sources and failures.

Bridge defaults:

- Bridge-started fetch runs use the same runtime defaults as direct CLI fetches:
  - `--max-workers 16`
  - `--max-per-domain 3`
  - `--adapter-http-concurrency 48`
- The 12 → 16 fetch-worker default came from a 2026-10-23 A/B on a fixed 200-source sample: the same boards at 12 workers took 222 s and 207 s wall, at 16 took 181 s and 183 s, with failed sources flat at 36–37. 24 workers regressed to 221 s because per-source work doubled (2129 s → 4748 s) as a handful of boards spiralled to 100 s+; 16 is also the ceiling the bridge payload already accepts, so no clamp changed.
- Container bridge-started fetch runs use more conservative defaults to keep the raw-LAN UI responsive during active fetch work:
  - `--max-workers 4`
  - `--max-per-domain 2`
  - `--adapter-http-concurrency 16`
  - `--static-detail-concurrency 4`
- Container pipeline-launched fetch is a separate bounded throughput profile for the full Jobs pipeline only:
  - `BALUFFO_CONTAINER_PIPELINE_FETCH_MAX_WORKERS` defaults to `12` and is clamped to `1..12`
  - `BALUFFO_CONTAINER_PIPELINE_BROWSER_FALLBACK_MAX_WORKERS` defaults to `4` and is clamped to `0..6`; `0` disables Playwright browser fallback for this container pipeline fetch profile.
  - `--max-per-domain 3`
  - `--adapter-http-concurrency min(maxWorkers * 4, 32)`
  - `--static-detail-concurrency 6`
  - manual fetch defaults and desktop defaults are not changed by this pipeline profile.
- The `uncapped` preset remains intentionally aggressive in container mode (`--max-workers 50`, `--max-per-domain 5`, `--adapter-http-concurrency 48`, and default static detail concurrency).
- Bridge-started fetch runs include `--social-enabled` by default unless `socialEnabled: false` is passed.
- Jobs page `Run Discovery + Fetch + Sync` uses the pipeline profile in container mode; Admin `Run Jobs Fetcher` uses the regular bridge defaults unless the request payload overrides them.
- `POST /tasks/run-jobs-bootstrap` is not a normal fetch preset. It is a first-run/retry bootstrap route that runs only `google_sheets`, `google_sheets_1er2oaxo`, and `google_sheets_1mvqhxat` into a private staging directory with no existing-output seed, no preserve-on-empty, forced refresh, circuit breaker ignored, and social disabled. It promotes private full JSON, public light/startup projections, and the report only when at least one sheet succeeds and output count is non-zero.

Optional overrides:

- `maxWorkers`
- `maxPerDomain`
- `fetchStrategy`
- `adapterHttpConcurrency`
- `staticDetailConcurrency`
- `sourceTtlMinutes`
- `respectSourceCadence`
- `hotSourceCadenceMinutes`
- `coldSourceCadenceMinutes`
- `circuitBreakerFailures`
- `circuitBreakerCooldownMinutes`
- `skipSuccessfulSources`
- `ignoreCircuitBreaker`
- `socialEnabled`
- `browserFallbackMaxWorkers`
- `browserFallbackCooldownMinutes`
- `quiet`
- `onlySources` (array)

## Runtime files consumed by admin

- `data/jobs-fetch-report.json`
  - contract keys: `runtime`, `summary`, `sources`.
  - includes output file paths under `outputs`.
  - **Fetch count semantics:** `summary.rawFetched` is adapter rows read before validation. `summary.rawKeptCount` (alias `summary.sourceKeptCount`) is rows kept from this run's sources; the per-source `keptCount` is the same measure for one source. `summary.canonicalKept` is the pre-dedup canonical pool, which can also include `summary.seededCanonicalCount` carried/seeded rows from existing output. During an active fetch, `taskProgress.counts.outputCount` is the running total (seeded rows plus rows kept from sources so far) and carries `outputBasis: "raw_kept"`; `rawKeptCount` (alias `sourceKeptCount`) excludes `seededCanonicalCount`, so an untouched seeded run reports 0 source-kept rows instead of claiming the carried rows. The active summary and taskProgress counts carry the same split and `outputBasis: "raw_kept"` and publish no `finalOutput` alias (active shapers strip any legacy final alias from both copies), so an active run cannot be mistaken for a deduplicated final. The deduplicated answer exists only in the terminal report. Terminal `summary.outputCount`, `summary.finalOutput`, and `summary.uniqueOutputCount` are deduplicated published rows, with `outputBasis: "deduplicated"`; `summary.dedupMerged` (also `mergedCount`) is how many rows dedup removed. Never compare raw kept rows and deduplicated output as the same number: live surfaces label them `raw kept N (pre-dedup)` and `final output M (deduped)`, and add `+ S seeded` when the canonical pool carries seeded rows. The compact summary sidecar carries `rawKeptCount`/`sourceKeptCount`, `canonicalKept`, `seededCanonicalCount`, and `outputCount`/`finalOutput` so a terminal view can show both. It also carries the loss funnel — `rawFetched`, `canonicalDropped` (`rawFetched - rawKeptCount`, rows this run's own sources dropped before canonicalization, so seeded rows never inflate it), `excludedSources`, `skippedSources` (excluded sources that name an exclusion reason, a subset of `excludedSources`), `cacheSkippedCount`, `revalidatedCount`, `notModifiedCount` — and the preserve state: `preservedPreviousOutput` plus `preservedRunId`/`preservedRunStartedAt`/`preservedRunFinishedAt`, which name the run whose published output an empty run kept. Those identity keys are empty on a run that preserved nothing, and an unknown/older preserved chain leaves them empty rather than naming the empty run. The identity is captured before a new run's progress writer replaces the previous report; when that report is already an unfinished bridge-launch shell or a failed/canceled/aborted run, the previous terminal success sidecar supplies the publisher instead, and a failed, canceled or unfinished sidecar yields an unknown identity. The CLI success line prints the same funnel (`F fetched rows, D dropped rows, K raw kept ... before dedup; M merged`), `Excluded sources: E, of which S skipped`, and `Preserved previous output: yes (run <id> started <at>)|no|unknown`, so a run that fetched nothing but kept an older feed names that feed's run. Final output resolves to the first positive `finalOutputCount`, `finalOutput`, or `uniqueOutputCount`, then to a terminal `outputCount` only when the payload does not declare `outputBasis: raw_kept`; a raw-basis payload with no final alias keeps its raw count and publishes no final output (a legacy `outputCount` 12 beside `finalOutputCount` 9 resolves to 9). At terminal closeout the task artifact is written from the report's terminal `taskProgress`, so it carries the final deduplicated counts and the completed phase; artifacts written by older builds may still carry the raw `taskProgress.counts.outputCount` with `outputBasis: "raw_kept"`, in which case the terminal live projection and the report remain the source of deduplicated `outputCount`/`finalOutput`.
  - `data/jobs-fetch-report-summary.json` is the bounded hot-summary sidecar for Admin active/final polling. The live copy is owned solely by the task-state writer: every live task-state write (phase change or 5 s cadence) emits it, while the setup/prep and progress-report writers do not. It is also refreshed at terminal closeout and once beside a promoted bootstrap report (so the start after a fresh-install bootstrap reads the sidecar instead of parsing the full report). The live task-state writer and terminal finalize publish the source count only as `taskProgress.counts.sourceCount`; compact sidecar/response views project it to top-level `sourceCount` and `summary.sourceCount` rather than re-deriving it from summary, source-health or source-row data. A present canonical count, including zero, is authoritative; only count-free legacy payloads may use their summary copy. It must stay compact enough for `/ops/fetch-report?view=summary`, `/ops/fetch-report?view=live`, `/ops/task-live/fetch?view=summary`, and `/ops/task-state?view=summary` to avoid request-time parsing of a multi-MiB full report.
  - `runtime.phaseTimings` is an additive list of the child phases around the per-source stage timings: `setup`, `executing_sources`, `merging_results` (finalize and writes are not bracketed yet and are the remainder of the wall clock). Each entry carries `phase`, `durationMs`, and, where the platform reports process CPU, `cpuSeconds`. It exists to explain the wall clock the workers did not spend inside a source; per-source `stageTimingsMs` remains the attribution for the rest.
  - `runtime.setupTiming` is an additive compact diagnostic for the pre-source setup window. It includes `totalSetupMs`, `phaseTimingsMs`, `phaseOrder`, and bounded scalar `counts` such as seeded output rows, selected sources, exclusions, and setup elapsed time. It exists to explain fetch preparation latency without adding full diagnostics or extra polling.
  - `runtime.browserFallbackEnvironmentBlocked` is `true` when the preflight's initial probe and one retry both failed to launch or render. The run then skips browser fallback for every source (the lanes short-circuit with `browser fallback unavailable (environment blocked)`) while `runtime.browserFallbackHealth` carries the failed probe's stage/error. The sidecar preserves the flag and exposes it to `/ops/fetch-kpis?view=summary` as `kpis.browserFallbackEnvironmentBlocked`; `kpis.browserFallbackEnvironmentBlockedSources` carries the count of attempted source rows whose fallback returned the environment-blocked error. A failed or blocked probe also adds a `browser_fallback_health` warning alert, so the fetch KPI status is `warning` rather than `healthy` while the browser lane is unusable.
  - `runtime.browserFallbackHealth` is written only after a run saw an environment-level browser fallback failure. It carries the probe result (`ok`, stage — `launch`, `context`, or `navigation` — error type/error, duration, probe URL), last-failure metadata, and the raw launch/context/navigation error retained before breaker normalization. `context` means `new_context()`/`new_page()` failed before any page existed, and it fills `lastLaunchError` rather than `lastNavigationError`; the Action Center renders it as "context creation". Its additive `forensics` block is read-only and bounded: cgroup `memory.max`/current/peak plus `memory.events` before/after/delta, `/dev/shm` size/free, a bounded tail of the browser process's raw stderr (captured through Playwright's driver with `DEBUG=pw:browser`; the legacy `--log-file` sink is used only if the driver hook is unavailable, which `browserStderr.driver` records together with the transport module name probed and the installed Playwright version), and the browser `disconnected` timestamp. `cgroup.oomKilledDuringProbe` is the direct cgroup-OOM signal; unavailable reads return `available: false` with a reason rather than failing the probe. `jobs-fetch-report-summary.json` carries a bounded runtime projection of the same health object, which `/ops/fetch-kpis?view=summary` exposes as `kpis.browserFallbackHealth` for the Admin Action Center. The same sidecar projects `runtime.browserFallbackDemand` as `kpis.browserFallbackDemand`: `attempts` is wrapped fallback calls, `refused` is calls the breaker refused in cooldown, and `pages` is the calls that actually reached the browser; one source can issue several calls. `servedEmptyEnvironment`/`servedEmptyPage` separate a browser that could not run from a page that rendered nothing, so an "attempted == failed" report can be read without guessing which one it was. `sourceHealth.browserFallbackAttemptedSources` is unique source report rows, not pages or calls. `runtime.browserFallbackQueueCount` / `kpis.browserFallbackQueuePages` is the canonical-page-deduplicated browser queue. `sourceHealth.browserFallbackEnvironmentBlockedSources` counts attempted rows that received the run-level environment-blocked error; the fetch KPI also rolls it into `kpis.browserFallbackEnvironmentBlockedSources` when present.
  - `summary.okCleanSources` and `summary.okWithWarningSources` are additive success diagnostics; source rows still use `status: "ok"` for both.
  - `summary.needsReviewBreakdown` includes both shaped static diagnostic counts and raw comparison counters: `rawMarkerCount` and `includedCount`.
  - `summary.sizeGuardrails` reports per-artifact byte counts and limits for `json` and `lightJson`; `summary.sizeGuardrailExceeded` remains the aggregate compatibility flag. CSV output was retired, so there is no CSV guardrail.
  - after M4, bridge-started terminal reports are compact compatibility/debug exports when `sourceRuns=sqlite`: lean `sources` rows remain (`name`, `status`, `adapter`, `fetchStrategy`, `studio`, `exclusionReason`, `failureClass`, `fetchedCount`, `keptCount`, `lowConfidenceDropped`, `durationMs`, `error`); bulky per-source `details`, `loss`, `stageTimingsMs`, and health fields move to SQLite-backed source rows plus gzip evidence archives, and `sourceRuns.sourceDetailsArchive` references the archive. The export drops `sourceFamilies` rows that have child rows (SQLite and the archive own them), keeps childless families such as excluded sources, and records `sourceRuns.familyRowCount` so a short hydration is visible. It keeps `workItems` lean (`id`, `name`, `status`, `durationMs`, `error`; live `progress` stays in `jobs-fetch-tasks.json`) and removes the write-only `summary.currentRunMergedDedupKeys`/`currentRunKnownMirrorPairDedupKeys` inputs after `dedupEvidence` is built. SQLite keeps every source field except `details`, so `/ops/fetch-report` still hydrates the full per-source view from SQLite plus archive details, and falls back to the archive's full rows when the SQLite projection is missing or does not match the report (a database reset). `source_audit_sweep` rebuilds its family/child rows from the same archive; when the archive is missing or unreadable it drops any retained childless families and audits the lean `sources` rows, recording the fallback and its reason in `reportCoverage` so the degraded view is visible. Compaction runs for every bridge-started terminal report in `sourceRuns=sqlite`, including details-free runs where no archive is written. The export scales with source count (about 1.3 KiB per source row; 2,474 sources produced a 2.6 MB compact payload / 3.3 MB pretty file against 25.5 MB / 36.4 MB full), so the 1 MiB suggested budget in `docs/storage-contract.md` holds for ordinary runs rather than the largest ones. Direct CLI and old full reports remain valid JSON fallback, and a failed archive/SQLite step leaves the full report in place rather than compacting without evidence. The export is also idempotent: a retried closeout that reads the compact artifact skips the mirror instead of replacing the rich SQLite rows with lean ones, so the archive reference and per-source diagnostics survive retries.
- `GET /ops/fetch-report`
  - keeps the current payload shape.
  - when `sourceRuns=sqlite`, terminal source rows are hydrated from SQLite/archive; `?view=live` remains compact and omits bulky `details`.
  - `GET /ops/fetch-report?view=summary` and `GET /ops/fetch-report?view=live` are hot-path compact views. They must use `jobs-fetch-report-summary.json`, `jobs-fetch-tasks.json`, or another bounded artifact before considering the full report; summary recovery may inspect only bounded top-level metadata from a newer terminal full report when an active sidecar was left stale by a worker crash, and `view=live` must cap source samples with truncation metadata. Artifact precedence uses run identity (`runId`, then matching start/finish timestamps when both IDs are empty): a terminal sidecar wins a same-run tie, otherwise the task artifact wins because the live sidecar is source-free; across runs only a newer task artifact supersedes the sidecar, and an unidentified task never outranks an identified sidecar.
- Output size policy:
  - `jobs-unified.json`, `jobs-unified-light.json`, `jobs-source-state.json`, and `jobs-lifecycle-state.json` are stored through transparent gzip-backed paths while preserving their logical `.json` URLs and row fields.
  - `source-registry-active.json` and `source-registry-pending.json` store lean core rows with sparse metadata in `source-registry-metadata.json.gz`; readers reconstruct the full row shape on load, legacy monolithic registry files remain backward-compatible, and unchanged payloads now skip the rewrite path to reduce churn.
  - archived lifecycle rows are moved into yearly transparent gzip-backed cold files (`jobs-lifecycle-archive-{year}.json.gz`) and loaded on demand only.
  - report/debug JSON remains pretty-printed for operator readability.
  - warning limits are `80_000_000` bytes for full JSON and `60_000_000` bytes for light JSON.
  - package builds no longer seed row-bearing jobs artifacts (`jobs-unified*.json(.gz)` or `jobs-unified-startup.json`). The desktop launcher quarantines stale supported/private JSON row artifacts from upgraded installs only when they do not look like newer runtime-generated feed files, and can restore a previously false-quarantined runtime feed from the cleanup backup. Retired CSV files are not runtime-managed.
- Static HTTP fetch policy:
  - static listing and detail fetches should go through the shared `fetch_html_cached` path so cache, per-domain throttling, and redirect handling stay consistent.
  - up to three redirects after the initial request are followed (four HTTP requests total) for 301/302/303/307/308 when the target is HTTP(S), contains no credentials, does not downgrade HTTPS to HTTP, and stays on the same host or a `www.`/bare-host alias.
  - redirects without `Location`, redirect loops, chains beyond that bound, credentialed targets, non-HTTP(S) schemes, unrelated cross-host targets, and HTTPS downgrades remain source diagnostics rather than silently followed traffic.
  - static zero-extract rows with redirect or `404` evidence are diagnosed as `site_changed` unless a challenge or JS-shell signal takes precedence; generic static/manual no-jobs rows without redirect evidence remain `js_required` for browser/static extraction follow-up.
  - static plugins that need custom listing/detail handling receive the shared fetch helper from the static adapter surface; direct `fetch_text` usage is only acceptable for non-static-provider paths that intentionally bypass static report semantics.
- Scoped anti-bot browser retry policy:
  - registry rows may opt into higher-cost browser retry with `antiBotBrowserRetry: true`.
  - static listing fetches retry `403` and timeout failures with Playwright whenever the fallback helper is enabled and source budget remains; `429` / "Too Many Requests" is retried only for rows with `antiBotBrowserRetry: true` (or LinkedIn throttle responses). Non-flagged `429` rows keep the default HTTP failure behavior.
  - flagged HTML-board provider rows for Breezy, JazzHR, and Ashby can retry `403`, `429`, and timeout failures with the guarded Playwright helper before emitting diagnostics.
  - retry exhaustion keeps source status semantics unchanged, but diagnostics should include `classification: "anti_bot_or_challenge"`, `failureBucket: "anti_bot_or_challenge"` where source-report shaping supports it, `browserFallbackRecommended: true`, and queue-compatible `sourceId` / `pages` evidence.
- `data/jobs-source-state.json`
  - per-source state for TTL and circuit breaker decisions.
  - includes `consecutiveFailures`, `lastSuccessAt`, `quarantinedUntilAt`.
- `data/jobs-fetch-tasks.json`
  - live task/heartbeat state for source execution lifecycle.
  - includes task `status`, `startedAt`, `finishedAt`, `heartbeatAt`, and summary counters.
  - when a completed fetch has a terminal task-state artifact whose `runId` matches the current run, its live `heartbeatAt` is the final task-state heartbeat from this file. Report finalization may finish after the task state and write a later report `finishedAt` or `runtime.lifecycle.heartbeatAt`; `/ops/task-live/fetch` summary and detail payloads must keep the final task-state heartbeat rather than promoting that later finalization timestamp. `finishedAt` may still reflect the later terminal report; the heartbeat ordering is intentional and keeps support diagnostics tied to when source execution last advanced.
  - remains the active-run progress surface after M4; source-run bulk insert is terminal postprocessing, not streaming live progress.
  - before source execution creates work items, fetch setup writes bounded phase-level progress with `taskProgress.phaseKey` values `loading_state`, `seeding_existing_output`, `selecting_sources`, `applying_exclusions`, and `initializing_runtime`.
  - setup and source-execution progress are intentionally compact: no per-row progress stream, no JSONL prep stream, no repeated full fetch-report rewrites, and no storage-health or heavy diagnostic route reads during active fetch. Live summary-sidecar writes are owned solely by the task-state writer: each task-state write also publishes the sidecar, while the setup/prep and progress-report writers do not. Both surfaces stay at phase/terminal boundaries and otherwise no faster than a `5s` source-execution cadence.
  - `taskProgress.counts` may include bounded active execution diagnostics such as `executionElapsedMs`, `completedSourcesPerMinute`, `estimatedRemainingMs`, and capped `runningSourceNames`. Running aggregate sources such as `scrapy_static_sources` may promote scalar aggregate-tail fields including `etaBasis`, aggregate completed/total/running/queued/error counts, aggregate rate, and aggregate ETA; when aggregate progress is active, `estimatedRemainingMs` must use aggregate ETA or be omitted if the aggregate rate is not reliable. When all source rows are terminal but output files are not being written yet, hot summaries use `phaseKey: "finalizing_sources"` and do not expose a source-count ETA. `runningSourceNames` is the only count value that may remain a bounded `string[]`; other count fields stay scalar compatibility values.
  - `admin-task-lifecycle.json` must not mirror every hot fetch-progress tick. It stores run identity, terminal state, bounded coarse heartbeats, scalar summaries, and capped active-source names; active Admin UI should read hot progress from `jobs-fetch-tasks.json`, `/ops/task-live/fetch?view=summary`, or the active-task snapshot. Historical lifecycle payload bloat is cleaned on the next lifecycle write, not by startup/read-only routes.

## Source-state and circuit-breaker lifecycle

- On successful source run:
  - reset `consecutiveFailures` to `0`
  - set `lastSuccessAt`
  - clear quarantine/error fields.
- On failed source run:
  - increment `consecutiveFailures`
  - set `lastFailureAt` and `lastError`
  - if threshold is reached, set `quarantinedUntilAt`.
- During loader selection:
  - quarantined sources are marked as `excluded` until cooldown expires unless `--ignore-circuit-breaker` is set.
- During incremental mode:
  - sources with recent success within TTL are skipped.
- During admin uncapped mode:
  - bridge preset logic bypasses freshness/cadence/circuit-breaker gating in the launch args
  - this preset is intentionally more aggressive than `force_full`

### Pre-fetch cache decision URL provenance

- The pre-fetch decision (`apply_provider_cache_decision`) matches the URL the runner is about to read against **both** URLs the source state observed: `lastFetchUrl` (the endpoint that earned the stored validators) and `sourceUrl` (the board identity persisted with the row). A match on either keeps the incremental decision; a match on neither forces `run_now` with `provider_url_changed`.
- Both are required, not redundant. Dover reads a board in two steps — a slug lookup, then the jobs API — and the validators belong to the jobs read, so `lastFetchUrl` is the jobs URL. The pre-fetch decision runs before the second request exists and is asked with the slug URL, which is stored as `sourceUrl`. Comparing only `lastFetchUrl` would mark every healthy Dover row as moved and defeat its freshness window.
- Revalidation remains narrower than the decision: a conditional request is sent only when `lastFetchUrl` is also the URL being revalidated (`_validators_were_earned_here`), so accepting `sourceUrl` here cannot attach Dover's jobs-endpoint tags to its slug lookup.
