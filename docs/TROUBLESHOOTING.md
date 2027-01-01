# Troubleshooting Guide

> - **Status:** Active
> - **Use this when:** diagnosing a known failure mode in the frontend, bridge, pipeline, discovery, desktop runtime, tests, or local data
> - **Canonical for:** common issue triage steps, quick diagnostics, and known recovery paths
> - **Not canonical for:** subsystem ownership, API contracts, or release policy
> - **Then inspect:** [`architecture-ai-map.md`](architecture-ai-map.md), [`DATA_CONTRACT.md`](DATA_CONTRACT.md), [`testing.md`](testing.md), and the owning runtime docs for the affected subsystem
> - **Last updated:** 2026-12-07 (automatic-reclaim triage added)

---

## Table of Contents

1. [Frontend Issues](#1-frontend-issues)
2. [Backend/Bridge Issues](#2-backendbridge-issues)
3. [Pipeline & Fetch Issues](#3-pipeline--fetch-issues)
4. [Discovery Issues](#4-discovery-issues)
5. [Desktop & Packaging Issues](#5-desktop--packaging-issues)
6. [Testing Issues](#6-testing-issues)
7. [Data & Storage Issues](#7-data--storage-issues)

---

## 1. Frontend Issues

### Jobs page is empty / shows no jobs

| Possible Cause | Solution |
|----------------|----------|
| No jobs feed generated | Run `python src/jobs_fetcher.py` to generate `data/jobs-unified.json` |
| Bridge not running | Start the bridge with `python src/admin_bridge.py --port 8877 --data-dir _out/local-rehearsal/web` and the site with `python tools/dev_site_server.py --port 8080 --directory .` |
| CORS errors in browser | Ensure frontend is served from same origin as bridge |

### Admin page shows "Bridge unavailable"

| Possible Cause | Solution |
|----------------|----------|
| Bridge process not started | Start the bridge with `python src/admin_bridge.py --port 8877 --data-dir _out/local-rehearsal/web` |
| Wrong port | Check `baluffo.config.json` for bridge port (default 8877) |
| Port in use | Kill existing process or change port in config |

### Admin page stalls, then appears to recover on its own

Symptom on packaged Windows: opening Admin leaves every bridge request failing
as `net::ERR_CONNECTION_REFUSED` for a while, the page looks broken, and it
fills in later without user action.

The Admin page now shows this state honestly rather than as an empty shell: a
`Bridge Starting` or `Bridge Reconnecting` badge, a banner naming the wait with
an elapsed timer and a **Retry now** button, and a bounded boot gate that shows
the page anyway once the wait expires. If you see the banner, the bridge was
not answering at that moment.

This is a connection-acceptance failure, not a crash. Confirm before
investigating further:

| Check | How to read it |
|-------|----------------|
| Bridge still alive | Bridge PID in `%LOCALAPPDATA%\Baluffo\desktop-session.json` matches the running `Baluffo.exe`; a restart is logged as a new `desktop_bridge_spawned` startup-trace event |
| Not a cold-start race | A fresh launch waits only `BRIDGE_GATE_TIMEOUT_S` (4 s) for bridge readiness, so `desktop_bridge_gate_deferred` in the startup metrics is expected on a slow launch and is not this failure by itself |
| Not a site failure | `:8080` staying healthy while only `:8877` fails isolates it to the bridge listener |
| Accept stalls | `GET /ops/performance-profile` returns `acceptMetrics`; a non-zero `stallCount` or a raised `maxAcceptWaitMs` means the process could not run the acceptor (see the GIL note below) |
| Connection churn | `Get-NetTCPConnection -LocalPort 8877 \| Group-Object State`; a large `TimeWait` count means requests were not reusing sockets |

Local listeners now use a 128-deep listen backlog and HTTP/1.1 keep-alive (see
`src/shared/http_server_capacity.py`), so a page-load burst should not overflow
the backlog. If the banner still appears, capture `acceptMetrics` before
changing anything else.

A `BrokenPipeError` traceback for a proxied 504 is a departed client, not a
gateway failure. The perf gate dumps the container logs
(`docker logs baluffo-perf || true`), and a slow route's last write is the one
a tab that already navigated away never receives, so that traceback is noise in
the dump. The bridge, the desktop site, and the container gateway drop that
write and close the connection quietly (`src/shared/client_disconnect.py`);
only a traceback for another write is a real failure.

`maxAcceptWaitMs` is a GIL measure, not only a queue measure: the stopwatch
stops when `accept()` returns to Python, so the recorded wait includes
reacquiring the GIL. One uninterrupted C call elsewhere in the process raises it
even when the kernel had a connection ready the whole time, and that same call is
then the reason a small request such as `/desktop-local-data/session` takes
seconds while reporting a `payloadBuildMs` of 0.

Read it together with `operationTimings`. A whole-artifact `json.loads` is the
usual culprit, because it holds the GIL for its full duration. One did: the
Saved overlay parsed the gzip-backed `jobs-lifecycle-state.json` on every poll,
measured at 4.5-5.8 s per call for a one-row answer. It now caches a compact
projection keyed by the artifact's `mtime_ns`+`size`, and reports its own
`desktop_local_data.availability_overlay` operation timing, so a regression
shows up as a parse-bound operation rather than only as slow routes.

Two more fast paths no longer parse a whole artifact for a small answer.
`data/jobs-unified-startup.json` is regenerated from the gzip-backed light feed
when it is missing or oversized, and that repair used to `json.loads` the entire
feed inside the GET; it now reads a bounded prefix of the first ten rows under a
build lock, so concurrent boot requests cannot each repeat it. Availability
reconciliation likewise parses the private feed from the text its rollback
snapshot already read instead of decompressing it again.

The task-lifecycle ledger follows the same rule. Under the JSON authority the
Ops health projection reads it twice per request (current and recent task
rows), and every heartbeat rewrites it. The service now caches the trimmed,
normalized rows against the file's inode/size/`mtime_ns`/`ctime_ns` and seeds
that cache on each write, so a steady-state Ops poll costs a `stat` plus
shallow copies while an external rewrite still invalidates the entry.

The registry-conflicts refresh worker also needs source-job identity evidence
for its candidates. When the live feed is published in SQLite it queries the
`job_sources` index for the registry's own sources, so the evidence read is
bounded by the conflict sources rather than by the feed size. On a JSON feed it
falls back to a bounded prefix (10,000 rows) read one array element at a time
instead of calling `json.loads` on the whole file, so the warm-up/rebuild thread
cannot hold the GIL for the feed's full parse. When that prefix truncates, the
worker discards the partial job evidence and keeps those conflicts for review:
an incomplete job set can make two boards look disjoint and wrongly suppress a
real conflict. The Registry conflicts tab reports which path the refresh used
(`SQLite source index` or `JSON feed prefix`), the rows read, and whether a
prefix was discarded, so a suppression decision can be traced to its evidence.
When the SQLite generation's publish time is older than the newest
`lastRunAt`/`lastCheckedAt` in the source state, the payload also carries a
`sqlite_jobs_feed_stale` warning and the line says the feed is older than the
source state.

When adding a route, ask whether the handler needs a predicate, a projection, or
an index. If it does, a whole-artifact `json.loads` is the wrong reader even when
it is a single tidy line.

### Admin badge flips to "Bridge Reconnecting" while requests succeed

A single slow diagnostic must not read as a dead bridge. `GET /ops/storage-health`
is bounded and cached: it reports `healthSource` (`live`, `cached`, or
`unavailable`), `healthLockBusy`, and `healthTiming`, and a read that cannot take
the store write lock returns `healthStalled: true` instead of hanging. The Admin
Action Center marks that poll diagnostic-only, and the shared
`/ops/fetch-kpis?view=summary` poll likewise opts out of reachability, so a slow
diagnostic or summary read leaves its card stale but never changes the badge.

| Check | How to read it |
|-------|----------------|
| Route latency | `curl -w '%{http_code} %{time_total}'` on `/ops/storage-health`; it should answer well inside a second |
| Lock contention | `healthLockBusy: true` with `walModeSource: "cached-busy"` means a VACUUM or checkpoint held the write lock for the read window |
| Gateway timeout | A 504 is served from the gateway's last good reading (`stale: true`, `gatewayFallback: true`, `staleAgeS`); an error body instead means nothing was cached yet |
| Badge truth | The badge text and its state class must always agree; a grey pill reading "Bridge Reconnecting" was a presentation bug, not a bridge failure |

### SQLite generation cleanup is slow

Checkpoint scheduling and `secure_delete`, not cache size or the index, are the
main levers. A 2026-11-12 subset benchmark found that raising the writer cache
from 32 MiB to 64 MiB did **not** improve cleanup (3,479.3 vs 3,392.6 rows/minute;
maximum hold 21.1 vs 20.3 seconds), and dropping
`idx_job_sources_generation_job` regressed the matched workload from 4,436.6 to
2,753.6 rows/minute. Keep the index. Generation cleanup now uses 1,000-row
batches under `BaluffoStore.bulk_delete_mode()`: an 80 MiB WAL auto-checkpoint,
no duplicate background checkpoint while deleting, and one final TRUNCATE
checkpoint. Each cleanup delete transaction temporarily uses
`secure_delete=FAST` and restores the normal writer policy before releasing the
lock. On the same subset that took the source-only rate from
3,872 rows/minute to 326,175 rows/minute including the final checkpoint (20,000
rows; 365 ms maximum batch hold). A later per-transaction confirmation kept the
same 85,848,472-byte WAL and had a 178-1,298 ms maximum hold; inclusive throughput
varied from 130,435 to 417,536 rows/minute because the final checkpoint took
2.2-8.3 s, and a paired connection-scoped run showed the same checkpoint variance.
`secure_delete=OFF` measured faster (417,827 rows/minute) but leaves more deleted
payload recoverable; keep FAST unless the data classification changes.

Also avoid forcing table-size sampling while retention is running: the live
211 GB store reports a partial sample of 1.0–1.5 s every 5 s, and on a matched
subset skipping it improved throughput from 2,829.9 to 2,936.4 rows/minute
(+3.8%). Serve cached or omitted table sizes during retention. A full 211 GB
confirmation is still required; the subset and local store-path measurements are
recorded in
[`snapshots/generation-cleanup-levers-2026-11-12.md`](snapshots/generation-cleanup-levers-2026-11-12.md#measured-generation-cleanup-levers-2026-11-12).

For a repeatable local attribution run, use
`python tools/measurements/pipeline/generation_cleanup_profile.py`. It builds a
versioned synthetic fixture through the shipped migrations and seed path, then
profiles the real cleanup path; it never reads a live sample or a prior `_out`
artifact. The default run writes `.tmp/generation-cleanup-profile/<UTC-stamp>/`
with `results.json` and `SUMMARY.md`, and removes the disposable databases unless
`--keep-fixtures` is passed. Use `--job-count` and `--arms` for a smaller check.

### Automatic reclaim does not run, or a run looks stuck

The automatic path is `/ops/storage-reclaim`; its rules are in
[`storage-contract.md`](storage-contract.md) §Automatic reclaim. Read
`GET /ops/storage-reclaim` first: the verdict reports the blocker instead of skipping it,
and `cooldown` / `auto-disabled` refuse only the automatic start, so the panel's manual
**Run** still works.

- **Nothing starts.** `ok` means the file did not measure as bloat — the ratio is under
  `BALUFFO_RECLAIM_MIN_RATIO_PCT` (10), the 512 MiB floor is not met, or the store or
  sample could not be read (the blocker names that case); `no-current-generation` means
  there is no published feed to define history; an unrecognised
  `BALUFFO_RECLAIM_AUTO_ENABLED` value is off by design.
- **`superseded`** means a write landed during the copy. The live database was not
  replaced; the next trigger re-evaluates the verdict. Two in a row is a stop condition.
- **`409 storage-reclaim-running`** on task starts is the container hold. A stale hold is
  released on the next read when its heartbeat has been silent for 60 s (`releasedBy:
  "watchdog"`) or at the 8 h ceiling (`"ttl"`), and bridge shutdown releases it too; a
  restart never resumes the run.
- **Stop and inspect** when the verdict stays `bloat` while a blocker survives two
  windows, a run fails at any phase or is `superseded` twice, the retained copy is missing
  where the journal says it exists, a non-feed digest mismatches at either checkpoint, the
  modal cannot render a live run, or a rehearsal leaves its staging file behind or the two
  journals disagree about the active rebuild run.

### Saved jobs not persisting

| Possible Cause | Solution |
|----------------|----------|
| Browser mode: IndexedDB issue | Check browser console for IndexedDB errors |
| Desktop mode: file permissions | Ensure the configured data root is writable (`data/local-user-data/` for repo/source runs, `%APPDATA%\Baluffo\local-user-data\` for Windows packaged desktop) |
| Guest mode | Sign in if you want seen/saved job state to persist; guest browsing is intentionally non-persistent |

### Desktop sign-in creates an unexpected new profile

| Possible Cause | Solution |
|----------------|----------|
| Existing profile list did not load | Use the desktop sign-in `Retry` path first; only choose `Create new profile` when you intentionally want a new local profile |
| Bridge/local data unavailable | Confirm the bridge is running and the configured `local-user-data` directory is readable/writable |

### UI elements not responding

| Possible Cause | Solution |
|----------------|----------|
| Busy state active | Wait for current operation (fetch/discovery) to complete |
| JavaScript error | Check browser console for errors |
| data-ui attribute missing | Verify element has `data-ui` attribute per the token tables in [`frontend/shared/ui/tokens/`](../frontend/shared/ui/tokens/) |

### Codex in-app browser cannot visually inspect the app

| Symptom | Solution |
|---------|----------|
| `ERR_CONNECTION_REFUSED` for `http://127.0.0.1:8080/saved.html` | Start the site with `python tools/dev_site_server.py --port 8080 --directory .` and the bridge with `python src/admin_bridge.py --port 8877 --data-dir _out/local-rehearsal/web` |
| Saved page loads but shows profile restore/sign-in instead of saved rows | Open the desktop URL: `http://127.0.0.1:8080/saved.html?desktop=1&bridgePort=8877&bridgeHost=127.0.0.1` |
| Bridge-backed page still does not load saved data | Confirm both ports respond with `Test-NetConnection 127.0.0.1 -Port 8080` and `Test-NetConnection 127.0.0.1 -Port 8877` |

Use a bare static server only for static markup/CSS fixtures. For real Saved-page visual QA, serve the site with `python tools/dev_site_server.py --port 8080 --directory .` and the bridge with `python src/admin_bridge.py --port 8877 --data-dir _out/local-rehearsal/web` so desktop local data comes from the file-backed bridge store under the configured data root.

---

## 2. Backend/Bridge Issues

### Bridge returns 404 for all endpoints

| Possible Cause | Solution |
|----------------|----------|
| Bridge not running | Start with `python src/admin_bridge.py --port 8877 --data-dir _out/local-rehearsal/web` |
| Wrong host/port | Default is `http://127.0.0.1:8877` |
| Port conflict | Check if another process is using the port |

### Bridge won't start / port already in use

```powershell
# Find process using port 8877
netstat -ano | findstr :8877

# Kill the process (replace <PID> with actual PID)
taskkill /PID <PID> /F
```

On Linux:

```bash
# Find process using port 8877
lsof -i :8877
# or
fuser 8877/tcp

# Kill the process
kill <PID>
```

If you intentionally want the bridge without the owned site/browser supervisor, use the expert-only bridge command:

```powershell
python src/admin_bridge.py --host 127.0.0.1 --port 8877
```

### Bridge starts but returns errors

| Error | Solution |
|-------|----------|
| "Module not found" | Ensure `PYTHONPATH` includes repo root |
| "Config not found" | Check `baluffo.config.json` exists |
| Import errors | Run `python -m pip install -r requirements-lock.txt` |

### Bridge diagnostics are needed for support

| Artifact | Use |
|----------|-----|
| `data/admin-bridge-events.jsonl` | Structured retained bridge lifecycle/task events with bounded retention and token redaction |
| Console output | Human or JSONL stdout controlled by `--log-format` / `BALUFFO_BRIDGE_LOG_FORMAT`; retained artifacts do not change this output |

Use the retained event file when console logs are unavailable or too noisy. The file is written under the configured data directory, so custom `BALUFFO_DATA_DIR` runs keep diagnostics beside the rest of that run's data.

### Sync operations fail

| Possible Cause | Solution |
|----------------|----------|
| GitHub App not configured | Run `python scripts/build_sync_app_config.py` |
| `SSL certificate verification failed` | Install/update the machine trust store, or set `BALUFFO_GITHUB_CA_BUNDLE` to a PEM CA bundle that trusts GitHub and any TLS-inspecting proxy. `BALUFFO_SYNC_CA_BUNDLE` still works for sync-only overrides, and `BALUFFO_DESKTOP_UPDATE_CA_BUNDLE` can scope the override to desktop updates only |
| Desktop update works but sync still hits the SSL error | Rebuild from a version that includes the sync default-`urlopen` TLS fix; older artifacts could still bypass the shared GitHub SSL context on the live sync path |
| Invalid credentials | Check `packaging/github-app-sync-config.json` |
| Network issues | Check internet connection |

---

## 3. Pipeline & Fetch Issues

### Jobs fetch returns 0 jobs

| Check | Action |
|-------|--------|
| Source registry | Verify `data/source-registry-active.json` has entries |
| Network access | Test with `python src/jobs_fetcher.py --only-sources google_sheets` |
| Report errors | Check `data/jobs-fetch-report.json` for per-source errors |

### Browser console shows a 404 for a source-registry data file

| Check | Action |
|-------|--------|
| Symptom | `GET /data/source-registry-active.json` (or `/source-registry-active.json`) returns 404 on the Jobs page |
| Expected? | Not a fault when the runtime artifact is simply absent — the registry is gitignored (`.gitignore` `data/*.json`, `data/*.json.gz`) and stored gzip-only, so a fresh checkout has no plain `.json` |
| Seed fallback | In the **container** static route (`src/bridge/server/static_files.py`), the request falls back to the tracked seed `data/defaults/source-registry-active.seed.json` when neither the plain nor `.gz` runtime artifact exists. The same fallback covers `source-registry-pending.json`; artifacts without a seed (for example `source-registry-rejected.json`) still 404 by design |
| Runtime wins | When a runtime artifact does exist it always takes precedence over the seed |
| Which runtimes probe this | Browser/desktop-dev mode only; container and desktop modes skip the probe entirely (`getSourceRegistryActiveUrlsForRuntime()`) |
| Dev mode (`python tools/dev_site_server.py --port 8080 --directory .`) | **This is expected and not fixable by the fallback.** The dev site is served by `python tools/dev_site_server.py`, a stdlib static server that marks every response `Cache-Control: no-store` so a live check always reads the working tree. It never loads Baluffo code and has no seed concept. The Baluffo-aware server runs separately on 8877 (`python src/admin_bridge.py --port 8877 --data-dir _out/local-rehearsal/web`). Expect 404 here on a fresh checkout; the source panel simply degrades |
| Desktop site server | Also a `SimpleHTTPRequestHandler` variant (`src/ship/runtime_launcher.py` → `build_site_request_handler`), not `StaticFileService`; it does not use the container fallback either |
| UI impact | None. `fetchJsonFromCandidates` skips non-OK responses and the panel degrades to "Source metadata unavailable." |
| Still broken after this | Confirm `data/defaults/source-registry-active.seed.json` exists; the container path seeds it via `seed_runtime_data` at boot |

### `content.js` / `runtime.lastError` errors on jobs.html

| Check | Action |
|-------|--------|
| Symptom | `content.js:492 Uncaught (in promise) Error: Access to storage is not allowed from this context`, `Unchecked runtime.lastError: Could not establish connection. Receiving end does not exist.` |
| Source | An installed third-party browser extension, not Baluffo. The repo ships no `content.js`, no `manifest_version`/`content_scripts` manifest, and no `chrome.runtime`/`browser.runtime` usage |
| Why `jobs.html:1` | That is only the host page Chrome attributes the extension's error to |
| Action | None in this repo. Disable/update the extension, or ignore — the page is unaffected |

### Admin says no successful fetch has run yet

| Check | Action |
|-------|--------|
| First desktop run | This is expected until the first successful fetch; use `Run Jobs Fetcher` from Jobs or Admin |
| Alert cannot be dismissed | `fetch_never_run` is intentionally non-dismissible until a successful fetch clears it |

### Jobs pipeline fails with a fetch/discovery wait safety cap

| Check | Action |
|-------|--------|
| Parent status | Check `/tasks/run-jobs-pipeline-status` for `stage`, `error`, `runId`, `baselineOutputCount`, and `finalOutputCount` |
| Active tasks | Check `/ops/task-state?view=summary`; healthy terminal state has `count: 0` |
| Child report | Inspect `jobs-fetch-report.json` or `source-discovery-report.json` under the active data root; a live child should show fresh progress or heartbeat evidence |
| Lifecycle evidence | Inspect retained bridge lifecycle events before concluding the child is dead; stale report artifacts alone are not proof of liveness |
| Deployed-host smoke | On the running container, also confirm `/ops/health.appVersion`, `/sync/status`, `jobs.html`, and the jobs data feed after the pipeline settles |

If the child is still making progress but the parent failed with an absolute safety-cap error, treat it as parent wait accounting rather than a fetcher parsing failure. If the child lifecycle row is terminal and the matching report is missing or unfinished, the parent should fail or cancel promptly instead of waiting for the absolute cap.

### Jobs update launch is slow or never confirms

| Check | Action |
|-------|--------|
| Journal pair | In `admin-bridge-events.jsonl`, `jobs_pipeline_launch_started` without a matching `jobs_pipeline_launch_finished` means the launch is still inside the service (blocked, or the process died mid-call) |
| Slow launch | A finished row with `level: warn` and `slow: true` carries `durationMs`, `slowestPhase`, `slowestPhaseMs`, and the per-phase `phaseDurationsMs` (`lockAcquireMs`, `admissionMs`, `baselineCountMs`, `statusWriteMs`, `lifecycleStartMs`, `workerStartMs`); the Jobs page aborts the launch request at 18 s, so treat a 5 s+ launch as a regression rather than normal |
| Refused launch | A finished row with `started: false` names the reason in `error` (already running, or an active sync task); the page attaches to that visible task instead |
| Ops profile | `GET /ops/performance-profile` → `operationTimings.operations` → `jobs_pipeline_launch` reports `count`, `p50Ms`, `p95Ms`, `maxMs`, and `errorCount` for in-process launches |
| Baseline count | `baselineCountMs` reads the previous fetch report's `summary.outputCount`; it is memoized on the report's stat identity and prefers the finished `jobs-fetch-report-summary.json` sidecar, so a healthy launch reports 0 ms even for a 28 MB report. A large value means a cache miss that had to parse the report: first launch after a bridge restart, a sidecar that describes another run (its `runId`/`finishedAt` do not match the report's bounded identity read), or a live/unfinished sidecar. File mtimes are not consulted. Re-measure with `python tools/measurements/pipeline/launch_baseline_read.py` |

### Specific source fails

```powershell
# Run single source with verbose output
python src/jobs_fetcher.py --only-sources <source_name> --ignore-circuit-breaker

# Check fetch report for error details
type data\jobs-fetch-report.json | findstr /C:"error"
```

### Circuit breaker blocks sources

| Solution | Command |
|----------|---------|
| Run ignoring circuit breaker | `python src/jobs_fetcher.py --ignore-circuit-breaker` |
| Reset source state | Delete `data/jobs-source-state.json` |

### Social sources (Reddit/X/Mastodon) not fetching

| Check | Action |
|-------|--------|
| Social enabled | Ensure `--social-enabled` flag or config |
| Config file | Check `data/social-sources-config.json` |
| Rate limiting | Wait and retry; social APIs have strict limits |
| Stale bad social rows still in `jobs-unified.json` | Run `python src/jobs_fetcher.py --force-refresh-all --social-enabled` so incremental cache skips do not preserve old Reddit/Mastodon contamination |

---

## 4. Discovery Issues

### Discovery report and registry counts disagree

| Check | Action |
|-------|--------|
| Latest report | Compare `/discovery/report.runtime.registryFinalization` counts with `/registry/summary` |
| Full registry load | Compare `/registry/sources?buckets=active,pending,rejected&includeHiddenPending=1` counts with the same report |
| Auto-approval | Check `/discovery/report.runtime.autoApproval.enabled`, `status`, and `approvedCount`; completed report-declared approvals are authoritative for repair |
| Safe demotion | Check sync or registry diagnostics for `registryAutoHeal.safeAutomation`; load-time safe demotion should not immediately undo discovery-auto-approved active rows |
| Healthy state | A repaired terminal report has `taskProgress.active == false`, registry summary/source counts matching report finalization, and no active discovery task in `/ops/task-state?view=summary` |

On a deployed host, a mismatch can appear after a completed discovery if auto-approval persistence or load-time registry normalization diverges from the terminal report. Do not manually edit registry files first; use the bridge routes to gather evidence so JSON/gzip/journal and registry authority stay consistent.

### Discovery finds no candidates

| Check | Action |
|-------|--------|
| Network access | Verify internet access for DuckDuckGo search |
| Probe concurrency | Increase `BALUFFO_DISCOVERY_PROBE_CONCURRENCY_TOTAL` |

### Discovery takes too long

| Solution | Notes |
|----------|-------|
| Use `--no-web-search` | Skip lightweight web search expansion |
| Reduce concurrency | Set lower env vars |
| Run in static mode | `--mode static` only probes seed list |

### Source check fails for specific source

```powershell
# Run source check from admin UI or CLI
python -c "from src.bridge.source_check_api import trigger_source_check; print(trigger_source_check({'url': 'https://example.com'}))"
```

---

## 5. Desktop & Packaging Issues

### Portable EXE won't start

| Check | Action |
|-------|--------|
| Python installed | Portable EXE includes Python, but check version compatibility |
| Admin rights | Try running as administrator |
| Antivirus | Check if antivirus is blocking the exe |

### Desktop app opens but shows blank page

| Check | Action |
|-------|--------|
| Bridge ready | Wait for bridge to finish starting |
| Port conflict | Check if another Baluffo instance is running |
| Log files | Check `data/` for startup logs |

### Desktop startup is slow, or the window opens before the bridge answers

Since the short bridge gate, the window can legitimately open while the bridge is
still booting. The page shows a `Bridge Starting` badge and retries its local-data
bootstrap for 25 s, so a launch that settles a few seconds later is by design.
Something is genuinely wrong when the page never settles, or when a probe/strict
run times out.

Read the shipped startup journal first (always written for desktop launches):

- Windows packaged: `%APPDATA%\Baluffo\desktop-startup-metrics.jsonl`
- Dev/custom data root: the configured `--data-dir`

| Symptom in the journal | Meaning | Action |
|------------------------|---------|--------|
| No `desktop_bridge_child_start` row | The bridge child never reached the launcher shim | Check `desktop_bridge_spawn_started`/`desktop_bridge_process_started` and the bridge exit code |
| Last row is `desktop_bridge_startup_step_started` with no matching `_finished` | That startup step is the stall; `step` names it | Inspect the named step (`compaction_hold_seed`, `stale_task_cleanup`, `startup_sync_schedule`, journal cleanup, or pipeline schedule polling) |
| `desktop_bridge_socket_bound` without `desktop_bridge_accept_loop_started` | The listener bound but never entered its loop | Treat as a bridge bug; capture `desktop-bridge-startup-timeout.txt` |
| `desktop_bridge_startup_step_finished` for `compaction_hold_seed` has `seededFromActiveTask: true` | A task was already running when the bridge started, so the rebuild was held from the first write | Expected on a reconnect to a live fetch; confirm the task finishes and `/ops/storage-health` later shows `heldByActiveTask: false` |
| Long gap between `desktop_bridge_configured` and `desktop_bridge_registry_ready` | Storage or registry work is slow | Check `/ops/storage-health` for `walMaintenance`/`compaction` status (`deferred`, `ok`, `skipped-busy`, durations) and `databaseBytes`/`freelistBytes` |
| `desktop_bridge_gate_deferred` then `desktop_window_open_bridge_deferred` | The window opened before readiness (expected on slow launches) | Confirm the page later logs `jobs_local_data_init_ready` / `admin_ready` |
| `desktop_bridge_startup_work_admitted` then the first `desktop_bridge_startup_step_started` some hundreds of ms later | Heavy startup work waited for the first request burst to go quiet — that wait is the first-paint work budget working, not a stall | Read `admission`/`reason` on the row: `request-quiet` means the page admitted it, `budget-expired`/`wait-timeout` means the budget did because no page arrived |
| `desktop_bridge_deferred_startup_work_finished` with `ok: false` | One queued startup item failed (`label` names it) and the queue continued | Investigate the label's own log event; the failure is by design non-fatal |
| `/app/update-status` reports the previous `downloadState` for a poll or two after launch | The downloaded artifact's digest is still being read in the background, and the poll only waits `ARTIFACT_VERIFY_BUDGET_MS` (200 ms) for it | Expected; the next poll reports the verified state. Install still verifies fully before staging |
| `desktop_bridge_startup_step_finished` for `startup_sync_schedule` takes seconds | The step only queues the pull now, so a slow one means the queue submission itself is blocked (an unexpected store or lock stall) | Check `/ops/storage-health` `busyRate`/`writeTransactions`; the step should be near-instant, and the pull starts later as `desktop_bridge_deferred_startup_work_started` with `label: startup_sync_pull` |
| `desktop_launch_jobs_report_gate` row | The startup success gate ran because jobs row artifacts existed, and `reader` names the artifact that settled it | `reader: "summary-sidecar"` is the fast path (sidecar plus an 8 kB run-identity prefix); `reader: "full-report"` means the gate parsed the whole report — read `durationMs`, then check the sidecar's `runId`/`finishedAt` against the report and the `reportMetadataOk`/`feedArtifactsOk` fields for which half failed. `process` names the launch half (`site` or `bridge`) that read the gate. A `desktop_launch_jobs_report_gate_skipped` row instead means that process found no row artifacts to read (its `reason` is `no_artifacts`, or `restored_false_quarantined_runtime_artifacts` when a false quarantine was undone). The packaged smoke fails the run on any `full-report` row (including `--profile-record-only`), so a sidecar break blocks a release; it also fails when one process journals neither row, since that half would otherwise go unobserved, and the jobs-pipeline lane, which seeds row artifacts, requires a reader row from both processes |
| `jobs_row_artifact_quarantine_failed` row | The quarantine raised while checking jobs row artifacts; the launch continues without quarantining | Carries `process`, `dataDir`, and `error`. The packaged smoke fails the run with step `jobs-row-artifact-quarantine` and category `jobs_row_artifact_quarantine_failed`, listing every crashed half with its own recorded error in one failure (also under `--profile-record-only`), so fix the exception rather than mistaking that half for a stopped gate journal |
| Startup time tracks `jobs-fetch-report.json` size, with no journal step naming it | Before the bridge binds, `has_successful_runtime_jobs_report` reads the finished run's `jobs-fetch-report-summary.json` sidecar (a few dozen kB) plus an 8 kB run-identity prefix of the report, and only parses the full report when the sidecar is missing, unfinished, or describes another run. The sidecar is trusted when its `runId` and `finishedAt` match the report's — file mtimes are not consulted. Bootstrap promotion publishes its own sidecar, so the start after a fresh-install bootstrap takes the fast path | Check the sidecar's `runId`/`finishedAt` equal the report's; measure the real cost with `python tools/measurements/pipeline/fetch_report_read_audit.py` |

Bridge startup is served before post-bind startup work: `on_started` steps run on
their own thread after `desktop_bridge_accept_loop_started`, and only after the
first-paint work budget admits them (`desktop_bridge_startup_work_admitted`, see
[`startup-probe-architecture.md`](startup-probe-architecture.md#first-paint-work-budget)).
`BALUFFO_STARTUP_WORK_BUDGET_MS=0` admits that work at bind for a control run. SQLite checkpoints and
VACUUMs are held until `desktop_bridge_storage_maintenance_resumed`, so a large
runtime database no longer blocks the readiness path. The same limits are visible
at runtime in `GET /ops/storage-health` (`walMaintenance.status`,
`compaction.status`, both with `deferred` and `postServeRun`).

Two gates sit in front of a released VACUUM. First, a running task holds it
outright: while any task lifecycle row is active the rebuild records
`compaction.status: "held-active-task"` and `compaction.heldByActiveTask: true`,
and finishing the last task releases it and re-schedules the rebuild. That is the
normal state during a fetch, sync, or pipeline run — write silence cannot tell a
finished task from a slow source, so the hold is what keeps a rebuild off a live
task's writes. Second, once released, the rebuild waits for `compaction.idleGateS`
(30 s default) of write silence —
`largeDatabaseIdleS` (120 s) on a database at or above `largeDatabaseBytes` (512
MiB) — gives up after `idleMaxWaitS`, and records
`compaction.status: "skipped-busy"` with the window it actually applied
(`effectiveIdleGateS`) and the idle time it saw (`idleForS`) instead of stalling
writers. A pending `skipped-busy` on a live session is expected while fetch/sync
tasks write — the next quiet write schedules the rebuild again. So is a large
freelist on a database at or above 512 MiB: the ratio threshold it must clear is
`compaction.largeDatabaseFreelistRatio` (0.35), not `freelistRatio`.

Knobs:

- `BALUFFO_DESKTOP_STRICT_STARTUP=1` (or a startup-probe launch) restores the old
  block-until-ready behavior; on timeout it writes
  `%APPDATA%\Baluffo\desktop-bridge-startup-timeout.txt` with the reason and the
  newest bridge phase rows. The same file is written when a deferred launch's
  background readiness wait (`desktop_bridge_startup_timeout`) never completes.
- `BALUFFO_DESKTOP_STARTUP_TRACE_DISABLED=1` stops child-runtime phase rows;
  `BALUFFO_DESKTOP_STARTUP_TRACE=1` forces them on for a non-desktop run.

The startup journal rotates once at 24 MiB to
`desktop-startup-metrics.jsonl.1`, so "the entries stop" is a rotation, not a
silent crash.

### Closed desktop window leaves `Baluffo.exe` running

Fixed desktop-window builds shut down the owned launcher, site child, and bridge child shortly after the Baluffo browser window closes when no critical fetch, discovery, pipeline, or sync task is active. A regular user close records `desktop_regular_close_shutdown_requested` and should release launcher/site/bridge resources within the packaged 5s cleanup target. The frontend sends both beacon and keepalive-fetch close signals because Chromium can report a queued beacon and still drop it during shutdown. During unexpected active-work window loss, the launcher may keep the bridge alive temporarily for the existing background recovery path, but a user-confirmed active-work close records `desktop_confirmed_active_work_shutdown_requested` and must exit instead of reopening the browser. `/ops/health` polling alone must not keep the process tree alive.
Approved in-app desktop navigation between Jobs, Saved, and Admin pages must not shut the runtime down. A fast navigation is suppressed by the frontend's 2s navigation bypass. A navigation whose `pagehide` outlives that window records `desktop_regular_close_shutdown_requested`, but the replacement page's first `/desktop-local-data/session` request must cancel it with `desktop_regular_close_shutdown_cancelled` inside `REGULAR_DESKTOP_CLOSE_SHUTDOWN_GRACE_S` (2s). A runtime shutdown with no cancel event for that request is a regression in the settle path, not a user close.

If a visible desktop page closes unexpectedly with `admin_bridge_owner_session_exit_requested`, inspect `%APPDATA%\Baluffo\admin-bridge-events.jsonl` for Windows packaged desktop, or the configured data root for dev/custom `--data-dir` runs. Look for non-health page routes such as `/ops/task-state`, `/ops/dashboard-health`, `/tasks/run-jobs-pipeline-status`, or `/app/update-status` between the last lifecycle heartbeat and shutdown. Those page-originated routes are a fallback liveness signal; `/ops/health` remains excluded so the launcher watchdog cannot keep a closed window alive by itself.

For release or shutdown-path changes, run `npm run test:frontend:packaged:desktop-lifecycle-rehearsal`. It covers the false-idle case where lifecycle POST/beacon traffic stops while non-health page traffic continues, then verifies a signal-backed regular window shutdown releases the launcher, browser proof PID, and default desktop ports under the 5s target. The smoke uses CDP to attach to the packaged page, dispatches the page lifecycle close signal, and sends a Windows main-window close instead of `taskkill`. For active fetch/discovery/pipeline/sync close-confirmation changes, also run `npm run test:frontend:packaged:active-task-close-rehearsal`; it verifies the first confirmed active-task close exits without browser relaunch or fatal active-work handling.

Diagnostics:

| Check | Action |
|-------|--------|
| Startup trace | Inspect `%APPDATA%\Baluffo\desktop-startup-metrics.jsonl` for Windows packaged desktop, or the configured data root for dev/custom runs |
| Bridge events | Inspect `%APPDATA%\Baluffo\admin-bridge-events.jsonl`; repeated `/ops/health` entries should not advance the desktop-window owner activity timestamp |
| Session state | Inspect `%LOCALAPPDATA%\Baluffo\desktop-session.json` for stale `sitePid`, `bridgePid`, `sitePort`, and `bridgePort` values |
| Live ports | Check `127.0.0.1:8080` and `127.0.0.1:8877` only if the stuck `Baluffo.exe` children are still present |

### Desktop updater goes back to `Download` after starting or finishing a download

| Check | Action |
|-------|--------|
| Failed background download | Open the updater panel again and confirm whether it now shows the persisted error with `Try download again` |
| Persisted updater state | Inspect `%APPDATA%\Baluffo\updater\install-state.json` for `downloadState`, `installState`, and `lastError` |
| Handoff diagnostics | If the app reports that it could not confirm updater handoff, inspect `%APPDATA%\Baluffo\updater\handoff-diagnostics.json`; it records non-secret verifier predicates such as PID liveness and session match |
| Helper diagnostics | If install handoff starts, inspect `%APPDATA%\Baluffo\updater\desktop-updater-helper.*.log` and `desktop-updater-helper.diagnostics.jsonl` |
| Bad staged ZIP | Delete only the failed file under `%APPDATA%\Baluffo\updater\downloads\` if it remains after a failed attempt, then retry the download |

New Windows packaged installs use `%APPDATA%\Baluffo\updater\post-install-success.json` as the canonical updater success marker. During migration from older source helpers, `ship\data\updater\post-install-success.json` can also appear as a transition-only compatibility marker.

### Desktop update reports `rollback_failed` and refuses to retry

A failed rollback is terminal on purpose: the failed install and the retained last-good snapshot are left untouched so a retry cannot overwrite them. The update panel reports `Update needs repair` and offers **Repair install** for the Windows portable build. That action closes Baluffo, waits for the launcher and its children to exit, runs the helper repair, and reopens the build. The helper restores the retained snapshot when it is still usable and otherwise re-extracts the failed release from its verified ZIP, keeping `ship\data`. The panel then reports whether the repair completed or failed. If the action is unavailable, close Baluffo and choose one repair mode manually:

```powershell
# Put the retained last-good tree back and clear the terminal status.
.\BaluffoUpdater.exe --repair-desktop-install --data-dir "$env:APPDATA\Baluffo" --install-root "<portable-folder>" --mode restore-snapshot

# Rebuild the failed install from the signed release ZIP when the retained snapshot is gone.
.\BaluffoUpdater.exe --repair-desktop-install --data-dir "$env:APPDATA\Baluffo" --install-root "<portable-folder>" --mode reextract-zip --expect-version <version>

# Or accept a tree you already replaced (for example by re-extracting the released
# portable ZIP over the install folder), then discard the old snapshot and clear the status.
.\BaluffoUpdater.exe --repair-desktop-install --data-dir "$env:APPDATA\Baluffo" --install-root "<portable-folder>" --mode accept-install --expect-version <version> --discard-snapshot
```

`BaluffoUpdater.exe` reports the result in a dialog; from a source checkout, run the same flags with `python -m src.ship.desktop_updater`. `<data-dir>` is the runtime data directory (`%APPDATA%\Baluffo` for a default Windows install, or `ship\data` for a source run), and `<portable-folder>` is the folder that holds `Baluffo.exe` and `ship\`. All three modes leave `ship\data` untouched. `restore-snapshot` verifies the snapshot's `ship\app\current.txt` and `Baluffo.exe` before deleting anything and removes the snapshot only after a successful restore. `reextract-zip` re-verifies the release ZIP against the signed manifest digest, checks it contains `Baluffo.exe` and `ship\app\current.txt` before replacing anything, and refuses while a usable snapshot is still on disk. `accept-install` validates the current `Baluffo.exe` and `ship\app\current.txt`, and refuses while the old snapshot is still on disk unless `--discard-snapshot` is explicit. Do not clear `install-state.json` by hand: the terminal status is the only record that a good snapshot is being retained.

### Portable update from `v0.1.33` reports `install_handoff_unconfirmed`

`v0.1.33` can falsely reject a live Windows launcher during install handoff when the packaged runtime lacks optional `psutil`. A target ZIP cannot repair that already-installed source-side checker. Close Baluffo, extract a fixed portable release `v0.2.1` or newer, keep the old `ship\data\` available for first-launch migration or copy it into `%APPDATA%\Baluffo\`, and start the new `Baluffo.exe`. Do not move or rewrite the published `v0.2.0` release tag to work around this.

### Linux AppImage won't start

| Symptom | Action |
|---------|--------|
| `fuse: failed to exec` or `Cannot mount AppImage` | Install FUSE: `sudo apt install libfuse2` (Ubuntu 24.04+ ships FUSE3 by default, which is not compatible) |
| FUSE unavailable (container/headless CI) | Extract and run directly: `./Baluffo-*.AppImage --appimage-extract-and-run` |
| `GLIBC not found` | Build on the oldest supported glibc distro (CI uses `ubuntu-latest` / Ubuntu 24.04) |
| `Permission denied` | `chmod +x Baluffo-*.AppImage` |

### Linux AppImage update is refused

| Symptom | Action |
|---------|--------|
| Update panel says the AppImage's folder is not writable | The in-app update replaces the AppImage file itself, so it must live somewhere you own: move it out of `/opt` (or another root-owned directory) into your home directory and start it from there |
| No update panel at all, and the build is old | AppImages released before the in-app updater existed report updates as unavailable; download the newest AppImage from the release page once, and it can update itself afterwards |
| `Not enough free disk space next to the AppImage` | The updater stages the new build beside the current one and keeps a rollback copy, so it needs roughly three times the AppImage's size in that folder |

### Linux port already in use

```bash
# Find process using port 8877
lsof -i :8877
# or
fuser 8877/tcp

# Kill the process (replace <PID> with actual PID)
kill <PID>
```

### Linux system Chromium not found

Playwright frontend smoke tests need `chromium-browser` on Ubuntu 26.04 (bundled Chromium is not yet supported):

```bash
sudo apt install chromium-browser
```

Set `PLAYWRIGHT_SYSTEM_CHROMIUM=1` or use `npm run test:frontend:linux` which sets it automatically.

### Linux session paths

| Data | Windows | Linux |
|------|---------|-------|
| Config/data root | `%APPDATA%\Baluffo\` (packaged) | `~/.local/share/Baluffo/` (packaged AppImage; `XDG_DATA_HOME` and `BALUFFO_DATA_DIR` override). A source checkout keeps `ship_root/data`. |
| Session/transient | `%LOCALAPPDATA%\Baluffo\` | `~/.local/share/Baluffo/` (XDG data root) |
| Sync key | DPAPI (machine-protected) | System keyring, fallback `~/.config/baluffo/sync.key` (0o600) |

### Ship bundle launcher fails

| Check | Action |
|-------|--------|
| Version directory exists | Verify `app/versions/<version>` exists |
| current.txt valid | Check `app/current.txt` points to valid version |
| Permissions | Ensure scripts are not blocked by security policy |

### Packaged sync private-key validation fails during release build

| Check | Action |
|-------|--------|
| Failure text mentions packaged sync private key | Inspect the failing `scripts/build_ship_bundle.py` path before changing sync runtime behavior |
| Import or helper mismatch | Confirm the build script validates PEM data through `src/source_sync_crypto.py`, not a broad composition-root import |
| Local preflight passed but CI failed | Reproduce with a valid non-secret test PEM path or env value so the secret-backed generation path is actually exercised |
| Coverage gap | Add or inspect focused coverage near `tests/test_build_ship_bundle_import_closure.py` before loosening validation |

### Build fails

```powershell
# Ensure dependencies installed
python -m pip install -r requirements-lock.txt

# Rebuild frontend config
npm run build:frontend-runtime-config
```

---

## 6. Testing Issues

### Python tests fail with import errors

| Solution | Command |
|----------|---------|
| Set PYTHONPATH | `set PYTHONPATH=%CD%` then run tests |
| Install dev deps | `python -m pip install -r requirements-lock.txt` |

### Playwright smoke tests fail

| Check | Action |
|-------|--------|
| Python 3 default | Ensure `python` resolves to Python 3, not Python 2 |
| Bridge running | Start the bridge with `python src/admin_bridge.py --port 8877 --data-dir _out/local-rehearsal/web` before running smoke tests |
| Port available | Ensure port 8080 (web server) and 8877 (bridge) are free |

```powershell
# Override Playwright Python
set PLAYWRIGHT_PYTHON=py
npm run test:smoke
```

### Packaged Jobs pipeline smoke gets `ECONNREFUSED`

| Check | Action |
|-------|--------|
| Endpoint | Confirm the refusal is for `/tasks/run-jobs-pipeline-status` on the packaged bridge port |
| Smoke report | Download and inspect `packaged-desktop-smoke-report.json` or the lane-specific report artifact before relying on console output |
| Transient readiness | If retries later succeed, treat it as startup settling; if the retry window expires, inspect bridge stdout/stderr and runtime exit status |
| Product signal | Check whether the backend pipeline reached `stage=error` or emitted a non-empty `error` payload after startup |

### Packaged smoke failure summary raises `UnicodeEncodeError`

| Check | Action |
|-------|--------|
| Console encoding | Treat Windows `cp1252` or other non-UTF-8 console failures as diagnostic failures, not product proof |
| Masked root cause | Fix or use the console-safe failure printer before classifying the Playwright or packaged runtime error |
| Artifacts | Download the packaged smoke report and stdout/stderr files; they usually contain the real failure that console printing hid |

### Temp directory errors (Windows)

| Solution | Notes |
|----------|-------|
| Use --basetemp | `python -m pytest --basetemp ./temp_tests` |
| Use repo fixtures | Use `workspace_tmpdir()` fixture from `tests/helpers/temp_paths.py` |

---

## 7. Data & Storage Issues

### Data files corrupted or invalid JSON

| Solution | Notes |
|----------|-------|
| Restore from backup | Desktop packaged installs keep `data/backups/data-backup-*.zip` from before an update; it is an update-time snapshot of the whole data dir, not a runtime-database export |
| Regenerate | Delete file and re-run relevant command |
| Validate | Use JSON validator to check file syntax |

### Profile data lost after update

| Solution | Notes |
|----------|-------|
| Backup before update | Use Export Backup in Saved Jobs page |
| Check migration | Look for migration plan in `docs/RELEASE.md` |

### Runtime database is too large to drain

| Check | Action |
|-------|--------|
| Cleanup rate | Bounded generation deletion is roughly 7.3k rows/min on the live store; a full backlog can take weeks |
| Free space | Admin → Database storage → **Rebuild current feed** needs 1-3 GB free and copies only the published feed generation |
| Rollback | The old database is retained as `baluffo-runtime.db.pre-rebuild`; **Roll back** restores it, **Delete old database** frees the space after a confirmation and a live hash/count check |
| Superseded | A rebuild stops before installation when a write commits during the copy; run it again while the bridge is idle |

### Source registry in inconsistent state

| Solution | Notes |
|----------|-------|
| Reset to defaults | Delete registry files and `data/source-registry-tombstones.json`; they regenerate from defaults |
| Manual fix | Edit `data/source-registry-active.json`, `data/source-registry-pending.json`, or `data/source-registry-rejected.json` directly |

### Deleted source reappears after sync or discovery

| Check | Action |
|-------|--------|
| Tombstone ledger | Verify `data/source-registry-tombstones.json` contains the source identity |
| Restore path | Use the explicit restore-deleted route or Admin action before re-adding the source |
| Sync payload | Remember remote sync snapshots only carry `active` and `pending`; deleted rows are local-only tombstones |

---

## Diagnostic Commands

```powershell
# Check bridge health
curl http://127.0.0.1:8877/ops/health

# Check jobs feed
type data\jobs-unified.json | find /C "]"

# Check fetch report summary
python -c "import json; r=json.load(open('data/jobs-fetch-report.json')); print(f'Jobs: {r[\"summary\"][\"keptCount\"]}, Failed: {r[\"summary\"][\"failedSources\"]}')"

# Check discovery report
python -c "import json; r=json.load(open('data/source-discovery-report.json')); print(f'Candidates: {len(r.get(\"candidates\", []))}')"
```

---

## Where to Get Help

1. **Check logs:** `data/` directory contains `jobs-fetch-report.json`, `source-discovery-report.json`
2. **Architecture:** See [`architecture-ai-map.md`](architecture-ai-map.md) for system understanding
3. **Data contracts:** See [`DATA_CONTRACT.md`](DATA_CONTRACT.md) for expected data formats
4. **GitHub issues:** Search existing issues for similar problems
