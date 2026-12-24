import test from "node:test";
import assert from "node:assert/strict";
import {
  renderAdminOpsAlerts,
  renderAdminOpsKpis,
  renderAdminOpsFetcherMetrics,
  renderAdminOpsSchedule,
  renderSourcesTableHtml
} from "../../../frontend/admin/render.js";
import {
  deriveSourceApprovalStatus,
  deriveSourceStatus,
  getSourceDiscoveryJobsCount,
  getSourceJobsFoundCount
} from "../../../frontend/admin/domain.js";
import { createRenderEl as makeEl } from "./helpers/dom-test-helpers.mjs";

test("admin render: alerts and kpis render healthy/critical states", () => {
  const alertsEl = makeEl();
  renderAdminOpsAlerts(alertsEl, []);
  assert.equal(alertsEl.innerHTML, "");

  const kpisEl = makeEl();
  renderAdminOpsKpis(kpisEl, {
    sevenDayFetchSuccessRate: 0.91,
    failedSourceRatioLatest: 0.12,
    pendingApprovalsCount: 4,
    avgFetchDurationMs7d: 3031504,
    medianFetchDurationMs7d: 12345,
    p90FetchDurationMs7d: 180000,
    fetchDurationSampleCount7d: 3,
    lastSuccessfulFetchAge: "12m ago"
  }, "critical");
  assert.match(kpisEl.innerHTML, /admin-status-chip critical/);
  assert.match(kpisEl.innerHTML, /91\.0%/);
  assert.match(kpisEl.innerHTML, /Fetch Duration \(7d\)/);
  assert.match(kpisEl.innerHTML, /12\.3s/);
  assert.match(kpisEl.innerHTML, /p90 3\.0m/);
  assert.match(kpisEl.innerHTML, /3 runs/);
  // The mean is still in the payload for compatibility; it must not be the headline.
  assert.doesNotMatch(kpisEl.innerHTML, /50\.5m/);
  assert.match(kpisEl.innerHTML, /Pending Sources/);
  assert.doesNotMatch(kpisEl.innerHTML, /Pending Approvals/);
});

test("admin render: duration pending copy follows the median key", () => {
  const el = makeEl();
  const labels = { medianFetchDurationMs7d: "Median pending", avgFetchDurationMs7d: "Average pending" };
  renderAdminOpsKpis(el, {}, "healthy", { fetchKpiPendingLabels: labels });
  assert.match(el.innerHTML, /Median pending/);
  assert.doesNotMatch(el.innerHTML, /Average pending/);
});

test("admin render: missing summary kpis remain pending instead of false zeros", () => {
  const kpisEl = makeEl();
  renderAdminOpsKpis(kpisEl, {
    pendingApprovalsCount: 812,
    registrySync: {
      activeCount: 2309,
      pendingCount: 812,
      countBasis: "storage",
      summaryExact: false
    }
  }, "healthy");

  assert.match(kpisEl.innerHTML, /Loading latest fetch KPI/);
  assert.match(kpisEl.innerHTML, /812/);
  assert.doesNotMatch(kpisEl.innerHTML, /Last Successful Fetch[\s\S]*unknown/);
  assert.doesNotMatch(kpisEl.innerHTML, /Fetch Success \(7d\)[\s\S]*0\.0%/);
  // Registry counts are the Sync section's detail now, not a KPI card.
  assert.doesNotMatch(kpisEl.innerHTML, /2[,.]309/);
});

test("admin render: null KPI text fields use terminal fallback copy", () => {
  const kpisEl = makeEl();
  renderAdminOpsKpis(kpisEl, { lastSuccessfulFetchAge: null }, "healthy", {
    fetchKpiPendingLabels: { lastSuccessfulFetchAge: "No successful fetch yet" }
  });

  assert.match(kpisEl.innerHTML, /No successful fetch yet/);
  assert.doesNotMatch(kpisEl.innerHTML, />null</i);
});

test("admin render: non-dismissible alerts omit dismiss control", () => {
  const alertsEl = makeEl();
  // Uses an Ops-owned alert id. `fetch_never_run` is suppressed here now that the
  // Action Center owns it, and this test is about the dismiss control, not ownership.
  renderAdminOpsAlerts(alertsEl, [
    { id: "pipeline_never_run", severity: "warning", message: "No successful fetch yet.", dismissible: false }
  ]);

  assert.match(alertsEl.innerHTML, /No successful fetch yet/i);
  assert.doesNotMatch(alertsEl.innerHTML, /Dismiss/i);
});

test("admin render: ops alerts defer Action Center-owned fetch and storage alerts", () => {
  // storage_unhealthy and browser_fallback_health come only from the fetch-KPI summary,
  // so an unfiltered banner flashed until the next history-only dashboard poll.
  const alertsEl = makeEl();
  const alerts = [
    ["stale_fetch", "Last successful fetch is older than 12h."],
    ["fetch_never_run", "No successful fetch has run yet."],
    ["browser_fallback_health", "Browser fallback environment blocked at context creation for 186 sources."],
    ["storage_unhealthy", "WAL checkpoint could not finish — 883.4 MB WAL on 519.8 MB database."],
    ["pipeline_never_run", "No successful full pipeline has run yet."]
  ].map(([id, message]) => ({ id, severity: "warning", message }));
  renderAdminOpsAlerts(alertsEl, alerts);

  // Only the Ops-owned alert survives; the four Action Center conditions are suppressed.
  const renderedIds = new Set([...alertsEl.innerHTML.matchAll(/data-alert-id="([^"]+)"/g)].map(m => m[1]));
  assert.deepEqual([...renderedIds], ["pipeline_never_run"]);
});

test("admin render: suppressing every alert still clears the container", () => {
  // The patch-in-place signature must be computed over the *filtered* rows: if it
  // were computed over the incoming ones, a payload of only-suppressed alerts would
  // keep a stale signature and leave the previous banner on screen.
  const alertsEl = makeEl();
  alertsEl.dataset = {};
  renderAdminOpsAlerts(alertsEl, [
    { id: "pipeline_never_run", severity: "warning", message: "Pipeline has not run." }
  ]);
  assert.match(alertsEl.innerHTML, /Pipeline has not run/i);

  renderAdminOpsAlerts(alertsEl, [
    { id: "stale_fetch", severity: "warning", message: "Last successful fetch is older than 12h." }
  ]);
  assert.equal(alertsEl.innerHTML, "", "a fully suppressed payload must clear the container");
});

test("admin render: fetcher metrics render the compact summary, failures and slowest tables", () => {
  const metricsEl = makeEl();
  renderAdminOpsFetcherMetrics(metricsEl, {
    latestRun: {
      durationMs: 240000,
      failedSources: 24,
      sourceCount: 90,
      sourceFailureRate: 24 / 90,
      duplicateRate: 0.06,
      outputYieldRate: 0.71,
      medianSourceDurationMs: 1200,
      p95SourceDurationMs: 45000,
      slowestSources: [{ name: "static_sources", durationMs: 31000 }]
    },
    history: {
      windowRuns: 7,
      medianDurationMs: 180000,
      averageDurationMs: 210000
    },
    failureSummary: {
      topLevelFailedSources: 1,
      detailFailureCount: 1,
      buckets: [
        { key: "extract_zero", count: 1, examples: ["ashby_sources"] },
        { key: "provider_rate_limited", count: 1, examples: ["InnoGames (Personio)"] }
      ]
    }
  });

  const html = metricsEl.innerHTML;
  assert.match(html, /admin-ops-fetcher-summary/);
  assert.match(html, /admin-ops-fetcher-failures-table/);
  assert.match(html, /admin-ops-fetcher-slowest-table/);
  assert.match(html, /admin-ops-fetcher-diagnostics/i);
  assert.doesNotMatch(html, /<details[^>]*admin-ops-fetcher-diagnostics[^>]*open/i);
  assert.match(html, /Top-level failed sources 1/);
  assert.match(html, /grouped detail failures 1/i);
  assert.match(html, /Extract Zero/i);
  assert.match(html, /Provider Rate Limited/i);
  assert.match(html, /InnoGames \(Personio\)/i);
  assert.match(html, /static_sources/);
  assert.match(html, /Raw evidence/i);
  assert.doesNotMatch(html, /admin-ops-metrics-section|Latest Runtime|Slowest stages|High-cost low-yield/i);
});

test("admin render: empty fetcher metrics render the on-demand diagnostics disclosure", () => {
  const metricsEl = makeEl();
  renderAdminOpsFetcherMetrics(metricsEl, null);

  assert.match(metricsEl.innerHTML, /Fetcher diagnostics/i);
  assert.doesNotMatch(metricsEl.innerHTML, /<h4[^>]*>Fetcher Diagnostics<\/h4>/);
  assert.match(metricsEl.innerHTML, /Open to load the latest fetch run/i);
  assert.doesNotMatch(metricsEl.innerHTML, /Browser fallback health:/i);
});

test("admin render: signature patching skips redundant alerts/kpis/schedule rewrites", () => {
  const alertsEl = makeEl();
  alertsEl.dataset = {};
  const alerts = [{ id: "a1", severity: "warning", message: "x" }];
  renderAdminOpsAlerts(alertsEl, alerts);
  assert.ok(alertsEl.dataset.opsAlertsSig);
  alertsEl.innerHTML = `${alertsEl.innerHTML}<!--keep-->`;
  renderAdminOpsAlerts(alertsEl, alerts);
  assert.match(alertsEl.innerHTML, /<!--keep-->/);
  renderAdminOpsAlerts(alertsEl, [{ id: "a1", severity: "warning", message: "x", dismissible: false }]);
  assert.doesNotMatch(alertsEl.innerHTML, /<!--keep-->/);
  assert.doesNotMatch(alertsEl.innerHTML, /Dismiss/);

  const kpisEl = makeEl();
  kpisEl.dataset = {};
  const kpis = {
    sevenDayFetchSuccessRate: 0.9,
    failedSourceRatioLatest: 0.1,
    pendingApprovalsCount: 2,
    avgFetchDurationMs7d: 1000,
    lastSuccessfulFetchAge: "5m"
  };
  renderAdminOpsKpis(kpisEl, kpis, "healthy");
  assert.ok(kpisEl.dataset.opsKpisSig);
  kpisEl.innerHTML = `${kpisEl.innerHTML}<!--keep-->`;
  renderAdminOpsKpis(kpisEl, kpis, "healthy");
  assert.match(kpisEl.innerHTML, /<!--keep-->/);

  const scheduleEl = makeEl();
  scheduleEl.dataset = {};
  const schedule = { pipeline: { enabled: true, intervalHours: 12 } };
  const latest = { kpis: { lastRunResult: { type: "fetch", status: "ok", finishedAt: "2026-03-08T08:00:00.000Z" } } };
  renderAdminOpsSchedule(scheduleEl, schedule, latest);
  assert.ok(scheduleEl.dataset.opsScheduleSig);
  scheduleEl.innerHTML = `${scheduleEl.innerHTML}<!--keep-->`;
  renderAdminOpsSchedule(scheduleEl, schedule, latest);
  assert.match(scheduleEl.innerHTML, /<!--keep-->/);
});

test("admin render: active excluded rows include a tooltip with the exclusion reason", () => {
  const excludedHtml = renderSourcesTableHtml(
    [
      {
        id: "source-1",
        name: "Excluded Source",
        adapter: "static",
        studio: "Studio A",
        status: "excluded",
        exclusionReason: "cache_within_freshness_window"
      }
    ],
    "active",
    row => Number(row.jobsFound || 0),
    row => row._lastStatus || row.status
  );

  assert.match(excludedHtml, /admin-status-chip warning" data-tooltip="Excluded: cache_within_freshness_window"/);
  assert.match(excludedHtml, />excluded<\/span>/i);

  const healthyHtml = renderSourcesTableHtml(
    [
      {
        id: "source-2",
        name: "Healthy Source",
        adapter: "static",
        studio: "Studio B",
        status: "ok"
      }
    ],
    "active",
    row => Number(row.jobsFound || 0),
    row => row._lastStatus || row.status
  );

  assert.doesNotMatch(healthyHtml, /Excluded:/);
  assert.doesNotMatch(healthyHtml, /Error:/);
});

test("admin render: pending and active warning statuses explain the warning on hover", () => {
  const pendingHtml = renderSourcesTableHtml(
    [
      {
        id: "source-warning-pending",
        name: "Pending Warning Source",
        adapter: "static",
        studio: "Studio Pending",
        status: "warning",
        warningReason: "latest probe returned partial metadata"
      }
    ],
    "pending",
    row => Number(row.jobsFound || 0),
    row => row._lastStatus || row.status
  );

  assert.match(
    pendingHtml,
    /admin-status-chip warning" data-tooltip="Warning: latest probe returned partial metadata">warning<\/span>/
  );

  const activeHtml = renderSourcesTableHtml(
    [
      {
        id: "source-warning-active",
        name: "Active Warning Source",
        adapter: "greenhouse",
        studio: "Studio Active",
        status: "warning",
        lastProbedAt: "2026-05-14T18:28:34.000Z"
      }
    ],
    "active",
    row => Number(row.jobsFound || 0),
    row => row._lastStatus || row.status
  );

  assert.match(
    activeHtml,
    /admin-status-chip warning" data-tooltip="Warning: source was probed, but no confirmed healthy check result is available yet\.">warning<\/span>/
  );
});

test("admin render: probe-evidence statuses render healthy ok and critical error chips", () => {
  const html = renderSourcesTableHtml(
    [
      {
        id: "probe-ok",
        name: "Probe OK (Greenhouse)",
        adapter: "greenhouse",
        studio: "Probe OK",
        jobsFound: 2,
        lastProbedAt: "2026-01-02T00:00:00Z",
        probeEvidence: { status: "ok", jobsFound: 2 }
      },
      {
        id: "probe-404",
        name: "Probe Missing (Greenhouse)",
        adapter: "greenhouse",
        studio: "Probe Missing",
        jobsFound: 0,
        lastProbedAt: "2026-01-02T00:00:00Z",
        probeEvidence: { status: 404, jobsFound: 0, error: "HTTP 404" }
      }
    ],
    "pending",
    row => Number(row.jobsFound || 0).toLocaleString(),
    row => deriveSourceStatus(row)
  );

  assert.match(
    html,
    /data-source-id="probe-ok"[\s\S]*?admin-status-chip healthy"[^>]*>ok<\/span>/
  );
  assert.match(
    html,
    /data-source-id="probe-404"[\s\S]*?admin-status-chip critical"[^>]*>error<\/span>/
  );
});

test("admin render: pending source table separates approval jobs from fetch health", () => {
  const html = renderSourcesTableHtml(
    [
      {
        id: "ashby:board_url:https://jobs.ashbyhq.com/scopely",
        name: "Scopely (Ashby)",
        adapter: "ashby",
        studio: "Scopely",
        jobsFound: 0,
        sampleCount: 0,
        _lastKeptCount: 179,
        _lastStatus: "ok"
      },
      {
        id: "static:listing_url:https://example.com/jobs",
        name: "Example (Manual Website)",
        adapter: "static",
        studio: "Example",
        jobsFound: 3,
        _lastStatus: "ok"
      }
    ],
    "pending",
    row => Number.isFinite(getSourceDiscoveryJobsCount(row)) ? getSourceDiscoveryJobsCount(row).toLocaleString() : "N/A",
    row => deriveSourceStatus(row),
    (row, mode) => deriveSourceApprovalStatus(row, mode)
  );

  assert.match(html, /<div class="admin-cell" data-label="Jobs">0<\/div>/);
  assert.match(html, /Blocked: 0 discovery jobs/);
  assert.match(html, /<div class="admin-cell" data-label="Jobs">3<\/div>/);
  assert.match(html, /Auto-approvable/);
});

test("admin render: active approval uses canonical stateChangedBy actor", () => {
  const html = renderSourcesTableHtml(
    [
      {
        id: "static:listing_url:https://careers.nintendo.com/jobs",
        name: "Nintendo (Manual Website)",
        adapter: "static",
        studio: "Nintendo",
        jobsFound: 12,
        approvedBy: "registry_migration_v2",
        stateChangedBy: "discovery_auto_approve"
      }
    ],
    "active",
    row => Number.isFinite(getSourceJobsFoundCount(row)) ? getSourceJobsFoundCount(row).toLocaleString() : "N/A",
    row => deriveSourceStatus(row),
    (row, mode) => deriveSourceApprovalStatus(row, mode)
  );

  assert.match(html, /Live: discovery_auto_approve/);
  assert.doesNotMatch(html, /Live: registry_migration_v2/);
});

test("admin render: source table virtual window caps rendered rows and adds spacers", () => {
  const rows = Array.from({ length: 120 }, (_, index) => ({
    id: `source-${index}`,
    name: `Source ${index}`,
    adapter: "static",
    studio: `Studio ${index}`,
    jobsFound: index,
    status: "ok"
  }));
  const html = renderSourcesTableHtml(
    rows,
    "active",
    row => Number(row.jobsFound || 0).toLocaleString(),
    row => row.status,
    () => ({ label: "Live", tone: "healthy" }),
    {
      virtual: true,
      startIndex: 40,
      endIndex: 71,
      rowHeightPx: 52,
      selectedSourceIds: new Set(["source-42"])
    }
  );

  const renderedRows = html.match(/admin-user-row admin-source-row/g) || [];
  assert.equal(renderedRows.length, 31);
  assert.match(html, /data-virtualized="true"/);
  assert.match(html, /data-window-start="40"/);
  assert.match(html, /height: 2080px/);
  assert.match(html, /Source 40/);
  assert.match(html, /Source 70/);
  assert.doesNotMatch(html, /Source 39/);
  assert.doesNotMatch(html, /Source 71/);
  assert.match(html, /data-source-id="source-42"[^>]* checked/);
});
