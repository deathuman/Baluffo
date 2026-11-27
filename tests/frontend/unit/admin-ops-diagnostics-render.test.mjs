import test from "node:test";
import assert from "node:assert/strict";
import {
  renderAdminOpsDedupLists,
  renderAdminOpsFetcherMetrics
} from "../../../frontend/admin/render.js";
import { createButtonMapEl as makeEl } from "./helpers/dom-test-helpers.mjs";

function failureSummary() {
  return {
    topLevelFailedSources: 2,
    detailFailureCount: 3,
    buckets: [
      { key: "extract_zero", count: 1, examples: ["ashby_sources"] },
      { key: "provider_rate_limited", count: 2, examples: ["InnoGames (Personio)"] }
    ],
    deadlineRows: [
      { name: "Slow Board", kind: "request_cap", error: "time_budget_exceeded" }
    ]
  };
}

test("admin render: the fetcher panel is one summary with failures and slowest tables", () => {
  const metricsEl = makeEl();
  renderAdminOpsFetcherMetrics(metricsEl, {
    latestRun: {
      runId: "fetch-2026-11-27",
      startedAt: "2026-11-27T09:00:00Z",
      durationMs: 240000,
      inputCount: 900,
      outputCount: 640,
      sourceCount: 90,
      failedSources: 24,
      sourceFailureRate: 24 / 90,
      duplicateRate: 0.06,
      medianSourceDurationMs: 1200,
      p95SourceDurationMs: 45000,
      slowestSources: [{ name: "static_sources", durationMs: 31000, keptCount: 80 }]
    },
    history: { windowRuns: 7, medianDurationMs: 180000, averageDurationMs: 210000 },
    failureSummary: failureSummary()
  });

  const html = metricsEl.innerHTML;
  assert.match(html, /Fetcher Diagnostics/);
  assert.match(html, /admin-ops-fetcher-summary/);
  assert.match(html, /Latest run/);
  assert.match(html, /Runtime/);
  assert.match(html, /Failed sources/);
  assert.match(html, /Duplicate rate/);
  assert.match(html, /admin-ops-fetcher-failures-table/);
  assert.match(html, /admin-ops-fetcher-slowest-table/);
  assert.match(html, /Top-level failed sources 2/);
  assert.match(html, /grouped detail failures 3/i);
  assert.match(html, /static deadline cuts 1/i);
  assert.match(html, /Extract Zero/i);
  assert.match(html, /Provider Rate Limited/i);
  assert.match(html, /InnoGames \(Personio\)/i);
  assert.match(html, /deadline: request cap/i);
  assert.match(html, /Slow Board/);
  assert.match(html, /static_sources/);
  assert.match(html, /31.0s|31s/);
  assert.match(html, /Raw evidence/);
  assert.match(html, /Copy evidence/);
  // Every surface that used to be a fetcher section is gone from this panel.
  assert.doesNotMatch(html, /admin-ops-metrics-section/);
  assert.doesNotMatch(html, /Task Status|Task Failure Attempts|Frontend Performance|Backend Performance/i);
  assert.doesNotMatch(html, /Source Health|Source Policy Signals|Dedup Review/i);
  assert.doesNotMatch(html, /Debug diagnostics|Load debug diagnostics/);
  assert.doesNotMatch(html, /data-ops-diagnostics-copy/);
});

test("admin render: the single copy action carries bounded evidence", () => {
  const copyButton = {
    addEventListener(_event, handler) {
      this.click = handler;
    }
  };
  const metricsEl = makeEl({
    '[data-action="copy-fetcher-evidence"]': [copyButton]
  });
  const copied = [];
  renderAdminOpsFetcherMetrics(metricsEl, {
    latestRun: {
      durationMs: 240000,
      duplicateRate: 0.1,
      dedupEvidence: { rawLargeThing: [{ hidden: true }] },
      slowestSources: Array.from({ length: 8 }, (_row, index) => ({
        name: `Source ${index}`,
        status: "ok",
        keptCount: index
      }))
    },
    history: { windowRuns: 3, medianDurationMs: 120000, averageDurationMs: 180000 },
    failureSummary: failureSummary()
  }, {
    onCopyFetcherEvidence: evidence => copied.push(evidence)
  });

  assert.equal(metricsEl.innerHTML.match(/data-action="copy-fetcher-evidence"/g)?.length, 1);
  copyButton.click();

  assert.equal(copied.length, 1);
  const evidence = copied[0];
  assert.equal(evidence.latestRun.durationMs, 240000);
  assert.equal(evidence.history.windowRuns, 3);
  assert.equal(evidence.failures.topLevelFailedSources, 2);
  assert.equal(evidence.failures.buckets.length, 2);
  assert.equal(evidence.slowestSources.length, 8);
  const serialized = JSON.stringify(evidence);
  assert.doesNotMatch(serialized, /dedupEvidence|rawLargeThing|recommendedApiPayload|token=/i);
});

test("admin render: the audit artifact lifecycle table stays outside the fetcher disclosure", () => {
  const refreshButton = {
    addEventListener(_event, handler) {
      this.click = handler;
    }
  };
  const metricsEl = makeEl({
    '[data-action="refresh-discovery-audit-artifacts"]': [refreshButton]
  });
  let refreshed = 0;

  renderAdminOpsFetcherMetrics(metricsEl, {
    latestRun: {},
    history: {},
    discoveryAuditArtifacts: {
      ok: true,
      artifacts: [
        {
          name: "page-fetch-lifecycle",
          exists: true,
          pathDisplay: "/data/page-fetch-lifecycle.v1.json",
          sizeBytes: 262144,
          modifiedAt: "2026-10-13T09:00:00Z",
          summary: { status: "ok" },
          pageFetchLifecycle: {
            sources: {
              gameprog: {
                state: "clean",
                coverage: "full",
                truncated: false,
                omittedCount: 0,
                rollup: { submitted: 3, finished: 3, failed: 1, outstandingNow: 0, pendingAsyncCleanup: 0 }
              }
            }
          },
          warnings: []
        }
      ]
    }
  }, {
    onRefreshAuditArtifacts: () => { refreshed += 1; }
  });

  const html = metricsEl.innerHTML;
  const fetcherDetails = html.match(/<details id="admin-ops-fetcher-diagnostics"[\s\S]*?<\/details>/)?.[0] || "";
  assert.ok(fetcherDetails, "expected the fetcher disclosure");
  assert.doesNotMatch(fetcherDetails, /Discovery audit artifacts/);
  assert.match(html, /Discovery audit artifacts/);
  assert.match(html, /<th>Name<\/th><th>Summary<\/th><th>Probe lifecycle<\/th><th>Page fetch lifecycle<\/th>/);
  assert.match(html, /admin-ops-lifecycle-compact/);

  refreshButton.click();
  assert.equal(refreshed, 1);
});

test("admin render: dedup diagnostics live in the Dedup Lists panel, not the fetcher panel", () => {
  const metricsEl = makeEl();
  const dedupEl = makeEl();
  const metrics = {
    latestRun: {
      dedupEvidence: {
        mergeReasonCounts: { secondaryKey: 2 },
        currentRunMergeExamples: [{ title: "Designer", company: "Studio", mergeReason: "secondaryKey" }],
        providerStaticDisagreementExamples: [
          {
            title: "Designer",
            company: "Studio",
            dedupKey: "designer|studio",
            bundleEvidenceOrigin: "current_run",
            disagreementClassification: "same_job_different_urls",
            providerSources: ["provider"],
            staticSources: ["static"]
          }
        ]
      },
      sourceHealth: {
        zeroKeptNeedsReview: [{ name: "Source A", status: "ok", keptCount: 0 }]
      }
    },
    history: {}
  };

  renderAdminOpsFetcherMetrics(metricsEl, metrics);
  renderAdminOpsDedupLists(dedupEl, metrics);

  assert.doesNotMatch(metricsEl.innerHTML, /Dedup supporting diagnostics|Dedup Audit Gate/i);
  assert.doesNotMatch(metricsEl.innerHTML, /data-dedup-review-action/);
  assert.match(dedupEl.innerHTML, /<details class="admin-ops-metrics-details admin-ops-dedup-details">/i);
  assert.match(dedupEl.innerHTML, /Dedup supporting diagnostics/i);
  assert.match(dedupEl.innerHTML, /Dedup Audit Gate/i);
  assert.doesNotMatch(metricsEl.innerHTML, /merge-btn|unmerge-btn|cleanup-btn|lifecycle-btn/i);
  assert.doesNotMatch(dedupEl.innerHTML, /merge-btn|unmerge-btn|cleanup-btn|lifecycle-btn/i);
});

test("admin render: an empty payload renders the on-demand disclosure", () => {
  const metricsEl = makeEl();
  renderAdminOpsFetcherMetrics(metricsEl, null);

  assert.match(metricsEl.innerHTML, /Fetcher Diagnostics/);
  assert.match(metricsEl.innerHTML, /Open to load the latest fetch run/);
  assert.doesNotMatch(metricsEl.innerHTML, /admin-ops-fetcher-summary/);
});

test("admin render: the deadline count is the true total while the table stays bounded", () => {
  const metricsEl = makeEl();
  const deadlineRows = Array.from({ length: 12 }, (_row, index) => ({
    name: `Board ${index}`,
    kind: "batch_deadline",
    error: "page batch deadline exceeded"
  }));
  const metrics = {
    latestRun: {},
    history: {},
    failureSummary: {
      topLevelFailedSources: 0,
      detailFailureCount: 0,
      buckets: [],
      deadlineRows
    }
  };

  renderAdminOpsFetcherMetrics(metricsEl, metrics);

  assert.match(metricsEl.innerHTML, /static deadline cuts 12/i);
  const table = metricsEl.innerHTML.match(
    /<table class="admin-table admin-ops-fetcher-failures-table">[\s\S]*?<\/table>/
  )?.[0] || "";
  assert.equal((table.match(/deadline: page-batch deadline/g) || []).length, 8);

  metrics.failureSummary = { ...metrics.failureSummary, deadlineRows: deadlineRows.slice(0, 2) };
  renderAdminOpsFetcherMetrics(metricsEl, metrics);

  assert.match(metricsEl.innerHTML, /static deadline cuts 2/i);
});
