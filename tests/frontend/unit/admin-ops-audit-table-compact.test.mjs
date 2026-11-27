import test from "node:test";
import assert from "node:assert/strict";

import { renderAdminOpsFetcherMetrics, renderAdminOpsKpis } from "../../../frontend/admin/render.js";
import { createRenderEl as makeEl } from "./helpers/dom-test-helpers.mjs";

function visibleText(html) {
  return String(html).replace(/<[^>]*>/g, " ").replace(/\s+/g, " ").trim();
}

test("admin render: audit artifact lifecycles use compact markup instead of KPI cards", () => {
  const metricsEl = makeEl();

  renderAdminOpsFetcherMetrics(metricsEl, {
    latestRun: {},
    history: {},
    discoveryAuditArtifacts: {
      ok: true,
      artifacts: [
        {
          name: "gamedevmap-receipt",
          exists: true,
          pathDisplay: "data/gamedevmap-audit-receipt.json",
          sizeBytes: 412,
          modifiedAt: "2026-11-27T09:00:00Z",
          summary: {},
          probeLifecycle: {
            batches: 1,
            fetchesStarted: 17,
            fetchesBoundedOut: 2,
            fetchesOutstandingAtExit: 1,
            clientFetchesOutstandingAtExit: 1,
            clientsUnclosed: 1,
            deadlineExits: 0,
            finishedAt: "2026-11-27T09:00:00Z"
          },
          warnings: []
        },
        {
          name: "page-fetch-lifecycle",
          exists: true,
          pathDisplay: "data/page-fetch-lifecycle.v1.json",
          sizeBytes: 1207,
          modifiedAt: "2026-11-27T09:01:00Z",
          summary: {},
          pageFetchLifecycle: {
            sources: {
              gameprog: {
                state: "clean",
                coverage: "full",
                truncated: false,
                omittedCount: 0,
                failureStageCounts: { recovery_fetch: 1 },
                rollup: {
                  submitted: 3,
                  finished: 3,
                  failed: 1,
                  outstandingNow: 0,
                  pendingAsyncCleanup: 0
                }
              }
            }
          },
          warnings: []
        }
      ]
    }
  }, null, {});

  const html = metricsEl.innerHTML;
  assert.match(html, /<th>Name<\/th><th>Summary<\/th><th>Probe lifecycle<\/th><th>Page fetch lifecycle<\/th>/);
  assert.match(html, /admin-ops-lifecycle-compact/);
  assert.match(html, /admin-ops-lifecycle-compact-fact/);
  assert.match(html, /admin-ops-lifecycle-compact-source/);
  assert.doesNotMatch(html, /class="admin-ops-lifecycle-facts"/);
  assert.doesNotMatch(html, /class="admin-ops-lifecycle-sources"/);

  const text = visibleText(html);
  assert.match(text, /17 probe fetches/i);
  assert.match(text, /2 per-call timeouts/i);
  assert.match(text, /3 page fetches/i);
  assert.match(text, /Failure stages: 1 recovery guess/i);
});

test("admin render: the KPI grid keeps the full lifecycle card markup", () => {
  const el = makeEl();

  renderAdminOpsKpis(el, {
    probeLifecycle: {
      batches: 1,
      fetchesStarted: 17,
      fetchesBoundedOut: 0,
      fetchesOutstandingAtExit: 0,
      clientFetchesOutstandingAtExit: 0,
      clientsUnclosed: 0,
      deadlineExits: 0,
      finishedAt: new Date().toISOString()
    }
  }, "healthy", {});

  assert.match(el.innerHTML, /class="admin-ops-lifecycle-facts"/);
  assert.match(el.innerHTML, /class="admin-ops-lifecycle-fact"/);
  assert.doesNotMatch(el.innerHTML, /admin-ops-lifecycle-compact/);
});
