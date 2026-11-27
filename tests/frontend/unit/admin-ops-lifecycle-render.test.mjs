import test from "node:test";
import assert from "node:assert/strict";
import {
  renderAdminOpsFetcherMetrics,
  renderAdminOpsKpis
} from "../../../frontend/admin/render.js";
import { createButtonMapEl as makeEl } from "./helpers/dom-test-helpers.mjs";

function visibleText(html) {
  return String(html).replace(/<[^>]*>/g, " ").replace(/\s+/g, " ").trim();
}

test("admin render: the probe lifecycle receipt reads as bounded fetches and an unclosed client", () => {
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
          pathDisplay: "/data/gamedevmap-audit-receipt.json",
          sizeBytes: 412,
          modifiedAt: "2026-10-12T14:54:04Z",
          summary: {},
          probeLifecycle: {
            batches: 1,
            fetchesStarted: 17,
            fetchesBoundedOut: 2,
            fetchesOutstandingAtExit: 1,
            clientFetchesOutstandingAtExit: 1,
            clientsUnclosed: 1,
            deadlineExits: 0
          },
          warnings: []
        }
      ]
    }
  });

  const text = visibleText(metricsEl.innerHTML);
  assert.match(text, /Probe lifecycle/i);
  assert.match(text, /client left unclosed/i);
  assert.match(text, /17 probe fetches/i);
  assert.match(text, /2 per-call timeouts/i);
  assert.match(text, /1 inside the shared client/i);
  assert.match(text, /1 clients unclosed/i);
  assert.match(metricsEl.innerHTML, /admin-ops-lifecycle-compact-fact/);
});

test("admin render: probe lifecycle KPI says so when no receipt is published, and when it is clean", () => {
  const pendingEl = makeEl();
  renderAdminOpsKpis(pendingEl, {}, "healthy", {});

  assert.match(pendingEl.innerHTML, /Probe lifecycle/i);
  assert.match(pendingEl.innerHTML, /no probe-wave receipt published/i);

  const cleanEl = makeEl();
  renderAdminOpsKpis(cleanEl, {
    probeLifecycle: {
      batches: 1,
      fetchesStarted: 17,
      fetchesBoundedOut: 0,
      fetchesOutstandingAtExit: 0,
      clientFetchesOutstandingAtExit: 0,
      clientsUnclosed: 0,
      deadlineExits: 0,
      // A receipt with no date is no longer rendered as clean; a fresh wave is.
      finishedAt: new Date(Date.now() - 60 * 60 * 1000).toISOString()
    }
  }, "healthy", {});

  const text = visibleText(cleanEl.innerHTML);
  assert.match(text, /Probe lifecycle/i);
  assert.match(cleanEl.innerHTML, /admin-status-chip healthy">clean</i);
  assert.match(text, /0 clients unclosed/i);
  assert.match(cleanEl.innerHTML, /class="admin-ops-lifecycle-facts"/);
  assert.doesNotMatch(cleanEl.innerHTML, /no probe-wave receipt published/i);
});

test("admin render: a probe that hit its bound but settled is clean, not attention", () => {
  const el = makeEl();
  renderAdminOpsKpis(el, {
    probeLifecycle: {
      batches: 1,
      fetchesStarted: 885,
      fetchesBoundedOut: 1,
      fetchesOutstandingAtExit: 0,
      clientFetchesOutstandingAtExit: 0,
      clientsUnclosed: 0,
      deadlineExits: 0,
      finishedAt: new Date(Date.now() - 60 * 60 * 1000).toISOString()
    }
  }, "healthy", {});

  const text = visibleText(el.innerHTML);
  assert.match(el.innerHTML, /admin-status-chip healthy">clean</i);
  assert.match(text, /1 per-call timeouts/i);
  assert.match(text, /1 settled before the batch left/i);
  assert.match(text, /0 still running at exit/i);
  assert.doesNotMatch(el.innerHTML, /probe attention/i);
});

test("admin render: the page-fetch receipt reads per source and marks a truncated reading", () => {
  const metricsEl = makeEl();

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
          sizeBytes: 2048,
          modifiedAt: "2026-10-13T09:00:00Z",
          summary: {},
          pageFetchLifecycle: {
            runId: "run-42",
            coverage: "partial",
            truncated: true,
            omittedCount: 7,
            sources: {
              gameprog: {
                source: "gameprog",
                runId: "run-42",
                state: "pending",
                coverage: "partial",
                truncated: true,
                omittedCount: 7,
                receiptCount: 3,
                rollup: {
                  batchCount: 3,
                  submitted: 12,
                  finished: 9,
                  failed: 1,
                  outstandingNow: 2,
                  pendingAsyncCleanup: 1,
                  state: "pending"
                }
              },
              gamesmap: {
                source: "gamesmap",
                runId: "run-42",
                state: "clean",
                coverage: "full",
                truncated: false,
                omittedCount: 0,
                receiptCount: 1,
                rollup: {
                  batchCount: 1,
                  submitted: 4,
                  finished: 4,
                  failed: 0,
                  outstandingNow: 0,
                  pendingAsyncCleanup: 0,
                  state: "clean"
                }
              }
            }
          },
          warnings: []
        }
      ]
    }
  });

  const text = visibleText(metricsEl.innerHTML);
  assert.match(text, /Page fetch lifecycle/i);
  assert.match(text, /gameprog/i);
  assert.match(text, /gamesmap/i);
  assert.match(text, /12 page fetches/i);
  assert.match(text, /2 still out/i);
  // A truncated reading must never render as clean, and the omitted count is visible.
  assert.match(text, /reading truncated/i);
  assert.match(text, /7 omitted/i);
});

test("admin render: page-fetch KPI says so when no receipt is published", () => {
  const pendingEl = makeEl();
  renderAdminOpsKpis(pendingEl, {}, "healthy", {});

  assert.match(pendingEl.innerHTML, /Page fetch lifecycle/i);
  assert.match(pendingEl.innerHTML, /no page-fetch receipt published/i);

  const cleanEl = makeEl();
  renderAdminOpsKpis(
    cleanEl,
    {
      pageFetchLifecycle: {
        runId: "run-1",
        sources: {
          gameprog: {
            source: "gameprog",
            state: "clean",
            coverage: "full",
            truncated: false,
            omittedCount: 0,
            receiptCount: 1,
            rollup: { batchCount: 1, submitted: 3, finished: 3, failed: 0, outstandingNow: 0, pendingAsyncCleanup: 0, state: "clean" }
          }
        }
      }
    },
    "healthy",
    {}
  );

  assert.doesNotMatch(cleanEl.innerHTML, /no page-fetch receipt published/i);
  assert.match(visibleText(cleanEl.innerHTML), /3 page fetches/i);
});

test("admin render: recovery failures do not turn a settled page lifecycle into attention", () => {
  const el = makeEl();
  renderAdminOpsKpis(el, {
    pageFetchLifecycle: {
      runId: "run-recovery",
      sources: {
        gameprog: {
          source: "gameprog",
          state: "clean",
          coverage: "full",
          truncated: false,
          omittedCount: 0,
          receiptCount: 1,
          failureStageCounts: { recovery_fetch: 204 },
          rollup: {
            batchCount: 1,
            submitted: 365,
            finished: 365,
            failed: 204,
            outstandingNow: 0,
            pendingAsyncCleanup: 0,
            state: "clean"
          }
        }
      }
    }
  }, "warning", {});

  const text = visibleText(el.innerHTML);
  assert.match(text, /lifecycle clean/i);
  assert.match(text, /204 failed/i);
  assert.match(text, /161 succeeded/i);
  assert.match(text, /204 failed \(55\.9%\)/i);
  assert.match(text, /Failure stages: 204 recovery guesses/i);
  assert.doesNotMatch(text, /page attention/i);
});

test("admin render: mixed page failures name website fetches and recovery guesses", () => {
  const el = makeEl();
  renderAdminOpsKpis(el, {
    pageFetchLifecycle: {
      runId: "run-mixed",
      sources: {
        gameprog: {
          source: "gameprog",
          state: "clean",
          coverage: "full",
          truncated: false,
          omittedCount: 0,
          receiptCount: 1,
          failureStageCounts: { website_fetch: 13, recovery_fetch: 192 },
          rollup: {
            batchCount: 1,
            submitted: 365,
            finished: 365,
            failed: 205,
            outstandingNow: 0,
            pendingAsyncCleanup: 0,
            state: "clean"
          }
        }
      }
    }
  }, "warning", {});

  const text = visibleText(el.innerHTML);
  assert.match(text, /205 failed/i);
  assert.match(text, /Failure stages: 192 recovery guesses, 13 website fetches/i);
  assert.doesNotMatch(text, /205 page fetches failed/i);
});
