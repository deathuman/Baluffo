import test from "node:test";
import assert from "node:assert/strict";
import { renderAdminOpsAuditArtifacts } from "../../../frontend/admin/render.js";
import { createButtonMapEl as makeEl } from "./helpers/dom-test-helpers.mjs";

function visibleText(html) {
  return String(html).replace(/<[^>]*>/g, " ").replace(/\s+/g, " ").trim();
}

function renderArtifact(row) {
  const el = makeEl();
  renderAdminOpsAuditArtifacts(el, {
    ok: true,
    artifacts: [{ name: "artifact", exists: true, modifiedAt: "", summary: {}, warnings: [], ...row }]
  });
  return el.innerHTML;
}

function renderProbe(probeLifecycle) {
  return renderArtifact({ probeLifecycle });
}

function renderPageFetch(pageFetchLifecycle) {
  return renderArtifact({ pageFetchLifecycle });
}

test("admin render: the probe lifecycle receipt reads as bounded fetches and an unclosed client", () => {
  const html = renderArtifact({
    name: "gamedevmap-receipt",
    pathDisplay: "/data/gamedevmap-audit-receipt.json",
    sizeBytes: 412,
    modifiedAt: "2026-10-12T14:54:04Z",
    probeLifecycle: {
      batches: 1,
      fetchesStarted: 17,
      fetchesBoundedOut: 2,
      fetchesOutstandingAtExit: 1,
      clientFetchesOutstandingAtExit: 1,
      clientsUnclosed: 1,
      deadlineExits: 0
    }
  });

  const text = visibleText(html);
  assert.match(text, /Probe lifecycle/i);
  assert.match(text, /client left unclosed/i);
  assert.match(text, /17 probe fetches/i);
  assert.match(text, /2 per-call timeouts/i);
  assert.match(text, /1 inside the shared client/i);
  assert.match(text, /1 clients unclosed/i);
  assert.match(html, /admin-ops-lifecycle-compact-fact/);
});

test("admin render: a fresh probe wave reads clean", () => {
  const html = renderProbe({
    batches: 1,
    fetchesStarted: 17,
    fetchesBoundedOut: 0,
    fetchesOutstandingAtExit: 0,
    clientFetchesOutstandingAtExit: 0,
    clientsUnclosed: 0,
    deadlineExits: 0,
    // A receipt with no date is no longer rendered as clean; a fresh wave is.
    finishedAt: new Date(Date.now() - 60 * 60 * 1000).toISOString()
  });

  assert.match(html, /admin-status-chip healthy">clean</i);
  assert.match(visibleText(html), /0 clients unclosed/i);
  assert.match(html, /admin-ops-lifecycle-compact-fact/);
});

test("admin render: a probe that hit its bound but settled is clean, not attention", () => {
  const html = renderProbe({
    batches: 1,
    fetchesStarted: 885,
    fetchesBoundedOut: 1,
    fetchesOutstandingAtExit: 0,
    clientFetchesOutstandingAtExit: 0,
    clientsUnclosed: 0,
    deadlineExits: 0,
    finishedAt: new Date(Date.now() - 60 * 60 * 1000).toISOString()
  });

  const text = visibleText(html);
  assert.match(html, /admin-status-chip healthy">clean</i);
  assert.match(text, /1 per-call timeouts/i);
  assert.match(text, /1 settled before the batch left/i);
  assert.match(text, /0 still running at exit/i);
  assert.doesNotMatch(html, /probe attention/i);
});

test("admin render: the page-fetch receipt reads per source and marks a truncated reading", () => {
  const html = renderArtifact({
    name: "page-fetch-lifecycle",
    pathDisplay: "/data/page-fetch-lifecycle.v1.json",
    sizeBytes: 2048,
    modifiedAt: "2026-10-13T09:00:00Z",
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
    }
  });

  const text = visibleText(html);
  assert.match(text, /Page fetch lifecycle/i);
  assert.match(text, /gameprog/i);
  assert.match(text, /gamesmap/i);
  assert.match(text, /12 page fetches/i);
  assert.match(text, /2 still out/i);
  // A truncated reading must never render as clean, and the omitted count is visible.
  assert.match(text, /reading truncated/i);
  assert.match(text, /7 omitted/i);
});

test("admin render: a settled page-fetch source reads its counters", () => {
  const html = renderPageFetch({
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
  });

  assert.match(visibleText(html), /3 page fetches/i);
  assert.match(html, /admin-status-chip healthy">lifecycle clean</);
});

test("admin render: recovery failures do not turn a settled page lifecycle into attention", () => {
  const html = renderPageFetch({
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
  });

  const text = visibleText(html);
  assert.match(text, /lifecycle clean/i);
  assert.match(text, /204 failed/i);
  assert.match(text, /161 succeeded/i);
  assert.match(text, /204 failed · \(55\.9%\)/i);
  assert.match(text, /Failure stages: 204 recovery guesses/i);
  assert.doesNotMatch(text, /page attention/i);
});

test("admin render: mixed page failures name website fetches and recovery guesses", () => {
  const html = renderPageFetch({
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
  });

  const text = visibleText(html);
  assert.match(text, /205 failed/i);
  assert.match(text, /Failure stages: 192 recovery guesses, 13 website fetches/i);
  assert.doesNotMatch(text, /205 page fetches failed/i);
});
