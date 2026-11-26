import test from "node:test";
import assert from "node:assert/strict";

import { createStorageBreakdownController } from "../../../frontend/admin/app/storage-breakdown.js";
import {
  renderStorageTablesHtml,
  renderStorageTablesMessageHtml
} from "../../../frontend/admin/render/storage-tables.js";
import { createElement } from "./helpers/admin-controller-test-helpers.mjs";

const TABLE_SIZES = {
  status: "ok",
  estimated: true,
  complete: true,
  databaseBytes: 10_000,
  allocatedBytes: 8_000,
  freelistBytes: 2_000,
  tables: [{ name: "source_runs", bytes: 6_000, share: 0.75, rowCount: 1_200 }],
  otherBytes: 1_000
};

const DIAGNOSTIC = {
  status: "complete",
  runId: "storage_diag_abc123",
  databaseBytes: 10_000,
  walBytes: 0,
  capturedAt: "2026-11-11T10:00:00.000Z",
  durationMs: 12,
  tableSizes: {
    status: "ok",
    method: "dbstat",
    allocatedBytes: 8_000,
    freelistBytes: 0,
    tables: [
      {
        name: "job_sources",
        tableBytes: 5_000,
        indexBytes: 1_000,
        bytes: 6_000,
        share: 0.75
      }
    ],
    otherBytes: 1_000
  },
  jobSources: {
    rowCount: 2,
    payloadBytes: 400,
    contentBytes: 500,
    generationCount: 1,
    tableBytes: 6_000,
    byGeneration: [
      {
        generation: "gen-current",
        rowCount: 2,
        payloadBytes: 400,
        contentBytes: 500,
        isCurrent: true,
        lastUpdatedAt: "2026-11-11T09:00:00.000Z"
      }
    ]
  }
};

const QUICK_DIAGNOSTIC = {
  mode: "quick",
  status: "complete",
  runId: "storage_diag_quick123",
  databaseBytes: 10_000,
  walBytes: 0,
  pageSize: 4096,
  pageCount: 2,
  freelistBytes: 100,
  capturedAt: "2026-11-11T10:00:00.000Z",
  durationMs: 8,
  feedState: {
    currentGeneration: "gen-current",
    currentRowCount: 2,
    currentSourceCount: 3,
    currentPublishedAt: "2026-11-11T09:00:00.000Z"
  },
  rowBytesProbe: {
    status: "ok",
    method: "bounded-rowid-sample",
    currentComplete: true,
    totalComplete: true,
    currentBytes: 400,
    oldBytes: 1_600,
    totalBytes: 2_000,
    currentShare: 0.2,
    oldShare: 0.8,
    classification: "old-generations",
    summary: "Most sampled row bytes are in older generations (20.0% current).",
    tables: [
      {
        table: "job_sources",
        currentBytes: 300,
        oldBytes: 1_200,
        totalBytes: 1_500,
        currentRows: 2,
        currentShare: 0.2,
        status: "ok"
      }
    ],
    warnings: []
  },
  jobSourcesByGeneration: {
    listedRowCount: 2,
    generationCount: 1,
    truncated: false,
    scope: "current",
    byGeneration: [
      { generation: "gen-current", rowCount: 2, isCurrent: true, isOrphan: false }
    ]
  },
  jobsByGeneration: {
    listedRowCount: 2,
    generationCount: 1,
    truncated: false,
    scope: "current",
    byGeneration: [
      { generation: "gen-current", rowCount: 2, isCurrent: true, isOrphan: false }
    ]
  }
};

function fixture({
  payload = { storage: { tableSizes: TABLE_SIZES } },
  reject = null,
  postPayload = { started: true, storageDiagnostic: DIAGNOSTIC },
  cancelPayload = null,
  postReject = null,
  shouldDefer = () => false,
  downloadJson = null
} = {}) {
  const calls = [];
  const postCalls = [];
  const downloads = [];
  const listeners = {};
  const quickReportEl = createElement();
  const refs = {
    adminStorageTablesEl: createElement({
      open: false,
      addEventListener(type, handler) {
        listeners.toggle = handler;
      }
    }),
    adminStorageTablesStatusEl: createElement(),
    adminStorageTablesBodyEl: createElement({ querySelector: () => quickReportEl }),
    adminStorageTablesRefreshBtnEl: createElement({
      addEventListener(type, handler) {
        listeners.refresh = handler;
      }
    }),
    adminStorageQuickCheckBtnEl: createElement({
      addEventListener(type, handler) {
        listeners.quickCheck = handler;
      }
    }),
    adminStorageDiagnosticBtnEl: createElement({
      addEventListener(type, handler) {
        listeners.diagnostic = handler;
      }
    }),
    adminStorageDiagnosticCancelBtnEl: createElement({
      addEventListener(type, handler) {
        listeners.cancel = handler;
      }
    }),
    adminStorageDiagnosticExportBtnEl: createElement({
      hidden: true,
      addEventListener(type, handler) {
        listeners.export = handler;
      }
    }),
    adminStorageDiagnosticStatusEl: createElement(),
    adminStorageDiagnosticBodyEl: createElement()
  };
  const controller = createStorageBreakdownController({
    refs,
    getBridge: async (path, options) => {
      calls.push({ path, options });
      if (reject) throw reject;
      return payload;
    },
    postBridge: async (path, payloadBody, options) => {
      postCalls.push({ path, payload: payloadBody, options });
      if (postReject) throw postReject;
      return path.endsWith("/cancel") && cancelPayload ? cancelPayload : postPayload;
    },
    downloadJson: downloadJson || ((filename, content) => {
      downloads.push({ filename, content });
    }),
    formatBytes: value => `${value} B`,
    renderStorageTablesHtml,
    renderStorageTablesMessageHtml,
    shouldDefer
  });
  return { controller, refs, quickReportEl, calls, postCalls, downloads, listeners };
}


test("storage breakdown defers without calling storage health", async () => {
  const f = fixture({ shouldDefer: () => true });
  await f.controller.load();

  assert.equal(f.calls.length, 0);
  assert.match(f.refs.adminStorageTablesBodyEl.innerHTML, /deferred while an active run/i);
  assert.equal(f.refs.adminStorageTablesStatusEl.textContent, "Deferred");
});

test("storage breakdown reads on first open, not at init", async () => {
  const f = fixture();
  f.controller.init();

  assert.equal(f.calls.length, 0, "binding the panel must not read storage health");

  f.refs.adminStorageTablesEl.open = true;
  f.listeners.toggle();
  await new Promise(resolve => setImmediate(resolve));

  assert.equal(f.calls.length, 2);
  assert.equal(f.calls[1].path, "/ops/storage-reclaim");
});

test("storage breakdown reuses the first read and keeps refresh as the override", async () => {
  const f = fixture();
  f.controller.init();

  f.refs.adminStorageTablesEl.open = true;
  f.listeners.toggle();
  await new Promise(resolve => setImmediate(resolve));

  f.refs.adminStorageTablesEl.open = false;
  f.listeners.toggle();
  f.refs.adminStorageTablesEl.open = true;
  f.listeners.toggle();
  await new Promise(resolve => setImmediate(resolve));

  assert.equal(f.calls.filter(call => call.path === "/ops/storage-health").length, 1);

  f.listeners.refresh();
  await new Promise(resolve => setImmediate(resolve));

  assert.equal(f.calls.filter(call => call.path === "/ops/storage-health").length, 2);
});

test("storage breakdown retries on the next open after a failed read", async () => {
  const f = fixture({ reject: new Error("bridge down") });
  f.controller.init();

  f.refs.adminStorageTablesEl.open = true;
  f.listeners.toggle();
  await new Promise(resolve => setImmediate(resolve));

  assert.equal(f.calls.filter(call => call.path === "/ops/storage-health").length, 1);

  f.refs.adminStorageTablesEl.open = false;
  f.listeners.toggle();
  f.refs.adminStorageTablesEl.open = true;
  f.listeners.toggle();
  await new Promise(resolve => setImmediate(resolve));

  assert.equal(f.calls.filter(call => call.path === "/ops/storage-health").length, 2);
});

test("storage breakdown loads once with a bounded non-reachability read", async () => {
  const f = fixture();
  await f.controller.load();

  assert.equal(f.calls[0].path, "/ops/storage-health");
  for (const { options } of f.calls) {
    assert.equal(options.affectsReachability, false);
    assert.equal(options.timeoutMs, 5000);
  }
  assert.match(f.refs.adminStorageTablesBodyEl.innerHTML, /source_runs/);
  assert.equal(f.refs.adminStorageTablesStatusEl.textContent, "Estimated snapshot");
});

test("storage breakdown forwards the startup-lane allowance to the defer predicate", async () => {
  const seen = [];
  const f = fixture({
    shouldDefer: options => {
      seen.push(options);
      return !options?.allowStartupBridgeLane;
    }
  });
  await f.controller.load({ allowStartupBridgeLane: true });

  assert.deepEqual(seen, [{ allowStartupBridgeLane: true }]);
  assert.equal(f.calls.filter(call => call.path === "/ops/storage-health").length, 1);
  assert.equal(f.refs.adminStorageTablesStatusEl.textContent, "Estimated snapshot");
});

test("refresh click reloads the breakdown", async () => {
  const f = fixture();
  f.controller.init();

  await f.listeners.refresh();

  assert.equal(f.calls.filter(call => call.path === "/ops/storage-health").length, 1);
});

test("exact diagnostic starts in the background and renders its result", async () => {
  const f = fixture();
  f.controller.init();

  await f.controller.startExactDiagnostic();

  assert.equal(f.postCalls.length, 1);
  assert.equal(f.postCalls[0].path, "/ops/storage-diagnostic");
  assert.equal(f.postCalls[0].options.affectsReachability, false);
  assert.match(f.refs.adminStorageDiagnosticBodyEl.innerHTML, /job_sources by feed generation/);
  assert.match(f.refs.adminStorageDiagnosticBodyEl.innerHTML, /gen-current/);
  assert.match(f.refs.adminStorageDiagnosticBodyEl.innerHTML, /dbstat exact/);
  assert.match(f.refs.adminStorageDiagnosticBodyEl.innerHTML, /Technical details/);
  assert.match(f.refs.adminStorageDiagnosticBodyEl.innerHTML, /data-generation-id="gen-current"/);
  assert.equal(f.refs.adminStorageDiagnosticStatusEl.textContent, "Audit complete");
  assert.equal(f.refs.adminStorageDiagnosticExportBtnEl.hidden, false);
});

test("quick check starts with quick mode and renders generation counts", async () => {
  const f = fixture({
    postPayload: { started: true, storageDiagnostic: QUICK_DIAGNOSTIC }
  });
  f.controller.init();

  await f.controller.startQuickCheck();

  assert.equal(f.postCalls.length, 1);
  assert.equal(f.postCalls[0].path, "/ops/storage-diagnostic");
  assert.deepEqual(f.postCalls[0].payload, { mode: "quick" });
  assert.doesNotMatch(
    f.quickReportEl.innerHTML,
    /Current feed/,
    "the quick check report carries the space estimate, not a second feed card"
  );
  assert.match(f.quickReportEl.innerHTML, /Space used by saved rows/);
  assert.match(f.quickReportEl.innerHTML, /gen-current/);
  assert.match(f.quickReportEl.innerHTML, /Jobs by feed version/);
  assert.match(f.quickReportEl.innerHTML, /bounded-rowid-sample/);
  assert.match(
    f.refs.adminStorageDiagnosticBodyEl.innerHTML,
    /No full audit has run yet/,
    "a quick check resets the audit report it replaced"
  );
  assert.equal(f.refs.adminStorageDiagnosticStatusEl.textContent, "Check complete");
  assert.equal(f.refs.adminStorageDiagnosticExportBtnEl.hidden, false);
});

test("quick check reports partial when the row-byte sample times out", async () => {
  const f = fixture({
    postPayload: {
      started: true,
      storageDiagnostic: {
        ...QUICK_DIAGNOSTIC,
        partial: true,
        exactContent: true,
        rowBytesProbe: {
          ...QUICK_DIAGNOSTIC.rowBytesProbe,
          status: "partial",
          currentComplete: false,
          totalComplete: false,
          warnings: ["job_sources row-byte sample hit the 3s table budget."]
        }
      }
    }
  });
  f.controller.init();

  await f.controller.startQuickCheck();

  assert.equal(f.refs.adminStorageDiagnosticStatusEl.textContent, "Partial results");
  assert.equal(f.refs.adminStorageDiagnosticStatusEl.attributes["data-tone"], "warning");
});

test("exact diagnostic exports table and generation totals as JSON", async () => {
  const f = fixture();
  f.controller.init();

  await f.controller.startExactDiagnostic();
  f.listeners.export();

  assert.equal(f.downloads.length, 1);
  assert.equal(
    f.downloads[0].filename,
    "baluffo-storage-diagnostic-2026-11-11T10-00-00-000Z.json"
  );
  const payload = JSON.parse(f.downloads[0].content);
  assert.equal(payload.kind, "baluffo.storage-diagnostic");
  assert.equal(payload.schemaVersion, 1);
  assert.ok(payload.exportedAt);
  assert.equal(payload.storageDiagnostic.tableSizes.tables[0].name, "job_sources");
  assert.equal(payload.storageDiagnostic.tableSizes.tables[0].bytes, 6_000);
  assert.equal(payload.storageDiagnostic.jobSources.byGeneration[0].generation, "gen-current");
  assert.equal(payload.storageDiagnostic.jobSources.byGeneration[0].contentBytes, 500);
});

test("exact diagnostic export stays unavailable before completion", () => {
  const f = fixture();
  f.controller.init();

  assert.equal(f.refs.adminStorageDiagnosticExportBtnEl.hidden, true);
  f.listeners.export();

  assert.equal(f.downloads.length, 0);
});

test("exact diagnostic cancel posts to the cancel route", async () => {
  const f = fixture({
    postPayload: {
      cancelling: true,
      storageDiagnostic: { ...DIAGNOSTIC, status: "cancelling" }
    }
  });

  await f.controller.startExactDiagnostic();
  await f.controller.cancelExactDiagnostic();

  assert.equal(f.postCalls.length, 2);
  assert.equal(f.postCalls[1].path, "/ops/storage-diagnostic/cancel");
  assert.deepEqual(f.postCalls[1].payload, { runId: DIAGNOSTIC.runId });
  assert.deepEqual(f.postCalls[1].options.allowStatuses, [409]);
  assert.equal(f.refs.adminStorageDiagnosticStatusEl.textContent, "Cancelling…");
  assert.equal(f.refs.adminStorageDiagnosticExportBtnEl.hidden, true);
});

test("exact diagnostic reports a stale stop request without retargeting", async () => {
  const f = fixture({
    cancelPayload: {
      stale: true,
      storageDiagnostic: {
        ...DIAGNOSTIC,
        status: "running",
        runId: "storage_diag_newer"
      }
    }
  });

  await f.controller.startExactDiagnostic();
  const result = await f.controller.cancelExactDiagnostic();

  assert.equal(result.status, "running");
  assert.deepEqual(f.postCalls[1].payload, { runId: DIAGNOSTIC.runId });
  assert.match(f.refs.adminStorageDiagnosticStatusEl.textContent, /stale/i);
});

test("storage breakdown reports read failures", async () => {
  const f = fixture({ reject: new Error("boom") });

  await f.controller.load();

  assert.match(f.refs.adminStorageTablesBodyEl.innerHTML, /Could not load storage health: boom/);
  assert.equal(f.refs.adminStorageTablesStatusEl.textContent, "Unavailable");
});

test("storage breakdown reports a missing tableSizes payload", async () => {
  const f = fixture({ payload: { storage: { healthy: true } } });

  await f.controller.load();

  assert.match(f.refs.adminStorageTablesBodyEl.innerHTML, /did not include a table-size breakdown/);
  assert.equal(f.refs.adminStorageTablesStatusEl.textContent, "Unavailable");
});
