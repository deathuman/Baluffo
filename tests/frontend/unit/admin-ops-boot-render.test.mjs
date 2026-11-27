import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

import { cacheAdminDom } from "../../../frontend/admin/app/dom.js";
import { createAdminOpsController } from "../../../frontend/admin/app/ops.js";
import { ADMIN_TOKENS } from "../../../frontend/shared/ui/tokens/admin.js";
import {
  createElement,
  createOpsRefs,
  createOpsState
} from "./helpers/admin-controller-test-helpers.mjs";
import { flushBackgroundTasks } from "./helpers/async-test-helpers.mjs";

const BUILD_COMMIT = "d0b055f00ce12823c9a971d3b02ebb927b67d49f";
const BUILD_AT = "2026-11-07T20:40:13.165Z";

// The footer build line and the two lifecycle receipts are painted by the first Ops snapshot,
// which the lazy Ops chunk replays from the queued bootstrap payload. A missing renderer used to
// fail there with a console TypeError and leave the panel blank, so this boot runs the real
// KPI/build-info renderers and treats any console error or warning as a failure.
async function captureConsole(run) {
  const captured = [];
  const previous = { error: console.error, warn: console.warn };
  const record = kind => (...args) => {
    captured.push(`${kind}: ${args.map(value => String(value?.stack || value)).join(" ")}`);
  };
  console.error = record("error");
  console.warn = record("warn");
  try {
    await run();
  } finally {
    console.error = previous.error;
    console.warn = previous.warn;
  }
  return captured;
}

function createRefs() {
  return {
    ...createOpsRefs(),
    adminAppBuildEl: createElement()
  };
}

function createBootController({ refs, getBridge }) {
  const state = createOpsState();
  const controller = createAdminOpsController({
    state,
    refs,
    getBridge,
    postBridge: async () => ({}),
    deriveAdminRunsModel: () => ({
      currentRows: [],
      visibleCompletedRows: [],
      olderCompletedRows: [],
      hasLiveRuns: false,
      liveTypes: []
    }),
    getOpsPollIntervalMs: () => 5000,
    // The panels this test does not examine keep the stubs the other boot tests use; the KPI
    // grid and the footer build line are deliberately left to their real renderers.
    renderAdminOpsSchedule() {},
    renderAdminOpsHistory() {},
    renderAdminOpsFetcherMetrics() {},
    renderAdminOpsDedupLists() {},
    renderAdminOpsTrends() {},
    renderAdminSourcePolicyReview() {},
    renderAdminRegistryConflicts() {},
    setBusyFlag(key, value) {
      state.adminBusyState[key] = value;
    },
    showToast() {},
    getErrorMessage: err => String(err?.message || err || "unknown"),
    adminDispatch: { dispatch() {} },
    adminActions: { OPS_REFRESHED: "ops/refreshed" },
    escapeHtml: value => String(value || ""),
    onBridgeStatusChange() {},
    bridgeStatusPollIntervalMs: 1000,
    idlePollIntervalMs: 1000
  });
  return controller;
}

function bootHealthPayload() {
  const finishedAt = new Date(Date.now() - 60_000).toISOString();
  return {
    alerts: [],
    alertsEvaluated: true,
    build: { commit: BUILD_COMMIT, builtAt: BUILD_AT },
    kpis: {
      probeLifecycle: {
        lastProbeFinishedAt: finishedAt,
        batches: 3,
        fetchesStarted: 17,
        fetchesBoundedOut: 2,
        fetchesOutstandingAtExit: 0,
        clientFetchesOutstandingAtExit: 0,
        clientsUnclosed: 0,
        deadlineExits: 0
      },
      pageFetchLifecycle: {
        sources: {
          gameprog: {
            rollup: { submitted: 5, finished: 5, failed: 0, outstandingNow: 0 },
            coverage: "complete"
          }
        }
      }
    },
    schedule: {},
    status: "healthy",
    summaryView: true
  };
}

function createGetBridge(healthPayload) {
  return async path => {
    if (path === "/tasks/run-jobs-pipeline-status") {
      return { active: false, stage: "idle" };
    }
    if (path === "/ops/dashboard-health?view=summary") {
      return healthPayload;
    }
    if (path === "/ops/task-state?view=summary") {
      return { tasks: [], count: 0, summary: true };
    }
    if (path === "/ops/fetch-kpis?view=summary") {
      return { ok: true, kpis: {}, summaryView: true };
    }
    if (path === "/registry/conflicts?view=summary") {
      return { summary: { conflictCount: 0 }, conflicts: [], summaryView: true };
    }
    if (String(path).startsWith("/ops/history")) {
      return { runs: [], count: 0 };
    }
    return {};
  };
}

test("an Admin boot paints build info and both lifecycle receipts without console errors", async () => {
  const refs = createRefs();
  const controller = createBootController({ refs, getBridge: createGetBridge(bootHealthPayload()) });

  const consoleMessages = await captureConsole(async () => {
    controller.applyBootstrapPayload({
      tasks: { current: [], recent: [], summary: true },
      registrySummary: {},
      schedule: {}
    });
    await controller.loadPipelineStatusFallbackData();
    await flushBackgroundTasks();
    controller.stopOpsHealthPolling();
  });

  assert.deepEqual(consoleMessages, [], "the boot replay must not log an error the panel swallows");

  assert.equal(refs.adminAppBuildEl.textContent, `Build d0b055f0, ${BUILD_AT}`);
  assert.equal(refs.adminAppBuildEl.hidden, false);

  const kpisHtml = refs.adminOpsKpisEl.innerHTML;
  assert.match(kpisHtml, /Probe lifecycle/);
  assert.match(kpisHtml, /3 batches · 17 probe fetches/);
  assert.match(kpisHtml, /Page fetch lifecycle/);
  assert.match(kpisHtml, /gameprog/);
  assert.match(kpisHtml, /page fetches/);
  assert.doesNotMatch(kpisHtml, /no probe-wave receipt published/);
  assert.doesNotMatch(kpisHtml, /no page-fetch receipt published/);
});

test("the footer build line resolves from the Admin page ref cache", async () => {
  const html = await readFile(new URL("../../../admin.html", import.meta.url), "utf8");
  assert.match(html, /data-ui="app-build"/);

  // `cacheAdminDom` is how the real page finds the element the snapshot paints into: a ref name
  // without a definition is undefined there, which would leave the footer permanently empty
  // without any error. Resolving against a recording document pins that link.
  const resolved = new Map();
  const doc = {
    querySelector(selector) {
      if (!resolved.has(selector)) resolved.set(selector, { selector });
      return resolved.get(selector);
    },
    querySelectorAll: () => []
  };
  const refs = cacheAdminDom(doc);

  assert.equal(ADMIN_TOKENS.appBuild, "app-build");
  assert.match(String(refs.adminAppBuildEl?.selector || ""), /app-build/);
});
