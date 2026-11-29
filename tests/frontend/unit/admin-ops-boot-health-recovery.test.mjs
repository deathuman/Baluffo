import test from "node:test";
import assert from "node:assert/strict";

import { createAdminOpsController } from "../../../frontend/admin/app/ops.js";
import { createOpsRefs, createOpsState,
  stopAdminOpsPolling
} from "./helpers/admin-controller-test-helpers.mjs";
import { flushBackgroundTasks as flushAdminOpsBackground } from "./helpers/async-test-helpers.mjs";

function createBootController({ state = createOpsState(), getBridge, renderAdminOpsKpis }) {
  return createAdminOpsController({
    state,
    refs: createOpsRefs(),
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
    renderAdminOpsAlerts() {},
    renderAdminOpsKpis,
    renderAdminOpsSchedule() {},
    renderAdminOpsFetcherMetrics() {},
    renderAdminOpsTrends() {},
    renderAdminOpsHistory() {},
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
}

test("an idle Admin boot starts dashboard health polling and repaints newly published receipts", async () => {
  const state = createOpsState();
  const calls = [];
  const renderedKpis = [];
  let publishedKpis = {
    probeLifecycle: {},
    pageFetchLifecycle: {}
  };
  const controller = createBootController({
    state,
    getBridge: async path => {
      calls.push(path);
      if (path === "/tasks/run-jobs-pipeline-status") {
        return { active: false, stage: "idle" };
      }
      if (path === "/ops/dashboard-health?view=summary") {
        return {
          alerts: [],
          alertsEvaluated: true,
          kpis: publishedKpis,
          schedule: {},
          status: "healthy",
          summaryView: true
        };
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
    },
    renderAdminOpsKpis(_el, kpis) {
      renderedKpis.push(JSON.parse(JSON.stringify(kpis || {})));
    }
  });

  controller.applyBootstrapPayload({
    tasks: { current: [], recent: [], summary: true },
    registrySummary: {},
    schedule: {}
  });
  await controller.loadPipelineStatusFallbackData();
  await flushAdminOpsBackground();

  assert.ok(calls.includes("/ops/dashboard-health?view=summary"), JSON.stringify(calls));
  assert.ok(state.opsHealthPollTimer, "idle boot leaves the health lane polling");
  assert.deepEqual(state.latestOpsHealthCache.kpis.probeLifecycle, {});

  publishedKpis = {
    probeLifecycle: { receiptId: "probe-wave-42", completedAt: "2026-11-27T09:00:00.000Z" },
    pageFetchLifecycle: { receiptId: "page-fetch-42", completedAt: "2026-11-27T09:01:00.000Z" }
  };
  await controller.loadOpsHealthData({ summary: true, fromPoll: true });
  await flushAdminOpsBackground();
  stopAdminOpsPolling(state);

  assert.equal(state.latestOpsHealthCache.kpis.probeLifecycle.receiptId, "probe-wave-42");
  assert.equal(state.latestOpsHealthCache.kpis.pageFetchLifecycle.receiptId, "page-fetch-42");
  assert.equal(renderedKpis.at(-1).probeLifecycle.receiptId, "probe-wave-42");
  assert.equal(renderedKpis.at(-1).pageFetchLifecycle.receiptId, "page-fetch-42");
});

test("an idle Admin boot falls back to dashboard health when the first pipeline-status request fails", async () => {
  const state = createOpsState();
  const calls = [];
  const renderedKpis = [];
  let firstPipelineStatus = true;
  const controller = createBootController({
    state,
    getBridge: async path => {
      calls.push(path);
      if (path === "/tasks/run-jobs-pipeline-status") {
        if (firstPipelineStatus) {
          firstPipelineStatus = false;
          throw new Error("pipeline status is warming");
        }
        return { active: false, stage: "idle" };
      }
      if (path === "/ops/dashboard-health?view=summary") {
        return {
          alerts: [],
          alertsEvaluated: true,
          kpis: {
            probeLifecycle: { receiptId: "probe-after-retry" },
            pageFetchLifecycle: { receiptId: "page-fetch-after-retry" }
          },
          schedule: {},
          status: "healthy",
          summaryView: true
        };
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
    },
    renderAdminOpsKpis(_el, kpis) {
      renderedKpis.push(JSON.parse(JSON.stringify(kpis || {})));
    }
  });

  controller.applyBootstrapPayload({
    tasks: { current: [], recent: [], summary: true },
    registrySummary: {},
    schedule: {}
  });
  await controller.loadPipelineStatusFallbackData();
  await flushAdminOpsBackground();

  assert.ok(calls.includes("/ops/dashboard-health?view=summary"));
  assert.ok(state.opsHealthPollTimer, "the recovered health lane remains polling");
  assert.equal(state.latestOpsHealthCache.kpis.probeLifecycle.receiptId, "probe-after-retry");
  assert.equal(renderedKpis.at(-1).pageFetchLifecycle.receiptId, "page-fetch-after-retry");
  stopAdminOpsPolling(state);
});
