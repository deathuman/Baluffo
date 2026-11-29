import test from "node:test";
import assert from "node:assert/strict";
import { createAdminOpsController } from "../../../frontend/admin/app/ops.js";
import {
  createDeferredRenderScheduler,
  createElement,
  stopAdminOpsPolling
} from "./helpers/admin-controller-test-helpers.mjs";
import { flushMicrotaskPair as flushAdminOpsBackground } from "./helpers/async-test-helpers.mjs";

test("admin ops controller lazy-loads discovery audit artifacts into their own surface", async () => {
  const state = {
    latestOpsHealthCache: null,
    adminBusyState: {
      opsLoad: false,
      liveFetchRunning: false,
      liveDiscoveryRunning: false,
      liveSyncRunning: false,
      livePipelineRunning: false
    }
  };
  const refs = {
    adminSyncStatusEl: createElement(),
    adminSyncConfigHintEl: createElement(),
    adminOpsAlertsEl: createElement(),
    adminOpsKpisEl: createElement(),
    adminOpsScheduleEl: createElement(),
    adminOpsFetcherMetricsEl: createElement(),
    adminOpsAuditArtifactsEl: createElement(),
    adminOpsHistoryEl: createElement(),
    adminOpsTrendsEl: createElement(),
    adminRegistryConflictsReviewEl: createElement()
  };
  const calls = [];
  const renderedMetrics = [];
  const renderedAudit = [];
  const auditPayload = {
    ok: true,
    artifacts: [{ name: "sheet-directory", exists: true, relativePath: "sheet-directory-discovery-audit.json" }]
  };
  const renderScheduler = createDeferredRenderScheduler();
  const controller = createAdminOpsController({
    state,
    refs,
    getBridge: async path => {
      calls.push(path);
      if (path === "/ops/dashboard-health") return { alerts: [], kpis: {}, schedule: {}, status: "healthy" };
      if (path === "/ops/task-state?view=summary") return { tasks: [], count: 0, summary: true };
      if (path === "/registry/conflicts?view=summary") return { summary: { conflictCount: 0 }, conflicts: [] };
      if (path === "/ops/history?limit=80") return { runs: [] };
      if (path === "/ops/fetcher-metrics?windowRuns=80") return { latestRun: {} };
      if (path === "/ops/discovery-audit-artifacts") return auditPayload;
      throw new Error(`unexpected path ${path}`);
    },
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
    renderAdminOpsKpis() {},
    renderAdminOpsSchedule() {},
    renderAdminOpsFetcherMetrics(_el, metrics) {
      renderedMetrics.push(metrics);
    },
    renderAdminOpsAuditArtifacts(_el, payload) {
      renderedAudit.push(payload);
    },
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
    idlePollIntervalMs: 1000,
    renderScheduler: renderScheduler.schedule
  });

  const auditReads = () => calls.filter(path => path === "/ops/discovery-audit-artifacts").length;

  await controller.loadOpsHealthData();
  await new Promise(resolve => setTimeout(resolve, 0));
  await flushAdminOpsBackground();
  renderScheduler.flush();
  assert.equal(auditReads(), 1, "the first snapshot reads the audit artifacts on its own");

  // A later poll must not re-read them: the surface is loaded once, the button re-reads.
  await controller.loadOpsHealthData();
  await new Promise(resolve => setTimeout(resolve, 0));
  await flushAdminOpsBackground();
  renderScheduler.flush();
  assert.equal(auditReads(), 1, "polling does not re-read the audit artifacts");

  await controller.loadFetcherDiagnosticsData();
  await new Promise(resolve => setTimeout(resolve, 0));
  await flushAdminOpsBackground();
  renderScheduler.flush();
  stopAdminOpsPolling(state);
  assert.equal(auditReads(), 1, "the fetcher diagnostics loader does not read the audit artifacts");

  assert.equal(refs.adminOpsAlertsEl.classList.contains("missing"), false);
  assert.equal(calls.includes("/ops/discovery-audit-artifacts"), true);
  // The panel no longer duplicates task-failure attempts, the browser fallback
  // queue, or the performance profile; those surfaces are not part of it.
  assert.equal(calls.includes("/ops/task-failure-attempts"), false);
  assert.equal(calls.includes("/ops/performance-profile"), false);
  assert.equal(calls.includes("/ops/browser-fallback-queue"), false);
  // The audit table renders from its own entrypoint with the audit payload; the
  // fetcher panel only ever sees the metrics payload.
  assert.equal(renderedAudit.at(-1), auditPayload);
  assert.equal(renderedMetrics.at(-1)?.latestRun?.sourceCount, undefined);
  assert.deepEqual(Object.keys(renderedMetrics.at(-1) || {}).sort(), ["latestRun"]);
});
