import test from "node:test";
import assert from "node:assert/strict";
import { createAdminRegistryController } from "../../../frontend/admin/app/registry.js";
import {
  createDeferredRenderScheduler,
  createElement
} from "./helpers/admin-controller-test-helpers.mjs";
import { registrySourcesPayload } from "./helpers/admin-controller-test-helpers.mjs";

test("admin registry controller can refresh source tables without full discovery diagnostics", async () => {
  const state = {
    activeSourceFilter: "all",
    latestFetcherReportCache: { sources: [] },
    adminBusyState: {
      discoveryLoad: false
    }
  };
  const refs = {
    adminDiscoverySummaryEl: createElement({
      textContent: "Discovery report not loaded yet.",
      innerHTML: "<div>Discovery report not loaded yet.</div>"
    }),
    adminPendingSourcesEl: createElement(),
    adminActiveSourcesEl: createElement(),
    adminRejectedSourcesEl: createElement(),
    adminPendingSourcesCountEl: createElement(),
    adminPendingSourcesMetaEl: createElement(),
    adminPendingSourcesLoadMoreBtnEl: createElement(),
    adminActiveSourcesCountEl: createElement(),
    adminActiveSourcesMetaEl: createElement(),
    adminActiveSourcesLoadMoreBtnEl: createElement(),
    adminRejectedSourcesCountEl: createElement(),
    adminRejectedSourcesMetaEl: createElement(),
    adminRejectedSourcesLoadMoreBtnEl: createElement(),
    discoveryPendingBadgeEl: createElement(),
    adminDiscoveryReviewEl: createElement({ innerHTML: "keep review" }),
    adminManualSourceFeedbackEl: createElement()
  };
  const calls = [];
  const renderScheduler = createDeferredRenderScheduler();
  const controller = createAdminRegistryController({
    state,
    refs,
    getBridge: async path => {
      calls.push(String(path));
      if (path === "/tasks/run-jobs-pipeline-status") return { active: false, stage: "idle" };
      if (path === "/discovery/report?view=summary") {
        throw new Error("source table refresh should not depend on discovery summary");
      }
      if (String(path).startsWith("/registry/sources")) {
        return registrySourcesPayload({
          pending: [{ id: "p1", name: "Pending", jobsFound: 2, status: "healthy" }],
          active: [{ id: "a1", name: "Active", jobsFound: 3, status: "healthy" }],
          rejected: []
        });
      }
      throw new Error(`unexpected path ${path}`);
    },
    postBridge: async () => ({}),
    fetchJobsFetchReportJson: async () => {
      throw new Error("fetch report should not be loaded for sourceTablesOnly");
    },
    mergeSourceDiscoveryCandidates: rows => rows,
    mergeSourceStatusFromReport: rows => rows,
    applySourceFilter: rows => rows,
    getSourceJobsFoundCount: row => Number(row?.jobsFound || 0),
    deriveSourceStatus: row => String(row?.status || "unknown"),
    renderSourcesTableHtml: rows => rows.map(row => row.name).join("|"),
    readShowZeroJobs: () => false,
    normalizeSourceFilter: value => value,
    adminDispatch: { dispatch() {} },
    adminActions: { DISCOVERY_REFRESHED: "discovery/refreshed" },
    appendDiscoveryLog() {},
    formatManualCheckFailureMessage: () => "failed",
    loadOpsHealthData: async () => {},
    setBusyFlag(key, value) {
      state.adminBusyState[key] = value;
    },
    showToast() {},
    getErrorMessage: err => String(err?.message || err || "unknown"),
    renderScheduler: renderScheduler.schedule
  });

  controller.markSourceTablesLoadingForBootstrap();
  assert.match(refs.adminPendingSourcesEl.innerHTML, /Loading pending sources/);
  assert.match(refs.adminActiveSourcesEl.innerHTML, /Loading active sources/);
  assert.match(refs.adminRejectedSourcesEl.innerHTML, /Loading rejected sources/);

  await controller.loadDiscoveryData({
    background: true,
    sourceTablesOnly: true,
    suppressPlaceholders: true,
    logChanges: false
  });
  renderScheduler.flush();

  assert.deepEqual(calls, [
    "/tasks/run-jobs-pipeline-status",
    "/registry/sources?view=table&buckets=pending,active,rejected&includeHiddenPending=0&limitPerBucket=250"
  ]);
  assert.equal(refs.adminPendingSourcesEl.innerHTML, "Pending");
  assert.equal(refs.adminActiveSourcesEl.innerHTML, "Active");
  assert.equal(refs.adminPendingSourcesCountEl.textContent, "(1)");
  assert.equal(refs.adminActiveSourcesCountEl.textContent, "(1)");
  assert.equal(refs.adminRejectedSourcesCountEl.textContent, "(0)");
  assert.equal(
    refs.adminPendingSourcesMetaEl.textContent,
    "Showing 1 of 1 pending · 0 hidden from default view · 0 deferred"
  );
  assert.equal(refs.adminActiveSourcesMetaEl.textContent, "Showing 1 of 1 active");
  assert.equal(refs.adminRejectedSourcesMetaEl.textContent, "Showing 0 of 0 rejected");
  assert.equal(refs.adminPendingSourcesLoadMoreBtnEl.classList.contains("hidden"), true);
  assert.equal(refs.discoveryPendingBadgeEl.textContent, "1");
  assert.equal(refs.adminDiscoveryReviewEl.innerHTML, "keep review");
  assert.equal(refs.adminDiscoverySummaryEl.textContent, "Discovery report not loaded yet.");

  await controller.loadDiscoveryData({
    background: true,
    sourceTablesOnly: true,
    suppressPlaceholders: true,
    logChanges: false,
    skipIfFreshMs: 10000
  });

  assert.equal(calls.filter(path => String(path).startsWith("/registry/sources")).length, 1);
});
