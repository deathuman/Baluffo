import test from "node:test";
import assert from "node:assert/strict";
import { createAdminRegistryController } from "../../../frontend/admin/app/registry.js";
import {
  applySourceFilter as applySourceFilterFromDomain,
  deriveSourceStatus as deriveSourceStatusFromDomain,
  getSourceDiscoveryJobsCount as getSourceDiscoveryJobsCountFromDomain,
  getSourceJobsFoundCount as getSourceJobsFoundCountFromDomain
} from "../../../frontend/admin/domain.js";
import {
  createDeferredRenderScheduler,
  createElement,
  registrySourcesPayload
} from "./helpers/admin-controller-test-helpers.mjs";

function range(start, count, factory) {
  return Array.from({ length: count }, (_, offset) => factory(start + offset));
}

function pendingRow(index) {
  return {
    id: `p${index}`,
    sourceId: `p${index}`,
    name: `Pending ${index}`,
    adapter: "greenhouse",
    jobsFound: 1,
    status: "ok"
  };
}

function createHarness() {
  const state = {
    activeSourceFilter: "all",
    adminBusyState: { discoveryLoad: false }
  };
  const refs = {
    adminDiscoverySummaryEl: createElement(),
    adminPendingSourcesEl: createElement(),
    adminActiveSourcesEl: createElement(),
    adminRejectedSourcesEl: createElement(),
    adminManualSourceFeedbackEl: createElement(),
    adminPendingSourcesCountEl: createElement(),
    adminPendingSourcesMetaEl: createElement(),
    adminPendingSourcesLoadMoreBtnEl: createElement(),
    adminActiveSourcesCountEl: createElement(),
    adminActiveSourcesMetaEl: createElement(),
    adminActiveSourcesLoadMoreBtnEl: createElement(),
    adminRejectedSourcesCountEl: createElement(),
    adminRejectedSourcesMetaEl: createElement(),
    adminRejectedSourcesLoadMoreBtnEl: createElement(),
    discoveryPendingBadgeEl: createElement()
  };
  const pendingPage1 = range(0, 250, pendingRow);
  const pendingPage2 = [...range(250, 60, pendingRow), { ...pendingPage1[10] }];
  const activeRows = range(0, 30, index => ({
    id: `a${index}`,
    name: `Active ${index}`,
    adapter: "greenhouse",
    jobsFound: 1,
    status: "ok"
  }));
  const rejectedRows = range(0, 2, index => ({
    id: `r${index}`,
    name: `Rejected ${index}`,
    adapter: "greenhouse",
    jobsFound: 0,
    status: "error"
  }));
  const baseSummary = {
    pendingCount: 350,
    activeCount: 30,
    rejectedCount: 2,
    hiddenPendingCount: 40,
    deferredPendingCount: 100,
    tableBucketTotals: { pending: 350, active: 30, rejected: 2 },
    tableNextCursors: { pending: "pending:p249", active: "", rejected: "" },
    tablePageRows: { pending: 250, active: 30, rejected: 2 }
  };
  const calls = [];
  const getBridge = async path => {
    calls.push(String(path));
    if (path === "/tasks/run-jobs-pipeline-status") return { active: false, stage: "idle" };
    if (String(path).startsWith("/registry/sources")) {
      if (String(path).includes("cursor=")) {
        return registrySourcesPayload({
          pending: pendingPage2,
          summary: {
            ...baseSummary,
            tableNextCursors: { pending: "", active: "", rejected: "" },
            tablePageRows: { pending: pendingPage2.length, active: 0, rejected: 0 }
          }
        });
      }
      return registrySourcesPayload({
        pending: pendingPage1,
        active: activeRows,
        rejected: rejectedRows,
        summary: baseSummary
      });
    }
    throw new Error(`unexpected path ${path}`);
  };
  const renderScheduler = createDeferredRenderScheduler();
  let showZeroJobs = false;
  const controller = createAdminRegistryController({
    state,
    refs,
    getBridge,
    postBridge: async () => ({}),
    fetchJobsFetchReportJson: async () => ({ sources: [] }),
    mergeSourceDiscoveryCandidates: rows => rows,
    mergeSourceStatusFromReport: rows => rows,
    applySourceFilter: rows => applySourceFilterFromDomain(rows, state.activeSourceFilter),
    getSourceJobsFoundCount: (...args) => getSourceJobsFoundCountFromDomain(...args),
    getSourceDiscoveryJobsCount: (...args) => getSourceDiscoveryJobsCountFromDomain(...args),
    deriveSourceStatus: row => deriveSourceStatusFromDomain(row),
    deriveSourceApprovalStatus: () => ({ label: "Live", tone: "healthy" }),
    renderSourcesTableHtml: rows => rows.map(row => row.name).join("|"),
    readShowZeroJobs: () => showZeroJobs,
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
  const loadInitial = async (options = {}) => {
    await controller.loadDiscoveryData({ sourceTablesOnly: true, logChanges: false, ...options });
    renderScheduler.flush();
  };
  return {
    state,
    refs,
    controller,
    calls,
    loadInitial,
    setShowZeroJobs(value) {
      showZeroJobs = Boolean(value);
    }
  };
}

test("source table chrome shows exact counts, pending meta, badge, and hidden load-more", async () => {
  const h = createHarness();
  await h.loadInitial();

  assert.equal(h.refs.adminPendingSourcesCountEl.textContent, "(350)");
  assert.equal(h.refs.adminActiveSourcesCountEl.textContent, "(30)");
  assert.equal(h.refs.adminRejectedSourcesCountEl.textContent, "(2)");
  assert.equal(
    h.refs.adminPendingSourcesMetaEl.textContent,
    "Showing 250 of 350 pending · 40 hidden from default view · 100 deferred"
  );
  assert.equal(h.refs.adminActiveSourcesMetaEl.textContent, "Showing 30 of 30 active");
  assert.equal(h.refs.adminRejectedSourcesMetaEl.textContent, "Showing 2 of 2 rejected");
  assert.equal(h.refs.discoveryPendingBadgeEl.textContent, "350");
  assert.doesNotMatch(h.refs.discoveryPendingBadgeEl.textContent, /999\+/);
  assert.equal(h.refs.adminPendingSourcesLoadMoreBtnEl.classList.contains("hidden"), false);
  assert.equal(h.refs.adminPendingSourcesLoadMoreBtnEl.disabled, false);
  assert.equal(h.refs.adminActiveSourcesLoadMoreBtnEl.classList.contains("hidden"), true);
  assert.equal(h.refs.adminActiveSourcesLoadMoreBtnEl.disabled, true);
  assert.equal(h.refs.adminRejectedSourcesLoadMoreBtnEl.classList.contains("hidden"), true);
  assert.equal(h.refs.adminPendingSourcesEl.innerHTML.split("|").length, 250);
});

test("load more appends one filtered page without duplicates and hides the button", async () => {
  const h = createHarness();
  await h.loadInitial();
  const callsBefore = h.calls.length;

  const result = await h.controller.loadMoreSources("pending");

  const moreCalls = h.calls.slice(callsBefore).filter(path => path.startsWith("/registry/sources"));
  assert.equal(moreCalls.length, 1);
  assert.match(moreCalls[0], /buckets=pending/);
  assert.match(moreCalls[0], /includeHiddenPending=0/);
  assert.match(moreCalls[0], /limitPerBucket=250/);
  assert.match(moreCalls[0], /cursor=pending:p249/);
  assert.equal(result.appendedCount, 60);
  assert.equal(h.state.sourceTablePages.pending.rows.length, 310);
  assert.equal(
    h.refs.adminPendingSourcesMetaEl.textContent,
    "Showing 310 of 350 pending · 40 hidden from default view · 100 deferred"
  );
  const names = h.refs.adminPendingSourcesEl.innerHTML.split("|");
  assert.equal(names.length, 310);
  assert.equal(new Set(names).size, 310);
  assert.equal(h.refs.adminPendingSourcesLoadMoreBtnEl.classList.contains("hidden"), true);
  assert.equal(h.refs.adminPendingSourcesLoadMoreBtnEl.disabled, true);

  const callsAfterLoadMore = h.calls.length;
  assert.equal(await h.controller.loadMoreSources("pending"), null);
  assert.equal(h.calls.length, callsAfterLoadMore);
});

test("a refresh resets source table pages to the first page", async () => {
  const h = createHarness();
  await h.loadInitial();
  await h.controller.loadMoreSources("pending");
  assert.equal(h.state.sourceTablePages.pending.rows.length, 310);

  await h.loadInitial({ background: true, suppressPlaceholders: true });

  assert.equal(h.state.sourceTablePages.pending.rows.length, 250);
  assert.equal(
    h.refs.adminPendingSourcesMetaEl.textContent,
    "Showing 250 of 350 pending · 40 hidden from default view · 100 deferred"
  );
  assert.equal(h.refs.adminPendingSourcesEl.innerHTML.split("|").length, 250);
  assert.equal(h.refs.adminPendingSourcesLoadMoreBtnEl.classList.contains("hidden"), false);
});

test("show zero-jobs load more requests hidden pending rows and reaches all 350", async () => {
  const h = createHarness();
  h.setShowZeroJobs(true);
  await h.loadInitial();
  const callsBefore = h.calls.length;

  await h.controller.loadMoreSources("pending");

  const moreCalls = h.calls.slice(callsBefore).filter(path => path.startsWith("/registry/sources"));
  assert.equal(moreCalls.length, 1);
  assert.match(moreCalls[0], /includeHiddenPending=1/);
});
