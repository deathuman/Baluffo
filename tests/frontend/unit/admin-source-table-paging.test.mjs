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
  createRegistryControllerFixture,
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

function createHarness({ cursorPageCount = 60 } = {}) {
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
  const pendingPage2 = [...range(250, cursorPageCount, pendingRow), { ...pendingPage1[10] }];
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
    tableNextCursors: { pending: "pending:greenhouse:slug:studio-p249", active: "", rejected: "" },
    tablePageRows: { pending: 250, active: 30, rejected: 2 }
  };
  const calls = [];
  const cursorGate = { promise: null, resolve: null };
  const getBridge = async path => {
    calls.push(String(path));
    if (path === "/tasks/run-jobs-pipeline-status") return { active: false, stage: "idle" };
    if (String(path).startsWith("/registry/sources")) {
      if (String(path).includes("cursor=")) {
        if (cursorGate.promise) {
          const gate = cursorGate.promise;
          cursorGate.promise = null;
          await gate;
          cursorGate.resolve = null;
        }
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
  const holdCursorResponse = () => {
    cursorGate.promise = new Promise(resolve => {
      cursorGate.resolve = resolve;
    });
    return () => cursorGate.resolve?.();
  };
  const waitForCursorCall = async (alreadySeen = 0) => {
    for (let attempt = 0; attempt < 100; attempt += 1) {
      const count = calls.filter(path => path.startsWith("/registry/sources") && path.includes("cursor=")).length;
      if (count > alreadySeen) return;
      await new Promise(resolve => setTimeout(resolve, 0));
    }
    throw new Error("cursor request did not start");
  };
  return {
    state,
    refs,
    controller,
    calls,
    loadInitial,
    holdCursorResponse,
    waitForCursorCall,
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
  assert.match(moreCalls[0], /cursor=pending:greenhouse%3Aslug%3Astudio-p249/);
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
  const h = createHarness({ cursorPageCount: 100 });
  h.setShowZeroJobs(true);
  await h.loadInitial();
  const callsBefore = h.calls.length;

  const result = await h.controller.loadMoreSources("pending");

  const moreCalls = h.calls.slice(callsBefore).filter(path => path.startsWith("/registry/sources"));
  assert.equal(moreCalls.length, 1);
  assert.match(moreCalls[0], /includeHiddenPending=1/);
  assert.equal(result.appendedCount, 100);
  assert.equal(h.state.sourceTablePages.pending.rows.length, 350);
  assert.equal(
    h.refs.adminPendingSourcesMetaEl.textContent,
    "Showing 350 of 350 pending · 40 hidden from default view · 100 deferred"
  );
  assert.equal(h.refs.adminPendingSourcesLoadMoreBtnEl.classList.contains("hidden"), true);
  assert.equal(h.refs.adminPendingSourcesLoadMoreBtnEl.disabled, true);
});

test("a stale load more response does not overwrite a newer filter reload", async () => {
  const h = createHarness();
  await h.loadInitial();
  const releaseCursor = h.holdCursorResponse();
  const loadMorePromise = h.controller.loadMoreSources("pending");
  await h.waitForCursorCall();

  h.state.activeSourceFilter = "healthy";
  await h.loadInitial();
  assert.equal(h.state.sourceTablePages.pending.rows.length, 250);
  assert.equal(
    h.refs.adminPendingSourcesMetaEl.textContent,
    "Showing 250 of 350 pending · 40 hidden from default view · 100 deferred"
  );

  releaseCursor();
  assert.equal(await loadMorePromise, null);
  assert.equal(h.state.sourceTablePages.pending.rows.length, 250);
  assert.equal(
    h.refs.adminPendingSourcesMetaEl.textContent,
    "Showing 250 of 350 pending · 40 hidden from default view · 100 deferred"
  );
  assert.equal(h.refs.adminPendingSourcesEl.innerHTML.split("|").length, 250);
  assert.equal(h.refs.adminPendingSourcesLoadMoreBtnEl.classList.contains("hidden"), false);

  const retry = await h.controller.loadMoreSources("pending");
  assert.equal(retry.appendedCount, 60);
  assert.equal(h.state.sourceTablePages.pending.rows.length, 310);
});

test("hidden pending rows with jobs do not inflate the hidden zero-jobs copy", async () => {
  const fixture = createRegistryControllerFixture({
    options: {
      getBridge: async path => {
        if (path === "/discovery/report") return { summary: { queuedCandidateCount: 0 } };
        if (path === "/discovery/candidates") return { candidates: [] };
        if (String(path).startsWith("/registry/sources")) {
          return registrySourcesPayload({
            pending: [{ id: "p1", name: "Has jobs", jobsFound: 3, status: "ok" }],
            summary: { pendingCount: 40, hiddenPendingCount: 40 }
          });
        }
        throw new Error(`unexpected path ${path}`);
      },
      readShowZeroJobs: () => false,
      getSourceJobsFoundCount: row => Number(row?.jobsFound || 0),
      getSourceDiscoveryJobsCount: row => Number(row?.jobsFound || 0),
      renderSourcesTableHtml: rows => rows.map(row => row.name).join("|")
    }
  });
  const controller = createAdminRegistryController(fixture.options);

  await controller.loadDiscoveryData();
  fixture.renderScheduler.flush();

  assert.match(fixture.refs.adminDiscoverySummaryEl.textContent, /Hidden zero-jobs 0/);
  assert.doesNotMatch(fixture.refs.adminPendingSourcesEl.innerHTML, /0 discovery jobs/);
  assert.equal(fixture.refs.adminPendingSourcesEl.innerHTML, "Has jobs");
});
