import test from "node:test";
import assert from "node:assert/strict";

import { createAdminOpsController } from "../../../frontend/admin/app/ops.js";
import {
  createDeferredRenderScheduler,
  createElement,
  createOpsTabButton as createTabButton,
  stubDateNow,
  stopAdminOpsPolling
} from "./helpers/admin-controller-test-helpers.mjs";
import { createDeferred } from "./helpers/async-test-helpers.mjs";

function createOpsReviewQueueFixture({
  nowMs = Date.parse("2026-05-01T10:00:00.000Z"),
  failMigrationPost = false,
  postBridge: postBridgeOverride = null
} = {}) {
  const state = {
    latestOpsHealthCache: null,
    latestOpsHistoryPayload: null,
    latestTaskStatePayload: null,
    latestFetcherReportCache: null,
    adminBusyState: {
      opsLoad: false,
      liveFetchRunning: false,
      liveDiscoveryRunning: false,
      liveSyncRunning: false,
      livePipelineRunning: false
    }
  };
  const sourcePolicyBtn = createTabButton("source-policy");
  const refs = {
    adminSyncStatusEl: createElement(),
    adminSyncConfigHintEl: createElement(),
    adminOpsAlertsEl: createElement(),
    adminOpsKpisEl: createElement(),
    adminOpsScheduleEl: createElement(),
    adminSourcePolicyReviewEl: createElement(),
    adminOpsFetcherMetricsEl: createElement(),
    adminOpsHistoryEl: createElement(),
    adminOpsTrendsEl: createElement(),
    adminOpsTabBtnEls: [createTabButton("overview"), sourcePolicyBtn]
  };
  const calls = [];
  const bridgeCalls = [];
  const posts = [];
  const rendered = [];
  const toasts = [];
  const rows = [
    {
      staticSourceId: "static:studio",
      staticSourceName: "static_source::studio",
      providerSourceId: "provider:studio",
      providerSourceName: "Studio Provider",
      currentRecommendation: "stable_safe_redundant",
      reviewState: "new",
      manualSuppressionOverride: "none"
    }
  ];
  const reviewCandidates = [
    {
      providerSourceId: "greenhouse:slug:studio",
      selectedStaticSourceId: "static:studio",
      selectedStaticSourceName: "static_source::studio",
      apiEligible: true,
      recommendedApiPayload: {
        action: "apply_migration_identity_link",
        providerSourceId: "greenhouse:slug:studio",
        staticSourceId: "static:studio",
        staticSourceName: "static_source::studio",
        confidence: 0.8,
        reasons: ["source_state_disambiguation"],
        recommendationSource: "provider_coverage_link_backfill",
        recommendedAction: "needs_review"
      }
    }
  ];
  const linkedCandidates = [
    {
      providerSourceId: "greenhouse:slug:linked-studio",
      staticSourceId: "static:linked-studio",
      migrationSourceIdentity: "static:linked-studio",
      migrationLinkedBy: "admin_provider_link_backfill",
      adminBackfillOwned: true
    }
  ];
  const dateStub = stubDateNow(nowMs);
  const renderScheduler = createDeferredRenderScheduler();
  const controller = createAdminOpsController({
    state,
    refs,
    getBridge: async (path, options) => {
      calls.push(path);
      bridgeCalls.push({ path, options });
      if (path === "/ops/dashboard-health") return { alerts: [], kpis: {}, schedule: {}, status: "healthy" };
      if (path === "/ops/history?limit=80") return { runs: [] };
      if (path === "/ops/task-state?view=summary") return { tasks: [] };
      if (path === "/ops/fetcher-metrics?windowRuns=80") return {};
      if (path === "/registry/conflicts?view=summary") return { summary: { conflictCount: 0 }, conflicts: [], summaryView: true };
      if (path === "/source-policy/recommendations") {
        return {
          ok: true,
          recommendations: { pairs: rows },
          providerCoverageLinkBackfill: { reviewCandidates, linkedCandidates }
        };
      }
      throw new Error(`unexpected path ${path}`);
    },
    postBridge: postBridgeOverride || (async (path, payload) => {
      posts.push({ path, payload });
      if (failMigrationPost && path === "/source-policy/migration-link-action") {
        throw new Error("backend_rejected_link");
      }
      return {};
    }),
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
    renderAdminSourcePolicyReview(_el, payload, handlers) {
      rendered.push({ payload, handlers });
    },
    renderAdminOpsFetcherMetrics() {},
    renderAdminOpsTrends() {},
    renderAdminOpsHistory() {},
    loadSyncStatus: async () => {},
    setBusyFlag(key, value) {
      state.adminBusyState[key] = value;
    },
    showToast(message, level) {
      toasts.push({ message, level });
    },
    getErrorMessage: err => String(err?.message || err || "unknown"),
    adminDispatch: { dispatch() {} },
    adminActions: { OPS_REFRESHED: "ops/refreshed" },
    escapeHtml: value => String(value || ""),
    onBridgeStatusChange() {},
    bridgeStatusPollIntervalMs: 1000,
    idlePollIntervalMs: 1000,
    renderScheduler: renderScheduler.schedule
  });
  return {
    controller,
    sourcePolicyBtn,
    calls,
    bridgeCalls,
    posts,
    rendered,
    rows,
    reviewCandidates,
    linkedCandidates,
    toasts,
    flushRenders: () => renderScheduler.flush(),
    restore() {
      stopAdminOpsPolling(state);
      dateStub.restore();
    }
  };
}

async function loadSourcePolicyPanel(fixture) {
  await fixture.controller.loadOpsHealthData();
  fixture.sourcePolicyBtn.click();
  await new Promise(resolve => setTimeout(resolve, 0));
  fixture.flushRenders();
  return fixture.rendered.at(-1);
}

test("admin ops controller loads source policy recommendations for the review queue", async () => {
  const fixture = createOpsReviewQueueFixture();
  try {
    const rendered = await loadSourcePolicyPanel(fixture);

    assert.ok(fixture.calls.includes("/source-policy/recommendations"));
    assert.ok(fixture.rendered.length >= 1);
    assert.equal(rendered.payload.recommendations.pairs[0].staticSourceId, "static:studio");
  } finally {
    fixture.restore();
  }
});

test("admin ops controller keeps source policy panel reads off bridge reachability", async () => {
  const fixture = createOpsReviewQueueFixture();
  try {
    await loadSourcePolicyPanel(fixture);

    const call = fixture.bridgeCalls.find(entry => entry.path === "/source-policy/recommendations");
    assert.equal(call?.options?.affectsReachability, false);
    assert.equal(call?.options?.timeoutMs, 60000);
  } finally {
    fixture.restore();
  }
});

test("admin ops controller posts source policy review action payloads", async () => {
  const fixture = createOpsReviewQueueFixture();
  try {
    const rendered = await loadSourcePolicyPanel(fixture);
    await rendered.handlers.onSourcePolicyAction(fixture.rows[0], "clear_override");

    assert.equal(fixture.posts.length, 1);
    assert.deepEqual(fixture.posts[0], {
      path: "/source-policy/review-action",
      payload: {
        action: "clear_override",
        staticSourceId: "static:studio",
        staticSourceName: "static_source::studio",
        providerSourceId: "provider:studio",
        providerSourceName: "Studio Provider"
      }
    });
  } finally {
    fixture.restore();
  }
});

test("admin ops controller admits one source-policy mutation per target until refresh settles", async () => {
  const postRequests = [createDeferred(), createDeferred(), createDeferred()];
  let postIndex = 0;
  const fixture = createOpsReviewQueueFixture({
    postBridge: async () => postRequests[postIndex++].promise
  });
  try {
    const rendered = await loadSourcePolicyPanel(fixture);
    const firstAction = rendered.handlers.onSourcePolicyAction(fixture.rows[0], "clear_override");
    const duplicateAction = rendered.handlers.onSourcePolicyAction(fixture.rows[0], "snooze");
    const otherTargetAction = rendered.handlers.onSourcePolicyAction({
      ...fixture.rows[0],
      staticSourceId: "static:other"
    }, "clear_override");

    assert.equal(postIndex, 2);
    postRequests[0].resolve({});
    postRequests[1].resolve({});
    await Promise.all([firstAction, duplicateAction, otherTargetAction]);

    const retryAction = rendered.handlers.onSourcePolicyAction(fixture.rows[0], "snooze");
    assert.equal(postIndex, 3);
    postRequests[2].resolve({});
    await retryAction;
    assert.equal(postIndex, 3);
  } finally {
    fixture.restore();
  }
});

test("admin ops controller posts snooze with a future snoozedUntil", async () => {
  const nowMs = Date.parse("2026-05-01T10:00:00.000Z");
  const fixture = createOpsReviewQueueFixture({ nowMs });
  try {
    const rendered = await loadSourcePolicyPanel(fixture);
    await rendered.handlers.onSourcePolicyAction(fixture.rows[0], "snooze");

    assert.equal(fixture.posts.length, 1);
    assert.equal(fixture.posts[0].path, "/source-policy/review-action");
    assert.equal(fixture.posts[0].payload.action, "snooze");
    assert.equal(fixture.posts[0].payload.staticSourceId, "static:studio");
    assert.ok(Date.parse(fixture.posts[0].payload.snoozedUntil) > nowMs);
  } finally {
    fixture.restore();
  }
});

test("admin ops controller posts migration link apply payload and reloads", async () => {
  const fixture = createOpsReviewQueueFixture();
  try {
    const rendered = await loadSourcePolicyPanel(fixture);
    await rendered.handlers.onMigrationLinkAction(
      fixture.reviewCandidates[0],
      "apply_migration_identity_link"
    );

    assert.equal(fixture.posts.length, 1);
    assert.deepEqual(fixture.posts[0], {
      path: "/source-policy/migration-link-action",
      payload: fixture.reviewCandidates[0].recommendedApiPayload
    });
    assert.equal(fixture.calls.filter(path => path === "/source-policy/recommendations").length, 2);
    assert.deepEqual(fixture.toasts[0], {
      message: "Migration identity link applied.",
      level: "success"
    });
  } finally {
    fixture.restore();
  }
});

test("admin ops controller posts migration link clear payload", async () => {
  const fixture = createOpsReviewQueueFixture();
  try {
    const rendered = await loadSourcePolicyPanel(fixture);
    await rendered.handlers.onMigrationLinkAction(
      fixture.reviewCandidates[0],
      "clear_migration_identity_link"
    );

    assert.equal(fixture.posts.length, 1);
    assert.deepEqual(fixture.posts[0], {
      path: "/source-policy/migration-link-action",
      payload: {
        action: "clear_migration_identity_link",
        providerSourceId: "greenhouse:slug:studio",
        staticSourceId: "static:studio"
      }
    });
  } finally {
    fixture.restore();
  }
});

test("admin ops controller posts linked migration identity clear payload", async () => {
  const fixture = createOpsReviewQueueFixture();
  try {
    const rendered = await loadSourcePolicyPanel(fixture);
    await rendered.handlers.onMigrationLinkAction(
      fixture.linkedCandidates[0],
      "clear_migration_identity_link"
    );

    assert.equal(fixture.posts.length, 1);
    assert.deepEqual(fixture.posts[0], {
      path: "/source-policy/migration-link-action",
      payload: {
        action: "clear_migration_identity_link",
        providerSourceId: "greenhouse:slug:linked-studio",
        staticSourceId: "static:linked-studio"
      }
    });
  } finally {
    fixture.restore();
  }
});

test("admin ops controller surfaces migration link backend errors", async () => {
  const fixture = createOpsReviewQueueFixture({ failMigrationPost: true });
  try {
    const rendered = await loadSourcePolicyPanel(fixture);
    await rendered.handlers.onMigrationLinkAction(
      fixture.reviewCandidates[0],
      "apply_migration_identity_link"
    );

    assert.equal(fixture.posts.length, 1);
    assert.deepEqual(fixture.toasts[0], {
      message: "Could not update migration identity link: backend_rejected_link",
      level: "error"
    });
  } finally {
    fixture.restore();
  }
});
