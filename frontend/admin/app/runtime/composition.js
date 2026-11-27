import { escapeHtml } from "../../../shared/ui/index.js";
import { createAdminDispatcher, ADMIN_ACTIONS } from "../../actions.js";
import {
  applySourceFilter as applySourceFilterFromDomain,
  deriveAdminRunsModel as deriveAdminRunsModelFromDomain,
  deriveSourceApprovalStatus as deriveSourceApprovalStatusFromDomain,
  deriveSourceStatus as deriveSourceStatusFromDomain,
  getOpsPollIntervalMs as getOpsPollIntervalMsFromDomain,
  getSourceDiscoveryJobsCount as getSourceDiscoveryJobsCountFromDomain,
  getSourceJobsFoundCount as getSourceJobsFoundCountFromDomain,
  mergeSourceDiscoveryCandidates as mergeSourceDiscoveryCandidatesFromDomain,
  mergeSourceStatusFromReport as mergeSourceStatusFromDomain
} from "../../domain.js";
import {
  renderTotalsHtml,
  renderUsersEmptyHtml,
  renderUsersTableHtml
} from "../../render/overview.js";
import { adminService } from "../../services.js";
import { createAdminAuthController } from "../auth.js";
import { createAdminDiscoveryController } from "../discovery.js";
import {
  createAdminFetcherController
} from "../fetcher.js";
import { createRestoreActiveRunWatches } from "../live-task.js";
import { formatBytes } from "../ops/format.js";
import { createLazyAdminOpsController } from "../ops/lazy.js";
import { createAdminRegistryController } from "../registry.js";
import { createAdminSyncController } from "../sync.js";
import { createAdminOverviewController } from "./overview.js";
import { createActionCenterController } from "../action-center.js";
import { createSupportBundleController } from "../support-bundle.js";
import { createFetchKpisSummaryFeed } from "../fetch-kpis-summary-feed.js";
import { activeSummaryIndicatesAdminWork } from "../active-work-policy.js";
import {
  bootstrapScheduleNeedsRefresh as bootstrapScheduleNeedsRefreshFromDomain
} from "../../domain.js";

export function composeAdminControllers({
  state,
  refs,
  getBridge,
  postBridge,
  fetchJobsFetchReportJson,
  writeJobsAutoRefreshSignal,
  showToast,
  getErrorMessage,
  logAdminError,
  setBusyFlag,
  isSyncBusy,
  setSourceStatus,
  emitAdminStartupMetric,
  markAdminFirstInteractive,
  markAdminStep,
  measureAdminStep,
  syncAdminBusyUi,
  syncDiscoveryLogDisclosure,
  resetBusyFlags,
  setSourceFilter,
  readShowZeroJobs,
  normalizeSourceFilter,
  toLocalTime,
  appendLogRow,
  createLogEvent,
  activeProgressPollIntervalMs,
  bridgeStatusPollIntervalMs,
  opsPollIdleIntervalMs,
  opsPollLiveIntervalMs,
  actionCenterPollIntervalMs = 30000,
  jobsAutoRefreshSignalKey,
  jobsFetcherCommand,
  jobsFetcherTaskLabel,
  requestConfirmationDialog,
  awaitBridgeReady = async () => true,
  onBridgeStatusSettled = null,
  activeHydrationPolicy = "protected"
}) {
  const adminDispatch = createAdminDispatcher();
  let authController;
  let bootstrapSourceTablesLoadScheduled = false;
  let adminStartupBridgeLane = Promise.resolve();
  let adminStartupBridgeLanePending = 0;
  let adminStartupBootstrapSettled = false;
  let activeIdleRecoveryLane = Promise.resolve();
  let activeIdleRecoveryInFlight = false;
  let syncController;
  let opsController;
  let fetcherController;
  let discoveryController;
  let registryController;
  state.adminStartupBridgeHydrationInFlight = true;
  // Ops and the Action Center read the same cached summary route; one feed keeps
  // their refreshes from becoming two independent polls.
  const fetchKpisSummaryFeed = createFetchKpisSummaryFeed();

  const overviewController = createAdminOverviewController({
    refs,
    adminService,
    requestConfirmationDialog,
    showToast,
    getErrorMessage,
    setSourceStatus,
    adminDispatch,
    adminActions: ADMIN_ACTIONS,
    formatBytes,
    renderTotalsHtml,
    renderUsersTableHtml,
    renderUsersEmptyHtml
  });

  // The Ops surface owns its own bundle chunk (see ../ops/lazy.js). The facade
  // is created here, synchronously, because the shell wires its methods into
  // every other controller; the real Ops controller is built after the first
  // idle slot, once the closures below resolve to live controllers.
  opsController = createLazyAdminOpsController({
    createController: async () => {
      const { createAdminOpsController } = await import("../ops.js");
      return createAdminOpsController({
        state,
        refs,
        getBridge,
        postBridge,
        deriveAdminRunsModel: (payload, nowMs = Date.now()) => deriveAdminRunsModelFromDomain(payload, nowMs),
        getOpsPollIntervalMs: hasLiveRuns => getOpsPollIntervalMsFromDomain(hasLiveRuns, opsPollIdleIntervalMs, opsPollLiveIntervalMs),
        loadSyncStatus: options => syncController.loadSyncStatus(options),
        setBusyFlag,
        showToast,
        getErrorMessage,
        adminDispatch,
        adminActions: ADMIN_ACTIONS,
        escapeHtml,
        onBridgeStatusChange: () => {},
        onBridgeStatusSettled: (...args) => onBridgeStatusSettled?.(...args),
        loadDiscoveryData: (...args) => registryController.loadDiscoveryData(...args),
        onActivePipelineIdle: (...args) => runActivePipelineIdleRecovery(...args),
        attachToActiveFetchRun: (...args) => fetcherController?.attachToActiveFetchRun?.(...args),
        loadLatestFetcherSummary: options => fetcherController?.loadLatestFetcherSummary?.(options),
        loadLatestFetcherReport: options => fetcherController?.loadLatestFetcherReport?.(options),
        attachToActiveDiscoveryRun: (...args) => discoveryController?.attachToActiveDiscoveryRun?.(...args),
        loadLatestDiscoveryReport: options => discoveryController?.loadLatestDiscoveryReport?.(options),
        activeHydrationPolicy,
        bridgeStatusPollIntervalMs,
        idlePollIntervalMs: opsPollIdleIntervalMs,
        markAdminStep,
        measureAdminStep,
        fetchKpisSummaryFeed
      });
    }
  });

  syncController = createAdminSyncController({
    state,
    refs,
    getBridge,
    postBridge,
    isSyncBusy,
    setBusyFlag,
    getErrorMessage,
    showToast,
    toLocalTime,
    loadOpsHealthData: (...args) => opsController.loadOpsHealthData(...args),
    scheduleOpsHealthPolling: (...args) => opsController.scheduleOpsHealthPolling(...args),
    escapeHtml
  });

  fetcherController = createAdminFetcherController({
    state,
    refs,
    getBridge,
    postBridge,
    fetchJobsFetchReportJson,
    writeJobsAutoRefreshSignal,
    showToast,
    getErrorMessage,
    logAdminError,
    setBusyFlag,
    getSourceStatusSetter: () => setSourceStatus,
    loadOpsHealthData: (...args) => opsController.loadOpsHealthData(...args),
    activeProgressPollIntervalMs,
    jobsAutoRefreshSignalKey,
    jobsFetcherCommand,
    jobsFetcherTaskLabel,
    syncSourceTablesAfterTaskCompletion: (...args) => registryController?.syncSourceTablesAfterTaskCompletion?.(...args),
    createLogEvent,
    appendLogRow
  });

  discoveryController = createAdminDiscoveryController({
    state,
    refs,
    getBridge,
    postBridge,
    setBusyFlag,
    getErrorMessage,
    logAdminError,
    showToast,
    createLogEvent,
    appendLogRow,
    loadOpsHealthData: (...args) => opsController.loadOpsHealthData(...args),
    scheduleOpsHealthPolling: (...args) => opsController.scheduleOpsHealthPolling(...args),
    activeProgressPollIntervalMs,
    syncSourceTablesAfterTaskCompletion: (...args) => registryController?.syncSourceTablesAfterTaskCompletion?.(...args),
    loadDiscoveryData: (...args) => registryController.loadDiscoveryData(...args)
  });

  const restoreActiveRunWatches = createRestoreActiveRunWatches({
    loadFetcherLivePayload: (...args) => fetcherController.loadFetcherLivePayload(...args),
    loadLatestFetcherSummary: options => fetcherController.loadLatestFetcherSummary(options),
    loadLatestFetcherReport: options => fetcherController.loadLatestFetcherReport(options),
    fetcherController,
    loadDiscoveryLivePayload: (...args) => discoveryController.loadDiscoveryLivePayload(...args),
    loadLatestDiscoveryReport: options => discoveryController.loadLatestDiscoveryReport(options),
    discoveryController
  });

  registryController = createAdminRegistryController({
    state,
    refs,
    getBridge,
    postBridge,
    fetchJobsFetchReportJson,
    mergeSourceDiscoveryCandidates: (...args) => mergeSourceDiscoveryCandidatesFromDomain(...args),
    mergeSourceStatusFromReport: (...args) => mergeSourceStatusFromDomain(...args),
    applySourceFilter: rows => applySourceFilterFromDomain(rows, state.activeSourceFilter),
    getSourceJobsFoundCount: (...args) => getSourceJobsFoundCountFromDomain(...args),
    getSourceDiscoveryJobsCount: (...args) => getSourceDiscoveryJobsCountFromDomain(...args),
    deriveSourceStatus: (...args) => deriveSourceStatusFromDomain(...args),
    deriveSourceApprovalStatus: (...args) => deriveSourceApprovalStatusFromDomain(...args),
    readShowZeroJobs,
    normalizeSourceFilter,
    adminDispatch,
    adminActions: ADMIN_ACTIONS,
    appendDiscoveryLog: (...args) => discoveryController.appendDiscoveryLog(...args),
    formatManualCheckFailureMessage: (...args) => discoveryController.formatManualCheckFailureMessage(...args),
    loadOpsHealthData: (...args) => opsController.loadOpsHealthData(...args),
    setBusyFlag,
    showToast,
    getErrorMessage
  });

  const shouldDeferCoreSignals = () => Boolean(
    state.opsActiveAdminWorkLastActive
    || state.opsActivePipelineOrFetchLastActive
    || state.adminBusyState?.livePipelineRunning
    || state.adminBusyState?.liveFetchRunning
    || state.adminBusyState?.liveDiscoveryRunning
  );

  // The storage panel's controller, renderer and deferral predicate ship in the
  // deferred admin chunk: it is a read-once aside, not first-paint chrome. Its
  // startup read and the Action Center's payload share this one import.
  let storageBreakdownControllerPromise = null;

  function loadStorageBreakdownController() {
    storageBreakdownControllerPromise ??= import("../storage-breakdown.js").then(
      ({ createStorageBreakdownController }) => createStorageBreakdownController({
        refs,
        getBridge,
        postBridge,
        formatBytes,
        notify: showToast,
        state
      })
    );
    return storageBreakdownControllerPromise;
  }

  const storageBreakdownController = {
    init() {
      loadStorageBreakdownController()
        .then(controller => controller.init())
        .catch(() => {});
    },
    load(options = {}) {
      return loadStorageBreakdownController().then(controller => controller.load(options));
    },
    acceptStorageHealth(payload) {
      return loadStorageBreakdownController().then(
        controller => controller.acceptStorageHealth(payload)
      );
    },
    // The Action Center is the only reader of the reclaim route while the panel is
    // closed, so its payload is what lets a reloaded page record a run's finish.
    acceptStorageReclaim(payload) {
      return loadStorageBreakdownController().then(
        controller => controller.acceptStorageReclaim(payload)
      );
    }
  };

  const supportBundleController = createSupportBundleController({
    refs,
    getBridge,
    showToast,
    logAdminError
  });
  supportBundleController.init();

  const actionCenterController = createActionCenterController({
    refs,
    getBridge,
    postBridge,
    showToast,
    logAdminError,
    shouldDeferCoreSignals,
    // The hold ledger is the one storage reading that matters while a task runs:
    // a fetch that holds maintenance is exactly when its debt must surface. Core
    // signals still defer; this bounded, cached read does not affect reachability.
    shouldDeferStorageHealth: () => false,
    onStorageHealth: payload => storageBreakdownController.acceptStorageHealth(payload),
    onStorageReclaim: payload => storageBreakdownController.acceptStorageReclaim(payload),
    onSyncStatus: payload => {
      state.latestSyncStatusCache = payload || null;
      syncController.renderSyncStatus(payload || {});
    },
    // The first core poll reads HEALTH_ROUTE, which is a startup-heavy route: the bridge
    // serves one gateway, so it must queue behind the bootstrap heavy loads instead of
    // racing them. Enqueueing keeps the serial startup lane as the single owner of heavy GETs.
    enqueueStartupTask: enqueueAdminStartupBridgeTask,
    fetchKpisSummaryFeed,
    pollIntervalMs: actionCenterPollIntervalMs
  });

  // The inspector drawer is click-only and nothing before boot touches it, so it
  // ships in its own deferred chunk. `init` binds its document click delegate;
  // keeping that import out of the shell is what buys the storage panel's wiring
  // back inside the hard ceiling.
  let inspectorControllerPromise = null;

  function loadInspectorController() {
    inspectorControllerPromise ??= import("../inspector.js").then(
      ({ createAdminInspectorController }) => createAdminInspectorController({
        refs,
        getBridge,
        postBridge,
        showToast,
        logAdminError
      })
    );
    return inspectorControllerPromise;
  }

  const inspectorController = {
    init() {
      loadInspectorController()
        .then(controller => controller.init())
        .catch(err => logAdminError("Admin inspector delayed.", err));
    }
  };

  async function loadPostInteractiveDiagnostics() {
    return null;
  }

  function refreshAdminStartupBridgeHydrationState() {
    state.adminStartupBridgeHydrationInFlight = Boolean(
      !adminStartupBootstrapSettled
      || adminStartupBridgeLanePending > 0
    );
  }

  function markAdminStartupBootstrapSettled() {
    adminStartupBootstrapSettled = true;
    refreshAdminStartupBridgeHydrationState();
  }

  function enqueueAdminStartupBridgeTask(task) {
    adminStartupBridgeLanePending += 1;
    refreshAdminStartupBridgeHydrationState();
    const taskPromise = adminStartupBridgeLane.catch(() => {}).then(async () => {
      try {
        return await task();
      } finally {
        adminStartupBridgeLanePending = Math.max(0, adminStartupBridgeLanePending - 1);
        refreshAdminStartupBridgeHydrationState();
      }
    });
    adminStartupBridgeLane = taskPromise.catch(() => {});
    return taskPromise;
  }

  function isAuthoritativeSyncPayload(payload) {
    return Boolean(
      payload
      && typeof payload === "object"
      && !Array.isArray(payload)
      && payload.degraded !== true
      && payload.delayed !== true
      && payload.config
      && typeof payload.config === "object"
      && !Array.isArray(payload.config)
    );
  }

  function renderBootstrapSyncPayload(syncPayload) {
    if (isAuthoritativeSyncPayload(syncPayload)) {
      state.latestSyncStatusCache = syncPayload || null;
      syncController.renderSyncStatus(syncPayload || {}, { forceForm: true });
      return;
    }
    if (state.latestSyncStatusCache) {
      syncController.renderSyncStatus(state.latestSyncStatusCache || {});
      return;
    }
    syncController.renderSyncStatus({
      ok: true,
      summaryView: true,
      degraded: true,
      delayed: true
    });
  }

  function loadActiveIdleOpsSummary() {
    return typeof opsController.loadActiveOpsSummaryData === "function"
      ? opsController.loadActiveOpsSummaryData({
        fromPoll: false,
        returnMeta: true,
        summaryOnly: true,
        silent: true
      })
      : Promise.resolve(null);
  }

  function runActivePipelineIdleRecovery(meta = {}) {
    if (activeIdleRecoveryInFlight) {
      return activeIdleRecoveryLane;
    }
    activeIdleRecoveryInFlight = true;
    activeIdleRecoveryLane = activeIdleRecoveryLane.catch(() => {}).then(async () => {
      try {
        await loadActiveIdleOpsSummary().catch(err => {
          logAdminError("Admin active idle final task-state refresh delayed.", err);
        });
        await opsController.loadPipelineScheduleData({
          silent: true,
          force: true,
          deferIdleHydration: true
        }).catch(err => {
          logAdminError("Admin active idle schedule refresh delayed.", err);
        });
        await opsController.loadOpsHistoryData({
          silent: true,
          force: true
        }).catch(err => {
          logAdminError("Admin active idle operations activity refresh delayed.", err);
        });
        await syncController.loadSyncStatus({
          silent: true,
          forceForm: false,
          includeLive: false,
          summary: true
        }).catch(err => {
          logAdminError("Admin active idle sync refresh delayed.", err);
        });
        await opsController.loadIdleOpsHeavyHydration({
          silent: true,
          renderWithCurrentToken: true
        }).catch(err => {
          logAdminError("Admin active idle summary refresh delayed.", err);
        });
        return await registryController?.refreshSourceTablesAfterActiveRunIdle?.(meta);
      } finally {
        activeIdleRecoveryInFlight = false;
      }
    });
    return activeIdleRecoveryLane;
  }

  async function loadCriticalBootstrapFallbacks() {
    const activeSummary = typeof opsController.loadActiveOpsSummaryData === "function"
      ? await opsController.loadActiveOpsSummaryData({
        fromPoll: false,
        returnMeta: true,
        summaryOnly: true,
        silent: true
      }).catch(() => null)
      : null;
    const activeAdminWork = activeSummaryIndicatesAdminWork(activeSummary);
    if (activeAdminWork) {
      registryController.markSourceTablesDelayedForActiveWork?.("active_admin_work", { onlyIfPlaceholder: false });
    }
    const tasks = [
      overviewController.refreshOverview({
        detail: "summary",
        scheduleFullRefresh: false,
        timeoutMs: 5000
      }),
      syncController.loadSyncStatus({
        silent: true,
        forceForm: true,
        includeLive: false,
        summary: true
      }),
      opsController.loadPipelineScheduleData({
        silent: true,
        force: true
      }),
      opsController.loadOpsHistoryData({
        silent: true,
        force: true
      })
    ];
    const results = await Promise.allSettled(tasks);
    results.forEach((result, index) => {
      if (result.status === "rejected") {
        const labels = ["Admin overview fallback", "Sync status fallback", "Pipeline schedule fallback", "Operations activity fallback"];
        logAdminError(labels[index] || "Admin bootstrap fallback", result.reason);
      }
    });
    return results;
  }

  function scheduleBootstrapSourceTablesLoad() {
    if (bootstrapSourceTablesLoadScheduled) return;
    bootstrapSourceTablesLoadScheduled = true;
    registryController.markSourceTablesLoadingForBootstrap?.();
    enqueueAdminStartupBridgeTask(() => (
      registryController.loadDiscoveryData({
        sourceTablesOnly: true,
        logChanges: false,
        skipIfFreshMs: 10000,
        suppressRegistryRetry: true
      })
    )).catch(err => {
        logAdminError("Failed to load Admin source tables after bootstrap", err);
      });
  }

  function scheduleBootstrapOpsFallbackHydration({
    bootstrapScheduleNeedsRefresh = false,
    bootstrapSyncNeedsRefresh = false
  } = {}) {
    if (bootstrapSyncNeedsRefresh) {
      enqueueAdminStartupBridgeTask(() => syncController.loadSyncStatus({
        silent: true,
        forceForm: false,
        includeLive: false,
        summary: true
      })).catch(err => {
        logAdminError("Admin sync status fallback refresh delayed.", err);
      });
    }
    if (bootstrapScheduleNeedsRefresh) {
      // Fill a model the bootstrap could not seed; the Ops health load forces its
      // own schedule read and has normally landed it by now. Forcing here issued
      // a second identical GET, while an unknown model still reads.
      enqueueAdminStartupBridgeTask(() => opsController.loadPipelineScheduleData({
        silent: true,
        deferIdleHydration: true
      })).catch(err => {
        logAdminError("Admin pipeline schedule fallback refresh delayed.", err);
      });
    }
    // Same contract as the schedule task above: fill in when the startup
    // health load did not, instead of repeating the read it already made.
    enqueueAdminStartupBridgeTask(() => opsController.loadOpsHistoryData({
      silent: true
    })).catch(err => {
      logAdminError("Admin operations activity fallback refresh delayed.", err);
    });
    enqueueAdminStartupBridgeTask(() => opsController.loadIdleOpsHeavyHydration({
      silent: true,
      renderWithCurrentToken: true,
      allowStartupBridgeLane: true
    })).catch(err => {
      logAdminError("Admin idle summary hydration delayed.", err);
    });
  }

  async function loadAdminBootstrap() {
    let payload;
    let bootstrapReachable = true;
    try {
      payload = await getBridge("/admin/bootstrap", { timeoutMs: 10000 });
    } catch (err) {
      state.adminBridgeHeavyRouteDegradedUntilMs = Date.now() + 30000;
      logAdminError("Admin bootstrap delayed; using compact fallback.", err);
      const appReady = await getBridge("/app/ready", { timeoutMs: 3500 }).catch(() => ({}));
      const pipeline = await getBridge("/tasks/run-jobs-pipeline-status", { timeoutMs: 3500 })
        .catch(() => ({ active: false, stage: "idle" }));
      // A successful /admin/bootstrap always carries a summary flag; the
      // fallback below never sets one. This is what lets the caller report an
      // honest bridge state instead of claiming "Bridge Online" for a
      // bootstrap that failed outright.
      bootstrapReachable = payload?.summaryView === true;
      payload = {
        ok: true,
        degraded: true,
        summaryView: true,
        source: "frontend-bootstrap-fallback",
        app: appReady || {},
        overview: {},
        ops: {
          ok: true,
          status: "degraded",
          summaryView: true,
          degraded: true,
          alerts: [],
          kpis: {},
          schedule: {},
          message: "Admin data delayed; retrying."
        },
        tasks: {
          current: [],
          recent: [],
          summary: true,
          pipeline
        },
        sync: {},
        registrySummary: {
          ok: true,
          summary: {},
          summaryStatus: "unavailable",
          degraded: true
        },
        schedule: {},
        pipeline,
        message: "Admin data delayed; retrying."
      };
    }
    const bootstrapDegraded = payload?.degraded === true || payload?.overview?.degraded === true;
    // Seed the schedule model first, then decide whether an early schedule GET
    // is still needed — the panel reads the model, not the raw payload.
    opsController.applyBootstrapPayload(payload || {});
    supportBundleController.setIdentity(payload?.app || {});
    const bootstrapScheduleNeedsRefresh = bootstrapScheduleNeedsRefreshFromDomain(
      payload || {},
      state
    );
    const bootstrapSyncNeedsRefresh = !isAuthoritativeSyncPayload(payload?.sync || null);
    overviewController.renderOverview(payload?.overview || {}, { degraded: bootstrapDegraded });
    if (bootstrapDegraded) {
      overviewController.refreshOverview({
        detail: "summary",
        scheduleFullRefresh: true,
        timeoutMs: 5000,
        background: true
      }).catch(err => {
        logAdminError("Admin overview fallback refresh delayed.", err);
      });
    }
    renderBootstrapSyncPayload(payload?.sync || null);
    scheduleBootstrapSourceTablesLoad();
    scheduleBootstrapOpsFallbackHydration({ bootstrapScheduleNeedsRefresh, bootstrapSyncNeedsRefresh });
    markAdminStartupBootstrapSettled();
    // The shell is up: only now fetch and parse the Ops surface. Starting it any
    // earlier put a 273 KB chunk's parse back inside the boot it was split out of.
    opsController.start?.();
    // No storage read here: the panel is closed on every Admin load, so its
    // controller loads /ops/storage-health on the first open instead of paying
    // for a panel nobody is looking at. The Action Center keeps its own storage
    // payload, which fills the collapsed status line when it arrives.
    return {
      ...(payload || {}),
      // Consumed by the auth controller to decide the badge, and by the
      // reconnect banner. Stays out of the rendered payload shape.
      bridgeReachable: bootstrapReachable
    };
  }

  authController = createAdminAuthController({
    refs,
    emitAdminStartupMetric,
    markAdminFirstInteractive,
    markAdminStep,
    measureAdminStep,
    syncAdminBusyUi,
    syncDiscoveryLogDisclosure,
    resetBusyFlags,
    setSourceFilter,
    setSourceStatus,
    setFetcherLogPlaceholder: (...args) => fetcherController.setFetcherLogPlaceholder(...args),
    clearOptimisticFetchRun: (...args) => fetcherController.clearOptimisticFetchRun(...args),
    restoreActiveRunWatches,
    setDiscoveryLogPlaceholder: (...args) => discoveryController.setDiscoveryLogPlaceholder(...args),
    clearOptimisticDiscoveryRun: (...args) => discoveryController.clearOptimisticDiscoveryRun(...args),
    setManualSourceFeedback: (...args) => registryController.setManualSourceFeedback(...args),
    setOpsPlaceholders: (...args) => opsController.setOpsPlaceholders(...args),
    setOpsReadinessShell: (...args) => opsController.setOpsReadinessShell(...args),
    setBridgeStatusBadge: (...args) => opsController.setBridgeStatusBadge(...args),
    renderUsersEmpty: (...args) => overviewController.renderUsersEmpty(...args),
    startBridgeStatusWatch: (...args) => opsController.startBridgeStatusWatch(...args),
    stopBridgeStatusWatch: (...args) => opsController.stopBridgeStatusWatch(...args),
    scheduleOpsHealthPolling: (...args) => opsController.scheduleOpsHealthPolling(...args),
    stopOpsHealthPolling: (...args) => opsController.stopOpsHealthPolling(...args),
    refreshOverview: (...args) => overviewController.refreshOverview(...args),
    loadDiscoveryData: (...args) => registryController.loadDiscoveryData(...args),
    loadDiscoveryConfig: (...args) => discoveryController.loadDiscoveryConfig(...args),
    loadPipelineStatusFallbackData: (...args) => opsController.loadPipelineStatusFallbackData(...args),
    loadPipelineScheduleData: (...args) => opsController.loadPipelineScheduleData(...args),
    loadOpsHistoryData: (...args) => opsController.loadOpsHistoryData(...args),
    loadOpsHealthData: (...args) => opsController.loadOpsHealthData(...args),
    loadSyncStatus: (...args) => syncController.loadSyncStatus(...args),
    loadAdminBootstrap,
    loadCriticalBootstrapFallbacks,
    loadPostInteractiveDiagnostics,
    awaitLocalDataReady: awaitBridgeReady,
    logAdminError,
    showToast
  });

  return {
    authController,
    syncController,
    opsController,
    fetcherController,
    discoveryController,
    registryController,
    overviewController,
    storageBreakdownController,
    supportBundleController,
    actionCenterController,
    inspectorController,
    restoreActiveRunWatches
  };
}
