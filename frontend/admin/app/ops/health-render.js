import {
  FETCH_KPI_LOADING_LABEL,
  buildFetchKpiPendingLabels,
  maskDeferredFetchKpisForRender,
  maskUnmeasuredFetchSuccessRate
} from "../../domain/ops-fetch-kpi-model.js";
import { renderAdminBuildInfo } from "../../render.js";
import { renderOpsTabBadges } from "./health-badges.js";

/**
 * Render helpers and the ops render hub: readiness/placeholder shells, tab
 * badges, the fetcher-metrics payload assembly, deferred panel renders and the
 * full health snapshot paint.
 */
export function createOpsRenderHub({
  state,
  refs,
  postBridge,
  showToast,
  getErrorMessage,
  escapeHtml,
  adminDispatch,
  adminActions,
  getOpsPollIntervalMs,
  renderScheduler,
  currentRenderToken,
  deriveAdminRunsModel,
  renderAdminOpsAlertsImpl,
  renderAdminOpsKpisImpl,
  renderAdminRegistrySyncDetailsImpl,
  renderAdminOpsDedupListsImpl,
  loadDiscoveryAuditArtifactsImpl,
  renderAdminOpsFetcherMetricsImpl,
  renderAdminOpsAuditArtifactsImpl,
  renderAdminOpsTrendsImpl,
  renderAdminOpsHistoryImpl,
  getCachedTaskStatePayload,
  getCachedHistoryPayload,
  getCachedSourcePolicyPayload,
  getCachedRegistryConflictsPayload,
  getCachedDiscoveryAuditArtifactsPayload,
  hasActiveRows,
  hasActivePipelineOrFetchRows,
  deriveLiveRunContext,
  getHistoryElement,
  renderPipelineScheduleModel,
  renderSourcePolicyReviewQueue,
  renderRegistryConflictsQueue,
  scheduleOpsHealthPolling,
  loadOpsHealthData,
  taskStateController,
  handleDedupReviewAction,
  handleCopyFetcherEvidence,
  handleCopyRunDiagnostics,
  handleRefreshAuditArtifacts,
  handleAbortRun
}) {
  function getRenderScheduler() {
    return typeof renderScheduler === "function"
      ? renderScheduler
      : callback => {
        callback();
        return () => {};
      };
  }

  function buildFetcherMetricsPayload(fetcherMetrics = state.latestOpsFetcherMetricsPayload || {}) {
    return fetcherMetrics && typeof fetcherMetrics === "object" ? fetcherMetrics : {};
  }

  function renderOpsAuditArtifacts(payload) {
    renderAdminOpsAuditArtifactsImpl(refs.adminOpsAuditArtifactsEl, payload, {
      onRefreshAuditArtifacts: handleRefreshAuditArtifacts
    });
  }

  function rerenderOpsTabBadges() {
    const activePipelineOrFetch = Boolean(
      state.opsActivePipelineOrFetchLastActive
      || state.adminBusyState?.livePipelineRunning
      || state.adminBusyState?.liveFetchRunning
      || hasActivePipelineOrFetchRows(getCachedTaskStatePayload())
    );
    renderOpsTabBadges(refs, {
      health: state.latestOpsHealthCache || {},
      discoveryReport: state.latestDiscoveryReportCache || {},
      sourcePolicyRecommendations: getCachedSourcePolicyPayload(),
      registryConflictsPayload: getCachedRegistryConflictsPayload(),
      fetcherMetricsPayload: buildFetcherMetricsPayload(),
      tabCountsPayload: state.latestOpsTabCountsPayload || null,
      activePipelineOrFetch,
      tabCountsUnavailable: Boolean(state.opsTabCountsUnavailable && !activePipelineOrFetch)
    });
  }

  function setOpsPlaceholders(message = "Operations health unavailable.") {
    if (refs.adminSyncStatusEl) {
      refs.adminSyncStatusEl.textContent = message;
    }
    if (refs.adminSyncConfigHintEl) {
      refs.adminSyncConfigHintEl.textContent = "GitHub App credentials are packaged with the app.";
    }
    if (refs.adminOpsAlertsEl) {
      refs.adminOpsAlertsEl.innerHTML = `<div class="muted">${escapeHtml(message)}</div>`;
    }
    if (refs.adminOpsKpisEl) refs.adminOpsKpisEl.innerHTML = "";
    renderPipelineScheduleModel();
    if (refs.adminSourcePolicyReviewEl) {
      refs.adminSourcePolicyReviewEl.innerHTML = `<div class="muted">${escapeHtml(message)}</div>`;
    }
    renderAdminOpsFetcherMetricsImpl(refs.adminOpsFetcherMetricsEl, null);
    renderOpsAuditArtifacts(null);
    if (refs.adminOpsDedupListsEl) refs.adminOpsDedupListsEl.innerHTML = "";
    if (refs.adminOpsTrendsEl) refs.adminOpsTrendsEl.textContent = message;
    renderOpsTabBadges(refs, {
      health: { alerts: [] },
      discoveryReport: {},
      sourcePolicyRecommendations: {},
      fetcherMetricsPayload: {},
      tabCountsPayload: state.latestOpsTabCountsPayload || null
    });
  }

  function setOpsReadinessShell() {
    if (refs.adminOpsAlertsEl) refs.adminOpsAlertsEl.innerHTML = "";
    if (refs.adminOpsKpisEl) refs.adminOpsKpisEl.innerHTML = "";
    renderPipelineScheduleModel();
    if (refs.adminSourcePolicyReviewEl) refs.adminSourcePolicyReviewEl.innerHTML = "";
    renderAdminOpsFetcherMetricsImpl(refs.adminOpsFetcherMetricsEl, null);
    renderOpsAuditArtifacts(null);
    if (refs.adminOpsDedupListsEl) refs.adminOpsDedupListsEl.innerHTML = "";
    if (refs.adminOpsTrendsEl) {
      refs.adminOpsTrendsEl.textContent = "No run trend data yet.";
    }
    renderOpsTabBadges(refs, {
      health: { alerts: [] },
      discoveryReport: state.latestDiscoveryReportCache || {},
      sourcePolicyRecommendations: getCachedSourcePolicyPayload(),
      registryConflictsPayload: getCachedRegistryConflictsPayload(),
      fetcherMetricsPayload: buildFetcherMetricsPayload(),
      tabCountsPayload: state.latestOpsTabCountsPayload || null
    });
  }

  function historyRenderOptions() {
    return {
      onCopyRunDiagnostics: handleCopyRunDiagnostics,
      onAbortRun: handleAbortRun,
      // Run detail renders into the inspector drawer, which is a sibling of the
      // history container rather than a child of it. Passing it in keeps the
      // dependency explicit; `renderAdminOpsHistory` falls back to a document
      // lookup so the renderer still works on its own.
      runDetailHost: refs?.inspectorContentEl || null,
      waitingForTaskState: Boolean(state.waitingForTaskState),
      taskStateUnavailable: Boolean(state.taskStateUnavailable),
      taskStateError: String(state.lastTaskStateError || "").trim(),
      historyPending: Boolean(state.opsHistoryLoadPending),
      historyLoaded: Boolean(state.opsHistoryLoaded),
      historyError: state.opsHistoryLastError,
      historyFullLoaded: Boolean(state.opsHistoryFullLoaded)
    };
  }

  function fetcherMetricsRenderOptions() {
    return {
      onCopyFetcherEvidence: handleCopyFetcherEvidence,
      fetcherDiagnosticsOpen: Boolean(state.opsFetcherDiagnosticsOpen)
    };
  }

  function renderDeferredOverviewDetails(renderToken = currentRenderToken()) {
    if (renderToken !== currentRenderToken()) return;
    const fetcherMetricsPayload = buildFetcherMetricsPayload();
    rerenderOpsTabBadges();
    getRenderScheduler()(() => {
      if (renderToken !== currentRenderToken()) return;
      const historyPayload = getCachedHistoryPayload();
      const historyRuns = Array.isArray(historyPayload?.runs) ? historyPayload.runs : [];
      const taskStatePayload = state.latestOpsTaskStatePayload || { tasks: [] };
      const runModel = deriveAdminRunsModel(
        {
          taskState: taskStatePayload || {},
          historyRuns
        },
        Date.now()
      );
      renderAdminOpsFetcherMetricsImpl(
        refs.adminOpsFetcherMetricsEl,
        fetcherMetricsPayload,
        fetcherMetricsRenderOptions()
      );
      renderOpsAuditArtifacts(getCachedDiscoveryAuditArtifactsPayload());
      renderAdminOpsDedupListsImpl(refs.adminOpsDedupListsEl, fetcherMetricsPayload, {
        onDedupReviewAction: handleDedupReviewAction
      });
      renderAdminOpsHistoryImpl(getHistoryElement(), runModel, historyRenderOptions());
      if (state.opsHistoryLoaded) {
        renderAdminOpsTrendsImpl(refs.adminOpsTrendsEl, historyRuns);
      }
    });
  }

  function renderDeferredHistoryDetails(renderToken = null) {
    if (renderToken !== null && renderToken !== currentRenderToken()) return;
    getRenderScheduler()(() => {
      if (renderToken !== null && renderToken !== currentRenderToken()) return;
      const historyPayload = getCachedHistoryPayload();
      const historyRuns = Array.isArray(historyPayload?.runs) ? historyPayload.runs : [];
      const taskStatePayload = state.latestOpsTaskStatePayload || { tasks: [] };
      const runModel = deriveAdminRunsModel(
        {
          taskState: taskStatePayload || {},
          historyRuns
        },
        Date.now()
      );
      renderAdminOpsHistoryImpl(getHistoryElement(), runModel, historyRenderOptions());
      if (state.opsHistoryLoaded) {
        renderAdminOpsTrendsImpl(refs.adminOpsTrendsEl, historyRuns);
      }
    });
  }

  function renderOpsHealthSnapshot(renderToken, health, {
    taskStatePayload = getCachedTaskStatePayload(),
    registryConflictsPayload = getCachedRegistryConflictsPayload(),
    syncTaskState = false,
    dispatchRefresh = false,
    renderDeferredPanels = true,
    renderActivityPanel = false,
    schedulePolling = true
  } = {}) {
    if (renderToken !== currentRenderToken()) return;
    const sourcePolicyRecommendations = getCachedSourcePolicyPayload();
    const {
      historyRuns,
      runModel,
      liveTaskRows,
      liveTypes,
      registryConflictRunning
    } = deriveLiveRunContext(taskStatePayload, registryConflictsPayload);
    if (syncTaskState) {
      taskStateController.syncLiveBusyFlags(liveTypes);
      taskStateController.maybeAttachLiveTaskRows(liveTaskRows);
    }
    const fetcherMetricsPayload = buildFetcherMetricsPayload(state.latestOpsFetcherMetricsPayload || {});
    const controlPlanePipelineActive = Boolean(
      taskStatePayload?.source === "pipeline-status" && hasActiveRows(taskStatePayload)
    );
    const activePipelineOrFetch = Boolean(
      controlPlanePipelineActive || liveTypes.has("pipeline") || liveTypes.has("fetch")
    );
    if (activePipelineOrFetch) {
      state.opsTabCountsDelayedDuringActiveRun = true;
    }
    const fetchKpiPendingLabels = buildFetchKpiPendingLabels(health, activePipelineOrFetch);
    const fetchKpiPendingLabel = String(fetchKpiPendingLabels.default || FETCH_KPI_LOADING_LABEL);
    const renderKpis = maskUnmeasuredFetchSuccessRate(
      maskDeferredFetchKpisForRender(health?.kpis || {}, health || {})
    );

    renderAdminOpsAlertsImpl(refs.adminOpsAlertsEl, health?.alerts || [], {
      onAck: async alertId => {
        if (!alertId) return;
        try {
          await postBridge("/ops/alerts/ack", { id: alertId });
          await loadOpsHealthData();
        } catch (err) {
          showToast(`Could not dismiss alert: ${getErrorMessage(err)}`, "error");
        }
      }
    });
    renderAdminOpsKpisImpl(
      refs.adminOpsKpisEl,
      renderKpis,
      String(health?.status || "healthy"),
      {
        fetchKpiPendingLabel,
        fetchKpiPendingLabels
      }
    );
    // Registry and sync detail belongs to the Sync section; the overview stays alerts, KPI
    // cards and the schedule.
    renderAdminRegistrySyncDetailsImpl(refs.adminRegistrySyncDiagnosticsEl, renderKpis);
    // This hub is the footer build line's only painter, so it owns the renderer instead of
    // taking it through the controller's parameter list, where a missing pass-through used to
    // throw mid-replay and blank the whole snapshot.
    renderAdminBuildInfo(refs.adminAppBuildEl, {
      buildCommit: health?.build?.commit,
      buildAt: health?.build?.builtAt
    });
    renderPipelineScheduleModel();
    renderOpsTabBadges(refs, {
      health,
      discoveryReport: state.latestDiscoveryReportCache || {},
      sourcePolicyRecommendations,
      registryConflictsPayload,
      fetcherMetricsPayload,
      tabCountsPayload: state.latestOpsTabCountsPayload || null,
      activePipelineOrFetch,
      tabCountsUnavailable: Boolean(state.opsTabCountsUnavailable && !activePipelineOrFetch)
    });
    renderAdminOpsTrendsImpl(refs.adminOpsTrendsEl, historyRuns);
    // Its own surface: it paints from the first snapshot and reads once on its own, so
    // "not loaded yet" is a moment at boot rather than a state it waits in until someone
    // presses Refresh. The button stays for a re-read.
    renderOpsAuditArtifacts(getCachedDiscoveryAuditArtifactsPayload());
    if (!state.opsDiscoveryAuditArtifactsRequested) {
      state.opsDiscoveryAuditArtifactsRequested = true;
      loadDiscoveryAuditArtifactsImpl?.()?.catch?.(() => {});
    }
    const renderOptions = historyRenderOptions();
    if (renderActivityPanel) {
      renderAdminOpsHistoryImpl(getHistoryElement(), runModel, renderOptions);
    }
    if (renderDeferredPanels) {
      getRenderScheduler()(() => {
        if (renderToken !== currentRenderToken()) return;
        const deferredContext = deriveLiveRunContext(
          getCachedTaskStatePayload(),
          getCachedRegistryConflictsPayload()
        );
        renderSourcePolicyReviewQueue(getCachedSourcePolicyPayload());
        renderRegistryConflictsQueue(getCachedRegistryConflictsPayload());
        renderAdminOpsFetcherMetricsImpl(
          refs.adminOpsFetcherMetricsEl,
          fetcherMetricsPayload,
          fetcherMetricsRenderOptions()
        );
        renderAdminOpsDedupListsImpl(refs.adminOpsDedupListsEl, fetcherMetricsPayload, {
          onDedupReviewAction: handleDedupReviewAction
        });
        renderAdminOpsHistoryImpl(getHistoryElement(), deferredContext.runModel, {
          ...renderOptions
        });
      });
    }
    if (dispatchRefresh) {
      adminDispatch.dispatch({ type: adminActions.OPS_REFRESHED, payload: { at: new Date().toISOString() } });
    }
    if (schedulePolling) {
      scheduleOpsHealthPolling(getOpsPollIntervalMs(liveTypes.size > 0 || registryConflictRunning));
    }
  }

  return {
    getRenderScheduler,
    buildFetcherMetricsPayload,
    rerenderOpsTabBadges,
    setOpsPlaceholders,
    setOpsReadinessShell,
    renderDeferredOverviewDetails,
    renderDeferredHistoryDetails,
    renderOpsHealthSnapshot,
    renderOpsAuditArtifacts
  };
}
