import { createOpsBridgeStatusController } from "./ops/bridge-status.js";
import { createOpsHealthController } from "./ops/health.js";
import { scheduleAdminRender } from "./ops/render-scheduler.js";
import { createOpsTaskStateController } from "./ops/task-state.js";

export { formatBytes } from "./ops/format.js";

export function createAdminOpsController({
  state,
  refs,
  getBridge,
  postBridge,
  deriveAdminRunsModel,
  getOpsPollIntervalMs,
  renderAdminOpsAlerts: renderAdminOpsAlertsImpl,
  renderAdminOpsKpis: renderAdminOpsKpisImpl,
  renderAdminRegistrySyncDetails: renderAdminRegistrySyncDetailsImpl,
  renderAdminOpsSchedule: renderAdminOpsScheduleImpl,
  renderAdminOpsDedupLists: renderAdminOpsDedupListsImpl,
  renderAdminOpsFetcherMetrics: renderAdminOpsFetcherMetricsImpl,
  renderAdminOpsAuditArtifacts: renderAdminOpsAuditArtifactsImpl,
  renderAdminSourcePolicyReview: renderAdminSourcePolicyReviewImpl,
  renderAdminRegistryConflicts: renderAdminRegistryConflictsImpl,
  renderAdminOpsTrends: renderAdminOpsTrendsImpl,
  renderAdminOpsHistory: renderAdminOpsHistoryImpl,
  setBusyFlag,
  showToast,
  getErrorMessage,
  adminDispatch,
  adminActions,
  escapeHtml,
  onBridgeStatusChange,
  onBridgeStatusSettled,
  attachToActiveFetchRun,
  loadLatestFetcherSummary,
  _loadLatestFetcherReport,
  attachToActiveDiscoveryRun,
  loadLatestDiscoveryReport,
  onActivePipelineIdle,
  bridgeStatusPollIntervalMs,
  idlePollIntervalMs,
  awaitBridgeReady,
  markAdminStep,
  measureAdminStep,
  activeHydrationPolicy = "protected",
  renderScheduler = scheduleAdminRender,
  fetchKpisSummaryFeed = null
}) {
  const bridgeStatusController = createOpsBridgeStatusController({
    state,
    refs,
    getBridge,
    // The status watch is the authority on reachability, so it is also what
    // dismisses the reconnect banner once a poll succeeds.
    onBridgeStatusChange: status => {
      onBridgeStatusChange?.(status);
      onBridgeStatusSettled?.();
    },
    bridgeStatusPollIntervalMs
  });

  const taskStateController = createOpsTaskStateController({
    state,
    setBusyFlag,
    attachToActiveFetchRun,
    loadLatestFetcherSummary,
    attachToActiveDiscoveryRun,
    loadLatestDiscoveryReport
  });

  const healthController = createOpsHealthController({
    state,
    refs,
    getBridge,
    postBridge,
    deriveAdminRunsModel,
    getOpsPollIntervalMs,
    renderAdminOpsAlerts: renderAdminOpsAlertsImpl,
    renderAdminOpsKpis: renderAdminOpsKpisImpl,
    renderAdminRegistrySyncDetails: renderAdminRegistrySyncDetailsImpl,
    renderAdminOpsSchedule: renderAdminOpsScheduleImpl,
    renderAdminOpsDedupLists: renderAdminOpsDedupListsImpl,
    renderAdminOpsFetcherMetrics: renderAdminOpsFetcherMetricsImpl,
    renderAdminOpsAuditArtifacts: renderAdminOpsAuditArtifactsImpl,
    renderAdminSourcePolicyReview: renderAdminSourcePolicyReviewImpl,
    renderAdminRegistryConflicts: renderAdminRegistryConflictsImpl,
    renderAdminOpsTrends: renderAdminOpsTrendsImpl,
    renderAdminOpsHistory: renderAdminOpsHistoryImpl,
    setBusyFlag,
    showToast,
    getErrorMessage,
    adminDispatch,
    adminActions,
    escapeHtml,
    idlePollIntervalMs,
    taskStateController,
    getBridgeStatus: bridgeStatusController.getBridgeStatus,
    awaitBridgeReady,
    loadLatestDiscoveryReport,
    onActivePipelineIdle,
    markAdminStep,
    measureAdminStep,
    activeHydrationPolicy,
    renderScheduler,
    fetchKpisSummaryFeed
  });

  return {
    setOpsPlaceholders: healthController.setOpsPlaceholders,
    setOpsReadinessShell: healthController.setOpsReadinessShell,
    selectOpsTab: healthController.selectOpsTab,
    stopOpsHealthPolling: healthController.stopOpsHealthPolling,
    scheduleOpsHealthPolling: healthController.scheduleOpsHealthPolling,
    applyBootstrapPayload: healthController.applyBootstrapPayload,
    loadPipelineScheduleData: healthController.loadPipelineScheduleData,
    loadPipelineStatusFallbackData: healthController.loadPipelineStatusFallbackData,
    loadActiveOpsSummaryData: healthController.loadActiveOpsSummaryData,
    loadOpsHealthData: healthController.loadOpsHealthData,
    loadIdleOpsHeavyHydration: healthController.loadIdleOpsHeavyHydration,
    loadOpsHistoryData: healthController.loadOpsHistoryData,
    loadFetcherDiagnosticsData: healthController.loadFetcherDiagnosticsData,
    loadOpsOverviewDetailData: healthController.loadOpsOverviewDetailData,
    loadRegistrySyncDiagnosticsData: healthController.loadRegistrySyncDiagnosticsData,
    setBridgeStatusBadge: bridgeStatusController.setBridgeStatusBadge,
    getBridgeStatus: bridgeStatusController.getBridgeStatus,
    startBridgeStatusWatch: bridgeStatusController.startBridgeStatusWatch,
    stopBridgeStatusWatch: bridgeStatusController.stopBridgeStatusWatch,
    pollBridgeStatus: bridgeStatusController.pollBridgeStatus
  };
}
