export function createPipelineStatusHydration({
  state,
  measuredGetBridge,
  buildPipelineTaskStatePayload,
  shouldKeepExistingActiveTaskState,
  hasActiveRows,
  hasActivePipelineOrFetchRows,
  canHydrateCompactDuringActiveRun,
  markFetchKpisDeferredDuringActiveRun,
  hasPossibleActiveRunEvidence,
  markOpsDegradedActive,
  stopPipelineStatusPolling,
  schedulePipelineStatusPolling,
  queueIdleRecoveryHealthLoad,
  getOpsPollIntervalMs,
  getCachedTaskStatePayload,
  getCachedRegistryConflictsPayload,
  renderOpsHealthSnapshot,
  currentRenderToken,
  isStaleRenderToken,
  JOBS_PIPELINE_STATUS_PATH
}) {
  let pipelineStatusLoad = null;

  async function loadPipelineStatusFallbackData(renderToken = currentRenderToken(), options = {}) {
    const shouldScheduleNext = options?.scheduleNext !== false;
    try {
      if (!pipelineStatusLoad) {
        pipelineStatusLoad = measuredGetBridge(
          JOBS_PIPELINE_STATUS_PATH,
          "admin_jobs_pipeline_status_fallback_fetch",
          {
            enabled: false,
            requestOptions: { sharedPoll: Boolean(options?.fromPoll) }
          }
        ).finally(() => {
          pipelineStatusLoad = null;
        });
      }
      const payload = await pipelineStatusLoad;
      const activeRenderToken = isStaleRenderToken(renderToken) ? currentRenderToken() : renderToken;
      const taskStatePayload = buildPipelineTaskStatePayload(payload);
      if (!taskStatePayload) {
        if (getCachedTaskStatePayload()?.source === "pipeline-status") {
          state.latestOpsTaskStatePayload = { tasks: [], count: 0, summary: true, source: "pipeline-status" };
          renderOpsHealthSnapshot(activeRenderToken, state.latestOpsHealthCache || {}, {
            taskStatePayload: getCachedTaskStatePayload(),
            registryConflictsPayload: getCachedRegistryConflictsPayload(),
            syncTaskState: true,
            renderDeferredPanels: false,
            renderActivityPanel: true,
            schedulePolling: false
          });
        }
        stopPipelineStatusPolling();
        // A scheduled check that finds no active work must hand off to the
        // idle health lane. Otherwise the page paints the bootstrap's empty
        // health cache and never polls dashboard-health, so receipts published
        // later never reach an already-open tab.
        if (shouldScheduleNext) {
          if (hasPossibleActiveRunEvidence({ includeRecent: false })) {
            if (options?.fromPoll) {
              markOpsDegradedActive("pipeline_status_idle_task_state_unknown");
            }
            schedulePipelineStatusPolling(getOpsPollIntervalMs(true));
          } else {
            queueIdleRecoveryHealthLoad({ summary: true });
          }
        }
        return payload || null;
      }
      const cachedTaskStatePayload = getCachedTaskStatePayload();
      if (shouldKeepExistingActiveTaskState(cachedTaskStatePayload, taskStatePayload, hasActiveRows)) {
        if (shouldScheduleNext) {
          schedulePipelineStatusPolling(getOpsPollIntervalMs(true));
        }
        return payload || null;
      }
      state.latestOpsTaskStatePayload = taskStatePayload;
      state.taskStateUnavailable = false;
      state.waitingForTaskState = false;
      if (hasActivePipelineOrFetchRows(taskStatePayload) && !canHydrateCompactDuringActiveRun()) {
        markFetchKpisDeferredDuringActiveRun();
      }
      renderOpsHealthSnapshot(activeRenderToken, state.latestOpsHealthCache || {}, {
        taskStatePayload,
        registryConflictsPayload: getCachedRegistryConflictsPayload(),
        syncTaskState: true,
        renderDeferredPanels: false,
        renderActivityPanel: true,
        schedulePolling: false
      });
      if (shouldScheduleNext) {
        schedulePipelineStatusPolling(getOpsPollIntervalMs(true));
      }
      return payload || null;
    } catch {
      const activeEvidence = hasPossibleActiveRunEvidence();
      if (activeEvidence) {
        if (hasPossibleActiveRunEvidence({ includeRecent: false })) {
          markOpsDegradedActive("pipeline_status_unavailable");
        }
        if (shouldScheduleNext) {
          schedulePipelineStatusPolling(getOpsPollIntervalMs(true));
        }
        return { active: true, degradedActive: true };
      }
      if (shouldScheduleNext) {
        // A failed scheduled check must still leave a polling lane behind.
        // Retry through dashboard-health rather than stopping silently.
        queueIdleRecoveryHealthLoad({ summary: true });
      }
      return null;
    }
  }

  return { loadPipelineStatusFallbackData };
}
