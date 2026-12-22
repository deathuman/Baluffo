import { getTaskStateRows } from "../../shared/live-task.js";
import { normalizeTaskProgressPayload } from "../../shared/task-progress.js";

function parseRunStartedTimestampMs(row) {
  const raw = String(row?.startedAt || row?.finishedAt || "").trim();
  const parsed = Date.parse(raw);
  return Number.isFinite(parsed) ? parsed : 0;
}

function parseCompletedRunTimestampMs(row) {
  const finished = Date.parse(String(row?.finishedAt || "").trim());
  if (Number.isFinite(finished)) return finished;
  return parseRunStartedTimestampMs(row);
}

const parsePipelineChildTimestampMs = parseCompletedRunTimestampMs;

function normalizeRunStatus(value) {
  const token = String(value || "").trim().toLowerCase();
  return token || "unknown";
}

function isRunLive(row) {
  return Boolean(row?.active);
}

function isTerminalHistoryRow(row) {
  return Boolean(String(row?.finishedAt || "").trim());
}

function toOpsRunRow(row, nowMs) {
  const startedMs = Date.parse(String(row?.startedAt || ""));
  const live = isRunLive(row);
  const elapsedMs = live && Number.isFinite(startedMs) ? Math.max(0, Number(nowMs || Date.now()) - startedMs) : Number(row?.durationMs || 0);
  const status = live ? "running" : normalizeRunStatus(row?.status);
  return {
    ...row,
    isLive: live,
    finishedAt: live ? "" : String(row?.finishedAt || "").trim(),
    elapsedMs,
    displayStatus: status
  };
}

const PIPELINE_CHILD_STAGE_ORDER = {
  discovery: 0,
  fetch: 1,
  sync: 2
};

function pipelineChildSortValue(row) {
  const type = String(row?.taskType || row?.type || "").trim().toLowerCase();
  return PIPELINE_CHILD_STAGE_ORDER[type] ?? 99;
}

function rowTypeKey(row) {
  const type = String(row?.taskType || row?.type || "").trim().toLowerCase();
  const runId = String(row?.runId || row?.id || "").trim();
  return type && runId ? `${type}|${runId}` : "";
}

function rowParentPipelineId(row) {
  const type = String(row?.taskType || row?.type || "").trim().toLowerCase();
  if (!type || type === "pipeline") return "";
  const parentTaskType = String(row?.parentTaskType || "").trim().toLowerCase();
  if (parentTaskType && parentTaskType !== "pipeline") return "";
  return String(row?.parentRunId || row?.summary?.pipelineRunId || "").trim();
}

function sortCurrentRows(rows) {
  return [...rows].sort((a, b) => {
    const aKey = rowTypeKey(a);
    const bKey = rowTypeKey(b);
    const aType = String(a?.taskType || a?.type || "").trim().toLowerCase();
    const bType = String(b?.taskType || b?.type || "").trim().toLowerCase();
    const aParent = rowParentPipelineId(a);
    const bParent = rowParentPipelineId(b);
    if (aType === "pipeline" && aKey && bParent === aKey.slice("pipeline|".length)) return -1;
    if (bType === "pipeline" && bKey && aParent === bKey.slice("pipeline|".length)) return 1;
    return parseRunStartedTimestampMs(b) - parseRunStartedTimestampMs(a);
  });
}

function buildPipelineChildrenByParent(rows, nowMs) {
  const childrenByParent = new Map();
  rows.forEach(row => {
    const type = String(row?.taskType || row?.type || "").trim().toLowerCase();
    const parentTaskType = String(row?.parentTaskType || "").trim().toLowerCase();
    const pipelineParentId = String(row?.summary?.pipelineRunId || "").trim();
    const parentRunId = String(row?.parentRunId || pipelineParentId).trim();
    const hasPipelineParent = parentTaskType === "pipeline" || (!parentTaskType && Boolean(pipelineParentId));
    if (!hasPipelineParent || !parentRunId || !type || type === "pipeline") return;
    const child = row?.displayStatus ? row : toOpsRunRow(row, nowMs);
    const children = childrenByParent.get(parentRunId) || [];
    children.push(child);
    childrenByParent.set(parentRunId, children);
  });
  childrenByParent.forEach(children => {
    children.sort((a, b) => {
      const stageDelta = pipelineChildSortValue(a) - pipelineChildSortValue(b);
      if (stageDelta !== 0) return stageDelta;
      return parsePipelineChildTimestampMs(b) - parsePipelineChildTimestampMs(a);
    });
  });
  return childrenByParent;
}

function attachPipelineChildren(rows, sourceRows, nowMs) {
  const childrenByParent = buildPipelineChildrenByParent(sourceRows, nowMs);
  return rows.map(row => {
    const type = String(row?.taskType || row?.type || "").trim().toLowerCase();
    const runId = String(row?.runId || row?.id || "").trim();
    const children = type === "pipeline" && runId ? childrenByParent.get(runId) : null;
    return children?.length ? { ...row, pipelineChildren: children } : row;
  });
}

function expandPipelineActiveChildren(rows) {
  const sourceRows = Array.isArray(rows) ? rows : [];
  const existingKeys = new Set(
    sourceRows
      .map(row => {
        const type = String(row?.taskType || row?.type || "").trim().toLowerCase();
        const runId = String(row?.runId || row?.id || "").trim();
        return type && runId ? `${type}|${runId}` : "";
      })
      .filter(Boolean)
  );
  const expanded = [];
  sourceRows.forEach(row => {
    expanded.push(row);
    const type = String(row?.taskType || row?.type || "").trim().toLowerCase();
    if (type !== "pipeline") return;
    const parentRunId = String(row?.runId || row?.id || "").trim();
    const children = Array.isArray(row?.activeChildren) ? row.activeChildren : [];
    children.forEach(child => {
      if (!child || typeof child !== "object" || Array.isArray(child)) return;
      const childType = String(child.taskType || child.type || "").trim().toLowerCase();
      const childRunId = String(child.runId || child.id || "").trim();
      if (!childType || !childRunId || existingKeys.has(`${childType}|${childRunId}`)) return;
      existingKeys.add(`${childType}|${childRunId}`);
      expanded.push({
        ...child,
        type: childType,
        taskType: childType,
        runId: childRunId,
        id: childRunId,
        active: child.active !== false,
        status: String(child.status || "running").trim() || "running",
        startedAt: String(child.startedAt || row.startedAt || "").trim(),
        finishedAt: "",
        parentTaskType: "pipeline",
        parentRunId
      });
    });
  });
  return expanded;
}

function normalizeCurrentTaskStateRow(row, nowMs = Date.now()) {
  if (!row || typeof row !== "object" || Array.isArray(row)) return null;
  const taskType = String(row.taskType || row.type || "").trim().toLowerCase();
  if (!taskType) return null;
  const startedAt = String(row.startedAt || "").trim();
  const startedMs = Date.parse(startedAt);
  const active = Boolean(row.active);
  const finishedAt = active ? "" : String(row.finishedAt || "").trim();
  const taskProgress = normalizeTaskProgressPayload(row.taskProgress);
  const parentRunId = String(row.parentRunId || row.summary?.pipelineRunId || "").trim();
  const parentTaskType = String(row.parentTaskType || (parentRunId ? "pipeline" : "")).trim().toLowerCase();
  return {
    ...row,
    type: taskType,
    taskType,
    runId: String(row.runId || row.id || "").trim(),
    parentRunId,
    parentTaskType,
    startedAt,
    finishedAt,
    active,
    isLive: active,
    summary: row.summary && typeof row.summary === "object" && !Array.isArray(row.summary) ? row.summary : {},
    outputs: row.outputs && typeof row.outputs === "object" && !Array.isArray(row.outputs) ? row.outputs : {},
    taskProgress,
    elapsedMs: active && Number.isFinite(startedMs) ? Math.max(0, Number(nowMs || Date.now()) - startedMs) : Number(row.durationMs || 0),
    displayStatus: active ? "running" : String(row.status || "unknown").trim().toLowerCase()
  };
}

export function normalizeOpsRuns(runs, nowMs = Date.now()) {
  const rows = Array.isArray(runs) ? runs.filter(row => row && typeof row === "object") : [];
  const dedupedRows = [];
  const runIdMatches = new Map();
  const legacyMatches = new Map();
  rows.forEach(row => {
    const runId = String(row?.runId || "").trim();
    const type = String(row?.type || "").trim().toLowerCase();
    const startedAt = String(row?.startedAt || "").trim();
    const finishedAt = String(row?.finishedAt || "").trim();
    const status = String(row?.status || "").trim().toLowerCase();

    void finishedAt;
    void status;

    let existingIndex;
    if (runId && type) {
      const key = `${type}|${runId}`;
      existingIndex = runIdMatches.get(key);
      if (existingIndex === undefined) {
        runIdMatches.set(key, dedupedRows.length);
        dedupedRows.push(row);
        return;
      }
    } else if (type && startedAt) {
      const key = `${type}|${startedAt}`;
      existingIndex = legacyMatches.get(key);
      if (existingIndex === undefined) {
        legacyMatches.set(key, dedupedRows.length);
        dedupedRows.push(row);
        return;
      }
    } else {
      dedupedRows.push(row);
      return;
    }

    const existing = dedupedRows[existingIndex];
    const existingLive = isRunLive(existing);
    const nextLive = isRunLive(row);
    const existingHasRunId = Boolean(String(existing?.runId || "").trim());
    const nextHasRunId = Boolean(runId);
    if (!existingHasRunId && nextHasRunId) {
      dedupedRows[existingIndex] = row;
      return;
    }
    if (existingLive && !nextLive) {
      dedupedRows[existingIndex] = row;
      return;
    }
    if (existingLive === nextLive && parseRunStartedTimestampMs(row) >= parseRunStartedTimestampMs(existing)) {
      dedupedRows[existingIndex] = row;
    }
  });
  const liveSorted = [...dedupedRows].sort((a, b) => parseRunStartedTimestampMs(b) - parseRunStartedTimestampMs(a));
  const latestLiveByType = new Map();
  liveSorted.forEach(row => {
    if (!isRunLive(row)) return;
    const type = String(row?.type || "").trim().toLowerCase();
    if (!type || latestLiveByType.has(type)) return;
    latestLiveByType.set(type, toOpsRunRow(row, nowMs));
  });

  const currentRows = Array.from(latestLiveByType.values())
    .sort((a, b) => parseRunStartedTimestampMs(b) - parseRunStartedTimestampMs(a));

  const completedRows = [...dedupedRows]
    .filter(row => !isRunLive(row) && isTerminalHistoryRow(row))
    .sort((a, b) => parseCompletedRunTimestampMs(b) - parseCompletedRunTimestampMs(a))
    .map(row => toOpsRunRow(row, nowMs));

  const currentRowsWithChildren = attachPipelineChildren(currentRows, dedupedRows, nowMs);
  const completedRowsWithChildren = attachPipelineChildren(completedRows, dedupedRows, nowMs);
  const visibleCompletedRows = completedRowsWithChildren.slice(0, 2);
  const olderCompletedRows = completedRowsWithChildren.slice(2);
  const hasLiveRuns = currentRowsWithChildren.some(row => Boolean(row?.isLive));
  const liveTypes = currentRowsWithChildren
    .filter(row => Boolean(row?.isLive))
    .map(row => String(row?.type || "").toLowerCase())
    .filter(Boolean);

  return {
    currentRows: currentRowsWithChildren,
    visibleCompletedRows,
    olderCompletedRows,
    hasLiveRuns,
    liveTypes
  };
}

export function deriveAdminRunsModel(
  {
    taskState,
    historyRuns
  } = {},
  nowMs = Date.now()
) {
  const taskRows = expandPipelineActiveChildren(getTaskStateRows(taskState));
  const normalizedTaskRows = taskRows
    .map(row => normalizeCurrentTaskStateRow(row, nowMs))
    .filter(Boolean);
  const taskActiveRows = normalizedTaskRows.filter(row => row.isLive);
  const historyRows = Array.isArray(historyRuns) ? historyRuns : [];
  const completedModel = normalizeOpsRuns(historyRows, nowMs);
  const activeByKey = new Map();
  const activeTypes = new Set();
  const addActiveRow = row => {
    const key = rowTypeKey(row);
    if (!key || activeByKey.has(key) || activeTypes.has(row.type)) return;
    activeByKey.set(key, row);
    activeTypes.add(row.type);
  };
  taskActiveRows.forEach(addActiveRow);
  (Array.isArray(completedModel.currentRows) ? completedModel.currentRows : []).forEach(addActiveRow);
  const historyAllRows = [
    ...(Array.isArray(completedModel.currentRows) ? completedModel.currentRows : []),
    ...(Array.isArray(completedModel.visibleCompletedRows) ? completedModel.visibleCompletedRows : []),
    ...(Array.isArray(completedModel.olderCompletedRows) ? completedModel.olderCompletedRows : [])
  ];
  const lookupByKey = new Map();
  [...historyAllRows, ...normalizedTaskRows].forEach(row => {
    const key = rowTypeKey(row);
    if (key && !lookupByKey.has(key)) lookupByKey.set(key, row);
  });
  const promotedParentKeys = new Set();
  Array.from(activeByKey.values()).forEach(row => {
    const parentId = rowParentPipelineId(row);
    const parentKey = parentId ? `pipeline|${parentId}` : "";
    if (!parentKey || activeByKey.has(parentKey)) return;
    const parent = lookupByKey.get(parentKey);
    if (!parent) return;
    promotedParentKeys.add(parentKey);
    activeByKey.set(parentKey, {
      ...parent,
      active: false,
      isLive: false,
      isContextParent: true
    });
  });
  const sourceByKey = new Map(lookupByKey);
  activeByKey.forEach((row, key) => sourceByKey.set(key, row));
  const currentRowsWithChildren = attachPipelineChildren(
    sortCurrentRows(Array.from(activeByKey.values())),
    Array.from(sourceByKey.values()),
    nowMs
  );
  const liveRows = currentRowsWithChildren.filter(row => Boolean(row?.isLive));
  const visibleCompletedRows = (Array.isArray(completedModel.visibleCompletedRows) ? completedModel.visibleCompletedRows : [])
    .filter(row => !promotedParentKeys.has(rowTypeKey(row)));
  const olderCompletedRows = (Array.isArray(completedModel.olderCompletedRows) ? completedModel.olderCompletedRows : [])
    .filter(row => !promotedParentKeys.has(rowTypeKey(row)));

  return {
    currentRows: currentRowsWithChildren,
    visibleCompletedRows,
    olderCompletedRows,
    hasLiveRuns: liveRows.length > 0,
    liveTypes: Array.from(new Set(liveRows.map(row => row.type).filter(Boolean)))
  };
}

export function getOpsPollIntervalMs(hasLiveRuns, idleMs = 10000, liveMs = 2000) {
  return hasLiveRuns ? Number(liveMs) : Number(idleMs);
}
