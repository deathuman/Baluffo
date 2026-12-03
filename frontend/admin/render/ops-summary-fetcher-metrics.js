/**
 * Admin Ops summary rendering — the compact Fetcher Diagnostics model.
 *
 * The panel answers three questions: what the latest run did, what failed, and
 * what was slow. Raw evidence keeps everything else reachable without a section
 * per data source. Task status, source policy, dedup, performance and artifact
 * lifecycles already have their own surfaces, so they are not repeated here.
 *
 * @module ops-summary-fetcher-metrics
 */

import {
  hasKeptMeasures,
  isActiveRunRow,
  resolveFinalOutputCount,
  resolveRawKeptCount,
  resolveSeededCanonicalCount
} from "../../shared/task-progress.js";
import {
  FETCHER_FAILURE_BUCKET_LABELS,
  formatDateTime,
  formatDuration,
  sanitizeSlowSourceName
} from "./ops-shared.js";

const DEADLINE_KIND_LABELS = {
  request_cap: "request cap",
  source_budget: "source budget",
  batch_deadline: "page-batch deadline"
};

const MAX_ROWS = 20;
const MAX_SOURCE_ROWS = 8;
const MAX_SLOWEST_ROWS = 10;
const MAX_BUCKET_EXAMPLES = 5;

function asObject(value) {
  return value && typeof value === "object" && !Array.isArray(value) ? value : {};
}

function toNumber(value) {
  const parsed = Number(value);
  return Number.isFinite(parsed) ? parsed : 0;
}

function textValue(value) {
  return String(value ?? "").trim();
}

function countText(value) {
  return toNumber(value).toLocaleString();
}

function percentText(rate) {
  return `${(Math.max(0, toNumber(rate)) * 100).toFixed(1)}%`;
}

function formatDeadlineKind(kind) {
  const value = textValue(kind);
  return DEADLINE_KIND_LABELS[value] || value.replaceAll("_", " ") || "unknown";
}

/**
 * Render the run-level browser health probe as one diagnosable line.
 *
 * The probe runs only after an environment-level browser failure, so an empty
 * object means no probe happened and renders nothing. A failed probe keeps the
 * raw Playwright launch/navigation error: the breaker's normalized token says
 * fallback is unavailable, but only the raw text says whether the browser
 * binary, its dependencies, or one page failed.
 */
function formatBrowserFallbackHealth(value) {
  const health = asObject(value);
  if (!Object.keys(health).length) return "";
  const stage = textValue(health.stage) || "unknown";
  const errorType = textValue(health.errorType);
  const parts = [
    health.ok === true ? "ready" : `failed at ${stage}${errorType ? ` (${errorType})` : ""}`,
    formatDuration(toNumber(health.durationMs))
  ];
  const failureAt = textValue(health.lastFailureAt);
  if (failureAt) parts.push(`last failure ${formatDateTime(failureAt)}`);
  const error = textValue(health.error);
  const launchError = textValue(health.lastLaunchError);
  const navigationError = textValue(health.lastNavigationError);
  if (error) parts.push(error);
  if (launchError && launchError !== error) parts.push(`last launch: ${launchError}`);
  if (navigationError && navigationError !== error) {
    parts.push(`last navigation: ${navigationError}`);
  }
  return parts.join(", ");
}

function compactSourceRows(rows, limit) {
  return (Array.isArray(rows) ? rows : [])
    .slice(0, limit)
    .map(row => ({
      name: textValue(row?.name || row?.sourceName || row?.id) || "unknown",
      status: textValue(row?.status || row?.classification || row?.failureBucket) || "unknown",
      kept: toNumber(row?.keptCount),
      reason: textValue(row?.reason || row?.error || row?.zeroKeptClassification || row?.failureBucket)
    }));
}

function compactFailureBuckets(buckets) {
  return (Array.isArray(buckets) ? buckets : [])
    .slice(0, MAX_ROWS)
    .map(bucket => ({
      key: textValue(bucket?.key) || "unknown",
      count: toNumber(bucket?.count),
      examples: (Array.isArray(bucket?.examples) ? bucket.examples : [])
        .slice(0, MAX_BUCKET_EXAMPLES)
        .map(value => textValue(value))
    }));
}

function compactDeadlineRows(rows) {
  return (Array.isArray(rows) ? rows : [])
    .slice(0, MAX_ROWS)
    .map(row => ({
      name: textValue(row?.name) || "unknown",
      kind: textValue(row?.kind),
      error: textValue(row?.error)
    }));
}

/**
 * One row per failure an operator can act on: a source that needs attention, a
 * static source cut by a hard deadline, or a grouped failure bucket.
 */
function buildFailureRows({ latest, buckets, deadlineRows }) {
  const rows = [];
  compactSourceRows(latest?.sourceHealth?.sourcesNeedingAttention, MAX_SOURCE_ROWS)
    .forEach(row => {
      rows.push({
        source: row.name,
        failure: row.status,
        detail: [row.reason, row.kept ? `raw kept ${countText(row.kept)}` : ""].filter(Boolean).join(" · ")
      });
    });
  deadlineRows.slice(0, MAX_SOURCE_ROWS).forEach(row => {
    rows.push({
      source: row.name,
      failure: `deadline: ${formatDeadlineKind(row.kind)}`,
      detail: row.error || "cut before the source finished"
    });
  });
  buckets.forEach(bucket => {
    const examples = bucket.examples.length ? ` (${bucket.examples.join(" | ")})` : "";
    rows.push({
      source: "Grouped detail",
      failure: FETCHER_FAILURE_BUCKET_LABELS[bucket.key] || bucket.key,
      detail: `${countText(bucket.count)} source${bucket.count === 1 ? "" : "s"}${examples}`
    });
  });
  return rows.slice(0, MAX_ROWS);
}

function buildSlowestRows(latest) {
  return (Array.isArray(latest?.slowestSources) ? latest.slowestSources : [])
    .slice(0, MAX_SLOWEST_ROWS)
    .map(row => ({
      name: sanitizeSlowSourceName(row?.name) || "unknown",
      duration: formatDuration(toNumber(row?.durationMs)),
      kept: countText(row?.keptCount)
    }));
}

function buildSummaryItems({ latest, history }) {
  const finishedAt = textValue(latest?.finishedAt || latest?.startedAt);
  const runId = textValue(latest?.runId).slice(0, 40);
  // A raw-basis or still-running run has no deduplicated final yet; the raw
  // total is already in the note below, so the KPI must not present it as final.
  const finalOutput = resolveFinalOutputCount(latest, { active: isActiveRunRow(latest) });
  const basis = String(latest?.outputBasis || "").trim().toLowerCase();
  const measured = hasKeptMeasures(latest);
  const seeded = measured ? resolveSeededCanonicalCount(latest) : 0;
  const rawKept = measured ? resolveRawKeptCount(latest) : null;
  const finalOutputNote = rawKept !== null
    ? `${countText(rawKept)} raw kept from sources${seeded > 0
      ? ` + ${countText(seeded)} seeded`
      : ""} before dedup`
    : basis === "raw_kept"
      ? "raw pre-dedup total; no deduplicated final yet"
      : "deduplicated jobs / rows read";
  return [
    {
      label: "Latest run",
      value: finishedAt ? formatDateTime(finishedAt) : "No run yet",
      note: runId
    },
    {
      label: "Runtime",
      value: formatDuration(toNumber(latest?.durationMs)),
      note: `p95 source ${formatDuration(toNumber(latest?.p95SourceDurationMs))}`
    },
    {
      label: "Final output",
      value: `${finalOutput === null ? "—" : countText(finalOutput)} of ${countText(latest?.inputCount)}`,
      note: finalOutputNote
    },
    {
      label: "Failed sources",
      value: `${countText(latest?.failedSources)} / ${countText(latest?.sourceCount)}`,
      note: percentText(latest?.sourceFailureRate)
    },
    {
      label: "Duplicate rate",
      value: percentText(latest?.duplicateRate)
    },
    {
      label: "Window",
      value: `${countText(history?.windowRuns)} runs`,
      note: `median ${formatDuration(toNumber(history?.medianDurationMs))}`
    }
  ];
}

/**
 * The evidence object is what the single copy action carries: the scalars the
 * summary shows plus the bounded lists behind the two tables. Raw rows the panel
 * never renders are left out so a copy stays small and safe to paste.
 */
function buildEvidence({ latest, history, summary, failureRows, slowestRows, buckets, deadlineRows }) {
  return {
    generatedAt: new Date().toISOString(),
    latestRun: {
      runId: textValue(latest?.runId),
      startedAt: textValue(latest?.startedAt),
      finishedAt: textValue(latest?.finishedAt),
      durationMs: toNumber(latest?.durationMs),
      inputCount: toNumber(latest?.inputCount),
      outputCount: toNumber(latest?.outputCount),
      rawKeptCount: toNumber(latest?.rawKeptCount),
      sourceKeptCount: toNumber(latest?.sourceKeptCount),
      seededCanonicalCount: toNumber(latest?.seededCanonicalCount),
      finalOutputCount: toNumber(latest?.finalOutputCount),
      outputBasis: textValue(latest?.outputBasis),
      dedupMerged: toNumber(latest?.dedupMerged),
      sourceCount: toNumber(latest?.sourceCount),
      failedSources: toNumber(latest?.failedSources),
      sourceFailureRate: toNumber(latest?.sourceFailureRate),
      duplicateRate: toNumber(latest?.duplicateRate),
      outputYieldRate: toNumber(latest?.outputYieldRate),
      medianSourceDurationMs: toNumber(latest?.medianSourceDurationMs),
      p95SourceDurationMs: toNumber(latest?.p95SourceDurationMs),
      browserFallbackHealth: asObject(latest?.browserFallbackHealth)
    },
    history: {
      windowRuns: toNumber(history?.windowRuns),
      medianDurationMs: toNumber(history?.medianDurationMs),
      averageDurationMs: toNumber(history?.averageDurationMs)
    },
    failures: {
      topLevelFailedSources: toNumber(summary?.topLevelFailedSources),
      detailFailureCount: toNumber(summary?.detailFailureCount),
      rows: failureRows,
      buckets,
      deadlineRows
    },
    slowestSources: slowestRows,
    sourceHealth: {
      sourcesNeedingAttention: compactSourceRows(latest?.sourceHealth?.sourcesNeedingAttention, MAX_SOURCE_ROWS),
      zeroKeptNeedsReview: compactSourceRows(latest?.sourceHealth?.zeroKeptNeedsReview, MAX_SOURCE_ROWS),
      browserFallbackRecommended: compactSourceRows(latest?.sourceHealth?.browserFallbackRecommended, MAX_SOURCE_ROWS)
    }
  };
}

/**
 * @param {{ latest?: Object, history?: Object, summary?: Object }} input
 * @returns {{ summaryItems: Array, browserFallbackHealth: string, failuresMeta: Object, failureRows: Array, slowestRows: Array, evidence: Object }}
 */
function buildOpsFetcherDiagnosticsModel({ latest, history, summary } = {}) {
  const latestRun = asObject(latest);
  const historySummary = asObject(history);
  const failureSummary = asObject(summary);
  const buckets = compactFailureBuckets(failureSummary.buckets);
  const deadlineRows = compactDeadlineRows(failureSummary.deadlineRows);
  const failureRows = buildFailureRows({ latest: latestRun, buckets, deadlineRows });
  const slowestRows = buildSlowestRows(latestRun);
  return {
    summaryItems: buildSummaryItems({ latest: latestRun, history: historySummary }),
    browserFallbackHealth: formatBrowserFallbackHealth(latestRun.browserFallbackHealth),
    failuresMeta: {
      topLevel: toNumber(failureSummary.topLevelFailedSources),
      detail: toNumber(failureSummary.detailFailureCount),
      // The table shows at most MAX_SOURCE_ROWS cuts, so count the payload, not the rows.
      deadlines: (Array.isArray(failureSummary.deadlineRows) ? failureSummary.deadlineRows : []).length
    },
    failureRows,
    slowestRows,
    evidence: buildEvidence({
      latest: latestRun,
      history: historySummary,
      summary: failureSummary,
      failureRows,
      slowestRows,
      buckets,
      deadlineRows
    })
  };
}

export { buildOpsFetcherDiagnosticsModel };
