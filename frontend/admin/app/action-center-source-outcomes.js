// Lazy Action Center support: source-outcome evaluators, the renderer, and the
// diagnostic/failed-source helpers live in this one deferred chunk so the admin
// shell keeps only the controller and its immediate checking placeholder.
export {
  renderActionCenterBody,
  renderCheckedAt,
  renderStatusChip
} from "../render/action-center.js";

const STALE_FETCH_HOURS = 12;
const HARD_FAILURE_WARN_PERCENT = 3;

function formatAge(hours) {
  if (!Number.isFinite(hours)) return "at an unknown time";
  if (hours < 1) return `${Math.round(hours * 60)}m ago`;
  if (hours < 24) return `${Math.round(hours)}h ago`;
  return `${Math.round(hours / 24)}d ago`;
}

function formatFailureTimestamp(ms) {
  return `${new Date(ms).toISOString().slice(0, 19).replace("T", " ")} UTC`;
}

function formatElapsedAge(ms, nowMs = Date.now()) {
  const elapsedMs = Math.max(0, nowMs - ms);
  if (elapsedMs < 60_000) return `${Math.floor(elapsedMs / 1000)}s ago`;
  return formatAge(elapsedMs / 3_600_000);
}

function isoMs(value) {
  const ts = Date.parse(String(value || ""));
  return Number.isFinite(ts) ? ts : 0;
}

function parseAge(value) {
  if (value === null || value === undefined) return Infinity;
  const text = String(value).trim();
  if (!text) return Infinity;
  const num = parseFloat(text);
  if (Number.isNaN(num)) return Infinity;
  if (/d/i.test(text)) return num * 24;
  if (/h/i.test(text)) return num;
  if (/m/i.test(text)) return num / 60;
  return num;
}

function formatCount(value) {
  const count = Number(value || 0);
  return Number.isFinite(count) ? count.toLocaleString("en-US") : "0";
}

function sourceCountLabel(count) {
  return `${formatCount(count)} source${count === 1 ? "" : "s"}`;
}

function browserFallbackFacts(outcome = {}) {
  const read = key => Math.max(0, Number(outcome?.[key] ?? 0) || 0);
  const recommended = read("browserFallbackRecommendedSources");
  const blocked = read("browserFallbackEnvironmentBlockedSources");
  const hasFailedField = Boolean(
    outcome && Object.prototype.hasOwnProperty.call(outcome, "browserFallbackFailedSources")
  );
  const failed = hasFailedField ? read("browserFallbackFailedSources") : blocked;
  const attempted = Math.max(read("browserFallbackAttemptedSources"), failed, blocked);
  const blockedFailed = Math.min(blocked, failed);
  return { recommended, attempted, failed, blocked, blockedFailed, otherFailed: failed - blockedFailed };
}

function browserFallbackOutcomeLines(outcome = {}) {
  const { recommended, attempted, failed, blocked, blockedFailed, otherFailed } =
    browserFallbackFacts(outcome);
  const lines = [];
  if (recommended > 0) {
    lines.push(`${sourceCountLabel(recommended)} ${recommended === 1 ? "needs" : "need"} browser fallback.`);
  }
  if (attempted > 0) lines.push(`${sourceCountLabel(attempted)} attempted fallback.`);
  if (failed > 0) lines.push(`${formatCount(failed)} of them failed.`);
  if (blocked > 0 && failed === 0) {
    lines.push(`${formatCount(blocked)} blocked by the browser environment.`);
  } else if (failed > 0) {
    if (blockedFailed > 0) {
      lines.push(`${formatCount(blockedFailed)} of those failures were blocked by the browser environment.`);
    }
    if (otherFailed > 0 && blocked > 0) {
      lines.push(`${formatCount(otherFailed)} failed for other reasons.`);
    }
  }
  return lines;
}

function browserFallbackDemandFacts(demand) {
  if (!demand || typeof demand !== "object" || Array.isArray(demand)) return null;
  const attempts = Number(demand.attempts || 0);
  if (!(attempts > 0)) return null;
  const refused = Number(demand.refused || 0);
  const pages = demand.pages == null ? Math.max(0, attempts - refused) : Number(demand.pages || 0);
  return {
    attempts,
    refused,
    pages,
    emptyEnvironment: Number(demand.servedEmptyEnvironment || 0),
    emptyPage: Number(demand.servedEmptyPage || 0)
  };
}

function browserFallbackDemandLines(demand) {
  const facts = browserFallbackDemandFacts(demand);
  if (!facts) return [];
  const { attempts, pages, refused, emptyEnvironment, emptyPage } = facts;
  return [
    `${formatCount(attempts)} browser fallback call${attempts === 1 ? "" : "s"}.`,
    `${formatCount(pages)} page attempt${pages === 1 ? "" : "s"}.`,
    `${formatCount(refused)} refused in cooldown.`,
    `${formatCount(emptyEnvironment)} returned an empty environment.`,
    `${formatCount(emptyPage)} returned an empty page.`
  ];
}

function browserFallbackDemandCopy(demand) {
  const facts = browserFallbackDemandFacts(demand);
  if (!facts) return "";
  const { attempts, refused, pages, emptyEnvironment, emptyPage } = facts;
  return (
    `${formatCount(attempts)} browser fallback call${attempts === 1 ? "" : "s"} ` +
    `(${formatCount(pages)} page attempt${pages === 1 ? "" : "s"}): ` +
    `${formatCount(refused)} refused in cooldown / ` +
    `${formatCount(emptyEnvironment)} empty-environment / ` +
    `${formatCount(emptyPage)} empty-page`
  );
}

function browserFallbackSourceCopy(outcome = {}) {
  const { recommended, attempted, failed, blocked, blockedFailed, otherFailed } =
    browserFallbackFacts(outcome);
  const failureCopy = failed > 0
    ? blocked > 0
      ? `${formatCount(failed)} of them failed (${formatCount(blockedFailed)} blocked by the browser environment, ${formatCount(otherFailed)} for other reasons)`
      : `${formatCount(failed)} of them failed`
    : blocked > 0
      ? `${formatCount(blocked)} blocked by the browser environment`
      : "";
  return [
    recommended > 0 && `${formatCount(recommended)} source${recommended === 1 ? " needs" : "s need"} browser fallback`,
    attempted > 0 && `${formatCount(attempted)} source${attempted === 1 ? "" : "s"} attempted fallback`,
    failureCopy
  ].filter(Boolean).join("; ");
}

function hardFailureThresholdMet(hardSources, totalSources, failedRatio, hasHardField) {
  if (!hasHardField) return failedRatio >= HARD_FAILURE_WARN_PERCENT / 100;
  if (hardSources <= 0) return false;
  if (totalSources <= 0) return true;
  return hardSources >= Math.ceil((totalSources * HARD_FAILURE_WARN_PERCENT) / 100);
}

function hasObjectFields(value) {
  return (
    Boolean(value && typeof value === "object" && !Array.isArray(value))
    && Object.keys(value).length > 0
  );
}

// The fetch-KPI summary is source-free while a fetch runs. Keep the last
// completed run's outcome detail on the active payload so the Source outcomes
// card does not collapse; a terminal payload replaces it as-is.
export function retainActiveFetchOutcome(previousHealth, nextHealth) {
  if (!nextHealth || typeof nextHealth !== "object" || Array.isArray(nextHealth)) return nextHealth;
  const activeFetch =
    nextHealth.activePipelineOrFetchRunning === true
    || nextHealth.fetchKpisStaleDuringActiveRun === true;
  if (!activeFetch) return nextHealth;
  const nextKpis = hasObjectFields(nextHealth.kpis) ? nextHealth.kpis : {};
  if (hasObjectFields(nextKpis.sourceOutcomeSummary)) return nextHealth;
  const previousKpis = hasObjectFields(previousHealth?.kpis) ? previousHealth.kpis : {};
  const retained = {};
  if (hasObjectFields(previousKpis.sourceOutcomeSummary)) {
    retained.sourceOutcomeSummary = previousKpis.sourceOutcomeSummary;
  }
  if (hasObjectFields(previousKpis.browserFallbackDemand)) {
    retained.browserFallbackDemand = previousKpis.browserFallbackDemand;
  }
  if (Object.keys(retained).length === 0) return nextHealth;
  return { ...nextHealth, kpis: { ...nextKpis, ...retained } };
}

export function evaluateFailedSources(healthData) {
  if (!healthData) return null;
  const kpis = healthData.kpis || {};
  const ageHours = parseAge(kpis.lastSuccessfulFetchAge);
  if (ageHours > STALE_FETCH_HOURS) return null;

  const outcome = kpis.sourceOutcomeSummary || {};
  const hasOutcomeSummary =
    typeof outcome === "object" && !Array.isArray(outcome) && Object.keys(outcome).length > 0;
  const activeFetch =
    healthData.activePipelineOrFetchRunning === true
    || healthData.fetchKpisStaleDuringActiveRun === true;
  if (activeFetch && !hasOutcomeSummary) return null;

  const failedRatio = Number(kpis.failedSourceRatioLatest || 0);
  const hasHardField = Number.isFinite(Number(outcome.hardFailedSources))
    || Number.isFinite(Number(outcome.failedSources));
  const hardSources = Number.isFinite(Number(outcome.hardFailedSources))
    ? Number(outcome.hardFailedSources)
    : Number(outcome.failedSources || 0);
  const zeroJobsKept = Number.isFinite(Number(outcome.zeroJobsKeptSources))
    ? Number(outcome.zeroJobsKeptSources)
    : 0;
  const skippedOrExcluded = Number.isFinite(Number(outcome.skippedOrExcludedSources))
    ? Number(outcome.skippedOrExcludedSources)
    : Number(outcome.excludedSources || 0);
  const retryableHardSources = Number.isFinite(Number(outcome.retryableHardFailedSources))
    ? Number(outcome.retryableHardFailedSources)
    : hardSources;
  const zeroReviewFallback = Math.max(
    0,
    Number(outcome.zeroKeptNeedsReviewSources || 0) - hardSources
  );
  const zeroReview = Number.isFinite(Number(outcome.zeroKeptNeedsReviewNonFailedSources))
    ? Number(outcome.zeroKeptNeedsReviewNonFailedSources)
    : zeroReviewFallback;
  const totalSourcesValue = Number(outcome.totalSources);
  const totalSources = Number.isFinite(totalSourcesValue) && totalSourcesValue > 0
    ? totalSourcesValue
    : 0;
  const hardWarning = hardFailureThresholdMet(hardSources, totalSources, failedRatio, hasHardField);
  if (!hardWarning) return null;

  const summaryLines = [];
  const detailLines = [];
  if (hardSources > 0) {
    const percent = totalSources > 0
      ? ` (${((hardSources / totalSources) * 100).toFixed(1)}%)`
      : "";
    summaryLines.push(
      totalSources > 0
        ? `${formatCount(hardSources)} of ${formatCount(totalSources)} sources had ` +
          `${hardSources === 1 ? "a hard error" : "hard errors"}${percent}.`
        : `${sourceCountLabel(hardSources)} had ${hardSources === 1 ? "a hard error" : "hard errors"}.`
    );
  }
  if (zeroJobsKept > 0) summaryLines.push(`${sourceCountLabel(zeroJobsKept)} kept zero jobs.`);
  if (skippedOrExcluded > 0) {
    summaryLines.push(
      `${sourceCountLabel(skippedOrExcluded)} ${skippedOrExcluded === 1 ? "was" : "were"} skipped or excluded.`
    );
  }
  if (zeroReview > 0) {
    const prefix = hardSources > 0 ? "other " : "";
    detailLines.push(
      `${formatCount(zeroReview)} ${prefix}zero-kept source${zeroReview === 1 ? "" : "s"} ` +
        `${zeroReview === 1 ? "needs" : "need"} review.`
    );
  }
  detailLines.push(...browserFallbackOutcomeLines(outcome));
  detailLines.push(...browserFallbackDemandLines(kpis.browserFallbackDemand));
  if (summaryLines.length === 0) {
    summaryLines.push(`${HARD_FAILURE_WARN_PERCENT}% or more of sources had fetch errors.`);
  }
  const demand = browserFallbackDemandFacts(kpis.browserFallbackDemand);
  return {
    id: "failed_sources",
    severity: "warning",
    summary: ["The last fetch had these source results:", ...summaryLines].join("\n"),
    details: detailLines,
    failedSourceCount: hardSources,
    sourceListKey: [
      hardSources,
      totalSources,
      zeroJobsKept,
      skippedOrExcluded,
      zeroReview,
      retryableHardSources,
      demand?.attempts || 0,
      demand?.pages || 0
    ].join("|"),
    actions: retryableHardSources > 0
      ? ["review", "retry_failed", "dismiss"]
      : ["review", "dismiss"]
  };
}

const DIAGNOSTIC_PLAIN_COPY = {
  jobs_feed_availability_reconcile_failed:
    "A job availability update could not find its saved row. The jobs feed was not changed."
};
const DIAGNOSTIC_DETAIL_LABELS = { availabilityId: "Availability ID", availabilityCount: "Rows in batch" };

function plainDiagnosticMessage(diagnostic) {
  const code = String(diagnostic?.code || "").trim();
  if (DIAGNOSTIC_PLAIN_COPY[code]) return DIAGNOSTIC_PLAIN_COPY[code];
  const message = String(diagnostic?.message || "").trim().replace(/\s+/g, " ").slice(0, 200);
  return message ? `Storage check failed: ${message}` : "A storage check failed.";
}

function diagnosticSurfaceLabel(surface) {
  const raw = String(surface || "").trim();
  if (!raw) return "";
  return raw === "jobsFeed" ? "Jobs feed (jobsFeed)" : raw;
}

function diagnosticDetailRows(details) {
  if (!details || typeof details !== "object" || Array.isArray(details)) return [];
  return Object.entries(details)
    .filter(([, value]) => value !== null && value !== undefined && String(value).trim() !== "")
    .map(([key, value]) => ({
      label: DIAGNOSTIC_DETAIL_LABELS[key]
        || key.replace(/([a-z])([A-Z])/g, "$1 $2").replace(/^./, ch => ch.toUpperCase()),
      value: (typeof value === "object" ? JSON.stringify(value) : String(value)).slice(0, 400)
    }));
}

export function buildStorageDiagnosticFailure(failedDiagnostics, diagFailures, totalChecks) {
  const failed = Array.isArray(failedDiagnostics) ? failedDiagnostics : [];
  return {
    summary: `${plainDiagnosticMessage(failed[0])}\n${diagFailures} of ${totalChecks} storage check${totalChecks === 1 ? "" : "s"} failed.`,
    errorDetails: {
      totalDiagnostics: totalChecks,
      failedDiagnostics: failed.map(diagnostic => ({
        plainMessage: plainDiagnosticMessage(diagnostic),
        message: String(diagnostic.message || "").trim(),
        code: String(diagnostic.code || "").trim(),
        surfaceLabel: diagnosticSurfaceLabel(diagnostic.surface),
        details: diagnosticDetailRows(diagnostic.details)
      }))
    }
  };
}

function failedSourceRowsFromReport(report) {
  return (Array.isArray(report?.sources) ? report.sources : [])
    .filter(isHardFailedSourceRow)
    .map(row => ({
      name: String(row?.name || row?.studio || "Unknown source").trim() || "Unknown source",
      adapter: String(row?.adapter || "").trim(),
      error: sourceFailureErrorText(row)
    }));
}

export async function loadFailedSourceList({ sourceList, key, token, getBridge }) {
  try {
    const report = await getBridge("/ops/fetch-report", { timeoutMs: 30000, affectsReachability: false });
    if (token !== sourceList.token || key !== sourceList.key) return;
    sourceList.rows = failedSourceRowsFromReport(report);
    sourceList.runId = String(report?.runId || "");
    sourceList.status = "ready";
  } catch (err) {
    if (token !== sourceList.token || key !== sourceList.key) return;
    sourceList.status = "error";
    sourceList.error = String(err?.message || err || "unknown error");
  } finally {
    if (token === sourceList.token) sourceList.promise = null;
  }
}

export function isHardFailedSourceRow(row) {
  if (!row || typeof row !== "object" || Array.isArray(row)) return false;
  const status = String(row.status || "").trim().toLowerCase();
  const detailStatus = String(row.detailStatus || "").trim().toLowerCase();
  if (status === "excluded" || detailStatus === "excluded") return false;
  return status === "error" || status === "failed" || detailStatus === "error";
}

function detailErrorText(details) {
  const list = Array.isArray(details) ? details : [];
  for (const detail of list) {
    let entry = detail;
    if (typeof detail === "string") {
      const trimmed = detail.trim();
      if (!trimmed.startsWith("{")) continue;
      try {
        entry = JSON.parse(trimmed);
      } catch {
        continue;
      }
    }
    if (!entry || typeof entry !== "object" || Array.isArray(entry)) continue;
    const text = String(entry.error || entry.message || "").trim();
    if (text) return text;
  }
  return "";
}

export function sourceFailureErrorText(row) {
  if (!row || typeof row !== "object") return "";
  const raw = String(row.error || "").trim() || detailErrorText(row.details);
  const firstLine = raw.split(/\r?\n/).map(line => line.trim()).find(Boolean) || "";
  return firstLine.length > 240 ? `${firstLine.slice(0, 237)}...` : firstLine;
}

const BROWSER_STAGE_LABELS = Object.freeze({ context: "context creation" });

export function evaluateBrowserFallbackHealth(healthData) {
  if (!healthData) return null;
  const kpis = healthData.kpis || {};
  const rawHealth = kpis.browserFallbackHealth;
  const health = rawHealth && typeof rawHealth === "object" && !Array.isArray(rawHealth)
    ? rawHealth
    : {};
  const failed = rawHealth === false || health.ok === false;
  const rawBlocked = kpis.browserFallbackEnvironmentBlockedSources
    ?? kpis.sourceOutcomeSummary?.browserFallbackEnvironmentBlockedSources;
  const blocked = Math.max(0, Number(rawBlocked) || 0);
  const environmentBlocked = kpis.browserFallbackEnvironmentBlocked === true
    || (Number.isFinite(blocked) && blocked > 0);
  if (!failed && !environmentBlocked) return null;

  const stage = String(health.stage || "").trim() || (environmentBlocked ? "preflight" : "unknown");
  const errorType = String(health.errorType || "").trim();
  const error = [health.error, health.lastLaunchError, health.lastNavigationError]
    .map(value => String(value || "").trim().replace(/\s+/g, " "))
    .find(Boolean) || "";
  const clipped = error.length > 240 ? `${error.slice(0, 237)}...` : error;
  const failureMs = isoMs(health.lastFailureAt);
  const failureCopy = failureMs
    ? `; last failure ${formatFailureTimestamp(failureMs)} (${formatElapsedAge(failureMs)})`
    : "";
  const outcome = kpis.sourceOutcomeSummary || {};
  const sourceCopy = browserFallbackSourceCopy({
    ...outcome,
    browserFallbackEnvironmentBlockedSources: Math.max(
      blocked,
      Math.max(0, Number(outcome.browserFallbackEnvironmentBlockedSources || 0) || 0)
    )
  });
  const demandCopy = browserFallbackDemandCopy(kpis.browserFallbackDemand);
  const stageLabel = BROWSER_STAGE_LABELS[stage] || stage;
  const headline = environmentBlocked
    ? `Browser environment blocked at ${stageLabel}`
    : `Probe failed at ${stageLabel}`;
  return {
    id: "browser_fallback_health",
    severity: "warning",
    summary: `${headline}${errorType ? ` (${errorType})` : ""}${clipped ? `: ${clipped}` : ""}${sourceCopy ? `; ${sourceCopy}` : ""}${failureCopy}${demandCopy ? `; ${demandCopy}` : ""}`,
    actions: ["review", "copy_diagnostics", "dismiss"]
  };
}
