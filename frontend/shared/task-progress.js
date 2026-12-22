export function normalizeTaskProgressPayload(progress) {
  if (!progress || typeof progress !== "object" || Array.isArray(progress)) return null;
  const topLevelCounts = {};
  [
    "currentStep",
    "totalSteps",
    "baselineOutputCount",
    "finalOutputCount",
    "jobsPageLoadedCount"
  ].forEach(key => {
    if (Object.prototype.hasOwnProperty.call(progress, key)) {
      topLevelCounts[key] = progress[key];
    }
  });
  const mode = String(progress.mode || "").trim().toLowerCase() === "determinate"
    ? "determinate"
    : "indeterminate";
  const nestedCounts = progress.counts && typeof progress.counts === "object" && !Array.isArray(progress.counts)
    ? progress.counts
    : {};
  const counts = {
    ...topLevelCounts,
    ...nestedCounts
  };
  const ratioValue = Number(progress.ratio);
  return {
    active: Boolean(progress.active),
    phaseKey: String(progress.phaseKey || "").trim(),
    phaseLabel: String(progress.phaseLabel || progress.label || "").trim(),
    mode,
    ratio: Number.isFinite(ratioValue) ? Math.max(0, Math.min(1, ratioValue)) : 0,
    counts,
    targetLabel: String(progress.targetLabel || "").trim(),
    targetUrl: String(progress.targetUrl || "").trim(),
    updatedAt: String(progress.updatedAt || "").trim()
  };
}

function compactCount(value) {
  return Number(value || 0).toLocaleString("en-US");
}

const GAMEDEVMAP_ACTIVE_AUDIT_FETCH_PHASE_LABELS = {
  homepage_fetch: "homepage fetch",
  recovery_wave1_fetch: "recovery wave 1 fetch",
  recovery_wave2_fetch: "recovery wave 2 fetch"
};

const FETCH_PREP_PHASE_KEYS = new Set([
  "loading_state",
  "seeding_existing_output",
  "selecting_sources",
  "applying_exclusions",
  "initializing_runtime"
]);

function formatElapsedSeconds(ms) {
  const value = Math.max(0, Number(ms || 0));
  if (!Number.isFinite(value) || value <= 0) return "";
  return `${compactCount(Math.max(1, Math.round(value / 1000)))}s`;
}

function formatDurationShort(ms) {
  const value = Math.max(0, Number(ms || 0));
  if (!Number.isFinite(value) || value <= 0) return "";
  if (value < 90_000) return `${compactCount(Math.max(1, Math.round(value / 1000)))}s`;
  if (value < 3_600_000) return `${compactCount(Math.max(1, Math.round(value / 60_000)))}m`;
  return `${compactCount(Math.max(1, Math.round(value / 3_600_000)))}h`;
}

function formatRatePerMinute(value) {
  const rate = Number(value || 0);
  if (!Number.isFinite(rate) || rate <= 0) return "";
  return Number.isInteger(rate)
    ? compactCount(rate)
    : rate.toLocaleString("en-US", { maximumFractionDigits: 1 });
}

function formatFetchAggregateProgress(counts) {
  const total = Math.max(0, Number(counts?.activeAggregateTotal || 0));
  const completed = Math.max(0, Number(counts?.activeAggregateCompleted || 0));
  if (!Number.isFinite(total) || total <= 0 || completed >= total) return "";
  const running = Math.max(0, Number(counts?.activeAggregateRunning || 0));
  const queued = Math.max(0, Number(counts?.activeAggregateQueued || 0));
  const errors = Math.max(0, Number(counts?.activeAggregateError || 0));
  const target = String(counts?.activeAggregateTargetLabel || "").trim();
  const parts = [
    `fallback ${compactCount(completed)}/${compactCount(total)}`,
    running > 0 ? `fallback running ${compactCount(running)}` : "",
    queued > 0 ? `fallback queued ${compactCount(queued)}` : "",
    errors > 0 ? `fallback errors ${compactCount(errors)}` : "",
    target ? `target ${target}` : ""
  ];
  return parts.filter(Boolean).join(" | ");
}

export function formatDiscoverySubtaskProgress(counts) {
  const subtaskKey = String(counts?.subtaskKey || "").trim();
  if (subtaskKey !== "gamedevmap_active_audit") return "";
  const subtaskLabel = String(counts?.subtaskLabel || "").trim();
  const auditPhaseKey = String(counts?.activeAuditPhase || "").trim();
  const auditPhase = auditPhaseKey.replace(/_/g, " ");
  const auditCompleted = Math.max(0, Number(counts?.activeAuditCompletedUrls || 0));
  const auditTotal = Math.max(0, Number(counts?.activeAuditTotalUrls || 0));
  const auditBatch = Math.max(0, Number(counts?.activeAuditBatch || 0));
  const auditPhaseCompleted = Math.max(0, Number(counts?.activeAuditPhaseCompleted || 0));
  const auditPhaseTotal = Math.max(0, Number(counts?.activeAuditPhaseTotal || 0));
  const auditFetchPhaseLabel = GAMEDEVMAP_ACTIVE_AUDIT_FETCH_PHASE_LABELS[auditPhaseKey] || "";
  if (auditFetchPhaseLabel) {
    return [
      "GameDevMap active dry run",
      `${auditFetchPhaseLabel}${auditPhaseTotal > 0 ? ` ${compactCount(auditPhaseCompleted)}/${compactCount(auditPhaseTotal)} pages` : ""}`
    ].filter(Boolean).join(" | ");
  }
  return [
    subtaskLabel || "GameDevMap active audit",
    auditBatch > 0 ? `batch ${compactCount(auditBatch)}` : "",
    auditTotal > 0 ? `${compactCount(auditCompleted)}/${compactCount(auditTotal)} URLs` : "",
    auditPhase ? `${auditPhase}${auditPhaseTotal > 0 ? ` ${compactCount(auditPhaseCompleted)}/${compactCount(auditPhaseTotal)}` : ""}` : ""
  ].filter(Boolean).join(" | ");
}

export function formatScrapyStaticSourcesTailBadge(workItems) {
  if (!Array.isArray(workItems) || workItems.length === 0) return "";
  const activeQueueItem = workItems.find(item => {
    const itemId = String(item?.id || item?.name || "").trim();
    const status = String(item?.status || "").trim().toLowerCase();
    return itemId === "scrapy_static_sources" && status === "running";
  });
  if (!activeQueueItem) return "";
  const progress = normalizeTaskProgressPayload(activeQueueItem?.progress);
  const counts = progress?.counts && typeof progress.counts === "object" ? progress.counts : {};
  const completedSources = Number(counts.completedSources);
  const totalSources = Number(counts.totalSources);
  if (!Number.isFinite(completedSources) || completedSources < 0) return "";
  if (!Number.isFinite(totalSources) || totalSources <= 0) return "";
  return `Browser fallback ${compactCount(completedSources)}/${compactCount(totalSources)}`;
}

function countPayload(source) {
  return source && typeof source === "object" && !Array.isArray(source) ? source : {};
}

function firstCount(source, keys) {
  const value = countPayload(source);
  for (const key of keys) {
    if (!Object.prototype.hasOwnProperty.call(value, key)) continue;
    const count = Number(value[key]);
    if (Number.isFinite(count) && count >= 0) return count;
  }
  return null;
}

const FINAL_OUTPUT_KEYS = ["finalOutputCount", "finalOutput", "uniqueOutputCount"];
const KEPT_MEASURE_KEYS = ["rawKeptCount", "sourceKeptCount", "canonicalKept", "seededCanonicalCount"];
const POSITIVE_COUNT_KEYS = [
  "outputCount",
  ...FINAL_OUTPUT_KEYS,
  ...KEPT_MEASURE_KEYS,
  "failedSources",
  "sourceCount",
];

export function hasKeptMeasures(payload) {
  const value = countPayload(payload);
  return KEPT_MEASURE_KEYS.some(key => Object.prototype.hasOwnProperty.call(value, key));
}

// The final and kept aliases name numbers the resolved labels already own, so
// every surface that renders counts skips them by this one predicate. The legacy
// `outputCount` is the deduped alias beside the explicit final names.
const FETCH_COUNT_ALIAS_KEYS = ["outputCount", ...FINAL_OUTPUT_KEYS, ...KEPT_MEASURE_KEYS];

export function isFetchCountAlias(key) {
  return FETCH_COUNT_ALIAS_KEYS.includes(key);
}

const ACTIVE_RUN_STATUSES = new Set(["running", "finishing", "stalled", "aborting"]);

export function isActiveRunStatus(status) {
  return ACTIVE_RUN_STATUSES.has(String(status || "").trim().toLowerCase());
}

// A running row's counts are provisional: no surface may print a final from one.
export function isActiveRunRow(row) {
  const value = countPayload(row);
  if (String(value.finishedAt || "").trim()) return false;
  const progress = countPayload(value.taskProgress);
  if (value.active || value.isLive || progress.active) return true;
  return isActiveRunStatus(value.status || value.displayStatus || value.lifecycleStatus);
}

// Summary and live counts can arrive from different artifacts, and an active
// payload defaults the fields it does not know to zero. Merge them with counts
// winning, except that a defaulted zero must not hide a positive final or
// output count the other artifact already published.
function mergeFetchCounts(summary, counts) {
  const summaryCounts = countPayload(summary);
  const liveCounts = countPayload(counts);
  const merged = { ...summaryCounts, ...liveCounts };
  for (const key of POSITIVE_COUNT_KEYS) {
    const summaryCount = Number(summaryCounts[key]);
    const liveCount = Number(liveCounts[key]);
    if (summaryCount > 0 && !(liveCount > 0)) merged[key] = summaryCount;
  }
  return merged;
}

export function resolveFinalOutputCount(payload, { basis = "", active = false } = {}) {
  const value = countPayload(payload);
  if (active) return null;
  const resolvedBasis = String(basis || value.outputBasis || "").trim().toLowerCase();
  for (const key of FINAL_OUTPUT_KEYS) {
    const count = firstCount(value, [key]);
    if (count !== null && count > 0) return count;
  }
  if (resolvedBasis === "raw_kept") return null;
  // Match the Python resolver: a defaulted zero alias is not an answer when a
  // positive output count exists, but it is the answer when nothing else is.
  return firstCount(value, ["outputCount"]) || firstCount(value, FINAL_OUTPUT_KEYS);
}

// Python parity: the explicit source-kept count wins by presence, otherwise the
// canonical pool is reduced by its seeded rows. An explicit zero is a real
// answer, so it must not fall through to the canonical pool.
export function resolveRawKeptCount(payload) {
  const value = countPayload(payload);
  const explicit = firstCount(value, ["rawKeptCount", "sourceKeptCount"]);
  if (explicit !== null) return explicit;
  const canonical = firstCount(value, ["canonicalKept"]);
  if (canonical === null) return 0;
  const seeded = firstCount(value, ["seededCanonicalCount"]);
  return Math.max(0, canonical - (seeded ?? 0));
}

export function resolveSeededCanonicalCount(payload) {
  const value = countPayload(payload);
  const explicit = firstCount(value, ["seededCanonicalCount"]);
  if (explicit !== null) return explicit;
  const canonical = firstCount(value, ["canonicalKept"]);
  if (canonical === null) return 0;
  return Math.max(0, canonical - resolveRawKeptCount(value));
}

function formatRawKeptLabel(rawKept, seeded = 0) {
  if (rawKept === null || rawKept === undefined) return "";
  const sourceCount = Number(rawKept);
  const seededCount = Number(seeded || 0);
  if (!Number.isFinite(sourceCount)) return "";
  return seededCount > 0
    ? `raw kept ${compactCount(sourceCount)} from sources + ${compactCount(seededCount)} seeded (pre-dedup)`
    : `raw kept ${compactCount(sourceCount)} (pre-dedup)`;
}

// One completed-fetch row label, shared by the Admin history rows and the task
// run primary label. The terminal summary owns a completed run's answer; live
// counts only fill what it does not carry, so a defaulted zero cannot erase the
// seeded share and a kept split is never replaced by a stray live final. An
// active run publishes only provisional counts, so it never claims a final.
export function formatCompletedFetchProgressLabel(
  summary,
  counts = {},
  { finalSuffix = "", active = false } = {}
) {
  const measures = mergeFetchCounts(summary, counts);
  const finalOutput = resolveFinalOutputCount(summary, { active })
    ?? (hasKeptMeasures(summary) || active ? null : resolveFinalOutputCount(measures));
  if (finalOutput !== null) {
    return `final output ${compactCount(finalOutput)}${finalSuffix}`;
  }
  if (hasKeptMeasures(measures)) {
    return formatRawKeptLabel(
      resolveRawKeptCount(measures),
      resolveSeededCanonicalCount(measures)
    );
  }
  const basis = String(summary?.outputBasis || measures?.outputBasis || "").trim().toLowerCase();
  return basis === "raw_kept"
    ? formatRawKeptLabel(Number(measures.outputCount) || 0)
    : `final output ${compactCount(measures.outputCount)}${finalSuffix}`;
}

export function formatFetchOutputLabel(counts, progress, output, summary = {}) {
  const active = Boolean(progress?.active);
  const basis = String(counts?.outputBasis || summary?.outputBasis || "").trim().toLowerCase();
  const measures = mergeFetchCounts(summary, counts);
  const measured = hasKeptMeasures(measures);
  const rawKept = measured
    ? resolveRawKeptCount(measures)
    : ((active || basis === "raw_kept") ? output : null);
  const seeded = measured ? resolveSeededCanonicalCount(measures) : 0;
  // The merged payload has one owner for precedence: a positive final alias
  // wins, a raw basis suppresses outputCount, and the label both payloads read
  // is the same one the drawer and KPI resolve. An active payload publishes
  // no deduplicated final at all, whatever basis it carries.
  const rawBasis = basis === "raw_kept";
  const finalOutput = resolveFinalOutputCount(measures, { active })
    ?? (rawBasis || active ? null : output);
  const rawLabel = formatRawKeptLabel(rawKept, seeded);
  const finalLabel = finalOutput !== null
    ? `final output ${compactCount(finalOutput)} (deduped)`
    : "";
  if (rawLabel && finalLabel) return `${rawLabel} -> ${finalLabel}`;
  return rawLabel || finalLabel || `output ${compactCount(output)}`;
}

function formatFetcherCounts(counts, progress, summary = {}) {
  const phaseKey = String(progress?.phaseKey || "").trim();
  const isPrepPhase = FETCH_PREP_PHASE_KEYS.has(phaseKey);
  const hasPrepCounts = [
    "sourceStateRows",
    "lifecycleRows",
    "seededOutputRows",
    "selectedSourceCount",
    "excludedSourceCount",
    "setupElapsedMs"
  ].some(key => Object.prototype.hasOwnProperty.call(counts || {}, key));
  if (isPrepPhase || hasPrepCounts) {
    const setupElapsed = formatElapsedSeconds(counts?.setupElapsedMs);
    const parts = [
      Object.prototype.hasOwnProperty.call(counts || {}, "sourceStateRows")
        ? `state rows ${compactCount(counts?.sourceStateRows)}`
        : "",
      Object.prototype.hasOwnProperty.call(counts || {}, "lifecycleRows")
        ? `lifecycle rows ${compactCount(counts?.lifecycleRows)}`
        : "",
      Object.prototype.hasOwnProperty.call(counts || {}, "seededOutputRows")
        ? `seeded ${compactCount(counts?.seededOutputRows)} jobs`
        : "",
      Object.prototype.hasOwnProperty.call(counts || {}, "selectedSourceCount")
        ? `selected ${compactCount(counts?.selectedSourceCount)} sources`
        : "",
      Object.prototype.hasOwnProperty.call(counts || {}, "excludedSourceCount")
        ? `excluded ${compactCount(counts?.excludedSourceCount)}`
        : "",
      setupElapsed ? `setup ${setupElapsed}` : ""
    ];
    const label = parts.filter(Boolean).join(" | ");
    if (label) return label;
  }
  const resolved = Math.max(0, Number(counts?.resolvedSources || 0));
  const total = Math.max(0, Number(counts?.sourceCount || 0));
  const running = Math.max(0, Number(counts?.runningTasks || counts?.running || 0));
  const queued = Math.max(0, Number(counts?.queuedTasks || counts?.queued || 0));
  const output = Math.max(0, Number(counts?.outputCount || 0));
  const outputLabel = formatFetchOutputLabel(counts, progress, output, summary);
  const failed = Math.max(0, Number(counts?.failedSources || counts?.error || 0));
  const excluded = Math.max(0, Number(counts?.excludedSources || counts?.excluded || 0));
  const okWarnings = Math.max(0, Number(counts?.okWithWarningSources || 0));
  const showTotal = String(progress?.mode || "").toLowerCase() === "determinate" && total > 0;
  const resolvedLabel = showTotal
    ? `${compactCount(resolved)}/${compactCount(total)} sources resolved`
    : `${compactCount(resolved)} sources resolved`;
  const warningLabel = okWarnings > 0 ? ` | ok warnings ${compactCount(okWarnings)}` : "";
  const aggregateLabel = formatFetchAggregateProgress(counts);
  const aggregateRate = String(counts?.etaBasis || "").trim() === "aggregate"
    ? formatRatePerMinute(counts?.activeAggregateRatePerMinute)
    : "";
  const sourceRate = aggregateRate ? "" : formatRatePerMinute(counts?.completedSourcesPerMinute);
  const rateLabel = aggregateRate || sourceRate;
  const ratePrefix = aggregateRate ? "fallback rate" : "rate";
  const etaLabel = formatDurationShort(counts?.estimatedRemainingMs);
  const runningNames = Array.isArray(counts?.runningSourceNames)
    ? counts.runningSourceNames.map(item => String(item || "").trim()).filter(Boolean)
    : [];
  const runningNamesLabel = runningNames.length
    ? ` | current ${runningNames.join(", ")}${counts?.runningSourceNamesTruncated ? ", +more" : ""}`
    : "";
  const aggregateProgressLabel = aggregateLabel ? ` | ${aggregateLabel}` : "";
  return `${resolvedLabel} | running ${compactCount(running)} | queued ${compactCount(queued)} | ${outputLabel} | failed ${compactCount(failed)} | excluded ${compactCount(excluded)}${warningLabel}${aggregateProgressLabel}${rateLabel ? ` | ${ratePrefix} ${rateLabel}/min` : ""}${etaLabel ? ` | ETA ${etaLabel}` : ""}${runningNamesLabel}`;
}

function formatDiscoveryCounts(counts, progress) {
  const found = Math.max(0, Number(counts?.foundEndpoints || 0));
  const generated = Math.max(0, Number(counts?.generatedCandidates || 0));
  const survived = Math.max(0, Number(counts?.survivedDedupeCandidates || 0));
  const probed = Math.max(0, Number(counts?.probedCandidates || 0));
  const probeTotal = Math.max(0, Number(counts?.probeTotal || 0));
  const queued = Math.max(0, Number(counts?.queuedCandidates || 0));
  const deferred = Math.max(0, Number(counts?.deferredCandidates || 0));
  const failed = Math.max(0, Number(counts?.failedProbes || 0));
  const stageIndex = Math.max(0, Number(counts?.stageIndex || 0));
  const stageTotal = Math.max(0, Number(counts?.stageTotal || 0));
  const stageLabel = stageIndex > 0 && stageTotal > 0
    ? `stage ${compactCount(stageIndex)}/${compactCount(stageTotal)}`
    : "";
  const auditSubtask = formatDiscoverySubtaskProgress(counts);
  const probedLabel = String(progress?.mode || "").toLowerCase() === "determinate" && probeTotal > 0
    ? `${compactCount(probed)}/${compactCount(probeTotal)}`
    : compactCount(probed);
  return [
    stageLabel,
    auditSubtask,
    `generated ${compactCount(generated)}`,
    `endpoints ${compactCount(found)}`,
    `survived ${compactCount(survived)}`,
    `probed ${probedLabel}`,
    `queued ${compactCount(queued)}`,
    `deferred ${compactCount(deferred)}`,
    `failed ${compactCount(failed)}`
  ].filter(Boolean).join(" | ");
}

function formatSyncCounts(counts, summary) {
  const sourceCounts = counts && typeof counts === "object" && !Array.isArray(counts) ? counts : {};
  const sourceSummary = summary && typeof summary === "object" && !Array.isArray(summary) ? summary : {};
  const hasShardProgress = [
    "shardCount",
    "changedShardCount",
    "completedShardCount",
    "verifiedShardCount",
    "shardsReadBytes",
    "totalShardBytes",
    "manifestCommitted",
    "gcDeletedCount"
  ].some(key => Object.prototype.hasOwnProperty.call(sourceCounts, key));
  if (hasShardProgress) {
    const action = String(sourceCounts?.action || sourceSummary?.action || "").trim().toLowerCase();
    const hasReadProgress = Object.prototype.hasOwnProperty.call(sourceCounts, "shardsReadBytes");
    if (action === "pull" || hasReadProgress) {
      const total = Math.max(0, Number(sourceCounts?.shardCount || 0));
      const completed = Math.max(0, Number(sourceCounts?.completedShardCount || 0));
      const current = String(sourceCounts?.currentShardLabel || "").trim();
      const skipped = Boolean(sourceCounts?.skipped || sourceSummary?.skipped);
      const parts = [
        skipped
          ? "remote manifest unchanged"
          : total > 0 ? `read ${compactCount(completed)}/${compactCount(total)}` : "",
        current && !skipped ? `current ${current}` : "",
        skipped && total > 0 ? `shards skipped ${compactCount(total)}` : ""
      ];
      return parts.filter(Boolean).join(" | ");
    }
    const changed = Math.max(0, Number(sourceCounts?.changedShardCount || 0));
    const total = changed || Math.max(0, Number(sourceCounts?.shardCount || 0));
    const completed = Math.max(0, Number(sourceCounts?.completedShardCount || 0));
    const verified = Math.max(0, Number(sourceCounts?.verifiedShardCount || 0));
    const current = String(sourceCounts?.currentShardLabel || "").trim();
    const parts = [
      total > 0 ? `shards ${compactCount(completed)}/${compactCount(total)}` : "",
      total > 0 ? `verified ${compactCount(verified)}/${compactCount(total)}` : "",
      current ? `current ${current}` : "",
      sourceCounts?.manifestCommitted ? "manifest committed" : "",
      (sourceCounts?.manifestCommitted || Number(sourceCounts?.gcDeletedCount || 0) > 0)
        ? `gc deleted ${compactCount(sourceCounts?.gcDeletedCount)}`
        : ""
    ];
    return parts.filter(Boolean).join(" | ");
  }
  const hasLifecycleCounts = ["activeCount", "pendingCount", "rejectedCount"].some(
    key => Object.prototype.hasOwnProperty.call(sourceCounts, key)
      || Object.prototype.hasOwnProperty.call(sourceSummary, key)
  );
  const hasChanged = Object.prototype.hasOwnProperty.call(sourceCounts, "changed")
    || Object.prototype.hasOwnProperty.call(sourceSummary, "changed");
  if (!hasLifecycleCounts && !hasChanged) return "";
  if (!hasLifecycleCounts) return `changed ${(sourceCounts?.changed ?? sourceSummary?.changed) ? "yes" : "no"}`;
  const active = Math.max(0, Number(sourceCounts?.activeCount ?? sourceSummary?.activeCount ?? 0));
  const pending = Math.max(0, Number(sourceCounts?.pendingCount ?? sourceSummary?.pendingCount ?? 0));
  const rejected = Math.max(0, Number(sourceCounts?.rejectedCount ?? sourceSummary?.rejectedCount ?? 0));
  const changed = hasChanged
    ? ` | changed ${(sourceCounts?.changed ?? sourceSummary?.changed) ? "yes" : "no"}`
    : "";
  return `active ${compactCount(active)} | pending ${compactCount(pending)} | rejected ${compactCount(rejected)}${changed}`;
}

function sweepCountValue(sourceCounts, sourceSummary, key) {
  return Math.max(0, Number(sourceCounts[key] ?? sourceSummary[key] ?? 0));
}

function formatSweepRatePerMinute(ratePerMinute) {
  const rate = Number(ratePerMinute);
  if (!Number.isFinite(rate) || rate <= 0) return "";
  return rate >= 10
    ? compactCount(Math.round(rate))
    : rate.toLocaleString("en-US", { maximumFractionDigits: 1 });
}

function formatSweepEtaDuration(seconds) {
  const value = Math.max(0, Number(seconds || 0));
  if (value < 60) return `~${Math.max(1, Math.ceil(value))}s`;
  if (value < 3600) return `~${Math.max(1, Math.ceil(value / 60))}m`;
  const hours = value / 3600;
  return hours >= 10 ? `~${Math.round(hours)}h` : `~${hours.toFixed(1)}h`;
}

export function formatAvailabilitySweepEta(counts, progress, summary = {}, options = {}) {
  if (!progress?.active) return "";
  const sourceCounts = counts && typeof counts === "object" && !Array.isArray(counts) ? counts : {};
  const sourceSummary = summary && typeof summary === "object" && !Array.isArray(summary) ? summary : {};
  const planned = sweepCountValue(sourceCounts, sourceSummary, "plannedCount");
  if (planned <= 0) return "";
  const checked = sweepCountValue(sourceCounts, sourceSummary, "checkedCount");
  const left = sweepCountValue(sourceCounts, sourceSummary, "leftCount");
  if (left <= 0) return "ETA 0s";
  const startedMs = Date.parse(String(options.startedAt || sourceSummary.startedAt || "").trim());
  const nowMs = Number(options.nowMs ?? Date.now());
  if (!Number.isFinite(startedMs) || !Number.isFinite(nowMs) || checked <= 0 || nowMs <= startedMs) {
    return "ETA pending";
  }
  const elapsedSeconds = (nowMs - startedMs) / 1000;
  const ratePerSecond = checked / elapsedSeconds;
  if (!Number.isFinite(ratePerSecond) || ratePerSecond <= 0) return "ETA pending";
  const ratePerMinute = ratePerSecond * 60;
  return `ETA ${formatSweepEtaDuration(left / ratePerSecond)} left at ${formatSweepRatePerMinute(ratePerMinute)}/min`;
}

function formatAvailabilitySweepCounts(counts, progress, summary = {}, options = {}) {
  const sourceCounts = counts && typeof counts === "object" && !Array.isArray(counts) ? counts : {};
  const sourceSummary = summary && typeof summary === "object" && !Array.isArray(summary) ? summary : {};
  const keys = ["plannedCount", "checkedCount", "closedCount", "leftCount"];
  if (!keys.some(key => Object.prototype.hasOwnProperty.call(sourceCounts, key)
    || Object.prototype.hasOwnProperty.call(sourceSummary, key))) {
    return "";
  }
  const active = Boolean(progress?.active);
  const left = sweepCountValue(sourceCounts, sourceSummary, "leftCount");
  const leftReason = String(sourceCounts.leftReason ?? sourceSummary.leftReason ?? "").trim();
  const leftDetail = left > 0 && !active ? ` (${leftReason || "reason not reported"})` : "";
  return [
    `planned ${compactCount(sweepCountValue(sourceCounts, sourceSummary, "plannedCount"))}`,
    `checked ${compactCount(sweepCountValue(sourceCounts, sourceSummary, "checkedCount"))}`,
    `closed ${compactCount(sweepCountValue(sourceCounts, sourceSummary, "closedCount"))}`,
    `left ${compactCount(left)}${leftDetail}`,
    formatAvailabilitySweepEta(sourceCounts, progress, sourceSummary, options)
  ].filter(Boolean).join(" | ");
}

function formatPipelineCounts(counts, progress) {
  const currentStep = Math.max(0, Number(counts?.currentStep || 0));
  const totalSteps = Math.max(0, Number(counts?.totalSteps || 0));
  const baseline = Math.max(0, Number(counts?.baselineOutputCount || 0));
  const final = Math.max(0, Number(counts?.finalOutputCount || 0));
  void progress;
  if (currentStep <= 0 && totalSteps <= 0 && baseline <= 0 && final <= 0) return "";
  const stepLabel = totalSteps > 0
    ? `step ${compactCount(currentStep)}/${compactCount(totalSteps)}`
    : `step ${compactCount(currentStep)}`;
  if (baseline <= 0 && final <= 0) return stepLabel;
  return `${stepLabel} | output ${compactCount(final)} (baseline ${compactCount(baseline)})`;
}

export function formatTaskProgressCounts(taskType, counts, progress, summary = {}, options = {}) {
  const normalizedType = String(taskType || "").trim().toLowerCase();
  if (normalizedType === "fetch") return formatFetcherCounts(counts, progress, summary);
  if (normalizedType === "discovery") return formatDiscoveryCounts(counts, progress);
  if (normalizedType === "sync") return formatSyncCounts(counts, summary);
  if (normalizedType === "pipeline") return formatPipelineCounts(counts, progress);
  if (normalizedType === "availability_sweep") return formatAvailabilitySweepCounts(counts, progress, summary, options);
  return "";
}

export function formatTaskProgressDetail(taskType, progress, summary = {}, options = {}) {
  const normalized = normalizeTaskProgressPayload(progress);
  if (!normalized) return "";
  const phaseLabel = String(normalized.phaseLabel || normalized.phaseKey || "").trim();
  const progressPct = normalized.mode === "determinate"
    ? `${Math.round(Math.max(0, Math.min(1, Number(normalized.ratio || 0))) * 100)}%`
    : "";
  const phaseText = phaseLabel
    ? `${phaseLabel}${progressPct ? ` (${progressPct})` : ""}`
    : "";
  if (options?.includeCounts === false) return phaseText;
  const countsText = formatTaskProgressCounts(taskType, normalized.counts, normalized, summary, options);
  return [phaseText, countsText].filter(Boolean).join(" | ");
}
