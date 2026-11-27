/**
 * Admin Ops summary rendering — pending-aware scalar field formatters.
 *
 * Split out of ``ops-summary.js``; that module stays the thin coordinator
 * owning the five public render entrypoints.
 *
 * @module ops-summary-fields
 */

import { escapeHtml } from "../../shared/ui/index.js";
import { formatDuration } from "./ops-shared.js";

function hasOwnField(object, key) {
  return Boolean(object && typeof object === "object" && Object.prototype.hasOwnProperty.call(object, key));
}

function formatPendingField(label = "Not loaded yet") {
  return `<span class="muted">${escapeHtml(label)}</span>`;
}

function formatOptionalNumber(object, key, { pending = "Not loaded yet" } = {}) {
  if (!hasOwnField(object, key)) return formatPendingField(pending);
  const value = Number(object?.[key]);
  if (!Number.isFinite(value)) return formatPendingField(pending);
  return value.toLocaleString();
}

function formatOptionalPercent(object, key, { pending = "Not loaded yet" } = {}) {
  if (!hasOwnField(object, key)) return formatPendingField(pending);
  const value = Number(object?.[key]);
  if (!Number.isFinite(value)) return formatPendingField(pending);
  return `${(value * 100).toFixed(1)}%`;
}

function formatOptionalDuration(object, key, { pending = "Not loaded yet" } = {}) {
  if (!hasOwnField(object, key)) return formatPendingField(pending);
  const value = Number(object?.[key]);
  if (!Number.isFinite(value)) return formatPendingField(pending);
  return escapeHtml(formatDuration(value));
}

function formatOptionalText(object, key, { pending = "Not loaded yet", formatter = value => (value == null ? "" : String(value)) } = {}) {
  if (!hasOwnField(object, key)) return formatPendingField(pending);
  const value = object?.[key];
  const text = formatter(value);
  return escapeHtml(text || pending);
}

// The probe-wave receipt's own counters, in operator terms. `fetchesBoundedOut` is the number
// that outlived its per-call bound, `clientsUnclosed` is the leak flag, and the two outstanding
// counts say whether work was still in flight when the batch left. A bounded fetch is not itself
// a leak: if it settled by exit, it belongs in the explanation, not in the attention chip.
const PROBE_LIFECYCLE_ATTENTION_KEYS = [
  "fetchesOutstandingAtExit",
  "clientFetchesOutstandingAtExit",
  "clientsUnclosed",
  "deadlineExits"
];
const PROBE_LIFECYCLE_DISPLAY_KEYS = ["fetchesBoundedOut", ...PROBE_LIFECYCLE_ATTENTION_KEYS];

function probeLifecycleCount(receipt, key) {
  if (!hasOwnField(receipt, key)) return null;
  const value = Number(receipt?.[key]);
  return Number.isFinite(value) ? value : null;
}

// A receipt measures one probe wave, not the lane right now. The panel used to print a
// `clean` chip from whatever receipt sat on disk: the 0.3.064 container rendered "clean"
// from a wave that had run 16 days earlier, so a lane nobody had exercised since read as a
// verified-healthy one. Past this age the chip stops making a current claim.
const PROBE_RECEIPT_STALE_MS = 7 * 24 * 60 * 60 * 1000;

function probeReceiptTimestampMs(value) {
  const text = String(value || "").trim();
  if (!text) return null;
  const parsed = Date.parse(text);
  return Number.isFinite(parsed) ? parsed : null;
}

function probeReceiptFinishedMs(receipt, fallbackModifiedAt = "") {
  for (const value of [
    receipt?.lastProbeFinishedAt,
    receipt?.finishedAt,
    receipt?.modifiedAt,
    fallbackModifiedAt
  ]) {
    const parsed = probeReceiptTimestampMs(value);
    if (parsed !== null) return parsed;
  }
  return null;
}

function probeReceiptWhen(ms, nowMs) {
  const date = new Date(ms).toISOString().slice(0, 19).replace("T", " ");
  const ageMs = Math.max(0, nowMs - ms);
  const age = ageMs < 3_600_000
    ? `${Math.max(1, Math.round(ageMs / 60_000))}m ago`
    : ageMs < 86_400_000
      ? `${Math.round(ageMs / 3_600_000)}h ago`
      : `${Math.round(ageMs / 86_400_000)}d ago`;
  return `${date} UTC (${age})`;
}

// One stat tile: the number reads first, the label underneath, and a muted note carries the
// qualifier (a settled timeout, the shared-client share, a percentage).
function lifecycleFact({ label, value, note = "", tone = "", compact = false }) {
  if (compact) {
    return `<span class="admin-ops-lifecycle-compact-fact"><strong>${value.toLocaleString()}</strong><span>${escapeHtml(label)}${note ? ` · ${escapeHtml(note)}` : ""}</span></span>`;
  }
  return `
    <div class="admin-ops-lifecycle-fact${tone ? ` ${tone}` : ""}">
      <span class="admin-ops-lifecycle-fact-value">${value.toLocaleString()}</span>
      <span class="admin-ops-lifecycle-fact-label">${escapeHtml(label)}</span>
      ${note ? `<span class="admin-ops-lifecycle-fact-note">${escapeHtml(note)}</span>` : ""}
    </div>
  `;
}

/**
 * One compact block an operator can read without opening the audit artifact: did the probe wave
 * leave work running, was any shared client left unclosed, and when did that wave actually run.
 * Returns "" when the receipt itself is absent.
 */
function formatProbeLifecycleReceipt(receipt, fallbackModifiedAt = "", options = {}) {
  if (!hasOwnField(receipt, "fetchesStarted")) return "";
  const { compact = false, nowMs = Date.now() } = options;
  const lifecycleClass = name => `admin-ops-lifecycle${compact ? "-compact" : ""}${name ? `-${name}` : ""}`;
  const count = key => probeLifecycleCount(receipt, key) ?? 0;
  const bounded = count("fetchesBoundedOut");
  const outstanding = count("fetchesOutstandingAtExit");
  const insideClient = count("clientFetchesOutstandingAtExit");
  const unclosed = count("clientsUnclosed");
  const deadlineExits = count("deadlineExits");
  const batches = probeLifecycleCount(receipt, "batches");
  const partial = PROBE_LIFECYCLE_DISPLAY_KEYS.some(key => probeLifecycleCount(receipt, key) === null);
  const attention = PROBE_LIFECYCLE_ATTENTION_KEYS.some(key => count(key) > 0) || partial;
  const finishedMs = probeReceiptFinishedMs(receipt, fallbackModifiedAt);
  const undated = finishedMs === null;
  const stale = finishedMs !== null && (nowMs - finishedMs) > PROBE_RECEIPT_STALE_MS;
  const chipClass = unclosed > 0
    ? "critical"
    : attention || undated || stale ? "warning" : "healthy";
  const chipLabel = unclosed > 0
    ? "client left unclosed"
    : attention
      ? "probe attention"
      : undated
        ? "receipt undated"
        : stale ? "stale receipt" : "clean";
  // An undated receipt cannot be aged, so it cannot be read as current either.
  const settledAfterBound = Math.max(0, bounded - outstanding);
  const batchText = batches === null ? "" : `${batches.toLocaleString()} batch${batches === 1 ? "" : "es"}`;
  const summaryText = [batchText, `${count("fetchesStarted").toLocaleString()} probe fetches`]
    .filter(Boolean)
    .join(" · ");
  // The receipt and the artifact have different clocks: a fresh artifact can sit beside a probe
  // wave that did not run again. Show both so the old wave is not read as a stale artifact.
  const sourceArtifactMs = probeReceiptTimestampMs(receipt?.sourceArtifactModifiedAt);
  const timingParts = [
    undated
      ? "The receipt carries no finish time, so its age is unknown"
      : `Last probe wave finished ${probeReceiptWhen(finishedMs, nowMs)}`
  ];
  if (sourceArtifactMs !== null) {
    timingParts.push(`Source artifact updated ${probeReceiptWhen(sourceArtifactMs, nowMs)}`);
  }
  if (partial) timingParts.push("Receipt fields incomplete");
  return `
    <div class="${lifecycleClass()}">
      <div class="${lifecycleClass("head")}">
        <span class="admin-status-chip ${chipClass}">${escapeHtml(chipLabel)}</span>
        <span class="${lifecycleClass("summary")}">${escapeHtml(summaryText)}</span>
      </div>
      <div class="${lifecycleClass("facts")}">
        ${lifecycleFact({
          label: "per-call timeouts",
          value: bounded,
          note: settledAfterBound > 0 ? `${settledAfterBound.toLocaleString()} settled before the batch left` : "",
          compact
        })}
        ${lifecycleFact({
          label: "still running at exit",
          value: outstanding,
          note: `${insideClient.toLocaleString()} inside the shared client`,
          tone: outstanding > 0 ? "warning" : "",
          compact
        })}
        ${lifecycleFact({
          label: "clients unclosed",
          value: unclosed,
          tone: unclosed > 0 ? "critical" : "",
          compact
        })}
        ${lifecycleFact({
          label: "deadline exits",
          value: deadlineExits,
          tone: deadlineExits > 0 ? "warning" : "",
          compact
        })}
      </div>
      <p class="${lifecycleClass("note")}">${escapeHtml(timingParts.join(" · "))}.</p>
    </div>
  `;
}

function pageFailureStageLabel(stage, count = 0) {
  const normalized = String(stage || "").trim().toLowerCase();
  const singular = count === 1;
  if (normalized === "recovery_fetch") return singular ? "recovery guess" : "recovery guesses";
  if (normalized === "page_fetch") return singular ? "page fetch" : "page fetches";
  if (normalized === "website_fetch") return singular ? "website fetch" : "website fetches";
  if (normalized === "homepage_fetch") return singular ? "homepage fetch" : "homepage fetches";
  const label = normalized.replace(/_/g, " ") || "unknown";
  return singular ? label : `${label}s`;
}

/**
 * One compact card per source an operator can read without opening the audit artifact: how many
 * page fetches the source's batches started, how many succeeded or failed, and whether the reading
 * is complete. Returns "" when no source published a receipt.
 *
 * `failed` is an outcome count, not a lifecycle leak. A source can be lifecycle-clean while its
 * recovery wave misses generated URLs; the outcome chip and stage breakdown name those failures
 * separately instead of turning the whole row into "page attention". A truncated reading is never
 * rendered as clean: `coverage`/`truncated`/`omittedCount` travel with each source entry.
 */
function formatPageFetchLifecycleReceipt(receipt, options = {}) {
  const sources = receipt && typeof receipt === "object" ? receipt.sources : null;
  if (!sources || typeof sources !== "object") return "";
  const { compact = false } = options;
  const lifecycleClass = name => `admin-ops-lifecycle${compact ? "-compact" : ""}${name ? `-${name}` : ""}`;
  const names = Object.keys(sources).sort();
  if (!names.length) return "";
  const cells = names.map(source => {
    const entry = sources[source] && typeof sources[source] === "object" ? sources[source] : {};
    const rollup = entry.rollup && typeof entry.rollup === "object" ? entry.rollup : {};
    const count = key => {
      const value = Number(rollup[key]);
      return Number.isFinite(value) ? value : 0;
    };
    const truncated = entry.truncated === true || entry.coverage === "partial";
    const state = typeof entry.state === "string" ? entry.state : "";
    const submitted = count("submitted");
    const finished = count("finished");
    const failed = count("failed");
    const succeeded = Math.max(0, finished - failed);
    const outstanding = count("outstandingNow");
    const pendingAsync = count("pendingAsyncCleanup");
    const lifecyclePending = outstanding > 0 || pendingAsync > 0 || state === "pending";
    const chipClass = truncated || lifecyclePending ? "warning" : "healthy";
    const chipLabel = truncated
      ? "reading truncated"
      : lifecyclePending ? "settling" : "lifecycle clean";
    const stageCounts = entry.failureStageCounts && typeof entry.failureStageCounts === "object"
      ? entry.failureStageCounts
      : {};
    const allFailureStages = Object.entries(stageCounts)
      .map(([stage, value]) => [String(stage), Number(value)])
      .filter(([, value]) => Number.isFinite(value) && value > 0)
      .sort((left, right) => right[1] - left[1] || left[0].localeCompare(right[0]));
    const failureChip = failed > 0
      ? `<span class="admin-status-chip warning">${failed.toLocaleString()} failed${allFailureStages.length ? "" : "; stage detail unavailable"}</span>`
      : "";
    const visibleStages = allFailureStages.slice(0, 4);
    const stageParts = visibleStages.map(([stage, value]) =>
      `${value.toLocaleString()} ${pageFailureStageLabel(stage, value)}`
    );
    if (allFailureStages.length > visibleStages.length) {
      stageParts.push(`+${allFailureStages.length - visibleStages.length} more stages`);
    }
    const stageText = stageParts.length ? `Failure stages: ${stageParts.join(", ")}` : "";
    const failurePercentText = finished > 0 ? ` (${((failed / finished) * 100).toFixed(1)}%)` : "";
    const omitted = Number(entry.omittedCount);
    const omittedText = truncated && Number.isFinite(omitted) && omitted > 0
      ? `${omitted.toLocaleString()} omitted`
      : "";
    return `
      <div class="${lifecycleClass("source")}">
        <div class="${compact ? lifecycleClass("head") : lifecycleClass("source-head")}">
          <strong>${escapeHtml(String(source))}</strong>
          <span class="admin-status-chip ${chipClass}">${escapeHtml(chipLabel)}</span>
          ${failureChip}
          ${omittedText ? `<span class="muted">${escapeHtml(omittedText)}</span>` : ""}
        </div>
        <div class="${lifecycleClass("facts")}">
          ${lifecycleFact({ label: "page fetches", value: submitted, compact })}
          ${lifecycleFact({ label: "finished", value: finished, compact })}
          ${lifecycleFact({ label: "succeeded", value: succeeded, compact })}
          ${lifecycleFact({ label: "failed", value: failed, note: failurePercentText.trim(), tone: failed > 0 ? "warning" : "", compact })}
          ${lifecycleFact({ label: "still out", value: outstanding, tone: outstanding > 0 ? "warning" : "", compact })}
          ${lifecycleFact({ label: "awaiting cleanup", value: pendingAsync, tone: pendingAsync > 0 ? "warning" : "", compact })}
        </div>
        ${stageText ? `<p class="${lifecycleClass("note")}">${escapeHtml(stageText)}</p>` : ""}
      </div>
    `;
  });
  const rootClass = compact ? lifecycleClass() : lifecycleClass("sources");
  return `<div class="${rootClass}">${cells.join("")}</div>`;
}

export {
  hasOwnField,
  formatPendingField,
  formatOptionalNumber,
  formatOptionalPercent,
  formatOptionalDuration,
  formatOptionalText,
  formatPageFetchLifecycleReceipt,
  formatProbeLifecycleReceipt
};
