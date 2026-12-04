import { formatDuration } from "../../shared/format-utils.js";
import {
  isActiveRunRow,
  resolveFinalOutputCount,
  resolveRawKeptCount,
  resolveSeededCanonicalCount
} from "../../shared/task-progress.js";

export { formatDuration };

export function formatDateTime(value) {
  const parsed = Date.parse(String(value || ""));
  if (!Number.isFinite(parsed)) return "unknown";
  return new Date(parsed).toLocaleString();
}

// A failed fetch records the run whose output it kept, so the next run can still
// say whose jobs it carried forward. A completed run that kept an earlier feed
// carries the same keys, so the identity is read only for a failed fetch; an older
// or unknown chain leaves the id empty, and naming the empty run would read as a
// run that is not there.
//
// This is the one gate owner: the drawer's sentence and the copied diagnostics
// payload both read this result, so they cannot name different runs.
export function preservedRunIdentity(summary, { taskType = "", status = "" } = {}) {
  if (String(status || "").trim().toLowerCase() !== "failed") return null;
  if (String(taskType || "").trim().toLowerCase() !== "fetch") return null;
  if (summary?.preservedPreviousOutput !== true) return null;
  const runId = String(summary?.preservedRunId || "").trim();
  if (!runId) return null;
  return {
    runId,
    startedAt: normalizeRunStamp(summary?.preservedRunStartedAt),
    finishedAt: normalizeRunStamp(summary?.preservedRunFinishedAt)
  };
}

// A stamp the report cannot parse never reaches a consumer: it becomes "" rather
// than printing as "unknown" or as a localized date, and a parseable stamp is
// normalized to ISO-8601 UTC so the payload's promise holds for every input.
function normalizeRunStamp(value) {
  const raw = String(value || "").trim();
  if (!raw) return "";
  const parsed = Date.parse(raw);
  return Number.isFinite(parsed) ? new Date(parsed).toISOString() : "";
}

export function formatPreservedRunIdentity(identity) {
  if (!identity) return "";
  return identity.startedAt
    ? `Preserved previous output: run ${identity.runId} started ${formatDateTime(identity.startedAt)}`
    : `Preserved previous output: run ${identity.runId}`;
}

export function formatPreservedPreviousRun(summary, options = {}) {
  return formatPreservedRunIdentity(preservedRunIdentity(summary, options));
}

// The run rows give "Finished" a narrow fixed track, and `toLocaleString()`
// ("9/21/2026, 9:58:38 AM") cannot fit it — it was being ellipsized to nothing
// useful. This is the compact form for that one cell; the full localized stamp
// stays available in the tooltip and in the detail drawer. The year is omitted
// only when the stamp is in the current year, so it never becomes ambiguous.
export function formatCompactDateTime(value, nowMs = Date.now()) {
  const parsed = Date.parse(String(value || ""));
  if (!Number.isFinite(parsed)) return "unknown";
  const date = new Date(parsed);
  const sameYear = date.getFullYear() === new Date(nowMs).getFullYear();
  const day = String(date.getDate()).padStart(2, "0");
  const month = date.toLocaleString(undefined, { month: "short" });
  const time = `${String(date.getHours()).padStart(2, "0")}:${String(date.getMinutes()).padStart(2, "0")}`;
  return sameYear ? `${day} ${month} ${time}` : `${day} ${month} ${date.getFullYear()} ${time}`;
}


export function sanitizeSlowSourceName(value, maxLen = 64) {
  const text = String(value || "")
    .replace(/[^\x20-\x7E]/g, " ")
    .replace(/\s+/g, " ")
    .trim();
  if (!text) return "unknown-source";
  if (text.length <= maxLen) return text;
  return `${text.slice(0, Math.max(1, maxLen - 3)).trim()}...`;
}


export function buildRunStatusTooltip(row) {
  const status = String(row?.status || "").toLowerCase();
  if (status !== "warning" && status !== "error") return "";
  const type = String(row?.type || "").toLowerCase();
  const summary = row?.summary || {};
  const parts = [];
  if (type === "discovery") {
    const failed = Number(summary?.failedProbeCount || 0);
    const rescued = Number(summary?.failuresResolvedByBrowser || 0);
    const probed = Number(summary?.probedCandidateCount || 0);
    const queued = Number(summary?.queuedCandidateCount || 0);
    parts.push(
      rescued > 0
        ? `Failed probes: ${failed} (${rescued} rescued by browser)`
        : `Failed probes: ${failed}`
    );
    if (probed > 0) parts.push(`Probed: ${probed}`);
    if (queued >= 0) parts.push(`Review queue: ${queued}`);
  } else {
    const failed = Number(summary?.failedSources || 0);
    const sourceCount = Number(summary?.sourceCount || 0);
    const finalOutput = resolveFinalOutputCount(summary, { active: isActiveRunRow(row) });
    const rawKept = resolveRawKeptCount(summary);
    const seeded = resolveSeededCanonicalCount(summary);
    parts.push(`Failed sources: ${failed}`);
    if (sourceCount > 0) parts.push(`Sources: ${sourceCount}`);
    if (rawKept > 0 || seeded > 0) {
      parts.push(seeded > 0 ? `Raw kept: ${rawKept} from sources + ${seeded} seeded` : `Raw kept: ${rawKept}`);
    }
    // A raw-basis row has no deduplicated final; never print its raw count as one.
    if (finalOutput !== null) parts.push(`Final output: ${finalOutput} (deduped)`);
  }
  const durationMs = Number(row?.durationMs || 0);
  if (durationMs > 0) parts.push(`Duration: ${formatDuration(durationMs)}`);
  const stamp = formatDateTime(row?.finishedAt || row?.startedAt || "");
  if (stamp && stamp !== "unknown") parts.push(`Finished: ${stamp}`);
  return parts.join(" | ");
}

export function getRunStatusChipClass(status) {
  const token = String(status || "").toLowerCase();
  if (token === "error" || token === "failed" || token === "orphaned") return "critical";
  if (token === "warning" || token === "canceled" || token === "completed_with_warnings") return "warning";
  // running / started / succeeded / completed and any unknown token are healthy.
  return "healthy";
}

export function formatSignedInt(value) {
  const num = Number(value) || 0;
  return num > 0 ? `+${num}` : `${num}`;
}

export function stableOpsSignature(value) {
  try {
    if (Array.isArray(value)) {
      return JSON.stringify(value.map(item => item || {}));
    }
    return JSON.stringify(value || {});
  } catch {
    return String(value || "");
  }
}

export const FETCHER_FAILURE_BUCKET_LABELS = {
  extract_zero: "Extract Zero",
  blocked_or_challenge: "Blocked/Challenge",
  timeout: "Timeout",
  provider_rate_limited: "Provider Rate Limited",
  provider_not_found_or_bad_config: "Provider Bad Config",
  uncategorized: "Uncategorized"
};
