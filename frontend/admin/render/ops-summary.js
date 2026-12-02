/**
 * Admin Ops summary rendering — thin coordinator.
 *
 * Owns the public render entrypoints and nothing else. Every payload
 * formatter, section builder, and derivation lives in a sibling leaf:
 * - ops-summary-fields.js            pending-aware scalar field formatters
 * - ops-summary-schedule.js          pipeline schedule status/controls/entry
 * - ops-summary-kpis.js              alert banners, KPI cards, sync diagnostics
 * - ops-summary-sections.js          audit-artifact lifecycle table and its entrypoint
 * - ops-summary-fetcher-metrics.js   compact fetcher-diagnostics model
 * - ops-summary-dedup.js             dedup gate/audit/review/dedup-lists
 * - ops-summary-provider-static.js   provider/static disagreement rows
 *
 * No leaf module imports from here.
 */

import {
  buildOpsFetcherDiagnosticsModel
} from "./ops-summary-fetcher-metrics.js";
import { stableOpsSignature } from "./ops-shared.js";
import { escapeHtml } from "../../shared/ui/index.js";
import {
  buildDedupListsContent,
  wireDedupReviewActions
} from "./ops-summary-dedup.js";

export {
  renderAdminOpsAlerts,
  renderAdminBuildInfo,
  renderAdminOpsKpis,
  renderAdminRegistrySyncDetails
} from "./ops-summary-kpis.js";
export { renderAdminOpsSchedule } from "./ops-summary-schedule.js";
export { renderAdminOpsAuditArtifacts } from "./ops-summary-sections.js";

/** @typedef {import("../../shared/types.js").FetcherMetricsPayload} FetcherMetricsPayload */

/**
 * One shell for the placeholder and the loaded panel, so the id, classes and
 * open state cannot drift between them.
 */
function renderFetcherDiagnosticsShell(bodyHtml, { open = false } = {}) {
  // The summary is the heading: an h4 above it printed the same label twice.
  return `
    <details id="admin-ops-fetcher-diagnostics" class="admin-ops-metrics-details admin-ops-fetcher-diagnostics admin-ops-full-row"${open ? " open" : ""}>
      <summary>Fetcher diagnostics</summary>
      <div class="admin-ops-metrics-details-body admin-ops-fetcher-diagnostics-body">
        ${bodyHtml}
      </div>
    </details>
  `;
}

const FETCHER_PLACEHOLDER_BODY = `<div class="muted">Open to load the latest fetch run, its failures, and raw evidence.</div>`;

/**
 * @param {HTMLElement|null|undefined} dedupEl
 * @param {Object|null|undefined} metrics
 * @param {Object} [options]
 */
export function renderAdminOpsDedupLists(dedupEl, metrics, options = {}) {
  if (!dedupEl) return;
  const latest = metrics?.latestRun || {};
  const canPatchInPlace = Boolean(dedupEl && dedupEl.dataset);
  const signature = stableOpsSignature({
    dedupEvidence: latest?.dedupEvidence || {},
    dedupReviewStateSummary: latest?.dedupReviewStateSummary || {},
    dedupReviewStateReadWarning: String(latest?.dedupReviewStateReadWarning || "")
  });
  if (canPatchInPlace && dedupEl.dataset.opsDedupListsSig === signature) return;
  if (canPatchInPlace) dedupEl.dataset.opsDedupListsSig = signature;
  const content = buildDedupListsContent(metrics, options);
  dedupEl.innerHTML = content.html;
  wireDedupReviewActions(dedupEl, content.rowGroups, options?.onDedupReviewAction);
}

function renderFetcherSummary(items = []) {
  return `
    <div class="admin-ops-fetcher-summary">
      ${items.map(item => `
        <div class="admin-ops-fetcher-stat">
          <span class="admin-ops-fetcher-stat-label">${escapeHtml(item.label)}</span>
          <span class="admin-ops-fetcher-stat-value">${escapeHtml(item.value)}</span>
          ${item.note ? `<span class="admin-ops-fetcher-stat-note">${escapeHtml(item.note)}</span>` : ""}
        </div>
      `).join("")}
    </div>
  `;
}

function renderFetcherTable({ title, className, headers, rows, emptyText }) {
  const body = rows.length
    ? rows.map(cells => `
      <tr>
        ${cells.map(cell => `<td>${escapeHtml(cell)}</td>`).join("")}
      </tr>
    `).join("")
    : `<tr><td colspan="${headers.length}">${escapeHtml(emptyText)}</td></tr>`;
  return `
    <h5 class="admin-ops-fetcher-subtitle">${escapeHtml(title)}</h5>
    <div class="admin-table-shell">
      <table class="admin-table ${className}">
        <thead><tr>${headers.map(header => `<th>${escapeHtml(header)}</th>`).join("")}</tr></thead>
        <tbody>${body}</tbody>
      </table>
    </div>
  `;
}

function renderFetcherRawEvidence(evidence) {
  return `
    <details class="admin-ops-metrics-details admin-ops-fetcher-raw-evidence">
      <summary>Raw evidence</summary>
      <div class="admin-ops-metrics-details-body">
        <button type="button" class="btn clear-filters-btn" data-action="copy-fetcher-evidence">Copy evidence</button>
        <pre class="admin-ops-fetcher-raw-json">${escapeHtml(JSON.stringify(evidence, null, 2))}</pre>
      </div>
    </details>
  `;
}

/**
 * @param {HTMLElement|null|undefined} metricsEl
 * @param {FetcherMetricsPayload|null|undefined} metrics `/ops/fetcher-metrics`, whose
 *   `failureSummary` carries the failure rows the panel renders.
 * @param {Object} [options]
 */
export function renderAdminOpsFetcherMetrics(metricsEl, metrics, options = {}) {
  if (!metricsEl) return;
  const hasMetricsPayload = metrics && typeof metrics === "object" && !Array.isArray(metrics);
  if (!hasMetricsPayload) {
    metricsEl.innerHTML = renderFetcherDiagnosticsShell(FETCHER_PLACEHOLDER_BODY, {
      open: Boolean(options?.fetcherDiagnosticsOpen)
    });
    if (metricsEl.dataset) delete metricsEl.dataset.opsFetcherMetricsSig;
    return;
  }
  const model = buildOpsFetcherDiagnosticsModel({
    latest: metrics?.latestRun,
    history: metrics?.history,
    summary: metrics?.failureSummary
  });
  const canPatchInPlace = Boolean(metricsEl.dataset);
  // Hash what is painted, not the payload: the payload carries heavy fields
  // (dedup evidence, coverage) that the panel never renders.
  const signature = stableOpsSignature({
    summaryItems: model.summaryItems,
    browserFallbackHealth: model.browserFallbackHealth,
    failuresMeta: model.failuresMeta,
    failureRows: model.failureRows,
    slowestRows: model.slowestRows,
    fetcherDiagnosticsOpen: Boolean(options?.fetcherDiagnosticsOpen)
  });
  if (canPatchInPlace && metricsEl.dataset.opsFetcherMetricsSig === signature) return;
  if (canPatchInPlace) metricsEl.dataset.opsFetcherMetricsSig = signature;

  const { topLevel, detail, deadlines } = model.failuresMeta;
  const body = `
    ${renderFetcherSummary(model.summaryItems)}
    ${model.browserFallbackHealth
      ? `<div class="admin-ops-schedule-item admin-ops-full-row"><strong>Browser fallback health</strong>: ${escapeHtml(model.browserFallbackHealth)}</div>`
      : ""}
    <p class="admin-ops-fetcher-failures-meta muted">Top-level failed sources ${topLevel.toLocaleString()} · grouped detail failures ${detail.toLocaleString()} · static deadline cuts ${deadlines.toLocaleString()}</p>
    ${renderFetcherTable({
      title: "Failures",
      className: "admin-ops-fetcher-failures-table",
      headers: ["Source", "Failure", "Detail"],
      rows: model.failureRows.map(row => [row.source, row.failure, row.detail || "-"]),
      emptyText: "No classified failures in the latest fetch report."
    })}
    ${renderFetcherTable({
      title: "Slowest sources",
      className: "admin-ops-fetcher-slowest-table",
      headers: ["Source", "Duration", "Raw kept"],
      rows: model.slowestRows.map(row => [row.name, row.duration, row.kept]),
      emptyText: "No source timing data yet."
    })}
    ${renderFetcherRawEvidence(model.evidence)}
  `;
  metricsEl.innerHTML = renderFetcherDiagnosticsShell(body, {
    open: Boolean(options?.fetcherDiagnosticsOpen)
  });

  if (typeof metricsEl.querySelectorAll === "function" && typeof options?.onCopyFetcherEvidence === "function") {
    metricsEl.querySelectorAll('[data-action="copy-fetcher-evidence"]').forEach(button => {
      button.addEventListener("click", () => {
        options.onCopyFetcherEvidence(model.evidence);
      });
    });
  }
}
