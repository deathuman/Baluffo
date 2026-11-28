/**
 * Admin Ops summary rendering — the audit-artifact lifecycle table.
 *
 * This table is its own surface with its own container and refresh action: it
 * sits in Source Discovery, between the log and the bulk actions, rather than
 * inside the Fetcher Diagnostics panel, so a receipt read is not buried under
 * run diagnostics. Its four fixed columns print the lifecycle receipts
 * compactly, which is now their only rendering: the Ops overview is a summary
 * of KPI cards, alerts and the schedule.
 *
 * @module ops-summary-sections
 */

import { escapeHtml } from "../../shared/ui/index.js";
import { formatDateTime, stableOpsSignature } from "./ops-shared.js";
import { formatPageFetchLifecycleReceipt, formatProbeLifecycleReceipt } from "./ops-summary-fields.js";

function formatArtifactSummary(summary) {
  const entries = summary && typeof summary === "object" && !Array.isArray(summary)
    ? Object.entries(summary)
    : [];
  if (!entries.length) return "no summary";
  return entries
    .slice(0, 8)
    .map(([key, value]) => {
      if (value === null || ["string", "number", "boolean"].includes(typeof value)) {
        return `${key} ${String(value)}`;
      }
      if (Array.isArray(value)) {
        return `${key} [${value.length.toLocaleString()}]`;
      }
      if (value && typeof value === "object") {
        return `${key} {${Object.keys(value).slice(0, 4).join(", ")}}`;
      }
      return `${key} ${String(value)}`;
    })
    .join(", ");
}

const REFRESH_AUDIT_ARTIFACTS_BUTTON = `<button type="button" class="btn clear-filters-btn" data-action="refresh-discovery-audit-artifacts">Refresh artifacts</button>`;

/**
 * One collapsed disclosure whose summary carries the label, the state and the refresh
 * action; the table itself is what an operator opens on purpose.
 */
function formatAuditArtifactsDisclosure(countsText, bodyHtml) {
  return `
    <details class="admin-ops-metrics-details admin-ops-audit-artifacts-details">
      <summary>
        <span class="admin-ops-audit-artifacts-label">Discovery audit artifacts</span>
        <span class="admin-ops-audit-artifacts-counts">${countsText}</span>
        ${REFRESH_AUDIT_ARTIFACTS_BUTTON}
      </summary>
      <div class="admin-ops-audit-artifacts-body">${bodyHtml}</div>
    </details>
  `;
}

function formatDiscoveryAuditArtifacts(payload) {
  // "Not loaded" and "nothing there" are different answers, so they say different things:
  // the surface loads once by itself, and only a loaded empty payload claims there are none.
  if (!payload) {
    return formatAuditArtifactsDisclosure(
      "not loaded yet",
      `<div class="muted">The audit artifacts have not loaded yet. Refresh artifacts to read them.</div>`
    );
  }
  if (payload.ok === false) {
    return formatAuditArtifactsDisclosure(
      "could not load",
      `<div class="muted">${escapeHtml(String(payload.error || "The bridge did not answer."))} Refresh artifacts to retry.</div>`
    );
  }
  const artifacts = Array.isArray(payload?.artifacts) ? payload.artifacts : [];
  if (!artifacts.length) {
    return formatAuditArtifactsDisclosure(
      "no artifact diagnostics found",
      `<div class="muted">No artifact rows for this install. Refresh artifacts to re-read them.</div>`
    );
  }
  const found = artifacts.filter(row => row?.exists).length;
  const warningCount = artifacts.reduce((total, row) => total + (Array.isArray(row?.warnings) ? row.warnings.length : 0), 0);
  const rowsHtml = artifacts.map(row => {
    const warnings = Array.isArray(row?.warnings) && row.warnings.length
      ? ` warnings: ${row.warnings.map(value => escapeHtml(value)).join(", ")}`
      : "";
    // An artifact that carries a probe-wave receipt prints it in operator terms, so the abandoned
    // fetches and any unclosed client are readable here instead of inside the artifact. The receipt
    // may carry no finish time; the artifact row's own modification time is the fallback.
    const probeLifecycle = formatProbeLifecycleReceipt(
      row?.probeLifecycle || {},
      row?.modifiedAt || ""
    );
    // The page-fetch receipt prints in operator terms too, so an abandoned directory/web-search
    // fetch is readable here instead of inside the tens-of-MB artifact it was summarized from.
    const pageFetchLifecycle = formatPageFetchLifecycleReceipt(row?.pageFetchLifecycle || {});
    const artifactModifiedAt = row?.modifiedAt ? formatDateTime(row.modifiedAt) : "";
    return `
      <tr>
        <td class="admin-ops-audit-artifacts-artifact-cell">
          <span class="admin-ops-audit-artifacts-name">${escapeHtml(row?.name || "artifact")}</span>
          <span class="admin-ops-audit-artifacts-meta">
            <span class="admin-ops-audit-artifacts-presence ${row?.exists ? "present" : "missing"}">${row?.exists ? "present" : "missing"}</span>
            <span>${Number(row?.sizeBytes || 0).toLocaleString()} B</span>
            ${artifactModifiedAt ? `<span title="Modified ${escapeHtml(row?.modifiedAt || "")}">Modified ${escapeHtml(artifactModifiedAt)}</span>` : ""}
          </span>
          ${(row?.pathDisplay || row?.relativePath) ? `<span class="admin-ops-audit-artifacts-path">${escapeHtml(row?.pathDisplay || row?.relativePath || "")}</span>` : ""}
        </td>
        <td class="admin-ops-audit-artifacts-summary-cell">${escapeHtml(formatArtifactSummary(row?.summary || {}))}${warnings}</td>
        <td class="admin-ops-audit-artifacts-probe-cell">${probeLifecycle || "-"}</td>
        <td class="admin-ops-audit-artifacts-page-fetch-cell">${pageFetchLifecycle || "-"}</td>
      </tr>
    `;
  }).join("");
  return formatAuditArtifactsDisclosure(
    `${found.toLocaleString()}/${artifacts.length.toLocaleString()} present, ${warningCount.toLocaleString()} warnings`,
    `
        <div class="admin-table-shell">
          <table class="admin-table admin-ops-audit-artifacts-table">
            <colgroup>
              <col class="admin-ops-audit-artifacts-col-artifact">
              <col>
              <col class="admin-ops-audit-artifacts-col-probe">
              <col class="admin-ops-audit-artifacts-col-page-fetch">
            </colgroup>
            <thead>
              <tr><th>Name</th><th>Summary</th><th>Probe lifecycle</th><th>Page fetch lifecycle</th></tr>
            </thead>
            <tbody>${rowsHtml}</tbody>
          </table>
        </div>
    `
  );
}

/**
 * Render the audit-artifact lifecycle table into its own container.
 *
 * A null payload renders the "not loaded yet" state rather than an empty surface or a
 * false "nothing there": the surface loads once by itself, and the state has to stay
 * readable until that answer arrives.
 *
 * @param {HTMLElement|null|undefined} el
 * @param {Object|null|undefined} payload `/ops/discovery-audit-artifacts`
 * @param {Object} [options]
 */
export function renderAdminOpsAuditArtifacts(el, payload, options = {}) {
  if (!el) return;
  const safePayload = payload && typeof payload === "object" && !Array.isArray(payload) ? payload : null;
  const canPatchInPlace = Boolean(el.dataset);
  const signature = stableOpsSignature({ payload: safePayload });
  if (canPatchInPlace && el.dataset.opsAuditArtifactsSig === signature) return;
  if (canPatchInPlace) el.dataset.opsAuditArtifactsSig = signature;
  // The disclosure is the operator's own state: a refresh repaints the rows without
  // collapsing the table they opened it to read.
  const wasOpen = el.querySelector?.("details.admin-ops-audit-artifacts-details")?.open === true;
  el.innerHTML = formatDiscoveryAuditArtifacts(safePayload);
  const details = el.querySelector?.("details.admin-ops-audit-artifacts-details");
  if (details && wasOpen) details.open = true;
  const onRefresh = options?.onRefreshAuditArtifacts;
  if (typeof onRefresh === "function") {
    el.querySelectorAll('[data-action="refresh-discovery-audit-artifacts"]').forEach(button => {
      button.addEventListener("click", event => {
        // A control inside a summary would otherwise toggle the disclosure around it.
        event?.preventDefault?.();
        event?.stopPropagation?.();
        if (details) details.open = true;
        onRefresh();
      });
    });
  }
}
