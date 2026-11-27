/**
 * Admin Ops summary rendering — the audit-artifact lifecycle table.
 *
 * This table is its own surface: it stays outside the Fetcher Diagnostics
 * disclosure so a receipt read is not buried under run diagnostics. The four
 * fixed columns are the compact variant of the lifecycle cards in the KPI grid.
 *
 * @module ops-summary-sections
 */

import { escapeHtml } from "../../shared/ui/index.js";
import { formatDateTime } from "./ops-shared.js";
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

function formatDiscoveryAuditArtifacts(payload = {}) {
  const artifacts = Array.isArray(payload?.artifacts) ? payload.artifacts : [];
  if (!artifacts.length) {
    return `
      <div class="admin-ops-schedule-item admin-ops-full-row">
        <strong>Discovery audit artifacts</strong>: no artifact diagnostics loaded.
        <button type="button" class="btn clear-filters-btn" data-action="refresh-discovery-audit-artifacts">Refresh artifacts</button>
      </div>
    `;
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
      row?.modifiedAt || "",
      { compact: true }
    );
    // The page-fetch receipt prints in operator terms too, so an abandoned directory/web-search
    // fetch is readable here instead of inside the tens-of-MB artifact it was summarized from.
    const pageFetchLifecycle = formatPageFetchLifecycleReceipt(
      row?.pageFetchLifecycle || {},
      { compact: true }
    );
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
  return `
    <div class="admin-ops-schedule-item admin-ops-full-row">
      <strong>Discovery audit artifacts</strong>: ${found.toLocaleString()}/${artifacts.length.toLocaleString()} present, ${warningCount.toLocaleString()} warnings.
      <button type="button" class="btn clear-filters-btn" data-action="refresh-discovery-audit-artifacts">Refresh artifacts</button>
    </div>
    <div class="admin-table-shell admin-ops-full-row">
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
  `;
}

export { formatDiscoveryAuditArtifacts };
