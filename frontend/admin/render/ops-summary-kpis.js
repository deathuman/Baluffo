/**
 * Admin Ops summary rendering — ops alert banners, KPI cards, and registry/sync diagnostics.
 *
 * Split out of ``ops-summary.js``; that module stays the thin coordinator
 * owning the five public render entrypoints.
 *
 * @module ops-summary-kpis
 */

import {
  formatDateTime,
  stableOpsSignature
} from "./ops-shared.js";
import {
  escapeHtml,
  tooltipAttrs
} from "../../shared/ui/index.js";
import { formatDedupReviewStateSummary } from "./ops-summary-dedup.js";
import { hasOwnField, formatOptionalDuration, formatOptionalNumber, formatOptionalPercent, formatOptionalText, formatPendingField, formatPageFetchLifecycleReceipt, formatProbeLifecycleReceipt } from "./ops-summary-fields.js";

function formatRegistryCountBasis(summary) {
  const basis = String(summary?.countBasis || "").toLowerCase();
  if (summary?.summaryExact === true || basis === "normalized") {
    return "normalized counts";
  }
  if (summary?.summaryExact === false || basis === "storage") {
    return "storage snapshot counts";
  }
  return "registry counts";
}

// Alerts the Action Center owns. It is the page's single place for fetch and
// storage health: it renders the same conditions as signal rows with the age
// spelled out and its own Review / Run fetcher / Dismiss actions, so repeating
// them here printed one fact in two visual languages. Ops keeps only its own
// alert, `pipeline_never_run`.
//
// Suppression is at render time because `state.latestOpsHealthCache` is the
// authoritative record other code reads; a lightweight summary poll must not
// downgrade it. The last two ids come only from `/ops/fetch-kpis`, which the
// history-only dashboard summary cannot see, so before this a fetch-KPI poll
// painted the banner and the next dashboard poll erased it.
const ACTION_CENTER_OWNED_ALERT_IDS = new Set([
  "stale_fetch",
  "fetch_never_run",
  "browser_fallback_health",
  "storage_unhealthy"
]);

function renderAdminOpsAlerts(alertsEl, alerts, handlers = {}) {
  if (!alertsEl) return;
  const canPatchInPlace = Boolean(alertsEl && alertsEl.dataset);
  const incoming = Array.isArray(alerts) ? alerts : [];
  const rows = incoming.filter(
    alert => !ACTION_CENTER_OWNED_ALERT_IDS.has(String(alert?.id || ""))
  );
  // The signature is computed over the *filtered* rows, so a change that only
  // affects a suppressed alert does not force a repaint, and — more importantly —
  // the patch-in-place early return can never leave a stale banner up when the
  // visible set changes.
  const signature = stableOpsSignature(rows.map(alert => ({
    id: String(alert?.id || ""),
    severity: String(alert?.severity || ""),
    message: String(alert?.message || ""),
    dismissible: alert?.dismissible !== false
  })));
  if (canPatchInPlace && alertsEl.dataset.opsAlertsSig === signature) return;
  if (canPatchInPlace) alertsEl.dataset.opsAlertsSig = signature;
  if (!rows.length) {
    alertsEl.innerHTML = "";
    return;
  }
  alertsEl.innerHTML = rows.map(alert => {
    const id = escapeHtml(String(alert?.id || ""));
    const severity = String(alert?.severity || "warning").toLowerCase();
    const cls = severity === "critical" ? "critical" : "warning";
    const dismissible = alert?.dismissible !== false;
    return `
      <div class="admin-alert-banner ${cls}" data-alert-id="${id}">
        <div class="admin-alert-message">${escapeHtml(String(alert?.message || id))}</div>
        ${dismissible
          ? `<button class="btn back-btn admin-alert-ack-btn" data-ui="admin-alert-ack-btn" data-alert-id="${id}" ${tooltipAttrs("Dismiss this operations alert.")}>Dismiss</button>`
          : ""}
      </div>
    `;
  }).join("");

  alertsEl.querySelectorAll(".admin-alert-ack-btn").forEach(btn => {
    btn.addEventListener("click", () => {
      if (typeof handlers.onAck === "function") {
        handlers.onAck(String(btn.dataset.alertId || ""));
      }
    });
  });
}

function formatBuildDetail(options = {}) {
  const commit = String(options?.buildCommit || "").trim();
  const builtAt = String(options?.buildAt || "").trim();
  return [commit ? commit.slice(0, 8) : "", builtAt].filter(Boolean).join(", ");
}

function renderAdminBuildInfo(el, options = {}) {
  if (!el) return;
  const detail = formatBuildDetail(options);
  el.textContent = detail ? `Build ${detail}` : "";
  el.hidden = !detail;
}

function formatLifecycleBlock(title, body, emptyText) {
  return `
    <div class="admin-ops-schedule-item admin-ops-full-row admin-ops-lifecycle-block">
      <strong>${title}</strong>
      ${body || `<span class="muted">${emptyText}</span>`}
    </div>
  `;
}

function renderAdminOpsKpis(kpisEl, kpis, status, options = {}) {
  if (!kpisEl) return;
  const fetchKpiPendingLabel = String(options?.fetchKpiPendingLabel || "Loading latest fetch KPI...");
  const fetchKpiPendingLabels = options?.fetchKpiPendingLabels && typeof options.fetchKpiPendingLabels === "object"
    ? options.fetchKpiPendingLabels
    : {};
  const pendingLabelFor = key => String(fetchKpiPendingLabels[key] || fetchKpiPendingLabel);
  const canPatchInPlace = Boolean(kpisEl && kpisEl.dataset);
  const signature = stableOpsSignature({
    status: String(status || ""),
    fetchKpiPendingLabel,
    fetchKpiPendingLabels,
    sevenDayFetchSuccessRate: hasOwnField(kpis, "sevenDayFetchSuccessRate") ? kpis?.sevenDayFetchSuccessRate : "__pending__",
    failedSourceRatioLatest: hasOwnField(kpis, "failedSourceRatioLatest") ? kpis?.failedSourceRatioLatest : "__pending__",
    pendingSourcesCount: hasOwnField(kpis, "pendingSourcesCount") ? kpis?.pendingSourcesCount : (hasOwnField(kpis, "pendingApprovalsCount") ? kpis?.pendingApprovalsCount : "__pending__"),
    medianFetchDurationMs7d: hasOwnField(kpis, "medianFetchDurationMs7d") ? kpis?.medianFetchDurationMs7d : "__pending__",
    p90FetchDurationMs7d: hasOwnField(kpis, "p90FetchDurationMs7d") ? kpis?.p90FetchDurationMs7d : "__pending__",
    fetchDurationSampleCount7d: hasOwnField(kpis, "fetchDurationSampleCount7d") ? kpis?.fetchDurationSampleCount7d : "__pending__",
    lastSuccessfulFetchAge: hasOwnField(kpis, "lastSuccessfulFetchAge") ? String(kpis?.lastSuccessfulFetchAge || "") : "__pending__",
    registrySync: kpis?.registrySync || {},
    providerCoverage: kpis?.providerCoverage || {},
    dedupReviewState: kpis?.dedupReviewState || {},
    probeLifecycle: kpis?.probeLifecycle || {},
    pageFetchLifecycle: kpis?.pageFetchLifecycle || {}
  });
  if (canPatchInPlace && kpisEl.dataset.opsKpisSig === signature) return;
  if (canPatchInPlace) kpisEl.dataset.opsKpisSig = signature;
  const registrySync = kpis?.registrySync && typeof kpis.registrySync === "object"
    ? kpis.registrySync
    : {};
  const providerCoverage = kpis?.providerCoverage && typeof kpis.providerCoverage === "object"
    ? kpis.providerCoverage
    : {};
  const dedupReviewState = kpis?.dedupReviewState && typeof kpis.dedupReviewState === "object"
    ? kpis.dedupReviewState
    : {};
  const probeLifecycle = kpis?.probeLifecycle && typeof kpis.probeLifecycle === "object"
    ? kpis.probeLifecycle
    : {};
  const probeLifecycleReceipt = formatProbeLifecycleReceipt(probeLifecycle);
  // A receipt the operator can act on is the point of the row, so an absent one says so rather than
  // rendering an empty line: only a GameDevMap audit that ran a probe wave publishes one at all.
  const probeLifecycleHtml = formatLifecycleBlock(
    "Probe lifecycle",
    probeLifecycleReceipt,
    "no probe-wave receipt published by the latest GameDevMap audit yet"
  );
  const pageFetchLifecycle = kpis?.pageFetchLifecycle && typeof kpis.pageFetchLifecycle === "object"
    ? kpis.pageFetchLifecycle
    : {};
  const pageFetchLifecycleReceipt = formatPageFetchLifecycleReceipt(pageFetchLifecycle);
  // Same reasoning as the probe receipt above, and the two are rendered as separate rows: they
  // answer different questions, and a run that published one but not the other must say so.
  const pageFetchLifecycleHtml = formatLifecycleBlock(
    "Page fetch lifecycle",
    pageFetchLifecycleReceipt,
    "no page-fetch receipt published by a directory or web-search audit yet"
  );
  const statusClass = status === "critical" ? "critical" : status === "warning" ? "warning" : "healthy";
  const pendingSourcesKpis = hasOwnField(kpis, "pendingSourcesCount")
    ? kpis
    : { ...(kpis || {}), pendingSourcesCount: kpis?.pendingApprovalsCount };
  const lastSyncAt = String(registrySync?.lastSyncAt || "");
  const lastSyncLabel = lastSyncAt ? formatDateTime(lastSyncAt) : (hasOwnField(registrySync, "lastSyncAt") ? "Never" : "Not loaded yet");
  const providerCoverageLoaded = hasOwnField(kpis, "providerCoverage");
  const dedupReviewStateLoaded = hasOwnField(kpis, "dedupReviewState");
  const providerCoverageSummary = providerCoverageLoaded
    ? `validated ${Number(providerCoverage?.statusCounts?.validated_provider || 0).toLocaleString()},
          probing ${Number((providerCoverage?.statusCounts?.probing || 0) + (providerCoverage?.statusCounts?.untested || 0)).toLocaleString()},
          failed/unstable ${Number((providerCoverage?.statusCounts?.failed_provider || 0) + (providerCoverage?.statusCounts?.unstable_provider || 0)).toLocaleString()},
          ready later ${Number((providerCoverage?.readyLaterProviders || []).length || 0).toLocaleString()}.
          Static sources are retained.`
    : "";
  const dedupReviewStateSummary = dedupReviewStateLoaded
    ? escapeHtml(formatDedupReviewStateSummary(dedupReviewState))
    : "";
  const providerCoverageHtml = providerCoverageLoaded
    ? `<div class="admin-ops-schedule-item admin-ops-full-row">
          <strong>Provider coverage</strong>:
          ${providerCoverageSummary}
        </div>`
    : "";
  const dedupReviewStateHtml = dedupReviewStateLoaded
    ? `<div class="admin-ops-schedule-item admin-ops-full-row">
          <strong>Dedup review-state</strong>: ${dedupReviewStateSummary}
        </div>`
    : "";
  const registryDiagnosticsHtml = `
    <details class="admin-ops-metrics-details admin-ops-registry-sync-details admin-ops-full-row">
      <summary>Registry and sync diagnostics</summary>
      <div class="admin-ops-metrics-details-body">
        <div class="admin-total-card">
          <div class="admin-total-label">Active Sources</div>
          <div class="admin-total-value">${formatOptionalNumber(registrySync, "activeCount")}</div>
        </div>
        <div class="admin-total-card">
          <div class="admin-total-label">Pending Review</div>
          <div class="admin-total-value">${formatOptionalNumber(registrySync, "pendingCount")}</div>
        </div>
        <div class="admin-ops-schedule-item admin-ops-full-row">
          <strong>Registry &amp; Sync</strong>:
          ${escapeHtml(formatRegistryCountBasis(registrySync))},
          hidden ${formatOptionalNumber(registrySync, "hiddenPendingCount")},
          deferred ${formatOptionalNumber(registrySync, "deferredPendingCount")},
          rejected local-only ${formatOptionalNumber(registrySync, "ignoredRejectedCount")},
          tombstones local-only ${formatOptionalNumber(registrySync, "ignoredTombstonedCount")}.
        </div>
        <div class="admin-ops-schedule-item admin-ops-full-row">
          <strong>Last sync</strong>:
          ${hasOwnField(registrySync, "lastSyncStatus") ? escapeHtml(String(registrySync?.lastSyncStatus || "never")) : formatPendingField()} @ ${escapeHtml(lastSyncLabel)};
          pull ${formatOptionalNumber(registrySync, "pulledCount")},
          push ${formatOptionalNumber(registrySync, "pushedCount")},
          conflicts ${formatOptionalNumber(registrySync, "conflictCount")},
          invalid rows ${formatOptionalNumber(registrySync, "invalidRowsCount")}.
        </div>
        ${providerCoverageHtml}
        ${dedupReviewStateHtml}
      </div>
    </details>
  `;
  // The median answers "how long will a run take"; the mean it replaced answered
  // "what does one 2.5 h run and nine fast aborts average to", which read ~50 min on the
  // live container. p90 and the sample count travel with it so the operator can see the
  // tail and how much evidence the figure rests on.
  const fetchDurationSampleCount = Number(kpis?.fetchDurationSampleCount7d);
  const fetchDurationDetail = (
    hasOwnField(kpis, "fetchDurationSampleCount7d")
    && Number.isFinite(fetchDurationSampleCount)
    && fetchDurationSampleCount > 0
  )
    ? `<div class="admin-total-detail">p90 ${formatOptionalDuration(kpis, "p90FetchDurationMs7d", { pending: "not measured" })} · ${fetchDurationSampleCount} ${fetchDurationSampleCount === 1 ? "run" : "runs"}</div>`
    : "";
  kpisEl.innerHTML = `
    <div class="admin-total-card">
      <div class="admin-total-label">Ops Status</div>
      <div class="admin-total-value"><span class="admin-status-chip ${statusClass}">${escapeHtml(status)}</span></div>
    </div>
    <div class="admin-total-card">
      <div class="admin-total-label">Last Successful Fetch</div>
      <div class="admin-total-value">${formatOptionalText(kpis, "lastSuccessfulFetchAge", { pending: pendingLabelFor("lastSuccessfulFetchAge") })}</div>
    </div>
    <div class="admin-total-card">
      <div class="admin-total-label">Fetch Success (7d)</div>
      <div class="admin-total-value">${formatOptionalPercent(kpis, "sevenDayFetchSuccessRate", { pending: pendingLabelFor("sevenDayFetchSuccessRate") })}</div>
    </div>
    <div class="admin-total-card">
      <div class="admin-total-label">Fetch Duration (7d)</div>
      <div class="admin-total-value">${formatOptionalDuration(kpis, "medianFetchDurationMs7d", { pending: pendingLabelFor("medianFetchDurationMs7d") })}</div>
      ${fetchDurationDetail}
    </div>
    <div class="admin-total-card">
      <div class="admin-total-label">Failed Source Ratio</div>
      <div class="admin-total-value">${formatOptionalPercent(kpis, "failedSourceRatioLatest", { pending: pendingLabelFor("failedSourceRatioLatest") })}</div>
    </div>
    <div class="admin-total-card">
      <div class="admin-total-label">Pending Sources</div>
      <div class="admin-total-value">${formatOptionalNumber(pendingSourcesKpis, "pendingSourcesCount")}</div>
    </div>
    ${registryDiagnosticsHtml}
    ${probeLifecycleHtml}
    ${pageFetchLifecycleHtml}
  `;
}

export { renderAdminOpsAlerts, renderAdminBuildInfo, renderAdminOpsKpis };
