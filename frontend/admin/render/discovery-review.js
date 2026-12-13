import { escapeHtml } from "../../shared/ui/index.js";

function formatCompactNumber(value) {
  const number = Number(value || 0);
  return Number.isFinite(number) ? number.toLocaleString() : "0";
}

function renderCandidateReviewRows(rows, limit = 5) {
  if (!Array.isArray(rows) || rows.length === 0) {
    return '<div class="no-results">No candidates in this lane.</div>';
  }
  return rows.slice(0, Math.max(1, limit)).map(row => {
    const name = escapeHtml(String(row?.name || row?.sourceIdentity || "Unnamed source"));
    const recommendation = escapeHtml(String(row?.promotionRecommendation || "review").replaceAll("_", " "));
    const provider = row?.providerFamily ? ` · ${escapeHtml(String(row.providerFamily))}` : "";
    const error = row?.lastProbeError ? ` · ${escapeHtml(String(row.lastProbeError))}` : "";
    return `
      <div class="admin-source-review-row">
        <strong>${name}</strong>
        <span>${escapeHtml(String(row?.adapter || "unknown"))}${provider}</span>
        <span>${formatCompactNumber(row?.jobsFound)} jobs · score ${formatCompactNumber(row?.rankScore)} · ${recommendation}${error}</span>
      </div>
    `;
  }).join("");
}

function renderProviderMigrationRows(rows, limit = 5) {
  if (!Array.isArray(rows) || rows.length === 0) {
    return '<div class="no-results">No candidates in this lane.</div>';
  }
  return rows.slice(0, Math.max(1, limit)).map(row => {
    const name = escapeHtml(String(row?.name || row?.sourceIdentity || "Unnamed source"));
    const provider = row?.detectedProviderFamily
      ? ` &middot; ${escapeHtml(String(row.detectedProviderFamily))}`
      : "";
    const action = escapeHtml(String(row?.recommendedAction || "review").replaceAll("_", " "));
    const existing = row?.existingProviderSourceState
      ? ` &middot; ${escapeHtml(String(row.existingProviderSourceState))}`
      : "";
    return `
      <div class="admin-source-review-row">
        <strong>${name}</strong>
        <span>${escapeHtml(String(row?.currentAdapter || row?.adapter || "unknown"))}${provider}${existing}</span>
        <span>confidence ${formatCompactNumber(row?.migrationConfidence)} &middot; ${action}</span>
      </div>
    `;
  }).join("");
}

function renderReviewLaneDetails(title, rows, renderRows, { open = false, laneKey = "", limit = 5, expandableLanes = false } = {}) {
  const count = Array.isArray(rows) ? rows.length : 0;
  if (!count) {
    return `
      <details class="admin-source-review-lane-details"${open ? " open" : ""}>
        <summary>
          <span>${escapeHtml(title)}</span>
          <span class="muted">0 shown</span>
        </summary>
        <div class="admin-source-review-lane-body">
          ${renderRows(rows)}
        </div>
      </details>
    `;
  }
  // ponytail: per-lane +10 expansion kept in panel dataset; server caps lanes anyway
  const shown = Math.min(count, Math.max(1, limit));
  const moreButton = shown < count && laneKey && expandableLanes
    ? `
      <button
        type="button"
        class="btn back-btn admin-discovery-lane-more-btn"
        data-discovery-lane-key="${escapeHtml(laneKey)}"
      >Show 10 more (${(count - shown).toLocaleString()} left)</button>
    `
    : "";
  return `
    <details class="admin-source-review-lane-details"${open ? " open" : ""}>
      <summary>
        <span>${escapeHtml(title)}</span>
        <span class="muted">showing ${shown.toLocaleString()} of ${count.toLocaleString()}</span>
      </summary>
      <div class="admin-source-review-lane-body">
        ${renderRows(rows, limit)}
        ${moreButton}
      </div>
    </details>
  `;
}

export function renderDiscoveryCandidateReviewHtml(candidateReview, options = {}) {
  const review = candidateReview && typeof candidateReview === "object" && !Array.isArray(candidateReview)
    ? candidateReview
    : {};
  const total = Number(review.totalCandidates || 0);
  if (!total) {
    return options?.showEmpty
      ? '<div class="no-results">No discovery review evidence loaded yet.</div>'
      : "";
  }
  const lanes = [
    ["Top candidates", review.topCandidates],
    ["Provider-backed", review.providerBackedCandidates],
    ["Jobs found", review.candidatesWithJobs],
    ["Duplicates", review.duplicateCandidates],
    ["Hidden/deferred", review.hiddenOrDeferredCandidates],
    ["Needs browser probe", review.needsBrowserProbeCandidates],
    ["Likely reject/noise", review.likelyRejectCandidates]
  ];
  const laneLimits = options?.laneLimits && typeof options.laneLimits === "object" ? options.laneLimits : {};
  const laneLimit = key => Number(laneLimits[key] || 5);
  const counts = review.recommendationCounts && typeof review.recommendationCounts === "object"
    ? Object.entries(review.recommendationCounts)
      .map(([key, value]) => `${escapeHtml(String(key).replaceAll("_", " "))}: ${formatCompactNumber(value)}`)
      .join(" · ")
    : "";
  const migration = review.providerMigration && typeof review.providerMigration === "object" && !Array.isArray(review.providerMigration)
    ? review.providerMigration
    : {};
  const migrationTotal = Number(migration.totalCandidates || 0);
  const migrationLanes = [
    ["Staged provider candidates", migration.stagedProviderCandidates],
    ["Provider migration candidates", migration.providerMigrationCandidates],
    ["Already covered by provider", migration.alreadyCoveredByProvider],
    ["Add provider source candidates", migration.addProviderSourceCandidates],
    ["Unsupported provider candidates", migration.unsupportedProviderCandidates],
    ["Needs probe", migration.needsProbeCandidates],
    ["Keep static / insufficient evidence", migration.keepStaticOrInsufficientEvidence]
  ];
  return `
    <section class="admin-source-review-panel" aria-label="Discovery candidate review quality">
      <h4>Discovery Review Quality</h4>
      <p class="muted">Candidates ${formatCompactNumber(total)}${counts ? ` · ${counts}` : ""}</p>
      <div class="admin-source-review-disclosures">
        ${lanes.map(([title, rows], index) => renderReviewLaneDetails(
          title,
          rows,
          renderCandidateReviewRows,
          {
            open: index === 0,
            laneKey: `lane-${index}`,
            limit: laneLimit(`lane-${index}`),
            expandableLanes: options?.expandableLanes === true
          }
        )).join("")}
      </div>
      ${migrationTotal ? `
        <details class="admin-source-review-section-details">
          <summary>
            <span>Provider Migration Advisory</span>
            <span class="muted">${formatCompactNumber(migrationTotal)} candidates</span>
          </summary>
          <p class="muted">Read-only migration evidence for ${formatCompactNumber(migrationTotal)} candidates.</p>
          <div class="admin-source-review-disclosures">
            ${migrationLanes.map(([title, rows], index) => renderReviewLaneDetails(
              title,
              rows,
              renderProviderMigrationRows,
              {
                laneKey: `mig-${index}`,
                limit: laneLimit(`mig-${index}`),
                expandableLanes: options?.expandableLanes === true
              }
            )).join("")}
          </div>
        </details>
      ` : ""}
    </section>
  `;
}
