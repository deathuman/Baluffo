import { escapeHtml, tooltipAttrs } from "../../shared/ui/index.js";
import { ACTION_CENTER_ICONS } from "./action-center.js";

const SOURCE_QUALITY_TONE_CLASS = {
  good: "healthy",
  watch: "warning",
  weak: "critical",
  dead: "critical"
};

// The source-ID affordance used to render a literal ASCII `i` in a 14px circle —
// the last ASCII glyph on the page, where every other icon is a monochrome inline
// SVG. Same `viewBox`/`currentColor` contract as the Action Center's icons, so it
// inherits the theme without per-theme overrides.
function infoGlyphHtml() {
  return `<svg class="admin-source-id-glyph" viewBox="0 0 24 24" width="16" height="16" aria-hidden="true" focusable="false"><path fill="currentColor" d="${ACTION_CENTER_ICONS.info}" /></svg>`;
}

function formatSourceEvidence(row) {
  const ev = row?.probeEvidence && typeof row.probeEvidence === "object" ? row.probeEvidence : null;
  if (!ev) return null;
  const jobs = ev.jobsFound == null ? null : Number(ev.jobsFound);
  const source = [ev.source || "unknown", ev.sourceDetail].filter(Boolean).join(": ");
  const attemptLabel = { probe: "Probe", check: "Check" }[ev.attemptKind] || "Fetch";
  const when = ev.lastAttemptAt
    ? `${attemptLabel} ${String(ev.lastAttemptAt).slice(0, 16).replace("T", " ")}`
    : "Probe time unknown";
  const postingText = Number.isFinite(jobs)
    ? `Last evidence: ${jobs.toLocaleString()} postings`
    : ev.neverFetched
      ? null
      : "Posting count not recorded";
  const parts = ev.neverFetched
    ? ["Never fetched"]
    : [when, ev.status && String(ev.status).toUpperCase(), postingText];
  if (ev.error) parts.push(String(ev.error));
  parts.push(source);
  return {
    neverFetched: Boolean(ev.neverFetched),
    text: parts.filter(Boolean).join(" · ")
  };
}

export function renderSourcesTableHtml(
  rows,
  mode,
  formatSourceJobsFound,
  resolveSourceStatus,
  resolveSourceApprovalStatus,
  options = {}
) {
  if (!Array.isArray(rows) || rows.length === 0) {
    const emptyText = mode === "pending"
      ? "No pending sources."
      : mode === "rejected"
        ? "No rejected sources."
        : "No active sources.";
    return `<div class="no-results">${emptyText}</div>`;
  }
  const isPending = mode === "pending";
  const isRejected = mode === "rejected";
  const isActive = mode === "active";
  const leadHeader = "Select";
  const rowHeightPx = Math.max(1, Number(options?.rowHeightPx || 52));
  const virtual = Boolean(options?.virtual);
  const totalRows = rows.length;
  const startIndex = virtual
    ? Math.min(Math.max(0, Number(options?.startIndex || 0)), Math.max(0, totalRows - 1))
    : 0;
  const requestedEndIndex = virtual
    ? Number(options?.endIndex || totalRows)
    : totalRows;
  const endIndex = virtual
    ? Math.min(totalRows, Math.max(startIndex + 1, requestedEndIndex))
    : totalRows;
  const visibleRows = virtual ? rows.slice(startIndex, endIndex) : rows;
  const loadedSourceIds = new Set(rows.map(row => row?.id).filter(Boolean));
  const topSpacerHeight = virtual ? startIndex * rowHeightPx : 0;
  const bottomSpacerHeight = virtual ? Math.max(0, totalRows - endIndex) * rowHeightPx : 0;
  const selectedSourceKeys = options?.selectedSourceKeys instanceof Set
    ? options.selectedSourceKeys
    : new Set(Array.isArray(options?.selectedSourceKeys) ? options.selectedSourceKeys : []);
  const selectedSourceIds = options?.selectedSourceIds instanceof Set
    ? options.selectedSourceIds
    : new Set(Array.isArray(options?.selectedSourceIds) ? options.selectedSourceIds : []);

  function buildSourceStatusTitle(row, normalizedStatus, statusErrorDetail) {
    if (normalizedStatus === "error" && statusErrorDetail) {
      return tooltipAttrs(`Error: ${statusErrorDetail}`);
    }
    if (normalizedStatus === "warning") {
      const warningReason = String(
        row?.warningReason
        || row?._lastWarning
        || row?.lastWarning
        || row?.warning
        || ""
      ).trim();
      if (warningReason) {
        return tooltipAttrs(`Warning: ${warningReason}`);
      }
      if (statusErrorDetail) {
        return tooltipAttrs(`Warning: ${statusErrorDetail}`);
      }
      if (String(row?.lastProbedAt || "").trim()) {
        return tooltipAttrs("Warning: source was probed, but no confirmed healthy check result is available yet.");
      }
      return tooltipAttrs("Warning: source needs review, but no detailed warning reason was recorded.");
    }
    if (normalizedStatus === "not_run" || normalizedStatus === "n/a") {
      return tooltipAttrs("Not run yet: no source check or fetch result has been recorded.");
    }
    if (normalizedStatus !== "excluded") {
      return "";
    }
    const reason = String(
      row?.exclusionReason
      || row?._lastError
      || row?.error
      || row?.cacheDecision
      || ""
    ).trim();
    if (!reason) {
      return "";
    }
    return tooltipAttrs(`Excluded: ${reason}`);
  }

  return `
    <div class="jobs-table-header">
      <div class="admin-row-header admin-source-row-header">
        <div>${leadHeader}</div>
        <div>Name</div>
        <div>Adapter</div>
        <div>URL</div>
        <div>Status</div>
        <div>Jobs</div>
        <div>Approval</div>
      </div>
    </div>
    <div class="jobs-table-body admin-source-table-body" data-source-mode="${escapeHtml(mode)}" data-total-rows="${totalRows}"${virtual ? ` data-virtualized="true" data-window-start="${startIndex}" data-window-end="${endIndex}"` : ""}>
      ${virtual && topSpacerHeight > 0 ? `<div class="admin-source-virtual-spacer" style="height: ${topSpacerHeight}px;"></div>` : ""}
      ${visibleRows.map((row, visibleIndex) => {
        const rowIndex = startIndex + visibleIndex;
        const sourceIdRaw = String(row.id || "").trim();
        const sourceId = escapeHtml(sourceIdRaw);
        const sourceUrlRaw = String(
          row.listing_url
          || row.api_url
          || row.feed_url
          || row.board_url
          || (Array.isArray(row.pages) ? (row.pages[0] || "") : "")
          || ""
        );
        const name = escapeHtml(String(row.name || ""));
        const evidence = formatSourceEvidence(row);
        const evidenceHtml = evidence
          ? `<span class="admin-source-evidence${evidence.neverFetched ? " is-never" : ""}">${escapeHtml(evidence.text)}</span>`
          : "";
        const adapter = escapeHtml(String(row.adapter || ""));
        // No Studio cell: the registry always appends the studio as the Name's
        // trailing "(Source)" parenthetical, so the value was printed twice on
        // every row (measured: 524/525 rows contain their studio verbatim). The URL
        // took the freed track — it is the only field that distinguishes the
        // near-duplicate rows (e.g. one studio listed five times across
        // /careers, /jobs, /join-us), and it was previously reachable only from a
        // hover tooltip.
        const resolvedStatus = typeof resolveSourceStatus === "function"
          ? resolveSourceStatus(row)
          : String(row._lastStatus || row.status || "not_run");
        const normalizedStatus = String(resolvedStatus || "").toLowerCase();
        const statusLabel = normalizedStatus === "not_run" || normalizedStatus === "n/a"
          ? "not run yet"
          : String(resolvedStatus || "not run yet");
        const status = escapeHtml(statusLabel);
        const statusErrorDetail = String(row?._lastError || row?.lastProbeError || row?.error || "").trim();
        const statusTitle = buildSourceStatusTitle(row, normalizedStatus, statusErrorDetail);
        const statusClass = normalizedStatus === "error"
          ? "critical"
          : normalizedStatus === "excluded"
            ? "warning"
            : normalizedStatus === "warning" || normalizedStatus === "not_run" || normalizedStatus === "n/a"
              ? "warning"
              : "healthy";
        const qualityBand = String(row?.qualityBand || "").trim().toLowerCase();
        const qualityScore = Number(row?.qualityScore);
        const qualityReasons = Array.isArray(row?.qualityReasons)
          ? row.qualityReasons.map(value => String(value || "").trim()).filter(Boolean)
          : [];
        const qualityUpdatedAt = String(row?.qualityUpdatedAt || "").trim();
        const qualityBandClass = ["good", "watch", "weak", "dead"].includes(qualityBand)
          ? qualityBand
          : "watch";
        const qualityToneClass = SOURCE_QUALITY_TONE_CLASS[qualityBandClass] || "warning";
        const qualityTitle = [
          qualityReasons.join("; "),
          qualityUpdatedAt ? `Updated ${qualityUpdatedAt}` : ""
        ].filter(Boolean).join(" · ");
        const qualityHtml = qualityBand && Number.isFinite(qualityScore)
          ? `<span class="admin-status-chip admin-source-quality-chip ${qualityBandClass} ${qualityToneClass}"${tooltipAttrs(`Source quality ${qualityScore}/100 (${qualityBand})${qualityTitle ? `: ${qualityTitle}` : ""}`)}>Quality ${escapeHtml(String(qualityScore))} · ${escapeHtml(qualityBand)}</span>`
          : "";
        const jobsFound = formatSourceJobsFound(row);
        const approvalStatus = typeof resolveSourceApprovalStatus === "function"
          ? resolveSourceApprovalStatus(row, mode)
          : null;
        const approvalBlocked = row?.approvalBlocked === true || row?.approvalBlockReason === "exact_duplicate";
        const approvalLabel = escapeHtml(
          approvalBlocked
            ? "Exact duplicate (blocked)"
            : String(approvalStatus?.label || "")
        );
        const approvalTone = approvalBlocked
          ? "critical"
          : String(approvalStatus?.tone || "warning").toLowerCase();
        const approvalClass = approvalTone === "critical"
          ? "critical"
          : approvalTone === "healthy"
            ? "healthy"
            : "warning";
        const approvalTitleRaw = String(
          approvalBlocked
            ? `Exact duplicate of ${String(row?.exactDuplicateOfSourceId || "an existing source")}; approval is blocked by rule 4.`
            : approvalStatus?.title || approvalStatus?.label || ""
        ).trim();
        const approvalTitle = tooltipAttrs(approvalTitleRaw);
        const chain = row?.duplicateChain
          && typeof row.duplicateChain === "object"
          && !Array.isArray(row.duplicateChain)
          ? row.duplicateChain
          : null;
        const chainMembers = Array.isArray(chain?.members) ? chain.members : [];
        const chainOtherNames = chainMembers
          .filter(member => String(member?.id || "") !== sourceIdRaw)
          .map(member => String(member?.name || member?.id || ""))
          .filter(Boolean);
        const chainSignalLabel = String(chain?.signal || "").replaceAll("_", " ");
        const countValue = value => Number.isFinite(Number(value)) ? Number(value) : null;
        const chainMemberCount = Math.max(1, countValue(chain?.memberCount) || chainMembers.length);
        const chainApprovableCount = countValue(chain?.approvableMemberCount) ?? chainMemberCount;
        const chainLineHtml = chain
          ? `<span class="admin-source-chain-line" title="${escapeHtml(`${chainSignalLabel}: ${chainOtherNames.join("; ")}`)}">Chain: ${escapeHtml(chainOtherNames.join(" · ") || "this row")} — ${escapeHtml(chainSignalLabel)}</span>`
          : "";
        const isLoadedMember = member => loadedSourceIds.has(member?.id);
        const chainLeader = chainMembers.find(member => member?.exactDuplicate !== true && isLoadedMember(member))
          || chainMembers.find(isLoadedMember)
          || chainMembers.find(member => member?.exactDuplicate !== true)
          || chainMembers[0];
        const isChainLeader = Boolean(chain && chainLeader?.id === sourceIdRaw);
        const chainId = escapeHtml(String(chain?.chainId || ""));
        const chainButtons = [];
        if (isPending && isChainLeader) {
          if (!approvalBlocked && chainApprovableCount > 0) {
            chainButtons.push(`<button type="button" class="admin-source-chain-btn" data-ui="source-chain-approve" data-chain-id="${chainId}">Approve chain (${chainApprovableCount})</button>`);
          }
          chainButtons.push(`<button type="button" class="admin-source-chain-btn is-reject" data-ui="source-chain-reject" data-chain-id="${chainId}">Reject chain (${chainMemberCount})</button>`);
        }
        if (isPending && approvalBlocked) {
          chainButtons.push(`<button type="button" class="admin-source-chain-btn is-reject" data-ui="source-reject-exact" data-source-id="${sourceId}">Reject duplicate</button>`);
        }
        const chainActionsHtml = chainButtons.length
          ? `<span class="admin-source-chain-actions">${chainButtons.join("")}</span>`
          : "";
        const sourceUrl = escapeHtml(sourceUrlRaw);
        const selectedKey = sourceIdRaw || `|${sourceUrlRaw}`;
        const checkedAttr = !approvalBlocked && (
          selectedSourceKeys.has(selectedKey) || (sourceIdRaw && selectedSourceIds.has(sourceIdRaw))
        )
          ? " checked"
          : "";
        const sourceIdTitle = sourceIdRaw || "missing source id";
        const sourceIdAria = escapeHtml(`Source ID: ${sourceIdRaw || "missing source id"}`);
        const idIconHtml = `<span class="admin-source-id-inline"${tooltipAttrs(sourceIdTitle)} aria-label="${sourceIdAria}" tabindex="0" role="img">${infoGlyphHtml()}</span>`;
        const blockedAttrs = approvalBlocked
          ? ' disabled aria-disabled="true" data-approval-blocked="1"'
          : "";
        const leadCell = isPending
          ? `<span class="admin-select-cell-inner"><input type="checkbox" class="pending-source-checkbox" data-ui="source-checkbox" data-source-id="${sourceId}" data-source-url="${sourceUrl}" data-source-row-index="${rowIndex}"${checkedAttr}${blockedAttrs}>${idIconHtml}</span>`
          : isRejected
            ? `<span class="admin-select-cell-inner"><input type="checkbox" class="rejected-source-checkbox" data-ui="source-checkbox" data-source-id="${sourceId}" data-source-url="${sourceUrl}" data-source-row-index="${rowIndex}"${checkedAttr}>${idIconHtml}</span>`
            : isActive
              ? `<span class="admin-select-cell-inner"><input type="checkbox" class="active-source-checkbox" data-ui="source-checkbox" data-source-id="${sourceId}" data-source-url="${sourceUrl}" data-source-row-index="${rowIndex}"${checkedAttr}>${idIconHtml}</span>`
              : `<span class="muted">N/A</span>`;
        return `
          <div class="admin-user-row admin-source-row" data-source-row-index="${rowIndex}">
            <div class="admin-cell" data-label="${leadHeader}">${leadCell}</div>
            <div class="admin-cell admin-source-name-cell" data-label="Name"><span class="admin-source-name-text">${name}</span>${evidenceHtml}</div>
            <div class="admin-cell" data-label="Adapter">${adapter}</div>
            <div class="admin-cell admin-source-url-cell" data-label="URL"><span class="admin-uid"${tooltipAttrs(sourceUrlRaw)}>${sourceUrl || "—"}</span></div>
            <div class="admin-cell admin-source-status-cell" data-label="Status"><span class="admin-source-status-stack"><span class="admin-status-chip ${statusClass}"${statusTitle}>${status}</span>${qualityHtml}</span></div>
            <div class="admin-cell" data-label="Jobs">${jobsFound}</div>
            <div class="admin-cell admin-source-approval-cell" data-label="Approval"><span class="admin-status-chip ${approvalClass}"${approvalTitle}>${approvalLabel}</span>${chainLineHtml}${chainActionsHtml}</div>
          </div>
        `;
      }).join("")}
      ${virtual && bottomSpacerHeight > 0 ? `<div class="admin-source-virtual-spacer" style="height: ${bottomSpacerHeight}px;"></div>` : ""}
    </div>
  `;
}
