import {
  renderStorageMaintenanceHtml,
  renderStorageMaintenancePreviewHtml,
  renderStorageRebuildHtml,
  renderStorageRetainedCopyHtml,
  renderStorageTablesHtml,
  renderStorageTablesMessageHtml,
  renderStorageWriteLockHtml,
  storageHoldRunName,
  storageHoldSummary,
  storageMaintenanceFollowUpScheduled,
  storageMaintenancePhaseLabel,
  storageMaintenanceRetryScheduled
} from "../render/storage-tables.js";
import {
  renderStorageDiagnosticHtml,
  STORAGE_AUDIT_IDLE_HTML
} from "../render/storage-diagnostic.js";
import { createStorageReclaimController } from "./storage-reclaim-panel.js";
import {
  downloadStorageDiagnosticJson,
  serializeStorageDiagnosticExport,
  storageDiagnosticExportFilename
} from "./storage-diagnostic-export.js";

const STORAGE_HEALTH_ROUTE = "/ops/storage-health";
const STORAGE_DIAGNOSTIC_ROUTE = "/ops/storage-diagnostic";
const STORAGE_MAINTENANCE_ROUTE = "/ops/storage-maintenance";
const STORAGE_MAINTENANCE_PREVIEW_ROUTE = "/ops/storage-maintenance/preview";
const STORAGE_REBUILD_ROUTE = "/ops/storage-rebuild";
const RUNTIME_BACKUPS_ROUTE = "/ops/backups";
const RUNTIME_BACKUP_RESTORE_ROUTE = "/ops/backups/restore";
const RUNTIME_BACKUP_RESTORE_UPLOAD_ROUTE = "/ops/backups/restore-upload";
const RUNTIME_BACKUP_DOWNLOAD_ROUTE = "/ops/backups/download";
const RUNTIME_BACKUP_RESTORE_TIMEOUT_MS = 120000;
const BACKUP_ELEMENT_IDS = {
  adminStorageBackupSelectEl: "admin-storage-backup-select",
  adminStorageBackupRefreshBtnEl: "admin-storage-backup-refresh-btn",
  adminStorageBackupRestoreBtnEl: "admin-storage-backup-restore-btn",
  adminStorageBackupDownloadBtnEl: "admin-storage-backup-download-btn",
  adminStorageBackupDownloadMetaEl: "admin-storage-backup-download-meta",
  adminStorageBackupUploadBtnEl: "admin-storage-backup-upload-btn",
  adminStorageBackupUploadInputEl: "admin-storage-backup-upload-input",
  adminStorageBackupStatusEl: "admin-storage-backup-status"
};
const DEFAULT_STORAGE_HEALTH_TIMEOUT_MS = 5000;
// The preview reads cached generation stats and bounded 200-row samples, then
// stays under the container gateway's existing 60 s heavy-route budget.
const STORAGE_MAINTENANCE_PREVIEW_TIMEOUT_MS = 45 * 1000;
const STORAGE_DIAGNOSTIC_POLL_MS = 2000;
const MAINTENANCE_POLL_FAST_MS = 3000;
const MAINTENANCE_POLL_SLOW_MS = 15000;
const MAINTENANCE_POLL_FAST_WINDOW_MS = 120000;
const MAINTENANCE_POLL_MAX_MS = 30 * 60 * 1000;
// A full current-feed rebuild copies the whole live database and can run for
// hours on a slow disk; keep the panel polling until the run reports terminal.
const REBUILD_POLL_MAX_MS = 12 * 60 * 60 * 1000;

// The summary's one result outlives the page: a reload must not bury a result the
// operator has not dismissed. localStorage is optional (private mode, Node tests),
// so every access is best-effort and the in-memory slot works without it.
const OUTCOME_STORAGE_KEY = "baluffo_storage_outcome_v1";

function readStoredOutcome() {
  try {
    const raw = globalThis.localStorage?.getItem?.(OUTCOME_STORAGE_KEY);
    if (!raw) return null;
    const value = JSON.parse(raw);
    if (typeof value?.key !== "string" || !value.key) return null;
    if (typeof value.text !== "string") return null;
    // What this writes is one short label; anything longer is a hand-edited slot
    // that would overflow the collapsed pill.
    const text = value.text.trim().slice(0, 80);
    if (!text) return null;
    return {
      key: value.key,
      text,
      tone: value.tone === "warning" ? "warning" : "",
      // Empty only for a slot written before the page knew where the bridge read.
      dataDir: typeof value.dataDir === "string" ? value.dataDir.trim() : "",
      installId: typeof value.installId === "string" ? value.installId.trim() : ""
    };
  } catch {
    // Unreadable or hand-edited storage is not a result; ignore it.
    return null;
  }
}

function writeStoredOutcome(outcome) {
  try {
    if (outcome) {
      globalThis.localStorage?.setItem?.(
        OUTCOME_STORAGE_KEY,
        JSON.stringify({
          key: outcome.key,
          text: outcome.text,
          tone: outcome.tone || "",
          dataDir: outcome.dataDir || "",
          installId: outcome.installId || ""
        })
      );
    } else {
      globalThis.localStorage?.removeItem?.(OUTCOME_STORAGE_KEY);
    }
  } catch {
    // A blocked or full localStorage must not fail the panel.
  }
}

function stateShouldDefer(state, options = {}) {
  const busy = state?.adminBusyState || {};
  return Boolean(
    (!options.allowStartupBridgeLane && state?.adminStartupBridgeHydrationInFlight)
    || busy.discoveryLoad
    || state?.opsActiveAdminWorkLastActive
    || state?.opsActivePipelineOrFetchLastActive
    || busy.livePipelineRunning
    || busy.liveFetchRunning
    || busy.liveDiscoveryRunning
  );
}

// One row per terminal state, so the collapsed pill and the toast cannot describe
// the same run differently. `pill` follows the verb in the summary; `toast` says
// how the run ended.
const MAINTENANCE_COMPLETE_OUTCOME = {
  text: "Maintenance complete",
  toast: "Maintenance complete",
  tone: "",
  toastTone: "success"
};
const MAINTENANCE_FOLLOW_UP_OUTCOME = {
  text: "Maintenance batch complete",
  toast: "Maintenance batch complete; follow-up scheduled",
  tone: "",
  toastTone: "success"
};
const MAINTENANCE_OUTCOMES = {
  failed: {
    text: "Maintenance failed",
    toast: "Maintenance failed",
    tone: "warning",
    toastTone: "error"
  },
  cancelled: {
    text: "Maintenance stopped",
    toast: "Maintenance stopped",
    tone: "warning",
    toastTone: "info"
  },
  ok: MAINTENANCE_COMPLETE_OUTCOME,
  complete: MAINTENANCE_COMPLETE_OUTCOME,
  "nothing-to-prune": MAINTENANCE_COMPLETE_OUTCOME
};
const RECLAIM_OUTCOMES = {
  complete: { pill: "complete", toast: "complete", tone: "", toastTone: "success" },
  failed: { pill: "failed", toast: "failed", tone: "warning", toastTone: "error" },
  cancelled: { pill: "stopped", toast: "stopped", tone: "warning", toastTone: "info" },
  interrupted: {
    pill: "interrupted",
    toast: "interrupted by a restart",
    tone: "warning",
    toastTone: "error"
  },
  superseded: {
    pill: "superseded",
    toast: "superseded by a database write",
    tone: "warning",
    toastTone: "info"
  }
};

function runErrorText(value) {
  return String(value || "").trim().replace(/\s+/g, " ").slice(0, 160);
}

// A run's identity, never its phase or status: the same run keeps one key across
// its first terminal observation and any later replay of that status.
function runKey(run) {
  return String(run?.runId || run?.startedAt || "").trim();
}

// The directory a health payload was read from: named directly on a stalled or
// failed read, and through the database file on a live one. Both resolve to the
// same identity, so a fallback payload cannot look like a different install.
function storageDataDir(storage) {
  const explicit = String(storage?.dataDir || "").trim();
  if (explicit) return explicit;
  const databasePath = String(storage?.databasePath || "").trim();
  if (!databasePath) return "";
  const cut = Math.max(databasePath.lastIndexOf("/"), databasePath.lastIndexOf("\\"));
  return cut > 0 ? databasePath.slice(0, cut) : "";
}

// The bridge's persisted install id. It outranks the path: two deployments can
// mount different volumes at the same absolute path (both `/data`).
function storageInstallId(storage) {
  return String(storage?.installId || "").trim();
}

/**
 * Owns the Runtime Database Storage panel beside Stored Profiles Overview.
 *
 * The panel is closed on every Admin load, so it reads on first open, refreshes
 * manually, and accepts the Action Center's storage and reclaim payloads. An
 * explicit open or Refresh always reads, even while a task is running: the hold
 * ledger is the one storage state that matters during a fetch. Automatic
 * maintenance and rebuild polls still defer while the active-work gate is held,
 * so the panel adds no general storage-health poll during fetches or discovery.
 */

export function createStorageBreakdownController({
  refs,
  getBridge,
  postBridge,
  formatBytes,
  notify = () => {},
  confirmDelete = message => globalThis.confirm?.(message) === true,
  state = {},
  shouldDefer = options => stateShouldDefer(state, options),
  timeoutMs = DEFAULT_STORAGE_HEALTH_TIMEOUT_MS,
  downloadJson = downloadStorageDiagnosticJson,
  resolveBridgeUrl = path => path
}) {
  let inFlight = false;
  // Set once a storage-health payload has rendered, so opening the panel a
  // second time reuses it instead of re-reading. A failed or deferred read
  // leaves it false and the next open retries.
  let healthRendered = false;
  // The summary keeps the snapshot wording until something is actually running,
  // then says what is running. `Open to load` matches the collapsed markup.
  let snapshotStatus = { text: "Open to load", tone: "" };
  // One slot for the last finished reclaim or maintenance run. It survives the
  // panel closing, the modal being hidden, Advanced being closed, and a reload;
  // only the summary's Dismiss button (or the next finished run) clears or
  // replaces it. A restored result was announced when it finished, so its key is
  // pre-marked as notified and loading the page does not toast it again.
  let terminalOutcome = readStoredOutcome();
  // A health read can land out of order and regress a settled pass to "running",
  // then settle again. That replay must neither toast twice nor bring back a
  // result the operator dismissed, so both keys outlive the slot itself.
  let dismissedOutcomeKey = "";
  let notifiedOutcomeKey = terminalOutcome?.key || "";
  // What the health payload says about this install. A result is stored with both,
  // so a page pointed elsewhere can tell the slot belongs to another install
  // instead of presenting that install's run as its own. The id is authoritative;
  // the directory is the fallback for a payload that has no id.
  let knownInstallId = "";
  let knownDataDir = "";
  let refreshBound = false;
  let diagnosticInFlight = false;
  let diagnosticPollTimer = null;
  let diagnostic = null;
  let maintenanceInFlight = false;
  let maintenanceCancelInFlight = false;
  let maintenanceStatus = null;
  let maintenanceCompaction = null;
  let maintenancePreview = null;
  let maintenancePreviewInFlight = false;
  let maintenancePreviewRequestId = 0;
  let writeLock = null;
  let maintenancePollTimer = null;
  let maintenancePollStartedAt = 0;
  let maintenanceStatusInFlight = false;
  let rebuild = null;
  let rebuildInFlight = false;
  let refreshedDeleteRunId = "";
  let rebuildCancelInFlight = false;
  let rebuildStatusInFlight = false;
  let rebuildPollTimer = null;
  let rebuildPollStartedAt = 0;
  let runtimeBackups = [];
  let runtimeBackupAge = null;
  let backupRestoreInFlight = false;

  function backupEl(name) {
    const injected = refs?.[name];
    if (injected) return injected;
    const id = BACKUP_ELEMENT_IDS[name];
    return id ? globalThis.document?.getElementById?.(id) || null : null;
  }

  function escapeBackupText(value) {
    return String(value ?? "").replace(
      /[&<>"']/g,
      char => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[char])
    );
  }

  function setBackupStatus(text, tone = "") {
    const statusEl = backupEl("adminStorageBackupStatusEl");
    if (!statusEl) return;
    statusEl.textContent = text;
    statusEl.setAttribute?.("data-tone", tone);
  }

  function backupOptionLabel(row) {
    const created = String(row?.createdAt || row?.backupId || "backup");
    const version = String(row?.appVersion || "");
    const files = Math.max(0, Number(row?.fileCount) || 0);
    const kept = row?.kept === true ? " · kept" : "";
    return `${created}${version ? ` · v${version}` : ""} · ${files} files${kept}`;
  }

  function renderBackupControls() {
    const select = backupEl("adminStorageBackupSelectEl");
    const restoreBtn = backupEl("adminStorageBackupRestoreBtnEl");
    if (select) {
      const previous = String(select.value || "");
      if (!runtimeBackups.length) {
        select.innerHTML = '<option value="">No backups available</option>';
        select.disabled = true;
      } else {
        select.innerHTML = '<option value="">Select a backup</option>' + runtimeBackups
          .map(row => `<option value="${escapeBackupText(row.backupId)}">${escapeBackupText(backupOptionLabel(row))}</option>`)
          .join("");
        select.disabled = backupRestoreInFlight;
        if (runtimeBackups.some(row => row.backupId === previous)) select.value = previous;
      }
    }
    if (restoreBtn) {
      restoreBtn.hidden = !runtimeBackups.length;
      restoreBtn.disabled = backupRestoreInFlight || !String(select?.value || "");
    }
    const uploadBtn = backupEl("adminStorageBackupUploadBtnEl");
    if (uploadBtn) uploadBtn.disabled = backupRestoreInFlight;
    const downloadBtn = backupEl("adminStorageBackupDownloadBtnEl");
    if (downloadBtn) {
      downloadBtn.hidden = !runtimeBackups.length;
      downloadBtn.disabled = backupRestoreInFlight || !runtimeBackups.length;
    }
    const meta = backupEl("adminStorageBackupDownloadMetaEl");
    if (meta) {
      const kept = runtimeBackups[0] || null;
      const ageText = runtimeBackupAge?.age ? ` · age ${runtimeBackupAge.age}` : "";
      meta.textContent = kept
        ? `Made ${String(kept.createdAt || "unknown time")}${ageText} · ${formatBytes(Math.max(0, Number(kept.downloadBytes ?? kept.bytes) || 0))}`
        : "";
    }
  }

  function backupDownloadUrl() {
    const backupId = String(runtimeBackups[0]?.backupId || "").trim();
    return backupId
      ? `${RUNTIME_BACKUP_DOWNLOAD_ROUTE}?backupId=${encodeURIComponent(backupId)}`
      : RUNTIME_BACKUP_DOWNLOAD_ROUTE;
  }

  function downloadLatestBackup() {
    const path = backupDownloadUrl();
    const url = typeof resolveBridgeUrl === "function" ? resolveBridgeUrl(path) : path;
    if (typeof refs?.onDownloadBackup === "function") {
      refs.onDownloadBackup(url);
      return url;
    }
    const doc = globalThis.document;
    const anchor = doc?.createElement?.("a");
    if (anchor && doc?.body) {
      anchor.href = url;
      anchor.rel = "noopener";
      anchor.style.display = "none";
      doc.body.appendChild(anchor);
      anchor.click?.();
      anchor.remove?.();
    } else {
      globalThis.location?.assign?.(url);
    }
    return url;
  }

  async function loadRuntimeBackups() {
    if (typeof getBridge !== "function") return null;
    setBackupStatus("Loading backups…");
    try {
      const payload = await getBridge(RUNTIME_BACKUPS_ROUTE, {
        timeoutMs,
        affectsReachability: false
      });
      runtimeBackups = Array.isArray(payload?.backups) ? payload.backups : [];
      runtimeBackupAge = payload?.backupAge || null;
      renderBackupControls();
      const kept = payload?.keptBackup || runtimeBackups[0] || null;
      if (!runtimeBackups.length || !kept) {
        const warning = String(runtimeBackupAge?.warning || "");
        setBackupStatus(warning ? `No automatic backups yet · ${warning}` : "No automatic backups yet", warning ? "warning" : "");
      } else {
        const made = String(kept.createdAt || kept.backupId || "unknown time");
        const files = Math.max(0, Number(kept.fileCount) || 0);
        const size = formatBytes(Number(kept.bytes) || 0);
        const age = runtimeBackupAge?.age ? ` · age ${runtimeBackupAge.age}` : "";
        const warning = String(runtimeBackupAge?.warning || "");
        setBackupStatus(
          `Kept backup: ${made} · ${files} files · ${size}${age}${warning ? ` · Warning: ${warning}` : ""}`,
          warning ? "warning" : ""
        );
      }
      return runtimeBackups;
    } catch (err) {
      runtimeBackups = [];
      runtimeBackupAge = null;
      renderBackupControls();
      setBackupStatus(`Could not load backups: ${err?.message || err || "unknown error"}`, "warning");
      return null;
    }
  }

  async function restoreRuntimeBackup() {
    if (backupRestoreInFlight || typeof postBridge !== "function") return null;
    const select = backupEl("adminStorageBackupSelectEl");
    const backupId = String(select?.value || "").trim();
    if (!backupId) {
      setBackupStatus("Select a backup to restore.", "warning");
      return null;
    }
    const confirmed = confirmDelete(
      `Restore runtime backup ${backupId}? This replaces the live database, registry JSON, runtime state, schedule config, and local-user-data.`
    );
    if (!confirmed) {
      setBackupStatus("Restore cancelled; nothing changed.");
      return null;
    }
    backupRestoreInFlight = true;
    renderBackupControls();
    setBackupStatus("Restoring backup…");
    try {
      const payload = await postBridge(
        RUNTIME_BACKUP_RESTORE_ROUTE,
        { backupId, confirm: true },
        {
          timeoutMs: RUNTIME_BACKUP_RESTORE_TIMEOUT_MS,
          affectsReachability: false,
          allowStatuses: [400, 404, 409, 500, 501]
        }
      );
      if (!payload?.ok) {
        const detail = String(payload?.error || payload?.errorCode || "unknown error");
        setBackupStatus(`Restore refused: ${detail}`, "warning");
        return payload;
      }
      const count = Math.max(0, Number(payload.fileCount) || 0);
      await load({ refreshVerdict: true, reloadBackups: false });
      await loadRuntimeBackups();
      setBackupStatus(`Restored ${backupId} (${count} files).`);
      notify(`Restored runtime backup ${backupId}`, "success");
      return payload;
    } catch (err) {
      setBackupStatus(`Restore failed: ${err?.message || err || "unknown error"}`, "warning");
      return null;
    } finally {
      backupRestoreInFlight = false;
      renderBackupControls();
    }
  }
  function uploadSummaryText(summary) {
    const rowCounts = summary?.rowCounts || {};
    const database = rowCounts.database || {};
    const dbRows =
      Math.max(0, Number(rowCounts.totalDatabaseRows) || 0) ||
      Object.values(database).reduce((total, value) => total + Math.max(0, Number(value) || 0), 0);
    const files = Math.max(0, Number(summary?.fileCount) || 0);
    return `app v${summary?.appVersion || "unknown"}, made ${summary?.createdAt || "unknown"}, ${files} files, ${dbRows} database rows, ${Math.max(0, Number(rowCounts.savedJobs) || 0)} saved jobs, ${Math.max(0, Number(rowCounts.attachments) || 0)} attachments`;
  }

  async function fileToBase64(file) {
    if (typeof file?.arrayBuffer !== "function") return "";
    const bytes = new Uint8Array(await file.arrayBuffer());
    let binary = "";
    const chunk = 0x8000;
    for (let index = 0; index < bytes.length; index += chunk) {
      binary += String.fromCharCode(...bytes.subarray(index, index + chunk));
    }
    return btoa(binary);
  }

  async function restoreBackupFromFile() {
    if (backupRestoreInFlight || typeof postBridge !== "function") return null;
    const input = backupEl("adminStorageBackupUploadInputEl");
    const file = input?.files?.[0] || null;
    if (!file) {
      setBackupStatus("Choose a backup file first.", "warning");
      return null;
    }
    const fileName = String(file.name || "backup.zip");
    backupRestoreInFlight = true;
    renderBackupControls();
    setBackupStatus("Checking backup file…");
    try {
      const archiveBase64 = await fileToBase64(file);
      const preview = await postBridge(
        RUNTIME_BACKUP_RESTORE_UPLOAD_ROUTE,
        { archiveBase64, fileName, confirm: false },
        {
          timeoutMs: RUNTIME_BACKUP_RESTORE_TIMEOUT_MS,
          affectsReachability: false,
          allowStatuses: [400, 409, 500, 501]
        }
      );
      if (!preview?.ok) {
        const detail = String(preview?.error || preview?.errorCode || "unknown error");
        setBackupStatus(`Restore refused: ${detail}`, "warning");
        return preview;
      }
      const summaryText = uploadSummaryText(preview.summary);
      const confirmed = confirmDelete(
        `Restore backup file ${fileName}?\n${summaryText}.\nThis replaces the live database, registry JSON, runtime state, schedule config, and local-user-data.`
      );
      if (!confirmed) {
        setBackupStatus("Restore cancelled; nothing changed.");
        return null;
      }
      setBackupStatus("Restoring backup file…");
      const payload = await postBridge(
        RUNTIME_BACKUP_RESTORE_UPLOAD_ROUTE,
        { archiveBase64, fileName, confirm: true },
        {
          timeoutMs: RUNTIME_BACKUP_RESTORE_TIMEOUT_MS,
          affectsReachability: false,
          allowStatuses: [400, 409, 500, 501]
        }
      );
      if (!payload?.ok) {
        const detail = String(payload?.error || payload?.errorCode || "unknown error");
        setBackupStatus(`Restore refused: ${detail}`, "warning");
        return payload;
      }
      const count = Math.max(0, Number(payload.fileCount) || 0);
      await load({ refreshVerdict: true, reloadBackups: false });
      await loadRuntimeBackups();
      setBackupStatus(`Restored ${fileName} (${count} files).`);
      notify(`Restored backup file ${fileName}`, "success");
      return payload;
    } catch (err) {
      setBackupStatus(`Restore failed: ${err?.message || err || "unknown error"}`, "warning");
      return null;
    } finally {
      backupRestoreInFlight = false;
      if (input) input.value = "";
      renderBackupControls();
    }
  }
  // Rehearse / Run / Stop and the panel's status all render from the reclaim
  // route's payload. The controller owns the copy never and the timer only while
  // a run is live: the bridge is still the run's owner.
  const reclaimPanel = createStorageReclaimController({
    refs,
    getBridge,
    postBridge,
    formatBytes,
    // The collapsed summary is the only storage signal when the whole panel is
    // closed, so a reclaim's own render has to refresh it.
    onChange: () => renderSummaryStatus(),
    // The controller owns the running/terminal transition; the breakdown owns
    // the one summary result and its toast.
    onFinish: reclaim => recordOutcome(reclaimOutcome(reclaim))
  });

  function statusText(tableSizes) {
    if (!tableSizes || tableSizes.status === "unavailable") return "Unavailable";
    if (tableSizes.status === "partial" || tableSizes.complete === false) return "Partial snapshot";
    return tableSizes.estimated ? "Estimated snapshot" : "Measured snapshot";
  }

  // Short enough to stay one line in the collapsed summary. Ordered by what the
  // operator would want to know first: a rebuild owns the database, then
  // maintenance, and a held pass is stated rather than left as "open to load".
  function summaryActivity() {
    if (rebuildDeleteRunning()) return { text: "Deleting old database", tone: "" };
    if (rebuild?.status === "cancelling") return { text: "Stopping rebuild", tone: "warning" };
    if (rebuildRunning()) return { text: "Rebuild running", tone: "" };
    const reclaim = reclaimPanel.activity();
    if (reclaim) return reclaim;
    if (maintenanceStatus?.status === "cancelling") {
      return { text: "Maintenance stopping", tone: "warning" };
    }
    if (maintenanceRunning(maintenanceStatus)) return { text: "Maintenance running", tone: "" };
    if (compactionRunning()) return { text: "Compaction running", tone: "warning" };
    if (maintenanceCompaction?.hold?.held === true || maintenanceStatus?.status === "held-active-task") {
      const run = storageHoldRunName(maintenanceCompaction?.hold);
      return { text: run ? `Held by ${run}` : "Held by a task", tone: "warning" };
    }
    return null;
  }

  // Only a run this page observed while active can set the outcome: a terminal
  // status from a previous session is history, not a result to announce.
  function maintenanceOutcome(status) {
    if (!status || maintenanceRunning(status)) return null;
    const name = String(status.status || "").trim();
    const spec = MAINTENANCE_OUTCOMES[name];
    if (!spec) return null;
    // A truncated pass reports itself complete and schedules the next batch, so
    // say "batch" rather than claiming the whole cleanup is done.
    const followUp = name !== "failed" && name !== "cancelled"
      && storageMaintenanceFollowUpScheduled(status);
    const outcome = followUp ? MAINTENANCE_FOLLOW_UP_OUTCOME : spec;
    const error = name === "failed" ? runErrorText(status.error) : "";
    return {
      key: `maintenance:${runKey(status)}:${name}`,
      text: outcome.text,
      tone: outcome.tone,
      toast: `${outcome.toast}${error ? `: ${error}` : ""}`,
      toastTone: outcome.toastTone
    };
  }

  function reclaimOutcome(reclaim) {
    if (!reclaim) return null;
    const status = String(reclaim.status || "").trim();
    const spec = RECLAIM_OUTCOMES[status];
    if (!spec) return null;
    const mode = String(reclaim.mode || "").trim();
    const verb = mode === "rehearsal" ? "Rehearsal" : "Reclaim";
    const error = status === "failed" ? runErrorText(reclaim.error) : "";
    return {
      key: `reclaim:${runKey(reclaim)}:${mode}:${status}`,
      text: `${verb} ${spec.pill}`,
      tone: spec.tone,
      toast: `${verb} ${spec.toast}${error ? `: ${error}` : ""}`,
      toastTone: spec.toastTone
    };
  }

  function recordOutcome(outcome) {
    if (!outcome || outcome.key === dismissedOutcomeKey) return;
    terminalOutcome = { ...outcome, installId: knownInstallId, dataDir: knownDataDir };
    writeStoredOutcome(terminalOutcome);
    if (outcome.toast && notifiedOutcomeKey !== outcome.key) {
      notifiedOutcomeKey = outcome.key;
      notify(outcome.toast, outcome.toastTone);
    }
    renderSummaryStatus();
  }

  function dismissOutcome() {
    if (!terminalOutcome) return;
    dismissedOutcomeKey = terminalOutcome.key;
    terminalOutcome = null;
    writeStoredOutcome(null);
    renderSummaryStatus();
  }

  // One stored result belongs to one install. The origin is shared by every page
  // this bridge serves, so another install — a container on another volume or a
  // desktop profile in another folder — would otherwise show its last run here.
  // The install id decides whenever both sides carry one; the data path is the
  // fallback for a payload that could not persist an id, and for a slot written
  // before the payload named one.
  function reconcileOutcomeIdentity(storage) {
    const installId = storageInstallId(storage);
    const dataDir = storageDataDir(storage);
    if (installId) knownInstallId = installId;
    if (dataDir) knownDataDir = dataDir;
    if (!terminalOutcome) return;
    const foreign = terminalOutcome.installId && installId
      ? terminalOutcome.installId !== installId
      : Boolean(terminalOutcome.dataDir && dataDir && terminalOutcome.dataDir !== dataDir);
    if (foreign) {
      terminalOutcome = null;
      writeStoredOutcome(null);
      renderSummaryStatus();
      return;
    }
    // Bind a path-only slot to the install that now names it, and keep the path
    // current, so a later same-path swap is caught instead of trusted.
    const nextInstallId = terminalOutcome.installId || installId;
    const nextDataDir = dataDir || terminalOutcome.dataDir;
    if (nextInstallId !== terminalOutcome.installId || nextDataDir !== terminalOutcome.dataDir) {
      terminalOutcome = { ...terminalOutcome, installId: nextInstallId, dataDir: nextDataDir };
      writeStoredOutcome(terminalOutcome);
    }
  }

  function renderSummaryStatus() {
    const statusEl = refs.adminStorageTablesStatusEl;
    const activity = summaryActivity();
    const dismissBtn = refs.adminStorageTablesOutcomeDismissBtnEl;
    if (dismissBtn) dismissBtn.hidden = !terminalOutcome || Boolean(activity);
    if (!statusEl) return;
    const next = activity || terminalOutcome || snapshotStatus;
    statusEl.textContent = next.text;
    statusEl.setAttribute?.("data-tone", next.tone || "");
  }

  function setStatus(text, tone = "") {
    snapshotStatus = { text, tone };
    renderSummaryStatus();
  }

  function renderMessage(message) {
    if (refs.adminStorageTablesBodyEl) {
      refs.adminStorageTablesBodyEl.innerHTML = renderStorageTablesMessageHtml(message);
    }
  }

  function render(tableSizes, integrityCheck = null) {
    if (!refs.adminStorageTablesBodyEl) return;
    refs.adminStorageTablesBodyEl.innerHTML = renderStorageTablesHtml(
      tableSizes,
      formatBytes,
      integrityCheck,
      quickReportHtml()
    );
  }

  // The verdict is advisory here: a failed read keeps the last warning rather
  // than claiming the measured gate is healthy, and never fails the panel.
  async function refreshReclaimHealth({ refreshVerdict = false } = {}) {
    await reclaimPanel.refresh({ refreshVerdict });
  }

  function diagnosticStatusText(value) {
    if (!value) return { text: "Not run", tone: "" };
    const quick = value.mode === "quick";
    if (value.status === "running" || value.status === "cancelling") {
      return {
        text: value.status === "cancelling"
          ? "Cancelling…"
          : quick ? "Checking…" : "Auditing…",
        tone: ""
      };
    }
    if (value.status === "complete") {
      if (quick) {
        const partial = value.partial === true
          || value.exactContent === false
          || value.jobsByGeneration?.status === "partial"
          || value.rowBytesProbe?.status === "partial";
        return partial
          ? { text: "Partial results", tone: "warning" }
          : { text: "Check complete", tone: "" };
      }
      return value.tableSizes?.status === "unavailable"
        ? { text: "Audit complete — content only", tone: "warning" }
        : { text: "Audit complete", tone: "" };
    }
    if (value.status === "failed") {
      return { text: quick ? "Check failed" : "Audit failed", tone: "warning" };
    }
    if (value.status === "cancelled") return { text: "Cancelled", tone: "warning" };
    return { text: "Not run", tone: "" };
  }

  function setDiagnosticStatus(text, tone = "") {
    const statusEl = refs.adminStorageDiagnosticStatusEl;
    if (!statusEl) return;
    statusEl.textContent = text;
    statusEl.setAttribute?.("data-tone", tone);
  }

  function setExportAvailable(available) {
    const button = refs.adminStorageDiagnosticExportBtnEl;
    if (button) button.hidden = !available;
  }

  function setMaintenanceStatus(text, tone = "") {
    const statusEl = refs.adminStorageMaintenanceStatusEl;
    if (!statusEl) return;
    const textEl = refs.adminStorageMaintenanceStatusTextEl;
    if (textEl) textEl.textContent = text;
    // The line now carries its own Stop, so it cannot rely on `:empty` to hide.
    statusEl.hidden = !text;
    statusEl.setAttribute?.("data-tone", tone);
  }

  function maintenanceRunning(status) {
    return Boolean(
      status
        && (
          status.running === true
          || status.status === "running"
          || status.status === "cancelling"
        )
    );
  }

  function compactionRunning(status = maintenanceCompaction) {
    return Boolean(
      status
        && (
          status.running === true
          || String(status.status || "") === "running"
        )
    );
  }

  function maintenanceActive() {
    return maintenanceRunning(maintenanceStatus)
      || compactionRunning()
      || storageMaintenanceFollowUpScheduled(maintenanceStatus)
      || storageMaintenanceRetryScheduled(maintenanceStatus);
  }

  function maintenanceHeadline(status) {
    if (!status) {
      return compactionRunning()
        ? { text: "Compaction is running and cannot be safely interrupted.", tone: "warning" }
        : { text: "", tone: "" };
    }
    const compactionNote = compactionRunning()
      ? " Compaction is running and cannot be safely interrupted."
      : "";
    if (status.status === "cancelling") {
      return {
        text: `${compactionRunning() ? "Feed cleanup stopping" : "Maintenance stopping"} after the current database step…${compactionNote}`,
        tone: "warning"
      };
    }
    if (maintenanceRunning(status)) {
      return {
        text: `Maintenance running — ${storageMaintenancePhaseLabel(status.phase)}${compactionNote}`,
        tone: ""
      };
    }
    if (status.status === "cancelled") {
      return {
        text: compactionRunning()
          ? "Feed cleanup stopped. Compaction is still running and cannot be safely interrupted."
          : "Maintenance stopped. Already removed data stays removed.",
        tone: "warning"
      };
    }
    if (status.status === "failed") {
      const retryScheduled = storageMaintenanceRetryScheduled(status);
      const retryInS = Math.max(0, Number(status.retryInS ?? status.nextRunInS));
      const retryText = retryScheduled
        ? ` Retry scheduled${retryInS > 0 ? ` in ${Math.max(1, Math.round(retryInS))}s` : ""}.`
        : "";
      return {
        text: `Maintenance failed: ${status.error || "unknown error"}.${retryText}${compactionNote}`,
        tone: "warning"
      };
    }
    const hold = storageHoldSummary(maintenanceCompaction?.hold, formatBytes);
    if (hold) {
      return {
        text: `${hold.headline}${hold.detail ? ` — ${hold.detail}` : ""}.`,
        tone: hold.overBudget ? "warning" : ""
      };
    }
    if (status.status === "held-active-task") {
      return { text: "Maintenance paused while an active task runs.", tone: "warning" };
    }
    if (storageMaintenanceFollowUpScheduled(status)) {
      const followUpInS = Math.max(0, Number(status.followUpInS ?? status.nextRunInS));
      return {
        text: `Maintenance batch complete; follow-up scheduled${followUpInS > 0 ? ` in ${Math.max(1, Math.round(followUpInS))}s` : ""}.${compactionNote}`,
        tone: ""
      };
    }
    if (status.status === "ok" || status.status === "nothing-to-prune") {
      return {
        text: compactionRunning()
          ? "Feed cleanup complete. Compaction is running and cannot be safely interrupted."
          : "Maintenance complete.",
        tone: ""
      };
    }
    if (status.status === "not-run" && compactionRunning()) {
      return { text: "Compaction is running and cannot be safely interrupted.", tone: "warning" };
    }
    return { text: "", tone: "" };
  }

  // Both Stop buttons come from one state, so the one behind Advanced and the one
  // in the panel body cannot disagree about the run, its label, or whether it can
  // still be stopped.
  function renderMaintenanceCancel() {
    const active = maintenanceRunning(maintenanceStatus);
    const compaction = compactionRunning();
    const label = compaction ? "Stop feed cleanup" : "Stop maintenance";
    const tooltip = compaction
      ? "Stop feed cleanup after the current batch. Compaction is running and cannot be safely interrupted."
      : "Stop maintenance after the current bounded database step. Already removed data stays removed.";
    const disabled = Boolean(
      maintenanceCancelInFlight || maintenanceStatus?.status === "cancelling"
    );
    for (const button of [
      refs.adminStorageMaintenanceCancelBtnEl,
      refs.adminStorageMaintenanceStatusStopBtnEl
    ]) {
      if (!button) continue;
      button.hidden = !active;
      button.disabled = disabled;
      button.textContent = label;
      button.setAttribute?.("data-tooltip", tooltip);
    }
  }

  function renderMaintenanceProgress() {
    const progressEl = refs.adminStorageMaintenanceProgressEl;
    renderMaintenanceCancel();
    if (!progressEl) return;
    const html = renderStorageMaintenanceHtml(
      maintenanceStatus,
      maintenanceCompaction,
      formatBytes
    );
    progressEl.innerHTML = html;
    progressEl.hidden = !html;
    renderSummaryStatus();
  }

  function renderMaintenancePreview() {
    const previewEl = refs.adminStorageMaintenancePreviewEl;
    if (!previewEl) return;
    if (!maintenancePreview) {
      previewEl.hidden = true;
      previewEl.innerHTML = "";
      return;
    }
    previewEl.hidden = false;
    previewEl.innerHTML = renderStorageMaintenancePreviewHtml(maintenancePreview, formatBytes);
  }

  async function previewMaintenance() {
    if (maintenancePreviewInFlight || typeof getBridge !== "function") return null;
    maintenancePreviewInFlight = true;
    const requestId = ++maintenancePreviewRequestId;
    const button = refs.adminStorageMaintenancePreviewBtnEl;
    if (button) {
      button.disabled = true;
      button.setAttribute?.("aria-busy", "true");
    }
    maintenancePreview = { status: "loading" };
    renderMaintenancePreview();
    try {
      const payload = await getBridge(STORAGE_MAINTENANCE_PREVIEW_ROUTE, {
        timeoutMs: STORAGE_MAINTENANCE_PREVIEW_TIMEOUT_MS,
        affectsReachability: false
      });
      if (requestId !== maintenancePreviewRequestId) return null;
      const preview = payload?.maintenancePreview || null;
      maintenancePreview = preview || {
        status: "failed",
        error: payload?.error || "maintenance preview did not return a report"
      };
      renderMaintenancePreview();
      return maintenancePreview;
    } catch (err) {
      if (requestId !== maintenancePreviewRequestId) return null;
      maintenancePreview = {
        status: "failed",
        error: err?.message || err || "unknown error"
      };
      renderMaintenancePreview();
      return null;
    } finally {
      maintenancePreviewInFlight = false;
      if (button) {
        button.disabled = false;
        button.removeAttribute?.("aria-busy");
      }
    }
  }

  function renderWriteLock() {
    const lockEl = refs.adminStorageWriteLockEl;
    if (!lockEl) return;
    lockEl.innerHTML = renderStorageWriteLockHtml(writeLock);
    lockEl.hidden = false;
  }

  function stopMaintenancePoll() {
    if (maintenancePollTimer !== null) {
      clearTimeout(maintenancePollTimer);
      maintenancePollTimer = null;
    }
    maintenancePollStartedAt = 0;
  }

  function scheduleMaintenancePoll() {
    if (!maintenanceActive()) {
      stopMaintenancePoll();
      return;
    }
    if (maintenancePollTimer !== null) return;
    if (shouldDefer()) {
      setMaintenanceStatus(
        maintenanceRunning(maintenanceStatus)
          ? "Maintenance is running. Live updates pause while an active task runs."
          : storageMaintenanceFollowUpScheduled(maintenanceStatus)
            ? "Follow-up is scheduled. Live updates pause while an active task runs."
            : "Compaction is running. Live updates pause while an active task runs.",
        "warning"
      );
      return;
    }
    if (!maintenancePollStartedAt) maintenancePollStartedAt = Date.now();
    const elapsed = Date.now() - maintenancePollStartedAt;
    if (elapsed >= MAINTENANCE_POLL_MAX_MS) {
      setMaintenanceStatus(
        "Maintenance is still running. Live updates paused; use Refresh to resume.",
        "warning"
      );
      return;
    }
    const delay = elapsed < MAINTENANCE_POLL_FAST_WINDOW_MS
      ? MAINTENANCE_POLL_FAST_MS
      : MAINTENANCE_POLL_SLOW_MS;
    maintenancePollTimer = setTimeout(() => {
      maintenancePollTimer = null;
      void refreshMaintenanceStatus();
    }, delay);
    maintenancePollTimer?.unref?.();
  }

  function acceptMaintenanceStatus(storage) {
    const previousStatus = maintenanceStatus;
    if (storage?.runtimeRetention) maintenanceStatus = storage.runtimeRetention;
    if (storage?.compaction) maintenanceCompaction = storage.compaction;
    if (storage?.writeLock !== undefined) writeLock = storage.writeLock;
    renderWriteLock();
    // A pass that was running and is no longer has finished. Record it before the
    // progress render so the collapsed summary switches to the result in one paint.
    if (maintenanceRunning(previousStatus)) {
      const outcome = maintenanceOutcome(maintenanceStatus);
      if (outcome) recordOutcome(outcome);
    }
    if (!maintenanceStatus) {
      if (compactionRunning()) {
        setMaintenanceStatus("Compaction is running and cannot be safely interrupted.", "warning");
      } else {
        setMaintenanceStatus("", "");
      }
      renderMaintenanceProgress();
      if (maintenanceActive()) scheduleMaintenancePoll();
      else stopMaintenancePoll();
      return;
    }
    const headline = maintenanceHeadline(maintenanceStatus);
    if (headline.text) setMaintenanceStatus(headline.text, headline.tone);
    renderMaintenanceProgress();
    if (maintenanceActive()) scheduleMaintenancePoll();
    else {
      stopMaintenancePoll();
      if (maintenanceStatus.status === "not-run") setMaintenanceStatus("", "");
    }
  }

  async function refreshMaintenanceStatus() {
    if (maintenanceStatusInFlight) return null;
    maintenanceStatusInFlight = true;
    try {
      const payload = await getBridge(STORAGE_HEALTH_ROUTE, {
        timeoutMs: DEFAULT_STORAGE_HEALTH_TIMEOUT_MS,
        affectsReachability: false
      });
      acceptStorageHealth(payload);
      return payload?.storage?.runtimeRetention || null;
    } catch (err) {
      if (maintenanceActive()) {
        setMaintenanceStatus(
          `Maintenance status unavailable: ${err?.message || err || "unknown error"}. Retrying…`,
          "warning"
        );
        scheduleMaintenancePoll();
      }
      return null;
    } finally {
      maintenanceStatusInFlight = false;
    }
  }

  // The quick report lives inside the storage card; the full audit keeps its own
  // body in Advanced. Both share one backend diagnostic slot, so showing one mode
  // resets the other instead of leaving a stale report on screen.
  function quickReportSlot() {
    return refs.adminStorageTablesBodyEl?.querySelector?.("[data-storage-quick-report]") || null;
  }

  // The exact payload predates `mode`; only a quick diagnostic is self-identifying.
  function isExactDiagnostic(value) {
    return Boolean(value) && value.mode !== "quick";
  }

  function quickReportHtml() {
    const value = isExactDiagnostic(diagnostic) ? { status: "idle" } : diagnostic;
    return renderStorageDiagnosticHtml(value, formatBytes, { embedded: true });
  }

  function renderQuickReport() {
    const slot = quickReportSlot();
    if (slot) slot.innerHTML = quickReportHtml();
  }

  function renderDiagnosticMessage(message, mode = diagnostic?.mode) {
    const html = renderStorageTablesMessageHtml(message);
    if (mode === "exact" || (mode === undefined && isExactDiagnostic(diagnostic))) {
      if (refs.adminStorageDiagnosticBodyEl) {
        refs.adminStorageDiagnosticBodyEl.innerHTML = html;
      }
      return;
    }
    const slot = quickReportSlot();
    if (slot) slot.innerHTML = html;
  }

  function renderDiagnostic() {
    const status = diagnosticStatusText(diagnostic);
    setDiagnosticStatus(status.text, status.tone);
    setExportAvailable(diagnostic?.status === "complete");
    if (refs.adminStorageDiagnosticCancelBtnEl) {
      refs.adminStorageDiagnosticCancelBtnEl.hidden = !(
        diagnostic?.status === "running" || diagnostic?.status === "cancelling"
      );
    }
    if (refs.adminStorageDiagnosticBodyEl) {
      refs.adminStorageDiagnosticBodyEl.innerHTML = isExactDiagnostic(diagnostic)
        ? renderStorageDiagnosticHtml(diagnostic, formatBytes)
        : STORAGE_AUDIT_IDLE_HTML;
    }
    renderQuickReport();
  }

  function clearDiagnosticPoll() {
    if (diagnosticPollTimer !== null) {
      clearTimeout(diagnosticPollTimer);
      diagnosticPollTimer = null;
    }
  }

  function scheduleDiagnosticPoll() {
    clearDiagnosticPoll();
    if (diagnostic?.status !== "running" && diagnostic?.status !== "cancelling") return;
    diagnosticPollTimer = setTimeout(() => {
      diagnosticPollTimer = null;
      void refreshDiagnostic();
    }, STORAGE_DIAGNOSTIC_POLL_MS);
  }

  function acceptDiagnostic(payload) {
    diagnostic = payload?.storageDiagnostic || null;
    renderDiagnostic();
    scheduleDiagnosticPoll();
    return diagnostic;
  }

  async function refreshDiagnostic() {
    if (diagnosticInFlight) return null;
    diagnosticInFlight = true;
    try {
      const payload = await getBridge(STORAGE_DIAGNOSTIC_ROUTE, {
        timeoutMs: DEFAULT_STORAGE_HEALTH_TIMEOUT_MS,
        affectsReachability: false
      });
      return acceptDiagnostic(payload);
    } catch (err) {
      clearDiagnosticPoll();
      setDiagnosticStatus("Unavailable", "warning");
      setExportAvailable(false);
      renderDiagnosticMessage(
        `Could not load the storage diagnostic: ${err?.message || err || "unknown error"}`
      );
      return null;
    } finally {
      diagnosticInFlight = false;
    }
  }

  async function startStorageDiagnostic(mode = "exact") {
    if (typeof postBridge !== "function") return null;
    const quick = mode === "quick";
    clearDiagnosticPoll();
    setExportAvailable(false);
    setDiagnosticStatus(quick ? "Starting check…" : "Starting full audit…");
    renderDiagnosticMessage(
      quick ? "Starting the quick check…" : "Starting the full storage audit…",
      mode
    );
    try {
      const payload = await postBridge(
        STORAGE_DIAGNOSTIC_ROUTE,
        quick ? { mode: "quick" } : {},
        { timeoutMs: DEFAULT_STORAGE_HEALTH_TIMEOUT_MS, affectsReachability: false }
      );
      return acceptDiagnostic(payload);
    } catch (err) {
      setExportAvailable(false);
      setDiagnosticStatus(quick ? "Check failed" : "Audit failed", "warning");
      renderDiagnosticMessage(
        `Could not start the ${quick ? "quick check" : "full audit"}: ${err?.message || err || "unknown error"}`,
        mode
      );
      return null;
    }
  }

  function startExactDiagnostic() {
    return startStorageDiagnostic("exact");
  }

  function startQuickCheck() {
    return startStorageDiagnostic("quick");
  }

  async function cancelExactDiagnostic() {
    if (typeof postBridge !== "function") return null;
    const runId = String(diagnostic?.runId || "").trim();
    if (!runId) {
      setDiagnosticStatus(
        "The audit stop needs the current run id; refresh the audit and try again.",
        "warning"
      );
      return null;
    }
    try {
      const payload = await postBridge(
        `${STORAGE_DIAGNOSTIC_ROUTE}/cancel`,
        { runId },
        {
          timeoutMs: DEFAULT_STORAGE_HEALTH_TIMEOUT_MS,
          affectsReachability: false,
          allowStatuses: [409]
        }
      );
      if (payload?.stale) {
        acceptDiagnostic(payload);
        setDiagnosticStatus(
          "Stop request was stale: the audit has already moved on. Refresh before trying again.",
          "warning"
        );
        return diagnostic;
      }
      return acceptDiagnostic(payload);
    } catch (err) {
      setExportAvailable(false);
      setDiagnosticStatus("Unavailable", "warning");
      renderDiagnosticMessage(
        `Could not cancel the full audit: ${err?.message || err || "unknown error"}`,
        "exact"
      );
      return null;
    }
  }

  async function cancelMaintenance() {
    if (
      maintenanceCancelInFlight
      || typeof postBridge !== "function"
      || !maintenanceRunning(maintenanceStatus)
    ) {
      return null;
    }
    const runId = String(maintenanceStatus?.runId || "").trim();
    if (!runId) {
      setMaintenanceStatus(
        "Maintenance stop needs the current run id; refresh the status and try again.",
        "warning"
      );
      return null;
    }
    maintenanceCancelInFlight = true;
    const previousStatus = maintenanceStatus;
    if (maintenanceStatus) {
      maintenanceStatus = {
        ...maintenanceStatus,
        status: "cancelling",
        phase: "cancelling",
        stage: "cancelling",
        cancelRequested: true
      };
    }
    setMaintenanceStatus(
      "Stopping maintenance after the current database step…",
      "warning"
    );
    renderMaintenanceProgress();
    try {
      const payload = await postBridge(
        `${STORAGE_MAINTENANCE_ROUTE}/cancel`,
        { runId },
        {
          timeoutMs: DEFAULT_STORAGE_HEALTH_TIMEOUT_MS,
          affectsReachability: false,
          allowStatuses: [409]
        }
      );
      const runtimeRetention = payload?.runtimeRetention || null;
      acceptMaintenanceStatus({ runtimeRetention, compaction: payload?.compaction });
      if (!runtimeRetention) scheduleMaintenancePoll();
      if (payload?.stale) {
        setMaintenanceStatus(
          "Stop request was stale: maintenance has already moved on. Refresh before trying again.",
          "warning"
        );
        scheduleMaintenancePoll();
        return payload;
      }
      if (payload?.ok === false) {
        maintenanceStatus = previousStatus;
        setMaintenanceStatus(
          `Could not stop maintenance: ${payload?.error || "unknown error"}`,
          "warning"
        );
        scheduleMaintenancePoll();
      }
      return payload;
    } catch (err) {
      maintenanceStatus = previousStatus;
      setMaintenanceStatus(
        `Could not stop maintenance: ${err?.message || err || "unknown error"}`,
        "warning"
      );
      scheduleMaintenancePoll();
      return null;
    } finally {
      maintenanceCancelInFlight = false;
      renderMaintenanceProgress();
    }
  }

  async function startMaintenance() {
    if (maintenanceInFlight || typeof postBridge !== "function") return null;
    maintenanceInFlight = true;
    maintenancePreviewRequestId += 1;
    maintenancePreview = null;
    renderMaintenancePreview();
    maintenancePollStartedAt = 0;
    const button = refs.adminStorageMaintenanceBtnEl;
    if (button) button.disabled = true;
    setMaintenanceStatus("Starting maintenance…");
    try {
      const payload = await postBridge(
        STORAGE_MAINTENANCE_ROUTE,
        {},
        { timeoutMs: DEFAULT_STORAGE_HEALTH_TIMEOUT_MS, affectsReachability: false }
      );
      const runtimeRetention = payload?.runtimeRetention || null;
      acceptMaintenanceStatus({ runtimeRetention, compaction: payload?.compaction });
      if (payload?.started) {
        if (!runtimeRetention || !maintenanceRunning(runtimeRetention)) {
          maintenanceStatus = {
            ...(runtimeRetention || {}),
            status: "running",
            running: true,
            phase: runtimeRetention?.phase || "starting",
            elapsedMs: runtimeRetention?.elapsedMs || 0
          };
          renderMaintenanceProgress();
          setMaintenanceStatus(
            "Maintenance started — older saved versions will be removed and the database compacted in the background."
          );
        }
        scheduleMaintenancePoll();
      } else if (payload?.alreadyRunning) {
        if (!runtimeRetention || !maintenanceRunning(runtimeRetention)) {
          maintenanceStatus = {
            ...(runtimeRetention || {}),
            status: "running",
            running: true,
            phase: runtimeRetention?.phase || "starting",
            elapsedMs: runtimeRetention?.elapsedMs || 0
          };
          renderMaintenanceProgress();
          setMaintenanceStatus("Maintenance is already running.", "warning");
        }
        scheduleMaintenancePoll();
      } else if (payload?.reason === "held-active-task") {
        setMaintenanceStatus(
          "Deferred while an active task is running; try again when it finishes.",
          "warning"
        );
      } else if (payload?.reason === "rebuild-running") {
        setMaintenanceStatus(
          "A feed rebuild is copying the database; run maintenance when it finishes.",
          "warning"
        );
      } else {
        setMaintenanceStatus(
          `Maintenance did not start: ${payload?.error || payload?.reason || "unknown reason"}`,
          "warning"
        );
      }
      return payload;
    } catch (err) {
      setMaintenanceStatus(
        `Could not start maintenance: ${err?.message || err || "unknown error"}`,
        "warning"
      );
      return null;
    } finally {
      maintenanceInFlight = false;
      if (button) button.disabled = false;
    }
  }

  function rebuildRunning(value = rebuild) {
    return Boolean(
      value
        && (
          value.running === true
          || String(value.status || "") === "running"
          || String(value.status || "") === "cancelling"
        )
    );
  }

  function rebuildDeleteRunning(value = rebuild) {
    return String(value?.backupDeleteStatus || "") === "running";
  }

  function rebuildStatusText(value) {
    if (!value) return { text: "Not run", tone: "" };
    const status = String(value.status || "idle");
    if (status === "running") return { text: "Rebuild running", tone: "" };
    if (status === "cancelling") return { text: "Stopping rebuild…", tone: "warning" };
    // A rebuild in flight outranks a delete record it has not cleared yet.
    const deleteStatus = String(value.backupDeleteStatus || "");
    if (deleteStatus === "running") {
      return { text: "Deleting the old database… Safe to leave this page open.", tone: "" };
    }
    if (deleteStatus === "failed") {
      return {
        text: `Delete failed: ${value.backupDeleteError || "unknown error"}`,
        tone: "warning"
      };
    }
    if (deleteStatus === "succeeded") return { text: "Old database deleted", tone: "" };
    if (status === "complete") return { text: "Rebuild complete", tone: "" };
    if (status === "superseded") {
      return { text: "Rebuild superseded by a database write", tone: "warning" };
    }
    if (status === "interrupted") {
      return { text: "Rebuild interrupted by a restart", tone: "warning" };
    }
    if (status === "failed") return { text: "Rebuild failed", tone: "warning" };
    if (status === "cancelled") return { text: "Rebuild stopped", tone: "warning" };
    if (status === "rolled-back") return { text: "Old database restored", tone: "" };
    return { text: "Not run", tone: "" };
  }

  function setRebuildStatus(text, tone = "") {
    const statusEl = refs.adminStorageRebuildStatusEl;
    if (!statusEl) return;
    statusEl.textContent = text;
    statusEl.setAttribute?.("data-tone", tone);
  }

  function renderRebuild() {
    if (refs.adminStorageRebuildBodyEl) {
      refs.adminStorageRebuildBodyEl.innerHTML = renderStorageRebuildHtml(rebuild, formatBytes);
    }
    // The retained copy is announced in the panel body: with Roll back and
    // Delete behind Advanced, a closed panel would otherwise hide the fact that
    // a rollback copy exists at all.
    const retainedEl = refs.adminStorageRetainedCopyEl;
    if (retainedEl) {
      const retainedHtml = renderStorageRetainedCopyHtml(rebuild, formatBytes);
      retainedEl.innerHTML = retainedHtml;
      retainedEl.hidden = !retainedHtml;
    }
    const status = rebuildStatusText(rebuild);
    setRebuildStatus(status.text, status.tone);
    const active = rebuildRunning();
    const deleteActive = rebuildDeleteRunning();
    const runButton = refs.adminStorageRebuildBtnEl;
    if (runButton) {
      runButton.disabled = rebuildInFlight || active || deleteActive;
      runButton.hidden = active;
    }
    // The rebuild card in the panel body and the Rebuild group in Advanced
    // share one Stop state, so the run is stoppable without opening Advanced.
    for (const cancelButton of [
      refs.adminStorageRebuildCancelBtnEl,
      refs.adminStorageRebuildStatusStopBtnEl
    ]) {
      if (!cancelButton) continue;
      cancelButton.hidden = !active;
      cancelButton.disabled = rebuildCancelInFlight || rebuild?.status === "cancelling";
    }
    const canRestore = rebuild?.canRollback === true && !active && !deleteActive;
    if (refs.adminStorageRebuildRollbackBtnEl) {
      refs.adminStorageRebuildRollbackBtnEl.hidden = !canRestore;
      refs.adminStorageRebuildRollbackBtnEl.disabled = rebuildInFlight || deleteActive;
    }
    if (refs.adminStorageRebuildBackupDeleteBtnEl) {
      refs.adminStorageRebuildBackupDeleteBtnEl.hidden = !canRestore;
      refs.adminStorageRebuildBackupDeleteBtnEl.disabled = rebuildInFlight || deleteActive;
    }
    renderSummaryStatus();
  }

  function stopRebuildPoll() {
    if (rebuildPollTimer !== null) {
      clearTimeout(rebuildPollTimer);
      rebuildPollTimer = null;
    }
    rebuildPollStartedAt = 0;
  }

  function scheduleRebuildPoll() {
    if (!rebuildRunning() && !rebuildDeleteRunning()) {
      stopRebuildPoll();
      return;
    }
    if (rebuildPollTimer !== null) return;
    if (shouldDefer()) return;
    if (!rebuildPollStartedAt) rebuildPollStartedAt = Date.now();
    const elapsed = Date.now() - rebuildPollStartedAt;
    if (elapsed >= REBUILD_POLL_MAX_MS) return;
    const delay = elapsed < MAINTENANCE_POLL_FAST_WINDOW_MS
      ? MAINTENANCE_POLL_FAST_MS
      : MAINTENANCE_POLL_SLOW_MS;
    rebuildPollTimer = setTimeout(() => {
      rebuildPollTimer = null;
      void refreshRebuildStatus();
    }, delay);
    rebuildPollTimer?.unref?.();
  }

  function acceptRebuild(payload) {
    if (payload?.storageRebuild !== undefined) rebuild = payload.storageRebuild;
    renderRebuild();
    const deletedRunId = String(rebuild?.backupDeleteRunId || "");
    if (
      String(rebuild?.backupDeleteStatus || "") === "succeeded"
      && deletedRunId
      && deletedRunId !== refreshedDeleteRunId
    ) {
      // The delete freed bytes outside this payload, so refresh the breakdown once
      // per completed run instead of leaving pre-delete free space on screen.
      refreshedDeleteRunId = deletedRunId;
      void load();
    }
    if (rebuildRunning() || rebuildDeleteRunning()) scheduleRebuildPoll();
    else stopRebuildPoll();
    return rebuild;
  }

  async function refreshRebuildStatus() {
    if (rebuildStatusInFlight || typeof getBridge !== "function") return null;
    rebuildStatusInFlight = true;
    try {
      const payload = await getBridge(STORAGE_REBUILD_ROUTE, {
        timeoutMs: DEFAULT_STORAGE_HEALTH_TIMEOUT_MS,
        affectsReachability: false
      });
      return acceptRebuild(payload);
    } catch (err) {
      if (rebuildRunning() || rebuildDeleteRunning()) {
        setRebuildStatus(
          `Rebuild status unavailable: ${err?.message || err || "unknown error"}. Retrying…`,
          "warning"
        );
        scheduleRebuildPoll();
      }
      return null;
    } finally {
      rebuildStatusInFlight = false;
    }
  }

  async function startRebuild() {
    if (rebuildInFlight || typeof postBridge !== "function") return null;
    rebuildInFlight = true;
    rebuildPollStartedAt = 0;
    setRebuildStatus("Starting rebuild…");
    try {
      const payload = await postBridge(
        STORAGE_REBUILD_ROUTE,
        {},
        { timeoutMs: DEFAULT_STORAGE_HEALTH_TIMEOUT_MS, affectsReachability: false }
      );
      acceptRebuild(payload);
      if (!payload?.started && !payload?.alreadyRunning) {
        const reason = String(payload?.reason || "");
        if (reason === "held-active-task") {
          setRebuildStatus(
            "Rebuild is deferred while an active task runs; try again when it finishes.",
            "warning"
          );
        } else if (reason === "backup-exists") {
          setRebuildStatus(
            "A rollback copy already exists. Roll back or delete it before rebuilding again.",
            "warning"
          );
        } else if (reason === "compaction-running") {
          setRebuildStatus("A compaction is running; wait for it to finish.", "warning");
        } else if (payload?.error) {
          setRebuildStatus(`Rebuild did not start: ${payload.error}`, "warning");
        }
      }
      if (payload?.started) scheduleRebuildPoll();
      return payload;
    } catch (err) {
      setRebuildStatus(
        `Could not start the rebuild: ${err?.message || err || "unknown error"}`,
        "warning"
      );
      return null;
    } finally {
      rebuildInFlight = false;
      renderRebuild();
    }
  }

  async function cancelRebuild() {
    if (
      rebuildCancelInFlight
      || typeof postBridge !== "function"
      || !rebuildRunning()
    ) {
      return null;
    }
    const runId = String(rebuild?.runId || "").trim();
    if (!runId) {
      setRebuildStatus(
        "Stopping the rebuild needs the current run id; refresh and try again.",
        "warning"
      );
      return null;
    }
    rebuildCancelInFlight = true;
    if (rebuild) rebuild = { ...rebuild, status: "cancelling", phase: "cancelling" };
    renderRebuild();
    try {
      const payload = await postBridge(
        `${STORAGE_REBUILD_ROUTE}/cancel`,
        { runId },
        {
          timeoutMs: DEFAULT_STORAGE_HEALTH_TIMEOUT_MS,
          affectsReachability: false,
          allowStatuses: [409]
        }
      );
      acceptRebuild(payload);
      if (payload?.stale) {
        setRebuildStatus(
          "Stop request was stale: the rebuild already moved on. Refresh before trying again.",
          "warning"
        );
      }
      return payload;
    } catch (err) {
      setRebuildStatus(
        `Could not stop the rebuild: ${err?.message || err || "unknown error"}`,
        "warning"
      );
      return null;
    } finally {
      rebuildCancelInFlight = false;
      renderRebuild();
    }
  }

  async function rollbackRebuild() {
    if (rebuildInFlight || typeof postBridge !== "function") return null;
    rebuildInFlight = true;
    setRebuildStatus("Restoring the old database…");
    try {
      const payload = await postBridge(
        `${STORAGE_REBUILD_ROUTE}/rollback`,
        {},
        {
          timeoutMs: DEFAULT_STORAGE_HEALTH_TIMEOUT_MS,
          affectsReachability: false,
          allowStatuses: [409]
        }
      );
      acceptRebuild(payload);
      if (!payload?.ok) {
        setRebuildStatus(
          `Could not restore the old database: ${payload?.error || "unknown error"}`,
          "warning"
        );
      }
      void load();
      return payload;
    } catch (err) {
      setRebuildStatus(
        `Could not restore the old database: ${err?.message || err || "unknown error"}`,
        "warning"
      );
      return null;
    } finally {
      rebuildInFlight = false;
      renderRebuild();
    }
  }

  async function deleteRebuildBackup() {
    if (rebuildInFlight || typeof postBridge !== "function") return null;
    const expectedBackupBytes = Math.max(0, Number(rebuild?.backupBytes) || 0);
    if (expectedBackupBytes <= 0) {
      setRebuildStatus(
        "The retained database size is unavailable; refresh before deleting it.",
        "warning"
      );
      return null;
    }
    const confirmed = confirmDelete(
      `Permanently delete the retained rollback copy (${formatBytes(expectedBackupBytes)})? `
      + "The current feed stays live, but rollback will no longer be possible. "
      + "This can take several minutes; you can leave this page open while it runs."
    );
    if (!confirmed) {
      setRebuildStatus("Delete cancelled; the rollback copy was kept.", "");
      return null;
    }
    rebuildInFlight = true;
    let finalStatus = "";
    let finalTone = "";
    setRebuildStatus("Starting delete of the retained old database…");
    try {
      const payload = await postBridge(
        `${STORAGE_REBUILD_ROUTE}/backup-delete`,
        { confirm: true, expectedBackupBytes },
        {
          timeoutMs: DEFAULT_STORAGE_HEALTH_TIMEOUT_MS,
          affectsReachability: false,
          allowStatuses: [400, 409]
        }
      );
      acceptRebuild(payload);
      if (!payload?.ok) {
        finalStatus = `Could not delete the old database: ${
          payload?.error || "unknown error"
        }`;
        finalTone = "warning";
      }
      return payload;
    } catch (err) {
      // The delete now runs in the bridge, so a failed response no longer means
      // a failed delete: the request may have been accepted before the transport
      // broke. Ask the bridge what actually happened instead of claiming failure.
      finalStatus = `Delete status unknown: ${
        err?.message || err || "unknown error"
      }. Refreshing…`;
      finalTone = "warning";
      void refreshRebuildStatus();
      return null;
    } finally {
      rebuildInFlight = false;
      renderRebuild();
      if (finalStatus) setRebuildStatus(finalStatus, finalTone);
    }
  }

  function exportExactDiagnostic() {
    if (diagnostic?.status !== "complete") return null;
    const exportedAt = new Date();
    const filename = storageDiagnosticExportFilename(diagnostic, exportedAt);
    const content = serializeStorageDiagnosticExport(diagnostic, exportedAt);
    try {
      downloadJson(filename, content);
    } catch (err) {
      setDiagnosticStatus("Export failed", "warning");
      console.error("Exact storage diagnostic export failed:", err);
      return null;
    }
    return { filename, content };
  }

  // The Action Center polls the reclaim route even while this panel is closed, so
  // a page reloaded during a live run only ever sees its finish through that
  // payload. Without this the summary would record the result only if the
  // operator happened to open the panel before the run settled.
  function acceptStorageReclaim(payload) {
    return reclaimPanel.observe(payload);
  }

  function acceptStorageHealth(payload) {
    const storage = payload?.storage || {};
    reconcileOutcomeIdentity(storage);
    acceptMaintenanceStatus(storage);
    const tableSizes = storage.tableSizes || null;
    if (!tableSizes) return null;
    healthRendered = true;
    render(tableSizes, storage.integrityCheck || null);
    setStatus(
      statusText(tableSizes),
      tableSizes.status === "partial" || tableSizes.status === "unavailable" ? "warning" : ""
    );
    return tableSizes;
  }

  async function load(options = {}) {
    if (inFlight) return null;
    inFlight = true;
    maintenancePollStartedAt = 0;
    setStatus("Loading…");
    renderMessage("Loading database storage details…");
    try {
      const payload = await getBridge(STORAGE_HEALTH_ROUTE, {
        timeoutMs,
        affectsReachability: false
      });
      const tableSizes = acceptStorageHealth(payload);
      if (refs.adminStorageRebuildBodyEl) void refreshRebuildStatus();
      if (options.reloadBackups !== false) void loadRuntimeBackups();
      // A plain read reuses the cached verdict; Refresh asks for a fresh one.
      await refreshReclaimHealth({ refreshVerdict: options.refreshVerdict === true });
      if (!tableSizes) {
        setStatus("Unavailable", "warning");
        renderMessage("Storage health did not include a table-size breakdown.");
      }
      return tableSizes;
    } catch (err) {
      setStatus("Unavailable", "warning");
      renderMessage(`Could not load storage health: ${err?.message || err || "unknown error"}`);
      return null;
    } finally {
      inFlight = false;
    }
  }

  function init() {
    if (refreshBound) return;
    refreshBound = true;
    // The panel starts collapsed, so the first open is the read. Refresh stays
    // the explicit override when the panel is already loaded.
    refs.adminStorageTablesEl?.addEventListener?.("toggle", () => {
      if (refs.adminStorageTablesEl?.open === true && !healthRendered) void load();
    });
    // The button lives inside the summary, so it must not toggle the disclosure.
    refs.adminStorageTablesOutcomeDismissBtnEl?.addEventListener?.("click", event => {
      event.preventDefault?.();
      event.stopPropagation?.();
      dismissOutcome();
    });
    // Paint a result restored from the last session before anything is read: the
    // panel starts collapsed, so this span is the whole visible outcome.
    renderSummaryStatus();
    reclaimPanel.init();
    refs.adminStorageTablesRefreshBtnEl?.addEventListener?.("click", () =>
      load({ refreshVerdict: true })
    );
    refs.adminStorageQuickCheckBtnEl?.addEventListener?.("click", () => startQuickCheck());
    refs.adminStorageMaintenancePreviewBtnEl?.addEventListener?.("click", () =>
      previewMaintenance()
    );
    refs.adminStorageMaintenanceBtnEl?.addEventListener?.("click", () => startMaintenance());
    refs.adminStorageMaintenanceCancelBtnEl?.addEventListener?.("click", () =>
      cancelMaintenance()
    );
    refs.adminStorageMaintenanceStatusStopBtnEl?.addEventListener?.("click", () =>
      cancelMaintenance()
    );
    refs.adminStorageRebuildBtnEl?.addEventListener?.("click", () => startRebuild());
    refs.adminStorageRebuildCancelBtnEl?.addEventListener?.("click", () => cancelRebuild());
    refs.adminStorageRebuildStatusStopBtnEl?.addEventListener?.("click", () => cancelRebuild());
    refs.adminStorageRebuildRollbackBtnEl?.addEventListener?.("click", () => rollbackRebuild());
    refs.adminStorageRebuildBackupDeleteBtnEl?.addEventListener?.("click", () =>
      deleteRebuildBackup()
    );
    refs.adminStorageDiagnosticBtnEl?.addEventListener?.("click", () => startExactDiagnostic());
    refs.adminStorageDiagnosticCancelBtnEl?.addEventListener?.("click", () =>
      cancelExactDiagnostic()
    );
    refs.adminStorageDiagnosticExportBtnEl?.addEventListener?.("click", () =>
      exportExactDiagnostic()
    );
    backupEl("adminStorageBackupRefreshBtnEl")?.addEventListener?.("click", () =>
      loadRuntimeBackups()
    );
    backupEl("adminStorageBackupRestoreBtnEl")?.addEventListener?.("click", () =>
      restoreRuntimeBackup()
    );
    backupEl("adminStorageBackupUploadBtnEl")?.addEventListener?.("click", () =>
      backupEl("adminStorageBackupUploadInputEl")?.click?.()
    );
    backupEl("adminStorageBackupDownloadBtnEl")?.addEventListener?.("click", () =>
      downloadLatestBackup()
    );
    backupEl("adminStorageBackupUploadInputEl")?.addEventListener?.("change", () =>
      restoreBackupFromFile()
    );
    backupEl("adminStorageBackupSelectEl")?.addEventListener?.("change", () =>
      renderBackupControls()
    );
  }

  return {
    init,
    load,
    acceptStorageHealth,
    acceptStorageReclaim,
    refreshMaintenanceStatus,
    stopMaintenancePoll,
    refreshDiagnostic,
    startStorageDiagnostic,
    previewMaintenance,
    startMaintenance,
    cancelMaintenance,
    acceptRebuild,
    refreshRebuildStatus,
    stopRebuildPoll,
    startRebuild,
    cancelRebuild,
    rollbackRebuild,
    deleteRebuildBackup,
    startQuickCheck,
    startExactDiagnostic,
    cancelExactDiagnostic,
    exportExactDiagnostic,
    loadRuntimeBackups,
    restoreRuntimeBackup,
    restoreBackupFromFile,
    downloadLatestBackup
  };
}
