/**
 * Saved page backup: export and import profile data (saved jobs, history, attachments).
 * Runtime passes deps (currentUser, services, UI callbacks) and calls runExportBackup / runImportBackup.
 */
import { buildBackupZipBlob, parseBackupInputFile } from "../data-source.js";

function startBlobDownload(blob, filename) {
  const a = document.createElement("a");
  a.href = URL.createObjectURL(blob);
  a.download = filename;
  a.click();
  URL.revokeObjectURL(a.href);
}

/**
 * @param {object} deps
 * @param {object|null} deps.currentUser
 * @param {import("../services.js").SavedPageService} deps.savedPageService
 * @param {boolean} deps.includeFiles - from export-include-files checkbox
 * @param {function(string, string, object?): void} deps.showToast
 */
export async function runExportBackup(deps) {
  const { currentUser, savedPageService, includeFiles, showToast } = deps;
  if (!currentUser || !savedPageService?.isAvailable()) return;

  try {
    const date = new Date().toISOString().slice(0, 10);
    const filename = `baluffo-backup-${currentUser.uid}-${date}.${includeFiles ? "zip" : "json"}`;
    const directExportUrl = savedPageService.getBackupExportUrl(currentUser.uid, { includeFiles });
    if (directExportUrl) {
      const response = await fetch(directExportUrl);
      if (!response.ok) throw new Error("Could not export backup.");
      startBlobDownload(await response.blob(), filename);
      showToast("Backup download requested. Check your browser downloads.", "success");
      return;
    }
    const payloadResult = await savedPageService.exportProfileData(currentUser.uid, {
      includeFiles
    });
    if (!payloadResult.ok) throw new Error(payloadResult.error || "Could not export backup.");
    const payload = payloadResult.data || {};
    let blob;
    if (includeFiles) {
      blob = await buildBackupZipBlob(payload);
    } else {
      const text = JSON.stringify(payload, null, 2);
      blob = new Blob([text], { type: "application/json" });
    }
    startBlobDownload(blob, filename);
    const counts = payload?.counts || {};
    const schemaVersion = payload?.schemaVersion ?? payload?.version ?? "?";
    const jobsCount = Number(counts.savedJobs) || 0;
    const historyCount = Number(counts.historyEvents) || 0;
    const attachmentsCount = Number(counts.attachments) || 0;
    showToast(
      `Backup exported (v${schemaVersion}) · Jobs ${jobsCount} · History ${historyCount} · Attachments ${attachmentsCount}`,
      "success",
      { durationMs: 4600 }
    );
  } catch (err) {
    console.error("Backup export failed:", err);
    showToast("Could not export backup.", "error");
  }
}

function importConfirmationMessage(preview, payload, currentUser) {
  const known = value => (value !== undefined && Number.isFinite(Number(value)) ? Number(value) : "unknown");
  const current = preview?.current || {};
  const incoming = preview?.incoming || {};
  const count = value => Math.max(0, Number(value) || 0);
  const incomingJobs = incoming.savedJobs ?? payload?.savedJobs?.length;
  const incomingAttachments = incoming.attachments ?? payload?.attachments?.length;
  const profile = preview?.profileName || currentUser?.name || currentUser?.uid || "current profile";
  return `Import backup into ${profile}? Current data: ${known(current.savedJobs)} saved jobs and ${known(current.attachments)} attachments. Incoming backup: ${count(incomingJobs)} saved jobs and ${count(incomingAttachments)} attachments. A timestamped copy is saved first.`;
}

async function requestImportConfirmation(deps, message) {
  if (typeof deps.confirmImport === "function") return Boolean(await deps.confirmImport(message));
  if (typeof deps.requestConfirmationDialog === "function") {
    return Boolean(
      await deps.requestConfirmationDialog({
        title: "Import backup?",
        description: message,
        confirmLabel: "Import backup",
        cancelLabel: "Cancel"
      })
    );
  }
  if (typeof globalThis.confirm === "function") return Boolean(globalThis.confirm(message));
  return false;
}

/**
 * @param {File|null} file
 * @param {object} deps
 * @param {object|null} deps.currentUser
 * @param {import("../services.js").SavedPageService} deps.savedPageService
 * @param {function(string, string, object?): void} deps.showToast
 * @param {function(): Promise<void>} deps.refreshActivityLog
 */
export async function runImportBackup(file, deps) {
  const { currentUser, savedPageService, showToast, refreshActivityLog } = deps;
  if (!currentUser || !savedPageService?.isAvailable()) return;

  try {
    const payload = await parseBackupInputFile(file);
    let preview = null;
    if (typeof savedPageService.previewBackupImport === "function") {
      const previewEnvelope = await savedPageService.previewBackupImport(currentUser.uid, payload);
      if (previewEnvelope?.ok) preview = previewEnvelope.data || null;
    }
    const confirmed = await requestImportConfirmation(
      deps,
      importConfirmationMessage(preview, payload, currentUser)
    );
    if (!confirmed) {
      showToast("Import cancelled; nothing changed.", "info", { durationMs: 3600 });
      return;
    }
    const resultEnvelope = await savedPageService.importProfileData(currentUser.uid, payload, {
      confirm: true
    });
    if (!resultEnvelope.ok) throw new Error(resultEnvelope.error || "Could not import backup.");
    const result = resultEnvelope.data || {};
    const created = Number(result?.created) || 0;
    const updated = Number(result?.updated) || 0;
    const skippedInvalid = Number(result?.skippedInvalid) || 0;
    const historyAdded = Number(result?.historyAdded) || 0;
    const attachmentsAdded = Number(result?.attachmentsAdded) || 0;
    const attachmentsHydrated = Number(result?.attachmentsHydrated) || 0;
    const warningCount = Array.isArray(result?.warnings) ? result.warnings.length : 0;
    showToast(
      `Backup imported · Created ${created} · Updated ${updated} · Skipped ${skippedInvalid} · History +${historyAdded} · Attachments +${attachmentsAdded} · Files hydrated ${attachmentsHydrated}`,
      "success",
      { durationMs: 6400 }
    );
    if (warningCount > 0) {
      showToast(`${warningCount} non-fatal import warnings.`, "info", { durationMs: 4200 });
    }
    await refreshActivityLog();
    if (typeof deps.refreshPreImportCopies === "function") {
      await deps.refreshPreImportCopies();
    }
  } catch (err) {
    console.error("Backup import failed:", err);
    const detail = String(err?.message || "");
    const message = /pre-import copy/i.test(detail)
      ? detail
      : "Could not import backup file.";
    showToast(message, "error");
  }
}
