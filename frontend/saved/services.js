import {
  getLocalDataApi,
  toResult,
  authService
} from "../local-data/services.js";
import {
  previewBackupImport as desktopPreviewBackupImport,
  listPreImportBackups as desktopListPreImportBackups
} from "../shared/local-data/desktop/backup-import.js";

// The saved page can boot before the bridge installs window.JobAppLocalData.
// Wait briefly so the hinted saved-jobs request still overlaps the session
// bootstrap instead of being dropped.
function waitForLocalDataApi(timeoutMs = 2000, intervalMs = 25) {
  if (typeof window === "undefined") return Promise.resolve(null);
  const existing = getLocalDataApi();
  if (existing) return Promise.resolve(existing);
  return new Promise(resolve => {
    const startedAt = Date.now();
    const poll = () => {
      const api = getLocalDataApi();
      if (api || Date.now() - startedAt >= timeoutMs) {
        resolve(api || null);
        return;
      }
      setTimeout(poll, intervalMs);
    };
    setTimeout(poll, 0);
  });
}

export function isSavedApiReady() {
  return authService.isReady();
}

export const savedPageService = {
  isAvailable() {
    return Boolean(getLocalDataApi());
  },
  async prefetchSavedJobs(uid) {
    const api = await waitForLocalDataApi();
    if (!api || typeof api.prefetchSavedJobs !== "function") return null;
    try {
      return await api.prefetchSavedJobs(uid);
    } catch {
      return null;
    }
  },
  subscribeSavedJobs(uid, onChange, onError) {
    const api = getLocalDataApi();
    if (!api || typeof api.subscribeSavedJobs !== "function") {
      if (typeof onError === "function") {
        onError(new Error("Local data API unavailable for subscribeSavedJobs."));
      }
      return () => {};
    }
    return api.subscribeSavedJobs(uid, onChange, onError);
  },
  canTransitionPhase(currentPhase, nextPhase) {
    const api = getLocalDataApi();
    if (!api || typeof api.canTransitionPhase !== "function") return null;
    return Boolean(api.canTransitionPhase(currentPhase, nextPhase));
  },
  async saveJobForUser(uid, job, options = {}) {
    try {
      const api = getLocalDataApi();
      if (!api || typeof api.saveJobForUser !== "function") {
        throw new Error("Local data API unavailable for saveJobForUser.");
      }
      const data = await api.saveJobForUser(uid, job, options);
      return toResult(data);
    } catch (err) {
      return toResult(null, err?.message || "Could not save job.");
    }
  },
  async removeSavedJobForUser(uid, jobKey) {
    try {
      const api = getLocalDataApi();
      if (!api || typeof api.removeSavedJobForUser !== "function") {
        throw new Error("Local data API unavailable for removeSavedJobForUser.");
      }
      await api.removeSavedJobForUser(uid, jobKey);
      return toResult(true);
    } catch (err) {
      return toResult(null, err?.message || "Could not remove saved job.");
    }
  },
  async updateApplicationStatus(uid, jobKey, status, options = {}) {
    try {
      const api = getLocalDataApi();
      if (!api || typeof api.updateApplicationStatus !== "function") {
        throw new Error("Local data API unavailable for updateApplicationStatus.");
      }
      await api.updateApplicationStatus(uid, jobKey, status, options);
      return toResult(true);
    } catch (err) {
      return toResult(null, err?.message || "Could not update application status.");
    }
  },
  async updateApplicationTracking(uid, jobKey, tracking, options = {}) {
    try {
      const api = getLocalDataApi();
      if (!api || typeof api.updateApplicationTracking !== "function") {
        throw new Error("Local data API unavailable for updateApplicationTracking.");
      }
      await api.updateApplicationTracking(uid, jobKey, tracking, options);
      return toResult(true);
    } catch (err) {
      return toResult(null, err?.message || "Could not update application tracking.");
    }
  },
  async updateJobNotes(uid, jobKey, notes, options = {}) {
    try {
      const api = getLocalDataApi();
      if (!api || typeof api.updateJobNotes !== "function") {
        throw new Error("Local data API unavailable for updateJobNotes.");
      }
      await api.updateJobNotes(uid, jobKey, notes, options);
      return toResult(true);
    } catch (err) {
      return toResult(null, err?.message || "Could not update notes.");
    }
  },
  async acknowledgeAvailabilityAttention(uid, options = {}) {
    try {
      const api = getLocalDataApi();
      if (!api || typeof api.acknowledgeAvailabilityAttention !== "function") {
        throw new Error("Availability attention is only available in desktop or container mode.");
      }
      return toResult(await api.acknowledgeAvailabilityAttention(uid, options));
    } catch (err) {
      return toResult(null, err?.message || "Could not acknowledge availability update.");
    }
  },
  async getAvailabilityAttention(uid) {
    try {
      const api = getLocalDataApi();
      if (!api || typeof api.getAvailabilityAttention !== "function") {
        return toResult({ count: 0, events: [] });
      }
      return toResult(await api.getAvailabilityAttention(uid));
    } catch (err) {
      return toResult(
        { count: 0, events: [] },
        err?.message || "Could not load availability attention."
      );
    }
  },
  async getAvailabilityOverlay(uid) {
    try {
      const api = getLocalDataApi();
      if (!api || typeof api.getAvailabilityOverlay !== "function") {
        return toResult({ rows: [] });
      }
      return toResult(await api.getAvailabilityOverlay(uid));
    } catch (err) {
      return toResult({ rows: [] }, err?.message || "Could not load availability status.");
    }
  },
  async manageAvailabilityReport(uid, jobKey, action) {
    try {
      const api = getLocalDataApi();
      if (!api || typeof api.manageAvailabilityReport !== "function") {
        throw new Error("Availability reports are only available in desktop or container mode.");
      }
      return toResult(await api.manageAvailabilityReport(uid, jobKey, action));
    } catch (err) {
      return toResult(null, err?.message || "Could not update availability report.");
    }
  },
  async checkJobAvailability(availabilityId) {
    try {
      const api = getLocalDataApi();
      if (!api || typeof api.checkJobAvailability !== "function") {
        throw new Error("Availability checks are only available in desktop or container mode.");
      }
      return toResult(await api.checkJobAvailability(availabilityId));
    } catch (err) {
      return toResult(null, err?.message || "Could not start availability check.");
    }
  },
  async getJobAvailabilityCheckStatus(runId) {
    try {
      const api = getLocalDataApi();
      if (!api || typeof api.getJobAvailabilityCheckStatus !== "function") {
        throw new Error("Availability checks are only available in desktop or container mode.");
      }
      return toResult(await api.getJobAvailabilityCheckStatus(runId));
    } catch (err) {
      return toResult(null, err?.message || "Could not read availability check status.");
    }
  },
  async listAttachmentsForJob(uid, jobKey) {
    try {
      const api = getLocalDataApi();
      if (!api || typeof api.listAttachmentsForJob !== "function") {
        throw new Error("Local data API unavailable for listAttachmentsForJob.");
      }
      const data = await api.listAttachmentsForJob(uid, jobKey);
      return toResult(Array.isArray(data) ? data : []);
    } catch (err) {
      return toResult([], err?.message || "Could not list attachments.");
    }
  },
  async addAttachmentForJob(uid, jobKey, fileMeta, blob) {
    try {
      const api = getLocalDataApi();
      if (!api || typeof api.addAttachmentForJob !== "function") {
        throw new Error("Local data API unavailable for addAttachmentForJob.");
      }
      const data = await api.addAttachmentForJob(uid, jobKey, fileMeta, blob);
      return toResult(data);
    } catch (err) {
      return toResult(null, err?.message || "Could not add attachment.");
    }
  },
  async getAttachmentBlob(uid, jobKey, attachmentId) {
    try {
      const api = getLocalDataApi();
      if (!api || typeof api.getAttachmentBlob !== "function") {
        throw new Error("Local data API unavailable for getAttachmentBlob.");
      }
      const data = await api.getAttachmentBlob(uid, jobKey, attachmentId);
      if (data && typeof data === "object" && data.blob instanceof Blob) {
        return toResult({
          blob: data.blob,
          filename: String(data.filename || ""),
          contentType: String(data.contentType || data.blob?.type || "")
        });
      }
      return toResult({
        blob: data instanceof Blob ? data : null,
        filename: "",
        contentType: data instanceof Blob ? String(data.type || "") : ""
      });
    } catch (err) {
      return toResult(null, err?.message || "Could not read attachment.");
    }
  },
  getAttachmentOpenUrl(uid, jobKey, attachmentId) {
    const api = getLocalDataApi();
    if (!api || typeof api.getAttachmentOpenUrl !== "function") return "";
    return String(api.getAttachmentOpenUrl(uid, jobKey, attachmentId) || "");
  },
  getAttachmentDownloadUrl(uid, jobKey, attachmentId) {
    const api = getLocalDataApi();
    if (!api || typeof api.getAttachmentDownloadUrl !== "function") return "";
    return String(api.getAttachmentDownloadUrl(uid, jobKey, attachmentId) || "");
  },
  async deleteAttachmentForJob(uid, jobKey, attachmentId) {
    try {
      const api = getLocalDataApi();
      if (!api || typeof api.deleteAttachmentForJob !== "function") {
        throw new Error("Local data API unavailable for deleteAttachmentForJob.");
      }
      await api.deleteAttachmentForJob(uid, jobKey, attachmentId);
      return toResult(true);
    } catch (err) {
      return toResult(null, err?.message || "Could not delete attachment.");
    }
  },
  async listActivityForUser(uid, limit = 400) {
    try {
      const api = getLocalDataApi();
      if (!api || typeof api.listActivityForUser !== "function") {
        throw new Error("Local data API unavailable for listActivityForUser.");
      }
      const data = await api.listActivityForUser(uid, limit);
      return toResult(Array.isArray(data) ? data : []);
    } catch (err) {
      return toResult([], err?.message || "Could not load activity.");
    }
  },
  async exportProfileData(uid, options = {}) {
    try {
      const api = getLocalDataApi();
      if (!api || typeof api.exportProfileData !== "function") {
        throw new Error("Local data API unavailable for exportProfileData.");
      }
      const data = await api.exportProfileData(uid, options);
      return toResult(data || {});
    } catch (err) {
      return toResult(null, err?.message || "Could not export backup.");
    }
  },
  getBackupExportUrl(uid, options = {}) {
    const api = getLocalDataApi();
    if (!api || typeof api.getBackupExportUrl !== "function") return "";
    return String(api.getBackupExportUrl(uid, options) || "");
  },
  async previewBackupImport(uid, payload) {
    try {
      const api = getLocalDataApi();
      const data = typeof api?.previewBackupImport === "function"
        ? await api.previewBackupImport(uid, payload)
        : await desktopPreviewBackupImport(uid, payload);
      return toResult(data || {});
    } catch (err) {
      return toResult(null, err?.message || "Could not preview backup import.");
    }
  },
  async listPreImportBackups(uid) {
    try {
      const api = getLocalDataApi();
      const data = typeof api?.listPreImportBackups === "function"
        ? await api.listPreImportBackups(uid)
        : await desktopListPreImportBackups(uid);
      return toResult(Array.isArray(data) ? data : []);
    } catch (err) {
      return toResult([], err?.message || "Could not load pre-import copies.");
    }
  },
  async importProfileData(uid, payload, options = {}) {
    try {
      const api = getLocalDataApi();
      if (!api || typeof api.importProfileData !== "function") {
        throw new Error("Local data API unavailable for importProfileData.");
      }
      const data = await api.importProfileData(uid, payload, options);
      return toResult(data || {});
    } catch (err) {
      return toResult(null, err?.message || "Could not import backup.");
    }
  }
};

export { authService as savedAuthService };
