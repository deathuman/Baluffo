import { assertLocalDataRuntime } from "./runtime-contract.js";

export function toResult(data, error = "") {
  const normalizedError = String(error || "");
  return {
    ok: !normalizedError,
    data,
    error: normalizedError
  };
}

export function getLocalDataApi() {
  // Intentional compatibility boundary: runtime continues to expose this global for now.
  return window.JobAppLocalData || null;
}

export function getValidatedLocalDataApi(label = "window.JobAppLocalData") {
  const api = getLocalDataApi();
  if (!api) {
    return null;
  }
  return assertLocalDataRuntime(api, label);
}

function ensureApi(api, actionName) {
  if (!api) {
    throw new Error(`Local data API unavailable for ${actionName}.`);
  }
}

export const authService = {
  isReady() {
    const api = getLocalDataApi();
    return Boolean(api && typeof api.isReady === "function" && api.isReady());
  },
  getCurrentUser() {
    const api = getLocalDataApi();
    return api && typeof api.getCurrentUser === "function" ? api.getCurrentUser() : null;
  },
  onAuthStateChanged(callback) {
    const api = getLocalDataApi();
    ensureApi(api, "onAuthStateChanged");
    return api.onAuthStateChanged(callback);
  },
  async signIn() {
    try {
      const api = getLocalDataApi();
      ensureApi(api, "signIn");
      await api.signIn();
      return toResult(true);
    } catch (err) {
      return toResult(null, err?.message || "Sign in failed.");
    }
  },
  async signOut() {
    try {
      const api = getLocalDataApi();
      ensureApi(api, "signOut");
      await api.signOut();
      return toResult(true);
    } catch (err) {
      return toResult(null, err?.message || "Sign out failed.");
    }
  }
};

export const savedJobsService = {
  async saveJobForUser(uid, job) {
    try {
      const api = getLocalDataApi();
      ensureApi(api, "saveJobForUser");
      await api.saveJobForUser(uid, job);
      return toResult(true);
    } catch (err) {
      return toResult(null, err?.message || "Could not save job.");
    }
  },
  async removeSavedJobForUser(uid, jobKey) {
    try {
      const api = getLocalDataApi();
      ensureApi(api, "removeSavedJobForUser");
      await api.removeSavedJobForUser(uid, jobKey);
      return toResult(true);
    } catch (err) {
      return toResult(null, err?.message || "Could not remove saved job.");
    }
  },
  async getSavedJobKeys(uid) {
    try {
      const api = getLocalDataApi();
      ensureApi(api, "getSavedJobKeys");
      const keys = await api.getSavedJobKeys(uid);
      return toResult(Array.isArray(keys) ? keys : []);
    } catch (err) {
      return toResult([], err?.message || "Could not load saved jobs.");
    }
  },
  subscribeSavedJobs(uid, callback) {
    const api = getLocalDataApi();
    ensureApi(api, "subscribeSavedJobs");
    return api.subscribeSavedJobs(uid, callback);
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
  async checkJobAvailability(availabilityId) {
    try {
      const api = getLocalDataApi();
      ensureApi(api, "checkJobAvailability");
      return toResult(await api.checkJobAvailability(availabilityId));
    } catch (err) {
      return toResult(null, err?.message || "Could not start availability check.");
    }
  },
  async getJobAvailabilityCheckStatus(runId) {
    try {
      const api = getLocalDataApi();
      ensureApi(api, "getJobAvailabilityCheckStatus");
      return toResult(await api.getJobAvailabilityCheckStatus(runId));
    } catch (err) {
      return toResult(null, err?.message || "Could not read availability check status.");
    }
  }
};

export const adminService = {
  async getAdminOverview(options) {
    try {
      const api = getLocalDataApi();
      ensureApi(api, "getAdminOverview");
      const shouldForwardOptions =
        options && typeof options === "object" && Object.keys(options).length > 0;
      const data = shouldForwardOptions
        ? await api.getAdminOverview(options)
        : await api.getAdminOverview();
      return toResult(data || { users: [], totals: {} });
    } catch (err) {
      return toResult({ users: [], totals: {} }, err?.message || "Could not load admin overview.");
    }
  },
  async checkJobAvailability(availabilityId) {
    try {
      const api = getLocalDataApi();
      ensureApi(api, "checkJobAvailability");
      return toResult(await api.checkJobAvailability(availabilityId));
    } catch (err) {
      return toResult(null, err?.message || "Could not start availability check.");
    }
  },
  async wipeAccountAdmin(uid) {
    try {
      const api = getLocalDataApi();
      ensureApi(api, "wipeAccountAdmin");
      await api.wipeAccountAdmin(uid);
      return toResult(true);
    } catch (err) {
      return toResult(null, err?.message || "Could not wipe account.");
    }
  }
};
