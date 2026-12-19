import test from "node:test";
import assert from "node:assert/strict";

import {
  LOCAL_DATA_RUNTIME_METHODS,
  assertLocalDataRuntime
} from "../../../frontend/local-data/runtime-contract.js";
import {
  createStorageMock,
  importFresh
} from "./helpers/browser-test-helpers.mjs";

function setupBrowserGlobals() {
  const localStorage = createStorageMock();
  const sessionStorage = createStorageMock();
  const indexedDb = { open() { throw new Error("unexpected IndexedDB open"); } };
  global.localStorage = localStorage;
  global.indexedDB = indexedDb;
  global.window = {
    indexedDB: indexedDb,
    localStorage,
    sessionStorage,
    addEventListener: () => {},
    prompt: () => "Test User"
  };
}

function setupDesktopGlobals() {
  const localStorage = createStorageMock();
  const sessionStorage = createStorageMock();
  const eventListeners = new Map();
  const intervalHandlers = [];
  const fetchCalls = [];
  global.window = {
    localStorage,
    sessionStorage,
    setInterval(handler) {
      intervalHandlers.push(handler);
      return intervalHandlers.length;
    },
    clearInterval: () => {},
    addEventListener(name, handler) {
      eventListeners.set(name, handler);
    },
    prompt: () => "Desktop User"
  };
  Object.defineProperty(globalThis, "navigator", {
    value: {
      sendBeacon: () => true
    },
    configurable: true,
    writable: true
  });
  global.Blob = class Blob {
    constructor(parts, options = {}) {
      this.parts = parts;
      this.type = options.type || "";
    }
  };
  global.fetch = async url => {
    const normalizedUrl = String(url);
    fetchCalls.push(normalizedUrl);
    if (normalizedUrl.includes("/desktop-local-data/session")) {
      return {
        ok: true,
        json: async () => ({
          ok: true,
          user: null,
          desktopSession: {
            sessionId: "desktop-session-1",
            ownerToken: "desktop-owner-1",
            lastActivityAt: "2026-04-15T10:00:00Z"
          }
        })
      };
    }
    if (normalizedUrl.includes("/app/desktop-session-lifecycle")) {
      return {
        ok: true,
        json: async () => ({ ok: true })
      };
    }
    if (normalizedUrl.includes("/ops/task-state")) {
      return {
        ok: true,
        json: async () => ({ tasks: [], count: 0 })
      };
    }
    if (normalizedUrl.includes("/app/update-status")) {
      return {
        ok: true,
        json: async () => ({ availability: "unknown", downloadState: "idle", installState: "idle" })
      };
    }
    throw new Error(`unexpected fetch: ${url}`);
  };
  return { eventListeners, fetchCalls, intervalHandlers };
}

test("assertLocalDataRuntime rejects missing required methods", () => {
  assert.throws(
    () => assertLocalDataRuntime({ APPLICATION_STATUSES: [] }, "test runtime"),
    /missing methods/i
  );
});

test("browser local-data client conforms to shared runtime contract", async () => {
  setupBrowserGlobals();
  const { initBrowserLocalDataClient } = await importFresh(
    "../../../frontend/shared/local-data/browser-client.js",
    { relativeTo: import.meta.url }
  );
  const api = initBrowserLocalDataClient();

  assert.equal(assertLocalDataRuntime(api, "browser runtime"), api);
  for (const methodName of LOCAL_DATA_RUNTIME_METHODS) {
    assert.equal(typeof api[methodName], "function", `browser runtime missing ${methodName}`);
  }
  assert.deepEqual(api.APPLICATION_STATUSES, ["bookmark", "applied", "interview_1", "interview_2", "offer", "rejected"]);
  assert.equal(api.getAttachmentOpenUrl("u1", "job_1", "att_1"), "");
  assert.equal(api.getAttachmentDownloadUrl("u1", "job_1", "att_1"), "");
  assert.equal(api.getBackupExportUrl("u1"), "");
  assert.equal(global.window.JobAppLocalData, api);
});

test("desktop local-data client conforms to shared runtime contract", async () => {
  const { fetchCalls } = setupDesktopGlobals();
  const { awaitDesktopBootstrap, initDesktopLocalDataClient } = await importFresh(
    "../../../frontend/shared/local-data/desktop-client.js",
    { relativeTo: import.meta.url }
  );
  const api = initDesktopLocalDataClient();
  await awaitDesktopBootstrap();
  await new Promise(resolve => setTimeout(resolve, 0));
  await Promise.resolve();

  assert.equal(assertLocalDataRuntime(api, "desktop runtime"), api);
  for (const methodName of LOCAL_DATA_RUNTIME_METHODS) {
    assert.equal(typeof api[methodName], "function", `desktop runtime missing ${methodName}`);
  }
  assert.deepEqual(api.APPLICATION_STATUSES, ["bookmark", "applied", "interview_1", "interview_2", "offer", "rejected"]);
  assert.equal(typeof api.getAttachmentOpenUrl("u1", "job_1", "att_1"), "string");
  assert.equal(typeof api.getAttachmentDownloadUrl("u1", "job_1", "att_1"), "string");
  assert.equal(typeof api.getBackupExportUrl("u1"), "string");
  assert.match(api.getBackupExportUrl("u1"), /includeFiles=1/);
  assert.match(api.getBackupExportUrl("u1", { includeFiles: false }), /includeFiles=0/);
  assert.equal(global.window.JobAppLocalData, api);
  assert.ok(fetchCalls.some(url => url.includes("/ops/task-state?view=summary")));
});

test("container runtime resolves bridge-backed local data without desktop mode", async () => {
  const sessionStorage = createStorageMock();
  globalThis.BALUFFO_FRONTEND_RUNTIME_CONFIG = Object.freeze({
    bridge: {
      sameOrigin: true
    },
    runtime: {
      mode: "container",
      localDataMode: "bridge"
    }
  });
  global.window = {
    location: { href: "http://192.168.50.61:8877/jobs.html" },
    sessionStorage
  };

  const {
    appendDesktopRuntimeQueryParams,
    resolveBridgeLocalDataMode,
    resolveDesktopRuntimeMode,
    resolveRuntimeMode
  } = await importFresh("../../../frontend/shared/local-data/runtime-context.js", {
    relativeTo: import.meta.url
  });

  assert.equal(resolveRuntimeMode(), "container");
  assert.equal(resolveDesktopRuntimeMode(), false);
  assert.equal(resolveBridgeLocalDataMode(), true);
  const nextUrl = appendDesktopRuntimeQueryParams("saved.html");
  assert.equal(nextUrl.pathname, "/saved.html");
  assert.equal(nextUrl.searchParams.has("desktop"), false);
  assert.equal(sessionStorage.getItem("baluffo_runtime_mode"), "container");
  delete globalThis.BALUFFO_FRONTEND_RUNTIME_CONFIG;
});
