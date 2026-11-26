import test from "node:test";
import assert from "node:assert/strict";

import { createStorageBreakdownController } from "../../../frontend/admin/app/storage-breakdown.js";
import { createElement } from "./helpers/admin-controller-test-helpers.mjs";

const settle = () => new Promise(resolve => setImmediate(resolve));

async function waitFor(predicate, message) {
  for (let attempt = 0; attempt < 20; attempt += 1) {
    if (predicate()) return;
    await settle();
  }
  assert.fail(message);
}

function memoryStorage(initial) {
  const data = new Map(Object.entries(initial || {}));
  return {
    getItem(key) {
      return data.has(key) ? data.get(key) : null;
    },
    setItem(key, value) {
      data.set(String(key), String(value));
    },
    removeItem(key) {
      data.delete(key);
    }
  };
}

function reclaimFixture(terminal, { storage = memoryStorage() } = {}) {
  // A page load only sees localStorage; the fixture installs one storage object
  // per fixture so a test can hand the same object to a second, "reloaded" page.
  globalThis.localStorage = storage;
  const listeners = {};
  const toasts = [];
  const refs = {
    adminStorageTablesStatusEl: createElement(),
    adminStorageTablesOutcomeDismissBtnEl: createElement({
      hidden: true,
      addEventListener(type, handler) {
        listeners.dismiss = handler;
      }
    }),
    adminStorageReclaimDialogEl: createElement(),
    adminStorageReclaimHealthEl: createElement({ hidden: true }),
    adminStorageReclaimLiveEl: createElement({ hidden: true }),
    adminStorageReclaimLiveTextEl: createElement(),
    adminStorageReclaimLiveStopBtnEl: createElement(),
    adminStorageReclaimRehearseBtnEl: createElement(),
    adminStorageReclaimRunBtnEl: createElement({
      addEventListener(type, handler) {
        listeners.run = handler;
      }
    }),
    adminStorageReclaimStopBtnEl: createElement({ hidden: true }),
    adminStorageReclaimModalEl: createElement({ hidden: true }),
    adminStorageReclaimModalBodyEl: createElement(),
    adminStorageReclaimModalStopBtnEl: createElement(),
    adminStorageReclaimModalHideBtnEl: createElement()
  };
  const controller = createStorageBreakdownController({
    refs,
    getBridge: async path => {
      if (String(path).startsWith("/ops/storage-reclaim")) return { storageReclaim: terminal };
      return { storage: {} };
    },
    postBridge: async () => ({
      ok: true,
      started: true,
      storageReclaim: { status: "running", phase: "copying", runId: terminal?.runId, mode: "reclaim" }
    }),
    formatBytes: value => `${value} B`,
    notify: (message, tone) => toasts.push([message, tone])
  });
  return { controller, refs, listeners, toasts, storage };
}

function dismiss(f) {
  f.listeners.dismiss({ preventDefault() {}, stopPropagation() {} });
}

test("a finished reclaim stays in the collapsed summary and toasts", async () => {
  const f = reclaimFixture({ status: "complete", phase: "complete", runId: "run-40", mode: "reclaim" });
  f.controller.init();

  await f.listeners.run();
  await waitFor(
    () => f.refs.adminStorageTablesStatusEl.textContent === "Reclaim complete",
    "the finished reclaim must remain in the collapsed summary"
  );

  assert.equal(f.refs.adminStorageTablesOutcomeDismissBtnEl.hidden, false);
  assert.deepEqual(f.toasts, [["Reclaim complete", "success"]]);
});

test("a failed reclaim stays visible with its error toast", async () => {
  const f = reclaimFixture({
    status: "failed",
    phase: "failed",
    runId: "run-41",
    mode: "reclaim",
    error: "copy verification failed"
  });
  f.controller.init();

  await f.listeners.run();
  await waitFor(
    () => f.refs.adminStorageTablesStatusEl.textContent === "Reclaim failed",
    "the failed reclaim must remain in the collapsed summary"
  );

  assert.equal(f.refs.adminStorageTablesStatusEl.attributes["data-tone"], "warning");
  assert.equal(f.refs.adminStorageTablesOutcomeDismissBtnEl.hidden, false);
  assert.deepEqual(f.toasts, [["Reclaim failed: copy verification failed", "error"]]);
});

test("a finished reclaim survives a reload until Dismiss", async () => {
  const storage = memoryStorage();
  const first = reclaimFixture({
    status: "failed",
    phase: "failed",
    runId: "run-42",
    mode: "reclaim",
    error: "copy verification failed"
  }, { storage });
  first.controller.init();
  await first.listeners.run();
  await waitFor(
    () => first.refs.adminStorageTablesStatusEl.textContent === "Reclaim failed",
    "the first page must observe the failure"
  );

  // The reload: a new controller, the same localStorage, and a reclaim route that
  // still reports the same settled run. That read is history, not a new finish.
  const reloaded = reclaimFixture({
    status: "failed",
    phase: "failed",
    runId: "run-42",
    mode: "reclaim",
    error: "copy verification failed"
  }, { storage });
  reloaded.controller.init();
  await reloaded.controller.load();

  assert.equal(reloaded.refs.adminStorageTablesStatusEl.textContent, "Reclaim failed");
  assert.equal(reloaded.refs.adminStorageTablesStatusEl.attributes["data-tone"], "warning");
  assert.equal(reloaded.refs.adminStorageTablesOutcomeDismissBtnEl.hidden, false);
  assert.deepEqual(reloaded.toasts, [], "a restored result must not be toasted again");

  dismiss(reloaded);
  // The result is gone; the summary falls back to the last snapshot wording from
  // the page's own read (the fixture returns no tableSizes, so that read failed).
  assert.equal(reloaded.refs.adminStorageTablesStatusEl.textContent, "Unavailable");
  assert.equal(reloaded.refs.adminStorageTablesOutcomeDismissBtnEl.hidden, true);
});

test("Dismiss clears the stored result for the next reload", async () => {
  const storage = memoryStorage();
  const first = reclaimFixture({ status: "interrupted", phase: "copying", runId: "run-43", mode: "reclaim" }, { storage });
  first.controller.init();
  await first.listeners.run();
  await waitFor(
    () => first.refs.adminStorageTablesStatusEl.textContent === "Reclaim interrupted",
    "the interrupted run must reach the summary"
  );

  dismiss(first);

  const reloaded = reclaimFixture(null, { storage });
  reloaded.controller.init();
  assert.equal(reloaded.refs.adminStorageTablesStatusEl.textContent, "Open to load");
  assert.equal(reloaded.refs.adminStorageTablesOutcomeDismissBtnEl.hidden, true);
  assert.deepEqual(reloaded.toasts, []);
});

test("a new finished run replaces a restored result and toasts", async () => {
  const storage = memoryStorage();
  const first = reclaimFixture({ status: "complete", phase: "complete", runId: "run-44", mode: "reclaim" }, { storage });
  first.controller.init();
  await first.listeners.run();
  await waitFor(
    () => first.refs.adminStorageTablesStatusEl.textContent === "Reclaim complete",
    "the first run must finish"
  );

  const next = reclaimFixture({
    status: "superseded",
    phase: "verifying",
    runId: "run-45",
    mode: "reclaim"
  }, { storage });
  next.controller.init();
  assert.equal(next.refs.adminStorageTablesStatusEl.textContent, "Reclaim complete");

  await next.listeners.run();
  await waitFor(
    () => next.refs.adminStorageTablesStatusEl.textContent === "Reclaim superseded",
    "the newer run must replace the restored result"
  );

  assert.deepEqual(next.toasts, [["Reclaim superseded by a database write", "info"]]);
  assert.equal(next.refs.adminStorageTablesOutcomeDismissBtnEl.hidden, false);
});

test("a stored result is dropped when the health payload names another data directory", async () => {
  const storage = memoryStorage();
  const first = reclaimFixture({
    status: "complete",
    phase: "complete",
    runId: "run-50",
    mode: "reclaim"
  }, { storage });
  first.controller.init();
  // The page that produced the result knew which directory it was reading.
  first.controller.acceptStorageHealth({ storage: { dataDir: "C:\\Baluffo\\data-a" } });
  await first.listeners.run();
  await waitFor(
    () => first.refs.adminStorageTablesStatusEl.textContent === "Reclaim complete",
    "the first install must record its result"
  );
  assert.equal(
    JSON.parse(storage.getItem("baluffo_storage_outcome_v1")).dataDir,
    "C:\\Baluffo\\data-a"
  );

  // Reloaded, same origin, but the bridge now reads a different install.
  const reloaded = reclaimFixture(null, { storage });
  reloaded.controller.init();
  assert.equal(reloaded.refs.adminStorageTablesStatusEl.textContent, "Reclaim complete");

  reloaded.controller.acceptStorageHealth({ storage: { dataDir: "C:\\Baluffo\\data-b" } });

  assert.equal(reloaded.refs.adminStorageTablesStatusEl.textContent, "Open to load");
  assert.equal(reloaded.refs.adminStorageTablesOutcomeDismissBtnEl.hidden, true);
  assert.equal(storage.getItem("baluffo_storage_outcome_v1"), null);
  assert.deepEqual(reloaded.toasts, [], "another install's result must not be announced");
});

test("a result survives when the live payload's database file is in the stored directory", async () => {
  const storage = memoryStorage();
  const first = reclaimFixture({ status: "failed", phase: "failed", runId: "run-51", mode: "reclaim" }, { storage });
  first.controller.init();
  first.controller.acceptStorageHealth({ storage: { dataDir: "C:\\Baluffo\\data-a" } });
  await first.listeners.run();
  await waitFor(
    () => first.refs.adminStorageTablesStatusEl.textContent === "Reclaim failed",
    "the first install must record its result"
  );

  // A live read carries `databasePath`; its parent is the same directory.
  const reloaded = reclaimFixture(null, { storage });
  reloaded.controller.init();
  reloaded.controller.acceptStorageHealth({
    storage: { databasePath: "C:\\Baluffo\\data-a\\baluffo-runtime.db" }
  });

  assert.equal(reloaded.refs.adminStorageTablesStatusEl.textContent, "Reclaim failed");
  assert.equal(reloaded.refs.adminStorageTablesOutcomeDismissBtnEl.hidden, false);
  assert.deepEqual(reloaded.toasts, []);
});

test("the data-directory identity derives a POSIX parent, so a Linux install keeps its result", () => {
  const storage = memoryStorage();
  storage.setItem("baluffo_storage_outcome_v1", JSON.stringify({
    key: "reclaim:run-52:reclaim:failed",
    text: "Reclaim failed",
    tone: "warning",
    dataDir: "/srv/baluffo/data-a"
  }));

  const reloaded = reclaimFixture(null, { storage });
  reloaded.controller.init();
  assert.equal(reloaded.refs.adminStorageTablesStatusEl.textContent, "Reclaim failed");

  // A live Linux payload names its directory through the database file's path.
  reloaded.controller.acceptStorageHealth({
    storage: { databasePath: "/srv/baluffo/data-a/baluffo-runtime.db" }
  });
  assert.equal(reloaded.refs.adminStorageTablesStatusEl.textContent, "Reclaim failed");
  assert.equal(reloaded.refs.adminStorageTablesOutcomeDismissBtnEl.hidden, false);

  // A different POSIX directory is a different install.
  reloaded.controller.acceptStorageHealth({ storage: { dataDir: "/srv/baluffo/data-b" } });
  assert.equal(reloaded.refs.adminStorageTablesStatusEl.textContent, "Open to load");
  assert.equal(storage.getItem("baluffo_storage_outcome_v1"), null);
});

test("two installs mounted at the same data path are separated by their install ids", () => {
  const storage = memoryStorage();
  storage.setItem("baluffo_storage_outcome_v1", JSON.stringify({
    key: "reclaim:run-60:reclaim:failed",
    text: "Reclaim failed",
    tone: "warning",
    dataDir: "/data",
    installId: "install_a"
  }));

  const reloaded = reclaimFixture(null, { storage });
  reloaded.controller.init();
  assert.equal(reloaded.refs.adminStorageTablesStatusEl.textContent, "Reclaim failed");

  reloaded.controller.acceptStorageHealth({
    storage: { dataDir: "/data", installId: "install_b" }
  });

  assert.equal(reloaded.refs.adminStorageTablesStatusEl.textContent, "Open to load");
  assert.equal(storage.getItem("baluffo_storage_outcome_v1"), null);
});

test("the install id outranks a data directory the install moved", () => {
  const storage = memoryStorage();
  storage.setItem("baluffo_storage_outcome_v1", JSON.stringify({
    key: "reclaim:run-61:reclaim:complete",
    text: "Reclaim complete",
    tone: "",
    dataDir: "/data-old",
    installId: "install_a"
  }));

  const reloaded = reclaimFixture(null, { storage });
  reloaded.controller.init();
  reloaded.controller.acceptStorageHealth({
    storage: { dataDir: "/data-new", installId: "install_a" }
  });

  assert.equal(reloaded.refs.adminStorageTablesStatusEl.textContent, "Reclaim complete");
  assert.equal(JSON.parse(storage.getItem("baluffo_storage_outcome_v1")).dataDir, "/data-new");
});

test("a path-only slot is bound to the first install that names itself", () => {
  const storage = memoryStorage();
  storage.setItem("baluffo_storage_outcome_v1", JSON.stringify({
    key: "reclaim:run-62:reclaim:failed",
    text: "Reclaim failed",
    tone: "warning",
    dataDir: "/data"
  }));

  const reloaded = reclaimFixture(null, { storage });
  reloaded.controller.init();
  reloaded.controller.acceptStorageHealth({
    storage: { dataDir: "/data", installId: "install_a" }
  });
  assert.equal(JSON.parse(storage.getItem("baluffo_storage_outcome_v1")).installId, "install_a");

  // The same path now belongs to another install; the adopted id catches it.
  reloaded.controller.acceptStorageHealth({
    storage: { dataDir: "/data", installId: "install_b" }
  });
  assert.equal(reloaded.refs.adminStorageTablesStatusEl.textContent, "Open to load");
  assert.equal(storage.getItem("baluffo_storage_outcome_v1"), null);
});

test("the Action Center's reclaim payload records a finish the closed panel never read", () => {
  // After a reload during a live reclaim the panel is closed and never reads the
  // route, so the poll's running -> terminal transition is the only one the page
  // sees. It must still leave the result and the toast.
  const f = reclaimFixture(null);
  f.controller.init();

  f.controller.acceptStorageReclaim({
    storageReclaim: { status: "running", phase: "copying", mode: "reclaim", runId: "run-46" }
  });
  assert.equal(f.refs.adminStorageTablesStatusEl.textContent, "Reclaim running");
  assert.deepEqual(f.toasts, [], "a live run is not a result");

  f.controller.acceptStorageReclaim({
    storageReclaim: { status: "complete", phase: "complete", mode: "reclaim", runId: "run-46" }
  });

  assert.equal(f.refs.adminStorageTablesStatusEl.textContent, "Reclaim complete");
  assert.equal(f.refs.adminStorageTablesOutcomeDismissBtnEl.hidden, false);
  assert.deepEqual(f.toasts, [["Reclaim complete", "success"]]);
});

test("a terminal reclaim payload the page never saw running stays history", () => {
  const f = reclaimFixture(null);
  f.controller.init();

  f.controller.acceptStorageReclaim({
    storageReclaim: {
      status: "failed",
      phase: "failed",
      mode: "reclaim",
      runId: "run-47",
      error: "copy verification failed"
    }
  });

  assert.deepEqual(f.toasts, [], "a run this page never saw live must not be announced");
  assert.equal(f.refs.adminStorageTablesOutcomeDismissBtnEl.hidden, true);
  assert.equal(f.refs.adminStorageTablesStatusEl.textContent, "Open to load");
});

test("unreadable stored state is ignored instead of failing the panel", () => {
  const storage = memoryStorage({ baluffo_storage_outcome_v1: "{not json" });
  const f = reclaimFixture(null, { storage });
  f.controller.init();

  assert.equal(f.refs.adminStorageTablesStatusEl.textContent, "Open to load");
  assert.equal(f.refs.adminStorageTablesOutcomeDismissBtnEl.hidden, true);
  assert.deepEqual(f.toasts, []);
});
