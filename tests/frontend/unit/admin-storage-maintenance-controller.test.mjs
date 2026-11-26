import test from "node:test";
import assert from "node:assert/strict";

import { createStorageBreakdownController } from "../../../frontend/admin/app/storage-breakdown.js";
import {
  createElement,
  stubScheduledTimers
} from "./helpers/admin-controller-test-helpers.mjs";

function fixture({
  payload = { storage: {} },
  maintenancePayload = { ok: true, started: true, alreadyRunning: false },
  shouldDefer = () => false,
  notifyFn = null
} = {}) {
  const calls = [];
  const postCalls = [];
  const listeners = {};
  const toasts = [];
  const notify = notifyFn || ((message, tone) => toasts.push([message, tone]));
  const refs = {
    adminStorageTablesStatusEl: createElement(),
    adminStorageTablesOutcomeDismissBtnEl: createElement({
      hidden: true,
      addEventListener(type, handler) {
        listeners.dismiss = handler;
      }
    }),
    adminStorageTablesBodyEl: createElement(),
    adminStorageMaintenanceBtnEl: createElement({
      addEventListener(type, handler) {
        listeners.maintenance = handler;
      }
    }),
    adminStorageMaintenanceStatusEl: createElement({ hidden: true }),
    adminStorageMaintenanceStatusTextEl: createElement(),
    adminStorageMaintenanceProgressEl: createElement({ hidden: true }),
    adminStorageWriteLockEl: createElement({ hidden: true })
  };
  const controller = createStorageBreakdownController({
    refs,
    getBridge: async (path, options) => {
      calls.push({ path, options });
      return payload;
    },
    postBridge: async (path, body, options) => {
      postCalls.push({ path, body, options });
      return maintenancePayload;
    },
    formatBytes: value => `${value} B`,
    notify,
    shouldDefer
  });
  return { controller, refs, calls, postCalls, listeners, toasts };
}

const LIVE_STATUS = {
  status: "running",
  running: true,
  phase: "prune-source-runs",
  stage: "deleting",
  elapsedMs: 65_000,
  processedRunCount: 2,
  totalRunCount: 10,
  deletedRunCount: 2,
  deletedRowCount: 20
};

test("maintenance button starts retention and reports the background handoff", async () => {
  const f = fixture();
  f.controller.init();

  await f.listeners.maintenance();

  assert.equal(f.postCalls.length, 1);
  assert.equal(f.postCalls[0].path, "/ops/storage-maintenance");
  assert.deepEqual(f.postCalls[0].body, {});
  assert.equal(f.postCalls[0].options.affectsReachability, false);
  assert.match(f.refs.adminStorageMaintenanceStatusTextEl.textContent, /Maintenance started/);
  assert.match(f.refs.adminStorageMaintenanceStatusTextEl.textContent, /database compacted/);
  f.controller.stopMaintenancePoll();
});

test("storage health renders live maintenance phase and progress", () => {
  const f = fixture();
  f.controller.acceptStorageHealth({
    storage: {
      runtimeRetention: LIVE_STATUS,
      compaction: { status: "not-run" }
    }
  });

  assert.match(f.refs.adminStorageMaintenanceStatusTextEl.textContent, /Maintenance running/);
  assert.match(f.refs.adminStorageMaintenanceProgressEl.innerHTML, /Removing old fetch history/);
  assert.match(f.refs.adminStorageMaintenanceProgressEl.innerHTML, /2 of 10 runs/);
  assert.match(f.refs.adminStorageMaintenanceProgressEl.innerHTML, /2 runs \/ 20 rows/);
  assert.equal(f.refs.adminStorageMaintenanceProgressEl.hidden, false);
  f.controller.stopMaintenancePoll();
});

test("the collapsed summary names a running or held pass, then returns to the snapshot", async () => {
  const f = fixture({
    payload: {
      storage: {
        tableSizes: {
          status: "ok",
          complete: true,
          databaseBytes: 100,
          allocatedBytes: 80,
          freelistBytes: 20,
          tables: []
        }
      }
    }
  });
  await f.controller.load();
  assert.equal(f.refs.adminStorageTablesStatusEl.textContent, "Measured snapshot");

  f.controller.acceptStorageHealth({ storage: { runtimeRetention: LIVE_STATUS } });
  assert.equal(
    f.refs.adminStorageTablesStatusEl.textContent,
    "Maintenance running",
    "a running pass must be visible without opening the panel"
  );

  f.controller.acceptStorageHealth({
    storage: { runtimeRetention: { ...LIVE_STATUS, status: "held-active-task", running: false } }
  });
  assert.equal(f.refs.adminStorageTablesStatusEl.textContent, "Held by a task");
  assert.equal(f.refs.adminStorageTablesStatusEl.attributes["data-tone"], "warning");

  f.controller.acceptStorageHealth({
    storage: { runtimeRetention: { ...LIVE_STATUS, status: "ok", running: false, phase: "complete" } }
  });
  assert.equal(
    f.refs.adminStorageTablesStatusEl.textContent,
    "Measured snapshot",
    "the snapshot wording returns once nothing is running"
  );
  f.controller.stopMaintenancePoll();
});

test("a finished maintenance pass stays in the collapsed summary and toasts once", () => {
  const f = fixture();
  f.controller.init();

  f.controller.acceptStorageHealth({ storage: { runtimeRetention: LIVE_STATUS } });
  assert.equal(f.refs.adminStorageTablesStatusEl.textContent, "Maintenance running");
  assert.equal(f.refs.adminStorageTablesOutcomeDismissBtnEl.hidden, true);

  const complete = {
    ...LIVE_STATUS,
    status: "ok",
    running: false,
    phase: "complete",
    startedAt: "2026-11-26T10:00:00Z"
  };
  f.controller.acceptStorageHealth({ storage: { runtimeRetention: complete } });

  assert.equal(f.refs.adminStorageTablesStatusEl.textContent, "Maintenance complete");
  assert.equal(f.refs.adminStorageTablesOutcomeDismissBtnEl.hidden, false);
  assert.deepEqual(f.toasts, [["Maintenance complete", "success"]]);

  // A second poll of the same terminal status is not a second finish.
  f.controller.acceptStorageHealth({ storage: { runtimeRetention: complete } });
  assert.deepEqual(f.toasts, [["Maintenance complete", "success"]]);

  f.listeners.dismiss({ preventDefault() {}, stopPropagation() {} });
  assert.equal(f.refs.adminStorageTablesStatusEl.textContent, "Open to load");
  assert.equal(f.refs.adminStorageTablesOutcomeDismissBtnEl.hidden, true);
});

test("a finished maintenance result survives a reload until Dismiss", t => {
  const data = new Map();
  globalThis.localStorage = {
    getItem: key => (data.has(key) ? data.get(key) : null),
    setItem: (key, value) => data.set(String(key), String(value)),
    removeItem: key => data.delete(key)
  };
  t.after(() => {
    delete globalThis.localStorage;
  });

  const first = fixture();
  first.controller.init();
  first.controller.acceptStorageHealth({ storage: { runtimeRetention: LIVE_STATUS } });
  first.controller.acceptStorageHealth({
    storage: {
      runtimeRetention: {
        ...LIVE_STATUS,
        status: "ok",
        running: false,
        phase: "complete",
        startedAt: "2026-11-26T11:00:00Z"
      }
    }
  });
  assert.equal(first.refs.adminStorageTablesStatusEl.textContent, "Maintenance complete");

  // The next page load paints the stored result without announcing it again.
  const reloaded = fixture();
  reloaded.controller.init();
  assert.equal(reloaded.refs.adminStorageTablesStatusEl.textContent, "Maintenance complete");
  assert.equal(reloaded.refs.adminStorageTablesOutcomeDismissBtnEl.hidden, false);
  assert.deepEqual(reloaded.toasts, []);

  reloaded.listeners.dismiss({ preventDefault() {}, stopPropagation() {} });
  assert.equal(reloaded.refs.adminStorageTablesStatusEl.textContent, "Open to load");

  const cleared = fixture();
  cleared.controller.init();
  assert.equal(cleared.refs.adminStorageTablesStatusEl.textContent, "Open to load");
  assert.equal(cleared.refs.adminStorageTablesOutcomeDismissBtnEl.hidden, true);
});

test("a failed maintenance pass names the error and toasts it", () => {
  const f = fixture();
  f.controller.init();

  f.controller.acceptStorageHealth({ storage: { runtimeRetention: LIVE_STATUS } });
  f.controller.acceptStorageHealth({
    storage: {
      runtimeRetention: {
        ...LIVE_STATUS,
        status: "failed",
        running: false,
        error: "disk full",
        startedAt: "2026-11-26T10:05:00Z"
      }
    }
  });

  assert.equal(f.refs.adminStorageTablesStatusEl.textContent, "Maintenance failed");
  assert.equal(f.refs.adminStorageTablesStatusEl.attributes["data-tone"], "warning");
  assert.deepEqual(f.toasts, [["Maintenance failed: disk full", "error"]]);
  assert.equal(f.refs.adminStorageTablesOutcomeDismissBtnEl.hidden, false);
  f.controller.stopMaintenancePoll();
});

test("an out-of-order replay neither toasts twice nor resurrects a dismissed result", () => {
  const f = fixture();
  f.controller.init();

  const running = { ...LIVE_STATUS };
  const failed = {
    ...LIVE_STATUS,
    status: "failed",
    running: false,
    error: "disk full",
    startedAt: "2026-11-26T12:00:00Z"
  };
  f.controller.acceptStorageHealth({ storage: { runtimeRetention: running } });
  f.controller.acceptStorageHealth({ storage: { runtimeRetention: failed } });
  assert.deepEqual(f.toasts, [["Maintenance failed: disk full", "error"]]);

  // A health read can land after a newer one and regress the record to running;
  // the same failure settling again is a replay, not a second finish.
  f.controller.acceptStorageHealth({ storage: { runtimeRetention: running } });
  assert.equal(f.refs.adminStorageTablesStatusEl.textContent, "Maintenance running");
  f.controller.acceptStorageHealth({ storage: { runtimeRetention: failed } });
  assert.deepEqual(f.toasts, [["Maintenance failed: disk full", "error"]]);
  assert.equal(f.refs.adminStorageTablesOutcomeDismissBtnEl.hidden, false);

  // The same replay after Dismiss must not bring the result back.
  f.listeners.dismiss({ preventDefault() {}, stopPropagation() {} });
  assert.equal(f.refs.adminStorageTablesOutcomeDismissBtnEl.hidden, true);
  f.controller.acceptStorageHealth({ storage: { runtimeRetention: running } });
  f.controller.acceptStorageHealth({ storage: { runtimeRetention: failed } });
  assert.equal(f.refs.adminStorageTablesStatusEl.textContent, "Open to load");
  assert.equal(f.refs.adminStorageTablesOutcomeDismissBtnEl.hidden, true);
  assert.deepEqual(f.toasts, [["Maintenance failed: disk full", "error"]]);
  f.controller.stopMaintenancePoll();
});

test("a terminal status first seen on load is not announced", () => {
  const f = fixture();

  f.controller.acceptStorageHealth({
    storage: {
      runtimeRetention: {
        ...LIVE_STATUS,
        status: "failed",
        running: false,
        error: "old failure",
        startedAt: "2026-11-25T10:05:00Z"
      }
    }
  });

  assert.equal(f.refs.adminStorageTablesStatusEl.textContent, "Open to load");
  assert.deepEqual(f.toasts, []);
  assert.equal(f.refs.adminStorageTablesOutcomeDismissBtnEl.hidden, true);
});

test("storage health renders the current write-lock holder and duration", () => {
  const f = fixture();
  f.controller.acceptStorageHealth({
    storage: {
      writeLock: {
        held: true,
        threadName: "baluffo-sqlite-runtime-retention",
        operation: "prune-job-generations",
        heldMs: 65_000
      }
    }
  });

  assert.match(f.refs.adminStorageWriteLockEl.innerHTML, /Held by baluffo-sqlite-runtime-retention/);
  assert.match(f.refs.adminStorageWriteLockEl.innerHTML, /prune-job-generations/);
  assert.match(f.refs.adminStorageWriteLockEl.innerHTML, /for 1m 5s/);
  assert.equal(f.refs.adminStorageWriteLockEl.hidden, false);
});

test("storage health renders the no-lock fallback without maintenance state", () => {
  const f = fixture();
  f.controller.acceptStorageHealth({ storage: { writeLock: { held: false } } });

  assert.match(f.refs.adminStorageWriteLockEl.innerHTML, /No write lock held/);
  assert.equal(f.refs.adminStorageWriteLockEl.hidden, false);
});

test("maintenance status reader renders completion from storage health", async () => {
  const f = fixture({
    payload: {
      storage: {
        runtimeRetention: {
          status: "ok",
          running: false,
          phase: "complete",
          elapsedMs: 90_000,
          deletedRunCount: 1,
          deletedRowCount: 2
        },
        compaction: { status: "ok", reclaimedBytes: 500 }
      }
    }
  });

  await f.controller.refreshMaintenanceStatus();

  assert.equal(f.calls.length, 1);
  assert.match(f.refs.adminStorageMaintenanceStatusTextEl.textContent, /Maintenance complete/);
  assert.match(f.refs.adminStorageMaintenanceProgressEl.innerHTML, /Removed 1 runs \/ 2 rows/);
  assert.match(f.refs.adminStorageMaintenanceProgressEl.innerHTML, /500 B reclaimed/);
});

test("a completed batch with a follow-up stays visible and keeps polling", () => {
  const timers = stubScheduledTimers();
  const f = fixture();
  try {
    f.controller.acceptStorageHealth({
      storage: {
        runtimeRetention: {
          status: "ok",
          running: false,
          phase: "complete",
          done: false,
          timerScheduled: true,
          nextRunInS: 30,
          followUpScheduled: true,
          followUpInS: 30,
          completionState: "follow-up-scheduled",
          deletedGenerationCount: 2,
          processedGenerationCount: 2,
          totalGenerationCount: 4,
          deletedGenerationRowCount: 289_370,
          totalGenerationRowCount: 578_740,
          generationRowCountKnown: true
        },
        compaction: { status: "not-run" }
      }
    });

    assert.match(f.refs.adminStorageMaintenanceStatusTextEl.textContent, /batch complete/i);
    assert.match(f.refs.adminStorageMaintenanceStatusTextEl.textContent, /follow-up scheduled/i);
    assert.match(f.refs.adminStorageMaintenanceProgressEl.innerHTML, /Maintenance batch complete/);
    assert.match(f.refs.adminStorageMaintenanceProgressEl.innerHTML, /Follow-up scheduled/);
    assert.match(f.refs.adminStorageMaintenanceProgressEl.innerHTML, /Saved versions 2 of 4/);
    assert.ok(timers.scheduled.length > 0);
  } finally {
    f.controller.stopMaintenancePoll();
    timers.restore();
  }
});

test("a drained batch with only its periodic timer is complete and does not poll", () => {
  const timers = stubScheduledTimers();
  const f = fixture();
  try {
    f.controller.acceptStorageHealth({
      storage: {
        runtimeRetention: {
          status: "ok",
          running: false,
          phase: "complete",
          done: true,
          timerScheduled: true,
          nextRunInS: 6 * 60 * 60,
          followUpScheduled: false,
          completionState: "complete",
          fullyComplete: true
        },
        compaction: { status: "not-run" }
      }
    });

    assert.match(f.refs.adminStorageMaintenanceStatusTextEl.textContent, /Maintenance complete/);
    assert.doesNotMatch(f.refs.adminStorageMaintenanceStatusTextEl.textContent, /follow-up/i);
    assert.equal(timers.scheduled.length, 0);
  } finally {
    f.controller.stopMaintenancePoll();
    timers.restore();
  }
});

test("maintenance live polling defers while active work holds the gate", () => {
  const f = fixture({ shouldDefer: () => true });
  f.controller.acceptStorageHealth({
    storage: {
      runtimeRetention: {
        status: "running",
        running: true,
        phase: "prune-source-runs",
        elapsedMs: 1000
      }
    }
  });

  assert.match(f.refs.adminStorageMaintenanceStatusTextEl.textContent, /Live updates pause/);
  f.controller.stopMaintenancePoll();
});

test("maintenance reports an active-task hold instead of claiming it started", async () => {
  const f = fixture({
    maintenancePayload: {
      ok: true,
      started: false,
      alreadyRunning: false,
      reason: "held-active-task"
    }
  });

  await f.controller.startMaintenance();

  assert.match(f.refs.adminStorageMaintenanceStatusTextEl.textContent, /active task/i);
  assert.equal(f.refs.adminStorageMaintenanceStatusEl.attributes["data-tone"], "warning");
});

test("maintenance reports a live rebuild instead of claiming it started", async () => {
  const f = fixture({
    maintenancePayload: {
      ok: true,
      started: false,
      alreadyRunning: false,
      reason: "rebuild-running"
    }
  });

  await f.controller.startMaintenance();

  assert.match(f.refs.adminStorageMaintenanceStatusTextEl.textContent, /rebuild is copying/i);
  assert.equal(f.refs.adminStorageMaintenanceStatusEl.attributes["data-tone"], "warning");
});
