import test from "node:test";
import assert from "node:assert/strict";
import { cleanSyncPayload, createActionCenterFixture as createFixture } from "./helpers/action-center-fixture.mjs";

async function storageSignalHtml(storage) {
  const { refs, controller } = createFixture({
    getBridge: async path => {
      if (path === "/ops/fetch-kpis?view=summary") {
        return { alerts: [], kpis: { lastSuccessfulFetchAge: "1h", failedSourceRatioLatest: 0 } };
      }
      if (path === "/sync/status?view=summary") return cleanSyncPayload();
      if (path === "/ops/storage-health") return { ok: storage.healthy !== false, storage };
      return null;
    }
  });
  await controller.pollActionCenter({ includeStorage: true });
  return refs.actionCenterItemsEl.innerHTML;
}

test("waiting in a hold does not consume the cleanup time budget", async () => {
  const hold = {
    held: true,
    heldForS: 1853,
    heldBy: { runIds: ["pipeline_06548580ce"], taskTypes: ["fetch"] },
    debt: { growthBytes: 3_600_000 },
    budget: { timeS: 900, growthBytes: 256 * 1024 * 1024 },
    cleanupRunning: false,
    cleanupRunS: 0,
    cleanupTimeExceeded: false,
    exceeded: ["time"],
    overBudget: true
  };
  const waiting = await storageSignalHtml({ healthy: true, compaction: { hold } });
  assert.doesNotMatch(waiting, /data-signal="storage_run"/);
  assert.doesNotMatch(waiting, /Cleanup queued behind pipeline_06548580ce/);

  // A stale payload that only inferred time from heldForS is also suppressed.
  const stale = await storageSignalHtml({
    healthy: true,
    compaction: {
      hold: {
        ...hold,
        cleanupRunning: undefined,
        cleanupRunS: undefined,
        cleanupTimeExceeded: undefined
      }
    }
  });
  assert.doesNotMatch(stale, /data-signal="storage_run"/);

  const grown = await storageSignalHtml({
    healthy: true,
    compaction: {
      hold: {
        ...hold,
        debt: { growthBytes: 300 * 1024 * 1024 },
        exceeded: ["growth"],
        cleanupTimeExceeded: false
      }
    }
  });
  assert.match(grown, /data-signal="storage_run"/);
  assert.match(grown, /growth budget/);
  assert.match(grown, /300\.0 MB grown/);

  const overrun = await storageSignalHtml({
    healthy: true,
    compaction: {
      hold: {
        ...hold,
        cleanupRunning: true,
        cleanupRunS: 960,
        cleanupTimeExceeded: true,
        exceeded: ["time"]
      }
    }
  });
  assert.match(overrun, /data-signal="storage_run"/);
  assert.match(overrun, /time budget/);
  assert.match(overrun, /cleanup ran 16m/);
});

test("an incomplete integrity check is not reported as a failure", async () => {
  const healthy = await storageSignalHtml({
    healthy: true,
    quickCheck: "deferred-large-database",
    quickCheckDeferred: true,
    integrityCheck: {
      status: "incomplete",
      ageSeconds: 30,
      error: "integrity check stopped at its 120s budget"
    }
  });
  assert.doesNotMatch(healthy, /data-signal="storage_health"/);
  assert.doesNotMatch(healthy, /data-signal="storage_run"/);
  assert.doesNotMatch(healthy, /integrity check failed/i);

  const withWal = await storageSignalHtml({
    healthy: true,
    quickCheck: "deferred-large-database",
    quickCheckDeferred: true,
    walBytes: 200_000_000,
    databaseBytes: 260_000_000,
    integrityCheck: {
      status: "incomplete",
      ageSeconds: 30,
      error: "integrity check stopped at its 120s budget"
    },
    walMaintenance: { status: "busy", walBytes: 200_000_000 }
  });
  assert.match(withWal, /data-signal="storage_health"/);
  assert.match(withWal, /integrity check stopped at its time budget/);
  assert.doesNotMatch(withWal, /integrity check failed/i);
  assert.doesNotMatch(withWal, /integrity verification failed/i);
});
