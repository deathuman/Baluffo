// Action Center storage diagnostics: the critical card names the failing check.
import test from "node:test";
import assert from "node:assert/strict";
import { cleanHealthPayload, cleanSyncPayload, createActionCenterFixture as createFixture } from "./helpers/action-center-fixture.mjs";

test("critical storage diagnostic names the failure in plain words, then code and details", async () => {
  const diagnostics = Array.from({ length: 38 }, (_, index) => ({
    surface: "storage",
    code: "task_runs_projection_match",
    ok: true,
    message: "",
    details: { index }
  }));
  diagnostics.push({
    surface: "jobsFeed",
    code: "jobs_feed_availability_reconcile_failed",
    ok: false,
    message: "availability canonical row unavailable",
    details: { availabilityId: "availability_65e84933f44af78b6f22f6a71781f6b0", availabilityCount: 907 }
  });
  const { refs, controller } = createFixture({
    getBridge: async path => {
      if (path === "/ops/fetch-kpis?view=summary") return cleanHealthPayload();
      if (path === "/sync/status?view=summary") return cleanSyncPayload();
      if (path === "/ops/storage-health") return { ok: false, storage: { healthy: true, diagnostics } };
      if (path === "/ops/storage-reclaim") return { ok: true, storageReclaim: {} };
      return null;
    }
  });
  await controller.pollActionCenter({ includeStorage: true });
  const html = refs.actionCenterItemsEl.innerHTML;
  assert.match(html, /A job availability update could not find its saved row\. The jobs feed was not changed\./);
  assert.match(html, /1 of 39 storage checks failed\./);
  assert.doesNotMatch(html, /1 storage diagnostic reported errors/);
  assert.match(html, /Error detail/);
  assert.match(html, /jobs_feed_availability_reconcile_failed/);
  assert.match(html, /availability_65e84933f44af78b6f22f6a71781f6b0/);
  assert.match(html, /Rows in batch/);
  assert.match(html, /907/);
  assert.match(html, /aria-label="Error detail" hidden/);
});
