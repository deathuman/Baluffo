/**
 * The shrink controls live behind Advanced, and a desktop reclaim renders inline
 * (no modal). Without a body-level line, closing that disclosure mid-run hides
 * the only progress and Stop in the panel. These cases drive the controller with
 * the payloads the bridge sends, so the guarantee is tested where it is made.
 */

import test from "node:test";
import assert from "node:assert/strict";

import { controller, payload, refs } from "./helpers/admin-storage-reclaim-fixtures.mjs";

// These cases are about rendering, not the follow-up read.
const stillClock = { setTimer: () => ({}), clearTimer: () => {} };

test("a live desktop reclaim keeps progress and Stop in the panel body", () => {
  const target = refs();
  const { instance } = controller(target, {}, stillClock);

  instance.accept(
    payload({ scope: "inline", status: "running", phase: "copying", runId: "run-21", mode: "reclaim" })
  );

  assert.equal(target.adminStorageReclaimLiveEl.hidden, false);
  assert.match(
    target.adminStorageReclaimLiveTextEl.textContent,
    /Reclaim running — copying the database/
  );
  assert.equal(target.adminStorageReclaimLiveStopBtnEl.textContent, "Stop");
  assert.equal(target.adminStorageReclaimLiveStopBtnEl.disabled, false);
});

test("a stopping reclaim says so and disables the body-level Stop", () => {
  const target = refs();
  const { instance } = controller(target, {}, stillClock);

  instance.accept(
    payload({ scope: "inline", status: "cancelling", phase: "copying", runId: "run-22", mode: "reclaim" })
  );

  assert.match(target.adminStorageReclaimLiveTextEl.textContent, /Reclaim stopping/);
  assert.equal(target.adminStorageReclaimLiveStopBtnEl.disabled, true);
  assert.equal(target.adminStorageReclaimLiveStopBtnEl.textContent, "Stopping…");
});

test("a finished reclaim hides the body-level line", () => {
  const target = refs();
  const { instance } = controller(target, {}, stillClock);

  instance.accept(
    payload({ scope: "inline", status: "complete", phase: "complete", runId: "run-23", mode: "reclaim" })
  );

  assert.equal(target.adminStorageReclaimLiveEl.hidden, true);
});
