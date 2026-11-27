import test, { mock } from "node:test";
import assert from "node:assert/strict";

import { cancelPausedPoll } from "../../../frontend/admin/app/poll-pause.js";
import { scheduleAsyncWatchTimer } from "../../../frontend/admin/app/live-task.js";

function visibilityDocument() {
  const listeners = new Set();
  const documentRef = {
    hidden: false,
    visibilityState: "visible",
    addEventListener(type, listener) {
      if (type === "visibilitychange") listeners.add(listener);
    },
    hide() {
      documentRef.hidden = true;
      documentRef.visibilityState = "hidden";
      for (const listener of Array.from(listeners)) listener();
    },
    show() {
      documentRef.hidden = false;
      documentRef.visibilityState = "visible";
      for (const listener of Array.from(listeners)) listener();
    }
  };
  return documentRef;
}

async function settle() {
  await Promise.resolve();
}

test("hidden live watch polls stop and resume on visibility", async t => {
  mock.timers.enable({ apis: ["setTimeout"] });
  t.after(() => mock.timers.reset());
  const documentRef = visibilityDocument();
  const state = {};
  const calls = { log: 0, completion: 0 };

  const schedule = (timerKey, key) => scheduleAsyncWatchTimer({
    state,
    timerKey,
    delayMs: 500,
    task: () => {
      calls[key] += 1;
    },
    documentRef
  });

  schedule("fetcherLogPollTimer", "log");
  schedule("fetcherCompletionPollTimer", "completion");
  mock.timers.tick(500);
  await settle();
  assert.deepEqual(calls, { log: 1, completion: 1 });

  // Arm both lanes again, then hide before either fires.
  schedule("fetcherLogPollTimer", "log");
  schedule("fetcherCompletionPollTimer", "completion");
  documentRef.hide();
  assert.equal(state.fetcherLogPollTimer, null, "hiding clears the armed timer");
  assert.equal(state.fetcherCompletionPollTimer, null);
  mock.timers.tick(5000);
  await settle();
  assert.deepEqual(
    calls,
    { log: 1, completion: 1 },
    "a hidden tab must make no live poll"
  );

  documentRef.show();
  await settle();
  assert.deepEqual(
    calls,
    { log: 2, completion: 2 },
    "each parked poll runs once when the page is visible again"
  );

  // The resumed lane returns to its normal cadence without a duplicate timer.
  schedule("fetcherLogPollTimer", "log");
  mock.timers.tick(500);
  await settle();
  assert.deepEqual(calls, { log: 3, completion: 2 });
});

test("cancelling a parked live watch prevents it from resuming", async t => {
  mock.timers.enable({ apis: ["setTimeout"] });
  t.after(() => mock.timers.reset());
  const documentRef = visibilityDocument();
  const state = {};
  let calls = 0;

  scheduleAsyncWatchTimer({
    state,
    timerKey: "discoveryCompletionPollTimer",
    delayMs: 500,
    task: () => {
      calls += 1;
    },
    documentRef
  });
  documentRef.hide();
  cancelPausedPoll(state, "discoveryCompletionPollTimer");
  documentRef.show();
  mock.timers.tick(5000);
  await settle();

  assert.equal(calls, 0, "a stopped watcher must not resume its parked poll");
});
