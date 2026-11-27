/**
 * Visibility-aware scheduling for Admin's recurring poll lanes.
 *
 * Admin's live watchers and ops polling are chains of `setTimeout`s. A hidden
 * tab used to keep firing those timers (throttled by the browser) and asking
 * the bridge for data it could not show. Each lane owns at most one timer:
 * hiding clears it and parks the callback, and becoming visible runs the parked
 * callback immediately. Poll callbacks schedule their own next delay, so
 * resuming one callback restarts its chain at the normal cadence.
 *
 * Only recurring lanes are parked. One-shot work (boot, a user action, or a
 * hydration chain already in flight) still settles while hidden.
 */

import { maybeUnrefTimer } from "../../shared/ui-helpers.js";

const LANES_BY_STATE = new WeakMap();

function pageHidden(documentRef) {
  return documentRef?.hidden === true || documentRef?.visibilityState === "hidden";
}

function createLane(documentRef, onTimerChange) {
  let timer = null;
  let pending = null;

  function setTimer(next) {
    timer = next;
    onTimerChange?.(next);
  }

  function clearTimer() {
    if (timer === null) return;
    clearTimeout(timer);
    setTimer(null);
  }

  function onVisibilityChange() {
    if (pageHidden(documentRef)) {
      // Keep the callback but drop its timer: a hidden tab must not wake to
      // poll. It resumes from this callback when the page is visible again.
      clearTimer();
      return;
    }
    if (!pending || timer !== null) return;
    const task = pending;
    pending = null;
    task();
  }

  if (typeof documentRef?.addEventListener === "function") {
    documentRef.addEventListener("visibilitychange", onVisibilityChange);
  }

  function schedule(delayMs, task) {
    clearTimer();
    pending = task;
    if (pageHidden(documentRef)) return;
    setTimer(maybeUnrefTimer(setTimeout(() => {
      setTimer(null);
      const next = pending;
      pending = null;
      // Returning the task's promise lets existing timer tests await it.
      return next?.();
    }, Math.max(0, Number(delayMs) || 0))));
  }

  function cancel() {
    clearTimer();
    pending = null;
  }

  return { schedule, cancel };
}

export function schedulePausedPoll({
  state,
  timerKey,
  delayMs,
  task,
  documentRef = globalThis.document
}) {
  if (!state || !timerKey) return;
  let lanes = LANES_BY_STATE.get(state);
  if (!lanes) {
    lanes = new Map();
    LANES_BY_STATE.set(state, lanes);
  }
  let lane = lanes.get(timerKey);
  if (!lane) {
    lane = createLane(documentRef, nextTimer => {
      state[timerKey] = nextTimer;
    });
    lanes.set(timerKey, lane);
  }
  lane.schedule(delayMs, task);
}

export function cancelPausedPoll(state, timerKey) {
  if (!state || !timerKey) return;
  LANES_BY_STATE.get(state)?.get(timerKey)?.cancel();
  state[timerKey] = null;
}
