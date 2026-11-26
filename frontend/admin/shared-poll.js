/**
 * Cross-tab fan-out for Admin's polling reads.
 *
 * Admin's live watchers read task progress and logs every 500 ms, and every open
 * tab repeats those reads. This module elects one tab as the poller with a short
 * localStorage lease and shares its snapshots over BroadcastChannel. A tab that
 * cannot see a leader falls back to the read it would have made anyway, so the
 * failure mode is the old per-tab polling rather than a stalled panel.
 *
 * The lease is renewed by the leader's own polls instead of a timer: a run that
 * ends, a closed tab, or a hidden tab stops leading within seconds. A hidden tab
 * is also barred from re-claiming the lease on its next throttled poll. SSE would
 * avoid polling altogether, but the container gateway reads every upstream
 * response whole (`_proxy`), so a stream cannot cross it without reworking the
 * proxy. The browser tab bus works in both the container and desktop runtimes.
 */

const CHANNEL_NAME = "baluffo_admin_shared_poll_v1";
const LEASE_KEY = "baluffo_admin_shared_poll_leader_v1";
const LEASE_MS = 6000;
const RENEW_AFTER_MS = 3000;
const CACHE_MS = 1000;
const WAIT_MS = 300;
const MAX_CACHED_PAYLOADS = 32;

function randomTabId() {
  try {
    const values = globalThis.crypto?.getRandomValues?.(new Uint32Array(2));
    if (values) return Array.from(values, value => value.toString(36)).join("");
  } catch {
    // A missing or blocked crypto API is not a reason to poll without sharing.
  }
  return `${Date.now().toString(36)}-${Math.random().toString(36).slice(2)}`;
}

function defaultStorage() {
  try {
    return globalThis.localStorage || null;
  } catch {
    return null;
  }
}

function openChannel() {
  try {
    if (typeof globalThis.BroadcastChannel !== "function") return null;
    const channel = new globalThis.BroadcastChannel(CHANNEL_NAME);
    // Node's BroadcastChannel keeps the process alive unless it is unref'd.
    channel.unref?.();
    return channel;
  } catch {
    return null;
  }
}

function probeWritable(storage) {
  try {
    const key = `${LEASE_KEY}:probe`;
    storage.setItem(key, "1");
    storage.removeItem(key);
    return true;
  } catch {
    return false;
  }
}

export function createSharedPollBroker({
  channel,
  storage = defaultStorage(),
  documentRef = globalThis.document,
  now = () => Date.now(),
  tabId = randomTabId(),
  waitMs = WAIT_MS
} = {}) {
  const broadcaster = channel === undefined ? openChannel() : channel;
  const canShare = Boolean(
    broadcaster
    && typeof broadcaster.addEventListener === "function"
    && typeof broadcaster.postMessage === "function"
  );
  const payloads = new Map();
  const waiters = new Map();
  let writable = null;
  let disposed = false;

  function storageWritable() {
    if (writable === null) writable = Boolean(storage) && probeWritable(storage);
    return writable;
  }

  function readLease() {
    try {
      const raw = storage?.getItem?.(LEASE_KEY);
      if (!raw) return null;
      const value = JSON.parse(raw);
      const owner = String(value?.tabId || "");
      const expiresAt = Number(value?.expiresAt);
      return owner && Number.isFinite(expiresAt) ? { tabId: owner, expiresAt } : null;
    } catch {
      return null;
    }
  }

  function writeLease() {
    try {
      storage.setItem(LEASE_KEY, JSON.stringify({ tabId, expiresAt: now() + LEASE_MS }));
      return true;
    } catch {
      writable = false;
      return false;
    }
  }

  function releaseLease() {
    try {
      if (readLease()?.tabId === tabId) storage.removeItem(LEASE_KEY);
    } catch {
      // A lease that cannot be cleared expires on its own.
    }
  }

  function pageHidden() {
    return documentRef?.hidden === true || documentRef?.visibilityState === "hidden";
  }

  function isLeader() {
    // A hidden tab must not take or renew the lease: its timers are throttled,
    // and releasing on visibilitychange alone lets it re-claim on its next poll.
    if (disposed || pageHidden() || !storageWritable()) return false;
    const nowMs = now();
    const lease = readLease();
    if (lease?.tabId === tabId && lease.expiresAt > nowMs) {
      // Renew while this tab keeps polling; no timer is needed to hold the lease.
      if (lease.expiresAt - nowMs <= LEASE_MS - RENEW_AFTER_MS) writeLease();
      return true;
    }
    if (lease && lease.expiresAt > nowMs) return false;
    if (!writeLease()) return false;
    return readLease()?.tabId === tabId;
  }

  function remember(key, payload) {
    payloads.delete(key);
    payloads.set(key, { at: now(), payload });
    while (payloads.size > MAX_CACHED_PAYLOADS) {
      const oldest = payloads.keys().next().value;
      if (oldest === undefined) break;
      payloads.delete(oldest);
    }
  }

  function freshPayload(key) {
    const entry = payloads.get(key);
    if (!entry) return null;
    if (now() - entry.at > CACHE_MS) {
      payloads.delete(key);
      return null;
    }
    return entry;
  }

  function settleWaiters(key, payload) {
    const waiting = waiters.get(key);
    if (!waiting || waiting.size === 0) return;
    waiters.delete(key);
    for (const resolve of Array.from(waiting)) resolve(payload);
  }

  function waitForPayload(key) {
    return new Promise(resolve => {
      const waiting = waiters.get(key) || new Set();
      waiters.set(key, waiting);
      let settled = false;
      let timer = null;
      const finish = payload => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        const current = waiters.get(key);
        current?.delete(finish);
        if (current && current.size === 0) waiters.delete(key);
        resolve(payload);
      };
      timer = setTimeout(() => finish(undefined), Math.max(0, waitMs));
      waiting.add(finish);
    });
  }

  function onMessage(event) {
    const message = event?.data;
    if (!message || message.type !== "payload" || message.tabId === tabId) return;
    const key = String(message.key || "");
    if (!key) return;
    remember(key, message.payload);
    settleWaiters(key, message.payload);
  }

  if (canShare) broadcaster.addEventListener("message", onMessage);

  const onVisibilityChange = () => {
    // Let a visible tab lead instead of waiting for this lease to expire.
    if (pageHidden()) releaseLease();
  };
  if (canShare) documentRef?.addEventListener?.("visibilitychange", onVisibilityChange);

  async function get(key, fetcher) {
    const cacheKey = String(key || "");
    if (!cacheKey || disposed || !canShare || !storageWritable()) return fetcher();
    if (isLeader()) {
      const payload = await fetcher();
      // Losing the lease during the read means another tab owns the fan-out now;
      // the payload still belongs to the caller that made the read.
      if (isLeader()) {
        remember(cacheKey, payload);
        try {
          broadcaster.postMessage({ type: "payload", key: cacheKey, tabId, payload });
        } catch {
          // A closed channel just means this poll is local.
        }
      }
      return payload;
    }
    const cached = freshPayload(cacheKey);
    if (cached) return cached.payload;
    const shared = await waitForPayload(cacheKey);
    if (shared !== undefined) return shared;
    return fetcher();
  }

  function dispose() {
    if (disposed) return;
    disposed = true;
    if (canShare) broadcaster.removeEventListener("message", onMessage);
    documentRef?.removeEventListener?.("visibilitychange", onVisibilityChange);
    for (const key of Array.from(waiters.keys())) settleWaiters(key, undefined);
    payloads.clear();
    try {
      broadcaster?.close?.();
    } catch {
      // Already closed.
    }
  }

  return { get, dispose };
}

let defaultBroker = null;

export function getSharedPollBroker() {
  defaultBroker ??= createSharedPollBroker();
  return defaultBroker;
}
