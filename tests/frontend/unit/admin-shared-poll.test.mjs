import test from "node:test";
import assert from "node:assert/strict";

import { createSharedPollBroker } from "../../../frontend/admin/shared-poll.js";

const LEASE_KEY = "baluffo_admin_shared_poll_leader_v1";

function memoryStorage(initial = {}) {
  const data = new Map(Object.entries(initial));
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

function createBus() {
  const peers = new Set();
  const listenersByChannel = new WeakMap();
  return function createChannel() {
    const listeners = new Set();
    const channel = {
      addEventListener(type, listener) {
        if (type === "message") listeners.add(listener);
      },
      removeEventListener(type, listener) {
        if (type === "message") listeners.delete(listener);
      },
      postMessage(data) {
        for (const peer of peers) {
          if (peer === channel) continue;
          for (const listener of Array.from(listenersByChannel.get(peer) || [])) {
            queueMicrotask(() => listener({ data }));
          }
        }
      },
      close() {
        peers.delete(channel);
      }
    };
    listenersByChannel.set(channel, listeners);
    peers.add(channel);
    return channel;
  };
}

function clock(start = 1000) {
  let now = start;
  return {
    now: () => now,
    advance: ms => {
      now += Math.max(0, Number(ms) || 0);
    }
  };
}

function visibilityDocument() {
  const listeners = new Set();
  const documentRef = {
    hidden: false,
    visibilityState: "visible",
    addEventListener(type, listener) {
      if (type === "visibilitychange") listeners.add(listener);
    },
    removeEventListener(type, listener) {
      if (type === "visibilitychange") listeners.delete(listener);
    },
    hide() {
      documentRef.hidden = true;
      documentRef.visibilityState = "hidden";
      for (const listener of Array.from(listeners)) listener();
    }
  };
  return documentRef;
}

function brokerFor({ makeChannel, storage, time, tabId, documentRef, waitMs = 15 }) {
  return createSharedPollBroker({
    channel: makeChannel(),
    storage,
    documentRef,
    now: time.now,
    tabId,
    waitMs
  });
}

test("one polling tab fetches and the others reuse its snapshot", async () => {
  const makeChannel = createBus();
  const storage = memoryStorage();
  const time = clock();
  const leader = brokerFor({ makeChannel, storage, time, tabId: "leader" });
  const follower = brokerFor({ makeChannel, storage, time, tabId: "follower" });
  let leaderFetches = 0;
  let followerFetches = 0;

  const first = await leader.get("task-live", async () => {
    leaderFetches += 1;
    return { value: 1 };
  });
  const second = await follower.get("task-live", async () => {
    followerFetches += 1;
    return { value: 2 };
  });

  assert.deepEqual(first, { value: 1 });
  assert.deepEqual(second, { value: 1 });
  assert.equal(leaderFetches, 1);
  assert.equal(followerFetches, 0);
  leader.dispose();
  follower.dispose();
});

test("a follower fetches for itself when no leader snapshot arrives", async () => {
  const makeChannel = createBus();
  const storage = memoryStorage({
    [LEASE_KEY]: JSON.stringify({ tabId: "other", expiresAt: clock().now() + 60000 })
  });
  const follower = brokerFor({
    makeChannel,
    storage,
    time: clock(),
    tabId: "follower",
    waitMs: 10
  });
  let fetches = 0;

  const payload = await follower.get("task-live", async () => {
    fetches += 1;
    return { value: 2 };
  });

  assert.deepEqual(payload, { value: 2 });
  assert.equal(fetches, 1);
  follower.dispose();
});

test("an expired lease is taken over by the next poll", async () => {
  const makeChannel = createBus();
  const time = clock();
  const storage = memoryStorage({
    [LEASE_KEY]: JSON.stringify({ tabId: "closed", expiresAt: time.now() - 1 })
  });
  const next = brokerFor({ makeChannel, storage, time, tabId: "next" });

  await next.get("task-live", async () => ({ value: 3 }));

  assert.equal(JSON.parse(storage.getItem(LEASE_KEY)).tabId, "next");
  next.dispose();
});

test("a snapshot older than the cache window is not reused", async () => {
  const makeChannel = createBus();
  const storage = memoryStorage();
  const time = clock();
  const leader = brokerFor({ makeChannel, storage, time, tabId: "leader" });
  const follower = brokerFor({ makeChannel, storage, time, tabId: "follower" });

  await leader.get("task-live", async () => ({ value: 1 }));
  await Promise.resolve();
  let fetches = 0;
  const fetcher = async () => {
    fetches += 1;
    return { value: 2 };
  };
  assert.deepEqual(await follower.get("task-live", fetcher), { value: 1 });
  assert.equal(fetches, 0, "the fresh snapshot must be reused");

  time.advance(1001);
  const payload = await follower.get("task-live", fetcher);

  assert.deepEqual(payload, { value: 2 });
  assert.equal(fetches, 1);
  leader.dispose();
  follower.dispose();
});

test("a tab without a channel or writable storage polls directly", async () => {
  const noChannel = createSharedPollBroker({
    channel: null,
    storage: memoryStorage(),
    tabId: "no-channel"
  });
  const blockedStorage = {
    getItem: () => null,
    setItem: () => {
      throw new Error("storage blocked");
    },
    removeItem: () => {}
  };
  const noStorage = createSharedPollBroker({
    channel: createBus()(),
    storage: blockedStorage,
    tabId: "no-storage"
  });
  let fetches = 0;

  await noChannel.get("task-live", async () => {
    fetches += 1;
    return { value: 1 };
  });
  await noStorage.get("task-live", async () => {
    fetches += 1;
    return { value: 2 };
  });

  assert.equal(fetches, 2);
  noChannel.dispose();
  noStorage.dispose();
});

test("a hidden leader releases the lease and cannot reclaim it", async () => {
  const makeChannel = createBus();
  const storage = memoryStorage();
  const time = clock();
  const leaderDoc = visibilityDocument();
  const followerDoc = visibilityDocument();
  const leader = brokerFor({
    makeChannel,
    storage,
    time,
    tabId: "leader",
    documentRef: leaderDoc
  });
  const follower = brokerFor({
    makeChannel,
    storage,
    time,
    tabId: "follower",
    documentRef: followerDoc
  });
  let leaderFetches = 0;
  let followerFetches = 0;

  await leader.get("task-live", async () => {
    leaderFetches += 1;
    return { value: 1 };
  });
  assert.equal(JSON.parse(storage.getItem(LEASE_KEY)).tabId, "leader");

  leaderDoc.hide();
  assert.equal(storage.getItem(LEASE_KEY), null, "hiding releases the lease");

  // Expire the leader's own cache so the next poll has to decide again.
  time.advance(1001);
  const hiddenPayload = await leader.get("task-live", async () => {
    leaderFetches += 1;
    return { value: 2 };
  });

  assert.deepEqual(hiddenPayload, { value: 2 });
  assert.equal(leaderFetches, 2);
  assert.equal(storage.getItem(LEASE_KEY), null, "a hidden tab must not write a lease");

  const visiblePayload = await follower.get("task-live", async () => {
    followerFetches += 1;
    return { value: 3 };
  });

  assert.deepEqual(visiblePayload, { value: 3 });
  assert.equal(followerFetches, 1);
  assert.equal(JSON.parse(storage.getItem(LEASE_KEY)).tabId, "follower");
  leader.dispose();
  follower.dispose();
});

test("the leader renews the lease with its own polls", async () => {
  const makeChannel = createBus();
  const storage = memoryStorage();
  const time = clock();
  const leader = brokerFor({ makeChannel, storage, time, tabId: "leader" });

  await leader.get("task-live", async () => ({ value: 1 }));
  const firstExpiry = JSON.parse(storage.getItem(LEASE_KEY)).expiresAt;
  time.advance(4000);
  await leader.get("task-live", async () => ({ value: 2 }));
  const secondExpiry = JSON.parse(storage.getItem(LEASE_KEY)).expiresAt;

  assert.ok(secondExpiry > firstExpiry);
  leader.dispose();
});
