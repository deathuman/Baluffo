import test from "node:test";
import assert from "node:assert/strict";

import { createSharedPollBroker } from "../../../frontend/admin/shared-poll.js";
import { loadLiveTaskLogChunk } from "../../../frontend/admin/app/live-task.js";

function memoryStorage() {
  const data = new Map();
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

// One tab, as the fetcher log poll shapes it: a tail request with no cursor.
function createTab({ makeChannel, storage, time, tabId, cursor, fetchLog }) {
  const broker = createSharedPollBroker({
    channel: makeChannel(),
    storage,
    now: time.now,
    tabId,
    waitMs: 20
  });
  const state = { logOffset: cursor };
  const seen = [];
  const getBridge = (path, options = {}) => (
    options.sharedPoll === true
      ? broker.get(`bridge|${path}`, () => fetchLog(path))
      : fetchLog(path)
  );
  return {
    state,
    seen,
    broker,
    async poll() {
      await loadLiveTaskLogChunk({
        getBridge,
        path: "/fetcher/log",
        state,
        offsetKey: "logOffset",
        view: "tail",
        limitChars: 8192,
        requestOptions: { timeoutMs: 3500, sharedPoll: true },
        onText: text => seen.push(text)
      });
    }
  };
}

test("two tabs with different log cursors share one tail chunk", async () => {
  const makeChannel = createBus();
  const storage = memoryStorage();
  let nowMs = 1000;
  const time = { now: () => nowMs };
  const requests = [];
  let fileEnd = 8192;
  const fetchLog = async path => {
    requests.push(path);
    return {
      text: `chunk-${requests.length}`,
      offset: Math.max(0, fileEnd - 8192),
      nextOffset: fileEnd,
      hasMore: true
    };
  };

  // The follower opened later, so its own tail read already reached 12288 while
  // the leader's newest snapshot still ends at 8192.
  const leader = createTab({ makeChannel, storage, time, tabId: "leader", cursor: 0, fetchLog });
  const follower = createTab({ makeChannel, storage, time, tabId: "follower", cursor: 12288, fetchLog });

  await leader.poll();
  await follower.poll();

  assert.deepEqual(requests, ["/fetcher/log?view=tail&limitChars=8192"]);
  assert.deepEqual(leader.seen, ["chunk-1"]);
  assert.deepEqual(follower.seen, ["chunk-1"]);
  assert.equal(leader.state.logOffset, 8192);
  assert.equal(follower.state.logOffset, 12288, "adopting a shared chunk must not rewind the tab's cursor");

  nowMs += 1001;
  fileEnd = 16384;
  await leader.poll();
  await follower.poll();

  assert.equal(requests.length, 2, "one chunk per round reaches both tabs");
  assert.deepEqual(leader.seen, ["chunk-1", "chunk-2"]);
  assert.deepEqual(follower.seen, ["chunk-1", "chunk-2"]);
  assert.equal(leader.state.logOffset, 16384);
  assert.equal(follower.state.logOffset, 16384);
  leader.broker.dispose();
  follower.broker.dispose();
});
