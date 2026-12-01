import assert from "node:assert/strict";
import test from "node:test";

import { createRequestTracker } from "../../../scripts/measure_container_jobs_boot.mjs";

function fakePage() {
  const listeners = new Map();
  const mainFrame = { name: "main" };
  return {
    mainFrame: () => mainFrame,
    on(event, handler) {
      listeners.set(event, [...(listeners.get(event) || []), handler]);
    },
    emit(event, payload) {
      for (const handler of listeners.get(event) || []) handler(payload);
    }
  };
}

function request(url, { navigation = false, frame } = {}) {
  return {
    url: () => url,
    isNavigationRequest: () => navigation,
    frame: () => frame
  };
}

test("a cross-document commit drops the outgoing document's requests", () => {
  const page = fakePage();
  const main = page.mainFrame();
  const tracker = createRequestTracker(page);
  tracker.setLeg("leg1-admin-to-jobs");
  page.emit("request", request("http://127.0.0.1:8877/admin/bootstrap?t=1", { frame: main }));
  page.emit("request", request("http://127.0.0.1:8877/ops/dashboard-health?view=summary&t=2", { frame: main }));
  page.emit("request", request("http://127.0.0.1:8877/jobs.html", { navigation: true, frame: main }));
  assert.equal(tracker.requests.length, 3);

  page.emit("framenavigated", main);
  assert.deepEqual(tracker.requests, []);

  page.emit("request", request("http://127.0.0.1:8877/data/jobs-unified-light.json", { frame: main }));
  assert.deepEqual(
    tracker.requests.map(item => item.url),
    ["http://127.0.0.1:8877/data/jobs-unified-light.json"]
  );
  assert.equal(tracker.requests[0].leg, "leg1-admin-to-jobs");
});

test("a same-document navigation keeps the requests recorded during boot", () => {
  const page = fakePage();
  const main = page.mainFrame();
  const tracker = createRequestTracker(page);
  page.emit("request", request("http://127.0.0.1:8877/jobs.html", { navigation: true, frame: main }));
  page.emit("framenavigated", main);
  page.emit("request", request("http://127.0.0.1:8877/data/jobs-unified-light.json", { frame: main }));

  // The Jobs page's first render replaces the URL without a new document.
  page.emit("framenavigated", main);

  assert.deepEqual(
    tracker.requests.map(item => item.url),
    ["http://127.0.0.1:8877/data/jobs-unified-light.json"]
  );
});

test("a subframe navigation keeps the main document's requests", () => {
  const page = fakePage();
  const main = page.mainFrame();
  const child = { name: "child" };
  const tracker = createRequestTracker(page);
  page.emit("request", request("http://127.0.0.1:8877/ops/task-state?view=summary", { frame: main }));
  page.emit("request", request("http://127.0.0.1:8877/frame.html", { navigation: true, frame: child }));
  page.emit("framenavigated", child);
  assert.equal(tracker.requests.length, 2);
});
