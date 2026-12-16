import test from "node:test";
import assert from "node:assert/strict";

import { renderAdminOpsHistory } from "../../../frontend/admin/render.js";
import { createRenderEl as makeEl } from "./helpers/dom-test-helpers.mjs";

test("admin ops history: every run value carries the label the phone card shows", () => {
  const historyEl = makeEl();
  renderAdminOpsHistory(historyEl, {
    currentRows: [],
    visibleCompletedRows: [
      {
        type: "fetch",
        status: "ok",
        lifecycleStatus: "succeeded",
        startedAt: "2026-03-08T10:00:00.000Z",
        finishedAt: "2026-03-08T10:04:00.000Z",
        durationMs: 240000,
        summary: { outputCount: 120, failedSources: 0 }
      }
    ],
    olderCompletedRows: []
  });

  const headerStart = historyEl.innerHTML.indexOf("admin-ops-history-header");
  const bodyStart = historyEl.innerHTML.indexOf("jobs-table-body", headerStart);
  const headerHtml = headerStart >= 0 && bodyStart > headerStart
    ? historyEl.innerHTML.slice(headerStart, bodyStart)
    : "";
  const headerLabels = [...headerHtml.matchAll(/<div>([^<]+)<\/div>/g)].map((match) => match[1]);
  const rowLabels = [...historyEl.innerHTML.matchAll(/data-label="([^"]+)"/g)].map((match) => match[1]);

  assert.deepEqual(headerLabels, ["Type", "Status", "Duration", "Progress / Summary", "Failed", "Finished", "Actions"]);
  assert.deepEqual(rowLabels, headerLabels, "phone labels must name the same fields as the desktop header");
});
