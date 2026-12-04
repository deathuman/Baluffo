import test from "node:test";
import assert from "node:assert/strict";

import { renderAdminOpsHistory } from "../../../frontend/admin/render.js";
import { renderRunDetailHtml } from "../../../frontend/admin/render/ops-run-detail.js";
import { formatPreservedPreviousRun } from "../../../frontend/admin/render/ops-shared.js";
import { createRenderEl as makeEl } from "./helpers/dom-test-helpers.mjs";

const FAILED_VIEW = {
  key: "fetch_failed_1",
  typeText: "Fetch",
  runId: "fetch_failed_1",
  statusText: "Failed",
  statusClass: "critical",
  outputOrQueuedText: "output 0 | failed 1",
  isRunning: false,
  abortable: false
};

function failedRow(overrides) {
  return {
    type: "fetch",
    status: "error",
    startedAt: "2026-03-08T09:55:00.000Z",
    finishedAt: "2026-03-08T10:01:00.000Z",
    summary: {
      preservedPreviousOutput: true,
      preservedRunId: "fetch_previous_4",
      preservedRunStartedAt: "2026-03-08T09:00:00.000Z"
    },
    ...overrides
  };
}

test("a failed fetch's failure line names the preserved run and its start", () => {
  const preservedFailure = formatPreservedPreviousRun({
    preservedPreviousOutput: true,
    preservedRunId: "fetch_previous_1",
    preservedRunStartedAt: "2026-03-08T09:00:00.000Z",
    preservedRunFinishedAt: "2026-03-08T09:30:00.000Z"
  }, { taskType: "fetch", status: "failed" });
  const html = renderRunDetailHtml(FAILED_VIEW, {
    analysis: { failureSummary: "1 failed source" },
    preservedFailure
  });

  assert.match(preservedFailure, /^Preserved previous output: run fetch_previous_1 started \S/);
  const line = html.match(/admin-ops-run-detail-failure">([^<]*)</);
  assert.ok(line, "the failed run renders its failure line");
  assert.equal(line[1], `1 failed source | ${preservedFailure}`);
});

test("a preserved chain with no usable start still names the run", () => {
  const nameOnly = { preservedPreviousOutput: true, preservedRunId: "fetch_previous_2" };
  const run = { taskType: "fetch", status: "failed" };

  // The sentence never invents a start time the report did not carry, and an
  // unparseable stamp is dropped instead of printed as "unknown".
  assert.equal(
    formatPreservedPreviousRun(nameOnly, run),
    "Preserved previous output: run fetch_previous_2"
  );
  assert.equal(
    formatPreservedPreviousRun({ ...nameOnly, preservedRunStartedAt: "not-a-timestamp" }, run),
    "Preserved previous output: run fetch_previous_2"
  );
});

test("only a failed fetch run gets the sentence", () => {
  const summary = { preservedPreviousOutput: true, preservedRunId: "fetch_previous_3" };

  assert.equal(formatPreservedPreviousRun(summary, { taskType: "fetch", status: "completed" }), "");
  assert.equal(formatPreservedPreviousRun(summary, { taskType: "fetch", status: "running" }), "");
  assert.equal(formatPreservedPreviousRun(summary, { taskType: "pipeline", status: "failed" }), "");
  assert.equal(formatPreservedPreviousRun(summary, { taskType: "discovery", status: "failed" }), "");
  assert.equal(
    formatPreservedPreviousRun(
      { ...summary, preservedPreviousOutput: false },
      { taskType: "fetch", status: "failed" }
    ),
    ""
  );
  assert.equal(
    formatPreservedPreviousRun(
      { preservedPreviousOutput: true },
      { taskType: "fetch", status: "failed" }
    ),
    ""
  );
});

test("the run row's failed cell names the preserved run", () => {
  const historyEl = makeEl();
  renderAdminOpsHistory(historyEl, {
    currentRows: [],
    visibleCompletedRows: [
      failedRow({
        summary: {
          failedSources: 1,
          preservedPreviousOutput: true,
          preservedRunId: "fetch_previous_4",
          preservedRunStartedAt: "2026-03-08T09:00:00.000Z"
        }
      }),
      // A failure that failed no source but warned still keeps its warning, and
      // still names the run whose feed it kept.
      failedRow({
        summary: {
          failedSources: 0,
          okWithWarningSources: 2,
          preservedPreviousOutput: true,
          preservedRunId: "fetch_previous_5"
        }
      }),
      // Only a fetch row names it, so a failed pipeline or discovery row is bare.
      failedRow({ type: "pipeline", summary: { preservedPreviousOutput: true, preservedRunId: "fetch_previous_6" } }),
      failedRow({
        type: "discovery",
        summary: { failedProbeCount: 2, preservedPreviousOutput: true, preservedRunId: "fetch_previous_7" }
      })
    ],
    olderCompletedRows: []
  });

  const html = historyEl.innerHTML;
  assert.match(html, /1 failed source \| Preserved previous output: run fetch_previous_4/);
  assert.match(html, /Preserved previous output: run fetch_previous_5 \| 2 source warnings/);
  assert.doesNotMatch(html, /Preserved previous output: run fetch_previous_6/);
  assert.doesNotMatch(html, /Preserved previous output: run fetch_previous_7/);
  assert.equal(html.split("Preserved previous output").length - 1, 2);
});

function makeHistoryHost() {
  let rows = null;
  return {
    innerHTML: "",
    textContent: "",
    dataset: {},
    querySelector: () => null,
    addEventListener() {},
    // The real DOM returns the same element for every query, so the click a
    // render attaches and the click a test fires must be the same object.
    querySelectorAll(selector) {
      if (selector !== ".admin-ops-history-row[data-run-key]") return [];
      rows ??= Array.from(this.innerHTML.matchAll(/data-run-key="([^"]+)"/g)).map(match => ({
        dataset: { runKey: match[1] },
        classList: { toggle() {} },
        getAttribute(name) {
          return name === "data-run-key" ? match[1] : "";
        },
        onclick: null
      }));
      return rows;
    }
  };
}

test("opening the row's drawer keeps the preserved run on its failure line", () => {
  const historyEl = makeHistoryHost();
  renderAdminOpsHistory(historyEl, {
    currentRows: [],
    visibleCompletedRows: [
      failedRow({
        summary: {
          failedSources: 1,
          preservedPreviousOutput: true,
          preservedRunId: "fetch_previous_8",
          preservedRunStartedAt: "2026-03-08T09:00:00.000Z"
        }
      })
    ],
    olderCompletedRows: []
  });

  const row = historyEl.querySelectorAll(".admin-ops-history-row[data-run-key]")[0];
  row.onclick({ target: { closest: () => null }, preventDefault() {} });

  assert.match(row.__runDetailHtml, /admin-ops-run-detail-failure/);
  assert.match(row.__runDetailHtml, /Preserved previous output: run fetch_previous_8/);
});
