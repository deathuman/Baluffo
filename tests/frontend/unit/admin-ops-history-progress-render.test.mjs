import test from "node:test";
import assert from "node:assert/strict";

import { renderAdminOpsHistory } from "../../../frontend/admin/render.js";
import { createRenderEl as makeEl } from "./helpers/dom-test-helpers.mjs";

function makePatchableEl() {
  let innerHTML = "";
  return {
    dataset: {},
    textContent: "",
    writes: 0,
    get innerHTML() {
      return innerHTML;
    },
    set innerHTML(value) {
      this.writes += 1;
      innerHTML = String(value || "");
    },
    querySelector() {
      return null;
    },
    querySelectorAll() {
      return [];
    }
  };
}

test("admin ops history: current rows show live discovery and pipeline child progress", () => {
  const historyEl = makeEl();
  renderAdminOpsHistory(historyEl, {
    currentRows: [
      {
        type: "discovery",
        runId: "discovery_live_progress_1",
        active: true,
        isLive: true,
        displayStatus: "running",
        startedAt: "2026-03-08T10:00:00.000Z",
        summary: { queuedCandidateCount: 0, failedProbeCount: 0 },
        taskProgress: {
          active: true,
          phaseKey: "scanning_sources",
          phaseLabel: "Scanning GameDevMap directory",
          mode: "indeterminate",
          ratio: 0,
          counts: {
            stageIndex: 7,
            stageTotal: 11,
            subtaskKey: "gamedevmap_active_audit",
            subtaskLabel: "GameDevMap active audit",
            activeAuditPhase: "homepage_fetch",
            activeAuditPhaseCompleted: 553,
            activeAuditPhaseTotal: 1000
          }
        }
      },
      {
        type: "pipeline",
        runId: "pipeline_live_progress_1",
        active: true,
        isLive: true,
        displayStatus: "running",
        startedAt: "2026-03-08T10:00:00.000Z",
        summary: {
          activeChildTaskType: "discovery",
          activeChildRunId: "discovery_live_progress_1",
          activeChildPhaseLabel: "Scanning GameDevMap directory",
          activeChildDisplayLabel: "Discovery: Scanning GameDevMap directory"
        },
        taskProgress: {
          active: true,
          phaseKey: "discovery_child",
          phaseLabel: "Discovery: Scanning GameDevMap directory",
          mode: "determinate",
          ratio: 1 / 3,
          counts: {
            currentStep: 1,
            totalSteps: 3,
            baselineOutputCount: 0,
            finalOutputCount: 0
          }
        }
      }
    ],
    visibleCompletedRows: [],
    olderCompletedRows: []
  });

  assert.match(historyEl.innerHTML, /Progress \/ Summary/);
  assert.match(historyEl.innerHTML, /Scanning GameDevMap directory/);
  assert.match(historyEl.innerHTML, /GameDevMap active dry run/);
  assert.match(historyEl.innerHTML, /homepage fetch 553\/1[,.]000 pages/);
  assert.match(historyEl.innerHTML, /stage 7\/11/);
  assert.match(historyEl.innerHTML, /Discovery: Scanning GameDevMap directory/);
});

test("admin ops history patches live metric changes without rebuilding rows", () => {
  const historyEl = makePatchableEl();
  const baseRow = {
    type: "pipeline",
    runId: "pipeline_live_1",
    active: true,
    isLive: true,
    startedAt: "2026-03-08T10:00:00.000Z",
    summary: {
      finalOutputCount: 10,
      baselineOutputCount: 0
    },
    taskProgress: {
      active: true,
      phaseLabel: "Discovery running",
      counts: {
        currentStep: 1,
        totalSteps: 3,
        finalOutputCount: 10,
        baselineOutputCount: 0
      }
    }
  };

  renderAdminOpsHistory(historyEl, {
    currentRows: [baseRow],
    visibleCompletedRows: [],
    olderCompletedRows: []
  });
  renderAdminOpsHistory(historyEl, {
    currentRows: [{
      ...baseRow,
      elapsedMs: 2000,
      summary: {
        finalOutputCount: 20,
        baselineOutputCount: 0
      },
      taskProgress: {
        ...baseRow.taskProgress,
        counts: {
          currentStep: 1,
          totalSteps: 3,
          finalOutputCount: 20,
          baselineOutputCount: 0
        }
      }
    }],
    visibleCompletedRows: [],
    olderCompletedRows: []
  });

  assert.equal(historyEl.writes, 1);
});

test("admin ops history: current discovery rows show active audit URL progress", () => {
  const historyEl = makeEl();
  renderAdminOpsHistory(historyEl, {
    currentRows: [
      {
        type: "discovery",
        runId: "discovery_live_audit_1",
        active: true,
        isLive: true,
        displayStatus: "running",
        startedAt: "2026-03-08T10:00:00.000Z",
        summary: { queuedCandidateCount: 0, failedProbeCount: 0 },
        taskProgress: {
          active: true,
          phaseKey: "scanning_sources",
          phaseLabel: "Preparing GameDevMap active audit",
          mode: "determinate",
          ratio: 0.25,
          counts: {
            stageIndex: 7,
            stageTotal: 11,
            subtaskKey: "gamedevmap_active_audit",
            subtaskLabel: "GameDevMap active audit",
            activeAuditPhase: "batch_start",
            activeAuditCompletedUrls: 2000,
            activeAuditTotalUrls: 7524,
            activeAuditBatch: 2,
            activeAuditPhaseCompleted: 2000,
            activeAuditPhaseTotal: 7524
          }
        }
      }
    ],
    visibleCompletedRows: [],
    olderCompletedRows: []
  });

  assert.match(historyEl.innerHTML, /Preparing GameDevMap active audit/);
  assert.match(historyEl.innerHTML, /GameDevMap active audit/);
  assert.match(historyEl.innerHTML, /batch 2/);
  assert.match(historyEl.innerHTML, /2[,.]000\/7[,.]524 URLs/);
  assert.match(historyEl.innerHTML, /batch start 2[,.]000\/7[,.]524/);
});

test("admin ops history: raw-basis completed fetches keep their total pre-dedup", () => {
  const historyEl = makeEl();
  renderAdminOpsHistory(historyEl, {
    currentRows: [],
    visibleCompletedRows: [
      {
        type: "fetch",
        status: "ok",
        runId: "fetch_seeded_raw_1",
        startedAt: "2026-03-08T10:00:00.000Z",
        finishedAt: "2026-03-08T10:02:00.000Z",
        summary: {
          outputCount: 87,
          rawKeptCount: 0,
          sourceKeptCount: 0,
          canonicalKept: 87,
          seededCanonicalCount: 87,
          outputBasis: "raw_kept"
        }
      },
      {
        type: "fetch",
        status: "ok",
        runId: "fetch_raw_1",
        startedAt: "2026-03-08T09:00:00.000Z",
        finishedAt: "2026-03-08T09:02:00.000Z",
        summary: { outputCount: 12, outputBasis: "raw_kept" }
      },
      {
        type: "fetch",
        status: "ok",
        runId: "fetch_canonical_1",
        startedAt: "2026-03-08T08:00:00.000Z",
        finishedAt: "2026-03-08T08:02:00.000Z",
        summary: {
          outputCount: 87,
          canonicalKept: 108,
          seededCanonicalCount: 88,
          outputBasis: "raw_kept"
        }
      }
    ],
    olderCompletedRows: []
  });

  assert.match(historyEl.innerHTML, /raw kept 0 from sources \+ 87 seeded \(pre-dedup\)/i);
  assert.match(historyEl.innerHTML, /raw kept 20 from sources \+ 88 seeded \(pre-dedup\)/i);
  assert.match(historyEl.innerHTML, /raw kept 12 \(pre-dedup\)/i);
  assert.doesNotMatch(historyEl.innerHTML, /final output 87/i);
  assert.doesNotMatch(historyEl.innerHTML, /final output 12/i);
});

test("admin ops history: a top-level taskProgress final reaches the completed label", () => {
  const historyEl = makeEl();
  renderAdminOpsHistory(historyEl, {
    currentRows: [],
    visibleCompletedRows: [
      {
        type: "fetch",
        status: "ok",
        runId: "fetch_top_level_progress_1",
        startedAt: "2026-03-08T10:00:00.000Z",
        finishedAt: "2026-03-08T10:02:00.000Z",
        summary: { outputCount: 0 },
        taskProgress: { finalOutputCount: 87 }
      }
    ],
    olderCompletedRows: []
  });

  assert.match(historyEl.innerHTML, /final output 87/i);
  assert.doesNotMatch(historyEl.innerHTML, /final output 0/i);
});

test("admin ops history: a terminal summary final wins over live counts", () => {
  const historyEl = makeEl();
  renderAdminOpsHistory(historyEl, {
    currentRows: [],
    visibleCompletedRows: [
      {
        type: "fetch",
        status: "ok",
        runId: "fetch_live_final_1",
        startedAt: "2026-03-08T10:00:00.000Z",
        finishedAt: "2026-03-08T10:02:00.000Z",
        summary: { outputCount: 12, finalOutputCount: 87 },
        taskProgress: { counts: { finalOutputCount: 9 } }
      }
    ],
    olderCompletedRows: []
  });

  assert.match(historyEl.innerHTML, /final output 87/i);
  assert.doesNotMatch(historyEl.innerHTML, />final output 9</i);
  assert.doesNotMatch(historyEl.innerHTML, /final output 12/i);
});
