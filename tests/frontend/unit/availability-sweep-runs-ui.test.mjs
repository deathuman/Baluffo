import test from "node:test";
import assert from "node:assert/strict";

import { deriveAdminRunsModel } from "../../../frontend/admin/domain/runs.js";
import { renderAdminOpsHistory } from "../../../frontend/admin/render.js";
import { createRenderEl as makeEl } from "./helpers/dom-test-helpers.mjs";

test("availability sweep row shows counts and ETA while active", () => {
  const nowMs = Date.parse("2026-12-21T17:42:15Z");
  const model = deriveAdminRunsModel(
    {
      taskState: {
        tasks: [
          {
            taskType: "availability_sweep",
            runId: "sweep_active",
            active: true,
            startedAt: "2026-12-21T17:23:07Z",
            heartbeatAt: "2026-12-21T17:41:30Z",
            summary: {
              plannedCount: 39943,
              checkedCount: 957,
              closedCount: 0,
              leftCount: 38986
            },
            taskProgress: {
              active: true,
              phaseKey: "availability_sweep",
              phaseLabel: "Checking job availability",
              mode: "determinate",
              ratio: 0.024,
              counts: { plannedCount: 39943, checkedCount: 957, closedCount: 0, leftCount: 38986 }
            }
          }
        ]
      },
      historyRuns: []
    },
    nowMs
  );
  const historyEl = makeEl();
  renderAdminOpsHistory(historyEl, model, { historyLoaded: true, historyFullLoaded: true, nowMs });

  assert.match(historyEl.innerHTML, /planned 39,943 \| checked 957 \| closed 0 \| left 38,986/);
  assert.match(historyEl.innerHTML, /ETA ~13h left at 50\/min/);
});

test("availability sweep ETA uses the recent window rate instead of whole-run average", () => {
  const nowMs = Date.parse("2026-12-21T17:42:15Z");
  const model = deriveAdminRunsModel(
    {
      taskState: {
        tasks: [
          {
            taskType: "availability_sweep",
            runId: "sweep_active",
            active: true,
            startedAt: "2026-12-21T16:42:15Z",
            heartbeatAt: "2026-12-21T17:41:30Z",
            summary: {
              plannedCount: 39943,
              checkedCount: 957,
              closedCount: 0,
              leftCount: 38986,
              windowStartedAt: "2026-12-21T17:42:05Z",
              windowCheckedCount: 50
            },
            taskProgress: {
              active: true,
              phaseKey: "availability_sweep",
              phaseLabel: "Checking job availability",
              mode: "determinate",
              ratio: 0.024,
              counts: {
                plannedCount: 39943,
                checkedCount: 957,
                closedCount: 0,
                leftCount: 38986,
                windowStartedAt: "2026-12-21T17:42:05Z",
                windowCheckedCount: 50
              }
            }
          }
        ]
      },
      historyRuns: []
    },
    nowMs
  );
  const historyEl = makeEl();
  renderAdminOpsHistory(historyEl, model, { historyLoaded: true, historyFullLoaded: true, nowMs });

  assert.match(historyEl.innerHTML, /ETA ~2\.2h left at 300\/min/);
});

test("availability sweep ETA is omitted once the sweep is no longer active", () => {
  const nowMs = Date.parse("2026-12-21T17:42:15Z");
  const model = deriveAdminRunsModel(
    {
      taskState: { tasks: [] },
      historyRuns: [
        {
          runId: "sweep_done",
          type: "availability_sweep",
          status: "completed",
          active: false,
          startedAt: "2026-12-21T17:23:07Z",
          finishedAt: "2026-12-21T17:42:15Z",
          summary: { plannedCount: 100, checkedCount: 100, closedCount: 20, leftCount: 0 },
          taskProgress: {
            active: false,
            phaseKey: "completed",
            phaseLabel: "Availability sweep complete",
            mode: "determinate",
            ratio: 1,
            counts: { plannedCount: 100, checkedCount: 100, closedCount: 20, leftCount: 0 }
          }
        }
      ]
    },
    nowMs
  );
  const historyEl = makeEl();
  renderAdminOpsHistory(historyEl, model, { historyLoaded: true, historyFullLoaded: true, nowMs });

  assert.match(historyEl.innerHTML, /planned 100 \| checked 100 \| closed 20 \| left 0/);
  assert.doesNotMatch(historyEl.innerHTML, /ETA/);
});

test("deriveAdminRunsModel shows the active sweep under its pipeline row", () => {
  const nowMs = Date.parse("2026-12-21T17:42:15Z");
  const model = deriveAdminRunsModel(
    {
      taskState: {
        tasks: [
          {
            taskType: "availability_sweep",
            runId: "sweep_1",
            active: true,
            startedAt: "2026-12-21T17:23:07Z",
            heartbeatAt: "2026-12-21T17:41:30Z",
            summary: {
              pipelineRunId: "pipeline_1",
              plannedCount: 39943,
              checkedCount: 957,
              closedCount: 0,
              leftCount: 38986
            },
            taskProgress: {
              active: true,
              phaseKey: "availability_sweep",
              phaseLabel: "Checking job availability",
              mode: "determinate",
              ratio: 0.024,
              counts: { plannedCount: 39943, checkedCount: 957, closedCount: 0, leftCount: 38986 }
            }
          }
        ]
      },
      historyRuns: [
        {
          runId: "pipeline_1",
          type: "pipeline",
          status: "completed_with_warnings",
          startedAt: "2026-12-21T16:49:42Z",
          finishedAt: "2026-12-21T17:22:55Z"
        },
        {
          runId: "data_quality_1",
          type: "data_quality",
          status: "warning",
          startedAt: "2026-12-21T17:23:08Z",
          finishedAt: "2026-12-21T17:23:24Z"
        }
      ]
    },
    nowMs
  );

  assert.deepEqual(model.currentRows.map(row => row.runId), ["pipeline_1", "sweep_1"]);
  assert.deepEqual(model.currentRows[0].pipelineChildren.map(row => row.runId), ["sweep_1"]);
  assert.deepEqual(model.liveTypes, ["availability_sweep"]);
  assert.equal(model.hasLiveRuns, true);
  assert.deepEqual(model.visibleCompletedRows.map(row => row.runId), ["data_quality_1"]);
  assert.deepEqual(model.olderCompletedRows.map(row => row.runId), []);

  const historyEl = makeEl();
  renderAdminOpsHistory(historyEl, model, {
    historyLoaded: true,
    historyFullLoaded: true,
    nowMs
  });
  assert.match(historyEl.innerHTML, /Availability sweep/);
  assert.match(historyEl.innerHTML, /Checking job availability/);
  assert.match(historyEl.innerHTML, /ETA ~13h left at 50\/min/);
});
