import test from "node:test";
import assert from "node:assert/strict";

import { renderAdminOpsHistory } from "../../../frontend/admin/render.js";
import { createRenderEl as makeEl } from "./helpers/dom-test-helpers.mjs";

test("admin ops history: availability sweep shows planned, checked, closed and left counts", () => {
  const historyEl = makeEl();
  renderAdminOpsHistory(historyEl, {
    currentRows: [
      {
        type: "availability_sweep",
        taskType: "availability_sweep",
        runId: "sweep_live_1",
        active: true,
        isLive: true,
        status: "running",
        startedAt: "2026-12-21T10:00:00.000Z",
        heartbeatAt: "2026-12-21T10:00:01.000Z",
        taskProgress: {
          active: true,
          phaseKey: "availability_sweep",
          phaseLabel: "Checking job availability",
          mode: "determinate",
          ratio: 0.5,
          counts: {
            plannedCount: 4050,
            checkedCount: 2025,
            closedCount: 1000,
            leftCount: 2025
          }
        },
        summary: {
          plannedCount: 4050,
          checkedCount: 2025,
          closedCount: 1000,
          leftCount: 2025
        }
      }
    ],
    visibleCompletedRows: [
      {
        type: "availability_sweep",
        taskType: "availability_sweep",
        runId: "sweep_done_1",
        status: "succeeded",
        lifecycleStatus: "succeeded",
        startedAt: "2026-12-21T09:00:00.000Z",
        finishedAt: "2026-12-21T09:10:00.000Z",
        durationMs: 600000,
        taskProgress: {
          active: false,
          phaseKey: "completed",
          phaseLabel: "Availability sweep complete",
          mode: "determinate",
          ratio: 1,
          counts: {
            plannedCount: 4100,
            checkedCount: 4100,
            closedCount: 4026,
            leftCount: 0
          }
        },
        summary: {
          plannedCount: 4100,
          checkedCount: 4100,
          closedCount: 4026,
          leftCount: 0,
          leftReason: ""
        }
      },
      {
        type: "availability_sweep",
        taskType: "availability_sweep",
        runId: "sweep_stopped_1",
        status: "succeeded",
        lifecycleStatus: "succeeded",
        startedAt: "2026-12-21T08:00:00.000Z",
        finishedAt: "2026-12-21T08:05:00.000Z",
        durationMs: 300000,
        taskProgress: {
          active: false,
          phaseKey: "stopped",
          phaseLabel: "Availability sweep stopped",
          mode: "determinate",
          ratio: 0.25,
          counts: {
            plannedCount: 400,
            checkedCount: 100,
            closedCount: 40,
            leftCount: 300,
            leftReason: "shutdown"
          }
        },
        summary: {
          plannedCount: 400,
          checkedCount: 100,
          closedCount: 40,
          leftCount: 300,
          leftReason: "shutdown"
        }
      }
    ],
    olderCompletedRows: []
  });

  assert.match(historyEl.innerHTML, /Availability sweep/);
  assert.match(
    historyEl.innerHTML,
    /planned 4,050 \| checked 2,025 \| closed 1,000 \| left 2,025/
  );
  assert.match(
    historyEl.innerHTML,
    /planned 4,100 \| checked 4,100 \| closed 4,026 \| left 0/
  );
  assert.match(
    historyEl.innerHTML,
    /planned 400 \| checked 100 \| closed 40 \| left 300 \(shutdown\)/
  );
});
