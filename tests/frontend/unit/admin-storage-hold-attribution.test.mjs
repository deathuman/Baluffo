import test from "node:test";
import assert from "node:assert/strict";

import {
  renderStorageMaintenanceHtml,
  storageHoldRunName,
  storageHoldSummary
} from "../../../frontend/admin/render/storage-tables.js";

const formatBytes = value => `${Math.round(Number(value || 0) / 1_000_000)} MB`;

function heldHold(overrides = {}) {
  return {
    held: true,
    heldSince: "2026-11-27T09:00:00+00:00",
    heldForS: 12 * 60,
    heldBy: {
      runIds: ["fetch_abc123"],
      taskTypes: ["fetch"],
      stage: "fetching_sources",
      stageLabel: "Fetching sources",
      etaS: 6 * 60
    },
    debt: {
      databaseGrowthBytes: 8_000_000,
      walGrowthBytes: 84_000_000,
      growthBytes: 92_000_000
    },
    budget: { timeS: 900, growthBytes: 268_435_456 },
    exceeded: [],
    overBudget: false,
    ...overrides
  };
}

test("names the holding run, its elapsed time and ETA, and the debt", () => {
  const summary = storageHoldSummary(heldHold(), formatBytes);

  assert.equal(summary.headline, "Cleanup queued after fetch_abc123");
  assert.match(summary.detail, /Held 12m 0s/);
  assert.match(summary.detail, /ETA 6m 0s/);
  assert.match(summary.detail, /DB \+8 MB/);
  assert.match(summary.detail, /WAL \+84 MB/);
  assert.equal(summary.overBudget, false);
});

test("marks a hold that is over its time and growth budgets", () => {
  const summary = storageHoldSummary(
    heldHold({ exceeded: ["time", "growth"], overBudget: true }),
    formatBytes
  );

  assert.match(summary.detail, /over 15m 0s and 268 MB growth budget/);
  assert.equal(summary.overBudget, true);
});

test("does not mark a wait-only hold over budget from heldForS alone", () => {
  const summary = storageHoldSummary(
    heldHold({
      heldForS: 1853,
      debt: { databaseGrowthBytes: 1_000_000, walGrowthBytes: 2_600_000, growthBytes: 3_600_000 },
      exceeded: ["time"],
      overBudget: true,
      cleanupRunning: false,
      cleanupRunS: 0,
      cleanupTimeExceeded: false
    }),
    formatBytes
  );

  assert.equal(summary.overBudget, false);
  assert.doesNotMatch(summary.detail, /over/);
});

test("marks a cleanup run that itself overran its time budget", () => {
  const summary = storageHoldSummary(
    heldHold({
      cleanupRunning: true,
      cleanupRunS: 960,
      cleanupTimeExceeded: true,
      exceeded: ["time"],
      overBudget: true
    }),
    formatBytes
  );

  assert.equal(summary.overBudget, true);
  assert.match(summary.detail, /Cleanup 16m 0s/);
  assert.match(summary.detail, /over 15m 0s budget/);
});

test("renders the hold inside the maintenance card", () => {
  const html = renderStorageMaintenanceHtml(
    { status: "held-active-task", running: false },
    { status: "held-active-task", heldByActiveTask: true, hold: heldHold() },
    formatBytes
  );

  assert.match(html, /Cleanup queued after fetch_abc123/);
  assert.match(html, /WAL \+84 MB/);
});

test("shows a held ledger even when no maintenance pass is due", () => {
  const html = renderStorageMaintenanceHtml(
    { status: "not-run", running: false },
    { status: "not-run", heldByActiveTask: true, hold: heldHold() },
    formatBytes
  );

  assert.match(html, /Cleanup queued after fetch_abc123/);
  assert.match(html, /Fetching sources/);
  assert.match(html, /WAL \+84 MB/);
  assert.doesNotMatch(html, /Maintenance complete/);
  assert.match(html, /data-maintenance-phase="held-active-task"/);
});

test("falls back to the task type when the run id is missing", () => {
  assert.equal(storageHoldRunName({ heldBy: { runIds: [], taskTypes: ["sync"] } }), "sync");
  assert.equal(storageHoldRunName(null), "");
  assert.equal(storageHoldSummary({ held: false }, formatBytes), null);
});
