import test from "node:test";
import assert from "node:assert/strict";
import { renderStorageTablesHtml } from "../../../frontend/admin/render/storage-tables.js";

const formatBytes = value => `${Math.round(Number(value || 0) / 1000)} KB`;

function payload() {
  return {
    status: "ok",
    method: "rowid-sample",
    estimated: true,
    complete: true,
    capturedAt: "2026-11-09T12:00:00.000Z",
    durationMs: 18,
    budgetMs: 750,
    databaseBytes: 10_000,
    allocatedBytes: 8_000,
    freelistBytes: 2_000,
    tables: [{ name: "source_runs", bytes: 6_000, share: 0.75, rowCount: 1_200, sampledRows: 16 }],
    otherBytes: 1_000,
    truncated: false
  };
}

test("an incomplete integrity check renders as stopped at its time budget", () => {
  const incomplete = renderStorageTablesHtml(payload(), formatBytes, {
    status: "incomplete",
    ageSeconds: 30,
    error: "integrity check stopped at its 120s budget"
  });
  assert.match(incomplete, /Stopped at its time budget/);
  assert.doesNotMatch(incomplete, /Failed/);
});
