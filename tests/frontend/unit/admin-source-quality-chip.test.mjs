import test from "node:test";
import assert from "node:assert/strict";

import { renderSourcesTableHtml } from "../../../frontend/admin/render/sources.js";

function render(rows) {
  return renderSourcesTableHtml(
    rows,
    "active",
    row => String(row.jobsFound ?? "0"),
    row => row._lastStatus || row.status || "not_run",
    () => ({ label: "Active", tone: "healthy", title: "Active" })
  );
}

test("source rows render the read-only quality chip with reasons in the tooltip", () => {
  const html = render([
    {
      id: "static:listing_url:https://example.test/jobs",
      name: "Example Studio",
      adapter: "static",
      listing_url: "https://example.test/jobs",
      _lastStatus: "ok",
      qualityScore: 82,
      qualityBand: "watch",
      qualityLabel: "Quality 82 · watch",
      qualityTitle: "Source quality 82/100 (watch): HTTP 200 with zero jobs (-18); no rows in the published feed (-10) · Updated 2026-12-19T12:00:00Z",
      qualityReasons: ["HTTP 200 with zero jobs (-18)", "no rows in the published feed (-10)"],
      qualityUpdatedAt: "2026-12-19T12:00:00Z"
    }
  ]);

  assert.match(html, /admin-source-quality-chip watch/);
  assert.match(html, /admin-source-status-cell/);
  assert.match(html, /Quality 82 · watch/);
  assert.match(html, /HTTP 200 with zero jobs/);
  assert.match(html, /2026-12-19T12:00:00Z/);
});

test("source rows without quality fields keep the status cell unchanged", () => {
  const html = render([
    {
      id: "source-1",
      name: "No Score Studio",
      adapter: "static",
      listing_url: "https://example.test/jobs",
      _lastStatus: "ok"
    }
  ]);

  assert.doesNotMatch(html, /admin-source-quality-chip/);
  assert.doesNotMatch(html, /Quality /);
});
