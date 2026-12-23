// Action Center warning card: short summary, details disclosure, and failed-source Review list.
import test from "node:test";
import assert from "node:assert/strict";
import { renderSignalRow } from "../../../frontend/admin/render/action-center.js";
import { isHardFailedSourceRow, sourceFailureErrorText } from "../../../frontend/admin/app/action-center-source-outcomes.js";

test("failed-source rows filter to hard errors and keep the first error line", () => {
  assert.equal(isHardFailedSourceRow({ status: "error", detailStatus: "error", keptCount: 0 }), true);
  assert.equal(isHardFailedSourceRow({ status: "ok", detailStatus: "error", keptCount: 3 }), true);
  assert.equal(isHardFailedSourceRow({ status: "error", detailStatus: "ok", keptCount: 0 }), true);
  assert.equal(isHardFailedSourceRow({ status: "excluded", keptCount: 0 }), false);
  assert.equal(isHardFailedSourceRow({ status: "ok", keptCount: 4 }), false);
  assert.equal(sourceFailureErrorText({ error: ["first line", "second line"].join(String.fromCharCode(10)) }), "first line");
  assert.equal(sourceFailureErrorText({ details: ['{"error":"detail line"}'] }), "detail line");
  assert.equal(sourceFailureErrorText({ error: "x".repeat(300) }), "x".repeat(237) + "...");
});

test("warning card hides detail numbers and failed sources behind disclosures", () => {
  const NL = String.fromCharCode(10);
  const html = renderSignalRow({
    id: "failed_sources",
    severity: "warning",
    label: "Source outcomes need review",
    summary: ["The last fetch had these source results:", "146 of 1,152 sources had hard errors (12.7%).", "15 sources kept zero jobs.", "570 sources were skipped or excluded."].join(NL),
    details: ["290 other zero-kept sources need review.", "1 returned an empty page."],
    failedSourceCount: 146,
    sourceListOpen: true,
    sourceListStatus: "ready",
    sourceListRows: [{ name: "scrapy_static_sources", adapter: "static", error: "subprocess timeout" }],
    actions: ["review", "retry_failed", "dismiss"]
  });
  assert.ok(html.includes("Show details"));
  assert.ok(html.includes('aria-controls="action-center-details-failed_sources"'));
  assert.ok(html.includes("1 returned an empty page."));
  assert.ok(html.includes("Failed sources (1)"));
  assert.ok(html.includes("scrapy_static_sources"));
  assert.ok(html.includes("subprocess timeout"));
  assert.ok(!html.includes('data-source-list="failed_sources" role="region" aria-label="Failed sources" tabindex="-1" hidden'));
});
