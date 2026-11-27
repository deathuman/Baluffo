import test from "node:test";
import assert from "node:assert/strict";
import { renderAdminOpsDedupLists } from "../../../frontend/admin/render.js";
import { createRenderEl as makeEl } from "./helpers/dom-test-helpers.mjs";

function renderDedupLists(dedupEvidence = {}) {
  const metricsEl = makeEl();
  renderAdminOpsDedupLists(metricsEl, {
    latestRun: { dedupEvidence },
    history: {}
  });
  return metricsEl.innerHTML;
}

test("admin render: dedup lists suppress zero-count buckets and keep the guard chip", () => {
  const html = renderDedupLists({
    riskReasonCounts: { same_title_company_different_location: 2, unknown: 0 },
    reviewQueueCounts: { monitor: 0 },
    dedupAuditGate: {
      status: "blocked",
      lifecycleUxReady: false,
      googleSheetsGenericRoleGuardActive: true,
      providerStaticDisagreementCount: 3,
      currentRunMergedCount: 0
    }
  });

  assert.match(html, /Dedup risk reasons<\/strong>: location 2/);
  assert.doesNotMatch(html, /Dedup risk reasons<\/strong>:.*unknown 0/);
  assert.match(html, /Dedup action queue<\/strong>: none/);
  assert.match(html, /Google Sheets guard active/);
  assert.match(html, /provider\/static 3/);
  assert.doesNotMatch(html, /current-run merges 0/);
});

test("admin render: dedup review queue renders structured evidence and caps at 10 rows", () => {
  const row = index => ({
    title: `Role ${index}`,
    company: "Studio",
    sourceBundleCount: 2,
    recommendedReviewAction: "needs_review",
    suspectedCause: "category_or_department_bucket",
    identityShape: "many_unique_urls_same_title",
    causeEvidence: ["bucket:engineering"],
    sampleSources: ["a", "b"]
  });
  const html = renderDedupLists({
    reviewQueue: Array.from({ length: 12 }, (_, index) => row(index))
  });

  assert.match(html, /admin-dedup-review-evidence/);
  assert.match(html, /<strong>Suspected cause<\/strong> category or department bucket/);
  assert.match(html, /<strong>Cause evidence<\/strong> bucket:engineering/);
  assert.doesNotMatch(html, /Role 10</);
  assert.match(html, /Role 9</);
});
