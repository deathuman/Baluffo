import test from "node:test";
import assert from "node:assert/strict";

import { renderAdminOpsHistory } from "../../../frontend/admin/render.js";
import { clickRow, makeHistoryEl, rowsFor } from "./helpers/ops-history-test-helpers.mjs";

const BAD_SUMMARY = {
  stage: "data_quality",
  status: "bad",
  statusReason: "severe data issues are at or above 5% of published rows",
  totalRows: 9,
  emptyFeed: false,
  counts: {
    nonJobTitles: 1,
    junkLocations: 2,
    hostnameCompanies: 1,
    blankCountry: 1,
    emptyLocationSummary: 1,
    unknownCountry: 1,
    duplicates: 1
  },
  percentages: {
    nonJobTitles: 11.11,
    junkLocations: 22.22,
    hostnameCompanies: 11.11,
    blankCountry: 11.11,
    emptyLocationSummary: 11.11,
    unknownCountry: 11.11,
    duplicates: 11.11
  },
  examples: {
    nonJobTitles: [{ title: "Privacy Policy", company: "Studio 1", value: "Privacy Policy" }],
    junkLocations: [{ title: "Level Designer", company: "Studio 2", value: "privacy policy" }],
    hostnameCompanies: [],
    blankCountry: [],
    emptyLocationSummary: [],
    unknownCountry: [],
    duplicates: []
  },
  errorCode: "",
  error: "",
  durationMs: 120
};

const BAD_ROW = {
  type: "data_quality",
  runId: "data_quality_pipeline_1",
  status: "failed",
  lifecycleStatus: "failed",
  startedAt: "2026-12-18T10:00:00.000Z",
  finishedAt: "2026-12-18T10:00:01.000Z",
  durationMs: 1000,
  summary: BAD_SUMMARY
};

test("admin ops history shows data quality status, counts, percentages, and worst examples", () => {
  const historyEl = makeHistoryEl();
  renderAdminOpsHistory(historyEl, {
    currentRows: [],
    visibleCompletedRows: [BAD_ROW],
    olderCompletedRows: []
  });

  assert.match(historyEl.innerHTML, /Data quality/);
  assert.match(historyEl.innerHTML, /bad \| 9 rows/);
  assert.match(historyEl.innerHTML, /non-job titles 1 \(11\.11%\)/);
  assert.match(historyEl.innerHTML, /junk locations 2 \(22\.22%\)/);
  assert.match(historyEl.innerHTML, /duplicates 1 \(11\.11%\)/);
  assert.doesNotMatch(historyEl.innerHTML, /final output 0/);

  const [rowEl] = rowsFor(historyEl);
  clickRow(rowEl);
  assert.match(rowEl.__runDetailHtml, /Data quality/);
  assert.match(rowEl.__runDetailHtml, /bad \| 9 rows/);
  assert.match(rowEl.__runDetailHtml, /Privacy Policy/);
  assert.match(rowEl.__runDetailHtml, /Studio 1/);
  assert.match(rowEl.__runDetailHtml, /severe data issues are at or above 5%/);
});

test("admin ops history keeps data quality clean and empty feed labels plain", () => {
  const historyEl = makeHistoryEl();
  renderAdminOpsHistory(historyEl, {
    currentRows: [],
    visibleCompletedRows: [
      {
        ...BAD_ROW,
        runId: "data_quality_clean",
        status: "succeeded",
        lifecycleStatus: "succeeded",
        finishedAt: "2026-12-18T10:00:02.000Z",
        summary: {
          stage: "data_quality",
          status: "clean",
          statusReason: "all checked data quality rules passed",
          totalRows: 1,
          emptyFeed: false,
          counts: { nonJobTitles: 0, duplicates: 0 },
          percentages: {}
        }
      },
      {
        ...BAD_ROW,
        runId: "data_quality_empty",
        status: "succeeded",
        lifecycleStatus: "succeeded",
        finishedAt: "2026-12-18T10:00:03.000Z",
        summary: {
          stage: "data_quality",
          status: "warnings",
          statusReason: "published jobs feed is empty (0 rows)",
          totalRows: 0,
          emptyFeed: true,
          counts: {},
          percentages: {}
        }
      }
    ],
    olderCompletedRows: []
  });

  assert.match(historyEl.innerHTML, /clean \| 1 row \| no issues/);
  assert.match(historyEl.innerHTML, /warnings \| empty feed/);
});
