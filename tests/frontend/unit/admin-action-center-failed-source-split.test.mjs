// Action Center failed-source copy must match the split report outcome counts.
import test from "node:test";
import assert from "node:assert/strict";
import { cleanSyncPayload, createActionCenterFixture as createFixture } from "./helpers/action-center-fixture.mjs";

test("failed-source copy splits hard errors, zero-kept and skipped counts", async () => {
  const reportOutcome = {
    totalSources: 2013,
    failedSources: 601,
    hardFailedSources: 601,
    zeroJobsKeptSources: 430,
    skippedOrExcludedSources: 521
  };
  const { refs, controller } = createFixture({
    getBridge: async path => {
      if (path === "/ops/fetch-kpis?view=summary") {
        return {
          alerts: [],
          kpis: {
            lastSuccessfulFetchAge: "1h",
            failedSourceRatioLatest: 601 / 2013,
            sourceOutcomeSummary: reportOutcome
          }
        };
      }
      if (path === "/sync/status?view=summary") return cleanSyncPayload();
      return null;
    }
  });

  await controller.pollActionCenter({ includeStorage: false });

  const html = refs.actionCenterItemsEl.innerHTML;
  assert.match(
    html,
    /601 sources had hard errors in the last fetch; 430 sources kept zero jobs; 521 sources were skipped or excluded/
  );
  assert.doesNotMatch(html, /1,467 sources failed/);
});
