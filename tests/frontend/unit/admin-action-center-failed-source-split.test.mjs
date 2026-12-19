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

test("detail-ok browser fallback attempt is not called failed", async () => {
  const { refs, controller } = createFixture({
    getBridge: async path => {
      if (path === "/ops/fetch-kpis?view=summary") {
        return {
          alerts: [],
          kpis: {
            lastSuccessfulFetchAge: "1h",
            failedSourceRatioLatest: 0,
            sourceOutcomeSummary: {
              hardFailedSources: 0,
              browserFallbackRecommendedSources: 1,
              browserFallbackAttemptedSources: 1,
              browserFallbackFailedSources: 0,
              browserFallbackEnvironmentBlockedSources: 1
            }
          }
        };
      }
      if (path === "/sync/status?view=summary") return cleanSyncPayload();
      return null;
    }
  });

  await controller.pollActionCenter({ includeStorage: false });

  const html = refs.actionCenterItemsEl.innerHTML;
  assert.match(html, /1 source attempted fallback; 1 blocked by the browser environment/);
  assert.doesNotMatch(html, /of them failed/);
});

test("dead-listing-only hard errors do not offer Retry failed", async () => {
  const { refs, controller } = createFixture({
    getBridge: async path => {
      if (path === "/ops/fetch-kpis?view=summary") {
        return {
          alerts: [],
          kpis: {
            lastSuccessfulFetchAge: "1h",
            failedSourceRatioLatest: 0.2,
            sourceOutcomeSummary: {
              hardFailedSources: 496,
              retryableHardFailedSources: 0,
              zeroJobsKeptSources: 0,
              skippedOrExcludedSources: 0
            }
          }
        };
      }
      if (path === "/sync/status?view=summary") return cleanSyncPayload();
      return null;
    }
  });

  await controller.pollActionCenter({ includeStorage: false });

  const html = refs.actionCenterItemsEl.innerHTML;
  assert.match(html, /496 sources had hard errors in the last fetch/);
  assert.doesNotMatch(html, /Retry failed/);
});
