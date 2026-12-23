// Action Center failed-source copy must match the split report outcome counts.
import test from "node:test";
import assert from "node:assert/strict";
import { evaluateFailedSources } from "../../../frontend/admin/app/action-center-source-outcomes.js";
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
  assert.ok(
    html.includes(
      "The last fetch had these source results:\n601 of 2,013 sources had hard errors (29.9%).\n430 sources kept zero jobs.\n521 sources were skipped or excluded."
    )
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
  assert.match(html, /496 sources had hard errors\./);
  assert.doesNotMatch(html, /Retry failed/);
});

test("failed-source copy lists one fact per line in the screenshot order", () => {
  const signal = evaluateFailedSources({
    kpis: {
      lastSuccessfulFetchAge: "1h",
      failedSourceRatioLatest: 130 / 1180,
      sourceOutcomeSummary: {
        totalSources: 1180,
        hardFailedSources: 130,
        retryableHardFailedSources: 130,
        zeroJobsKeptSources: 35,
        skippedOrExcludedSources: 641,
        zeroKeptNeedsReviewNonFailedSources: 181,
        browserFallbackRecommendedSources: 5,
        browserFallbackAttemptedSources: 77,
        browserFallbackFailedSources: 1
      },
      browserFallbackDemand: {
        attempts: 77,
        refused: 0,
        pages: 77,
        servedEmptyEnvironment: 0,
        servedEmptyPage: 4
      }
    }
  });

  assert.ok(signal);
  assert.deepEqual(signal.actions, ["review", "retry_failed", "dismiss"]);
  assert.equal(signal.summary.includes(";"), false);
  assert.equal(
    signal.summary,
    [
      "The last fetch had these source results:",
      "130 of 1,180 sources had hard errors (11.0%).",
      "35 sources kept zero jobs.",
      "641 sources were skipped or excluded."
    ].join("\n")
  );
  assert.deepEqual(signal.details, [
    "181 other zero-kept sources need review.",
    "5 sources need browser fallback.",
    "77 sources attempted fallback.",
    "1 of them failed.",
    "77 browser fallback calls.",
    "77 page attempts.",
    "0 refused in cooldown.",
    "0 returned an empty environment.",
    "4 returned an empty page."
  ]);
  assert.equal(signal.failedSourceCount, 130);
});

function hardFailureHealth(hardSources, totalSources, { age = "1h" } = {}) {
  return {
    kpis: {
      lastSuccessfulFetchAge: age,
      failedSourceRatioLatest: hardSources / totalSources,
      sourceOutcomeSummary: {
        totalSources,
        hardFailedSources: hardSources,
        retryableHardFailedSources: hardSources
      }
    }
  };
}

test("failed-source warning stays off at 2.9 percent and warns at exactly 3 percent", () => {
  assert.equal(evaluateFailedSources(hardFailureHealth(29, 1000)), null);
  assert.ok(evaluateFailedSources(hardFailureHealth(30, 1000)));
  assert.equal(evaluateFailedSources(hardFailureHealth(35, 1180)), null);
  assert.ok(evaluateFailedSources(hardFailureHealth(36, 1180)));
});

test("failed-source warning ignores one error in a large run but warns in a small run", () => {
  assert.equal(evaluateFailedSources(hardFailureHealth(1, 1180)), null);
  assert.equal(evaluateFailedSources(hardFailureHealth(1, 34)), null);
  assert.ok(evaluateFailedSources(hardFailureHealth(1, 33)));
  const small = evaluateFailedSources(hardFailureHealth(1, 10));
  assert.ok(small);
  assert.match(small.summary, /1 of 10 sources had a hard error \(10\.0%\)\./);
  assert.deepEqual(small.actions, ["review", "retry_failed", "dismiss"]);
});

test("failed-source warning keeps the live 130 of 1,180 decision and recent-fetch rule", () => {
  const live = evaluateFailedSources(hardFailureHealth(130, 1180));
  assert.ok(live);
  assert.match(live.summary, /130 of 1,180 sources had hard errors \(11\.0%\)\./);
  assert.equal(evaluateFailedSources(hardFailureHealth(130, 1180, { age: "13h" })), null);
  assert.ok(evaluateFailedSources(hardFailureHealth(130, 1180, { age: "12h" })));
});

test("failed-source threshold applies to ratio-only payloads without outcomes", () => {
  assert.equal(
    evaluateFailedSources({
      kpis: { lastSuccessfulFetchAge: "1h", failedSourceRatioLatest: 0.029 }
    }),
    null
  );
  const atThreshold = evaluateFailedSources({
    kpis: { lastSuccessfulFetchAge: "1h", failedSourceRatioLatest: 0.03 }
  });
  assert.ok(atThreshold);
  assert.equal(
    atThreshold.summary,
    "The last fetch had these source results:\n3% or more of sources had fetch errors."
  );
});

function outcomeHealth(hardSources, totalSources, extra = {}) {
  return {
    kpis: {
      lastSuccessfulFetchAge: "1h",
      failedSourceRatioLatest: hardSources / totalSources,
      sourceOutcomeSummary: {
        totalSources,
        hardFailedSources: hardSources,
        retryableHardFailedSources: hardSources,
        ...extra
      }
    }
  };
}

test("source outcomes card opens only from the hard-error threshold with and without non-hard rows", () => {
  const nonHard = {
    zeroJobsKeptSources: 400,
    skippedOrExcludedSources: 500,
    zeroKeptNeedsReviewNonFailedSources: 350,
    browserFallbackRecommendedSources: 10,
    browserFallbackAttemptedSources: 12,
    browserFallbackFailedSources: 2
  };
  for (const [hard, total] of [[29, 1000], [35, 1180]]) {
    assert.equal(evaluateFailedSources(outcomeHealth(hard, total)), null);
    assert.equal(evaluateFailedSources(outcomeHealth(hard, total, nonHard)), null);
  }

  const atThreshold = evaluateFailedSources(outcomeHealth(30, 1000));
  assert.ok(atThreshold);
  assert.equal(
    atThreshold.summary,
    "The last fetch had these source results:\n30 of 1,000 sources had hard errors (3.0%)."
  );
  assert.deepEqual(atThreshold.actions, ["review", "retry_failed", "dismiss"]);

  const withDetails = evaluateFailedSources(
    outcomeHealth(30, 1000, {
      zeroJobsKeptSources: 40,
      skippedOrExcludedSources: 600,
      zeroKeptNeedsReviewNonFailedSources: 35,
      browserFallbackRecommendedSources: 5,
      browserFallbackAttemptedSources: 64,
      browserFallbackFailedSources: 0
    })
  );
  assert.ok(withDetails);
  assert.equal(
    withDetails.summary,
    [
      "The last fetch had these source results:",
      "30 of 1,000 sources had hard errors (3.0%).",
      "40 sources kept zero jobs.",
      "600 sources were skipped or excluded."
    ].join("\n")
  );
  assert.deepEqual(withDetails.details, [
    "35 other zero-kept sources need review.",
    "5 sources need browser fallback.",
    "64 sources attempted fallback."
  ]);

  assert.ok(evaluateFailedSources(outcomeHealth(31, 1000, nonHard)));
  assert.ok(evaluateFailedSources(outcomeHealth(36, 1180)));
  assert.ok(evaluateFailedSources(outcomeHealth(36, 1180, nonHard)));
  assert.ok(evaluateFailedSources(outcomeHealth(93, 1168)));
});

test("non-hard source outcomes alone never open the card", () => {
  assert.equal(evaluateFailedSources(outcomeHealth(1, 1180, { zeroJobsKeptSources: 35 })), null);
  assert.equal(
    evaluateFailedSources({
      kpis: {
        lastSuccessfulFetchAge: "1h",
        failedSourceRatioLatest: 0,
        sourceOutcomeSummary: {
          totalSources: 1180,
          hardFailedSources: 0,
          zeroJobsKeptSources: 1000,
          skippedOrExcludedSources: 400,
          zeroKeptNeedsReviewNonFailedSources: 900,
          browserFallbackRecommendedSources: 50,
          browserFallbackAttemptedSources: 60,
          browserFallbackFailedSources: 5
        },
        browserFallbackDemand: {
          attempts: 60,
          refused: 0,
          pages: 60,
          servedEmptyEnvironment: 0,
          servedEmptyPage: 3
        }
      }
    }),
    null
  );
});

test("active fetch payload without source outcomes renders no card or ratio fallback line", () => {
  for (const flag of ["activePipelineOrFetchRunning", "fetchKpisStaleDuringActiveRun"]) {
    assert.equal(
      evaluateFailedSources({
        [flag]: true,
        kpis: { lastSuccessfulFetchAge: "1h", failedSourceRatioLatest: 0.09 }
      }),
      null
    );
    assert.equal(
      evaluateFailedSources({
        [flag]: true,
        kpis: {
          lastSuccessfulFetchAge: "1h",
          failedSourceRatioLatest: 0.09,
          sourceOutcomeSummary: {}
        }
      }),
      null
    );
  }

  const activeWithOutcome = evaluateFailedSources({
    activePipelineOrFetchRunning: true,
    fetchKpisStaleDuringActiveRun: true,
    kpis: {
      lastSuccessfulFetchAge: "20m",
      failedSourceRatioLatest: 93 / 1168,
      sourceOutcomeSummary: {
        totalSources: 1168,
        hardFailedSources: 93,
        retryableHardFailedSources: 93,
        zeroJobsKeptSources: 28,
        skippedOrExcludedSources: 654,
        zeroKeptNeedsReviewNonFailedSources: 330
      }
    }
  });
  assert.ok(activeWithOutcome);
  assert.match(activeWithOutcome.summary, /93 of 1,168 sources had hard errors \(8\.0%\)\./);
  assert.match(activeWithOutcome.summary, /28 sources kept zero jobs\./);
  assert.doesNotMatch(activeWithOutcome.summary, /3% or more of sources had fetch errors/);
});

test("failed-source dismissal uses the shared key and four hour TTL", async () => {
  const store = new Map();
  const fakeStorage = {
    getItem: key => (store.has(key) ? store.get(key) : null),
    setItem: (key, value) => store.set(key, String(value)),
    removeItem: key => store.delete(key),
    key: index => [...store.keys()][index] ?? null,
    get length() {
      return store.size;
    }
  };
  const previousStorage = globalThis.localStorage;
  globalThis.localStorage = fakeStorage;
  try {
    const { refs, controller } = createFixture({
      getBridge: async path => {
        if (path === "/ops/fetch-kpis?view=summary") return hardFailureHealth(130, 1180);
        if (path === "/sync/status?view=summary") return cleanSyncPayload();
        return null;
      }
    });
    fakeStorage.setItem(
      "baluffo_action_dismissed_failed_sources",
      new Date(Date.now() - 3 * 60 * 60 * 1000).toISOString()
    );
    await controller.pollActionCenter({ includeStorage: false });
    assert.doesNotMatch(refs.actionCenterItemsEl.innerHTML, /data-signal="failed_sources"/);

    fakeStorage.setItem(
      "baluffo_action_dismissed_failed_sources",
      new Date(Date.now() - 4 * 60 * 60 * 1000 - 1000).toISOString()
    );
    await controller.pollActionCenter({ includeStorage: false });
    assert.match(refs.actionCenterItemsEl.innerHTML, /data-signal="failed_sources"/);
    assert.equal(store.has("baluffo_action_dismissed_failed_sources"), false);
  } finally {
    if (typeof previousStorage === "undefined") delete globalThis.localStorage;
    else globalThis.localStorage = previousStorage;
  }
});
