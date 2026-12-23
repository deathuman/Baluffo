// Action Center signal integrity: the health route must actually carry the fields the
// evaluators read, a missing fetch age must not leak through as Infinity, and the two
// fetch-derived signals must stay mutually exclusive so the display cap is unreachable.
import test from "node:test";
import assert from "node:assert/strict";
import { cleanStoragePayload, cleanSyncPayload, createActionCenterFixture as createFixture } from "./helpers/action-center-fixture.mjs";

test("action center polls a route that actually carries alerts and kpis", async () => {
  // Regression guard. The controller used to poll `/ops/health?view=ready`, whose
  // payload is built by `compute_ops_health_ready()` and carries *neither* `alerts`
  // nor `kpis`. Both `evaluateStaleFetch` and `evaluateFailedSources` read those
  // keys, so two of the four signals could never fire — and every unit test still
  // passed, because they injected synthetic payloads keyed on whatever path the
  // controller happened to request. The test that would have caught it is this one:
  // assert the *route* carries the fields, not that the renderer can draw them.
  const { calls, controller } = createFixture();
  await controller.pollActionCenter({ includeStorage: false });

  const healthRoute = calls[0];
  assert.ok(
    healthRoute.startsWith("/ops/") && healthRoute.includes("view=summary"),
    `expected a cached ops summary route, got ${healthRoute}`,
  );
  assert.doesNotMatch(
    healthRoute,
    /\/ops\/health\?view=ready/,
    "the ready payload has no alerts/kpis, so the stale-fetch and failed-source signals die",
  );

  // Drive the controller from a payload shaped like the real route's, and assert
  // the signal that the ready payload could never produce actually renders.
  const { refs: liveRefs, controller: liveController } = createFixture({
    getBridge: async path => {
      if (path === healthRoute) {
        return {
          alerts: [{ id: "stale_fetch", severity: "warning" }],
          kpis: { lastSuccessfulFetchAge: "4d", failedSourceRatioLatest: 0 },
          alertsEvaluated: true
        };
      }
      if (path === "/sync/status?view=summary") return cleanSyncPayload();
      return null;
    }
  });
  await liveController.pollActionCenter({ includeStorage: false });
  assert.match(
    liveRefs.actionCenterItemsEl.innerHTML,
    /Last successful fetch was 4d ago/,
    "the stale-fetch signal must render from a real-route-shaped payload",
  );
});

test("action center never renders a non-finite fetch age as Infinityd", async () => {
  // `parseAge` returns Infinity for a missing or unparseable age, and `formatAge`
  // used to interpolate it directly, producing the literal string
  // "Last successful fetch was Infinityd ago" — which is reachable from any route
  // whose `kpis` omit `lastSuccessfulFetchAge`.
  const { refs, controller } = createFixture({
    getBridge: async path => {
      if (path === "/ops/fetch-kpis?view=summary") {
        return { alerts: [{ id: "stale_fetch" }], kpis: {} };
      }
      if (path === "/sync/status?view=summary") return cleanSyncPayload();
      return null;
    }
  });
  await controller.pollActionCenter({ includeStorage: false });
  const html = refs.actionCenterItemsEl.innerHTML;
  assert.doesNotMatch(html, /Infinity/, "a missing fetch age must not reach the UI as Infinity");
  assert.doesNotMatch(html, /NaN/);
  assert.match(html, /Last successful fetch was at an unknown time/);
});

test("failed-source copy separates zero-yield and browser-fallback counts", async () => {
  const { refs, controller } = createFixture({
    getBridge: async path => {
      if (path === "/ops/fetch-kpis?view=summary") {
        return {
          alerts: [],
          kpis: {
            lastSuccessfulFetchAge: "1h",
            failedSourceRatioLatest: 0.189,
            sourceOutcomeSummary: {
              failedSources: 391,
              zeroKeptSources: 2055,
              zeroKeptNeedsReviewSources: 1598,
              zeroKeptNeedsReviewNonFailedSources: 1207,
              browserFallbackRecommendedSources: 206,
              browserFallbackAttemptedSources: 48,
              browserFallbackFailedSources: 35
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
  assert.match(html, /391 sources had hard errors\./);
  assert.match(html, /1,207 other zero-kept sources need review\./);
  assert.ok(html.includes("The last fetch had these source results:\n391 sources had hard errors."));
  assert.ok(html.includes("1,207 other zero-kept sources need review."));
  assert.ok(html.includes("206 sources need browser fallback."));
  assert.ok(html.includes("48 sources attempted fallback."));
  assert.ok(html.includes("35 of them failed."));
  assert.doesNotMatch(html, /2,055 kept zero jobs/);
  assert.equal((html.match(/class="action-center-signal /g) || []).length, 1);
});

test("zero-kept review alone does not open the source outcomes card", async () => {
  const { refs, controller } = createFixture({
    getBridge: async path => {
      if (path === "/ops/fetch-kpis?view=summary") {
        return {
          alerts: [],
          kpis: {
            lastSuccessfulFetchAge: "1h",
            failedSourceRatioLatest: 0,
            sourceOutcomeSummary: {
              failedSources: 0,
              zeroKeptNeedsReviewNonFailedSources: 1207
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
  assert.doesNotMatch(html, /data-signal="failed_sources"/);
  assert.doesNotMatch(html, /zero-kept/);
  assert.doesNotMatch(html, /Retry failed/);
  assert.match(html, /No immediate action from core signals\. Storage check pending\./);
});

test("browser fallback probe failure is visible in the action center", async () => {
  const lastFailureAt = new Date(Date.now() - (3 * 60 * 60 * 1000) - (5 * 60 * 1000)).toISOString();
  const expectedLastFailureAt = `${lastFailureAt.slice(0, 19).replace("T", " ")} UTC`;
  const { refs, controller } = createFixture({
    getBridge: async path => {
      if (path === "/ops/fetch-kpis?view=summary") {
        return {
          alerts: [],
          kpis: {
            lastSuccessfulFetchAge: "1h",
            failedSourceRatioLatest: 0,
            sourceOutcomeSummary: {
              browserFallbackRecommendedSources: 206
            },
            browserFallbackDemand: {
              attempts: 264,
              refused: 250,
              pages: 14,
              servedWithHtml: 0,
              servedEmpty: 14,
              servedEmptyEnvironment: 14,
              servedEmptyPage: 0
            },
            browserFallbackHealth: {
              ok: false,
              stage: "launch",
              errorType: "executable_does_not_exist",
              error: "browserType.launch: Executable doesn't exist\n  at /snap/chromium",
              durationMs: 120,
              lastFailureAt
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
  assert.match(html, /data-signal="browser_fallback_health"/);
  assert.match(html, /Browser fallback health needs attention/);
  assert.match(html, /Probe failed at launch \(executable_does_not_exist\): browserType\.launch/);
  assert.match(html, /206 sources need browser fallback/);
  assert.ok(
    html.includes(
      "264 browser fallback calls (14 page attempts): 250 refused in cooldown / 14 empty-environment / 0 empty-page"
    ),
    "the row must separate refused demand from a crashed browser"
  );
  assert.ok(
    html.includes(`last failure ${expectedLastFailureAt} (3h ago)`),
    "the signal must show when the last probe failed and how old that failure is"
  );
  assert.match(html, /Copy diagnostics/);
  assert.doesNotMatch(html, /\n {2}at \/snap\/chromium/, "multi-line probe errors must collapse to one row");
});

test("environment-blocked browser fallback reports a warning and a source count", async () => {
  const { refs, controller } = createFixture({
    getBridge: async path => {
      if (path === "/ops/fetch-kpis?view=summary") {
        return {
          alerts: [],
          kpis: {
            lastSuccessfulFetchAge: "1h",
            failedSourceRatioLatest: 0,
            browserFallbackHealth: {
              ok: false,
              stage: "launch",
              errorType: "RuntimeError",
              error: "Executable doesn't exist at /snap/chromium"
            },
            browserFallbackEnvironmentBlocked: true,
            browserFallbackEnvironmentBlockedSources: 12,
            sourceOutcomeSummary: {
              browserFallbackRecommendedSources: 206,
              browserFallbackAttemptedSources: 48,
              browserFallbackFailedSources: 35
            }
          }
        };
      }
      if (path === "/sync/status?view=summary") return cleanSyncPayload();
      if (path === "/ops/storage-health") return cleanStoragePayload();
      return null;
    }
  });

  await controller.pollActionCenter({ includeStorage: true });

  const html = refs.actionCenterItemsEl.innerHTML;
  assert.match(html, /data-signal="browser_fallback_health"/);
  assert.match(html, /Browser environment blocked at launch/);
  // The browser never ran for 12 of the 35 attempted sources, so the row names each
  // count and scopes the failure to the fallback sources: 12 because of the
  // environment and 23 on their own.
  assert.match(
    html,
    /206 sources need browser fallback; 48 sources attempted fallback; 35 of them failed \(12 blocked by the browser environment, 23 for other reasons\)/
  );
  assert.doesNotMatch(html, /All systems operational/);
  assert.doesNotMatch(html, /Healthy/);
  assert.match(refs.actionCenterStatusChipEl.innerHTML, /1 issue/);
  assert.match(refs.actionCenterStatusChipEl.innerHTML, /warning/);
});

test("active-fetch summary keeps the last completed source outcomes card until a completed payload clears it", async () => {
  const completed = {
    alerts: [],
    kpis: {
      lastSuccessfulFetchAge: "1h",
      failedSourceRatioLatest: 93 / 1168,
      sourceOutcomeSummary: {
        totalSources: 1168,
        hardFailedSources: 93,
        retryableHardFailedSources: 93,
        zeroJobsKeptSources: 28,
        skippedOrExcludedSources: 654,
        zeroKeptNeedsReviewNonFailedSources: 330,
        browserFallbackRecommendedSources: 5,
        browserFallbackAttemptedSources: 64,
        browserFallbackFailedSources: 0
      },
      browserFallbackDemand: {
        attempts: 64,
        refused: 0,
        pages: 64,
        servedEmptyEnvironment: 0,
        servedEmptyPage: 2
      }
    }
  };
  const active = {
    alerts: [],
    activePipelineOrFetchRunning: true,
    fetchKpisStaleDuringActiveRun: true,
    kpis: { lastSuccessfulFetchAge: "1h", failedSourceRatioLatest: 93 / 1168 }
  };
  const completedBelowThreshold = {
    alerts: [],
    kpis: {
      lastSuccessfulFetchAge: "10m",
      failedSourceRatioLatest: 1 / 1168,
      sourceOutcomeSummary: {
        totalSources: 1168,
        hardFailedSources: 1,
        retryableHardFailedSources: 1
      }
    }
  };
  const responses = [completed, active, completedBelowThreshold];
  const { refs, controller } = createFixture({
    fetchKpisSummaryFeed: {
      load: async fetchPayload => fetchPayload(),
      subscribe: () => () => {}
    },
    getBridge: async path => {
      if (path === "/ops/fetch-kpis?view=summary") return responses.shift();
      if (path === "/sync/status?view=summary") return cleanSyncPayload();
      return null;
    }
  });

  const shortSummary = [
    "The last fetch had these source results:",
    "93 of 1,168 sources had hard errors (8.0%).",
    "28 sources kept zero jobs.",
    "654 sources were skipped or excluded."
  ].join("\n");
  const detailLines = ["330 other zero-kept sources need review.", "5 sources need browser fallback.",
    "64 sources attempted fallback.", "64 browser fallback calls.", "64 page attempts.",
    "0 refused in cooldown.", "0 returned an empty environment.", "2 returned an empty page."];

  await controller.pollActionCenter({ includeStorage: false });
  assert.ok(refs.actionCenterItemsEl.innerHTML.includes(shortSummary));
  detailLines.forEach(line => assert.ok(refs.actionCenterItemsEl.innerHTML.includes(line), line));

  await controller.pollActionCenter({ includeStorage: false });
  assert.match(refs.actionCenterItemsEl.innerHTML, /data-signal="failed_sources"/);
  assert.ok(refs.actionCenterItemsEl.innerHTML.includes(shortSummary));
  assert.doesNotMatch(refs.actionCenterItemsEl.innerHTML, /3% or more of sources had fetch errors/);

  await controller.pollActionCenter({ includeStorage: false });
  assert.doesNotMatch(refs.actionCenterItemsEl.innerHTML, /data-signal="failed_sources"/);
  assert.doesNotMatch(refs.actionCenterItemsEl.innerHTML, /93 sources had hard errors/);
});

test("a passing browser fallback probe adds no action center signal", async () => {
  const { refs, controller } = createFixture({
    getBridge: async path => {
      if (path === "/ops/fetch-kpis?view=summary") {
        return {
          alerts: [],
          kpis: {
            lastSuccessfulFetchAge: "1h",
            failedSourceRatioLatest: 0,
            browserFallbackHealth: { ok: true, stage: "navigation", durationMs: 40 }
          }
        };
      }
      if (path === "/sync/status?view=summary") return cleanSyncPayload();
      return null;
    }
  });

  await controller.pollActionCenter({ includeStorage: false });

  assert.doesNotMatch(refs.actionCenterItemsEl.innerHTML, /browser_fallback_health/);
  assert.match(refs.actionCenterItemsEl.innerHTML, /No immediate action from core signals/);
});

test("action center renders every reachable signal and no unreachable overflow row", async () => {
  // Five is the ceiling: `stale_fetch` needs a fetch age above 12h and
  // `failed_sources` needs one at or below 12h, so they are mutually exclusive. The
  // reachable maximum is storage_health + storage_run + one fetch signal +
  // sync_status + browser_fallback_health, and all five must render. The "View all"
  // row that used to follow them could never appear and has been removed.
  const { refs, controller } = createFixture({
    getBridge: async path => {
      if (path === "/ops/fetch-kpis?view=summary") {
        return {
          alerts: [],
          kpis: {
            lastSuccessfulFetchAge: "1h",
            failedSourceRatioLatest: 0.5,
            browserFallbackHealth: { ok: false, stage: "launch", errorType: "executable_does_not_exist" }
          }
        };
      }
      if (path === "/sync/status?view=summary") {
        return {
          config: { enabled: true, ready: true, state: "remote_conflict" },
          runtime: { lastAction: "push", lastResult: "error", lastError: "is at a but expected b" }
        };
      }
      if (path === "/ops/storage-health") {
        return { ok: true, storage: { healthy: false, diagnostics: [{ ok: false }] } };
      }
      if (path === "/ops/storage-reclaim") {
        return { ok: true, storageReclaim: { status: "failed", mode: "reclaim", error: "copy verification failed" } };
      }
      return null;
    }
  });

  await controller.pollActionCenter({ includeStorage: true });

  const html = refs.actionCenterItemsEl.innerHTML;
  for (const id of ["storage_health", "storage_run", "sync_status", "failed_sources", "browser_fallback_health"]) {
    assert.match(html, new RegExp(`data-signal="${id}"`), `${id} must render`);
  }
  assert.equal((html.match(/class="action-center-signal /g) || []).length, 5);
  assert.doesNotMatch(html, /view-all/);
});

test("stale_fetch and failed_sources are mutually exclusive in the live signal set", async () => {
  // This is the invariant that keeps the display cap unreachable in practice. If a
  // future change lets both fire while storage, storage_run, sync, and browser health
  // also report issues, the signal count reaches six, the cap binds, and the removed
  // overflow row becomes necessary again — so this test is the tripwire.
  const at = async (age, alerts, ratio) => {
    const { refs, controller } = createFixture({
      getBridge: async path => {
        if (path === "/ops/fetch-kpis?view=summary") {
          return { alerts, kpis: { lastSuccessfulFetchAge: age, failedSourceRatioLatest: ratio } };
        }
        if (path === "/sync/status?view=summary") return { config: { enabled: false }, runtime: {} };
        if (path === "/ops/storage-health") return cleanStoragePayload();
        return null;
      }
    });
    await controller.pollActionCenter({ includeStorage: true });
    return [...new Set([...refs.actionCenterItemsEl.innerHTML.matchAll(/data-signal="([^"]+)"/g)].map(m => m[1]))];
  };

  const stale = await at("30h", [{ id: "stale_fetch" }], 0.5);
  assert.deepEqual(stale, ["stale_fetch"], "a stale fetch must not also report failed sources");

  const fresh = await at("1h", [], 0.5);
  assert.deepEqual(fresh, ["failed_sources"], "failed sources require a recent successful fetch");
});

test("a context-stage browser failure names context creation, not navigation", async () => {
  // B2: Chromium dying at new_page used to be reported as a navigation failure, so a
  // browser that never produced a page read as a page that failed to load.
  const { refs, controller } = createFixture({
    getBridge: async path => {
      if (path === "/ops/fetch-kpis?view=summary") {
        return {
          alerts: [],
          kpis: {
            lastSuccessfulFetchAge: "1h",
            failedSourceRatioLatest: 0,
            browserFallbackHealth: {
              ok: false,
              stage: "context",
              errorType: "TargetClosedError",
              error: "BrowserContext.new_page: Target page, context or browser has been closed"
            },
            browserFallbackEnvironmentBlocked: true,
            browserFallbackEnvironmentBlockedSources: 239,
            sourceOutcomeSummary: { browserFallbackRecommendedSources: 61 }
          }
        };
      }
      if (path === "/sync/status?view=summary") return cleanSyncPayload();
      if (path === "/ops/storage-health") return cleanStoragePayload();
      return null;
    }
  });

  await controller.pollActionCenter({ includeStorage: true });

  const html = refs.actionCenterItemsEl.innerHTML;
  assert.match(html, /Browser environment blocked at context creation/);
  assert.doesNotMatch(html, /blocked at navigation/);
  assert.match(
    html,
    /61 sources need browser fallback; 239 sources attempted fallback; 239 of them failed \(239 blocked by the browser environment, 0 for other reasons\)/
  );
});
