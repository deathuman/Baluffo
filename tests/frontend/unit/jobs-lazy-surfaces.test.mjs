import assert from "node:assert/strict";
import test from "node:test";
import { composeJobsRuntime } from "../../../frontend/jobs/app/runtime/composition.js";
import { createLazyJobsPipelineController } from "../../../frontend/jobs/app/runtime/lazy-pipeline.js";
import { createJobsDesktopUpdateSurface } from "../../../frontend/jobs/app/desktop-update-surface.js";
import { normalizeJobs } from "../../../frontend/jobs/domain.js";

function deferred() {
  let resolve;
  const promise = new Promise(done => {
    resolve = done;
  });
  return { promise, resolve };
}

function sleep(ms = 0) {
  return new Promise(resolve => setTimeout(resolve, ms));
}

const noop = () => {};
const asyncNoop = async () => {};

function createSelectElement() {
  const element = {
    options: [],
    value: "",
    appendChild(option) {
      this.options.push(option);
    }
  };
  let html = "";
  Object.defineProperty(element, "innerHTML", {
    get: () => html,
    set(value) {
      html = String(value || "");
      element.options = [];
    }
  });
  return element;
}

function withFakeDocument(callback) {
  const previousDocument = globalThis.document;
  globalThis.document = {
    createElement: () => ({ value: "", textContent: "" })
  };
  try {
    return callback();
  } finally {
    if (previousDocument === undefined) {
      delete globalThis.document;
    } else {
      globalThis.document = previousDocument;
    }
  }
}

// The runtime composition is the seam that decides when the deferred surfaces
// start, so it is exercised with the same dependency shape `runtime.js` builds.
function composeStubRuntime(overrides = {}) {
  return composeJobsRuntime({
    defaultFilters: {
      workType: "",
      lifecycleStatus: "active",
      countries: [],
      city: "",
      sector: "",
      profession: "",
      newOnly: false,
      excludeInternship: false,
      search: "",
      sort: "relevance"
    },
    lastHandledAutoRefreshSignalId: "",
    quickFilters: [],
    professionLabels: {},
    createJobsDispatcher: () => noop,
    jobsActions: {},
    adminBridgeBase: "http://127.0.0.1:1",
    bridgeTimeoutMs: 100,
    isDesktopRuntimeModeFromStartup: () => true,
    postStartupMetricToBridge: noop,
    callJobsBridgeFromModule: async () => ({}),
    isContainerRuntimeMode: () => false,
    jobsAuthService: {},
    jobsSavedJobsService: {},
    jobsPageService: { isAvailable: () => false, generateJobKey: () => "job-key" },
    isJobsApiReady: () => false,
    canManageAvailability: () => false,
    getJobLocationCities: () => [],
    getJobLocationCountries: () => [],
    isValidCountry: () => true,
    isSemanticallyValidLocationValue: () => true,
    isCityFilterEligible: () => true,
    readQuickFilterPreferences: () => ({}),
    writeQuickFilterPreferences: noop,
    quickFilterPrefsKey: "prefs",
    loadSeenJobKeys: async () => [],
    markSeenJob: asyncNoop,
    buildSeenRowKey: () => "row-key",
    jobsSeenStore: "seen",
    toJobSnapshot: value => value,
    pipelineStatusPollMs: 1000,
    pipelineStatusIdlePollMs: 5000,
    createFilterOptionsAccumulator: () => ({}),
    addJobToFilterOptions: noop,
    finalizeFilterOptions: () => [],
    compareJobsForSort: () => 0,
    getAvailableRegionOptions: () => [],
    fullCountryName: value => value,
    jobsAutoRefreshSignalKey: "signal",
    openJobLinkInDefaultBrowser: noop,
    windowObject: {
      location: { href: "http://127.0.0.1/jobs.html?desktop=1" },
      setTimeout: () => 0
    },
    documentObject: { body: null },
    setJobsStartupState: noop,
    applyFiltersAndRender: noop,
    rememberCurrentJobsUrl: noop,
    openAdminPageFromJobs: noop,
    triggerJobsPipelineRun: noop,
    handleAutoRefreshSignalValue: noop,
    goToPage: noop,
    displayJobs: noop,
    jobsParsing: {},
    startupPreviewJsonUrls: [],
    jobsFetchReportUrls: [],
    availabilityHistoryUrls: [],
    parseUnifiedJobsPayload: () => ({}),
    openJobsCacheDbFromModule: asyncNoop,
    readJobsCache: async () => null,
    writeJobsCache: asyncNoop,
    refreshJobsFeed: asyncNoop,
    loadStartupPreviewJobsFeed: asyncNoop,
    fetchUnifiedJobsFromSources: async () => ({}),
    fetchJsonFromCandidatesFromSources: async () => ({}),
    renderDataSourcesFromSources: noop,
    mapProfession: value => value,
    normalizeSector: value => value,
    classifyCompanyType: value => value,
    detectWorkType: value => value,
    setProgressVisibility: noop,
    setStatusText: noop,
    getJobsLastUpdatedText: () => "",
    normalizeJobs: value => value,
    jobsCacheDb: "db",
    jobsCacheDbVersion: 1,
    jobsCacheStore: "store",
    jobsCacheKey: "key",
    jobsFirstLoadRequestTimeoutMs: 1,
    buildJobsPageUrl: () => "",
    resolveStartupProbeEnabled: () => false,
    rememberJobsUrl: noop,
    jobsLastUrlKey: "last-url",
    applyJobsAdminBridgeStateFromModule: noop,
    getJobKeyForJob: () => "job-key",
    normalizeLifecycleStatus: value => value,
    ...overrides
  });
}

test("the composed filters controller uses the real filter option builder", () => withFakeDocument(() => {
  const runtime = composeStubRuntime({
    getJobLocationCities: job => [job.city].filter(Boolean),
    getJobLocationCountries: job => [job.country].filter(Boolean)
  });
  runtime.dom.workTypeFilter = createSelectElement();
  runtime.dom.countryFilter = createSelectElement();
  runtime.dom.professionFilter = createSelectElement();
  runtime.dom.cityFilter = createSelectElement();
  runtime.dom.sectorFilter = createSelectElement();

  runtime.filtersController.updateFilterOptions([
    { title: "Gameplay Engineer", profession: "engineer", sector: "Games", city: "Amsterdam", country: "NL" },
    { title: "3D Artist", profession: "artist", sector: "Art", city: "Berlin", country: "DE" }
  ]);

  assert.deepEqual(runtime.dom.countryFilter.options.map(option => option.value), ["region:europe", "DE", "NL"]);
  assert.deepEqual(runtime.dom.sectorFilter.options.map(option => option.value), ["Art", "Games"]);
  assert.deepEqual(runtime.dom.professionFilter.options.map(option => option.value), ["artist", "engineer"]);
  assert.deepEqual(runtime.dom.cityFilter.options.map(option => option.value), [""]);

  runtime.filtersController.materializeCityOptions();
  assert.deepEqual(runtime.dom.cityFilter.options.map(option => option.value), ["", "Amsterdam", "Berlin"]);
}));

test("the composed feed rejects unsafe job links from availability history", async () => {
  const runtime = composeStubRuntime({
    normalizeJobs,
    fetchJsonFromCandidatesFromSources: async () => ([
      {
        id: "unsafe",
        title: "Unsafe link job",
        company: "Studio",
        country: "NL",
        jobLink: "javascript:alert(1)",
        availabilityId: "unsafe-availability"
      },
      {
        id: "safe",
        title: "Safe link job",
        company: "Studio",
        country: "NL",
        jobLink: "https://example.com/jobs/1",
        availabilityId: "safe-availability"
      }
    ])
  });

  const rows = await runtime.feedController.loadAvailabilityHistory();
  assert.equal(rows.find(row => row.id === "unsafe").jobLink, "");
  assert.equal(rows.find(row => row.id === "safe").jobLink, "https://example.com/jobs/1");
});

test("the deferred update surface starts only once rows exist", () => {
  const starts = [];
  const runtime = composeStubRuntime({ startDesktopUpdateSurface: () => starts.push("start") });

  runtime.markStartupRendered("startup_preview", 3);
  assert.deepEqual(starts, ["start"]);

  // An empty render (first-run bootstrap) has no rows, so the panel's chunk must
  // not be pulled in ahead of the first-run modal it would compete with.
  starts.length = 0;
  runtime.markStartupRendered("first_run_bootstrap", 0);
  assert.deepEqual(starts, []);
});

test("the deferred half of boot starts only once rows exist", () => {
  const starts = [];
  const runtime = composeStubRuntime({ startBootFollowUp: () => starts.push("boot") });

  runtime.markStartupRendered("startup_preview", 3);
  assert.deepEqual(starts, ["boot"]);

  // An empty render has no rows to protect, but it is also not the first
  // content: the fallback armed by boot owns that case.
  starts.length = 0;
  runtime.markStartupRendered("first_run_bootstrap", 0);
  assert.deepEqual(starts, []);
});

test("the pipeline facade keeps its promise contract while the chunk is pending", async () => {
  const calls = [];
  const gate = deferred();
  const facade = createLazyJobsPipelineController({
    createController: () => gate.promise.then(() => ({
      ensureJobsPipelineStatusWatch: () => calls.push("watch"),
      triggerJobsPipelineRun: async () => calls.push("run")
    }))
  });

  const watching = facade.ensureJobsPipelineStatusWatch();
  assert.equal(typeof watching.then, "function");
  assert.deepEqual(calls, []);
  assert.equal(facade.isLoaded(), false);

  gate.resolve();
  await watching;
  assert.deepEqual(calls, ["watch"]);
  assert.equal(facade.isLoaded(), true);
});

test("a click that lands before the chunk runs the pipeline instead of being dropped", async () => {
  const calls = [];
  const gate = deferred();
  const facade = createLazyJobsPipelineController({
    createController: () => gate.promise.then(() => ({
      ensureJobsPipelineStatusWatch: () => calls.push("watch"),
      triggerJobsPipelineRun: async () => calls.push("run")
    }))
  });

  const first = facade.triggerJobsPipelineRun();
  gate.resolve();
  await first;
  assert.deepEqual(calls, ["run"]);
});

test("status watch and run trigger share one chunk load", async () => {
  let created = 0;
  const facade = createLazyJobsPipelineController({
    createController: async () => {
      created += 1;
      return { ensureJobsPipelineStatusWatch: noop, triggerJobsPipelineRun: asyncNoop };
    }
  });

  await Promise.all([
    facade.ensureJobsPipelineStatusWatch(),
    facade.triggerJobsPipelineRun(),
    facade.triggerJobsPipelineRun()
  ]);
  assert.equal(created, 1);
});

test("construction alone does not fetch the chunk; the first call does", async () => {
  let created = 0;
  const facade = createLazyJobsPipelineController({
    createController: async () => {
      created += 1;
      return {};
    }
  });

  await sleep(10);
  assert.equal(created, 0);
  await facade.ensureJobsPipelineStatusWatch();
  assert.equal(created, 1);
});

test("a chunk that fails to load leaves an inert controller that does not retry", async () => {
  let attempts = 0;
  const facade = createLazyJobsPipelineController({
    createController: async () => {
      attempts += 1;
      throw new Error("chunk 404");
    }
  });

  const watch = facade.ensureJobsPipelineStatusWatch();
  const run = facade.triggerJobsPipelineRun();

  assert.equal(await watch, undefined);
  assert.equal(await run, undefined);
  assert.equal(facade.isLoaded(), true);
  assert.equal(attempts, 1);
});

test("the update surface factory builds a controller without touching the DOM", () => {
  const refs = {};
  const controller = createJobsDesktopUpdateSurface({
    refs,
    documentObject: { addEventListener: noop },
    emitDiagnostic: noop,
    baseUrl: "http://127.0.0.1:1",
    isDesktopRuntimeMode: () => false,
    openExternalUrl: noop
  });

  for (const method of ["mount", "startAutoCheck", "checkForUpdates", "handlePrimaryAction"]) {
    assert.equal(typeof controller[method], "function", `missing update controller method ${method}`);
  }
});
