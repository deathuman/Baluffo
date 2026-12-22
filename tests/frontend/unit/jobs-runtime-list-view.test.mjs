import test from "node:test";
import assert from "node:assert/strict";

import { displayJobs } from "../../../frontend/jobs/app/runtime/list-view.js";
import { createElement } from "./helpers/jobs-runtime-helpers.mjs";

function renderJobsList(jobs, options = {}, reuse = {}) {
  const jobsList = reuse.jobsList || createElement();
  const pagination = reuse.pagination || createElement();
  const resultsSummary = reuse.resultsSummary || createElement();
  const metrics = [];

  displayJobs(
    jobs,
    {
      jobsList,
      pagination,
      resultsSummary,
      state: { currentPage: 1, itemsPerPage: 10 },
      allJobs: options.allJobs || jobs,
      currentUser: null,
      seenJobKeys: new Set(),
      savedJobKeys: new Set(),
      isJobsApiReady: () => true,
      getJobKeyForJob: job => String(job.id || ""),
      fullCountryName: value => String(value || ""),
      goToPage: () => {},
      emitDesktopStartupMetric: (event, payload = {}) => metrics.push({ event, payload }),
      renderJobRowHtml: job => `<article>${job.title}</article>`
    },
    options.displayOptions || {}
  );

  return { jobsList, pagination, resultsSummary, metrics };
}

test("jobs list view uses the jobs length when no totalCountOverride is provided", () => {
  const previousWindow = globalThis.window;
  globalThis.window = {
    requestAnimationFrame: callback => {
      if (typeof callback === "function") callback();
      return 1;
    }
  };

  try {
    const result = renderJobsList(
      [
        {
          id: "1",
          title: "Gameplay Engineer",
          company: "Studio",
          country: "NL"
        }
      ]
    );
    assert.match(result.jobsList.innerHTML, /Gameplay Engineer/);
    assert.equal(
      result.metrics.find(entry => entry.event === "jobs_display_start")?.payload?.totalCount,
      1
    );
    assert.match(result.resultsSummary.textContent, /Showing 1-1 of 1 jobs/);
  } finally {
    globalThis.window = previousWindow;
  }
});

test("jobs list view marks rendered rows so CSS does not reserve a fixed ten-row shell", () => {
  const previousWindow = globalThis.window;
  globalThis.window = {
    requestAnimationFrame: callback => {
      if (typeof callback === "function") callback();
      return 1;
    }
  };

  try {
    const result = renderJobsList([
      { id: "1", title: "Gameplay Engineer", company: "Studio", country: "NL" },
      { id: "2", title: "Technical Artist", company: "Studio", country: "NL" }
    ]);

    assert.equal(result.jobsList.dataset.renderState, "rows");
    assert.equal(result.jobsList.dataset.renderedRows, "2");
  } finally {
    globalThis.window = previousWindow;
  }
});

test("jobs list view keeps the generic empty message for filter misses", () => {
  const { jobsList, resultsSummary } = renderJobsList([], {
    allJobs: [{ id: "1" }]
  });

  assert.equal(jobsList.dataset.renderState, "empty");
  assert.equal(jobsList.dataset.renderedRows, undefined);
  assert.match(jobsList.innerHTML, /No jobs found matching your filters\./);
  assert.doesNotMatch(jobsList.innerHTML, /Preparing first-run jobs/);
  assert.equal(resultsSummary.textContent, "Showing 0 jobs (1 loaded)");
});

test("jobs list view paginates ten jobs per page and reports the page range", () => {
  const previousWindow = globalThis.window;
  globalThis.window = {
    requestAnimationFrame: callback => {
      if (typeof callback === "function") callback();
      return 1;
    }
  };

  try {
    const jobs = Array.from({ length: 25 }, (_, index) => ({
      id: String(index + 1),
      title: `Job ${index + 1}`,
      company: "Studio",
      country: "NL"
    }));
    const { jobsList, resultsSummary } = renderJobsList(jobs);
    assert.equal((jobsList.innerHTML.match(/<article>/g) || []).length, 10);
    assert.match(resultsSummary.textContent, /Showing 1-10 of 25 jobs/);
  } finally {
    globalThis.window = previousWindow;
  }
});

test("jobs list view explains the expected first-run empty state", () => {
  const { jobsList, resultsSummary } = renderJobsList([], {
    displayOptions: { emptyStateReason: "first_run_bootstrap" }
  });

  assert.match(jobsList.innerHTML, /Preparing first-run jobs\./);
  assert.match(jobsList.innerHTML, /starter Google Sheets feed/);
  assert.match(jobsList.innerHTML, /several minutes/);
  assert.doesNotMatch(jobsList.innerHTML, /No jobs found matching your filters/);
  assert.equal(resultsSummary.textContent, "0 jobs");
});

test("jobs list view skips the DOM rewrite when rendered content is unchanged", () => {
  const previousWindow = globalThis.window;
  globalThis.window = {
    requestAnimationFrame: callback => {
      if (typeof callback === "function") callback();
      return 1;
    }
  };

  try {
    const jobs = [{ id: "1", title: "Gameplay Engineer", company: "Studio", country: "NL" }];
    const reused = {
      jobsList: createElement(),
      pagination: createElement(),
      resultsSummary: createElement()
    };
    renderJobsList(jobs, {}, reused);
    const htmlAfterFirstRender = reused.jobsList.innerHTML;
    assert.match(htmlAfterFirstRender, /Gameplay Engineer/);
    const firstSignature = reused.jobsList.dataset.contentSignature;
    let writeCount = 0;
    Object.defineProperty(reused.jobsList, "innerHTML", {
      get() { return htmlAfterFirstRender; },
      set() { writeCount += 1; },
      configurable: true
    });

    renderJobsList(jobs, {}, reused);
    assert.equal(writeCount, 0);

    const second = renderJobsList(
      [...jobs, { id: "2", title: "Engine B", company: "Studio", country: "NL" }],
      {},
      reused
    );
    assert.equal(writeCount, 1);
    assert.notEqual(second.jobsList.dataset.contentSignature, firstSignature);
  } finally {
    globalThis.window = previousWindow;
  }
});
