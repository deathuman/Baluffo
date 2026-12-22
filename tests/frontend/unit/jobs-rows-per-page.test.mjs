import test from "node:test";
import assert from "node:assert/strict";

import { createJobsEventsController } from "../../../frontend/jobs/app/runtime/events.js";
import { createWindowStub } from "./helpers/dom-test-helpers.mjs";

function createDocumentStub() {
  const listeners = new Map();
  return {
    listeners,
    addEventListener(type, handler) {
      const handlers = listeners.get(type) || [];
      handlers.push(handler);
      listeners.set(type, handlers);
    },
    querySelector: () => null,
    querySelectorAll: () => []
  };
}

function controllerFor(jobsList, innerWidth, innerHeight, itemsPerPage = 5) {
  const pageState = { currentPage: 1, itemsPerPage, filters: { countries: [] } };
  const runtimeState = {
    allJobs: Array.from({ length: 30 }, (_, index) => ({ id: String(index + 1) })),
    filteredJobs: Array.from({ length: 30 }, (_, index) => ({ id: String(index + 1) }))
  };
  return {
    pageState,
    controller: createJobsEventsController({
      dom: { jobsList },
      pageState,
      runtimeState,
      filtersController: {
        onFilterChange: () => {},
        applyStateToFilters: () => {},
        closeCountryPickerPanel: () => {},
        closeQuickFiltersPanel: () => {}
      },
      windowObject: createWindowStub({ innerHeight, innerWidth }),
      documentObject: createDocumentStub()
    })
  };
}

function itemsPerPageFor(jobsList, innerWidth, innerHeight = 1000, itemsPerPage = 5) {
  const { pageState, controller } = controllerFor(jobsList, innerWidth, innerHeight, itemsPerPage);
  controller.recalculateItemsPerPage();
  return pageState.itemsPerPage;
}

function listWithRowHeight(height, top = 100) {
  return {
    getBoundingClientRect: () => ({ top }),
    querySelector: () => ({ getBoundingClientRect: () => ({ height }) })
  };
}

test("jobs rows-per-page keeps 10 rows regardless of viewport, list top, or measured row height", () => {
  assert.equal(itemsPerPageFor(listWithRowHeight(55), 1200, 1000), 10);
  assert.equal(itemsPerPageFor(listWithRowHeight(246), 700, 2000), 10);
  assert.equal(itemsPerPageFor(listWithRowHeight(55, 600), 1365, 900), 10);
});

test("jobs rows-per-page repairs a non-default page size to 10 and reports the change once", () => {
  const { pageState, controller } = controllerFor(listWithRowHeight(55), 1200, 1000, 4);
  assert.equal(controller.recalculateItemsPerPage(), true);
  assert.equal(pageState.itemsPerPage, 10);
  assert.equal(controller.recalculateItemsPerPage(), false);
});

test("jobs rows-per-page requires no measurable list or row", () => {
  assert.equal(itemsPerPageFor(undefined, 1200, 1000, 4), 10);
  assert.equal(itemsPerPageFor({ getBoundingClientRect: () => ({ top: 100 }) }, 1200, 1000, 4), 10);
  assert.equal(itemsPerPageFor(listWithRowHeight(0), 1200, 1000, 4), 10);
  assert.equal(
    itemsPerPageFor(
      {
        getBoundingClientRect: () => ({ top: 100 }),
        querySelector: () => {
          throw new Error("detached");
        }
      },
      1200,
      1000,
      4
    ),
    10
  );
});
