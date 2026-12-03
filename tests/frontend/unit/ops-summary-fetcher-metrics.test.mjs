import test from "node:test";
import assert from "node:assert/strict";

import { buildOpsFetcherDiagnosticsModel } from "../../../frontend/admin/render/ops-summary-fetcher-metrics.js";

test("the Fetcher KPI keeps a seeded-only raw/seeded split", () => {
  const model = buildOpsFetcherDiagnosticsModel({
    latest: {
      outputCount: 88,
      inputCount: 108,
      rawKeptCount: 0,
      sourceKeptCount: 0,
      canonicalKept: 108,
      seededCanonicalCount: 88,
      finalOutputCount: 88,
      outputBasis: "deduplicated"
    },
    history: {},
    summary: {}
  });

  const output = model.summaryItems.find(item => item.label === "Final output");
  assert.equal(output.value, "88 of 108");
  assert.match(output.note, /0 raw kept from sources \+ 88 seeded before dedup/);
});

test("the Fetcher KPI does not present a raw running total as final output", () => {
  const model = buildOpsFetcherDiagnosticsModel({
    latest: {
      outputCount: 12,
      inputCount: 40,
      rawKeptCount: 12,
      sourceKeptCount: 12,
      finalOutputCount: 0,
      outputBasis: "raw_kept"
    },
    history: {},
    summary: {}
  });

  const output = model.summaryItems.find(item => item.label === "Final output");
  assert.equal(output.value, "— of 40");
  assert.match(output.note, /12 raw kept from sources before dedup/);
});

test("the Fetcher KPI explains a raw total when split fields are absent", () => {
  const model = buildOpsFetcherDiagnosticsModel({
    latest: {
      outputCount: 12,
      inputCount: 40,
      outputBasis: "raw_kept"
    },
    history: {},
    summary: {}
  });

  const output = model.summaryItems.find(item => item.label === "Final output");
  assert.equal(output.value, "— of 40");
  assert.match(output.note, /raw pre-dedup total; no deduplicated final yet/);
  assert.doesNotMatch(output.note, /deduplicated jobs/);
});

test("the Fetcher KPI names a raw canonical total when it is the only split field", () => {
  const model = buildOpsFetcherDiagnosticsModel({
    latest: {
      outputCount: 12,
      inputCount: 40,
      canonicalKept: 12,
      outputBasis: "raw_kept"
    },
    history: {},
    summary: {}
  });

  const output = model.summaryItems.find(item => item.label === "Final output");
  assert.equal(output.value, "— of 40");
  assert.match(output.note, /12 raw kept from sources before dedup/);
});

test("the Fetcher KPI subtracts seeded rows from a canonical-only pool", () => {
  const model = buildOpsFetcherDiagnosticsModel({
    latest: {
      outputCount: 87,
      inputCount: 108,
      canonicalKept: 108,
      seededCanonicalCount: 88,
      finalOutputCount: 87,
      outputBasis: "deduplicated"
    },
    history: {},
    summary: {}
  });

  const output = model.summaryItems.find(item => item.label === "Final output");
  assert.equal(output.value, "87 of 108");
  assert.match(output.note, /20 raw kept from sources \+ 88 seeded before dedup/);
});

test("the Fetcher KPI keeps a running run's provisional total out of final output", () => {
  const model = buildOpsFetcherDiagnosticsModel({
    latest: {
      status: "running",
      outputCount: 500,
      inputCount: 600,
      finalOutput: 500,
      rawKeptCount: 500,
      sourceKeptCount: 500,
      outputBasis: "raw_kept"
    },
    history: {},
    summary: {}
  });

  const output = model.summaryItems.find(item => item.label === "Final output");
  assert.equal(output.value, "— of 600");
  assert.match(output.note, /500 raw kept from sources before dedup/);
});
