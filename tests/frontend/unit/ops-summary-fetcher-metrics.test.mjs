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
