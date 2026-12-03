import test from "node:test";
import assert from "node:assert/strict";

import {
  formatFetchOutputLabel,
  resolveFinalOutputCount,
  resolveRawKeptCount,
  resolveSeededCanonicalCount
} from "../../../frontend/shared/task-progress.js";

const completedFetch = {
  active: false,
  phaseKey: "completed",
  phaseLabel: "Completed",
  mode: "determinate",
  ratio: 1
};

test("the shared resolver matches the Python final-output precedence", () => {
  assert.equal(resolveFinalOutputCount({ finalOutputCount: 0, finalOutput: 9 }), 9);
  assert.equal(resolveFinalOutputCount({ outputCount: 12, finalOutputCount: 0 }), 12);
  assert.equal(resolveFinalOutputCount({ outputCount: 0, finalOutputCount: 0 }), 0);
  assert.equal(resolveFinalOutputCount({ finalOutputCount: 0 }), 0);
  assert.equal(resolveFinalOutputCount({ outputCount: 0 }), null);
  assert.equal(
    resolveFinalOutputCount({ outputCount: 12, finalOutput: 12, outputBasis: "raw_kept" }),
    12
  );
  assert.equal(
    resolveFinalOutputCount({ outputCount: 12, rawKeptCount: 12, outputBasis: "raw_kept" }),
    null
  );
  assert.equal(resolveFinalOutputCount({ outputCount: 12 }, { basis: "raw_kept" }), null);
});

test("the shared kept-measure resolvers match the Python canonical-minus-seeded rule", () => {
  assert.equal(resolveRawKeptCount({ canonicalKept: 108, seededCanonicalCount: 88 }), 20);
  assert.equal(resolveRawKeptCount({ rawKeptCount: 0, canonicalKept: 108, seededCanonicalCount: 88 }), 0);
  assert.equal(resolveRawKeptCount({ sourceKeptCount: 23, canonicalKept: 110 }), 23);
  assert.equal(resolveRawKeptCount({}), 0);
  assert.equal(resolveSeededCanonicalCount({ canonicalKept: 108, rawKeptCount: 20 }), 88);
  assert.equal(resolveSeededCanonicalCount({ seededCanonicalCount: 87 }), 87);
  assert.equal(resolveSeededCanonicalCount({}), 0);
});

test("a defaulted zero summary output cannot suppress a positive counts output", () => {
  const label = formatFetchOutputLabel(
    { outputCount: 12 },
    completedFetch,
    12,
    { outputCount: 0 }
  );

  assert.match(label, /final output 12 \(deduped\)/i);
  assert.doesNotMatch(label, /final output 0/i);
});

test("a canonical-only seeded split reduces the pool instead of double counting", () => {
  const label = formatFetchOutputLabel(
    { outputCount: 87, outputBasis: "deduplicated" },
    completedFetch,
    87,
    {
      outputCount: 87,
      canonicalKept: 108,
      seededCanonicalCount: 88,
      finalOutputCount: 87,
      outputBasis: "deduplicated"
    }
  );

  assert.match(label, /raw kept 20 from sources \+ 88 seeded \(pre-dedup\)/i);
  assert.match(label, /final output 87 \(deduped\)/i);
  assert.doesNotMatch(label, /108/);
});

test("a terminal raw-basis payload shows a real final alias beside the raw count", () => {
  const label = formatFetchOutputLabel(
    {
      outputCount: 12,
      rawKeptCount: 12,
      finalOutput: 12,
      finalOutputCount: 9,
      uniqueOutputCount: 9,
      outputBasis: "raw_kept"
    },
    completedFetch,
    12,
    { outputCount: 12, finalOutput: 12, finalOutputCount: 9, outputBasis: "raw_kept" }
  );

  assert.match(label, /raw kept 12 \(pre-dedup\)/i);
  assert.match(label, /final output 9 \(deduped\)/i);
});

test("a raw-basis payload with no final alias stays raw even when outputCount is present", () => {
  const label = formatFetchOutputLabel(
    { outputCount: 12, rawKeptCount: 12, outputBasis: "raw_kept" },
    completedFetch,
    12
  );

  assert.equal(label, "raw kept 12 (pre-dedup)");
});

test("a legacy deduplicated payload still labels outputCount as final", () => {
  const label = formatFetchOutputLabel({ outputCount: 658 }, completedFetch, 658);

  assert.equal(label, "final output 658 (deduped)");
});

test("an active raw-basis payload never shows a provisional mirror as final", () => {
  const label = formatFetchOutputLabel(
    { outputCount: 12, rawKeptCount: 12, finalOutput: 12, outputBasis: "raw_kept" },
    { active: true },
    12
  );

  assert.equal(label, "raw kept 12 (pre-dedup)");
});

test("an active deduplicated payload publishes no final until it settles", () => {
  const running = formatFetchOutputLabel(
    { outputCount: 87, outputBasis: "deduplicated" },
    { active: true },
    87
  );

  assert.doesNotMatch(running, /final output/i);
  assert.match(running, /raw kept 87/);

  const settled = formatFetchOutputLabel(
    { outputCount: 87, outputBasis: "deduplicated" },
    {},
    87
  );
  assert.equal(settled, "final output 87 (deduped)");
});
