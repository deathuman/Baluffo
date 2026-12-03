import test from "node:test";
import assert from "node:assert/strict";

import { buildTaskRunView } from "../../../frontend/shared/task-run-view-model.js";

test("the fetch primary label follows the shared final and raw rules", () => {
  const finalized = buildTaskRunView({
    taskType: "fetch",
    status: "ok",
    summary: {
      outputCount: 12,
      finalOutputCount: 9,
      rawKeptCount: 12,
      outputBasis: "raw_kept"
    }
  });
  assert.match(finalized.primaryLabel, /final output 9 jobs/i);

  const raw = buildTaskRunView({
    taskType: "fetch",
    status: "ok",
    summary: {
      outputCount: 87,
      canonicalKept: 108,
      seededCanonicalCount: 88,
      outputBasis: "raw_kept"
    }
  });
  assert.match(raw.primaryLabel, /raw kept 20 from sources \+ 88 seeded \(pre-dedup\)/i);

  const seededOnly = buildTaskRunView({
    taskType: "fetch",
    status: "ok",
    summary: {
      outputCount: 87,
      rawKeptCount: 0,
      canonicalKept: 87,
      seededCanonicalCount: 87,
      outputBasis: "raw_kept"
    }
  });
  assert.match(seededOnly.primaryLabel, /raw kept 0 from sources \+ 87 seeded \(pre-dedup\)/i);

  const legacyRaw = buildTaskRunView({
    taskType: "fetch",
    status: "ok",
    summary: { outputCount: 12, outputBasis: "raw_kept" }
  });
  assert.match(legacyRaw.primaryLabel, /raw kept 12 \(pre-dedup\)/i);

  const liveSeededOnly = buildTaskRunView({
    taskType: "fetch",
    status: "ok",
    summary: { outputCount: 0, rawKeptCount: 0, outputBasis: "raw_kept" },
    taskProgress: { counts: { canonicalKept: 87, seededCanonicalCount: 87 } }
  });
  assert.match(liveSeededOnly.primaryLabel, /raw kept 0 from sources \+ 87 seeded \(pre-dedup\)/i);

  const zeroLiveSeed = buildTaskRunView({
    taskType: "fetch",
    status: "ok",
    summary: {
      outputCount: 87,
      rawKeptCount: 0,
      canonicalKept: 87,
      seededCanonicalCount: 87,
      outputBasis: "raw_kept"
    },
    taskProgress: { counts: { seededCanonicalCount: 0 } }
  });
  assert.match(zeroLiveSeed.primaryLabel, /raw kept 0 from sources \+ 87 seeded \(pre-dedup\)/i);

  const seededWithLiveFinal = buildTaskRunView({
    taskType: "fetch",
    status: "ok",
    summary: {
      outputCount: 87,
      rawKeptCount: 0,
      canonicalKept: 87,
      seededCanonicalCount: 87,
      outputBasis: "raw_kept"
    },
    taskProgress: { counts: { finalOutputCount: 9 } }
  });
  assert.match(seededWithLiveFinal.primaryLabel, /raw kept 0 from sources \+ 87 seeded \(pre-dedup\)/i);

  const terminalFinal = buildTaskRunView({
    taskType: "fetch",
    status: "ok",
    summary: {
      finalOutputCount: 87,
      rawKeptCount: 23,
      canonicalKept: 110,
      seededCanonicalCount: 87
    },
    taskProgress: { counts: { finalOutputCount: 9 } }
  });
  assert.match(terminalFinal.primaryLabel, /final output 87 jobs/i);
  assert.doesNotMatch(terminalFinal.primaryLabel, /final output 9/i);

  const emptyFetch = buildTaskRunView({ taskType: "fetch" });
  assert.equal(emptyFetch.primaryLabel, "final output 0 jobs");
});
