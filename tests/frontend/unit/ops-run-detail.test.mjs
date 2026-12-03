// The drawer body replaces an inline panel that printed the same facts three
// times and padded itself out with "nothing recorded" placeholders. These tests
// pin the de-duplication and the hide-when-empty rules, because both are the kind
// of thing a later "just add the section back" edit silently undoes.

import test from "node:test";
import assert from "node:assert/strict";

import { renderRunDetailHtml } from "../../../frontend/admin/render/ops-run-detail.js";
import { buildRunStatusTooltip } from "../../../frontend/admin/render/ops-shared.js";
import {
  buildTaskRunAnalysis,
  buildTaskRunView
} from "../../../frontend/shared/task-run-view-model.js";

function makeView(overrides = {}) {
  return {
    key: "fetch_1",
    typeText: "Fetch",
    runId: "fetch_1",
    statusText: "Completed",
    statusClass: "healthy",
    outputOrQueuedText: "output 175 | failed 0",
    isRunning: false,
    abortable: false,
    ...overrides
  };
}

test("empty evidence renders one muted line instead of placeholder sections", () => {
  const html = renderRunDetailHtml(makeView({ outputOrQueuedText: "" }), { analysis: {} });

  assert.match(html, /No supporting evidence was recorded for this run/);
  for (const heading of ["Evidence", "Timeline", "Diagnostic hints"]) {
    assert.doesNotMatch(html, new RegExp(heading), `${heading} must not render when empty`);
  }
  for (const placeholder of ["No timeline evidence", "No diagnostic hints", "No examples recorded", "No compact counts", "No timing data", "No warnings or failures"]) {
    assert.doesNotMatch(html, new RegExp(placeholder), placeholder);
  }
});

test("progress is stated once and the synthetic source-order echo is dropped", () => {
  const progressLabel = "Pipeline completed (100%) | step 3/3 | output 175 (baseline 120)";
  const html = renderRunDetailHtml(makeView({ outputOrQueuedText: progressLabel }), {
    analysis: {
      progressLabel,
      summaryCounts: { finalOutputCount: 175 },
      timelineEntries: [
        // The model synthesises this from the progress payload: no timestamp, and
        // its detail is the progress line verbatim.
        { source: "progress", timestamp: "", label: "Pipeline completed", detail: progressLabel, severity: "healthy" },
        { source: "event", timestamp: "2026-03-08T09:20:00.000Z", label: "Discovery finished", detail: "", severity: "healthy" }
      ]
    }
  });

  const occurrences = html.split("Pipeline completed (100%)").length - 1;
  assert.equal(occurrences, 1, "the progress string must appear exactly once");
  assert.doesNotMatch(html, /source order/i);
  assert.match(html, /Discovery finished/);
  assert.equal(html.split("Discovery finished").length - 1, 1);
});

test("a hint that only restates the progress line is suppressed", () => {
  const progressLabel = "Pipeline completed (100%) | step 3/3 | output 175 (baseline 120)";
  const html = renderRunDetailHtml(makeView({ outputOrQueuedText: progressLabel }), {
    analysis: {
      progressLabel,
      diagnosticHints: [
        "Pipeline stage 3/3 Pipeline completed",
        progressLabel,
        "Fetch failed 3 sources: example.com timed out"
      ]
    }
  });

  assert.doesNotMatch(html, /Pipeline stage 3\/3/);
  assert.match(html, /example\.com timed out/);
  assert.match(html, /Diagnostic hints/);
});

test("duration is shown once, never as both Duration and Elapsed", () => {
  const html = renderRunDetailHtml(makeView(), {
    analysis: {
      timing: {
        startedAt: "2026-03-08T09:00:00.000Z",
        finishedAt: "2026-03-08T10:00:00.000Z",
        durationLabel: "1h 0m",
        elapsedLabel: "1h 0m"
      }
    }
  });

  assert.match(html, /Started/);
  assert.match(html, /Finished/);
  assert.match(html, /Duration/);
  assert.doesNotMatch(html, /Elapsed/);
  assert.equal(html.split("1h 0m").length - 1, 1);
});

test("summary counts render as labelled stats, not raw camelCase keys", () => {
  const html = renderRunDetailHtml(makeView(), {
    analysis: {
      summaryCounts: { finalOutputCount: 175, failedProbeCount: 2, failuresResolvedByBrowser: 3, updatesFound: true }
    }
  });

  assert.match(html, /Final output/);
  assert.match(html, /175/);
  assert.match(html, /Failed probes/);
  assert.match(html, /Rescued by browser/);
  assert.match(html, /3/);
  assert.match(html, /Updates found/);
  assert.match(html, /yes/);
  assert.doesNotMatch(html, /finalOutputCount/);
  assert.doesNotMatch(html, /failedProbeCount/);
});

test("an active raw-kept outputCount is labelled raw, not final output", () => {
  const html = renderRunDetailHtml(makeView(), {
    analysis: {
      summaryCounts: {
        outputCount: 1056,
        rawKeptCount: 1056,
        outputBasis: "raw_kept"
      }
    }
  });

  assert.match(html, /Raw kept \(pre-dedup\)/);
  assert.doesNotMatch(html, /Final output/);
});

test("a legacy raw-basis summary keeps its deduplicated final in the drawer", () => {
  const html = renderRunDetailHtml(makeView(), {
    analysis: {
      summaryCounts: {
        outputCount: 12,
        rawKeptCount: 12,
        finalOutputCount: 9,
        finalOutput: 12,
        outputBasis: "raw_kept"
      }
    }
  });

  assert.match(html, /Raw kept \(pre-dedup\)/);
  assert.match(html, /Final output \(deduped\)<\/span>\s*<span[^>]*>9<\/span>/);
  assert.doesNotMatch(html, /Final output \(deduped\)<\/span>\s*<span[^>]*>12<\/span>/);
});

test("the drawer resolves a secondary alias and prefers a terminal final", () => {
  const terminalFailureCounts = buildTaskRunAnalysis({
    type: "fetch",
    summary: { failedSources: 5, sourceCount: 8 },
    taskProgress: { counts: { failedSources: 0, sourceCount: 0 } }
  });
  assert.equal(terminalFailureCounts.summaryCounts.failedSources, 5);
  assert.equal(terminalFailureCounts.summaryCounts.sourceCount, 8);

  const uniqueRow = {
    type: "fetch",
    summary: { outputCount: 12, uniqueOutputCount: 9, failedSources: 0 }
  };
  const uniqueAnalysis = buildTaskRunAnalysis(uniqueRow, { runView: makeView() });
  const uniqueHtml = renderRunDetailHtml(makeView(), { analysis: uniqueAnalysis });
  assert.match(uniqueHtml, /Final output \(deduped\)<\/span>\s*<span[^>]*>9<\/span>/);
  assert.doesNotMatch(uniqueHtml, /Final output \(deduped\)<\/span>\s*<span[^>]*>12<\/span>/);

  const countsRow = {
    type: "fetch",
    summary: { outputCount: 12, finalOutputCount: 87, failedSources: 0 },
    taskProgress: { counts: { finalOutputCount: 9 } }
  };
  const countsView = buildTaskRunView(countsRow);
  const countsAnalysis = buildTaskRunAnalysis(countsRow, { runView: countsView });
  const countsHtml = renderRunDetailHtml(countsView, { analysis: countsAnalysis });
  assert.match(countsView.primaryLabel, /final output 87 jobs/i);
  assert.match(countsHtml, /Final output \(deduped\)<\/span>\s*<span[^>]*>87<\/span>/);
  assert.doesNotMatch(countsHtml, /Final output \(deduped\)<\/span>\s*<span[^>]*>9<\/span>/);
});

test("a raw-basis fetch tooltip does not present raw output as final", () => {
  const tooltip = buildRunStatusTooltip({
    type: "fetch",
    status: "error",
    summary: {
      outputCount: 12,
      rawKeptCount: 12,
      outputBasis: "raw_kept",
      failedSources: 1,
      sourceCount: 2
    },
    durationMs: 0
  });

  assert.match(tooltip, /Raw kept: 12/);
  assert.doesNotMatch(tooltip, /Final output/);
});

test("a seeded-only raw-basis fetch tooltip keeps the seeded split without a final", () => {
  const tooltip = buildRunStatusTooltip({
    type: "fetch",
    status: "error",
    summary: {
      outputCount: 87,
      rawKeptCount: 0,
      sourceKeptCount: 0,
      canonicalKept: 87,
      seededCanonicalCount: 87,
      outputBasis: "raw_kept",
      failedSources: 1,
      sourceCount: 2
    },
    durationMs: 0
  });

  assert.match(tooltip, /Raw kept: 0 from sources \+ 87 seeded/);
  assert.doesNotMatch(tooltip, /Final output/);
});

test("a canonical-only raw-basis fetch tooltip keeps the raw count", () => {
  const tooltip = buildRunStatusTooltip({
    type: "fetch",
    status: "error",
    summary: {
      outputCount: 12,
      canonicalKept: 12,
      outputBasis: "raw_kept",
      failedSources: 1,
      sourceCount: 2
    },
    durationMs: 0
  });

  assert.match(tooltip, /Raw kept: 12/);
  assert.doesNotMatch(tooltip, /Final output/);
});

test("raw, seeded and final evidence render once each", () => {
  const html = renderRunDetailHtml(makeView(), {
    analysis: {
      summaryCounts: {
        rawKeptCount: 23,
        sourceKeptCount: 23,
        seededCanonicalCount: 87,
        canonicalKept: 110,
        outputCount: 87,
        finalOutputCount: 87,
        finalOutput: 87,
        outputBasis: "deduplicated"
      }
    }
  });

  assert.equal(html.split("Raw kept (pre-dedup)").length - 1, 1);
  assert.equal(html.split("Final output").length - 1, 1);
  assert.equal(html.split("Seeded into canonical pool").length - 1, 1);
  // The canonical pool is raw + seeded, so it is derivable and not repeated.
  assert.doesNotMatch(html, /Canonical kept|canonicalKept/);
  assert.doesNotMatch(html, /outputBasis|sourceKeptCount|finalOutputCount/);
});

test("conflicting final aliases render only the resolver's final", () => {
  const html = renderRunDetailHtml(makeView(), {
    analysis: {
      summaryCounts: {
        outputCount: 12,
        finalOutputCount: 9,
        finalOutput: 15,
        outputBasis: "deduplicated"
      }
    }
  });

  assert.equal(html.split("Final output").length - 1, 1);
  assert.match(html, /Final output \(deduped\)[\s\S]*?>9</);
  assert.doesNotMatch(html, />12</);
  assert.doesNotMatch(html, />15</);
});

test("a discovery run tooltip shows the rescued split beside the failure count", () => {
  const tooltip = buildRunStatusTooltip({
    type: "discovery",
    status: "warning",
    summary: { failedProbeCount: 4, failuresResolvedByBrowser: 2, probedCandidateCount: 40 },
    durationMs: 0
  });
  const withoutRescues = buildRunStatusTooltip({
    type: "discovery",
    status: "warning",
    summary: { failedProbeCount: 4 },
    durationMs: 0
  });

  assert.match(tooltip, /Failed probes: 4 \(2 rescued by browser\)/);
  assert.match(withoutRescues, /Failed probes: 4\b(?! \()/);
});

test("copy and abort controls carry the run key for the delegated handlers", () => {
  const html = renderRunDetailHtml(makeView({ abortable: true }), {
    analysis: {},
    canCopyRunDiagnostics: true
  });

  assert.match(html, /data-ops-run-diagnostics-copy="fetch_1"/);
  assert.match(html, /data-ops-run-abort="fetch_1"/);
});

test("no copy control is offered when the caller has no copy handler", () => {
  const html = renderRunDetailHtml(makeView(), { analysis: {}, canCopyRunDiagnostics: false });

  assert.doesNotMatch(html, /data-ops-run-diagnostics-copy/);
  assert.doesNotMatch(html, /admin-ops-run-detail-actions/);
});

test("a finished run never prints an empty Finished stamp", () => {
  const html = renderRunDetailHtml(makeView({ isRunning: true }), {
    analysis: { timing: { startedAt: "2026-03-08T09:00:00.000Z", finishedAt: "2026-03-08T10:00:00.000Z" } }
  });

  assert.match(html, /Started/);
  assert.doesNotMatch(html, /Finished/);
});

test("a missing view renders nothing", () => {
  assert.equal(renderRunDetailHtml(null), "");
  assert.equal(renderRunDetailHtml(undefined), "");
});

test("a running row's drawer keeps its provisional total out of the final stat", () => {
  const analysis = {
    summaryCounts: {
      outputCount: 500,
      finalOutput: 500,
      rawKeptCount: 500,
      outputBasis: "raw_kept"
    }
  };
  const running = renderRunDetailHtml(
    makeView({ isRunning: true, statusText: "Running" }),
    { analysis }
  );
  assert.match(running, /Raw kept \(pre-dedup\)/);
  assert.doesNotMatch(running, /Final output/);

  const settled = renderRunDetailHtml(makeView(), { analysis });
  assert.match(settled, /Final output \(deduped\)/);
});

test("a running row's tooltip keeps its provisional total out of the final line", () => {
  const running = buildRunStatusTooltip({
    type: "fetch",
    status: "warning",
    active: true,
    summary: {
      outputCount: 500,
      finalOutput: 500,
      rawKeptCount: 500,
      outputBasis: "raw_kept"
    }
  });
  assert.match(running, /Raw kept: 500/);
  assert.doesNotMatch(running, /Final output/);

  const settled = buildRunStatusTooltip({
    type: "fetch",
    status: "error",
    summary: {
      outputCount: 500,
      finalOutput: 500,
      rawKeptCount: 500,
      outputBasis: "raw_kept"
    }
  });
  assert.match(settled, /Final output: 500 \(deduped\)/);
});
