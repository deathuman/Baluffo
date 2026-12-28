import test from "node:test";
import assert from "node:assert/strict";
import {
  deriveFetcherProgressModel,
  deriveSourceApprovalStatus
} from "../../../frontend/admin/domain.js";

test("admin domain includes ok-with-warning fetcher counts in progress model", () => {
  const view = deriveFetcherProgressModel({
    summary: {
      successfulSources: 8,
      okWithWarningSources: 2,
      failedSources: 0,
      excludedSources: 1,
      outputCount: 30,
      sourceCount: 10
    },
    taskProgress: {
      active: true,
      phaseKey: "executing_sources",
      phaseLabel: "Executing sources",
      mode: "determinate",
      ratio: 0.6,
      counts: {
        resolvedSources: 6,
        sourceCount: 10,
        okWithWarningSources: 2,
        failedSources: 0,
        excludedSources: 1,
        outputCount: 30
      }
    }
  }, { running: true });

  assert.match(view.label, /ok warnings 2/i);
});

test("admin domain labels hidden pending sources with their reason", () => {
  const status = deriveSourceApprovalStatus({
    registryState: "pending",
    candidateState: "hidden",
    hiddenFromDefault: true,
    pendingReason: "repeated_zero_jobs"
  }, "pending");

  assert.equal(status.label, "Hidden: repeated_zero_jobs");
  assert.equal(status.tone, "warning");
});

test("admin domain labels a retired hidden row as hidden before blocker labels", () => {
  const status = deriveSourceApprovalStatus({
    registryState: "pending",
    candidateState: "hidden",
    hiddenFromDefault: true,
    pendingReason: "fetch_failure_retire",
    retiredReason: "fetch_failure_retire",
    reviewBucket: "error",
    primaryBlocker: "error",
    approvalBlockerLabels: ["Fetch failed"]
  }, "pending");

  assert.equal(status.label, "Hidden: fetch_failure_retire");
  assert.equal(status.tone, "warning");
});
