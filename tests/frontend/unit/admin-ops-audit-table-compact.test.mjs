import test from "node:test";
import assert from "node:assert/strict";

import { renderAdminOpsAuditArtifacts } from "../../../frontend/admin/render.js";
import { createButtonMapEl as makeEl } from "./helpers/dom-test-helpers.mjs";

test("admin render: audit artifact lifecycles use compact markup", () => {
  const artifactsEl = makeEl();

  renderAdminOpsAuditArtifacts(artifactsEl, {
    ok: true,
    artifacts: [
      {
        name: "gamedevmap-receipt",
        exists: true,
        pathDisplay: "data/gamedevmap-audit-receipt.json",
        sizeBytes: 412,
        modifiedAt: "2026-11-27T09:00:00Z",
        summary: {},
        probeLifecycle: {
          batches: 1,
          fetchesStarted: 17,
          fetchesBoundedOut: 2,
          fetchesOutstandingAtExit: 1,
          clientFetchesOutstandingAtExit: 1,
          clientsUnclosed: 1,
          deadlineExits: 0,
          finishedAt: "2026-11-27T09:00:00Z"
        },
        warnings: []
      },
      {
        name: "page-fetch-lifecycle",
        exists: true,
        pathDisplay: "data/page-fetch-lifecycle.v1.json",
        sizeBytes: 1207,
        modifiedAt: "2026-11-27T09:01:00Z",
        summary: {},
        pageFetchLifecycle: {
          sources: {
            gameprog: {
              state: "clean",
              coverage: "full",
              truncated: false,
              omittedCount: 0,
              failureStageCounts: { recovery_fetch: 1 },
              rollup: {
                submitted: 3,
                finished: 3,
                failed: 1,
                outstandingNow: 0,
                pendingAsyncCleanup: 0
              }
            }
          }
        },
        warnings: []
      }
    ]
  });

  const html = artifactsEl.innerHTML;
  assert.match(html, /<th>Name<\/th><th>Summary<\/th><th>Probe lifecycle<\/th><th>Page fetch lifecycle<\/th>/);
  // The surface is one collapsed disclosure: label, counts and refresh in the summary.
  assert.match(html, /<details class="admin-ops-metrics-details admin-ops-audit-artifacts-details">/);
  assert.doesNotMatch(html, /<details[^>]*admin-ops-audit-artifacts-details[^>]* open/);
  assert.match(html, /<summary>[\s\S]*Discovery audit artifacts[\s\S]*Refresh artifacts/);
  assert.match(html, /admin-ops-audit-artifacts-counts[^>]*>2\/2 present/);
  assert.match(html, /admin-ops-lifecycle-compact/);
  assert.match(html, /admin-ops-lifecycle-compact-fact/);
  assert.match(html, /admin-ops-lifecycle-compact-source/);
});

test("admin render: the audit table owns its refresh action and clears without a payload", () => {
  const refreshButton = {
    addEventListener(_event, handler) {
      this.click = handler;
    }
  };
  const artifactsEl = makeEl({
    '[data-action="refresh-discovery-audit-artifacts"]': [refreshButton]
  });
  let refreshed = 0;

  renderAdminOpsAuditArtifacts(
    artifactsEl,
    { ok: true, artifacts: [{ name: "sheet-directory", exists: true, summary: {}, warnings: [] }] },
    { onRefreshAuditArtifacts: () => { refreshed += 1; } }
  );

  assert.match(artifactsEl.innerHTML, /Discovery audit artifacts/);
  assert.match(artifactsEl.innerHTML, /<th>Name<\/th><th>Summary<\/th><th>Probe lifecycle<\/th><th>Page fetch lifecycle<\/th>/);
  refreshButton.click();
  assert.equal(refreshed, 1);

  // A missing payload says so; it must not read as an empty install.
  renderAdminOpsAuditArtifacts(artifactsEl, null);
  assert.match(artifactsEl.innerHTML, /not loaded yet/);
  assert.doesNotMatch(artifactsEl.innerHTML, /no artifact diagnostics/);
});

test("admin render: not-loaded, failed and empty audit reads say different things", () => {
  const el = makeEl();

  renderAdminOpsAuditArtifacts(el, null);
  assert.match(el.innerHTML, /not loaded yet/);

  renderAdminOpsAuditArtifacts(el, { ok: false, error: "bridge unreachable" });
  assert.match(el.innerHTML, /could not load/);
  assert.match(el.innerHTML, /bridge unreachable/);

  renderAdminOpsAuditArtifacts(el, { ok: true, artifacts: [] });
  assert.match(el.innerHTML, /no artifact diagnostics found/);
  assert.doesNotMatch(el.innerHTML, /not loaded yet/);
});

test("admin render: a repaint keeps the audit disclosure the operator opened open", () => {
  const details = { open: false };
  const el = {
    innerHTML: "",
    dataset: {},
    querySelector(selector) {
      return selector === "details.admin-ops-audit-artifacts-details" ? details : null;
    },
    querySelectorAll() {
      return [];
    }
  };
  const payload = { ok: true, artifacts: [{ name: "sheet-directory", exists: true, summary: {}, warnings: [] }] };

  renderAdminOpsAuditArtifacts(el, payload);
  assert.equal(details.open, false, "a first paint starts collapsed");

  details.open = true;
  renderAdminOpsAuditArtifacts(el, {
    ok: true,
    artifacts: [...payload.artifacts, { name: "web-search", exists: false, summary: {}, warnings: [] }]
  });
  assert.equal(details.open, true, "refreshed rows do not collapse the table under the reader");
});
