import test from "node:test";
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";

import {
  renderStorageMaintenanceHtml,
  renderStorageTablesHtml,
  renderStorageTablesMessageHtml,
  renderStorageWriteLockHtml
} from "../../../frontend/admin/render/storage-tables.js";
import { renderStorageDiagnosticHtml } from "../../../frontend/admin/render/storage-diagnostic.js";

const formatBytes = value => `${Math.round(Number(value || 0) / 1000)} KB`;

function payload(overrides = {}) {
  return {
    status: "ok",
    method: "rowid-sample",
    estimated: true,
    complete: true,
    capturedAt: "2026-11-09T12:00:00.000Z",
    durationMs: 18,
    budgetMs: 750,
    databaseBytes: 10_000,
    allocatedBytes: 8_000,
    freelistBytes: 2_000,
    tables: [
      { name: "source_runs", bytes: 6_000, share: 0.75, rowCount: 1_200, sampledRows: 16 },
      { name: "task_events", bytes: 1_000, share: 0.125, rowCount: 40, sampledRows: 16 }
    ],
    otherBytes: 1_000,
    truncated: false,
    ...overrides
  };
}

test("renders the integrity verification age instead of a bare deferred check", () => {
  const verified = renderStorageTablesHtml(payload(), formatBytes, {
    status: "ok",
    ageSeconds: 6 * 3600,
    checkedAt: "2026-11-19T06:00:00.000Z"
  });
  assert.match(verified, /Integrity/);
  assert.match(verified, /Verified 6 h ago/);

  const never = renderStorageTablesHtml(payload(), formatBytes, {
    status: "never",
    ageSeconds: null
  });
  assert.match(never, /Never verified/);

  // A new run is the current state even while the previous record says ok.
  const running = renderStorageTablesHtml(payload(), formatBytes, {
    status: "ok",
    ageSeconds: 6 * 3600,
    running: true
  });
  assert.match(running, /Running now/);
});

test("renders estimated table sizes with share, row estimates, and pooled bytes", () => {
  const html = renderStorageTablesHtml(payload(), formatBytes);

  assert.match(html, /source_runs/);
  assert.match(html, /task_events/);
  assert.match(html, /6 KB/);
  assert.match(html, /75\.0%/);
  assert.match(html, /~1[.,]200/);
  assert.match(html, /Sampled estimate/);
  assert.match(html, /rowid-sample/);
  assert.match(html, /Time budget/);
  assert.match(html, /Technical details: method, coverage, and capture time/);
  assert.match(html, /data-table-name="source_runs"/);
});

test("the storage card embeds the quick report in one section", () => {
  const quick = renderStorageDiagnosticHtml({
    mode: "quick",
    status: "complete",
    capturedAt: "2026-11-11T10:00:00Z",
    durationMs: 8,
    rowBytesProbe: {
      status: "ok",
      method: "bounded-rowid-sample",
      currentComplete: true,
      totalComplete: true,
      currentBytes: 400,
      oldBytes: 600,
      totalBytes: 1_000,
      tables: []
    }
  }, formatBytes, { embedded: true });

  const html = renderStorageTablesHtml(payload(), formatBytes, null, quick);

  assert.match(html, /<h3 class="admin-storage-card-title">Storage<\/h3>/);
  assert.match(html, /data-storage-quick-report/);
  assert.match(html, /Space used by saved rows/);
  assert.match(html, /Quick check details/);
  assert.match(html, /Reusable space/);
  assert.doesNotMatch(html, /Free space/);
  assert.doesNotMatch(html, /Space at a glance/);
  assert.doesNotMatch(html, /Checks and results/);
});

test("renders exact dbstat sizes without estimate tildes", () => {
  const html = renderStorageTablesHtml(payload({
    estimated: false,
    method: "dbstat",
    tables: [{ name: "source_runs", bytes: 6_000, share: 0.75, rowCount: null }]
  }), formatBytes);

  assert.match(html, /Exact allocation/);
  assert.doesNotMatch(html, /~1[.,]200/);
  assert.match(html, /—/);
});

test("renders partial and unavailable states", () => {
  const partial = renderStorageTablesHtml(payload({ status: "partial", complete: false }), formatBytes);
  assert.match(partial, /ran out of time/);

  const unavailable = renderStorageTablesHtml(
    { status: "unavailable", error: "no dbstat <unsafe>" },
    formatBytes
  );
  assert.match(unavailable, /Table sizes unavailable/);
  assert.match(unavailable, /&lt;unsafe&gt;/);
  assert.doesNotMatch(unavailable, /<unsafe>/);
});

test("a complete but truncated sample is estimated, not a timed-out partial", () => {
  const tables = Array.from({ length: 12 }, (_, index) => ({
    name: `table_${index}`,
    bytes: 1_000 - index,
    share: 0.1,
    rowCount: 10
  }));
  const html = renderStorageTablesHtml(payload({
    truncated: true,
    sampledTables: 15,
    tables
  }), formatBytes);

  assert.doesNotMatch(html, /Partial snapshot/);
  assert.doesNotMatch(html, /ran out of time/);
  assert.doesNotMatch(html, /is-warning/);
  assert.match(html, /Estimated snapshot/);
  assert.match(html, /admin-storage-pill is-ok/);
  assert.match(html, /12 largest of 15 measured tables/);
  assert.match(html, /15 \(12 largest shown\)/);
  assert.match(html, /3 smaller tables, indexes, and free pages/);
  assert.match(html, /the other 3 are included in the remaining space/);
  assert.match(html, /data-storage-complete="true"/);
});

test("partial table samples lead with exact allocation and do not claim a full share", () => {
  const html = renderStorageTablesHtml(payload({
    status: "partial",
    complete: false,
    databaseBytes: 210_900_000_000,
    allocatedBytes: 203_900_000_000,
    freelistBytes: 7_000_000_000,
    tables: [{ name: "job_feed_state", bytes: 352, share: 0, rowCount: 1 }],
    otherBytes: 203_899_999_648
  }), formatBytes);

  assert.match(html, /Allocated space/);
  assert.match(html, /Unattributed allocated space/);
  assert.match(html, /Database size, allocated space, and free space are exact/);
  assert.match(html, /data-table-share=""/);
  assert.doesNotMatch(html, /100\.0%/);
});
test("escapes table names", () => {
  const html = renderStorageTablesHtml(payload({
    tables: [{ name: "<script>alert(1)</script>", bytes: 1, share: 0.1, rowCount: 1 }]
  }), formatBytes);

  assert.doesNotMatch(html, /<script>alert/i);
  assert.match(html, /&lt;script&gt;/);
});

test("renders a message when the payload is absent", () => {
  assert.match(renderStorageTablesMessageHtml("nothing yet"), /nothing yet/);
  assert.match(renderStorageTablesHtml(null, formatBytes), /did not include/);
});

test("renders exact allocation and job source generations", () => {
  const html = renderStorageDiagnosticHtml({
    status: "complete",
    databaseBytes: 10_000,
    walBytes: 100,
    capturedAt: "2026-11-11T10:00:00Z",
    durationMs: 42,
    tableSizes: {
      status: "ok",
      method: "dbstat",
      allocatedBytes: 8_000,
      freelistBytes: 100,
      tables: [
        {
          name: "job_sources",
          tableBytes: 5_000,
          indexBytes: 1_000,
          bytes: 6_000,
          share: 0.75
        }
      ],
      otherBytes: 2_000
    },
    jobSources: {
      rowCount: 2,
      generationCount: 1,
      payloadBytes: 400,
      contentBytes: 500,
      tableBytes: 6_000,
      // Exact mode has no top-level `feedState`: `_job_sources` spreads the feed
      // state into its own totals, and the audit's feed card reads it from here.
      currentGeneration: "gen-current",
      currentRowCount: 2,
      currentSourceCount: 3,
      currentPublishedAt: "2026-11-11T09:00:00Z",
      byGeneration: [
        {
          generation: "gen-current",
          rowCount: 2,
          payloadBytes: 400,
          contentBytes: 500,
          isCurrent: true,
          lastUpdatedAt: "2026-11-11T09:00:00Z"
        }
      ]
    }
  }, formatBytes);

  assert.match(html, /dbstat exact/);
  assert.match(html, /job_sources/);
  assert.match(html, /gen-current/);
  assert.match(html, /current/);
  assert.match(html, /job_sources by feed generation/);
  // The audit keeps the feed card as the context for its exact allocation.
  assert.match(html, /Current feed/);
  assert.match(html, /Published feed/);
  assert.match(html, /Saved source rows/);
});

test("an exact payload without jobSources does not fabricate a feed card", () => {
  const html = renderStorageDiagnosticHtml({
    mode: "exact",
    status: "complete",
    databaseBytes: 10_000,
    capturedAt: "2026-11-11T10:00:00Z",
    durationMs: 42,
    tableSizes: { status: "unavailable", error: "dbstat is not available." }
  }, formatBytes);

  assert.doesNotMatch(html, /Current feed/);
  assert.doesNotMatch(html, /No published feed/);
});

test("renders unavailable allocation without hiding exact job source totals", () => {
  const html = renderStorageDiagnosticHtml({
    status: "complete",
    exactAllocation: false,
    warnings: ["SQLite dbstat is unavailable; table allocation could not be measured exactly."],
    tableSizes: {
      status: "unavailable",
      error: "This SQLite build does not include dbstat; job_sources generation totals are exact."
    },
    jobSources: {
      rowCount: 2,
      generationCount: 1,
      payloadBytes: 400,
      contentBytes: 500,
      tableBytes: null,
      byGeneration: [{ generation: "gen-current", rowCount: 2, payloadBytes: 400, contentBytes: 500 }]
    }
  }, formatBytes);

  assert.match(html, /does not include dbstat/);
  assert.match(html, /gen-current/);
  assert.match(html, /not samples/);
});

test("renders quick generation counts without table allocation", () => {
  const html = renderStorageDiagnosticHtml({
    mode: "quick",
    status: "complete",
    databaseBytes: 10_000,
    walBytes: 100,
    pageSize: 4096,
    pageCount: 2,
    freelistBytes: 100,
    capturedAt: "2026-11-11T10:00:00Z",
    durationMs: 8,
    feedState: {
      currentGeneration: "gen-current",
      currentRowCount: 2,
      currentSourceCount: 3
    },
    rowBytesProbe: {
      status: "ok",
      method: "bounded-rowid-sample",
      currentComplete: true,
      totalComplete: true,
      currentBytes: 400,
      oldBytes: 1_600,
      totalBytes: 2_000,
      currentShare: 0.2,
      oldShare: 0.8,
      classification: "old-generations",
      summary: "Most sampled row bytes are in older generations (20.0% current).",
      tables: [
        {
          table: "job_sources",
          currentBytes: 300,
          oldBytes: 1_200,
          totalBytes: 1_500,
          currentRows: 2,
          currentShare: 0.2,
          status: "ok"
        },
        {
          table: "jobs",
          currentBytes: 100,
          oldBytes: 400,
          totalBytes: 500,
          currentRows: 2,
          currentShare: 0.2,
          status: "ok"
        }
      ],
      warnings: []
    },
    jobSourcesByGeneration: {
      listedRowCount: 2,
      generationCount: 1,
      scope: "current",
      byGeneration: [
        { generation: "gen-current", rowCount: 2, isCurrent: true, isOrphan: false }
      ]
    },
    jobsByGeneration: {
      listedRowCount: 2,
      generationCount: 1,
      scope: "current",
      byGeneration: [
        { generation: "gen-current", rowCount: 2, isCurrent: true, isOrphan: false }
      ]
    }
  }, formatBytes);

  assert.match(html, /Space used by saved rows/);
  assert.doesNotMatch(
    html,
    /Current feed/,
    "the quick report must not restate the feed card the tables body already owns"
  );
  assert.doesNotMatch(html, /What the jobs page is serving right now/);
  assert.doesNotMatch(html, /Current stored rows/);
  assert.match(html, /gen-current/);
  assert.match(html, /data-generation-id="gen-current"/);
  assert.match(html, /bounded-rowid-sample/);
  assert.match(html, /Saved source rows by feed version/);
  assert.match(html, /Jobs by feed version/);
  assert.match(html, /Current · 20\.0%/);
  assert.doesNotMatch(html, /dbstat exact/);
});

test("partial quick checks do not claim a current share when older rows are unmeasured", () => {
  const html = renderStorageDiagnosticHtml({
    mode: "quick",
    status: "complete",
    partial: true,
    exactContent: true,
    databaseBytes: 210_900_000_000,
    walBytes: 100,
    pageSize: 4096,
    pageCount: 2,
    freelistBytes: 7_000_000_000,
    capturedAt: "2026-11-12T12:56:21Z",
    durationMs: 6_085,
    feedState: {
      currentGeneration: "gen-current",
      currentRowCount: 39_518,
      currentSourceCount: 159_198,
      currentPublishedAt: "2026-11-11T01:36:37Z"
    },
    rowBytesProbe: {
      status: "unavailable",
      method: "bounded-rowid-sample",
      currentComplete: false,
      totalComplete: false,
      currentBytes: 0,
      oldBytes: 0,
      totalBytes: 0,
      tables: [
        {
          table: "job_sources",
          currentBytes: 90_424_464,
          currentRows: 159_198,
          oldBytes: null,
          totalBytes: null,
          status: "partial"
        },
        {
          table: "jobs",
          currentBytes: null,
          currentRows: 39_518,
          oldBytes: null,
          totalBytes: null,
          status: "partial"
        }
      ],
      warnings: ["job_sources row-byte sample exceeded the 3s table budget."]
    },
    jobSourcesByGeneration: {
      listedRowCount: 159_198,
      generationCount: 1,
      byGeneration: [{ generation: "gen-current", rowCount: 159_198, isCurrent: true }]
    },
    jobsByGeneration: {
      listedRowCount: 39_518,
      generationCount: 1,
      byGeneration: [{ generation: "gen-current", rowCount: 39_518, isCurrent: true }]
    }
  }, formatBytes);

  assert.doesNotMatch(html, /Current stored rows/);
  assert.match(html, /measured tables only/);
  assert.match(html, /Older saved versions/);
  assert.match(html, /older rows not measured/);
  assert.match(html, /current-versus-older share is not available/);
  assert.doesNotMatch(html, /admin-storage-space-bar/);
  assert.doesNotMatch(html, /100\.0%/);
});
test("renders maintenance phase, elapsed time, counters, and compaction", () => {
  const html = renderStorageMaintenanceHtml(
    {
      status: "running",
      running: true,
      phase: "prune-source-runs",
      stage: "deleting",
      elapsedMs: 65_000,
      processedRunCount: 2,
      totalRunCount: 10,
      deletedRunCount: 2,
      deletedRowCount: 20
    },
    { status: "ok", reclaimedBytes: 500 },
    formatBytes
  );

  assert.match(html, /Maintenance running/);
  assert.match(html, /Removing old fetch history/);
  assert.match(html, /Elapsed 1m 5s/);
  assert.match(html, /2 of 10 runs/);
  assert.match(html, /2 runs \/ 20 rows/);
  assert.match(html, /1 KB reclaimed/);
  assert.match(html, /data-maintenance-phase="prune-source-runs"/);
});

test("a finished maintenance card prints one Complete label", () => {
  const html = renderStorageMaintenanceHtml(
    {
      status: "ok",
      running: false,
      phase: "complete",
      completionState: "complete",
      fullyComplete: true
    },
    null,
    formatBytes
  );
  const visibleText = html.replace(/<[^>]*>/g, " ").replace(/\s+/g, " ").trim();

  assert.equal(
    (visibleText.match(/complete/gi) ?? []).length,
    1,
    "the headline is the only visible Complete label"
  );
  assert.match(html, /<strong>Maintenance complete<\/strong>/);
  assert.doesNotMatch(html, /admin-storage-maintenance-phase/);
});

test("renders the write-lock holder, operation, and held duration", () => {
  const html = renderStorageWriteLockHtml({
    held: true,
    threadName: "baluffo-sqlite-runtime-retention",
    operation: "prune-job-generations",
    heldMs: 65_000
  });

  assert.match(html, /Write lock/);
  assert.match(html, /Held by baluffo-sqlite-runtime-retention/);
  assert.match(html, /prune-job-generations/);
  assert.match(html, /for 1m 5s/);
});

test("renders a clear fallback when no write lock is held", () => {
  const html = renderStorageWriteLockHtml({ held: false });

  assert.match(html, /No write lock held/);
  assert.match(html, /Database writes can proceed/);
  assert.match(renderStorageWriteLockHtml(null), /Status unavailable/);
});

test("admin shell places the runtime storage panel beside the profiles overview", () => {
  const adminHtml = readFileSync(new URL("../../../admin.html", import.meta.url), "utf8");
  const usersIndex = adminHtml.indexOf('data-ui="admin-users-list"');
  const storageIndex = adminHtml.indexOf('data-ui="admin-storage-tables"');
  const opsIndex = adminHtml.indexOf('id="admin-ops-section"');

  assert.ok(usersIndex >= 0);
  assert.ok(storageIndex > usersIndex);
  assert.ok(opsIndex > storageIndex);
  assert.match(adminHtml, /data-ui="admin-storage-tables-refresh-btn"/);
  assert.match(adminHtml, /data-ui="admin-storage-quick-check-btn"/);
  assert.match(adminHtml, /data-ui="admin-storage-maintenance-btn"/);
  assert.match(adminHtml, /data-ui="admin-storage-maintenance-status"/);
  assert.match(adminHtml, /data-ui="admin-storage-maintenance-progress"/);
  assert.match(adminHtml, /data-ui="admin-storage-write-lock"/);
  assert.match(adminHtml, /Database storage/);
  assert.match(adminHtml, /Full storage audit/);
  assert.match(adminHtml, /admin-storage-advanced/);
  assert.doesNotMatch(adminHtml, /Checks and results/);
  assert.match(adminHtml, /data-ui="admin-storage-diagnostic-status"/);
  assert.match(adminHtml, /data-ui="admin-storage-tables-body"/);
  assert.match(adminHtml, /data-ui="admin-storage-diagnostic-btn"/);
  assert.match(adminHtml, /data-ui="admin-storage-diagnostic-cancel-btn"/);
  assert.match(adminHtml, /data-ui="admin-storage-diagnostic-export-btn"/);
  assert.match(adminHtml, /data-ui="admin-storage-diagnostic-body"/);

  const advancedIndex = adminHtml.indexOf('data-ui="admin-storage-advanced"');
  const auditBodyIndex = adminHtml.indexOf('data-ui="admin-storage-diagnostic-body"');
  assert.ok(auditBodyIndex > advancedIndex, "the audit report stays inside Advanced");
});

test("runtime storage panel starts collapsed and says it loads on open", () => {
  const adminHtml = readFileSync(new URL("../../../admin.html", import.meta.url), "utf8");
  const detailsTag = adminHtml.match(/<details[^>]*data-ui="admin-storage-tables"[^>]*>/);

  assert.ok(detailsTag, "expected the runtime storage panel to be a details element");
  assert.doesNotMatch(detailsTag[0], /\sopen(\s|>|=)/);
  assert.match(
    adminHtml,
    /data-ui="admin-storage-tables-status"[^>]*>Open to load</
  );
  assert.doesNotMatch(adminHtml, /Waiting for startup/);
});

test("runtime storage panel keeps mutating controls inside Advanced", () => {
  const adminHtml = readFileSync(new URL("../../../admin.html", import.meta.url), "utf8");
  const advancedTag = adminHtml.match(/<details[^>]*data-ui="admin-storage-advanced"[^>]*>/);

  assert.ok(advancedTag, "expected one Advanced disclosure inside the storage panel");
  assert.doesNotMatch(advancedTag[0], /\sopen(\s|>|=)/);

  const advancedIndex = adminHtml.indexOf('data-ui="admin-storage-advanced"');
  const refreshIndex = adminHtml.indexOf('data-ui="admin-storage-tables-refresh-btn"');
  const quickIndex = adminHtml.indexOf('data-ui="admin-storage-quick-check-btn"');
  assert.ok(refreshIndex > 0 && quickIndex > refreshIndex);
  assert.ok(refreshIndex < advancedIndex, "Refresh stays in the primary row");
  assert.ok(quickIndex < advancedIndex, "Quick check stays in the primary row");

  const advancedOnly = [
    "maintenance-preview-btn",
    "maintenance-btn",
    "maintenance-cancel-btn",
    "reclaim-dialog",
    "reclaim-rehearse-btn",
    "reclaim-run-btn",
    "reclaim-stop-btn",
    "rebuild-btn",
    "rebuild-cancel-btn",
    "rebuild-rollback-btn",
    "rebuild-backup-delete-btn",
    "diagnostic-btn",
    "diagnostic-cancel-btn",
    "diagnostic-export-btn"
  ];
  for (const token of advancedOnly) {
    const index = adminHtml.indexOf(`data-ui="admin-storage-${token}"`);
    assert.ok(index > advancedIndex, `${token} must sit inside the Advanced disclosure`);
  }

  const reclaimPanelIndex = adminHtml.indexOf('id="admin-storage-reclaim-panel"');
  assert.ok(
    reclaimPanelIndex > advancedIndex,
    "the shrink panel must sit inside the Advanced disclosure"
  );

  assert.ok(
    adminHtml.indexOf('data-ui="admin-storage-reclaim-live"') > 0,
    "a live reclaim needs a body-level progress line"
  );
  assert.ok(
    adminHtml.indexOf('data-ui="admin-storage-maintenance-status-stop-btn"') > 0,
    "maintenance needs a body-level Stop"
  );
  assert.ok(
    adminHtml.indexOf('data-ui="admin-storage-rebuild-status-stop-btn"') > 0,
    "rebuild needs a body-level Stop"
  );
  const maintenanceStatusTag = adminHtml.match(
    /<div[^>]*data-ui="admin-storage-maintenance-status"[^>]*>/
  );
  assert.ok(maintenanceStatusTag, "expected the maintenance status line");
  assert.match(maintenanceStatusTag[0], /\bhidden\b/);

  const advancedBlock = adminHtml.slice(advancedIndex, adminHtml.indexOf("</details>", advancedIndex));
  assert.doesNotMatch(
    advancedBlock,
    /admin-storage-reclaim-modal/,
    "the live reclaim modal stays outside Advanced"
  );
  assert.doesNotMatch(
    advancedBlock,
    /admin-storage-reclaim-live/,
    "a live reclaim keeps progress and Stop in the panel body"
  );
  assert.doesNotMatch(
    advancedBlock,
    /admin-storage-maintenance-status-stop-btn/,
    "maintenance Stop must be reachable without opening Advanced"
  );
  assert.doesNotMatch(
    advancedBlock,
    /admin-storage-rebuild-status-stop-btn/,
    "rebuild Stop must be reachable without opening Advanced"
  );
});

test("Advanced groups follow the order of consequence", () => {
  const adminHtml = readFileSync(new URL("../../../admin.html", import.meta.url), "utf8");
  const labels = [...adminHtml.matchAll(/admin-storage-advanced-group-label">([^<]+)</g)].map(
    match => match[1]
  );

      assert.deepEqual(labels, ["Cleanup", "Shrink", "Rebuild", "Backups", "Audit"]);
  assert.match(adminHtml, /Cleanup, shrink, rebuild, rollback, delete, and the full audit/);
  assert.match(
    adminHtml,
    /Run maintenance deletes older saved feed versions, then compacts; compaction cannot be interrupted\./
  );
  assert.doesNotMatch(adminHtml, />Rollback copy</);
});

test("irreversible storage actions state their cost and carry the warning tooltip tone", () => {
  const adminHtml = readFileSync(new URL("../../../admin.html", import.meta.url), "utf8");
  const warningTokens = [
    "maintenance-btn",
    "rebuild-btn",
    "rebuild-rollback-btn",
    "rebuild-backup-delete-btn"
  ];

  for (const token of warningTokens) {
    const tag = adminHtml.match(
      new RegExp(`<button[^>]*data-ui="admin-storage-${token}"[^>]*>`)
    );
    assert.ok(tag, `expected the ${token} control`);
    assert.match(tag[0], /data-tooltip-tone="warning"/, `${token} needs the warning tone`);
  }

  assert.match(adminHtml, /Copies the whole database first/);
  assert.match(adminHtml, /Restores the retained copy and consumes it/);
  assert.match(adminHtml, /Irreversible;/);
  assert.match(adminHtml, /Runs the pass the bridge would run on its own/);
  assert.match(
    adminHtml,
    /data-ui="admin-storage-retained-copy"[^>]*class="admin-storage-retained-copy"[^>]*hidden/
  );
});

test("the storage panel states check cost once and keeps the empty state short", () => {
  const adminHtml = readFileSync(new URL("../../../admin.html", import.meta.url), "utf8");
  const costMentions = adminHtml.match(/can take hours/g) ?? [];

  assert.equal(
    costMentions.length,
    1,
    "how long the audit takes belongs in the one sentence beside its result line"
  );
  assert.match(adminHtml, /Quick check takes seconds and reports a snapshot from when it ran/);
  assert.match(adminHtml, /No full audit has run yet/);
  assert.doesNotMatch(adminHtml, /Quick check is the routine health check/);
  assert.doesNotMatch(adminHtml, /Database storage details load once after startup/);
  assert.match(
    renderStorageDiagnosticHtml({ status: "idle" }, formatBytes, { embedded: true }),
    /Run Quick check above for exact row counts and saved-source details/
  );
  assert.match(
    renderStorageDiagnosticHtml({ status: "idle" }, formatBytes),
    /Run Full storage audit for exact table and index allocation/
  );
});

test("shared storage formatting keeps both renderers at their pre-change output", () => {
  const rows = [
    { name: "source_registry_rows", bytes: 0, tableBytes: 0, indexBytes: 0, share: 0, rowCount: 0, sampledRows: 0 },
    { name: "task_events", bytes: 1, tableBytes: 1, indexBytes: 0, share: 0.0005, rowCount: 1, sampledRows: 0 },
    { name: "<unsafe&table>", bytes: 12, tableBytes: 12, indexBytes: 0, share: -0.2, rowCount: 12, sampledRows: 0 },
    { name: "source_runs", bytes: 100, tableBytes: 100, indexBytes: 0, share: "not-a-share", rowCount: 100, sampledRows: 0 }
  ];
  const tableSizes = {
    status: "ok", method: "dbstat", estimated: false, complete: true,
    capturedAt: "", durationMs: 0, budgetMs: null,
    databaseBytes: 1_000, allocatedBytes: 800, freelistBytes: 0,
    tables: rows, otherBytes: 0, truncated: false
  };
  const diagnostic = {
    status: "complete", databaseBytes: 1_000, walBytes: 0, capturedAt: "", durationMs: 0,
    tableSizes: {
      status: "ok", method: "dbstat", allocatedBytes: 800, freelistBytes: 0,
      tables: rows, otherBytes: 0
    }
  };
  const tablesHtml = renderStorageTablesHtml(tableSizes, formatBytes);
  const diagnosticHtml = renderStorageDiagnosticHtml(diagnostic, formatBytes);
  const sha256 = value => createHash("sha256").update(value).digest("hex");

  // Full-output SHA-256 recorded from both renderers before the shared helpers moved.
  assert.equal(sha256(tablesHtml), "c96aed91003db74735da8d864e56e77e0fba0de148ed99c3d1a84ada5cdd4544");
  assert.equal(sha256(diagnosticHtml), "4b4cad2fcc72e094890a211589b4c1290443f1aa6af64d391179492791b204f9");
  assert.match(tablesHtml, /Source registry <code class="admin-storage-table-code">source_registry_rows<\/code>/);
  assert.match(diagnosticHtml, /<span class="admin-storage-table-label" role="cell">source_registry_rows<\/span>/);
  assert.doesNotMatch(diagnosticHtml, /Source registry/);
  assert.match(tablesHtml, /Last checked<\/span>\s*<strong class="admin-storage-stat-value">Not recorded<\/strong>/);
  assert.match(diagnosticHtml, /Captured<\/dt>\s*<dd>Not recorded<\/dd>/);
  for (const html of [tablesHtml, diagnosticHtml]) {
    assert.match(html, /data-table-name="source_registry_rows"[\s\S]*?style="width:0%"[\s\S]*?<span>0%<\/span>/);
    assert.match(html, /data-table-name="task_events"[\s\S]*?style="width:0\.05%"[\s\S]*?<span>&lt;0\.1%<\/span>/);
    assert.match(html, /data-table-name="&lt;unsafe&amp;table&gt;"[\s\S]*?style="width:0%"[\s\S]*?<span>—<\/span>/);
    assert.match(html, /data-table-name="source_runs"[\s\S]*?style="width:12\.5%"[\s\S]*?<span>12\.5%<\/span>/);
    assert.doesNotMatch(html, /<unsafe&table>/);
  }
});
