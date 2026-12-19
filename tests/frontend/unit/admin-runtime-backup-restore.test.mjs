import test from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";

import { createStorageBreakdownController } from "../../../frontend/admin/app/storage-breakdown.js";
import { createElement } from "./helpers/admin-controller-test-helpers.mjs";

test("admin shell places runtime backup controls inside Advanced", () => {
  const html = readFileSync(new URL("../../../admin.html", import.meta.url), "utf8");
  const advancedIndex = html.indexOf('data-ui="admin-storage-advanced"');
  assert.ok(advancedIndex > 0);
  for (const id of [
    "admin-storage-backup-select",
    "admin-storage-backup-refresh-btn",
    "admin-storage-backup-restore-btn",
    "admin-storage-backup-download-btn",
    "admin-storage-backup-download-meta",
    "admin-storage-backup-upload-btn",
    "admin-storage-backup-upload-input",
    "admin-storage-backup-status"
  ]) {
    const index = html.indexOf(`id="${id}"`);
    assert.ok(index > advancedIndex, `${id} must sit inside Advanced`);
  }
  const restoreTag = html.match(/<button[^>]*id="admin-storage-backup-restore-btn"[^>]*>/);
  assert.ok(restoreTag);
  assert.match(restoreTag[0], /data-tooltip-tone="warning"/);
});

test("storage controller lists runtime backups and posts confirmed restore without a token", async () => {
  const calls = [];
  const postCalls = [];
  const select = createElement();
  const restoreBtn = createElement({ hidden: true });
  const downloadBtn = createElement({ hidden: true });
  const downloadMeta = createElement();
  const status = createElement();
  const controller = createStorageBreakdownController({
    refs: {
      adminStorageBackupSelectEl: select,
      adminStorageBackupRestoreBtnEl: restoreBtn,
      adminStorageBackupDownloadBtnEl: downloadBtn,
      adminStorageBackupDownloadMetaEl: downloadMeta,
      adminStorageBackupStatusEl: status
    },
    resolveBridgeUrl: path => `http://127.0.0.1:8877${path}`,
    getBridge: async (path, options) => {
      calls.push({ path, options });
      return {
        ok: true,
        backups: [
          {
            backupId: "runtime-backup-20261219T103000Z",
            createdAt: "2026-12-19T10:30:00Z",
            appVersion: "1.2.3",
            fileCount: 4,
            bytes: 2048,
            kept: true
          }
        ],
        count: 1,
        keptBackupId: "runtime-backup-20261219T103000Z",
        keptBackup: {
          backupId: "runtime-backup-20261219T103000Z",
          createdAt: "2026-12-19T10:30:00Z",
          appVersion: "1.2.3",
          fileCount: 4,
          bytes: 2048,
          kept: true
        },
        keptAt: "2026-12-19T10:30:00Z",
        policy: { keepCount: 1, dailyKeep: 1, weeklyKeep: 1, preChangeRetentionDays: 30 }
      };
    },
    postBridge: async (path, payload, options) => {
      postCalls.push({ path, payload, options });
      return { ok: false, errorCode: "backup_busy", error: "active pipeline", busy: [] };
    },
    formatBytes: value => `${value} B`,
    confirmDelete: () => true
  });

  const rows = await controller.loadRuntimeBackups();

  assert.equal(rows.length, 1);
  assert.equal(calls[0].path, "/ops/backups");
  assert.match(select.innerHTML, /runtime-backup-20261219T103000Z/);
  assert.match(select.innerHTML, /v1\.2\.3/);
  assert.match(select.innerHTML, /kept/);
  assert.match(status.textContent, /Kept backup: 2026-12-19T10:30:00Z/);
  assert.match(status.textContent, /2048 B/);
  assert.equal(restoreBtn.hidden, false);
  assert.equal(downloadBtn.hidden, false);
  assert.match(downloadMeta.textContent, /Made 2026-12-19T10:30:00Z/);
  assert.match(downloadMeta.textContent, /2048 B/);
  assert.equal(
    controller.downloadLatestBackup(),
    "http://127.0.0.1:8877/ops/backups/download?backupId=runtime-backup-20261219T103000Z"
  );

  select.value = "runtime-backup-20261219T103000Z";
  const result = await controller.restoreRuntimeBackup();

  assert.equal(result.errorCode, "backup_busy");
  assert.equal(postCalls.length, 1);
  assert.equal(postCalls[0].path, "/ops/backups/restore");
  assert.deepEqual(postCalls[0].payload, {
    backupId: "runtime-backup-20261219T103000Z",
    confirm: true
  });
  assert.equal(postCalls[0].options.headers, undefined);
  assert.ok(postCalls[0].options.allowStatuses.includes(409));
  assert.equal(postCalls[0].options.affectsReachability, false);
  assert.match(status.textContent, /active pipeline/);
});

test("admin production wiring resolves backup download URLs against the bridge base", () => {
  const runtimeSource = readFileSync(new URL("../../../frontend/admin/app/runtime.js", import.meta.url), "utf8");
  const compositionSource = readFileSync(
    new URL("../../../frontend/admin/app/runtime/composition.js", import.meta.url),
    "utf8"
  );
  assert.match(runtimeSource, /resolveBridgeUrl:\s*path => `\$\{ADMIN_BRIDGE_BASE\}\$\{path\}`/);
  assert.match(compositionSource, /resolveBridgeUrl = path => path/);
  assert.match(compositionSource, /resolveBridgeUrl\s*\n?\s*\}\)/);
});

test("storage controller warns when the kept backup is older than 48 hours", async () => {
  const select = createElement();
  const downloadBtn = createElement({ hidden: true });
  const downloadMeta = createElement();
  const status = createElement();
  const controller = createStorageBreakdownController({
    refs: {
      adminStorageBackupSelectEl: select,
      adminStorageBackupDownloadBtnEl: downloadBtn,
      adminStorageBackupDownloadMetaEl: downloadMeta,
      adminStorageBackupStatusEl: status
    },
    getBridge: async () => ({
      ok: true,
      backups: [
        {
          backupId: "runtime-backup-20261217T100000Z",
          createdAt: "2026-12-17T10:00:00Z",
          appVersion: "1.2.3",
          fileCount: 4,
          bytes: 2048,
          kept: true
        }
      ],
      count: 1,
      keptBackupId: "runtime-backup-20261217T100000Z",
      keptBackup: {
        backupId: "runtime-backup-20261217T100000Z",
        createdAt: "2026-12-17T10:00:00Z",
        appVersion: "1.2.3",
        fileCount: 4,
        bytes: 2048,
        kept: true
      },
      backupAge: {
        lastBackupAt: "2026-12-17T10:00:00Z",
        age: "50h 0m",
        ageHours: 50,
        stale: true,
        warning: "Last backup is older than 48 hours."
      }
    }),
    formatBytes: value => `${value} B`,
    confirmDelete: () => true
  });

  await controller.loadRuntimeBackups();

  assert.equal(downloadBtn.hidden, false);
  assert.match(downloadMeta.textContent, /Made 2026-12-17T10:00:00Z/);
  assert.match(downloadMeta.textContent, /age 50h 0m/);
  assert.match(status.textContent, /Kept backup: 2026-12-17T10:00:00Z/);
  assert.match(status.textContent, /age 50h 0m/);
  assert.match(status.textContent, /older than 48 hours/);
  assert.equal(status.attributes["data-tone"], "warning");
});

test("storage controller previews an uploaded backup file and confirms the summary", async () => {
  const postCalls = [];
  const confirmations = [];
  const status = createElement();
  const input = createElement({
    files: [
      {
        name: "latest.zip",
        arrayBuffer: async () => new TextEncoder().encode("zip-bytes").buffer
      }
    ],
    value: "latest.zip"
  });
  const controller = createStorageBreakdownController({
    refs: {
      adminStorageBackupUploadInputEl: input,
      adminStorageBackupStatusEl: status,
      adminStorageBackupSelectEl: createElement(),
      adminStorageBackupRestoreBtnEl: createElement({ hidden: true })
    },
    getBridge: async () => ({ ok: true, backups: [], count: 0 }),
    postBridge: async (path, payload, options) => {
      postCalls.push({ path, payload, options });
      if (payload.confirm !== true) {
        return {
          ok: true,
          requiresConfirmation: true,
          summary: {
            appVersion: "2.0.0",
            createdAt: "2026-12-19T10:30:00Z",
            fileCount: 5,
            rowCounts: {
              totalDatabaseRows: 12,
              savedJobs: 3,
              attachments: 2,
              database: { registry_rows: 1 }
            }
          }
        };
      }
      return { ok: true, fileCount: 5, sqliteQuickCheck: "ok" };
    },
    confirmDelete: message => {
      confirmations.push(message);
      return true;
    },
    notify: () => {}
  });

  const result = await controller.restoreBackupFromFile();

  assert.equal(result.ok, true);
  assert.equal(postCalls.length, 2);
  assert.equal(postCalls[0].path, "/ops/backups/restore-upload");
  assert.equal(postCalls[0].payload.confirm, false);
  assert.equal(postCalls[0].payload.fileName, "latest.zip");
  assert.equal(postCalls[0].options.headers, undefined);
  assert.equal(postCalls[1].payload.confirm, true);
  assert.equal(postCalls[1].payload.archiveBase64, postCalls[0].payload.archiveBase64);
  assert.equal(confirmations.length, 1);
  assert.match(confirmations[0], /latest\.zip/);
  assert.match(confirmations[0], /app v2\.0\.0/);
  assert.match(confirmations[0], /2026-12-19T10:30:00Z/);
  assert.match(confirmations[0], /5 files/);
  assert.match(confirmations[0], /12 database rows/);
  assert.match(confirmations[0], /3 saved jobs/);
  assert.match(confirmations[0], /2 attachments/);
  assert.match(status.textContent, /Restored latest\.zip \(5 files\)\./);
});
