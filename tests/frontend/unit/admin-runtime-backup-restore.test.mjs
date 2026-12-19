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
    "admin-storage-backup-status"
  ]) {
    const index = html.indexOf(`id="${id}"`);
    assert.ok(index > advancedIndex, `${id} must sit inside Advanced`);
  }
  const restoreTag = html.match(/<button[^>]*id="admin-storage-backup-restore-btn"[^>]*>/);
  assert.ok(restoreTag);
  assert.match(restoreTag[0], /data-tooltip-tone="warning"/);
});

test("storage controller lists runtime backups and posts confirmed restore with the admin token", async () => {
  const calls = [];
  const postCalls = [];
  const select = createElement();
  const restoreBtn = createElement({ hidden: true });
  const status = createElement();
  const controller = createStorageBreakdownController({
    refs: {
      adminStorageBackupSelectEl: select,
      adminStorageBackupRestoreBtnEl: restoreBtn,
      adminStorageBackupStatusEl: status
    },
    getBridge: async (path, options) => {
      calls.push({ path, options });
      return {
        ok: true,
        backups: [
          {
            backupId: "runtime-backup-20261219T103000Z",
            createdAt: "2026-12-19T10:30:00Z",
            appVersion: "1.2.3",
            fileCount: 4
          }
        ],
        count: 1,
        policy: { dailyKeep: 7, weeklyKeep: 4, preChangeRetentionDays: 30 }
      };
    },
    postBridge: async (path, payload, options) => {
      postCalls.push({ path, payload, options });
      return { ok: false, errorCode: "backup_busy", error: "active pipeline", busy: [] };
    },
    formatBytes: value => `${value} B`,
    confirmDelete: () => true,
    requestAdminToken: () => "secret-token"
  });

  const rows = await controller.loadRuntimeBackups();

  assert.equal(rows.length, 1);
  assert.equal(calls[0].path, "/ops/backups");
  assert.match(select.innerHTML, /runtime-backup-20261219T103000Z/);
  assert.match(select.innerHTML, /v1\.2\.3/);
  assert.equal(restoreBtn.hidden, false);

  select.value = "runtime-backup-20261219T103000Z";
  const result = await controller.restoreRuntimeBackup();

  assert.equal(result.errorCode, "backup_busy");
  assert.equal(postCalls.length, 1);
  assert.equal(postCalls[0].path, "/ops/backups/restore");
  assert.deepEqual(postCalls[0].payload, {
    backupId: "runtime-backup-20261219T103000Z",
    confirm: true
  });
  assert.equal(postCalls[0].options.headers["X-Admin-Token"], "secret-token");
  assert.ok(postCalls[0].options.allowStatuses.includes(409));
  assert.equal(postCalls[0].options.affectsReachability, false);
  assert.match(status.textContent, /active pipeline/);
});
