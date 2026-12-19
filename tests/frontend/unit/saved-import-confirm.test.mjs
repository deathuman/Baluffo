import test from "node:test";
import assert from "node:assert/strict";
import { runImportBackup } from "../../../frontend/saved/app/backup.js";

function importFile(payload) {
  return {
    name: "backup.json",
    type: "application/json",
    text: async () => JSON.stringify(payload)
  };
}

const payload = {
  schemaVersion: 1,
  savedJobs: [{ jobKey: "incoming-1", title: "Incoming Job" }],
  attachments: [{ id: "att-incoming", jobKey: "incoming-1" }],
  activityLog: []
};

const preview = {
  uid: "user-1",
  profileName: "Andrea",
  current: { savedJobs: 3, attachments: 2, attachmentFiles: 1 },
  incoming: { savedJobs: 1, attachments: 1, attachmentFiles: 0 }
};

function makeDeps({ confirmResult }) {
  const state = {
    importCalls: [],
    importOptions: [],
    toasts: [],
    messages: [],
    refreshed: 0
  };
  const deps = {
    currentUser: { uid: "user-1", name: "Andrea" },
    savedPageService: {
      isAvailable: () => true,
      previewBackupImport: async uid => {
        assert.equal(uid, "user-1");
        return { ok: true, data: preview };
      },
      importProfileData: async (uid, incomingPayload, options) => {
        state.importCalls.push({ uid, incomingPayload });
        state.importOptions.push(options);
        return { ok: true, data: { created: 1, updated: 0, skippedInvalid: 0 } };
      }
    },
    showToast: (message, tone) => state.toasts.push({ message, tone }),
    refreshActivityLog: async () => {},
    refreshPreImportCopies: async () => {
      state.refreshed += 1;
    },
    confirmImport: async message => {
      state.messages.push(message);
      return confirmResult;
    }
  };
  return { deps, state };
}

test("import asks for confirmation with a short summary and does nothing when cancelled", async () => {
  const { deps, state } = makeDeps({ confirmResult: false });
  await runImportBackup(importFile(payload), deps);

  assert.equal(state.messages.length, 1);
  assert.match(state.messages[0], /Andrea/);
  assert.match(state.messages[0], /3 saved jobs/);
  assert.match(state.messages[0], /2 attachments/);
  assert.match(state.messages[0], /1 saved jobs/);
  assert.match(state.messages[0], /timestamped copy/);
  assert.equal(state.importCalls.length, 0);
  assert.equal(state.refreshed, 0);
  assert.ok(state.toasts.some(toast => /cancelled/i.test(toast.message)));
});

test("confirmed import sends confirm true and refreshes pre-import copies", async () => {
  const { deps, state } = makeDeps({ confirmResult: true });
  await runImportBackup(importFile(payload), deps);

  assert.equal(state.importCalls.length, 1);
  assert.equal(state.importCalls[0].uid, "user-1");
  assert.deepEqual(state.importOptions[0], { confirm: true });
  assert.equal(state.refreshed, 1);
  assert.ok(state.toasts.some(toast => toast.tone === "success"));
});
