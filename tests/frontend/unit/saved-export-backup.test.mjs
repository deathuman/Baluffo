import test from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { runExportBackup } from "../../../frontend/saved/app/backup.js";

function installDom() {
  const state = {
    appended: [],
    clicked: [],
    revoked: [],
    blob: null
  };
  const originalDocument = globalThis.document;
  const originalCreateObjectURL = URL.createObjectURL;
  const originalRevokeObjectURL = URL.revokeObjectURL;
  let counter = 0;
  globalThis.document = {
    createElement(tag) {
      assert.equal(tag, "a");
      return {
        href: "",
        download: "",
        click() {
          state.clicked.push({ href: this.href, download: this.download });
        },
        remove() {}
      };
    },
    body: {
      appendChild(el) {
        state.appended.push(el);
      }
    }
  };
  URL.createObjectURL = blob => {
    counter += 1;
    state.blob = blob;
    return `blob:test-${counter}`;
  };
  URL.revokeObjectURL = url => {
    state.revoked.push(url);
  };
  return {
    state,
    restore() {
      globalThis.document = originalDocument;
      URL.createObjectURL = originalCreateObjectURL;
      URL.revokeObjectURL = originalRevokeObjectURL;
    }
  };
}

function makeDeps(toasts, overrides = {}) {
  return {
    currentUser: { uid: "local_andrea" },
    savedPageService: {
      isAvailable: () => true,
      getBackupExportUrl: (uid, options) => `http://127.0.0.1:18878/desktop-local-data/backup/export-file?uid=${uid}&includeFiles=${options.includeFiles ? 1 : 0}`,
      ...overrides
    },
    includeFiles: true,
    showToast: (message, tone, options) => toasts.push({ message, tone, options })
  };
}

test("direct export fetches the file and starts a blob download with a neutral toast", async () => {
  const originalFetch = globalThis.fetch;
  const dom = installDom();
  const toasts = [];
  const fetchCalls = [];
  const blob = new Blob(["zip-bytes"], { type: "application/zip" });
  globalThis.fetch = async url => {
    fetchCalls.push(url);
    return { ok: true, blob: async () => blob };
  };
  try {
    await runExportBackup(makeDeps(toasts));
  } finally {
    globalThis.fetch = originalFetch;
    dom.restore();
  }

  assert.deepEqual(fetchCalls, [
    "http://127.0.0.1:18878/desktop-local-data/backup/export-file?uid=local_andrea&includeFiles=1"
  ]);
  assert.equal(dom.state.clicked.length, 1);
  assert.match(dom.state.clicked[0].href, /^blob:test-/);
  assert.match(dom.state.clicked[0].download, /^baluffo-backup-local_andrea-\d{4}-\d{2}-\d{2}\.zip$/);
  assert.equal(dom.state.blob, blob);
  assert.deepEqual(dom.state.revoked, ["blob:test-1"]);
  assert.deepEqual(toasts, [
    {
      message: "Backup download requested. Check your browser downloads.",
      tone: "success",
      options: undefined
    }
  ]);
});

test("direct export shows an error and starts no download when the request fails", async () => {
  const originalFetch = globalThis.fetch;
  const originalConsoleError = console.error;
  const dom = installDom();
  const toasts = [];
  console.error = () => {};
  globalThis.fetch = async () => ({ ok: false, status: 500 });
  try {
    await runExportBackup(makeDeps(toasts));
  } finally {
    globalThis.fetch = originalFetch;
    console.error = originalConsoleError;
    dom.restore();
  }

  assert.equal(dom.state.clicked.length, 0);
  assert.deepEqual(toasts, [
    { message: "Could not export backup.", tone: "error", options: undefined }
  ]);
});

test("direct export shows an error and starts no download when fetch fails", async () => {
  const originalFetch = globalThis.fetch;
  const originalConsoleError = console.error;
  const dom = installDom();
  const toasts = [];
  console.error = () => {};
  globalThis.fetch = async () => {
    throw new TypeError("network down");
  };
  try {
    await runExportBackup(makeDeps(toasts));
  } finally {
    globalThis.fetch = originalFetch;
    console.error = originalConsoleError;
    dom.restore();
  }

  assert.equal(dom.state.clicked.length, 0);
  assert.deepEqual(toasts, [
    { message: "Could not export backup.", tone: "error", options: undefined }
  ]);
});

test("Saved Jobs include attachments checkbox is checked by default", () => {
  const html = readFileSync(new URL("../../../saved.html", import.meta.url), "utf8");
  const tag = html.match(/<input[^>]*id="export-include-files"[^>]*>/);
  assert.ok(tag);
  assert.match(tag[0], /\bchecked\b/);
});
