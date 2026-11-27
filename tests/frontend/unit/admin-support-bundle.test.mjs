import test from "node:test";
import assert from "node:assert/strict";
import { createSupportBundleController } from "../../../frontend/admin/app/support-bundle.js";
import { getBridge } from "../../../frontend/admin/data-source.js";

function createFixture(overrides = {}) {
  const listeners = new Map();
  const button = {
    textContent: "Download support bundle",
    disabled: false,
    attrs: {},
    addEventListener(type, handler) {
      listeners.set(type, handler);
    },
    setAttribute(name, value) {
      this.attrs[name] = value;
    },
    removeAttribute(name) {
      delete this.attrs[name];
    }
  };
  const refs = {
    adminInstallIdentityEl: { hidden: false },
    adminInstallIdEl: { hidden: false, textContent: "", title: "" },
    adminInstallSeparatorEl: { hidden: false },
    adminDataPathEl: { hidden: false, textContent: "", title: "" },
    adminSupportBundleBtnEl: button
  };
  const calls = [];
  const saved = [];
  const toasts = [];
  const errors = [];
  let resolveBridge;
  let rejectBridge;
  const getBridge = (path, options) => {
    calls.push({ path, options });
    return new Promise((resolve, reject) => {
      resolveBridge = resolve;
      rejectBridge = reject;
    });
  };
  const controller = createSupportBundleController({
    refs,
    getBridge,
    showToast: (message, tone) => toasts.push({ message, tone }),
    logAdminError: (...args) => errors.push(args),
    saveBlob: (filename, blob) => saved.push({ filename, blob }),
    now: () => new Date("2026-11-27T11:22:33.000Z"),
    ...overrides
  });
  return {
    refs,
    button,
    listeners,
    calls,
    saved,
    toasts,
    errors,
    controller,
    resolveBridge: value => resolveBridge(value),
    rejectBridge: error => rejectBridge(error)
  };
}

test("support bundle identity shows the short install id and data path", () => {
  const { refs, controller } = createFixture();

  controller.setIdentity({ installId: "install_abc12345", dataDir: "C:/Baluffo/data" });

  assert.equal(refs.adminInstallIdentityEl.hidden, false);
  assert.equal(refs.adminInstallIdEl.textContent, "Install …abc12345");
  assert.equal(refs.adminInstallIdEl.title, "install_abc12345");
  assert.equal(refs.adminDataPathEl.textContent, "C:/Baluffo/data");
  assert.equal(refs.adminDataPathEl.title, "C:/Baluffo/data");
  assert.equal(refs.adminInstallSeparatorEl.hidden, false);
});

test("support bundle identity hides the row when bootstrap has no identity", () => {
  const { refs, controller } = createFixture();

  controller.setIdentity({});

  assert.equal(refs.adminInstallIdentityEl.hidden, true);
  assert.equal(refs.adminInstallIdEl.hidden, true);
  assert.equal(refs.adminDataPathEl.hidden, true);
  assert.equal(refs.adminInstallSeparatorEl.hidden, true);
});

test("support bundle download requests a blob and saves the fallback filename", async () => {
  const fixture = createFixture();
  const { controller, calls, saved, toasts, button } = fixture;
  controller.setIdentity({ installId: "install_abc12345", dataDir: "C:/Baluffo/data" });

  const pending = controller.download();
  assert.equal(button.disabled, true);
  assert.equal(button.attrs["aria-busy"], "true");
  assert.equal(button.textContent, "Preparing…");

  const blob = {};
  fixture.resolveBridge(blob);
  await pending;

  assert.deepEqual(calls, [{
    path: "/ops/support-bundle",
    options: {
      responseType: "blob",
      timeoutMs: 30000,
      affectsReachability: false
    }
  }]);
  assert.deepEqual(saved, [{
    filename: "baluffo-support-abc12345-20261127T112233Z.zip",
    blob
  }]);
  assert.deepEqual(toasts, [{ message: "Support bundle downloaded", tone: "success" }]);
  assert.equal(button.disabled, false);
  assert.equal(button.attrs["aria-busy"], undefined);
  assert.equal(button.textContent, "Download support bundle");
});

test("support bundle download restores the button and reports a failure", async () => {
  const fixture = createFixture();
  const { controller, errors, toasts, button } = fixture;

  const pending = controller.download();
  fixture.rejectBridge(new Error("bridge offline"));
  await pending;

  assert.equal(button.disabled, false);
  assert.equal(button.textContent, "Download support bundle");
  assert.equal(errors.length, 1);
  assert.deepEqual(toasts, [{ message: "Could not build support bundle", tone: "error" }]);
});

test("support bundle download ignores a second click while one is running", async () => {
  const fixture = createFixture();
  const { controller, calls } = fixture;

  const first = controller.download();
  const second = controller.download();
  fixture.resolveBridge({});
  await Promise.all([first, second]);

  assert.equal(calls.length, 1);
});

test("support bundle init binds the footer button once", () => {
  const { controller, listeners } = createFixture();

  controller.init();
  controller.init();

  assert.equal(listeners.size, 1);
  assert.equal(typeof listeners.get("click"), "function");
});

test("getBridge returns a blob when responseType is blob", async () => {
  const originalFetch = globalThis.fetch;
  globalThis.fetch = async () => new Response("zip-bytes", { status: 200 });
  try {
    const blob = await getBridge("http://127.0.0.1:9", "/ops/support-bundle", {
      responseType: "blob",
      timeoutMs: 1000
    });

    assert.equal(await blob.text(), "zip-bytes");
  } finally {
    globalThis.fetch = originalFetch;
  }
});
