import test from "node:test";
import assert from "node:assert/strict";
import {
  requestConfirmationDialog,
  requestTextInputDialog
} from "../../../frontend/local-data/profile-name-dialog.js";
import { createFakeDocument } from "./helpers/browser-test-helpers.mjs";

test("confirmation dialog falls back to window.confirm outside the browser DOM", async () => {
  let confirmCalls = 0;
  global.window = {
    confirm: message => {
      confirmCalls += 1;
      return /cannot be undone/i.test(String(message || ""));
    }
  };

  const result = await requestConfirmationDialog({
    title: "Delete selected sources?",
    description: "Delete 2 selected source(s) from registry? This cannot be undone."
  });

  assert.equal(result, true);
  assert.equal(confirmCalls, 1);
});

test("text input dialog becomes visible, focuses the field, and restores trigger focus on cancel", async () => {
  const previousDocument = global.document;
  const previousWindow = global.window;
  const doc = createFakeDocument();
  const trigger = doc.createElement("button");
  doc.body.appendChild(trigger);
  trigger.focus();
  global.document = doc;
  global.window = doc.defaultView;

  try {
    const pending = requestTextInputDialog({
      title: "Sign in",
      label: "Profile name",
      defaultValue: "Andrea"
    });

    const overlay = doc.find(node => typeof node.className === "string" && node.className.includes("popup-overlay"));
    const panel = doc.find(node => typeof node.className === "string" && node.className.includes("popup "));
    const input = doc.find(node => node.tagName === "INPUT");
    const cancelBtn = doc.find(
      node => typeof node.className === "string" && node.className.includes("local-auth-dialog-cancel")
    );
    const submitBtn = doc.find(
      node => typeof node.className === "string" && node.className.includes("local-auth-dialog-submit")
    );

    assert.ok(overlay);
    assert.ok(panel);
    assert.match(overlay.className, /\bpopup-overlay-visible\b/);
    assert.match(panel.className, /\bpopup-visible\b/);
    assert.match(cancelBtn.className, /\bpopup-btn-secondary\b/);
    assert.match(submitBtn.className, /\bpopup-btn-primary\b/);
    assert.equal(doc.activeElement, input);
    assert.equal(input.selected, true);

    cancelBtn.dispatch("click");
    const result = await pending;
    assert.equal(result, null);
    assert.equal(doc.activeElement, trigger);
  } finally {
    global.document = previousDocument;
    global.window = previousWindow;
  }
});

test("confirmation dialog becomes visible, focuses confirm, and resolves on enter", async () => {
  const previousDocument = global.document;
  const previousWindow = global.window;
  const doc = createFakeDocument();
  const trigger = doc.createElement("button");
  doc.body.appendChild(trigger);
  trigger.focus();
  global.document = doc;
  global.window = doc.defaultView;

  try {
    const pending = requestConfirmationDialog({
      title: "Delete selected sources?",
      description: "Delete 2 selected source(s) from registry? This cannot be undone."
    });

    const overlay = doc.find(node => typeof node.className === "string" && node.className.includes("popup-overlay"));
    const panel = doc.find(node => typeof node.className === "string" && node.className.includes("popup "));
    const cancelBtn = doc.find(
      node => typeof node.className === "string" && node.className.includes("local-auth-dialog-cancel")
    );
    const confirmBtn = doc.find(
      node => typeof node.className === "string" && node.className.includes("local-auth-dialog-submit")
    );

    assert.ok(overlay);
    assert.ok(panel);
    assert.match(overlay.className, /\bpopup-overlay-visible\b/);
    assert.match(panel.className, /\bpopup-visible\b/);
    assert.match(cancelBtn.className, /\bpopup-btn-secondary\b/);
    assert.match(confirmBtn.className, /\bpopup-btn-primary\b/);
    assert.equal(doc.activeElement, confirmBtn);

    doc.dispatch("keydown", { key: "Enter" });
    const result = await pending;
    assert.equal(result, true);
    assert.equal(doc.activeElement, trigger);
  } finally {
    global.document = previousDocument;
    global.window = previousWindow;
  }
});
