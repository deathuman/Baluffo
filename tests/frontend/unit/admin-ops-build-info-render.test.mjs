import test from "node:test";
import assert from "node:assert/strict";
import {
  renderAdminBuildInfo,
  renderAdminOpsKpis
} from "../../../frontend/admin/render.js";
import { createButtonMapEl as makeEl } from "./helpers/dom-test-helpers.mjs";

test("admin render: build identity moves from the KPI grid to the footer", () => {
  const versionOnlyEl = makeEl();
  renderAdminOpsKpis(versionOnlyEl, {}, "healthy", { appVersion: "0.3.040" });
  assert.doesNotMatch(versionOnlyEl.innerHTML, /0\.3\.040/);
  assert.doesNotMatch(versionOnlyEl.innerHTML, /Running 0\.3\.040/);

  const kpiEl = makeEl();
  renderAdminOpsKpis(kpiEl, {}, "healthy", {
    appVersion: "0.3.040",
    buildCommit: "d0b055f00ce12823c9a971d3b02ebb927b67d49f",
    buildAt: "2026-11-07T20:40:13.165Z"
  });
  assert.doesNotMatch(kpiEl.innerHTML, /Build d0b055f0/);

  const buildEl = makeEl();
  renderAdminBuildInfo(buildEl, {
    buildCommit: "d0b055f00ce12823c9a971d3b02ebb927b67d49f",
    buildAt: "2026-11-07T20:40:13.165Z"
  });
  assert.equal(buildEl.textContent, "Build d0b055f0, 2026-11-07T20:40:13.165Z");
  assert.equal(buildEl.hidden, false);

  const emptyEl = makeEl();
  renderAdminBuildInfo(emptyEl, {});
  assert.equal(emptyEl.textContent, "");
  assert.equal(emptyEl.hidden, true);
});
