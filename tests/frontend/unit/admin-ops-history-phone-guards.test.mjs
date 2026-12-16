import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { ruleBodies } from "./helpers/dom-test-helpers.mjs";

const repoRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..", "..", "..");
const adminCss = fs.readFileSync(path.join(repoRoot, "styles", "admin.css"), "utf8");
const css = adminCss.replace(/\/\*[\s\S]*?\*\//g, "");
const mediaBlocks = [...css.matchAll(/@media([^{]*)\{/g)].map((match) => {
  const condition = match[1].trim();
  const start = match.index + match[0].length;
  let depth = 1;
  let index = start;
  while (index < css.length && depth > 0) {
    if (css[index] === "{") depth += 1;
    else if (css[index] === "}") depth -= 1;
    index += 1;
  }
  return { condition, body: css.slice(start, index - 1) };
});

test("phone operations history rows stack every value with a label instead of a clipped grid", () => {
  // The phone card is about 200px wide. Five fluid columns plus the shared
  // fixed 52px row height left only a few pixels per cell, hid Finished, and
  // clipped or blanked every value under Android text scaling. The phone
  // layout must drop the squeezed table header, let the row grow, and show
  // each cell as a stacked label/value line. Desktop rules stay untouched.
  const narrowBlock = mediaBlocks
    .filter((block) => block.condition === "(max-width: 520px)")
    .map((block) => block.body)
    .join("\n");

  for (const selector of [
    ".admin-ops-current-runs > .jobs-table-header",
    ".admin-ops-completed-runs > .jobs-table-header",
  ]) {
    assert.ok(
      ruleBodies(narrowBlock, selector).some((body) => /display:\s*none/.test(body)),
      `${selector} must be hidden on phones; each stacked cell carries its own label`
    );
  }

  const rowBody = ruleBodies(narrowBlock, ".admin-ops-history-row").join("\n");
  assert.match(rowBody, /grid-template-columns:\s*minmax\(0, 1fr\)/);
  assert.match(rowBody, /height:\s*auto/);
  assert.match(rowBody, /max-height:\s*none/);
  assert.match(rowBody, /overflow:\s*visible/);
  assert.match(rowBody, /flex:\s*0 0 auto/, "older-run rows sit in a fixed-height flex scroller and must not shrink");
  assert.doesNotMatch(rowBody, /minmax\(0, 0\.\d+fr\)/, "the five squeezed columns must not come back");
  assert.doesNotMatch(rowBody, /height:\s*var\(--admin-source-row-height/, "a fixed row height clips scaled text");

  const cellBody = ruleBodies(narrowBlock, ".admin-ops-history-row > .admin-cell:nth-child(n)").join("\n");
  assert.match(cellBody, /display:\s*grid/);
  assert.match(cellBody, /overflow:\s*visible/);
  assert.match(cellBody, /text-overflow:\s*clip/);
  assert.match(cellBody, /white-space:\s*normal/);
  assert.match(cellBody, /overflow-wrap:\s*anywhere/);

  const labelBody = ruleBodies(narrowBlock, ".admin-ops-history-row > .admin-cell::before").join("\n");
  assert.match(labelBody, /content:\s*attr\(data-label\)/);
  assert.match(labelBody, /display:\s*block/);

  const chipBody = ruleBodies(
    narrowBlock,
    ".admin-ops-history-row > .admin-cell:nth-child(2) .admin-status-chip"
  ).join("\n");
  assert.match(chipBody, /max-width:\s*100%/);
  assert.match(chipBody, /white-space:\s*normal/);

  // No value cell may be hidden on the phone. The only allowed display:none is
  // the Actions cell when a row has no button at all.
  const hiddenRows = [];
  for (const match of narrowBlock.matchAll(/([^{}]+)\{([^{}]*)\}/g)) {
    if (!/display:\s*none/.test(match[2])) continue;
    for (const selector of match[1].split(",").map((part) => part.trim())) {
      if (!selector.includes(".admin-ops-history-row")) continue;
      if (selector === ".admin-ops-history-row > .admin-ops-history-actions:empty") continue;
      hiddenRows.push(selector);
    }
  }
  assert.deepEqual(hiddenRows, [], "phone run rows must not hide any value cell");
});
