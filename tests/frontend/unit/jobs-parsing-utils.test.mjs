import test from "node:test";
import assert from "node:assert/strict";
import { parseCSVLarge } from "../../../frontend/jobs/parsing-utils.js";

test("jobs parsing utils prefers alternate employer over untrustworthy label", () => {
  const csv = [
    "Company,Company Name,City,Country,Title,Job Link",
    "giant enemy crab,Actual Studio,Amsterdam,NL,Gameplay Engineer,https://example.com/jobs/77"
  ].join("\n");

  const rows = parseCSVLarge(csv, {});
  assert.equal(rows.length, 1);
  assert.equal(rows[0].company, "Actual Studio");
});

test("jobs parsing utils preserves untrustworthy employer as unknown company", () => {
  const csv = [
    "Company,City,Country,Title,Job Link",
    "FarBridge,Amsterdam,NL,Gameplay Engineer,https://example.com/jobs/88"
  ].join("\n");

  const rows = parseCSVLarge(csv, {});
  assert.equal(rows.length, 1);
  assert.equal(rows[0].company, "Unknown company");
});

test("jobs parsing utils parses gviz CSV with studio and job title aliases and source contact links", () => {
  const csv = [
    '"Studio\\n(Featured listings in blue)\\n(Most recent in orange)","",City,"",Country,"",Job Title,"",Source/Contact,""',
    'Cosmic Dino Studio,"",Brisbane,"",Australia,"",CFX Artist,"",https://example.com/jobs/cfx,""',
    '20STM,"",Brussels,"",Belgium,"",Production Assistant,"",jobs@20stm.com,""'
  ].join("\n");

  const rows = parseCSVLarge(csv, {});
  assert.equal(rows.length, 2);
  assert.equal(rows[0].title, "CFX Artist");
  assert.equal(rows[0].company, "Cosmic Dino Studio");
  assert.equal(rows[0].city, "Brisbane");
  assert.equal(rows[0].country, "Australia");
  assert.equal(rows[0].jobLink, "https://example.com/jobs/cfx");
  assert.equal(rows[1].title, "Production Assistant");
  assert.equal(rows[1].company, "20STM");
  assert.equal(rows[1].jobLink, "");
});

test("jobs parsing utils prefers a real title header over job category in flattened headers", () => {
  const csv = [
    "Company Category,Company Name,Job Category,Job Title,City,Country,Link",
    "Developer,Studio A,Art,Senior Design Director,Los Angeles,United States,https://example.com/jobs/title"
  ].join("\n");

  const rows = parseCSVLarge(csv, {});
  assert.equal(rows.length, 1);
  assert.equal(rows[0].title, "Senior Design Director");
  assert.equal(rows[0].company, "Studio A");
});
