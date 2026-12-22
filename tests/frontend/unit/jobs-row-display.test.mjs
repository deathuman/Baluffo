import test from "node:test";
import assert from "node:assert/strict";

import { renderJobRowHtml } from "../../../frontend/jobs/render.js";

function render(job, options = {}) {
  return renderJobRowHtml(job, {
    fullCountryName: value => value,
    sanitizeUrl: value => value || "",
    getJobKeyForJob: () => "job_key",
    savedJobKeys: new Set(),
    isJobsApiReady: () => true,
    toContractClass: () => "unknown",
    capitalizeFirst: value => String(value || ""),
    ...options
  });
}

test("jobs render omits unknown or empty contract and type chips but keeps the cells", () => {
  const unknownHtml = render({
    id: "4f",
    title: "Security Analyst",
    company: "Scopely",
    sector: "Tech",
    city: "Tel Aviv",
    country: "Israel",
    workType: "Unknown",
    contractType: "Unknown"
  });
  assert.match(unknownHtml, /<div class="col-contract job-cell" data-label="Contract">\s*<\/div>/);
  assert.match(unknownHtml, /<div class="col-type job-cell" data-label="Type">\s*<\/div>/);
  assert.doesNotMatch(unknownHtml, /class="job-contract/);
  assert.doesNotMatch(unknownHtml, /class="job-tag/);
  assert.doesNotMatch(unknownHtml, />Unknown</);

  const emptyHtml = render({
    id: "4g",
    title: "Animator",
    company: "Studio",
    sector: "Game",
    city: "Rome",
    country: "Italy",
    contractType: ""
  });
  assert.doesNotMatch(emptyHtml, /class="job-contract/);
  assert.doesNotMatch(emptyHtml, /class="job-tag/);

  const knownHtml = render({
    id: "4h",
    title: "Technical Artist",
    company: "Studio",
    sector: "Game",
    city: "Rome",
    country: "Italy",
    workType: "Remote",
    contractType: "Full-time"
  });
  assert.match(knownHtml, /class="job-contract unknown">Full-time<\/span>/);
  assert.match(knownHtml, /class="job-tag remote">Remote<\/span>/);
});

test("jobs render blanks unknown company labels but keeps the row and company cell", () => {
  for (const company of ["Unknown", "Unknown company", "unknown COMPANY", "", "N/A"]) {
    const html = render({
      id: "5a",
      title: "Gameplay Engineer",
      company,
      sector: "Game",
      city: "Montreal",
      country: "Canada",
      workType: "Hybrid",
      contractType: "Full-time"
    });
    assert.match(html, /data-ui="job-row"/);
    assert.match(html, /Gameplay Engineer/);
    assert.match(html, /<div class="col-company job-cell" data-label="Company">\s*<span class="job-company-compact"><\/span>\s*<\/div>/);
    assert.doesNotMatch(html, />Unknown/);
  }

  const knownHtml = render({
    id: "5b",
    title: "Gameplay Engineer",
    company: "Ubisoft",
    city: "Montreal",
    country: "Canada"
  });
  assert.match(knownHtml, /<span class="job-company-compact">Ubisoft<\/span>/);
});
