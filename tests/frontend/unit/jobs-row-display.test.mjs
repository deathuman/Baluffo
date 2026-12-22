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

test("jobs render shows Remote in location for remote-only rows", () => {
  for (const job of [
    { id: "7a", title: "Analytics Manager", company: "Atari", city: "Remote", country: "Remote", workType: "Remote" },
    { id: "7b", title: "Engine Programmer", company: "Studio", city: "", country: "", workType: "Remote" },
    { id: "7c", title: "QA Engineer", company: "Studio", city: "Unknown", country: "Unknown", workType: "Remote" }
  ]) {
    const html = render(job);
    assert.match(html, /<span class="job-country-main">Remote<\/span>/);
    assert.match(html, /<span class="job-city-sub"><\/span>/);
    assert.doesNotMatch(html, /Remote, Remote/);
  }

  for (const workType of ["Hybrid", "Onsite"]) {
    const html = render({ id: "7d", title: "Designer", company: "Studio", city: "", country: "", workType });
    assert.match(html, /<span class="job-country-main"><\/span>/);
    assert.match(html, /<span class="job-city-sub"><\/span>/);
  }

  const remoteCountryHtml = render({ id: "7e", title: "QA Engineer", company: "Studio", city: "", country: "US", workType: "Remote" });
  assert.match(remoteCountryHtml, /<span class="job-country-main">US<\/span>/);
  assert.match(remoteCountryHtml, /<span class="job-city-sub"><\/span>/);

  const remoteCityHtml = render({ id: "7f", title: "Artist", company: "Studio", city: "Rome", country: "IT", workType: "Remote" });
  assert.match(remoteCityHtml, /<span class="job-country-main">IT<\/span>/);
  assert.match(remoteCityHtml, /<span class="job-city-sub">Rome<\/span>/);
});
