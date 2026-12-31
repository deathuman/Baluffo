import test from "node:test";
import assert from "node:assert/strict";

import { renderAttachmentList } from "../../../frontend/saved/app/attachments.js";
import { escapeHtml } from "../../../frontend/shared/ui/index.js";
import { renderSavedJobBlockHtml } from "../../../frontend/saved/render.js";

test("saved attachments omit redundant visible action tooltips and native titles", () => {
  const listEl = { innerHTML: "" };
  const savedJobsListEl = {
    querySelector(selector) {
      assert.equal(selector, '.attachments-list[data-job-key="job-1"]');
      return listEl;
    }
  };

  renderAttachmentList("job-1", [
    { id: "att-1", name: "portfolio.pdf", size: 1024 }
  ], {
    savedJobsListEl,
    cssEscape: value => value,
    clearAttachmentPreviewUrls() {},
    getAttachmentPreviewUrl() {
      return "";
    },
    escapeHtml,
    bindAttachmentActionButtons() {}
  });

  assert.doesNotMatch(listEl.innerHTML, /att-open-btn[\s\S]*data-tooltip=/);
  assert.doesNotMatch(listEl.innerHTML, /att-download-btn[\s\S]*data-tooltip=/);
  assert.doesNotMatch(listEl.innerHTML, /att-delete-btn[\s\S]*data-tooltip=/);
  assert.doesNotMatch(listEl.innerHTML, /\stitle=/);
});


test("saved attachment panel exposes a manual refresh and does not claim to be empty before loading", () => {
  const html = renderSavedJobBlockHtml(
    {
      jobKey: "job_1",
      title: "Gameplay Engineer",
      company: "Studio",
      city: "Rome",
      country: "Italy",
      jobLink: "https://example.com/jobs/1",
      applicationStatus: "bookmark",
      phaseTimestamps: {},
      savedAt: "2026-03-08T09:00:00.000Z",
      notes: ""
    },
    {
      isCustomJob: () => false,
      customSourceLabel: "Custom",
      normalizeSavedSector: () => "Game",
      fullCountryName: value => value,
      sanitizeUrl: value => value,
      toContractClass: () => "full-time",
      normalizePhase: value => value || "bookmark",
      expandedJobKey: "",
      selectedJobKey: "",
      getJobDetailsTab: () => "notes",
      renderDetailsSummary: () => "",
      getReminderMeta: () => ({ isSoon: false, label: "" }),
      renderMissingInfoChips: () => "",
      renderUpdatedHint: () => "",
      getJobHistoryEntries: () => "",
      renderWebIcon: () => "",
      renderPhaseBar: () => "",
      lifecycleOverlay: { status: "active", lastSeenAt: "" },
      currentUser: { uid: "u1" },
      maxAttachmentsPerJob: 10,
      maxAttachmentBytes: 1024
    }
  );

  // The manual refresh control, mirroring the existing history-tab refresh button.
  assert.match(html, /data-ui="att-refresh-btn"/);
  assert.match(html, /class="btn back-btn att-refresh-btn"[^>]*data-job-key="job_1"/);

  // Before hydration the list is unknown, so the panel must not claim to be
  // empty. This is the first-paint state, and "No attachments yet." there is a
  // claim the app has not made yet.
  assert.match(html, /Attachments have not been loaded yet/);
  assert.doesNotMatch(
    html,
    /attachments-list[^>]*>\s*<div class="muted">No attachments yet\.<\/div>/
  );
});
