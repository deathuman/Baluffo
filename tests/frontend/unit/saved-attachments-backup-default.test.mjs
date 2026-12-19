import test from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";

import { buildProfileBackupPayload } from "../../../frontend/local-data/backup-import-export.js";
import { createBackupDomain } from "../../../frontend/local-data/backup-service.js";

test("Saved Jobs include attachments checkbox is checked by default", () => {
  const html = readFileSync(new URL("../../../saved.html", import.meta.url), "utf8");
  const tag = html.match(/<input[^>]*id="export-include-files"[^>]*>/);
  assert.ok(tag);
  assert.match(tag[0], /\bchecked\b/);
});

test("profile backup payload includes attachment files by default", () => {
  const payload = buildProfileBackupPayload("u1", {
    nowIso: () => "2026-12-19T10:00:00.000Z",
    backupSchemaVersion: 4,
    normalizeSavedJobRecord: (_uid, row) => ({ ...row }),
    profile: { id: "u1", name: "User One" },
    savedJobs: [{ jobKey: "job_1", title: "Art", company: "Studio" }],
    attachments: [
      {
        id: "att_1",
        jobKey: "job_1",
        name: "cv.pdf",
        type: "application/pdf",
        size: 3,
        blobDataUrl: "data:application/pdf;base64,QUJD"
      }
    ],
    activityLog: []
  });
  assert.equal(payload.includesFiles, true);
  assert.equal(payload.counts.attachments, 1);
  assert.equal(payload.attachments[0].blobDataUrl, "data:application/pdf;base64,QUJD");
});

test("backup domain export serializes attachment blobs by default", async () => {
  let captured = null;
  let serializeCalls = 0;
  const domain = createBackupDomain({
    withStore: async () => {},
    ensureCurrentUser: () => ({ uid: "u1" }),
    readProfiles: () => [{ id: "u1", name: "User One" }],
    listSavedJobs: async () => [{ jobKey: "job_1", title: "Art", company: "Studio" }],
    listAttachmentMetadata: async () => [
      {
        id: "att_1",
        jobKey: "job_1",
        name: "cv.pdf",
        type: "application/pdf",
        size: 3,
        blob: new Blob(["abc"])
      }
    ],
    listAllActivityForProfile: async () => [],
    notifySavedJobsChanged: async () => {},
    updateAttachmentMetadata: async () => {},
    parseBackupPayload: payload => payload,
    buildProfileBackupPayload: (_uid, context) => {
      captured = context;
      return { includesFiles: context.includeFiles, attachments: context.attachments };
    },
    normalizeIsoOrNow: value => String(value || ""),
    toPlainObject: value => value,
    areSavedRowsEquivalent: () => true,
    serializeAttachmentWithBlob: async row => {
      serializeCalls += 1;
      return { ...row, blobDataUrl: "data:application/pdf;base64,QUJD" };
    },
    stripAttachmentBlob: row => {
      const copy = { ...row };
      delete copy.blob;
      return copy;
    },
    stripAttachmentPk: row => row,
    deserializeAttachmentBlob: () => null,
    nowIso: () => "2026-12-19T10:00:00.000Z",
    toActivityId: () => "log_1",
    toAttachmentId: () => "att_generated",
    normalizeSavedJobRecord: (_uid, row) => row,
    mergeSavedJobRows: (_uid, existing, incoming) => ({ ...existing, ...incoming }),
    normalizeImportedAttachmentRow: (_uid, row) => row,
    toAttachmentFingerprint: row => `${row.jobKey}|${row.id}`
  });

  const result = await domain.exportProfileData("u1", {});
  assert.equal(result.includesFiles, true);
  assert.equal(serializeCalls, 1);
  assert.equal(captured.includeFiles, true);
  assert.equal(captured.attachments[0].blobDataUrl, "data:application/pdf;base64,QUJD");
});
