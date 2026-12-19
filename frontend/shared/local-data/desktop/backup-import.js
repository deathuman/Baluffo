import { requestJson } from "./api.js";

export async function previewBackupImport(uid, payload) {
  const response = await requestJson("/backup/import-preview", {
    method: "POST",
    body: JSON.stringify({ uid, payload })
  });
  return response.preview || {};
}

export async function listPreImportBackups(uid) {
  const response = await requestJson(
    `/backup/pre-import-copies?uid=${encodeURIComponent(String(uid || ""))}`
  );
  return Array.isArray(response.copies) ? response.copies : [];
}
