import { escapeHtml } from "../../shared/ui/index.js";

export function toNumber(value) {
  const parsed = Number(value);
  return Number.isFinite(parsed) ? parsed : 0;
}

export function formatCount(value) {
  return toNumber(value).toLocaleString("en-US");
}

export function formatPercent(fraction, fallback = "—") {
  const number = Number(fraction);
  if (!Number.isFinite(number) || number < 0) return fallback;
  if (number === 0) return "0%";
  if (number < 0.001) return "<0.1%";
  return `${(number * 100).toFixed(1)}%`;
}

export function formatShare(row, allocatedBytes) {
  const share = Number(row?.share);
  if (Number.isFinite(share)) return share;
  const bytes = toNumber(row?.bytes);
  return allocatedBytes > 0 ? bytes / allocatedBytes : null;
}

export function formatTime(value) {
  const text = String(value || "").trim();
  if (!text) return "Not recorded";
  const date = new Date(text);
  return Number.isNaN(date.getTime()) ? text : date.toLocaleString();
}

export function tableLabel(name, labels) {
  return labels[name] || name || "Unknown table";
}

export function renderStat(label, value, note = "") {
  return `<div class="admin-storage-stat">
    <span class="admin-storage-stat-label">${escapeHtml(label)}</span>
    <strong class="admin-storage-stat-value">${escapeHtml(value)}</strong>
    ${note ? `<span class="admin-storage-stat-note">${escapeHtml(note)}</span>` : ""}
  </div>`;
}

export function renderFact(label, value) {
  return `<div class="admin-storage-fact">
    <dt>${escapeHtml(label)}</dt>
    <dd>${escapeHtml(String(value))}</dd>
  </div>`;
}

export function renderShareBar(fraction) {
  const width = fraction === null ? 0 : Math.min(100, Math.max(0, fraction * 100));
  return `<span class="admin-storage-table-share-cell">
    <span class="admin-storage-share-track" aria-hidden="true"><span class="admin-storage-share-fill" style="width:${width}%"></span></span>
    <span>${escapeHtml(formatPercent(fraction))}</span>
  </span>`;
}
