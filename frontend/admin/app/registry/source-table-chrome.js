/**
 * Admin registry — source table chrome (heading count, meta line, Load more).
 *
 * Lazy leaf imported only by ``discovery-render.js`` so the chrome text does
 * not add weight to the admin shell bundle.
 */

const BUCKET_LABELS = Object.freeze({
  pending: "pending",
  active: "active",
  rejected: "rejected"
});

const BUCKET_REFS = Object.freeze({
  pending: Object.freeze({
    count: "adminPendingSourcesCountEl",
    meta: "adminPendingSourcesMetaEl",
    loadMore: "adminPendingSourcesLoadMoreBtnEl"
  }),
  active: Object.freeze({
    count: "adminActiveSourcesCountEl",
    meta: "adminActiveSourcesMetaEl",
    loadMore: "adminActiveSourcesLoadMoreBtnEl"
  }),
  rejected: Object.freeze({
    count: "adminRejectedSourcesCountEl",
    meta: "adminRejectedSourcesMetaEl",
    loadMore: "adminRejectedSourcesLoadMoreBtnEl"
  })
});

function normalizeCount(value) {
  const numeric = Number(value);
  if (!Number.isFinite(numeric) || numeric < 0) return 0;
  return Math.trunc(numeric);
}

export function renderSourceTableChrome(
  refs,
  bucket,
  { shownCount = 0, total = 0, hidden = 0, deferred = 0, nextCursor = "" } = {}
) {
  const bucketRefs = BUCKET_REFS[bucket];
  if (!refs || !bucketRefs) return;
  const shown = normalizeCount(shownCount);
  const totalCount = normalizeCount(total);
  const hiddenCount = normalizeCount(hidden);
  const deferredCount = normalizeCount(deferred);

  const countEl = refs[bucketRefs.count];
  if (countEl) {
    countEl.textContent = `(${totalCount.toLocaleString()})`;
  }

  const metaEl = refs[bucketRefs.meta];
  if (metaEl) {
    const base = `Showing ${shown.toLocaleString()} of ${totalCount.toLocaleString()} ${BUCKET_LABELS[bucket]}`;
    metaEl.textContent = bucket === "pending"
      ? `${base} · ${hiddenCount.toLocaleString()} hidden from default view · ${deferredCount.toLocaleString()} deferred`
      : base;
  }

  const loadMoreBtnEl = refs[bucketRefs.loadMore];
  if (loadMoreBtnEl) {
    const hasNextPage = Boolean(String(nextCursor || "").trim());
    loadMoreBtnEl.classList?.toggle?.("hidden", !hasNextPage);
    loadMoreBtnEl.disabled = !hasNextPage;
  }
}
