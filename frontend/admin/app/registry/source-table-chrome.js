/**
 * Admin registry — source table chrome (heading count, meta line, Load more).
 *
 * Lazy leaf imported only by ``discovery-render.js`` so the chrome text does
 * not add weight to the admin shell bundle.
 */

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

const BUCKET_IDS = Object.freeze({
  pending: Object.freeze({
    count: "admin-pending-sources-count",
    meta: "admin-pending-sources-meta",
    loadMore: "admin-pending-sources-load-more"
  }),
  active: Object.freeze({
    count: "admin-active-sources-count",
    meta: "admin-active-sources-meta",
    loadMore: "admin-active-sources-load-more"
  }),
  rejected: Object.freeze({
    count: "admin-rejected-sources-count",
    meta: "admin-rejected-sources-meta",
    loadMore: "admin-rejected-sources-load-more"
  })
});

export function getSourceTableChromeElement(refs, bucket, key) {
  const bucketRefs = BUCKET_REFS[bucket];
  const bucketIds = BUCKET_IDS[bucket];
  if (!bucketRefs || !bucketIds || !(key in bucketRefs)) return null;
  return refs?.[bucketRefs[key]] || globalThis.document?.getElementById?.(bucketIds[key]) || null;
}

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
  if (!BUCKET_REFS[bucket]) return;
  const shown = normalizeCount(shownCount);
  const totalCount = normalizeCount(total);
  const hiddenCount = normalizeCount(hidden);
  const deferredCount = normalizeCount(deferred);

  const countEl = getSourceTableChromeElement(refs, bucket, "count");
  if (countEl) {
    countEl.textContent = `(${totalCount.toLocaleString()})`;
  }

  const metaEl = getSourceTableChromeElement(refs, bucket, "meta");
  if (metaEl) {
    const base = `Showing ${shown.toLocaleString()} of ${totalCount.toLocaleString()} ${bucket}`;
    metaEl.textContent = bucket === "pending"
      ? `${base} · ${hiddenCount.toLocaleString()} hidden from default view · ${deferredCount.toLocaleString()} deferred`
      : base;
  }

  const loadMoreBtnEl = getSourceTableChromeElement(refs, bucket, "loadMore");
  if (loadMoreBtnEl) {
    const hasNextPage = Boolean(String(nextCursor || "").trim());
    loadMoreBtnEl.classList?.toggle?.("hidden", !hasNextPage);
    loadMoreBtnEl.disabled = !hasNextPage;
  }
}
