/**
 * Admin Ops summary rendering — fetcher-diagnostics DOM event wiring.
 *
 * The compact panel owns one action (copy its evidence) and the separate audit
 * table keeps its own refresh, so this leaf wires exactly those two.
 *
 * @module ops-summary-fetcher-wiring
 */

function wireOpsFetcherMetricsInteractions(metricsEl, options, evidence) {
  if (typeof metricsEl?.querySelectorAll !== "function") return;
  if (typeof options?.onCopyFetcherEvidence === "function") {
    metricsEl.querySelectorAll('[data-action="copy-fetcher-evidence"]').forEach(button => {
      button.addEventListener("click", () => {
        options.onCopyFetcherEvidence(evidence);
      });
    });
  }
  if (typeof options?.onRefreshAuditArtifacts === "function") {
    metricsEl.querySelectorAll('[data-action="refresh-discovery-audit-artifacts"]').forEach(button => {
      button.addEventListener("click", () => {
        options.onRefreshAuditArtifacts();
      });
    });
  }
}

export { wireOpsFetcherMetricsInteractions };
