"""Read-only whole-pool coverage audit for Baluffo.

Inputs are artifacts copied from a live host (registry exports, fetch report,
source state, discovery report, posting counts). Writes only CSV/JSON next to
the inputs. No network, no database, no registry mutation.
"""

from __future__ import annotations

import csv
import gzip
import json
import re
import sys
from collections import Counter, defaultdict
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import urlparse

_positionals: list[str] = []
_at_text = ""
_index = 1
while _index < len(sys.argv):
    if sys.argv[_index] == "--at" and _index + 1 < len(sys.argv):
        _at_text = sys.argv[_index + 1]
        _index += 2
        continue
    _positionals.append(sys.argv[_index])
    _index += 1

BASE = Path(_positionals[0]).resolve() if _positionals else Path(__file__).resolve().parent
AUDIT_AT = (
    datetime.fromisoformat(_at_text.replace("Z", "+00:00")).astimezone(UTC)
    if _at_text
    else datetime.now(UTC)
)
STALE_AFTER_DAYS = 7

FAMILY_BY_ADAPTER = {
    "greenhouse": "greenhouse_boards",
    "workable": "workable_sources",
    "lever": "lever_sources",
    "ashby": "ashby_sources",
    "smartrecruiters": "smartrecruiters_sources",
    "teamtailor": "teamtailor_sources",
    "bamboohr": "bamboohr_sources",
    "breezy": "breezy_sources",
    "jazzhr": "jazzhr_sources",
    "recruitee": "recruitee_sources",
    "personio": "personio_sources",
    "pinpoint": "pinpoint_sources",
    "dover": "dover_sources",
    "workday": "workday_sources",
    "dayforce": "dayforce_sources",
    "phenom": "phenom_sources",
    "oracle_hcm": "oracle_hcm_sources",
}


def load_json(name: str):
    path = BASE / name
    if name.endswith(".gz"):
        with gzip.open(path, "rt", encoding="utf-8") as fh:
            return json.load(fh)
    return json.loads(path.read_text(encoding="utf-8"))


def parse_ts(value: str) -> datetime | None:
    text = str(value or "").strip()
    if not text:
        return None
    try:
        return datetime.fromisoformat(text.replace("Z", "+00:00")).astimezone(UTC)
    except ValueError:
        return None


def norm(value: str) -> str:
    return str(value or "").strip().lower().strip("/")


def url_norm(value: str) -> str:
    text = str(value or "").strip().lower()
    if not text:
        return ""
    if "://" not in text:
        text = "https://" + text
    parsed = urlparse(text)
    host = (parsed.netloc or "").lower()
    if host.startswith("www."):
        host = host[4:]
    return f"{host}{parsed.path.rstrip('/')}"


LOCALE = re.compile(r"^[a-z]{2}(-[A-Za-z]{2})?$")


def locator_tenant(row: dict) -> str:
    """Board tenant, using the same rule as the posting-count extractor."""
    adapter = str(row.get("adapter") or "").lower()
    ident = str(row.get("id") or "")
    parts = ident.split(":", 2)
    kind = parts[1] if len(parts) > 2 else ""
    value = parts[2] if len(parts) > 2 else ""

    if adapter == "static":
        return url_norm(value)
    if kind in {"slug", "account", "company_id", "subdomain", "client_namespace"}:
        return norm(value)
    parsed = urlparse(value if "://" in value else "https://" + value)
    host = (parsed.netloc or "").lower()
    path = [part for part in (parsed.path or "").split("/") if part]
    if adapter == "ashby":
        return norm(path[0] if path else "")
    if adapter in {"bamboohr", "jazzhr", "breezy", "pinpoint"}:
        return norm(host.split(".")[0])
    if adapter == "teamtailor":
        return norm(host.split(".")[0] if host.endswith(".teamtailor.com") else host)
    if adapter == "recruitee":
        return norm(host.split(".")[0] if host.endswith(".recruitee.com") else host)
    if adapter == "personio":
        return norm(host.split(".")[0])
    if adapter == "workday":
        site = [part for part in path if not LOCALE.match(part)]
        return norm(host + ("/" + site[0].lower() if site else ""))
    if adapter == "dover":
        for marker in ("jobs", "apply"):
            if marker in path:
                index = path.index(marker)
                return norm(path[index + 1] if len(path) > index + 1 else "")
        return norm(path[0] if path else "")
    if adapter == "lever":
        return norm(path[-1] if kind != "account" and path else value)
    if adapter == "workable":
        return norm(path[-1] if path else value)
    return norm(value)


def error_type(text: str) -> str:
    low = str(text or "").lower()
    if not low:
        return ""
    if "429" in low or "rate limit" in low or "too many requests" in low:
        return "rate_limited"
    if "999" in low:
        return "http_999_blocked"
    if (
        "no jobs extracted" in low
        or "no jobs parsed" in low
        or "zero jobs" in low
        or "zero_jobs" in low
    ):
        return "zero_jobs"
    if "site_gone_or_moved" in low:
        return "site_gone"
    if "deadline exceeded" in low or "timeout" in low or "timed out" in low:
        return "timeout"
    if "ssl" in low or "tls" in low or "certificate" in low:
        return "tls"
    if (
        "dns" in low
        or "name or service" in low
        or "nodename" in low
        or "getaddrinfo" in low
        or "hostname" in low
        or "name resolution" in low
        or "connection attempts failed" in low
    ):
        return "dns"
    if "401" in low or "403" in low or "unauthorized" in low or "forbidden" in low:
        return "auth"
    if "404" in low or "410" in low or "not found" in low:
        return "http_404"
    if re.search(r"\b5\d\d\b", low):
        return "http_5xx"
    if "parse" in low or "json" in low or "decode" in low:
        return "parse"
    return "other"


def main() -> None:
    active = load_json("source-registry-active.json.gz")
    pending = load_json("source-registry-pending.json.gz")
    metadata = load_json("source-registry-metadata.json.gz")
    state = load_json("jobs-source-state.json.gz")["sources"]
    fetch_report = load_json("jobs-fetch-report.json")
    discovery = load_json("source-discovery-report.json")
    counts = load_json("posting-counts.json")
    by_name = counts["by_name"]
    by_tenant = counts["by_board"]

    family_rows = {row["name"]: row for row in fetch_report["sources"] if "::" not in row["name"]}
    family_errors: dict[str, str] = {}
    for name, row in family_rows.items():
        family_errors[name] = str(row.get("error") or "")

    # Board-level error fragments inside a family error string, e.g.
    # "greenhouse_boards: greenhouse:arenanet: HTTP 404 for ...".
    board_error_by_tenant: dict[str, str] = {}
    for adapter, family in FAMILY_BY_ADAPTER.items():
        text = family_errors.get(family, "")
        if not text:
            continue
        for chunk in text.split("; "):
            match = re.search(rf"{re.escape(adapter)}:([^:]+):\s*(.+)$", chunk)
            if match:
                board_error_by_tenant[f"{adapter}:{norm(match.group(1))}"] = match.group(2).strip()

    # Duplicate detection by board identity (adapter + tenant), never by label.
    groups: dict[tuple[str, str], list[dict]] = defaultdict(list)
    for row in active:
        groups[(str(row.get("adapter") or ""), locator_tenant(row))].append(row)

    duplicate_ids: set[str] = set()
    for rows in groups.values():
        if len(rows) < 2:
            continue
        ranked = sorted(
            rows,
            key=lambda row: (
                len(str(row.get("id") or "")) - len(str(row.get("id") or "")),
                str(row.get("id") or ""),
            ),
        )
        keep = ranked[0]
        for row in rows:
            if row is not keep:
                duplicate_ids.add(str(row["id"]))

    table: list[dict] = []
    bucket_counts: Counter[str] = Counter()
    bucket_postings: Counter[str] = Counter()
    exclusion_counts: Counter[str] = Counter()
    breaker_static: set[str] = set()
    adapter_buckets: dict[str, Counter[str]] = defaultdict(Counter)

    for row in active:
        ident = str(row["id"])
        adapter = str(row.get("adapter") or "")
        tenant = locator_tenant(row)
        meta = metadata.get(ident) or {}
        is_static = adapter == "static"

        postings = (
            int(by_name.get(f"static_source::{ident}", 0))
            if is_static
            else int(by_tenant.get(f"{adapter}:{tenant}", 0))
        )

        last_run = ""
        last_result = ""
        last_checked = ""
        exclusion_reason = ""
        fetched_last = 0
        kept_last = 0
        error = ""
        excluded = ""

        if is_static:
            st = state.get(f"static_source::{ident}") or {}
            last_run = str(st.get("lastRunAt") or "")
            last_checked = str(st.get("lastCheckedAt") or "")
            last_result = str(st.get("lastStatus") or "")
            fetched_last = int(st.get("lastFetchedCount") or 0)
            kept_last = int(st.get("lastKeptCount") or 0)
            error = str(st.get("lastError") or "")
            excluded = str(st.get("lastExclusionReason") or "")
            exclusion_reason = excluded
            src = next(
                (s for s in fetch_report["sources"] if s["name"] == f"static_source::{ident}"),
                None,
            )
            if src:
                last_result = str(src.get("status") or last_result)
                fetched_last = int(src.get("fetchedCount") or fetched_last)
                kept_last = int(src.get("keptCount") or kept_last)
                error = str(src.get("error") or error) if src.get("status") == "error" else error
                excluded = str(src.get("exclusionReason") or excluded)
                exclusion_reason = excluded
                last_run = str(fetch_report.get("finishedAt") or last_run)
        else:
            family = FAMILY_BY_ADAPTER.get(adapter, "")
            fam = family_rows.get(family) or {}
            if fam:
                last_run = str(fetch_report.get("finishedAt") or "")
                last_result = str(fam.get("status") or "")
                fetched_last = int(fam.get("fetchedCount") or 0)
                kept_last = int(fam.get("keptCount") or 0)
                excluded = str(fam.get("exclusionReason") or "")
                error = board_error_by_tenant.get(f"{adapter}:{tenant}", "")
            meta_probe = str(meta.get("lastProbeStatus") or "")
            if not last_result:
                last_result = meta_probe

        mr = meta.get("lastProbedAt") or ""
        status_key = last_result.lower()
        reason_key = excluded.lower()

        if ident in duplicate_ids or "dynamic_redundant_provider" in reason_key:
            bucket = "duplicate-of-another-row"
        elif status_key == "error" or "circuit_breaker" in reason_key or (not is_static and error):
            bucket = "failing"
        elif postings > 0:
            bucket = "productive"
        elif status_key == "ok":
            bucket = "empty-but-healthy"
        elif not mr and not last_run:
            bucket = "never-probed"
        else:
            checked = parse_ts(last_checked) or parse_ts(last_run)
            if checked is None or (AUDIT_AT - checked).days > STALE_AFTER_DAYS:
                bucket = "stale"
            else:
                bucket = "empty-but-healthy"

        bucket_counts[bucket] += 1
        adapter_buckets[adapter][bucket] += 1

        bucket_postings[bucket] += postings
        exclusion_counts[(exclusion_reason or "").split(":")[0]] += 1
        if is_static and "circuit_breaker" in exclusion_reason.lower():
            breaker_static.add(ident)

        table.append(
            {
                "source_id": ident,
                "studio": row.get("studio") or row.get("name") or "",
                "board_family": adapter,
                "authority_state": row.get("registryState") or "",
                "last_seen_or_run": last_run or mr or last_checked,
                "last_result": last_result or ("excluded" if excluded else ""),
                "last_error": error[:200],
                "exclusion_reason": exclusion_reason[:120],
                "postings_held": postings,
                "result_scope": "board" if is_static else "family",
                "postings_fetched_last_fetch": fetched_last,
                "postings_kept_last_fetch": kept_last,
                "last_probed_at": mr,
                "last_checked_at": last_checked,
                "bucket": bucket,
            }
        )

    # Posting concentration, from job_sources attribution.
    feed_rows = int(fetch_report["summary"]["outputCount"])
    top_families = sorted(by_name.items(), key=lambda kv: -kv[1])[:10]

    # Pending groups.
    pending_groups: Counter[tuple[str, str]] = Counter()
    pending_ages: Counter[str] = Counter()
    pending_by_reason: Counter[str] = Counter()
    pending_by_adapter: Counter[str] = Counter()
    pending_defer: Counter[str] = Counter()
    pending_duplicates: Counter[str] = Counter()
    for row in pending:
        reason = str(row.get("pendingReason") or "(none)")
        adapter = str(row.get("adapter") or "")
        changed = parse_ts(str(row.get("stateChangedAt") or ""))
        age_days = (AUDIT_AT - changed).days if changed else -1
        if age_days < 0:
            age = "unknown"
        elif age_days < 7:
            age = "<7d"
        elif age_days < 30:
            age = "7-30d"
        elif age_days < 90:
            age = "1-3mo"
        elif age_days < 180:
            age = "3-6mo"
        else:
            age = ">6mo"
        pending_ages[age] += 1
        pending_by_reason[reason] += 1
        pending_by_adapter[adapter] += 1
        pending_groups[(reason, adapter)] += 1
        meta = metadata.get(str(row.get("id"))) or {}
        pending_defer[str(meta.get("deferReason") or "")] += 1
        if meta.get("duplicateOfActiveSource") and meta.get("duplicateOfPendingSource"):
            pending_duplicates["both"] += 1
        elif meta.get("duplicateOfActiveSource"):
            pending_duplicates["active"] += 1
        elif meta.get("duplicateOfPendingSource"):
            pending_duplicates["pending"] += 1
        else:
            pending_duplicates["neither"] += 1

    # Failure types across the whole pool.
    failures: list[dict] = []
    for row in active:
        error = ""
        if row["id"] in breaker_static:
            error = str((state.get(f"static_source::{row['id']}") or {}).get("lastError") or "")
        if str(row.get("adapter")) == "static" and not error:
            src = next(
                (s for s in fetch_report["sources"] if s["name"] == f"static_source::{row['id']}"),
                None,
            )
            if str((src or {}).get("status") or "") != "error":
                continue
            error = str((src or {}).get("error") or "")
        if not error:
            continue
        kind = error_type(error)
        if kind:
            failures.append(
                {
                    "source_id": row["id"],
                    "family": row.get("adapter"),
                    "type": kind,
                    "error": error[:300],
                }
            )
    for key, text in board_error_by_tenant.items():
        kind = error_type(text)
        if kind:
            failures.append(
                {"source_id": key, "family": key.split(":")[0], "type": kind, "error": text[:300]}
            )
    for row in discovery["failures"]:
        if str(row.get("stage")) == "probe_quarantined":
            kind = error_type(str(row.get("dropReason") or "") + " " + str(row.get("error") or ""))
            if kind:
                failures.append(
                    {
                        "source_id": str(row.get("name") or ""),
                        "family": str(row.get("adapter") or ""),
                        "type": kind,
                        "error": str(row.get("error") or "")[:300],
                    }
                )
    failure_counts = Counter(item["type"] for item in failures)
    postings_by_id = {row["source_id"]: row["postings_held"] for row in table}
    failure_postings = Counter()
    for item in failures:
        failure_postings[item["type"]] += int(postings_by_id.get(item["source_id"], 0) or 0)

    with (BASE / "coverage-table.csv").open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(table[0]))
        writer.writeheader()
        writer.writerows(sorted(table, key=lambda row: (-row["postings_held"], row["source_id"])))

    with (BASE / "pending-groups.csv").open("w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(["pending_reason", "adapter", "count"])
        for (reason, adapter), count in pending_groups.most_common():
            writer.writerow([reason, adapter, count])

    with (BASE / "failure-types.csv").open("w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(["type", "sources", "examples"])
        for kind, count in failure_counts.most_common():
            examples = [item["source_id"] for item in failures if item["type"] == kind][:3]
            writer.writerow([kind, count, "; ".join(examples)])

    sheet_postings = sum(
        value for name, value in by_name.items() if name.startswith("google_sheets")
    )
    registry_postings = sum(bucket_postings.values())
    top10_registry = sum(
        row["postings_held"] for row in sorted(table, key=lambda item: -item["postings_held"])[:10]
    )
    never_probed_by_discovery = sum(
        1 for row in active if not (metadata.get(str(row["id"])) or {}).get("lastProbedAt")
    )
    zero_jobs_blocked = sum(
        1
        for ident in breaker_static
        if "no jobs extracted"
        in str((state.get(f"static_source::{ident}") or {}).get("lastError") or "").lower()
    )

    summary = {
        "audit_at": AUDIT_AT.isoformat(),
        "active_total": len(active),
        "pending_total": len(pending),
        "postings_in_feed": feed_rows,
        "sources_with_postings": sum(1 for row in table if row["postings_held"] > 0),
        "sources_without_postings": sum(1 for row in table if row["postings_held"] <= 0),
        "registry_attributed_postings": registry_postings,
        "sheet_postings": sheet_postings,
        "sheet_share_of_feed_pct": round(100 * sheet_postings / feed_rows, 2),
        "top10_registry_share_of_registry_pct": (
            round(100 * top10_registry / registry_postings, 2) if registry_postings else 0
        ),
        "never_probed_by_discovery": never_probed_by_discovery,
        "static_zero_jobs_breaker_rows": zero_jobs_blocked,
        "buckets": dict(bucket_counts),
        "bucket_share_pct": {
            key: round(100 * value / len(active), 2) for key, value in bucket_counts.items()
        },
        "bucket_postings": dict(bucket_postings),
        "exclusion_reasons": dict(exclusion_counts),
        "static_circuit_breaker_rows": len(breaker_static),
        "buckets_by_adapter": {k: dict(v) for k, v in adapter_buckets.items()},
        "top_fetch_sources_by_postings": [
            {"source": name, "postings": count, "share_of_feed": round(100 * count / feed_rows, 2)}
            for name, count in top_families
        ],
        "top_registry_sources_by_postings": [
            {
                "source_id": row["source_id"],
                "postings": row["postings_held"],
                "share_of_feed": round(100 * row["postings_held"] / feed_rows, 2),
            }
            for row in sorted(table, key=lambda item: -item["postings_held"])[:10]
        ],
        "pending_by_reason": dict(pending_by_reason),
        "pending_by_adapter": dict(pending_by_adapter),
        "pending_by_age": dict(pending_ages),
        "pending_metadata_defer_reason": dict(pending_defer),
        "pending_duplicate_split": dict(pending_duplicates),
        "failure_types": dict(failure_counts),
        "failure_postings_held": dict(failure_postings),
        "failure_sources_unique": len({item["source_id"] for item in failures}),
        "failure_examples": failures[:200],
        "duplicate_rows": len(duplicate_ids),
        "discovery_generated": discovery["summary"]["generatedCandidateCount"],
        "discovery_survived_dedupe": discovery["summary"]["survivedDedupeCandidateCount"],
        "discovery_probed": discovery["summary"]["probedCount"],
        "discovery_skipped_low_evidence": discovery["summary"]["skippedLowEvidenceProbeCount"],
        "discovery_skipped_duplicate": discovery["summary"]["skippedDuplicateCount"],
        "discovery_thresholds": discovery["summary"]["thresholds"],
        "discovery_generated_by_stage": discovery["summary"]["generatedCountByStage"],
        "discovery_probed_by_stage": discovery["summary"]["probedCountByStage"],
        "fetch_summary": {
            key: fetch_report["summary"].get(key)
            for key in (
                "sourceCount",
                "successfulSources",
                "failedSources",
                "excludedSources",
                "rawFetchedCount",
                "rawKeptCount",
                "outputCount",
                "cacheSkippedCount",
                "notModifiedCount",
            )
        },
        "sweep_coverage": fetch_report.get("sweepCoverage"),
    }
    (BASE / "summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")

    print(
        json.dumps(
            {
                k: v
                for k, v in summary.items()
                if k not in {"failure_examples", "buckets_by_adapter"}
            },
            indent=2,
        )
    )
    print(
        "unmatched posting tenants:",
        sorted(
            (
                (key, value)
                for key, value in by_tenant.items()
                if key.split(":")[0] in FAMILY_BY_ADAPTER
            ),
            key=lambda kv: -kv[1],
        )[:15],
    )
    print("bucket counts by adapter:")
    for adapter, counts in sorted(adapter_buckets.items(), key=lambda kv: -sum(kv[1].values())):
        print(adapter, sum(counts.values()), dict(counts))


if __name__ == "__main__":
    main()
