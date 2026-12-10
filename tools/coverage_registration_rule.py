#!/usr/bin/env python3
"""The tenant-proven registration rule, and the buckets every artifact reports.

`coverage_verify` writes verdicts; `coverage_register` turns them into buckets. Both
have to agree, and an artifact that lists only the boards it could verify hides the
rows that had no route at all. This leaf owns the one decision and the one bucket
shape, so a plan's rows are always accounted for:

    register   tenant proved by rows, a tenant-keyed empty answer, or a browser check
    review     tenant not proved
    skip       empty under an older policy (kept for compatibility; unused today)
    no_route   the plan names no provider board
    duplicate  already covered by the registry, or repeated in the plan

The buckets sum to the input rows: candidates plus `no_route`.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence, Set
from typing import Any

from coverage_board_identity import candidate_identities

REGISTER = "register"
REVIEW = "review"
SKIP = "skip"
NO_ROUTE = "no_route"
DUPLICATE = "duplicate"

# Stable order for printing and for the artifact keys.
BUCKETS = (REGISTER, REVIEW, SKIP, NO_ROUTE, DUPLICATE)

VERDICT_COLLECTS = "collects"
VERDICT_EMPTY = "empty"
VERDICT_UNKNOWN = "unknown"

# Proof that a board's tenant is real, not a name a page happened to show.
TENANT_PROOF_KINDS = frozenset(
    {"board-endpoint", "board-endpoint-empty", "company-endpoint", "browser"}
)


def classify(candidate: Mapping[str, Any], verdict_row: Mapping[str, Any] | None) -> str:
    """`register` or `review`: one rule, no reason strings.

    `collects` proves the tenant by returning rows. `empty` is written only when the
    verdict carries tenant proof; an endpoint that answers `200 []` for any id proves
    nothing. Everything else is `review`, whatever its reason says -- a JS-rendered
    page names no tenant.
    """
    row = verdict_row or {}
    verdict = str(row.get("verdict") or VERDICT_UNKNOWN)
    if verdict == VERDICT_COLLECTS:
        return REGISTER
    proof = str(row.get("tenantProof") or candidate.get("tenantProof") or "")
    if verdict == VERDICT_EMPTY and proof in TENANT_PROOF_KINDS:
        return REGISTER
    return REVIEW


def bucket_rows(
    candidates: Sequence[Mapping[str, Any]],
    results: Sequence[Mapping[str, Any]],
    *,
    no_route: Sequence[Mapping[str, Any]] = (),
    known_identities: Set[tuple[str, str, str]] = frozenset(),
) -> dict[str, list[dict[str, Any]]]:
    """Every candidate and every no-route row in one named bucket.

    Dedupe is identity-based here, not id-based: a custom-domain Teamtailor record and
    its vendor subdomain fold to one host+tenant, and registering both writes two rows
    for one board. `known_identities` are the rows the registry already covers; a
    candidate repeated inside the plan is caught by the same fold.
    """
    verdicts = {str(row.get("id")): row for row in results if row.get("id")}
    buckets: dict[str, list[dict[str, Any]]] = {name: [] for name in BUCKETS}
    seen: set[tuple[str, str, str]] = set()
    for candidate in candidates:
        board_id = str(candidate.get("id") or "")
        identities = candidate_identities(candidate)
        if not identities and board_id:
            identities = {("id", board_id, "")}
        if identities & known_identities:
            buckets[DUPLICATE].append(
                {
                    **candidate,
                    "decision": DUPLICATE,
                    "decisionReason": "already registered",
                }
            )
            continue
        if identities & seen:
            buckets[DUPLICATE].append(
                {
                    **candidate,
                    "decision": DUPLICATE,
                    "decisionReason": "repeated in the plan",
                }
            )
            continue
        seen |= identities
        verdict_row = verdicts.get(board_id) or {}
        decision = classify(candidate, verdict_row)
        entry = {
            **candidate,
            "decision": decision,
            "decisionReason": str(verdict_row.get("reason") or ""),
        }
        if decision == REGISTER:
            entry["openings"] = int(candidate.get("missingCount") or 0)
        buckets[decision].append(entry)
    buckets[NO_ROUTE] = [dict(row) for row in no_route]
    return buckets


def totals(buckets: Mapping[str, Sequence[Mapping[str, Any]]]) -> dict[str, int]:
    return {name: len(buckets.get(name) or []) for name in BUCKETS}


def bucket_total(buckets: Mapping[str, Sequence[Mapping[str, Any]]]) -> int:
    return sum(totals(buckets).values())
