"""SmartRecruiters identity helpers shared by dedup and diagnostics."""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping, Sequence
from typing import Any
from urllib.parse import urlparse

from src.jobs.text_utils import clean_text, norm_text, normalize_url
from src.url_hosts import url_host_matches_domain

_SMARTRECRUITERS_ALIAS_MIN_TOKENS = 3
_GENERIC_TITLE_ALIASES = {
    "application",
    "artist",
    "careers",
    "general application",
    "job",
    "jobs",
    "open application",
    "opening",
    "position",
    "positions",
    "spontaneous application",
}
_NON_LOCATION_VALUES = {"", "unknown"}


def smartrecruiters_job_identity_from_url(url: Any) -> tuple[str, str]:
    normalized = normalize_url(url)
    if not normalized:
        return "", ""
    parsed = urlparse(normalized)
    host = parsed.netloc.lower()
    path = parsed.path or ""
    if host in {"jobs.smartrecruiters.com", "www.smartrecruiters.com"}:
        match = re.match(r"^/([^/]+)/(\d+)(?:-[^/]+)?/?$", path)
        if match:
            company_slug, posting_id = match.groups()
            return norm_text(company_slug), posting_id
    if host == "api.smartrecruiters.com":
        match = re.match(r"^/v1/companies/([^/]+)/postings/(\d+)/?$", path)
        if match:
            company_slug, posting_id = match.groups()
            return norm_text(company_slug), posting_id
    return "", ""


def smartrecruiters_posting_identity_keys(item: Mapping[str, Any]) -> set[str]:
    """Identity keys for one posting-like mapping (row, URL or bundle entry)."""
    keys: set[str] = set()
    source_job_id = clean_text(item.get("sourceJobId"))
    id_match = re.match(r"^smartrecruiters:[^:]+:(\d+)$", source_job_id, re.I)
    if id_match:
        keys.add(f"smartrecruiters:{id_match.group(1)}")
    _slug, posting_id = smartrecruiters_job_identity_from_url(
        item.get("jobLink") or item.get("url")
    )
    if posting_id:
        keys.add(f"smartrecruiters:{posting_id}")
    link = clean_text(item.get("jobLink") or item.get("url"))
    embedded = re.search(
        r"findgamejobs\.com/job/smartrecruiters-[^/?#]*?(\d{6,})(?=$|[/?#])", link, re.I
    )
    if embedded:
        keys.add(f"smartrecruiters:{embedded.group(1)}")
    posting_uuid = clean_text(item.get("uuid") or item.get("postingUuid"))
    if posting_uuid:
        keys.add(f"smartrecruiters-uuid:{posting_uuid.lower()}")
    return keys


def _is_smartrecruiters_provider_entry(entry: Mapping[str, Any]) -> bool:
    source = clean_text(entry.get("source")).lower()
    adapter = clean_text(entry.get("adapter")).lower()
    source_job_id = clean_text(entry.get("sourceJobId")).lower()
    return bool(
        source.startswith("smartrecruiters")
        or adapter == "smartrecruiters"
        or source_job_id.startswith("smartrecruiters:")
    )


def smartrecruiters_row_posting_identities(job: Mapping[str, Any]) -> frozenset[str]:
    """Posting identities a row can prove: its own IDs/URL plus SR provider bundle entries."""
    identities = set(smartrecruiters_posting_identity_keys(job))
    bundle = job.get("sourceBundle")
    if isinstance(bundle, list):
        for entry in bundle:
            if isinstance(entry, Mapping) and _is_smartrecruiters_provider_entry(entry):
                identities.update(smartrecruiters_posting_identity_keys(entry))
    return frozenset(identities)


def _primary_matches_bundle_entry(job: Mapping[str, Any], entry: Mapping[str, Any]) -> bool:
    job_link = clean_text(job.get("jobLink"))
    entry_link = clean_text(entry.get("jobLink"))
    if job_link and entry_link and normalize_url(job_link) == normalize_url(entry_link):
        return True
    job_source_id = clean_text(job.get("sourceJobId"))
    entry_source_id = clean_text(entry.get("sourceJobId"))
    if job_source_id and entry_source_id and job_source_id == entry_source_id:
        return True
    return bool(
        smartrecruiters_posting_identity_keys(job) & smartrecruiters_posting_identity_keys(entry)
    )


def smartrecruiters_primary_active(job: Mapping[str, Any]) -> bool | None:
    """Liveness of the row's primary posting, from carried API evidence."""
    explicit = smartrecruiters_active_flag(job)
    if explicit is not None:
        return explicit
    bundle = job.get("sourceBundle")
    if not isinstance(bundle, list):
        return None
    job_is_sr = is_smartrecruiters_evidence_entry(job)
    flags: list[bool] = []
    for entry in bundle:
        if not isinstance(entry, Mapping):
            continue
        if not job_is_sr and not is_smartrecruiters_evidence_entry(entry):
            continue
        if not _primary_matches_bundle_entry(job, entry):
            continue
        flag = smartrecruiters_active_flag(entry)
        if flag is not None:
            flags.append(flag)
    if True in flags:
        return True
    if False in flags:
        return False
    return None


def smartrecruiters_primary_liveness_rank(job: Mapping[str, Any]) -> int:
    active = smartrecruiters_primary_active(job)
    if active is True:
        return 2
    if active is False:
        return 0
    return 1


def smartrecruiters_live_bundle_entry(job: Mapping[str, Any]) -> Mapping[str, Any] | None:
    """A live SmartRecruiters posting carried in the row's source bundle."""
    bundle = job.get("sourceBundle")
    if not isinstance(bundle, list):
        return None
    for entry in bundle:
        if not isinstance(entry, Mapping) or entry.get("active") is not True:
            continue
        source = clean_text(entry.get("source")).lower()
        adapter = clean_text(entry.get("adapter")).lower()
        source_job_id = clean_text(entry.get("sourceJobId")).lower()
        if not (
            source.startswith("smartrecruiters")
            or adapter == "smartrecruiters"
            or source_job_id.startswith("smartrecruiters:")
        ):
            continue
        has_link = bool(normalize_url(entry.get("jobLink")))
        has_id = any(
            key.startswith("smartrecruiters:")
            for key in smartrecruiters_posting_identity_keys(entry)
        )
        if has_link or has_id:
            return entry
    return None


def smartrecruiters_active_flag(value: Any) -> bool | None:
    """The API ``active`` flag carried by a SmartRecruiters payload row.

    Only a real boolean from the API counts. A missing flag stays unknown; callers
    must not infer liveness from the public page status, because expired postings
    still answer HTTP 200.
    """
    if not isinstance(value, Mapping):
        return None
    active = value.get("active")
    return active if isinstance(active, bool) else None


def is_smartrecruiters_evidence_entry(item: Mapping[str, Any]) -> bool:
    """Whether a source-bundle entry belongs to a SmartRecruiters posting."""
    source = clean_text(item.get("source")).lower()
    adapter = clean_text(item.get("adapter")).lower()
    source_job_id = clean_text(item.get("sourceJobId")).lower()
    job_link = clean_text(item.get("jobLink"))
    return (
        source.startswith("smartrecruiters")
        or adapter == "smartrecruiters"
        or source_job_id.startswith("smartrecruiters:")
        or url_host_matches_domain(job_link, "smartrecruiters.com")
    )


def posting_evidence_fields(item: Mapping[str, Any]) -> dict[str, Any]:
    """Optional posting evidence carried in a source-bundle entry."""
    fields: dict[str, Any] = {}
    if isinstance(item.get("active"), bool):
        fields["active"] = item["active"]
    posting_uuid = clean_text(item.get("uuid") or item.get("postingUuid"))
    if posting_uuid:
        fields["uuid"] = posting_uuid
    body_hash = clean_text(item.get("bodyHash") or item.get("bodyFingerprint"))
    if body_hash:
        fields["bodyHash"] = body_hash.lower()
    return fields


def smartrecruiters_detail_evidence(value: Any) -> dict[str, Any]:
    """Evidence fields from a SmartRecruiters posting detail payload."""
    if not isinstance(value, Mapping):
        return {"active": None, "uuid": "", "bodyHash": ""}
    return {
        "active": smartrecruiters_active_flag(value),
        "uuid": clean_text(value.get("uuid") or value.get("postingUuid")),
        "bodyHash": smartrecruiters_body_hash(value),
    }


def _smartrecruiters_section_text(section: Any) -> str:
    if isinstance(section, str):
        return section
    if isinstance(section, Mapping):
        for key in ("text", "content", "body"):
            value = section.get(key)
            if isinstance(value, str):
                return value
    return ""


def _smartrecruiters_job_ad_sections(value: Mapping[str, Any]) -> Mapping[str, Any]:
    job_ad = value.get("jobAd")
    raw_sections: Any = None
    if isinstance(job_ad, Mapping):
        raw_sections = job_ad.get("sections")
    if not isinstance(raw_sections, Mapping):
        raw_sections = value.get("sections")
    return raw_sections if isinstance(raw_sections, Mapping) else {}


def smartrecruiters_body_hash(value: Any) -> str:
    """A stable hash of the SmartRecruiters job body sections used for duplicate proof.

    The API splits a posting into ``jobDescription``, ``qualifications``,
    ``additionalInformation`` and ``companyDescription``. The first three are the job
    body; ``companyDescription`` is company boilerplate and can differ between two
    postings for the same job, so it is deliberately excluded. The raw section text
    is hashed byte-for-byte (sorted by section key) so a repost with the same body
    produces the same hash.
    """
    if not isinstance(value, Mapping):
        return ""
    explicit = clean_text(value.get("bodyHash") or value.get("bodyFingerprint"))
    if explicit:
        return explicit.lower()
    job_ad = value.get("jobAd")
    if isinstance(job_ad, str):
        return hashlib.sha256(job_ad.encode("utf-8")).hexdigest() if job_ad.strip() else ""
    eligible: dict[str, str] = {}
    for key, section in _smartrecruiters_job_ad_sections(value).items():
        section_text = _smartrecruiters_section_text(section)
        if str(key) != "companyDescription" and section_text.strip():
            eligible[str(key)] = section_text
    if not eligible:
        return ""
    payload = json.dumps(
        sorted(eligible.items()),
        ensure_ascii=False,
        separators=(",", ":"),
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def smartrecruiters_company_slug_from_source_job_id(value: Any) -> str:
    match = re.match(r"^smartrecruiters:([^:]+):\d+$", clean_text(value))
    return norm_text(match.group(1)) if match else ""


def smartrecruiters_company_slugs_from_values(values: Sequence[Any]) -> set[str]:
    slugs: set[str] = set()
    for value in values:
        source_slug = smartrecruiters_company_slug_from_source_job_id(value)
        if source_slug:
            slugs.add(source_slug)
            continue
        url_slug, _posting_id = smartrecruiters_job_identity_from_url(value)
        if url_slug:
            slugs.add(url_slug)
    return slugs


def smartrecruiters_company_slug_from_job(job: Mapping[str, Any]) -> str:
    values: list[Any] = [job.get("sourceJobId"), job.get("jobLink")]
    bundle = job.get("sourceBundle")
    if isinstance(bundle, list):
        for item in bundle:
            if isinstance(item, Mapping):
                values.extend([item.get("sourceJobId"), item.get("jobLink")])
    slugs = smartrecruiters_company_slugs_from_values(values)
    return next(iter(slugs)) if len(slugs) == 1 else ""


def _strong_title_alias(value: Any) -> str:
    alias = norm_text(value)
    if not alias or alias in _GENERIC_TITLE_ALIASES:
        return ""
    tokens = alias.split()
    if len(tokens) < _SMARTRECRUITERS_ALIAS_MIN_TOKENS:
        return ""
    return alias


def smartrecruiters_title_aliases(title: Any) -> list[str]:
    raw_title = clean_text(title)
    if not raw_title:
        return []
    aliases = {_strong_title_alias(raw_title)}
    if smartrecruiters_title_has_alias_separator(raw_title):
        aliases.update(_strong_title_alias(part) for part in re.split(r"\s+/\s+", raw_title))
    return sorted(alias for alias in aliases if alias)


def smartrecruiters_title_has_alias_separator(title: Any) -> bool:
    return bool(re.search(r"\s+/\s+", clean_text(title)))


def smartrecruiters_location_key(job: Mapping[str, Any]) -> str:
    city = norm_text(job.get("city"))
    country = norm_text(job.get("country"))
    if city in _NON_LOCATION_VALUES or country in _NON_LOCATION_VALUES:
        return ""
    return f"{city}|{country}"


def _job_declares_smartrecruiters_adapter(job: Mapping[str, Any]) -> bool:
    source = norm_text(job.get("source"))
    adapter = norm_text(job.get("adapter"))
    source_job_id = clean_text(job.get("sourceJobId"))
    if source.startswith("smartrecruiters") or adapter == "smartrecruiters":
        return True
    if smartrecruiters_company_slug_from_source_job_id(source_job_id):
        return True
    return False


def smartrecruiters_title_location_alias_keys(job: Mapping[str, Any]) -> list[str]:
    if not _job_declares_smartrecruiters_adapter(job):
        return []
    slug = smartrecruiters_company_slug_from_job(job)
    location_key = smartrecruiters_location_key(job)
    if not slug or not location_key:
        return []
    return [
        f"{slug}|{location_key}|{alias}"
        for alias in smartrecruiters_title_aliases(job.get("title"))
    ]


def smartrecruiters_profession_compatible(
    left: Mapping[str, Any], right: Mapping[str, Any]
) -> bool:
    left_profession = norm_text(left.get("profession"))
    right_profession = norm_text(right.get("profession"))
    return not left_profession or not right_profession or left_profession == right_profession


def smartrecruiters_body_hashes(job: Mapping[str, Any]) -> frozenset[str]:
    """Non-empty SmartRecruiters body hashes carried by a declared SR row or bundle."""
    if not _job_declares_smartrecruiters_adapter(job):
        return frozenset()
    hashes: set[str] = set()
    explicit = clean_text(job.get("bodyHash") or job.get("bodyFingerprint"))
    if explicit:
        hashes.add(explicit.lower())
    bundle = job.get("sourceBundle")
    if isinstance(bundle, list):
        for entry in bundle:
            if not isinstance(entry, Mapping):
                continue
            declared = clean_text(
                entry.get("source") or entry.get("adapter") or entry.get("sourceJobId")
            )
            if declared and not is_smartrecruiters_evidence_entry(entry):
                continue
            body_hash = clean_text(entry.get("bodyHash") or entry.get("bodyFingerprint"))
            if body_hash:
                hashes.add(body_hash.lower())
    return frozenset(hashes)


def _same_title_and_company(left: Mapping[str, Any], right: Mapping[str, Any]) -> bool:
    left_title, right_title = norm_text(left.get("title")), norm_text(right.get("title"))
    left_company, right_company = norm_text(left.get("company")), norm_text(right.get("company"))
    return bool(
        left_title
        and right_title
        and left_title == right_title
        and left_company
        and right_company
        and left_company == right_company
    )


def smartrecruiters_same_body_duplicate_match(
    left: Mapping[str, Any], right: Mapping[str, Any]
) -> bool:
    """Proof that two SmartRecruiters rows are the same job: shared body plus identity."""
    if not (
        _job_declares_smartrecruiters_adapter(left) and _job_declares_smartrecruiters_adapter(right)
    ):
        return False
    if not (smartrecruiters_body_hashes(left) & smartrecruiters_body_hashes(right)):
        return False
    if is_smartrecruiters_title_location_alias_match(left, right):
        return True
    return _same_title_and_company(left, right)


def is_smartrecruiters_title_location_alias_match(
    left: Mapping[str, Any], right: Mapping[str, Any]
) -> bool:
    if not (
        smartrecruiters_title_has_alias_separator(left.get("title"))
        or smartrecruiters_title_has_alias_separator(right.get("title"))
    ):
        return False
    if not smartrecruiters_profession_compatible(left, right):
        return False
    return bool(
        set(smartrecruiters_title_location_alias_keys(left))
        & set(smartrecruiters_title_location_alias_keys(right))
    )
