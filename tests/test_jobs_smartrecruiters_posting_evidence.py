"""SmartRecruiters posting evidence carried by fetched and canonical rows."""

from __future__ import annotations

from src.jobs.adapters.parsers.json_payloads import parse_smartrecruiters_jobs_payload_with_stats
from src.jobs.adapters.plugins.provider_api.json_feed import (
    JSON_FEED_SPECS,
    _enrich_smartrecruiters_rows_with_detail,
)
from src.jobs.common.smartrecruiters_identity import (
    smartrecruiters_active_flag,
    smartrecruiters_body_hash,
)


def _detail_payload_row(
    posting_id: str,
    *,
    name: str,
    active: bool,
    uuid: str,
    job_description: str,
    company_description: str,
) -> dict[str, object]:
    return {
        "id": posting_id,
        "name": name,
        "active": active,
        "uuid": uuid,
        "releasedDate": "2026-12-22T15:55:46.513Z",
        "location": {"city": "Montréal", "country": "CA", "remote": True},
        "department": {"label": "Art"},
        "jobAd": {
            "sections": {
                "companyDescription": company_description,
                "jobDescription": {"title": "Job Description", "text": job_description},
                "qualifications": {
                    "title": "Qualifications",
                    "text": "<ul><li>Animation</li></ul>",
                },
                "additionalInformation": {
                    "title": "Additional Information",
                    "text": "<p>Full-time</p>",
                },
            }
        },
    }


def test_smartrecruiters_parser_carries_active_uuid_and_body_hash() -> None:
    jobs, stats = parse_smartrecruiters_jobs_payload_with_stats(
        {
            "content": [
                _detail_payload_row(
                    "744000168566939",
                    name="Animateur technique senior / Senior Technical Animator",
                    active=False,
                    uuid="97dadc9e-cf4f-44b0-ac5c-aa2451fd6fbe",
                    job_description="<p>Même corps de métier</p>",
                    company_description="<p>Company line A</p>",
                ),
                _detail_payload_row(
                    "744000149558319",
                    name="Senior Technical Animator",
                    active=True,
                    uuid="5a449a46-1b97-48c1-aca5-3557100c35b2",
                    job_description="<p>Même corps de métier</p>",
                    company_description="<p>Company line B</p>",
                ),
            ]
        },
        "PeopleCanFly",
        fallback_company="People can Fly Studio",
    )

    assert stats["keptCount"] == 2
    first, second = jobs
    assert first["active"] is False
    assert second["active"] is True
    assert first["uuid"] == "97dadc9e-cf4f-44b0-ac5c-aa2451fd6fbe"
    assert first["bodyHash"]
    assert first["bodyHash"] == second["bodyHash"]


def test_smartrecruiters_list_rows_without_active_flag_are_live_from_listing() -> None:
    jobs, _stats = parse_smartrecruiters_jobs_payload_with_stats(
        {
            "content": [
                {
                    "id": "744000168566939",
                    "name": "Senior Technical Animator",
                    "releasedDate": "2026-12-22T15:55:46.513Z",
                    "location": {"city": "Montréal", "country": "CA"},
                    "department": {"label": "Art"},
                }
            ]
        },
        "PeopleCanFly",
        fallback_company="People can Fly Studio",
    )

    assert len(jobs) == 1
    assert jobs[0]["active"] is True
    assert jobs[0]["bodyHash"] == ""
    assert jobs[0]["uuid"] == ""


def test_smartrecruiters_parser_reads_a_real_single_object_detail_payload() -> None:
    detail = _detail_payload_row(
        "744000168566939",
        name="Animateur technique senior / Senior Technical Animator",
        active=False,
        uuid="97dadc9e-cf4f-44b0-ac5c-aa2451fd6fbe",
        job_description="<p>Même corps de métier</p>",
        company_description="<p>Company line A</p>",
    )
    jobs, stats = parse_smartrecruiters_jobs_payload_with_stats(
        detail, "PeopleCanFly", fallback_company="People can Fly Studio"
    )

    assert stats["keptCount"] == 1
    assert jobs[0]["active"] is False
    assert jobs[0]["bodyHash"]


def test_smartrecruiters_detail_fetch_overrides_list_row_evidence() -> None:
    list_row: dict[str, object] = {
        "sourceJobId": "smartrecruiters:PeopleCanFly:744000168566939",
        "jobLink": "https://jobs.smartrecruiters.com/PeopleCanFly/744000168566939",
        "title": "Animateur technique senior / Senior Technical Animator",
        "active": True,
        "uuid": "",
        "bodyHash": "",
    }
    detail = _detail_payload_row(
        "744000168566939",
        name="Animateur technique senior / Senior Technical Animator",
        active=False,
        uuid="97dadc9e-cf4f-44b0-ac5c-aa2451fd6fbe",
        job_description="<p>Même corps de métier</p>",
        company_description="<p>Company line A</p>",
    )

    def fetch(url: str, _timeout: int) -> str:
        import json

        assert (
            url
            == "https://api.smartrecruiters.com/v1/companies/PeopleCanFly/postings/744000168566939"
        )
        return json.dumps(detail)

    _enrich_smartrecruiters_rows_with_detail(
        [list_row],
        source={"company_id": "PeopleCanFly"},
        spec=JSON_FEED_SPECS["smartrecruiters"],
        fetch_text=fetch,
        timeout_s=5,
        retries=0,
        backoff_s=0.0,
    )

    assert list_row["active"] is False
    assert list_row["uuid"] == "97dadc9e-cf4f-44b0-ac5c-aa2451fd6fbe"
    assert list_row["bodyHash"]


def test_smartrecruiters_plugin_fetches_detail_for_parsed_rows(monkeypatch) -> None:
    import json

    from src.jobs.adapters.plugins.provider_api import json_feed as json_feed_module

    source = {
        "id": "smartrecruiters:company_id:PeopleCanFly",
        "name": "People Can Fly (SmartRecruiters)",
        "studio": "People can Fly Studio",
        "adapter": "smartrecruiters",
        "company_id": "PeopleCanFly",
    }
    list_url = "https://api.smartrecruiters.com/v1/companies/PeopleCanFly/postings"
    detail_url = f"{list_url}/744000168566939"
    detail = _detail_payload_row(
        "744000168566939",
        name="Animateur technique senior / Senior Technical Animator",
        active=False,
        uuid="97dadc9e-cf4f-44b0-ac5c-aa2451fd6fbe",
        job_description="<p>Même corps de métier</p>",
        company_description="<p>Company line A</p>",
    )

    def fetch_text(url: str, _timeout: int) -> str:
        if url == detail_url:
            return json.dumps(detail)
        return json.dumps(
            {
                "content": [
                    {
                        "id": "744000168566939",
                        "name": "Animateur technique senior / Senior Technical Animator",
                        "releasedDate": "2026-12-22T15:55:46.513Z",
                        "location": {"city": "Montréal", "country": "CA"},
                        "department": {"label": "Art"},
                    }
                ],
                "totalFound": 1,
            }
        )

    monkeypatch.setattr(json_feed_module, "registry_entries", lambda _adapter: [source])
    monkeypatch.setattr(
        json_feed_module,
        "fetch_with_retries",
        lambda url, callback, timeout, _retries, _backoff, **_kw: callback(url, timeout),
    )
    monkeypatch.setattr(json_feed_module, "set_source_diagnostics", lambda *_a, **_k: None)

    plugin = json_feed_module._json_feed_plugin("smartrecruiters")
    rows = plugin.run_fn(fetch_text=fetch_text, timeout_s=5, retries=0, backoff_s=0.0)

    assert len(rows) == 1
    assert rows[0]["active"] is False
    assert rows[0]["uuid"] == "97dadc9e-cf4f-44b0-ac5c-aa2451fd6fbe"
    assert rows[0]["bodyHash"]


def test_smartrecruiters_detail_fetch_ignores_mismatched_posting_id() -> None:
    list_row: dict[str, object] = {
        "sourceJobId": "smartrecruiters:PeopleCanFly:744000149558319",
        "jobLink": "https://jobs.smartrecruiters.com/PeopleCanFly/744000149558319",
        "title": "Senior Technical Animator",
        "active": True,
        "uuid": "",
        "bodyHash": "",
    }
    other_detail = {
        "id": "999999999999999",
        "active": False,
        "uuid": "wrong",
        "jobAd": {"sections": {"jobDescription": "wrong job"}},
    }

    def fetch(_url: str, _timeout: int) -> str:
        import json

        return json.dumps(other_detail)

    _enrich_smartrecruiters_rows_with_detail(
        [list_row],
        source={"company_id": "PeopleCanFly"},
        spec=JSON_FEED_SPECS["smartrecruiters"],
        fetch_text=fetch,
        timeout_s=5,
        retries=0,
        backoff_s=0.0,
    )

    assert list_row["active"] is True
    assert list_row["uuid"] == ""
    assert list_row["bodyHash"] == ""


def test_smartrecruiters_detail_fetch_failure_keeps_list_row() -> None:
    list_row: dict[str, object] = {
        "sourceJobId": "smartrecruiters:PeopleCanFly:744000149558319",
        "jobLink": "https://jobs.smartrecruiters.com/PeopleCanFly/744000149558319",
        "title": "Senior Technical Animator",
        "active": True,
        "uuid": "",
        "bodyHash": "",
    }

    def fetch(_url: str, _timeout: int) -> str:
        raise OSError("detail unavailable")

    _enrich_smartrecruiters_rows_with_detail(
        [list_row],
        source={"company_id": "PeopleCanFly"},
        spec=JSON_FEED_SPECS["smartrecruiters"],
        fetch_text=fetch,
        timeout_s=5,
        retries=0,
        backoff_s=0.0,
    )

    assert list_row["active"] is True
    assert list_row["uuid"] == ""
    assert list_row["bodyHash"] == ""


def test_smartrecruiters_active_flag_uses_only_real_api_booleans() -> None:
    assert smartrecruiters_active_flag({"active": False}) is False
    assert smartrecruiters_active_flag({"active": True}) is True
    assert smartrecruiters_active_flag({"active": "false"}) is None
    assert smartrecruiters_active_flag({}) is None


def test_smartrecruiters_body_hash_ignores_company_description_only() -> None:
    left = {
        "jobAd": {
            "sections": {
                "companyDescription": "line A",
                "jobDescription": {"title": "Job Description", "text": "<p>same</p>"},
                "qualifications": {"title": "Qualifications", "text": "<p>same qualifications</p>"},
                "additionalInformation": {
                    "title": "Additional Information",
                    "text": "<p>same extra</p>",
                },
            }
        }
    }
    right = {
        "jobAd": {
            "sections": {
                "companyDescription": "line B",
                "jobDescription": {"title": "Job Description", "text": "<p>same</p>"},
                "qualifications": {"title": "Qualifications", "text": "<p>same qualifications</p>"},
                "additionalInformation": {
                    "title": "Additional Information",
                    "text": "<p>same extra</p>",
                },
            }
        }
    }
    assert smartrecruiters_body_hash(left) == smartrecruiters_body_hash(right)
    assert smartrecruiters_body_hash({"jobAd": {"sections": {"companyDescription": "only"}}}) == ""
