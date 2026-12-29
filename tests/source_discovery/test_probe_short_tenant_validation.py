from src.source_discovery import probe as probe_module
from tests.helpers.inline_discovery_builders import (
    make_source_discovery_test_probe_short_tenant_validation_5,
)


def test_validate_candidate_for_probe_accepts_two_character_named_tenants() -> None:
    assert (
        probe_module.validate_candidate_for_probe({"adapter": "workable", "account": "8i"})
        == make_source_discovery_test_probe_short_tenant_validation_5()
    )
    assert (
        probe_module.validate_candidate_for_probe({"adapter": "greenhouse", "slug": "2k"})
        == make_source_discovery_test_probe_short_tenant_validation_5()
    )
    valid, reason = probe_module.validate_candidate_for_probe({"adapter": "lever", "account": "a"})
    assert not valid
    assert "invalid" in reason
