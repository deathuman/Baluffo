from src.source_discovery import probe as probe_module


def test_validate_candidate_for_probe_accepts_two_character_named_tenants() -> None:
    assert probe_module.validate_candidate_for_probe({"adapter": "workable", "account": "8i"}) == (
        True,
        "",
    )
    assert probe_module.validate_candidate_for_probe({"adapter": "greenhouse", "slug": "2k"}) == (
        True,
        "",
    )
    valid, reason = probe_module.validate_candidate_for_probe({"adapter": "lever", "account": "a"})
    assert not valid
    assert "invalid" in reason
