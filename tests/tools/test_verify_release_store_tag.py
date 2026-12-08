"""The bare store tag must be an index, and the store pin must name this release.

``0.3.076`` and ``v0.3.076`` were two different builds, which the digest
comparison catches. A single-platform manifest under the bare tag is the same
failure one step worse: the store would pull one architecture's bits, so the
check has to reject the media type rather than only compare digests. The Umbrel
pin is the same question from the other side: the image tag and the listing
version the store actually serves have to name the release being verified.

These live here rather than in ``test_verify_release.py`` because that file is at
its line-budget cap; the shared fakes and helpers are imported from it.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from tests.tools.test_verify_release import (
    _IMAGE_MANIFEST,
    _INDEX,
    _TAG,
    _VERSION,
    _failed_labels,
    _image,
    _run,
    verify_release,
)


def _bare_tag_is_one_platform_manifest() -> dict[str, Any]:
    image = _image()
    amd64_manifest = image["manifests"]["sha256:" + "1" * 64]
    image["manifests"][_VERSION] = amd64_manifest
    return image


def _bare_tag_is_a_stale_index() -> dict[str, Any]:
    image = _image()
    _media_type, index_body = image["manifests"][_TAG]
    stale = json.loads(index_body)
    stale["manifests"] = stale["manifests"][:1]
    image["manifests"][_VERSION] = (_INDEX, json.dumps(stale).encode())
    return image


def test_a_single_platform_store_tag_fails_on_its_media_type() -> None:
    report = _run(image=_bare_tag_is_one_platform_manifest())

    failures = {check.label: check.detail for check in report.failures}
    assert set(failures) == {"image store tag"}, report.render()
    assert _IMAGE_MANIFEST in failures["image store tag"]
    assert "not a multi-platform index" in failures["image store tag"]


def test_a_historical_tag_notes_a_single_platform_store_tag() -> None:
    report = _run(image=_bare_tag_is_one_platform_manifest(), verify_store=False)

    assert not report.failures, report.render()
    assert "image store tag not compared" in report.render()
    assert "not a multi-platform index" in report.render()


def test_the_bare_version_tag_must_resolve_to_the_verified_index() -> None:
    """Umbrel runs the bare ``<version>`` tag; verifying only ``v<version>`` misses it."""
    report = _run(image=_bare_tag_is_a_stale_index())

    assert "image store tag" in _failed_labels(report)


def test_a_historical_tag_only_notes_the_store_tag() -> None:
    report = _run(image=_bare_tag_is_a_stale_index(), verify_store=False)

    assert not report.failures, report.render()
    assert "image store tag not compared" in report.render()


def test_the_umbrel_store_pin_must_match_the_released_image() -> None:
    report = _run(store_pin={"imageTag": "0.0.1", "version": _VERSION})

    labels = _failed_labels(report)
    assert "umbrel image pin" in labels
    assert "umbrel listing version" not in labels


def test_a_matching_umbrel_pin_passes() -> None:
    report = _run(store_pin={"imageTag": _VERSION, "version": _VERSION})

    assert not report.failures, report.render()


def test_a_historical_version_does_not_compare_the_store_pin() -> None:
    report = _run(
        store_pin={"imageTag": _VERSION, "version": _VERSION},
        verify_store=False,
    )

    assert not report.failures, report.render()
    assert "Umbrel store pin not compared" in report.render()


def test_load_store_pin_reads_the_compose_tag_and_listing_version(tmp_path: Path) -> None:
    compose = tmp_path / "docker-compose.yml"
    compose.write_text(
        "services:\n  web:\n    image: ghcr.io/deathuman/baluffo:0.3.076\n",
        encoding="utf-8",
    )
    listing = tmp_path / "umbrel-app.yml"
    listing.write_text('version: "0.3.076"\n', encoding="utf-8")

    assert verify_release.load_store_pin(compose, listing) == {
        "imageTag": "0.3.076",
        "version": "0.3.076",
    }
