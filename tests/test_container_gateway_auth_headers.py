from __future__ import annotations

import src.container_gateway as container_gateway


def test_forwardable_headers_preserves_admin_auth_headers() -> None:
    forwarded = container_gateway._forwardable_headers(
        {
            "accept": "application/json",
            "authorization": "Bearer secret-token",
            "content-type": "application/json",
            "x-admin-token": "secret-token",
            "x-other": "drop-me",
        }
    )
    assert forwarded == {
        "Accept": "application/json",
        "Authorization": "Bearer secret-token",
        "Content-Type": "application/json",
        "X-Admin-Token": "secret-token",
    }
