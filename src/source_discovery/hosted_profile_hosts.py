"""Hosts that are a platform profile or directory, never a studio job board.

A page like ``arbitrarymetric.itch.io/jobs`` is one person's profile on a hosting
platform. It is not a company board, so probing it can only spend a probe and miss.
This module owns the documented class in one table; every lane consults it, so the
rule is general rather than a per-source exception.

Matching is by exact host or subdomain, so ``itch.io`` covers ``studio.itch.io`` and
``sites.google.com`` covers only itself (it is already a subdomain).

AI boundary owns: the hosted-profile host class and its predicate.
AI boundary implement in: this file; callers keep their own counters.
AI boundary search before contracts: static candidate builders and the discovery queue gate.
AI boundary verify: `python -m pytest tests/source_discovery/test_hosted_profile_guards.py -q`.
"""

from __future__ import annotations

from urllib.parse import urlparse

# Each entry is a registrable domain a person or studio has a *profile* on. A
# profile lists links; it does not serve the studio's openings. Keep this list to
# host classes, never to one studio's URL.
HOSTED_PROFILE_HOSTS: tuple[str, ...] = (
    # Game storefronts and creator profiles
    "itch.io",
    "steampowered.com",
    "gumroad.com",
    "patreon.com",
    "ko-fi.com",
    "buymeacoffee.com",
    "twitch.tv",
    # Social and professional networks
    "linkedin.com",
    "facebook.com",
    "instagram.com",
    "x.com",
    "twitter.com",
    "threads.net",
    "bsky.app",
    "mastodon.social",
    "reddit.com",
    "discord.gg",
    "tiktok.com",
    "youtube.com",
    "vimeo.com",
    # Portfolio and publishing platforms
    "behance.net",
    "artstation.com",
    "dribbble.com",
    "github.io",
    "notion.site",
    "notion.so",
    "medium.com",
    "substack.com",
    "tumblr.com",
    "pinterest.com",
    "about.me",
    "carrd.co",
    "wixsite.com",
    "wordpress.com",
    "blogspot.com",
    "linktr.ee",
    # Hosted site builders and app stores
    "sites.google.com",
    "apps.apple.com",
    "play.google.com",
)


def hosted_profile_host(url: str) -> str:
    """Return the matched hosted-profile domain for ``url``, or ``""``."""
    try:
        host = (urlparse(str(url or "")).hostname or "").lower().strip().rstrip(".")
    except ValueError:
        return ""
    if not host:
        return ""
    host = host.removeprefix("www.")
    for domain in HOSTED_PROFILE_HOSTS:
        if host == domain or host.endswith(f".{domain}"):
            return domain
    return ""
