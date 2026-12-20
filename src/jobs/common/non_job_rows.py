"""Provider-specific non-job row detection, junk titles, and company repair.

BambooHR boards that redirect to the BambooHR marketing site, static career
pages that scrape legal/navigation/news links, and Game Jobs cards that expose
navigation/company text as titles or generic descriptors as companies all
produced rows that are not real jobs. These predicates are shared by parsers,
canonicalization, finalization, and lifecycle drain so a fresh run removes
existing bad rows without an operator command.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from typing import Any
from urllib.parse import urlparse

from src.jobs.job_link_company import company_from_job_link
from src.jobs.text_utils import clean_text

__all__ = [
    "BAMBOOHR_JOB_PATH_RE",
    "GAMEJOBS_JOB_PATH_RE",
    "gamejobs_company_from_description",
    "is_ats_hostname_company",
    "is_bamboohr_non_job_url",
    "is_bamboohr_tenant_host",
    "is_gamejobs_non_job_row",
    "is_non_job_provider_row",
    "looks_like_generic_gamejobs_company",
    "looks_like_non_job_link",
    "looks_like_non_job_title",
    "repair_gamejobs_company",
    "repair_hostname_company",
]

BAMBOOHR_JOB_PATH_RE = re.compile(
    r"^/(?:careers/(?!list$)[a-z0-9][a-z0-9-]*|jobs/view(?:/[^/]+|\.php)|jobs/\d+)$"
)
GAMEJOBS_JOB_PATH_RE = re.compile(r"^/jobs/[a-z0-9][a-z0-9._-]*$")
_BAMBOOHR_NON_TENANT_HOSTS = frozenset(
    {
        "bamboohr.com",
        "www.bamboohr.com",
        "app.bamboohr.com",
        "api.bamboohr.com",
        "privacy.bamboohr.com",
        "documentation.bamboohr.com",
        "support.bamboohr.com",
        "help.bamboohr.com",
        "status.bamboohr.com",
        "resources.bamboohr.com",
    }
)
_GAMEJOBS_BAD_TITLE_PATTERNS = (
    re.compile(r"(?i)\bbased\s+in\b.*\bmakers\s+of\b"),
    re.compile(r"(?i)\b(?:game|games|gamedev)\s+(?:dev\s+)?studio$"),
    re.compile(r"(?i)\bbased\s+studio$"),
)
_GAMEJOBS_BAD_TITLES = frozenset({"game artist jobs", "post a job for free"})

_ATS_HOSTNAME_SUFFIXES = (
    "bamboohr.com",
    "breezy.hr",
    "applytojob.com",
    "recruitee.com",
    "teamtailor.com",
    "personio.de",
    "myworkdayjobs.com",
    "workday.com",
    "greenhouse.io",
    "lever.co",
    "ashbyhq.com",
    "smartrecruiters.com",
    "pinpointhq.com",
    "workable.com",
)

_RAW_URL_TITLE_RE = re.compile(r"(?i)^\s*(?:https?://\S+|www\.\S+)\s*$")
_COOKIE_LEGAL_TITLE_RE = re.compile(
    r"(?i)(?:"
    r"\b(?:this|our|the)?\s*website\s+uses?\s+cookies?\b"
    r"|\bcookies?\s+(?:policy|policies|consent|settings|preferences)\b"
    r"|\bterms\s+(?:of\s+(?:use|service)|(?:and|&)\s+conditions)\b"
    r"|\bwebshop\s+terms\b"
    r"|\bprivacy\s+(?:policy|policies|notice)\b"
    r"|\blegal\s+notice\b"
    r"|\brecruitment\s+privacy\b"
    r"|\bdata\s+privacy\s+statement\b"
    r"|\bimprint\b"
    r")"
)
_NAV_CTA_TITLE_RE = re.compile(
    r"(?i)^(?:"
    r"talent\s+community"
    r"|join\s+(?:our\s+)?talent\s+community"
    r"|click\s+here(?:\b.*)?"
    r"|apply\s+here|apply\s+now"
    r"|back(?:\s+(?:to|home)\b.*)?"
    r"|go\s+back(?:\b.*)?"
    r"|return\s+to\b.*"
    r"|view\s+(?:all\s+)?(?:open\s+)?(?:jobs|positions|roles|openings)(?:\s*\(\d+\))?"
    r"|view\s+all\b.*"
    r"|open\s+positions|join\s+our\s+team|join\s+us"
    r")\s*$"
)
_ARTICLE_TITLE_RE = re.compile(
    r"(?i)(?:"
    r"\bspoiler\s+warning\b"
    r"|\bcharacters?\s+builds?\b"
    r"|\bhardware\s+buying\s+guides?\b"
    r"|\bopen\s+games\s*\(\d"
    r")"
)
# Editorial headlines that sites mix into navigation or Related Content modules.
# Kept narrow: only the common how-to / tips-for / how-leaders shapes, with any
# leading emoji or punctuation stripped before the phrase check.
_EDITORIAL_TITLE_RE = re.compile(r"(?i)^\W*(?:how\s+to\b|how\s+leaders?\b|tips\s+for\b)")
_RUSSIAN_NAV_TITLES = frozenset({"заполнить анкету", "задать вопрос hr", "отправить резюме"})
_TITLE_JOB_HINT_RE = re.compile(
    r"(?i)\b(?:"
    r"artists?|designers?|engineers?|programmers?|developers?|managers?|directors?"
    r"|producers?|specialists?|analysts?|scientists?|writers?|animators?|coordinators?"
    r"|recruiters?|architects?|consultants?|assistants?|leads?|principals?|interns?"
    r"|technicians?|technical|qa|quality|operations"
    r"|marketing|community|data|security|devops|infrastructure|finance|legal|hr|talent"
    r"|mobile|web|backend|frontend|full[- ]?stack|ui|ux|audio|content|training|sales"
    r"|account|partnership|research|software|systems|localization|monetization|retention"
    r"|gameplay|level|environment|character|vfx|sound|composers?|creative|product|project"
    r"|head|chief|officer|president|vice|vp|testers?|test|support|admin|administrators?"
    r"|people|culture|story|narrative|cinematic|lighting|rigging|texture|modelers?"
    r"|generalists?|editors?|video|graphics|render|tools|entwickler\w*"
    r")\b"
)
_CJK_JOB_HINT_RE = re.compile(
    r"インターン|エンジニア|デザイナー|プログラマー|プランナー|クリエイター|アーティスト"
    r"|ディレクター|マネージャー|募集|求人|採用|職種"
)
_JOB_SLUG_HINT_RE = re.compile(
    r"(?i)\b(?:"
    r"artists?|designers?|engineers?|programmers?|developers?|managers?|directors?"
    r"|producers?|specialists?|analysts?|scientists?|writers?|animators?|coordinators?"
    r"|recruiters?|architects?|consultants?|assistants?|interns?|technicians?"
    r"|testers?|administrators?|composers?|modelers?|generalists?|editors?|support"
    r"|gameplay|level|environment|character|vfx|sound|lighting|rigging|texture"
    r"|qa|entwickler\w*"
    r")\b"
)
_JOB_ANNOUNCEMENT_SLUG_RE = re.compile(
    r"(?i)(?:"
    r"^(?:jobs?|vacanc(?:y|ies)|openings?|positions?)$"
    r"|\b(?:we\s+are|we\s+re|were|now)\s+hiring\b"
    r"|\bjoin\s+(?:us|our\s+team|the\s+team)\b"
    r"|\bjob\s+opportunit(?:y|ies)\b"
    r"|\b(?:come\s+)?work\s+with\s+us\b"
    r"|\bwe\s+are\s+looking\s+for\b"
    r")"
)
# Hard non-job pages (policy, legal, forms, profiles) plus content sections that
# only count as non-job when the final slug is not a job title.
_NON_JOB_HARD_PATH_RE = re.compile(
    r"(?i)(?:^|/)(?:"
    r"privacy(?:-policy|-notice)?|cookie(?:-policy|-settings)?|legal(?:/|$)|legal-notice"
    r"|imprint|terms(?:-and-conditions|-of-use|-of-service)?"
    r"|compliance(?:/|$)|machine-readable-files|candidateportalsignup|talentcommunity"
    r"|questionnaire|profile|forums?|wiki"
    r")(?:/|$)"
)
_NON_JOB_SECTION_PATH_RE = re.compile(
    r"(?i)(?:^|/)(?:"
    r"resources|news|articles?|blogs?|top-content|press|guides?|reviews?|games|people"
    r"|services|industries|solutions"
    r")(?:/|$)"
)

# Game Jobs exposes employer taglines instead of studio names. A real studio
# name always contains at least one distinctive token; a descriptor is built
# only from generic industry words, geography adjectives, or action phrases.
_GENERIC_COMPANY_WORDS = frozenset(
    {
        "a",
        "an",
        "the",
        "and",
        "or",
        "of",
        "in",
        "on",
        "at",
        "for",
        "to",
        "from",
        "by",
        "with",
        "without",
        "our",
        "we",
        "us",
        "you",
        "your",
        "is",
        "are",
        "was",
        "were",
        "be",
        "can",
        "will",
        "game",
        "games",
        "gaming",
        "gamedev",
        "dev",
        "development",
        "developer",
        "developers",
        "studio",
        "studios",
        "publishing",
        "publisher",
        "publishers",
        "company",
        "companies",
        "collective",
        "project",
        "projects",
        "brand",
        "department",
        "internship",
        "internships",
        "team",
        "teams",
        "world",
        "worlds",
        "experience",
        "experiences",
        "asset",
        "assets",
        "animation",
        "agency",
        "recruitment",
        "staffing",
        "industry",
        "igaming",
        "health",
        "wellness",
        "dungeon",
        "sports",
        "advertising",
        "esports",
        "arcade",
        "slot",
        "slots",
        "rpg",
        "mmo",
        "mmorpg",
        "mmoarpg",
        "vr",
        "xr",
        "aaa",
        "indie",
        "mobile",
        "multiplayer",
        "online",
        "metaverse",
        "playable",
        "incubation",
        "interactive",
        "entertainment",
        "art",
        "artist",
        "artists",
        "theme",
        "park",
        "social",
        "family",
        "kids",
        "kid",
        "classic",
        "adventure",
        "action",
        "sci",
        "fi",
        "horror",
        "war",
        "racing",
        "strategy",
        "casual",
        "hardcore",
        "premium",
        "boutique",
        "major",
        "leading",
        "global",
        "worldwide",
        "international",
        "local",
        "remote",
        "fully",
        "hybrid",
        "onsite",
        "independent",
        "small",
        "large",
        "big",
        "top",
        "well",
        "known",
        "next",
        "generation",
        "new",
        "future",
        "award",
        "winning",
        "hand",
        "drawn",
        "virtual",
        "reality",
        "digital",
        "technology",
        "technologies",
        "software",
        "media",
        "production",
        "productions",
        "creator",
        "creators",
        "maker",
        "makers",
        "partner",
        "partners",
        "leader",
        "leaders",
        "series",
        "since",
        "video",
        "early",
        "stages",
        "rogue",
        "like",
        "state",
        "vfx",
        "across",
        "platforms",
        "including",
        "pc",
        "player",
        "coop",
        "pve",
        "fps",
        "immersive",
        "high",
        "quality",
        "singapore",
        "indepedent",
        "3d",
        "2d",
        "portuguese",
        "brazilian",
        "german",
        "french",
        "italian",
        "spanish",
        "canadian",
        "australian",
        "british",
        "english",
        "american",
        "asian",
        "european",
        "swedish",
        "polish",
        "ukrainian",
        "turkish",
        "japanese",
        "korean",
        "chinese",
        "indian",
        "dutch",
        "belgian",
        "swiss",
        "austrian",
        "danish",
        "finnish",
        "norwegian",
        "irish",
        "scottish",
        "welsh",
        "mexican",
        "argentinian",
        "chilean",
        "colombian",
        "russian",
        "czech",
        "hungarian",
        "romanian",
        "bulgarian",
        "greek",
        "israeli",
        "uae",
        "uk",
        "usa",
        "unannounced",
        "unnannounced",
        "untitled",
        "secret",
        "confidential",
        "undisclosed",
        "newly",
        "formed",
        "startup",
        "emerging",
        "build",
        "building",
        "create",
        "creating",
        "make",
        "making",
        "develop",
        "developing",
        "publish",
        "work",
        "working",
        "hire",
        "hiring",
        "join",
        "looking",
        "owned",
        "help",
        "based",
    }
)
_GENERIC_COMPANY_PATTERNS = (
    re.compile(r"(?i)\bbased\s+in\b"),
    re.compile(r"(?i)-based\b"),
    re.compile(r"(?i)\bbased\s+(?:studio|game|gaming)\b"),
    re.compile(r"(?i)\bmakers?\s+of\b"),
    re.compile(r"(?i)\bopen[- ]world\b"),
    re.compile(r"(?i)\bvirtual\s+reality\b"),
    re.compile(r"(?i)\bgame\s+(?:in|about|for)\b"),
    re.compile(r"(?i)\binspired\s+by\b"),
    re.compile(r"(?i)\bfor\s+real[- ]time\b"),
    re.compile(r"(?i)\bstate\s+of\s+the\s+art\b"),
    re.compile(r"(?i)\b(?:godot|unreal|unity)\s+(?:action|rpg|game|adventure|horror)\b"),
    re.compile(r"(?i)\b(?:game|gaming)\s+(?:dev\s+)?studio\s+in\s+[\w -]+$"),
    re.compile(
        r"(?i)^(?:building|creating|crafting|developing|making|publishing|hiring|leading)\b"
    ),
    re.compile(r"(?i)^remote\s+[\w-]+\s+(?:game\s+|gaming\s+)?(?:studio|developer|company)$"),
)
_GENERIC_COMPANY_ENDS = (
    " based studio",
    " brand",
    " technology company",
    " internship program",
    " production department",
)
_GENERIC_COMPANY_EXACT = frozenset({"game jobs", "game artist jobs", "unknown"})
_COMPANY_STOPWORDS = frozenset(
    {
        "a",
        "an",
        "and",
        "at",
        "but",
        "by",
        "for",
        "from",
        "here",
        "in",
        "is",
        "it",
        "join",
        "of",
        "on",
        "or",
        "our",
        "that",
        "the",
        "their",
        "they",
        "this",
        "to",
        "we",
        "when",
        "where",
        "with",
        "you",
        "you’ll",
        "you'll",
        "we’ll",
        "we'll",
        "we’re",
        "we're",
        "let’s",
        "let's",
        "i’m",
        "i'm",
        "description",
        "company",
        "about",
        "position",
        "role",
        "job",
        "title",
        "headquarters",
        "location",
        "salary",
        "employment",
    }
)
_DESCRIPTION_COMPANY_PATTERNS = (
    re.compile(r"\bTHE WORLD OF\s+([A-Z0-9][\w&.'’-]*)"),
    re.compile(r"(?i:\bhere at)\s+([A-Z0-9][\w&.'’-]*(?:\s+[A-Z0-9][\w&.'’-]*){0,5})"),
    re.compile(r"(?i:\bwelcome to)\s+([A-Z0-9][\w&.'’-]*(?:\s+[A-Z0-9][\w&.'’-]*){0,5})"),
    re.compile(
        r"(?i:\bat)\s+([A-Z0-9][\w&.'’-]*(?:\s+[A-Z0-9][\w&.'’-]*){0,5})(?:[,?!.]|\s+(?:and|to|where|who)\b)"
    ),
    re.compile(r"\bWe are\s+([A-Z0-9][\w&.'’-]*(?:\s+[A-Z0-9][\w&.'’-]*){0,4})(?:,|\.|!|\s+and\b)"),
    re.compile(
        r"\b([A-Z0-9][\w&.'’-]*(?:\s+[A-Z0-9][\w&.'’-]*){0,5})\s+is\s+"
        r"(?:an?\s+)?(?:[A-Za-z&'’-]+\s+){0,5}"
        r"(?:studio|developer|publisher|company|leader|creator|maker)\b"
    ),
    re.compile(
        r"\b([A-Z0-9][\w&.'’-]*(?:\s+[A-Z0-9][\w&.'’-]*){0,5})\s+is\s+"
        r"(?:hiring|looking for|seeking|recruiting|expanding|growing|building)\b"
    ),
    re.compile(r"\bJoin\s+([A-Z0-9][\w&.'’-]*(?:\s+[A-Z0-9][\w&.'’-]*){0,5})(?:[,.!]|$)"),
    re.compile(
        r"\b([A-Z0-9][\w&.'’-]*(?:\s+[A-Z0-9][\w&.'’-]*){0,4})\s+"
        r"(?:builds?|develops?|makes?|creates?|publishes?|produces?)\b"
    ),
)


def is_bamboohr_tenant_host(host: str) -> bool:
    """True for a customer BambooHR subdomain, not BambooHR's own site."""
    normalized = clean_text(host).strip().lower().split(":", 1)[0]
    if not normalized or normalized in _BAMBOOHR_NON_TENANT_HOSTS:
        return False
    return normalized.endswith(".bamboohr.com")


def is_bamboohr_non_job_url(url: str) -> bool:
    """True for a BambooHR URL that is not a per-job detail page."""
    raw = clean_text(url)
    if not raw:
        return False
    try:
        parsed = urlparse(raw)
    except ValueError:
        return False
    host = (parsed.hostname or "").strip().lower()
    if host != "bamboohr.com" and not host.endswith(".bamboohr.com"):
        return False
    if not is_bamboohr_tenant_host(host):
        return True
    path = (parsed.path or "").rstrip("/").lower()
    return not bool(BAMBOOHR_JOB_PATH_RE.match(path))


def is_gamejobs_non_job_row(row: Mapping[str, Any]) -> bool:
    """True for a gamejobs.work row that is navigation, a duplicate, or a tagline."""
    raw = clean_text(row.get("jobLink"))
    if not raw:
        return False
    try:
        parsed = urlparse(raw)
    except ValueError:
        return False
    host = (parsed.hostname or "").strip().lower()
    if host not in {"gamejobs.work", "www.gamejobs.work"}:
        return False
    path = (parsed.path or "").rstrip("/").lower()
    if path in {"", "/"} or path == "/jobs/new" or path.endswith("/apply"):
        return True
    if not GAMEJOBS_JOB_PATH_RE.match(path):
        return True
    title = clean_text(row.get("title"))
    if not title:
        return False
    if title.lower() in _GAMEJOBS_BAD_TITLES:
        return True
    return any(pattern.search(title) for pattern in _GAMEJOBS_BAD_TITLE_PATTERNS)


def _has_title_job_hint(raw: str) -> bool:
    return bool(_TITLE_JOB_HINT_RE.search(raw) or _CJK_JOB_HINT_RE.search(raw))


def _looks_like_marketing_or_article_title(raw: str) -> bool:
    if _ARTICLE_TITLE_RE.search(raw) or _EDITORIAL_TITLE_RE.match(raw) or "©" in raw:
        return True
    return "?" in raw and not _has_title_job_hint(raw)


def _looks_like_long_prose_title(raw: str) -> bool:
    if len(raw) < 160 or _has_title_job_hint(raw):
        return False
    if any(mark in raw for mark in ".!?。！？"):
        return True
    return len(raw.split()) >= 25


def looks_like_non_job_title(title: Any) -> bool:
    """True for navigation, legal, article, or raw-URL titles scraped as jobs."""
    raw = clean_text(title)
    if not raw:
        return False
    if raw.casefold() in _RUSSIAN_NAV_TITLES:
        return True
    if _RAW_URL_TITLE_RE.match(raw):
        return True
    if _COOKIE_LEGAL_TITLE_RE.search(raw):
        return True
    if _NAV_CTA_TITLE_RE.match(raw):
        return True
    return _looks_like_marketing_or_article_title(raw) or _looks_like_long_prose_title(raw)


def looks_like_non_job_link(job_link: Any) -> bool:
    """True when a job link points at policy, support, news, forum, or profile pages."""
    raw = clean_text(job_link)
    if not raw:
        return False
    try:
        parsed = urlparse(raw)
    except ValueError:
        return False
    if parsed.scheme not in {"http", "https"}:
        return False
    path = (parsed.path or "").lower()
    if not path or path == "/":
        return False
    if _NON_JOB_HARD_PATH_RE.search(path):
        return True
    if not _NON_JOB_SECTION_PATH_RE.search(path):
        return False
    last_segment = path.rstrip("/").rsplit("/", 1)[-1]
    slug_words = last_segment.replace("-", " ").replace("_", " ")
    if _JOB_ANNOUNCEMENT_SLUG_RE.search(slug_words):
        return False
    return not bool(_JOB_SLUG_HINT_RE.search(slug_words) or _CJK_JOB_HINT_RE.search(slug_words))


def looks_like_generic_gamejobs_company(company: Any) -> bool:
    """True when a Game Jobs employer label is a tagline, not a studio name."""
    raw = clean_text(company)
    if not raw:
        return True
    lowered = raw.casefold()
    if lowered in _GENERIC_COMPANY_EXACT:
        return True
    if any(pattern.search(raw) for pattern in _GENERIC_COMPANY_PATTERNS):
        return True
    if any(lowered.endswith(suffix) for suffix in _GENERIC_COMPANY_ENDS):
        return True
    tokens = re.findall(r"[^\W_]+", lowered, flags=re.UNICODE)
    meaningful = [token for token in tokens if not token.isdigit()]
    if not meaningful:
        return True
    return all(token in _GENERIC_COMPANY_WORDS for token in meaningful)


def _clean_company_candidate(candidate: str) -> str:
    cleaned = clean_text(candidate).strip(" .,-–—:;&!?")
    if not cleaned:
        return ""
    for prefix in ("About", "Description", "Company", "Profile", "JOB"):
        if cleaned.startswith(prefix) and len(cleaned) > len(prefix):
            remainder = cleaned[len(prefix) :]
            if remainder[:1].isupper():
                cleaned = remainder
    words = cleaned.split()
    if len(words) >= 2 and len(words) % 2 == 0:
        half = len(words) // 2
        if [word.casefold() for word in words[:half]] == [word.casefold() for word in words[half:]]:
            words = words[:half]
            cleaned = " ".join(words)
    return cleaned.strip(" .,-–—:;&!?")


def _candidate_is_usable(candidate: str) -> bool:
    if not candidate or candidate.casefold() in _COMPANY_STOPWORDS:
        return False
    if re.search(r"[.!?]", candidate):
        return False
    if re.search(
        r"(?i)\b(?:job|role|position|animator|artist|engineer|designer|developer|programmer)\b",
        candidate,
    ):
        return False
    if re.search(r"(?i)\b(?:you|we|they|it|that|i|let)['’](?:ll|re|ve|d|m|s)\b", candidate):
        return False
    return not looks_like_generic_gamejobs_company(candidate)


def gamejobs_company_from_description(description: Any) -> str:
    """Recover the studio name from a Game Jobs RSS description."""
    text = clean_text(description)[:4000]
    if not text:
        return ""
    for pattern in _DESCRIPTION_COMPANY_PATTERNS:
        for match in pattern.finditer(text):
            candidate = _clean_company_candidate(match.group(1))
            if not _candidate_is_usable(candidate):
                continue
            if candidate.isalpha() and candidate.isupper():
                candidate = candidate.title()
            return candidate
    for match in re.finditer(
        r"(?i)\b[\w.+-]+@([a-z0-9-]+)\.(games|studio|gg|com|io|co|net)\b", text
    ):
        domain = match.group(1).replace("-", " ").replace("_", " ")
        if domain.casefold() in {
            "gmail",
            "yahoo",
            "hotmail",
            "outlook",
            "icloud",
            "protonmail",
        }:
            continue
        name = domain.title()
        candidate = (
            f"{name} Games"
            if match.group(2).casefold() == "games" and not name.casefold().endswith(" games")
            else name
        )
        if _candidate_is_usable(candidate):
            return candidate
    return ""


def repair_gamejobs_company(
    company: Any,
    description: Any,
    job_link: Any,
    fallback_company: Any = "",
) -> str:
    """Return a real studio name, or Unknown, never a Game Jobs tagline."""
    candidate = clean_text(company)
    if looks_like_generic_gamejobs_company(candidate):
        recovered = gamejobs_company_from_description(description)
        candidate = recovered or ""
    candidate = repair_hostname_company(
        candidate, clean_text(job_link), clean_text(fallback_company)
    )
    if not candidate or looks_like_generic_gamejobs_company(candidate):
        return "Unknown"
    return candidate


def is_non_job_provider_row(row: Mapping[str, Any]) -> bool:
    """True when a row is a known provider/listing non-job shape."""
    return (
        is_bamboohr_non_job_url(clean_text(row.get("jobLink")))
        or is_gamejobs_non_job_row(row)
        or looks_like_non_job_link(row.get("jobLink"))
        or looks_like_non_job_title(row.get("title"))
    )


def is_ats_hostname_company(company: str) -> bool:
    """True when the company value is an ATS hostname, not a studio name."""
    raw = clean_text(company).lower()
    if not raw or " " in raw:
        return False
    if "://" in raw:
        raw = (urlparse(raw).hostname or "").lower()
    if not raw:
        return False
    return any(raw == suffix or raw.endswith(f".{suffix}") for suffix in _ATS_HOSTNAME_SUFFIXES)


def repair_hostname_company(company: str, job_link: str, fallback_company: str = "") -> str:
    """Replace an ATS hostname company with a readable studio name."""
    raw = clean_text(company)
    if not is_ats_hostname_company(raw):
        return raw
    derived = clean_text(company_from_job_link(clean_text(job_link)))
    if derived and not is_ats_hostname_company(derived):
        return derived
    fallback = clean_text(fallback_company)
    if fallback and not is_ats_hostname_company(fallback):
        return fallback
    host = raw.lower().split("/", 1)[0]
    for suffix in _ATS_HOSTNAME_SUFFIXES:
        if host == suffix:
            return raw
        if host.endswith(f".{suffix}"):
            token = host[: -(len(suffix) + 1)].rsplit(".", 1)[-1]
            humanized = token.replace("-", " ").replace("_", " ").strip().title()
            if humanized:
                return humanized
    return raw
