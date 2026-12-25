"""Shared location plausibility helpers for parser-layer extraction.

AI boundary owns: location plausibility, city/country acceptance, and parser-layer noise filtering.
AI boundary implement in: this file for adapter location rules; generic text cleanup stays in jobs text_utils.
AI boundary search before contracts: location parsers, canonicalization, data quality audits, and location tests.
AI boundary verify: `npm run lint:repo-guardrails` plus focused location rule tests.
"""

from __future__ import annotations

import re
import unicodedata
from functools import lru_cache
from typing import Any

from src.jobs import text_utils as _text_utils
from src.jobs.text_utils import (
    classify_city_filter_rejection,
    clean_text,
    is_city_noise_fragment,
    looks_like_country_token,
    norm_text,
)

_REMOTEISH_LOCATION_TOKENS = {"remote", "anywhere", "worldwide", "global"}
_LOCATION_LABEL_TOKENS = {
    "location",
    "locations",
    "city",
    "country",
    "job location",
    "work location",
}
_LOCATION_WORK_TYPE_TOKENS = {"hybrid", "onsite", "on site", "full time", "part time"}
_CITY_ABBREVIATION_ALLOWLIST = {"hcmc", "nyc", "la", "sf", "dc"}
_CITY_REGION_DESCRIPTOR_ALLOWLIST = {
    "anz",
    "apac",
    "emea",
    "eu & na",
    "saudi arabia",
    "united arab emirates",
    "us & canada",
}
_CITY_LOCATION_SUFFIX_WORDS = {
    "bay",
    "beach",
    "boro",
    "burg",
    "burgh",
    "canaveral",
    "coast",
    "creek",
    "desert",
    "east",
    "city",
    "falls",
    "field",
    "ford",
    "gate",
    "grove",
    "hague",
    "harbor",
    "harbour",
    "heights",
    "hill",
    "hills",
    "island",
    "islands",
    "jaya",
    "junction",
    "lake",
    "lakes",
    "land",
    "locks",
    "mesa",
    "mouth",
    "north",
    "oaks",
    "park",
    "point",
    "port",
    "prairie",
    "rapids",
    "raton",
    "ridge",
    "shore",
    "south",
    "springs",
    "tikva",
    "town",
    "towns",
    "valley",
    "view",
    "village",
    "ville",
    "west",
    "woods",
    "airport",
    "municipality",
    "township",
    "district",
    "parish",
    "county",
    "prefecture",
    "province",
    "pass",
    "pines",
    "gardens",
    "bluffs",
    "branch",
    "fields",
    "forest",
    "mound",
    "shores",
    "colony",
    "baie",
    "heads",
    "station",
    "terrace",
    "trails",
    "vista",
    "landing",
    "meadows",
    "orchard",
    "palms",
    "plains",
    "corners",
    "farm",
    "lea",
    "ledge",
    "ranch",
    "wells",
    "cross",
    "green",
    "deer",
    "way",
    "low",
    "bank",
    "neck",
    "mawr",
}
_CITY_LOCATION_ALLOWLIST = {
    "aliso viejo",
    "abu dhabi",
    "al ain",
    "annapolis junction",
    "ann arbor",
    "auburn hills",
    "bayan lepas",
    "baton rouge",
    "belo horizonte",
    "ben arous",
    "boca raton",
    "beverly hills",
    "bien hoa",
    "hà nội",
    "ha noi",
    "hồ chí minh",
    "ho chi minh",
    "quảng ngãi",
    "quang ngai",
    "vũng tàu",
    "vung tau",
    "broken arrow",
    "burgess hill",
    "bad homburg",
    "bad nauheim",
    "bad mergentheim",
    "bad rodach",
    "blue bell",
    "bnei brak",
    "briarcliff manor",
    "carol stream",
    "castle rock",
    "castle donington",
    "college station",
    "coral gables",
    "corpus christi",
    "casa grande",
    "ciudad juarez",
    "ciudad lópez mateos",
    "central jakarta",
    "mccammon",
    "mchenry",
    "mckinney",
    "mclean",
    "newport news",
    "thành phố thủ dầu một",
    "thanh pho thu dau mot",
    "tweed heads",
    "burleigh heads",
    "browns plains",
    "gold coast",
    "golden valley",
    "green bay",
    "green forest",
    "greenwood village",
    "glen allen",
    "glen burnie",
    "grand prairie",
    "grand rapids",
    "grand forks",
    "glenwood springs",
    "buenos aires",
    "costa mesa",
    "cape town",
    "cape canaveral",
    "chula vista",
    "colorado springs",
    "costa rica",
    "center valley",
    "flowery branch",
    "hemel hempstead",
    "highlands ranch",
    "des moines",
    "dee why",
    "florham park",
    "frankfurt am main",
    "george town",
    "hoogvliet rotterdam",
    "hong kong",
    "hod hasharon",
    "kuala lumpur",
    "johor bahru",
    "leamington spa",
    "long beach",
    "macquarie park",
    "little rock",
    "mountain view",
    "mountain home",
    "mercer island",
    "milan",
    "milton keynes",
    "miami beach",
    "mammoth lakes",
    "narre warren",
    "moose jaw",
    "myrtle beach",
    "navi mumbai",
    "novi sad",
    "noarlunga centre",
    "oakland",
    "oak brook",
    "old bridge",
    "palm beach gardens",
    "petah tikva",
    "petaling jaya",
    "palo alto",
    "palm desert",
    "paso robles",
    "phnom penh",
    "playa vista",
    "porto alegre",
    "porto nacional",
    "ridgefield park",
    "rancho cucamonga",
    "round rock",
    "sugar land",
    "samut prakan",
    "silver spring",
    "smithfield plains",
    "stansted mountfitchet",
    "royal leamington spa",
    "shah alam",
    "simpang ampat",
    "sunshine coast",
    "stone mountain",
    "sankt ingbert",
    "tel aviv",
    "temple terrace",
    "the hague",
    "thousand oaks",
    "thuringowa central",
    "upper arlington",
    "virginia beach",
    "vicente lópez",
    "walnut creek",
    "westlake village",
    "windsor locks",
    "white bear",
    "white plains",
    "woodland hills",
    "waterloo",
    "wellington",
    "washington dc",
    "lake forest",
    "lake jackson",
    "lake mary",
    "lombardy",
    "great neck",
    "kings bay base",
    "ramat gan",
    "voorhees township",
    "schwäbisch gmünd",
    "eagle river",
    "falls church",
    "englewood cliffs",
    "greater noida",
    "joint base andrews",
    "koh samui",
    "kuta selatan",
    "mill hall",
    "adelaide airport",
    "agrate brianza",
    "albert lea",
    "alula",
    "antigua guatemala",
    "aransas pass",
    "banja luka",
    "bell gardens",
    "bennetts green",
    "bila tserkva",
    "bowling green",
    "brown deer",
    "bryn mawr",
    "camp verde",
    "cape coral",
    "colonia juárez",
    "colts neck",
    "council bluffs",
    "diamond bar",
    "eaton socon",
    "essendon fields",
    "estación central",
    "farmers branch",
    "federal way",
    "flower mound",
    "frenchs forest",
    "gepps cross",
    "grand baie",
    "grand ledge",
    "hamilton township",
    "high wycombe",
    "howell township",
    "hạ long",
    "independence township",
    "jackson township",
    "kato scholari",
    "kings mountain",
    "københavn",
    "lagrange",
    "lake arbor",
    "lake worth",
    "les mureaux",
    "loma linda",
    "lower hutt",
    "malmö municipality",
    "manalapan township",
    "middle river",
    "millstone township",
    "noosa heads",
    "norton shores",
    "ouro branco",
    "owings mills",
    "paraguaçu paulista",
    "peachtree corners",
    "pembroke pines",
    "phú thọ",
    "point pleasant",
    "pontian district",
    "red bank",
    "river ranch",
    "rosh haayin",
    "royal tunbridge wells",
    "sesto calende",
    "show low",
    "si maha phot",
    "southern pines",
    "state college",
    "surfers paradise",
    "the colony",
    "thái nguyên",
    "toms river",
    "tây ninh",
    "warner robins",
    "warwick farm",
    "wiener neustadt",
    "winter garden",
    "wrocław",
    "杉並区",
}
_CITY_LOCATION_PREFIX_WORDS = {
    "de",
    "del",
    "da",
    "do",
    "dos",
    "du",
    "di",
    "la",
    "le",
    "of",
    "and",
    "or",
    "van",
    "von",
    "der",
    "den",
    "el",
    "y",
}
_CITY_LOCATION_PREFIXES = {
    "new",
    "san",
    "santa",
    "santo",
    "saint",
    "st",
    "st.",
    "los",
    "las",
    "fort",
    "port",
    "mount",
    "north",
    "south",
    "east",
    "west",
    "rio",
    "río",
    "sao",
    "são",
    "gran",
}
_CITY_GARBAGE_SINGLE_TOKEN_KEYWORDS = {
    "about",
    "accessibility",
    "ai",
    "analytics",
    "art",
    "audio",
    "admin",
    "blog",
    "backdrop",
    "blur",
    "block",
    "content",
    "code",
    "company",
    "companies",
    "consent",
    "consumer",
    "corporate",
    "creative",
    "customer",
    "enablement",
    "explore",
    "finance",
    "games",
    "gaming",
    "document",
    "developers",
    "hardware",
    "illustrator",
    "google",
    "gutenify",
    "grid",
    "gutter",
    "senior",
    "learn",
    "legal",
    "marketing",
    "official",
    "product",
    "products",
    "privacy",
    "recruitment",
    "results",
    "search",
    "services",
    "site",
    "scroll",
    "support",
    "technology",
    "terms",
    "justification",
    "style",
    "styles",
    "menu",
    "pageviewed",
    "news",
    "serving",
    "staff",
    "swaziland",
    "testora",
    "techland",
    "walking",
    "space",
    "column",
    "moz",
    "button",
    "inner",
    "editor",
    "shadow",
    "object",
    "element",
    "node",
    "icon",
    "label",
    "text",
    "item",
    "items",
    "link",
    "links",
    "row",
    "rows",
    "list",
    "lists",
    "svg",
    "path",
    "image",
    "img",
    "size",
    "home",
    "wrapper",
    "container",
    "section",
    "header",
    "footer",
    "main",
    "body",
    "nav",
    "panel",
    "dropdown",
    "tab",
    "tabs",
    "webkit",
    "website",
    "wizards",
}
_LOWERCASE_CITY_CHROME_TOKENS = {
    "background",
    "intrinsic",
    "mobile",
    "paced",
    "primary",
    "pageviewed",
    "runtime",
    "space",
    "column",
    "moz",
    "button",
    "inner",
    "editor",
    "shadow",
    "object",
    "element",
    "node",
    "icon",
    "label",
    "text",
    "item",
    "items",
    "link",
    "links",
    "row",
    "rows",
    "list",
    "lists",
    "svg",
    "path",
    "image",
    "img",
    "size",
    "home",
    "wrapper",
    "container",
    "section",
    "header",
    "footer",
    "main",
    "body",
    "nav",
    "panel",
    "dropdown",
    "tab",
    "tabs",
    "touch",
    "widget",
}
_CITY_CHROME_LABELS = {
    "about",
    "accessibility services",
    "admin",
    "backdrop",
    "blog",
    "blur",
    "clear search results",
    "company",
    "companies",
    "corporate",
    "creative",
    "cookies and consent policies",
    "content",
    "explore",
    "document",
    "gutenify",
    "google analytics",
    "get started",
    "official website",
    "privacy policy",
    "privacy policy legal eula",
    "read more",
    "senior",
    "security and compliance",
    "menu",
    "site",
    "terms of service",
    "webkit",
    "event:'pageviewed'",
    "techland",
    "space",
    "visit their website",
    "we're sorry",
}
_WORK_TYPE_NOISE_TOKENS = {
    "contract",
    "fixed term",
    "fixed-term",
    "freelance",
    "full time",
    "full-time",
    "hybrid",
    "intern",
    "internship",
    "on site",
    "onsite",
    "part time",
    "part-time",
    "permanent",
    "seasonal",
    "temporary",
    "volunteer",
}
_LOCATION_PREFIX_NOISE = (
    "as a ",
    "as an ",
    "assist ",
    "assist with ",
    "click ",
    "data privacy statement ",
    "engage with ",
    "if you ",
    "learn ",
    "our ",
    "please ",
    "location: ",
    "location - ",
    "to view ",
    "view ",
    "we are ",
    "we're ",
    "we're looking ",
    "work location: ",
    "you will ",
)
_LOCATION_FRAGMENT_NOISE = (
    "administrative & support services",
    "administration",
    "agree disagree learn more",
    "ai & technology",
    "ai campaigns that convert wishlists into revenue",
    "ai enablement",
    "ai solutions pm",
    "art & animation",
    "assist with outdoor photos",
    "bachelor's degree",
    "business inquiries",
    "china games recruitment sourcer",
    "clear search results",
    "code wizards",
    "code wizards group",
    "communications",
    "concepteur technique narratif",
    "consumer products",
    "cookies and consent policies",
    "creative marketing",
    "data privacy statement legal notice",
    "du planst und",
    "elementor",
    "engage with your audience",
    "exclusively as a digital document",
    "games fqa warsaw",
    "games programming",
    "gaming website",
    "head of creative production",
    "internal ai product owner",
    "join offroad games",
    "google analytics",
    "learn more",
    "marketing design team lead",
    "navigation",
    "new graduate recruitment",
    "outdoor photos",
    "performance marketing",
    "privacy policy",
    "privacy policy legal eula",
    "product associate",
    "product management",
    "product video ads",
    "products and services",
    "raw power games",
    "solutions",
    "stormind games",
    "support services",
    "support team lead",
    "technology",
    "three words to describe",
    "there are no current openings",
    "we're looking for talented professionals",
    "we're sorry",
    "you will bring our world",
    "yesterday marked international women's day",
)
_CITY_MULTI_LANGUAGE_PROSE_INDICATORS = (
    "concepteur",
    "planst",
    "veröffentlichst",
    "postuler",
    "rejoindre",
)
_DATE_LIKE_RE = re.compile(
    r"(?i)^(?:"
    r"\d{4}"
    r"|(?:jan|january|feb|february|mar|march|apr|april|may|jun|june|jul|july|aug|august|sep|sept|september|oct|october|nov|november|dec|december)\.?\s+\d{1,2}(?:,\s*\d{2,4})?"
    r"|\d{1,2}\s+(?:jan|january|feb|february|mar|march|apr|april|may|jun|june|jul|july|aug|august|sep|sept|september|oct|october|nov|november|dec|december)\.?(?:,\s*\d{2,4})?"
    r"|\d{1,2}[./-]\d{1,2}(?:[./-]\d{2,4})?"
    r")$"
)
_LONG_DIGIT_WORD_BLOB_RE = re.compile(r"(?i)^\d+\s+\w+$")
_ID_LIKE_RE = re.compile(r"(?i)^(?:\d+[_-][a-f0-9]+|[a-f0-9]{8,})$")
_VERSION_LIKE_RE = re.compile(r"(?i)^v\d+(?:\.\d+)+$")
_HOURS_INFO_RE = re.compile(r"(?i)^(?:[a-z]{2}\s*\+\s*\d+\s+hours)$")
_PHONE_LIKE_RE = re.compile(r"(?i)(?:\+?\d[\d\s().-]{6,}\d|\(?\d{3}\)?[-.\s]?\d{3}[-.\s]?\d{4})")
_URL_LIKE_RE = re.compile(r"(?i)\b(?:https?://|www\.)")
_SITE_TIME_RE = re.compile(r"(?i)(?:\b\d{1,2}:\d{2}(?::\d{2})?\b|\b\d{1,2}\s*(?:am|pm)\b)")
_SITE_TEXT_LOCATION_WORDS = frozenset(
    {
        "about",
        "accept",
        "admin",
        "advertising",
        "attribute",
        "all",
        "apply",
        "aria",
        "assets",
        "back",
        "backdrop",
        "badge",
        "banner",
        "blur",
        "border",
        "bottom",
        "build",
        "button",
        "cal",
        "cap",
        "career",
        "careers",
        "channel",
        "channels",
        "chevron",
        "click",
        "close",
        "coaches",
        "collaborate",
        "column",
        "community",
        "components",
        "consistency",
        "contact",
        "content",
        "contextual",
        "cookie",
        "cookies",
        "culture",
        "custom",
        "cv",
        "data",
        "date",
        "decline",
        "description",
        "display",
        "document",
        "dropdown",
        "editor",
        "element",
        "end",
        "endobj",
        "excerpt",
        "experimentation",
        "fact",
        "far",
        "feature",
        "free",
        "grrrr",
        "featured",
        "filter",
        "filters",
        "font",
        "footer",
        "group",
        "hands",
        "header",
        "heading",
        "height",
        "here",
        "home",
        "icon",
        "image",
        "img",
        "inner",
        "input",
        "item",
        "items",
        "job",
        "jobs",
        "join",
        "label",
        "launch",
        "legal",
        "link",
        "links",
        "list",
        "lists",
        "login",
        "logout",
        "making",
        "margin",
        "menu",
        "more",
        "nav",
        "navigation",
        "next",
        "nitrous",
        "node",
        "object",
        "online",
        "open",
        "openings",
        "overview",
        "padding",
        "page",
        "panel",
        "path",
        "pcgamer",
        "pin",
        "portfolio",
        "posted",
        "predictable",
        "previous",
        "privacy",
        "proofing",
        "questionnaire",
        "read",
        "real",
        "register",
        "resume",
        "roles",
        "row",
        "rows",
        "scaling",
        "script",
        "scroll",
        "search",
        "section",
        "send",
        "share",
        "signin",
        "signup",
        "single",
        "site",
        "size",
        "sort",
        "space",
        "spyware",
        "stage",
        "stretched",
        "szkolenia",
        "submit",
        "subscribe",
        "summary",
        "svg",
        "tab",
        "tabs",
        "talent",
        "terms",
        "text",
        "the",
        "thumbnail",
        "time",
        "title",
        "to",
        "touch",
        "tweak",
        "view",
        "video",
        "videos",
        "wallet",
        "wallets",
        "webkit",
        "website",
        "widget",
        "width",
        "wrapper",
    }
)
_SITE_TEXT_PROSE_WORDS = frozenset(
    {
        "always",
        "are",
        "aria",
        "back",
        "but",
        "can",
        "cannot",
        "click",
        "consistency",
        "could",
        "culture",
        "description",
        "drag",
        "feature",
        "has",
        "have",
        "here",
        "holds",
        "is",
        "nitrous",
        "not",
        "our",
        "resume",
        "send",
        "should",
        "that",
        "their",
        "these",
        "they",
        "this",
        "those",
        "video",
        "videos",
        "was",
        "we",
        "were",
        "will",
        "width",
        "would",
        "you",
        "your",
    }
)
_LOCATION_ORG_WORD_RE = re.compile(
    r"(?i)\b(?:games?|studios?|interactive|entertainment|productions?|pictures?"
    r"|animation|software|technologies|technology|labs?|media|group|company|corporation"
    r"|corp|inc|ltd|publishing|pcgamer|ign|gamespot|polygon|kotaku|eurogamer"
    r"|steam|reddit|facebook|twitter|instagram|linkedin|youtube|discord)\b"
)
_EMAIL_LIKE_RE = re.compile(r"(?i)\b[\w.+-]+@[\w.-]+\.\w+\b")
_COMPANY_SUFFIX_RE = re.compile(
    r"(?i)\b(?:limited|ltd|llc|inc|incorporated|corp|corporation|gmbh|plc|pty|s\.a\.?|s\.r\.l\.?|srl|b\.v\.?|bv|a\.b\.?|oy|as|aps|sp\.? z o\.?o\.?)\b"
)
_CSS_LIKE_RE = re.compile(
    r"(?i)(?:--|var\(|calc\(|box-shadow|grid-gutter|padding:|border:|width:|size:|\b\d+(?:\.\d+)?(?:px|vw|vh|rem|em|%)\)?)"
)
_SCRIPT_LIKE_RE = re.compile(
    r"(?i)(?:document\.|addEventListener|DOMContentLoaded|querySelector|innerHTML|setTimeout|console\.|function\s*\(|\{\{|\}\})"
)


def _looks_like_country_token(value: str) -> bool:
    return looks_like_country_token(value)


def _location_candidate_words(value: str) -> list[str]:
    return re.findall(r"[A-Za-z\u00C0-\u024F\u1E00-\u1EFF0-9']+", value)


def _normalized_location_name(token: str) -> str:
    return re.sub(r"[\s_-]+", " ", norm_text(token)).strip()


def _looks_like_location_name(token: str, words: list[str]) -> bool:
    if not words:
        return False
    lower_words = [word.lower() for word in words]
    if any(
        word in _CITY_LOCATION_PREFIX_WORDS
        or word in _CITY_LOCATION_PREFIXES
        or word in {"de", "del", "da", "do", "du", "of", "and", "or"}
        for word in lower_words
    ):
        return True
    if len(words) <= 3 and len(set(lower_words)) < len(lower_words):
        return True
    if _normalized_location_name(token) in _CITY_LOCATION_ALLOWLIST:
        return True
    from src.jobs.location_lookup import lookup_city_country, lookup_region_country

    if lookup_city_country(token) or lookup_region_country(token):
        return True
    if lower_words[-1] in _CITY_LOCATION_SUFFIX_WORDS and len(words) <= 4:
        return all(
            word.istitle() or word.isupper() or word.lower() in _CITY_LOCATION_PREFIX_WORDS
            for word in words[:-1]
        )
    return len(words) == 1 and (
        ("'" in words[0] and words[0].replace("'", "").isalpha()) or words[0].istitle()
    )


def _site_text_technical_reason(text: str) -> str:
    if any(mark in text for mark in ("®", "™", "©", "…")):
        return "site_chrome"
    if _URL_LIKE_RE.search(text) or _SCRIPT_LIKE_RE.search(text) or _CSS_LIKE_RE.search(text):
        return "technical_noise"
    if _SITE_TIME_RE.search(text):
        return "technical_noise"
    return ""


def _site_text_token_reason(tokens: list[str]) -> str:
    if not tokens:
        return "technical_noise"
    if len(tokens) == 1 and tokens[0] in _SITE_TEXT_LOCATION_WORDS:
        return "site_chrome"
    if len(tokens) <= 4 and all(token in _SITE_TEXT_LOCATION_WORDS for token in tokens):
        return "site_chrome"
    return ""


def _site_text_pipe_reason(text: str) -> str:
    if "|" not in text:
        return ""
    fragments = [clean_text(part) for part in re.split(r"\s*\|\s*", text) if clean_text(part)]
    if len(fragments) >= 2 and any(site_text_location_reason(part) for part in fragments):
        return "prose_bleed"
    return ""


def _site_text_dash_side_reason(sides: list[str]) -> str:
    for side in sides:
        side_tokens = _location_candidate_words(side)
        if (
            len(side_tokens) >= 2
            and _normalized_location_name(side) not in _CITY_LOCATION_ALLOWLIST
            and not _looks_like_location_name(side, side_tokens)
        ):
            return "prose_bleed"
    return ""


def _site_text_dash_reason(text: str) -> str:
    if not any(dash in text for dash in ("—", "–")):
        return ""
    sides = [clean_text(part) for part in re.split(r"\s*[—–]\s*", text) if clean_text(part)]
    if any(_LOCATION_ORG_WORD_RE.search(side) for side in sides):
        return "prose_bleed"
    return _site_text_dash_side_reason(sides)


def _site_text_delimited_reason(text: str) -> str:
    if "+" in text and re.search(r"[A-Za-z]{2,}\+", text):
        return "prose_bleed"
    if ";" in text:
        return "prose_bleed"
    pipe_reason = _site_text_pipe_reason(text)
    if pipe_reason:
        return pipe_reason
    return _site_text_dash_reason(text)


def _site_text_has_non_latin_prose(text: str, tokens: list[str]) -> bool:
    letters = [
        char
        for char in unicodedata.normalize("NFKD", text)
        if char.isalpha() and not unicodedata.combining(char)
    ]
    if not letters or all(char.isascii() for char in letters):
        return False
    if all(unicodedata.name(char, "").startswith("LATIN") for char in letters):
        return False
    return len(tokens) >= 3 and any(char.islower() for char in letters)


def _site_text_prose_reason(text: str, normalized: str, tokens: list[str]) -> str:
    if _site_text_has_non_latin_prose(text, tokens):
        return "prose_bleed"
    if len(tokens) >= 2 and any(token in _SITE_TEXT_PROSE_WORDS for token in tokens):
        if normalized not in _CITY_LOCATION_ALLOWLIST:
            return "prose_bleed"
    if (
        len(tokens) >= 3
        and text == text.lower()
        and all(char.isalpha() or char.isspace() or char in ",.'-" for char in text)
    ):
        return "prose_bleed"
    return ""


def _is_canonical_city_country_summary(text: str) -> bool:
    if text.count(",") != 1:
        return False
    city_part, country_part = (clean_text(part) for part in text.split(",", 1))
    if not city_part or not re.fullmatch(r"[A-Z]{2}", country_part):
        return False
    from src.jobs.location_lookup import is_valid_country_code, lookup_city_country

    if not is_valid_country_code(country_part):
        return False
    looked_up = lookup_city_country(city_part)
    return bool(looked_up) and looked_up.upper() == country_part


def _site_text_location_reason_impl(value: Any) -> str:
    text = clean_text(value)
    if not text:
        return ""
    if is_city_noise_fragment(text) or _is_canonical_city_country_summary(text):
        return ""
    normalized = _normalized_location_name(text)
    tokens = [token.casefold() for token in re.findall(r"[^\W_]+", normalized, flags=re.UNICODE)]
    if _COMPANY_SUFFIX_RE.search(text):
        return "prose_bleed"
    checks = (
        _site_text_technical_reason(text),
        _site_text_token_reason(tokens),
        _site_text_delimited_reason(text),
        _site_text_prose_reason(text, normalized, tokens),
    )
    for reason in checks:
        if reason:
            return reason
    return ""


_site_text_location_reason_cached = lru_cache(maxsize=_text_utils.TEXT_NORMALIZATION_CACHE_SIZE)(
    _site_text_location_reason_impl
)


def site_text_location_reason(value: Any) -> str:
    """High-confidence site-text/prose guard for city and location fields.

    Conservative on purpose: real places such as ``Frankfurt am Main, DE``,
    ``Balneário Camboriú``, ``Jakarta Selatan``, or ``Montreal – Canada`` return
    an empty reason and stay untouched.
    """
    if isinstance(value, str) and not _text_utils.LEGACY_NORMALIZATION:
        return _site_text_location_reason_cached(value)
    return _site_text_location_reason_impl(value)


def _fragment_looks_like_location_value_impl(fragment: str) -> bool:
    text = clean_text(fragment)
    if not text:
        return False
    normalized = _normalized_location_name(text)
    if normalized in _REMOTEISH_LOCATION_TOKENS:
        return True
    if normalized in _CITY_REGION_DESCRIPTOR_ALLOWLIST:
        return True
    if _looks_like_country_token(text):
        return True
    if site_text_location_reason(text):
        return False
    words = _location_candidate_words(text)
    if not words:
        return False
    if any(separator in text for separator in (",", "/", "-")):
        return True
    return _looks_like_location_name(text, words)


_fragment_looks_like_location_value_cached = lru_cache(
    maxsize=_text_utils.TEXT_NORMALIZATION_CACHE_SIZE
)(_fragment_looks_like_location_value_impl)


def _fragment_looks_like_location_value(fragment: str) -> bool:
    """Pure predicate over one fragment; memoised because a summary re-tests every part."""

    if isinstance(fragment, str) and not _text_utils.LEGACY_NORMALIZATION:
        return _fragment_looks_like_location_value_cached(fragment)
    return _fragment_looks_like_location_value_impl(fragment)


def _looks_like_pipe_joined_location_summary(token: str) -> bool:
    if "|" not in token:
        return False
    fragments = [clean_text(part) for part in re.split(r"\s*\|\s*", token) if clean_text(part)]
    if len(fragments) < 2:
        return False
    return all(_fragment_looks_like_location_value(fragment) for fragment in fragments)


def _classify_chrome_or_label_noise(token: str, normalized: str) -> str:
    if normalized in _LOCATION_LABEL_TOKENS:
        return "site_chrome"
    if normalized in _CITY_CHROME_LABELS or any(
        label in normalized for label in _CITY_CHROME_LABELS
    ):
        return "site_chrome"
    if token.endswith(":") and normalized.rstrip(":") not in _REMOTEISH_LOCATION_TOKENS:
        return "technical_noise"
    return ""


def _classify_prose_or_role_noise(normalized: str) -> str:
    if "student and recent graduates" in normalized:
        return "role_category"
    if any(normalized.startswith(prefix) for prefix in _LOCATION_PREFIX_NOISE):
        return "prose_bleed"
    if any(fragment in normalized for fragment in _LOCATION_FRAGMENT_NOISE):
        if any(keyword in normalized for keyword in _CITY_GARBAGE_SINGLE_TOKEN_KEYWORDS):
            return "role_category"
        if any(indicator in normalized for indicator in _CITY_MULTI_LANGUAGE_PROSE_INDICATORS):
            return "prose_bleed"
        return "role_category"
    if any(indicator in normalized for indicator in _CITY_MULTI_LANGUAGE_PROSE_INDICATORS):
        return "prose_bleed"
    return ""


def _has_technical_bracket_noise(token: str) -> bool:
    return any(char in token for char in ("[", "]", "{", "}", "<", ">", "=", "|")) or (
        "(" in token and ")" not in token
    )


def _classify_technical_city_noise(token: str, normalized: str, words: list[str]) -> str:
    if _URL_LIKE_RE.search(token) or _EMAIL_LIKE_RE.search(token):
        return "technical_noise"
    if _PHONE_LIKE_RE.search(token):
        return "technical_noise"
    if _CSS_LIKE_RE.search(token) or _SCRIPT_LIKE_RE.search(token):
        return "technical_noise"
    if _DATE_LIKE_RE.fullmatch(token) or _VERSION_LIKE_RE.fullmatch(normalized):
        return "technical_noise"
    if _HOURS_INFO_RE.fullmatch(normalized):
        return "technical_noise"
    if _ID_LIKE_RE.fullmatch(normalized.replace(" ", "")) or _LONG_DIGIT_WORD_BLOB_RE.fullmatch(
        token
    ):
        return "technical_noise"
    if _has_technical_bracket_noise(token):
        return "technical_noise"
    if "?" in token or token.startswith((".", "*", "+", "@", "#", "!")):
        return "technical_noise"
    if not words or not any(char.isalnum() for char in token):
        return "technical_noise"
    return ""


def _classify_single_city_word(token: str, words: list[str]) -> str | None:
    if len(words) != 1:
        return None
    word = words[0]
    lowered_word = word.lower()
    if lowered_word in _CITY_ABBREVIATION_ALLOWLIST:
        return ""
    if len(lowered_word) == 1 and lowered_word.isalpha() and lowered_word.islower():
        return "technical_noise"
    if lowered_word in _LOWERCASE_CITY_CHROME_TOKENS and (
        token == token.lower() or token.istitle()
    ):
        return "site_chrome"
    if "'" in word and word.replace("'", "").isalpha():
        return ""
    if lowered_word in _CITY_GARBAGE_SINGLE_TOKEN_KEYWORDS:
        return "role_category"
    if word.isdigit():
        return "technical_noise"
    if word.isupper():
        return "technical_noise" if len(word) <= 4 else "organization_bleed"
    if not word.istitle() and not word.islower():
        return "organization_bleed"
    return ""


def _is_company_name_location(token: str, alpha_words: list[str]) -> bool:
    if len(alpha_words) < 2:
        return False
    if any(
        mark in token for mark in ("|", "—", "–", "/", ";", ":", "(", ")", "[", "]", "{", "}", ",")
    ):
        return False
    last_word = alpha_words[-1]
    if not (_LOCATION_ORG_WORD_RE.fullmatch(last_word) or _COMPANY_SUFFIX_RE.fullmatch(last_word)):
        return False
    words = _location_candidate_words(token)
    if words != alpha_words or not words:
        return False
    return all(
        word.istitle() or word.isupper() or word.lower() in _CITY_LOCATION_PREFIX_WORDS
        for word in words
    )


def _split_city_country_suffix(token: str) -> tuple[str, str]:
    if token.count(",") != 1 or any(sep in token for sep in ("|", ";")):
        return "", ""
    city_part, country_part = (clean_text(part) for part in token.split(",", 1))
    if not city_part or not country_part or not _looks_like_country_token(country_part):
        return "", ""
    return city_part, country_part


def _is_city_country_company_name(token: str) -> bool:
    city_part, _country_part = _split_city_country_suffix(token)
    if not city_part:
        return False
    alpha_words = [
        word
        for word in _location_candidate_words(city_part)
        if any(char.isalpha() for char in word)
    ]
    return _is_company_name_location(city_part, alpha_words)


def _has_city_place_noise_word(alpha_words: list[str], normalized: str) -> bool:
    if any(fragment in normalized for fragment in _LOCATION_FRAGMENT_NOISE):
        return True
    return any(
        word.lower() in _CITY_GARBAGE_SINGLE_TOKEN_KEYWORDS
        or word.lower() in _LOWERCASE_CITY_CHROME_TOKENS
        or word.lower() in _SITE_TEXT_PROSE_WORDS
        for word in alpha_words
    )


def _has_place_name_casing(alpha_words: list[str]) -> bool:
    first = alpha_words[0]
    if not (first.istitle() or first.isupper() or not first[0].isascii()):
        return False
    for word in alpha_words[1:]:
        if word.istitle() or word.isupper() or not word[0].isascii():
            continue
        if word.lower() in _CITY_LOCATION_PREFIX_WORDS:
            continue
        return False
    return True


def _is_plain_city_place_name(city_part: str) -> bool:
    normalized = _normalized_location_name(city_part)
    if normalized in _CITY_LOCATION_ALLOWLIST:
        return True
    from src.jobs.location_lookup import lookup_city_country

    if lookup_city_country(city_part):
        return True
    if any(not (char.isalpha() or char.isspace() or char in ".'’-") for char in city_part):
        return False
    words = _location_candidate_words(city_part)
    alpha_words = [word for word in words if any(char.isalpha() for char in word)]
    if not alpha_words or len(alpha_words) > 4:
        return False
    if _is_company_name_location(city_part, alpha_words):
        return False
    if _has_city_place_noise_word(alpha_words, normalized):
        return False
    return _has_place_name_casing(alpha_words)


def _classify_multi_city_words(token: str, words: list[str], alpha_words: list[str]) -> str:
    if any(word.lower() in _CITY_GARBAGE_SINGLE_TOKEN_KEYWORDS for word in alpha_words):
        return "role_category"
    if "&" in token:
        return "role_category"
    if (
        "," in token
        and sum(
            1
            for word in alpha_words
            if word.islower() and word.lower() not in _CITY_LOCATION_PREFIX_WORDS
        )
        >= 2
    ):
        return "prose_bleed"
    if len(alpha_words) > 6 and not any(delimiter in token for delimiter in (",", "/", "-")):
        return "prose_bleed"
    if alpha_words and all(word.islower() for word in alpha_words):
        return "prose_bleed"
    if len(alpha_words) <= 3 and all((word.istitle() or word.isupper()) for word in alpha_words):
        if any(
            delimiter in token
            for delimiter in (
                ",",
                "/",
                "-",
                "\u2013",
                "\u2014",
                "\u00e2\u20ac\u201c",
                "\u00e2\u20ac\u201d",
            )
        ):
            return ""
        if not _looks_like_location_name(token, words):
            return "name_like"
    return ""


def _is_preserved_city_location(token: str, normalized: str) -> bool:
    if normalized in _CITY_REGION_DESCRIPTOR_ALLOWLIST:
        return True
    if _looks_like_pipe_joined_location_summary(token):
        return True
    if normalized in _REMOTEISH_LOCATION_TOKENS or _looks_like_country_token(token):
        return True
    if normalized in _CITY_LOCATION_ALLOWLIST:
        return True
    city_part, _country_part = _split_city_country_suffix(token)
    return bool(city_part and _is_plain_city_place_name(city_part))


def _classify_unopened_city_closer(token: str) -> str:
    if not token.endswith((")", "]", "}")):
        return ""
    if any(opening in token for opening in ("(", "[", "{")):
        return ""
    stripped = token.rstrip(")]}")
    if stripped and re.fullmatch(r"[A-Za-z??-??']+(?:\s+[A-Za-z??-??']+)*", stripped):
        return "role_category"
    return ""


def _classify_city_filter_result(token: str) -> str:
    rejection = classify_city_filter_rejection(token)
    if not rejection or rejection == "semantic_location_noise":
        return ""
    if rejection in {"time_fragment", "css_fragment", "ambiguous_code"}:
        return "technical_noise"
    if rejection in {"prose_or_navigation", "compound_non_city"}:
        return "prose_bleed"
    return "role_category"


def _classify_city_token(
    token: str, normalized: str, words: list[str], alpha_words: list[str]
) -> str:
    result = (
        _classify_chrome_or_label_noise(token, normalized)
        or _classify_prose_or_role_noise(normalized)
        or _classify_technical_city_noise(token, normalized, words)
    )
    if result:
        return result
    single_result = _classify_single_city_word(token, words)
    if single_result is not None:
        return single_result
    return _classify_multi_city_words(token, words, alpha_words)


def _classify_city_garbage_impl(value: Any) -> str:
    token = clean_text(value)
    if not token:
        return ""
    if ";" in token:
        return "prose_bleed"
    normalized = _normalized_location_name(token)
    words = _location_candidate_words(token)
    alpha_words = [word for word in words if any(char.isalpha() for char in word)]
    if _is_city_country_company_name(token):
        return ""
    if _is_preserved_city_location(token, normalized):
        return ""
    if _is_company_name_location(token, alpha_words):
        return ""
    chrome_reason = _classify_chrome_or_label_noise(token, normalized)
    if chrome_reason:
        return chrome_reason
    site_reason = site_text_location_reason(token)
    if site_reason:
        return site_reason
    closer_result = _classify_unopened_city_closer(token)
    if closer_result:
        return closer_result
    filter_result = _classify_city_filter_result(token)
    if filter_result:
        return filter_result
    return _classify_city_token(token, normalized, words, alpha_words)


_classify_city_garbage_cached = lru_cache(maxsize=_text_utils.TEXT_NORMALIZATION_CACHE_SIZE)(
    _classify_city_garbage_impl
)


def classify_city_garbage(value: Any) -> str:
    """Pure; memoised because callers reclassify the same token across parse attempts."""

    if isinstance(value, str) and not _text_utils.LEGACY_NORMALIZATION:
        return _classify_city_garbage_cached(value)
    return _classify_city_garbage_impl(value)


def _is_company_or_compound_location_token(token: str) -> bool:
    if ";" in token or _is_city_country_company_name(token):
        return True
    alpha_words = [
        word for word in _location_candidate_words(token) if any(char.isalpha() for char in word)
    ]
    return _is_company_name_location(token, alpha_words)


def _is_plausibly_location_candidate_impl(value: Any) -> bool:
    token = clean_text(value)
    if not token:
        return False
    if _is_company_or_compound_location_token(token):
        return False
    lowered = norm_text(token)
    normalized = re.sub(r"[\s_-]+", " ", lowered).strip()
    base = normalized.rstrip(":")
    if normalized in {"", "na", "n/a", "none", "unknown"}:
        return False
    if normalized in _CITY_REGION_DESCRIPTOR_ALLOWLIST:
        return False
    if not token[0].isalnum():
        return False
    if base in _REMOTEISH_LOCATION_TOKENS:
        return True
    if base in _LOCATION_LABEL_TOKENS:
        return False
    if _looks_like_country_token(token):
        return True
    if normalized in _WORK_TYPE_NOISE_TOKENS:
        return False
    return classify_city_garbage(token) == ""


_is_plausibly_location_candidate_cached = lru_cache(
    maxsize=_text_utils.TEXT_NORMALIZATION_CACHE_SIZE
)(_is_plausibly_location_candidate_impl)


def is_plausibly_location_candidate(value: Any) -> bool:
    """Pure; memoised because the fragment walk judges the same token repeatedly."""

    if isinstance(value, str) and not _text_utils.LEGACY_NORMALIZATION:
        return _is_plausibly_location_candidate_cached(value)
    return _is_plausibly_location_candidate_impl(value)
