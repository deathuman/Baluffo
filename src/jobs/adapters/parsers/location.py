"""Location parsing utilities shared across provider parsers.

AI boundary owns: provider-parser location extraction, normalization, and structured location detail shaping.
AI boundary implement in: this file for parser-layer location details; global location plausibility belongs in location_rules/text_utils.
AI boundary search before contracts: provider parsers, location rules, CanonicalJob location contract, and parser location tests.
AI boundary verify: `npm run lint:repo-guardrails` plus focused location parser tests.
"""

from __future__ import annotations

import re
import unicodedata
from functools import lru_cache
from typing import Any

from src.jobs import text_utils as _text_utils
from src.jobs.adapters.location_rules import (
    _LOCATION_WORK_TYPE_TOKENS,
    _REMOTEISH_LOCATION_TOKENS,
    _looks_like_location_name,
    classify_city_garbage,
    site_text_location_reason,
)
from src.jobs.adapters.location_rules import (
    is_plausibly_location_candidate as _is_plausibly_location_candidate,
)
from src.jobs.location_lookup import (
    is_valid_country_code,
    lookup_city_country,
    lookup_region_country,
)
from src.jobs.normalizers import normalize_country
from src.jobs.text_utils import (
    COUNTRY_TOKEN_ALIASES,
    classify_city_filter_rejection,
    clean_text,
    get_city_filter_option_values,
    invalid_location_reason,
    is_city_noise_fragment,
    looks_like_country_token,
    norm_text,
    sanitize_country_text,
)

_LOCATION_KEY_SEPARATOR_RE = re.compile(r"[\s_-]+")
_LOCATION_KEY_NON_ALNUM_RE = re.compile(r"[^a-z0-9 ]+")
_LOCATION_PART_SPLIT_RE = re.compile(r"\s*[,/|;]\s*|\s+[–—]\s+|\s+-\s+")
_LOCATION_COMPACT_SEPARATOR_RE = re.compile(r"[-_]+")
_WORK_QUALIFIER_RE = re.compile(
    r"(?i)(?<![a-z])(?:fully\s+remote|remote(?:[-\s]first)?|hybrid(?:[-\s]remote)?"
    r"|remote[-\s]hybrid|anywhere|worldwide|global|on[-\s]?site|onsite)(?![a-z])"
)
_WORK_QUALIFIER_PAREN_RE = re.compile(
    r"(?i)\(\s*[^)]*\b(?:remote|hybrid|on[-\s]?site|onsite)\b[^)]*\)"
)
_WORK_QUALIFIER_STRIP_RE = re.compile(
    r"(?i)(?<![a-z])(?:fully\s+remote|remote(?:[-\s]first)?|hybrid(?:[-\s]remote)?"
    r"|remote[-\s]hybrid|anywhere|worldwide|global|on[-\s]?site|onsite)(?![a-z])"
)
_PLACEHOLDER_TOKENS = {"unknown", "n/a", "na", "none", "null", "blank"}
# The combining range NFKD decomposition overwhelmingly produces; anything outside it falls back
# to the per-character check, so this table only ever shortens the common path.
_COMBINING_MARKS_0300_036F: dict[int, None] = {code: None for code in range(0x300, 0x370)}

_CITY_LOCATION_KEY_ALIASES = {
    "munchen": "munich",
    "muenchen": "munich",
    "munich": "munich",
    "montreal": "montreal",
    "montréal": "montreal",
    "münchen": "munich",
    "quebec": "quebec",
    "québec": "quebec",
    "quebec city": "quebec city",
    "québec city": "quebec city",
    "warszawa": "warsaw",
    "warsaw": "warsaw",
}
_CITY_COUNTRY_HINTS = {
    "amsterdam": "NL",
    "barcelona": "ES",
    "bellevue": "US",
    "berlin": "DE",
    "baku": "AZ",
    "abidjan": "CI",
    "bern": "CH",
    "beijing": "CN",
    "bermuda": "BM",
    "brno": "CZ",
    "bogota": "CO",
    "bogotá": "CO",
    "cambridge": "GB",
    "chicago": "US",
    "copenhagen": "DK",
    "bucharest": "RO",
    "dublin": "IE",
    "edinburgh": "GB",
    "espoo": "FI",
    "gibraltar": "GI",
    "greenland": "GL",
    "helsinki": "FI",
    "hong kong": "HK",
    "hollywood": "US",
    "isle of man": "IM",
    "london": "GB",
    "los angeles": "US",
    "lviv": "UA",
    "melbourne": "AU",
    "mexico city": "MX",
    "montreal": "CA",
    "mosta": "MT",
    "munich": "DE",
    "mumbai": "IN",
    "nassau": "BS",
    "new york city": "US",
    "nicosia": "CY",
    "ankara": "TR",
    "paris": "FR",
    "pristina": "XK",
    "pune": "IN",
    "riyadh": "SA",
    "quebec": "CA",
    "quebec city": "CA",
    "rawabi": "PS",
    "seoul": "KR",
    "shanghai": "CN",
    "singapore": "SG",
    "sofia": "BG",
    "sydney": "AU",
    "kuala lumpur": "MY",
    "san francisco": "US",
    "san francisco bay area": "US",
    "san juan": "PR",
    "stockholm": "SE",
    "tallinn": "EE",
    "tartu": "EE",
    "tokyo": "Japan",
    "istanbul": "TR",
    "islamabad": "PK",
    "lima": "PE",
    "lisbon": "PT",
    "manila": "PH",
    "milan": "IT",
    "toronto": "CA",
    "vilnius": "LT",
    "vancouver": "CA",
    "warsaw": "PL",
    "wales": "GB",
}
_AMBIGUOUS_CITY_COUNTRY_HINTS = {
    "cambridge",
    "london",
    "vancouver",
}
_REGION_COUNTRY_CODE_COLLISIONS = {
    "ca",
    "de",
    "ga",
    "in",
    "la",
    "ma",
    "md",
    "me",
    "mo",
    "ms",
    "mt",
    "ne",
    "or",
    "pa",
    "sc",
    "tx",
    "ut",
    "va",
}
_COUNTRY_KEY_ALIASES = COUNTRY_TOKEN_ALIASES

_REGION_KEY_HINTS = {
    "alabama",
    "alaska",
    "arizona",
    "arkansas",
    "california",
    "colorado",
    "connecticut",
    "delaware",
    "florida",
    "georgia",
    "hawaii",
    "idaho",
    "illinois",
    "indiana",
    "iowa",
    "kansas",
    "kentucky",
    "louisiana",
    "maine",
    "maryland",
    "massachusetts",
    "michigan",
    "minnesota",
    "mississippi",
    "missouri",
    "montana",
    "nebraska",
    "nevada",
    "new hampshire",
    "new jersey",
    "new mexico",
    "new york",
    "north carolina",
    "north dakota",
    "ohio",
    "oklahoma",
    "oregon",
    "pennsylvania",
    "rhode island",
    "south carolina",
    "south dakota",
    "tennessee",
    "texas",
    "utah",
    "vermont",
    "virginia",
    "washington",
    "west virginia",
    "wisconsin",
    "wyoming",
    "alberta",
    "british columbia",
    "manitoba",
    "new brunswick",
    "newfoundland and labrador",
    "nova scotia",
    "ontario",
    "prince edward island",
    "quebec",
    "saskatchewan",
    "northwest territories",
    "nunavut",
    "yukon",
    "cdmx",
    "cmdx",
    "dc",
    "d.c.",
    "district of columbia",
    "bc",
    "mb",
    "nb",
    "nl",
    "ns",
    "on",
    "pe",
    "qc",
    "sk",
    "ab",
    "al",
    "ak",
    "az",
    "ar",
    "ca",
    "co",
    "ct",
    "de",
    "fl",
    "ga",
    "hi",
    "id",
    "il",
    "in",
    "ia",
    "ks",
    "ky",
    "la",
    "me",
    "md",
    "ma",
    "mi",
    "mn",
    "ms",
    "mo",
    "mt",
    "ne",
    "nv",
    "nh",
    "nj",
    "nm",
    "ny",
    "nc",
    "nd",
    "oh",
    "ok",
    "or",
    "pa",
    "ri",
    "sc",
    "sd",
    "tn",
    "tx",
    "ut",
    "vt",
    "va",
    "wa",
    "wv",
    "wi",
    "wy",
}
_REGION_COUNTRY_HINTS = {
    "alabama": "US",
    "alaska": "US",
    "arizona": "US",
    "arkansas": "US",
    "california": "US",
    "colorado": "US",
    "connecticut": "US",
    "delaware": "US",
    "florida": "US",
    "georgia": "US",
    "hawaii": "US",
    "idaho": "US",
    "illinois": "US",
    "indiana": "US",
    "iowa": "US",
    "kansas": "US",
    "kentucky": "US",
    "karnataka": "IN",
    "louisiana": "US",
    "maine": "US",
    "maryland": "US",
    "massachusetts": "US",
    "michigan": "US",
    "minnesota": "US",
    "mississippi": "US",
    "missouri": "US",
    "montana": "US",
    "nebraska": "US",
    "nevada": "US",
    "new hampshire": "US",
    "new jersey": "US",
    "new mexico": "US",
    "new york": "US",
    "north carolina": "US",
    "north dakota": "US",
    "ohio": "US",
    "oklahoma": "US",
    "oregon": "US",
    "pennsylvania": "US",
    "rhode island": "US",
    "south carolina": "US",
    "scotland": "GB",
    "south dakota": "US",
    "tennessee": "US",
    "texas": "US",
    "utah": "US",
    "vermont": "US",
    "virginia": "US",
    "washington": "US",
    "west virginia": "US",
    "wisconsin": "US",
    "wyoming": "US",
    "district of columbia": "US",
    "dc": "US",
    "d.c.": "US",
    "al": "US",
    "ak": "US",
    "az": "US",
    "ar": "US",
    "ca": "US",
    "co": "US",
    "ct": "US",
    "de": "US",
    "fl": "US",
    "ga": "US",
    "hi": "US",
    "id": "US",
    "il": "US",
    "in": "US",
    "ia": "US",
    "ks": "US",
    "ky": "US",
    "la": "US",
    "me": "US",
    "md": "US",
    "ma": "US",
    "mi": "US",
    "mn": "US",
    "ms": "US",
    "mo": "US",
    "mt": "US",
    "ne": "US",
    "nv": "US",
    "nh": "US",
    "nj": "US",
    "nm": "US",
    "ny": "US",
    "nc": "US",
    "nd": "US",
    "oh": "US",
    "ok": "US",
    "or": "US",
    "pa": "US",
    "ri": "US",
    "sc": "US",
    "sd": "US",
    "tn": "US",
    "tx": "US",
    "ut": "US",
    "vt": "US",
    "va": "US",
    "wa": "US",
    "wv": "US",
    "wi": "US",
    "wy": "US",
    "alberta": "CA",
    "british columbia": "CA",
    "manitoba": "CA",
    "new brunswick": "CA",
    "newfoundland and labrador": "CA",
    "nova scotia": "CA",
    "ontario": "CA",
    "prince edward island": "CA",
    "quebec": "CA",
    "saskatchewan": "CA",
    "northwest territories": "CA",
    "nunavut": "CA",
    "yukon": "CA",
    "bc": "CA",
    "mb": "CA",
    "nb": "CA",
    "nl": "CA",
    "ns": "CA",
    "on": "CA",
    "pe": "CA",
    "qc": "CA",
    "sk": "CA",
    "ab": "CA",
    "cdmx": "Mexico",
    "cmdx": "Mexico",
}


def _looks_like_country_token(value: str) -> bool:
    return looks_like_country_token(value)


def _uppercase_country_code(value: str) -> str | None:
    if len(value) != 2 or not value.isascii() or not value.isalpha() or not value.isupper():
        return None
    return normalize_country(value) if is_valid_country_code(value) else ""


def _is_placeholder_location_value(value: Any) -> bool:
    text = clean_text(value)
    if not text:
        return True
    if _uppercase_country_code(text):
        return False
    return norm_text(text) in _PLACEHOLDER_TOKENS


_ISO3_COUNTRY_CODES = dict(
    entry.split(":")
    for entry in (
        "AFG:AF ALB:AL DZA:DZ AND:AD AGO:AO ARG:AR ARM:AM AUS:AU AUT:AT AZE:AZ "
        "BHS:BS BHR:BH BGD:BD BRB:BB BLR:BY BEL:BE BLZ:BZ BEN:BJ BTN:BT BOL:BO "
        "BIH:BA BWA:BW BRA:BR BRN:BN BGR:BG BFA:BF BDI:BI KHM:KH CMR:CM CAN:CA "
        "CPV:CV CAF:CF TCD:TD CHL:CL CHN:CN COL:CO COM:KM COG:CG COD:CD CRI:CR "
        "CIV:CI HRV:HR CUB:CU CYP:CY CZE:CZ DNK:DK DJI:DJ DMA:DM DOM:DO ECU:EC "
        "EGY:EG SLV:SV GNQ:GQ ERI:ER EST:EE SWZ:SZ ETH:ET FJI:FJ FIN:FI FRA:FR "
        "GAB:GA GMB:GM GEO:GE DEU:DE GHA:GH GRC:GR GRD:GD GTM:GT GIN:GN GNB:GW "
        "GUY:GY HTI:HT HND:HN HUN:HU ISL:IS IND:IN IDN:ID IRN:IR IRQ:IQ IRL:IE "
        "ISR:IL ITA:IT JAM:JM JPN:JP JOR:JO KAZ:KZ KEN:KE KIR:KI PRK:KP KOR:KR "
        "KWT:KW KGZ:KG LAO:LA LVA:LV LBN:LB LSO:LS LBR:LR LBY:LY LIE:LI LTU:LT "
        "LUX:LU MDG:MG MWI:MW MYS:MY MDV:MV MLI:ML MLT:MT MHL:MH MRT:MR MUS:MU "
        "MEX:MX FSM:FM MDA:MD MCO:MC MNG:MN MNE:ME MAR:MA MOZ:MZ MMR:MM NAM:NA "
        "NRU:NR NPL:NP NLD:NL NZL:NZ NIC:NI NER:NE NGA:NG MKD:MK NOR:NO OMN:OM "
        "PAK:PK PLW:PW PSE:PS PAN:PA PNG:PG PRY:PY PER:PE PHL:PH POL:PL PRT:PT "
        "QAT:QA ROU:RO RUS:RU RWA:RW KNA:KN LCA:LC VCT:VC WSM:WS SMR:SM STP:ST "
        "SAU:SA SEN:SN SRB:RS SYC:SC SLE:SL SGP:SG SVK:SK SVN:SI SLB:SB SOM:SO "
        "ZAF:ZA SSD:SS ESP:ES LKA:LK SDN:SD SUR:SR SWE:SE CHE:CH SYR:SY TWN:TW "
        "TJK:TJ TZA:TZ THA:TH TLS:TL TGO:TG TON:TO TTO:TT TUN:TN TUR:TR TKM:TM "
        "TUV:TV UGA:UG UKR:UA ARE:AE GBR:GB USA:US URY:UY UZB:UZ VUT:VU VAT:VA "
        "VEN:VE VNM:VN YEM:YE ZMB:ZM ZWE:ZW HKG:HK MAC:MO GGY:GG JEY:JE IMN:IM "
        "GIB:GI GRL:GL BMU:BM PRI:PR CYM:KY TCA:TC ABW:AW CUW:CW SXM:SX NCL:NC "
        "PYF:PF GLP:GP MTQ:MQ REU:RE GUF:GF MAF:MF BES:BQ XKX:XK"
    ).split()
)
_COUNTRY_TEXT_ALIASES = {"skorea": "KR", "nkorea": "KP"}
_JAPANESE_CITY_ALIASES = (
    ("福岡県福岡市", "Fukuoka"),
    ("佐賀県佐賀市", "Saga"),
    ("東京都", "Tokyo"),
    ("東京", "Tokyo"),
    ("大阪府", "Osaka"),
    ("大阪市", "Osaka"),
    ("大阪", "Osaka"),
    ("京都府", "Kyoto"),
    ("京都市", "Kyoto"),
    ("京都", "Kyoto"),
    ("佐賀県", "Saga"),
    ("佐賀市", "Saga"),
    ("佐賀", "Saga"),
    ("福岡市", "Fukuoka"),
    ("福岡", "Fukuoka"),
    ("札幌市", "Sapporo"),
    ("札幌", "Sapporo"),
    ("名古屋市", "Nagoya"),
    ("名古屋", "Nagoya"),
    ("横浜市", "Yokohama"),
    ("横浜", "Yokohama"),
    ("神戸市", "Kobe"),
    ("神戸", "Kobe"),
    ("仙台市", "Sendai"),
    ("仙台", "Sendai"),
    ("広島市", "Hiroshima"),
    ("広島", "Hiroshima"),
    ("那覇市", "Naha"),
    ("那覇", "Naha"),
    ("千葉市", "Chiba"),
    ("千葉", "Chiba"),
    ("さいたま市", "Saitama"),
    ("川崎市", "Kawasaki"),
    ("北九州市", "Kitakyushu"),
)


def _parse_japanese_location(value: Any) -> tuple[str, str, str] | None:
    raw = clean_text(value)
    if not raw or not any("\u3040" <= char <= "\u9fff" or char == "ー" for char in raw):
        return None
    text = re.sub(r"(?i)(?:\s*,\s*|\s+)(?:japan|日本|jp)$", "", raw).strip()
    for token, city in _JAPANESE_CITY_ALIASES:
        if text == token:
            return city, "JP", ""
        if not text.startswith(token):
            continue
        remainder = text[len(token) :].strip()
        if not remainder or len(remainder) > 80:
            continue
        if "。" in remainder or "、" in remainder or "\n" in remainder:
            continue
        if re.search(r"[ぁ-ゟ]", remainder):
            continue
        if re.fullmatch(r"[一-龯々0-9０-９\s　丁目番地号\-]+", remainder):
            return city, "JP", ""
        if re.match(r"^[一-龯々]{1,8}[区市町村]", remainder) and re.search(
            r"\d+(?:[丁目番地号]|[-－]\d+)", remainder
        ):
            return city, "JP", ""
    return None


def _explicit_text_country_code(text: str) -> str | None:
    code = _uppercase_country_code(text)
    if code is not None:
        return code
    upper = text.upper()
    if text.isupper() and upper in _ISO3_COUNTRY_CODES:
        return _ISO3_COUNTRY_CODES[upper]
    alias_key = re.sub(r"[^a-z]", "", text.lower())
    if alias_key in _COUNTRY_TEXT_ALIASES:
        return _COUNTRY_TEXT_ALIASES[alias_key]
    return None


def _normalize_country_fragment(value: Any) -> str:
    text = clean_text(value)
    if not text:
        return ""
    explicit_code = _explicit_text_country_code(text)
    if explicit_code is not None:
        return explicit_code
    if norm_text(text) in _PLACEHOLDER_TOKENS | {
        "remote",
        "worldwide",
        "global",
        "anywhere",
    }:
        return ""
    if _looks_like_country_token(text):
        normalized = normalize_country(text)
        if normalized in {"Unknown", "Remote"}:
            return ""
        if (
            len(normalized) == 2
            and normalized.isascii()
            and normalized.isalpha()
            and normalized.isupper()
            and not is_valid_country_code(normalized)
        ):
            return ""
        return normalized
    if "(" not in text and "[" not in text:
        return ""
    prefix = clean_text(re.split(r"[\(\[]", text, maxsplit=1)[0]).strip(" ,;:/-–—")
    if not prefix or prefix == text:
        return ""
    if _looks_like_country_token(prefix):
        normalized = normalize_country(prefix)
        return "" if normalized in {"Unknown", "Remote"} else normalized
    return ""


def _looks_like_region_token(value: Any) -> bool:
    token = _normalize_location_key(value)
    return token in _REGION_KEY_HINTS or bool(lookup_region_country(value))


def parse_greenhouse_location(location_name: Any) -> tuple[str, str, str]:
    return parse_generic_location_fields(location_name)


def _strip_combining_marks(normalized: str) -> str:
    """Drop the combining marks ``NFKD`` decomposition leaves behind.

    ``str.translate`` deletes the Latin range that carries almost every occurrence, so the
    per-character ``unicodedata.combining`` spelling stays only for marks outside it -- and as the
    legacy arm the A/B measures this pass against.
    """

    if _text_utils.LEGACY_NORMALIZATION:
        return "".join(char for char in normalized if not unicodedata.combining(char))
    if normalized.isascii():
        return normalized
    stripped = normalized.translate(_COMBINING_MARKS_0300_036F)
    if stripped.isascii():
        return stripped
    return "".join(char for char in stripped if not unicodedata.combining(char))


def _normalize_location_key_impl(value: Any) -> str:
    text = clean_text(value)
    if not text:
        return ""
    normalized = unicodedata.normalize("NFKD", text)
    lowered = norm_text(_strip_combining_marks(normalized))
    lowered = _LOCATION_KEY_SEPARATOR_RE.sub(" ", lowered).strip()
    lowered = _LOCATION_KEY_NON_ALNUM_RE.sub("", lowered)
    return lowered


_normalize_location_key_cached = lru_cache(maxsize=_text_utils.TEXT_NORMALIZATION_CACHE_SIZE)(
    _normalize_location_key_impl
)


def _normalize_location_key(value: Any) -> str:
    """NFKD key, memoised: one fragment is keyed many times along a single parse."""

    if isinstance(value, str) and not _text_utils.LEGACY_NORMALIZATION:
        return _normalize_location_key_cached(value)
    return _normalize_location_key_impl(value)


def _normalize_city_key(value: Any) -> str:
    key = _normalize_location_key(value)
    return _CITY_LOCATION_KEY_ALIASES.get(key, key)


def _normalize_country_key(value: Any) -> str:
    key = _normalize_location_key(value)
    if not key:
        return ""
    normalized = normalize_country(value)
    normalized_key = _normalize_location_key(normalized)
    return _COUNTRY_KEY_ALIASES.get(normalized_key, normalized_key)


def _infer_country_from_city(value: Any) -> str:
    looked_up = lookup_city_country(value)
    if looked_up:
        return normalize_country(looked_up)
    key = _normalize_city_key(value)
    if not key:
        return ""
    if key in _AMBIGUOUS_CITY_COUNTRY_HINTS:
        return ""
    inferred = _CITY_COUNTRY_HINTS.get(key, "")
    return normalize_country(inferred) if inferred else ""


def _infer_country_from_region(value: Any) -> str:
    looked_up = lookup_region_country(value)
    if looked_up:
        return normalize_country(looked_up)
    key = _normalize_location_key(value)
    if not key:
        return ""
    inferred = _REGION_COUNTRY_HINTS.get(key, "")
    return normalize_country(inferred) if inferred else ""


def _extract_location_text_and_country(location_value: Any) -> tuple[str, str]:
    if not isinstance(location_value, dict):
        return "", ""
    address = location_value.get("address")
    source = address if isinstance(address, dict) else location_value
    text = clean_text(
        source.get("city")
        or source.get("addressLocality")
        or source.get("locationName")
        or source.get("name")
    )
    country = clean_text(source.get("country") or source.get("addressCountry"))
    return text, country


def _split_pipe_fragments(text: str) -> list[str]:
    return [clean_text(part) for part in re.split(r"\s*\|\s*", text) if clean_text(part)]


def _dict_location_fragments(location_value: dict[str, Any]) -> list[str]:
    text, country = _extract_location_text_and_country(location_value)
    if text and "|" in text:
        return _split_pipe_fragments(text)
    normalized_text = _normalize_location_key(text)
    valid_country = _normalize_country_fragment(country)
    if (
        text
        and country
        and normalized_text not in _REMOTEISH_LOCATION_TOKENS
        and (
            is_city_noise_fragment(text)
            or classify_city_filter_rejection(text)
            or classify_city_garbage(text)
        )
    ):
        return [valid_country] if valid_country else []
    if text and valid_country:
        # Explicit country fields win over two-letter state/country collisions.
        if _normalize_location_key(valid_country) in _REGION_COUNTRY_CODE_COLLISIONS:
            return [f"{valid_country}, {text}"]
        return [f"{text}, {valid_country}"]
    if text:
        return [text]
    if valid_country:
        return [valid_country]
    return []


def _list_item_location_fragments(item: Any) -> list[str]:
    if isinstance(item, dict):
        return _dict_location_fragments(item)
    text = clean_text(item)
    if not text or site_text_location_reason(text):
        return []
    if "|" in text:
        return _split_pipe_fragments(text)
    return [text]


def _iter_location_fragments(location_value: Any) -> list[str]:
    if isinstance(location_value, dict):
        return _dict_location_fragments(location_value)
    if isinstance(location_value, list):
        fragments: list[str] = []
        for item in location_value:
            fragments.extend(_list_item_location_fragments(item))
        return fragments
    text = clean_text(location_value)
    if not text or (
        site_text_location_reason(text)
        and _compact_location_from_token(text) is None
        and _parse_japanese_location(text) is None
    ):
        return []
    return _split_pipe_fragments(text)


def _fragment_words(text: str, normalized: str) -> list[str]:
    words = re.findall(r"[A-Za-zÀ-ÿ0-9']+", text)
    normalized_words = re.findall(r"[a-z0-9']+", normalized) if normalized else []
    if not normalized_words:
        return words
    folded_words = [
        unicodedata.normalize("NFKD", word).encode("ascii", "ignore").decode("ascii").lower()
        for word in words
    ]
    if not words or folded_words != normalized_words:
        return normalized_words
    return words


def _fragment_matches_known_location(text: str, normalized: str) -> bool:
    if _parse_japanese_location(text) is not None:
        return True
    if normalized in _REMOTEISH_LOCATION_TOKENS or bool(lookup_city_country(text)):
        return True
    if _compact_location_from_token(text) is not None:
        return True
    normalized_city = _normalize_city_key(text)
    if normalized_city in _CITY_COUNTRY_HINTS or normalized_city in _AMBIGUOUS_CITY_COUNTRY_HINTS:
        return True
    if "remote" in normalized:
        remote_parse = _remote_location_parse(text, normalized)
        if remote_parse is not None and remote_parse[1]:
            return True
    return bool(_normalize_country_fragment(text))


def _fragment_looks_like_location_value(fragment: Any) -> bool:
    text = clean_text(fragment)
    if not text:
        return False
    if _parse_japanese_location(text) is not None:
        return True
    normalized = _normalize_location_key(text)
    if normalized in {"unknown", "n/a", "na", "none"} and not _uppercase_country_code(text):
        return False
    if _fragment_matches_known_location(text, normalized):
        return True
    if site_text_location_reason(text):
        return False
    words = _fragment_words(text, normalized)
    if not words:
        return False
    if any(separator in text for separator in (",", "/", "-", "|", "–", "—", "(", ")")):
        city, country, work_type = parse_generic_location_fields(text)
        return bool(city or country or work_type)
    return _looks_like_location_name(text, words)


def _fragment_is_rejected(fragment: str, normalized: str) -> bool:
    if _parse_japanese_location(fragment) is not None:
        return False
    if (
        normalized not in _REMOTEISH_LOCATION_TOKENS
        and is_city_noise_fragment(fragment)
        and not _looks_like_country_token(fragment)
    ):
        return True
    if invalid_location_reason(fragment, field_name="city") and fragment.count(",") >= 3:
        return True
    return bool(
        site_text_location_reason(fragment)
        and not _fragment_matches_known_location(fragment, normalized)
    )


def _fragment_to_location(fragment: str) -> tuple[str, str] | None:
    normalized = _normalize_location_key(fragment)
    if _fragment_is_rejected(fragment, normalized):
        return None
    if not _fragment_looks_like_location_value(fragment):
        return None
    city, country, _ = parse_generic_location_fields(fragment)
    if not city and country and "," in fragment:
        candidate_city = clean_text(fragment.rsplit(",", 1)[0])
        if (
            candidate_city
            and not any(separator in candidate_city for separator in (",", ";", "|"))
            and not _looks_like_country_token(candidate_city)
            and get_city_filter_option_values(candidate_city, country)
        ):
            city = candidate_city
    inferred_country = _infer_country_from_city(city or fragment) or _infer_country_from_region(
        fragment
    )
    if city and not country and inferred_country:
        country = inferred_country
    if (
        not city
        and country
        and inferred_country
        and (
            not _looks_like_country_token(fragment)
            or _infer_country_from_city(fragment) == inferred_country
        )
    ):
        return clean_text(fragment), inferred_country
    if not city and not country:
        return None
    return city, country


def _country_key(country: str) -> str:
    return _normalize_country_key(country) if country else ""


def _merge_location_with_existing_blank_country(
    *,
    locations: list[dict[str, str]],
    seen: set[str],
    city_key: str,
    country_key: str,
    country: str,
) -> bool:
    if not country_key or not city_key:
        return False
    blank_key = "|".join([city_key, ""])
    if blank_key not in seen:
        return False
    for item in locations:
        if _normalize_city_key(item.get("city")) == city_key and not clean_text(
            item.get("country")
        ):
            item["country"] = country
            seen.discard(blank_key)
            seen.add("|".join([city_key, country_key]))
            return True
    return False


def _city_options_for_location(city: str, country: str) -> list[str]:
    options = get_city_filter_option_values(city, country) if city else []
    if not options and city and _compact_slug_exceeds_cap(city):
        return [city]
    return options


def _append_location_entry(
    *,
    locations: list[dict[str, str]],
    seen: set[str],
    city: str,
    country: str,
) -> bool:
    if _normalize_location_key(city) in _REMOTEISH_LOCATION_TOKENS:
        city = ""
    city_options = _city_options_for_location(city, country)
    if city and not city_options:
        return False
    if len(city_options) > 1:
        appended = False
        for city_option in city_options:
            appended = (
                _append_location_entry(
                    locations=locations,
                    seen=seen,
                    city=city_option,
                    country=country,
                )
                or appended
            )
        return appended
    if city_options:
        city = city_options[0]
    country_key = _country_key(country)
    city_key = _normalize_city_key(city)
    key = "|".join([city_key, country_key])
    if key in seen:
        return False
    if city_key and not country_key:
        if any(
            _normalize_city_key(item.get("city")) == city_key and clean_text(item.get("country"))
            for item in locations
        ):
            return False
    if _merge_location_with_existing_blank_country(
        locations=locations,
        seen=seen,
        city_key=city_key,
        country_key=country_key,
        country=country,
    ):
        return False
    seen.add(key)
    locations.append({"city": city, "country": country})
    return True


def _primary_location_payload(
    *,
    locations: list[dict[str, str]],
    fallback_country: str,
) -> tuple[str, str, str]:
    primary = next((item for item in locations if item.get("city") or item.get("country")), {})
    primary_city = primary.get("city", "")
    primary_country = primary.get("country", "")
    if not primary_city and not primary_country and fallback_country:
        primary_country = fallback_country
    location_summary = " | ".join(
        ", ".join(part for part in [item.get("city", ""), item.get("country", "")] if part)
        for item in locations
        if item.get("city", "") or item.get("country", "")
    )
    return primary_city, primary_country, location_summary


def normalize_location_details(location_value: Any) -> dict[str, Any]:
    if (
        isinstance(location_value, str)
        and site_text_location_reason(location_value)
        and _compact_location_from_token(location_value) is None
        and _parse_japanese_location(location_value) is None
    ):
        return {"city": "", "country": "", "locations": [], "locationSummary": ""}
    return _normalize_location_details_impl(location_value)


def _location_work_types(value: Any) -> set[str]:
    work_types: set[str] = set()
    texts: list[str] = []
    if isinstance(value, str):
        texts = [value]
    elif isinstance(value, dict):
        text, country = _extract_location_text_and_country(value)
        texts = [f"{text}, {country}" if text and country else (text or country)]
    elif isinstance(value, (list, tuple)):
        for item in value:
            work_types.update(_location_work_types(item))
        return work_types
    for text in texts:
        if not clean_text(text):
            continue
        work_type = _detect_work_type(text)
        if work_type:
            work_types.add(work_type)
    return work_types


def _consume_country_only_fragment(
    *,
    locations: list[dict[str, str]],
    seen: set[str],
    pending_country: str,
    pending_compound_city: str,
    fallback_country: str,
    country: str,
) -> tuple[str, str, str]:
    appended = False
    if pending_compound_city and not locations:
        appended = _append_location_entry(
            locations=locations,
            seen=seen,
            city=pending_compound_city,
            country=country,
        )
        pending_compound_city = ""
    if not locations:
        return country, pending_compound_city, country
    if appended:
        fallback_country = country
    return pending_country, pending_compound_city, fallback_country


def _normalize_location_details_impl(location_value: Any) -> dict[str, Any]:
    locations: list[dict[str, str]] = []
    seen: set[str] = set()
    pending_country = ""
    pending_compound_city = ""
    fallback_country = ""
    for fragment in _iter_location_fragments(location_value):
        parsed = _fragment_to_location(fragment)
        if parsed is None:
            continue
        city, country = parsed
        if not city and country:
            pending_country, pending_compound_city, fallback_country = (
                _consume_country_only_fragment(
                    locations=locations,
                    seen=seen,
                    pending_country=pending_country,
                    pending_compound_city=pending_compound_city,
                    fallback_country=fallback_country,
                    country=country,
                )
            )
            continue
        if not country and pending_country and not locations:
            country = pending_country
        appended = _append_location_entry(
            locations=locations,
            seen=seen,
            city=city,
            country=country,
        )
        if (
            not appended
            and city
            and not country
            and classify_city_filter_rejection(city) == "compound_non_city"
        ):
            pending_compound_city = city
        if appended and country:
            pending_country = ""

    primary_city, primary_country, location_summary = _primary_location_payload(
        locations=locations,
        fallback_country=fallback_country,
    )
    work_types = _location_work_types(location_value)
    if not locations and "Remote" in work_types:
        location_summary = f"Remote, {primary_country}" if primary_country else "Remote"
    return {
        "city": primary_city,
        "country": primary_country,
        "locations": locations,
        "locationSummary": location_summary,
    }


def _detect_work_type(text: str) -> str:
    lowered = norm_text(text)
    normalized = _LOCATION_KEY_SEPARATOR_RE.sub(" ", lowered).strip()
    if normalized in _PLACEHOLDER_TOKENS or normalized in {"full", "part"}:
        return ""
    if (
        "remote" in lowered
        or normalized in _REMOTEISH_LOCATION_TOKENS
        or normalized in {"work from home", "wfh"}
    ):
        return "Remote"
    if "hybrid" in lowered:
        return "Hybrid"
    if normalized in {"on-site", "on site", "onsite"}:
        return clean_text(text)
    if normalized in _LOCATION_WORK_TYPE_TOKENS:
        return clean_text(text)
    return ""


def _strip_work_qualifiers(text: str) -> str:
    cleaned = _WORK_QUALIFIER_PAREN_RE.sub(" ", text)
    cleaned = _WORK_QUALIFIER_STRIP_RE.sub(" ", cleaned)
    cleaned = re.sub(r"\s+", " ", cleaned).strip(" ,;:/|-–—()[]")
    return re.sub(r"(?i)^(?:in|from|based in)\s+", "", cleaned).strip()


def _remote_location_parse(text: str, normalized: str) -> tuple[str, str, str] | None:
    work_type = _detect_work_type(text)
    if not work_type:
        if normalized in _LOCATION_WORK_TYPE_TOKENS:
            return "", "", clean_text(text)
        if normalized in {"full", "part"}:
            return "", "", ""
        return None
    remainder = _strip_work_qualifiers(text)
    if not remainder:
        return "", "", work_type
    remainder_country = _normalize_country_fragment(remainder)
    if remainder_country:
        return "", remainder_country, work_type
    remainder_region = lookup_region_country(remainder)
    if remainder_region:
        return "", normalize_country(remainder_region), work_type
    city, country, _ = _parse_plain_location_text(remainder)
    if city or country:
        return city, country, work_type
    return "", "", work_type


def _country_from_invalid_parts(parts: list[str]) -> str:
    for part in reversed(parts):
        normalized_country = _normalize_country_fragment(part)
        cleaned_part = clean_text(part)
        if not normalized_country:
            continue
        if len(cleaned_part) == 2 and not cleaned_part.isupper():
            continue
        return normalized_country
    return ""


def _invalid_text_result(text: str, parts: list[str]) -> tuple[str, str, str] | None:
    if not invalid_location_reason(text, field_name="city") or _normalize_country_fragment(text):
        return None
    candidate_parts = [
        part
        for part in parts
        if len(clean_text(part)) > 2
        and _is_plausibly_location_candidate(part)
        and not invalid_location_reason(part, field_name="city")
    ]
    if candidate_parts:
        return None
    country_part = _country_from_invalid_parts(parts)
    if country_part:
        return "", country_part, ""
    return "", "", ""


def _pick_city_candidate(values: list[str]) -> str:
    for part in reversed(values):
        if _is_plausibly_location_candidate(part) and (
            not _looks_like_country_token(part) or lookup_city_country(part)
        ):
            return part
    return ""


def _explicit_country_code(value: Any) -> str:
    text = clean_text(value)
    if not text:
        return ""
    country = _normalize_country_fragment(text)
    if country:
        return country
    sanitized, _ = sanitize_country_text(text)
    if sanitized and is_valid_country_code(sanitized):
        return normalize_country(sanitized)
    return ""


def _parenthetical_location(text: str) -> tuple[str, str, str] | None:
    match = re.match(r"^(.*?)\s*[\(\[]\s*([^\(\)\[\]]+?)\s*[\)\]]\s*$", text)
    if not match:
        return None
    prefix = clean_text(match.group(1)).strip(" ,;:/-–—")
    inner = clean_text(match.group(2)).strip(" ,;:/-–—")
    if not prefix or not inner or _detect_work_type(prefix):
        return None
    prefix_country = _explicit_country_code(prefix)
    if not prefix_country:
        for part in _LOCATION_PART_SPLIT_RE.split(prefix):
            part = clean_text(part)
            if not part:
                continue
            prefix_country = _explicit_country_code(part) or _infer_country_from_region(part)
            if prefix_country:
                prefix_country = normalize_country(prefix_country)
                break
    inner_country = _explicit_country_code(inner)
    if prefix_country:
        if not inner_country and (
            _is_plausibly_location_candidate(inner)
            or (
                get_city_filter_option_values(inner, prefix_country)
                and not invalid_location_reason(inner, field_name="city")
            )
        ):
            return inner, prefix_country, ""
        return None
    if (
        inner_country
        and not _explicit_country_code(prefix)
        and _is_plausibly_location_candidate(prefix)
    ):
        return prefix, inner_country, ""
    return None


def _compact_country_spans(parts: list[str], excluded: set[int]) -> list[tuple[str, int, int, str]]:
    spans: list[tuple[str, int, int, str]] = []
    for start in range(len(parts)):
        if start in excluded:
            continue
        for end in range(start + 1, len(parts) + 1):
            if any(index in excluded for index in range(start, end)):
                break
            joined = " ".join(parts[start:end])
            country = _explicit_country_code(joined)
            if country:
                spans.append((normalize_country(country), start, end, joined))
    return spans


def _compact_region_spans(parts: list[str], excluded: set[int]) -> list[tuple[str, int, int, str]]:
    spans: list[tuple[str, int, int, str]] = []
    for start in range(len(parts)):
        if start in excluded:
            continue
        for end in range(start + 1, len(parts) + 1):
            if any(index in excluded for index in range(start, end)):
                break
            joined = " ".join(parts[start:end])
            region_country = _infer_country_from_region(joined)
            if region_country and (
                _looks_like_region_token(joined) or lookup_region_country(joined)
            ):
                spans.append((normalize_country(region_country), start, end, joined))
    return spans


def _compact_best_span(
    spans: list[tuple[str, int, int, str]], total_parts: int
) -> tuple[str, int, int, str]:
    return max(
        spans,
        key=lambda span: (
            span[2] - span[1],
            1 if span[2] == total_parts else 0,
            1 if span[1] == 0 else 0,
            span[2],
        ),
    )


def _compact_known_city_country(
    parts: list[str],
    start: int,
    end: int,
    city_country: str,
    prefix_country: str,
) -> str:
    excluded = set(range(start, end))
    explicit = _compact_country_spans(parts, excluded)
    regions = _compact_region_spans(parts, excluded)
    if prefix_country:
        return normalize_country(prefix_country)
    city_code = normalize_country(city_country) if city_country else ""
    explicit_countries = {span[0] for span in explicit}
    region_countries = {span[0] for span in regions}
    if city_code:
        if city_code in explicit_countries:
            return city_code
        if city_code in region_countries and city_code not in explicit_countries:
            return city_code
    if explicit:
        best = _compact_best_span(explicit, len(parts))[0]
        if best in region_countries or (city_code and city_code in region_countries):
            return best if best in region_countries else city_code
        return best
    if regions:
        if city_code in region_countries:
            return city_code
        return _compact_best_span(regions, len(parts))[0]
    return city_code


_COMPACT_SLUG_UNSAFE_RE = re.compile(r"\s[-_]|[-_]\s|[/\\?:&=.#]")
_COMPACT_SLUG_MAX_CHARS = 80
_COMPACT_SLUG_MAX_SEPARATORS = 8

# Caps stop the quadratic compact-slug split/lookup path. Two HEAD pipeline runs
# stalled there and had to be stopped (114/1,693 sources after 10 min, then
# 51/1,693 after 5 min). At the cap the decoder returns None: the raw value is
# kept unchanged and the parser/normalizer does not drop or blank the row. The
# separate >120-character city limit in finalization still applies later.


def _compact_slug_exceeds_cap(text: str) -> bool:
    if _COMPACT_SLUG_UNSAFE_RE.search(text) or not _LOCATION_COMPACT_SEPARATOR_RE.search(text):
        return False
    separators = text.count("-") + text.count("_")
    return len(text) > _COMPACT_SLUG_MAX_CHARS or separators > _COMPACT_SLUG_MAX_SEPARATORS


def _looks_like_compact_slug(text: str) -> bool:
    return not _COMPACT_SLUG_UNSAFE_RE.search(text) and not _compact_slug_exceeds_cap(text)


def _compact_slug_parts(token: str) -> tuple[list[str], str] | None:
    text = clean_text(token)
    if (
        not text
        or not _looks_like_compact_slug(text)
        or not _LOCATION_COMPACT_SEPARATOR_RE.search(text)
    ):
        return None
    prefix_country = ""
    triple_parts = re.split(r"-{3,}", text, maxsplit=1)
    if len(triple_parts) == 2 and all(clean_text(part) for part in triple_parts):
        prefix_country = _explicit_country_code(triple_parts[0])
        text = clean_text(triple_parts[1])
    parts = [
        clean_text(part) for part in _LOCATION_COMPACT_SEPARATOR_RE.split(text) if clean_text(part)
    ]
    if len(parts) < 2:
        return None
    return parts, prefix_country


def _compact_known_cities(parts: list[str]) -> list[tuple[int, int, int, str, str]]:
    known_cities: list[tuple[int, int, int, str, str]] = []
    for length in range(len(parts), 0, -1):
        for start in range(0, len(parts) - length + 1):
            joined = " ".join(parts[start : start + length])
            city_country = lookup_city_country(joined) or _infer_country_from_city(joined)
            if city_country:
                known_cities.append(
                    (length, start, start + length, joined, normalize_country(city_country))
                )
    known_cities.sort(key=lambda item: (-item[0], item[1]))
    return known_cities


def _compact_structural_location(parts: list[str], prefix_country: str) -> tuple[str, str] | None:
    explicit = _compact_country_spans(parts, set())
    regions = _compact_region_spans(parts, set())
    region_indexes = {index for _country, start, end, _ in regions for index in range(start, end)}
    explicit = [
        span
        for span in explicit
        if not (
            span[2] - span[1] == 1
            and span[1] in region_indexes
            and parts[span[1]].lower() in _REGION_COUNTRY_CODE_COLLISIONS
        )
    ]
    country = normalize_country(prefix_country) if prefix_country else ""
    consumed: set[int] = set()
    if not country and explicit:
        chosen = _compact_best_span(explicit, len(parts))
        country = chosen[0]
        consumed.update(range(chosen[1], chosen[2]))
    if not country and regions:
        chosen = _compact_best_span(regions, len(parts))
        country = chosen[0]
        consumed.update(range(chosen[1], chosen[2]))
    if not country:
        return None
    for span_country, start, end, _ in explicit + regions:
        if span_country == country:
            consumed.update(range(start, end))
    city = clean_text(" ".join(part for index, part in enumerate(parts) if index not in consumed))
    if not city:
        return "", normalize_country(country)
    if (
        _explicit_country_code(city)
        or not _is_plausibly_location_candidate(city)
        or not get_city_filter_option_values(city, country)
    ):
        return None
    return city, normalize_country(country)


def _compact_location_from_token(token: str) -> tuple[str, str] | None:
    """Decode compact Workday-like location slugs using the lookup contracts."""

    token = re.sub(r"(?i)^s\.korea(?=[-_])", "KOR", clean_text(token))
    parsed = _compact_slug_parts(token)
    if parsed is None:
        return None
    parts, prefix_country = parsed
    for _, start, end, city, city_country in _compact_known_cities(parts):
        excluded = set(range(start, end))
        anchored = bool(
            prefix_country
            or _compact_country_spans(parts, excluded)
            or _compact_region_spans(parts, excluded)
            or _explicit_country_code(city)
        )
        country = _compact_known_city_country(parts, start, end, city_country, prefix_country)
        if (
            anchored
            and country
            and _is_plausibly_location_candidate(city)
            and get_city_filter_option_values(city, country)
        ):
            return city, normalize_country(country)
    return _compact_structural_location(parts, prefix_country)


def _single_part_location(token: str) -> tuple[str, str, str]:
    if _is_placeholder_location_value(token):
        return "", "", ""
    if invalid_location_reason(token, field_name="city") and not _normalize_country_fragment(token):
        return "", "", ""
    country = _normalize_country_fragment(token)
    if country:
        return "", country, ""
    compact = _compact_location_from_token(token)
    if compact is not None:
        return compact[0], compact[1], ""
    words = token.split()
    if len(words) > 1:
        for split_at in range(len(words) - 1, 0, -1):
            suffix_country = _normalize_country_fragment(" ".join(words[split_at:]))
            prefix = " ".join(words[:split_at]).strip(" ,;:/|-–—")
            if suffix_country and prefix and _is_plausibly_location_candidate(prefix):
                inferred = _infer_country_from_city(prefix)
                return prefix, inferred or suffix_country, ""
    city_country = _infer_country_from_city(token) or lookup_region_country(token)
    if city_country:
        return token, normalize_country(city_country), ""
    if _is_plausibly_location_candidate(token):
        return token, "", ""
    return "", "", ""


def _first_country_location(parts: list[str]) -> tuple[str, str, str] | None:
    first = parts[0]
    first_country = _normalize_country_fragment(first)
    if not first_country or lookup_city_country(first):
        return None
    return _pick_city_candidate(parts[1:]), first_country, ""


def _two_letter_region_location(
    city: str, city_country: str, last: str, last_region_country: str
) -> tuple[str, str, str]:
    last_code = last.upper()
    if is_valid_country_code(last_code):
        if city_country == last_code:
            return city, city_country, ""
        if city_country == last_region_country:
            return city, last_region_country, ""
        if not city_country:
            city_region_country = _infer_country_from_region(city)
            if city_region_country == normalize_country(last_code):
                return city, city_region_country, ""
            if last_code.lower() in _REGION_COUNTRY_CODE_COLLISIONS:
                return city, last_region_country, ""
            return city, normalize_country(last_code), ""
    return city, last_region_country, ""


def _region_country_location(parts: list[str]) -> tuple[str, str, str] | None:
    last = parts[-1]
    last_region_country = _infer_country_from_region(last)
    if not last_region_country:
        return None
    city = _pick_city_candidate(parts[:-1])
    city_key = _normalize_city_key(city)
    last_key = _normalize_location_key(last)
    if not city:
        return None
    city_country = _infer_country_from_city(city)
    if len(last) == 2 and last.isascii() and last.isalpha():
        return _two_letter_region_location(city, city_country, last, last_region_country)
    if last_key in _REGION_COUNTRY_CODE_COLLISIONS and city_country:
        if city_country == last_region_country:
            return city, city_country, ""
    if (
        (
            city_key in _AMBIGUOUS_CITY_COUNTRY_HINTS
            and last_key not in _REGION_COUNTRY_CODE_COLLISIONS
        )
        or city_country == last_region_country
        or not _looks_like_country_token(last)
    ):
        return city, last_region_country, ""
    return None


def _last_country_location(parts: list[str]) -> tuple[str, str, str] | None:
    last_country = _normalize_country_fragment(parts[-1])
    if not last_country:
        return None
    if len(parts) >= 3:
        first = parts[0]
        middle_parts = parts[1:-1]
        if (
            _is_plausibly_location_candidate(first)
            and not _looks_like_region_token(first)
            and any(_looks_like_region_token(part) for part in middle_parts)
        ):
            return first, last_country, ""
    return _pick_city_candidate(parts[:-1]), last_country, ""


def _multi_part_location(parts: list[str]) -> tuple[str, str, str]:
    for parser in (_first_country_location, _region_country_location, _last_country_location):
        parsed = parser(parts)
        if parsed is not None:
            return parsed
    city = _pick_city_candidate(parts)
    country = _normalize_country_fragment(parts[-1])
    return city, country or _infer_country_from_city(city), ""


def _parse_plain_location_text(text: str) -> tuple[str, str, str]:
    parenthetical = _parenthetical_location(text)
    if parenthetical is not None:
        return parenthetical
    compact = _compact_location_from_token(text)
    if compact is not None:
        return compact[0], compact[1], ""
    if _compact_slug_exceeds_cap(text):
        return text, "", ""
    parts = [clean_text(part) for part in _LOCATION_PART_SPLIT_RE.split(text) if clean_text(part)]
    if not parts:
        return "", "", ""
    invalid_result = _invalid_text_result(text, parts)
    if invalid_result is not None:
        return invalid_result
    if len(parts) == 1:
        return _single_part_location(parts[0])
    return _multi_part_location(parts)


def _parse_generic_location_fields_impl(location_value: Any) -> tuple[str, str, str]:
    text = clean_text(location_value)
    japanese_location = _parse_japanese_location(text)
    if japanese_location is not None:
        return japanese_location
    if _is_placeholder_location_value(text):
        return "", "", ""
    normalized = _LOCATION_KEY_SEPARATOR_RE.sub(" ", norm_text(text)).strip()
    if site_text_location_reason(text) and not _fragment_matches_known_location(text, normalized):
        return "", "", ""
    remote_parse = _remote_location_parse(text, normalized)
    if remote_parse is not None:
        return remote_parse
    return _parse_plain_location_text(text)


_parse_generic_location_fields_cached = lru_cache(
    maxsize=_text_utils.TEXT_NORMALIZATION_CACHE_SIZE
)(_parse_generic_location_fields_impl)


def parse_generic_location_fields(location_value: Any) -> tuple[str, str, str]:
    """Pure; memoised because callers re-parse the same fragment to cross-check it."""

    if isinstance(location_value, str) and not _text_utils.LEGACY_NORMALIZATION:
        return _parse_generic_location_fields_cached(location_value)
    return _parse_generic_location_fields_impl(location_value)
