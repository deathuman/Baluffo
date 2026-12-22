import {
  COUNTRY_ACCEPTANCE,
  normalizeCountryAcceptanceToken as normalizeCountryToken,
  resolveCountryAcceptanceValue
} from "../../shared/data/country-acceptance.js";
import {
  CITY_NOISE_CONTRACT,
  normalizeCityNoiseText
} from "../../shared/data/city-noise.js";

export function detectWorkType(text) {
  if (!text) return "Onsite";
  const lower = String(text).toLowerCase();
  if (lower.includes("remote")) return "Remote";
  if (lower.includes("hybrid") || lower.includes("mixed")) return "Hybrid";
  return "Onsite";
}

export function detectContractType(text, title = "") {
  const lower = `${text} ${title}`.toLowerCase();
  if (lower.includes("internship") || lower.includes("intern ")) return "Internship";
  if (lower.includes("full-time") || lower.includes("full time") || lower.includes("permanent")) return "Full-time";
  if (
    lower.includes("temporary") ||
    lower.includes("temp ") ||
    lower.includes("contract") ||
    lower.includes("fixed-term") ||
    lower.includes("fixed term") ||
    lower.includes("freelance") ||
    lower.includes("part-time") ||
    lower.includes("part time")
  ) {
    return "Temporary";
  }
  return "Unknown";
}

export { normalizeCountryToken };

export function canonicalizeCountryName(value, options = {}) {
  const raw = String(value || "").trim();
  if (!raw) return "";
  const countryNamesByCode = options.countryNamesByCode || {};
  const aliasToCanonical = options.countryAliasToCanonical || {};
  const countryDisplayNames = options.countryDisplayNames || null;
  const uppercaseRaw = raw.toUpperCase();
  if (countryNamesByCode[uppercaseRaw]) return countryNamesByCode[uppercaseRaw];
  if (/^[A-Z]{2}$/.test(uppercaseRaw) && countryDisplayNames) {
    try {
      const fromIntl = countryDisplayNames.of(uppercaseRaw);
      if (fromIntl && fromIntl !== uppercaseRaw) return fromIntl;
    } catch {
      // Ignore invalid region codes.
    }
  }
  const normalized = normalizeCountryToken(raw);
  if (aliasToCanonical[normalized]) return aliasToCanonical[normalized];
  return raw;
}

export function fullCountryName(code, options = {}) {
  const fromShared = typeof options.fullCountryNameFromData === "function"
    ? options.fullCountryNameFromData(code)
    : "";
  return fromShared || canonicalizeCountryName(code, options);
}

export function normalizeTitleSlashSpacing(value) {
  return String(value || "").replace(
    /([^\s/])(?:\/\s+|\s+\/)(?=[^\s/])/g,
    "$1 / "
  );
}

export function sanitizePublicText(value) {
  const decoded = String(value || "")
    .replace(/&nbsp;/gi, " ")
    .replace(/&lt;/gi, "<")
    .replace(/&gt;/gi, ">")
    .replace(/&quot;/gi, "\"")
    .replace(/&#39;/gi, "'")
    .replace(/&amp;/gi, "&");
  const stripped = decoded.replace(/<[^>]+>/gi, " ");
  const normalized = stripped.replace(/\s+/g, " ").trim();
  if (!normalized) return "";
  if (normalized.includes("<") || normalized.includes(">")) return "";
  const lowered = normalized.toLowerCase();
  if (["div", "/div", "span", "/span", "cb", "location", "title"].includes(lowered)) return "";
  return normalized;
}

const COUNTRY_NAMES_BY_CODE = COUNTRY_ACCEPTANCE.countryNameByCode || {};

function canonicalCountryCode(value) {
  const text = String(value || "").trim();
  const upper = text.toUpperCase();
  if (COUNTRY_NAMES_BY_CODE[upper]) return upper === "UK" ? "GB" : upper;
  const token = normalizeCountryToken(text);
  const code = Object.keys(COUNTRY_NAMES_BY_CODE).find(
    key => /^[A-Z]{2}$/.test(key) && normalizeCountryToken(COUNTRY_NAMES_BY_CODE[key]) === token
  );
  return code ? (code === "UK" ? "GB" : code) : text;
}

function sanitizeCountryField(value, options = {}) {
  const text = sanitizePublicText(value);
  if (!text) return "";
  if (options?.preserveLabel) {
    if (text === "Remote") return "Remote";
    if (text.length === 2 && /^[A-Z]+$/.test(text)) return text;
    const resolved = resolveCountryAcceptanceValue(text);
    if (!resolved) return "";
    const normalized = normalizeCountryToken(text);
    if (COUNTRY_ACCEPTANCE.aliasToCanonical.has(normalized)) {
      for (const [code, name] of Object.entries(COUNTRY_NAMES_BY_CODE)) {
        if (name === resolved) return code;
      }
    }
    return resolved;
  }
  if (text === "Remote") return "Remote";
  if (/^[A-Z]{2}$/.test(text)) return text === "UK" ? "GB" : text;
  if (["unknown", "n/a", "na", "none", "null"].includes(text.toLowerCase())) return "";
  const resolved = resolveCountryAcceptanceValue(text);
  return resolved ? canonicalCountryCode(resolved) : "";
}

function matchesCitySentencePrefix(text, prefix) {
  if (!text || !prefix || !text.startsWith(prefix)) return false;
  if (text.length === prefix.length) return true;
  return !/[a-z0-9]/i.test(text.charAt(prefix.length));
}

function isCityNoiseFragment(value) {
  const text = normalizeCityNoiseText(value);
  if (!text) return false;
  const contract = CITY_NOISE_CONTRACT || {};
  if (contract.knownJunkTokens?.includes(text)) return true;
  if (contract.proseFragments?.some(fragment => text.includes(fragment))) return true;
  if (contract.placeholderFragments?.some(fragment => text.includes(fragment))) return true;
  return Boolean(contract.sentencePrefixes?.some(prefix => matchesCitySentencePrefix(text, prefix)));
}

export function isValidCountry(country) {
  return Boolean(sanitizeCountryField(country));
}

export function normalizeTimestamp(value) {
  if (!value) return "";
  let dt;
  if (typeof value === "number" && Number.isFinite(value)) {
    const ms = value > 10_000_000_000 ? value : value * 1000;
    dt = new Date(ms);
  } else {
    const trimmed = String(value).trim();
    if (!trimmed) return "";
    const numeric = Number(trimmed);
    if (Number.isFinite(numeric) && /^\d{10,13}$/.test(trimmed)) {
      const ms = numeric > 10_000_000_000 ? numeric : numeric * 1000;
      dt = new Date(ms);
    } else {
      dt = new Date(trimmed);
    }
  }
  if (!dt || Number.isNaN(dt.getTime())) return "";
  return dt.toISOString();
}

const LOCATION_NOISE_PATTERNS = [
  /\b(requirements?|responsibilit(?:y|ies)|qualifications?|experience|register|registration|apply|position|positions)\b/i,
  /\b(business level|job description|preferred|benefits?|contact us)\b/i,
  /\b(open jobs?|followers?|following|connections?|employees?)\b/i,
  /\b(report this post|view all jobs|job postings?|all jobs)\b/i,
  /\b(job|jobs|career|careers|hiring|quiz|game|artist|animator|designer|developer|engineer|programmer|producer|director|writer|specialist|manager|intern|freelanc(?:e|ing)|technical)\b/i,
  /(?:https?:\/\/|www\.)/i
];
const LOCATION_CSS_NOISE_RE = /(?:--|var\(|calc\(|box-shadow|grid-gutter)/i;
const LOCATION_ADDRESS_NOISE_RE = /\b\d[^\n]*\b(?:street|st\.?|avenue|ave\.?|road|rd\.?|boulevard|blvd\.?|drive|dr\.?|lane|ln\.?|way|parkway|pkwy\.?|suite|ste\.?|apt\.?|unit|floor|fl\.?|building|bldg\.?)/i;
const LOCATION_POSTAL_CODE_RE = /\b\d{2,6}(?:-\d{2,4})?\b/;
const LOCATION_SCRIPT_NOISE_RE = /(?:document\.|addEventListener|DOMContentLoaded|querySelector|innerHTML|setTimeout|console\.|function\s*\(|\{\{|\}\})/i;
const LOCATION_ROLE_BLOB_RE = /\b(administratif|administration|assistant|assistante|gestion|human resources|hr|office|operations?|coordination|support)\b/i;
const CITY_FILTER_EXACT_NOISE_TOKENS = new Set([
  "unknown",
  "n/a",
  "na",
  "none",
  "blank",
  "remote",
  "fully remote",
  "hybrid",
  "onsite",
  "on-site",
  "on site",
  "office",
  "worldwide",
  "global",
  "emea",
  "apac",
  "latam",
  "cis",
  "full-time",
  "full time",
  "part-time",
  "part time",
  "temporary",
  "contract",
  "internship"
]);
const CITY_FILTER_DATE_NOISE_RE = /^(?:jan|feb|mar|apr|may|jun|jul|aug|sep|sept|oct|nov|dec)[a-z.]*\s+\d{1,2}$/i;
const CITY_FILTER_COUNTRY_CODE_BUNDLE_RE = /^[a-z]{2}\s*-\s*[^;]+(?:\s*;\s*[a-z]{2}\s*-\s*[^;]+)+$/i;
const CITY_FILTER_TIME_RE = /^\d{1,2}:\d{2}(?::\d{2})?$/;
const CITY_FILTER_CSS_UNIT_RE = /(?:\b\d+(?:\.\d+)?fr\b|[);]\s*$|var\(|calc\(|grid-template|grid-column)/i;
const CITY_FILTER_OR_BUNDLE_RE = /\b(?:or|and)\b/i;
const CITY_FILTER_COMPOUND_SPLIT_RE = /\s+\b(?:or|and)\b\s+/i;
const CITY_FILTER_TWO_LETTER_ALLOWLIST = new Set(["la", "dc", "sf"]);

function isCityFilterOnlyNoise(value) {
  const text = normalizeCityNoiseText(value);
  if (!text) return false;
  if (CITY_FILTER_EXACT_NOISE_TOKENS.has(text)) return true;
  if (text.startsWith("(none)")) return true;
  if (CITY_FILTER_DATE_NOISE_RE.test(text)) return true;
  return CITY_FILTER_COUNTRY_CODE_BUNDLE_RE.test(text);
}

function invalidLocationReason(value, field = "city") {
  const text = sanitizePublicText(value);
  if (!text) return "";
  const lowered = text.toLowerCase();
  if (field === "city" && CITY_NOISE_CONTRACT?.cityFilterAllowedTokens?.includes(normalizeCityNoiseText(text))) return "";
  if (field === "city" && isCityFilterOnlyNoise(text)) {
    return `invalid_${field}_semantic_noise`;
  }
  if (["unknown", "n/a", "na", "none", "remote", "hybrid", "onsite", "on-site", "worldwide"].includes(lowered)) {
    return "";
  }
  if (field === "city" && resolveCountryAcceptanceValue(text)) {
    return `invalid_${field}_semantic_noise`;
  }
  if (/^\d+$/u.test(text)) return `invalid_${field}_semantic_noise`;
  if (!/[\p{L}\p{N}]/u.test(text)) return `invalid_${field}_semantic_noise`;
  if (text.length > 120) return `invalid_${field}_semantic_overlong`;
  if (text.length > 72 && ((text.match(/,/g) || []).length >= 3 || (text.match(/;/g) || []).length >= 2)) {
    return `invalid_${field}_semantic_multi_location_blob`;
  }
  if (text.length > 48 && (((text.match(/\u30fb/g) || []).length >= 2) || text.includes("\u203b"))) {
    return `invalid_${field}_semantic_bullet_noise`;
  }
  if (text.length > 48 && ((text.match(/[.!?\u3002\uff01\uff1f]/g) || []).length >= 2)) {
    return `invalid_${field}_semantic_sentence_noise`;
  }
  if (LOCATION_CSS_NOISE_RE.test(text)) return `invalid_${field}_semantic_noise`;
  if (LOCATION_NOISE_PATTERNS.some(pattern => pattern.test(text))) return `invalid_${field}_semantic_noise`;
  if (LOCATION_ADDRESS_NOISE_RE.test(text)) return `invalid_${field}_semantic_noise`;
  if (text.includes(",") && LOCATION_POSTAL_CODE_RE.test(text)) return `invalid_${field}_semantic_noise`;
  if (text.includes("/")) return `invalid_${field}_semantic_noise`;
  if (text.endsWith(",")) return `invalid_${field}_semantic_noise`;
  if (LOCATION_SCRIPT_NOISE_RE.test(text)) return `invalid_${field}_semantic_noise`;
  if ((text.match(/,/g) || []).length >= 3 && LOCATION_ROLE_BLOB_RE.test(text)) return `invalid_${field}_semantic_noise`;
  if (text.startsWith("#")) return `invalid_${field}_semantic_noise`;
  if (text.includes('"') && text.includes(":")) return `invalid_${field}_semantic_noise`;
  if (text.includes("{") || text.includes("}")) return `invalid_${field}_semantic_noise`;
  if (field === "city" && isCityNoiseFragment(text)) return `invalid_${field}_semantic_noise`;
  return "";
}

export function isSemanticallyValidLocationValue(value, field = "city") {
  return !invalidLocationReason(value, field);
}

export function sanitizeLocationField(value, field = "city", options = {}) {
  const text = sanitizePublicText(value);
  if (!text) return "";
  if (field === "country") return sanitizeCountryField(text, options);
  return isSemanticallyValidLocationValue(text, field) ? text : "";
}

function matchesCityFilterContractList(text, key, matcher) {
  const contract = CITY_NOISE_CONTRACT || {};
  const values = Array.isArray(contract[key]) ? contract[key] : [];
  return values.some(value => matcher(value));
}

function classifyCityFilterRejection(value) {
  const text = sanitizePublicText(value);
  if (!text) return "empty";
  const normalized = normalizeCityNoiseText(text);
  const contract = CITY_NOISE_CONTRACT || {};
  if (contract.cityFilterAllowedTokens?.includes(normalized)) return "";
  if (invalidLocationReason(text, "city")) return "semantic_location_noise";
  if (CITY_FILTER_TIME_RE.test(text)) return "time_fragment";
  if (CITY_FILTER_CSS_UNIT_RE.test(text) && !/\b(?:st|saint)\./i.test(text)) return "css_fragment";
  if (Array.isArray(contract.cityFilterRejectedTokens) && contract.cityFilterRejectedTokens.includes(normalized)) return "known_non_city";
  if (matchesCityFilterContractList(normalized, "cityFilterRejectedPrefixes", prefix => matchesCitySentencePrefix(normalized, prefix))) {
    return "prose_or_navigation";
  }
  if (matchesCityFilterContractList(normalized, "cityFilterRejectedFragments", fragment => normalized.includes(fragment))) {
    return "prose_or_navigation";
  }
  if (CITY_FILTER_OR_BUNDLE_RE.test(text)) return "compound_non_city";
  if (text.length === 2 && /^[A-Z]{2}$/.test(text) && !CITY_FILTER_TWO_LETTER_ALLOWLIST.has(normalized)) return "ambiguous_code";
  return "";
}

export function isCityFilterEligible(value) {
  return !classifyCityFilterRejection(value);
}

function cityFilterCountryKey(value) {
  const text = sanitizePublicText(value);
  if (!text || ["unknown", "remote", "worldwide", "hybrid", "onsite"].includes(text.toLowerCase())) return "";
  const country = sanitizeCountryField(text);
  if (!country || ["unknown", "remote", "worldwide", "hybrid", "onsite"].includes(country.toLowerCase())) return "";
  return normalizeCountryToken(country);
}

function getCityFilterCompoundParts(value) {
  const text = sanitizePublicText(value);
  if (!text) return [];
  const parts = text.split(CITY_FILTER_COMPOUND_SPLIT_RE).map(part => sanitizePublicText(part)).filter(Boolean);
  return parts.length >= 2 && parts.length <= 4 ? parts : [];
}

export function getCityFilterOptionValues(value, country = "") {
  const text = sanitizePublicText(value);
  if (!text) return [];
  const rejection = classifyCityFilterRejection(text);
  if (!rejection) return [text];
  if (rejection !== "compound_non_city") return [];
  const countryKey = cityFilterCountryKey(country);
  if (!countryKey) return [];
  const hints = CITY_NOISE_CONTRACT?.cityFilterSplitCountryHints || {};
  const parts = getCityFilterCompoundParts(text);
  if (!parts.length) return [];
  const seen = new Set();
  const values = [];
  for (const part of parts) {
    if (classifyCityFilterRejection(part)) return [];
    const hintedCountryKey = cityFilterCountryKey(hints[normalizeCityNoiseText(part)] || "");
    if (!hintedCountryKey || hintedCountryKey !== countryKey) return [];
    const optionKey = normalizeCityNoiseText(part);
    if (seen.has(optionKey)) continue;
    seen.add(optionKey);
    values.push(part);
  }
  return values;
}

export function isValidCityFilterOption(value) {
  const text = sanitizePublicText(value);
  return Boolean(text && isCityFilterEligible(text));
}

function normalizeLocationEntry(entry) {
  if (!entry || typeof entry !== "object") return null;
  const rawCity = sanitizePublicText(entry.city || entry.addressLocality || "");
  const city = sanitizeLocationField(rawCity, "city");
  const country = sanitizeLocationField(entry.country || entry.addressCountry || "", "country");
  const promotedCountry = !country ? sanitizeCountryField(resolveCountryAcceptanceValue(rawCity)) : "";
  const resolvedCountry = country || promotedCountry;
  if (!city && !resolvedCountry) return null;
  if (!city && isUnknownLocationToken(resolvedCountry)) return null;
  return { city, country: resolvedCountry };
}

function isUnknownLocationToken(value) {
  const lowered = sanitizePublicText(value).trim().toLowerCase();
  return lowered === "unknown";
}

export function normalizeJobLocations(value, fallbackCity = "", fallbackCountry = "") {
  const entries = Array.isArray(value) ? value : [];
  const normalized = [];
  const seen = new Set();
  for (const item of entries) {
    const normalizedEntry = normalizeLocationEntry(item);
    if (!normalizedEntry) continue;
    const key = `${normalizedEntry.city}|${normalizedEntry.country}`;
    if (seen.has(key)) continue;
    seen.add(key);
    normalized.push(normalizedEntry);
  }
  if (normalized.length === 0) {
    const rawFallbackCity = sanitizePublicText(fallbackCity || "");
    const city = sanitizeLocationField(rawFallbackCity, "city");
    const country = sanitizeLocationField(fallbackCountry || "", "country");
    const promotedCountry = !country ? sanitizeCountryField(resolveCountryAcceptanceValue(rawFallbackCity)) : "";
    const resolvedCountry = country || promotedCountry;
    if (city || resolvedCountry) normalized.push({ city, country: resolvedCountry });
  }
  return normalized;
}

function cityIncludesCountry(city, country) {
  const lowerCity = city.toLowerCase();
  return [country, COUNTRY_NAMES_BY_CODE[country]].some(
    name => name && lowerCity.endsWith(`, ${name.toLowerCase()}`)
  );
}

export function buildJobLocationSummary(job) {
  const locations = Array.isArray(job?.locations) ? job.locations : [];
  const seenLabels = new Set();
  const locationLabels = locations
    .map(location => {
      const city = sanitizeLocationField(location?.city || "", "city");
      const rawCountry = sanitizeLocationField(location?.country || "", "country");
      const country = rawCountry === "Remote" ? "" : rawCountry;
      if (!city && !country) return "";
      const label = city && country && cityIncludesCountry(city, country)
        ? city
        : [city, country].filter(Boolean).join(", ");
      const key = label.toLowerCase();
      if (!label || seenLabels.has(key)) return "";
      seenLabels.add(key);
      return label;
    })
    .filter(Boolean);
  if (locationLabels.length > 0) return locationLabels.join(" | ");
  const city = sanitizeLocationField(job?.city || "", "city");
  const rawCountry = sanitizeLocationField(job?.country || "", "country");
  const country = rawCountry === "Remote" ? "" : rawCountry;
  if (city && country && cityIncludesCountry(city, country)) return city;
  return [city, country].filter(Boolean).join(", ");
}

export function parseTimestampMs(value) {
  if (!value) return null;
  const ms = Date.parse(String(value));
  return Number.isFinite(ms) ? ms : null;
}
