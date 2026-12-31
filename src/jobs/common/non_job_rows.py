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
from urllib.parse import unquote, urlparse

from src.jobs.job_link_company import company_from_job_link
from src.jobs.text_utils import clean_text

__all__ = [
    "BAMBOOHR_JOB_PATH_RE",
    "GAMEJOBS_JOB_PATH_RE",
    "GENERIC_NON_OPENING_TITLE_PHRASES",
    "JOB_TITLE_HINT_TOKENS",
    "NON_JOB_CTA_LABELS",
    "NON_JOB_TITLE_LABELS",
    "classify_non_job_row",
    "contains_nav_or_cta_label",
    "gamejobs_company_from_description",
    "has_job_title_hint",
    "is_linktree_job_url",
    "is_non_job_listing_page",
    "is_ats_hostname_company",
    "is_bamboohr_non_job_url",
    "is_bamboohr_tenant_host",
    "is_gamejobs_non_job_row",
    "is_non_job_provider_row",
    "looks_like_generic_gamejobs_company",
    "looks_like_nav_or_cta_label",
    "looks_like_non_job_link",
    "looks_like_non_job_title",
    "looks_like_section_header_title",
    "repair_gamejobs_company",
    "repair_hostname_company",
    "repair_linktree_row",
    "repair_non_job_row",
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
# Single navigation/CTA title pattern for variable labels. Exact labels live in
# NON_JOB_TITLE_LABELS below; this pattern covers labelled controls and nav
# phrases that are never job titles. Section-header phrases ("We're Hiring
# Designers", "Open Roles - Art") stay in the static parser gate below so
# social/feed posts like "We're hiring a Technical Artist at ..." stay valid.
_NAV_CTA_TITLE_RE = re.compile(
    r"(?i)(?:^(?:"
    r"talent\s+community"
    r"|join\s+(?:our\s+)?talent\s+community"
    r"|click\s+here(?:\b.*)?"
    r"|apply\s+here|apply\s+now"
    r"|back(?:\s+(?:to|home)\b.*)?"
    r"|go\s+back(?:\b.*)?"
    r"|return\s+to\b.*"
    r"|view\s+(?:all\s+)?(?:open\s+)?(?:jobs|positions|roles|openings)(?:\s*\(\d+\))?"
    r"|view\s+all\b.*"
    r"|open\s+positions|join\s+(?:our|the)\s+team|join\s+us"
    r"|haven(?:'|’)?t\s+found\s+a\s+role(?:\s+for\s+you)?\s*\??"
    r")\s*$"
    r"|.*\b(?:"
    r"about\s+us|採用情報"
    r"|odpowiedz\s+na\s+ofertę|weiterlesen|wczytaj\s+więcej"
    r")\b.*)"
)
_SECTION_HEADER_TITLE_RE = re.compile(
    r"(?i).*\b(?:"
    r"we\s+are\s+hiring|we(?:'|’|\s)re\s+hiring|now\s+hiring"
    r"|join\s+(?:our|the)\s+team|join\s+us|our\s+team"
    r"|open\s+roles?|open\s+positions?|current\s+openings?|job\s+openings?"
    r"|available\s+positions?|see\s+all\s+roles?|all\s+roles?|browse\s+roles?"
    r"|explore\s+roles?|career\s+opportunit(?:y|ies)"
    r"|life\s+at|work\s+at|careers\s+at"
    r")\b.*"
)
_ARTICLE_TITLE_RE = re.compile(
    r"(?i)(?:"
    r"\bspoiler\s+warning\b"
    r"|\bcharacters?\s+builds?\b"
    r"|\bhardware\s+buying\s+guides?\b"
    r"|\bopen\s+games\s*\(\d"
    r"|\binterview\s*$"
    r")"
)
# Editorial headlines that sites mix into navigation or Related Content modules.
# Kept narrow: only the common how-to / tips-for / how-leaders shapes, with any
# leading emoji or punctuation stripped before the phrase check.
_EDITORIAL_TITLE_RE = re.compile(r"(?i)^\W*(?:how\s+to\b|how\s+leaders?\b|tips\s+for\b)")
_RUSSIAN_NAV_TITLES = frozenset({"заполнить анкету", "задать вопрос hr", "отправить резюме"})
# One role-title vocabulary for static parser noise, detail recovery, rendered
# cards, and website feeds. Matching is substring-based at the call sites that
# accept inflected non-English forms ("Artista", "Artiste"); the regex form below
# adds word boundaries for link/path checks.
JOB_TITLE_HINT_TOKENS = (
    "artist",
    "designer",
    "engineer",
    "role",
    "programmer",
    "developer",
    "manager",
    "director",
    "producer",
    "scrum master",
    "level design",
    "specialist",
    "analyst",
    "scientist",
    "writer",
    "animator",
    "coordinator",
    "recruiter",
    "architect",
    "consultant",
    "assistant",
    "lead",
    "principal",
    "intern",
    "technician",
    "technical",
    "qa",
    "quality assurance",
    "operations",
    "marketing",
    "community",
    "data",
    "security",
    "devops",
    "infrastructure",
    "finance",
    "legal",
    "counsel",
    "attorney",
    "lawyer",
    "paralegal",
    "hr",
    "talent",
    "mobile",
    "web",
    "backend",
    "frontend",
    "full stack",
    "fullstack",
    "full-stack",
    "ui",
    "ux",
    "audio",
    "content",
    "training",
    "sales",
    "account",
    "partnership",
    "research",
    "software",
    "systems",
    "localization",
    "monetization",
    "retention",
    "composer",
    "head of",
    "chief",
    "officer",
    "president",
    "tester",
    "support",
    "administrator",
    "modeler",
    "generalist",
    "editor",
    "entwickler",
    "game-design",
    "tech-art",
    "programmierung",
    "spieldesign",
    "spielentwickler",
)
_JOB_TITLE_HINT_RE = re.compile(
    r"(?i)\b(?:"
    + "|".join(
        r"entwickler\w*" if token == "entwickler" else f"{re.escape(token)}s?"
        for token in JOB_TITLE_HINT_TOKENS
    )
    + r")\b"
)
# Path-section slugs use a deliberately narrower role vocabulary than title
# hints: department words (data, web, product) appear in section paths like
# /news/data or /games/web without naming a job, so they must not turn the
# section into a job-detail path.
_JOB_SLUG_HINT_RE = re.compile(
    r"(?i)\b(?:"
    r"artists?|designers?|engineers?|programmers?|developers?|managers?|directors?"
    r"|producers?|specialists?|analysts?|scientists?|writers?|animators?|coordinators?"
    r"|recruiters?|architects?|consultants?|assistants?|interns?|technicians?|counsel"
    r"|attorneys?|lawyers?|paralegals?|testers?|administrators?|composers?|modelers?"
    r"|generalists?|editors?|support|gameplay|level|environment|character|vfx|sound"
    r"|lighting|rigging|texture|qa|entwickler\w*|scrum master"
    r")\b"
)
_CJK_JOB_HINT_RE = re.compile(
    r"インターン|エンジニア|デザイナー|プログラマー|プランナー|クリエイター|アーティスト"
    r"|ディレクター|マネージャー|アニメーター|コーディネーター|アシスタント|テスター"
    r"|オペレーター|アドバイザー|コンサルタント|アナリスト|リーダー|スーパーバイザー"
    r"|募集|求人|採用|職種"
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
    r"privacy(?:-policy|-notice)?|cookies?(?:-policy|-settings|-consent)?"
    r"|legal|legal-notice|imprint|terms(?:-and-conditions|-of-use|-of-service)?"
    r"|policies|guidelines|community-guidelines|compliance"
    r"|machine-readable-files|candidateportalsignup|talentcommunity"
    r"|questionnaire|profile|forums?|wiki|parents|account|my-account"
    r"|signin|sign-in|signout|sign-out|login|log-in|register|registration(?:\.aspx)?"
    r"|dashboard|request-an-account|support|apps|products-and-services"
    r"|governance|investors?|(?:[a-z0-9]+-)*polic(?:y|ies)"
    r"|investor-relations|leadership|leadership-team|management|management-team"
    r"|about-us|contact|contact-us|faq|help|community|recruitment-privacy"
    r"|data-privacy-statement|careers/signout|careers/request-an-account"
    r")(?:/|$)"
)
_NON_JOB_SECTION_PATH_RE = re.compile(
    r"(?i)(?:^|/)(?:"
    r"resources|news|articles?|blogs?|posts|stories|insights|press|guides?|reviews?"
    r"|games|people|services|industries|solutions|learn|academy"
    r")(?:/|$)"
)
_ALWAYS_NON_JOB_CONTENT_PATH_RE = re.compile(
    r"(?i)(?:^|/)(?:tags?|editorials?|forums?|wiki|videos?|top-content|magazine"
    r"|interviews?|offerRss\.ashx|all-rss-feeds\.aspx)(?:/|$)"
)
_FACET_NAVIGATION_QUERY_RE = re.compile(r"(?i)(?:^|&)(?:changefacet|facet_[^=&]*)(?:=|&|$)")
_ARTICLE_SLUG_PREFIX_RE = re.compile(
    r"(?i)(?:^|/)(?:"
    r"how-to|how-we|tips?(?:-for)?|why|spotlight-on|team-member-spotlight"
    r"|recruiting-at|interview-with|guide-to|the-future-of|perspectives-on"
    r"|what-is|everything-you-need-to-know"
    r")(?:-|/|$)"
)
_NON_JOB_ASSET_EXTENSIONS = frozenset(
    {
        ".jpg",
        ".jpeg",
        ".png",
        ".gif",
        ".webp",
        ".bmp",
        ".svg",
        ".ico",
        ".avif",
        ".tif",
        ".tiff",
        ".mp4",
        ".webm",
        ".mov",
        ".mp3",
        ".wav",
        ".ogg",
        ".css",
        ".js",
        ".mjs",
        ".map",
        ".xml",
        ".rss",
        ".json",
        ".zip",
    }
)
_PDF_GUIDE_RE = re.compile(
    r"(?i)(?:guide|guida|руководств|manual|handbook|paper|whitepaper|white-paper"
    r"|report|study|research|brochure|factsheet|fact-sheet|instructions?|how-to|tips"
    r"|ebook|e-book|checklist|template|faq|privacy|terms|cookie|office|company"
    r"|press|media|news|case[-_]?study)"
)
_PDF_JOB_STEM_RE = re.compile(r"(?i)(?:job|jobs|opening|vacanc|position|application|role)")
_IMAGE_EXTENSIONS = _NON_JOB_ASSET_EXTENSIONS
# CTA labels that rendered-card title extraction may skip to read a heading/line
# title from the same card ("Details" links on table rows).
NON_JOB_CTA_LABELS = frozenset(
    {
        "apply",
        "apply now",
        "details",
        "learn more",
        "more details",
        "open positions",
        "open positions ->",
        "open positions ›",
        "read & apply",
        "read more",
        "view details",
        "view job",
    }
)
# Single exact-label list for navigation, CTA, placeholder, and legal labels
# that sites render as if they were card titles. Section-header phrases with
# extra words are covered by _NAV_CTA_TITLE_RE above.
NON_JOB_TITLE_LABELS = (
    frozenset(
        {
            "about",
            "about us",
            "account",
            "all games",
            "all jobs",
            "all roles",
            "alternative link",
            "api reference",
            "apply here",
            "audience manager",
            "available positions",
            "benefits & perks",
            "blog",
            "browse roles",
            "career",
            "career opportunities",
            "careers",
            "careers at",
            "careers home",
            "changelog",
            "community",
            "company",
            "contact",
            "contact us",
            "cookie policy",
            "cookie settings",
            "cookies",
            "cookies policy",
            "create an account",
            "culture & values",
            "creator profile directory",
            "current opening",
            "dashboard",
            "description",
            "docs",
            "documentation",
            "explore roles",
            "faq",
            "games",
            "get recommendations",
            "guide",
            "guides",
            "guidelines",
            "help",
            "home",
            "homepage",
            "imprint",
            "index",
            "interns & fellows",
            "interns and fellows",
            "interview process",
            "investor relations",
            "investors",
            "job opening",
            "jobs",
            "join our team",
            "join the team",
            "join us",
            "leadership",
            "leadership team",
            "learn more",
            "legal",
            "life at",
            "log in",
            "login",
            "media kit",
            "menu",
            "more details",
            "my account",
            "news",
            "next &gt;&gt;",
            "next >>",
            "next »",
            "notice",
            "now hiring",
            "on-site",
            "open careers",
            "open position",
            "open role",
            "open roles",
            "odpowiedz na ofertę",
            "our culture",
            "our games",
            "our story",
            "our team",
            "parents guide",
            "pets",
            "player guides",
            "players guides",
            "press",
            "press kit",
            "previous &lt;&lt;",
            "previous <<",
            "privacy",
            "privacy policy",
            "product",
            "products",
            "quick links",
            "read more",
            "recruit",
            "recruiting",
            "register",
            "register for an account",
            "request account",
            "requirements",
            "search faq",
            "see all open roles",
            "see all roles",
            "see open positions",
            "sell guides, courses and downloads",
            "share this role",
            "share this role:",
            "sign in",
            "sign out",
            "sign up",
            "skip to jobs search results",
            "startseite",
            "status",
            "support",
            "talent community",
            "terms",
            "terms of use",
            "top content",
            "trailer",
            "ui",
            "uxif blog",
            "vacancy",
            "vacancies",
            "view",
            "view our website",
            "visit website",
            "warning",
            "wczytaj więcej",
            "we are hiring",
            "we re hiring",
            "we're hiring",
            "website",
            "weiterlesen",
            "who we are",
            "why work with us",
            "word match web store",
            "work at",
            "work with us",
        }
    )
    | NON_JOB_CTA_LABELS
)
# CJK interface labels that sites render as navigation or buttons, not roles.
_CJK_UI_NOISE_TITLES = frozenset(
    {
        "联系我们",
        "首頁",
        "首页",
        "重置",
        "홈",
        "또는",
        "搜索",
        "応募する",
        "給与",
        "時給",
        "採用情報",
    }
)
# Generic "send us your CV" / talent-pool titles. A matching title is not a job
# opening even when the page path looks like a job link.
GENERIC_NON_OPENING_TITLE_PHRASES = (
    "general application",
    "general interest",
    "initiativbewerbung",
    "initiative application",
    "open application",
    "speculative",
    "spontaneous",
    "student application",
    "talent pool",
    "xsolla school",
)
_LANGUAGE_AUTONYMS = frozenset(
    {
        "english",
        "deutsch",
        "français",
        "francais",
        "español",
        "espanol",
        "português",
        "portugues",
        "italiano",
        "nederlands",
        "polski",
        "русский",
        "українська",
        "日本語",
        "한국어",
        "中文",
        "简体中文",
        "繁體中文",
        "tiếng việt",
        "tieng viet",
        "türkçe",
        "turkce",
        "العربية",
        "svenska",
        "norsk",
        "dansk",
        "suomi",
        "čeština",
        "cestina",
        "magyar",
        "română",
        "romana",
        "ελληνικά",
        "עברית",
        "ไทย",
        "bahasa indonesia",
    }
)
_PLACEHOLDER_TITLE_RE = re.compile(
    r"(?i)^(?:"
    r"community\s+\d+\s+of\s+\d+"
    r"|hyperlink\b.*"
    r"|website\s+(?:design|development|developer)?\s*by\b.*"
    r"|read\s+the\s+full\s+guide\b.*"
    r"|sell\s+guides?,\s*courses?\s+and\s+downloads?"
    r"|interns?\s*(?:&|and)\s*fellows?"
    r")\s*$"
)
_EDITORIAL_ARTICLE_TITLE_RE = re.compile(
    r"(?i)^\W*(?:"
    r"team\s+member\s+spotlight\b|spotlight\s+on\b|recruiting\s+at\b"
    r"|how\s+to\b|how\s+leaders?\b|how\s+we\b|tips?\s+(?:for|on|to)\b"
    r"|why\s+\w+|interview\s+with\b|guide\s+to\b|perspectives\s+on\b"
    r"|the\s+future\s+of\b|three\s+perspectives\b"
    r")"
)

_LINKTREE_HOST = "linktr.ee"
_LINKTREE_JOB_PATH_RE = re.compile(r"(?i)^/(?:s/)?about/careers/[^/]+/?$|^/careers/[^/]+/?$")
_LINKEDIN_JOB_VIEW_PATH_RE = re.compile(r"(?i)^/jobs/view/[^/]+/?$")
_SOCIAL_SHARE_PATH_RE = re.compile(
    r"(?i)(?:^|/)(?:share(?:\.php)?|sharer(?:\.php)?|sharer/sharer\.php|sharearticle"
    r"|intent/(?:tweet|post)|submit)(?:/|$)"
)
_PARTNER_JOB_BOARD_HOSTS = frozenset(
    {
        "skillshot.pl",
        "tsumea.com",
        "emploi.afjv.com",
        "gamejob.co.kr",
        "djinni.co",
        "workwithindies.com",
        "gamejobs.work",
        "gracklehq.com",
        "gamesjobsdirect.com",
        "remotegamejobs.com",
        "gamedevjobs.com",
        "hitmarker.net",
        "itch.io",
    }
)
_PARTNER_JOB_BOARD_SUFFIXES = (
    "skillshot.pl",
    "tsumea.com",
    "emploi.afjv.com",
    "gamejob.co.kr",
    "djinni.co",
    "workwithindies.com",
    "gamejobs.work",
)
_FORM_HOSTS = frozenset({"forms.gle", "docs.google.com"})
_MEDIA_NEWS_HOSTS = frozenset(
    {
        "pcgamer.com",
        "polygon.com",
        "gamingtrend.com",
        "ign.com",
        "gamespot.com",
        "eurogamer.net",
        "vg247.com",
        "kotaku.com",
        "destructoid.com",
        "rockpapershotgun.com",
        "gamesradar.com",
        "gamedeveloper.com",
        "gamesindustry.biz",
        "nintendolife.com",
        "pushsquare.com",
        "siliconera.com",
        "gematsu.com",
        "dualshockers.com",
        "thegamer.com",
        "screenrant.com",
        "cbr.com",
        "comicbook.com",
        "broadwayworld.com",
        "uxisfine.com",
        "nimh.nih.gov",
        "ftc.gov",
    }
)
_SOCIAL_PODCAST_HOSTS = frozenset(
    {
        "facebook.com",
        "fb.com",
        "instagram.com",
        "twitter.com",
        "x.com",
        "threads.net",
        "threads.com",
        "youtube.com",
        "youtu.be",
        "vimeo.com",
        "tiktok.com",
        "discord.com",
        "discord.gg",
        "twitch.tv",
        "vk.com",
        "steamcommunity.com",
        "store.steampowered.com",
        "wordpress.com",
        "developer.wordpress.com",
        "apps.wordpress.com",
        "udemy.com",
        "humblebundle.com",
        "answers.unity3d.com",
        "podbean.com",
        "open.spotify.com",
        "spotify.com",
        "iheart.com",
        "audible.com",
        "podcasts.apple.com",
        "broadwaypodcastnetwork.com",
        "soundcloud.com",
        "anchor.fm",
        "buzzsprout.com",
        "libsyn.com",
        "stitcher.com",
        "overcast.fm",
        "pocketcasts.com",
        "player.fm",
        "podchaser.com",
        "target.georiot.com",
        "awin1.com",
        "futurecdn.net",
    }
)
_MEDIA_AFFILIATE_CDN_SUFFIXES = (
    "pcgamer.com",
    "polygon.com",
    "gamingtrend.com",
    "target.georiot.com",
    "awin1.com",
    "futurecdn.net",
    "podbean.com",
    "open.spotify.com",
    "podcasts.apple.com",
    "broadwaypodcastnetwork.com",
    "store.steampowered.com",
)
_OFFHOST_ATS_SUFFIXES = (
    *_ATS_HOSTNAME_SUFFIXES,
    "rippling-ats.com",
    "jobvite.com",
    "icims.com",
    "paylocity.com",
    "recruiting.paylocity.com",
    "intervieweb.it",
    "taleo.net",
    "successfactors.com",
    "oraclecloud.com",
    "jobscore.com",
    "jazz.co",
    "jazzhr.com",
    "breezy.hr",
    "bamboohr.com",
    "workday.com",
    "myworkdayjobs.com",
    "greenhouse.io",
    "lever.co",
    "ashbyhq.com",
    "smartrecruiters.com",
    "teamtailor.com",
    "recruitee.com",
    "applytojob.com",
    "personio.de",
    "workable.com",
    "pinpointhq.com",
)
_JOB_DETAIL_PATH_RE = re.compile(
    r"(?i)(?:^|/)(?:jobs?|careers?|positions?|openings?|vacanc(?:y|ies)|apply"
    r"|job[-_]?(?:detail|details|posting)s?)(?:/|$)|^/j/\d+(?:/|$)"
)
_JOB_ID_QUERY_RE = re.compile(
    r"(?i)(?:^|&)(?:gh_jid|ashby_jid|job_?id|jobid|currentjobid|posting_?id"
    r"|req(?:uisition)?_?id|param)="
)
_LINKEDIN_FEED_PATH_RE = re.compile(r"(?i)^/feed(?:/|$)|^/feed/update(?:/|$)")
_CYBERAGENT_EVENT_PATH_RE = re.compile(
    r"(?i)^/careers/students/(?:event|career_event)/detail(?:/|$)"
)
_CYBERAGENT_NAV_PATHS = frozenset(
    {
        "/careers/students",
        "/careers/students/",
        "/careers/students/tech",
        "/careers/students/tech/",
        "/careers/students/event",
        "/careers/students/event/",
        "/careers/students/career_event",
        "/careers/students/career_event/",
    }
)
_CYBERAGENT_ROLE_HINT_RE = re.compile(
    r"インターンシップ|インターン|エンジニア|デザイナー|プログラマー|プランナー|クリエイター"
    r"|アーティスト|ディレクター|マネージャー|プロデューサー|マーケター|リサーチャー|編集者"
)
_CYBERAGENT_RECRUITING_RE = re.compile(r"募集|求人|採用|大募集")
_CYBERAGENT_EVENT_TITLE_RE = re.compile(
    r"説明会|セミナー|講座|キャンプ|ワークショップ|イベント|ガイダンス|相談会|座談会"
    r"|Career\s*Sprint|体験会|見学会|説明"
)
_CYBERAGENT_ENDED_RE = re.compile(
    r"募集終了|イベント終了|受付終了|終了しました|開催終了|締め切りました"
)
_NON_JOB_ROOT_PATHS = frozenset(
    {"", "/", "/career", "/careers", "/jobs", "/vacancy", "/reasons", "/jobs/reasons"}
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


def has_job_title_hint(raw: Any) -> bool:
    text = clean_text(raw)
    return bool(text and (_JOB_TITLE_HINT_RE.search(text) or _CJK_JOB_HINT_RE.search(text)))


def _has_title_job_hint(raw: str) -> bool:
    return has_job_title_hint(raw)


def _normalized_title_key(title: Any) -> str:
    raw = clean_text(title)
    raw = re.sub(r"[\s→»›>]+$", "", raw).strip()
    return re.sub(r"\s+", " ", raw).casefold()


def _looks_like_marketing_or_article_title(raw: str) -> bool:
    if (
        _ARTICLE_TITLE_RE.search(raw)
        or _EDITORIAL_TITLE_RE.match(raw)
        or _EDITORIAL_ARTICLE_TITLE_RE.match(raw)
        or "©" in raw
    ):
        return True
    return "?" in raw and not _has_title_job_hint(raw)


def _looks_like_long_prose_title(raw: str) -> bool:
    if len(raw) < 160 or _has_title_job_hint(raw):
        return False
    if any(mark in raw for mark in ".!?。！？"):
        return True
    return len(raw.split()) >= 25


def _basic_non_job_title(raw: str) -> bool:
    folded = raw.casefold()
    return bool(
        folded in _RUSSIAN_NAV_TITLES
        or folded in NON_JOB_TITLE_LABELS
        or folded in _CJK_UI_NOISE_TITLES
        or _RAW_URL_TITLE_RE.match(raw)
        or _COOKIE_LEGAL_TITLE_RE.search(raw)
        or _NAV_CTA_TITLE_RE.search(raw)
    )


def _keyed_non_job_title(key: str) -> bool:
    if key in NON_JOB_TITLE_LABELS or key in _CJK_UI_NOISE_TITLES or key in _LANGUAGE_AUTONYMS:
        return True
    if any(phrase in key for phrase in GENERIC_NON_OPENING_TITLE_PHRASES):
        return True
    if re.fullmatch(r"\d+(?:[-–]\d+)?", key):
        return True
    return bool(_PLACEHOLDER_TITLE_RE.match(key))


def looks_like_non_job_title(title: Any) -> bool:
    """True for navigation, legal, article, language, or raw-URL titles scraped as jobs."""
    raw = clean_text(title)
    if not raw:
        return False
    if _basic_non_job_title(raw) or _keyed_non_job_title(_normalized_title_key(raw)):
        return True
    return _looks_like_marketing_or_article_title(raw) or _looks_like_long_prose_title(raw)


_NAV_CTA_LABEL_TEXT_RE = re.compile(
    r"(?i)(?:"
    + "|".join(re.escape(label) for label in sorted(NON_JOB_TITLE_LABELS, key=len, reverse=True))
    + r")"
)


def looks_like_nav_or_cta_label(title: Any) -> bool:
    """True when a complete title or anchor label is navigation/CTA chrome."""
    raw = clean_text(title)
    if not raw:
        return False
    folded = raw.casefold()
    if folded in NON_JOB_TITLE_LABELS or _normalized_title_key(raw) in NON_JOB_TITLE_LABELS:
        return True
    return bool(_NAV_CTA_TITLE_RE.search(raw))


def looks_like_section_header_title(title: Any) -> bool:
    """True for static section-header phrasing such as "Open Roles" or "We're Hiring"."""
    raw = clean_text(title)
    return bool(raw and _SECTION_HEADER_TITLE_RE.search(raw))


def contains_nav_or_cta_label(text: Any) -> bool:
    """True when a block contains any navigation/CTA label (used for card discovery)."""
    raw = clean_text(text)
    if not raw:
        return False
    return bool(_NAV_CTA_LABEL_TEXT_RE.search(raw) or _NAV_CTA_TITLE_RE.search(raw))


def _parse_http_url(value: Any) -> tuple[str, str, str] | None:
    raw = clean_text(value)
    if not raw:
        return None
    try:
        parsed = urlparse(raw)
    except ValueError:
        return None
    if parsed.scheme not in {"http", "https"}:
        return None
    host = (parsed.hostname or "").strip().lower().removeprefix("www.")
    path = unquote(parsed.path or "").lower()
    return host, path, parsed.query or ""


def _host_matches(host: str, suffix: str) -> bool:
    normalized = clean_text(host).lower().removeprefix("www.")
    target = clean_text(suffix).lower().removeprefix("www.")
    if not normalized or not target:
        return False
    return normalized == target or normalized.endswith(f".{target}")


def _source_host(source: Any) -> str:
    text = clean_text(source)
    if not text:
        return ""
    marker = "listing_url:"
    index = text.lower().rfind(marker)
    if index >= 0:
        candidate = text[index + len(marker) :].strip()
    elif text.lower().startswith(("http://", "https://")):
        candidate = text
    else:
        return ""
    match = re.search(r"https?://[^\s|]+", candidate)
    if not match:
        return ""
    try:
        host = (urlparse(match.group(0)).hostname or "").strip().lower().removeprefix("www.")
    except ValueError:
        return ""
    return host


def _path_extension(path: str) -> str:
    last = (path or "").rstrip("/").rsplit("/", 1)[-1]
    dot = last.rfind(".")
    return last[dot:].lower() if dot > 0 else ""


def _path_has_job_detail_token(path: str) -> bool:
    return bool(_JOB_DETAIL_PATH_RE.search(path or ""))


def _query_has_job_id(query: str) -> bool:
    return bool(_JOB_ID_QUERY_RE.search(query or ""))


def is_linktree_job_url(job_link: Any) -> bool:
    parsed = _parse_http_url(job_link)
    if parsed is None:
        return False
    host, path, _query = parsed
    return _host_matches(host, _LINKTREE_HOST) and bool(_LINKTREE_JOB_PATH_RE.match(path))


def _is_linkedin_job_view(url: Any) -> bool:
    parsed = _parse_http_url(url)
    if parsed is None:
        return False
    host, path, _query = parsed
    return _host_matches(host, "linkedin.com") and bool(_LINKEDIN_JOB_VIEW_PATH_RE.match(path))


def _is_blocked_host(host: str) -> bool:
    if not host:
        return False
    if any(_host_matches(host, suffix) for suffix in _SOCIAL_PODCAST_HOSTS):
        return True
    if any(_host_matches(host, suffix) for suffix in _MEDIA_NEWS_HOSTS):
        return True
    if any(_host_matches(host, suffix) for suffix in _MEDIA_AFFILIATE_CDN_SUFFIXES):
        return True
    return False


def _is_offhost_allowed(
    host: str,
    path: str,
    query: str,
    title: str,
    link: str,
) -> bool:
    if not host:
        return True
    if is_linktree_job_url(link) or _is_linkedin_job_view(link):
        return True
    if host in _PARTNER_JOB_BOARD_HOSTS or any(
        _host_matches(host, suffix) for suffix in _PARTNER_JOB_BOARD_SUFFIXES
    ):
        return True
    if any(_host_matches(host, suffix) for suffix in _OFFHOST_ATS_SUFFIXES):
        return True
    title_ok = bool(title and _has_title_job_hint(title) and not looks_like_non_job_title(title))
    if host in _FORM_HOSTS and title_ok:
        return True
    if title_ok and (_path_has_job_detail_token(path) or _query_has_job_id(query)):
        return True
    return False


def _pdf_stem_words(path: str) -> str:
    last = unquote((path or "").rstrip("/").rsplit("/", 1)[-1])
    stem = last[:-4] if last.lower().endswith(".pdf") else last
    return re.sub(r"[_\W]+", " ", stem, flags=re.UNICODE).strip()


def _pdf_link_looks_job_ad(path: str) -> bool:
    last = unquote((path or "").rstrip("/").rsplit("/", 1)[-1]).lower()
    if _PDF_GUIDE_RE.search(last):
        return False
    words = _pdf_stem_words(path)
    if not words:
        return False
    if _PDF_JOB_STEM_RE.search(words):
        return True
    return bool(_JOB_TITLE_HINT_RE.search(words))


def normalize_pdf_job_title(title: Any) -> str:
    raw = clean_text(title)
    if not raw:
        return ""
    if ".pdf" in raw.lower() or ("_" in raw and " " not in raw):
        cleaned = re.sub(r"(?i)\.pdf$", "", raw).strip()
        cleaned = cleaned.replace("_", " ")
        return re.sub(r"\s+", " ", cleaned).strip()
    return raw


def _pdf_row_is_job_ad(title: str, path: str) -> bool:
    normalized_title = normalize_pdf_job_title(title)
    if not normalized_title or not _has_title_job_hint(normalized_title):
        return False
    if _PDF_GUIDE_RE.search(normalized_title):
        return False
    if not _pdf_link_looks_job_ad(path):
        return False
    return True


def _is_cyberagent_job_opening(title: str) -> bool:
    raw = clean_text(title)
    if not raw or _CYBERAGENT_ENDED_RE.search(raw):
        return False
    role = bool(_CYBERAGENT_ROLE_HINT_RE.search(raw))
    recruiting = bool(_CYBERAGENT_RECRUITING_RE.search(raw))
    if _CYBERAGENT_EVENT_TITLE_RE.search(raw):
        return role and recruiting
    return role or recruiting


def _looks_like_linktree_or_linkedin_row(
    title: str, link: str, host: str, path: str, source_host: str
) -> str:
    if _host_matches(host, _LINKTREE_HOST) and not is_linktree_job_url(link):
        return "linktree"
    if source_host and _host_matches(source_host, _LINKTREE_HOST):
        if not is_linktree_job_url(link):
            return "linktree"
    if _host_matches(host, "linkedin.com"):
        if _LINKEDIN_JOB_VIEW_PATH_RE.match(path):
            return ""
        if _LINKEDIN_FEED_PATH_RE.search(path):
            return "linkedin_feed"
        if "top-content" in path:
            return "linkedin_top_content"
        return "linkedin_feed"
    return ""


def _extension_non_job_group(path: str, title: Any) -> str:
    ext = _path_extension(path)
    if ext == ".pdf":
        if title is None:
            return ""
        return "" if _pdf_row_is_job_ad(clean_text(title), path) else "non_job_pdf"
    return "static_cruft" if ext in _NON_JOB_ASSET_EXTENSIONS else ""


def _section_slug_is_job(path: str) -> bool:
    last_segment = path.rstrip("/").rsplit("/", 1)[-1]
    slug_words = last_segment.replace("-", " ").replace("_", " ")
    return bool(
        _JOB_ANNOUNCEMENT_SLUG_RE.search(slug_words)
        or _JOB_SLUG_HINT_RE.search(slug_words)
        or _CJK_JOB_HINT_RE.search(slug_words)
    )


def _content_path_is_non_job(path: str) -> bool:
    if _NON_JOB_HARD_PATH_RE.search(path) or _ALWAYS_NON_JOB_CONTENT_PATH_RE.search(path):
        return True
    if _ARTICLE_SLUG_PREFIX_RE.search(path) and not _path_has_job_detail_token(path):
        return True
    return bool(_NON_JOB_SECTION_PATH_RE.search(path) and not _section_slug_is_job(path))


def _numeric_page_is_non_job(path: str, title: Any) -> bool:
    if title is None or not re.fullmatch(r"/\d+(?:-\d+)?/?", path or ""):
        return False
    title_text = clean_text(title)
    return bool(
        not title_text
        or looks_like_non_job_title(title_text)
        or re.fullmatch(r"\d+(?:[-–]\d+)?", title_text)
    )


def _title_has_clean_job_hint(title: Any) -> bool:
    title_text = clean_text(title)
    return bool(
        title_text and _has_title_job_hint(title_text) and not looks_like_non_job_title(title_text)
    )


def _root_path_is_non_job(path: str, query: str, title: Any) -> bool:
    if path.rstrip("/") not in _NON_JOB_ROOT_PATHS and path not in {"", "/"}:
        return False
    if title is None or _query_has_job_id(query):
        return False
    return not _title_has_clean_job_hint(title)


def _blocked_host_is_non_job(host: str, path: str, query: str, title: Any) -> bool:
    if title is None or not host or not _is_blocked_host(host):
        return False
    title_ok = bool(title and _title_has_clean_job_hint(title))
    return not (title_ok and (_path_has_job_detail_token(path) or _query_has_job_id(query)))


def _looks_like_non_job_link_core(
    host: str,
    path: str,
    query: str,
    *,
    title: Any = None,
) -> tuple[bool, str]:
    if not path:
        return False, ""
    if _SOCIAL_SHARE_PATH_RE.search(path):
        return True, "share_links"
    extension_group = _extension_non_job_group(path, title)
    if extension_group:
        return True, extension_group
    if _content_path_is_non_job(path) or _numeric_page_is_non_job(path, title):
        return True, "static_cruft"
    if _FACET_NAVIGATION_QUERY_RE.search(query):
        return True, "static_cruft"
    if _root_path_is_non_job(path, query, title) or _blocked_host_is_non_job(
        host, path, query, title
    ):
        return True, "static_cruft"
    return False, ""


def looks_like_non_job_link(job_link: Any, *, title: Any = None) -> bool:
    """True when a job link points at policy, support, news, social, or non-job pages."""
    if clean_text(job_link).startswith("#"):
        return True
    parsed = _parse_http_url(job_link)
    if parsed is None:
        return False
    host, path, query = parsed
    if _host_matches(host, _LINKTREE_HOST) and not is_linktree_job_url(job_link):
        return True
    if _host_matches(host, "linkedin.com"):
        return not bool(_LINKEDIN_JOB_VIEW_PATH_RE.match(path))
    bad, _group = _looks_like_non_job_link_core(host, path, query, title=title)
    return bad


def _classify_unparsed_link(title: str, link: str, source_host: str) -> str:
    if source_host and _host_matches(source_host, "wolfhausgames.com") and link:
        return "wolf_haus"
    if source_host and _host_matches(source_host, _LINKTREE_HOST) and link:
        return "linktree"
    if link.startswith("#") or looks_like_non_job_title(title):
        return "static_cruft"
    return ""


def _classify_cyberagent_row(title: str, host: str, path: str, source_host: str) -> str:
    if (
        source_host
        and _host_matches(source_host, "cyberagent.co.jp")
        and not _host_matches(host, "cyberagent.co.jp")
    ):
        return "cyberagent_event"
    if not _host_matches(host, "cyberagent.co.jp"):
        return ""
    if path.rstrip("/") in _CYBERAGENT_NAV_PATHS:
        return "cyberagent_event"
    if _CYBERAGENT_EVENT_PATH_RE.search(path) and not _is_cyberagent_job_opening(title):
        return "cyberagent_event"
    return ""


def _is_social_host(host: str) -> bool:
    return bool(host and any(_host_matches(host, suffix) for suffix in _SOCIAL_PODCAST_HOSTS))


def _looks_like_social_profile_share_title(title: str) -> bool:
    raw = clean_text(title)
    if not raw or len(raw.split()) > 6 or not _title_has_clean_job_hint(raw):
        return False
    if re.search(
        r"(?i)\b(?:facebook|instagram|twitter|youtube|linkedin|community|page|channel|group|profile|follow|subscribe)\b",
        raw,
    ):
        return False
    return not re.match(r"(?i)^(?:we\b|about\b|welcome\b|join\b)", raw)


def _classify_source_policy(title: str, link: str, host: str, path: str, source_host: str) -> str:
    wolf_source = bool(source_host and _host_matches(source_host, "wolfhausgames.com"))
    if wolf_source and not _host_matches(host, "wolfhausgames.com"):
        return "wolf_haus"
    linktree_group = _looks_like_linktree_or_linkedin_row(title, link, host, path, source_host)
    if linktree_group:
        return linktree_group
    cyberagent_group = _classify_cyberagent_row(title, host, path, source_host)
    if cyberagent_group:
        return cyberagent_group
    if _SOCIAL_SHARE_PATH_RE.search(path):
        return "share_links"
    if _is_social_host(host) and _looks_like_social_profile_share_title(title):
        return "share_links"
    return ""


def _is_ats_job_detail_link(host: str, path: str, query: str, link: str) -> bool:
    if not any(_host_matches(host, suffix) for suffix in _OFFHOST_ATS_SUFFIXES):
        return False
    if is_bamboohr_non_job_url(link):
        return False
    if _query_has_job_id(query):
        return True
    if re.search(r"(?i)/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-", path):
        return True
    return bool(
        re.search(r"(?i)(?:^|/)(?:jobs?|positions?|openings?)/(?:\d+|[^/]*\d[^/]*)(?:/|$)", path)
    )


def _offhost_row_is_non_job(
    host: str,
    path: str,
    query: str,
    title: str,
    link: str,
    source_host: str,
) -> bool:
    if not source_host or _host_matches(host, source_host):
        return False
    if _is_offhost_allowed(host, path, query, title, link):
        return False
    return _is_blocked_host(host) or not _title_has_clean_job_hint(title)


def _classify_row_path(
    row: Mapping[str, Any],
    title: str,
    link: str,
    host: str,
    path: str,
    query: str,
    source_host: str,
    group: str,
) -> str:
    if is_bamboohr_non_job_url(link) or is_gamejobs_non_job_row(row):
        return group
    if _path_extension(path) == ".pdf":
        return "" if _pdf_row_is_job_ad(title, path) else "non_job_pdf"
    if _offhost_row_is_non_job(host, path, query, title, link, source_host):
        return group
    if looks_like_non_job_title(title) and not _is_ats_job_detail_link(host, path, query, link):
        return group
    bad, link_group = _looks_like_non_job_link_core(host, path, query, title=title)
    return (link_group or group) if bad else ""


def classify_non_job_row(row: Mapping[str, Any], *, source: Any = None) -> str:
    """Return the non-job group key for a row, or an empty string for a real job."""
    if not isinstance(row, Mapping):
        return ""
    title = clean_text(row.get("title"))
    link = clean_text(row.get("jobLink"))
    source_text = clean_text(source if source is not None else row.get("source"))
    source_host = _source_host(source_text)
    parsed = _parse_http_url(link)
    if parsed is None:
        return _classify_unparsed_link(title, link, source_host)
    host, path, query = parsed
    source_group = _classify_source_policy(title, link, host, path, source_host)
    if source_group:
        return source_group
    group = "wolf_haus" if _host_matches(source_host, "wolfhausgames.com") else "static_cruft"
    return _classify_row_path(row, title, link, host, path, query, source_host, group)


def repair_linktree_row(row: Mapping[str, Any]) -> dict[str, Any]:
    repaired = dict(row)
    if not is_linktree_job_url(repaired.get("jobLink")):
        return repaired
    repaired["company"] = "Linktree"
    title = clean_text(repaired.get("title"))
    if re.match(r"(?i)^about\s+\S", title):
        repaired["title"] = re.sub(r"(?i)^about\s+", "", title, count=1).strip()
    return repaired


def repair_non_job_row(row: Mapping[str, Any]) -> dict[str, Any]:
    repaired = repair_linktree_row(row)
    parsed = _parse_http_url(repaired.get("jobLink"))
    if parsed is not None and _path_extension(parsed[1]) == ".pdf":
        title = clean_text(repaired.get("title"))
        normalized = normalize_pdf_job_title(title)
        if normalized and normalized != title:
            repaired["title"] = normalized
    return repaired


def is_non_job_listing_page(page_url: Any, *, source_host: str = "") -> bool:
    parsed = _parse_http_url(page_url)
    if parsed is None:
        return False
    host, _path, _query = parsed
    normalized_source = clean_text(source_host).lower().removeprefix("www.")
    if normalized_source and _host_matches(normalized_source, "wolfhausgames.com"):
        return not _host_matches(host, "wolfhausgames.com")
    if _is_blocked_host(host) and not _host_matches(host, normalized_source):
        return True
    return False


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


def is_non_job_provider_row(row: Mapping[str, Any], *, source: Any = None) -> bool:
    """True when a row is a known provider/listing non-job shape."""
    return bool(classify_non_job_row(row, source=source))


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
