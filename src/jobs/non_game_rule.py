"""One shared non-game safety rule for ingest, cleanup and the v2 dry run.

The rule is a pure leaf: it has no bridge or adapter imports and reads only a
row mapping (``title``, ``company``, ``url``/``jobLink``, ``source``,
``sector``). Every parser and the in-app old-row cleanup call this module so
the row that a source drops at ingest is the same row the cleanup removes from
the published feed.

Priority order (highest signal wins), from the 2026-12-22 v2 dry run
(``.state/audit-2026-12-22-non-game-dry-run-v2.md``):

1. gambling / iGaming operator (company or URL employer slug) -> doubtful
2. known game studio / publisher / services (company or URL) -> at_risk
3. VFX / animation / post-production house -> at_risk
4. game tools / engine company -> at_risk
5. gaming-adjacent platform / toys / esports -> doubtful
6. game-specific source -> at_risk
7. ``sector == "Game"`` -> at_risk
8. game word in the company name -> at_risk
9. strong game-dev title -> at_risk
10. industry sheet source -> doubtful
11. studio / entertainment company word only -> doubtful
12. weak art / design / QA / producer title -> doubtful
13. v1 hold floor (a row the v1 audit held is never released) -> held
14. otherwise safe (clearly non-game)

Look-alike guards: ``Rebellions`` is not ``Rebellion``, ``Gomotive`` /
``SonicAutomotive`` are not ``Motive``, ``Condé Nast`` is not ``DENA``,
``Community`` is not ``Unity``, ``Little Caesars`` is not ``Caesars``. Short
brands (4 chars or less) match only as exact tokens and never match a URL.
Seniority text such as ``Level 1-6`` or ``Mid-Level`` is not level design.
"""

from __future__ import annotations

import re
import unicodedata
from typing import Any

__all__ = [
    "GAME_KEYWORDS",
    "GAME_ROLE_KEYWORDS",
    "GAME_ROW_KEYWORDS",
    "classify_non_game_row",
    "classify_non_game_rows",
    "is_clearly_non_game_row",
]

GAME_KEYWORDS = {
    "game",
    "gaming",
    "unity",
    "unreal",
    "gamedev",
    "gameplay",
    "technical artist",
    "tech art",
    "tech artist",
    "shader",
    "shader artist",
    "material artist",
    "world artist",
    "terrain artist",
    "environment art",
    "environment artist",
    "character artist",
    "engine programmer",
    "graphics programmer",
}

# Craft terms that identify a row as games work without identifying the *sector*.
# Kept separate from GAME_KEYWORDS on purpose. ``looks_like_game_job`` decides whether a row
# belongs in the feed; ``has_positive_game_evidence`` decides what sector an employer is, and
# the second is deliberately stricter -- a bare role word at an unnamed employer must not
# imply Game, or every UX Designer at a bank lands in the games feed.
GAME_ROLE_KEYWORDS = {
    "2d artist",
    "3d artist",
    "3d generalist",
    "3d modeler",
    "art director",
    "technical director",
    "creative director",
    "concept artist",
    "prop artist",
    "vehicle artist",
    "hard surface artist",
    "environmental artist",
    "illustrator",
    "lighting artist",
    "animator",
    "animation",
    "ui/ux",
    "ui artist",
    "ui designer",
    "ux designer",
    "vfx",
    "level design",
    "level designer",
    "combat designer",
    "systems designer",
    "narrative designer",
    "game writer",
    "lead writer",
    "narrative writer",
    "senior writer",
    "story writer",
    "sound designer",
    "publishing qa",
    "qa analyst",
    "qa chapter lead",
    "qa tester",
    "technical test analyst",
    "technical test lead",
    "tools programmer",
    # Non-English listings. An ASCII substring test cannot see these at all.
    "ゲームデザイナー",
    "デザイナー",
    "エンジニア",
    "アート",
    "animateur",
    "concepteur",
    "développeur",
    "ingénieur",
}

GAME_ROW_KEYWORDS = GAME_KEYWORDS | GAME_ROLE_KEYWORDS

GAME_STUDIOS = [
    "ubisoft",
    "activision",
    "blizzard",
    "electronic arts",
    "ea sports",
    "ea create",
    "dice",
    "criterion games",
    "ghost games",
    "codemasters",
    "bioware",
    "respawn entertainment",
    "ripple effect studios",
    "full circle",
    "maxis",
    "motive studio",
    "popcap",
    "glu mobile",
    "firemonkeys",
    "tracktwenty",
    "rockstar games",
    "rockstar north",
    "rockstar leeds",
    "rockstar london",
    "take two",
    "2k games",
    "2k vegas",
    "2kvegas",
    "31st union",
    "31stunion",
    "treyarch",
    "infinity ward",
    "sledgehammer games",
    "raven software",
    "toys for bob",
    "beenox",
    "demonware",
    "high moon studios",
    "radical entertainment",
    "neversoft",
    "naughty dog",
    "insomniac games",
    "santa monica studio",
    "guerrilla games",
    "sucker punch",
    "bend studio",
    "media molecule",
    "firesprite",
    "haven studios",
    "firewalk studios",
    "team asobi",
    "polyphony digital",
    "bungie",
    "343 industries",
    "halo studios",
    "turn 10",
    "playground games",
    "rare ltd",
    "obsidian entertainment",
    "inxile",
    "undead labs",
    "compulsion games",
    "ninja theory",
    "double fine",
    "mojang",
    "bethesda",
    "id software",
    "machinegames",
    "arkane",
    "tango gameworks",
    "zenimax",
    "alpha dog games",
    "roundhouse studios",
    "xbox game studios",
    "xboxgaming",
    "microsoft game studios",
    "worlds edge",
    "the coalition",
    "relic entertainment",
    "sony interactive",
    "playstation",
    "sony computer entertainment",
    "gameloft",
    "voodoo",
    "miniclip",
    "supercell",
    "moonton",
    "kuro games",
    "shift up",
    "smilegate",
    "neowiz",
    "round8",
    "pearl abyss",
    "krafton",
    "pubg",
    "unknown worlds",
    "striking distance",
    "riot games",
    "riotgames",
    "epic games",
    "valve software",
    "valve corporation",
    "unity technologies",
    "unity software",
    "crytek",
    "gsc game world",
    "4a games",
    "warhorse studios",
    "bohemia interactive",
    "cloud imperium",
    "cloudimperiumgames",
    "roberts space industries",
    "frontier developments",
    "creative assembly",
    "sega",
    "atlus",
    "sports interactive",
    "amplitude studios",
    "huge entertainment",
    "thq nordic",
    "gearbox",
    "deep silver",
    "koch media",
    "plaion",
    "sabre interactive",
    "tripwire",
    "coffee stain",
    "paradox interactive",
    "paradox development",
    "colossal order",
    "harebrained",
    "triumph studios",
    "iceflake",
    "tencent",
    "timi",
    "lightspeed studios",
    "morefun",
    "sumo digital",
    "netease",
    "mihoyo",
    "hoyoverse",
    "cognosphere",
    "lilith games",
    "funplus",
    "kingsoft",
    "seasun",
    "37 interactive",
    "century games",
    "nexon",
    "ncsoft",
    "netmarble",
    "com2us",
    "gamevil",
    "wemade",
    "gravity co",
    "webzen",
    "kakao games",
    "black desert",
    "nintendo",
    "game freak",
    "hal laboratory",
    "intelligent systems",
    "monolith soft",
    "level 5",
    "bandai namco",
    "capcom",
    "konami",
    "square enix",
    "platinumgames",
    "fromsoftware",
    "koei tecmo",
    "team ninja",
    "nihon falcom",
    "arc system works",
    "cyberconnect2",
    "vanilla ware",
    "nis america",
    "spike chunsoft",
    "d3 publisher",
    "idea factory",
    "compile heart",
    "aquaplus",
    "marvelous",
    "good feel",
    "grasshopper manufacture",
    "q entertainment",
    "sonic team",
    "ryu ga gotoku",
    "yakuza",
    "scopely",
    "zynga",
    "king digital",
    "king games",
    "playrix",
    "dream games",
    "peak games",
    "rulo games",
    "spyke games",
    "moon active",
    "plarium",
    "nordeus",
    "sybo",
    "outfit7",
    "applovin",
    "lion studios",
    "saygames",
    "azur games",
    "belka games",
    "huuuge games",
    "playtika",
    "wooga",
    "socialpoint",
    "product madness",
    "storm8",
    "pocket gems",
    "jam city",
    "nazara",
    "games24x7",
    "dream11",
    "moonfrog",
    "techland",
    "cd projekt",
    "cdprojekt",
    "11 bit studios",
    "people can fly",
    "flying wild hog",
    "bloober team",
    "farm 51",
    "reality pump",
    "ci games",
    "city interactive",
    "artifex mundi",
    "creepy jar",
    "superhot",
    "awaken realms",
    "rebel wolves",
    "ten square games",
    "playway",
    "boombit",
    "qloc",
    "sperasoft",
    "wargaming",
    "wargamingen",
    "gaijin",
    "lesta games",
    "lesta",
    "my games",
    "vk play",
    "mail ru games",
    "nival",
    "pixonic",
    "zepto lab",
    "zeptolab",
    "tinybuild",
    "owlcat",
    "mudfish",
    "katauri",
    "fatshark",
    "sharkmob",
    "starbreeze",
    "ghost ship games",
    "io interactive",
    "remedy entertainment",
    "rovio",
    "seriously digital",
    "tarsier",
    "tequila works",
    "mercury steam",
    "egosoft",
    "cipsoft",
    "gamigo",
    "daedalic",
    "deck13",
    "yager",
    "piranha bytes",
    "blue byte",
    "related designs",
    "kalypso",
    "astragon",
    "rokaplay",
    "threaks",
    "goodgame studios",
    "innogames",
    "megadev",
    "welevel",
    "aesir interactive",
    "newmoon production",
    "newmoonproduction",
    "nitrado",
    "ravenscourt",
    "dontnod",
    "dont nod",
    "quantic dream",
    "spiders",
    "focus entertainment",
    "dotemu",
    "eugen systems",
    "cyanide",
    "asobo",
    "kylotonn",
    "nacon",
    "bigben",
    "microids",
    "team17",
    "rebellion",
    "frontier",
    "medialab",
    "playtonic",
    "double eleven",
    "bulkhead",
    "d3t",
    "splash damage",
    "facepunch",
    "bossa studios",
    "mediatonic",
    "ustwo",
    "midoki",
    "payload studios",
    "auroch digital",
    "ndreams",
    "maze theory",
    "excalibur",
    "wired productions",
    "sold out",
    "no more robots",
    "curve games",
    "fireshine",
    "pqube",
    "perp games",
    "numskull",
    "blackbird interactive",
    "klei",
    "hinterland",
    "behaviour interactive",
    "eidos",
    "square enix montreal",
    "volition",
    "digital extremes",
    "digitalextremes",
    "red barrels",
    "next level games",
    "halfbrick",
    "mighty kingdom",
    "luma arcade",
    "auran",
    "tantalus",
    "big ant",
    "league of geeks",
    "team cherry",
    "witch beam",
    "smg studio",
    "hipster whale",
    "garena",
    "vng",
    "virtuos",
    "keywords studios",
    "keywords intl",
    "xsolla",
    "side inc",
    "sideinc",
    "side global",
    "ptw",
    "pole to win",
    "testronic",
    "universally speaking",
    "lakshya",
    "kokku",
    "ilogos",
    "magic media",
    "room 8 group",
    "room 8",
    "streamline studios",
    "atomhawk",
    "glass egg",
    "digic pictures",
    "sumo leamington",
    "airship images",
    "playdawn",
    "mothership talents",
    "absurd ventures",
    "absurdventures",
    "grimlore games",
    "sandbox interactive",
    "gamexcite",
    "torpor games",
    "softgames",
    "kaiko",
    "tobspr games",
    "weltenbauer",
    "thera bytes",
    "finitude",
    "pixelsplit",
    "twin harbour interactive",
    "kolibri games",
    "gameduell",
    "iteration one",
    "the good evil",
    "ninetoplay",
    "snowprint studios",
    "tivola games",
    "wild river games",
    "just2d interactive",
    "wicked workshop",
    "windranger",
    "estoty",
    "joyteractive",
    "ilyon",
    "crazy labs",
    "crazylabs",
    "big blue bubble",
    "bushiroad",
    "hangar 13",
    "hangar13",
    "havok",
    "linden lab",
    "playrion",
    "sunblink",
    "turbulent",
    "firaxis",
    "arkadium",
    "supergiant games",
    "annapurna interactive",
    "devolver digital",
    "raw fury",
    "finji",
    "panic inc",
    "playdead",
    "thatgamecompany",
    "giant squid",
    "fullbright",
    "campo santo",
    "night school studio",
    "harmonix",
    "ready at dawn",
    "sanzaru games",
    "camouflaj",
    "games workshop",
    "fantasy flight games",
    "asmodee",
    "paizo",
    "steamforged games",
    "stonemaier games",
    "wizards of the coast",
    "perfect world",
    "kingnet",
    "youzu",
    "efun",
    "igg",
    "tap4fun",
    "me2zen",
    "century game",
    "lilith",
    "yostar",
    "hypergryph",
    "gumi",
    "colopl",
    "klab",
    "mixi",
    "cygames",
    "sumzap",
    "aiming",
    "mages",
    "dena",
    "gcrest",
    "pocket pair",
    "snk",
    "toylogic",
    "falcom",
    "acquire",
    "artdink",
    "bandai",
    "banpresto",
    "chunsoft",
    "dimps",
    "kadokawa games",
    "kogado",
    "media vision",
    "moss",
    "natsume",
    "taito",
    "tose",
    "vanillaware",
    "xseed",
    "xseed games",
    "daybreak",
    "metacore",
    "lightbulb crew",
    "housemarque",
    "lost boys interactive",
    "skydance",
    "skybound",
    "amber studio",
    "amberstudiocareers",
    "iron galaxy",
    "zenimax online",
    "bethesda softworks",
    "roll7",
    "superplay",
    "super play",
    "pixion games",
    "keywords ateliers",
    "side global",
    "side la",
    "side london",
    "sumo newcastle",
    "2k",
    "pokemon",
    "tripledot studios",
    "insomniac",
    "bhvr",
    "homa",
    "lego digital play",
    "climax studios",
    "certain affinity",
    "certainaffinity",
    "fools theory",
    "nexters",
    "squeeze",
    "cloud chamber",
    "cloudchamber",
    "crafty apes",
    "glitch productions",
    "eyeline",
    "icon creative",
    "pitch black creative",
    "pitchblackcreative",
    "juego studios",
    "snail games",
    "snail studios",
    "mindstorm studios",
    "koala interactive",
    "sawhorse productions",
    "fanatee",
    "easybrain",
    "ankama",
    "yodo1",
    "vertigo games",
    "bellota labs",
    "crazy maple studio",
    "kabam",
    "larian studios",
    "avalanche studios",
    "animoca brands",
    "companion group",
    "braxden",
    "voldex",
    "evil empire",
    "two point studios",
    "hidden variable studios",
    "gardens interactive",
    "envision entertainment",
    "seedbound",
    "warforge studio",
    "realm guard",
    "unfold",
    "hourglass studio",
    "tripledot",
    "arenanet",
    "jagex",
    "embark studios",
    "playdemic",
    "flix interactive",
    "motive",
    "larian",
    "thats no moon",
    "that's no moon",
    "aesir",
    "swaybox",
    "ea studios",
    "atari",
    "triband",
    "airship interactive",
    "mythwright",
    "storytoys",
    "escape velocity entertainment",
    "icefall interactive",
    "winterkeep interactive",
    "turtle rock studios",
    "scs software",
    "sparx",
    "kickstart entertainment",
    "princess bento",
    "swaybox studios",
    "scorewarrior",
    "gismart",
    "wildlife studios",
    "mobilityware",
    "mob entertainment",
    "applaudo studios",
    "giants software",
    "pixel federation",
    "playstack",
    "radical forge",
    "the multiplayer group",
    "lakshya digital",
    "forgotten empires",
    "krafton americas",
]

VFX_ANIM_POST = [
    "weta fx",
    "wetafx",
    "weta digital",
    "company3",
    "company 3",
    "rodeofx",
    "rodeo fx",
    "framestore",
    "dneg",
    "double negative",
    "industrial light and magic",
    "lucasfilm",
    "lucas films",
    "moving picture company",
    "the mill",
    "zoic studios",
    "zoicstudios",
    "blur studio",
    "blurstudio",
    "atomic cartoons",
    "atomiccartoons",
    "brown bag films",
    "titmouse",
    "wildbrain",
    "wild brain",
    "dreamworks",
    "pixar",
    "walt disney animation",
    "disney animation",
    "sony pictures imageworks",
    "imageworks",
    "animal logic",
    "cinesite",
    "bardel",
    "jam filled",
    "9 story",
    "nine story",
    "nelvana",
    "guru studio",
    "gurustudio",
    "blue zoo",
    "laika",
    "illumination",
    "fortiche",
    "platige",
    "anima vitae",
    "digic pictures",
    "aardman",
    "jim henson",
    "axis animation",
    "axis studios",
    "goodbye kansas",
    "important looking pirates",
    "ghost vfx",
    "outpost vfx",
    "vine fx",
    "vinefx",
    "effetti digitali",
    "copernicus studios",
    "atomic arts",
    "flying bark",
    "superprod",
    "nwave",
    "studio 100",
    "titrafilm",
    "dead pixel films",
    "catface",
    "chocolate tribe",
    "mathematic",
    "magnopus",
    "blazing griffin",
    "blazinggriffin",
    "prism studio",
    "prismstudio",
    "22 dogs",
    "22dogs",
    "the coterie",
    "theembassy",
    "trailer park",
    "trailerpark",
    "picture shop",
    "light iron",
    "fotokem",
    "technicolor",
    "method studios",
    "mr wolf",
    "farm group",
    "molinare",
    "goldcrest",
    "halo post",
    "post haste",
    "encore post",
    "deluxe post",
    "steer studios",
    "steerstudios",
    "visual concepts",
    "visualconcepts",
    "koto",
    "jestr",
    "playhouse post",
    "magic lab",
    "magiclab",
    "the third floor",
    "thethirdfloor",
    "incessant rain",
    "illusorium animation",
    "illusorium",
    "blue sky studios",
    "reel fx",
    "reelfx",
    "boulder media",
    "cartoon saloon",
    "lighthouse studios",
    "paper owl",
    "jellyfish pictures",
    "freefolk",
    "electric theatre collective",
    "glassworks",
    "untold studios",
    "time based arts",
    "one of us",
    "cinevista",
    "senate vfx",
    "the senate",
    "flyingbark",
    "flyingbarkproductions",
    "wildbrain studios",
    "fortiche production",
    "buck",
    "halon entertainment",
    "halon",
    "image engine",
    "imageengine",
    "entity studios",
    "rascal post",
    "the look",
    "sim international",
    "edi effetti",
    "effetti digitali italiani",
    "aardman animations",
    "studio100",
    "nwave pictures",
    "shadowmachine",
    "bento box",
    "20th television animation",
    "snipple",
    "toon city",
    "rough draft studios",
    "film roman",
    "spiffy pictures",
    "stoopid buddy",
    "buck design",
    "ilm",
    "3doubles producciones",
    "industrial light magic",
]

GAME_TOOLS = [
    "unity technologies",
    "unity software",
    "unity3d",
    "unreal engine",
    "epic games",
    "godot",
    "havok",
    "sidefx",
    "speedtree",
    "wwise",
    "fmod",
    "cryengine",
    "frostbite",
    "roblox",
    "rec room",
    "vrchat",
    "linden lab",
    "linden research",
    "second life",
    "quixel",
    "shader graph",
    "game engine",
    "game tools",
    "pixyz",
    "easy anti cheat",
    "epic online services",
]

GAMBLING = [
    "aristocrat",
    "igt",
    "entain",
    "comeon",
    "playtech",
    "draftkings",
    "fanduel",
    "betmgm",
    "fliff",
    "prizepicks",
    "underdog fantasy",
    "sleeper",
    "penn interactive",
    "penninteractive",
    "rush street interactive",
    "rushstreetinteractive",
    "caesars",
    "wynn",
    "mgm resorts",
    "bet365",
    "betway",
    "william hill",
    "paddypower",
    "paddy power",
    "betfair",
    "888 holdings",
    "kindred",
    "unibet",
    "leovegas",
    "betsson",
    "casumo",
    "mr green",
    "coolbet",
    "nordicbet",
    "betsafe",
    "ladbrokes",
    "coral",
    "bwin",
    "partypoker",
    "pokerstars",
    "full tilt",
    "sky bet",
    "betfred",
    "boylesports",
    "betvictor",
    "betclic",
    "winamax",
    "pmu",
    "fdj",
    "lottomatica",
    "sisal",
    "snai",
    "novomatic",
    "gamomat",
    "playson",
    "hacksaw gaming",
    "hacksawstudios",
    "betsoft",
    "bet soft",
    "stake logic",
    "trueplay",
    "softswiss",
    "everymatrix",
    "gr8 tech",
    "gr8tech",
    "vgw",
    "evolution gaming",
    "evolution ab",
    "pragmatic play",
    "play n go",
    "netent",
    "microgaming",
    "yggdrasil",
    "relax gaming",
    "habanero",
    "bgaming",
    "evoplay",
    "1xbet",
    "1win",
    "mostbet",
    "melbet",
    "betwinner",
    "22bet",
    "parimatch",
    "fonbet",
    "liga stavok",
    "winline",
    "bettery",
    "favbet",
    "ggbet",
    "pin up",
    "pinup",
    "vavada",
    "joycasino",
    "vulkan",
    "cbet",
    "roobet",
    "bc game",
    "rollbit",
    "duelbits",
    "betfury",
    "fairspin",
    "bitcasino",
    "sportsbet",
    "tabcorp",
    "pointsbet",
    "golden nugget",
    "borgata",
    "betr",
    "thescore",
    "maxbet",
    "superbet",
    "amunra",
    "sglottery",
    "scientific games",
    "light wonder",
    "light and wonder",
    "sportradar",
    "easygo",
    "interwetten",
    "tipico",
    "bet at home",
    "mybet",
    "winbet",
    "efbet",
    "amusnet",
    "tom horn",
    "spinomenal",
    "endorphina",
    "quickspin",
    "thunderkick",
    "push gaming",
    "nolimit city",
    "big time gaming",
    "red tiger",
    "blueprint gaming",
    "gauselmann",
    "merkur",
    "onlinecasino",
    "casino",
    "sportsbook",
    "sportsbetting",
    "igaming",
    "gambling",
    "lottery",
    "poker",
    "bingo",
    "betting",
    "the mill adventure",
    "playnetic",
    "dream sports",
]

ADJACENT = [
    "twitch",
    "discord",
    "medal",
    "eneba",
    "poki",
    "crazygames",
    "kongregate",
    "armor games",
    "newgrounds",
    "gamurs",
    "dexerto",
    "ign",
    "fandom",
    "lurkit",
    "team liquid",
    "teamliquid",
    "version1",
    "version 1",
    "cloud9",
    "faze clan",
    "g2 esports",
    "fnatic",
    "tsm",
    "100 thieves",
    "optic gaming",
    "sentinels",
    "nrg esports",
    "evil geniuses",
    "esl gaming",
    "weplay",
    "faceit",
    "esea",
    "hltv",
    "gamejolt",
    "itch io",
    "nexus mods",
    "g2a",
    "kinguin",
    "gamesplanet",
    "green man gaming",
    "fanatical",
    "humble bundle",
    "indiegala",
    "gamivo",
    "razer",
    "hasbro",
    "mattel",
    "funko",
    "zuru",
    "tonies",
    "spin master",
    "logitech",
    "corsair",
    "steelseries",
    "hyperx",
    "scuf",
    "lego",
    "goliath",
    "goliath games",
    "mistplay",
    "antstream arcade",
    "worldwinner",
    "inworld ai",
    "warner bros",
    "warnerbros",
]

SHORT_EXACT = {
    "2k",
    "ea",
    "igg",
    "poki",
    "dneg",
    "laika",
    "pixar",
    "buck",
    "koto",
    "bend",
    "maxis",
    "dice",
    "vng",
    "gumi",
    "klab",
    "mixi",
    "snk",
    "rare",
    "relic",
    "g2a",
    "tsm",
    "ign",
    "nrg",
    "ptw",
    "halon",
    "ilm",
    "bhvr",
}

# Look-alike guards. Replacing the look-alike with a sentinel that no list entry can
# contain prevents false hits before matching.
LOOKALIKE_SANITIZE = [
    ("rebellions", "rebelli0ns"),
    ("gomotive", "gomot1ve"),
    ("sonicautomotive", "sonica1tomotive"),
    ("condenast", "condena5t"),
    ("lnwebworks", "lnwebw0rks"),
    ("community", "communi7y"),
]

SUFFIXES = {
    "careers",
    "jobs",
    "job",
    "games",
    "game",
    "gaming",
    "studios",
    "studio",
    "entertainment",
    "interactive",
    "group",
    "official",
    "hq",
    "global",
    "productions",
    "production",
    "animation",
    "media",
    "digital",
    "inc",
    "ltd",
    "llc",
    "gmbh",
    "se",
    "ab",
    "sa",
    "corp",
    "corporation",
    "company",
    "co",
    "2",
    "1",
    "3",
    "4",
    "hq1",
    "americas",
    "europe",
    "apac",
}

ATS_PATH_HOSTS = {
    "job-boards.greenhouse.io",
    "boards.greenhouse.io",
    "job-boards.eu.greenhouse.io",
    "jobs.lever.co",
    "jobs.eu.lever.co",
    "apply.workable.com",
    "jobs.ashbyhq.com",
    "jobs.smartrecruiters.com",
    "jobs.jobvite.com",
    "jobs.workable.com",
}
WORKDAY_HOSTS = ("myworkdayjobs.com", "myworkdaysite.com")

STUDIO_SHEETS = {"google_sheets_1er2oaxo", "google_sheets_1mvqhxat"}
GAME_SOURCE_HINTS = (
    "gamejobs",
    "gamesindustry",
    "gracklehq",
    "workwithindies",
    "epic_games_careers",
    "findgamejobs",
    "8bitplay",
)

STRONG_TITLE_RE = re.compile(
    r"\bgame\s?(s|play)?\b|\bgaming\b|"
    r"\bgameplay\b|\bplaytest\w*|\bplayable\b|"
    r"\bgame\s?(designer|artist|developer|programmer|engineer|writer|animator|director|producer)\b|"
    r"\blevel\s?(design|designer|artist|art|editor|builder|scripter)\b|"
    r"\b(game|mission|quest|encounter|combat|narrative|sandbox|world|economy)\s?designer\b|"
    r"\btechnical artist\b|\btech artist\b|\btechnical animator\b|\brigger\b|\brigging\b|"
    r"\b(character|environment|concept|prop|vehicle|hard surface|world|terrain|material|shader|"
    r"lighting|texture|vfx|fx|3d|2d|game|ui|ux)\s?artist\b|"
    r"\b3d\s?(modeler|generalist|character|environment)\b|"
    r"\bshader\s?(artist|programmer|developer)\b|"
    r"\bvfx\s?(artist|supervisor|producer|technical director)\b|\bmocap\b|\bmotion capture\b|"
    r"\bengine programmer\b|\bgraphics programmer\b|\brender(ing)? programmer\b|"
    r"\bengine developer\b|"
    r"\bgodot\b|\bunity (developer|engineer|artist)\b|\bunreal (developer|engineer|artist)\b|"
    r"\bgame (engine|tools?)\b|\bgame studio\b|"
    r"аніматор|аниматор|геймдизайнер|гейм дизайнер|игровой (дизайнер|художник|программист)|"
    r"ігров(ий|а|і) (дизайнер|художник)|разработчик игр|розробник ігор|"
    r"オンラインゲーム|ゲーム|jeu vidéo|videojuego|spiele|spielentwickler|jogos?|"
    r"desenvolvedor de jogos"
)
WEAK_TITLE_RE = re.compile(
    r"\b(producer|production|designer|design|artist|art|animator|animation|qa|quality assurance|"
    r"tester|testing|"
    r"engine|3d|2d|vfx|fx|texture|compositor|motion|ui|ux|storyboard|illustrat\w*|audio|sound|"
    r"narrative|"
    r"studio|render\w*|rigging|esports?)\b|"
    r"дизайнер|художник|аниматор|аніматор|график|графік"
)
COMPANY_GAME_RE = re.compile(r"\b(game|games|gaming|gamedev|esports|unity|unreal|godot|gameplay)\b")
COMPANY_STUDIO_RE = re.compile(
    r"(studio|studios|interactive|entertainment|animation|animations|vfx|visual effects|"
    r"post production|productions?|pictures?)"
)
COMPANY_GAMBLING_RE = re.compile(
    r"\b(casino|casinos|sportsbook|sportsbooks|igaming|gambling|lottery|poker|betting|bingo)\b"
)
COMPANY_ADJ_RE = re.compile(r"\b(esports|gaming hardware|toys?|collectibles?|trading cards?)\b")

# v1 hold floor. A row the v1 audit held (doubtful or game-dev at risk) is never
# released to safe by v2. These are the v1 signals v2 does not already cover:
# the v1 weak-title words removed from v2, and the v1 studio/gambling names that
# the v2 precise matcher does not hit. Kept separate and lower priority so the
# v2 rules above keep their reported reasons.
LEGACY_V1_STUDIO_HOLDS = [
    "amanotes",
    "crystal dynamics",
    "gungho",
    "hutch",
    "huuuge",
    "obsidian",
    "rare carat",
    "sandboxvr",
    "tamatem",
    "weta workshop",
    "sciplayexternalcareerssite",
]
LEGACY_V1_GAMBLING_HOLDS = ["goreel", "logifuture"]
LEGACY_V1_WEAK_TITLE_RE = re.compile(
    r"(?i)(?:\b(?:producer|producers|producing|production\s+(?:coordinator|manager|assistant|"
    r"director|lead|supervisor|planner|designer|artist|specialist)|design|designer|designers|"
    r"art|artist|artists|art director|creative director|technical director|qa|quality assurance|"
    r"test|tester|testing|playtest|engine|studio|studios|creative|audio|sound|composer|narrative|"
    r"story|3d|2d|modeler|modeller|texture|compositor|compositing|motion designer|"
    r"motion graphics|marketing artist|product artist|ui artist|ui/ux|ui designer|ux designer|"
    r"concepteur|développeur|ingénieur)\b)"
)


def _norm(value: Any) -> str:
    text = unicodedata.normalize("NFKD", str(value or "")).encode("ascii", "ignore").decode()
    return re.sub(r"[^a-z0-9]+", " ", text.lower()).strip()


def _comp(value: Any) -> str:
    return _norm(value).replace(" ", "")


def _sanitize(text: str) -> str:
    text = text.lower()
    for look_alike, sentinel in LOOKALIKE_SANITIZE:
        text = text.replace(look_alike, sentinel)
    return text


def _matcher_kind(name: str, compact: str) -> str:
    if compact in SHORT_EXACT or len(compact) <= 4:
        return "short"
    if " " in _norm(name):
        return "multi"
    return "single"


def _entry_hits(
    entry: tuple[str, str, str], tokens: list[str], compact_text: str, allow_short: bool
) -> list[str]:
    name, compact, kind = entry
    if kind == "short":
        return [name] if allow_short and compact in tokens else []
    if kind == "single":
        return [
            name
            for token in tokens
            if token == compact or (token.startswith(compact) and token[len(compact) :] in SUFFIXES)
        ]
    return [name] if compact in compact_text else []


def _make_matcher(names: list[str]) -> Any:
    entries: list[tuple[str, str, str]] = []
    for name in names:
        compact = _comp(name)
        if compact:
            entries.append((name, compact, _matcher_kind(name, compact)))

    def match(text_norm: str, text_comp: str, allow_short: bool = True) -> list[str]:
        tokens = _sanitize(text_norm).split()
        compact_text = _sanitize(text_comp)
        hits: list[str] = []
        for entry in entries:
            hits.extend(_entry_hits(entry, tokens, compact_text, allow_short))
        return hits

    return match


_MATCH_STUDIO = _make_matcher(GAME_STUDIOS)
_MATCH_VFX = _make_matcher(VFX_ANIM_POST)
_MATCH_TOOLS = _make_matcher(GAME_TOOLS)
_MATCH_GAMBLING = _make_matcher(GAMBLING)
_MATCH_ADJACENT = _make_matcher(ADJACENT)
_MATCH_LEGACY_STUDIO = _make_matcher(LEGACY_V1_STUDIO_HOLDS)
_MATCH_LEGACY_GAMBLING = _make_matcher(LEGACY_V1_GAMBLING_HOLDS)


def url_employer_text(url: str) -> tuple[str, str]:
    """Employer-identifying words from a job URL: host labels plus ATS/workday slugs."""
    from urllib.parse import urlparse

    try:
        parsed = urlparse(url if "://" in url else "http://" + url)
    except ValueError:
        return "", ""
    host = (parsed.hostname or "").lower()
    host_parts = [
        part
        for part in host.split(".")
        if part
        and part
        not in (
            "www",
            "com",
            "co",
            "io",
            "net",
            "org",
            "ai",
            "fr",
            "de",
            "uk",
            "nz",
            "id",
        )
    ]
    segments: list[str] = []
    path_parts = [part for part in parsed.path.split("/") if part]
    if host in ATS_PATH_HOSTS and path_parts:
        segments.append(path_parts[0])
    if any(workday in host for workday in WORKDAY_HOSTS):
        segments.extend(path_parts[:2])
    text = " ".join(host_parts + segments)
    normalized = _norm(text)
    return normalized, normalized.replace(" ", "")


def _legacy_hold(
    *,
    title_norm: str,
    company_norm: str,
    company_comp: str,
    url_norm: str,
    url_comp: str,
    combined_old_text: str,
) -> tuple[str, str, str] | None:
    gambling = _MATCH_LEGACY_GAMBLING(company_norm, company_comp) + _MATCH_LEGACY_GAMBLING(
        url_norm, url_comp, allow_short=False
    )
    if gambling:
        return "doubtful", "v1_flag_retained", "v1:gambling_or_igaming_operator"
    studio = _MATCH_LEGACY_STUDIO(company_norm, company_comp) + _MATCH_LEGACY_STUDIO(
        url_norm, url_comp, allow_short=False
    )
    if studio:
        return "at_risk", "v1_flag_retained", "v1:game_company_or_source"
    if LEGACY_V1_WEAK_TITLE_RE.search(title_norm):
        return (
            "doubtful",
            "v1_flag_retained",
            "v1:generic_art_design_qa_producer_engine_title_at_non_game_company",
        )
    if any(keyword in combined_old_text for keyword in GAME_ROW_KEYWORDS):
        return "at_risk", "v1_flag_retained", "v1:game_company_or_source"
    return None


def _gambling_hits(company_norm: str, company_comp: str, url_norm: str, url_comp: str) -> list[str]:
    hits: list[str] = _MATCH_GAMBLING(company_norm, company_comp) + _MATCH_GAMBLING(
        url_norm, url_comp, allow_short=False
    )
    if "little caesars" in company_norm:
        hits = [hit for hit in hits if hit != "caesars"]
    if COMPANY_GAMBLING_RE.search(" " + company_norm + " "):
        hits.append("gambling_word")
    return hits


_COMPANY_MATCHERS = (
    ("at_risk", "known_game_studio", "studio", _MATCH_STUDIO),
    ("at_risk", "vfx_animation_post_company", "vfx", _MATCH_VFX),
    ("at_risk", "game_tools_or_engine_company", "tools", _MATCH_TOOLS),
    ("doubtful", "gaming_adjacent_platform_toys_or_esports", "adjacent", _MATCH_ADJACENT),
)


def _company_match_verdict(
    company_norm: str, company_comp: str, url_norm: str, url_comp: str
) -> dict[str, Any] | None:
    gambling = _gambling_hits(company_norm, company_comp, url_norm, url_comp)
    if gambling:
        return _verdict("doubtful", "gambling_or_igaming_operator", "gambling", gambling)
    for bucket, reason, prefix, matcher in _COMPANY_MATCHERS:
        hits = matcher(company_norm, company_comp) + matcher(url_norm, url_comp, allow_short=False)
        if hits:
            return _verdict(bucket, reason, prefix, hits)
    return None


def _hard_signal_verdict(
    title: str, title_norm: str, company_norm: str, source: str, sector: str
) -> dict[str, Any] | None:
    if any(hint in source for hint in GAME_SOURCE_HINTS):
        return {"bucket": "at_risk", "reason": "game_source", "signals": [f"source:{source}"]}
    if sector == "Game":
        return {"bucket": "at_risk", "reason": "sector_game", "signals": ["sector_game"]}
    company_game = COMPANY_GAME_RE.search(" " + company_norm + " ")
    if company_game:
        return {
            "bucket": "at_risk",
            "reason": "game_company_name",
            "signals": [f"company_word:{company_game.group(1)}"],
        }
    strong_title = STRONG_TITLE_RE.search(title_norm) or STRONG_TITLE_RE.search(title.lower())
    if strong_title:
        return {
            "bucket": "at_risk",
            "reason": "game_dev_title",
            "signals": [f"title:{strong_title.group(0).strip()}"],
        }
    return None


def _soft_signal_verdict(title_norm: str, company_norm: str, source: str) -> dict[str, Any] | None:
    if source in STUDIO_SHEETS:
        return {
            "bucket": "doubtful",
            "reason": "game_or_animation_industry_sheet_source",
            "signals": [f"industry_sheet:{source}"],
        }
    studio_word = COMPANY_STUDIO_RE.search(" " + company_norm + " ") or COMPANY_ADJ_RE.search(
        " " + company_norm + " "
    )
    if studio_word:
        return {
            "bucket": "doubtful",
            "reason": "studio_or_entertainment_company_only",
            "signals": [f"company_word:{studio_word.group(1)}"],
        }
    weak_title = WEAK_TITLE_RE.search(title_norm)
    if weak_title:
        return {
            "bucket": "doubtful",
            "reason": "generic_art_design_qa_producer_engine_title_at_non_game_company",
            "signals": [f"weak_title:{weak_title.group(0).strip()}"],
        }
    return None


def classify_non_game_row(row: dict[str, Any]) -> dict[str, Any]:
    """Classify one row into ``safe``, ``doubtful`` or ``at_risk``."""
    title = str(row.get("title") or "").strip()
    company = str(row.get("company") or "").strip()
    source = str(row.get("source") or "").strip().lower()
    url = str(row.get("url") or row.get("jobLink") or "").strip().lower()
    sector = str(row.get("sector") or "").strip()
    title_norm = _norm(title)
    company_norm = _norm(company)
    company_comp = _comp(company)
    url_norm, url_comp = url_employer_text(url)

    verdict = _company_match_verdict(company_norm, company_comp, url_norm, url_comp)
    if verdict is not None:
        return verdict
    verdict = _hard_signal_verdict(title, title_norm, company_norm, source, sector)
    if verdict is not None:
        return verdict
    verdict = _soft_signal_verdict(title_norm, company_norm, source)
    if verdict is not None:
        return verdict
    legacy = _legacy_hold(
        title_norm=title_norm,
        company_norm=company_norm,
        company_comp=company_comp,
        url_norm=url_norm,
        url_comp=url_comp,
        combined_old_text=" ".join((title, company)).lower(),
    )
    if legacy is not None:
        bucket, reason, signals = legacy
        return {"bucket": bucket, "reason": reason, "signals": [signals]}
    return {"bucket": "safe", "reason": "no_game_dev_signal", "signals": []}


def _verdict(bucket: str, reason: str, prefix: str, hits: list[str]) -> dict[str, Any]:
    unique = sorted(set(hits))[:3]
    return {"bucket": bucket, "reason": reason, "signals": [f"{prefix}:{'|'.join(unique)}"]}


def classify_non_game_rows(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Classify every row, in order, with the same shared rule."""
    return [classify_non_game_row(row) for row in rows]


def is_clearly_non_game_row(row: dict[str, Any]) -> bool:
    """True only for the safe bucket; doubtful and at-risk rows always stay."""
    return str(classify_non_game_row(row)["bucket"]) == "safe"
